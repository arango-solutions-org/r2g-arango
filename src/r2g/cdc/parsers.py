"""Output plugin parsers for PostgreSQL logical decoding.

Converts raw text/JSON output from logical replication slots into
ChangeEvent objects.  Two plugins are supported:

- ``test_decoding`` (built-in to PostgreSQL, no extensions needed)
- ``wal2json`` (requires the wal2json extension, 2.0 or later)
"""

from __future__ import annotations

import json
import re
from collections.abc import Iterable
from decimal import Decimal
from typing import Any

from r2g.cdc.models import ChangeEvent, ChangeOperation
from r2g.log import get_logger
from r2g.pg_values import pg_value

logger = get_logger(__name__)

#: An identifier as PostgreSQL prints it: quoted, with ``"`` doubled, when it has an
#: upper-case letter or a character outside ``[a-z0-9_]``, or is a reserved word.
_IDENT = r'(?:"(?:[^"]|"")*"|[^\s.",:]+)'
_TABLE_RE = re.compile(rf"({_IDENT})\.({_IDENT})")

#: One TRUNCATE can name several tables: ``table public.a, public.b: TRUNCATE: ...``.
_HEADER_RE = re.compile(
    rf"^table\s+({_IDENT}\.{_IDENT}(?:,\s*{_IDENT}\.{_IDENT})*):\s+(INSERT|UPDATE|DELETE|TRUNCATE):\s*(.*)",
    re.DOTALL,
)


def _unquote_ident(ident: str) -> str:
    """The name an identifier stands for: ``"Order"`` is the table ``Order``."""
    return ident[1:-1].replace('""', '"') if ident.startswith('"') else ident


#: What ``test_decoding`` prints, without quotes, for a large (TOAST) value an UPDATE did not
#: change. PostgreSQL does not send the value itself; ``wal2json`` leaves the column out.
_UNCHANGED_TOAST = "unchanged-toast-datum"
_UNSENT = object()


def settle_unsent(event: ChangeEvent, columns: Iterable[str]) -> None:
    """Fill the *columns* an UPDATE's new row lacks from its old row, which holds them all
    under ``REPLICA IDENTITY FULL``; name the others in ``unsent_columns``."""
    if not event.is_update or event.new_row is None:
        return
    old = event.old_row or {}
    for name in columns:
        if name in event.new_row:
            continue
        if name in old:
            event.new_row[name] = old[name]  # it did not change
        else:
            event.unsent_columns.append(name)


def _typed(value: Any, pg_type: str) -> Any:
    """*value* as the driver returns it for the type the plugin names, so that a change
    writes what a load of the same row writes."""
    if value is None or value is _UNSENT or isinstance(value, bool):
        return value
    return pg_value(str(value), pg_type)


def _warn_truncated(table: str) -> None:
    """Say that *table* was emptied at the source, which capture does not carry (P3.1)."""
    logger.warning("cdc_truncate_not_carried", table=table,
                   detail="its documents are still in the graph; reload the table")


class TestDecodingParser:
    """Parse ``test_decoding`` textual output into ChangeEvents.

    Expected line formats::

        BEGIN 685
        COMMIT 685
        table public.users: INSERT: id[int4]:1 name[text]:'Alice'
        table public.users: UPDATE: id[int4]:1 name[text]:'Bob'
        table public.users: UPDATE: old-key: id[int4]:1 new-tuple: id[int4]:1 name[text]:'Bob'
        table public.users: DELETE: id[int4]:1
        table public."Order": INSERT: id[int4]:1 "Name"[text]:'x' tags[text[]]:'{a,b}'

    BEGIN / COMMIT lines are silently skipped (returns ``None``). A TRUNCATE is not
    carried either, and is logged as a warning.
    """

    def parse_message(
        self,
        data: str,
        lsn: str | None = None,
        xid: int | None = None,
    ) -> ChangeEvent | None:
        data = data.strip()
        if data.startswith("BEGIN") or data.startswith("COMMIT"):
            return None

        m = _HEADER_RE.match(data)
        if m is None:
            logger.warning("test_decoding_unparseable", length=len(data))  # not the text: it holds the row
            return None

        tables = [(_unquote_ident(s), _unquote_ident(t)) for s, t in _TABLE_RE.findall(m[1])]
        op_str, rest = m[2], m[3]
        if op_str == "TRUNCATE":
            for _, table in tables:
                _warn_truncated(table)
            return None
        schema, table = tables[0]
        operation = ChangeOperation(op_str)

        if operation == ChangeOperation.INSERT:
            return ChangeEvent(
                operation=operation,
                schema_name=schema,
                table_name=table,
                new_row=self._parse_columns(rest),
                lsn=lsn,
                transaction_id=xid,
            )

        if operation == ChangeOperation.DELETE:
            return ChangeEvent(
                operation=operation,
                schema_name=schema,
                table_name=table,
                old_row=self._parse_columns(rest),
                lsn=lsn,
                transaction_id=xid,
            )

        old_row, new_row = self._parse_update_columns(rest)
        unsent = [name for name, value in (new_row or {}).items() if value is _UNSENT]
        event = ChangeEvent(
            operation=operation,
            schema_name=schema,
            table_name=table,
            old_row=old_row,
            new_row=new_row and {k: v for k, v in new_row.items() if v is not _UNSENT},
            lsn=lsn,
            transaction_id=xid,
        )
        settle_unsent(event, unsent)
        return event

    # ------------------------------------------------------------------
    # Column‑list parser  (left-to-right state machine)
    # ------------------------------------------------------------------

    @staticmethod
    def _parse_update_columns(
        rest: str,
    ) -> tuple[dict[str, Any] | None, dict[str, Any] | None]:
        """``(old row, new row)``. Read left to right, because a text value can itself
        contain ``new-tuple:``."""
        if not rest.startswith("old-key:"):
            return None, TestDecodingParser._parse_columns(rest)
        old, pos = TestDecodingParser._read_columns(rest, len("old-key:"))
        if not rest.startswith("new-tuple:", pos):
            return old, None
        new, _ = TestDecodingParser._read_columns(rest, pos + len("new-tuple:"))
        return old, new

    @staticmethod
    def _parse_columns(text: str) -> dict[str, Any]:
        """Parse ``col[type]:value col[type]:value …`` into a dict."""
        return TestDecodingParser._read_columns(text, 0)[0]

    @staticmethod
    def _read_columns(text: str, pos: int) -> tuple[dict[str, Any], int]:
        """The columns from *pos* on, and where they stop: the end of the text, or a
        ``new-tuple:``. No column can be mistaken for that, as its name would be quoted."""
        result: dict[str, Any] = {}
        n = len(text)
        while True:
            while pos < n and text[pos] == " ":
                pos += 1
            if pos >= n or text.startswith("new-tuple:", pos):
                return result, pos
            bracket = TestDecodingParser._skip_to(text, pos, "[")
            # The type ends at "]:", not at the first "]": an array's is "text[]".
            end = TestDecodingParser._skip_to(text, bracket + 1, "]:")
            if bracket == n or end == n:
                return result, n  # "(no-tuple-data)": the table has no replica identity
            name = _unquote_ident(text[pos:bracket])
            value, pos = TestDecodingParser._read_value(text, end + 2)
            result[name] = _typed(value, text[bracket + 1:end])

    @staticmethod
    def _skip_to(text: str, pos: int, mark: str) -> int:
        """Where *mark* next stands outside a quoted identifier, or the end of the text."""
        n = len(text)
        quoted = False
        while pos < n:
            if text[pos] == '"':
                quoted = not quoted  # a doubled quote toggles twice
            elif not quoted and text.startswith(mark, pos):
                return pos
            pos += 1
        return n

    @staticmethod
    def _read_value(text: str, pos: int) -> tuple[Any, int]:
        n = len(text)
        if pos >= n:
            return None, pos

        if text[pos] == "'":
            return TestDecodingParser._read_quoted(text, pos)
        if text.startswith("B'", pos):  # bit and bit varying
            return TestDecodingParser._read_quoted(text, pos + 1)

        end = pos
        while end < n and text[end] != " ":
            end += 1
        token = text[pos:end]

        if token == _UNCHANGED_TOAST:
            return _UNSENT, end
        if token == "null":
            return None, end
        if token == "true":
            return True, end
        if token == "false":
            return False, end
        return token, end  # a number: the column's type says how to read it

    @staticmethod
    def _read_quoted(text: str, pos: int) -> tuple[str, int]:
        pos += 1  # skip opening '
        parts: list[str] = []
        n = len(text)
        while pos < n:
            ch = text[pos]
            if ch == "'":
                if pos + 1 < n and text[pos + 1] == "'":
                    parts.append("'")
                    pos += 2
                else:
                    pos += 1
                    break
            else:
                parts.append(ch)
                pos += 1
        return "".join(parts), pos


# ======================================================================
# wal2json
# ======================================================================

_KIND_MAP = {
    "I": ChangeOperation.INSERT,
    "U": ChangeOperation.UPDATE,
    "D": ChangeOperation.DELETE,
    "insert": ChangeOperation.INSERT,
    "update": ChangeOperation.UPDATE,
    "delete": ChangeOperation.DELETE,
}


class Wal2JsonParser:
    """Parse ``wal2json`` JSON output.

    r2g asks for format-version 2, one JSON object per change::

        {"action": "U", "schema": "public", "table": "users",
         "columns": [{"name": "id", "type": "integer", "value": 1},
                     {"name": "name", "type": "text", "value": "Alice"}],
         "identity": [{"name": "id", "type": "integer", "value": 1}]}

    ``action`` is ``I``, ``U``, ``D`` or ``T`` (a TRUNCATE, one object per table), or marks
    where a transaction begins and commits (``B``, ``C``). ``identity`` holds the old key.

    Format-version 1, one object per transaction, is read too. It holds the same rows, but
    says nothing at all of a TRUNCATE, so r2g does not ask for it::

        {"change": [{"kind": "update", "schema": "public", "table": "users",
                     "columnnames": ["id"], "columntypes": ["integer"], "columnvalues": [1],
                     "oldkeys": {"keynames": ["id"], "keytypes": ["integer"], "keyvalues": [1]}}]}
    """

    #: The arguments ``pg_logical_slot_get_changes`` takes for this format. They belong to the
    #: call and not to the slot, so a slot made by an earlier r2g works as it is.
    OPTIONS = ("format-version", "2")

    @staticmethod
    def _row(change: dict[str, Any], *, old: bool) -> dict[str, Any]:
        """The new row of *change*, or its old key (the old row under REPLICA IDENTITY FULL)."""
        columns: Iterable[tuple[str, str, Any]]
        if "action" in change:
            listed = change.get("identity" if old else "columns") or []
            columns = [(c["name"], c.get("type", ""), c["value"]) for c in listed]
        else:
            part, prefix = (change.get("oldkeys", {}), "key") if old else (change, "column")
            names = part.get(f"{prefix}names", [])
            columns = zip(names, part.get(f"{prefix}types") or [""] * len(names),
                          part.get(f"{prefix}values", []))
        return {n: _typed("\\x" + v if ty == "bytea" and v is not None else v, ty)
                for n, ty, v in columns}

    def parse_message(
        self,
        data: str,
        lsn: str | None = None,
    ) -> list[ChangeEvent]:
        try:
            payload = json.loads(data, parse_float=Decimal)  # keeps every digit
        except json.JSONDecodeError:
            logger.warning("wal2json_invalid_json", length=len(data))  # not the text: it holds the row
            return []

        changes = [payload] if "action" in payload else payload.get("change", [])
        xid = payload.get("xid")
        events: list[ChangeEvent] = []

        for change in changes:
            kind = change.get("action") or change.get("kind", "")
            schema = change.get("schema", "public")
            table = change.get("table", "")
            if kind == "T":
                _warn_truncated(table)
            op = _KIND_MAP.get(kind)
            if op is None:
                continue

            new_row: dict[str, Any] | None = None
            old_row: dict[str, Any] | None = None

            if op in (ChangeOperation.INSERT, ChangeOperation.UPDATE):
                new_row = self._row(change, old=False)

            if op in (ChangeOperation.UPDATE, ChangeOperation.DELETE):
                old_row = self._row(change, old=True) or None

            events.append(
                ChangeEvent(
                    operation=op,
                    schema_name=schema,
                    table_name=table,
                    new_row=new_row,
                    old_row=old_row,
                    lsn=lsn,
                    transaction_id=xid,
                )
            )

        return events
