"""ArangoDB document-key sanitization.

ArangoDB restricts the characters allowed in ``_key`` (and therefore in the
key portion of ``_from`` / ``_to``). Source primary-key values are not
guaranteed to satisfy those rules: a partitioned PostgreSQL table whose PK
includes a ``timestamp`` column (e.g. Pagila's ``payment``) yields keys
containing spaces and ``+``, which ArangoDB rejects with
``illegal document key``.

:func:`sanitize_key_component` maps an arbitrary value to a legal key fragment
by percent-encoding every disallowed byte. The transform is deterministic and
injective over arbitrary input strings (``%`` itself is always encoded, so
``"a b"`` and a literal ``"a%20b"`` cannot collide). Because the mapping is a
pure function of the value, a vertex ``_key`` and any ``_from`` / ``_to``
reference that points at it stay in agreement as long as both sides run their
PK / FK values through this function.
"""

from __future__ import annotations

import hashlib
from collections.abc import Mapping, Sequence
from typing import Any

from r2g.pg_values import key_value

#: Source types ``r2g source suggest-keys`` can profile, with the schema used when
#: --schema is absent. Each needs a sampler that implements key profiling AND can be
#: governed (budget, per-query timeout, query tag, stats) -- relational-schema-analyzer's
#: sampler contract requires both together. Snowflake's default defers to the schema in
#: the connection URL, which RSA and r2g both let win over "PUBLIC".
KEY_PROBE_SOURCES: dict[str, str] = {"snowflake": "PUBLIC", "postgresql": "public"}

# Characters ArangoDB permits in a document key (per the manual). ``%`` is
# permitted by ArangoDB but is deliberately excluded from the pass-through set
# because it is our escape character; encoding it keeps the mapping injective.
_PASSTHROUGH = frozenset(
    "abcdefghijklmnopqrstuvwxyz"
    "ABCDEFGHIJKLMNOPQRSTUVWXYZ"
    "0123456789"
    "_-:.@()+,=;$!*'"
)


def sanitize_key_component(value: object) -> str:
    """Return *value* as a string safe to embed in an ArangoDB document key.

    Disallowed characters are percent-encoded byte-by-byte (UTF-8), so the
    result contains only characters ArangoDB accepts in ``_key``.
    """
    text = value if isinstance(value, str) else str(value)
    out: list[str] = []
    for ch in text:
        if ch in _PASSTHROUGH:
            out.append(ch)
        else:
            for byte in ch.encode("utf-8"):
                out.append(f"%{byte:02X}")
    return "".join(out)


#: A NULL inside a key built from every column. ``sanitize_key_component`` never
#: emits ``%n`` (it encodes ``%`` as ``%25``), so NULL and any value stay distinct.
_NULL_COMPONENT = "%null"
_MAX_ROW_KEY = 200


class UnkeyableRowError(ValueError):
    """A row cannot be keyed by its table's selected identity (``key_fields``, #157): an
    identity column is missing from the row or holds a NULL, which a UNIQUE key allows.
    Its document cannot be built or addressed, so each loader reports the row as failed
    and goes on, rather than stopping the load or dropping it unseen."""


def approved_keys(table: Any) -> list[list[str]]:
    """The keys ``table``'s documents may be keyed by, in column order: its primary key,
    its UNIQUE constraints, and each column declared unique on its own. Nothing else is
    known to identify one row, so keying by it would collapse rows (P6.13)."""
    keys: list[list[str]] = [list(table.primary_key)] if table.primary_key else []
    for key in [list(u) for u in table.unique_constraints] + [
            [c.name] for c in table.columns if c.is_unique]:
        if key and key not in keys:
            keys.append(key)
    return keys


def row_key_columns(table: Any, *, key_fields: Sequence[str] | None) -> list[str]:
    """The columns :func:`row_key` keys ``table``'s documents by, in order: the identity its
    mapping selected (``CollectionMapping.key_fields``, r2g-arango#157), else its primary key,
    else every column of a table without one. An edge reaches a document only through these.

    ``key_fields`` is required, though it may be ``None``: every caller has to say which
    identity it builds, so a key builder that forgets the mapping's cannot pass the type
    checker, and two builders cannot disagree on one document's key.
    """
    if key_fields:
        return list(key_fields)
    return list(table.primary_key) or [c.name for c in table.columns]


def shown_key(key: str, *, holds_row: bool) -> str:
    """``key`` as a log shows it. The key of a table with no identity is its whole row
    (:func:`row_key`), so a digest of it, which still tells two rows apart."""
    return f"sha256:{hashlib.sha256(key.encode()).hexdigest()[:16]}" if holds_row and key else key


def _data_type(table: Any, column: str) -> str:
    return next((c.data_type for c in table.columns if c.name == column), "")


def row_key(
    table: Any, row: Mapping[str, Any], separator: str, *, key_fields: Sequence[str] | None
) -> str:
    """The document ``_key`` for *row*, shared by vertices and the edges that point at them.

    A row is keyed by its mapping's selected identity (``key_fields``) when there is one,
    else by the table's primary key. A table with neither is keyed by every column in
    schema order, so its rows get a deterministic key that its edges can reference (an
    auto-generated key gave those edges nothing to point at).

    A value that comes as text, from change capture or a dump file, is first read as its
    column's type, so every path gives one row the key ``stream`` gives it.
    """
    identity = list(key_fields or ()) or list(table.primary_key)
    if identity:
        parts = []
        for col in identity:
            val = row.get(col)
            if val is None:
                error = UnkeyableRowError if key_fields else ValueError
                # The column only: this text reaches logs, load history and the API, and
                # the row holds columns the mapping or the sensitivity gate leaves out.
                raise error(f"Row missing key value for column '{col}'")
            parts.append(sanitize_key_component(key_value(val, _data_type(table, col))))
        return separator.join(parts)
    # shortcut: identical rows of a key-less table share one key and collapse to one
    # document, as do distinct rows whose values join to the same key (("x_y", "z") and
    # ("x", "y_z")), as composite PKs already do; key by a source row id instead if such
    # a table must keep duplicates.
    key = separator.join(
        _NULL_COMPONENT if row.get(c.name) is None else sanitize_key_component(key_value(row[c.name], c.data_type))
        for c in table.columns
    )
    # ArangoDB caps _key at 254 bytes; leave room for an LPG label prefix.
    return key if len(key) <= _MAX_ROW_KEY else "h" + hashlib.sha256(key.encode()).hexdigest()
