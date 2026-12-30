"""Snowflake change capture through standard streams (PRD P6.16, issue #65).

One standard stream per mapped Snowflake object (table, view or dynamic
table) feeds the existing :class:`~r2g.cdc.handler.CDCHandler`. A table or
view whose mapping is insert-only (P6.21) is read through an ``APPEND_ONLY``
stream instead, which records inserts only. Snowflake refuses one on a
dynamic table (091942, observed 2026-12-20), so an insert-only dynamic table
keeps a standard stream and the handler ignores its updates and deletes.
Either way, a resync of an insert-only object sweeps nothing. Each poll
cycle, per stream:

1. Read the server clock (and, for a dynamic table, its data timestamp)
   **before** anything else. That time is a lower bound on what the read
   below will contain, so it is what the watermark claims.
2. ``SYSTEM$STREAM_HAS_DATA``: an empty stream is not read. The call also
   keeps the stream from going stale, and the watermark still advances,
   because "no changes up to T" is as current as "changes up to T".
3. Otherwise, inside one ``BEGIN … COMMIT``: select the stream, apply the
   changes to ArangoDB, then advance the offset with
   ``INSERT INTO <sink> SELECT 1 FROM <stream> WHERE 0 = 1``. A ``SELECT``
   alone never advances a stream; only DML that reads it inside a committed
   transaction does, and it moves the offset to the transaction's start.
   Any delta that fails rolls the transaction back, so the offset stays put
   and the same changes are read again next cycle (at-least-once; the
   default ``source_wins`` policy makes the replay idempotent).

The offset is advanced into a session-scoped temporary table created before
any transaction opens. It must not be created with ``CREATE … AS SELECT``
from the stream: that statement is DDL, which commits on its own and would
consume the stream outside the transaction.

Snowflake reports an UPDATE as a DELETE row (old values) and an INSERT row
(new values). Rows are paired by primary key, falling back to
``METADATA$ROW_ID`` for an object without one, so an update reaches the
handler as one UPDATE with both rows. Pairing by key rather than by
``METADATA$ISUPDATE`` also covers a reinitialised dynamic table, whose
update pairs carry ``ISUPDATE = FALSE``. With both rows in hand the handler
drops an update whose mapped output is unchanged (``skip_noop_updates``),
so an edit to a column no mapping uses writes nothing.

Objects read with ``CHANGES``
-----------------------------

An object named with ``--changes`` (``changes_objects``) has no stream: a role
that may not create one can still read it, given ``SELECT`` and the object's
change tracking on, which only its owner can turn on. r2g never switches to
this by itself (decided 2026-12-19); a privilege failure creating a stream
suggests it. Each cycle reads ``CHANGES(INFORMATION => DEFAULT) AT(mark)
END(now)`` (``APPEND_ONLY`` for an insert-only table or view), where ``now`` is
the server clock read first and ``mark`` the previous cycle's ``now``, kept in
the object's state document (:data:`CHANGES_FIELD`). Snowflake returns the
difference between the object as of ``mark`` and as of ``now``, net of changes
that cancel, with the same metadata columns as a stream: a commit at ``mark``
is excluded and one at ``now`` included (observed 2026-12-20), so consecutive
cycles neither repeat nor skip a change. Nothing advances in Snowflake; a cycle
that fails to apply keeps its mark. A first cycle only records the mark, as a
new stream begins when it is created.

Snowflake keeps the changes only within the object's Time Travel retention,
and none from before it was recreated (000707), nor for a time its change
tracking was off (091930). Such a cycle is recovered as an unreadable stream
is, except that there is no stream to recreate: the snapshot is read ``AT`` the
new mark, so the next query starts exactly where the snapshot ends. Change
tracking that is off now is refused instead, naming what the owner must run.

Watermarks
----------

After each cycle r2g writes, per stream, the source time its changes are
applied through (``_r2g_cdc_streams``), and per ArangoDB collection the
oldest watermark among the streams that write to it
(:data:`FRESHNESS_COLLECTION`, one document per collection keyed by its
name, holding ``ingested_at``). That collection and field are the ones the
contextual-data-fabric's ArangoDB executor reads to cite how fresh an
answer is, so a copy kept by this listener is cited without any change on
the fabric's side.

Recovery
--------

A stream that can no longer be read (stale, or its source dropped or
recreated: errno 091901) has lost the changes since its offset. With
``recover_streams`` (the default) the listener then:

1. Marks the stream's state ``resync_pending`` in ArangoDB, so a failure
   or restart anywhere below resumes the resync instead of reading on from
   a copy that is missing changes.
2. Re-resolves the object (a recreated dynamic table must still refresh
   incrementally) and recreates the stream with ``CREATE OR REPLACE``.
3. Takes the watermark's lower bound, then reads the whole object and
   applies every row as an insert (an upsert under ``source_wins``).
4. Sweeps: every document and edge the object owns
   (:meth:`~r2g.cdc.delta_transformer.DeltaTransformer.owned_scopes`)
   that no current row produced is deleted through the handler, so rows
   deleted while the stream was unreadable leave the copy too. A collection
   another table also writes to is not swept and is reported instead.

Recovery is refused, and the run stops naming the stream, where a resync
would not bring the copy up to date: in temporal mode, under a conflict
policy other than ``source_wins``, and for an object with no primary key
(:meth:`SnowflakeStreamListener._why_not_recoverable`).

The new stream is created before the object is read, so a change landing
during the resync is in both the read and the stream. Replaying it next
cycle is harmless: a stream returns each row's net change up to the read,
so applying it after the snapshot leaves the copy at the source's state.

One case is not corrected. The stream's offset is the moment it was created,
and the object is read a moment later. A row that changes between the two
and changes back before the next cycle, or is inserted and then deleted,
shows no net change in the stream, so the copy keeps what the read saw
until that row changes again.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Callable, Iterable, Iterator

from r2g.cdc import polled_capture
from r2g.cdc.handler import CDCHandler
from r2g.cdc.models import ChangeEvent, ChangeOperation
from r2g.cdc.polled_capture import (
    ChangeCaptureError,
    CycleLoop,
    CycleResult,
    FreshnessRecorder,
    ResyncRows,
    StreamWatermark,
    apply_rows_as_inserts,
    captured_objects,
    iso_utc,
    plan_r2rml,
    sweep_owned,
    why_not_resyncable,
)
from r2g.connectors.snowflake import (
    _load_snowflake_connector,
    _parse_snowflake_url,
)
from r2g.log import get_logger
from r2g.mapping_provenance import (
    Coverage,
    MappingProvenanceError,
    R2RMLReference,
)
from r2g.security import connection_error, redact, secrets_in
from r2g.types import MappingConfig, Schema

logger = get_logger(__name__)

#: ``written_by`` on the freshness stamps this listener writes.
WRITTEN_BY = "r2g cdc-start (Snowflake streams)"
#: Prefix of the shared recorder's and R2RML check's log events for this listener
#: (``snowflake_cdc_mapping_hashes_settled``, ``snowflake_cdc_mapping_hash_dropped``,
#: ``snowflake_cdc_mapping_checked``).
LOG_PREFIX = "snowflake_cdc"
#: The event a resync logs for a collection it cannot sweep. Its name predates the
#: shared module and does not follow :data:`LOG_PREFIX`; it is kept so operators'
#: alerts on it keep working.
NOT_SWEPT_EVENT = "snowflake_resync_not_swept"

#: Session-scoped table that consumes stream offsets (see module docstring).
OFFSET_SINK = "R2G_OFFSET_SINK"

DEFAULT_STREAM_PREFIX = "R2G_"
DEFAULT_POLL_SECONDS = 60.0

KIND_TABLE = "TABLE"
KIND_VIEW = "VIEW"
KIND_DYNAMIC_TABLE = "DYNAMIC TABLE"

_METADATA_ACTION = "METADATA$ACTION"
_METADATA_ROW_ID = "METADATA$ROW_ID"
_METADATA_PREFIX = "METADATA$"

#: "Base table '…' dropped, cannot read from stream '…'" — the source was
#: dropped or recreated (``CREATE OR REPLACE``) under the stream.
_ERR_STREAM_SOURCE_DROPPED = 91901

#: A ``CHANGES`` query reaching back before the object's creation (it was recreated)
#: or beyond its Time Travel retention: "Time travel data is not available for table
#: …" (observed 2026-12-20).
_ERR_TIME_TRAVEL_UNAVAILABLE = 707
#: "Change tracking is not enabled or has been missing for the time range requested
#: on table …": a ``CHANGES`` query on an object whose change tracking is off, or was
#: off for part of the range (observed 2026-12-20).
_ERR_CHANGE_TRACKING_MISSING = 91930
#: SQLSTATE of an access-control error, such as a role that may not create a stream
#: (003001, observed 2026-12-20).
_SQLSTATE_INSUFFICIENT_PRIVILEGE = "42501"

#: Wording that marks a failed read as an unreadable stream when the error
#: carries no number r2g knows.
_UNREADABLE_WORDING = ("stale", "cannot read from stream")
_UNREADABLE_WORDS = frozenset(word for phrase in _UNREADABLE_WORDING for word in phrase.split())

#: A quoted span of an error message: Snowflake quotes the names it reports.
_QUOTED_SPAN = re.compile(r"'[^']*'|\"[^\"]*\"")

#: A stream's ``mode`` in ``SHOW STREAMS``: a standard stream, or one that records
#: inserts only (P6.21).
MODE_DEFAULT = "DEFAULT"
MODE_APPEND_ONLY = "APPEND_ONLY"

#: The state-document field holding a ``CHANGES`` target's high-water mark: the
#: server time its changes are applied through, which the next query starts at.
CHANGES_FIELD = "changes_through"

BASIS_SERVER_TIME = "server_time_before_read"
BASIS_DT_DATA_TIMESTAMP = "dynamic_table_data_timestamp"


class SnowflakeStreamError(ChangeCaptureError):
    """A stream cannot be set up or read as configured."""


class StreamStaleError(SnowflakeStreamError):
    """The stream can no longer be read from its offset.

    Either it is stale (its offset fell outside the source's retention) or
    its source was dropped or recreated, which Snowflake reports as error
    091901, "Base table … dropped, cannot read from stream". Both lose the
    changes since the last cycle, and both are recovered the same way:
    recreate the stream and resync the object's collections.
    """

    def __init__(self, stream: str, detail: str = "", *, not_recovered: str = "") -> None:
        self.stream = stream
        self.detail = detail
        #: Why recovery was refused for this stream ("" when it was only off).
        self.not_recovered = not_recovered
        super().__init__(
            f"Snowflake stream {stream} can no longer be read: it is stale, or "
            "its source was dropped or recreated, so the changes since the last "
            "cycle are lost. "
            + (
                f"It is not recovered: {not_recovered} Recreate the stream and "
                "reload the object's collections."
                if not_recovered else
                "Recovery recreates the stream and resyncs the object; it is off "
                "with --no-recover-streams."
            )
            + (f" Snowflake said: {detail}" if detail else "")
        )


class ChangesHistoryLostError(StreamStaleError):
    """A ``CHANGES`` query can no longer read from its high-water mark.

    Snowflake no longer holds the changes since it: they are beyond the object's
    Time Travel retention, the object was recreated, or its change tracking was off
    for part of the time. Like an unreadable stream, the changes since the last cycle
    are lost, and the object is resynced from a snapshot.
    """

    def __init__(self, target: str, detail: str = "", *, not_recovered: str = "") -> None:
        self.stream = target
        self.detail = detail
        self.not_recovered = not_recovered
        SnowflakeStreamError.__init__(
            self,
            f"{target} can no longer be read from its high-water mark: Snowflake no "
            "longer holds the changes since it (they are beyond the object's retention, "
            "or it was recreated), so the changes since the last cycle are lost. "
            + (
                f"It is not recovered: {not_recovered} Reload the object's collections."
                if not_recovered else
                "Recovery resyncs the object from a snapshot; it is off with "
                "--no-recover-streams."
            )
            + (f" Snowflake said: {detail}" if detail else "")
        )


class BatchNotAppliedError(SnowflakeStreamError, polled_capture.BatchNotAppliedError):
    """Some deltas of a stream's batch failed; the offset was not advanced."""


def _wording_without_names(message: str, names: Iterable[str]) -> str:
    """*message* in lower case, without quoted spans or the identifiers in *names*.

    What is left is Snowflake's own wording, so a test of it cannot be
    answered by what an object happens to be called (``STALE_LEADS``). A name
    is removed only as a whole identifier, and never when it is itself one of
    the words being tested for.
    """
    text = _QUOTED_SPAN.sub(" ", message).lower()
    for name in sorted({n.lower() for n in names if n}, key=len, reverse=True):
        if name in _UNREADABLE_WORDS:
            continue
        text = re.sub(rf"(?<![\w$]){re.escape(name)}(?![\w$])", " ", text)
    return text


def quote_ident(name: str) -> str:
    """Quote a Snowflake identifier exactly as stored (case preserved)."""
    return '"' + name.replace('"', '""') + '"'


def stream_name_for(source_object: str, prefix: str = DEFAULT_STREAM_PREFIX) -> str:
    return f"{prefix}{source_object}"


def changes_name_for(database: str, schema: str, source_object: str) -> str:
    """The name a ``CHANGES`` target is recorded under, where a stream's name would be.

    Fully qualified, since no stream schema scopes it, and unlike any stream name.
    """
    return f"CHANGES({database}.{schema}.{source_object})"


@dataclass(frozen=True)
class StreamTarget:
    """One mapped Snowflake object and the stream r2g reads it through."""

    source_object: str
    kind: str
    stream_name: str
    #: Read through an ``APPEND_ONLY`` stream, which records inserts only: the object's
    #: mapping is insert-only (P6.21) and it is not a dynamic table, on which Snowflake
    #: refuses one (error 091942); there a standard stream is read and the handler
    #: ignores the updates and deletes it reports.
    append_only: bool = False
    #: Read with a ``CHANGES`` query from a stored high-water mark instead of a stream
    #: (named with ``--changes``); ``stream_name`` is then :func:`changes_name_for`'s.
    changes: bool = False

    @property
    def mode(self) -> str:
        """The stream's mode as ``SHOW STREAMS`` reports it, or a ``CHANGES`` query's
        ``INFORMATION``: the same two words."""
        return MODE_APPEND_ONLY if self.append_only else MODE_DEFAULT


# ── Stream rows → change events ─────────────────────────────────────────────


def rows_to_events(
    rows: Iterable[dict[str, Any]],
    table: str,
    primary_key: list[str],
    *,
    schema_name: str = "PUBLIC",
) -> list[ChangeEvent]:
    """Turn a standard stream's rows into INSERT / UPDATE / DELETE events.

    A DELETE row and an INSERT row with the same primary key (or, for an
    object without one, the same ``METADATA$ROW_ID``) become one UPDATE
    carrying both rows. A standard stream returns net changes, so a key
    appears at most once per action within a read; should it appear again,
    the repeat starts a new event rather than overwriting the first.
    """
    entries: list[dict[str, dict[str, Any]]] = []
    open_entry: dict[Any, int] = {}

    for raw in rows:
        action = str(raw.get(_METADATA_ACTION, "")).upper()
        if action not in ("INSERT", "DELETE"):
            raise SnowflakeStreamError(
                f"Unexpected {_METADATA_ACTION} {action!r} reading the stream on {table}"
            )
        data = {k: v for k, v in raw.items() if not k.startswith(_METADATA_PREFIX)}
        pk_values = tuple(data.get(c) for c in primary_key)
        if primary_key and all(v is not None for v in pk_values):
            pair_key: Any = ("pk", pk_values)
        else:
            pair_key = ("row_id", raw.get(_METADATA_ROW_ID))

        idx = open_entry.get(pair_key)
        if idx is None or action in entries[idx]:
            open_entry[pair_key] = len(entries)
            entries.append({action: data})
        else:
            entries[idx][action] = data

    events: list[ChangeEvent] = []
    for entry in entries:
        old, new = entry.get("DELETE"), entry.get("INSERT")
        if old is not None and new is not None:
            op = ChangeOperation.UPDATE
        elif new is not None:
            op = ChangeOperation.INSERT
        else:
            op = ChangeOperation.DELETE
        events.append(ChangeEvent(
            operation=op,
            schema_name=schema_name,
            table_name=table,
            new_row=new,
            old_row=old,
        ))
    return events


class SnowflakeStreamListener:
    """Keeps an ArangoDB copy current from Snowflake standard streams.

    ``schema`` and ``mapping`` are the ones the copy was loaded with; one
    stream is read per mapped object present in ``schema``, less those
    ``include_tables`` and ``exclude_tables`` leave out. Streams live in
    ``stream_schema`` (default: the source schema), which is also where the
    session's temporary offset sink is created, so the role needs
    ``CREATE STREAM`` there and ``SELECT`` on the source objects.
    """

    def __init__(
        self,
        connection_string: str,
        handler: CDCHandler,
        schema: Schema,
        mapping: MappingConfig,
        *,
        source_schema: str | None = None,
        stream_schema: str | None = None,
        stream_prefix: str = DEFAULT_STREAM_PREFIX,
        poll_interval: float = DEFAULT_POLL_SECONDS,
        fetch_size: int = 10_000,
        recorder: FreshnessRecorder | None = None,
        connect: Callable[..., Any] | None = None,
        recover_streams: bool = True,
        r2rml: R2RMLReference | None = None,
        changes_objects: Iterable[str] = (),
        include_tables: Iterable[str] | None = None,
        exclude_tables: Iterable[str] | None = None,
    ) -> None:
        try:
            params = _parse_snowflake_url(connection_string)
        except ValueError as err:
            raise ValueError(redact(str(err), secrets_in(connection_string, source_type="snowflake"))) from None
        self._connection_string = connection_string
        url_schema = params.pop("_url_schema", None)
        params.pop("_include_views", None)
        self.database = str(params["database"]).upper()
        self.source_schema = (source_schema or url_schema or "PUBLIC").upper()
        self.stream_schema = (stream_schema or self.source_schema).upper()
        params["database"] = self.database
        params["schema"] = self.stream_schema
        self._connect_params = params
        self._connect = connect

        self.handler = handler
        self.schema = schema
        self.mapping = mapping
        self.stream_prefix = stream_prefix
        self.fetch_size = max(1, fetch_size)
        self.recover_streams = recover_streams
        #: Streams whose resync is unfinished; loaded from ArangoDB on first poll.
        self._pending: set[str] | None = None

        #: What this run reads; the tables a filter leaves out get no stream (P6.23).
        self.objects = captured_objects(
            schema, mapping, include=include_tables, exclude=exclude_tables,
        )
        #: Objects read with a ``CHANGES`` query instead of a stream (``--changes``):
        #: only those named, never chosen by r2g (decided 2026-12-19).
        self.changes_objects = frozenset(changes_objects)
        unknown = sorted(self.changes_objects - set(self.objects))
        if unknown:
            filtered = include_tables is not None or exclude_tables is not None
            raise SnowflakeStreamError(
                f"--changes names {', '.join(unknown)}, which "
                f"{'is' if len(unknown) == 1 else 'are'} not mapped from this schema"
                f"{' or left out by a table filter' if filtered else ''}; "
                f"the {'objects this run reads' if filtered else 'mapped objects'} are "
                f"{', '.join(self.objects) or 'none'}."
            )
        collections_by_object = {
            obj: handler.transformer.collections_for_table(obj) for obj in self.objects
        }
        #: With ``r2rml``: what it covers, checked here before any stream is read, and
        #: the physical collections whose every writer it covers (r2g-arango#144).
        #: Which of those keep the hash is settled at the first poll.
        self.coverage: Coverage | None = None
        self.hashed: frozenset[str] = frozenset()
        if r2rml is not None:
            if getattr(handler, "temporal", False):
                raise MappingProvenanceError(
                    "an R2RML cannot be checked against a temporal copy: its versioned "
                    "documents and proxy edges are not the rows the R2RML describes"
                )
            self.coverage, self.hashed, _ = plan_r2rml(
                schema, mapping, r2rml, log_prefix=LOG_PREFIX, objects=self.objects,
            )
        self.recorder = recorder or FreshnessRecorder(
            handler.writer.db, collections_by_object,
            mapping_sha256=r2rml.sha256 if r2rml is not None else None,
            hashed=self.hashed, written_by=WRITTEN_BY, log_prefix=LOG_PREFIX,
            grant_on_resync=frozenset(),  # Snowflake capture only keeps the hash (#144)
        )

        self.targets: list[StreamTarget] = []
        self._conn: Any = None
        self._sink_ready = False
        #: Calls ``poll_once`` through the instance, so a replaced method is the one run.
        self._loop = CycleLoop(
            lambda: self.poll_once(), lambda: self.close(),
            poll_interval=poll_interval, log_prefix=LOG_PREFIX,
        )

    @property
    def poll_interval(self) -> float:
        """Seconds between cycle starts; a change takes effect from the next cycle."""
        return self._loop.poll_interval

    @poll_interval.setter
    def poll_interval(self, seconds: float) -> None:
        self._loop.poll_interval = seconds

    # -- connection ---------------------------------------------------------

    @property
    def connection(self) -> Any:
        if self._conn is None:
            connect = self._connect or _load_snowflake_connector().connect
            try:
                self._conn = connect(**self._connect_params)
            except Exception as err:
                raise connection_error(
                    "Failed to connect to Snowflake", err,
                    secrets_in(self._connect_params, self._connection_string, source_type="snowflake"),
                ) from None
            self._sink_ready = False
        return self._conn

    def close(self) -> None:
        if self._conn is not None:
            try:
                self._conn.close()
            except Exception:  # noqa: BLE001
                pass
            self._conn = None

    def _execute(self, sql: str, params: tuple[Any, ...] | None = None) -> list[dict[str, Any]]:
        cur = self.connection.cursor()
        try:
            cur.execute(sql, params) if params is not None else cur.execute(sql)
            if not cur.description:
                return []
            cols = [d[0] for d in cur.description]
            return [dict(zip(cols, r)) for r in cur.fetchall()]
        finally:
            cur.close()

    def _scalar(self, sql: str, params: tuple[Any, ...] | None = None) -> Any:
        rows = self._execute(sql, params)
        return next(iter(rows[0].values())) if rows else None

    # -- naming -------------------------------------------------------------

    def _source_fqn(self, obj: str) -> str:
        return ".".join(quote_ident(p) for p in (self.database, self.source_schema, obj))

    def _stream_fqn(self, stream: str) -> str:
        return ".".join(quote_ident(p) for p in (self.database, self.stream_schema, stream))

    # -- discovery ----------------------------------------------------------

    def discover(self) -> list[StreamTarget]:
        """Resolve each mapped object's kind and refuse ones a stream cannot read."""
        if not self.objects:
            raise SnowflakeStreamError(
                "The mapping has no collection whose source table is in the schema; "
                "there is nothing to read changes from."
            )
        self.targets = self._resolve(self.objects)
        return self.targets

    def _resolve(self, objects: list[str]) -> list[StreamTarget]:
        """Look up each object's kind; refuse a missing or unreadable one."""
        placeholders = ", ".join("%s" for _ in objects)
        rows = self._execute(
            f"SELECT TABLE_NAME, TABLE_TYPE, IS_DYNAMIC "  # noqa: S608
            f"FROM {quote_ident(self.database)}.INFORMATION_SCHEMA.TABLES "
            f"WHERE TABLE_SCHEMA = %s AND TABLE_NAME IN ({placeholders})",
            (self.source_schema, *objects),
        )
        found = {r["TABLE_NAME"]: r for r in rows}
        targets = []
        for obj in objects:
            row = found.get(obj)
            if row is None:
                raise SnowflakeStreamError(
                    f"{self.database}.{self.source_schema}.{obj} is mapped but does not exist "
                    "or is not visible to this role."
                )
            table_type = str(row.get("TABLE_TYPE") or "").upper()
            if str(row.get("IS_DYNAMIC") or "").upper() == "YES":
                kind = KIND_DYNAMIC_TABLE
                self._require_incremental(obj)
            elif table_type == "VIEW":
                kind = KIND_VIEW
            elif table_type == "BASE TABLE":
                kind = KIND_TABLE
            else:
                raise SnowflakeStreamError(
                    f"{obj} is a {table_type.lower()}; Snowflake streams cannot read it."
                )
            changes = obj in self.changes_objects
            targets.append(StreamTarget(
                obj, kind,
                changes_name_for(self.database, self.source_schema, obj) if changes
                else stream_name_for(obj, self.stream_prefix),
                # Snowflake refuses APPEND_ONLY on a dynamic table, as a stream (091942)
                # and as a CHANGES query (091943).
                append_only=(obj in self.handler.transformer.insert_only
                             and kind != KIND_DYNAMIC_TABLE),
                changes=changes,
            ))
        return targets

    def _dynamic_table_info(self, obj: str) -> dict[str, Any]:
        like = obj.replace("\\", "\\\\").replace("'", "''")
        rows = self._execute(
            f"SHOW DYNAMIC TABLES LIKE '{like}' IN SCHEMA "
            f"{quote_ident(self.database)}.{quote_ident(self.source_schema)}"
        )
        # LIKE treats _ and % as wildcards and ignores case; keep the exact name.
        for row in rows:
            if row.get("name") == obj:
                return row
        raise SnowflakeStreamError(f"SHOW DYNAMIC TABLES did not list {obj}.")

    def _require_incremental(self, obj: str) -> None:
        mode = str(self._dynamic_table_info(obj).get("refresh_mode") or "").upper()
        if mode != "INCREMENTAL":
            raise SnowflakeStreamError(
                f"Dynamic table {obj} refreshes in {mode or 'an unknown'} mode. Snowflake "
                "supports streams on a dynamic table only when it refreshes incrementally."
            )

    # -- setup / status -----------------------------------------------------

    def status(self) -> dict[str, dict[str, Any]]:
        """``SHOW STREAMS`` rows for r2g's streams in the stream schema, by name."""
        rows = self._execute(
            f"SHOW STREAMS IN SCHEMA "
            f"{quote_ident(self.database)}.{quote_ident(self.stream_schema)}"
        )
        wanted = {stream_name_for(o, self.stream_prefix) for o in self.objects}
        return {r["name"]: r for r in rows if r.get("name") in wanted}

    def setup(self, *, create: bool = True) -> dict[str, str]:
        """Make sure every target has its stream; return what was done per stream.

        An existing stream of the expected name must read the expected
        object; one that reads something else is an error, never reused.
        """
        targets = self.targets or self.discover()
        existing = self.status()
        outcome: dict[str, str] = {}
        for t in targets:
            if t.changes:
                self._check_change_tracking(t)
                outcome[t.stream_name] = "change tracking on"
                continue
            row = existing.get(t.stream_name)
            if row is not None:
                reads = str(row.get("table_name") or "")
                expected = f"{self.database}.{self.source_schema}.{t.source_object}"
                if reads.replace('"', "").upper() != expected.upper():
                    raise SnowflakeStreamError(
                        f"Stream {t.stream_name} already exists but reads {reads}, "
                        f"not {expected}. Drop it or choose another --stream-prefix."
                    )
                mode = str(row.get("mode") or MODE_DEFAULT).upper()
                if mode != t.mode:
                    # Replacing it would lose the changes since its offset; the
                    # operator decides when that is acceptable (P6.21).
                    if t.append_only:
                        why = "its mapping is insert-only"
                    elif t.kind == KIND_DYNAMIC_TABLE:
                        why = "it is a dynamic table, which Snowflake reads through no other"
                    else:
                        why = "its mapping is not insert-only"
                    raise SnowflakeStreamError(
                        f"Stream {t.stream_name} is {mode}, but r2g reads "
                        f"{t.source_object} through a {t.mode} stream: {why}. Drop it and "
                        "run again to create one; changes made between the drop and the "
                        "new stream are not read, so resync the copy if they matter."
                    )
                outcome[t.stream_name] = "exists"
                continue
            if not create:
                raise SnowflakeStreamError(
                    f"Stream {t.stream_name} does not exist (run without --no-create-streams)."
                )
            self._create_stream(t)
            outcome[t.stream_name] = "created"
            logger.info("snowflake_stream_created", stream=t.stream_name, kind=t.kind,
                        mode=t.mode)
        return outcome

    def _create_stream(self, target: StreamTarget, *, replace: bool = False) -> None:
        verb = "CREATE OR REPLACE STREAM" if replace else "CREATE STREAM IF NOT EXISTS"
        append_only = " APPEND_ONLY = TRUE" if target.append_only else ""
        try:
            self._execute(
                f"{verb} {self._stream_fqn(target.stream_name)} "
                f"ON {target.kind} {self._source_fqn(target.source_object)}{append_only} "
                f"COMMENT = 'r2g change capture'"
            )
        except Exception as err:
            if getattr(err, "sqlstate", None) != _SQLSTATE_INSUFFICIENT_PRIVILEGE:
                raise
            # Suggested, never switched to: a CHANGES query needs the object's change
            # tracking on, which only its owner can turn on (decided 2026-12-19).
            raise SnowflakeStreamError(
                f"This role may not create stream {target.stream_name} on "
                f"{target.source_object}: {' '.join(str(err).split())} If it cannot be "
                f"given CREATE STREAM in {self.database}.{self.stream_schema}, name the "
                "object with "
                f"--changes {target.source_object} to read it with a CHANGES query, "
                "which needs SELECT on it and its change tracking on."
            ) from err

    # -- CHANGES targets ----------------------------------------------------

    def _check_change_tracking(self, target: StreamTarget) -> None:
        """Refuse *target* unless a ``CHANGES`` query can read it now.

        The query itself is the test: for a view it also needs change tracking on
        every table the view reads, which no ``SHOW`` command reports.
        """
        now = self._clock()
        try:
            self._execute(
                f"SELECT 1 FROM {self._source_fqn(target.source_object)} "  # noqa: S608
                f"CHANGES(INFORMATION => {target.mode}) "
                "AT(TIMESTAMP => %s::TIMESTAMP_TZ) LIMIT 0",
                (iso_utc(now),),
            )
        except Exception as err:
            if getattr(err, "errno", None) != _ERR_CHANGE_TRACKING_MISSING:
                raise
            fqn = f"{self.database}.{self.source_schema}.{target.source_object}"
            under = " and on every table it reads" if target.kind == KIND_VIEW else ""
            raise SnowflakeStreamError(
                f"Change tracking is not on for {fqn}{under}, so a CHANGES query cannot "
                f"read it. Its owner can turn it on: ALTER {target.kind} {fqn} SET "
                f"CHANGE_TRACKING = TRUE{under and ', and the same for each table'}. "
                f"Snowflake said: {' '.join(str(err).split())}"
            ) from err

    def _raise_if_history_lost(self, target: StreamTarget, since: str, err: Exception) -> None:
        """Re-raise a failed ``CHANGES`` read as :class:`ChangesHistoryLostError` when
        Snowflake no longer holds the changes since *since*.

        Change tracking turned off is not that: a resync would leave the next query
        failing the same way, so it is refused with what the owner must do.
        """
        errno = getattr(err, "errno", None)
        if errno == _ERR_CHANGE_TRACKING_MISSING:
            self._check_change_tracking(target)  # raises while it is off
        elif errno != _ERR_TIME_TRAVEL_UNAVAILABLE:
            return
        raise ChangesHistoryLostError(target.stream_name, f"since {since}: {err}") from err

    def _consume_changes(self, target: StreamTarget) -> StreamWatermark:
        """Apply *target*'s changes since its high-water mark; return its new watermark.

        The query reads ``CHANGES AT(mark) END(now)``: the difference between the
        object as of the mark and as of ``now``, a commit at the mark excluded and one
        at ``now`` included (observed 2026-12-20), so consecutive cycles neither repeat
        nor skip a change. ``now`` is the server clock read before the query, and is
        the next mark. A first cycle only records the mark, as a new stream begins
        when it is created. Nothing is advanced in Snowflake: a cycle whose changes
        fail to apply keeps the old mark, and reads them again.
        """
        since = (self.recorder.state(target) or {}).get(CHANGES_FIELD)
        now = self._clock()
        through, basis = self._lower_bound(target, now)
        mark = {CHANGES_FIELD: iso_utc(now)}
        if not since:
            logger.info(
                "snowflake_changes_started", target=target.stream_name, since=mark[CHANGES_FIELD],
            )
            return StreamWatermark(through, basis, position=mark)

        cur = self.connection.cursor()
        try:
            try:
                cur.execute(
                    f"SELECT * FROM {self._source_fqn(target.source_object)} "  # noqa: S608
                    f"CHANGES(INFORMATION => {target.mode}) "
                    "AT(TIMESTAMP => %s::TIMESTAMP_TZ) END(TIMESTAMP => %s::TIMESTAMP_TZ)",
                    (since, mark[CHANGES_FIELD]),
                )
            except Exception as err:
                self._raise_if_history_lost(target, since, err)
                raise
            rows = self._fetch_all(cur)
        finally:
            cur.close()

        events = rows_to_events(
            rows, target.source_object,
            list(self.schema.tables[target.source_object].primary_key),
            schema_name=self.source_schema,
        )
        failed_before = self.handler.stats.deltas_failed
        self.handler.handle_transaction(events)
        failed = self.handler.stats.deltas_failed - failed_before
        if failed:
            raise BatchNotAppliedError(
                f"{failed} change(s) to {target.source_object} failed to apply; its "
                f"high-water mark stays at {since} and they will be read again."
            )
        logger.info(
            "snowflake_changes_consumed", target=target.stream_name, rows=len(rows),
            events=len(events), since=since, applied_through=iso_utc(through),
        )
        return StreamWatermark(
            through, basis, events=len(events), rows_read=len(rows), position=mark,
        )

    def _fetch_all(self, cur: Any) -> list[dict[str, Any]]:
        cols = [d[0] for d in (cur.description or [])]
        rows: list[dict[str, Any]] = []
        while True:
            chunk = cur.fetchmany(self.fetch_size)
            if not chunk:
                return rows
            rows.extend(dict(zip(cols, r)) for r in chunk)

    # -- one cycle ----------------------------------------------------------

    def _ensure_sink(self) -> None:
        if self._sink_ready:
            return
        self._execute(
            f"CREATE TEMPORARY TABLE IF NOT EXISTS {quote_ident(OFFSET_SINK)} (CONSUMED INTEGER)"
        )
        self._sink_ready = True

    def _clock(self) -> datetime:
        """The server's clock."""
        now = self._scalar("SELECT CURRENT_TIMESTAMP()")
        if not isinstance(now, datetime) or now.tzinfo is None:
            raise SnowflakeStreamError(f"CURRENT_TIMESTAMP() returned {now!r}, not a zoned time.")
        return now

    def _lower_bound(
        self, target: StreamTarget, now: datetime | None = None,
    ) -> tuple[datetime, str]:
        """A time no later than anything the next read of *target* contains.

        *now* is the server clock, read here unless the caller already has it.
        """
        if now is None:
            now = self._clock()
        if target.kind == KIND_DYNAMIC_TABLE:
            # A dynamic table holds its sources as of its data timestamp, which
            # trails the clock by up to its target lag. Read before the stream,
            # so a refresh landing in between only makes the claim conservative.
            data_ts = self._dynamic_table_info(target.source_object).get("data_timestamp")
            if isinstance(data_ts, datetime) and data_ts.tzinfo is not None:
                if data_ts < now:
                    return data_ts, BASIS_DT_DATA_TIMESTAMP
            else:
                logger.warning(
                    "snowflake_dt_data_timestamp_unreadable",
                    object=target.source_object, value=repr(data_ts),
                )
        return now, BASIS_SERVER_TIME

    def _raise_if_stale(self, target: StreamTarget, err: Exception) -> None:
        """Re-raise a failed stream read as :class:`StreamStaleError` when it is one.

        Detection is by the read failing, never by ``SHOW STREAMS``: its
        ``stale`` column means "may be stale" and is ``true`` for a stream
        that still reads normally (observed on a table with zero retention).

        The error number decides when it is the one r2g knows. Otherwise the
        message's wording does, read without the names in it: an object
        called ``STALE_LEADS`` that is merely missing or not granted is not
        an unreadable stream.
        """
        if getattr(err, "errno", None) != _ERR_STREAM_SOURCE_DROPPED:
            wording = _wording_without_names(str(err), (
                self.database, self.source_schema, self.stream_schema,
                target.source_object, target.stream_name,
            ))
            if not any(marker in wording for marker in _UNREADABLE_WORDING):
                return
        raise StreamStaleError(target.stream_name, str(err)) from err

    def consume(self, target: StreamTarget) -> StreamWatermark:
        """Apply one target's pending changes; return its new watermark."""
        if target.changes:
            return self._consume_changes(target)
        through, basis = self._lower_bound(target)
        stream = self._stream_fqn(target.stream_name)
        try:
            has_data = self._scalar("SELECT SYSTEM$STREAM_HAS_DATA(%s)", (stream,))
        except Exception as err:
            self._raise_if_stale(target, err)
            raise
        if not has_data:
            return StreamWatermark(through, basis)

        self._ensure_sink()
        table_def = self.schema.tables[target.source_object]
        conn = self.connection
        cur = conn.cursor()
        try:
            cur.execute("BEGIN")
            try:
                cur.execute(f"SELECT * FROM {stream}")  # noqa: S608
            except Exception as err:
                self._raise_if_stale(target, err)
                raise
            rows = self._fetch_all(cur)

            events = rows_to_events(
                rows, target.source_object, list(table_def.primary_key),
                schema_name=self.source_schema,
            )
            failed_before = self.handler.stats.deltas_failed
            self.handler.handle_transaction(events)
            failed = self.handler.stats.deltas_failed - failed_before
            if failed:
                raise BatchNotAppliedError(
                    f"{failed} change(s) from {target.stream_name} failed to apply; "
                    "the stream offset was not advanced and they will be read again."
                )

            cur.execute(
                f"INSERT INTO {quote_ident(OFFSET_SINK)} "  # noqa: S608
                f"SELECT 1 FROM {stream} WHERE 0 = 1"
            )
            cur.execute("COMMIT")
        except BaseException:
            try:
                cur.execute("ROLLBACK")
            except Exception as rb_err:  # noqa: BLE001
                logger.warning("snowflake_rollback_failed", error=str(rb_err))
            raise
        finally:
            cur.close()

        logger.info(
            "snowflake_stream_consumed",
            stream=target.stream_name, rows=len(rows), events=len(events),
            applied_through=iso_utc(through),
        )
        return StreamWatermark(through, basis, events=len(events), rows_read=len(rows))

    # -- recovery -----------------------------------------------------------

    def recover(self, target: StreamTarget, reason: str = "") -> StreamWatermark:
        """Recreate *target*'s stream and resync its object (see module docstring).

        Raises :class:`BatchNotAppliedError` if any write failed, leaving the
        resync pending so the next cycle runs it again, and
        :class:`StreamStaleError` before touching anything when a resync
        would not bring the copy up to date (:meth:`_why_not_recoverable`).
        """
        refusal = self._why_not_recoverable(target)
        if refusal:
            raise self._lost(target, reason, not_recovered=refusal)
        logger.warning(
            "snowflake_stream_recovering", stream=target.stream_name, reason=reason,
        )
        if self._pending is None:
            self._pending = set()
        self.recorder.mark_resync_pending(target, reason)
        self._pending.add(target.stream_name)

        fresh = self._resolve([target.source_object])[0]
        at: datetime | None = None
        if fresh.changes:
            # No stream to recreate. The snapshot is read as of the new high-water
            # mark (Time Travel), so the next CHANGES query starts exactly where it ends.
            self._check_change_tracking(fresh)
            at = self._clock()
        else:
            self._create_stream(fresh, replace=True)
        self.targets = [fresh if t.stream_name == fresh.stream_name else t for t in self.targets]

        through, basis = self._lower_bound(fresh, at)
        read = self._resync(fresh, at=at)
        rows_read = read.rows_read
        swept, not_swept = self._sweep(fresh.source_object, read.written, read.rows_to_write)

        self._pending.discard(fresh.stream_name)
        logger.info(
            "snowflake_stream_recovered",
            stream=fresh.stream_name, rows=rows_read, swept=swept,
            not_swept=not_swept, applied_through=iso_utc(through),
        )
        return StreamWatermark(
            through, basis, events=rows_read, rows_read=rows_read,
            resynced=True, swept=swept, not_swept=not_swept,
            position={CHANGES_FIELD: iso_utc(at)} if at is not None else {},
        )

    def _lost(self, target: StreamTarget, detail: str, *, not_recovered: str = "") -> StreamStaleError:
        """The error for *target* reading nothing from where it stopped."""
        cls = ChangesHistoryLostError if target.changes else StreamStaleError
        return cls(target.stream_name, detail, not_recovered=not_recovered)

    def _why_not_recoverable(self, target: StreamTarget) -> str:
        """Why a resync of *target* would not bring the copy up to date ("" if it
        would); see :func:`~r2g.cdc.polled_capture.why_not_resyncable`."""
        return why_not_resyncable(self.handler, self.schema, target.source_object)

    def _resync(self, target: StreamTarget, *, at: datetime | None = None) -> ResyncRows:
        """Apply every current row of *target* as an insert, or every row as of *at*.

        Returns the rows read, those the mapping soft-deletes and, per collection,
        the keys written.
        """
        obj = target.source_object
        failed_before = self.handler.stats.deltas_failed
        cur = self.connection.cursor()
        try:
            if at is None:
                cur.execute(f"SELECT * FROM {self._source_fqn(obj)}")  # noqa: S608
            else:
                cur.execute(
                    f"SELECT * FROM {self._source_fqn(obj)} "  # noqa: S608
                    "AT(TIMESTAMP => %s::TIMESTAMP_TZ)", (iso_utc(at),),
                )
            cols = [d[0] for d in (cur.description or [])]

            def rows() -> Iterator[dict[str, Any]]:
                while True:
                    chunk = cur.fetchmany(self.fetch_size)
                    if not chunk:
                        return
                    for values in chunk:
                        yield dict(zip(cols, values))

            read = apply_rows_as_inserts(
                self.handler, obj, self.source_schema, rows(),
            )
        finally:
            cur.close()
        failed = self.handler.stats.deltas_failed - failed_before
        if failed:
            raise BatchNotAppliedError(
                f"{failed} write(s) failed resyncing {obj}"
                + ("" if target.changes else f" after recreating {target.stream_name}")
                + "; the resync stays pending and runs again next cycle."
            )
        return read

    def _sweep(
        self, obj: str, written: dict[str, set[str]], rows_to_write: int,
    ) -> tuple[int, list[str]]:
        """Delete what *obj* owns but its current rows no longer produce
        (:func:`~r2g.cdc.polled_capture.sweep_owned`), raising this module's errors.

        Returns the number deleted and the collections left unswept, each
        with its reason.
        """
        try:
            return sweep_owned(
                self.handler, obj, written, rows_to_write, not_swept_event=NOT_SWEPT_EVENT,
            )
        except polled_capture.BatchNotAppliedError as err:
            raise BatchNotAppliedError(str(err)) from None
        except ChangeCaptureError as err:
            raise SnowflakeStreamError(str(err)) from None

    def poll_once(self) -> CycleResult:
        """Consume every stream once, then record watermarks and freshness.

        A stream that can no longer be read is recovered when
        ``recover_streams`` is on; a resync left unfinished by an earlier
        cycle or run is resumed before the stream is read again.
        """
        targets = self.targets or self.discover()
        self.recorder.settle_mapping_hashes()  # before any stream is read
        if self._pending is None:
            self._pending = self.recorder.pending_resyncs(targets)
        result = CycleResult()
        errors: list[ChangeCaptureError] = []
        for t in list(targets):
            try:
                result.watermarks[t.stream_name] = self._cycle(t)
            except ChangeCaptureError as err:  # SnowflakeStreamError, or a shared class
                logger.error("snowflake_stream_cycle_failed", stream=t.stream_name, error=str(err))
                errors.append(err)
        result.collections_stamped = self.recorder.record(self.targets, result.watermarks)
        if errors:
            # Other streams' progress is recorded above. A batch that failed to
            # apply is read again next cycle, so it is reported only when
            # nothing else went wrong: the caller retries on it, and must not
            # miss a stream that no retry can read.
            raise next(
                (e for e in errors if not isinstance(e, polled_capture.BatchNotAppliedError)),
                errors[0],
            )
        return result

    def _cycle(self, target: StreamTarget) -> StreamWatermark:
        assert self._pending is not None
        if target.stream_name in self._pending:
            if not self.recover_streams:
                raise self._lost(target, "an earlier run left its resync unfinished")
            return self.recover(target, "resuming an unfinished resync")
        try:
            return self.consume(target)
        except StreamStaleError as err:
            if not self.recover_streams:
                raise
            return self.recover(target, err.detail or str(err))

    # -- loop ---------------------------------------------------------------

    def run(self, *, once: bool = False) -> None:
        """Poll until stopped (SIGINT/SIGTERM or :meth:`stop`), or one cycle with ``once``.

        A batch that failed to apply is retried next cycle (a pending resync
        included); an unreadable stream with recovery off, or any other
        change-capture error, stops the run; anything else is logged and the
        connection is closed so the next cycle reconnects
        (:class:`~r2g.cdc.polled_capture.CycleLoop`).
        """
        self._loop.run(once=once)

    def stop(self) -> None:
        self._loop.stop()
