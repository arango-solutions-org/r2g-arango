"""Delta Lake change capture (PRD P6.19, r2g-arango#145).

Keeps an ArangoDB copy current from Delta tables through their change data feed, read
with a :class:`~r2g.cdc.delta_lake.DeltaTableReader`. The tables live under one root
(a directory, ``s3://…``, ``abfss://…``); mapped table ``T`` is read from ``<root>/T``.
Each poll cycle, per table:

1. Read r2g's clock, then list the table's latest version. The clock is what the
   cycle's watermark claims: every change committed before it is at or below that
   version. A table nobody writes to stays fresh.
2. A table whose change data feed is off is refused by name.
3. **First sync** (no cursor yet), or a resync an earlier cycle left unfinished: take
   a snapshot at the latest version, apply every row as an insert, and delete what the
   table owns that no row produced (:func:`~r2g.cdc.polled_capture.sweep_owned`), so a
   copy loaded earlier by ``r2g stream`` loses rows deleted since. The cursor is then
   that version.
4. **Later cycles**: read the feed from the cursor + 1 to the latest version. Within a
   version, ``delete`` and ``update_preimage`` rows remove their key and then
   ``update_postimage`` and ``insert`` rows are written (the reader yields every
   removal of a version before its writes). A version is known to be complete when
   the next version's first changes arrive or the range ends, and the cursor is saved
   then, so a failed write replays only the version it stopped in, and a failed read
   also the version before it (the read may have stopped inside that version); with
   the default ``source_wins`` policy a replay is harmless.
5. When the feed cannot serve the range (history vacuumed or its log cleaned up, a
   version written with the feed off) or the table was recreated (its Delta table id
   changed, or the cursor is ahead of its latest version), the table is resynced as
   in 3, unless ``recover`` is off.

A table that fails does not hold back the others: they are applied and stamped, and
the failure is raised after the cycle. A table that cannot be read, or has gone
missing since discovery, is read again next cycle.

The cursor and the table's id live in the table's state document in
``_r2g_cdc_streams`` (``cursor_version``, ``table_id``), named by the table's
location under the resolved root (:func:`resolve_root`); freshness stamps go to
``_cdf_ingest`` exactly as Snowflake change capture writes them
(:class:`~r2g.cdc.polled_capture.FreshnessRecorder`). Given an R2RML (``cdc-start
--r2rml``), the run is checked against it before any table is read, and a collection
whose stamp already carries its SHA-256 keeps it (r2g-arango#144, as for Snowflake).
Unlike Snowflake capture, the run also grants it to a covered collection when the one
table writing it is resynced from a snapshot, as a first sync is: no r2g load reads a
Delta table, and that resync rewrites every row through the checked mapping and
deletes everything else in the collection, replacing it whole as ``r2g stream
--r2rml`` does. A collection another table also writes, and the shared collections of
the LPG layout, are never granted: a resync cannot remove what another writer left
there (:func:`~r2g.cdc.polled_capture.collections_replaced_by_resync`).

``r2g cdc-start --source <delta source>`` runs this listener. Not built yet: reading a
table's schema for the mapping, and the Databricks SQL backend.
"""

from __future__ import annotations

import os
import re
from collections.abc import Iterable, Iterator
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Callable, Mapping
from urllib.parse import unquote, urlsplit

from r2g.cdc.delta_lake import (
    CHANGE_DELETE,
    CHANGE_INSERT,
    CHANGE_POSTIMAGE,
    CHANGE_PREIMAGE,
    DEFAULT_BATCH_SIZE,
    ChangeFeedUnavailable,
    DeltaChange,
    DeltaReadError,
    DeltaRsReader,
    DeltaTableInfo,
    DeltaTableMissing,
    DeltaTableReader,
    shown_location,
)
from r2g.cdc.handler import CDCHandler
from r2g.cdc.models import ChangeEvent, ChangeOperation
from r2g.cdc.polled_capture import (
    BatchNotAppliedError,
    ChangeCaptureError,
    CycleLoop,
    CycleResult,
    FreshnessRecorder,
    StreamWatermark,
    apply_rows_as_inserts,
    captured_objects,
    collections_replaced_by_resync,
    plan_r2rml,
    sweep_owned,
    why_not_resyncable,
)
from r2g.config import selected_keys
from r2g.env_refs import with_text
from r2g.log import get_logger
from r2g.mapping_provenance import Coverage, R2RMLReference
from r2g.types import MappingConfig, Schema

logger = get_logger(__name__)

KIND_DELTA_TABLE = "DELTA TABLE"
#: The watermark's basis: r2g's clock, read before the table's latest version is listed.
BASIS_READER_CLOCK = "reader_clock_before_listing"
#: The state-document field holding the last version applied.
CURSOR_FIELD = "cursor_version"
#: The state-document field holding the Delta table id the cursor belongs to.
TABLE_ID_FIELD = "table_id"
WRITTEN_BY = "r2g cdc-start (Delta Lake)"
LOG_PREFIX = "delta_cdc"
#: Logged for each collection a resync leaves unswept (shared with another table).
NOT_SWEPT_EVENT = f"{LOG_PREFIX}_resync_not_swept"
DEFAULT_POLL_SECONDS = 60.0
#: ``ChangeEvent.schema_name`` for Delta rows; a Delta table has no SQL schema.
EVENT_SCHEMA = "delta"

_REMOVALS = frozenset({CHANGE_DELETE, CHANGE_PREIMAGE})
_WRITES = frozenset({CHANGE_POSTIMAGE, CHANGE_INSERT})
#: What an insert-only table does not carry (P6.21): every change but an insert.
_NOT_INSERTS = _REMOVALS | {CHANGE_POSTIMAGE}


class DeltaCaptureError(ChangeCaptureError):
    """A Delta table cannot be kept current as configured; the run stops naming it."""


class TableReadFailed(BatchNotAppliedError):
    """Reading a table failed for a reason other than lost history (an object-store
    error, a corrupt file). Nothing past the saved cursor was recorded; the next cycle
    reads it again."""


@dataclass(frozen=True)
class DeltaTarget:
    """One mapped table and the Delta table it is read from."""

    source_object: str
    location: str
    kind: str = KIND_DELTA_TABLE

    @property
    def stream_name(self) -> str:
        """The name the table's state is kept under: its location."""
        return str(self.location)

    @property
    def shown(self) -> str:
        """Its location with any credential masked, for errors, logs and the CLI."""
        return shown_location(self.location)


#: Schemes that never name a local directory, even with a slash missing.
_OBJECT_STORES = frozenset({
    "s3", "s3a", "s3n", "r2", "gs", "gcs", "az", "azure", "adl", "abfs", "abfss", "wasb",
    "wasbs", "hdfs", "http", "https",
})

#: A scheme and its slashes, however mistyped (``s3//``, ``s3 ://``, ``s3:///``).
_SCHEME_RE = re.compile(r"^[A-Za-z][\w+.\-]*\s*(?::[/\\]+|//)")
#: ``user:secret@``: a colon that is not a port's or a time's, then an ``@``.
_USERINFO_RE = re.compile(r":(?!\d{1,5}[/:])[^@]*@", re.DOTALL)

_CREDENTIAL_IN_ROOT = (
    "The Delta root holds a credential or a query. Give the location alone; "
    "object-store credentials are read from the environment "
    "(AWS_* for S3, AZURE_STORAGE_* for Azure)."
)


def resolve_root(root: str) -> str:
    """The root a listener reads under, spelled one way, since it names each table's state.

    A local root becomes the directory's real path (``~`` expanded, ``//`` and ``.``
    removed, a relative path resolved against the working directory, symbolic links
    resolved), and a ``file://`` URL becomes that path, so every spelling of one
    directory keeps one cursor. An
    object-store URL (``s3://``, ``abfss://``, …) is kept as written, less a trailing
    ``/``: changing how it is written starts a fresh first sync.

    A root whose ``$VAR`` references were filled in is shown as it was written and its
    values are masked in errors, but the state's name holds the location itself.

    Raises:
        DeltaCaptureError: the root is empty, a ``file://`` URL names a host, or an
            object-store URL holds a credential or a query or is mistyped.
    """
    text = root.strip()
    if not text:
        raise DeltaCaptureError("The Delta source has no root location.")
    parts = urlsplit(text)
    # The location names the table's state in ArangoDB, so nothing secret may be in it.
    holds_userinfo = _USERINFO_RE.search(_SCHEME_RE.sub("", text)) is not None
    if parts.scheme.lower() == "file":
        if parts.netloc not in ("", "localhost"):
            raise DeltaCaptureError(
                f"The Delta root {shown_location(root)!r} names a host; a file:// root must "
                "be a local path, such as file:///data/lake."
            )
        text = unquote(parts.path)
    elif "://" in text:
        user, at, _ = parts.netloc.rpartition("@")
        # A secret may hold an unencoded "/", which ends the host before the "@".
        split_secret = (":" in parts.netloc and "@" in parts.path
                        and parts.scheme.lower() != "hdfs")  # it has a port
        container = parts.scheme.lower() in ("abfs", "abfss", "wasb", "wasbs")
        if (holds_userinfo or (at and (":" in user or not container)) or split_secret
                or parts.query or parts.fragment):
            raise DeltaCaptureError(_CREDENTIAL_IN_ROOT)
        if not parts.scheme:
            raise DeltaCaptureError(
                "The Delta root is not a location r2g can read: what comes before :// is not "
                "a scheme, such as s3."
            )
        return with_text(root, text.rstrip("/") or text, written=_written(root).rstrip("/"))
    elif os.path.isdir(os.path.expanduser(text)):
        pass  # a local directory, whatever its name looks like
    elif holds_userinfo:
        raise DeltaCaptureError(_CREDENTIAL_IN_ROOT)
    elif parts.scheme.lower() in _OBJECT_STORES:
        raise DeltaCaptureError(
            f"The Delta root is not a location r2g can read: write {parts.scheme.lower()}:// "
            "with two slashes."
        )
    path = os.path.realpath(os.path.expanduser(text))
    # The real path may spell a filled-in value otherwise, so all of it is masked.
    return with_text(root, path, written=_written(root), values=(path,))


def _written(root: str) -> str:
    return getattr(root, "written", root).strip()


def table_location(root: str, table: str) -> str:
    """Where mapped table *table* is read from under *root*: ``<root>/<table>``.

    Refuses a table name that is not one path segment, so a mapping cannot read
    outside the root it was given.
    """
    if not root.strip():
        raise DeltaCaptureError("The Delta source has no root location.")
    if not table or table in (".", "..") or any(c in table for c in ("/", "\\", "\0")):
        raise DeltaCaptureError(
            f"Table {table!r} cannot be read under a Delta root: its name is not one "
            "path segment."
        )
    return with_text(
        root, f"{root.rstrip('/')}/{table}", written=f"{_written(root).rstrip('/')}/{table}",
    )


def changes_to_events(
    changes: Iterable[DeltaChange], table: str, *, insert_only: bool = False,
) -> list[ChangeEvent]:
    """Turn one version's feed rows into events, removals before writes.

    ``delete`` and ``update_preimage`` become DELETE events on the old row;
    ``update_postimage`` and ``insert`` become INSERT events, which ``source_wins``
    applies as upserts. A preimage is never paired with its postimage (the feed does
    not say which belongs to which), so an update that changes a row's key removes the
    old document, and one that keeps it rewrites it.

    With *insert_only* (P6.21) only ``insert`` rows become events: the feed reports an
    update as a preimage and a postimage, and an insert-only table carries no update.
    """
    removals: list[ChangeEvent] = []
    writes: list[ChangeEvent] = []
    for change in changes:
        if insert_only and change.change_type in _NOT_INSERTS:
            continue
        if change.change_type in _REMOVALS:
            removals.append(ChangeEvent(
                operation=ChangeOperation.DELETE, schema_name=EVENT_SCHEMA,
                table_name=table, old_row=change.row,
            ))
        elif change.change_type in _WRITES:
            writes.append(ChangeEvent(
                operation=ChangeOperation.INSERT, schema_name=EVENT_SCHEMA,
                table_name=table, new_row=change.row,
            ))
        else:
            raise DeltaCaptureError(
                f"Unexpected change type {change.change_type!r} reading {table}"
            )
    return removals + writes


def _position(version: int, info: DeltaTableInfo) -> dict[str, Any]:
    """A table's saved position: the version applied, and the table it belongs to."""
    return {CURSOR_FIELD: version, TABLE_ID_FIELD: info.table_id}


def _raise_order(err: Exception) -> int:
    """Which of a cycle's table errors :meth:`DeltaLakeListener.poll_once` raises:
    the lowest; ties go to the first table."""
    if isinstance(err, BatchNotAppliedError):
        return 2
    if isinstance(err, ChangeCaptureError):
        return 0
    return 1


class DeltaLakeListener:
    """Keeps an ArangoDB copy current from Delta tables (see module docstring).

    ``schema`` and ``mapping`` are the ones the copy was loaded with; one Delta table
    is read per mapped table present in ``schema``, less those ``include_tables`` and
    ``exclude_tables`` leave out, at ``<root>/<table>``. With
    ``r2rml``, the run is checked against it here, before any table is read
    (:func:`~r2g.cdc.polled_capture.plan_r2rml`; a mismatch raises
    :class:`~r2g.mapping_provenance.MappingProvenanceError`).
    """

    def __init__(
        self,
        root: str,
        handler: CDCHandler,
        schema: Schema,
        mapping: MappingConfig,
        *,
        reader: DeltaTableReader | None = None,
        storage_options: Mapping[str, str] | None = None,
        poll_interval: float = DEFAULT_POLL_SECONDS,
        batch_size: int = DEFAULT_BATCH_SIZE,
        recover: bool = True,
        recorder: FreshnessRecorder | None = None,
        clock: Callable[[], datetime] | None = None,
        r2rml: R2RMLReference | None = None,
        include_tables: Iterable[str] | None = None,
        exclude_tables: Iterable[str] | None = None,
    ) -> None:
        if handler.temporal:
            raise DeltaCaptureError(
                "Delta Lake change capture does not write temporal versions yet: every "
                "update is a remove and a write, which would end each entity's history. "
                "Run it without --temporal."
            )
        #: The root as resolved (:func:`resolve_root`); each table's state is named under it.
        self.root = resolve_root(root)
        self.handler = handler
        self.schema = schema
        self.mapping = mapping
        self.reader: DeltaTableReader = reader or DeltaRsReader(storage_options)
        self.batch_size = max(1, batch_size)
        self.recover = recover
        self._clock = clock or (lambda: datetime.now(timezone.utc))

        #: What this run reads; the tables a filter leaves out are not opened (P6.23).
        self.objects = captured_objects(
            schema, mapping, include=include_tables, exclude=exclude_tables,
        )
        collections_by_object = {
            obj: handler.transformer.collections_for_table(obj) for obj in self.objects
        }
        #: With ``r2rml``: what it covers, and the physical collections whose every
        #: writer it covers (r2g-arango#144). Which of those keep the hash is settled
        #: at the first poll.
        self.coverage: Coverage | None = None
        self.hashed: frozenset[str] = frozenset()
        if r2rml is not None:
            self.coverage, self.hashed, _ = plan_r2rml(
                schema, mapping, r2rml, log_prefix=LOG_PREFIX, objects=self.objects,
            )
        self.recorder = recorder or FreshnessRecorder(
            handler.writer.db, collections_by_object,
            mapping_sha256=r2rml.sha256 if r2rml is not None else None,
            hashed=self.hashed, written_by=WRITTEN_BY, log_prefix=LOG_PREFIX,
            # No load reads a Delta table, so a resync that replaces a collection
            # whole is the checked load for it (decided 2026-12-08).
            grant_on_resync=collections_replaced_by_resync(handler, self.objects),
        )
        self.targets: list[DeltaTarget] = []
        self._loop = CycleLoop(
            lambda: self.poll_once(), lambda: self.close(),
            poll_interval=poll_interval, log_prefix=LOG_PREFIX,
            retry=(BatchNotAppliedError,),
        )

    @property
    def poll_interval(self) -> float:
        """Seconds between cycle starts; a change takes effect from the next cycle."""
        return self._loop.poll_interval

    @poll_interval.setter
    def poll_interval(self, seconds: float) -> None:
        self._loop.poll_interval = seconds

    def close(self) -> None:
        self.reader.close()

    # -- discovery ----------------------------------------------------------

    def discover(self) -> list[DeltaTarget]:
        """Name each mapped table's location and refuse the tables that cannot be kept.

        Refused by name: a table with neither a primary key in the schema nor a
        selected identity (``key_fields``) in the mapping, a location with no Delta
        table, and a table whose change data feed is off.
        """
        if not self.objects:
            raise DeltaCaptureError(
                "The mapping names no table present in the schema; nothing to read."
            )
        keyed = selected_keys(self.mapping)
        unkeyed = [
            obj for obj in self.objects
            if not self.schema.tables[obj].primary_key and obj not in keyed
        ]
        if unkeyed:
            raise DeltaCaptureError(
                f"{', '.join(unkeyed)} {'has' if len(unkeyed) == 1 else 'have'} no primary "
                "key in the schema and no key_fields in the mapping. A Delta table declares "
                "no key, so give one in the schema; without it a delete cannot find its "
                "document."
            )
        targets = [DeltaTarget(obj, table_location(self.root, obj)) for obj in self.objects]
        for t in targets:
            self._describe(t, discovering=True)
        self.targets = targets
        return targets

    def _describe(self, target: DeltaTarget, *, discovering: bool = False) -> DeltaTableInfo:
        """The table's latest version; a missing table is refused at discovery and,
        once discovered, read again next cycle (it may be between a drop and a
        rewrite)."""
        try:
            info = self.reader.describe(target.location)
        except DeltaTableMissing as err:
            if discovering:
                raise DeltaCaptureError(
                    f"{target.source_object}: no Delta table at {target.shown} ({err})"
                ) from None
            raise TableReadFailed(
                f"{target.source_object}: the Delta table at {target.shown} is gone; "
                f"nothing was applied and it is looked for again next cycle. {err}"
            ) from None
        except DeltaReadError as err:
            raise TableReadFailed(
                f"{target.source_object}: cannot read the Delta table at "
                f"{target.shown}; nothing was applied. {err}"
            ) from None
        if not info.change_feed_enabled:
            raise DeltaCaptureError(
                f"{target.source_object}: the Delta table at {target.shown} does not have "
                "delta.enableChangeDataFeed set, so its changes cannot be read. Set it with "
                "ALTER TABLE … SET TBLPROPERTIES (delta.enableChangeDataFeed = true) and "
                "reload the table."
            )
        return info

    # -- cycle --------------------------------------------------------------

    def poll_once(self) -> CycleResult:
        """Bring every table up to its latest version, then record watermarks and stamps.

        A table that fails, with any error, does not stop the others; its collections
        keep their previous stamp. Raised afterwards, in this order of preference: an
        error that needs an operator (a :class:`ChangeCaptureError` the next cycle
        cannot clear), then an unexpected error (the loop logs it and reconnects),
        then a failure the next cycle retries.
        """
        targets = self.targets or self.discover()
        self.recorder.settle_mapping_hashes()  # before any table is read
        result = CycleResult()
        errors: list[Exception] = []
        for t in targets:
            try:
                result.watermarks[t.stream_name] = self._cycle(t)
            except Exception as err:  # noqa: BLE001 - one table must not stop the others
                logger.error(
                    "delta_cdc_table_cycle_failed", table=t.source_object,
                    location=t.shown, error=str(err), error_type=type(err).__name__,
                )
                errors.append(err)
        result.collections_stamped = self.recorder.record(targets, result.watermarks)
        if errors:
            raise min(errors, key=_raise_order)
        return result

    def _cycle(self, target: DeltaTarget) -> StreamWatermark:
        state = self.recorder.state(target) or {}
        through = self._clock()
        info = self._describe(target)
        cursor = state.get(CURSOR_FIELD)

        if state.get("resync_pending"):
            return self.resync(target, info, through, "resuming an unfinished resync")
        if cursor is None:
            return self.resync(target, info, through, "first sync")
        if not isinstance(cursor, int) or isinstance(cursor, bool):
            raise DeltaCaptureError(
                f"{target.source_object}: its state document holds {CURSOR_FIELD}="
                f"{cursor!r}, not a version number."
            )
        stored_id = state.get(TABLE_ID_FIELD)
        if stored_id and info.table_id and stored_id != info.table_id:
            return self._lost(
                target, info, through,
                f"the table was recreated: its Delta table id is {info.table_id}, "
                f"not {stored_id}, the one version {cursor} belongs to",
            )
        if cursor > info.version:
            return self._lost(
                target, info, through,
                f"the cursor (version {cursor}) is ahead of the table's latest version "
                f"({info.version}); the table was recreated",
            )
        if cursor < info.version:
            try:
                events, rows = self._apply_versions(target, cursor, info)
            except ChangeFeedUnavailable as err:
                return self._lost(target, info, through, str(err))
        else:
            events = rows = 0
        return StreamWatermark(
            through, BASIS_READER_CLOCK, events=events, rows_read=rows,
            position=_position(info.version, info),
        )

    def _apply_versions(
        self, target: DeltaTarget, cursor: int, info: DeltaTableInfo,
    ) -> tuple[int, int]:
        """Apply versions ``cursor + 1 .. info.version``, saving the cursor once each
        one is known to be complete.

        Returns the events applied and the feed rows read.
        """
        obj = target.source_object
        latest = info.version
        saved = cursor
        events = rows = 0
        batches = self.reader.read_changes(
            target.location, cursor + 1, latest, batch_size=self.batch_size,
        )
        while True:
            try:
                batch = next(batches, None)
            except ChangeFeedUnavailable:
                raise
            except DeltaReadError as err:
                raise TableReadFailed(
                    f"{obj}: reading the changes after version {saved} failed; they are "
                    f"read again next cycle. {err}"
                ) from None
            if batch is None:
                break
            if not batch:
                continue
            version = batch[0].commit_version
            if version - 1 > saved:
                # Every version below this one is applied (a version with no row
                # changes, such as OPTIMIZE, yields no batch at all).
                self._save_cursor(target, version - 1, info)
                saved = version - 1
            failed_before = self.handler.stats.deltas_failed
            insert_only = obj in self.handler.transformer.insert_only
            if insert_only:
                # One per update or delete, as the handler counts them: an update is a
                # preimage and a postimage, so its preimage counts it.
                self.handler.stats.insert_only_skipped += sum(
                    1 for c in batch if c.change_type in _REMOVALS)
            for event in changes_to_events(batch, obj, insert_only=insert_only):
                self.handler.handle_event(event)
            events += len(batch)
            rows += len(batch)
            failed = self.handler.stats.deltas_failed - failed_before
            if failed:
                raise BatchNotAppliedError(
                    f"{failed} change(s) of {obj} version {version} failed to apply; the "
                    f"cursor stays at version {saved} and they are read again next cycle."
                )
        if latest > saved:
            self._save_cursor(target, latest, info)
        logger.info(
            "delta_cdc_versions_applied", table=obj, location=target.shown,
            first=cursor + 1, last=latest, rows=rows,
        )
        return events, rows

    def _save_cursor(self, target: DeltaTarget, version: int, info: DeltaTableInfo) -> None:
        self.recorder.save_position(target, _position(version, info))

    # -- resync -------------------------------------------------------------

    def _lost(
        self, target: DeltaTarget, info: DeltaTableInfo, through: datetime, reason: str,
    ) -> StreamWatermark:
        if not self.recover:
            raise DeltaCaptureError(
                f"{target.source_object}: the change feed at {target.shown} cannot serve "
                f"the changes since the last cycle ({reason}). It is not resynced: recovery "
                "is off. Reload the table's collections."
            )
        return self.resync(target, info, through, reason)

    def resync(
        self, target: DeltaTarget, info: DeltaTableInfo, through: datetime, reason: str,
    ) -> StreamWatermark:
        """Apply a snapshot of *target* at ``info.version`` and sweep what it lacks.

        Marked pending first, so a failure anywhere below is resumed next cycle instead
        of reading on from a copy that is missing changes. Refused, naming the table,
        where a resync would not bring the copy up to date
        (:func:`~r2g.cdc.polled_capture.why_not_resyncable`).
        """
        obj = target.source_object
        refusal = why_not_resyncable(
            self.handler, self.schema, obj, key_fields=selected_keys(self.mapping).get(obj),
        )
        if refusal:
            raise DeltaCaptureError(
                f"{obj}: its copy must be rebuilt from a snapshot ({reason}), but {refusal}"
            )
        logger.warning(
            "delta_cdc_resyncing", table=obj, location=target.shown,
            version=info.version, reason=reason,
        )
        self.recorder.mark_resync_pending(target, reason)

        failed_before = self.handler.stats.deltas_failed
        try:
            read = apply_rows_as_inserts(
                self.handler, obj, EVENT_SCHEMA, self._snapshot_rows(target, info.version),
            )
        except DeltaReadError as err:
            raise TableReadFailed(
                f"{obj}: reading the snapshot at version {info.version} failed; the resync "
                f"stays pending and runs again next cycle. {err}"
            ) from None
        failed = self.handler.stats.deltas_failed - failed_before
        if failed:
            raise BatchNotAppliedError(
                f"{failed} write(s) failed resyncing {obj} from version {info.version}; the "
                "resync stays pending and runs again next cycle."
            )
        rows_read = read.rows_read
        swept, not_swept = sweep_owned(
            self.handler, obj, read.written, read.rows_to_write,
            not_swept_event=NOT_SWEPT_EVENT,
        )
        self._save_cursor(target, info.version, info)
        logger.info(
            "delta_cdc_resynced", table=obj, location=target.shown,
            version=info.version, rows=rows_read, swept=swept, not_swept=not_swept,
        )
        return StreamWatermark(
            through, BASIS_READER_CLOCK, events=rows_read, rows_read=rows_read,
            resynced=True, swept=swept, not_swept=not_swept,
            position=_position(info.version, info),
        )

    def _snapshot_rows(self, target: DeltaTarget, version: int) -> Iterator[dict[str, Any]]:
        for batch in self.reader.read_snapshot(
            target.location, version, batch_size=self.batch_size,
        ):
            yield from batch

    # -- loop ---------------------------------------------------------------

    def run(self, *, once: bool = False) -> None:
        """Poll until stopped (SIGINT/SIGTERM or :meth:`stop`), or one cycle with ``once``.

        A batch that failed to apply, or a table that could not be read or has gone
        missing, is retried next cycle; a refused table stops the run naming it; any
        other error is logged and the reader reopened.
        """
        self._loop.run(once=once)

    def stop(self) -> None:
        self._loop.stop()
