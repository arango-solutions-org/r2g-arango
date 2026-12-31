"""What every polled change-capture listener shares (PRD P6.16, P6.19).

A polled listener (Snowflake streams, Delta Lake's change data feed) reads a source's
changes in cycles, applies them through :class:`~r2g.cdc.handler.CDCHandler`, and after
each cycle records how far it got. This module holds the parts that do not depend on
the source:

* **Watermarks and freshness.** :class:`FreshnessRecorder` writes per-target state to
  :data:`STREAM_STATE_COLLECTION` and per-collection freshness stamps to
  ``_cdf_ingest`` (:data:`r2g.freshness.FRESHNESS_COLLECTION`), the oldest watermark
  among the targets that write a collection, and keeps or removes the mapping
  fingerprint an R2RML-checked load left there (r2g-arango#144).
* **The poll loop.** :class:`CycleLoop` runs a listener's cycles until SIGINT or
  SIGTERM, retrying the failures that the next cycle can recover from and stopping on
  the ones it cannot.
* **Resync.** When a source can no longer serve its changes, a listener applies every
  current row as an insert (:func:`apply_rows_as_inserts`) and then deletes what the
  object owns that no current row produced (:func:`sweep_owned`).
  :func:`why_not_resyncable` names the configurations in which that would not bring
  the copy up to date.

The source-specific parts (how changes are read, what a lost history looks like, what
time a watermark claims) stay in each listener's module.
"""

from __future__ import annotations

import hashlib
import re
import signal
import time
from collections.abc import Callable, Iterable, Sequence
from collections.abc import Set as AbstractSet
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, NamedTuple, Protocol, cast

from r2g.cdc.conflict import ConflictPolicy
from r2g.cdc.delta_transformer import DeltaTransformer
from r2g.cdc.handler import CDCHandler
from r2g.cdc.models import ArangoDelta, ArangoOperation, ChangeEvent, ChangeOperation
from r2g.freshness import FRESHNESS_COLLECTION, ensure_system_collection, strip_fingerprints
from r2g.log import get_logger
from r2g.mapping_provenance import (
    Coverage,
    R2RMLReference,
    check_coverage,
    hashed_collections,
)
from r2g.types import MappingConfig, Schema

logger = get_logger(__name__)


#: Per-collection freshness goes to ``FRESHNESS_COLLECTION`` (``r2g.freshness``):
#: ``{_key: <collection>, ingested_at: <ISO time>}``, read by contextual-data-fabric
#: (``cdf.adapters.arango.INGEST_COLLECTION``). A system collection, so schema
#: analyzers skip it and it never becomes a concept in a reverse-engineered CSI.

#: Per-stream watermark and the counts of its last cycle.
STREAM_STATE_COLLECTION = "_r2g_cdc_streams"

#: The longest ``_key`` ArangoDB accepts, in bytes.
ARANGO_MAX_KEY_LENGTH = 254

#: The characters a stream's state key keeps from the stream's name: those
#: ArangoDB accepts in a key, less ``%``. python-arango puts a key into the
#: request path as it is, and the server reads ``%20`` there as a space, so a
#: document with a percent-encoded key can be written but not then read,
#: replaced or deleted by that key.
_STATE_KEY_KEEPS = "A-Za-z0-9_\\-:.@()+,=;$!*'"
_STATE_KEY_PLAIN = re.compile(f"[{_STATE_KEY_KEEPS}]+")
_STATE_KEY_OTHER = re.compile(f"[^{_STATE_KEY_KEEPS}]")
_STATE_KEY_DIGEST_LENGTH = 16


class ChangeCaptureError(RuntimeError):
    """A polled change-capture listener cannot go on as configured."""


class BatchNotAppliedError(ChangeCaptureError):
    """Some deltas of a batch failed to apply; the listener did not record progress
    past them, so they are read again next cycle."""


class CaptureTarget(Protocol):
    """One mapped source object a listener reads changes of.

    ``stream_name`` is the name the target's state is kept under in
    :data:`STREAM_STATE_COLLECTION`: the Snowflake stream, or for a source with no
    stream object, a name the listener derives from the object.
    """

    @property
    def source_object(self) -> str: ...

    @property
    def kind(self) -> str: ...

    @property
    def stream_name(self) -> str: ...


@dataclass
class StreamWatermark:
    applied_through: datetime
    basis: str
    events: int = 0
    rows_read: int = 0
    #: This cycle recreated the stream and resynced the object.
    resynced: bool = False
    #: Documents and edges the resync deleted because their rows are gone.
    swept: int = 0
    #: Collections the resync could not sweep, each with the reason.
    not_swept: list[str] = field(default_factory=list)
    #: Where the source is read from next, for a source whose position r2g keeps
    #: (Delta Lake: ``cursor_version``); written into the target's state document.
    #: Empty for a Snowflake stream, whose offset Snowflake keeps.
    position: dict[str, Any] = field(default_factory=dict)


@dataclass
class CycleResult:
    """What one poll cycle did, per stream."""

    watermarks: dict[str, StreamWatermark] = field(default_factory=dict)
    collections_stamped: dict[str, str] = field(default_factory=dict)


def iso_utc(ts: datetime) -> str:
    return ts.astimezone(timezone.utc).isoformat()


class FreshnessRecorder:
    """Writes per-target watermarks and per-collection freshness to ArangoDB."""

    def __init__(
        self,
        db: Any,
        collections_by_object: dict[str, set[str]],
        *,
        mapping_sha256: str | None = None,
        hashed: AbstractSet[str] = frozenset(),
        written_by: str = "r2g change capture",
        log_prefix: str = "cdc",
        grant_on_resync: AbstractSet[str] = frozenset(),
    ) -> None:
        self.db = db
        self.collections_by_object = collections_by_object
        #: ``written_by`` on every freshness stamp this recorder writes.
        self.written_by = written_by
        #: Prefix of this recorder's log events (``<prefix>_mapping_hashes_settled``).
        self.log_prefix = log_prefix
        #: SHA-256 of the R2RML the run was checked against (``--r2rml``), written as
        #: ``mapping_sha256`` on the stamp of each collection in ``hashed``: those whose
        #: every writer the R2RML covers (r2g-arango#144). ``None``: no hash recorded.
        self.mapping_sha256 = mapping_sha256
        self.hashed = frozenset(hashed) if mapping_sha256 is not None else frozenset()
        #: Set by :meth:`settle_mapping_hashes`: the collections whose stamps keep the
        #: hash, the covered ones whose stamps did not already carry it, and the stamps
        #: the hash was removed from.
        self.kept: frozenset[str] = frozenset()
        self.not_granted: frozenset[str] = frozenset()
        self.cleared: frozenset[str] = frozenset()
        self._settled = False
        #: The collections a resync replaces whole, which :meth:`record` grants the
        #: hash to, when covered, in a cycle in which the one target writing each
        #: completed a resync (Delta Lake capture, decided 2026-12-08; see
        #: :func:`collections_replaced_by_resync`). Empty: the hash is only ever kept
        #: (r2g-arango#144), as for Snowflake.
        self.grant_on_resync = frozenset(grant_on_resync)
        #: The collections granted the hash in this run that still carry it.
        self.granted: frozenset[str] = frozenset()

    def settle_mapping_hashes(self) -> frozenset[str]:
        """Decide, before any stream is read, which stamps may carry the hash.

        Change capture keeps a hash (decided 2026-12-02, r2g-arango#144). A collection
        keeps ``mapping_sha256`` only when this run was checked against an R2RML that
        covers every write into it **and** its stamp already carries that same hash,
        which ``r2g stream --r2rml`` writes after a load it checked. A collection in
        ``grant_on_resync`` may be granted it later in the run, by :meth:`record`; here
        it is only kept. Every other stamp of a collection this run writes has the
        hash removed now, with or without ``--r2rml``: the run may write into the
        collection before its stamp is next rewritten (a batch that fails part-way,
        a resync left pending), and the old hash must not vouch for that content.
        Returns the collections that keep it. Idempotent.
        """
        if self._settled:
            return self.kept
        writes = sorted(set().union(*self.collections_by_object.values()))
        existing: dict[str, dict[str, Any]] = {}
        if writes and self.db.has_collection(FRESHNESS_COLLECTION):
            coll = self.db.collection(FRESHNESS_COLLECTION)
            for name in writes:
                doc = coll.get(name)
                if doc is not None:
                    existing[name] = doc
        kept = {
            name for name in self.hashed
            if existing.get(name, {}).get("mapping_sha256") == self.mapping_sha256
        }
        stale = [
            name for name, doc in sorted(existing.items())
            if "mapping_sha256" in doc and name not in kept
        ]
        cleared = strip_fingerprints(self.db, stale) if stale else []
        self.kept = frozenset(kept)
        self.not_granted = frozenset(self.hashed - kept)
        self.cleared = frozenset(cleared)
        self._settled = True
        if self.kept or self.not_granted or self.cleared:  # nothing to say otherwise
            logger.info(
                f"{self.log_prefix}_mapping_hashes_settled", kept=sorted(self.kept),
                not_granted=sorted(self.not_granted), cleared=sorted(self.cleared),
            )
        return self.kept

    def _ensure(self, name: str) -> Any:
        return ensure_system_collection(self.db, name)

    def record(
        self,
        targets: Sequence[CaptureTarget],
        watermarks: dict[str, StreamWatermark],
    ) -> dict[str, str]:
        """Persist this cycle's watermarks; return the collection stamps written.

        A collection is stamped only when every stream writing to it has a
        watermark this cycle, and with the oldest of them: the collection is
        current only as far as its least current source.
        """
        self.settle_mapping_hashes()  # idempotent; the listener settles before reading
        self._recheck_kept()
        now = iso_utc(datetime.now(timezone.utc))
        stream_docs = []
        for t in targets:
            wm = watermarks.get(t.stream_name)
            if wm is None:
                continue
            stream_docs.append({
                "_key": state_key(t.stream_name),
                "stream": t.stream_name,
                "source_object": t.source_object,
                "object_kind": t.kind,
                "applied_through": iso_utc(wm.applied_through),
                "basis": wm.basis,
                "last_cycle_events": wm.events,
                "last_cycle_rows_read": wm.rows_read,
                "collections": sorted(self.collections_by_object.get(t.source_object, ())),
                "updated_at": now,
            })
            if wm.resynced:
                stream_docs[-1].update({
                    "last_resync_at": now,
                    "last_resync_swept": wm.swept,
                    "last_resync_not_swept": list(wm.not_swept),
                })
            stream_docs[-1].update(wm.position)
        if stream_docs:
            self._ensure(STREAM_STATE_COLLECTION).insert_many(
                stream_docs, overwrite=True, raise_on_document_error=True,
            )

        feeders: dict[str, list[CaptureTarget]] = {}
        for t in targets:
            for coll in self.collections_by_object.get(t.source_object, ()):
                feeders.setdefault(coll, []).append(t)

        stamps: dict[str, str] = {}
        for coll, ts in sorted(feeders.items()):
            marks = [watermarks.get(t.stream_name) for t in ts]
            if any(m is None for m in marks):
                continue
            oldest = min(marks, key=lambda m: m.applied_through)  # type: ignore[union-attr]
            stamps[coll] = iso_utc(oldest.applied_through)  # type: ignore[union-attr]
        granting = self._grants(targets, watermarks, stamps)
        self.kept = frozenset(self.kept | granting)  # so the stamps below carry it
        if stamps:
            try:
                self._ensure(FRESHNESS_COLLECTION).insert_many(
                    [self._stamp_document(coll, stamp, feeders[coll], now)
                     for coll, stamp in stamps.items()],
                    overwrite=True,
                    raise_on_document_error=True,
                )
            except Exception:
                # Not written, so not granted: a record without the hash must not be
                # kept, or the next cycle would read it as removed by another writer.
                self.kept = frozenset(self.kept - granting)
                raise
        if granting:
            self.not_granted = frozenset(self.not_granted - granting)
            self.granted = frozenset(self.granted | granting)
            logger.info(
                f"{self.log_prefix}_mapping_hash_granted", collections=sorted(granting),
                sha256=self.mapping_sha256,
                reason="the one table writing each was resynced from a snapshot",
            )
        return stamps

    def _stamp_document(
        self, coll: str, stamp: str, feeders: Sequence[CaptureTarget], now: str,
    ) -> dict[str, Any]:
        doc: dict[str, Any] = {
            "_key": coll,
            "ingested_at": stamp,
            "written_by": self.written_by,
            "streams": sorted(t.stream_name for t in feeders),
            "updated_at": now,
        }
        if self._settled and coll in self.kept:
            doc["mapping_sha256"] = self.mapping_sha256
        return doc

    def _grants(
        self,
        targets: Sequence[CaptureTarget],
        watermarks: dict[str, StreamWatermark],
        stamps: dict[str, str],
    ) -> frozenset[str]:
        """The covered collections to grant the hash to in this cycle.

        Each is in ``grant_on_resync``: one target writes it, and that target's
        resync deletes every document there its current rows do not produce, so a
        completed resync leaves the collection holding only what the checked mapping
        wrote from the table as it is now. That is what ``r2g stream --r2rml``
        vouches for after it replaces each collection whole (``--drop-collections``).
        Granted only in the cycle the resync completed, and only to a collection
        stamped in it, so the hash is written with that cycle's stamp. Without an
        R2RML ``hashed`` is empty, and nothing is granted.
        """
        resynced = {
            coll
            for t in targets
            if (wm := watermarks.get(t.stream_name)) is not None and wm.resynced
            for coll in self.collections_by_object.get(t.source_object, ())
        }
        return frozenset(
            (self.hashed & self.grant_on_resync & resynced & stamps.keys()) - self.kept
        )

    def _recheck_kept(self) -> None:
        """Stop keeping the hash on a record another writer replaced without it.

        ``kept`` is decided at the first poll; a long-running listener re-reads each
        kept record before it rewrites it, so a reload that dropped the hash (an
        unchecked ``r2g stream``, another run) is not overwritten with it again,
        which would grant it. A writer that replaces the record between this read
        and the write below can still lose its change; that window is one cycle's
        stamp write.
        """
        if not self.kept:
            return
        if not self.db.has_collection(FRESHNESS_COLLECTION):
            lost = set(self.kept)
        else:
            coll = self.db.collection(FRESHNESS_COLLECTION)
            lost = {
                name for name in self.kept
                if (coll.get(name) or {}).get("mapping_sha256") != self.mapping_sha256
            }
        if lost:
            self.kept = frozenset(self.kept - lost)
            self.not_granted = frozenset(self.not_granted | lost)
            self.granted = frozenset(self.granted - lost)
            logger.warning(
                f"{self.log_prefix}_mapping_hash_dropped", collections=sorted(lost),
                reason="the record no longer carries this fingerprint; another writer replaced it",
            )

    def mark_resync_pending(self, target: CaptureTarget, reason: str) -> None:
        """Record that *target* must be resynced before its stream is read again.

        Replaces the stream's state document, so its old watermark is gone
        too: until the resync finishes the stream has none, and the
        collections it feeds are not stamped.
        """
        self._ensure(STREAM_STATE_COLLECTION).insert_many(
            [{
                "_key": state_key(target.stream_name),
                "stream": target.stream_name,
                "source_object": target.source_object,
                "object_kind": target.kind,
                "resync_pending": True,
                "resync_reason": reason,
                "updated_at": iso_utc(datetime.now(timezone.utc)),
            }],
            overwrite=True,
            raise_on_document_error=True,
        )

    def state(self, target: CaptureTarget) -> dict[str, Any] | None:
        """*target*'s state document, or ``None`` before its first cycle."""
        if not self.db.has_collection(STREAM_STATE_COLLECTION):
            return None
        doc = self.db.collection(STREAM_STATE_COLLECTION).get(state_key(target.stream_name))
        return cast("dict[str, Any] | None", doc)

    def save_position(self, target: CaptureTarget, position: dict[str, Any]) -> None:
        """Record that *target*'s source has been applied through *position*.

        For a source whose position r2g keeps (a Delta table's version), saved as
        soon as a unit of it is applied, so a failure later in the cycle replays
        from there. Replaces the state document, keeping its other fields except
        ``resync_pending`` and ``resync_reason``: a position is only saved once the
        copy is consistent with it.
        """
        doc = {
            k: v for k, v in (self.state(target) or {}).items()
            if not k.startswith("_") and k not in ("resync_pending", "resync_reason")
        }
        doc.update({
            "stream": target.stream_name,
            "source_object": target.source_object,
            "object_kind": target.kind,
            **position,
            "_key": state_key(target.stream_name),
            "updated_at": iso_utc(datetime.now(timezone.utc)),
        })
        self._ensure(STREAM_STATE_COLLECTION).insert_many(
            [doc], overwrite=True, raise_on_document_error=True,
        )

    def pending_resyncs(self, targets: Sequence[CaptureTarget]) -> set[str]:
        """Streams among *targets* whose resync an earlier run left unfinished."""
        if not self.db.has_collection(STREAM_STATE_COLLECTION):
            return set()
        coll = self.db.collection(STREAM_STATE_COLLECTION)
        pending = set()
        for t in targets:
            doc = coll.get(state_key(t.stream_name))
            if doc and doc.get("resync_pending"):
                pending.add(t.stream_name)
        return pending


def state_key(stream_name: str) -> str:
    """The ``_key`` of a target's state document: legal in ArangoDB, one per target.

    A target is named after its source object, and Snowflake allows any
    character in a quoted identifier (``"Order Items"``); ArangoDB does not
    in a key. A name that is already a legal key is the key. Any other keeps
    a readable form, each other character as ``_``, and ends in a digest of
    the whole name, so ``Order Items`` and ``Order_Items`` do not share a
    document. The same holds for a name too long to be a key.
    """
    if len(stream_name) <= ARANGO_MAX_KEY_LENGTH and _STATE_KEY_PLAIN.fullmatch(stream_name):
        return stream_name
    digest = hashlib.sha256(stream_name.encode("utf-8")).hexdigest()[:_STATE_KEY_DIGEST_LENGTH]
    readable = _STATE_KEY_OTHER.sub("_", stream_name)
    return f"{readable[: ARANGO_MAX_KEY_LENGTH - len(digest) - 1]}.{digest}"


def clear_mapping_fingerprints(db: Any, schema: Schema, mapping: MappingConfig) -> frozenset[str]:
    """Remove ``mapping_sha256`` from the record of every collection ``mapping`` writes.

    For writers that do not check a load against an R2RML (PostgreSQL change
    capture, ``kafka-start``, ``selective-reload``): they write into collections a
    checked load may have fingerprinted, so the fingerprint goes first, before they
    write (r2g-arango#144). Clears the whole mapping's collections, which is never
    less than a run writes. Returns the collections cleared.
    """
    transformer = DeltaTransformer(schema, mapping)
    writes = {
        cm.source_table: transformer.collections_for_table(cm.source_table)
        for cm in mapping.collections.values()
    }
    recorder = FreshnessRecorder(db, writes)
    recorder.settle_mapping_hashes()
    return recorder.cleared


def captured_objects(
    schema: Schema, mapping: MappingConfig, *,
    include: Iterable[str] | None = None, exclude: Iterable[str] | None = None,
) -> list[str]:
    """The mapped source objects a run reads changes of, sorted: those present in
    ``schema``, less what ``--include-tables`` and ``--exclude-tables`` leave out.

    The filters name tables as ``r2g stream`` does (exactly, an excluded table left
    out even when also included), but more strictly, since a run left alone for
    months repeats a mistake every cycle.

    Raises:
        ChangeCaptureError: a filter names a table the run would not read anyway, the
            filters leave nothing, or a table left out also writes a collection this
            run would write. That collection's freshness stamp would claim it is
            current although nothing captures the other table's changes, so it is
            refused by name. Under the LPG layout every table shares the node
            collection, so any filter that leaves a table out is refused.
    """
    mapped = sorted({
        cm.source_table for cm in mapping.collections.values() if cm.source_table in schema.tables
    })
    if include is None and exclude is None:
        return mapped
    wanted = set(mapped) if include is None else set(include)
    unwanted = set(exclude or ())
    for option, names in (("--include-tables", wanted), ("--exclude-tables", unwanted)):
        unknown = sorted(names - set(mapped))
        if unknown:
            raise ChangeCaptureError(
                f"{option} names {', '.join(repr(n) for n in unknown)}, which "
                f"{'is' if len(unknown) == 1 else 'are'} not mapped from this schema; "
                f"the mapped tables are {', '.join(mapped) or 'none'}."
            )
    chosen = sorted(wanted - unwanted)
    if not chosen:
        raise ChangeCaptureError(
            "--include-tables and --exclude-tables leave no table to read changes from."
        )
    transformer = DeltaTransformer(schema, mapping)
    writes: set[str] = set().union(*(transformer.collections_for_table(t) for t in chosen))
    shared = {
        table: sorted(writes & transformer.collections_for_table(table))
        for table in mapped if table not in chosen
    }
    named = [f"{', '.join(colls)} (from {table})" for table, colls in shared.items() if colls]
    if named:
        raise ChangeCaptureError(
            "A table left out also writes a collection this run writes: "
            f"{'; '.join(named)}. The collection would be stamped current without that "
            "table's changes. Include the table, or leave out every table that writes "
            "the collection."
        )
    return chosen


def plan_r2rml(
    schema: Schema, mapping: MappingConfig, r2rml: R2RMLReference, *, log_prefix: str = "cdc",
    objects: Iterable[str] | None = None,
) -> tuple[Coverage, frozenset[str], dict[str, set[str]]]:
    """Check ``r2rml`` against what change capture of ``mapping`` writes.

    Pure: no database or source connection, so ``cdc-start`` runs it before it
    touches ArangoDB. Returns the coverage, the physical collections whose every
    writer the R2RML covers, and per mapped object present in ``schema`` the
    physical collections it writes (the transformer change capture uses). ``objects``
    limits all three to a run's own (:func:`captured_objects`; default: every one).

    Raises:
        MappingProvenanceError: the R2RML does not match the load.
    """
    transformer = DeltaTransformer(schema, mapping)
    objects = sorted(captured_objects(schema, mapping) if objects is None else objects)
    writes = {obj: transformer.collections_for_table(obj) for obj in objects}
    in_run = {
        cm.target_collection for cm in mapping.collections.values() if cm.source_table in objects
    } | {e.edge_collection for e in mapping.edges if e.from_collection in objects}
    coverage = check_coverage(r2rml, mapping, schema, collections=in_run)
    hashed = hashed_collections(coverage, mapping, writes)
    logger.info(
        f"{log_prefix}_mapping_checked", r2rml=r2rml.path, sha256=r2rml.sha256,
        hashed=sorted(hashed), unchecked=list(coverage.unchecked),
    )
    return coverage, frozenset(hashed), writes


# ── Resync ──────────────────────────────────────────────────────────────────


def why_not_resyncable(
    handler: CDCHandler, schema: Schema, obj: str,
    *, key_fields: Sequence[str] | None = None,
) -> str:
    """Why a resync of *obj* would not bring the copy up to date ("" if it would).

    A resync applies every current row as an insert, relies on that insert
    replacing the document already there, and then deletes the documents no row
    produced. Three configurations break that:

    * **Temporal mode.** An insert writes version 0 and ignores a duplicate, so it
      changes nothing for an entity the copy already holds, and nothing is deleted
      either.
    * **A conflict policy other than** ``source_wins``. ``log_and_skip`` skips the
      insert, leaving every changed row as it was, and ``fail`` raises on the first
      row the copy holds.
    * **An object with no primary key** and no *key_fields* (the mapping's selected
      identity, by which the transformer keys its documents instead). Its documents
      are keyed by every column, so identical rows collapse to one document and the
      sweep could not tell those rows apart. Snowflake capture passes no
      *key_fields*; Delta Lake capture passes the mapping's.
    """
    if handler.temporal:
        return (
            "in temporal mode an insert never replaces an existing version, "
            "so a resync would leave every changed row as it was."
        )
    policy = handler.resolver.policy
    if policy is not ConflictPolicy.SOURCE_WINS:
        return (
            "a resync writes every current row over the copy, which needs "
            f"--conflict-policy source_wins (this run uses {policy.value})."
        )
    if not schema.tables[obj].primary_key and not key_fields:
        return (
            f"{obj} has no primary key in the schema, so identical "
            "rows share one document and a resync could not tell them apart."
        )
    return ""


class ResyncRows(NamedTuple):
    """What :func:`apply_rows_as_inserts` read and wrote."""

    #: Every current row read.
    rows_read: int
    #: Per collection, the keys written: what :func:`sweep_owned` keeps.
    written: dict[str, set[str]]
    #: Rows the mapping soft-deletes (P6.20), which produce no document.
    soft_deleted: int = 0

    @property
    def rows_to_write(self) -> int:
        """Rows that should have produced a document: what the sweep's guard checks."""
        return self.rows_read - self.soft_deleted


def apply_rows_as_inserts(
    handler: CDCHandler, obj: str, schema_name: str, rows: Iterable[dict[str, Any]],
) -> ResyncRows:
    """Apply each of *rows* (every current row of *obj*) as an insert.

    A row the mapping soft-deletes (P6.20) is applied too, as the deletes of its
    document and edges, and counted apart: it writes nothing to keep. A write that
    fails is counted in ``handler.stats.deltas_failed``; the caller checks it and
    leaves the resync pending.
    """
    written: dict[str, set[str]] = {}
    rows_read = soft_deleted = 0
    soft_deletes = handler.transformer.soft_deletes
    for row in rows:
        rows_read += 1
        if soft_deletes.drops(obj, row):
            soft_deleted += 1
        deltas = handler.handle_event(ChangeEvent(
            operation=ChangeOperation.INSERT,
            schema_name=schema_name,
            table_name=obj,
            new_row=row,
        ))
        for d in deltas:
            if d.effective_key and d.operation != ArangoOperation.DELETE:
                written.setdefault(d.collection, set()).add(d.effective_key)
    return ResyncRows(rows_read, written, soft_deleted)


def collections_replaced_by_resync(handler: CDCHandler, objects: Iterable[str]) -> frozenset[str]:
    """The collections a resync of the one object writing each replaces whole.

    :func:`sweep_owned` deletes every document of a collection that the object's
    current rows do not produce only when the object owns the whole collection: no
    other table of the mapping writes it (``shared_with``) and no field selects the
    object's documents from others' (``match_field``, the LPG layout's shared
    ``nodes`` and ``edges``). Anything else in such a scope survives a resync,
    so a collection outside this set cannot be vouched for by one (r2g-arango#193).
    Nor does a resync of an insert-only object (P6.21), which sweeps nothing.
    """
    whole: set[str] = set()
    partial: set[str] = set()
    for obj in objects:
        swept = obj not in handler.transformer.insert_only
        for scope in handler.transformer.owned_scopes(obj):
            # Two tables writing one collection each name the other in shared_with.
            owned_whole = swept and not scope.shared_with and scope.match_field is None
            (whole if owned_whole else partial).add(scope.collection)
    return frozenset(whole - partial)


def sweep_owned(
    handler: CDCHandler, obj: str, written: dict[str, set[str]], rows_read: int,
    *, not_swept_event: str = "cdc_resync_not_swept",
) -> tuple[int, list[str]]:
    """Delete what *obj* owns but its current rows no longer produce.

    *written* comes from :func:`apply_rows_as_inserts`, and *rows_read* is its
    ``rows_to_write``: the rows read less those the mapping soft-deletes. Returns the
    number deleted and the collections left unswept, each with its reason; each
    unswept collection is also logged as a warning named *not_swept_event* (the
    whole event name, which the caller chooses: Snowflake keeps
    ``snowflake_resync_not_swept``).

    An insert-only object (P6.21) is not swept: its deletes are never carried, so a
    document whose row is gone is kept, as change capture would keep it. Every
    collection it writes is reported unswept with that reason.

    Raises:
        ChangeCaptureError: rows were read but none mapped to a document, so
            sweeping would empty the collection because of a mapping fault.
        BatchNotAppliedError: a delete failed; the resync stays pending.
    """
    scopes = handler.transformer.owned_scopes(obj)
    if obj in handler.transformer.insert_only:
        reasons = [
            f"{scope.collection}: {obj} is insert-only, so rows deleted at the source "
            "keep their documents"
            for scope in scopes
        ]
        for reason in reasons:
            logger.info(not_swept_event, object=obj, reason=reason)
        return 0, reasons
    # Every document scope, not only the first: a table mapped to several
    # collections owns one in each (r2g-arango#179).
    for node_scope in (s for s in scopes if not s.is_edge):
        if not rows_read or written.get(node_scope.collection):
            continue
        # Rows came back but none mapped to a document: sweeping now would
        # empty the collection because of a mapping fault, not a delete.
        raise ChangeCaptureError(
            f"Resyncing {obj} read {rows_read} row(s) but wrote no document to "
            f"{node_scope.collection}; refusing to delete what the copy holds. "
            "Check that the schema and mapping still match the object."
        )

    db = handler.writer.db
    failed_before = handler.stats.deltas_failed
    swept = 0
    not_swept: list[str] = []
    for scope in scopes:
        if scope.shared_with:
            reason = (
                f"{scope.collection}: also written by {', '.join(scope.shared_with)}, "
                "so documents whose rows are gone cannot be told apart"
            )
            logger.warning(not_swept_event, object=obj, reason=reason)
            not_swept.append(reason)
            continue
        if not db.has_collection(scope.collection):
            continue
        if scope.match_field is not None:
            query = "FOR d IN @@c FILTER d[@f] == @v RETURN d._key"
            bind: dict[str, Any] = {
                "@c": scope.collection, "f": scope.match_field, "v": scope.match_value,
            }
        else:
            query = "FOR d IN @@c RETURN d._key"
            bind = {"@c": scope.collection}
        present = set(cast("Iterable[str]", db.aql.execute(query, bind_vars=bind, stream=True)))
        keep = written.get(scope.collection, set())
        for key in sorted(present - keep):
            handler.apply_delta(ArangoDelta(
                operation=ArangoOperation.DELETE,
                collection=scope.collection,
                key=key,
                is_edge=scope.is_edge,
                key_holds_row=scope.key_holds_row,
            ))
            swept += 1
    failed = handler.stats.deltas_failed - failed_before
    if failed:
        raise BatchNotAppliedError(
            f"{failed} delete(s) failed sweeping {obj}; the resync stays pending "
            "and runs again next cycle."
        )
    return swept, not_swept


# ── The poll loop ───────────────────────────────────────────────────────────


class CycleLoop:
    """Runs a listener's poll cycles until stopped (SIGINT, SIGTERM or :meth:`stop`).

    After a cycle that raised:

    * one of ``retry`` (default :class:`BatchNotAppliedError`): its changes are read
      again next cycle, so the loop goes on;
    * any other :class:`ChangeCaptureError`: no later cycle can read what is
      missing (an unreadable source with recovery off, a refused configuration), so
      the loop stops and re-raises it;
    * anything else: logged, the listener's connection is closed so the next cycle
      reconnects, and the loop goes on.

    ``poll_once`` and ``close`` are called through the callables given, at each
    cycle, so a listener method replaced on the instance is the one called.
    """

    def __init__(
        self,
        poll_once: Callable[[], Any],
        close: Callable[[], None],
        *,
        poll_interval: float,
        log_prefix: str,
        retry: tuple[type[BaseException], ...] = (BatchNotAppliedError,),
    ) -> None:
        self._poll_once = poll_once
        self._close = close
        self.poll_interval = poll_interval
        self.log_prefix = log_prefix
        self.retry = retry
        self._running = False

    def run(self, *, once: bool = False) -> None:
        """Poll until stopped, or run one cycle with ``once``; always closes."""
        if once:
            try:
                self._poll_once()
            finally:
                self._close()
            return

        self._running = True
        prev_int = signal.getsignal(signal.SIGINT)
        prev_term = signal.getsignal(signal.SIGTERM)

        def _stop(signum: int, _frame: Any) -> None:
            logger.info(f"{self.log_prefix}_signal", signal=signum)
            self._running = False

        signal.signal(signal.SIGINT, _stop)
        signal.signal(signal.SIGTERM, _stop)
        try:
            while self._running:
                started = time.monotonic()
                try:
                    self._poll_once()
                except self.retry:
                    pass  # logged by the listener; read again next cycle
                except ChangeCaptureError:
                    raise  # no later cycle can read what is missing: stop
                except Exception as err:
                    logger.error(f"{self.log_prefix}_cycle_error", error=str(err))
                    self._close()  # reconnect next cycle
                remaining = self.poll_interval - (time.monotonic() - started)
                while self._running and remaining > 0:
                    time.sleep(min(1.0, remaining))
                    remaining -= 1.0
        finally:
            signal.signal(signal.SIGINT, prev_int)
            signal.signal(signal.SIGTERM, prev_term)
            self._close()

    def stop(self) -> None:
        self._running = False
