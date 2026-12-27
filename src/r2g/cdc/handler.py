"""CDC event handler: consumes change events and applies deltas to ArangoDB.

The handler groups events by transaction when transaction_id is present,
and applies deltas in LSN order for cross-transaction consistency.
It is designed to be fed events from any source (logical replication
consumer, Kafka consumer, test harness, etc.).
"""

from __future__ import annotations

from collections import defaultdict
from typing import TYPE_CHECKING, Any, Callable, Iterable

from r2g.cdc.conflict import ConflictPolicy, ConflictResolver
from r2g.cdc.delta_transformer import DeltaTransformer
from r2g.cdc.models import (
    ArangoDelta,
    ArangoOperation,
    ChangeEvent,
    ChangeOperation,
    TransactionBatch,
)
from r2g.connectors.arango_writer import ArangoWriter
from r2g.log import get_logger
from r2g.types import MappingConfig, Schema

if TYPE_CHECKING:
    from r2g.temporal.models import TemporalConfig

logger = get_logger(__name__)

ProgressFn = Callable[[str, int, int], None]


class CDCStats:
    """Tracks CDC processing statistics."""

    def __init__(self) -> None:
        self.events_received: int = 0
        self.deltas_applied: int = 0
        self.deltas_failed: int = 0
        self.deltas_skipped: int = 0
        self.noop_updates_skipped: int = 0
        #: Updates and deletes of insert-only tables, which are not carried (P6.21).
        self.insert_only_skipped: int = 0
        self.transactions_completed: int = 0
        self.last_lsn: str | None = None

    def as_dict(self) -> dict[str, Any]:
        return {
            "events_received": self.events_received,
            "deltas_applied": self.deltas_applied,
            "deltas_failed": self.deltas_failed,
            "deltas_skipped": self.deltas_skipped,
            "noop_updates_skipped": self.noop_updates_skipped,
            "insert_only_skipped": self.insert_only_skipped,
            "transactions_completed": self.transactions_completed,
            "last_lsn": self.last_lsn,
        }


class ChangeNotAppliedError(RuntimeError):
    """A change that could not be written, under the ``fail`` policy, for a table whose keys
    are whole rows: it stands for ArangoDB's error, whose text would repeat one."""


class CDCHandler:
    """Stateful handler that transforms and applies CDC events.

    Usage:
        handler = CDCHandler(writer, schema, config)
        handler.handle_event(event)        # one at a time
        handler.handle_events(events)      # batch
        handler.handle_transaction(events)  # grouped by txn

    Conflict resolution policy can be set via ``conflict_policy``:
    - ``source_wins`` (default) -- PG is truth; upsert on duplicate, insert on missing
    - ``last_write_wins`` -- compare LSN; reject stale writes
    - ``log_and_skip`` -- log conflicts, skip writes
    - ``fail`` -- raise on any conflict

    With ``skip_noop_updates`` an UPDATE that carries its old row is dropped
    when the old and new rows map to the same deltas: an edit to a column no
    mapping uses then writes nothing. It is opt-in because a source whose old
    row holds only the key (PostgreSQL without ``REPLICA IDENTITY FULL``)
    gains nothing from it, and because a skipped write no longer restores a
    target document edited by hand.
    """

    def __init__(
        self,
        writer: ArangoWriter,
        schema: Schema,
        config: MappingConfig,
        on_progress: ProgressFn | None = None,
        conflict_policy: ConflictPolicy = ConflictPolicy.SOURCE_WINS,
        temporal: bool = False,
        temporal_config: "TemporalConfig | None" = None,
        skip_noop_updates: bool = False,
    ) -> None:
        self.writer = writer
        self.skip_noop_updates = skip_noop_updates
        self.transformer = DeltaTransformer(schema, config)
        self._on_progress = on_progress
        self.stats = CDCStats()
        self.resolver = ConflictResolver(policy=conflict_policy)
        self.temporal = temporal
        self._temporal_applier = None
        if temporal:
            # Temporal mode builds a proxy/version structure per entity TYPE
            # (ProxyIn_<X> / ProxyOut_<X>), which is a collection-per-type
            # design. The LPG layout puts every type in one shared collection.
            # Run both and the target ends up half in each shape — per-type
            # proxy collections sitting beside `nodes`/`edges` — with no error
            # at any point, because each half succeeds on its own terms.
            #
            # Refuse instead. The combination is unimplemented, not merely
            # untested (P13.12): the streaming and delta paths were taught the
            # layout, the temporal path was not.
            if config.graph_layout == "lpg":
                raise NotImplementedError(
                    "Temporal mode does not support the LPG graph layout yet "
                    "(graph_layout: lpg with --temporal). Temporal writes create "
                    "per-type proxy collections, which would sit beside the "
                    "shared node/edge collections and leave the graph half in "
                    "each shape — silently. Use graph_layout: pg for temporal "
                    "CDC, or run LPG without --temporal."
                )
            from r2g.temporal.applier import TemporalApplier

            self._temporal_applier = TemporalApplier(writer, temporal_config)

    def _apply_delta(self, delta: ArangoDelta, lsn: str | None = None) -> bool:
        """Apply a single delta with conflict resolution. Returns True on success."""
        if self.temporal:
            return self._apply_delta_temporal(delta)
        try:
            self.writer.ensure_collection(delta.collection, edge=delta.is_edge)

            if delta.operation == ArangoOperation.INSERT:
                ok = self.resolver.resolve_insert(
                    self.writer, delta.collection, delta.document, lsn=lsn,
                    shown_key=delta.shown_key,
                )
            elif delta.operation == ArangoOperation.REPLACE:
                ok = self.resolver.resolve_replace(
                    self.writer, delta.collection, delta.document, lsn=lsn,
                    keep_fields=delta.keep_fields, shown_key=delta.shown_key,
                )
            elif delta.operation == ArangoOperation.DELETE:
                ok = self.resolver.resolve_delete(
                    self.writer, delta.collection, delta.effective_key, lsn=lsn,
                    shown_key=delta.shown_key,
                )
            else:
                self.writer.apply_delta(delta)
                ok = True

            if ok:
                self.stats.deltas_applied += 1
            else:
                self.stats.deltas_skipped += 1
            return ok
        except Exception as exc:
            self.stats.deltas_failed += 1
            logger.warning(
                "cdc_delta_failed",
                collection=delta.collection,
                operation=delta.operation.value,
                key=delta.shown_key,
                error=delta.shown_error(exc),
            )
            if self.resolver.policy == ConflictPolicy.FAIL:
                if delta.key_holds_row:  # whoever catches this logs its text
                    raise ChangeNotAppliedError(
                        f"{delta.collection}: {delta.operation.value} of {delta.shown_key} "
                        f"failed: {delta.shown_error(exc)}") from None
                raise
            return False

    def apply_delta(self, delta: ArangoDelta) -> bool:
        """Apply a delta that did not come from a change event.

        Goes through the same conflict policy, temporal handling and stats
        as event-driven deltas; used when a resync removes documents whose
        source rows are gone. Returns True on success.
        """
        return self._apply_delta(delta)

    def _apply_delta_temporal(self, delta: ArangoDelta) -> bool:
        """Apply a delta using the immutable-proxy temporal strategy (P5.1).

        Document operations are versioned via the :class:`TemporalApplier`.
        Topology (edge) upserts are rewritten to attach to the stable proxies
        rather than to a specific entity version, and edge deletes are dropped
        because temporal mode preserves topology (soft-delete only).
        """
        applier = self._temporal_applier
        assert applier is not None
        try:
            if delta.is_edge:
                if delta.operation == ArangoOperation.DELETE:
                    self.stats.deltas_skipped += 1
                    return True
                edge = self._proxify_edge(delta.document)
                applier.writer.ensure_collection(delta.collection, edge=True)
                applier.writer.import_batch(delta.collection, [edge], on_duplicate="ignore")
                self.stats.deltas_applied += 1
                return True

            if delta.operation == ArangoOperation.INSERT:
                applier.apply_insert(delta.collection, delta.document)
            elif delta.operation == ArangoOperation.REPLACE:
                applier.apply_update(delta.collection, delta.document,
                                     keep_fields=delta.keep_fields)
            elif delta.operation == ArangoOperation.DELETE:
                applier.apply_delete(delta.collection, delta.effective_key)
            self.stats.deltas_applied += 1
            return True
        except Exception as exc:
            self.stats.deltas_failed += 1
            logger.warning(
                "cdc_temporal_delta_failed",
                collection=delta.collection,
                operation=delta.operation.value,
                key=delta.shown_key,
                error=delta.shown_error(exc),
            )
            if self.resolver.policy == ConflictPolicy.FAIL:
                if delta.key_holds_row:  # whoever catches this logs its text
                    raise ChangeNotAppliedError(
                        f"{delta.collection}: {delta.operation.value} of {delta.shown_key} "
                        f"failed: {delta.shown_error(exc)}") from None
                raise
            return False

    @staticmethod
    def _proxify_edge(edge: dict[str, Any]) -> dict[str, Any]:
        """Rewrite an edge's endpoints from entity collections to proxies.

        ``_from`` attaches to the source's ``ProxyOut`` and ``_to`` to the
        target's ``ProxyIn`` so the relationship survives entity versioning.
        """
        out = dict(edge)
        frm = edge.get("_from", "")
        to = edge.get("_to", "")
        if "/" in frm:
            coll, key = frm.split("/", 1)
            out["_from"] = f"{coll}ProxyOut/{key}"
        if "/" in to:
            coll, key = to.split("/", 1)
            out["_to"] = f"{coll}ProxyIn/{key}"
        return out

    def is_noop_update(self, event: ChangeEvent) -> bool:
        """True when an UPDATE changes nothing the mapping writes.

        The old and new rows are both put through the mapping and the
        resulting deltas compared, so the check covers exactly what would be
        written: mapped columns, expressions, keys and edge endpoints. An
        UPDATE without an old row is never a no-op.
        """
        if not event.is_update or not event.old_row or event.new_row is None:
            return False
        before = self.transformer.transform(
            event.model_copy(update={"new_row": event.old_row, "old_row": None})
        )
        after = self.transformer.transform(event)
        return [d.model_dump() for d in before] == [d.model_dump() for d in after]

    def is_not_carried(self, event: ChangeEvent) -> bool:
        """True for an update or delete of an insert-only table (P6.21), which change
        capture ignores: such a table's rows never change once written."""
        return (event.operation != ChangeOperation.INSERT
                and event.table_name in self.transformer.insert_only)

    def _deltas_for(
        self, event: ChangeEvent, *, resent: bool = True,
    ) -> list[ArangoDelta] | None:
        """The deltas *event* produces, or None when it is not carried.

        The one place an event becomes deltas, whether it arrives alone or in a
        transaction. A row without its selected identity is counted as failed and logged.
        So is one without its primary key when the source does not send a change again
        (``resent=False``): raising would lose everything else it had handed over. A source
        that does (Delta, Snowflake) gets the error, and holds its position until the row
        is repaired.
        """
        from r2g.keys import UnkeyableRowError

        self.stats.events_received += 1
        if self.is_not_carried(event):
            self.stats.insert_only_skipped += 1
            return None
        try:
            if self.skip_noop_updates and self.is_noop_update(event):
                self.stats.noop_updates_skipped += 1
                return None
            return self.transformer.transform(event)
        except ValueError as exc:
            # Its document cannot be addressed: a NULL or missing identity column
            # (UnkeyableRowError, #157) or primary-key column (a plain ValueError).
            if resent and not isinstance(exc, UnkeyableRowError):
                raise
            self.stats.deltas_failed += 1
            logger.error("cdc_row_not_keyable", table=event.table_name, error=str(exc))
            return None

    def handle_event(self, event: ChangeEvent, *, resent: bool = True) -> list[ArangoDelta]:
        """Process a single change event end-to-end.

        Returns the list of deltas that were produced (whether or not
        they were applied successfully). A no-op update skipped under
        ``skip_noop_updates``, an update or delete of an insert-only
        table, and a row that cannot be keyed produce none. ``resent`` is as for
        :meth:`handle_batch`, which passes False.
        """
        deltas = self._deltas_for(event, resent=resent)
        if deltas is None:
            return []

        for delta in deltas:
            self._apply_delta(delta, lsn=event.lsn)

        if event.lsn:
            self.stats.last_lsn = event.lsn

        if self._on_progress:
            self._on_progress(
                "event",
                self.stats.events_received,
                self.stats.deltas_applied,
            )

        return deltas

    def handle_events(self, events: Iterable[ChangeEvent]) -> CDCStats:
        """Process multiple change events sequentially.

        Returns the accumulated stats after all events are processed.
        """
        for event in events:
            self.handle_event(event)
        return self.stats

    def handle_batch(self, events: Iterable[ChangeEvent]) -> None:
        """Process what one poll returned, a transaction at a time.

        For a source that does not send a change again once it has been read (a
        PostgreSQL slot, a Kafka topic): one row that cannot be keyed is counted and
        logged, and the rest of the poll is applied.
        """
        for group in self.group_by_transaction(events):
            if len(group) == 1:
                self.handle_event(group[0], resent=False)
            else:
                self.handle_transaction(group, resent=False)

    def handle_transaction(
        self, events: list[ChangeEvent], *, resent: bool = True,
    ) -> TransactionBatch:
        """Process a batch of events belonging to a single transaction.

        All deltas are collected first, then applied in order.
        This provides better atomicity semantics than handle_events.
        """
        batch = TransactionBatch(
            transaction_id=events[0].transaction_id if events else None,
            lsn=events[-1].lsn if events else None,
            source_events=len(events),
        )

        all_deltas: list[tuple[ArangoDelta, str | None]] = []
        for event in events:
            for d in self._deltas_for(event, resent=resent) or []:
                all_deltas.append((d, event.lsn))

        for delta, lsn in all_deltas:
            self._apply_delta(delta, lsn=lsn)
            batch.deltas.append(delta)

        self.stats.transactions_completed += 1
        if batch.lsn:
            self.stats.last_lsn = batch.lsn

        return batch

    def group_by_transaction(
        self, events: Iterable[ChangeEvent]
    ) -> list[list[ChangeEvent]]:
        """Group events by transaction_id for batched application.

        Events without a transaction_id are placed in their own
        single-event groups.  Order within each group is preserved.
        """
        groups: dict[int | None, list[ChangeEvent]] = defaultdict(list)
        order: list[int | None] = []

        for event in events:
            tid = event.transaction_id
            if tid not in groups:
                order.append(tid)
            groups[tid].append(event)

        result = []
        for tid in order:
            if tid is None:
                for ev in groups[tid]:
                    result.append([ev])
            else:
                result.append(groups[tid])
        return result
