"""Streaming pipeline: reads from any supported source and writes directly to ArangoDB.

The read path is source-agnostic: any object satisfying the
:class:`r2g.connectors.base.SourceConnector` Protocol can drive the
pipeline (PostgreSQL via :class:`PostgresConnector`, Snowflake via
:class:`SnowflakeConnector`). Each worker opens its own
:class:`r2g.connectors.session.SourceSession` with consistent-snapshot
semantics (PG ``REPEATABLE READ`` / Snowflake ``BEGIN``) so parallelism
does not break read consistency.
"""

from __future__ import annotations

import datetime
import decimal
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Callable, Optional, cast

from r2g.connectors.arango_writer import ArangoWriter, ImportBatchError

if TYPE_CHECKING:
    from r2g.dlq import DeadLetterQueue
from r2g.connectors.base import SourceConnector
from r2g.connectors.session import SourceSession
from r2g.freshness import strip_fingerprints
from r2g.keys import UnkeyableRowError
from r2g.log import get_logger
from r2g.soft_delete import SoftDeletes
from r2g.topo_sort import topological_sort_tables
from r2g.transformers.edge_transformer import EdgeTransformer
from r2g.transformers.node_transformer import NodeTransformer
from r2g.types import MappingConfig, Schema

logger = get_logger(__name__)

ProgressFn = Callable[[str, str, int, int | None], None]
EventFn = Callable[[dict[str, Any]], None]


def _json_safe(value: Any) -> Any:
    """Coerce a raw source value into something AQL/JSON can carry.

    Used when projecting source rows for server-side expression delegation:
    dates become ISO strings (AQL date functions accept these), decimals
    become floats, and any other exotic type falls back to ``str``.
    """
    if value is None or isinstance(value, (str, int, float, bool)):
        return value
    if isinstance(value, (datetime.datetime, datetime.date, datetime.time)):
        return value.isoformat()
    if isinstance(value, decimal.Decimal):
        return float(value)
    if isinstance(value, (list, tuple)):
        return [_json_safe(v) for v in value]
    if isinstance(value, dict):
        return {k: _json_safe(v) for k, v in value.items()}
    if isinstance(value, (bytes, bytearray)):
        return value.decode("utf-8", "replace")
    return str(value)


@dataclass(frozen=True)
class PlannedWrite:
    """One job a stream run executes: a source table into a collection."""

    table: str
    #: The collection's name in the mapping (``target_collection`` / ``edge_collection``).
    collection: str
    #: Where the documents land: the same name, or the shared LPG collection.
    physical: str


def _error_number(err: Exception) -> str:
    """Which error ArangoDB gave, without its text."""
    code, status = getattr(err, "error_code", None), getattr(err, "http_code", None)
    if isinstance(code, int):
        return f"ArangoDB error {code} (HTTP {status})"
    return type(err).__name__


class DelegationError(ValueError):
    """ArangoDB cannot evaluate an expression the streaming path would delegate to it."""


class StreamingPipeline:
    """Orchestrates streaming data from a relational source to ArangoDB.

    The pipeline is driven by a :class:`SourceConnector`; each worker
    (1 by default, ``workers`` in parallel mode) calls
    :meth:`SourceConnector.open_session` for its own consistent
    snapshot.

    When ``dry_run=True`` the pipeline connects to both the source and
    ArangoDB (validating credentials), reads and transforms all rows,
    but skips writes and graph creation.  Returns counts and sample
    documents for pre-flight validation.

    An optional *on_progress* callback receives ``(event, name, current, total)``
    where *event* is ``"start"`` / ``"progress"`` / ``"done"``; *name* is the
    collection name; *current* is rows processed so far; *total* is the
    estimated row count (may be ``None`` if unavailable).

    Backward compatibility
    ----------------------

    Previous callers passed ``pg_conn_string=...`` (PostgreSQL only).
    That keyword still works — the pipeline wraps it in a
    :class:`PostgresConnector` automatically. New callers should pass
    ``source_connector=...`` directly, which supports any source type.
    """

    PREVIEW_LIMIT = 3

    def __init__(
        self,
        *,
        arango_writer: ArangoWriter,
        schema: Schema,
        config: MappingConfig,
        source_connector: Optional[SourceConnector] = None,
        pg_conn_string: Optional[str] = None,
        batch_size: int = 10_000,
        on_duplicate: str = "replace",
        pg_schema: str = "public",
        dry_run: bool = False,
        drop_collections: bool = False,
        workers: int = 1,
        include_tables: set[str] | None = None,
        exclude_tables: set[str] | None = None,
        skip_existing: bool = False,
        since: str | None = None,
        since_column: str | None = None,
        dlq: "DeadLetterQueue | None" = None,
    ) -> None:
        if source_connector is None and pg_conn_string is None:
            raise ValueError(
                "StreamingPipeline requires either source_connector or pg_conn_string"
            )

        if source_connector is None:
            # Backward-compat shim: legacy callers pass only pg_conn_string.
            from r2g.connectors.postgres import PostgresConnector

            source_connector = PostgresConnector(
                pg_conn_string,  # type: ignore[arg-type]
                schema_name=pg_schema,
            )

        self.source_connector: SourceConnector = source_connector
        self.pg_conn_string = pg_conn_string  # retained for logging / compat
        self.writer = arango_writer
        self.schema = schema
        self.config = config
        self.batch_size = batch_size
        self.on_duplicate = on_duplicate
        self.pg_schema = pg_schema
        self.dry_run = dry_run
        self.drop_collections = drop_collections
        self.workers = max(1, workers)
        self.include_tables: set[str] | None = include_tables
        self.exclude_tables: set[str] | None = exclude_tables
        self.skip_existing = skip_existing
        #: Collections whose mapping fingerprint this run removed before writing.
        self.fingerprints_cleared: list[str] = []
        #: Physical collections this run rewrites whole and has not dropped yet. Each is
        #: dropped by the first job that writes it, once that job has read its table's
        #: row count, so a source that fails to read leaves the later collections alone.
        self._drops_pending: set[str] = set()
        #: The named graph to drop before the first collection drop (ERR 1942), if any.
        self._graph_to_drop: str | None = None
        #: Whether this run planned any drop, so a failure knows the graph may be gone.
        self._planned_any_drop = False
        self.since = since
        self.since_column = since_column
        self.dlq = dlq
        self.skipped: list[str] = []
        #: Rows left out per collection (by label) because their table's flag marks
        #: them deleted at the source (P6.20).
        self.soft_deleted: dict[str, int] = {}
        self._soft_deletes = SoftDeletes(config)
        self.previews: dict[str, list[dict[str, Any]]] = {}
        self.errors: dict[str, list[str]] = {}
        self._on_progress: ProgressFn | None = None
        self._on_event: EventFn | None = None
        self._lock = __import__("threading").Lock()

    # ── Filtering / skip-existing ──────────────────────────────────

    @property
    def _lpg(self) -> Any:
        """The :class:`LpgLayout` when this project opted in, else ``None``."""
        return self.config.lpg if self.config.graph_layout == "lpg" else None

    def _prepare_lpg_collections(self) -> None:
        """Create the two shared LPG collections, with their indexes, **once**.

        The pg path prepares a collection per table, which is safe because each
        table owns its own. In the LPG layout one node collection and one edge
        collection are shared by every type, so doing this per table would make
        each table's ``--drop-collections`` erase the tables loaded before it,
        and would make ``--skip-existing`` skip every table after the first
        wrote a row. Both fail silently — you get a partial graph, not an error
        — so the preparation is hoisted here and skipped in the per-table path.

        Indexes are provisioned at the same time: the edge collection is created
        with ``edge=True`` (as a document collection it succeeds quietly, then
        graph creation fails ERR 1942/1944 and traversals return nothing).
        """
        from r2g.lpg import edge_indexes, vertex_indexes

        lpg = self.config.lpg
        self.writer.ensure_indexes(lpg.node_collection, vertex_indexes(lpg), edge=False)
        self.writer.ensure_indexes(lpg.edge_collection, edge_indexes(lpg), edge=True)
        logger.info(
            "lpg_collections_prepared",
            node_collection=lpg.node_collection,
            edge_collection=lpg.edge_collection,
        )

    def _plan_drops(self) -> set[str]:
        """The collections a ``--drop-collections`` run rewrites whole.

        Several tables can write one collection (two tables mapped to one target, two
        relationships sharing an edge collection, every type in the LPG layout). Dropping
        per table erased the rows of the tables written before it, and a run limited to some
        tables erased the rows of the tables it left out. So a collection is dropped only
        when every table the mapping has write it also has a job in this run; one left out,
        or mapped but absent from the schema, keeps it, and its rows are replaced in place.
        Nothing is dropped here: :meth:`_prepare_target` drops each just before its first
        writer writes.
        """
        lpg = self._lpg

        def node(name: str) -> str:
            return lpg.node_collection if lpg is not None else name

        def edge(name: str) -> str:
            return lpg.edge_collection if lpg is not None else name

        mapped: dict[str, set[str]] = {}
        for cm in self.config.collections.values():
            if cm.collection_type == "document":
                mapped.setdefault(node(cm.target_collection), set()).add(cm.source_table)
        for edge_def in self.config.edges:
            mapped.setdefault(edge(edge_def.edge_collection), set()).add(edge_def.from_collection)
        running: dict[str, set[str]] = {}
        for table, cm in self._iter_document_jobs():
            running.setdefault(node(cm.target_collection), set()).add(table)
        for (edge_def,) in self._iter_edge_jobs():
            running.setdefault(edge(edge_def.edge_collection), set()).add(edge_def.from_collection)
        planned: set[str] = set()
        for name, tables in running.items():
            if mapped[name] <= tables:
                planned.add(name)
            else:
                logger.info("shared_collection_kept", collection=name)
        return planned

    def _restore_dropped_graph(self, graph_name: str | None) -> None:
        """After a failed run, define the named graph again if this run dropped it. Its
        collections all exist: each drop is followed at once by the collection's creation,
        and the rest were never dropped. Best effort: the run's own error is what is raised.
        """
        if self.dry_run or not graph_name or self._graph_to_drop is not None:
            return
        if not (self.drop_collections and not self.skip_existing and self._planned_any_drop):
            return
        from r2g.config import ConfigManager

        try:
            self.writer.create_named_graph(graph_name, ConfigManager.graph_edge_definitions(self.config))
            logger.info("named_graph_restored_after_failure", graph=graph_name)
        except Exception:  # noqa: BLE001
            logger.exception("named_graph_restore_failed", graph=graph_name)

    def _prepare_target(self, w: ArangoWriter, physical: str, *, edge: bool) -> None:
        """Drop ``physical`` if this run rewrites it whole and no job has dropped it yet,
        then make sure it exists. Called by every job after it has counted its table's
        rows and before it writes, so each collection is dropped once, by its first
        writer, and only once its source has been read. A read that fails partway through
        a run leaves the collections of the tables after it as they were.
        """
        if self.dry_run:
            return
        lpg = self._lpg
        with self._lock:
            if physical in self._drops_pending:
                if self._graph_to_drop is not None:
                    # ArangoDB will not drop a collection while a graph names it (ERR 1942);
                    # the graph is recreated from the current edge definitions at the end.
                    w.drop_named_graph(self._graph_to_drop)
                    self._graph_to_drop = None
                w.drop_collection(physical)
                self._drops_pending.discard(physical)
                if lpg is not None:
                    from r2g.lpg import edge_indexes, vertex_indexes

                    # The shared collection's indexes went with it; provision them again.
                    w.ensure_indexes(physical, edge_indexes(lpg) if edge else vertex_indexes(lpg),
                                     edge=edge)
            if lpg is None:
                w.ensure_collection(physical, edge=edge)

    def _should_skip_collection(self, writer: ArangoWriter, collection_name: str) -> bool:
        if not self.skip_existing:
            return False
        try:
            db = writer.db
            if db.has_collection(collection_name):
                # cast: the sync database returns the count directly
                # (python-arango's Result union covers async/batch execution).
                count = cast(int, db.collection(collection_name).count())
                if count > 0:
                    logger.info(
                        "skip_existing_collection",
                        collection=collection_name,
                        count=count,
                    )
                    with self._lock:
                        self.skipped.append(collection_name)
                    return True
        except Exception:
            pass
        return False

    def _should_include_table(self, table_name: str, *, ignore_filters: bool = False) -> bool:
        if ignore_filters:
            return True
        if self.include_tables is not None and table_name not in self.include_tables:
            return False
        if self.exclude_tables is not None and table_name in self.exclude_tables:
            return False
        return True

    def _resolve_since_column(self, table_name: str) -> str | None:
        if self.since is None:
            return None
        table = self.schema.tables.get(table_name)
        if table is None:
            return None
        col_names = {c.name for c in table.columns}
        if self.since_column:
            return self.since_column if self.since_column in col_names else None
        for candidate in ("updated_at", "modified_at", "last_modified", "created_at"):
            if candidate in col_names:
                return candidate
        return None

    # ── Write path ─────────────────────────────────────────────────

    def _record_dlq(self, collection: str, details: list[str]) -> None:
        """Persist per-record failure details to the dead-letter queue.

        No-op when no DLQ is attached. Writing must never abort the load,
        so any failure to record is swallowed and logged.
        """
        if self.dlq is None or not details:
            return
        try:
            for detail in details:
                self.dlq.record_failure(collection, {}, str(detail))
        except Exception:  # noqa: BLE001
            logger.warning("dlq_record_failed", collection=collection)

    def _flush_batch(
        self,
        writer: ArangoWriter,
        collection: str,
        batch: list[dict[str, Any]],
    ) -> None:
        try:
            writer.import_batch(collection, batch, self.on_duplicate)
        except ImportBatchError as exc:
            with self._lock:
                errs = self.errors.setdefault(collection, [])
                errs.extend(exc.details[: 50 - len(errs)])
            self._record_dlq(collection, exc.details)
            logger.warning(
                "import_batch_partial_errors",
                collection=collection,
                error_count=exc.error_count,
                total_count=exc.total_count,
            )

    def _remove_soft_deleted(
        self, writer: ArangoWriter, physical: str, label: str, keys: list[str],
    ) -> None:
        """Remove what an earlier load wrote for rows now flagged deleted, then clear *keys*.

        A flagged row is not loaded (P6.20). Its document or edge may still be in the
        collection from an earlier load, which an incremental load (``--since``) or a
        load onto an existing copy would otherwise leave behind; removing it ends the
        load where change capture would. A key that is not there is ignored.
        """
        if not keys:
            return
        if not self.dry_run:
            writer.delete_keys(physical, list(keys))  # a copy: *keys* is cleared below
        with self._lock:
            self.soft_deleted[label] = self.soft_deleted.get(label, 0) + len(keys)
        keys.clear()

    def _apply_delegation(
        self,
        writer: ArangoWriter,
        query: str,
        docs: list[dict[str, Any]],
        raw_rows: list[dict[str, Any]],
        collection: str,
    ) -> bool:
        """Fill server-delegated expression fields for a batch in place.

        Runs the delegated-expression AQL query over the projected source
        rows and merges each returned object into the matching document.
        Returns False when it fails: the batch's documents then go to the
        dead-letter queue with the reason and are not imported, since a
        document is never loaded without a field its mapping defines.
        """
        if not raw_rows:
            return True
        try:
            results = writer.execute_aql(query, {"rows": raw_rows})
            if len(results) != len(docs) or not all(isinstance(r, dict) for r in results):
                raise ValueError(f"expected {len(docs)} objects, got {len(results)} results")
        except Exception as exc:  # noqa: BLE001
            # What the expression raised may repeat a value (ASSERT, TOKENS), so only the
            # error's number is told; the dead-letter file keeps the text.
            what = _error_number(exc)
            reason = f"AQL delegation failed, batch not loaded: {what}"
            with self._lock:
                errs = self.errors.setdefault(collection, [])
                if len(errs) < 50:
                    errs.append(reason)
            self._reject_batch(collection, docs, reason, detail=str(exc))
            logger.warning(
                "aql_delegation_failed",
                collection=collection,
                rows=len(docs),
                error=what,
            )
            return False
        for doc, computed in zip(docs, results):
            doc.update(computed)
        return True

    def _reject_batch(
        self, collection: str, docs: list[dict[str, Any]], reason: str, detail: str | None = None
    ) -> None:
        """Record each document of a batch that will not be imported in the DLQ."""
        if self.dlq is None:
            return
        try:
            for doc in docs:
                self.dlq.record_failure(collection, doc, reason, detail=detail)
        except Exception:  # noqa: BLE001
            logger.warning("dlq_record_failed", collection=collection)

    def _check_delegations(self) -> None:
        """Refuse the load before anything is written if ArangoDB cannot evaluate an
        expression the streaming path would delegate to it (an unknown function, or
        syntax it rejects), naming the collection and the field. Each expression is
        run once over no rows, which parses it without reading or writing data."""
        for table_name, cm in self._iter_document_jobs():
            transformer = NodeTransformer(
                self.schema.tables[table_name],
                collection_mapping=cm,
                key_separator=self.config.key_separator,
                type_overrides=self.config.type_overrides,
                lpg=self._lpg,
            )
            for fx in transformer.delegated_expressions:
                try:
                    self.writer.execute_aql(transformer.build_delegation_query([fx]), {"rows": []})
                except Exception as exc:  # noqa: BLE001
                    raise DelegationError(
                        f"Collection '{cm.target_collection}', field '{fx.target}': ArangoDB "
                        f"cannot evaluate {fx.expression!r} ({exc}). Nothing was loaded."
                    ) from exc

    def _notify(self, event: str, name: str, current: int, total: int | None) -> None:
        if self._on_progress is not None:
            self._on_progress(event, name, current, total)

    def _emit(self, event_data: dict[str, Any]) -> None:
        if self._on_event is not None:
            self._on_event(event_data)

    def _make_writer(self) -> ArangoWriter:
        return ArangoWriter(
            endpoint=self.writer.endpoint,
            database=self.writer.database_name,
            username=self.writer.username,
            password=self.writer.password,
            max_retries=self.writer.max_retries,
        )

    # ── Per-collection streaming ──────────────────────────────────

    def _stream_one_document(
        self,
        table_name: str,
        cm: Any,
        session: SourceSession,
        writer: Optional[ArangoWriter] = None,
    ) -> tuple[str, int]:
        table_def = self.schema.tables[table_name]
        target = cm.target_collection
        lpg = self._lpg
        # In the LPG layout every type shares one collection, so writes go there
        # while ``target`` stays the *label* — which keeps the per-table
        # progress and result reporting intact.
        write_to = lpg.node_collection if lpg is not None else target
        w = writer or self.writer

        # LPG collections are prepared once in run(); doing it per table would
        # let one table's drop erase the previous tables (see
        # _prepare_lpg_collections).
        if not self.dry_run and lpg is None:
            if self._should_skip_collection(w, target):
                return (target, 0)

        if not table_def.primary_key and not cm.key_fields:
            logger.warning(
                "table_has_no_primary_key",
                table=table_name,
                target=target,
                hint="Documents are keyed by all column values; identical rows collapse to one document",
            )

        transformer = NodeTransformer(
            table_def,
            collection_mapping=cm,
            key_separator=self.config.key_separator,
            type_overrides=self.config.type_overrides,
            # ``label`` defaults to cm.target_collection — the per-type name.
            lpg=lpg,
        )

        since_col = self._resolve_since_column(table_name)
        batch: list[dict[str, Any]] = []
        total = 0
        samples: list[dict[str, Any]] = []
        row_estimate = session.count_rows(
            table_name,
            since_column=since_col,
            since_value=self.since if since_col else None,
        )
        # The table has been read, so its collection may now be dropped (see _prepare_target).
        self._prepare_target(w, write_to, edge=False)

        delegate = transformer.has_delegated_expressions and not self.dry_run
        delegation_query = transformer.build_delegation_query() if delegate else ""
        ref_cols = transformer.delegated_reference_columns() if delegate else set()
        raw_batch: list[dict[str, Any]] = []
        gone: list[str] = []  # keys of rows flagged deleted (P6.20)
        if delegate:
            logger.info("aql_delegation_enabled", target=target, query=delegation_query)

        logger.info("stream_documents_start", table=table_name, target=target, rows=row_estimate)
        self._notify("start", target, 0, row_estimate)
        self._emit({"event": "start", "collection": target, "type": "document", "estimated_rows": row_estimate})

        for row in session.stream_rows(
            table_name,
            batch_size=self.batch_size,
            since_column=since_col,
            since_value=self.since if since_col else None,
        ):
            try:
                doc = transformer.transform_row(row)
            except UnkeyableRowError as exc:  # a NULL in the selected identity (#157)
                with self._lock:
                    errs = self.errors.setdefault(target, [])
                    if len(errs) < 50:
                        errs.append(f"row not loaded: {exc}")
                continue
            if self._soft_deletes.drops(table_name, row):
                gone.append(doc["_key"])
                if len(gone) >= self.batch_size:
                    self._remove_soft_deleted(w, write_to, target, gone)
                continue
            if len(samples) < self.PREVIEW_LIMIT:
                samples.append(doc)
            batch.append(doc)
            if delegate:
                raw_batch.append({c: _json_safe(row.get(c)) for c in ref_cols})
            if len(batch) >= self.batch_size:
                if not self.dry_run:
                    if not delegate or self._apply_delegation(
                            w, delegation_query, batch, raw_batch, target):
                        self._flush_batch(w, write_to, batch)
                total += len(batch)
                batch.clear()
                raw_batch.clear()
                self._notify("progress", target, total, row_estimate)
                self._emit({"event": "progress", "collection": target, "rows": total, "estimated_rows": row_estimate})

        if batch:
            if not self.dry_run:
                if not delegate or self._apply_delegation(
                        w, delegation_query, batch, raw_batch, target):
                    self._flush_batch(w, write_to, batch)
            total += len(batch)
        self._remove_soft_deleted(w, write_to, target, gone)

        if self.dry_run:
            with self._lock:
                self.previews[target] = samples

        self._notify("done", target, total, row_estimate)
        self._emit({"event": "done", "collection": target, "rows": total})
        logger.info("stream_documents_done", target=target, count=total)
        return (target, total)

    def _stream_one_edge(
        self,
        edge_def: Any,
        session: SourceSession,
        writer: Optional[ArangoWriter] = None,
    ) -> tuple[str, int]:
        table_name = edge_def.from_collection
        table_def = self.schema.tables[table_name]
        edge_name = edge_def.edge_collection
        lpg = self._lpg
        # One edge collection holds every type; ``edge_name`` stays the type.
        write_to = lpg.edge_collection if lpg is not None else edge_name
        w = writer or self.writer

        if not self.dry_run and lpg is None:
            if self._should_skip_collection(w, edge_name):
                return (edge_name, 0)

        from r2g.config import edge_end_mapping, selected_keys

        # Each end through the one rule every reader uses (r2g-arango#176): the
        # collection the relationship names, where its table is mapped more than once.
        ends = [edge_end_mapping(self.config, edge_def, end) for end in ("from", "to")]
        transformer = EdgeTransformer(
            edge_def,
            table_def,
            key_separator=self.config.key_separator,
            source_key_fields=selected_keys(self.config).get(edge_def.from_collection),
            from_name=ends[0].target_collection if ends[0] is not None else None,
            to_name=ends[1].target_collection if ends[1] is not None else None,
            # The endpoints' FULL label sets, so the copies on the edge match
            # what the node documents carry (P13.13). Passing only the primary
            # label would make filters on any additional label silently miss.
            from_labels=ends[0].labels if ends[0] is not None else None,
            to_labels=ends[1].labels if ends[1] is not None else None,
            lpg=lpg,
        )

        since_col = self._resolve_since_column(table_name)
        batch: list[dict[str, Any]] = []
        total = 0
        samples: list[dict[str, Any]] = []
        row_estimate = session.count_rows(
            table_name,
            since_column=since_col,
            since_value=self.since if since_col else None,
        )
        # The table has been read, so its collection may now be dropped (see _prepare_target).
        self._prepare_target(w, write_to, edge=True)

        logger.info("stream_edges_start", table=table_name, edge=edge_name, rows=row_estimate)
        self._notify("start", edge_name, 0, row_estimate)
        self._emit({"event": "start", "collection": edge_name, "type": "edge", "estimated_rows": row_estimate})

        gone: list[str] = []  # keys of edges from rows flagged deleted (P6.20)
        for row in session.stream_rows(
            table_name,
            batch_size=self.batch_size,
            since_column=since_col,
            since_value=self.since if since_col else None,
        ):
            doc = transformer.transform_row(row)
            if doc is not None and self._soft_deletes.drops(table_name, row):
                gone.append(doc["_key"])
                if len(gone) >= self.batch_size:
                    self._remove_soft_deleted(w, write_to, edge_name, gone)
            elif doc is not None:
                if len(samples) < self.PREVIEW_LIMIT:
                    samples.append(doc)
                batch.append(doc)
                if len(batch) >= self.batch_size:
                    if not self.dry_run:
                        self._flush_batch(w, write_to, batch)
                    total += len(batch)
                    batch.clear()
                    self._notify("progress", edge_name, total, row_estimate)
                    self._emit({
                        "event": "progress", "collection": edge_name,
                        "rows": total, "estimated_rows": row_estimate,
                    })

        if batch:
            if not self.dry_run:
                self._flush_batch(w, write_to, batch)
            total += len(batch)
        self._remove_soft_deleted(w, write_to, edge_name, gone)

        if self.dry_run:
            with self._lock:
                self.previews[edge_name] = samples

        self._notify("done", edge_name, total, row_estimate)
        self._emit({"event": "done", "collection": edge_name, "rows": total})
        logger.info("stream_edges_done", edge=edge_name, count=total)
        return (edge_name, total)

    # ── Phase orchestration ────────────────────────────────────────

    def _iter_document_jobs(
        self, *, log: bool = True, ignore_filters: bool = False,
    ) -> list[tuple[str, Any]]:
        ordered, cycles = topological_sort_tables(self.schema)
        if cycles and log:
            for cycle in cycles:
                logger.warning(
                    "circular_fk_dependency",
                    cycle=" -> ".join(cycle),
                    hint="Import order may not satisfy all FK dependencies",
                )
        # One job per document collection, so a table mapped to two collections fills
        # both, as transform-all does (r2g-arango#179). Keyed by table alone, the last
        # mapping used to win and the table's other collections were never written.
        cms_by_table: dict[str, list[Any]] = {}
        for cm in self.config.collections.values():
            if cm.collection_type == "document":
                cms_by_table.setdefault(cm.source_table, []).append(cm)
        jobs: list[tuple[str, Any]] = []
        for table_name in ordered:
            cms = cms_by_table.get(table_name)
            if not cms:
                continue
            if table_name not in self.schema.tables:
                if log:
                    logger.warning("stream_skip_unknown_table", table=table_name)
                continue
            if not self._should_include_table(table_name, ignore_filters=ignore_filters):
                if log:
                    logger.info("stream_skip_filtered_table", table=table_name)
                continue
            jobs.extend((table_name, cm) for cm in cms)
        return jobs

    def _iter_edge_jobs(
        self, *, log: bool = True, ignore_filters: bool = False,
    ) -> list[tuple[Any]]:
        jobs: list[tuple[Any]] = []
        for edge_def in self.config.edges:
            if edge_def.from_collection not in self.schema.tables:
                if log:
                    logger.warning(
                        "stream_edge_skip_unknown_table", table=edge_def.from_collection,
                    )
                continue
            if not self._should_include_table(
                edge_def.from_collection, ignore_filters=ignore_filters,
            ):
                if log:
                    logger.info(
                        "stream_edge_skip_filtered_table", table=edge_def.from_collection,
                    )
                continue
            jobs.append((edge_def,))
        return jobs

    def collections_touched(self) -> set[str]:
        """Every physical collection a run writes into or empties.

        These are the planned writes: a run drops only collections it writes (see
        :meth:`_plan_drops`), so under a table filter a shared collection it plans no
        write to is neither written nor emptied. A fingerprint must leave every one of
        them.
        """
        return {p.physical for p in self.planned_writes()}

    def planned_writes(self, *, ignore_filters: bool = False) -> list[PlannedWrite]:
        """What a run of this pipeline writes: one entry per document or edge job.

        The same jobs :meth:`run` executes, in the mapping's names and the
        physical collections (one shared node and one edge collection under LPG).
        ``stream --r2rml`` checks these against the R2RML before loading and
        stamps them after (r2g-arango#144). With ``ignore_filters`` it lists what an
        unfiltered run would write, so a caller can see which physical collections
        other tables also write into.
        """
        lpg = self._lpg
        planned = [
            PlannedWrite(
                table=table_name,
                collection=cm.target_collection,
                physical=lpg.node_collection if lpg is not None else cm.target_collection,
            )
            for table_name, cm in self._iter_document_jobs(log=False, ignore_filters=ignore_filters)
        ]
        planned.extend(
            PlannedWrite(
                table=edge_def.from_collection,
                collection=edge_def.edge_collection,
                physical=lpg.edge_collection if lpg is not None else edge_def.edge_collection,
            )
            for (edge_def,) in self._iter_edge_jobs(log=False, ignore_filters=ignore_filters)
        )
        return planned

    def _stream_documents(self, session: SourceSession) -> list[tuple[str, int]]:
        return [
            self._stream_one_document(table_name, cm, session=session)
            for (table_name, cm) in self._iter_document_jobs()
        ]

    def _stream_edges(self, session: SourceSession) -> list[tuple[str, int]]:
        return [
            self._stream_one_edge(edge_def, session=session)
            for (edge_def,) in self._iter_edge_jobs()
        ]

    def _run_parallel_phase(
        self,
        jobs: list[tuple[Any, ...]],
        phase_fn: str,
    ) -> list[tuple[str, int]]:
        """Run *jobs* in parallel, each on its own source session + ArangoDB writer."""
        results: list[tuple[str, int]] = []

        def worker(job_args: tuple) -> tuple[str, int]:
            w = self._make_writer()
            if not self.dry_run:
                w.connect()
            session = self.source_connector.open_session()
            try:
                if phase_fn == "doc":
                    result = self._stream_one_document(
                        job_args[0], job_args[1], session=session, writer=w
                    )
                else:
                    result = self._stream_one_edge(
                        job_args[0], session=session, writer=w
                    )
            finally:
                try:
                    session.close()
                except Exception:  # noqa: BLE001
                    pass
            if not self.dry_run:
                w.close()
            return result

        with ThreadPoolExecutor(max_workers=self.workers) as pool:
            futures = {pool.submit(worker, j): j for j in jobs}
            for future in as_completed(futures):
                results.append(future.result())

        return results

    def _run_parallel(
        self,
        graph_name: str | None,
    ) -> tuple[list[tuple[str, int]], list[tuple[str, int]]]:
        logger.info("parallel_streaming", workers=self.workers)
        doc_jobs = [(t, cm) for (t, cm) in self._iter_document_jobs()]
        edge_jobs = self._iter_edge_jobs()
        doc_results = self._run_parallel_phase(doc_jobs, "doc")
        edge_results = self._run_parallel_phase(edge_jobs, "edge")
        return doc_results, edge_results

    def run(
        self,
        graph_name: str | None = None,
        on_progress: ProgressFn | None = None,
        on_event: EventFn | None = None,
    ) -> dict[str, Any]:
        """Execute the full streaming pipeline.

        Single-worker mode opens one :class:`SourceSession` and reads
        documents then edges through it. Multi-worker mode opens one
        session per in-flight job (fresh snapshot per worker, matching
        the existing PG behaviour).
        """
        self._on_progress = on_progress
        self._on_event = on_event
        t0 = time.monotonic()
        if not self.dry_run:
            self.writer.ensure_database()
        self.writer.connect()
        if not self.dry_run:
            self._check_delegations()
            # A load is not checked against an R2RML here (``stream --r2rml`` does its
            # own check and records): a fingerprint a checked load left on a
            # collection this run writes must not vouch for it (r2g-arango#144).
            # Before any write, for every caller: the CLI, the Studio, MCP, reloads.
            self.fingerprints_cleared = strip_fingerprints(
                self.writer.db, self.collections_touched(),
            )

        # Nothing is dropped up front. Each job drops its collection, and the named graph
        # before the first collection, once it has read its table's row count; a source
        # that cannot be read, from the start or partway through, leaves every collection
        # not yet reached as it was (see _prepare_target). With --skip-existing nothing is
        # dropped: a collection that already holds documents is skipped whole.
        if not self.dry_run and self.drop_collections and not self.skip_existing:
            self._drops_pending = self._plan_drops()
            self._planned_any_drop = bool(self._drops_pending)
            self._graph_to_drop = graph_name if self._drops_pending else None

        # Hoisted out of the per-table path on purpose — see
        # _prepare_lpg_collections. Covers both the sequential and parallel
        # paths below, and provisions the vertex-centric indexes up front.
        if not self.dry_run and self._lpg is not None:
            self._prepare_lpg_collections()

        try:
            if self.workers > 1:
                doc_results, edge_results = self._run_parallel(graph_name)
            else:
                session = self.source_connector.open_session()
                try:
                    logger.info("source_snapshot_started",
                                source_type=type(self.source_connector).__name__)
                    doc_results = self._stream_documents(session)
                    edge_results = self._stream_edges(session)
                finally:
                    session.close()
        except Exception:
            self._restore_dropped_graph(graph_name)
            raise

        if not self.dry_run and graph_name:
            from r2g.config import ConfigManager

            edge_defs = ConfigManager.graph_edge_definitions(self.config)
            self.writer.create_named_graph(graph_name, edge_defs)

        self.writer.close()
        elapsed = time.monotonic() - t0

        self._emit({
            "event": "complete",
            "documents": len(doc_results),
            "edges": len(edge_results),
            "total_rows": sum(r[1] for r in doc_results) + sum(r[1] for r in edge_results),
            "elapsed_seconds": elapsed,
            "errors": sum(len(e) for e in self.errors.values()),
        })

        result: dict[str, Any] = {
            "documents": doc_results,
            "edges": edge_results,
            "elapsed_seconds": elapsed,
        }
        if self.errors:
            result["errors"] = self.errors
        if self.skipped:
            result["skipped"] = self.skipped
        if self.soft_deleted:
            result["soft_deleted"] = dict(self.soft_deleted)
        if self.fingerprints_cleared:
            result["fingerprints_cleared"] = self.fingerprints_cleared
        return result
