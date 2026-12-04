from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from r2g.connectors.arango_writer import ArangoWriter
from r2g.log import get_logger
from r2g.mapping_diff import ReloadAction, ReloadPlan
from r2g.types import RESERVED_ATTRIBUTES

logger = get_logger(__name__)

_RELOADS = {"reload_collection", "reload_edge"}
_CHANGES_COLLECTIONS = _RELOADS | {"drop_collection", "drop_edge", "rename_collection"}
#: The ``action`` of the one error a plan refused before any change carries.
REFUSED = "plan"


@dataclass
class ReloadReport:
    actions_executed: list[dict[str, str]] = field(default_factory=list)
    actions_skipped: list[dict[str, str]] = field(default_factory=list)
    errors: list[dict[str, str]] = field(default_factory=list)
    rows_reloaded: int = 0
    #: Collections whose ``_cdf_ingest`` record lost its mapping fingerprint before
    #: the reload wrote anything (r2g-arango#144).
    fingerprints_cleared: list[str] = field(default_factory=list)


class SelectiveReloader:
    def __init__(
        self,
        writer: ArangoWriter,
        plan: ReloadPlan,
        pg_conn_string: str | None = None,
        schema: Any = None,
        config: Any = None,
        batch_size: int = 10000,
        on_duplicate: str = "replace",
        pg_schema: str = "public",
        source_connector: Any = None,
        graph_name: str | None = None,
    ) -> None:
        self.writer = writer
        self.plan = plan
        self.pg_conn_string = pg_conn_string
        self.schema = schema
        self.config = config
        self.batch_size = batch_size
        self.on_duplicate = on_duplicate
        self.pg_schema = pg_schema
        self.source_connector = source_connector
        self.graph_name = graph_name

    def _has_source(self) -> bool:
        return self.source_connector is not None or self.pg_conn_string is not None

    def _make_pipeline(self, *, include_tables: set[str], drop_collections: bool):
        """Build a StreamingPipeline for a targeted reload, preferring a live
        source connector over a raw connection string."""
        from r2g.streaming.pipeline import StreamingPipeline

        kwargs: dict[str, Any] = dict(
            arango_writer=self.writer,
            schema=self.schema,
            config=self.config,
            batch_size=self.batch_size,
            on_duplicate=self.on_duplicate,
            pg_schema=self.pg_schema,
            drop_collections=drop_collections,
            include_tables=include_tables,
        )
        if self.source_connector is not None:
            kwargs["source_connector"] = self.source_connector
        else:
            kwargs["pg_conn_string"] = self.pg_conn_string
        return StreamingPipeline(**kwargs)

    def execute(self, dry_run: bool = False) -> ReloadReport:
        """Execute the reload plan. Returns a report of what was done.

        The plan stops at the first failed action: later actions assume the earlier ones
        happened, and a drop that runs after a failed step loses data that nothing reloads.

        Before any action writes, the mapping fingerprint is removed from the
        ``_cdf_ingest`` record of every collection the new mapping writes and every
        collection the plan names (renamed, dropped or reloaded ones included): a
        reload is not checked against an R2RML, so a fingerprint a checked load left
        must not vouch for what it writes (r2g-arango#144). Every caller gets this:
        the CLI's ``selective-reload`` and the Studio's migrate endpoint.
        """
        report = ReloadReport()
        if dry_run:
            for action in self.plan.actions:
                report.actions_skipped.append({
                    "action": action.action_type,
                    "collection": action.collection,
                    "reason": action.reason,
                })
            return report

        types = {a.action_type for a in self.plan.actions}
        missing = [
            what for what, given in (
                ("source connection", self._has_source()),
                ("schema", self.schema is not None),
                ("mapping config", self.config is not None),
            ) if not given
        ]
        if types & _RELOADS and missing:
            # Refuse before any change: dropping and then skipping the reload loses the data.
            report.errors.append({
                "action": REFUSED,
                "collection": "",
                "error": f"the plan reloads data but no {' or '.join(missing)} was given; "
                "nothing was changed",
            })
            return report

        if self.plan.actions:
            report.fingerprints_cleared = sorted(self._clear_fingerprints())

        # ArangoDB refuses to drop or rename a collection that is part of a named graph
        # (ERR 1942), so the definition goes first; the collections are kept. Its edge
        # definitions are read first so a failed plan can put it back.
        # A rebuild drops the graph too (create_named_graph), so it is saved for restore.
        graph = self.graph_name if types & (_CHANGES_COLLECTIONS | {"rebuild_graph"}) else None
        saved = self.writer.named_graph_edge_definitions(graph) if graph else None
        if graph and saved is not None:
            self.writer.drop_named_graph(graph)
        try:
            for action in self.plan.actions:
                if not self._run_action(action, report):
                    break
            if saved is not None and not report.errors and not _rebuilt(report):
                self._run_action(
                    ReloadAction(
                        action_type="rebuild_graph", collection="", reason="restore named graph"
                    ),
                    report,
                )
        finally:
            if graph and saved is not None and not _rebuilt(report):
                self._restore_graph(graph, saved, report)
        return report

    def _run_action(self, action: ReloadAction, report: ReloadReport) -> bool:
        """Run one action; a failure lands in the report. True when it did not fail."""
        try:
            self._dispatch(action, report)
            return True
        except Exception as e:
            report.errors.append({
                "action": action.action_type,
                "collection": action.collection,
                "error": str(e),
            })
            logger.error(
                "selective_reload_action_failed",
                action=action.action_type,
                collection=action.collection,
                error=str(e),
            )
            return False

    def _restore_graph(
        self, graph: str, saved: list[dict[str, Any]], report: ReloadReport
    ) -> None:
        """Put back the graph a failed plan dropped, over the collections that still exist
        (creating a graph creates its missing collections, which would leave empty ones)."""
        has = self.writer.db.has_collection
        defs, left_out, trimmed = [], [], []
        for d in saved:
            keys = ("from_vertex_collections", "to_vertex_collections")
            ends = {k: [c for c in d[k] if has(c)] for k in keys}
            if has(d["edge_collection"]) and all(ends.values()):
                defs.append({"edge_collection": d["edge_collection"], **ends})
                if any(len(ends[k]) < len(d[k]) for k in keys):
                    trimmed.append(d["edge_collection"])
            else:
                left_out.append(d["edge_collection"])
        reason = (
            f"the plan did not finish; restored {len(defs)} of {len(saved)} edge definitions "
            "of the graph it dropped"
        )
        gone = [f"left out: {', '.join(left_out)}"] if left_out else []
        gone += [f"trimmed: {', '.join(trimmed)}"] if trimmed else []
        if gone:
            reason += f" (a collection is gone; {'; '.join(gone)})"
        try:
            self.writer.create_named_graph(graph, defs)
            report.actions_executed.append({
                "action": "restore_graph",
                "collection": graph,
                "reason": reason,
            })
        except Exception as e:
            report.errors.append({"action": "restore_graph", "collection": graph, "error": str(e)})
            logger.error("selective_reload_graph_restore_failed", graph=graph, error=str(e))

    def _clear_fingerprints(self) -> set[str]:
        from r2g.cdc.snowflake_streams import FreshnessRecorder, clear_mapping_fingerprints

        db = self.writer.db
        cleared: set[str] = set()
        if self.schema is not None and self.config is not None:
            cleared |= clear_mapping_fingerprints(db, self.schema, self.config)
        named = set()
        for action in self.plan.actions:
            named.add(action.collection)
            for key in ("old_name", "new_name"):
                value = action.params.get(key)
                if isinstance(value, str) and value:
                    named.add(value)
        recorder = FreshnessRecorder(db, {"plan": named})
        recorder.settle_mapping_hashes()
        return cleared | set(recorder.cleared)

    def _dispatch(self, action: ReloadAction, report: ReloadReport) -> None:
        handlers = {
            "rename_collection": self._rename_collection,
            "drop_collection": self._drop_collection,
            "reload_collection": self._reload_collection,
            "drop_edge": self._drop_edge,
            "reload_edge": self._reload_edge,
            "aql_update": self._aql_update,
            "rebuild_graph": self._rebuild_graph,
        }
        handler = handlers.get(action.action_type)
        if handler is None:
            logger.warning("unknown_action_type", action_type=action.action_type)
            return
        handler(action, report)

    def _rename_collection(self, action: ReloadAction, report: ReloadReport) -> None:
        old_name = action.params.get("old_name") or action.collection
        new_name = action.params.get("new_name") or (
            action.reason.split("'")[1] if "'" in action.reason else action.collection
        )
        if old_name == new_name:
            return
        db = self.writer.db
        if db.has_collection(new_name) and db.has_collection(old_name):
            # An earlier failed run can leave the new name created empty beside the data.
            if db.collection(new_name).count():
                raise RuntimeError(
                    f"cannot rename {old_name!r} to {new_name!r}: {new_name!r} already holds "
                    "documents"
                )
            db.delete_collection(new_name)
        # Idempotent: if the new collection already exists (e.g. rerun), skip.
        if self.writer.db.has_collection(new_name):
            report.actions_skipped.append({
                "action": "rename_collection",
                "collection": f"{old_name} -> {new_name}",
                "reason": "target collection already exists",
            })
            return
        if not self.writer.db.has_collection(old_name):
            report.actions_skipped.append({
                "action": "rename_collection",
                "collection": f"{old_name} -> {new_name}",
                "reason": "source collection not found",
            })
            return
        self.writer.db.collection(old_name).rename(new_name)
        report.actions_executed.append({
            "action": "rename_collection",
            "collection": f"{old_name} -> {new_name}",
            "reason": action.reason,
        })

    def _drop_collection(self, action: ReloadAction, report: ReloadReport) -> None:
        self.writer.drop_collection(action.collection)
        report.actions_executed.append({
            "action": "drop_collection",
            "collection": action.collection,
            "reason": action.reason,
        })

    def _drop_edge(self, action: ReloadAction, report: ReloadReport) -> None:
        self.writer.drop_collection(action.collection)
        report.actions_executed.append({
            "action": "drop_edge",
            "collection": action.collection,
            "reason": action.reason,
        })

    def _reload_collection(self, action: ReloadAction, report: ReloadReport) -> None:
        """Reload a single document collection from the source."""
        target_tables = set()
        for cm in self.config.collections.values():
            if cm.target_collection == action.collection:
                target_tables.add(cm.source_table)

        if not target_tables:
            report.actions_skipped.append({
                "action": "reload_collection",
                "collection": action.collection,
                "reason": "no source table found for this collection",
            })
            return

        pipeline = self._make_pipeline(include_tables=target_tables, drop_collections=True)
        results = pipeline.run()
        _raise_on_row_errors(results)
        rows = sum(c for _, c in results.get("documents", []))
        report.rows_reloaded += rows
        report.actions_executed.append({
            "action": "reload_collection",
            "collection": action.collection,
            "reason": action.reason,
            "rows": str(rows),
        })

    def _reload_edge(self, action: ReloadAction, report: ReloadReport) -> None:
        """Reload a single edge collection from the source."""
        # Every relationship stored in the collection: it is dropped whole below, so each
        # must be written back, not only the first one found (#124 follow-up).
        edge_defs = [e for e in self.config.edges if e.edge_collection == action.collection]

        if not edge_defs:
            report.actions_skipped.append({
                "action": "reload_edge",
                "collection": action.collection,
                "reason": "edge definition not found in config",
            })
            return

        self.writer.drop_collection(action.collection)
        self.writer.ensure_collection(action.collection, edge=True)

        pipeline = self._make_pipeline(
            include_tables={e.from_collection for e in edge_defs}, drop_collections=False
        )
        results = pipeline.run()
        _raise_on_row_errors(results)
        rows = sum(c for _, c in results.get("edges", []))
        report.rows_reloaded += rows
        report.actions_executed.append({
            "action": "reload_edge",
            "collection": action.collection,
            "reason": action.reason,
            "rows": str(rows),
        })

    def _aql_update(self, action: ReloadAction, report: ReloadReport) -> None:
        """Execute an AQL query for in-place data migration."""
        if action.aql_query is None:
            report.actions_skipped.append({
                "action": "aql_update",
                "collection": action.collection,
                "reason": "no AQL query provided",
            })
            return

        # Never let an attribute-rename touch an ArangoDB system attribute.
        if RESERVED_ATTRIBUTES & {action.params.get("old_name"), action.params.get("new_name")}:
            report.actions_skipped.append({
                "action": "aql_update",
                "collection": action.collection,
                "reason": "refusing to rename a reserved system attribute",
            })
            return

        # Collection-name binds plus any structured params the planner attached
        # (e.g. {"old_name", "new_name"} for an attribute rename).
        bind_vars: dict[str, Any] = {
            "@edge_collection": action.collection,
            "@coll": action.collection,
        }
        bind_vars.update(action.params)
        try:
            self.writer.db.aql.execute(action.aql_query, bind_vars=bind_vars)
        except Exception as e:
            # Retry without the (often unused) edge-collection bind for queries
            # that only reference @@coll.
            retry_vars = {k: v for k, v in bind_vars.items() if k != "@edge_collection"}
            try:
                self.writer.db.aql.execute(action.aql_query, bind_vars=retry_vars)
            except Exception:
                raise e
        report.actions_executed.append({
            "action": "aql_update",
            "collection": action.collection,
            "reason": action.reason,
        })

    def _rebuild_graph(self, action: ReloadAction, report: ReloadReport) -> None:
        """Recreate the named graph so its edge definitions reference current
        collection names (collections themselves are preserved)."""
        if not self.graph_name or self.config is None:
            report.actions_skipped.append({
                "action": "rebuild_graph",
                "collection": self.graph_name or "",
                "reason": "no graph name or config available",
            })
            return
        from r2g.config import ConfigManager

        edge_defs = ConfigManager.graph_edge_definitions(self.config)
        self.writer.create_named_graph(self.graph_name, edge_defs)
        report.actions_executed.append({
            "action": "rebuild_graph",
            "collection": self.graph_name,
            "reason": action.reason,
        })


def _raise_on_row_errors(results: dict[str, Any]) -> None:
    """A reload whose rows failed is a failed action, not a reload of every row read."""
    errors: dict[str, list[str]] = results.get("errors") or {}
    failed = sum(len(e) for e in errors.values())
    if failed:
        where = ", ".join(sorted(errors))
        raise RuntimeError(f"{failed} row error(s) while reloading {where}")


def _rebuilt(report: ReloadReport) -> bool:
    return any(a["action"] == "rebuild_graph" for a in report.actions_executed)
