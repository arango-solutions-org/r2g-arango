from __future__ import annotations

import sys
from unittest.mock import MagicMock

import click
import pytest
from typer.testing import CliRunner

from r2g.main import app
from r2g.mapping_diff import ReloadAction, ReloadPlan
from r2g.selective_reload import ReloadReport, SelectiveReloader

pytestmark = pytest.mark.usefixtures("named_database")

runner = CliRunner()


def plain_output(result) -> str:
    """Strip Rich/Typer ANSI styling so help assertions are version-stable."""
    return click.unstyle(result.output)


@pytest.fixture(autouse=True)
def _reset_structlog():
    yield
    import structlog

    structlog.reset_defaults()
    structlog.configure(
        wrapper_class=structlog.make_filtering_bound_logger(0),
        logger_factory=structlog.PrintLoggerFactory(file=sys.stderr),
    )


def _mock_writer() -> MagicMock:
    writer = MagicMock()
    writer.drop_collection.return_value = True
    writer.ensure_collection.return_value = None
    writer.db.collection.return_value.rename.return_value = None
    writer.db.aql.execute.return_value = None
    return writer


class TestSelectiveReloader:
    def test_dry_run_skips_all_actions(self):
        plan = ReloadPlan(actions=[
            ReloadAction(action_type="drop_collection", collection="col1", reason="removed"),
            ReloadAction(action_type="drop_edge", collection="edge1", reason="removed"),
        ])
        reloader = SelectiveReloader(writer=_mock_writer(), plan=plan)
        report = reloader.execute(dry_run=True)

        assert len(report.actions_skipped) == 2
        assert len(report.actions_executed) == 0
        assert len(report.errors) == 0

    def test_drop_collection_dispatches(self):
        writer = _mock_writer()
        plan = ReloadPlan(actions=[
            ReloadAction(action_type="drop_collection", collection="old_coll", reason="removed"),
        ])
        reloader = SelectiveReloader(writer=writer, plan=plan)
        report = reloader.execute()

        writer.drop_collection.assert_called_once_with("old_coll")
        assert len(report.actions_executed) == 1
        assert report.actions_executed[0]["action"] == "drop_collection"

    def test_drop_edge_dispatches(self):
        writer = _mock_writer()
        plan = ReloadPlan(actions=[
            ReloadAction(action_type="drop_edge", collection="edge_coll", reason="removed edge"),
        ])
        reloader = SelectiveReloader(writer=writer, plan=plan)
        report = reloader.execute()

        writer.drop_collection.assert_called_once_with("edge_coll")
        assert len(report.actions_executed) == 1
        assert report.actions_executed[0]["action"] == "drop_edge"

    def test_rename_collection_calls_rename(self):
        writer = _mock_writer()
        # old exists, new does not (so the idempotency guard lets the rename run)
        writer.db.has_collection.side_effect = lambda n: n == "old_name"
        plan = ReloadPlan(actions=[
            ReloadAction(
                action_type="rename_collection",
                collection="old_name",
                reason="renamed to 'new_name'",
                params={"old_name": "old_name", "new_name": "new_name"},
            ),
        ])
        reloader = SelectiveReloader(writer=writer, plan=plan)
        report = reloader.execute()

        writer.db.collection.assert_called_with("old_name")
        writer.db.collection("old_name").rename.assert_called_with("new_name")
        assert len(report.actions_executed) == 1
        assert "old_name -> new_name" in report.actions_executed[0]["collection"]

    def test_aql_update_calls_execute(self):
        writer = _mock_writer()
        aql = "FOR doc IN @@coll UPDATE doc WITH {x: 1} IN @@coll"
        plan = ReloadPlan(actions=[
            ReloadAction(
                action_type="aql_update",
                collection="my_coll",
                reason="update fields",
                aql_query=aql,
            ),
        ])
        reloader = SelectiveReloader(writer=writer, plan=plan)
        report = reloader.execute()

        writer.db.aql.execute.assert_called_once_with(
            aql,
            bind_vars={"@edge_collection": "my_coll", "@coll": "my_coll"},
        )
        assert len(report.actions_executed) == 1
        assert report.actions_executed[0]["action"] == "aql_update"

    def test_aql_update_binds_params(self):
        writer = _mock_writer()
        plan = ReloadPlan(actions=[
            ReloadAction(
                action_type="aql_update",
                collection="users",
                reason="rename property",
                aql_query=(
                    "FOR doc IN @@coll REPLACE doc WITH "
                    "MERGE(UNSET(doc,@old_name),{@new_name: doc.@old_name}) IN @@coll"
                ),
                params={"old_name": "first_name", "new_name": "firstName"},
            ),
        ])
        reloader = SelectiveReloader(writer=writer, plan=plan)
        reloader.execute()

        _, kwargs = writer.db.aql.execute.call_args
        assert kwargs["bind_vars"]["old_name"] == "first_name"
        assert kwargs["bind_vars"]["new_name"] == "firstName"
        assert kwargs["bind_vars"]["@coll"] == "users"

    def test_rebuild_graph_recreates_named_graph(self):
        from r2g.types import CollectionMapping, EdgeDefinition, MappingConfig

        writer = _mock_writer()
        config = MappingConfig(
            collections={
                "users": CollectionMapping(source_table="users", target_collection="Users"),
                "orders": CollectionMapping(source_table="orders", target_collection="Orders"),
            },
            edges=[EdgeDefinition(
                edge_collection="userOrders", from_collection="users",
                to_collection="orders", from_field="id", to_field="user_id",
            )],
        )
        plan = ReloadPlan(actions=[
            ReloadAction(action_type="rebuild_graph", collection="", reason="after rename"),
        ])
        reloader = SelectiveReloader(writer=writer, plan=plan, config=config, graph_name="g1")
        report = reloader.execute()

        writer.create_named_graph.assert_called_once()
        gname, defs = writer.create_named_graph.call_args[0]
        assert gname == "g1"
        # vertex collections resolved to target names
        assert defs[0]["from_vertex_collections"] == ["Users"]
        assert defs[0]["to_vertex_collections"] == ["Orders"]
        assert len(report.actions_executed) == 1

    def test_rebuild_graph_gives_a_shared_edge_collection_one_definition(
        self, shared_edge_collection
    ):
        """r2g-arango#160: a reload that succeeded then failed to rebuild the graph,
        because a collection two relationships share got two definitions (ERR 1920)."""
        _, config, expected = shared_edge_collection
        writer = _mock_writer()
        plan = ReloadPlan(actions=[
            ReloadAction(action_type="rebuild_graph", collection="", reason="after reload"),
        ])
        report = SelectiveReloader(writer=writer, plan=plan, config=config, graph_name="g").execute()
        writer.create_named_graph.assert_called_once_with("g", expected)
        assert report.errors == []

    def test_rebuild_graph_without_name_skips(self):
        writer = _mock_writer()
        plan = ReloadPlan(actions=[
            ReloadAction(action_type="rebuild_graph", collection="", reason="x"),
        ])
        reloader = SelectiveReloader(writer=writer, plan=plan, graph_name=None)
        report = reloader.execute()
        writer.create_named_graph.assert_not_called()
        assert len(report.actions_skipped) == 1

    def test_rename_collection_skips_when_target_exists(self):
        writer = _mock_writer()
        writer.db.has_collection.side_effect = lambda name: name == "new"  # already renamed
        plan = ReloadPlan(actions=[
            ReloadAction(
                action_type="rename_collection", collection="old", reason="renamed to 'new'",
                params={"old_name": "old", "new_name": "new"},
            ),
        ])
        reloader = SelectiveReloader(writer=writer, plan=plan)
        report = reloader.execute()
        writer.db.collection("old").rename.assert_not_called()
        assert len(report.actions_skipped) == 1

    def test_aql_update_without_query_skips(self):
        writer = _mock_writer()
        plan = ReloadPlan(actions=[
            ReloadAction(
                action_type="aql_update",
                collection="my_coll",
                reason="update fields",
                aql_query=None,
            ),
        ])
        reloader = SelectiveReloader(writer=writer, plan=plan)
        report = reloader.execute()

        writer.db.aql.execute.assert_not_called()
        assert len(report.actions_skipped) == 1

    def test_unknown_action_type_handled(self):
        writer = _mock_writer()
        plan = ReloadPlan(actions=[
            ReloadAction(action_type="teleport", collection="x", reason="magic"),
        ])
        reloader = SelectiveReloader(writer=writer, plan=plan)
        report = reloader.execute()

        assert len(report.actions_executed) == 0
        assert len(report.errors) == 0
        assert len(report.actions_skipped) == 0

    def test_error_captured_in_report(self):
        writer = _mock_writer()
        writer.drop_collection.side_effect = RuntimeError("boom")
        plan = ReloadPlan(actions=[
            ReloadAction(action_type="drop_collection", collection="fail_coll", reason="test"),
        ])
        reloader = SelectiveReloader(writer=writer, plan=plan)
        report = reloader.execute()

        assert len(report.errors) == 1
        assert report.errors[0]["error"] == "boom"
        assert report.errors[0]["collection"] == "fail_coll"

    @pytest.mark.parametrize("reload_type", ["reload_collection", "reload_edge"])
    def test_plan_that_reloads_without_a_source_changes_nothing(self, reload_type):
        """A drop followed by a reload that cannot run lost the data and reported no error:
        the reload was skipped, the drop was not, and the next diff was empty."""
        writer = _mock_writer()
        plan = ReloadPlan(actions=[
            ReloadAction(action_type="drop_edge", collection="X", reason="changed"),
            ReloadAction(action_type=reload_type, collection="X", reason="changed"),
        ])
        report = SelectiveReloader(writer=writer, plan=plan, pg_conn_string=None).execute()

        writer.drop_collection.assert_not_called()
        assert report.actions_executed == []
        assert len(report.errors) == 1
        assert "nothing was changed" in report.errors[0]["error"]

    def test_the_refusal_names_only_what_is_missing(self):
        """The CLI always passes a schema and a config, so its refusal is about the source."""
        from r2g.selective_reload import REFUSED
        from r2g.types import MappingConfig, Schema

        plan = ReloadPlan(actions=[
            ReloadAction(action_type="reload_collection", collection="X", reason="changed"),
        ])
        report = SelectiveReloader(writer=_mock_writer(), plan=plan, schema=Schema(),
                                   config=MappingConfig()).execute()
        assert report.errors == [{
            "action": REFUSED, "collection": "",
            "error": "the plan reloads data but no source connection was given; nothing was changed",
        }]

    def test_plan_stops_at_the_first_failed_action(self):
        writer = _mock_writer()
        writer.drop_collection.side_effect = [RuntimeError("boom"), True]
        plan = ReloadPlan(actions=[
            ReloadAction(action_type="drop_collection", collection="a", reason="removed"),
            ReloadAction(action_type="drop_collection", collection="b", reason="removed"),
        ])
        report = SelectiveReloader(writer=writer, plan=plan).execute()

        assert writer.drop_collection.call_count == 1
        assert [e["collection"] for e in report.errors] == ["a"]

    def test_rename_when_both_names_hold_documents_is_an_error(self):
        """After a failed rename the new name could be created empty; the retry skipped
        the rename as already done and reported success with the data under the old name."""
        writer = _mock_writer()
        writer.db.has_collection.return_value = True
        writer.db.collection.return_value.count.return_value = 3
        plan = ReloadPlan(actions=[
            ReloadAction(
                action_type="rename_collection", collection="old", reason="renamed",
                params={"old_name": "old", "new_name": "new"},
            ),
        ])
        report = SelectiveReloader(writer=writer, plan=plan).execute()

        writer.db.collection.return_value.rename.assert_not_called()
        assert "'new' already holds documents" in report.errors[0]["error"]

    def test_rename_replaces_an_empty_collection_left_under_the_new_name(self):
        writer = _mock_writer()
        exists = {"old", "new"}
        writer.db.has_collection.side_effect = lambda name: name in exists
        writer.db.delete_collection.side_effect = exists.discard
        writer.db.collection.return_value.count.return_value = 0
        plan = ReloadPlan(actions=[
            ReloadAction(
                action_type="rename_collection", collection="old", reason="renamed",
                params={"old_name": "old", "new_name": "new"},
            ),
        ])
        report = SelectiveReloader(writer=writer, plan=plan).execute()

        writer.db.delete_collection.assert_called_once_with("new")
        writer.db.collection("old").rename.assert_called_once_with("new")
        assert report.errors == []

    @staticmethod
    def _graph_writer(calls: list[str]) -> MagicMock:
        writer = _mock_writer()
        saved = [{"edge_collection": "e", "from_vertex_collections": ["a"],
                  "to_vertex_collections": ["gone"]},
                 {"edge_collection": "e2", "from_vertex_collections": ["a"],
                  "to_vertex_collections": ["a"]}]
        writer.named_graph_edge_definitions.return_value = saved
        writer.drop_named_graph.side_effect = lambda g: calls.append("drop_graph") or True
        writer.drop_collection.side_effect = lambda c: calls.append("drop " + c) or True
        writer.db.has_collection.side_effect = lambda c: c != "gone"
        return writer

    def test_named_graph_is_dropped_before_collections_and_restored(self):
        """ArangoDB refuses to drop a collection that belongs to a named graph (ERR 1942),
        so every drop in a reload failed once a graph existed."""
        from r2g.types import CollectionMapping, MappingConfig

        calls: list[str] = []
        writer = self._graph_writer(calls)
        config = MappingConfig(
            collections={"a": CollectionMapping(source_table="a", target_collection="a")}
        )
        plan = ReloadPlan(actions=[
            ReloadAction(action_type="drop_collection", collection="x", reason="removed"),
        ])
        report = SelectiveReloader(
            writer=writer, plan=plan, config=config, graph_name="g"
        ).execute()

        assert calls == ["drop_graph", "drop x"]
        writer.create_named_graph.assert_called_once_with("g", [])  # the new mapping's
        assert report.errors == []

    def test_a_failed_plan_restores_the_graph_it_dropped(self):
        """The graph was dropped before the plan and rebuilt only on success, so a failed
        plan left the database with no graph."""
        calls: list[str] = []
        writer = self._graph_writer(calls)
        writer.db.aql.execute.side_effect = RuntimeError("bad query")
        plan = ReloadPlan(actions=[
            ReloadAction(action_type="drop_collection", collection="x", reason="removed"),
            ReloadAction(action_type="aql_update", collection="a", reason="r", aql_query="Q"),
        ])
        report = SelectiveReloader(writer=writer, plan=plan, graph_name="g").execute()

        assert [e["action"] for e in report.errors] == ["aql_update"]
        # Only the definitions whose collections still exist: a graph creates missing ones.
        writer.create_named_graph.assert_called_once_with("g", [
            {"edge_collection": "e2", "from_vertex_collections": ["a"],
             "to_vertex_collections": ["a"]},
        ])
        assert report.actions_executed[-1]["action"] == "restore_graph"
        # It said "restored" while leaving a definition out (review of #158, minor 7).
        assert "restored 1 of 2 edge definitions" in report.actions_executed[-1]["reason"]
        assert "(a collection is gone; left out: e)" in report.actions_executed[-1]["reason"]

    def test_a_restored_definition_with_fewer_endpoints_is_trimmed_not_left_out(self):
        """A definition restored without its missing endpoint was also listed as left out:
        "restored 2 of 2 ... left out: e" (audit of #158)."""
        calls: list[str] = []
        writer = self._graph_writer(calls)
        writer.named_graph_edge_definitions.return_value = [
            {"edge_collection": "e", "from_vertex_collections": ["a", "gone"],
             "to_vertex_collections": ["a"]},
            {"edge_collection": "e2", "from_vertex_collections": ["a"],
             "to_vertex_collections": ["a"]},
        ]
        writer.db.aql.execute.side_effect = RuntimeError("bad query")
        plan = ReloadPlan(actions=[
            ReloadAction(action_type="drop_collection", collection="x", reason="removed"),
            ReloadAction(action_type="aql_update", collection="a", reason="r", aql_query="Q"),
        ])
        report = SelectiveReloader(writer=writer, plan=plan, graph_name="g").execute()

        writer.create_named_graph.assert_called_once_with("g", [
            {"edge_collection": "e", "from_vertex_collections": ["a"],
             "to_vertex_collections": ["a"]},
            {"edge_collection": "e2", "from_vertex_collections": ["a"],
             "to_vertex_collections": ["a"]},
        ])
        reason = report.actions_executed[-1]["reason"]
        assert "restored 2 of 2 edge definitions" in reason
        assert reason.endswith("(a collection is gone; trimmed: e)")

    def test_a_failed_rebuild_lands_in_the_report(self):
        """The rebuild ran outside the error handling, so its exception escaped execute()."""
        from r2g.types import CollectionMapping, MappingConfig

        calls: list[str] = []
        writer = self._graph_writer(calls)
        writer.create_named_graph.side_effect = [RuntimeError("ERR 1921"), None]
        config = MappingConfig(
            collections={"a": CollectionMapping(source_table="a", target_collection="a")}
        )
        plan = ReloadPlan(actions=[
            ReloadAction(action_type="drop_collection", collection="x", reason="removed"),
        ])
        report = SelectiveReloader(
            writer=writer, plan=plan, config=config, graph_name="g"
        ).execute()

        assert [e["action"] for e in report.errors] == ["rebuild_graph"]
        assert report.actions_executed[-1]["action"] == "restore_graph"

    def test_a_failed_standalone_rebuild_restores_the_graph(self):
        """A plan with only a rebuild saved nothing, and the rebuild drops the graph before
        creating it, so a failed rebuild left the graph deleted."""
        from r2g.types import CollectionMapping, MappingConfig

        calls: list[str] = []
        writer = self._graph_writer(calls)
        writer.create_named_graph.side_effect = [RuntimeError("ERR 1921"), None]
        config = MappingConfig(
            collections={"a": CollectionMapping(source_table="a", target_collection="a")}
        )
        plan = ReloadPlan(actions=[
            ReloadAction(action_type="rebuild_graph", collection="", reason="r"),
        ])
        report = SelectiveReloader(
            writer=writer, plan=plan, config=config, graph_name="g"
        ).execute()

        assert [e["action"] for e in report.errors] == ["rebuild_graph"]
        assert report.actions_executed[-1]["action"] == "restore_graph"

    def test_reload_with_failed_rows_is_an_error(self, monkeypatch):
        """Row errors were ignored: 9 of 10 failing rows reported 10 rows reloaded."""
        from r2g.types import CollectionMapping, MappingConfig

        config = MappingConfig(
            collections={"t": CollectionMapping(source_table="t", target_collection="t")}
        )
        pipeline = MagicMock()
        pipeline.run.return_value = {"documents": [("t", 10)], "errors": {"t": ["e"] * 9}}
        reloader = SelectiveReloader(
            writer=_mock_writer(),
            plan=ReloadPlan(actions=[
                ReloadAction(action_type="reload_collection", collection="t", reason="r"),
            ]),
            pg_conn_string="postgresql://x",
            schema=MagicMock(),
            config=config,
        )
        monkeypatch.setattr(reloader, "_make_pipeline", lambda **kw: pipeline)
        report = reloader.execute()

        assert report.actions_executed == []
        assert "9 row error(s)" in report.errors[0]["error"]

    def test_reload_edge_writes_back_every_relationship_in_the_collection(self, monkeypatch):
        """The edge collection is dropped whole, so every relationship stored in it is
        reloaded: two tables writing into ``wrote`` both have theirs written back. Only
        the first was, and the other's edges were lost."""
        from r2g.types import CollectionMapping, EdgeDefinition, MappingConfig

        config = MappingConfig(
            collections={t: CollectionMapping(source_table=t, target_collection=t)
                         for t in ("authors", "books", "members")},
            edges=[EdgeDefinition(edge_collection="wrote", from_collection="books",
                                  to_collection="authors", from_fields=["author_id"],
                                  to_fields=["id"]),
                   EdgeDefinition(edge_collection="wrote", from_collection="authors",
                                  to_collection="members", from_fields=["id"],
                                  to_fields=["id"])])
        plan = ReloadPlan(actions=[ReloadAction(action_type="reload_edge", collection="wrote",
                                                reason="r")])
        reloader = SelectiveReloader(_mock_writer(), plan, schema=MagicMock(), config=config,
                                     source_connector=MagicMock())
        asked: list[set[str]] = []

        def make_pipeline(*, include_tables, drop_collections):
            asked.append(set(include_tables))
            run = MagicMock(return_value={"documents": [], "edges": [("wrote", 2)]})
            return MagicMock(run=run)

        monkeypatch.setattr(reloader, "_make_pipeline", make_pipeline)
        report = reloader.execute()
        assert asked == [{"books", "authors"}], report
        assert not report.errors

    def test_empty_plan_produces_empty_report(self):
        plan = ReloadPlan()
        reloader = SelectiveReloader(writer=_mock_writer(), plan=plan)
        report = reloader.execute()

        assert report == ReloadReport()
        assert report.rows_reloaded == 0


class _StampDB:
    """The python-arango calls the fingerprint clearing makes, with their signatures."""

    def __init__(self, stamps):
        self.docs = {"_cdf_ingest": {k: dict(v) for k, v in stamps.items()}}

    def has_collection(self, name):
        return name in self.docs

    def create_collection(self, name, system=False):
        self.docs[name] = {}

    def collection(self, name):
        docs = self.docs[name]

        class _C:
            def get(self, key):
                return docs.get(key)

            def insert_many(self, documents, overwrite=False, raise_on_document_error=False):
                assert overwrite and raise_on_document_error
                for d in documents:
                    docs[d["_key"]] = dict(d)

        return _C()


class TestReloadClearsFingerprints:
    """A reload is not checked against an R2RML: it removes fingerprints first (#144)."""

    @staticmethod
    def _db():
        return _StampDB({
            name: {"_key": name, "ingested_at": "2026-12-01T00:00:00+00:00", "mapping_sha256": "ab" * 32}
            for name in ("old_coll", "renamed_to", "untouched")
        })

    def test_fingerprints_go_before_the_first_action_writes(self):
        db = self._db()
        writer = _mock_writer()
        writer.db = db
        seen = []
        writer.drop_collection.side_effect = lambda name: seen.append(
            "mapping_sha256" in db.docs["_cdf_ingest"][name]
        ) or True
        plan = ReloadPlan(actions=[
            ReloadAction(action_type="drop_collection", collection="old_coll", reason="removed"),
            ReloadAction(action_type="rename_collection", collection="x", reason="r",
                         params={"old_name": "x", "new_name": "renamed_to"}),
        ])
        report = SelectiveReloader(writer=writer, plan=plan).execute()
        assert seen == [False]  # already gone when the drop ran
        assert report.fingerprints_cleared == ["old_coll", "renamed_to"]
        assert db.docs["_cdf_ingest"]["untouched"]["mapping_sha256"] == "ab" * 32

    def test_a_dry_run_clears_nothing(self):
        db = self._db()
        writer = _mock_writer()
        writer.db = db
        plan = ReloadPlan(actions=[
            ReloadAction(action_type="drop_collection", collection="old_coll", reason="removed"),
        ])
        report = SelectiveReloader(writer=writer, plan=plan).execute(dry_run=True)
        assert report.fingerprints_cleared == []
        assert db.docs["_cdf_ingest"]["old_coll"]["mapping_sha256"] == "ab" * 32

    def test_a_refused_plan_clears_nothing(self):
        """A plan refused for want of a source says nothing was changed, so no fingerprint
        may go first."""
        db = self._db()
        writer = _mock_writer()
        writer.db = db
        plan = ReloadPlan(actions=[
            ReloadAction(action_type="reload_collection", collection="old_coll", reason="r"),
        ])
        report = SelectiveReloader(writer=writer, plan=plan).execute()
        assert "nothing was changed" in report.errors[0]["error"]
        assert report.fingerprints_cleared == []
        assert db.docs["_cdf_ingest"]["old_coll"]["mapping_sha256"] == "ab" * 32

    def test_the_new_mappings_collections_are_cleared(self):
        from r2g.types import CollectionMapping, Column, MappingConfig, Schema, Table

        db = self._db()
        db.docs["_cdf_ingest"]["Users"] = {"_key": "Users", "mapping_sha256": "ab" * 32}
        writer = _mock_writer()
        writer.db = db
        schema = Schema(tables={"users": Table(name="users", primary_key=["id"], columns=[
            Column(name="id", data_type="integer", is_primary_key=True)])})
        config = MappingConfig(collections={"users": CollectionMapping(
            source_table="users", target_collection="Users")})
        plan = ReloadPlan(actions=[
            ReloadAction(action_type="drop_collection", collection="old_coll", reason="removed"),
        ])
        report = SelectiveReloader(writer=writer, plan=plan, schema=schema, config=config).execute()
        assert report.fingerprints_cleared == ["Users", "old_coll"]


class TestMappingDiffCLI:
    def test_mapping_diff_help(self):
        result = runner.invoke(app, ["mapping-diff", "--help"])
        assert result.exit_code == 0
        output = plain_output(result)
        assert "--schema" in output
        assert "--json" in output
        assert "old_config" in output.lower()
        assert "new_config" in output.lower()

    def test_selective_reload_exits_1_on_an_error_and_passes_the_graph(self, tmp_path,
                                                                        monkeypatch):
        """An error row was printed and the command exited 0; with no graph name every
        drop of a graph's collection failed and every graph rebuild was skipped."""
        from r2g.config import ConfigManager
        from r2g.types import Column, Schema, Table

        schema = Schema(tables={"users": Table(
            name="users", columns=[Column(name="id", data_type="integer",
                                          is_primary_key=True)], primary_key=["id"])})
        schema.save_to_file(str(tmp_path / "s.json"))
        cfg = ConfigManager.generate_default_config(schema)
        for n in ("o", "n"):
            ConfigManager.save_config(cfg, str(tmp_path / f"{n}.yaml"))
        plan = ReloadPlan(
            changes=[{"change_type": "collection_removed", "collection": "users"}],
            actions=[ReloadAction(action_type="drop_collection", collection="users",
                                  reason="removed")],
        )
        writer = _mock_writer()
        writer.drop_collection.side_effect = RuntimeError("boom")
        writer.drop_named_graph.return_value = True
        monkeypatch.setattr("r2g.mapping_diff.diff_mappings", lambda o, n, s: plan)
        monkeypatch.setattr("r2g.connectors.arango_writer.ArangoWriter", lambda **kw: writer)

        result = runner.invoke(app, [
            "selective-reload", str(tmp_path / "o.yaml"), str(tmp_path / "n.yaml"),
            "-s", str(tmp_path / "s.json"), "--graph-name", "g",
        ])
        assert result.exit_code == 1, result.output
        writer.drop_named_graph.assert_called_once_with("g")

    def test_selective_reload_help(self):
        result = runner.invoke(app, ["selective-reload", "--help"])
        assert result.exit_code == 0
        output = plain_output(result)
        assert "--schema" in output
        assert "--dry-run" in output
        assert "--pg-conn" in output
        assert "--endpoint" in output
        assert "--batch-size" in output

    def test_mapping_diff_identical(self, tmp_path):
        from r2g.config import ConfigManager
        from r2g.types import Column, Schema, Table

        table = Table(
            name="users",
            columns=[Column(name="id", data_type="integer", is_primary_key=True)],
            primary_key=["id"],
            foreign_keys=[],
        )
        schema = Schema(tables={"users": table})
        schema_path = tmp_path / "schema.json"
        schema.save_to_file(str(schema_path))

        config = ConfigManager.generate_default_config(schema)
        cfg_path = tmp_path / "mapping.yaml"
        ConfigManager.save_config(config, cfg_path)

        result = runner.invoke(app, [
            "mapping-diff",
            str(cfg_path), str(cfg_path),
            "--schema", str(schema_path),
        ])
        assert result.exit_code == 0
        assert "identical" in result.output.lower()

    def test_mapping_diff_json_output(self, tmp_path):
        import json

        from r2g.config import ConfigManager
        from r2g.types import Column, ForeignKey, Schema, Table

        users = Table(
            name="users",
            columns=[
                Column(name="id", data_type="integer", is_primary_key=True),
                Column(name="name", data_type="text"),
            ],
            primary_key=["id"],
            foreign_keys=[],
        )
        orders = Table(
            name="orders",
            columns=[
                Column(name="id", data_type="integer", is_primary_key=True),
                Column(name="user_id", data_type="integer"),
            ],
            primary_key=["id"],
            foreign_keys=[ForeignKey(column="user_id", foreign_table="users", foreign_column="id")],
        )
        schema = Schema(tables={"users": users, "orders": orders})
        schema_path = tmp_path / "schema.json"
        schema.save_to_file(str(schema_path))

        old_config = ConfigManager.generate_default_config(schema)
        old_path = tmp_path / "old.yaml"
        ConfigManager.save_config(old_config, old_path)

        new_config = ConfigManager.generate_default_config(schema)
        new_config.key_separator = "::"
        new_path = tmp_path / "new.yaml"
        ConfigManager.save_config(new_config, new_path)

        result = runner.invoke(app, [
            "mapping-diff",
            str(old_path), str(new_path),
            "--schema", str(schema_path),
            "--json",
        ])
        assert result.exit_code == 0
        data = json.loads(result.output)
        assert "changes" in data
        assert len(data["changes"]) > 0
