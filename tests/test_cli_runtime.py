"""Behavioral CLI tests for the long-running commands (stream, cdc-start,
kafka-start, mcp) using typer.testing.CliRunner with the heavy collaborators
(ArangoWriter, listeners, consumers) mocked at their module seams.

These complement tests/test_cli.py, which covers the file-based commands.
"""
from __future__ import annotations

import sys
from datetime import datetime
from unittest.mock import MagicMock, patch

import click
import pytest
from typer.testing import CliRunner

from r2g.config import ConfigManager
from r2g.main import app
from r2g.types import Column, ForeignKey, Schema, Table

pytestmark = pytest.mark.usefixtures("named_database")

runner = CliRunner()


def plain_output(result) -> str:
    """Strip Rich/Typer ANSI styling so assertions are version-stable."""
    return click.unstyle(result.output)


@pytest.fixture(autouse=True)
def _reset_structlog():
    """Ensure structlog outputs to real stderr after CliRunner restores stdout."""
    yield
    import structlog

    structlog.reset_defaults()
    structlog.configure(
        logger_factory=structlog.PrintLoggerFactory(),
    )


@pytest.fixture
def schema_file(tmp_path) -> str:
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
        foreign_keys=[
            ForeignKey(column="user_id", foreign_table="users", foreign_column="id"),
        ],
    )
    schema = Schema(tables={"users": users, "orders": orders})
    path = tmp_path / "schema.json"
    schema.save_to_file(str(path))
    return str(path)


@pytest.fixture
def config_file(tmp_path, schema_file) -> str:
    from r2g.config import ConfigManager

    schema = Schema.load_from_file(schema_file)
    config = ConfigManager.generate_default_config(schema)
    path = tmp_path / "mapping.yaml"
    ConfigManager.save_config(config, path)
    return str(path)


class TestVersion:
    def test_version_flag(self):
        result = runner.invoke(app, ["--version"])
        assert result.exit_code == 0
        assert "r2g" in plain_output(result)

    def test_version_is_eager(self):
        # --version short-circuits even when no command is given
        result = runner.invoke(app, ["--version", "--verbose"])
        assert result.exit_code == 0


def _fake_pipeline(results, previews=None):
    pipeline = MagicMock()
    pipeline.run.return_value = results
    pipeline.previews = previews or {}
    return pipeline


STREAM_ARGS = [
    "stream",
    "--pg-conn", "postgresql://u:p@localhost/db",
    "--endpoint", "http://localhost:8529",
    "--database", "testdb",
]


class TestStream:
    def test_requires_source_or_pg_conn(self, schema_file, config_file, tmp_path, monkeypatch):
        monkeypatch.delenv("PG_CONN", raising=False)
        # point --env-file away from the repo .env so it can't supply PG_CONN
        result = runner.invoke(
            app,
            [
                "--env-file", str(tmp_path / "absent.env"),
                "stream", "--schema", schema_file, "--config", config_file,
            ],
        )
        assert result.exit_code == 2
        assert "--source" in plain_output(result)

    def test_stream_success_summary(self, schema_file, config_file):
        results = {
            "documents": [("users", 2), ("orders", 2)],
            "edges": [("user_orders", 2)],
            "elapsed_seconds": 0.5,
            "skipped": [],
            "errors": {},
        }
        with patch("r2g.connectors.arango_writer.ArangoWriter"), \
             patch("r2g.connectors.base.create_source_connector"), \
             patch(
                 "r2g.streaming.pipeline.StreamingPipeline",
                 return_value=_fake_pipeline(results),
             ):
            result = runner.invoke(
                app, STREAM_ARGS + ["--schema", schema_file, "--config", config_file]
            )
        out = plain_output(result)
        assert result.exit_code == 0, out
        assert "Streaming Import Summary" in out
        assert "Stream complete" in out
        assert "user_orders" in out

    def test_stream_dry_run(self, schema_file, config_file):
        results = {
            "documents": [("users", 2)],
            "edges": [],
            "elapsed_seconds": 0.1,
            "skipped": [],
            "errors": {},
        }
        previews = {"users": [{"_key": "1", "name": "Alice"}]}
        with patch("r2g.connectors.arango_writer.ArangoWriter"), \
             patch("r2g.connectors.base.create_source_connector"), \
             patch(
                 "r2g.streaming.pipeline.StreamingPipeline",
                 return_value=_fake_pipeline(results, previews),
             ):
            result = runner.invoke(
                app,
                STREAM_ARGS
                + ["--schema", schema_file, "--config", config_file, "--dry-run"],
            )
        out = plain_output(result)
        assert result.exit_code == 0, out
        assert "Dry Run Preview" in out
        assert "would be" in out
        assert "Alice" in out

    def test_stream_reports_skipped_and_errors(self, schema_file, config_file):
        results = {
            "documents": [("users", 2)],
            "edges": [],
            "elapsed_seconds": 0.1,
            "skipped": ["orders"],
            "errors": {"users": ["unique constraint violated"]},
        }
        with patch("r2g.connectors.arango_writer.ArangoWriter"), \
             patch("r2g.connectors.base.create_source_connector"), \
             patch(
                 "r2g.streaming.pipeline.StreamingPipeline",
                 return_value=_fake_pipeline(results),
             ):
            result = runner.invoke(
                app, STREAM_ARGS + ["--schema", schema_file, "--config", config_file]
            )
        out = plain_output(result)
        # Row errors are a failed load: exit 1, and never "Stream complete".
        assert result.exit_code == 1, out
        assert "Skipped 1 existing collection(s)" in out
        assert "Import Errors" in out
        assert "unique constraint violated" in out
        assert "Stream complete" not in out

    def test_stream_pipeline_failure_exits_1(self, schema_file, config_file):
        pipeline = MagicMock()
        pipeline.run.side_effect = RuntimeError("source connection refused")
        # patch r2g.main.log: the structlog proxy may hold a stream captured
        # (and closed) by an earlier CliRunner invocation
        with patch("r2g.main.log"), \
             patch("r2g.connectors.arango_writer.ArangoWriter"), \
             patch("r2g.connectors.base.create_source_connector"), \
             patch("r2g.streaming.pipeline.StreamingPipeline", return_value=pipeline):
            result = runner.invoke(
                app, STREAM_ARGS + ["--schema", schema_file, "--config", config_file]
            )
        out = plain_output(result)
        assert result.exit_code == 1
        assert "Streaming pipeline failed" in out


CDC_ARGS = [
    "cdc-start",
    "--pg-conn", "postgresql://u:p@localhost/db",
]


class TestCdcStart:
    def test_invalid_conflict_policy_exits_1(self, schema_file, config_file):
        result = runner.invoke(
            app,
            CDC_ARGS + [schema_file, config_file, "--conflict-policy", "bogus"],
        )
        assert result.exit_code == 1
        assert "Invalid conflict policy" in plain_output(result)

    def test_cdc_session_lifecycle(self, schema_file, config_file):
        listener = MagicMock()
        listener.run.return_value = None  # stops immediately
        with patch("r2g.connectors.arango_writer.ArangoWriter"), \
             patch(
                 "r2g.cdc.pg_listener.PGReplicationListener",
                 return_value=listener,
             ) as listener_cls:
            result = runner.invoke(app, CDC_ARGS + [schema_file, config_file])
        out = plain_output(result)
        assert result.exit_code == 0, out
        assert "CDC listener starting" in out
        assert "CDC listener stopped" in out
        assert "CDC Session Statistics" in out
        listener.setup.assert_called_once()  # --create-slot default
        listener.run.assert_called_once()
        assert listener_cls.call_args.kwargs["slot_name"] == "r2g_slot"

    def test_no_create_slot_skips_setup(self, schema_file, config_file):
        listener = MagicMock()
        with patch("r2g.connectors.arango_writer.ArangoWriter"), \
             patch("r2g.cdc.pg_listener.PGReplicationListener", return_value=listener):
            result = runner.invoke(
                app, CDC_ARGS + [schema_file, config_file, "--no-create-slot"]
            )
        assert result.exit_code == 0, plain_output(result)
        listener.setup.assert_not_called()

    def test_temporal_mode_announced(self, schema_file, config_file):
        listener = MagicMock()
        with patch("r2g.connectors.arango_writer.ArangoWriter"), \
             patch("r2g.cdc.pg_listener.PGReplicationListener", return_value=listener):
            result = runner.invoke(
                app,
                CDC_ARGS + [schema_file, config_file, "--temporal", "--ttl-seconds", "60"],
            )
        out = plain_output(result)
        assert result.exit_code == 0, out
        assert "Temporal mode enabled" in out
        assert "ttl=60s" in out

    @pytest.mark.parametrize("command", [
        CDC_ARGS, ["kafka-start", "--topics", "cdc.users"]], ids=lambda c: c[0])
    @pytest.mark.parametrize("temporal", [False, True])
    def test_rows_loaded_again_are_brought_up_to_date_first(
        self, schema_file, config_file, command, temporal
    ):
        calls = MagicMock()
        calls.handler.adopt_reloaded.return_value = 3
        with patch("r2g.connectors.arango_writer.ArangoWriter"), \
             patch("r2g.cdc.handler.CDCHandler", return_value=calls.handler), \
             patch("r2g.cdc.pg_listener.PGReplicationListener", return_value=calls.capture), \
             patch("r2g.cdc.kafka_consumer.KafkaConsumer", return_value=calls.capture):
            result = runner.invoke(
                app, [*command, schema_file, config_file, *(["--temporal"] if temporal else [])])
        order = [c[0] for c in calls.mock_calls if c[0] in ("handler.adopt_reloaded", "capture.run")]
        assert order == ["handler.adopt_reloaded"] * temporal + ["capture.run"]
        assert ("3 row(s) that were loaded again" in plain_output(result)) == temporal

    def test_writer_failure_exits_1(self, schema_file, config_file):
        with patch("r2g.main.log"), \
             patch("r2g.connectors.arango_writer.ArangoWriter") as writer_cls:
            writer_cls.return_value.ensure_database.side_effect = RuntimeError("conn refused")
            result = runner.invoke(app, CDC_ARGS + [schema_file, config_file])
        assert result.exit_code == 1
        assert "CDC start failed" in plain_output(result)


class _StampDB:
    """The python-arango calls r2g.freshness makes, with their real signatures."""

    def __init__(self, stamps: dict | None = None):
        self.collections: dict[str, dict] = {"_cdf_ingest": dict(stamps or {})}

    def has_collection(self, name):
        return name in self.collections

    def create_collection(self, name, system=False):
        self.collections[name] = {}

    def collection(self, name):
        docs = self.collections[name]

        class _C:
            def insert_many(self, documents, overwrite=False, raise_on_document_error=False):
                for d in documents:
                    docs[d["_key"]] = dict(d)

            def delete(self, document, ignore_missing=False):
                return docs.pop(document, None) is not None

        return _C()


class TestStreamR2rml:
    """``stream --r2rml``: check before loading, clear, load, then record (#144)."""

    @staticmethod
    def _r2rml(tmp_path, schema_file, config_file, drop_table=None) -> str:
        from r2g.r2rml import mapping_to_r2rml

        schema = Schema.load_from_file(schema_file)
        config = ConfigManager.load_config(config_file)
        text = mapping_to_r2rml(config, schema)
        if drop_table is not None:
            # Keep only the TriplesMaps that do not read drop_table.
            blocks = text.split("\n\n")
            text = "\n\n".join(b for b in blocks if f'rr:tableName "{drop_table}"' not in b)
        path = tmp_path / "mapping.r2rml.ttl"
        path.write_text(text, encoding="utf-8")
        return str(path)

    def _run(self, args, db, results=None, run_check=None):
        from r2g.streaming.pipeline import StreamingPipeline

        results = results or {"documents": [], "edges": [], "elapsed_seconds": 0.1}

        def fake_run(self_pipeline, graph_name=None, on_progress=None):
            if run_check is not None:
                run_check()
            return results

        # r2g.freshness.logger: the structlog proxy may hold a stream captured (and
        # closed) by an earlier CliRunner invocation, as test_stream_pipeline_failure_exits_1 notes.
        with patch("r2g.freshness.logger"), \
             patch("r2g.connectors.arango_writer.ArangoWriter") as writer_cls, \
             patch("r2g.connectors.base.create_source_connector"), \
             patch.object(StreamingPipeline, "run", fake_run):
            writer_cls.return_value.connect.return_value = db
            result = runner.invoke(app, STREAM_ARGS + args)
        return result, writer_cls

    def test_since_is_refused(self, schema_file, config_file, tmp_path):
        r2rml = self._r2rml(tmp_path, schema_file, config_file)
        result = runner.invoke(app, STREAM_ARGS + [
            "--schema", schema_file, "--config", config_file,
            "--r2rml", r2rml, "--since", "2026-01-01",
        ])
        assert result.exit_code == 2
        assert "--r2rml cannot be used with --since" in plain_output(result)

    def test_unreadable_r2rml_is_refused_before_connecting(self, schema_file, config_file, tmp_path):
        result, writer_cls = self._run(
            ["--schema", schema_file, "--config", config_file,
             "--r2rml", str(tmp_path / "absent.ttl"), "--drop-collections"],
            _StampDB(),
        )
        assert result.exit_code == 1
        assert "cannot read" in plain_output(result)
        writer_cls.assert_not_called()

    def test_a_coverage_gap_is_refused_before_anything_is_written(
        self, schema_file, config_file, tmp_path,
    ):
        r2rml = self._r2rml(tmp_path, schema_file, config_file, drop_table="orders")
        db = _StampDB({"orders": {"_key": "orders", "ingested_at": "old"}})
        ran = []
        result, _ = self._run(
            ["--schema", schema_file, "--config", config_file, "--r2rml", r2rml, "--drop-collections"],
            db, run_check=lambda: ran.append(True),
        )
        out = plain_output(result)
        assert result.exit_code == 1, out
        assert "Stream refused" in out and "table orders is not in the R2RML" in out
        assert "Streaming pipeline failed" not in out
        assert ran == []
        assert db.collections["_cdf_ingest"]["orders"]["ingested_at"] == "old"

    def test_records_are_cleared_before_loading_and_written_after(
        self, schema_file, config_file, tmp_path,
    ):
        import hashlib

        r2rml = self._r2rml(tmp_path, schema_file, config_file)
        db = _StampDB({"orders": {"_key": "orders", "ingested_at": "old", "mapping_sha256": "x"}})
        seen_during_load = []
        result, _ = self._run(
            ["--schema", schema_file, "--config", config_file, "--r2rml", r2rml, "--drop-collections"],
            db, run_check=lambda: seen_during_load.append(dict(db.collections["_cdf_ingest"])),
        )
        out = plain_output(result)
        assert result.exit_code == 0, out
        assert seen_during_load == [{}]  # nothing trusted while the reload runs
        stamps = db.collections["_cdf_ingest"]
        sha = hashlib.sha256(open(r2rml, "rb").read()).hexdigest()
        config = ConfigManager.load_config(config_file)
        expected = {cm.target_collection for cm in config.collections.values()} | {
            e.edge_collection for e in config.edges
        }
        assert set(stamps) == expected
        for name, doc in stamps.items():
            assert doc["mapping_sha256"] == sha, name
            assert doc["written_by"] == "r2g stream"
            assert datetime.fromisoformat(doc["ingested_at"]).tzinfo is not None
        assert "Recorded freshness" in out

    def test_a_collection_with_errors_gets_no_record(self, schema_file, config_file, tmp_path):
        r2rml = self._r2rml(tmp_path, schema_file, config_file)
        config = ConfigManager.load_config(config_file)
        failed = next(cm.target_collection for cm in config.collections.values())
        db = _StampDB()
        result, _ = self._run(
            ["--schema", schema_file, "--config", config_file, "--r2rml", r2rml, "--drop-collections"], db,
            results={"documents": [], "edges": [], "elapsed_seconds": 0.1,
                     "errors": {failed: ["boom"]}},
        )
        # Row errors fail the run (#158), and the failed collection still gets no record (#149).
        assert result.exit_code == 1, plain_output(result)
        assert failed not in db.collections["_cdf_ingest"]
        assert set(db.collections["_cdf_ingest"]) - {failed}, "a clean collection lost its record"
        assert f"No record for {failed}" in plain_output(result)

    def test_an_unchecked_load_reports_the_fingerprints_it_removed(self, schema_file, config_file):
        result, _ = self._run(
            ["--schema", schema_file, "--config", config_file], _StampDB(),
            results={"documents": [], "edges": [], "elapsed_seconds": 0.1,
                     "fingerprints_cleared": ["users"]},
        )
        out = plain_output(result)
        assert result.exit_code == 0, out
        assert "Removed the mapping fingerprint from the _cdf_ingest record of users" in out

    def test_a_skipped_collection_gets_no_record(self, schema_file, config_file, tmp_path):
        r2rml = self._r2rml(tmp_path, schema_file, config_file)
        config = ConfigManager.load_config(config_file)
        skipped = next(cm.target_collection for cm in config.collections.values())
        db = _StampDB()
        result, _ = self._run(
            ["--schema", schema_file, "--config", config_file, "--r2rml", r2rml, "--drop-collections"], db,
            results={"documents": [], "edges": [], "elapsed_seconds": 0.1, "skipped": [skipped]},
        )
        assert result.exit_code == 0, plain_output(result)
        assert skipped not in db.collections["_cdf_ingest"]

    def test_dry_run_checks_but_neither_clears_nor_records(self, schema_file, config_file, tmp_path):
        r2rml = self._r2rml(tmp_path, schema_file, config_file)
        db = _StampDB({"orders": {"_key": "orders", "ingested_at": "old"}})
        result, _ = self._run(
            ["--schema", schema_file, "--config", config_file, "--r2rml", r2rml, "--drop-collections", "--dry-run"], db,
        )
        assert result.exit_code == 0, plain_output(result)
        assert "covers this run" in plain_output(result)
        assert db.collections["_cdf_ingest"] == {"orders": {"_key": "orders", "ingested_at": "old"}}


class TestCdcStartFromCatalogSource:
    """``cdc-start --source``: PostgreSQL via its slot, Snowflake via streams (P6.16),
    Delta Lake via each table's change data feed (P6.19)."""

    @pytest.fixture
    def catalog(self, tmp_path, monkeypatch):
        from r2g.catalog import CatalogManager

        mgr = CatalogManager(str(tmp_path / "catalog"))
        mgr.add_source("sf", "snowflake", "snowflake://svc:pw@acct/CRM/CORE?warehouse=WH")
        mgr.add_source("dl", "delta", "s3://bucket/lake")
        mgr.add_source("pg", "postgresql", "postgresql://u:p@pg/db")
        mgr.add_source("ms", "mssql", "mssql://u:p@ms/db")
        monkeypatch.setattr("r2g.main._get_catalog", lambda: mgr)
        return mgr

    def test_both_or_neither_connection_is_refused(self, schema_file, config_file, catalog):
        both = runner.invoke(app, CDC_ARGS + ["--source", "sf", schema_file, config_file])
        neither = runner.invoke(app, ["cdc-start", schema_file, config_file], env={"PG_CONN": ""})
        for result in (both, neither):
            assert result.exit_code == 1
            assert "exactly one of --pg-conn and --source" in plain_output(result)

    def test_unsupported_source_type_is_refused(self, schema_file, config_file, catalog):
        result = runner.invoke(app, ["cdc-start", "--source", "ms", schema_file, config_file])
        assert result.exit_code == 1
        out = plain_output(result)
        assert "PostgreSQL, Snowflake or Delta Lake" in out
        assert "source 'ms' is sqlserver" in out

    def test_snowflake_refuses_last_write_wins(self, schema_file, config_file, catalog):
        result = runner.invoke(app, [
            "cdc-start", "--source", "sf", schema_file, config_file,
            "--conflict-policy", "last_write_wins",
        ])
        assert result.exit_code == 1
        assert "Snowflake stream gives none" in plain_output(result)

    def test_snowflake_runs_the_stream_listener(self, schema_file, config_file, catalog):
        with patch("r2g.connectors.arango_writer.ArangoWriter"), \
             patch("r2g.cdc.handler.CDCHandler") as handler_cls, \
             patch("r2g.main._run_snowflake_cdc") as run_sf, \
             patch("r2g.cdc.pg_listener.PGReplicationListener") as pg_cls:
            handler_cls.return_value.stats.as_dict.return_value = {}
            handler_cls.return_value.resolver.log.summary.return_value = {"total_conflicts": 0}
            result = runner.invoke(app, [
                "cdc-start", "--source", "sf", schema_file, config_file,
                "--once", "--stream-schema", "R2G_CDC",
            ])
        assert result.exit_code == 0, plain_output(result)
        pg_cls.assert_not_called()
        assert handler_cls.call_args.kwargs["skip_noop_updates"] is True
        args, kwargs = run_sf.call_args
        assert args[0] == "snowflake://svc:pw@acct/CRM/CORE?warehouse=WH"
        assert kwargs["once"] is True
        assert kwargs["stream_schema"] == "R2G_CDC"
        assert kwargs["poll_interval"] == 60.0
        assert kwargs["recover_streams"] is True

    @pytest.mark.parametrize(("source", "runner_name"), [
        ("sf", "_run_snowflake_cdc"), ("dl", "_run_delta_cdc"),
    ])
    def test_only_a_postgresql_source_needs_psycopg(
        self, schema_file, config_file, catalog, monkeypatch, source, runner_name,
    ):
        """psycopg comes with the ``postgres`` extra alone (r2g-arango#273)."""
        monkeypatch.setitem(sys.modules, "psycopg", None)
        for module in ("r2g.cdc.pg_listener", "r2g.connectors.postgres"):
            monkeypatch.delitem(sys.modules, module, raising=False)
        with patch("r2g.connectors.arango_writer.ArangoWriter"), \
             patch("r2g.cdc.handler.CDCHandler") as handler_cls, \
             patch(f"r2g.main.{runner_name}") as run:
            handler_cls.return_value.stats.as_dict.return_value = {}
            handler_cls.return_value.resolver.log.summary.return_value = {"total_conflicts": 0}
            result = runner.invoke(app, ["cdc-start", "--source", source, schema_file, config_file, "--once"])
            assert result.exit_code == 0, result.exception
            run.assert_called_once()
            postgresql = runner.invoke(app, ["cdc-start", "--source", "pg", schema_file, config_file, "--once"])
        assert postgresql.exit_code == 1
        assert "psycopg" in plain_output(postgresql)

    def test_snowflake_reads_the_objects_named_with_changes(self, schema_file, config_file, catalog):
        with patch("r2g.connectors.arango_writer.ArangoWriter"), \
             patch("r2g.cdc.handler.CDCHandler") as handler_cls, \
             patch("r2g.main._run_snowflake_cdc") as run_sf:
            handler_cls.return_value.stats.as_dict.return_value = {}
            handler_cls.return_value.resolver.log.summary.return_value = {"total_conflicts": 0}
            result = runner.invoke(app, [
                "cdc-start", "--source", "sf", schema_file, config_file, "--once",
                "--changes", "ACCOUNT", "--changes", "CASES",
            ])
        assert result.exit_code == 0, plain_output(result)
        assert run_sf.call_args.kwargs["changes"] == ["ACCOUNT", "CASES"]

    def test_changes_is_refused_with_postgresql(self, schema_file, config_file):
        with patch("r2g.connectors.arango_writer.ArangoWriter") as writer_cls:
            result = runner.invoke(app, [
                "cdc-start", "--pg-conn", "postgresql://u:p@h/db", schema_file, config_file,
                "--changes", "users",
            ])
        assert result.exit_code == 1
        assert "--changes reads a Snowflake object with a CHANGES query" in plain_output(result)
        writer_cls.assert_not_called()

    @pytest.mark.parametrize(("source", "runner_name"), [
        ("sf", "_run_snowflake_cdc"), ("dl", "_run_delta_cdc"),
    ])
    def test_table_filters_reach_the_listener(
        self, schema_file, config_file, catalog, source, runner_name,
    ):
        with patch("r2g.connectors.arango_writer.ArangoWriter"), \
             patch("r2g.cdc.handler.CDCHandler") as handler_cls, \
             patch(f"r2g.main.{runner_name}") as run:
            self._handler(handler_cls)
            result = runner.invoke(app, [
                "cdc-start", "--source", source, schema_file, config_file, "--once",
                "--include-tables", "users, orders,", "--exclude-tables", "orders",
            ])
        assert result.exit_code == 0, plain_output(result)
        assert run.call_args.kwargs["include_tables"] == {"users", "orders"}
        assert run.call_args.kwargs["exclude_tables"] == {"orders"}

    @pytest.mark.parametrize(("args", "said"), [
        (["--include-tables", "user"], "--include-tables names 'user', which is not mapped"),
        (["--exclude-tables", " , "], "--exclude-tables names no table"),
        (["--include-tables", ""], "--include-tables names no table"),
        (["--include-tables", "users", "--exclude-tables", "users"], "leave no table"),
    ])
    def test_a_table_filter_is_refused_before_arangodb_is_touched(
        self, schema_file, config_file, catalog, args, said,
    ):
        # log: a structlog proxy first used inside CliRunner keeps its closed stream.
        with patch("r2g.connectors.arango_writer.ArangoWriter") as writer_cls, \
             patch("r2g.main.log"), patch("r2g.main._run_snowflake_cdc") as run_sf:
            result = runner.invoke(app, ["cdc-start", "--source", "sf", schema_file, config_file, *args])
        assert result.exit_code == 1
        assert said in " ".join(plain_output(result).split())
        writer_cls.assert_not_called()
        run_sf.assert_not_called()

    @pytest.mark.parametrize(("tables", "exit_code"), [([], 1), (["--include-tables", "users"], 0)])
    def test_an_r2rml_need_only_cover_the_chosen_tables(
        self, schema_file, config_file, catalog, tmp_path, tables, exit_code,
    ):
        from r2g.config import ConfigManager
        from r2g.r2rml import mapping_to_r2rml

        config = ConfigManager.load_config(config_file)
        users = config.model_copy(update={
            "collections": {k: c for k, c in config.collections.items() if c.source_table == "users"},
            "edges": [],
        })
        path = tmp_path / "users.ttl"
        path.write_text(mapping_to_r2rml(users, Schema.load_from_file(schema_file)), encoding="utf-8")
        with patch("r2g.connectors.arango_writer.ArangoWriter"), \
             patch("r2g.cdc.handler.CDCHandler") as handler_cls, \
             patch("r2g.cdc.polled_capture.logger"), patch("r2g.main.log"), \
             patch("r2g.main._run_snowflake_cdc") as run:
            self._handler(handler_cls)
            result = runner.invoke(app, [
                "cdc-start", "--source", "sf", schema_file, config_file, "--once",
                "--r2rml", str(path), *tables,
            ])
        assert result.exit_code == exit_code, plain_output(result)
        assert run.called == (exit_code == 0)

    @pytest.mark.parametrize("option", ["--include-tables", "--exclude-tables"])
    @pytest.mark.parametrize("conn", [
        ["--pg-conn", "postgresql://u:p@h/db"], ["--source", "pg"],
    ])
    def test_a_table_filter_is_refused_with_postgresql(
        self, schema_file, config_file, catalog, conn, option,
    ):
        with patch("r2g.connectors.arango_writer.ArangoWriter") as writer_cls:
            result = runner.invoke(app, ["cdc-start", *conn, schema_file, config_file, option, "users"])
        assert result.exit_code == 1
        assert "would be lost" in " ".join(plain_output(result).split())
        writer_cls.assert_not_called()

    def test_snowflake_recovery_can_be_turned_off(self, schema_file, config_file, catalog):
        with patch("r2g.connectors.arango_writer.ArangoWriter"), \
             patch("r2g.cdc.handler.CDCHandler") as handler_cls, \
             patch("r2g.main._run_snowflake_cdc") as run_sf:
            handler_cls.return_value.stats.as_dict.return_value = {}
            handler_cls.return_value.resolver.log.summary.return_value = {"total_conflicts": 0}
            result = runner.invoke(app, [
                "cdc-start", "--source", "sf", schema_file, config_file,
                "--once", "--no-recover-streams",
            ])
        assert result.exit_code == 0, plain_output(result)
        assert run_sf.call_args.kwargs["recover_streams"] is False

    _R2RML = (
        "@prefix rr: <http://www.w3.org/ns/r2rml#> .\n"
        '<#A> rr:logicalTable [ rr:tableName "ACCOUNT" ] ; rr:subjectMap [ rr:template "http://r/{ID}" ] .\n'
    )

    def test_r2rml_needs_a_snowflake_or_delta_source(self, schema_file, config_file, catalog, tmp_path):
        path = tmp_path / "m.ttl"
        path.write_text(self._R2RML, encoding="utf-8")
        result = runner.invoke(app, [
            "cdc-start", "--source", "pg", schema_file, config_file, "--r2rml", str(path),
        ])
        assert result.exit_code == 1
        assert "--r2rml needs a Snowflake or Delta Lake --source" in plain_output(result)

    def test_unreadable_r2rml_is_refused_before_connecting(
        self, schema_file, config_file, catalog, tmp_path,
    ):
        with patch("r2g.connectors.arango_writer.ArangoWriter") as writer_cls:
            result = runner.invoke(app, [
                "cdc-start", "--source", "sf", schema_file, config_file,
                "--r2rml", str(tmp_path / "absent.ttl"),
            ])
        assert result.exit_code == 1
        assert "cannot read" in plain_output(result)
        writer_cls.assert_not_called()

    def test_r2rml_reaches_the_listener_with_its_hash(
        self, schema_file, config_file, catalog, tmp_path,
    ):
        import hashlib

        path = self._exported(tmp_path, schema_file, config_file)
        # r2g.cdc.polled_capture.logger: plan_r2rml logs, and a structlog proxy
        # first used inside CliRunner keeps its (then closed) stream for later tests.
        with patch("r2g.cdc.polled_capture.logger") as log, \
             patch("r2g.connectors.arango_writer.ArangoWriter"), \
             patch("r2g.cdc.handler.CDCHandler") as handler_cls, \
             patch("r2g.main._run_snowflake_cdc") as run_sf:
            handler_cls.return_value.stats.as_dict.return_value = {}
            handler_cls.return_value.resolver.log.summary.return_value = {"total_conflicts": 0}
            result = runner.invoke(app, [
                "cdc-start", "--source", "sf", schema_file, config_file, "--once",
                "--r2rml", str(path),
            ])
        assert result.exit_code == 0, plain_output(result)
        ref = run_sf.call_args.kwargs["r2rml"]
        assert ref.sha256 == hashlib.sha256(path.read_bytes()).hexdigest()
        # The pre-check before ArangoDB is touched logs under Snowflake's prefix.
        assert log.info.call_args_list[0].args == ("snowflake_cdc_mapping_checked",)

    @staticmethod
    def _exported(tmp_path, schema_file, config_file):
        from r2g.config import ConfigManager
        from r2g.r2rml import mapping_to_r2rml

        path = tmp_path / "exported.ttl"
        path.write_text(mapping_to_r2rml(
            ConfigManager.load_config(config_file), Schema.load_from_file(schema_file),
        ), encoding="utf-8")
        return path

    def test_a_coverage_gap_is_refused_before_arangodb_is_touched(
        self, schema_file, config_file, catalog, tmp_path,
    ):
        path = tmp_path / "m.ttl"
        path.write_text(self._R2RML, encoding="utf-8")  # maps neither users nor orders
        with patch("r2g.connectors.arango_writer.ArangoWriter") as writer_cls, \
             patch("r2g.main._run_snowflake_cdc") as run_sf:
            result = runner.invoke(app, [
                "cdc-start", "--source", "sf", schema_file, config_file, "--once",
                "--r2rml", str(path),
            ])
        out = plain_output(result)
        assert result.exit_code == 1
        assert "CDC start refused" in out and "table users is not in the R2RML" in out
        assert "CDC start failed" not in out
        writer_cls.assert_not_called()
        run_sf.assert_not_called()

    def test_r2rml_with_temporal_is_refused(self, schema_file, config_file, catalog, tmp_path):
        path = self._exported(tmp_path, schema_file, config_file)
        result = runner.invoke(app, [
            "cdc-start", "--source", "sf", schema_file, config_file, "--temporal",
            "--r2rml", str(path),
        ])
        assert result.exit_code == 1
        assert "--r2rml cannot be used with --temporal" in plain_output(result)

    def test_the_listener_receives_the_r2rml(self, tmp_path, schema_file, config_file):
        # The last hop: _run_snowflake_cdc must hand --r2rml to the listener, or the
        # option silently does nothing.
        from r2g.main import _run_snowflake_cdc
        from r2g.mapping_provenance import read_r2rml

        ref = read_r2rml(self._exported(tmp_path, schema_file, config_file))
        with patch("r2g.cdc.snowflake_streams.SnowflakeStreamListener") as listener_cls:
            listener = listener_cls.return_value
            listener.recorder.settle_mapping_hashes.return_value = frozenset()
            listener.recorder.cleared = frozenset()
            listener.recorder.not_granted = frozenset()
            listener.recorder.collections_by_object = {}
            listener.coverage.unchecked = ()
            listener.hashed = frozenset()
            listener.discover.return_value = []
            listener.setup.return_value = {}
            _run_snowflake_cdc(
                "snowflake://svc:pw@acct/CRM/CORE?warehouse=WH", MagicMock(), MagicMock(), MagicMock(),
                namespace=None, stream_schema=None, stream_prefix="R2G_", create_streams=True,
                poll_interval=60.0, batch_size=100, once=True, r2rml=ref, changes=["CASES"],
            )
        assert listener_cls.call_args.kwargs["r2rml"] is ref
        assert listener_cls.call_args.kwargs["changes_objects"] == ["CASES"]
        listener.recorder.settle_mapping_hashes.assert_called_once()

    # ── Delta Lake (P6.19) ──────────────────────────────────────────────────

    @staticmethod
    def _handler(handler_cls):
        handler_cls.return_value.stats.as_dict.return_value = {}
        handler_cls.return_value.resolver.log.summary.return_value = {"total_conflicts": 0}

    def test_delta_runs_the_delta_listener_on_the_sources_root(
        self, schema_file, config_file, catalog,
    ):
        with patch("r2g.connectors.arango_writer.ArangoWriter") as writer_cls, \
             patch("r2g.cdc.handler.CDCHandler") as handler_cls, \
             patch("r2g.main._run_delta_cdc") as run_dl, \
             patch("r2g.main._run_snowflake_cdc") as run_sf, \
             patch("r2g.cdc.pg_listener.tables_without_full_replica_identity") as replica, \
             patch("r2g.cdc.pg_listener.PGReplicationListener") as pg_cls:
            self._handler(handler_cls)
            result = runner.invoke(app, [
                "cdc-start", "--source", "dl", schema_file, config_file,
                "--once", "--batch-size", "250",
            ])
        assert result.exit_code == 0, plain_output(result)
        pg_cls.assert_not_called()
        run_sf.assert_not_called()
        replica.assert_not_called()  # a PostgreSQL-only check
        assert handler_cls.call_args.kwargs["skip_noop_updates"] is False
        args, kwargs = run_dl.call_args
        assert args[0] == "s3://bucket/lake"
        assert args[1] is handler_cls.return_value
        assert kwargs == {"poll_interval": 60.0, "batch_size": 250, "once": True,
                          "recover": True, "r2rml": None,
                          "include_tables": None, "exclude_tables": None}
        writer_cls.return_value.close.assert_called_once()

    def test_delta_skips_the_postgresql_replica_identity_check(
        self, tmp_path, schema_file, config_file, catalog,
    ):
        # A table keyed by key_fields is what triggers that check; on a delta source it
        # would query the root as if it were a PostgreSQL connection string.
        from r2g.config import ConfigManager

        mapping = ConfigManager.load_config(config_file)
        next(iter(mapping.collections.values())).key_fields = ["id"]
        keyed = tmp_path / "keyed.yaml"
        ConfigManager.save_config(mapping, str(keyed))
        with patch("r2g.connectors.arango_writer.ArangoWriter"), \
             patch("r2g.cdc.handler.CDCHandler") as handler_cls, \
             patch("r2g.cdc.pg_listener.tables_without_full_replica_identity",
                   return_value=["users"]) as replica, \
             patch("r2g.main._run_delta_cdc") as run_dl:
            self._handler(handler_cls)
            result = runner.invoke(app, [
                "cdc-start", "--source", "dl", schema_file, str(keyed), "--once",
            ])
        assert result.exit_code == 0, plain_output(result)
        replica.assert_not_called()
        run_dl.assert_called_once()

    def test_delta_recovery_can_be_turned_off(self, schema_file, config_file, catalog):
        with patch("r2g.connectors.arango_writer.ArangoWriter"), \
             patch("r2g.cdc.handler.CDCHandler") as handler_cls, \
             patch("r2g.main._run_delta_cdc") as run_dl:
            self._handler(handler_cls)
            result = runner.invoke(app, [
                "cdc-start", "--source", "dl", schema_file, config_file,
                "--no-recover-streams", "--poll-interval", "5",
            ])
        assert result.exit_code == 0, plain_output(result)
        assert run_dl.call_args.kwargs["recover"] is False
        assert run_dl.call_args.kwargs["poll_interval"] == 5.0
        assert run_dl.call_args.kwargs["once"] is False

    def test_delta_refuses_last_write_wins(self, schema_file, config_file, catalog):
        with patch("r2g.connectors.arango_writer.ArangoWriter") as writer_cls:
            result = runner.invoke(app, [
                "cdc-start", "--source", "dl", schema_file, config_file,
                "--conflict-policy", "last_write_wins",
            ])
        assert result.exit_code == 1
        assert "Delta Lake capture gives none" in plain_output(result)
        writer_cls.assert_not_called()

    def test_delta_refuses_temporal_before_arangodb_is_touched(
        self, schema_file, config_file, catalog,
    ):
        with patch("r2g.connectors.arango_writer.ArangoWriter") as writer_cls:
            result = runner.invoke(app, [
                "cdc-start", "--source", "dl", schema_file, config_file, "--temporal",
            ])
        assert result.exit_code == 1
        assert "does not write temporal versions yet" in plain_output(result)
        writer_cls.assert_not_called()

    def test_delta_r2rml_reaches_the_listener_checked_under_its_prefix(
        self, schema_file, config_file, catalog, tmp_path,
    ):
        import hashlib

        path = self._exported(tmp_path, schema_file, config_file)
        with patch("r2g.cdc.polled_capture.logger") as log, \
             patch("r2g.connectors.arango_writer.ArangoWriter"), \
             patch("r2g.cdc.handler.CDCHandler") as handler_cls, \
             patch("r2g.main._run_delta_cdc") as run_dl:
            self._handler(handler_cls)
            result = runner.invoke(app, [
                "cdc-start", "--source", "dl", schema_file, config_file, "--once",
                "--r2rml", str(path),
            ])
        assert result.exit_code == 0, plain_output(result)
        ref = run_dl.call_args.kwargs["r2rml"]
        assert ref.sha256 == hashlib.sha256(path.read_bytes()).hexdigest()
        assert log.info.call_args_list[0].args == ("delta_cdc_mapping_checked",)

    def test_a_delta_coverage_gap_is_refused_before_arangodb_is_touched(
        self, schema_file, config_file, catalog, tmp_path,
    ):
        path = tmp_path / "m.ttl"
        path.write_text(self._R2RML, encoding="utf-8")
        with patch("r2g.connectors.arango_writer.ArangoWriter") as writer_cls, \
             patch("r2g.main._run_delta_cdc") as run_dl:
            result = runner.invoke(app, [
                "cdc-start", "--source", "dl", schema_file, config_file, "--r2rml", str(path),
            ])
        out = plain_output(result)
        assert result.exit_code == 1
        assert "CDC start refused" in out and "table users is not in the R2RML" in out
        writer_cls.assert_not_called()
        run_dl.assert_not_called()

    @staticmethod
    def _delta_listener(listener_cls):
        listener = listener_cls.return_value
        listener.recorder.settle_mapping_hashes.return_value = frozenset()
        listener.recorder.cleared = frozenset()
        listener.recorder.not_granted = frozenset()
        listener.recorder.collections_by_object = {}
        listener.coverage.unchecked = ()
        listener.hashed = frozenset()
        listener.discover.return_value = []
        listener.root = "/lake"
        return listener

    def test_the_delta_listener_receives_the_root_and_the_r2rml(
        self, tmp_path, schema_file, config_file,
    ):
        from r2g.main import _run_delta_cdc
        from r2g.mapping_provenance import read_r2rml

        ref = read_r2rml(self._exported(tmp_path, schema_file, config_file))
        handler = MagicMock()
        with patch("r2g.cdc.delta_listener.DeltaLakeListener") as listener_cls:
            listener = self._delta_listener(listener_cls)
            order: list[str] = []
            listener.recorder.settle_mapping_hashes.side_effect = (
                lambda: order.append("settle") or frozenset())
            listener.discover.side_effect = lambda: order.append("discover") or []
            listener.run.side_effect = lambda once: order.append(f"run once={once}")
            _run_delta_cdc(
                "/lake", handler, MagicMock(), MagicMock(),
                poll_interval=60.0, batch_size=100, once=True, recover=False, r2rml=ref,
            )
        args, kwargs = listener_cls.call_args
        assert args[0] == "/lake" and args[1] is handler
        assert kwargs == {"poll_interval": 60.0, "batch_size": 100, "recover": False, "r2rml": ref,
                          "include_tables": None, "exclude_tables": None}
        # Discovery reads no rows, so a run it refuses leaves the fingerprints alone.
        assert order == ["discover", "settle", "run once=True"]

    @pytest.mark.parametrize(("source_type", "grantable", "said", "not_said"), [
        ("snowflake", frozenset(), "No fingerprint on users: their records do not already "
         "carry it, and Snowflake capture never grants one. Load them with `r2g stream "
         "--r2rml` first.", "resynced from a snapshot"),
        ("delta", frozenset({"users"}), "No fingerprint on users yet: their records do not "
         "already carry it. This run grants it to each when the table writing it is "
         "resynced from a snapshot", "Load them with"),
        ("delta", frozenset(), "No fingerprint on users: their records do not already carry "
         "it, and change capture cannot grant it: another table also writes each", "yet:"),
    ])
    def test_the_advice_for_a_missing_fingerprint_fits_the_source(
        self, tmp_path, schema_file, config_file, capsys, source_type, grantable, said, not_said,
    ):
        from r2g.main import _settle_cdc_fingerprints
        from r2g.mapping_provenance import read_r2rml

        ref = read_r2rml(self._exported(tmp_path, schema_file, config_file))
        listener = self._delta_listener(MagicMock())
        listener.recorder.not_granted = frozenset({"users"})
        listener.recorder.grant_on_resync = grantable
        _settle_cdc_fingerprints(listener, ref, source_type=source_type)
        out = " ".join(capsys.readouterr().out.split())
        assert said in out and not_said not in out

    @pytest.mark.parametrize("source", ["dl", "sf"])
    def test_a_variable_in_the_connection_string_is_expanded(
        self, schema_file, config_file, catalog, monkeypatch, source,
    ):
        # As loading reads the same catalog entry (review 1 of #192, item 3).
        monkeypatch.setenv("LAKE_ROOT", "/data/lake")
        monkeypatch.setenv("SF_PASSWORD", "pw2")
        monkeypatch.setenv("R2G_ENV_REFS", "LAKE_ROOT,SF_PASSWORD")
        conn = {"dl": "${LAKE_ROOT}/crm", "sf": "snowflake://svc:$SF_PASSWORD@acct/CRM/CORE"}
        catalog.update_source(source, connection_string=conn[source])
        with patch("r2g.connectors.arango_writer.ArangoWriter"), \
             patch("r2g.cdc.handler.CDCHandler") as handler_cls, \
             patch("r2g.main._run_delta_cdc") as run_dl, \
             patch("r2g.main._run_snowflake_cdc") as run_sf:
            self._handler(handler_cls)
            result = runner.invoke(app, ["cdc-start", "--source", source, schema_file, config_file])
        assert result.exit_code == 0, plain_output(result)
        expected = {"dl": "/data/lake/crm", "sf": "snowflake://svc:pw2@acct/CRM/CORE"}[source]
        assert (run_dl if source == "dl" else run_sf).call_args.args[0] == expected

    @pytest.mark.parametrize("option", [
        ["--namespace", "sales"], ["--stream-schema", "S"], ["--stream-prefix", "p_"],
        ["--no-create-streams"], ["--create-streams"], ["--slot", "x"],
        ["--plugin", "wal2json"], ["--no-create-slot"], ["--changes", "orders"],
    ])
    def test_an_option_for_streams_or_slots_is_refused_with_a_delta_source(
        self, schema_file, config_file, catalog, option,
    ):
        with patch("r2g.connectors.arango_writer.ArangoWriter") as writer_cls:
            result = runner.invoke(app, ["cdc-start", "--source", "dl", schema_file, config_file, *option])
        out = plain_output(result)
        assert result.exit_code == 1
        assert "not apply to a Delta Lake source" in out
        assert option[0].lstrip("-").removeprefix("no-") in out
        writer_cls.assert_not_called()

    def test_every_option_for_streams_or_slots_is_named_at_once(self, schema_file, config_file, catalog):
        result = runner.invoke(app, [
            "cdc-start", "--source", "dl", schema_file, config_file,
            "--namespace", "sales", "--slot", "x",
        ])
        out = plain_output(result)
        assert result.exit_code == 1
        assert "--slot, --namespace do not apply" in out  # in the order the command lists them

    def test_a_delta_refusal_at_discovery_closes_the_reader(self, schema_file):
        from r2g.cdc.delta_listener import DeltaCaptureError
        from r2g.main import _run_delta_cdc

        with patch("r2g.cdc.delta_listener.DeltaLakeListener") as listener_cls:
            listener = self._delta_listener(listener_cls)
            listener.discover.side_effect = DeltaCaptureError("orders: no change data feed")
            with pytest.raises(DeltaCaptureError):
                _run_delta_cdc(
                    "/lake", MagicMock(), MagicMock(), MagicMock(),
                    poll_interval=60.0, batch_size=100, once=True,
                )
        listener.close.assert_called_once()
        listener.run.assert_not_called()

    def test_source_wins_over_pg_conn_from_the_environment(self, schema_file, config_file, catalog):
        with patch("r2g.connectors.arango_writer.ArangoWriter"), \
             patch("r2g.cdc.pg_listener.PGReplicationListener") as pg_cls:
            result = runner.invoke(
                app, ["cdc-start", "--source", "pg", schema_file, config_file],
                env={"PG_CONN": "postgresql://from-env/db"},
            )
        assert result.exit_code == 0, plain_output(result)
        assert pg_cls.call_args.kwargs["pg_conn_string"] == "postgresql://u:p@pg/db"

    def test_postgres_source_uses_its_connection_string(self, schema_file, config_file, catalog):
        with patch("r2g.connectors.arango_writer.ArangoWriter"), \
             patch("r2g.cdc.pg_listener.PGReplicationListener") as pg_cls:
            result = runner.invoke(app, ["cdc-start", "--source", "pg", schema_file, config_file])
        assert result.exit_code == 0, plain_output(result)
        kwargs = pg_cls.call_args.kwargs
        assert kwargs["pg_conn_string"] == "postgresql://u:p@pg/db"
        assert kwargs["poll_interval"] == 1.0


class TestDeltaSourceOutsideChangeCapture:
    """A ``delta`` source is read only by ``cdc-start`` so far (r2g-arango#145)."""

    @pytest.mark.parametrize(("command", "code"), [
        (["stream", "--source", "lake", "--schema", "{schema}", "--config", "{config}"], 1),
        (["source", "snapshot", "lake"], 1),
        (["source", "dump", "lake", "--tables", "orders"], 2),  # dump's code for a failed read
    ])
    def test_loading_or_introspecting_it_is_refused_by_name(
        self, tmp_path, monkeypatch, schema_file, config_file, command, code,
    ):
        import structlog

        from r2g.catalog import CatalogManager

        mgr = CatalogManager(str(tmp_path / "catalog"))
        mgr.add_source("lake", "delta", "s3://bucket/lake")
        monkeypatch.setattr("r2g.main._get_catalog", lambda: mgr)
        # Each command logs the refusal with log.exception. The command's own setup
        # would cache that logger on CliRunner's stream, closed for the next case, and an
        # earlier test may already have cached it so; the refusal is read from the output.
        monkeypatch.setattr("r2g.main.setup_logging", lambda **_: None)
        monkeypatch.setattr("r2g.main.log", MagicMock())
        structlog.reset_defaults()
        args = [a.format(schema=schema_file, config=config_file) for a in command]
        with patch("r2g.connectors.arango_writer.ArangoWriter"):
            result = runner.invoke(app, args)
        assert result.exit_code == code
        assert "A delta source is read only by `r2g cdc-start --source`" in plain_output(result)


class TestUncheckedWritersClearFingerprints:
    """Writers not checked against an R2RML remove mapping fingerprints first (#144)."""

    @pytest.fixture
    def catalog(self, tmp_path, monkeypatch):
        from r2g.catalog import CatalogManager

        mgr = CatalogManager(str(tmp_path / "catalog"))
        mgr.add_source("pg", "postgresql", "postgresql://u:p@pg/db")
        monkeypatch.setattr("r2g.main._get_catalog", lambda: mgr)
        return mgr

    def test_postgres_change_capture(self, schema_file, config_file, catalog):
        with patch("r2g.connectors.arango_writer.ArangoWriter") as writer_cls, \
             patch("r2g.cdc.pg_listener.PGReplicationListener") as pg_cls, \
             patch("r2g.cdc.polled_capture.clear_mapping_fingerprints", return_value=frozenset({"users"})) as clear:
            pg_cls.return_value.run.side_effect = lambda *a, **k: clear.assert_called_once()
            result = runner.invoke(app, ["cdc-start", "--source", "pg", schema_file, config_file])
        assert result.exit_code == 0, plain_output(result)
        assert clear.call_args.args[0] is writer_cls.return_value.db
        assert "Removed the mapping fingerprint from the _cdf_ingest record of users" in plain_output(result)
        pg_cls.return_value.run.assert_called_once()

    def test_kafka(self, schema_file, config_file):
        with patch("r2g.connectors.arango_writer.ArangoWriter") as writer_cls, \
             patch("r2g.cdc.kafka_consumer.KafkaConsumer") as consumer_cls, \
             patch("r2g.cdc.polled_capture.clear_mapping_fingerprints", return_value=frozenset()) as clear:
            consumer_cls.return_value.run.side_effect = lambda *a, **k: clear.assert_called_once()
            result = runner.invoke(app, ["kafka-start", schema_file, config_file, "--topics", "cdc.users"])
        assert result.exit_code == 0, plain_output(result)
        assert clear.call_args.args[0] is writer_cls.return_value.db

    def test_selective_reload_reports_what_the_reload_cleared(self, schema_file, config_file, tmp_path):
        from r2g.config import ConfigManager
        from r2g.selective_reload import ReloadReport

        new_config = tmp_path / "new.yaml"
        cfg = ConfigManager.load_config(config_file)
        next(iter(cfg.collections.values())).exclude_fields = ["name"]
        ConfigManager.save_config(cfg, new_config)
        with patch("r2g.connectors.arango_writer.ArangoWriter"), \
             patch("r2g.selective_reload.SelectiveReloader") as reloader_cls:
            reloader_cls.return_value.execute.return_value = ReloadReport(fingerprints_cleared=["users"])
            result = runner.invoke(app, ["selective-reload", config_file, str(new_config),
                                         "--schema", schema_file, "--pg-conn", "postgresql://u:p@pg/db"])
        assert result.exit_code == 0, plain_output(result)
        assert "Removed the mapping fingerprint from the _cdf_ingest record of users" in plain_output(result)

    def test_selective_reload_refusal_names_the_missing_flag(self, schema_file, config_file, tmp_path,
                                                             monkeypatch):
        """A refusal changed nothing, but the footer said the reload stopped at the first
        error and never said which flag was missing (review of #158, minor 6)."""
        from r2g.config import ConfigManager

        monkeypatch.delenv("PG_CONN", raising=False)
        new_config = tmp_path / "new.yaml"
        cfg = ConfigManager.load_config(config_file)
        next(iter(cfg.collections.values())).exclude_fields = ["name"]
        ConfigManager.save_config(cfg, new_config)
        with patch("r2g.connectors.arango_writer.ArangoWriter") as writer_cls:
            result = runner.invoke(app, ["selective-reload", config_file, str(new_config),
                                         "--schema", schema_file])
        out = plain_output(result)
        assert result.exit_code == 1, out
        assert "no source connection was given" in out
        assert "refused; nothing was changed" in out and "--pg-conn" in out
        assert "stopped at the first error" not in out
        writer_cls.return_value.drop_collection.assert_not_called()

    def test_selective_reload_failed_action_says_it_stopped(self, schema_file, config_file, tmp_path):
        from r2g.config import ConfigManager
        from r2g.selective_reload import ReloadReport

        new_config = tmp_path / "new.yaml"
        cfg = ConfigManager.load_config(config_file)
        next(iter(cfg.collections.values())).exclude_fields = ["name"]
        ConfigManager.save_config(cfg, new_config)
        failed = ReloadReport(errors=[{"action": "reload_collection", "collection": "users",
                                       "error": "boom"}])
        with patch("r2g.connectors.arango_writer.ArangoWriter"), \
             patch("r2g.selective_reload.SelectiveReloader") as reloader_cls:
            reloader_cls.return_value.execute.return_value = failed
            result = runner.invoke(app, ["selective-reload", config_file, str(new_config),
                                         "--schema", schema_file, "--pg-conn", "postgresql://u:p@pg/db"])
        out = plain_output(result)
        assert result.exit_code == 1, out
        assert "stopped at the first error" in out and "refused" not in out

    def test_kafka_refusal_clears_nothing(self, schema_file, config_file):
        with patch("r2g.connectors.arango_writer.ArangoWriter"), \
             patch("r2g.cdc.kafka_consumer.KafkaConsumer"), \
             patch("r2g.cdc.polled_capture.clear_mapping_fingerprints") as clear:
            result = runner.invoke(app, ["kafka-start", schema_file, config_file, "--topics", " , "])
        assert result.exit_code == 1
        assert "No topics specified" in plain_output(result)
        assert "Kafka consumer failed" not in plain_output(result)
        clear.assert_not_called()


class TestLastWriteWinsWithTemporal:
    """Temporal mode compares no positions, so the policy did nothing there, silently."""

    COMMANDS = [
        ["cdc-start", "--pg-conn", "postgresql://u:p@h/db"],
        ["kafka-start", "--topics", "cdc.users"],
    ]

    def _run(self, command, schema_file, config_file, *options):
        # log: a structlog proxy first used inside CliRunner keeps its closed stream.
        with patch("r2g.connectors.arango_writer.ArangoWriter") as writer_cls, \
             patch("r2g.cdc.handler.CDCHandler") as handler_cls, \
             patch("r2g.cdc.pg_listener.PGReplicationListener"), \
             patch("r2g.cdc.kafka_consumer.KafkaConsumer"), patch("r2g.main.log"):
            result = runner.invoke(app, [*command, schema_file, config_file, *options])
        return result, writer_cls, handler_cls

    @pytest.mark.parametrize("command", COMMANDS, ids=lambda c: c[0])
    def test_it_is_refused_before_arangodb_is_touched(self, schema_file, config_file, command):
        result, writer_cls, _ = self._run(
            command, schema_file, config_file, "--temporal", "--conflict-policy", "last_write_wins")
        assert result.exit_code == 1
        assert "last_write_wins cannot be used with --temporal" in " ".join(plain_output(result).split())
        writer_cls.assert_not_called()

    @pytest.mark.parametrize("command", COMMANDS, ids=lambda c: c[0])
    @pytest.mark.parametrize("options", [
        ["--conflict-policy", "last_write_wins"],
        ["--temporal"],
        ["--temporal", "--conflict-policy", "fail"],
    ], ids=" ".join)
    def test_either_alone_is_accepted(self, schema_file, config_file, command, options):
        result, _, handler_cls = self._run(command, schema_file, config_file, *options)
        assert "cannot be used with --temporal" not in plain_output(result)
        handler_cls.assert_called_once()


class TestKafkaStart:
    def test_invalid_conflict_policy_exits_1(self, schema_file, config_file):
        with patch("r2g.cdc.kafka_consumer.KafkaConsumer"):
            result = runner.invoke(
                app,
                [
                    "kafka-start", schema_file, config_file,
                    "--topics", "cdc.users",
                    "--conflict-policy", "bogus",
                ],
            )
        assert result.exit_code == 1
        assert "Invalid conflict policy" in plain_output(result)

    def test_empty_topics_exits_1(self, schema_file, config_file):
        with patch("r2g.connectors.arango_writer.ArangoWriter"), \
             patch("r2g.cdc.kafka_consumer.KafkaConsumer"):
            result = runner.invoke(
                app,
                ["kafka-start", schema_file, config_file, "--topics", " , "],
            )
        assert result.exit_code == 1
        assert "No topics specified" in plain_output(result)

    def test_kafka_session_lifecycle(self, schema_file, config_file):
        consumer = MagicMock()
        consumer.run.return_value = None
        with patch("r2g.connectors.arango_writer.ArangoWriter"), \
             patch(
                 "r2g.cdc.kafka_consumer.KafkaConsumer",
                 return_value=consumer,
             ) as consumer_cls:
            result = runner.invoke(
                app,
                [
                    "kafka-start", schema_file, config_file,
                    "--topics", "cdc.users,cdc.orders",
                    "--brokers", "kafka:9092",
                ],
            )
        out = plain_output(result)
        assert result.exit_code == 0, out
        assert "Kafka consumer starting" in out
        assert "Kafka CDC Session Statistics" in out
        consumer.run.assert_called_once()
        assert consumer_cls.call_args.kwargs["topics"] == ["cdc.users", "cdc.orders"]
        assert consumer_cls.call_args.kwargs["brokers"] == "kafka:9092"


class TestMcpCommand:
    def test_stdio_transport(self):
        fake_mcp = MagicMock()
        with patch("r2g.mcp_server.mcp", fake_mcp):
            result = runner.invoke(app, ["mcp"])
        assert result.exit_code == 0, plain_output(result)
        fake_mcp.run.assert_called_once_with(transport="stdio")

    def test_sse_loopback_no_auth(self, monkeypatch):
        monkeypatch.delenv("R2G_API_TOKEN", raising=False)
        fake_mcp = MagicMock()
        fake_uvicorn = MagicMock()
        with patch("r2g.mcp_server.mcp", fake_mcp), \
             patch.dict("sys.modules", {"uvicorn": fake_uvicorn}):
            result = runner.invoke(
                app, ["mcp", "--transport", "sse", "--host", "127.0.0.1", "--port", "9999"]
            )
        out = plain_output(result)
        assert result.exit_code == 0, out
        # loopback bind without a configured token -> no auth, served via uvicorn
        assert fake_mcp.settings.host == "127.0.0.1"
        assert fake_mcp.settings.port == 9999
        fake_mcp.sse_app.assert_called_once()
        fake_uvicorn.run.assert_called_once()
        assert "Bearer auth enabled" not in out

    def test_sse_nonloopback_generates_token(self, monkeypatch):
        monkeypatch.delenv("R2G_API_TOKEN", raising=False)
        fake_mcp = MagicMock()
        fake_uvicorn = MagicMock()
        with patch("r2g.mcp_server.mcp", fake_mcp), \
             patch.dict("sys.modules", {"uvicorn": fake_uvicorn}):
            result = runner.invoke(
                app, ["mcp", "--transport", "sse", "--host", "0.0.0.0"]
            )
        out = plain_output(result)
        assert result.exit_code == 0, out
        assert "Bearer auth enabled" in out
        assert "non-loopback bind" in out
        fake_uvicorn.run.assert_called_once()

    def test_sse_uses_configured_token(self, monkeypatch):
        monkeypatch.setenv("R2G_API_TOKEN", "supersecret")
        fake_mcp = MagicMock()
        fake_uvicorn = MagicMock()
        with patch("r2g.mcp_server.mcp", fake_mcp), \
             patch.dict("sys.modules", {"uvicorn": fake_uvicorn}):
            result = runner.invoke(
                app, ["mcp", "--transport", "sse", "--host", "127.0.0.1"]
            )
        out = plain_output(result)
        assert result.exit_code == 0, out
        assert "using R2G_API_TOKEN" in out
        # the raw token is not echoed when supplied via env
        assert "supersecret" not in out


class TestMcpSseHosts:
    """Which names the real SSE app answers to. A web page can rebind its own to 127.0.0.1."""

    def _status(self, args, host, headers=None):
        from starlette.testclient import TestClient

        fake_uvicorn = MagicMock()
        with patch.dict("sys.modules", {"uvicorn": fake_uvicorn}):
            result = runner.invoke(app, ["mcp", "--transport", "sse", *args])
        assert result.exit_code == 0, plain_output(result)
        client = TestClient(fake_uvicorn.run.call_args.args[0], base_url=f"http://{host}")
        # No session is given, so a request that is let in gets 400.
        return client.post("/messages/", json={}, headers=headers).status_code

    @pytest.mark.parametrize("host, status", [
        ("localhost:8502", 400), ("127.0.0.1:8502", 400), ("[::1]:8502", 400),
        ("rebound.example.test:8502", 421)])
    def test_without_a_token_only_a_local_name(self, monkeypatch, host, status):
        monkeypatch.delenv("R2G_API_TOKEN", raising=False)
        assert self._status([], host) == status

    def test_without_a_token_no_page_of_another_site(self, monkeypatch):
        monkeypatch.delenv("R2G_API_TOKEN", raising=False)
        assert self._status([], "localhost:8502", {"Origin": "http://evil.example.test"}) == 403

    def test_with_a_token_any_name_but_not_without_it(self, monkeypatch):
        monkeypatch.setenv("R2G_API_TOKEN", "tok")
        for args in (["--host", "0.0.0.0"], []):
            assert self._status(args, "r2g.example.test") == 401
            assert self._status(args, "r2g.example.test", {"Authorization": "Bearer tok"}) == 400


class TestBearerGuard:
    def _run(self, guard, headers):
        """Drive the ASGI guard once and capture the response status."""
        import asyncio

        scope = {"type": "http", "headers": headers}
        sent = []

        async def receive():
            return {"type": "http.request"}

        async def send(message):
            sent.append(message)

        asyncio.run(guard(scope, receive, send))
        return sent

    def test_rejects_missing_token(self):
        from r2g.main import _bearer_guard

        inner = MagicMock()
        guard = _bearer_guard(inner, "tok")
        sent = self._run(guard, headers=[])
        start = next(m for m in sent if m["type"] == "http.response.start")
        assert start["status"] == 401
        inner.assert_not_called()

    def test_accepts_valid_token(self):
        from r2g.main import _bearer_guard

        called = {}

        async def inner(scope, receive, send):
            called["ok"] = True

        guard = _bearer_guard(inner, "tok")
        self._run(guard, headers=[(b"authorization", b"Bearer tok")])
        assert called.get("ok") is True

    def test_rejects_wrong_token(self):
        from r2g.main import _bearer_guard

        inner = MagicMock()
        guard = _bearer_guard(inner, "tok")
        sent = self._run(guard, headers=[(b"authorization", b"Bearer nope")])
        start = next(m for m in sent if m["type"] == "http.response.start")
        assert start["status"] == 401
        inner.assert_not_called()
