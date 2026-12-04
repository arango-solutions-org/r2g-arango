"""``r2g stream --r2rml`` end to end: the real CLI and StreamingPipeline (r2g-arango#144).

The review of #149 found defects the CLI tests missed because they patched
``StreamingPipeline.run``: the keys the real pipeline reports, the shared
collections it writes, what it drops. These tests run the real pipeline against an
in-memory ArangoDB and source. The fake writer mirrors ``ArangoWriter``'s methods
and parameter names (src/r2g/connectors/arango_writer.py).
"""

from __future__ import annotations

import re
from datetime import datetime
from typing import Any
from unittest.mock import patch

import pytest
from typer.testing import CliRunner

from r2g.config import ConfigManager
from r2g.types import Column, FieldExpression, ForeignKey, Schema, Table


class _Coll:
    def __init__(self, name: str, docs: dict) -> None:
        self.name, self.docs = name, docs

    def get(self, document):
        d = self.docs.get(document)
        return None if d is None else dict(d, _id=f"{self.name}/{document}", _rev="1")

    def insert_many(self, documents, overwrite=False, raise_on_document_error=False):
        assert overwrite and raise_on_document_error
        for d in documents:
            self.docs[d["_key"]] = dict(d)

    def delete(self, document, ignore_missing=False):
        return self.docs.pop(document, None) is not None

    def count(self):
        return len(self.docs)


class _DB:
    def __init__(self) -> None:
        self.colls: dict[str, dict] = {}

    def has_collection(self, name):
        return name in self.colls

    def create_collection(self, name, edge=False, system=False):
        self.colls.setdefault(name, {})

    def collection(self, name):
        return _Coll(name, self.colls[name])


class _Writer:
    """ArangoWriter's surface, as the pipeline and the stream command call it."""

    db_by_name: dict[str, _DB] = {}
    aql_fails = False
    first_import_at: datetime | None = None

    def __init__(self, endpoint: str = "http://localhost:8529", database: str = "_system",
                 username: str = "root", password: str = "", max_retries: int = 3) -> None:
        self.database_name = database
        self._db = _Writer.db_by_name.setdefault(database, _DB())

    @property
    def db(self):
        return self._db

    def ensure_database(self) -> None:
        pass

    def connect(self):
        return self._db

    def close(self) -> None:
        pass

    def drop_collection(self, name: str) -> bool:
        return self._db.colls.pop(name, None) is not None

    def ensure_collection(self, name: str, edge: bool = False) -> None:
        self._db.create_collection(name, edge=edge)

    def ensure_indexes(self, collection: str, specs: list[dict[str, Any]], *, edge: bool = False) -> None:
        self._db.create_collection(collection, edge=edge)

    def import_batch(self, collection_name: str, documents, on_duplicate: str = "replace") -> dict[str, int]:
        if _Writer.first_import_at is None:
            from datetime import timezone

            _Writer.first_import_at = datetime.now(timezone.utc)
        self._db.create_collection(collection_name)
        docs = self._db.colls[collection_name]
        for d in documents:
            if d["_key"] in docs and on_duplicate == "update":
                docs[d["_key"]].update(d)
            elif d["_key"] not in docs or on_duplicate != "ignore":
                docs[d["_key"]] = dict(d)
        return {"created": len(documents), "errors": 0, "empty": 0, "updated": 0, "ignored": 0}

    def execute_aql(self, query: str, bind_vars: dict[str, Any] | None = None) -> list[Any]:
        if _Writer.aql_fails and (bind_vars or {}).get("rows"):
            raise RuntimeError("AQL: function not found")
        return [{} for _ in (bind_vars or {}).get("rows", [])]

    def drop_named_graph(self, graph_name: str) -> bool:
        return False

    def create_named_graph(self, graph_name: str, edge_definitions: list[dict[str, Any]]) -> None:
        pass


class _Session:
    def __init__(self, rows) -> None:
        self.rows = rows

    def count_rows(self, table, **kw):
        return len(self.rows.get(table, []))

    def stream_rows(self, table, batch_size=1000, **kw):
        yield from (dict(r) for r in self.rows.get(table, []))

    def close(self) -> None:
        pass


class _Source:
    def __init__(self, rows) -> None:
        self.rows = rows

    def open_session(self):
        return _Session(self.rows)


ROWS = {"users": [{"id": 1, "name": "Ann"}, {"id": 2, "name": "Bo"}],
        "orders": [{"id": 10, "user_id": 1, "total": 5}],
        "payments": [{"id": 7, "user_id": 2}]}


def _schema(with_payments: bool = False) -> Schema:
    tables = {
        "users": Table(name="users", primary_key=["id"], columns=[
            Column(name="id", data_type="integer", is_primary_key=True),
            Column(name="name", data_type="text")]),
        "orders": Table(name="orders", primary_key=["id"], columns=[
            Column(name="id", data_type="integer", is_primary_key=True),
            Column(name="user_id", data_type="integer"),
            Column(name="total", data_type="numeric")],
            foreign_keys=[ForeignKey(column="user_id", foreign_table="users", foreign_column="id")]),
    }
    if with_payments:
        tables["payments"] = Table(name="payments", primary_key=["id"], columns=[
            Column(name="id", data_type="integer", is_primary_key=True),
            Column(name="user_id", data_type="integer")],
            foreign_keys=[ForeignKey(column="user_id", foreign_table="users", foreign_column="id")])
    return Schema(tables=tables)


@pytest.fixture(autouse=True)
def _logging_that_outlives_the_runner(monkeypatch):
    """These tests run the real pipeline inside CliRunner. The CLI's setup_logging
    caches each module's logger on its first use, bound to the runner's stdout,
    which is closed afterwards; later tests in other files would then fail. Keep
    the CLI from reconfiguring logging and log, uncached, to the real stderr."""
    import sys

    import structlog

    monkeypatch.setattr("r2g.main.setup_logging", lambda *a, **k: None)
    structlog.configure(
        wrapper_class=structlog.make_filtering_bound_logger(40),
        logger_factory=structlog.PrintLoggerFactory(file=sys.__stderr__),
        cache_logger_on_first_use=False,
    )
    yield
    structlog.reset_defaults()


@pytest.fixture(autouse=True)
def _fresh_writer_state():
    _Writer.db_by_name = {}
    _Writer.aql_fails = False
    _Writer.first_import_at = None
    yield


def _files(tmp_path, schema: Schema, config=None):
    from r2g.r2rml import mapping_to_r2rml

    schema_path = tmp_path / "schema.json"
    schema.save_to_file(str(schema_path))
    config = config or ConfigManager.generate_default_config(schema)
    config_path = tmp_path / "mapping.yaml"
    ConfigManager.save_config(config, config_path)
    r2rml_path = tmp_path / "m.r2rml.ttl"
    r2rml_path.write_text(mapping_to_r2rml(ConfigManager.load_config(config_path), schema))
    return str(schema_path), str(config_path), str(r2rml_path)


def _run(args, rows=ROWS):
    from r2g.main import app

    # Module loggers an earlier CliRunner test may already have bound to its closed
    # stream (as tests/test_cli_runtime.py notes) are replaced for this call.
    with patch("r2g.freshness.logger"), patch("r2g.main.log"), \
         patch("r2g.streaming.pipeline.logger"), \
         patch("r2g.connectors.arango_writer.ArangoWriter", _Writer), \
         patch("r2g.streaming.pipeline.ArangoWriter", _Writer), \
         patch("r2g.connectors.base.create_source_connector", lambda *a, **k: _Source(rows)):
        result = CliRunner().invoke(app, ["stream", "--pg-conn", "postgresql://x@h/db",
                                          "--database", "t", *args])
    return result.exit_code, re.sub(r"\x1b\[[0-9;]*m", "", result.output)


def _db() -> _DB:
    return _Writer.db_by_name.setdefault("t", _DB())


def _records():
    return _db().colls.get("_cdf_ingest", {})


FULL = ["--drop-collections", "--on-duplicate", "replace"]


def test_a_full_checked_load_replaces_stale_content_and_records_it(tmp_path):
    sp, cp, rp = _files(tmp_path, _schema())
    _db().colls["users"] = {"999": {"_key": "999", "name": "deleted-in-source", "ssn": "x"}}
    code, out = _run(["--schema", sp, "--config", cp, "--r2rml", rp, *FULL])
    assert code == 0, out
    assert sorted(_db().colls["users"]) == ["1", "2"]  # the stale document is gone
    record = _records()["users"]
    assert record["mapping_sha256"] and record["written_by"] == "r2g stream"
    # A lower bound: taken before the first document was written.
    assert datetime.fromisoformat(record["ingested_at"]) <= _Writer.first_import_at


@pytest.mark.parametrize("extra", [
    [],                                                     # no drop: stale documents survive
    ["--drop-collections", "--on-duplicate", "update"],     # old fields survive
    ["--drop-collections", "--on-duplicate", "ignore"],     # existing documents kept as they were
    ["--drop-collections", "--skip-existing"],              # a skipped collection keeps its content
])
def test_a_load_that_does_not_replace_every_collection_whole_is_refused(tmp_path, extra):
    sp, cp, rp = _files(tmp_path, _schema())
    code, out = _run(["--schema", sp, "--config", cp, "--r2rml", rp, *extra])
    assert code == 2
    assert "--r2rml needs a load that replaces each collection whole" in out
    assert _db().colls == {}


def test_lpg_with_a_table_filter_is_refused_before_anything_is_dropped(tmp_path):
    # The run cannot replace the shared nodes collection, which orders also writes into.
    schema = _schema()
    config = ConfigManager.generate_default_config(schema).model_copy(update={"graph_layout": "lpg"})
    sp, cp, rp = _files(tmp_path, schema, config)
    _db().colls["nodes"] = {"orders:10": {"_key": "orders:10"}}
    code, out = _run(["--schema", sp, "--config", cp, "--r2rml", rp, *FULL,
                      "--include-tables", "users"])
    assert code == 1
    assert "Stream refused" in out and "cannot replace collections" in out and "orders" in out
    assert _db().colls["nodes"] == {"orders:10": {"_key": "orders:10"}}


def test_a_shared_edge_collection_under_a_table_filter_is_refused(tmp_path):
    schema = _schema(with_payments=True)
    config = ConfigManager.generate_default_config(schema)
    for edge in config.edges:
        edge.edge_collection = "user_activity"
    sp, cp, rp = _files(tmp_path, schema, config)
    _db().colls["user_activity"] = {"from-payments": {"_key": "from-payments"}}
    code, out = _run(["--schema", sp, "--config", cp, "--r2rml", rp, *FULL,
                      "--include-tables", "users,orders"])
    assert code == 1
    assert "user_activity (also payments)" in out
    assert _db().colls["user_activity"] == {"from-payments": {"_key": "from-payments"}}


def test_an_unchecked_filtered_lpg_load_strips_only_what_it_writes(tmp_path):
    """users writes the shared nodes, which are kept (orders also writes them) and updated
    in place, so their fingerprint goes. The run neither writes nor drops edges, whose
    content and fingerprint stay as they were."""
    schema = _schema()
    config = ConfigManager.generate_default_config(schema).model_copy(update={"graph_layout": "lpg"})
    sp, cp, _ = _files(tmp_path, schema, config)
    _db().colls["_cdf_ingest"] = {n: {"_key": n, "mapping_sha256": "ab" * 32} for n in ("nodes", "edges")}
    code, out = _run(["--schema", sp, "--config", cp, "--drop-collections", "--include-tables", "users"])
    assert code == 0, out
    records = _records()
    assert "mapping_sha256" not in records["nodes"]
    assert records["edges"]["mapping_sha256"] == "ab" * 32


def test_a_node_label_and_an_edge_type_sharing_a_name_withhold_both_records(tmp_path):
    schema = _schema()
    config = ConfigManager.generate_default_config(schema).model_copy(update={"graph_layout": "lpg"})
    config.edges[0].edge_collection = "users"  # the edge type is named like the users label
    config.collections["users"].field_expressions.append(
        FieldExpression(target="name_sx", sources=["name"], expression="SOUNDEX(name)"))
    sp, cp, rp = _files(tmp_path, schema, config)
    _Writer.aql_fails = True
    code, out = _run(["--schema", sp, "--config", cp, "--r2rml", rp, *FULL])
    # The error is reported under "users", which names both a node label and an
    # edge type: neither collection may be stamped as loaded without errors.
    assert "nodes" not in _records() and "edges" not in _records(), out


def test_a_dry_run_checks_without_needing_drop_collections(tmp_path):
    sp, cp, rp = _files(tmp_path, _schema())
    code, out = _run(["--schema", sp, "--config", cp, "--r2rml", rp, "--dry-run"])
    assert code == 0, out
    assert "covers this run" in out


def test_a_shared_edge_collection_is_dropped_once_and_keeps_every_writers_edges(tmp_path):
    schema = _schema(with_payments=True)
    config = ConfigManager.generate_default_config(schema)
    for edge in config.edges:
        edge.edge_collection = "user_activity"
    sp, cp, rp = _files(tmp_path, schema, config)
    code, out = _run(["--schema", sp, "--config", cp, "--r2rml", rp, *FULL])
    assert code == 0, out
    assert len(_db().colls["user_activity"]) == 2  # orders' edge and payments' edge


@pytest.mark.parametrize("layout", ["pg", "lpg"])
def test_a_collection_with_a_delegation_error_gets_no_record(tmp_path, layout):
    schema = _schema()
    config = ConfigManager.generate_default_config(schema)
    if layout == "lpg":
        config = config.model_copy(update={"graph_layout": "lpg"})
    config.collections["users"].field_expressions.append(
        FieldExpression(target="name_sx", sources=["name"], expression="SOUNDEX(name)"))
    sp, cp, rp = _files(tmp_path, schema, config)
    _Writer.aql_fails = True
    code, out = _run(["--schema", sp, "--config", cp, "--r2rml", rp, *FULL])
    users_physical = "nodes" if layout == "lpg" else "users"
    assert users_physical not in _records(), out


def test_an_unchecked_load_removes_a_fingerprint_before_it_writes(tmp_path):
    sp, cp, _ = _files(tmp_path, _schema())
    _db().colls["_cdf_ingest"] = {"users": {"_key": "users", "ingested_at": "2026-12-01T00:00:00+00:00",
                                            "mapping_sha256": "ab" * 32}}
    code, out = _run(["--schema", sp, "--config", cp])
    assert code == 0, out
    assert _records()["users"] == {"_key": "users", "ingested_at": "2026-12-01T00:00:00+00:00"}
    assert "Removed the mapping fingerprint" in out
