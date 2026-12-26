"""An edge that would point at no document is refused on every load path (r2g-arango#154).

An edge's ``_to`` is built from the child row's foreign-key values, and its target's
documents are keyed by their primary key in key order (or every column without one), so
an edge reaches its target only when it points at exactly that key.
"""

from __future__ import annotations

import ast
import json
from pathlib import Path

import pytest
from typer.testing import CliRunner

from r2g.config import (
    ConfigManager,
    UnreachableEdgeError,
    refuse_unreachable_edges,
    unreachable_edges,
    validate_config,
)
from r2g.keys import row_key
from r2g.transformers.edge_transformer import EdgeTransformer
from r2g.types import (
    CollectionMapping,
    Column,
    EdgeDefinition,
    ForeignKey,
    MappingConfig,
    Schema,
    Table,
)

pytestmark = pytest.mark.usefixtures("named_database")

SRC = Path(__file__).resolve().parents[1] / "src" / "r2g"


@pytest.fixture
def _cli_logging(monkeypatch):
    """Keep r2g's logger off CliRunner's stream, which closes after the invocation (a
    cached logger pointed at it breaks every later test that logs)."""
    import sys

    import structlog

    def _stderr(*_args, **_kwargs) -> None:
        structlog.configure(
            wrapper_class=structlog.make_filtering_bound_logger(0),
            logger_factory=structlog.PrintLoggerFactory(file=sys.stderr),
            cache_logger_on_first_use=False,
        )

    monkeypatch.setattr("r2g.log.setup_logging", _stderr)
    monkeypatch.setattr("r2g.main.setup_logging", _stderr)
    _stderr()
    # r2g.main's module logger may already be bound to a stream an earlier test closed.
    monkeypatch.setattr("r2g.main.log", structlog.get_logger("r2g.main"))
    yield
    structlog.reset_defaults()


def _col(name: str, **kw) -> Column:
    return Column(name=name, data_type="text", **kw)


def _schema() -> Schema:
    return Schema(tables={
        "account": Table(name="account", primary_key=["id"], unique_constraints=[["code"]],
                         columns=[_col("id", is_primary_key=True), _col("code"), _col("name")]),
        "line": Table(name="line", primary_key=["order_no", "line_no"], columns=[
            _col("order_no", is_primary_key=True), _col("line_no", is_primary_key=True)]),
        "event": Table(name="event", primary_key=[], columns=[_col("ref"), _col("at")]),
        "child": Table(name="child", primary_key=["id"], columns=[
            _col("id", is_primary_key=True), _col("account_id"), _col("account_code"),
            _col("o"), _col("l"), _col("event_ref")]),
    })


def _docs(*tables: str) -> dict[str, CollectionMapping]:
    return {t: CollectionMapping(source_table=t, target_collection=t) for t in tables}


def _edge(to: str, from_fields: list[str], to_fields: list[str]) -> EdgeDefinition:
    return EdgeDefinition(edge_collection=f"child_{to}", from_collection="child",
                          to_collection=to, from_fields=from_fields, to_fields=to_fields)


@pytest.mark.parametrize("edge", [
    _edge("account", ["account_id"], ["id"]),
    _edge("line", ["o", "l"], ["order_no", "line_no"]),
])
def test_an_edge_to_its_targets_key_in_key_order_is_allowed(edge):
    config = MappingConfig(collections=_docs("child", "account", "line"), edges=[edge])
    assert unreachable_edges(_schema(), config) == []
    refuse_unreachable_edges(_schema(), config)  # does not raise


@pytest.mark.parametrize("edge, says", [
    (_edge("account", ["account_code"], ["code"]), "keyed by (id)"),                 # UNIQUE, not PK
    (_edge("line", ["l", "o"], ["line_no", "order_no"]), "keyed by (order_no, line_no)"),  # reordered
    (_edge("event", ["event_ref"], ["ref"]), "keyed by (ref, at)"),                  # keyless target
])
def test_an_edge_to_any_other_columns_is_refused(edge, says):
    config = MappingConfig(collections=_docs("child", "account", "line", "event"), edges=[edge])
    [problem] = unreachable_edges(_schema(), config)
    assert f"Edge '{edge.edge_collection}'" in problem and says in problem
    with pytest.raises(UnreachableEdgeError, match=edge.edge_collection):
        refuse_unreachable_edges(_schema(), config)
    assert problem in validate_config(_schema(), config)


def test_what_is_refused_is_what_would_dangle():
    """The rule matches the loader: the refused edge's ``_to`` is not its target's ``_id``,
    and the allowed one's is."""
    schema = _schema()
    account = {"id": "A-1", "code": "ACME", "name": "Acme"}
    child = {"id": "C-1", "account_id": "A-1", "account_code": "ACME",
             "o": "", "l": "", "event_ref": ""}
    target = f"account/{row_key(schema.tables['account'], account, '_', key_fields=None)}"
    good = EdgeTransformer(_edge("account", ["account_id"], ["id"]), schema.tables["child"])
    bad = EdgeTransformer(_edge("account", ["account_code"], ["code"]), schema.tables["child"])
    assert good.transform_row(child)["_to"] == target
    assert bad.transform_row(child)["_to"] != target


def test_a_join_table_whose_foreign_key_is_not_its_parents_key_is_refused():
    schema = _schema()
    schema.tables["member"] = Table(name="member", primary_key=[], columns=[
        _col("account_code"), _col("event_ref")], foreign_keys=[
        ForeignKey(column="account_code", foreign_table="account", foreign_column="code"),
        ForeignKey(column="event_ref", foreign_table="line", foreign_column="order_no")])
    config = MappingConfig(collections={
        **_docs("account", "line"),
        "member": CollectionMapping(source_table="member", target_collection="member",
                                    collection_type="edge", is_join_table=True)})
    problems = unreachable_edges(schema, config)
    assert len(problems) == 2 and all("Join table 'member'" in p for p in problems)


def test_the_cdc_paths_refuse_it():
    """cdc-start and kafka-start both pass their mapping through this helper."""
    from r2g.main import _govern_cdc_mapping

    config = MappingConfig(collections=_docs("child", "account"),
                           edges=[_edge("account", ["account_code"], ["code"])])
    with pytest.raises(UnreachableEdgeError):
        _govern_cdc_mapping(_schema(), config, govern=False, allow_sensitive=False,
                            threshold="confidential")


def test_generate_csv_import_refuses_it(tmp_path, _cli_logging):
    from r2g.main import app

    (tmp_path / "schema.json").write_text(_schema().model_dump_json(), encoding="utf-8")
    config = MappingConfig(collections=_docs("child", "account"),
                           edges=[_edge("account", ["account_code"], ["code"])])
    ConfigManager.save_config(config, str(tmp_path / "mapping.yaml"))
    out = tmp_path / "import.sh"
    result = CliRunner().invoke(app, [
        "generate-csv-import", "-c", str(tmp_path / "mapping.yaml"),
        "-s", str(tmp_path / "schema.json"), "--data-dir", str(tmp_path), "-o", str(out)])
    assert result.exit_code == 1, result.output
    assert "child_account" in " ".join(result.output.split())
    assert not out.exists()


# Constructors that write edges, or hand a mapping to something that does.
_BUILDERS = ("EdgeTransformer(", "StreamingPipeline(", "CsvImportGenerator(", "CDCHandler(",
             "SelectiveReloader(")
_CHECKS = ("refuse_unreachable_edges(", "validate_config(", "_govern_cdc_mapping(")


def test_every_function_that_writes_edges_checks_them_first():
    """A tripwire: a new load path that builds edges without the check fails here. The
    Studio's routes check through ``validate_config``; the CDC commands through
    ``_govern_cdc_mapping``."""
    builders = []
    for path in (SRC / "main.py", SRC / "mcp_server.py", SRC / "ui" / "server.py"):
        source = path.read_text(encoding="utf-8")
        for node in ast.walk(ast.parse(source)):
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                body = ast.get_source_segment(source, node) or ""
                if node.name != "create_app" and any(b in body for b in _BUILDERS):
                    builders.append((path.name, node.name, any(c in body for c in _CHECKS)))
    assert len(builders) >= 10, builders  # an empty scan must not pass
    assert [b for b in builders if not b[2]] == []
    assert json.dumps(sorted(b[1] for b in builders))  # names, for the failure message
