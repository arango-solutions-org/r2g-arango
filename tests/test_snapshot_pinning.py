"""Projects read the snapshot they are pinned to (P6.12), on every path, and a catalog
written before pinning is migrated once so its projects keep reading what they read."""

from __future__ import annotations

import json
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import patch

import pytest
from typer.testing import CliRunner

from r2g.catalog import SNAPSHOT_PINS, CatalogManager
from r2g.main import app
from r2g.types import Column, Schema, Table

runner = CliRunner()


@pytest.fixture(autouse=True)
def _reset_structlog():
    """CliRunner closes the stream structlog caches; restore it (as tests/test_cli.py)."""
    yield
    import structlog

    structlog.reset_defaults()
    structlog.configure(
        wrapper_class=structlog.make_filtering_bound_logger(0),
        logger_factory=structlog.PrintLoggerFactory(file=sys.stderr),
    )


def _schema(*names: str) -> Schema:
    return Schema(tables={n: Table(name=n, columns=[Column(name="id", data_type="integer")],
                                   primary_key=["id"]) for n in names})


def _old_catalog(tmp_path: Path) -> tuple[Path, str, str]:
    """A catalog as r2g wrote it before pinning: a project created on snapshot A, and a
    newer snapshot B of its source taken since, which the Studio then read."""
    mgr = CatalogManager(tmp_path)
    mgr.add_source("crm", "csv", str(tmp_path))
    a = mgr.create_snapshot("crm", _schema("customers"))
    (tmp_path / "m.yaml").write_text("collections: {}\nedges: []\n")
    mgr.create_project("p", "crm", str(tmp_path / "m.yaml"), arango_database="graphdb")
    b = mgr.create_snapshot("crm", _schema("customers", "orders"))
    path = tmp_path / "catalog.json"
    raw = json.loads(path.read_text())
    raw.pop("snapshot_pins", None)  # written before the field existed
    raw["snapshots"][b.id]["captured_at"] = (
        datetime.now(timezone.utc) + timedelta(seconds=1)).isoformat()
    path.write_text(json.dumps(raw))
    return path, a.id, b.id


def test_an_old_catalog_pins_each_project_to_its_newest_snapshot_once(tmp_path):
    path, a, b = _old_catalog(tmp_path)
    mgr = CatalogManager(tmp_path)
    assert mgr.get_project("p").schema_snapshot_id == b  # what it read before the upgrade
    assert json.loads(path.read_text())["snapshot_pins"] == SNAPSHOT_PINS  # saved, once
    # From then on a newer snapshot is taken up only by a rebase.
    c = mgr.create_snapshot("crm", _schema("customers", "orders", "invoices"))
    assert c.id not in (a, b)
    assert CatalogManager(tmp_path).get_project("p").schema_snapshot_id == b


def test_a_new_catalog_needs_no_migration(tmp_path):
    mgr = CatalogManager(tmp_path)
    mgr.add_source("crm", "csv", str(tmp_path))
    a = mgr.create_snapshot("crm", _schema("customers"))
    (tmp_path / "m.yaml").write_text("collections: {}\nedges: []\n")
    mgr.create_project("p", "crm", str(tmp_path / "m.yaml"), arango_database="graphdb")
    mgr.create_snapshot("crm", _schema("customers", "orders"))
    assert json.loads((tmp_path / "catalog.json").read_text())["snapshot_pins"] == SNAPSHOT_PINS
    assert CatalogManager(tmp_path).get_project("p").schema_snapshot_id == a.id


def test_the_studio_reads_the_pinned_snapshot_after_the_upgrade(tmp_path, monkeypatch):
    monkeypatch.delenv("CONTROL_PLANE_URL", raising=False)
    from fastapi.testclient import TestClient

    from r2g.ui.server import create_app

    _, _, b = _old_catalog(tmp_path)
    r = TestClient(create_app(catalog_dir=str(tmp_path))).get("/api/projects/p/graph-data")
    assert r.status_code == 200, r.text
    assert r.json()["snapshot"]["id"] == b


def test_project_snapshot_is_the_pinned_one(tmp_path):
    _, a, b = _old_catalog(tmp_path)
    mgr = CatalogManager(tmp_path)
    mgr.update_project("p", schema_snapshot_id=a)
    assert mgr.get_project_snapshot(mgr.get_project("p")).id == a
    mgr.update_project("p", schema_snapshot_id="")
    assert mgr.get_project_snapshot(mgr.get_project("p")) is None


@pytest.mark.parametrize("argv", [
    ["entitlements", "report", "p"],
    ["entitlements", "emit", "p"],
    ["ontology", "suggest", "p"],
])
def test_cli_project_commands_read_the_pinned_snapshot(tmp_path, monkeypatch, argv):
    _old_catalog(tmp_path)
    mgr = CatalogManager(tmp_path)
    mgr.update_project("p", schema_snapshot_id="")  # unpinned: the newest would still exist
    monkeypatch.setattr("r2g.main._get_catalog", lambda: CatalogManager(tmp_path))
    result = runner.invoke(app, argv)
    assert result.exit_code == 1, result.output
    assert "not pinned" in " ".join(result.output.split())


def test_mcp_start_load_reads_the_pinned_snapshot(tmp_path):
    from r2g.mcp_server import start_load

    _old_catalog(tmp_path)
    mgr = CatalogManager(tmp_path)
    mgr.update_project("p", schema_snapshot_id="")
    with patch("r2g.mcp_server._get_catalog", return_value=mgr):
        result = start_load("p")
    assert "not pinned" in result["error"]
