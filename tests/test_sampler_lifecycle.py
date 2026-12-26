"""Every value-sampling path in the CLI and the Studio closes the samplers it opens.

The six sampling call sites (``source infer-fks``, ``source analyze-denorm`` and
``shared-keys infer`` in the CLI; their three Studio endpoints) and the two
ontology-suggest sampling paths each open a sampler for a source and must close it,
after a finished run and after a failed one. These use a CSV source, whose sampler
is the real :class:`r2g.fk_inference.CsvValueSampler`, so no database is needed;
only its ``close`` is wrapped to count the calls.
"""

from __future__ import annotations

import sys

import pytest
from typer.testing import CliRunner

from r2g.catalog import CatalogManager
from r2g.config import ConfigManager
from r2g.fk_inference import CsvValueSampler
from r2g.main import app
from r2g.types import Column, Schema, Table

runner = CliRunner()


@pytest.fixture(autouse=True)
def _reset_structlog(monkeypatch):
    import structlog

    def _stderr_setup(level: str = "INFO", json_output: bool = False) -> None:
        structlog.configure(
            wrapper_class=structlog.make_filtering_bound_logger(0),
            logger_factory=structlog.PrintLoggerFactory(file=sys.stderr),
            cache_logger_on_first_use=False,
        )

    monkeypatch.setattr("r2g.log.setup_logging", _stderr_setup)
    monkeypatch.setattr("r2g.main.setup_logging", _stderr_setup)
    _stderr_setup()
    yield
    structlog.reset_defaults()


@pytest.fixture
def closed(monkeypatch) -> list[CsvValueSampler]:
    """The CSV samplers closed during the test, in order."""
    calls: list[CsvValueSampler] = []
    real_close = CsvValueSampler.close

    def close(self: CsvValueSampler) -> None:
        calls.append(self)
        real_close(self)

    monkeypatch.setattr(CsvValueSampler, "close", close)
    return calls


def _csv_source(mgr: CatalogManager, root, name: str, key: str) -> None:
    """A CSV source with ``users`` and ``orders`` files, ``orders.<key>`` → ``users.id``."""
    folder = root / name
    folder.mkdir()
    (folder / "users.csv").write_text("id,name\n1,a\n2,b\n3,c\n")
    (folder / "orders.csv").write_text(f"id,{key},phone1,phone2\n10,1,x,y\n11,2,x,y\n")
    mgr.add_source(name, "csv", str(folder))
    mgr.create_snapshot(name, Schema(tables={
        "users": Table(name="users", columns=[
            Column(name="id", data_type="integer", is_primary_key=True),
            Column(name="name", data_type="text"),
        ], primary_key=["id"]),
        "orders": Table(name="orders", columns=[
            Column(name="id", data_type="integer", is_primary_key=True),
            Column(name=key, data_type="integer"),
            Column(name="phone1", data_type="text"),
            Column(name="phone2", data_type="text"),
        ], primary_key=["id"]),
    }))


@pytest.fixture
def catalog_dir(tmp_path, monkeypatch):
    path = tmp_path / "catalog"
    mgr = CatalogManager(str(path))
    _csv_source(mgr, tmp_path, "shop", "user_id")
    _csv_source(mgr, tmp_path, "crm", "user_id")
    monkeypatch.setattr("r2g.main._get_catalog", lambda: CatalogManager(str(path)))
    return path


@pytest.fixture
def client(catalog_dir):
    from starlette.testclient import TestClient

    from r2g.ui.server import create_app

    return TestClient(create_app(catalog_dir=str(catalog_dir)), raise_server_exceptions=False)


#: (CLI args, Studio path, Studio body, the engine function a failure is injected into,
#: samplers opened)
SITES = {
    "infer-fks": (["source", "infer-fks", "shop", "--sample"],
                  "/api/sources/shop/infer-fks", {"sample": True},
                  "r2g.fk_inference.infer_foreign_keys", 1),
    "analyze-denorm": (["source", "analyze-denorm", "shop", "--sample"],
                       "/api/sources/shop/analyze-denorm", {"sample": True},
                       "r2g.denorm.analyze_denormalization", 1),
    "shared-keys": (["shared-keys", "infer", "--sample"],
                    "/api/shared-keys/infer", {"sample": True},
                    "r2g.xsk.infer_shared_keys", 2),
}


def _boom(*args, **kwargs):
    raise RuntimeError("engine failed")


@pytest.mark.parametrize("site", SITES)
def test_cli_closes_every_sampler_after_a_finished_run(site, catalog_dir, closed):
    args, _, _, _, opened = SITES[site]
    result = runner.invoke(app, args)
    assert result.exit_code == 0, result.output
    assert len(closed) == opened
    assert all(isinstance(s, CsvValueSampler) for s in closed)


@pytest.mark.parametrize("site", SITES)
def test_cli_closes_every_sampler_when_the_engine_fails(site, catalog_dir, closed,
                                                        monkeypatch):
    args, _, _, engine, opened = SITES[site]
    monkeypatch.setattr(engine, _boom)
    result = runner.invoke(app, args)
    assert isinstance(result.exception, RuntimeError)
    assert len(closed) == opened


@pytest.mark.parametrize("site", SITES)
def test_studio_closes_every_sampler_after_a_finished_run(site, client, closed):
    _, path, body, _, opened = SITES[site]
    resp = client.post(path, json=body)
    assert resp.status_code == 200, resp.text
    data = resp.json()
    if "sample_used" in data:
        assert data["sample_used"] is True
    else:
        assert data["skipped"] == []
    assert len(closed) == opened


@pytest.mark.parametrize("site", SITES)
def test_studio_closes_every_sampler_when_the_engine_fails(site, client, closed,
                                                           monkeypatch):
    _, path, body, engine, opened = SITES[site]
    monkeypatch.setattr(engine, _boom)
    assert client.post(path, json=body).status_code == 500
    assert len(closed) == opened


# ── ontology suggest: the sampler used for --sample / --ground ─────────────


@pytest.fixture
def project(catalog_dir, tmp_path):
    mgr = CatalogManager(str(catalog_dir))
    snap = mgr.get_latest_snapshot("shop")
    assert snap is not None
    mapping_path = tmp_path / "mapping.yaml"
    ConfigManager.save_config(ConfigManager.generate_default_config(snap.schema_data),
                              str(mapping_path))
    mgr.create_project("proj", "shop", str(mapping_path), arango_database="graphdb")
    return "proj"


@pytest.fixture
def provider(monkeypatch):
    from r2g.llm.base import OntologyProposal

    class _Provider:
        provider_type = "fake"

        def propose_ontology(self, request):
            return OntologyProposal()

    monkeypatch.setattr("r2g.llm.create_llm_provider", lambda *a, **k: _Provider())


@pytest.mark.parametrize("flag", ["--sample", "--ground"])
def test_cli_ontology_suggest_closes_its_sampler(flag, project, provider, closed):
    result = runner.invoke(app, ["ontology", "suggest", project, flag, "--json"])
    assert result.exit_code == 0, result.output
    assert len(closed) == 1


@pytest.mark.parametrize("flag", ["sample", "ground"])
def test_studio_ontology_suggest_closes_its_sampler(flag, project, provider, client, closed):
    resp = client.post("/api/projects/proj/suggest-ontology", json={flag: True})
    assert resp.status_code == 200, resp.text
    assert len(closed) == 1
