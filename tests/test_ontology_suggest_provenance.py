"""What ``ontology suggest --engine rsa`` records as provenance, from the CLI and the Studio.

Both surfaces report the same record for the same analysis, so each is pinned field by
field here against one expectation. The analyzer is replaced by a function with
:func:`r2g.rsa_ontology.propose_ontology_from_schema`'s signature; the CLI's
``--api-key`` reference resolution is pinned on the way, since that key is what the
analyzer is handed.
"""

from __future__ import annotations

import datetime as dt
import json
import sys
from typing import Any

import pytest
from typer.testing import CliRunner

from r2g.catalog import CatalogManager
from r2g.config import ConfigManager
from r2g.llm.base import OntologyProposal, ProposedCollection, ProposedEdge, ProposedRename
from r2g.main import app
from r2g.types import Column, Schema, Table

runner = CliRunner()

META = {
    "confidence": 0.82,
    "detectedPatterns": ["join_table"],
    "reviewRequired": True,
    "physicalSchemaFingerprint": "sha256:abc",
    "llm": {"provider": "anthropic", "applied": 2},
}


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
def catalog_dir(tmp_path, monkeypatch):
    path = tmp_path / "catalog"
    mgr = CatalogManager(str(path))
    mgr.add_source("shop", "postgresql", "postgresql://localhost/shop")
    schema = Schema(tables={
        "customer": Table(name="customer", columns=[
            Column(name="id", data_type="integer", is_primary_key=True),
            Column(name="email", data_type="text"),
        ], primary_key=["id"]),
        "orders": Table(name="orders", columns=[
            Column(name="id", data_type="integer", is_primary_key=True),
            Column(name="customer_id", data_type="integer"),
        ], primary_key=["id"]),
    })
    mgr.create_snapshot("shop", schema)
    mapping_path = tmp_path / "mapping.yaml"
    ConfigManager.save_config(ConfigManager.generate_default_config(schema), str(mapping_path))
    mgr.create_project("proj", "shop", str(mapping_path))
    monkeypatch.setattr("r2g.main._get_catalog", lambda: CatalogManager(str(path)))
    return path


@pytest.fixture
def analyzer(monkeypatch) -> dict[str, Any]:
    """Replace the analyzer; returns what it was called with."""
    seen: dict[str, Any] = {}
    proposal = OntologyProposal(
        collections=[ProposedCollection(source_table="customer", target_collection="Customer")],
        edges=[ProposedEdge(edge_collection="placed_by", from_collection="orders",
                            to_collection="customer", from_fields=["customer_id"],
                            to_fields=["id"])],
        renames=[ProposedRename(source_table="customer", column="email",
                                target_property="emailAddress"),
                 ProposedRename(source_table="orders", column="customer_id",
                                target_property="customerId")],
    )

    def propose(schema: Schema, *, provider: str | None = None, model: str | None = None,
                api_key: str | None = None) -> tuple[OntologyProposal, dict[str, Any]]:
        seen.update(provider=provider, model=model, api_key=api_key)
        return proposal, dict(META)

    monkeypatch.setattr("r2g.rsa_ontology.propose_ontology_from_schema", propose)
    return seen


def _expected(*, refined: bool, provider: str | None, model: str | None,
              domain: str) -> dict[str, Any]:
    return {
        "engine": "relational-schema-analyzer",
        "refined": refined,
        "provider": provider,
        "model": model,
        "domain_hint": domain,
        "table_count": 2,
        "analyzer_confidence": 0.82,
        "detected_patterns": ["join_table"],
        "review_required": True,
        "physical_schema_fingerprint": "sha256:abc",
        "llm_refinement": {"provider": "anthropic", "applied": 2},
        "proposed_collections": 1,
        "proposed_edges": 1,
        "proposed_renames": 2,
    }


def _without_time(provenance: dict[str, Any]) -> dict[str, Any]:
    stamped = dt.datetime.fromisoformat(provenance.pop("generated_at"))
    assert stamped.tzinfo is not None
    return provenance


CASES = [
    # (refine, provider, model, domain, expected provider, expected model)
    (False, "anthropic", "claude-x", "retail", None, None),
    (True, "anthropic", "claude-x", "retail", "anthropic", "claude-x"),
    (True, "openai", None, "", "openai", "(provider default)"),
]


@pytest.mark.parametrize("refine, provider, model, domain, exp_provider, exp_model", CASES)
def test_cli_rsa_provenance(catalog_dir, analyzer, refine, provider, model, domain,
                            exp_provider, exp_model):
    args = ["ontology", "suggest", "proj", "--engine", "rsa", "--json",
            "--provider", provider, "--domain", domain]
    args += ["--refine"] if refine else []
    args += ["--model", model] if model else []
    result = runner.invoke(app, args)
    assert result.exit_code == 0, result.output
    provenance = json.loads(result.output)["provenance"]
    assert _without_time(provenance) == _expected(
        refined=refine, provider=exp_provider, model=exp_model, domain=domain)


@pytest.mark.parametrize("refine, provider, model, domain, exp_provider, exp_model", CASES)
def test_studio_rsa_provenance(catalog_dir, analyzer, refine, provider, model, domain,
                               exp_provider, exp_model):
    from starlette.testclient import TestClient

    from r2g.ui.server import create_app

    client = TestClient(create_app(catalog_dir=str(catalog_dir)))
    resp = client.post("/api/projects/proj/suggest-ontology", json={
        "engine": "rsa", "refine": refine, "provider": provider, "model": model,
        "domain": domain})
    assert resp.status_code == 200, resp.text
    assert _without_time(resp.json()["provenance"]) == _expected(
        refined=refine, provider=exp_provider, model=exp_model, domain=domain)


@pytest.mark.parametrize("given, env, sent", [
    ("$R2G_TEST_LLM_KEY", "key-from-env", "key-from-env"),  # a reference is read
    ("$R2G_TEST_LLM_KEY", None, "$R2G_TEST_LLM_KEY"),       # unset: passed as written
    ("plain-key", "key-from-env", "plain-key"),             # a plain value is kept
    (None, "key-from-env", None),                           # none given: none sent
])
def test_cli_api_key_env_reference_reaches_the_analyzer(catalog_dir, analyzer, monkeypatch,
                                                        given, env, sent):
    if env is None:
        monkeypatch.delenv("R2G_TEST_LLM_KEY", raising=False)
    else:
        monkeypatch.setenv("R2G_TEST_LLM_KEY", env)
    args = ["ontology", "suggest", "proj", "--engine", "rsa", "--json"]
    args += ["--api-key", given] if given else []
    result = runner.invoke(app, args)
    assert result.exit_code == 0, result.output
    assert analyzer["api_key"] == sent


def test_rsa_provenance_without_analyzer_metadata_records_none():
    from r2g.rsa_ontology import rsa_provenance

    provenance = rsa_provenance(OntologyProposal(), None, table_count=0, refine=False,
                                provider="openai", model=None, domain="")
    assert provenance["analyzer_confidence"] is None
    assert provenance["llm_refinement"] is None
    assert provenance["provider"] is None and provenance["model"] is None
