"""Which column a classification is for. One that finds no column, or that a gate reads
too late, leaves a sensitive column that every gate takes for a public one (PRD P9.2)."""

from __future__ import annotations

import pytest

from r2g import classification
from r2g.catalog import CatalogManager
from r2g.classification import annotate_schema, sensitive_columns, tier_of
from r2g.fk_inference import source_value_sampler
from r2g.types import Classification, Column, Schema, Table

PII = Classification(tier="Tier.Tier1")
INTERNAL = Classification(tier="Tier.Tier3")


def _schema(tables=("PEOPLE",), columns=("ID", "SSN")):
    return Schema(tables={t: Table(name=t, primary_key=[columns[0]], columns=[
        Column(name=c, data_type="text") for c in columns]) for t in tables})


def _classified(schema):
    return {f"{t.name}.{c.name}" for t in schema.tables.values() for c in t.columns
            if c.classification is not None}


@pytest.mark.parametrize("given", [
    {"PEOPLE": {"SSN": PII}},
    {"people": {"ssn": PII}},
    {"PEOPLE": {"Ssn": PII}},
    {"People": {"SSN": PII}},
])
def test_a_name_is_matched_whatever_its_case(given):
    schema = _schema()
    assert annotate_schema(schema, given) == 1
    assert _classified(schema) == {"PEOPLE.SSN"}
    assert "PEOPLE.SSN" in sensitive_columns(schema)


def test_an_exact_name_is_only_that_column():
    schema = _schema(tables=("People", "PEOPLE"), columns=("id", "ssn", "SSN"))
    annotate_schema(schema, {"People": {"SSN": PII}})
    assert _classified(schema) == {"People.SSN"}


def test_the_highest_of_two_spellings_is_used():
    schema = _schema()
    annotate_schema(schema, {"people": {"ssn": INTERNAL, "Ssn": PII}})
    assert tier_of(schema.tables["PEOPLE"].columns[1].classification) == "confidential"


@pytest.mark.parametrize("given", [
    {"PEOPLE": {"ID": INTERNAL}, "people": {"ssn": PII}},
    {"PEOPLE": {"SSN": INTERNAL, "ssn": PII}},
    {"PEOPLE": {"SSN": Classification(), "ssn": PII}},
])
def test_an_exact_name_does_not_hide_a_higher_level_in_another_case(given):
    schema = _schema()
    annotate_schema(schema, given)
    assert sensitive_columns(schema) == {"PEOPLE.SSN"}


def test_a_classification_that_finds_no_column_is_logged(monkeypatch):
    said = []
    monkeypatch.setattr(classification, "logger",
                        type("L", (), {"warning": lambda self, e, **k: said.append((e, k))})())
    annotate_schema(_schema(), {"PEOPLE": {"SSN": PII, "gone": PII, "note": Classification()}})
    assert said == [("classifications_match_no_column", {"count": 1, "names": ["PEOPLE.gone"]})]


@pytest.fixture
def pinned(tmp_path):
    """A project pinned to a snapshot older than the source's present classifications."""
    catalog = CatalogManager(catalog_dir=tmp_path / "catalog")
    (tmp_path / "PEOPLE.csv").write_text("ID,SSN\n1,111-22-3333\n2,222-33-4444\n")
    catalog.add_source("s", "csv", str(tmp_path))
    old = catalog.create_snapshot("s", _schema())
    catalog.create_project("p", "s", str(tmp_path / "m.yaml"), arango_database="g",
                           schema_snapshot_id=old.id)
    catalog.create_snapshot("s", _schema())
    return catalog


def test_a_pinned_project_sees_a_column_classified_since(pinned):
    project = pinned.get_project("p")
    assert not sensitive_columns(pinned.get_project_snapshot(project).schema_data)
    pinned.update_source("s", classifications={"people": {"ssn": PII}})
    assert "PEOPLE.SSN" in sensitive_columns(pinned.get_project_snapshot(project).schema_data)
    # A read of it: the stored snapshot is as it was taken.
    assert not sensitive_columns(pinned.get_snapshot(project.schema_snapshot_id).schema_data)


def test_a_lower_classification_does_not_replace_the_snapshots(pinned):
    snap = pinned.get_snapshot(pinned.get_project("p").schema_snapshot_id)
    annotate_schema(snap.schema_data, {"PEOPLE": {"SSN": PII}})
    pinned.update_snapshot_schema(snap.id, snap.schema_data)
    pinned.update_source("s", classifications={"PEOPLE": {"SSN": INTERNAL}})
    found = pinned.get_project_snapshot(pinned.get_project("p")).schema_data
    assert "PEOPLE.SSN" in sensitive_columns(found)


def test_the_sampler_reads_the_sources_classifications_too(pinned):
    pinned.update_source("s", classifications={"people": {"ssn": PII}})
    snap = pinned.get_latest_snapshot("s")
    sampler = source_value_sampler(pinned.get_source("s"), snap, 100)
    assert sampler.sample_values("PEOPLE", "SSN") == []
    assert sampler.sample_values("PEOPLE", "ID") == ["1", "2"]
    assert not sensitive_columns(snap.schema_data)  # the caller's own snapshot is untouched


def test_the_studio_reads_them_for_a_pinned_project(pinned, tmp_path):
    from starlette.testclient import TestClient

    from r2g.config import ConfigManager
    from r2g.ui.server import create_app

    ConfigManager.save_config(ConfigManager.generate_default_config(_schema()), tmp_path / "m.yaml")
    pinned.update_source("s", classifications={"people": {"ssn": PII}})
    client = TestClient(create_app(catalog_dir=str(tmp_path / "catalog")), base_url="http://localhost")
    said = client.get("/api/projects/p/entitlements")
    assert said.status_code == 200, said.text
    assert [f["target_property"] for f in said.json()["above_threshold"]] == ["SSN"]


def test_every_studio_route_reads_a_projects_snapshot_one_way():
    """One route that read the pinned snapshot itself took a classified column for a public
    one. ``get_snapshot`` is left for a request that names a snapshot and no project."""
    import inspect

    from r2g.ui import server

    text = inspect.getsource(server)
    assert text.count("catalog.get_project_snapshot(") == 1
    assert text.count("catalog.get_snapshot(") == 2
