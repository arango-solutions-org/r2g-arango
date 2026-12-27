"""Phase-9 classification gate on the VALUE-SAMPLING paths.

r2g answers "may this column be read?" one way at load time — excluded at or
above the threshold unless `--allow-sensitive`. The two value-sampling paths did
not answer it at all: `denorm` had a `no_sample_columns` hook populated only from
a hand-typed flag, and FK value-overlap sampling had no gate whatsoever. Both now
follow the loader's rule.

These paths emit statistics rather than values, so nothing leaves the process —
but reading a regulated column is a policy decision, and the previous docstring
claimed a protection that did not exist.
"""

from __future__ import annotations

import inspect

import pytest
from fastapi.testclient import TestClient
from typer.testing import CliRunner

from r2g import fk_inference
from r2g.catalog import CatalogManager
from r2g.classification import sensitive_columns
from r2g.fk_inference import GatedSampler, gated_sampler
from r2g.types import Classification, Column, Schema, Table


def _schema() -> Schema:
    return Schema(tables={
        "users": Table(name="users", columns=[
            Column(name="id", data_type="integer", is_primary_key=True),
            Column(name="email", data_type="text",
                   classification=Classification(tags=["PII.Sensitive"])),
            Column(name="city", data_type="text"),
        ], primary_key=["id"]),
        "orders": Table(name="orders", columns=[
            Column(name="id", data_type="integer", is_primary_key=True),
            Column(name="user_id", data_type="integer"),
        ], primary_key=["id"]),
    })


class _RecordingSampler:
    """Records every probe so a test can assert a column was never touched."""

    def __init__(self):
        self.probed: list[tuple] = []

    def __call__(self, lt, lc, ft, fc):
        self.probed.append(("overlap", lt, lc, ft, fc))
        return 0.9

    def distinct_ratio(self, table, column):
        self.probed.append(("distinct", table, column))
        return 0.5

    def group_single_valued(self, table, det, dep):
        self.probed.append(("fd", table, tuple(det), dep))
        return 1.0

    def delimiter_rate(self, table, column, delimiter):
        self.probed.append(("delim", table, column))
        return 0.0

    def sample_values(self, table, column, limit=5):
        self.probed.append(("values", table, column))
        return ["x"]

    def column_stats(self, table, columns, *, sample):
        self.probed.append(("stats", table, *columns))
        return {c: (9, 9, 9) for c in columns}

    def combo_stats(self, table, columns, *, sample):
        self.probed.append(("combo", table, *columns))
        return (9, 9, 9)

    def close(self):
        pass


class TestSensitiveColumns:
    def test_a_column_is_named_with_its_table(self):
        """A bare name would stand for the columns of that name in every other table."""
        assert sensitive_columns(_schema()) == {"users.email"}

    def test_unclassified_columns_are_not_listed(self):
        cols = sensitive_columns(_schema())
        assert "city" not in cols and "users.city" not in cols

    def test_threshold_is_honoured(self):
        """`email` is PII -> restricted; `notes` is Tier2 -> internal. Raising the
        threshold from internal to restricted should stop excluding `notes` while
        still excluding `email`."""
        sch = _schema()
        sch.tables["users"].columns.append(
            Column(name="notes", data_type="text",
                   classification=Classification(tags=["Tier.Tier2"])))
        at_internal = sensitive_columns(sch, threshold="internal")
        at_restricted = sensitive_columns(sch, threshold="restricted")
        assert at_internal == {"users.email", "users.notes"}
        assert at_restricted == {"users.email"}


class TestGatedSampler:
    def _gated(self):
        inner = _RecordingSampler()
        return inner, GatedSampler(inner, sensitive_columns(_schema()))

    def test_classified_column_is_never_probed(self):
        inner, g = self._gated()
        assert g.distinct_ratio("users", "email") is None
        assert g.sample_values("users", "email") == []
        assert g.delimiter_rate("users", "email", ",") is None
        assert inner.probed == [], f"sampler was called: {inner.probed}"

    def test_a_column_of_the_same_name_in_another_table_is_probed(self):
        inner, g = self._gated()
        assert g.sample_values("suppliers", "email") == ["x"]
        assert inner.probed == [("values", "suppliers", "email")]

    def test_unclassified_column_passes_through(self):
        inner, g = self._gated()
        assert g.distinct_ratio("users", "city") == 0.5
        assert inner.probed == [("distinct", "users", "city")]

    def test_overlap_blocked_if_EITHER_side_is_classified(self):
        """The statistic is computed from both columns, so one classified side
        is enough to make the probe disclosive."""
        inner, g = self._gated()
        assert g("orders", "user_id", "users", "email") is None
        assert g("users", "email", "orders", "user_id") is None
        assert inner.probed == []

    def test_overlap_allowed_when_neither_side_is_classified(self):
        inner, g = self._gated()
        assert g("orders", "user_id", "users", "id") == 0.9
        assert len(inner.probed) == 1

    def test_functional_dependency_blocked_via_determinant_or_dependent(self):
        inner, g = self._gated()
        assert g.group_single_valued("users", ["email"], "city") is None
        assert g.group_single_valued("users", ["city"], "email") is None
        assert inner.probed == []


class TestGateWiring:
    def test_allow_sensitive_returns_the_sampler_unwrapped(self):
        inner = _RecordingSampler()
        assert gated_sampler(inner, _schema(), allow_sensitive=True) is inner

    def test_no_classified_columns_means_no_wrapper_overhead(self):
        plain = Schema(tables={"t": Table(name="t", columns=[
            Column(name="id", data_type="integer", is_primary_key=True)], primary_key=["id"])})
        inner = _RecordingSampler()
        assert gated_sampler(inner, plain) is inner

    def test_gate_applied_by_default(self):
        inner = _RecordingSampler()
        assert isinstance(gated_sampler(inner, _schema()), GatedSampler)

    def test_none_sampler_stays_none(self):
        assert gated_sampler(None, _schema()) is None

    def test_unknown_attributes_pass_through(self):
        """A wrapper that hid non-probe attributes would break `close()`."""
        inner = _RecordingSampler()
        inner.close = lambda: "closed"
        assert GatedSampler(inner, frozenset({"x"})).close() == "closed"


class TestKeyProbes:
    """`suggest-keys` counts rows and distinct values, which reads the column too."""

    def _gated(self):
        inner = _RecordingSampler()
        return inner, GatedSampler(inner, sensitive_columns(_schema()))

    def test_a_classified_column_is_answered_as_no_key_and_the_rest_are_read(self):
        inner, g = self._gated()
        stats = g.column_stats("users", ["email", "id"], sample=True)
        assert list(stats) == ["email", "id"]
        assert stats == {"email": (9, 0, 0), "id": (9, 9, 9)}
        assert inner.probed == [("stats", "users", "id")]

    def test_nothing_left_to_read_is_a_declined_probe(self):
        inner, g = self._gated()
        assert g.column_stats("users", ["email"], sample=False) is None
        assert g.combo_stats("users", ["id", "email"], sample=True) is None
        assert inner.probed == []


@pytest.mark.parametrize("name", [
    n for n, c in vars(fk_inference).items() if inspect.isclass(c) and n.endswith("ValueSampler")])
def test_every_probe_is_gated(name):
    """A probe a sampler gains, here or in relational-schema-analyzer, must be gated too."""
    public = {n for n, m in inspect.getmembers(getattr(fk_inference, name))
              if not n.startswith("_") and callable(m)}
    assert public - {"close"} <= set(vars(GatedSampler)), "GatedSampler passes these through ungated"


SENSITIVE = Classification(tags=["PII.Sensitive"], tier="Tier.Tier1")


@pytest.fixture
def two_sources(tmp_path, monkeypatch):
    """Two sources sharing the classified key `patient_id`, and every probe either makes."""
    monkeypatch.setenv("R2G_CATALOG_DIR", str(tmp_path / "catalog"))
    for name in ("R2G_API_TOKEN", "CONTROL_PLANE_URL"):
        monkeypatch.delenv(name, raising=False)
    catalog = CatalogManager(tmp_path / "catalog")
    schema = Schema(tables={
        "patients": Table(name="patients", primary_key=["id"], columns=[
            Column(name="id", data_type="integer", is_primary_key=True, is_nullable=False),
            Column(name="patient_id", data_type="text", classification=SENSITIVE),
            Column(name="city", data_type="text")]),
        "visits": Table(name="visits", primary_key=["id"], columns=[
            Column(name="id", data_type="integer", is_primary_key=True, is_nullable=False),
            Column(name="patients_id", data_type="integer", classification=SENSITIVE)]),
    })
    for name in ("clinic", "lab"):
        catalog.add_source(name, "postgresql", "postgresql://u:p@h/d")
        catalog.create_snapshot(name, schema)
    sampler = _RecordingSampler()
    monkeypatch.setattr(fk_inference, "create_value_sampler", lambda *a, **k: sampler)
    return sampler


def _names(sampler):
    return {part for probe in sampler.probed for part in probe if isinstance(part, str)} | {
        c for probe in sampler.probed for part in probe if isinstance(part, tuple) for c in part}


@pytest.mark.parametrize("path", [
    "/api/sources/clinic/infer-fks", "/api/sources/clinic/analyze-denorm", "/api/shared-keys/infer"])
def test_the_studio_samples_no_classified_column(two_sources, path):
    from r2g.ui.server import create_app

    client = TestClient(create_app(), base_url="http://localhost")
    response = client.post(path, json={"sample": True})
    assert response.status_code == 200, response.text
    assert not _names(two_sources) & {"patient_id", "patients_id"}, two_sources.probed


@pytest.mark.parametrize("command", [
    ["source", "infer-fks", "clinic"], ["source", "analyze-denorm", "clinic"], ["shared-keys", "infer"]])
def test_the_cli_samples_a_classified_column_only_when_told_to(two_sources, command):
    from r2g.main import app

    result = CliRunner().invoke(app, [*command, "--sample"])
    assert result.exit_code == 0, result.output
    assert "Phase 9" in result.output
    assert not _names(two_sources) & {"patient_id", "patients_id"}, two_sources.probed
    result = CliRunner().invoke(app, [*command, "--sample", "--allow-sensitive"])
    assert result.exit_code == 0, result.output
    assert _names(two_sources) & {"patient_id", "patients_id"}
