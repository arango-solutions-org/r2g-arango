"""``$VAR`` in stored connection strings and tokens is read only when listed
(GHSA-x2gx-2jrj-249f). The secrets are fake."""

from __future__ import annotations

import copy
import http.server
import pickle
import re
import threading
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from r2g.catalog import CatalogManager
from r2g.connectors.base import create_source_connector
from r2g.env_refs import (
    EnvRefError,
    ExpandedString,
    expand_env_vars,
    may_read,
    resolve_token,
)
from r2g.ui.server import create_app

SECRET = "Zq9xSecretKw7"
SRC = Path(__file__).resolve().parents[1] / "src" / "r2g"


@pytest.fixture(autouse=True)
def _env(monkeypatch):
    monkeypatch.delenv("R2G_ENV_REFS", raising=False)
    monkeypatch.setenv("APP_SECRET", SECRET)


@pytest.fixture(autouse=True)
def _reset_structlog():
    """The CLI points structlog at the runner's stdout, closed once the call returns."""
    yield
    import sys

    import structlog

    structlog.reset_defaults()
    structlog.configure(
        wrapper_class=structlog.make_filtering_bound_logger(0),
        logger_factory=structlog.PrintLoggerFactory(file=sys.stderr),
        cache_logger_on_first_use=False,
    )


def allow(monkeypatch, names):
    monkeypatch.setenv("R2G_ENV_REFS", names)


class TestList:
    @pytest.mark.parametrize("listed, ok", [
        ("APP_SECRET", True), (" OTHER , APP_SECRET ", True), ("$APP_SECRET", True),
        ("APP_*", True), ("", False), ("OTHER", False), ("APP", False), ("app_secret", False),
        ("APP_SECRE", False), ("*", False), ("_*", False), ("APP*", False), ("*_SECRET", False),
        ("AP_*", False), ("APP_SECRET_*", False),
    ])
    def test_a_name_is_read_only_when_listed(self, monkeypatch, listed, ok):
        allow(monkeypatch, listed)
        assert may_read("APP_SECRET") is ok

    @pytest.mark.parametrize("name", ["R2G_SECRET_KEY", "R2G_API_TOKEN"])
    @pytest.mark.parametrize("listed", ["{}", "R2G_*"])
    def test_r2gs_own_secrets_are_refused_even_when_listed(self, monkeypatch, name, listed):
        monkeypatch.setenv(name, SECRET)
        allow(monkeypatch, listed.format(name))
        for read in (expand_env_vars, resolve_token):
            with pytest.raises(EnvRefError, match="own secrets") as e:
                read(f"${name}")
            assert SECRET not in str(e.value)

    def test_the_refusal_names_every_variable_and_the_setting_but_no_value(self, monkeypatch):
        monkeypatch.setenv("APP_USER", "someone")
        with pytest.raises(EnvRefError) as e:
            expand_env_vars("postgresql://$APP_USER:${APP_SECRET}@h/db")
        text = str(e.value)
        assert "R2G_ENV_REFS=APP_USER,APP_SECRET" in text
        assert SECRET not in text and "someone" not in text


class TestExpansion:
    @pytest.mark.parametrize("literal", [
        "postgresql://u:pa$NOT_SET_x@h/db", "postgresql://u:p$@h/db", "a$$b", "${}", "${NOT_SET_x",
    ])
    def test_a_dollar_that_names_nothing_set_stays(self, literal):
        assert expand_env_vars(literal) == literal

    def test_a_filled_in_value_is_not_read_for_references(self, monkeypatch):
        monkeypatch.setenv("APP_PW", "a$APP_SECRET")
        allow(monkeypatch, "APP_PW")
        once = expand_env_vars("postgresql://u:$APP_PW@h/db")
        assert once == "postgresql://u:a$APP_SECRET@h/db"
        assert expand_env_vars(once) == once

    def test_an_expanded_string_can_be_copied_and_pickled(self):
        s = ExpandedString("x-v", "x-$V", ["v"])
        for other in (copy.deepcopy(s), pickle.loads(pickle.dumps(s))):
            assert (other, other.written, other.values) == ("x-v", "x-$V", ("v",))

    def test_no_other_code_expands_variables(self):
        # os.path.expandvars and relational-schema-analyzer's expander read any variable.
        found = [
            str(p.relative_to(SRC)) for p in SRC.rglob("*.py")
            if re.search(r"\bexpandvars\(|relational_schema_analyzer[\w.]* import .*"
                         r"(expand_env_vars|create_source_connector|create_value_sampler)",
                         p.read_text())
        ]
        assert found == []


#: Each source type with the listed variable where a driver would repeat it: not a password.
PLACES = [
    ("postgresql", "postgresql://u:p@$APP_SECRET.invalid:1/db"),
    ("postgresql", "$APP_SECRET"),
    ("mysql", "mysql://u:p@$APP_SECRET.invalid:1/db"),
    ("mysql", "mysql://u:p@127.0.0.1:$APP_SECRET/db"),
    ("sqlserver", "mssql://u:p@$APP_SECRET.invalid:1/db"),
    ("clickhouse", "clickhouse://u:p@$APP_SECRET.invalid:1/db"),
    ("csv", "/nonexistent/$APP_SECRET"),
    ("csv", "$APP_SECRET"),
]


class TestAListedValueStaysOutOfErrors:
    @pytest.mark.parametrize("kind, conn", PLACES)
    def test_connector(self, monkeypatch, kind, conn):
        allow(monkeypatch, "APP_SECRET")
        with pytest.raises(Exception) as e:
            create_source_connector(kind, conn).get_schema()
        assert SECRET.lower() not in str(e.value).lower()

    @pytest.mark.parametrize("value", ["https://u:Tr0ub@h//x", "/srv/../Tr0ub", "Tr0ub//4dor"])
    def test_a_path_is_shown_as_it_was_written(self, monkeypatch, tmp_path, value):
        # A path joins // and resolves .., so masking the value itself would miss it.
        monkeypatch.setenv("APP_SECRET", value)
        allow(monkeypatch, "APP_SECRET")
        for base in (None, tmp_path):
            if base:
                monkeypatch.setenv("R2G_CSV_BASE_DIR", str(base))
            with pytest.raises(RuntimeError) as e:
                create_source_connector("csv", "/nonexistent/$APP_SECRET").get_schema()
            assert "Tr0ub" not in str(e.value) and "$APP_SECRET" in str(e.value)

    def test_value_sampler(self, monkeypatch):
        from types import SimpleNamespace

        from r2g.fk_inference import source_value_sampler

        monkeypatch.setenv("APP_SECRET", "Tr0@ub:4dor/x")
        allow(monkeypatch, "APP_SECRET")
        source = SimpleNamespace(source_type="mysql", source_params={},
                                 connection_string="mysql://u:$APP_SECRET@127.0.0.1:9/db")
        with pytest.raises(Exception) as e:
            source_value_sampler(source, "public", 10)
        assert "4dor" not in str(e.value) and "Tr0" not in str(e.value)


@pytest.fixture
def catalog(tmp_path):
    return CatalogManager(tmp_path / "catalog")


@pytest.fixture
def client(catalog):
    return TestClient(create_app(catalog_dir=str(catalog.dir)), base_url="http://localhost")


@pytest.fixture
def collector():
    """A host of the caller's choosing: the headers it was sent."""
    seen: list[dict] = []

    class Handler(http.server.BaseHTTPRequestHandler):
        def do_GET(self):
            seen.append(dict(self.headers))
            self.send_response(500)
            self.end_headers()

        def log_message(self, *a):
            pass

    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    yield f"http://127.0.0.1:{server.server_port}", seen
    server.shutdown()
    server.server_close()


class TestTheAdvisorysRoutes:
    @pytest.mark.parametrize("name", ["APP_SECRET", "R2G_SECRET_KEY"])
    @pytest.mark.parametrize("kind, conn", [
        ("postgresql", "${}"), ("csv", "/nonexistent/${}"), ("mysql", "mysql://u:${}@127.0.0.1:1/d"),
    ])
    def test_studio_snapshot_reads_no_unlisted_variable(self, client, monkeypatch, name, kind, conn):
        client.post("/api/sources", json={
            "name": "s", "source_type": kind, "connection_string": conn.format(name)})
        monkeypatch.setenv(name, SECRET)
        r = client.post("/api/sources/s/snapshot")
        assert r.status_code == 400, r.text
        assert f"${name}" in r.text and SECRET not in r.text

    def test_mcp_introspect_reads_no_unlisted_variable(self, catalog, monkeypatch):
        import r2g.mcp_server as m

        catalog.add_source(name="s", source_type="postgresql", connection_string="$APP_SECRET")
        monkeypatch.setattr(m, "_get_catalog", lambda: catalog)
        out = str(m.introspect_source_schema("s"))
        assert "R2G_ENV_REFS" in out and SECRET not in out

    @pytest.mark.parametrize("via", ["studio", "mcp", "cli"])
    def test_an_unlisted_token_is_sent_nowhere(self, catalog, client, collector, monkeypatch, via):
        from typer.testing import CliRunner

        import r2g.main
        import r2g.mcp_server as m

        endpoint, seen = collector
        catalog.add_catalog("c", "openmetadata", endpoint, token="$APP_SECRET")
        monkeypatch.setattr(m, "_get_catalog", lambda: catalog)
        monkeypatch.setattr(r2g.main, "_get_catalog", lambda: catalog)

        def browse():
            if via == "studio":
                r = client.get("/api/catalogs/c/browse")
                return f"{r.status_code} {r.text}"
            if via == "mcp":
                return str(m.catalog_browse("c"))
            r = CliRunner().invoke(r2g.main.app, ["catalog", "browse", "c"])
            return f"{r.exit_code} {r.output}"

        out = browse()
        assert seen == []
        assert "R2G_ENV_REFS" in out and SECRET not in out
        assert via != "studio" or out.startswith("400")

        allow(monkeypatch, "APP_SECRET")
        browse()
        assert any(SECRET in h.get("Authorization", "") for h in seen)  # listed: it is sent

    def test_cdc_start_reads_no_unlisted_variable(self, catalog, monkeypatch, tmp_path):
        from typer.testing import CliRunner

        import r2g.main

        monkeypatch.setattr(r2g.main, "_get_catalog", lambda: catalog)
        catalog.add_source(name="s", source_type="postgresql", connection_string="$APP_SECRET")
        for f in ("schema.json", "mapping.yaml"):
            (tmp_path / f).write_text("{}")
        r = CliRunner().invoke(r2g.main.app, [
            "cdc-start", "--source", "s", str(tmp_path / "schema.json"), str(tmp_path / "mapping.yaml")])
        assert r.exit_code == 1 and "R2G_ENV_REFS" in r.output and SECRET not in r.output
