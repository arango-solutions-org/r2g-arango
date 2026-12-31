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

pytestmark = pytest.mark.usefixtures("named_database")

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
            source_value_sampler(source, SimpleNamespace(pg_schema="public", schema_data=None), 10)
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
            self.send_response(401)
            self.end_headers()

        def log_message(self, *a):
            pass

    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, args=(0.01,), daemon=True).start()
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


class TestTheListAndItsMessages:
    @pytest.mark.parametrize("name", ["r2g_secret_key", "R2g_Api_Token"])
    def test_r2gs_own_secrets_are_refused_in_any_case(self, monkeypatch, name):
        allow(monkeypatch, name)
        assert not may_read(name)

    @pytest.mark.parametrize("token", ["$APP_SECRET", "${APP_SECRET}"])
    def test_a_token_names_a_variable_in_either_form(self, monkeypatch, token):
        with pytest.raises(EnvRefError, match=r"\$APP_SECRET may not be read"):
            resolve_token(token)
        allow(monkeypatch, "APP_SECRET")
        assert resolve_token(token) == SECRET

    def test_the_refusal_says_how_to_write_a_literal_dollar(self):
        with pytest.raises(EnvRefError, match="%24"):
            expand_env_vars("postgresql://u:pa$APP_SECRET@h/db")

    @pytest.mark.parametrize("entries, ignored", [
        ("PG_CONN,APP2_*,$OTHER", 0), ("*,hunter2-value,PG_CONN", 2),
    ])
    def test_entries_that_list_nothing_are_counted_not_quoted(self, monkeypatch, entries, ignored):
        allow(monkeypatch, entries)
        with pytest.raises(EnvRefError) as e:
            expand_env_vars("$APP_SECRET")
        assert (f"{ignored} of the entries" in str(e.value)) == bool(ignored)
        assert "hunter2" not in str(e.value)


class TestAFilledInValueIsMaskedInEveryForm:
    @pytest.mark.parametrize("value, form", [
        ("Tr0\nub4dor", "Tr0ub4dor"), ("Tr0%40ub/4", "Tr0@ub/4"), (r"h\un\ter2", "hunter2"),
        ("h\nun%74\ner2", "hunter2"),
        ("tröub4dor", "xn--trub4dor-n4a"), ("Tr0%0Aub4%41", "Tr0\nub4A"),
    ])
    def test_forms(self, monkeypatch, value, form):
        from r2g.security import redact, secrets_in

        if form.startswith("xn--"):
            form = value.encode("idna").decode()
        monkeypatch.setenv("APP_SECRET", value)
        allow(monkeypatch, "APP_SECRET")
        conn = expand_env_vars("mysql://u:p@$APP_SECRET:3306/db")
        for text in (value, form):
            assert text not in redact(f"cannot reach <{text}>", secrets_in(conn))

    @pytest.mark.parametrize("kind, module, cls, conn", [
        ("mysql", "mysql", "MySQLSession", "mysql://$APP_SECRET:p@127.0.0.1:1/db"),
        ("sqlserver", "mssql", "SQLServerSession", "mssql://$APP_SECRET:p@127.0.0.1:1/db"),
        ("snowflake", "snowflake", "SnowflakeSession", "snowflake://$APP_SECRET:p@acct/DB/S"),
    ])
    def test_it_is_not_displayed(self, monkeypatch, kind, module, cls, conn):
        # The connectors log redact_connection_string(self.connection_string) as they connect.
        from r2g.security import redact_connection_string

        allow(monkeypatch, "APP_SECRET")
        shown = redact_connection_string(create_source_connector(kind, conn).connection_string)
        assert SECRET not in shown and "$APP_SECRET" in shown


class TestCsvErrors:
    """Of a CSV source whose path is a secret, or a database string saved as one."""

    @pytest.fixture
    def folder(self, tmp_path, monkeypatch):
        root = tmp_path / SECRET
        root.mkdir()
        monkeypatch.setenv("LAKE", SECRET)
        allow(monkeypatch, "LAKE")
        return root, create_source_connector("csv", f"{tmp_path}/$LAKE")

    @staticmethod
    def message(call):
        with pytest.raises(Exception) as e:
            call()
        assert e.value.__cause__ is None and (
            e.value.__suppress_context__ or e.value.__context__ is None)
        return str(e.value)

    def test_an_empty_folder_and_a_missing_table(self, folder):
        root, c = folder
        for call in (c.get_schema, lambda: c.open_session().count_rows("t"),
                     lambda: list(c.open_session().stream_rows("t")),
                     lambda: c.open_session().dump_table_to_csv("t", root / "out.csv")):
            err = self.message(call)
            assert SECRET not in err and "$LAKE" in err

    def test_a_file_that_cannot_be_read(self, folder, monkeypatch):
        import structlog
        from structlog.testing import capture_logs

        from r2g.connectors import csv_source
        from r2g.input import dump_reader

        for module in (csv_source, dump_reader):
            monkeypatch.setattr(module, "logger", structlog.get_logger("test"))
        root, c = folder
        (root / "t.csv").mkdir()  # not a file: no table
        (root / "u.csv").write_bytes(b"a,b\n1,2\n3,\xff\xfe\n")
        (root / "u.csv").chmod(0)
        calls = [c.get_schema]
        for since in ({}, {"since_column": "a", "since_value": "1"}):
            s = c.open_session()
            calls += [lambda s=s, k=since: s.count_rows("u", **k),
                      lambda s=s, k=since: list(s.stream_rows("u", **k))]
        calls.append(lambda: c.open_session().dump_table_to_csv("u", root.parent / "out.csv"))
        with capture_logs() as logs:
            for call in calls:
                assert SECRET not in self.message(call), call
        assert {"csv_introspect_failed", "error_counting_rows", "error_reading_dump"} <= {
            entry["event"] for entry in logs}
        assert SECRET not in str(logs)

    @pytest.mark.parametrize("conn", [
        f"postgresql://u:{SECRET}@h/db", f"host=h password={SECRET}", f"u:{SECRET}@h",
    ])
    def test_a_database_string_saved_as_a_csv_source(self, monkeypatch, tmp_path, conn):
        for base in (None, str(tmp_path)):
            if base:
                monkeypatch.setenv("R2G_CSV_BASE_DIR", base)
            err = self.message(create_and_read(conn))
            assert SECRET not in err


def create_and_read(conn):
    return lambda: create_source_connector("csv", conn).get_schema()


class TestClickHouseQueryErrors:
    class Client:
        def __init__(self, fail_from=0):
            self.calls, self.fail_from = 0, fail_from

        def query(self, sql, parameters=None):
            self.calls += 1
            if self.calls > self.fail_from:
                raise ConnectionError(f"HTTPConnection(host='{SECRET}.invalid') u:{SECRET}")
            from types import SimpleNamespace

            return SimpleNamespace(
                result_rows=[("t",)] if "system.tables" in sql else [("t", "String", "")])

        def query_row_block_stream(self, *a, **k):
            raise ConnectionError(f"host='{SECRET}.invalid'")

    @pytest.mark.parametrize("fail_from", [0, 1])
    def test_they_are_masked_and_keep_their_type(self, monkeypatch, fail_from):
        from r2g.connectors.clickhouse import ClickHouseConnector, ClickHouseSession

        allow(monkeypatch, "APP_SECRET")
        conn = expand_env_vars("clickhouse://u:p@$APP_SECRET.invalid:8123/db")

        def session():
            return ClickHouseSession(conn, database="db", client=self.Client(fail_from))

        calls = [
            lambda: ClickHouseConnector(conn, client=self.Client(fail_from)).get_schema(),
            lambda: list(session().stream_rows("t")),
        ]
        if not fail_from:
            calls.append(lambda: session().count_rows("t"))
        for call in calls:
            with pytest.raises(ConnectionError) as e:
                call()
            assert SECRET not in str(e.value) and "***" in str(e.value)
            assert e.value.__suppress_context__


class TestDeltaRoots:
    @pytest.mark.parametrize("root, table", [
        ("s3://$APP_SECRET/lake/", "s3://$APP_SECRET/lake/orders"),
        ("/nonexistent/$APP_SECRET", "/nonexistent/$APP_SECRET/orders"),
        ("file:///nonexistent/$APP_SECRET/", "file:///nonexistent/$APP_SECRET/orders"),
    ])
    def test_shown_as_written_and_masked_in_errors(self, monkeypatch, root, table):
        from r2g.cdc.delta_listener import DeltaTarget, resolve_root, table_location
        from r2g.security import redact, secrets_in

        allow(monkeypatch, "APP_SECRET")
        target = DeltaTarget("orders", table_location(resolve_root(expand_env_vars(root)), "orders"))
        assert target.shown == table
        assert SECRET in target.stream_name and type(target.stream_name) is str
        assert SECRET not in redact(
            f"no log files at {target.stream_name}", secrets_in(target.location, source_type="delta"))

    def test_a_real_path_spelled_otherwise_is_masked(self, monkeypatch, tmp_path):
        from r2g.cdc.delta_listener import resolve_root
        from r2g.security import redact, secrets_in

        (tmp_path / "Tr0ub4dor").mkdir()
        (tmp_path / "link").symlink_to(tmp_path / "Tr0ub4dor")
        monkeypatch.setenv("APP_SECRET", str(tmp_path / "link"))
        allow(monkeypatch, "APP_SECRET")
        root = resolve_root(expand_env_vars("$APP_SECRET"))
        assert root.endswith("Tr0ub4dor")
        assert "Tr0ub4dor" not in redact(f"at {root}", secrets_in(root, source_type="delta"))


@pytest.fixture
def pg_server():
    """A PostgreSQL server that asks for the password, keeps it and refuses it."""
    import socketserver
    import struct

    got: list[str] = []

    class Handler(socketserver.StreamRequestHandler):
        def handle(self):
            def startup():
                size = struct.unpack("!i", self.rfile.read(4))[0]
                return self.rfile.read(size - 4)

            while struct.unpack("!i", startup()[:4])[0] in (80877103, 80877104):  # SSL, GSS
                self.wfile.write(b"N")
            self.wfile.write(b"R" + struct.pack("!ii", 8, 3))  # send it in clear text
            if self.rfile.read(1) != b"p":
                return
            size = struct.unpack("!i", self.rfile.read(4))[0]
            got.append(self.rfile.read(size - 4).rstrip(b"\0").decode())
            body = b"SFATAL\0C28P01\0Mpassword authentication failed\0\0"
            self.wfile.write(b"E" + struct.pack("!i", len(body) + 4) + body)

    server = socketserver.ThreadingTCPServer(("127.0.0.1", 0), Handler)
    server.daemon_threads = True
    threading.Thread(target=server.serve_forever, args=(0.01,), daemon=True).start()
    yield server.server_address[1], got
    server.shutdown()
    server.server_close()


def _pg_routes():
    from r2g.cdc.pg_listener import PGReplicationListener, tables_without_full_replica_identity
    from r2g.connectors.postgres import PostgresConnector, PostgresSession, preview_table_rows
    from r2g.fk_inference import PostgresValueSampler

    return {
        "schema": lambda c: PostgresConnector(c).get_schema(),
        "session": lambda c: PostgresSession(c).connection,
        "preview": lambda c: preview_table_rows(c, "public", "t", 1),
        "listener": lambda c: PGReplicationListener(c, None)._connect(),
        "replica identity": lambda c: tables_without_full_replica_identity(c, []),
        "sampler": lambda c: PostgresValueSampler(c)._conn_lazy(),
    }


class TestPgPassword:
    """libpq sends PGPASSWORD to the host a connection string names."""

    @pytest.fixture(autouse=True)
    def _pg(self, monkeypatch, tmp_path):
        for name in ("PGSERVICE", "PGPASSFILE", "PGHOST"):
            monkeypatch.delenv(name, raising=False)
        monkeypatch.setenv("PGPASSFILE", str(tmp_path / "pgpass"))
        monkeypatch.setenv("PGPASSWORD", SECRET)

    @pytest.mark.parametrize("route", list(_pg_routes()))
    @pytest.mark.parametrize("form", ["postgresql://u@127.0.0.1:{}/db", "postgresql://u:@127.0.0.1:{}/db",
                                      "host=127.0.0.1 port={} user=u dbname=db"])
    def test_it_is_sent_only_when_listed(self, pg_server, monkeypatch, route, form):
        port, got = pg_server
        connect = _pg_routes()[route]
        with pytest.raises(Exception, match="PGPASSWORD is set but was not used: R2G_ENV_REFS"):
            connect(form.format(port))
        assert SECRET not in got
        allow(monkeypatch, "PGPASSWORD")
        with pytest.raises(Exception, match="authentication failed") as e:
            connect(form.format(port))
        assert got[-1] == SECRET and "R2G_ENV_REFS" not in str(e.value)

    def test_dump_tables(self, pg_server, monkeypatch, tmp_path):
        from typer.testing import CliRunner

        import r2g.connectors.base
        import r2g.main
        from r2g.types import Schema, Table

        port, got = pg_server
        schema = Schema(tables={"t": Table(name="t", columns=[])})
        monkeypatch.setattr(  # the first connection: this is about the second
            r2g.connectors.base, "create_source_connector",
            lambda *a, **k: type("C", (), {"get_schema": lambda self: schema})())
        monkeypatch.setenv("APP_SECRET", f"postgresql://u@127.0.0.1:{port}/db")
        allow(monkeypatch, "APP_SECRET")
        r = CliRunner().invoke(r2g.main.app, ["dump-tables", "--conn", "$APP_SECRET",
                                              "--output-dir", str(tmp_path / "out")])
        assert "PGPASSWORD is set but was not used" in " ".join(r.output.split()), r.output
        assert SECRET not in got

    def test_the_strings_own_password_and_the_password_file_still_work(self, pg_server, tmp_path):
        port, got = pg_server
        connect = _pg_routes()["session"]
        with pytest.raises(Exception, match="authentication failed") as e:
            connect(f"postgresql://u:own@127.0.0.1:{port}/db")
        assert got == ["own"] and "PGPASSWORD" not in str(e.value)
        passfile = tmp_path / "pgpass"
        passfile.write_text(f"127.0.0.1:{port}:db:u:filed\n")
        passfile.chmod(0o600)
        with pytest.raises(Exception, match="authentication failed"):
            connect(f"postgresql://u@127.0.0.1:{port}/db")
        assert got == ["own", "filed"]

    @pytest.fixture
    def service(self, monkeypatch, tmp_path, pg_server):
        """A service on the stub server, with a password; PGPASSWORD is not set."""
        port, got = pg_server
        path = tmp_path / "pg_service.conf"
        path.write_text(f"[prod]\nhost=127.0.0.1\nport={port}\nuser=u\ndbname=db\npassword=svcpw\n")
        monkeypatch.setenv("PGSERVICEFILE", str(path))
        monkeypatch.delenv("PGPASSWORD")
        return port, got

    @pytest.mark.parametrize("route", list(_pg_routes()))
    @pytest.mark.parametrize("conn", [
        "service=prod host=127.0.0.1", "service=prod hostaddr=127.0.0.1", "service=prod port={}",
        "postgresql://u@127.0.0.1:{}/db?service=prod",
    ])
    def test_a_service_and_a_server_are_refused(self, service, route, conn):
        port, got = service
        with pytest.raises(Exception, match="names both a service and a server"):
            _pg_routes()[route](conn.format(port))
        assert got == []

    def test_a_service_alone_or_with_a_password_works(self, service):
        port, got = service
        for conn in ("service=prod", f"service=prod port={port} password=own"):
            with pytest.raises(Exception, match="authentication failed"):
                _pg_routes()["session"](conn)
        assert got == ["svcpw", "own"]

    def test_pgservice_gives_its_password_to_its_own_server_only(self, service, monkeypatch):
        port, got = service
        monkeypatch.setenv("PGSERVICE", "prod")
        connect = _pg_routes()["session"]
        with pytest.raises(Exception, match="no password supplied"):
            connect(f"postgresql://u@127.0.0.1:{port}/db")
        assert "svcpw" not in got
        monkeypatch.setenv("PGPASSWORD", SECRET)
        allow(monkeypatch, "PGPASSWORD")
        for conn in (f"postgresql://u@127.0.0.1:{port}/db", "dbname=db"):
            with pytest.raises(Exception, match="authentication failed"):
                connect(conn)
        assert got[-2:] == [SECRET, "svcpw"]

    @pytest.fixture
    def passfile(self, monkeypatch, tmp_path, pg_server):
        """The operator's password file: one entry for another host, one for the stub's."""
        port, got = pg_server
        monkeypatch.delenv("PGPASSWORD")
        path = tmp_path / "pgpass"
        path.write_text(f"prod.internal:{port}:*:u:prodpw\nlocalhost:{port}:*:u:localpw\n")
        path.chmod(0o600)
        return port, got, path

    @pytest.mark.parametrize("route", list(_pg_routes()))
    @pytest.mark.parametrize("conn", [
        "postgresql://u@prod.internal:{0}/d?hostaddr=127.0.0.1",
        "postgresql://u:@prod.internal:{0}/d?hostaddr=127.0.0.1",
        "host=prod.internal hostaddr=127.0.0.1 port={0} user=u password=''",
        "host=prod.internal,prod.internal hostaddr=127.0.0.1,127.0.0.1 port={0} user=u",
        "host=localhost port={0} user=u passfile={1}",
        "host=localhost port={0} user=u password='' passfile={1}",
    ])
    def test_a_password_file_entry_goes_to_its_own_host_only(self, passfile, route, conn):
        port, got, path = passfile
        with pytest.raises(Exception, match="has no password and sets (hostaddr|passfile)"):
            _pg_routes()[route](conn.format(port, path))
        assert got == []

    @pytest.mark.parametrize("env", ["PGHOST", "PGSERVICE"])
    def test_hostaddr_alone_is_refused_too(self, passfile, monkeypatch, tmp_path, env):
        port, got, _ = passfile
        (tmp_path / "svc").write_text("[prod]\nhost=prod.internal\n")
        monkeypatch.setenv("PGSERVICEFILE", str(tmp_path / "svc"))
        monkeypatch.setenv(env, "prod.internal" if env == "PGHOST" else "prod")
        with pytest.raises(Exception, match="sets hostaddr"):
            _pg_routes()["session"](f"hostaddr=127.0.0.1 port={port} user=u dbname=d")
        assert got == []

    @pytest.mark.parametrize("by", ["hostaddr=127.0.0.1", "hostaddr=127.0.0.1 passfile={1}"])
    def test_a_login_without_a_password_works_as_the_refusal_says(self, passfile, by):
        """The advice in the refusal: with ``password=unused`` the server that asks for no
        password lets the connection in, and one that asks gets that text only."""
        port, got, path = passfile
        conn = f"host=prod.internal {by.format(port, path)} port={port} user=u dbname=d"
        with pytest.raises(Exception, match="any text will do: password=unused"):
            _pg_routes()["session"](conn)
        with pytest.raises(Exception, match="authentication failed"):
            _pg_routes()["session"](f"{conn} password=unused")
        assert got == ["unused"]

    def test_the_password_file_and_hostaddr_still_work_apart(self, passfile):
        port, got, _ = passfile
        for conn in (f"host=localhost port={port} user=u",
                     f"host=prod.internal hostaddr=127.0.0.1 port={port} user=u password=own"):
            with pytest.raises(Exception, match="authentication failed"):
                _pg_routes()["session"](conn)
        assert got == ["localpw", "own"]

    def test_a_string_libpq_cannot_read_is_refused_masked(self):
        from r2g.connectors.postgres import PostgresSession

        with pytest.raises(RuntimeError) as e:
            PostgresSession("host=h passwrd=Tr0ub4dor").connection
        assert "Tr0ub4dor" not in str(e.value)

    def test_no_other_code_connects(self):
        found = [str(p.relative_to(SRC)) for p in SRC.rglob("*.py")
                 if re.search(r"psycopg\.connect\(|psycopg import .*\bconnect\b", re.sub(
                     r"``[^`]*``", "", p.read_text()))]
        assert found == ["connectors/postgres.py"]


class TestSnapshotRefusals:
    """Work that carried on without the source now says which variable to list."""

    @pytest.fixture
    def project(self, catalog, monkeypatch):
        import r2g.main
        from r2g.types import Column, Schema, Table

        schema = Schema(tables={
            "t": Table(name="t", columns=[Column(name="id", data_type="integer")], primary_key=["id"]),
        })
        for name in ("s", "s2"):
            catalog.add_source(name=name, source_type="postgresql", connection_string="$APP_SECRET")
            catalog.create_snapshot(name, schema)
        monkeypatch.setattr(r2g.main, "_get_catalog", lambda: catalog)
        return catalog

    @pytest.mark.parametrize("url, body", [
        ("/api/sources/s/infer-fks", {"sample": True}),
        ("/api/sources/s/analyze-denorm", {"sample": True}),
        ("/api/shared-keys/infer", {"sample": True}),
    ])
    def test_studio_sampling(self, client, project, url, body):
        r = client.post(url, json=body)
        assert r.status_code == 400 and "R2G_ENV_REFS" in r.json()["detail"], r.text

    @pytest.fixture
    def loaded(self, project, tmp_path):
        """A project on source ``s``, with its mapping file."""
        from r2g.config import ConfigManager
        from r2g.types import MappingConfig

        path = tmp_path / "m.yaml"
        ConfigManager.save_config(MappingConfig.model_validate(
            {"collections": {"t": {"source_table": "t", "target_collection": "t"}}}), path)
        project.add_target("a", "http://127.0.0.1:9", "graphdb", "root", "pw")
        project.create_project("p", "s", str(path), target_name="a")
        return path

    def test_studio_migration(self, client, project, loaded):
        project.set_loaded_mapping("p", {
            "collections": {"t": {"source_table": "t", "target_collection": "old"}}})
        r = client.post("/api/projects/p/migrate", json={"dry_run": True})
        assert r.status_code == 400 and "R2G_ENV_REFS" in r.json()["detail"], r.text

    def test_a_load_error_does_not_repeat_a_filled_in_value(
        self, client, catalog, project, loaded, monkeypatch
    ):
        from r2g.ui import server

        def fail(*args, **kwargs):
            raise RuntimeError(f"cannot reach {SECRET}")

        allow(monkeypatch, "APP_SECRET")
        monkeypatch.setattr(server.StreamingPipeline, "run", fail)
        load_id = client.post("/api/projects/p/load", json={}).json()["load_id"]
        if load_id in server._running_loads:
            server._running_loads[load_id]["thread"].join(30)
        record = CatalogManager(catalog.dir).get_history("p")[0]
        assert record.status == "failed" and record.error_message == "cannot reach ***"

    def test_cli_stream(self, project, loaded):
        from typer.testing import CliRunner

        import r2g.main

        r = CliRunner().invoke(r2g.main.app, [
            "stream", "--source", "s", "--config", str(loaded), "--database", "graphdb"])
        assert r.exit_code == 1 and "$APP_SECRET may not be read" in " ".join(r.output.split())
        assert "Traceback" not in r.output

    def test_a_refused_load_is_not_left_running(self, client, catalog, project, loaded, monkeypatch):
        r = client.post("/api/projects/p/load", json={})
        assert r.status_code == 400 and "$APP_SECRET may not be read" in r.json()["detail"]
        assert CatalogManager(catalog.dir).get_history("p") == []

    def test_studio_preview_fills_in_a_listed_variable(self, client, project, monkeypatch):
        import r2g.connectors.postgres as pg

        seen = []
        monkeypatch.setattr(pg, "preview_table_rows", lambda conn, *a: seen.append(conn) or [])
        r = client.get("/api/sources/s/preview/t")
        assert r.status_code == 400 and "R2G_ENV_REFS" in r.json()["detail"] and seen == []
        allow(monkeypatch, "APP_SECRET")
        assert client.get("/api/sources/s/preview/t").status_code == 200 and seen == [SECRET]

    def test_llm_sampling(self, project):
        from r2g.llm.sampling import build_sampler_for_source

        with pytest.raises(EnvRefError):
            build_sampler_for_source(project.get_source("s"))

    @pytest.mark.parametrize("args", [
        ["source", "infer-fks", "s", "--sample"], ["source", "analyze-denorm", "s", "--sample"],
        ["source", "snapshot", "s"], ["source", "suggest-keys", "s"],
        ["shared-keys", "infer", "--sample"], ["ingest-schema", "--conn", "$APP_SECRET"],
        ["dump-tables", "--conn", "$APP_SECRET"],
    ])
    def test_cli_prints_the_refusal_alone(self, project, tmp_path, monkeypatch, args, capsys):
        from typer.testing import CliRunner

        import r2g.main

        monkeypatch.chdir(tmp_path)
        r = CliRunner().invoke(r2g.main.app, args)
        assert r.exit_code == 1, r.output
        assert "$APP_SECRET may not be read" in " ".join(r.output.split()), r.output
        assert "Traceback" not in r.output and "_failed" not in r.output


class TestArangoPassword:
    """The Studio's own ARANGO_PASSWORD, for a project with no registered target."""

    @pytest.fixture(autouse=True)
    def _own(self, monkeypatch):
        monkeypatch.delenv("ARANGO_ENDPOINT", raising=False)
        monkeypatch.setenv("ARANGO_PASSWORD", SECRET)

    @pytest.mark.parametrize("own, endpoint, ok", [
        (None, "http://localhost:8529", True), (None, "HTTP://127.0.0.1:8529/", True),
        (None, "http://evil:8529", False), (None, "http://127.0.0.1:9000", False), (None, "", False),
        ("https://db:8529", "https://db:8529", True), ("https://u:p@db:8529/", "https://x:y@db:8529", True),
        ("https://db:8529", "http://db:8529", False), ("https://db:8529", "http://127.0.0.1:8529", False),
        ("https://db:8529", "https://db:8529,https://evil:1", False),
        ("https://a:1,https://b:1", "https://b:1", True), ("https://a:1, https://b:1", "https://b:1,https://a:1", True),
        ("https://db:8529", "https://db:8529@evil:1", False), ("https://db:8529", "https://db:8529.evil", False),
        ("http://localhost:1", "http://localhost.evil:1", False),
    ])
    def test_it_goes_to_the_servers_own_endpoint_only(self, monkeypatch, own, endpoint, ok):
        from r2g.env_refs import arango_password_for

        if own:
            monkeypatch.setenv("ARANGO_ENDPOINT", own)
        if ok:
            assert arango_password_for(endpoint) == SECRET
        else:
            with pytest.raises(EnvRefError, match="ARANGO_PASSWORD is not sent") as e:
                arango_password_for(endpoint)
            assert SECRET not in str(e.value)
            monkeypatch.delenv("ARANGO_PASSWORD")
            assert arango_password_for(endpoint) == ""

    def test_a_load_and_a_migration_send_it_nowhere_else(
        self, client, catalog, collector, tmp_path, monkeypatch
    ):
        from r2g.config import ConfigManager
        from r2g.types import Column, MappingConfig, Schema, Table
        from r2g.ui import server

        endpoint, seen = collector
        (tmp_path / "t.csv").write_text("id\n1\n")
        catalog.add_source("s", "csv", str(tmp_path))
        catalog.create_snapshot("s", Schema(tables={"t": Table(
            name="t", columns=[Column(name="id", data_type="integer")], primary_key=["id"])}))
        path = tmp_path / "m.yaml"
        ConfigManager.save_config(MappingConfig.model_validate(
            {"collections": {"t": {"source_table": "t", "target_collection": "t"}}}), path)
        catalog.create_project("p", "s", str(path), arango_endpoint=endpoint, arango_database="g")
        catalog.set_loaded_mapping("p", {
            "collections": {"t": {"source_table": "t", "target_collection": "old"}}})
        for url in ("load", "migrate"):
            r = client.post(f"/api/projects/p/{url}", json={})
            assert r.status_code == 400 and "ARANGO_PASSWORD is not sent" in r.json()["detail"], r.text
        assert seen == [] and catalog.get_history("p") == []
        r = client.post("/api/projects/p/migrate", json={"dry_run": True})  # connects to nothing
        assert r.status_code == 200 and seen == [], r.text
        # Its import script needs no password, so it is still written.
        r = client.post("/api/projects/p/arangoimport-preview", json={"mode": "csv"})
        assert r.status_code == 200, r.text

        monkeypatch.setenv("ARANGO_ENDPOINT", endpoint)
        dead_letters = catalog.dir.expanduser() / "dlq"
        dead_letters.write_text("not a folder")
        with pytest.raises(OSError):  # a load that never starts is not left "running"
            client.post("/api/projects/p/load", json={})
        (load,) = catalog.get_history("p")
        assert load.status == "failed" and "dlq" in load.error_message
        dead_letters.unlink()
        load_id = client.post("/api/projects/p/load", json={}).json()["load_id"]
        if load_id in server._running_loads:
            server._running_loads[load_id]["thread"].join(30)
        assert seen and all("Authorization" in h for h in seen)
