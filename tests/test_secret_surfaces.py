"""No surface repeats a credential: one test for each place r2g shows, logs or raises text
that a connection string, an endpoint, a token or a key can reach."""

from __future__ import annotations

import base64
import json
import logging
import re
import sys
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest
import structlog
from structlog.testing import capture_logs
from typer.testing import CliRunner

from r2g.catalog import CatalogManager
from r2g.security import (
    MAX_MASKED_TEXT,
    SECRET_ENV,
    header_secret,
    redact,
    redact_catalog_dump,
    redact_connection_string,
    redact_source_dump,
    refuse_masked,
    scrub_dsn_credentials,
    secrets_in,
    without_userinfo,
)

SECRET = "Zq4Secret9"
DOWN = "127.0.0.1:1"  # nothing listens here


@pytest.fixture(autouse=True)
def _logging(monkeypatch):
    """Each test's log lines go to the test's own streams; module loggers cache the first
    configuration they see, so the ones read here are replaced."""
    for module in ("r2g.catalog", "r2g.catalogs.openmetadata", "r2g.cdc.delta_listener",
                   "r2g.connectors.arango_writer", "r2g.connectors.mssql",
                   "r2g.connectors.snowflake", "r2g.fk_inference"):
        monkeypatch.setattr(f"{module}.logger", structlog.get_logger("test"))
    monkeypatch.setattr("r2g.main.log", structlog.get_logger("test"))
    yield
    structlog.reset_defaults()
    structlog.configure(
        wrapper_class=structlog.make_filtering_bound_logger(0),
        logger_factory=structlog.PrintLoggerFactory(file=sys.stderr),
    )


@pytest.fixture
def catalog(tmp_path, monkeypatch):
    from cryptography.fernet import Fernet

    monkeypatch.setenv(SECRET_ENV, Fernet.generate_key().decode("ascii"))
    monkeypatch.setenv("R2G_CATALOG_DIR", str(tmp_path))
    monkeypatch.setenv("COLUMNS", "300")
    return CatalogManager(str(tmp_path))


@pytest.fixture
def studio(catalog, tmp_path):
    pytest.importorskip("fastapi")
    from fastapi.testclient import TestClient

    from r2g.ui.server import create_app

    return TestClient(create_app(catalog_dir=str(tmp_path)), base_url="http://localhost")


@pytest.fixture
def mcp(catalog):
    pytest.importorskip("mcp")
    from r2g import mcp_server

    with patch("r2g.mcp_server._get_catalog", return_value=catalog):
        yield mcp_server


def run_cli(*args: str) -> str:
    from r2g.main import app

    result = CliRunner().invoke(app, list(args))
    return result.output + "".join(str(result.exception or ""))


@pytest.fixture
def web():
    """A server on this machine that records each request and answers with ``web.answer``."""
    seen: list[SimpleNamespace] = []

    class Handler(BaseHTTPRequestHandler):
        def _reply(self):
            self.rfile.read(int(self.headers.get("Content-Length") or 0))
            seen.append(SimpleNamespace(path=self.path, headers=dict(self.headers)))
            body = json.dumps(state.answer).encode()
            self.send_response(state.status)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        do_GET = do_POST = _reply

        def log_message(self, *args):
            pass

    server = HTTPServer(("127.0.0.1", 0), Handler)
    state = SimpleNamespace(seen=seen, answer={"data": []}, status=200,
                            host=f"127.0.0.1:{server.server_port}")
    thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01}, daemon=True)
    thread.start()
    yield state
    server.shutdown()
    server.server_close()


# ── The display and the masks ───────────────────────────────────────────────


@pytest.mark.parametrize("text", [
    f"password {SECRET}", "root:12345678", f"root:{SECRET}", f"scott/{SECRET}",
    "mysql://root:12345678", "mysql://root:99999/db",
    f"mysql://user%3A{SECRET}@h/db", f"mysql://user%253A{SECRET}@h/db",
    f"sqlserver://user%40{SECRET}@h/db", f"snowflake://u%2F{SECRET}@acct/db",
    f"https://u%3A{SECRET}@h:8529", f"mysql://h%3A{SECRET}/db", f"mysql://h/db%3A{SECRET}",
])
def test_a_password_in_the_wrong_part_is_not_shown(text):
    assert redact_connection_string(text) == "***"


@pytest.mark.parametrize("source_type", ["postgresql", "mysql", "sqlserver", "snowflake"])
def test_a_database_string_that_is_no_url_is_not_shown(source_type):
    out = redact_source_dump({"source_type": source_type, "connection_string": "root:12345"})
    assert out["connection_string"] == "***"


@pytest.mark.parametrize(("text", "source_type"), [
    ("/data/my files", None), ("~/csv", None), ("../x/y", None), ("a:9092,b:9092", None),
    ("My Data/2024", "csv"), ("/home/me@work/lake", "delta"), ("a:9092,b:9092", "kafka"),
    ("s3://bucket/year=2024/t", "delta"), ("$PG_CONN", "postgresql"),
])
def test_paths_and_brokers_are_shown(text, source_type):
    assert redact_connection_string(text, source_type=source_type) == text


def test_a_delta_location_hides_its_key_and_signature():
    assert redact_connection_string(f"s3://AKIA:{SECRET}@b/t", source_type="delta") == \
        "s3://AKIA:***@b/t"
    assert SECRET not in redact_connection_string(f"az://c/t?sig={SECRET}", source_type="delta")
    assert redact_connection_string(f"/cwd/root:{SECRET}@b", source_type="delta") == "***"


def test_a_catalogs_parameters_are_masked():
    out = redact_catalog_dump({"endpoint": "http://h", "token": "t", "params": {"x": SECRET}})
    assert out["params"] == {"x": "***"}


@pytest.mark.parametrize("echoed", [r"near '\nZq4Secret9'", r"near 'C:\tZq4Secret9'", r"'\bZQ4SECRET9'"])
def test_a_secret_after_an_escape_is_masked(echoed):
    assert SECRET.lower() not in redact(echoed, [SECRET]).lower()


def test_a_word_that_starts_with_an_escapes_letter_is_masked():
    assert "ew9pass" not in redact(r"DOMAIN\new9pass", ["new9pass"])


def test_a_cut_does_not_hide_the_end_of_a_credential():
    text = "x" * (MAX_MASKED_TEXT - 30) + f" https://root:{SECRET}{'y' * 100}@h"
    assert SECRET not in redact(text, [])


@pytest.mark.parametrize("secret", ["!!", "#1", "%&*", "?"])
def test_a_short_symbol_password_is_masked(secret):
    assert secret not in redact(f"login failed for 'root' using '{secret}'", [secret])
    assert redact("a!!b", ["!!"]) == "a!!b"


def test_a_line_break_a_driver_escapes_is_masked():
    assert "Zq4" not in redact(repr("Zq4\nab"), ["Zq4\nab"])


@pytest.mark.parametrize("text", [
    f"cannot reach https://root:two words {SECRET}@h:1", f"GET /x?a=1&password={SECRET}&b=2",
    f"az://c/t?sv=1&sig={SECRET}", f"password='two {SECRET}' host=h", f"X-Amz-Signature={SECRET}",
    f"AWS_SECRET_ACCESS_KEY={SECRET}", f"access_token={SECRET}",
])
def test_scrubbing_covers_spaces_and_named_parameters(text):
    assert SECRET not in scrub_dsn_credentials(text)


def test_scrubbing_keeps_a_port_apart_from_a_password():
    text = "http://h:8529/x failed, write to a@b"
    assert scrub_dsn_credentials(text) == text


def test_without_userinfo():
    assert without_userinfo("https://ro%40ot:p%2Fw@h:1/x") == ("https://h:1/x", ("ro@ot", "p/w"))
    assert without_userinfo("https://h:1/x") == ("https://h:1/x", None)
    assert without_userinfo("https://[bad") == ("https://[bad", None)


def test_a_header_secret_loses_its_line_end_and_refuses_others():
    assert header_secret(f"{SECRET}\n", "the token") == SECRET
    with pytest.raises(ValueError, match="the token holds a line break") as err:
        header_secret(f"{SECRET}\nX-Evil: 1", "the token")
    assert SECRET not in str(err.value)


# ── The mask is not a value ─────────────────────────────────────────────────


@pytest.mark.parametrize("value", ["***", "https://root:***@h:8529", "s3://b?%2A%2A%2A"])
def test_a_masked_value_is_refused(value):
    with pytest.raises(ValueError, match="mask"):
        refuse_masked(endpoint=value)
    with pytest.raises(ValueError, match="mask"):
        refuse_masked(params={"k": value})


def test_the_catalog_refuses_to_store_a_mask(catalog):
    masked = "https://root:***@h:8529"
    catalog.add_source("s", "csv", "/x")
    catalog.add_target("t", "http://h:1", "db")
    catalog.create_project("p", "s", "/m.yaml")
    for write in (
        lambda: catalog.add_target("t2", masked, "db"),
        lambda: catalog.add_target("t2", "http://h", "db", password="***"),
        lambda: catalog.update_target("t", endpoint=masked),
        lambda: catalog.update_target("t", password="***"),
        lambda: catalog.add_source("s2", "mysql", "mysql://u:***@h/d"),
        lambda: catalog.add_source("s2", "csv", "/x", source_params={"k": "***"}),
        lambda: catalog.update_source("s", connection_string="mysql://u:***@h/d"),
        lambda: catalog.update_source("s", source_params={"k": "***"}),
        lambda: catalog.add_catalog("c", "openmetadata", masked),
        lambda: catalog.add_catalog("c", "openmetadata", "http://h", token="***"),
        lambda: catalog.create_project("p2", "s", "/m.yaml", arango_endpoint=masked),
        lambda: catalog.update_project("p", arango_endpoint=masked),
    ):
        with pytest.raises(ValueError, match="mask"):
            write()


def test_add_database_here_keeps_the_real_endpoint(studio, catalog):
    real = f"https://root:{SECRET}@h:8529"
    catalog.add_target("first", real, "db1")
    shown = studio.get("/api/targets").json()[0]["endpoint"]
    assert shown == "https://root:***@h:8529"
    body = {"name": "second", "endpoint": shown, "database": "db2"}
    refused = studio.post("/api/targets", json=body)
    assert refused.status_code == 409 and catalog.get_target("second") is None
    made = studio.post("/api/targets", json={**body, "endpoint_from": "first"})
    assert made.status_code == 201 and SECRET not in made.text
    assert catalog.get_target("second").endpoint == real
    gone = studio.post("/api/targets", json={**body, "name": "third", "endpoint_from": "no"})
    assert gone.status_code == 404


def test_the_studio_page_does_not_use_a_masked_endpoint():
    page = (Path(sys.modules["r2g"].__file__).parent / "ui/static/index.html").read_text()
    assert "openNewTargetForm({ endpoint, endpointFrom: targetName })" in page
    assert "endpoint_from: (_isMasked(endpoint)" in page
    assert re.search(r"_isMasked\(endpoint\)\s*\? \{ label: 'Copy endpoint', disabled: true", page)


# ── Tokens and keys ─────────────────────────────────────────────────────────


def om(endpoint: str, token: str = ""):
    pytest.importorskip("httpx")
    from r2g.catalogs.openmetadata import OpenMetadataProvider

    return OpenMetadataProvider(endpoint, token=token)


def test_a_catalog_token_with_a_line_end_is_sent_without_it(web):
    om(f"http://{web.host}", f"{SECRET}\n").list_data_sources()
    assert web.seen[0].headers["Authorization"] == f"Bearer {SECRET}"


BAD_TOKEN = f"{SECRET}\nX"


def test_a_catalog_token_stays_out_of_errors_and_logs():
    provider = om(f"http://{DOWN}", BAD_TOKEN)
    with pytest.raises(RuntimeError, match="holds a line break") as err:
        provider.list_data_sources()
    assert SECRET not in str(err.value) and err.value.__suppress_context__
    with capture_logs() as logs:
        assert provider.get_asset("a.b.c.d") is None
    assert logs and SECRET not in str(logs)


def test_a_catalog_token_stays_out_of_the_studio(studio, catalog):
    catalog.add_catalog("om", "openmetadata", f"http://{DOWN}", token=BAD_TOKEN)
    r = studio.get("/api/catalogs/om/browse")
    assert r.status_code == 502 and SECRET not in r.text


def test_a_catalog_token_stays_out_of_mcp(mcp, catalog):
    catalog.add_catalog("om", "openmetadata", f"http://{DOWN}", token=BAD_TOKEN)
    out = mcp.catalog_browse("om")
    assert "error" in str(out) and SECRET not in str(out)


def test_a_catalog_token_stays_out_of_the_cli(catalog):
    catalog.add_catalog("om", "openmetadata", f"http://{DOWN}", token=BAD_TOKEN)
    for args in (("catalog", "browse", "om"),
                 ("catalog", "import-source", "om", "a.b.c.d", "--as", "s")):
        out = run_cli(*args)
        assert out and SECRET not in out, args


def test_a_catalog_endpoints_password_is_sent_but_not_logged(web, caplog):
    with caplog.at_level(logging.DEBUG), caplog.at_level(logging.DEBUG, logger="httpx"):
        om(f"http://root:{SECRET}@{web.host}").list_data_sources()
    sent = web.seen[0].headers["Authorization"]
    assert base64.b64decode(sent.removeprefix("Basic ")).decode() == f"root:{SECRET}"
    assert "HTTP Request" in caplog.text and SECRET not in caplog.text


def test_a_catalog_endpoints_password_stays_out_of_the_error(web):
    web.status = 500
    for endpoint in (f"http://root:{SECRET}@{web.host}", f"http://root:{SECRET}/x@h:9",
                     f"root:{SECRET}@h:9"):
        with pytest.raises(RuntimeError, match="OpenMetadata request failed") as err:
            om(endpoint).list_data_sources()
        assert SECRET not in str(err.value), endpoint


@pytest.fixture(params=["openai", "anthropic"])
def llm(request):
    pytest.importorskip("httpx")
    from r2g.llm.base import OntologyRequest, create_llm_provider

    def ask(base_url: str, key: str):
        provider = create_llm_provider(request.param, api_key=key, params={"base_url": base_url})
        return provider.propose_ontology(OntologyRequest(schema_digest="t(a)", table_count=1))

    return ask


def test_an_llm_key_stays_out_of_the_error(llm):
    with pytest.raises(Exception) as err:
        llm(f"http://{DOWN}", BAD_TOKEN)
    assert "holds a line break" in str(err.value) and SECRET not in str(err.value)


def test_an_llm_key_is_sent_without_its_line_end_and_not_logged(llm, web, caplog):
    web.status = 401
    with caplog.at_level(logging.DEBUG), caplog.at_level(logging.DEBUG, logger="httpx"), \
            pytest.raises(RuntimeError) as err:
        llm(f"http://user:{SECRET}@{web.host}", "k3yValue77\n")
    sent = {k.lower(): v for k, v in web.seen[0].headers.items()}
    assert "k3yValue77" in (sent.get("x-api-key"), sent["authorization"]) or \
        sent["authorization"].startswith("Basic ")
    assert "HTTP Request" in caplog.text
    for text in (str(err.value), caplog.text):
        assert SECRET not in text and "k3yValue77" not in text


# ── ArangoDB endpoints ──────────────────────────────────────────────────────

BAD_ENDPOINTS = [f"root:{SECRET}@h:9", f"http://root:{SECRET}/x@h:9", f"http://root:12345#{SECRET}@{DOWN}",
                 f"http://root:{SECRET}@{DOWN}"]


@pytest.fixture
def no_wait(monkeypatch):
    """The driver's own retries, without their pauses."""
    monkeypatch.setattr("urllib3.util.retry.Retry.sleep", lambda *a, **k: None)
    monkeypatch.setattr("r2g.connectors.arango_writer.time.sleep", lambda s: None)


@pytest.mark.parametrize("endpoint", BAD_ENDPOINTS)
def test_an_arango_endpoint_stays_out_of_errors_and_logs(endpoint, no_wait, caplog):
    from r2g.connectors.arango_reader import ArangoIntrospector
    from r2g.connectors.arango_writer import ArangoWriter

    writer = ArangoWriter(endpoint, "db", "root", "pw")
    with caplog.at_level(logging.DEBUG), capture_logs() as logs:
        for call in (writer.ensure_database, lambda: writer.connect().collections(),
                     ArangoIntrospector(endpoint, "db", "root", "pw").introspect):
            with pytest.raises(Exception) as err:
                call()
            assert SECRET not in str(err.value) + str(err.value.__cause__ or "")
    assert SECRET not in caplog.text and SECRET not in str(logs)


def test_a_masked_request_error_keeps_its_type():
    import requests

    from r2g.connectors.arango_client import MaskingHTTPClient

    session = MagicMock()
    session.request.side_effect = requests.exceptions.ConnectionError(f"no route to {SECRET}")
    with pytest.raises(requests.exceptions.ConnectionError) as err:
        MaskingHTTPClient([SECRET]).send_request(session, "get", "http://h")
    assert str(err.value) == "no route to ***" and err.value.__suppress_context__


def _project(catalog, tmp_path, endpoint: str) -> None:
    from r2g.config import ConfigManager
    from r2g.types import Column, MappingConfig, Schema, Table

    schema = Schema(tables={"users": Table(
        name="users", columns=[Column(name="id", data_type="integer", is_nullable=False)],
        primary_key=["id"])})
    (tmp_path / "data").mkdir()
    (tmp_path / "data/users.csv").write_text("id\n1\n")
    catalog.add_source("s", "csv", str(tmp_path / "data"))
    catalog.create_snapshot("s", schema)
    path = tmp_path / "m.yaml"
    ConfigManager.save_config(MappingConfig.model_validate(
        {"collections": {"users": {"source_table": "users", "target_collection": "users"}}}), path)
    catalog.add_target("t", endpoint, "graphdb", "root", "pw")
    catalog.create_project("p", "s", str(path), target_name="t")


@pytest.mark.parametrize("endpoint", BAD_ENDPOINTS[:3])
def test_an_arango_endpoint_stays_out_of_the_studio(studio, catalog, tmp_path, endpoint, no_wait,
                                                    monkeypatch):
    from r2g.ui import server

    monkeypatch.setattr(server, "logger", structlog.get_logger("test"))
    _project(catalog, tmp_path, endpoint)
    r = studio.post("/api/targets/t/introspect")
    assert r.status_code == 500 and SECRET not in r.text
    with capture_logs() as logs:
        started = studio.post("/api/projects/p/load", json={})
        assert started.status_code < 300, started.text
        load_id = started.json()["load_id"]
        if load_id in server._running_loads:
            server._running_loads[load_id]["thread"].join(30)
    failed = [entry for entry in logs if entry["event"] == "load_pipeline_failed"]
    assert failed and "traceback" in failed[0] and SECRET not in str(logs)
    record = next(r for r in CatalogManager(str(tmp_path)).get_history("p") if r.id == load_id)
    assert record.status == "failed" and record.error_message and SECRET not in str(record)


def test_an_arango_endpoint_stays_out_of_the_streaming_cli(tmp_path, no_wait):
    from r2g.types import MappingConfig, Schema

    (tmp_path / "s.json").write_text(Schema(tables={}).model_dump_json())
    (tmp_path / "m.yaml").write_text(json.dumps(MappingConfig().model_dump(mode="json")))
    pipeline = MagicMock()
    pipeline.run.return_value = {"documents": [], "edges": []}
    with patch("r2g.streaming.pipeline.StreamingPipeline", return_value=pipeline), \
            patch("r2g.connectors.base.create_source_connector"):
        out = run_cli("stream", "--schema", str(tmp_path / "s.json"),
                      "--config", str(tmp_path / "m.yaml"),
                      "--pg-conn", f"host=db password={SECRET}",
                      "--endpoint", f"https://root:{SECRET}@h:8529", "--database", "graphdb")
    assert "ArangoDB: https://root:***@h:8529/graphdb" in out, out
    assert "host=db" in out and SECRET not in out


def test_mcp_masks_a_failed_loads_error(mcp):
    err = RuntimeError(f"cannot reach https://root:{SECRET}@h:9")
    assert SECRET not in mcp._safe_error(err)


# ── Delta locations ─────────────────────────────────────────────────────────


@pytest.fixture
def delta_reader():
    from r2g.cdc import delta_lake

    class TableNotFoundError(Exception):
        pass

    lib = SimpleNamespace(
        exceptions=SimpleNamespace(TableNotFoundError=TableNotFoundError, DeltaError=ValueError),
        DeltaTable=MagicMock())
    with patch.object(delta_lake, "_load_deltalake", return_value=lib), \
            patch.object(delta_lake, "_load_pyarrow",
                         return_value=SimpleNamespace(ArrowException=KeyError)):
        yield delta_lake.DeltaRsReader({"AWS_SECRET_ACCESS_KEY": "aB3optionKey"}), lib


LOCATION = f"s3://AKIA:{SECRET}@bucket/lake/orders"


def test_a_delta_location_stays_out_of_reader_errors(delta_reader):
    reader, lib = delta_reader
    for kind in (lib.exceptions.TableNotFoundError, ValueError, OSError):
        lib.DeltaTable.side_effect = kind(f"no table at {LOCATION}, key aB3optionKey")
        with pytest.raises(Exception) as err:
            reader.describe(LOCATION)
        text = str(err.value)
        assert "s3://AKIA:***@bucket/lake/orders" in text
        assert SECRET not in text and "aB3optionKey" not in text and err.value.__suppress_context__
    lib.DeltaTable.side_effect = None
    table = lib.DeltaTable.return_value
    table.version.return_value = 1
    for broken, call in (
        (table.history, lambda: reader.describe(LOCATION)),
        (table.to_pyarrow_dataset, lambda: list(reader.read_snapshot(LOCATION, 1))),
        (table.load_as_version, lambda: list(reader.read_changes(LOCATION, 1, 1))),
        (table.version, lambda: list(reader.read_changes(LOCATION, 1, 1))),
    ):
        broken.side_effect = OSError(f"403 for {LOCATION}")
        with pytest.raises(Exception) as err:
            call()
        assert SECRET not in str(err.value)


def test_a_delta_location_stays_out_of_listener_errors_and_logs():
    from r2g.cdc.delta_lake import DeltaReadError, DeltaTableMissing
    from r2g.cdc.delta_listener import DeltaLakeListener, DeltaTarget, resolve_root

    listener = DeltaLakeListener.__new__(DeltaLakeListener)
    listener.reader, listener.recorder = MagicMock(), MagicMock()
    listener.targets = [DeltaTarget("orders", LOCATION)]
    listener._clock = MagicMock()
    listener.recorder.state.return_value = {}
    for error in (DeltaTableMissing("gone"), DeltaReadError("no")):
        listener.reader.describe.side_effect = error
        for discovering in (True, False):
            with pytest.raises(Exception) as err:
                listener._describe(listener.targets[0], discovering=discovering)
            assert "s3://AKIA:***@bucket" in str(err.value) and SECRET not in str(err.value)
    with capture_logs() as logs, pytest.raises(Exception):
        listener.poll_once()
    assert logs[0]["location"] == "s3://AKIA:***@bucket/lake/orders" and SECRET not in str(logs)
    listener.reader.describe.side_effect = None
    listener.reader.describe.return_value = SimpleNamespace(change_feed_enabled=False)
    with pytest.raises(Exception) as err:
        listener._describe(listener.targets[0])
    assert SECRET not in str(err.value)
    with pytest.raises(Exception) as err:
        resolve_root(f"file://root:{SECRET}@host/lake")
    assert SECRET not in str(err.value)


def test_the_delta_cli_shows_the_masked_location(capsys):
    from r2g.cdc.delta_listener import DeltaTarget
    from r2g.main import _run_delta_cdc

    with patch("r2g.cdc.delta_listener.DeltaLakeListener") as cls, \
            patch("r2g.main._settle_cdc_fingerprints"):
        cls.return_value.discover.return_value = [DeltaTarget("orders", LOCATION)]
        cls.return_value.root = f"s3://AKIA:{SECRET}@bucket/lake"
        cls.return_value.recorder.granted = set()
        _run_delta_cdc("r", MagicMock(), MagicMock(), MagicMock(), poll_interval=1.0,
                       batch_size=1, once=True)
    out = capsys.readouterr().out
    assert out.count("s3://AKIA:***@bucket") == 2 and SECRET not in out


# ── Logs ────────────────────────────────────────────────────────────────────


def logged(json_output: bool, capsys, **fields) -> str:
    from r2g.log import setup_logging

    setup_logging(json_output=json_output)
    log = structlog.get_logger("x")
    try:
        raise RuntimeError(f"cannot reach https://root:{SECRET}@h:9")
    except RuntimeError:
        log.exception("failed", **fields)
    return capsys.readouterr().out


@pytest.mark.parametrize("json_output", [True, False])
def test_logs_scrub_messages_and_nested_values(json_output, capsys):
    out = logged(
        json_output, capsys, endpoint=f"root:{SECRET}", brokers=f"u:{SECRET}@b:1",
        location=LOCATION, detail=f"root:{SECRET}@h refused", query=f"/x?password={SECRET}",
        nested={"dsn": f"password {SECRET}", "tried": [f"mysql://u:{SECRET}@h/d"]},
        tokens={"a": SECRET}, pair=(f"u:{SECRET}@h", 1),
    )
    assert "failed" in out and "s3://AKIA:***@bucket" in out
    assert SECRET not in out
    if not json_output:
        assert "Traceback" in out and "https://***:***@h:9" in out


def test_logs_follow_the_current_stream(capsys):
    from r2g.log import setup_logging

    setup_logging()
    log = structlog.get_logger("x")
    log.info("one")
    assert "one" in capsys.readouterr().out
    with patch.object(sys, "stdout", sys.stderr):
        log.info("two")
    assert "two" in capsys.readouterr().err


def test_importing_the_mcp_server_configures_logging():
    """Its own process: this one has configured structlog already."""
    pytest.importorskip("mcp")
    import subprocess

    code = (
        "import r2g.mcp_server, structlog, logging\n"
        f"structlog.get_logger().info('up', password='{SECRET}', url='https://u:{SECRET}@h')\n"
        "assert logging.getLogger('httpx').level == logging.WARNING\n"
    )
    done = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=True)
    assert "up" in done.stderr and SECRET not in done.stderr and done.stdout == ""


# ── Sources: the call sites the review found untested ───────────────────────

#: Its password is not where a URL parser looks for it.
BROKEN = f"mysql://app:x7@lm/{SECRET}@db.invalid/shop"


def test_a_source_sampler_that_cannot_be_built_masks_its_error():
    from r2g import fk_inference

    source = SimpleNamespace(source_type="mysql", connection_string=BROKEN, source_params={})
    with patch.object(fk_inference, "create_value_sampler",
                      side_effect=ValueError(f"bad port '{SECRET}'")), \
            pytest.raises(RuntimeError) as err:
        fk_inference.source_value_sampler(source, pg_schema=None, limit=5)
    assert SECRET not in str(err.value) and err.value.__suppress_context__


@pytest.mark.parametrize("name", ["PostgresValueSampler", "MySQLValueSampler", "SQLServerValueSampler"])
def test_sampler_warnings_are_masked(name):
    from r2g import fk_inference

    cls = getattr(fk_inference, name)
    sampler = cls.__new__(cls)
    sampler.connection_string, sampler._connect_params = BROKEN, {"password": SECRET}
    sampler.schema_name, sampler._conn = "s", None
    sampler._conn_lazy = MagicMock(side_effect=OSError(f"denied {SECRET}"))
    with capture_logs() as logs:
        assert sampler.sample_values("t", "c") == []
    assert [entry["error"] for entry in logs] == ["denied ***"]


def test_a_probe_warning_is_masked(monkeypatch):
    from r2g import denorm, xsk

    class Sampler:
        connection_string, _connect_params = BROKEN, None

        def distinct_ratio(self, table, column, limit=5):
            raise OSError(f"denied {SECRET}")

        sample_values = distinct_ratio

    for module in (denorm, xsk):
        monkeypatch.setattr(module, "logger", structlog.get_logger("test"))
    with capture_logs() as logs:
        assert denorm._safe_probe(Sampler().distinct_ratio, "t", "c") is None
        assert xsk._distinct_ratio(Sampler(), "t", "c") is None
        assert xsk._sample_values(Sampler(), "t", "c", 5) is None
    assert [entry["error"] for entry in logs] == ["denied ***"] * 3


def test_the_stream_listener_masks_a_connection_string_it_refuses():
    from r2g.cdc import snowflake_streams as ss

    with patch.object(ss, "_parse_snowflake_url", side_effect=ValueError(f"bad '{SECRET}'")), \
            pytest.raises(ValueError) as err:
        ss.SnowflakeStreamListener(f"snowflake://u:{SECRET}@a/d", MagicMock(), MagicMock(),
                                   MagicMock())
    assert SECRET not in str(err.value) and err.value.__suppress_context__


@pytest.mark.parametrize(("module", "cls", "url", "event"), [
    ("mssql", "SQLServerConnector", f"sqlserver://app:x7@lm/{SECRET}@db.invalid/shop", "mssql_connect"),
    ("snowflake", "SnowflakeConnector", f"snowflake://app:{SECRET}@acct/db/sc", "snowflake_connect"),
])
def test_connect_log_lines_are_masked(module, cls, url, event, monkeypatch):
    import importlib

    mod = importlib.import_module(f"r2g.connectors.{module}")
    connector = getattr(mod, cls)(url)
    driver = MagicMock()
    driver.connect.side_effect = OSError("no")
    loader = {"mssql": "_load_pymssql", "snowflake": "_load_snowflake_connector"}[module]
    monkeypatch.setattr(mod, loader, lambda: driver)
    with capture_logs() as logs, pytest.raises(Exception):
        connector.get_schema()
    assert [entry["event"] for entry in logs] == [event]
    assert SECRET not in str(logs) and logs[0]["source"] == redact_connection_string(url)


def test_the_project_commands_mask_the_endpoint(catalog):
    catalog.add_source("s", "csv", "/x")
    catalog.create_project("p", "s", "/m.yaml", arango_endpoint=f"https://root:{SECRET}@h:8529",
                           arango_database="g")
    for args in (("project", "list"), ("project", "status", "p")):
        out = run_cli(*args)
        assert "https://root:***@h:8529" in out and SECRET not in out, args


def test_kafka_start_masks_the_brokers(tmp_path):
    from r2g.types import MappingConfig, Schema

    (tmp_path / "s.json").write_text(Schema(tables={}).model_dump_json())
    (tmp_path / "m.yaml").write_text(json.dumps(MappingConfig().model_dump(mode="json")))
    with patch("r2g.connectors.arango_writer.ArangoWriter"), \
            patch("r2g.cdc.kafka_consumer.KafkaConsumer"):
        out = run_cli("kafka-start", str(tmp_path / "s.json"), str(tmp_path / "m.yaml"), "--brokers", f"SASL_SSL://u:{SECRET}@b:9092",
                      "--topics", "t", "--database", "g")
    assert "brokers=SASL_SSL://u:***@b:9092" in out, out
    assert SECRET not in out


def test_import_source_masks_the_connection(catalog):
    provider = MagicMock()
    provider.resolve_source.return_value = SimpleNamespace(
        classifications_complete=True, source_type="mysql", source_params={}, owners=[],
        connection_string=f"mysql://u:{SECRET}@h/db", column_classifications={}, tier=None,
        notes="", classifications_error=None)
    with patch("r2g.main._get_catalog_provider", return_value=provider):
        out = run_cli("catalog", "import-source", "om", "a.b", "--as", "s")
    assert "mysql://u:***@h/db" in out and SECRET not in out, out


def test_mcp_create_project_and_catalog_mask_the_endpoint(mcp, catalog):
    catalog.add_source("s", "csv", "/x")
    endpoint = f"https://root:{SECRET}@h:8529"
    catalog.add_target("t", endpoint, "g")
    outs = [mcp.create_project("p", "s", "/m.yaml", endpoint, "g"),
            mcp.add_catalog("c", endpoint), mcp.list_catalogs()]
    for out in outs:
        assert "https://root:***@h:8529" in str(out) and SECRET not in str(out)


def test_dump_tables_masks_a_failed_second_connection(tmp_path, monkeypatch):
    psycopg = pytest.importorskip("psycopg")
    from r2g.main import app

    connector = MagicMock()
    connector.get_schema.return_value = SimpleNamespace(tables={"t": None})
    conn = f"postgresql://u:{SECRET}@h/db"
    logs = MagicMock()
    monkeypatch.setattr("r2g.main.log", logs)
    raised: list[BaseException] = []
    logs.exception.side_effect = lambda *a, **k: raised.append(sys.exc_info()[1])
    with patch("r2g.connectors.base.create_source_connector", return_value=connector), \
            patch("psycopg.connect", side_effect=psycopg.OperationalError(f"bad {SECRET}")):
        result = CliRunner().invoke(app, ["dump-tables", "--conn", conn, "--output-dir", str(tmp_path)])
    assert result.exit_code == 1 and "Failed to connect to PostgreSQL" in result.output
    assert SECRET not in result.output
    assert raised and raised[0].__suppress_context__ and raised[0].__cause__ is None


def test_an_error_about_a_csv_folder_still_names_it():
    assert "data" in redact("no CSV in 'data/in'", secrets_in("data/in", source_type="csv"))


def test_a_folder_is_named_when_its_connector_refuses_it():
    from r2g.connectors import base

    with patch.object(base, "_create_source_connector",
                      side_effect=ValueError("no CSV in 'data/in'")), \
            pytest.raises(ValueError, match="no CSV in 'data/in'"):
        base.create_source_connector("csv", "data/in")


def test_escaped_symbols_and_a_changed_case_are_masked():
    assert "!!!" not in redact(repr("!!!\n???"), secrets_in({"password": "!!!\n???"}))
    assert "ZQ4SECRET9" not in redact(r"login DOMAIN\ZQ4SECRET9 failed", [SECRET])


def test_an_arango_endpoint_with_a_password_still_connects(web):
    from r2g.connectors.arango_writer import ArangoWriter

    web.answer = {"error": False, "code": 200, "result": []}
    writer = ArangoWriter(f"http://old:{SECRET}@{web.host}", "db", "root", "pw")
    assert writer.connect().collections() == []
    sent = web.seen[0].headers["Authorization"].removeprefix("Basic ")
    assert base64.b64decode(sent).decode() == "root:pw"


def test_a_client_that_cannot_be_built_masks_its_error():
    from r2g.connectors.arango_client import open_client

    fails = MagicMock(side_effect=ValueError("bad pw77secret"))
    with pytest.raises(RuntimeError, match=r"bad \*\*\*") as err:
        open_client(fails, "http://h", "pw77secret")
    assert err.value.__suppress_context__


def test_a_delta_signature_repeated_alone_is_masked(delta_reader):
    reader, lib = delta_reader
    lib.DeltaTable.side_effect = OSError(f"signature {SECRET} expired")
    with pytest.raises(Exception, match=r"signature \*\*\* expired"):
        reader.describe(f"az://c/t?sig={SECRET}")


def test_the_studio_masks_a_load_error_and_logs_the_stack_alone(studio, catalog, tmp_path,
                                                               monkeypatch):
    from r2g.ui import server

    def fail(*args, **kwargs):
        try:
            raise OSError(f"driver said {SECRET}")
        except OSError as cause:
            raise RuntimeError(f"password {SECRET} refused") from cause

    monkeypatch.setattr(server, "logger", structlog.get_logger("test"))
    monkeypatch.setattr(server.StreamingPipeline, "run", fail)
    _project(catalog, tmp_path, f"http://root:{SECRET}@{DOWN}")
    with capture_logs() as logs:
        load_id = studio.post("/api/projects/p/load", json={}).json()["load_id"]
        if load_id in server._running_loads:
            server._running_loads[load_id]["thread"].join(30)
    failed = next(entry for entry in logs if entry["event"] == "load_pipeline_failed")
    assert failed["error"] == "password *** refused" and "in fail" in failed["traceback"]
    assert SECRET not in str(logs)
    assert CatalogManager(str(tmp_path)).get_history("p")[0].error_message == "password *** refused"
