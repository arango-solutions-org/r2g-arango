"""No surface repeats a credential: one test for each place r2g shows, logs or raises text
that a connection string, an endpoint, a token or a key can reach."""

from __future__ import annotations

import base64
import json
import logging
import re
import sys
import threading
import traceback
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
    "mysql://root:12345678", "mysql://root:99999/db", "postgresql://root:99999/db",
    f"http://a:8529,http://root:{SECRET}",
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
    ("s3://bucket/year=2024/t", "delta"), ("$PG_CONN", "postgresql"), ("data/year=2024", "csv"),
    ("http://a:8529,http://b:8529", None), ("SASL_SSL://a:1,SASL_SSL://b:1", "kafka"),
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
    catalog.create_project("p", "s", "/m.yaml", arango_database="graphdb")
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
        lambda: catalog.create_project("p2", "s", "/m.yaml", arango_endpoint=masked, arango_database="graphdb"),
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
        text = "".join(traceback.format_exception(err.value))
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
        assert SECRET not in "".join(traceback.format_exception(err.value))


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


@pytest.mark.parametrize("connection_string", [BROKEN, SECRET])
def test_a_source_sampler_that_cannot_be_built_masks_its_error(connection_string):
    from r2g import fk_inference

    source = SimpleNamespace(
        source_type="mysql", connection_string=connection_string, source_params={})
    with patch.object(fk_inference, "create_value_sampler",
                      side_effect=ValueError(f"bad port '{SECRET}'")), \
            pytest.raises(RuntimeError) as err:
        fk_inference.source_value_sampler(
            source, SimpleNamespace(pg_schema=None, schema_data=None), limit=5)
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
    outs = [mcp.create_project("p", "s", "/m.yaml", "g", endpoint),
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


# ── Findings of the seventh review ──────────────────────────────────────────


@pytest.mark.parametrize("source_type", ["csv", "delta"])
@pytest.mark.parametrize("text", [
    f"host=h user=u password={SECRET}", f"Server=h;UID=sa;PWD={SECRET}", f"/lake/c?sig={SECRET}",
    f"acct.blob.core.windows.net/c?sv=1&sig={SECRET}", f"/lake/c?key={SECRET}",
    f"host=h passwrd={SECRET}", f"u;{SECRET}", f"c?{SECRET}", f"data/password={SECRET}",
    f"/data/password={SECRET}",
])
def test_a_database_string_saved_as_a_folder_is_not_shown(studio, mcp, source_type, text):
    made = studio.post("/api/sources", json={
        "name": "s", "source_type": source_type, "connection_string": text})
    assert made.status_code == 201
    for out in (made.text, studio.get("/api/sources").text, str(mcp.list_sources())):
        assert SECRET not in out
    assert SECRET not in redact(f"no table at {text}", secrets_in(text, source_type=source_type))


def test_several_coordinators_are_masked_one_by_one():
    assert redact_connection_string(f"http://u:{SECRET}@a:1,http://b:2") == "http://u:***@a:1,http://b:2"


def test_browsing_a_catalog_masks_its_services_addresses(studio, mcp, catalog, monkeypatch):
    pytest.importorskip("httpx")
    from r2g.catalogs.openmetadata import OpenMetadataProvider

    def service(name, kind, **config):
        return {"name": name, "fullyQualifiedName": name, "serviceType": kind,
                "connection": {"config": config}}

    services = {
        "/services/databaseServices": [service("pg", "Postgres", hostPort=f"u:{SECRET}@h:5432")],
        "/services/messagingServices": [service(
            "k", "Kafka", bootstrapServers=f"SASL_SSL://u:{SECRET}@b:9092",
            schemaRegistryURL=f"https://key:{SECRET}@reg:8081")],
    }
    monkeypatch.setattr(OpenMetadataProvider, "_get_all", lambda self, path, params: services[path])
    catalog.add_catalog("om", "openmetadata", "http://h")
    for out in (studio.get("/api/catalogs/om/browse").text, str(mcp.catalog_browse("om"))):
        assert SECRET not in out and "https://key:***@reg:8081" in out and "Postgres" in out


def test_a_secret_safe_script_holds_no_endpoint_credential():
    import subprocess

    from r2g.generators.arangoimport import _script_environment

    def line(endpoint):
        return _script_environment(endpoint=endpoint, database="d", username="u", password=SECRET,
                                   secret_safe=True)[0]

    for endpoint in (f"http://root:{SECRET}", f"root:{SECRET}", f"http://h:8529?key={SECRET}",
                     f"http://root:{SECRET}/x@h"):
        text = line(endpoint)
        assert SECRET not in text and "***" not in text
        unset = subprocess.run(["bash", "-c", text], capture_output=True, text=True, env={})
        assert unset.returncode != 0 and "set it" in unset.stderr
        assert subprocess.run(["bash", "-c", text], env={"ARANGO_ENDPOINT": "http://x"}).returncode == 0
    assert line(f"https://root:{SECRET}@h:8529").endswith("ARANGO_ENDPOINT=https://h:8529")


@pytest.mark.parametrize("root", [
    f"s3://KEY:{SECRET}@b/lake", f"s3://{SECRET}@b/lake", f"az://c/lake?sig={SECRET}",
    f"abfss://c:{SECRET}@a.dfs.core.windows.net/l", f"s3://b/x#{SECRET}",
])
def test_a_delta_root_with_a_credential_is_refused(root):
    from r2g.cdc.delta_listener import DeltaCaptureError, resolve_root

    with pytest.raises(DeltaCaptureError, match="holds a credential or a query") as err:
        resolve_root(root)
    assert SECRET not in str(err.value)
    good = "abfss://container@acct.dfs.core.windows.net/lake"
    assert resolve_root(good) == good and resolve_root("s3://b/lake/") == "s3://b/lake"


@pytest.mark.parametrize("endpoint", [
    f"http://{DOWN}?token={SECRET}", f"http://{DOWN}#{SECRET}", f"root:{SECRET}@h:9",
    f"http://root:{SECRET}/x@h:9",
])
def test_an_endpoint_with_a_query_is_refused_before_the_driver(endpoint):
    from r2g.connectors.arango_client import open_client

    made = MagicMock()
    with pytest.raises(ValueError, match="is not a URL like") as err:
        open_client(made, endpoint)
    assert SECRET not in str(err.value) and not made.called
    open_client(made, "http://proxy/a@b")
    assert made.call_args.kwargs["hosts"] == "http://proxy/a@b"


def test_kafka_brokers_with_a_credential_are_refused():
    pytest.importorskip("confluent_kafka")
    from r2g.cdc.kafka_consumer import KafkaConsumer

    with pytest.raises(ValueError, match="give host:port only") as err:
        KafkaConsumer(MagicMock(), brokers=f"SASL_SSL://u:{SECRET}@b:1")
    assert SECRET not in str(err.value)


@pytest.mark.parametrize("userinfo", ["@", ":@"])
def test_an_empty_user_leaves_the_catalog_token_in_place(web, userinfo):
    om(f"http://{userinfo}{web.host}", "tok").list_data_sources()
    assert web.seen[0].headers["Authorization"] == "Bearer tok"


def test_a_real_value_may_hold_three_stars(catalog):
    catalog.add_target("t", "http://h:1", "db", password="ab:***")
    catalog.add_source("s", "mysql", "mysql://u:ab***cd@h/d")
    catalog.add_source("c", "csv", "/x", source_params={"null_values": "***"})
    for write in (
        lambda: catalog.add_source("s2", "csv", "/x", source_params={"k": ["a", "***"]}),
        lambda: catalog.add_source("s2", "postgresql", "host=h password=*** user=u"),
        lambda: catalog.add_source("s2", "sqlserver", "Server=h;PWD=***;UID=u"),
    ):
        with pytest.raises(ValueError, match="mask"):
            write()


def test_the_log_moves_to_stderr_for_loggers_in_use(capsys):
    from r2g.log import log_to, setup_logging

    setup_logging()
    log = structlog.get_logger("x")
    log.info("one", pwd=SECRET, authorization=SECRET, private_key=SECRET)
    log_to("stderr")
    try:
        log.info("two")
    finally:
        log_to("stdout")
    done = capsys.readouterr()
    assert "one" in done.out and SECRET not in done.out
    assert "two" in done.err and "two" not in done.out


def test_mcp_over_stdio_keeps_the_log_off_stdout():
    pytest.importorskip("mcp")
    from r2g import log as r2g_log

    with patch("r2g.mcp_server.mcp.run") as run:
        run.side_effect = lambda **kw: seen.append(r2g_log._STREAM.name)
        seen: list[str] = []
        run_cli("mcp")
    r2g_log.log_to("stdout")
    assert seen == ["stderr"]


def test_no_delta_reader_error_shows_the_location(delta_reader):
    """In its message or in the exceptions a traceback prints behind it."""
    reader, lib = delta_reader
    table = lib.DeltaTable.return_value
    on = SimpleNamespace(configuration={"delta.enableChangeDataFeed": "true"}, id="i")
    off = SimpleNamespace(configuration={}, id="i")
    said: list[str] = []

    def fails(call):
        with pytest.raises(Exception) as err:
            call()
        text = "".join(traceback.format_exception(err.value))
        assert SECRET not in text, text
        said.append(str(err.value))

    def changes():
        return list(reader.read_changes(LOCATION, 1, 1))

    table.version.return_value = 1
    table.metadata.return_value = on
    table.history.return_value = []
    fails(lambda: reader.describe(LOCATION))
    fails(lambda: list(reader.read_changes(LOCATION, 1, 2)))
    table.metadata.return_value = off
    fails(changes)
    table.metadata.return_value = on
    denied = OSError(f"403 for {LOCATION}")
    table.load_as_version.side_effect = denied
    fails(changes)
    table.load_as_version.side_effect = None
    table.load_cdf.side_effect = denied
    fails(changes)
    table.load_cdf.side_effect = OSError(f"Object at location {LOCATION} not found")
    fails(changes)
    table.load_cdf.side_effect = None
    batches = MagicMock()
    reader._pa.RecordBatchReader = SimpleNamespace(from_stream=lambda s: batches)
    batches.read_next_batch.side_effect = denied
    fails(changes)
    for row in ({"_change_type": "nonsense"}, None):
        def read_batch(row=row):
            kind = re.search("'(.*)'", table.load_cdf.call_args.kwargs["predicate"]).group(1)
            return SimpleNamespace(to_pylist=lambda: [row or {"_change_type": kind}])
        batches.read_next_batch.side_effect = read_batch
        fails(changes)
    for words, text in zip(("no commit time in its history", "past the latest", "feed was off",
                            "cannot be loaded", "cannot be read", "its history is gone",
                            "cannot be read", "asked for",
                            "a change with no commit time"), said, strict=True):
        assert words in text and "s3://AKIA:***@bucket" in text


def test_the_delta_listeners_log_lines_show_the_masked_location(monkeypatch):
    from r2g.cdc import delta_listener as dl

    listener = dl.DeltaLakeListener.__new__(dl.DeltaLakeListener)
    listener.handler, listener.recorder, listener.reader = MagicMock(), MagicMock(), MagicMock()
    listener.schema, listener.mapping, listener.batch_size = MagicMock(), MagicMock(), 10
    listener.handler.stats.deltas_failed = 0
    listener.insert_only = frozenset()
    target = dl.DeltaTarget("orders", LOCATION)
    info = SimpleNamespace(version=2, table_id="i", timestamp=None)
    monkeypatch.setattr(dl, "why_not_resyncable", lambda *a, **k: None)
    monkeypatch.setattr(dl, "selected_keys", lambda m: {})
    monkeypatch.setattr(dl, "apply_rows_as_inserts", lambda *a, **k: MagicMock(rows_read=1))
    monkeypatch.setattr(dl, "sweep_owned", lambda *a, **k: (0, 0))
    monkeypatch.setattr(dl, "_position", lambda version, info: {})
    monkeypatch.setattr(dl, "StreamWatermark", MagicMock())
    with capture_logs() as logs:
        listener.resync(target, info, MagicMock(), "first sync")
        listener.reader.read_changes.return_value = iter([])
        listener._apply_versions(target, 1, info)
    assert [e["event"] for e in logs] == [
        "delta_cdc_resyncing", "delta_cdc_resynced", "delta_cdc_versions_applied"]
    assert {e["location"] for e in logs} == {"s3://AKIA:***@bucket/lake/orders"}
    listener.recover = False
    with pytest.raises(dl.DeltaCaptureError) as err:
        listener._lost(target, info, MagicMock(), "gone")
    assert SECRET not in str(err.value)


def test_the_studio_page_treats_a_mask_as_no_address():
    """Runs the page's own functions."""
    import shutil
    import subprocess

    node = shutil.which("node")
    if node is None:
        pytest.skip("node is not installed")
    page = (Path(sys.modules["r2g"].__file__).parent / "ui/static/index.html").read_text()

    def function(name: str) -> str:
        start = page.index(f"function {name}(")
        return page[start:page.index("\n}", start) + 2]

    script = "\n".join(map(function, (
        "_normalizeEndpoint", "_isMasked", "_sameEndpoint", "_clusterLabel", "_linkedProjects",
        "renderTargets", "_menuTargetCluster", "openProjectDatabase",
    ))) + """
let opened = [], form = null, said = [], tgt = null;
const panel = {innerHTML: ''};
const document = {getElementById: () => panel};
const window = {_collapsedClusters: new Set(), open: u => opened.push(u), _projectsCache: [
  {name: 'p', arango_endpoint: '***', arango_database: 'd'},
  {name: 'q', arango_endpoint: 'http://127.0.0.1:1/', arango_database: 'd'}]};
const _htmlEscape = s => String(s), toast = m => said.push(m), _resolveProjectTarget = () => tgt;
const menuCopy = (label, value) => ({label, value}), openNewTargetForm = f => { form = f; };
renderTargets([{name: 'a', endpoint: '***', database: 'd'}, {name: 'b', endpoint: '***', database: 'd'},
               {name: 'c', endpoint: 'http://localhost:1', database: 'd'}]);
const clusters = (panel.innerHTML.match(/class="target-cluster"/g) || []).length;
const menu = _menuTargetCluster('https://root:***@h', 'first'); menu[0].onClick();
tgt = {endpoint: 'https://root:***@h:8529', database: 'd'}; openProjectDatabase('p');
tgt = {endpoint: 'http://a:1,http://b:1', database: 'd'}; openProjectDatabase('p');
tgt = {endpoint: '***', database: 'd'}; openProjectDatabase('p');
console.log(JSON.stringify({clusters, form, opened, off: [menu[2].disabled,
  _menuTargetCluster('http://h?%2A%2A%2A', 't')[2].disabled, _menuTargetCluster('http://h', 't')[2].value],
  targets: [...panel.innerHTML.matchAll(/data-endpoint="[^"]*" data-target="([^"]*)"/g)].map(m => m[1]),
  linked: [_linkedProjects({name: 't', endpoint: '***', database: 'd'}),
           _linkedProjects({name: 't', endpoint: 'http://localhost:1', database: 'd'})]}));
"""
    out = json.loads(subprocess.run([node, "-"], input=script, capture_output=True, text=True,
                                    check=True).stdout)
    assert out["clusters"] == 3 and out["targets"] == ["a", "b", "c"]
    assert out["form"] == {"endpoint": "https://root:***@h", "endpointFrom": "first"}
    assert out["off"] == [True, True, "http://h"] and out["linked"] == [[], ["q"]]
    assert [u.split("/_db")[0] for u in out["opened"]] == ["https://h:8529", "http://a:1"]
    assert "el.closest('.target-cluster')" in page and "cluster?.dataset.target)" in page


# ── Findings of the eighth review ───────────────────────────────────────────


@pytest.mark.parametrize("text", [
    "password=" + " " * 3900 + "x\ny!", "a=" + " " * 3900 + "x\ny!",
    "password=" + " \n" * 1900 + "x!", "password='" * 400, "pwd = " * 600, "a" * 4000 + " =",
    ("k" * 40 + " " * 40) * 50, "password=\\' " * 340, "://" * 1300, "u:" * 2000 + "@",
], ids=range(10))
def test_reading_a_hostile_string_is_fast(text):
    import time

    start = time.perf_counter()
    secrets = secrets_in(text)
    redact_connection_string(text)
    redact(text, secrets)
    assert time.perf_counter() - start < 2.0


def test_an_unquoted_value_is_read_to_the_next_key():
    from r2g.security import _unquoted_runs

    assert list(_unquoted_runs("password=a b=c d  e=f\ng user='q r' pwd=")) == [
        ("password", "a "), ("b", "c d  "), ("e", "f\ng "), ("pwd", "")]
    assert list(_unquoted_runs("password=x=y z=1")) == [("password", "x=y "), ("x", "y "), ("z", "1")]


@pytest.mark.parametrize("conn", [SECRET, f"/{SECRET}", f"{SECRET},b"])
def test_a_password_given_as_a_postgresql_string_is_masked(conn):
    from r2g.cdc.pg_listener import PGReplicationListener, tables_without_full_replica_identity
    from r2g.connectors.postgres import PostgresConnector, PostgresSession, preview_table_rows
    from r2g.fk_inference import PostgresValueSampler

    for call in (
        lambda: PostgresConnector(conn).get_schema(), lambda: PostgresSession(conn).connection,
        lambda: preview_table_rows(conn, "public", "t", 1),
        lambda: PGReplicationListener(conn, MagicMock())._connect(),
        lambda: tables_without_full_replica_identity(conn, []),
    ):
        with pytest.raises(RuntimeError) as err:
            call()
        assert SECRET not in str(err.value)
    with capture_logs() as logs:
        PostgresValueSampler(conn).sample_values("t", "c")
    assert logs and SECRET not in str(logs)


def test_dump_tables_masks_a_bare_password(monkeypatch, no_wait):
    from r2g.types import Schema, Table

    schema = Schema(tables={"t": Table(name="t", columns=[])})
    monkeypatch.setattr("r2g.connectors.base.create_source_connector",
                        lambda *a, **k: SimpleNamespace(get_schema=lambda: schema))
    from r2g.main import app

    monkeypatch.setenv("COLUMNS", "300")
    out = CliRunner().invoke(app, ["dump-tables", "--conn", SECRET]).output
    assert "Failed to connect" in out and SECRET not in out


@pytest.mark.parametrize("module", [
    "connectors/postgres", "connectors/mysql", "connectors/mssql", "connectors/clickhouse",
    "connectors/snowflake", "cdc/snowflake_streams", "cdc/pg_listener",
])
def test_every_connector_names_its_type_to_the_masker(module):
    """Without the type, a schemeless string reads as a host name and is not masked."""
    source = (Path(sys.modules["r2g"].__file__).parent / f"{module}.py").read_text()
    calls = re.findall(r"secrets_in\((?:[^()]|\([^()]*\))*\)", source)
    assert calls and all("source_type=" in c for c in calls if "conn" in c)


@pytest.mark.parametrize("root", [
    f"s3://KEY:pa/{SECRET}@b/x", f"s3:/KEY:{SECRET}@b/x", f"abfss:/c@a:{SECRET}/x", f"S3A:KEY:{SECRET}@b",
    f"s3:///KEY:{SECRET}@b/x", f"s3//KEY:{SECRET}@b/x", f"s3 ://KEY:{SECRET}@b/x", f"s3 ://{SECRET}@b/x",
    f"s3n:/KEY:{SECRET}@b/x", f"r2:/{SECRET}@b/x", f"/KEY:{SECRET}@b/x", f"s3://b/KEY:{SECRET}@c",
    f"s3:\\\\KEY:{SECRET}@b/x", f"s3:///KEY:12{SECRET}@b/x",
])
def test_a_delta_root_with_a_split_secret_or_a_missing_slash_is_refused(root):
    from r2g.cdc.delta_listener import DeltaCaptureError, resolve_root

    with pytest.raises(DeltaCaptureError) as err:
        resolve_root(root)
    assert SECRET not in str(err.value)
    for good in ("s3://bucket/a@b/c", "abfss://c@acct.dfs.core.windows.net/x@y", "s3://b/t=10:00/x",
                 "s3://b/t=10:00:00/x@y", "hdfs://nn:8020/a@b/x"):
        assert resolve_root(good) == good


def test_an_existing_local_delta_directory_is_read_whatever_its_name(tmp_path, monkeypatch):
    from r2g.cdc.delta_listener import resolve_root

    monkeypatch.chdir(tmp_path)
    for name in ("az:data", "team:lake@corp"):
        (tmp_path / name).mkdir()
        assert resolve_root(name) == str((tmp_path / name).resolve())


@pytest.mark.parametrize("damage", [
    lambda t: t.update(password=[SECRET]), lambda t: t.update(endpoint={"x": SECRET}),
])
def test_a_damaged_catalog_file_is_named_without_its_values(catalog, tmp_path, damage):
    catalog.add_target("t", "http://h:1", "d", "root", "pw")
    path = tmp_path / "catalog.json"
    data = json.loads(path.read_text())
    damage(data["targets"]["t"])
    path.write_text(json.dumps(data))
    with pytest.raises(ValueError, match=r"cannot be read: targets\.t\.") as err:
        CatalogManager(str(tmp_path)).list_targets()
    assert SECRET not in "".join(traceback.format_exception(err.value))
    path.write_text('{"targets": "' + SECRET)
    with pytest.raises(ValueError, match="cannot be read: file: Invalid JSON") as err:
        CatalogManager(str(tmp_path)).list_targets()
    assert SECRET not in "".join(traceback.format_exception(err.value))


def test_browsing_a_catalog_shows_a_service_name_with_a_space():
    from r2g.security import redact_asset_dump

    hint = {"service": "Prod Postgres", "host": f"u:{SECRET}@h"}
    assert redact_asset_dump({"connection_hint": hint})["connection_hint"] == {
        "service": "Prod Postgres", "host": "***"}


@pytest.mark.parametrize("name", ["key_passphrase", "credential", "gcp_credentials", "aws_access_key",
                                  "access-key", "private_key", "authorization", "pwd"])
def test_a_log_field_named_as_a_secret_is_masked(name):
    from r2g.log import _redact_secrets

    assert SECRET not in str(_redact_secrets(None, "info", {name: SECRET, "n": {name: SECRET}}))


class TestMcpLog:
    """The MCP SDK logs a request it refuses through ``logging``."""

    @pytest.mark.parametrize("line", [
        {"id": 2, "params": {"name": "add_source", "arguments": json.dumps(
            {"connection_string": f"postgresql://u:{SECRET}@h/d"})}},
        json.dumps({"jsonrpc": "2.0", "id": 2, "method": "tools/call", "params": {
            "name": "add_target", "arguments": {"password": SECRET}}})[:-1],
        {"params": {"name": "add_target", "arguments": {"password": SECRET}}},
        {"id": None, "params": {"name": "add_target", "arguments": {"password": SECRET}}},
        json.dumps({"jsonrpc": "2.0", "id": 7, "result": {"password": SECRET}}),
        json.dumps({"jsonrpc": "2.0", "id": SECRET, "result": {}}),
    ], ids=["arguments as a string", "cut short", "no id", "null id", "unknown response",
            "unknown response id"])
    def test_a_message_the_sdk_cannot_handle_over_stdio(self, tmp_path, line):
        import os
        import subprocess

        if isinstance(line, dict):
            line = json.dumps({"jsonrpc": "2.0", "method": "tools/call", **line})
        start = json.dumps({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {
            "protocolVersion": "2024-11-05", "capabilities": {},
            "clientInfo": {"name": "x", "version": "1"}}})
        ready = json.dumps({"jsonrpc": "2.0", "method": "notifications/initialized"})
        env = {**os.environ, "HOME": str(tmp_path), "R2G_CATALOG_DIR": str(tmp_path),
               "COLUMNS": "2000", "FASTMCP_LOG_LEVEL": "DEBUG",
               "PYTHONPATH": str(Path(sys.modules["r2g"].__file__).parents[1])}
        p = subprocess.run([sys.executable, "-c", "from r2g.main import app; app()", "mcp"],
                           input="\n".join((start, ready, line)) + "\n", env=env, cwd=tmp_path,
                           capture_output=True, text=True, timeout=60)
        assert '"id":1' in p.stdout, p.stderr
        assert "message left out" in p.stderr and SECRET not in p.stderr + p.stdout

    @pytest.fixture
    def seen(self):
        """What a handler added after r2g's MCP module was imported prints."""
        import io

        import r2g.mcp_server  # noqa: F401

        out = io.StringIO()
        handler = logging.StreamHandler(out)
        handler.setFormatter(logging.Formatter("%(levelname)s %(message)s"))
        root = logging.getLogger()
        level = root.level
        root.addHandler(handler)
        root.setLevel(logging.DEBUG)
        yield out
        root.removeHandler(handler)
        root.setLevel(level)

    @staticmethod
    def _log(source, file, logger="logging"):
        """Run *source* as if it were in the MCP SDK's *file*."""
        import mcp

        path = str(Path(mcp.__file__).parent / file)
        exec(compile(source, path, "exec"), {
            "logging": logging, "logger": logging.getLogger(logger), "S": SECRET})

    @pytest.mark.parametrize(("source", "file", "logger", "said"), [
        ("logging.warning(f'Failed: {S}')", "shared/session.py", "root",
         "WARNING message left out, as it may repeat a request (mcp/shared/session.py:1)"),
        ("logger.error(f'Bad {S}')", "server/sse.py", "mcp.server.sse", "(mcp/server/sse.py:1)"),
        ("logger.info('Took %s of type %5.1f%s', S, 1.0, S)", "server/x.py", "mcp.server.sse",
         "INFO Took ... of type ...... (mcp/server/x.py:1)"),
        ("try:\n  raise ValueError(S)\nexcept ValueError:\n  logger.exception('x')",
         "server/sse.py", "mcp.server.sse", "\nValueError: message left out"),
        ("logger.debug(S)", "server/sse.py", "mcp.server.sse", None),
        ("logging.debug(S)", "shared/session.py", "root", None),
    ])
    def test_the_sdks_own_lines(self, seen, source, file, logger, said):
        self._log(source, file, logger)
        text = seen.getvalue()
        assert SECRET not in text
        assert said in text if said else text == ""

    def test_a_logger_of_the_sdk_called_from_elsewhere(self, seen):
        logging.getLogger("mcp.server.streamable_http").error(SECRET)
        assert "(mcp.server.streamable_http:" in seen.getvalue() and SECRET not in seen.getvalue()

    def test_a_host_programs_records_are_left_alone(self, seen, monkeypatch):
        records = []
        handler = logging.Handler()
        handler.emit = records.append
        root = logging.getLogger()
        # Not pytest's own handlers, which an earlier test's `r2g mcp` may have scrubbing.
        mine = [h for h in root.handlers if getattr(h, "stream", None) is seen]
        monkeypatch.setattr(root, "handlers", [*mine, handler])
        logging.warning("order %s", 7)
        logging.getLogger("host").debug("%d items", 3)
        wrong = logging.LogRecord("root", 30, __file__, 1, "%d items", ("x",), None)
        assert root.filter(wrong) and wrong.args == ("x",)  # logging reports it, not r2g
        try:
            raise KeyError("k")
        except KeyError:
            logging.exception("failed")
        assert [(r.msg, r.args) for r in records] == [
            ("order %s", (7,)), ("%d items", (3,)), ("failed", ())]
        assert records[-1].exc_info and "KeyError: 'k'" in seen.getvalue()

    def test_the_filters_are_added_once_and_only_to_loggers(self):
        import r2g.mcp_server  # noqa: F401
        from r2g.log import _OmitMcpContents, omit_mcp_contents

        omit_mcp_contents()
        for name in (None, "mcp.server.sse", "mcp.server.lowlevel.server", "mcp.server.lowlevel"):
            found = [f for f in logging.getLogger(name).filters if isinstance(f, _OmitMcpContents)]
            assert len(found) == 1
        for handler in logging.getLogger().handlers:
            assert not any(isinstance(f, _OmitMcpContents) for f in handler.filters)
        import subprocess

        env = {"PATH": "", "PYTHONPATH": str(Path(sys.modules["r2g"].__file__).parents[1])}
        out = subprocess.run(
            [sys.executable, "-c", "import logging, r2g.mcp_server;"
             "print([h.filters for h in logging.getLogger().handlers])"],
            env=env, capture_output=True, text=True, timeout=60)
        assert out.stdout.strip() == "[[]]", out.stderr  # nothing on a host's handlers

    def test_r2g_mcp_scrubs_what_its_process_logs(self, monkeypatch):
        import r2g.mcp_server
        from r2g.log import _ScrubCredentials

        handler = logging.StreamHandler()
        monkeypatch.setattr(logging.getLogger(), "handlers", [handler])
        monkeypatch.setattr(r2g.mcp_server.mcp, "run", lambda transport: None)
        run_cli("mcp")
        assert [type(f) for f in handler.filters] == [_ScrubCredentials]

    def test_what_other_libraries_log_in_r2gs_own_process(self):
        import io

        from r2g.log import scrub_root_handlers

        out = io.StringIO()
        handler = logging.StreamHandler(out)
        root = logging.getLogger()
        root.addHandler(handler)
        try:
            scrub_root_handlers()
            scrub_root_handlers()
            assert len(handler.filters) == 1
            log = logging.getLogger("other")
            log.error("to %s", f"postgresql://u:{SECRET}@h/d")
            try:
                raise ValueError(f"postgresql://u:{SECRET}@h/d")
            except ValueError:
                log.exception("failed")
            handler.handle(logging.LogRecord("o", 40, "f", 1, "%d", ("x",), None))
        finally:
            root.removeHandler(handler)
        text = out.getvalue()
        assert "to postgresql://" in text and "Traceback" in text and SECRET not in text
