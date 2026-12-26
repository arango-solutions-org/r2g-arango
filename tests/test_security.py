from __future__ import annotations

import json
import os
import stat

import pytest
from cryptography.fernet import Fernet

from r2g.catalog import CatalogManager
from r2g.security import (
    ENC_PREFIX,
    SECRET_ENV,
    SECRET_FILENAME,
    CredentialCipher,
    SecretKeyError,
    load_secret_key,
    redact_connection_string,
    redact_for_display,
    resolve_env_ref,
    scrub_dsn_credentials,
)


class TestResolveEnvRef:
    def test_a_reference_reads_the_environment(self, monkeypatch):
        monkeypatch.setenv("R2G_TEST_REF", "from-env")
        assert resolve_env_ref("$R2G_TEST_REF") == "from-env"

    def test_an_unset_reference_is_returned_as_written(self, monkeypatch):
        monkeypatch.delenv("R2G_TEST_REF", raising=False)
        assert resolve_env_ref("$R2G_TEST_REF") == "$R2G_TEST_REF"

    @pytest.mark.parametrize("value", ["", "plain", "pa$$word", " $R2G_TEST_REF"])
    def test_anything_not_starting_with_a_dollar_is_unchanged(self, monkeypatch, value):
        monkeypatch.setenv("R2G_TEST_REF", "from-env")
        assert resolve_env_ref(value) == value


class TestScrubDsnCredentials:
    def test_scrubs_embedded_dsn_credentials(self):
        msg = "could not connect to postgresql://alice:s3cret@db.internal:5432/app"
        out = scrub_dsn_credentials(msg)
        assert "s3cret" not in out
        assert "alice" not in out
        assert "postgresql://***:***@db.internal:5432/app" in out

    def test_leaves_credential_free_text_untouched(self):
        assert scrub_dsn_credentials("plain error, no dsn") == "plain error, no dsn"
        assert scrub_dsn_credentials("") == ""


class TestLogRedactionProcessor:
    def test_processor_masks_sensitive_keys_and_dsns(self):
        from r2g.log import _redact_secrets

        event = {
            "event": "load_failed",
            "password": "hunter2",
            "connection_string": "postgresql://u:p@h:5432/d",
            "error": "timeout talking to postgresql://u:p@h:5432/d",
            "count": "5",
        }
        out = _redact_secrets(None, "error", dict(event))
        assert "hunter2" not in out["password"]
        assert ":p@" not in out["connection_string"]
        assert "u:p@" not in out["error"]
        assert out["count"] == "5"


class TestTracebacksHideLocals:
    """A logged exception must not print frame locals: they hold passwords, DSNs and
    secrets just decrypted from the catalog, which _redact_secrets cannot reach."""

    @pytest.fixture(autouse=True)
    def _restore_structlog(self):
        yield
        import structlog

        structlog.reset_defaults()

    def test_console_log_of_an_exception_omits_locals(self, capsys):
        from r2g.log import get_logger, setup_logging

        setup_logging(json_output=False)
        log = get_logger("test_tracebacks")

        def connect(password):
            raise RuntimeError("connection refused")

        try:
            # Built at run time: the traceback quotes source lines, so a literal
            # here would appear in the output whatever happens to the locals.
            connect("-".join(["sentinel", "pw", "91"]))
        except RuntimeError:
            log.exception("load_failed")
        out = capsys.readouterr().out
        assert "RuntimeError" in out and "connection refused" in out  # traceback still shown
        assert "sentinel-pw-91" not in out

    def test_json_log_of_an_exception_omits_locals(self, capsys):
        from r2g.log import get_logger, setup_logging

        setup_logging(json_output=True)
        log = get_logger("test_tracebacks_json")

        def connect(password):
            raise RuntimeError("connection refused")

        try:
            # Built at run time: the traceback quotes source lines, so a literal
            # here would appear in the output whatever happens to the locals.
            connect("-".join(["sentinel", "pw", "91"]))
        except RuntimeError:
            log.exception("load_failed")
        assert "sentinel-pw-91" not in capsys.readouterr().out

    @pytest.fixture
    def studio_key(self, monkeypatch):
        """A key in the environment, so the catalog creates no key file and logs nothing
        through a module logger cached on an earlier test's (closed) captured stdout."""
        from cryptography.fernet import Fernet

        monkeypatch.setenv(SECRET_ENV, Fernet.generate_key().decode("ascii"))

    def test_typer_hides_locals_of_an_uncaught_exception(self):
        """Older Typer releases, which r2g's dependency range allows, default to showing them."""
        from r2g.main import app

        assert app.pretty_exceptions_show_locals is False

    def test_studio_factory_hides_locals_without_the_cli(self, capsys, tmp_path, studio_key):
        """`uvicorn r2g.ui.server:create_app --factory` (the control-plane image) never
        runs the CLI callback that configures logging."""
        pytest.importorskip("fastapi")
        import structlog

        from r2g.log import get_logger
        from r2g.ui.server import create_app

        structlog.reset_defaults()
        create_app(catalog_dir=str(tmp_path))
        log = get_logger("test_tracebacks_factory")

        def connect(password):
            raise RuntimeError("connection refused")

        try:
            connect("-".join(["sentinel", "pw", "91"]))
        except RuntimeError:
            log.exception("load_failed")
        out = capsys.readouterr().out
        assert "connection refused" in out
        assert "sentinel-pw-91" not in out

    def test_studio_factory_keeps_an_existing_logging_configuration(self, tmp_path, studio_key):
        pytest.importorskip("fastapi")
        import structlog

        from r2g.log import setup_logging
        from r2g.ui.server import create_app

        setup_logging(json_output=True)
        create_app(catalog_dir=str(tmp_path))
        renderer = structlog.get_config()["processors"][-1]
        assert isinstance(renderer, structlog.processors.JSONRenderer)


@pytest.fixture
def tmp_catalog_dir(tmp_path, monkeypatch):
    monkeypatch.delenv(SECRET_ENV, raising=False)
    d = tmp_path / "cat"
    d.mkdir()
    return d


class TestCredentialCipher:
    def test_roundtrip_preserves_plaintext(self, tmp_catalog_dir):
        key = load_secret_key(tmp_catalog_dir)
        cipher = CredentialCipher(key)
        token = cipher.encrypt("super-secret-dsn")
        assert token.startswith(ENC_PREFIX)
        assert cipher.decrypt(token) == "super-secret-dsn"

    def test_encrypt_empty_stays_empty(self, tmp_catalog_dir):
        cipher = CredentialCipher(load_secret_key(tmp_catalog_dir))
        assert cipher.encrypt("") == ""
        assert cipher.decrypt("") == ""

    def test_idempotent_encrypt(self, tmp_catalog_dir):
        cipher = CredentialCipher(load_secret_key(tmp_catalog_dir))
        token = cipher.encrypt("x")
        assert cipher.encrypt(token) == token

    def test_plaintext_is_passed_through_on_decrypt(self, tmp_catalog_dir):
        cipher = CredentialCipher(load_secret_key(tmp_catalog_dir))
        assert cipher.decrypt("plaintext-legacy") == "plaintext-legacy"

    def test_wrong_key_fails_to_decrypt(self, tmp_catalog_dir):
        first = CredentialCipher(load_secret_key(tmp_catalog_dir))
        token = first.encrypt("payload")
        other = CredentialCipher(Fernet.generate_key())
        with pytest.raises(SecretKeyError):
            other.decrypt(token)

    def test_is_encrypted_flag(self, tmp_catalog_dir):
        cipher = CredentialCipher(load_secret_key(tmp_catalog_dir))
        assert cipher.is_encrypted(cipher.encrypt("abc")) is True
        assert cipher.is_encrypted("abc") is False


class TestKeyLoading:
    def test_env_var_wins_over_file(self, tmp_catalog_dir, monkeypatch):
        key = Fernet.generate_key()
        monkeypatch.setenv(SECRET_ENV, key.decode("ascii"))
        (tmp_catalog_dir / SECRET_FILENAME).write_bytes(Fernet.generate_key())
        loaded = load_secret_key(tmp_catalog_dir)
        assert loaded == key

    def test_env_var_must_be_valid_fernet_key(self, tmp_catalog_dir, monkeypatch):
        monkeypatch.setenv(SECRET_ENV, "not-a-fernet-key")
        with pytest.raises(SecretKeyError):
            load_secret_key(tmp_catalog_dir)

    def test_file_is_created_with_0600_permissions(self, tmp_catalog_dir):
        load_secret_key(tmp_catalog_dir)
        path = tmp_catalog_dir / SECRET_FILENAME
        assert path.exists()
        mode = stat.S_IMODE(os.stat(path).st_mode)
        assert mode == 0o600, f"expected 0o600, got {oct(mode)}"

    def test_existing_file_is_reused(self, tmp_catalog_dir):
        first = load_secret_key(tmp_catalog_dir)
        second = load_secret_key(tmp_catalog_dir)
        assert first == second

    def test_malformed_file_is_rejected(self, tmp_catalog_dir):
        (tmp_catalog_dir / SECRET_FILENAME).write_bytes(b"garbage")
        with pytest.raises(SecretKeyError):
            load_secret_key(tmp_catalog_dir)


class TestRedaction:
    def test_redact_for_display_short_value(self):
        assert redact_for_display("ab") == "***"

    def test_redact_for_display_shows_no_part_of_the_secret(self):
        assert redact_for_display("supersecret") == "***"

    def test_redact_for_display_empty(self):
        assert redact_for_display("") == ""

    def test_redact_for_display_encrypted_value(self):
        assert redact_for_display(ENC_PREFIX + "abc") == "***"

    def test_redact_connection_string_masks_password(self):
        out = redact_connection_string("postgresql://u:p@host:5432/db")
        assert "p" not in out.split("@")[0].split(":")[-1]
        assert ":***@" in out
        assert "host:5432" in out
        assert "/db" in out

    def test_redact_connection_string_preserves_username(self):
        out = redact_connection_string("postgresql://bob:hunter2@pg:5432/app")
        assert "bob:***@" in out

    def test_redact_connection_string_masks_snowflake_key_material(self):
        out = redact_connection_string(
            "snowflake://svc:@account/DB/SCHEMA"
            "?warehouse=WH"
            "&private_key_file=%2FUsers%2Fdemo%2Fsnowflake-key.p8"
            "&private_key_file_pwd=sentinel-passphrase"
        )
        assert "/Users/demo/snowflake-key.p8" not in out
        assert "snowflake-key.p8" not in out
        assert "sentinel-passphrase" not in out
        assert "private_key_file=%2A%2A%2A" in out
        assert "warehouse=WH" in out

    def test_redact_connection_string_masks_env_key_references(self):
        out = redact_connection_string(
            "snowflake://$SNOWFLAKE_USER:@$SNOWFLAKE_ACCOUNT/DB"
            "?private_key_file=$SNOWFLAKE_PRIVATE_KEY_FILE"
        )
        assert "SNOWFLAKE_PRIVATE_KEY_FILE" not in out
        assert "private_key_file=%2A%2A%2A" in out

    def test_redact_connection_string_handles_no_password(self):
        out = redact_connection_string("postgresql://bob@pg:5432/app")
        assert out == "postgresql://bob@pg:5432/app"

    @pytest.mark.parametrize("text", ["not-a-dsn", "$PG_SALES_CONN", "/data/exports/sales",
                                      "broker1:9092,broker2:9092"])
    def test_redact_connection_string_shows_a_string_with_no_credential(self, text):
        assert redact_connection_string(text) == text

    # Every secret below is "Tr0ub4"; each string is one libpq, a driver or r2g accepts, or a
    # mistyped one a driver echoes. Shown strings are rebuilt from parsed parts, so a
    # password r2g reads differently from the driver is never written out.
    @pytest.mark.parametrize("dsn, kept", [
        ("host=db.internal dbname=sales user=etl password=Tr0ub4", "host=db.internal"),
        ("host=db password='Tr0 ub4' user=etl", "user=etl"),
        ("host=db password='Tr0\\'ub4' user=etl", "host=db"),     # escaped quote
        ("host=db password=Tr0\\ ub4 user=etl", "host=db"),       # escaped space
        ("host=db password=x1y2z3 sslpassword=Tr0ub4", "host=db"),  # client-key passphrase
        ("postgresql://u:Tr0ub4@db/sales?sslpassword=Tr0ub4", "postgresql://u:***@db/sales"),
        ("postgresql://u:Tr#0ub4@db/sales", "@db/sales|***"),     # libpq's reading, else masked
        ("postgresql://u:Tr?0ub4@db/sales", "@db/sales|***"),
        ("postgresql://db/sales?user=u&password=Tr#0ub4", "db/sales|***"),
        ("clickhouse://u:Tr/0ub4@db:8123/sales", ""),
        ("Server=h;Database=d;Uid=sa;Pwd=Tr0ub4", "Server=h;Database=d;Uid=sa;Pwd=***"),
        ("Driver={ODBC 18};Server=h;Pwd={Tr;0ub4}}x};Uid=sa", "Server=h"),
        ('Server=h;Pwd="Tr0;ub4"', ""),                           # quoting r2g does not parse
        ("md:sales?motherduck_token=Tr0ub4", "md:sales?motherduck_token="),
        ("postgres:/u:Tr0ub4@db/sales", ""),                       # mistyped
    ])
    def test_redact_connection_string_never_shows_the_password(self, dsn, kept):
        out = redact_connection_string(dsn)
        for piece in ("Tr0ub4", "Tr0", "0ub4", "ub4"):
            assert piece not in out, out
        if not kept:
            assert out == "***"
        else:
            assert any(k in out for k in kept.split("|")), out

    def test_redact_connection_string_masks_an_overlong_string_whole(self):
        assert redact_connection_string("host=db " + "x" * 5000) == "***"

    def test_redact_source_dump_masks_secrets_in_source_params(self):
        from r2g.security import redact_source_dump

        out = redact_source_dump({
            "connection_string": "broker:9092",
            "source_params": {"schema_registry_url": "https://sr:Tr0ub4@registry:8081",
                              "sasl_plain_password": "Tr0ub4", "topic": "orders"},
        })
        assert "Tr0ub4" not in str(out)
        assert out["source_params"]["topic"] == "orders"
        assert "registry:8081" in out["source_params"]["schema_registry_url"]

    @pytest.mark.parametrize("text", [
        'missing "=" after "postgres:/u:Tr0ub4@h/db" in connection info string',
        "invalid dsn: postgres:u:Tr0ub4@h/db",
        'missing "=" after "postgres:/u:Tr/0ub4@h/db"',
        "missing \"=\" after \"postgres:/u:Tr'0ub4@h/db\"",
        'missing "=" after "postgres:/u:Tr@0ub4@h/db"',
    ])
    def test_scrub_dsn_credentials_masks_a_mistyped_dsn(self, text):
        out = scrub_dsn_credentials(text)
        assert "Tr" not in out and "0ub4" not in out and "***:***@h/db" in out

    # Real driver errors: libpq parses these without a server (port 1 refuses at once).
    @pytest.mark.parametrize("dsn", [
        "postgres:/u:Tr0ub4@127.0.0.1:1/d",
        "postgres:/u:Tr0ub4/x9z@127.0.0.1:1/d",
        "postgres:/u:Tr0'ub4x@127.0.0.1:1/d",
        "postgres:/u:Tr0ub4 x9z@127.0.0.1:1/d",
        "postgres:/u:Tr0ub4@x9z@127.0.0.1:1/d",
        "postgresql://u:Tr0ub4@x9z@127.0.0.1:1/d",
        "host=127.0.0.1 port=1 dbname=d password=Tr0ub4 x9z",
        "host=127.0.0.1 port=1 dbname=d password=Tr0ub4 x9z=1",
    ])
    def test_a_postgres_error_never_repeats_the_password(self, dsn):
        pytest.importorskip("psycopg")
        from r2g.connectors.postgres import PostgresConnector

        with pytest.raises(Exception) as caught:
            PostgresConnector(dsn).get_schema()
        message = str(caught.value)
        assert "Tr0ub4" not in message and "x9z" not in message, message

    # Third review: a secret r2g could not read as the driver reads it. Every word of a
    # connection string its display does not show is masked, case-insensitively.
    @pytest.mark.parametrize("dsn, echoed", [
        ("mysql://alice:Hq@Zr:KQXAsecret/JWVBpart@127.0.0.1:1/shop",
         "Port could not be cast to integer value as 'KQXAsecret'"),
        ("mysql://alice:Hq@KQXAsecret.invalid/JWVBpart@127.0.0.1:1/shop",
         "Can't connect to MySQL server on 'kqxasecret.invalid'"),
        ("postgresql://alice:Voil%C3%A0KQXAsecret@127.0.0.1:1/shop",
         'missing "=" after "KQXAsecret" in connection info string'),
        ("host=127.0.0.1 port=1 user=alice password:KQXAsecret",
         'missing "=" after "password:KQXAsecret" in connection info string'),
        ("host=127.0.0.1 port=1 password=KQXAsecret Jx", 'missing "=" after "Jx"'),
        ("postgresql://alice@KQXAsecret@127.0.0.1:1/shop",
         "failed to resolve host 'KQXAsecret@127.0.0.1'"),
        ("postgresql://127.0.0.1:1/shop?password=KQXAsecret&JWVBpart",
         'missing key/value separator "=" in URI query parameter: "JWVBpart"'),
        ("postgresql://alice:Hq@KQXAsecret.invalid/JWVBpart@127.0.0.1:1/shop?application_name="
         + "x" * 4100, "failed to resolve host 'KQXAsecret.invalid'"),
    ])
    def test_an_echoed_piece_of_the_secret_is_masked(self, dsn, echoed):
        from r2g.security import redact, secrets_in

        out = redact(echoed, secrets_in(dsn))
        for piece in ("KQXAsecret", "kqxasecret", "JWVBpart", "Jx"):
            assert piece not in out, out

    def test_a_short_secret_masks_whole_words_only(self):
        from r2g.security import redact

        assert redact("Unsupported source type 'oracle'; p was refused", ["p"]) == (
            "Unsupported source type 'oracle'; *** was refused"
        )

    @pytest.mark.parametrize("dsn", [
        "user=alice password=KQXAsecret; host=127.0.0.1 port=1",
        "port=1 host=127.0.0.1 user=alice password=KQXAsecret;",
        "host=127.0.0.1 password='WGCZV;KQXAsecret' dbname=d",
        "postgresql://alice:KQXAsecret/shop",
        "postgresql://alice@KQXAsecret@127.0.0.1:1/shop",
        "postgresql://alice@h/shop password=KQXAsecret",
        "postgresql://alice@h/shop?sslmode=require password=KQXAsecret",
        "postgresql://alice@h/shop?sslmode=require;password=KQXAsecret",
        "postgresql://h/shop?password=KQXAsecret&JWVBpart",
        "postgresql://alice;KQXAsecret@db/shop",
        "mysql://alice:KQXAsecret/shop",
        "postgres:/alice:KQXAsecret/shop",
        "user=alice:KQXAsecret host=db",
        "host=alice:KQXAsecret@db dbname=shop",
        "dbname=postgresql://alice:KQXAsecret@db/shop",
        "dbname='host=db password=KQXAsecret'",
        "Server=tcp:db,1433;Uid=alice:KQXAsecret;Database=shop",
    ])
    def test_a_display_shows_no_part_of_a_mistyped_secret(self, dsn):
        out = redact_connection_string(dsn)
        assert "KQXAsecret" not in out and "JWVBpart" not in out, out

    @pytest.mark.parametrize("source_type, dsn", [
        ("mysql", "mysql://alice:Hq@Zr:KQXAsecret/JWVBpart@127.0.0.1:1/shop"),
        ("sqlserver", "mssql://alice:Hq@Zr:KQXAsecret/JWVBpart@127.0.0.1:1/shop"),
        ("snowflake", "snowflake://alice:Hq@Zr:KQXAsecret/JWVBpart@acct.invalid/DB"),
    ])
    def test_a_connector_refusing_its_connection_string_does_not_repeat_it(self, source_type, dsn):
        from r2g.connectors.base import create_source_connector

        try:
            connector = create_source_connector(source_type, dsn)
            connector.get_schema()
        except ImportError:
            pytest.skip(f"{source_type} driver not installed")
        except Exception as e:  # noqa: BLE001 - any failure, so long as it is masked
            assert "KQXAsecret" not in str(e) and "JWVBpart" not in str(e), str(e)

    def test_the_kafka_registry_error_masks_the_registry_password(self, monkeypatch):
        from r2g.connectors.kafka_source import KafkaConnector as KafkaSource

        url = "http://alice:KQXA secret@127.0.0.1:1"
        source = KafkaSource("broker:9092", schema_registry_url=url, topic="orders")

        class Registry:
            def get_latest_version(self, subject):
                raise ConnectionError(f"{url}: Connection refused")

        monkeypatch.setattr(source, "_registry_client", lambda: Registry())
        with pytest.raises(RuntimeError) as caught:
            source.get_schema()
        assert "KQXA" not in str(caught.value) and "secret" not in str(caught.value)
        assert caught.value.__cause__ is None

    def test_scrub_dsn_credentials_is_linear(self):
        import time

        start = time.perf_counter()
        scrub_dsn_credentials("host=127.0.0.1 " + "a:" * 100_000 + " x@y " + "a:" * 100_000)
        assert time.perf_counter() - start < 1.0

    # Fourth review.
    @pytest.mark.parametrize("dsn, echoed", [
        ("clickhouse://default:Ab3\u00adSecret9/x@127.0.0.1:1/shop",
         "Port could not be cast to integer value as 'Ab3\\xadSecret9'"),
        ("clickhouse://default:Ab3\u200bSecret9/x@127.0.0.1:1/shop",
         "Port could not be cast to integer value as 'Ab3\\u200bSecret9'"),
        ("mssql://sa:x7@Zq4S\u00e9cret9.invalid/y@db.invalid/shop",
         "b'...does not exist (zq4s\\xc3\\xa9cret9.invalid)'"),
    ])
    def test_an_escaped_piece_of_the_secret_is_masked(self, dsn, echoed):
        from r2g.security import redact, secrets_in

        out = redact(echoed, secrets_in(dsn))
        assert "Secret9" not in out and "cret9" not in out, out

    def test_a_masked_error_keeps_the_engine_name(self):
        from r2g.security import redact, secrets_in

        dsn = "mysql://alice:Hq@Zr:KQXAsecret/JWVBpart@127.0.0.1:1/shop"
        out = redact("Can't connect to MySQL server on 'zr'", secrets_in(dsn))
        assert "MySQL" in out and "zr" not in out

    def test_source_params_show_only_known_harmless_values(self):
        from r2g.security import redact_source_dump

        out = redact_source_dump({"connection_string": "broker:9092", "source_params": {
            "password": 482913, "basic.auth.user.info": "SRKEY:Zq4Secret9a",
            "sasl.jaas.config": 'x password="Zq4Secret9b";', "delimiter": ";", "has_header": True,
        }})["source_params"]
        assert "Zq4Secret9" not in str(out) and "482913" not in str(out)
        assert out["delimiter"] == ";" and out["has_header"] is True

    def test_a_target_endpoint_is_masked(self):
        from r2g.security import redact_target_dump

        out = redact_target_dump({"endpoint": "https://root:Zq4Secret9@arango.invalid:8529",
                                  "password": ""})
        assert out["endpoint"] == "https://root:***@arango.invalid:8529"

    @pytest.mark.parametrize("dsn, shown", [
        ("postgresql://myadmin%40mydemoserver:x@srv.example.com:5432/postgres",
         "myadmin%40mydemoserver:***@srv.example.com:5432/postgres"),
        ("postgresql://u:x@/d?host=/var/run/postgresql", "%2Fvar%2Frun%2Fpostgresql/d"),
        ("postgresql://u:x@h/My%20Shop", "@h/My%20Shop"),
        ("host=/tmp dbname=d", "host=/tmp"),
        ("C:\\data\\shop.csv", "C:\\data\\shop.csv"),
        ("SASL_SSL://broker:9092", "SASL_SSL://broker:9092"),
        ("postgresql://u:x@h/d?sslrootcert=/etc/ssl/certs/root.crt", "sslrootcert=/etc/ssl/certs/root.crt"),
        ("snowflake://u:x@acct/DB/S?warehouse=WH&include_views=true", "include_views=true"),
    ])
    def test_a_legitimate_source_stays_identifiable(self, dsn, shown):
        pytest.importorskip("psycopg") if dsn.startswith("postgresql") else None
        assert shown in redact_connection_string(dsn)

    def test_scrub_and_redact_stay_fast_on_adversarial_input(self):
        import time

        from r2g.security import redact, secrets_in

        dsn = "postgresql://u@db.invalid/d?application_name=" + "(a" * 64_000 + "@%zz"
        start = time.perf_counter()
        scrub_dsn_credentials(dsn)
        redact(f'invalid "{dsn}"', secrets_in(dsn))
        words = "clickhouse://u:p@127.0.0.1:" + "\x01".join(f"w{i}" for i in range(20_000)) + "/d"
        redact(f"Port could not be cast as '{words}'", secrets_in(words))
        assert time.perf_counter() - start < 2.0

    def test_sampler_errors_are_masked_as_r2g_masks_them(self):
        import relational_schema_analyzer.fk_inference as rsa_fk

        from r2g import fk_inference

        assert rsa_fk._masked is fk_inference._masked

        class Sampler:
            connection_string = "postgresql://app:x7@Zq4Secret9/y@db.invalid/shop"

        out = fk_inference._masked(Sampler(), OSError("failed to resolve host 'Zq4Secret9'"))
        assert "Zq4Secret9" not in out

    def test_connect_log_lines_show_the_masked_source(self, monkeypatch):
        import structlog
        from structlog.testing import capture_logs

        from r2g.connectors.mysql import MySQLConnector

        # Module loggers are cached on first use, on whatever configuration was then in force.
        monkeypatch.setattr("r2g.connectors.mysql.logger", structlog.get_logger("test"))
        connector = MySQLConnector("mysql://app:x7@lm/Zq4Secret9@db.invalid/shop")
        monkeypatch.setattr(connector, "_connect", lambda: (_ for _ in ()).throw(OSError("no")))
        with capture_logs() as logs, pytest.raises(Exception):
            connector.get_schema()
        assert logs and "Zq4Secret9" not in str(logs)

    def test_redact_connection_string_empty(self):
        assert redact_connection_string("") == ""



class TestSurfacesHideSecrets:
    """Every way a connection string, endpoint or request body comes back out."""

    SECRET = "Sekr3tPa55w0rd"

    @pytest.fixture
    def studio(self, tmp_path, monkeypatch):
        pytest.importorskip("fastapi")
        from cryptography.fernet import Fernet
        from fastapi.testclient import TestClient

        from r2g.catalog import CatalogManager
        from r2g.ui.server import create_app

        monkeypatch.setenv(SECRET_ENV, Fernet.generate_key().decode("ascii"))
        monkeypatch.setenv("R2G_CATALOG_DIR", str(tmp_path))
        client = TestClient(create_app(catalog_dir=str(tmp_path)), base_url="http://localhost")
        return client, CatalogManager(str(tmp_path))

    def test_a_long_malformed_connection_string_is_masked_fast(self):
        """relational-schema-analyzer's reading is quadratic in a run of word characters."""
        import time

        from r2g.connectors.base import create_source_connector

        start = time.perf_counter()
        with pytest.raises(ValueError) as err:
            create_source_connector("mysql", "mysql://" + "a" * 80_000)
        assert time.perf_counter() - start < 2.0
        assert "aaaa" not in str(err.value)

    @pytest.mark.parametrize("conn", [
        "mysql://alice@db:Sekr3t\rPa55w0rd/sales",
        "mysql://alice@db:Sekr3t\tPa55w0rd/sales",
        "clickhouse://alice:Sekr3t\nPa55w0rd/default",
    ])
    def test_a_line_break_in_a_mistyped_password_is_masked(self, conn):
        """Python's URL parser deletes tabs and line breaks, so the error quotes the
        password's halves joined."""
        from r2g.security import redact, secrets_in

        out = redact(f"Port could not be cast to integer value as '{self.SECRET}'",
                     secrets_in(conn))
        assert "sekr3t" not in out.lower() and "pa55w0rd" not in out.lower()

    def test_a_line_break_in_a_mistyped_mysql_password_stays_out_of_the_error(self):
        from r2g.connectors.base import create_source_connector

        with pytest.raises(ValueError) as err:
            create_source_connector("mysql", "mysql://alice@db:Sekr3t\rPa55w0rd/sales")
        assert "sekr3t" not in str(err.value).lower()

    def test_a_kafka_registry_url_token_stays_out_of_the_schema_error(self):
        pytest.importorskip("confluent_kafka.schema_registry")
        from r2g.connectors.kafka_source import KafkaConnector

        connector = KafkaConnector(
            "127.0.0.1:1", schema_registry_url="registry.invalid:8081/?token=T0k3nV4lu3",
            topic="t",
        )
        with pytest.raises(RuntimeError) as err:
            connector.get_schema()
        assert "T0k3nV4lu3" not in str(err.value)

    def test_project_and_catalog_endpoints_are_masked_in_the_studio(self, studio):
        client, catalog = studio
        endpoint = f"http://root:{self.SECRET}@127.0.0.1:1"
        assert client.post("/api/targets", json={
            "name": "tp", "endpoint": endpoint, "database": "graphdb", "username": "root",
            "password": "pw",
        }).status_code == 201
        catalog.add_source("s1", "csv", "/nonexistent/a.csv")
        catalog.create_project("p1", "s1", "/nonexistent/m.yaml", target_name="tp")
        assert client.post("/api/catalogs", json={
            "name": "om1", "provider_type": "openmetadata",
            "endpoint": f"https://alice:{self.SECRET}@om.invalid/api",
        }).status_code == 201
        for path in ("/api/projects", "/api/projects/p1", "/api/catalogs"):
            body = client.get(path).text
            assert self.SECRET not in body, path
        assert client.get("/api/projects/p1").json()["arango_endpoint"] == (
            "http://root:***@127.0.0.1:1"
        )

    def test_project_endpoints_are_masked_over_mcp(self, studio):
        pytest.importorskip("mcp")
        from unittest.mock import patch

        from r2g import mcp_server

        _, catalog = studio
        catalog.add_target("tp", f"http://root:{self.SECRET}@127.0.0.1:1", "graphdb", "root",
                           "pw")
        catalog.add_source("s1", "csv", "/nonexistent/a.csv")
        catalog.create_project("p1", "s1", "/nonexistent/m.yaml", target_name="tp")
        with patch("r2g.mcp_server._get_catalog", return_value=catalog):
            out = [mcp_server.get_project("p1"), mcp_server.list_projects(),
                   mcp_server.resource_projects()]
        assert self.SECRET not in str(out)

    def test_the_studio_does_not_repeat_a_refused_request_body(self, studio):
        client, _ = studio
        r = client.post("/api/sources", json={
            "source_type": "postgresql",
            "connection_string": f"postgresql://alice:{self.SECRET}@db.invalid/sales",
        })
        assert r.status_code == 422
        assert r.json()["detail"][0]["loc"] == ["body", "name"]
        assert self.SECRET not in r.text

    def test_mcp_does_not_repeat_refused_tool_arguments(self):
        pytest.importorskip("mcp")
        import asyncio

        from r2g import mcp_server

        async def call():
            await mcp_server.mcp.call_tool("add_source", {
                "source_type": "postgresql",
                "connection_string": f"postgresql://alice:{self.SECRET}@db.invalid/sales",
            })

        with pytest.raises(Exception) as err:
            asyncio.run(call())
        assert "Field required" in str(err.value)
        assert "input_value" not in str(err.value)
        assert "ekr3tPa55w0rd" not in str(err.value)


class TestCatalogEncryption:
    def test_source_connection_string_is_encrypted_at_rest(self, tmp_catalog_dir, monkeypatch):
        monkeypatch.delenv(SECRET_ENV, raising=False)
        mgr = CatalogManager(tmp_catalog_dir)
        mgr.add_source(
            name="pg",
            source_type="postgresql",
            connection_string="postgresql://u:secret@host/db",
        )
        catalog_json = (tmp_catalog_dir / "catalog.json").read_text()
        assert "secret" not in catalog_json
        assert ENC_PREFIX in catalog_json

    def test_source_connection_string_round_trips_via_manager(self, tmp_catalog_dir):
        mgr = CatalogManager(tmp_catalog_dir)
        mgr.add_source(
            name="pg",
            source_type="postgresql",
            connection_string="postgresql://u:secret@host/db",
        )
        roundtrip = mgr.get_source("pg")
        assert roundtrip is not None
        assert roundtrip.connection_string == "postgresql://u:secret@host/db"

    def test_legacy_plaintext_catalog_is_readable(self, tmp_catalog_dir):
        catalog_path = tmp_catalog_dir / "catalog.json"
        catalog_path.write_text(json.dumps({
            "sources": {
                "pg": {
                    "name": "pg",
                    "source_type": "postgresql",
                    "connection_string": "postgresql://u:legacy@host/db",
                    "description": "",
                    "owner": "",
                    "source_params": {},
                    "created_at": "2026-04-16T00:00:00+00:00",
                    "updated_at": "2026-04-16T00:00:00+00:00",
                },
            },
            "snapshots": {},
            "projects": {},
            "load_history": [],
            "targets": {},
        }))
        mgr = CatalogManager(tmp_catalog_dir)
        src = mgr.get_source("pg")
        assert src.connection_string == "postgresql://u:legacy@host/db"

    def test_saving_upgrades_legacy_plaintext_to_encrypted(self, tmp_catalog_dir):
        catalog_path = tmp_catalog_dir / "catalog.json"
        catalog_path.write_text(json.dumps({
            "sources": {
                "pg": {
                    "name": "pg",
                    "source_type": "postgresql",
                    "connection_string": "postgresql://u:legacy@host/db",
                    "description": "",
                    "owner": "",
                    "source_params": {},
                    "created_at": "2026-04-16T00:00:00+00:00",
                    "updated_at": "2026-04-16T00:00:00+00:00",
                },
            },
            "snapshots": {},
            "projects": {},
            "load_history": [],
            "targets": {},
        }))
        mgr = CatalogManager(tmp_catalog_dir)
        mgr.update_source("pg", description="touched")
        on_disk = catalog_path.read_text()
        assert "legacy" not in on_disk
        assert ENC_PREFIX in on_disk

    def test_target_password_is_encrypted_at_rest(self, tmp_catalog_dir):
        mgr = CatalogManager(tmp_catalog_dir)
        mgr.add_target(
            name="g",
            endpoint="http://localhost:8529",
            database="_system",
            username="root",
            password="VERY-SECRET",
        )
        on_disk = (tmp_catalog_dir / "catalog.json").read_text()
        assert "VERY-SECRET" not in on_disk
        got = mgr.get_target("g")
        assert got.password == "VERY-SECRET"

    def test_target_empty_password_stays_empty(self, tmp_catalog_dir):
        mgr = CatalogManager(tmp_catalog_dir)
        mgr.add_target(name="g", password="", database="graphdb")
        assert mgr.get_target("g").password == ""
        on_disk = (tmp_catalog_dir / "catalog.json").read_text()
        assert '"password": ""' in on_disk
