from __future__ import annotations

import os
from pathlib import Path

import pytest

from r2g.types import Column, ForeignKey, Schema, Table


def pytest_configure(config):
    """Pin the width before collection imports ``r2g.main``: its module-level Rich console
    keeps a ``COLUMNS`` it finds at import, so the per-test pin below cannot replace it."""
    os.environ["COLUMNS"] = "200"


@pytest.fixture(autouse=True)
def _testclient_host(monkeypatch):
    """FastAPI's TestClient addresses every request to ``testserver``; an open,
    loopback-bound Studio answers only local names unless told otherwise."""
    monkeypatch.setenv("R2G_ALLOWED_HOSTS", "testserver")


@pytest.fixture
def named_database(monkeypatch):
    """Name the ArangoDB database, which has no default, for CLI tests about something else."""
    monkeypatch.setenv("ARANGO_DB", "graphdb")


@pytest.fixture(autouse=True)
def _wide_terminal(monkeypatch):
    """Pin a wide terminal for the whole suite.

    Typer/Rich wrap ``--help`` output to the terminal width; CI's narrow default
    (80) splits option/argument tokens across lines and breaks the substring
    assertions in the CLI help tests. Forcing a wide width keeps them stable
    regardless of where the suite runs.
    """
    monkeypatch.setenv("COLUMNS", "200")


@pytest.fixture(autouse=True)
def _control_plane_sdk_policy(monkeypatch):
    """Stand in for the two modules of the control plane's SDK that a Studio checks for at
    start (P14.13, P14.5): the SDK is not installed here. A test replaces one to check the
    refusal."""
    import importlib.util
    import sys
    import types

    if importlib.util.find_spec("control_plane_sdk") is None:
        policy = types.ModuleType("control_plane_sdk.policy")
        policy.TARGET_KINDS = ("ontology-term", "optional-ontology-term")  # type: ignore[attr-defined]
        monkeypatch.setitem(sys.modules, "control_plane_sdk.policy", policy)
        monkeypatch.setitem(sys.modules, "control_plane_sdk.browser",
                            types.ModuleType("control_plane_sdk.browser"))


@pytest.fixture(autouse=True)
def _unscrubbed_log_handlers():
    """Undo ``scrub_root_handlers()`` after each test. ``r2g mcp`` calls it for a process of
    its own; under ``CliRunner`` it reaches pytest's log handlers, which last the whole run,
    and would rewrite what every later test reads from ``caplog``.
    """
    import logging

    from r2g.log import _ScrubCredentials

    yield
    for handler in logging.getLogger().handlers:
        for log_filter in [f for f in handler.filters if isinstance(f, _ScrubCredentials)]:
            handler.removeFilter(log_filter)


#: The developer's own ``.env``. CI has none, so no unit test may depend on it.
REPO_DOTENV = Path(__file__).resolve().parents[1] / ".env"


@pytest.fixture(autouse=True)
def _no_developer_dotenv(request, monkeypatch):
    """Give each unit test the environment CI gives it: none of the repo's ``.env``.

    The ``.env`` reaches a test two ways, and both are closed here:

    * ``tests/integration/conftest.py`` loads it into the process when the
      suite is collected, so every later test inherits its values. A variable
      whose value is the one ``.env`` holds is removed for the test.
    * The CLI's app callback calls ``load_dotenv(".env")``, which puts a value
      back after a test removed it (a ``monkeypatch.delenv("PG_CONN")`` was
      undone this way). Loading the default ``.env`` is made a no-op; an
      explicit ``--env-file`` elsewhere still loads.

    Integration tests keep the ``.env``: their credentials come from it.
    """
    if "integration" in request.node.path.parts:
        return
    import dotenv

    if REPO_DOTENV.is_file():
        for key, value in dotenv.dotenv_values(REPO_DOTENV).items():
            if value is not None and os.environ.get(key) == value:
                monkeypatch.delenv(key)

    real_load = dotenv.load_dotenv
    defaults = {REPO_DOTENV, (Path.cwd() / ".env").resolve()}

    def load_dotenv(dotenv_path=None, *args, **kwargs):
        if dotenv_path is None or Path(dotenv_path).resolve() in defaults:
            return False
        return real_load(dotenv_path, *args, **kwargs)

    monkeypatch.setattr(dotenv, "load_dotenv", load_dotenv)


SAMPLE_ROWS = [
    ("1", "Alice", "alice@example.com", "30", "true"),
    ("2", "Bob", "bob@example.com", "25", "true"),
    ("3", "Carol", "carol@example.com", "42", "false"),
    ("4", "Dan", "dan@example.com", "19", "true"),
    ("5", "Eve", "eve@example.com", "55", "false"),
]


@pytest.fixture
def sample_csv(tmp_path):
    path = tmp_path / "sample.csv"
    lines = ["id,name,email,age,active"] + [",".join(row) for row in SAMPLE_ROWS]
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return str(path)


@pytest.fixture
def sample_tsv(tmp_path):
    path = tmp_path / "sample.tsv"
    lines = ["id\tname\temail\tage\tactive"] + ["\t".join(row) for row in SAMPLE_ROWS]
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return str(path)


@pytest.fixture
def sample_schema() -> Schema:
    users = Table(
        name="users",
        columns=[
            Column(name="id", data_type="integer", is_nullable=False, is_primary_key=True),
            Column(name="name", data_type="text", is_nullable=False),
            Column(name="email", data_type="text", is_nullable=True),
        ],
        primary_key=["id"],
        foreign_keys=[],
    )
    orders = Table(
        name="orders",
        columns=[
            Column(name="id", data_type="integer", is_nullable=False, is_primary_key=True),
            Column(name="user_id", data_type="integer", is_nullable=False),
            Column(name="total", data_type="numeric", is_nullable=True),
        ],
        primary_key=["id"],
        foreign_keys=[
            ForeignKey(
                column="user_id",
                foreign_table="users",
                foreign_column="id",
                constraint_name="orders_user_id_fkey",
            ),
        ],
    )
    return Schema(tables={"users": users, "orders": orders})


@pytest.fixture
def shared_edge_collection():
    """Two relationships, orders->users and orders->products, written to one edge
    collection, ``links`` (r2g-arango#160), and the one named-graph definition ArangoDB
    must be given for it: two definitions of one collection fail with ERR 1920."""
    from r2g.types import CollectionMapping, EdgeDefinition, MappingConfig

    def table(name: str, *refs: str) -> Table:
        cols = [Column(name="id", data_type="integer", is_nullable=False, is_primary_key=True)]
        cols += [Column(name=f"{r}_id", data_type="integer", is_nullable=False) for r in refs]
        return Table(name=name, columns=cols, primary_key=["id"], foreign_keys=[
            ForeignKey(column=f"{r}_id", foreign_table=r, foreign_column="id") for r in refs])

    schema = Schema(tables={"users": table("users"), "products": table("products"),
                            "orders": table("orders", "users", "products")})
    config = MappingConfig(
        collections={t: CollectionMapping(source_table=t, target_collection=t)
                     for t in ("users", "products", "orders")},
        edges=[EdgeDefinition(edge_collection="links", from_collection="orders",
                              to_collection=r, from_field=f"{r}_id", to_field="id")
               for r in ("users", "products")],
    )
    expected = [{"edge_collection": "links", "from_vertex_collections": ["orders"],
                 "to_vertex_collections": ["users", "products"]}]
    return schema, config, expected


@pytest.fixture
def _cli_logging(monkeypatch):
    """Keep r2g's logger off CliRunner's stream, which closes after the invocation (a
    cached logger pointed at it breaks every later test that logs)."""
    import sys

    import structlog

    def _stderr(*_args, **_kwargs) -> None:
        structlog.configure(
            wrapper_class=structlog.make_filtering_bound_logger(0),
            logger_factory=structlog.PrintLoggerFactory(file=sys.stderr),
            cache_logger_on_first_use=False,
        )

    monkeypatch.setattr("r2g.log.setup_logging", _stderr)
    monkeypatch.setattr("r2g.main.setup_logging", _stderr)
    _stderr()
    # r2g.main's module logger may already be bound to a stream an earlier test closed.
    monkeypatch.setattr("r2g.main.log", structlog.get_logger("r2g.main"))
    yield
    structlog.reset_defaults()
