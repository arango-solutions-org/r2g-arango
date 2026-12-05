from __future__ import annotations

import os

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
    """Stand in for the control plane's SDK policy module (P14.13), which is not installed
    here, so a Studio under a control plane starts. A test replaces it to check the refusal.
    """
    import importlib.util
    import sys
    import types

    if importlib.util.find_spec("control_plane_sdk") is None:
        policy = types.ModuleType("control_plane_sdk.policy")
        policy.TARGET_KINDS = ("ontology-term", "optional-ontology-term")  # type: ignore[attr-defined]
        monkeypatch.setitem(sys.modules, "control_plane_sdk.policy", policy)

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
