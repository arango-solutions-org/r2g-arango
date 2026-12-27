"""Nothing in r2g picks ArangoDB's ``_system`` database for the user, and the CLI and the
MCP server refuse it when it is named (PRD §5).

``_system`` holds ArangoDB's own accounts and settings. A load that forgot ``--database``
used to write a graph into it without a word, so the name is now required.
"""

import inspect
import os
import subprocess
import sys
from pathlib import Path

import click
import pytest
import typer.main
from fastapi.testclient import TestClient
from typer.testing import CliRunner

from r2g import mcp_server
from r2g.catalog import CatalogManager
from r2g.connectors.arango_reader import ArangoIntrospector
from r2g.connectors.arango_writer import ArangoWriter
from r2g.forge.dialects import arango
from r2g.generators.arangoimport import ArangoImportGenerator, CsvImportGenerator
from r2g.main import app
from r2g.security import refuse_system_database
from r2g.types import CollectionMapping, Column, MappingConfig, Schema, Table
from r2g.ui.server import create_app

ROOT = Path(__file__).resolve().parent.parent


def _commands(group, path=()):
    for name, command in group.commands.items():
        if hasattr(command, "commands"):
            yield from _commands(command, (*path, name))
        else:
            yield " ".join((*path, name)), command


COMMANDS = dict(_commands(typer.main.get_command(app)))
WITH_DATABASE = sorted(
    name for name, command in COMMANDS.items()
    if any("--database" in param.opts for param in command.params)
)


def test_the_commands_that_write_are_covered():
    assert {
        "stream", "cdc-start", "kafka-start", "selective-reload", "generate-import",
        "generate-csv-import", "project create", "target add",
    } <= set(WITH_DATABASE)


def test_no_option_defaults_to_system():
    assert [
        (name, param.opts) for name, command in COMMANDS.items()
        for param in command.params if param.default == "_system"
    ] == []


@pytest.mark.parametrize("name", WITH_DATABASE)
def test_database_is_required_and_reads_arango_db(name):
    option = next(p for p in COMMANDS[name].params if "--database" in p.opts)
    assert option.required
    assert option.envvar == "ARANGO_DB"


@pytest.fixture
def files(tmp_path):
    (tmp_path / "schema.json").write_text('{"tables": {}}')
    (tmp_path / "mapping.yaml").write_text("collections: {}\nedges: []\n")
    return tmp_path


def _generate(files, *args, env):
    out = files / "import.sh"
    result = CliRunner().invoke(app, [
        "generate-import", "--config", str(files / "mapping.yaml"),
        "--data-dir", str(files), "--output", str(out), *args,
    ], env=env)
    return result, out


def test_a_command_without_a_database_stops_before_doing_anything(files):
    result, out = _generate(files, env={"ARANGO_DB": ""})
    assert result.exit_code == 2
    # CI colours the message, and the codes split the option's name.
    assert "--database" in click.unstyle(result.output)
    assert not out.exists()


def test_arango_db_supplies_the_name(files):
    result, out = _generate(files, env={"ARANGO_DB": "shop"})
    assert result.exit_code == 0, result.output
    assert "shop" in out.read_text()


@pytest.mark.parametrize("tool, argument", [
    (mcp_server.create_project, "arango_database"),
    (mcp_server.add_target, "database"),
])
def test_mcp_tools_require_the_database(tool, argument):
    assert inspect.signature(tool).parameters[argument].default is inspect.Parameter.empty


def test_no_mcp_tool_defaults_to_system():
    tools = [f for _, f in inspect.getmembers(mcp_server, inspect.isfunction)
             if f.__module__ == mcp_server.__name__]
    assert [f.__name__ for f in tools
            if any(p.default == "_system" for p in inspect.signature(f).parameters.values())] == []


def test_the_example_environment_does_not_restore_the_default():
    lines = (ROOT / ".env.example").read_text().splitlines()
    assert "ARANGO_DB=_system" not in lines


LIBRARY = [
    (ArangoWriter, "database", ()),
    (ArangoIntrospector, "database", ()),
    (ArangoImportGenerator, "database", (MappingConfig(),)),
    (CsvImportGenerator, "database", (MappingConfig(), Schema(tables={}))),
]


@pytest.mark.parametrize("named", [None, "", "  "])
@pytest.mark.parametrize("cls, argument, args", LIBRARY, ids=lambda v: getattr(v, "__name__", ""))
def test_library_classes_require_the_database(cls, argument, args, named):
    with pytest.raises(ValueError, match="there is no default"):
        cls(*args)
    with pytest.raises(ValueError, match="there is no default"):
        cls(*args, **{argument: named})
    cls(*args, **{argument: "graphdb"})


def test_the_catalog_requires_the_database(tmp_path):
    catalog = CatalogManager(str(tmp_path))
    catalog.add_source("s", "csv", "/x")
    with pytest.raises(ValueError, match="there is no default"):
        catalog.add_target("t", "http://h")
    with pytest.raises(ValueError, match="there is no default"):
        catalog.create_project("p", "s", "/m.yaml")
    assert not catalog.list_targets() and not catalog.list_projects()

    catalog.add_target("t", "http://h", "graphdb")
    assert catalog.create_project("p", "s", "/m.yaml", target_name="t").arango_database == "graphdb"


def test_the_studio_api_requires_the_database(tmp_path):
    client = TestClient(create_app(catalog_dir=str(tmp_path)), base_url="http://localhost")
    CatalogManager(str(tmp_path)).add_source("s", "csv", "/x")
    for body in ({"name": "t"}, {"name": "t", "database": " "}):
        assert client.post("/api/targets", json=body).status_code == 422
    refused = client.post("/api/projects", json={"name": "p", "source_name": "s"})
    assert refused.status_code == 400 and "there is no default" in refused.json()["detail"]
    assert client.get("/api/projects").json() == [] and client.get("/api/targets").json() == []

    assert client.post("/api/targets", json={"name": "t", "database": "graphdb"}).status_code == 201
    made = client.post("/api/projects", json={"name": "p", "source_name": "s", "target_name": "t"})
    assert made.status_code == 201 and made.json()["arango_database"] == "graphdb"


@pytest.mark.parametrize("bulk", [False, True])
def test_the_forge_loader_stops_without_arango_db(tmp_path, bulk):
    template = arango._BULK_LOADER_TEMPLATE if bulk else arango._LOADER_TEMPLATE
    script = tmp_path / "load.py"
    script.write_text(template.format(seed=1))
    for name in ("forge.collections.json", "forge.rows.json", "forge.bulk.json"):
        (tmp_path / name).write_text("{}")
    env = {k: v for k, v in os.environ.items() if k != "ARANGO_DB"}
    done = subprocess.run([sys.executable, str(script)], env=env, capture_output=True, text=True, timeout=60)
    assert done.returncode == 2 and "ARANGO_DB" in done.stderr


@pytest.mark.parametrize("name", [
    "_system", "_SYSTEM", " _system ", "%5Fsystem", "%255Fsystem", "x/../_system", "x%2F..%2F_system",
    "_system/", "_system?x", "_system#x",
])
def test_every_spelling_of_system_is_refused(name):
    with pytest.raises(ValueError, match="does not load into _system"):
        refuse_system_database(name)


@pytest.mark.parametrize("name", ["shop", "my_system", "_system2", "system", "100%"])
def test_other_names_are_accepted_unchanged(name):
    assert refuse_system_database(name) == name


def _required_arguments(command):
    """Something for each other required argument, so only the database can be at fault."""
    for param in command.params:
        if param.required and "--database" not in param.opts:
            yield from ([param.opts[0], "x"] if param.opts[0].startswith("-") else ["x"])


@pytest.mark.parametrize("from_env", [False, True])
@pytest.mark.parametrize("name", WITH_DATABASE)
def test_every_command_refuses_system(name, from_env, tmp_path):
    args = [*name.split(), *_required_arguments(COMMANDS[name])]
    env = {"ARANGO_DB": "_system" if from_env else "shop", "R2G_CATALOG_DIR": str(tmp_path)}
    result = CliRunner().invoke(app, args if from_env else [*args, "--database", "_system"], env=env)
    assert result.exit_code == 2, result.output
    assert "Invalid value for" in click.unstyle(result.output)
    assert "_system" in click.unstyle(result.output)


@pytest.fixture
def mcp_catalog(tmp_path, monkeypatch):
    catalog = CatalogManager(str(tmp_path))
    catalog.add_source("s", "postgresql", "postgresql://u@h/db")
    monkeypatch.setattr(mcp_server, "_get_catalog", lambda: catalog)
    return catalog


def test_mcp_tools_refuse_system(mcp_catalog):
    for refused in (
        mcp_server.create_project("p", "s", "/m.yaml", "_system"),
        mcp_server.add_target("t", "_system"),
    ):
        assert "does not load into _system" in refused["error"]
    assert not mcp_catalog.list_targets() and not mcp_catalog.list_projects()


def test_mcp_load_refuses_a_project_saved_with_system(mcp_catalog, files, monkeypatch):
    snapshot = mcp_catalog.create_snapshot("s", Schema(tables={}))
    mcp_catalog.create_project("p", "s", str(files / "mapping.yaml"), schema_snapshot_id=snapshot.id,
                               arango_database="_system")

    def no_connection(*args, **kwargs):
        raise AssertionError("connected")

    monkeypatch.setattr("r2g.connectors.arango_writer.open_client", no_connection)
    assert "does not load into _system" in mcp_server.start_load("p")["error"]
    assert mcp_catalog.get_history() == []


@pytest.mark.parametrize("database", ["_system", "%5Fsystem", "x/../_system"])
def test_the_studio_refuses_system_for_a_project_and_a_migration(tmp_path, files, database):
    catalog = CatalogManager(str(tmp_path))
    catalog.add_source("s", "postgresql", "postgresql://u@h/db")
    table = Table(name="a", columns=[Column(name="id", data_type="integer", is_nullable=False)],
                  primary_key=["id"])
    snapshot = catalog.create_snapshot("s", Schema(tables={"a": table}))
    catalog.create_project("p", "s", str(files / "mapping.yaml"), schema_snapshot_id=snapshot.id,
                           arango_database=database)
    # What was loaded had one more collection than the mapping has now, so there is work to do.
    catalog.set_loaded_mapping("p", MappingConfig(
        collections={"a": CollectionMapping(source_table="a", target_collection="a")},
    ).model_dump(mode="json"))
    catalog.add_target("sys", "http://h", database)
    client = TestClient(create_app(catalog_dir=str(tmp_path)), base_url="http://localhost")

    made = client.post("/api/projects", json={"name": "q", "source_name": "s", "target_name": "sys"})
    linked = client.patch("/api/projects/p", json={"target_name": "sys"})
    for refused in (made, linked):
        assert refused.status_code == 400 and "not '_system'" in refused.json()["detail"]
    migrated = client.post("/api/projects/p/migrate", json={"dry_run": True})
    assert migrated.status_code == 400
    assert migrated.json()["detail"] == "Refusing to migrate the '_system' database."
