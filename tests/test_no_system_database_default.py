"""No CLI command or MCP tool picks ArangoDB's ``_system`` database for the user (PRD §5).

``_system`` holds ArangoDB's own accounts and settings. A load that forgot ``--database``
used to write a graph into it without a word, so the name is now required.
"""

import inspect
from pathlib import Path

import click
import pytest
import typer.main
from typer.testing import CliRunner

from r2g import mcp_server
from r2g.main import app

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
