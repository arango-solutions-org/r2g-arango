"""What a generated import script holds, and what the tools it calls make of its options."""

from __future__ import annotations

import re
import shlex
import stat
import subprocess

import pytest
from typer.testing import CliRunner

from r2g.config import ConfigManager
from r2g.generators.arangoimport import IMPORT_GUARD, ArangoImportGenerator, CsvImportGenerator
from r2g.main import app
from r2g.types import CollectionMapping, Column, EdgeDefinition, MappingConfig, Schema, Table

ENV = "@ARANGO_PASSWORD@"
HOSTILE = f"n{ENV}"


def _client_reads(option: str, env: dict[str, str]) -> str:
    """An option as arangoimport and arangosh 3.12 read it: ``@@`` is ``@``, and ``@NAME@``
    is that variable (measured on 3.12.12)."""
    return re.sub(r"@(\w*)@", lambda m: env.get(m[1], "") if m[1] else "@", option)


@pytest.fixture
def hostile():
    """Every name a source or a mapping gives, each one asking for the password."""
    schema = Schema(tables={
        "t": Table(name="t", primary_key=["id"], columns=[
            Column(name="id", data_type="integer", is_nullable=False, is_primary_key=True),
            Column(name=f"a{ENV}", data_type="text", is_nullable=False),
            Column(name=f"fk{ENV}", data_type="integer")]),
        "k": Table(name="k", primary_key=[f"x{ENV}", "y"], columns=[
            Column(name=f"x{ENV}", data_type="integer", is_nullable=False),
            Column(name="y", data_type="integer", is_nullable=False)]),
    })
    config = MappingConfig(
        collections={
            "t": CollectionMapping(source_table="t", target_collection=HOSTILE,
                                   field_mappings={f"a{ENV}": f"b{ENV}"}),
            "k": CollectionMapping(source_table="k", target_collection=f"k{ENV}"),
        },
        edges=[EdgeDefinition(edge_collection=f"e{ENV}", from_collection="t", to_collection="t",
                              from_fields=[f"fk{ENV}"], to_fields=["id"])],
    )
    return config, schema


def _invocations(script: str) -> list[list[str]]:
    return [shlex.split(line) for line in script.replace("\\\n", " ").splitlines()
            if line.startswith(("run_import ", "arangosh "))]


def _script(kind, hostile, **kwargs):
    config, schema = hostile
    if kind == "csv":
        return CsvImportGenerator(config, schema, data_dir=f"d{ENV}", database="g", **kwargs)
    return ArangoImportGenerator(config, data_dir=f"d{ENV}", database="g", **kwargs)


@pytest.mark.parametrize("kind", ["jsonl", "csv"])
def test_a_name_is_not_replaced_from_the_environment(hostile, kind):
    commands = _invocations(_script(kind, hostile).render_script(graph_name=f"g{ENV}"))
    assert {c[0] for c in commands} == {"run_import", "arangosh"} and len(commands) == 4
    for command in commands:
        words = command[command.index("arangoimport"):] if command[0] == "run_import" else command
        password = words.index("--server.password") + 1
        assert words[password] == ENV  # the one option that is meant to be replaced
        others = words[:password] + words[password + 1:]
        assert not [w for w in others if "s3cret" in _client_reads(w, {"ARANGO_PASSWORD": "s3cret"})]
        read = " ".join(_client_reads(w, {}) for w in others)
        assert ENV in read, "the name itself is still what the tool gets"
    if kind == "csv":
        assert f"a{ENV}=b{ENV}" in [_client_reads(w, {}) for w in commands[0]]
        assert f"_key=[x{ENV}]_[y]" in [_client_reads(w, {}) for w in commands[1]]
    assert 'require("@arangodb/general-graph")' in _client_reads(commands[-1][-1], {})


def test_arangox_gets_its_names_as_they_are(hostile):
    """It has no such replacement, so an escape would change the name."""
    for kind in ("jsonl", "csv"):
        script = _script(kind, hostile, loader="arangox").render_script()
        assert HOSTILE in script and "@@" not in script


@pytest.mark.parametrize("command", ["generate-import", "generate-csv-import"])
def test_the_command_writes_no_password(tmp_path, monkeypatch, command):
    schema = Schema(tables={"t": Table(name="t", primary_key=["id"], columns=[
        Column(name="id", data_type="integer", is_nullable=False, is_primary_key=True)])})
    schema.save_to_file(tmp_path / "schema.json")
    ConfigManager.save_config(ConfigManager.generate_default_config(schema), tmp_path / "m.yaml")
    monkeypatch.setenv("ARANGO_PASSWORD", "s3cret-Pw")
    out = tmp_path / "import.sh"
    args = [command, "-c", str(tmp_path / "m.yaml"), "--data-dir", "d", "-o", str(out), "-d", "g",
            "--endpoint", "http://root:s3cret-Pw@db:8529"]
    if command == "generate-csv-import":
        args += ["-s", str(tmp_path / "schema.json")]
    result = CliRunner().invoke(app, args)
    assert result.exit_code == 0, result.output
    assert "s3cret-Pw" not in out.read_text() + result.output
    assert "ARANGO_PASSWORD" in result.output  # it says where the password goes instead
    ran = subprocess.run(["bash", str(out)], env={"PATH": "/usr/bin:/bin"}, capture_output=True, text=True)
    assert ran.returncode != 0 and "does not hold the password" in ran.stderr


@pytest.mark.parametrize("exists", [False, True])
def test_a_script_told_to_hold_the_password_is_its_owners_only(hostile, tmp_path, exists):
    config, _ = hostile
    out = tmp_path / "import.sh"
    if exists:
        out.write_text("old")
        out.chmod(0o755)
    ArangoImportGenerator(config, database="g", password="s3cret-Pw").generate_script(
        str(out), secret_safe=False)
    assert "s3cret-Pw" in out.read_text() and stat.S_IMODE(out.stat().st_mode) == 0o700


@pytest.mark.parametrize("kind", ["csv", "jsonl"])
def test_the_target_is_not_replaced_from_the_environment_either(hostile, kind):
    """The endpoint, database and user reach the tools with ``@`` escaped, so a user name
    written as ``@NAME@`` is a user name and not that variable's value."""
    script = _script(kind, hostile).render_script(graph_name="g").replace("\\\n", " ")
    for option in ("endpoint", "database", "username"):
        found = re.findall(rf"--server\.{option} +(\S+)", script)
        assert len(found) == 4  # three imports and the graph
        for said in found:
            assert re.fullmatch(r'"\$\{ARANGO_[A-Z]+//@/@@\}"', said), said
    done = subprocess.run(["bash", "-c", 'printf %s "${ARANGO_USER//@/@@}"'],
                          env={"ARANGO_USER": "@HOME@"}, capture_output=True, text=True, check=True)
    assert _client_reads(done.stdout, {"HOME": "secret"}) == "@HOME@"


@pytest.mark.parametrize("flag, column, second_run_empties", [
    ("false", "x --overwrite true y", False),
    ("false", "plain", False),
    ("true", "plain", True),
])
def test_a_column_name_cannot_make_an_append_empty_the_collection(
    tmp_path, flag, column, second_run_empties
):
    """The wrapper looks for ``--overwrite true`` among the arguments, each one whole."""
    fake = tmp_path / "arangoimport"
    fake.write_text('#!/bin/bash\nprintf "%s\\n" "$*" >> "$SEEN"\n'
                    'echo "created: 0"\necho "warnings/errors: 0"\n')
    fake.chmod(0o755)
    one = f"run_import c strict arangoimport --translate {shlex.quote(column)}=z --overwrite {flag}"
    two = "run_import c strict arangoimport --overwrite false"
    env = {"PATH": f"{tmp_path}:/usr/bin:/bin", "SEEN": str(tmp_path / "seen")}
    subprocess.run(["bash", "-c", f"set -euo pipefail\n{IMPORT_GUARD}\n{one}\n{two}\n"],
                   env=env, check=True, capture_output=True)
    second = (tmp_path / "seen").read_text().splitlines()[1]
    assert second.endswith("--overwrite true") is second_run_empties, second
