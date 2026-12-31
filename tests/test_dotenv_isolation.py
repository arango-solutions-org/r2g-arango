"""Unit tests see the environment CI gives them, not the developer's ``.env``.

A test that removed ``PG_CONN`` and expected the CLI to refuse for want of a
connection passed in CI and failed on any machine whose ``.env`` sets
``PG_CONN``: the CLI's ``load_dotenv(".env")`` put the value back. The autouse
fixture ``_no_developer_dotenv`` in ``tests/conftest.py`` closes that, and
these tests pin it.
"""

from __future__ import annotations

import os
from pathlib import Path

import dotenv

#: Same file as ``tests/conftest.py``'s ``REPO_DOTENV`` (tests/ is not a package).
REPO_DOTENV = Path(__file__).resolve().parents[1] / ".env"


def test_values_from_the_repo_dotenv_are_not_in_the_environment():
    if not REPO_DOTENV.is_file():
        return  # CI: nothing to leak
    for key, value in dotenv.dotenv_values(REPO_DOTENV).items():
        assert value is None or os.environ.get(key) != value, key


def test_the_cli_callback_cannot_restore_a_removed_variable(monkeypatch):
    if not REPO_DOTENV.is_file():
        return
    keys = [k for k, v in dotenv.dotenv_values(REPO_DOTENV).items() if v is not None]
    if not keys:
        return
    for key in keys:
        monkeypatch.delenv(key, raising=False)
    # The call the CLI's app callback makes (src/r2g/main.py). Invoking the CLI
    # here instead would leave structlog writing to CliRunner's closed stream
    # for every later test.
    dotenv.load_dotenv(".env", override=False)
    assert not [k for k in keys if k in os.environ]


def test_an_explicit_env_file_still_loads(monkeypatch, tmp_path):
    env_file = tmp_path / "explicit.env"
    env_file.write_text("R2G_DOTENV_PROBE=explicit\n")
    monkeypatch.delenv("R2G_DOTENV_PROBE", raising=False)
    monkeypatch.delenv("PYTHON_DOTENV_DISABLED", raising=False)
    assert dotenv.load_dotenv(env_file) is True
    assert os.environ["R2G_DOTENV_PROBE"] == "explicit"
    monkeypatch.delenv("R2G_DOTENV_PROBE")
