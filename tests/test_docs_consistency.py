"""The documents name things the code defines: commands, options, environment
variables, extras, files. Each is checked here against what defines it, never
against another document, so a rename or a removal fails until the documents
follow.

Working notes (``docs/internal/``), the changelog and the PRD's prose record what
was true when they were written, so only their links are checked.
"""

from __future__ import annotations

import re
import shlex
import subprocess
from pathlib import Path
from typing import Any

import pytest
import typer
from packaging.requirements import Requirement

from r2g.main import app

try:
    import tomllib
except ModuleNotFoundError:  # Python 3.10
    import tomli as tomllib  # type: ignore[no-redef]

ROOT = Path(__file__).resolve().parents[1]
README = (ROOT / "README.md").read_text(encoding="utf-8")
ENV_EXAMPLE = (ROOT / ".env.example").read_text(encoding="utf-8")
PROJECT = tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))["project"]


def _tracked_markdown() -> list[str]:
    out = subprocess.run(
        ["git", "ls-files", "-z", "*.md"], cwd=ROOT, capture_output=True, text=True, check=True
    ).stdout
    return sorted(name for name in out.split("\0") if name and (ROOT / name).is_file())


MARKDOWN = _tracked_markdown()
#: Documents a reader follows step by step.
GUIDES = [
    name
    for name in MARKDOWN
    if not name.startswith(("docs/internal/", "docs/research/", "."))
    and name not in ("CHANGELOG.md", "docs/PRD.md")
]


# ── The CLI ────────────────────────────────────────────────────────────────


def _leaves(command: Any, path: tuple[str, ...] = ()) -> dict[tuple[str, ...], Any]:
    children = getattr(command, "commands", None)
    if children is None:
        return {path: command}
    return {k: v for name, c in children.items() for k, v in _leaves(c, (*path, name)).items()}


#: Newer Typer releases carry their own copy of Click, so its error is found through Typer.
UsageProblem = next(c for c in typer.BadParameter.__mro__ if c.__name__ == "ClickException")
COMMANDS = _leaves(typer.main.get_command(app))


def _options(command: Any) -> set[str]:
    return {o for p in command.params for o in (*p.opts, *p.secondary_opts) if o.startswith("-")}


def _shell_commands(text: str) -> list[tuple[int, str]]:
    """Every ``r2g …`` command in a fenced block, with its line number."""
    found = []
    for block in re.finditer(r"^[ \t>]*```(\w*)[^\n]*\n(.*?)^[ \t>]*```", text, re.S | re.M):
        if block[1] not in ("", "bash", "sh", "shell", "console", "text"):
            continue
        line = text[: block.start(2)].count("\n") + 1
        pending, start = "", line
        for raw in block[2].splitlines():
            if not pending:
                start = line
            line += 1
            pending += raw.strip().removeprefix("> ").removeprefix("$ ")
            if pending.endswith("\\"):
                pending = pending[:-1] + " "
                continue
            for part in re.split(r"\s(?:&&|\|\||\||;)\s", pending):
                part = part.strip()
                # A generic synopsis (`r2g <command>`, `r2g --help`) is not a command to run.
                if re.match(r"r2g\s+[a-z]", part):
                    found.append((start, part))
            pending = ""
    return found


def _parse_error(text: str) -> str | None:
    args = shlex.split(text, comments=True)[1:]
    path = (args[0],) if (args[0],) in COMMANDS else tuple(args[:2])
    if path not in COMMANDS:
        return f"there is no command `r2g {' '.join(path)}`"
    try:
        COMMANDS[path].make_context(" ".join(path), args[len(path) :])
    except typer.Exit:  # --help
        return None
    except UsageProblem as error:
        return error.format_message()
    return None


@pytest.mark.parametrize("name", GUIDES)
def test_every_fenced_command_parses(name: str, monkeypatch: pytest.MonkeyPatch) -> None:
    # The guides say when a connection string comes from .env.
    monkeypatch.setenv("PG_CONN", "postgresql://localhost/db")
    text = (ROOT / name).read_text(encoding="utf-8")
    wrong = [
        f"{name}:{line}: {error}: {command}"
        for line, command in _shell_commands(text)
        if (error := _parse_error(command))
    ]
    assert not wrong, "\n".join(wrong)


def test_the_command_reader_finds_commands() -> None:
    """The check above passes on a document it reads nothing from."""
    assert len(_shell_commands(README)) > 30
    assert _shell_commands("```bash\nr2g stream \\\n  --bogus\n```\n") == [(2, "r2g stream  --bogus")]
    assert "no command" in (_parse_error("r2g add-source x") or "")
    assert "--bogus" in (_parse_error("r2g ui --bogus") or "")


def _readme_command_rows() -> dict[tuple[str, ...], str]:
    reference = README.split("## CLI reference", 1)[1].split("## Mapping configuration", 1)[0]
    rows = re.findall(r"^\| `([a-z0-9 -]+)` \|(.*)$", reference, re.M)
    return {tuple(name.split()): description for name, description in rows}


def test_the_cli_reference_lists_every_command() -> None:
    assert set(_readme_command_rows()) == set(COMMANDS)


def test_the_cli_reference_names_options_the_command_has() -> None:
    wrong = {
        " ".join(path): unknown
        for path, description in _readme_command_rows().items()
        if (
            unknown := set(re.findall(r"(?<![\w-])--[a-z][a-z0-9-]+", description))
            - _options(COMMANDS[path])
        )
    }
    assert not wrong


# ── Environment variables ──────────────────────────────────────────────────

#: Names in the code's strings that look like settings and are not ones a user sets.
NOT_SETTINGS = {
    "R2G_OFFSET_SINK": "the table Snowflake capture consumes its streams into",
    "R2G_BUNDLE_CONTENT_ROOT": "a package's import.sh checks it; r2g sets it",
}


def _variables_read() -> set[str]:
    names: set[str] = set()
    for path in (ROOT / "src" / "r2g").rglob("*.py"):
        source = path.read_text(encoding="utf-8")
        names |= set(re.findall(r"""(?:environ(?:\.get)?|getenv)\s*[(\[]\s*["']([A-Z][A-Z0-9_]+)["']""", source))
        names |= set(re.findall(r"""envvar=["']([A-Z][A-Z0-9_]+)["']""", source))
        names |= set(re.findall(r"""["'](R2G_[A-Z0-9_]+)["']""", source))
    return names - set(NOT_SETTINGS)


def test_every_variable_the_code_reads_is_documented() -> None:
    read = _variables_read()
    assert {"PG_CONN", "ARANGO_ENDPOINT", "R2G_CATALOG_DIR"} <= read
    documented = set(re.findall(r"\b[A-Z][A-Z0-9_]+\b", README + ENV_EXAMPLE))
    assert not read - documented, "document these in README.md or .env.example"


# ── Packaging ──────────────────────────────────────────────────────────────


def test_the_extras_table_matches_the_package() -> None:
    table = README.split("### Extras matrix", 1)[1].split("Common recipes", 1)[0]
    rows = dict(re.findall(r"^\| `([a-z]+)`\s*\|([^|]*)\|", table, re.M))
    # test and dev are for contributors; CONTRIBUTING.md covers them.
    extras = {k: v for k, v in PROJECT["optional-dependencies"].items() if k not in ("test", "dev")}
    assert set(rows) == set(extras)
    for name, requirements in extras.items():
        if name == "all":
            continue
        # A requirement that only excludes a bad release is not something the extra brings.
        brought = {
            r.name
            for r in map(Requirement, requirements)
            if any(s.operator != "!=" for s in r.specifier)
        }
        assert set(re.findall(r"`([\w-]+)", rows[name])) == brought, name


@pytest.mark.parametrize("name", GUIDES)
def test_quoted_analyzer_versions_match_the_band(name: str) -> None:
    """``relational-schema-analyzer 0.17 or 0.18`` says what pyproject.toml allows."""
    band = next(
        Requirement(d) for d in PROJECT["dependencies"] if d.startswith("relational-schema-analyzer")
    ).specifier
    text = (ROOT / name).read_text(encoding="utf-8")
    for quoted in re.findall(r"relational-schema-analyzer\s+((?:0\.\d+(?:,\s+|\s+or\s+)?)+)", text):
        minors = [int(m) for m in re.findall(r"0\.(\d+)", quoted)]
        allowed = [m for m in range(max(minors) + 5) if band.contains(f"0.{m}.0")]
        assert minors == allowed, f"{name} says {quoted!r}; pyproject.toml allows {band}"


# ── Files and links ────────────────────────────────────────────────────────


def test_the_project_tree_matches_the_package() -> None:
    tree = README.split("src/r2g/\n", 1)[1].split("```", 1)[0]
    package = ROOT / "src" / "r2g"
    listed = set(re.findall(r"^[├└]── (\S+)", tree, re.M))
    mentioned = listed | set(re.findall(r"\b\w+\.py\b", tree))
    missing = {name for name in mentioned if not (package / name).exists()}
    assert not missing
    directories = {f"{p.parent.name}/" for p in package.glob("*/__init__.py")}
    assert {name for name in listed if name.endswith("/")} == directories


def _anchors(text: str) -> set[str]:
    """The anchors GitHub gives a document's headings."""
    anchors: set[str] = set()
    for heading in re.findall(r"^#+ (.+?)\s*$", re.sub(r"^```.*?^```", "", text, flags=re.S | re.M), re.M):
        plain = re.sub(r"\[([^\]]*)\]\([^)]*\)", r"\1", heading).lower()
        slug = re.sub(r"[^\w\- ]", "", plain).replace(" ", "-")
        count = 1
        unique = slug
        while unique in anchors:
            unique, count = f"{slug}-{count}", count + 1
        anchors.add(unique)
    return anchors


#: README.md links to itself by URL so its links also work on PyPI.
OWN_FILES = re.compile(r"https://github\.com/arango-solutions-org/r2g-arango/(?:blob|tree)/main/(.+)")


@pytest.mark.parametrize("name", MARKDOWN)
def test_links_to_this_repository_resolve(name: str) -> None:
    text = (ROOT / name).read_text(encoding="utf-8")
    prose = re.sub(r"^[ \t>]*```.*?^[ \t>]*```", "", text, flags=re.S | re.M)
    wrong = []
    for link in re.findall(r"(?<!`)\]\(([^)\s]+)\)", prose):
        own = OWN_FILES.fullmatch(link)
        if not own and re.match(r"[a-z]+:", link):
            continue
        path, _, anchor = (own[1] if own else link).partition("#")
        base = ROOT if own else (ROOT / name).parent
        target = (base / path) if path else ROOT / name
        if not target.exists():
            wrong.append(link)
        elif anchor and target.suffix == ".md" and anchor not in _anchors(target.read_text(encoding="utf-8")):
            wrong.append(link)
    assert not wrong, f"{name}: {wrong}"
