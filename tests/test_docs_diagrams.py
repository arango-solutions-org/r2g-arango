"""Diagrams in this repository's documents are written one way, and the ones
that are not yet are counted.

The standard, in the three points this test can hold:

* A diagram in a Markdown document is a ``mermaid`` block or an image file. A
  diagram drawn with characters in a code block (boxes, arrows, connector
  lines) is counted as ``drawn``.
* A Mermaid block opens with the shared theme, so every diagram has the same
  colours. One that does not is counted as ``unthemed``. The theme is not
  published yet: while ``MERMAID_THEME`` is ``None`` no block is counted.
* An image file shown in a document has a caption: one italic sentence under
  it, as a paragraph of its own, saying what it shows. One that has none is
  counted as ``uncaptioned``.

``tests/docs_diagram_baseline.json`` records, per document, how many of each
kind were there when the check arrived. Two tests hold it:

* a document may not hold more of a kind than its entry says;
* an entry may not say more than the document holds, so a diagram that was
  brought to the standard cannot come back unseen.

So a number goes down by hand, in the pull request that fixes the diagram, and
the migration is finished when the file holds ``{}``. The file holds counts, not
the diagrams themselves, so three things pass the tests and are for review to
refuse:

* a new drawing with its entry raised or added, which shows as a change to the
  baseline file;
* a new drawing in a document that loses another one in the same pull request,
  which shows only in the document;
* an entry lowered because a block was given a label, not because it was
  redrawn.

An entry is added in two cases only: a document moved and took its entry with
it, or a kind was switched on and its counts are recorded once. To see a
document's counts, run the tests with its entry removed: the failure lists them.

What it reads: fenced code blocks, inline images (``![alt](file)``) and
``<img src=…>`` tags written on one line, in every ``.md``, ``.mdx`` and
``.markdown`` file. A directory is not entered, at any depth, when its name
starts with a dot (``.github`` excepted), ends in ``.egg-info``, or is
``build``, ``dist``, ``venv``, ``node_modules``, ``site-packages`` or
``__pycache__``.

What it does not read: a drawing in an indented code block or in ``<pre>``,
reference-style images (``![alt][ref]``), a comment that spans lines, and an
image given by URL, even when the URL is this repository's own file. A symbolic
link is not followed: a document is counted once, where it lives. A file in a
working copy that is not committed is read like any other, so a local run can
report a document CI never sees.

A block that is sample output or code and happens to hold borders or arrows is
not a drawing: label its fence with what it is (``console``, ``sql``) and it is
not counted. A label that only says the block is text or a drawing (``text``,
``plain``, ``ascii``, ``diagram``, ``none`` and the others in ``PLAIN_FENCES``)
exempts nothing, because that is how a drawing is usually labelled. A tree of
files, packages, processes or points is a listing and is not counted.

Pilot: this repository is the first to carry the check. When it settles it moves
to arango-shared-memory ``templates/tests/``, the shared source the other
repositories copy from.
"""

from __future__ import annotations

import json
import os
import re
import sys
from pathlib import Path
from typing import NamedTuple

import pytest

ROOT = Path(__file__).resolve().parents[1]
BASELINE = ROOT / "tests" / "docs_diagram_baseline.json"
#: Where the convention is written for people. One of them names this test.
GUIDES = ("CONTRIBUTING.md", "AGENTS.md")

SCANNED_SUFFIXES = frozenset({".md", ".mdx", ".markdown"})
#: Directories that hold no documents of ours. Hidden directories are skipped
#: too, except ``.github``, whose templates and notes people read.
SKIPPED_DIRS = frozenset(
    {
        "__pycache__",
        "build",
        "dist",
        "node_modules",
        "site-packages",
        "venv",
    }
)
KEPT_HIDDEN_DIRS = frozenset({".github"})

DRAWN = "drawn"
UNTHEMED = "unthemed"
UNCAPTIONED = "uncaptioned"
KINDS = (DRAWN, UNTHEMED, UNCAPTIONED)

#: What every Mermaid block opens with, once the shared theme is published: one
#: line, or the several lines of a ``config:`` frontmatter block, which is where
#: Mermaid sets a diagram's theme. ``None`` until then: Mermaid blocks are read
#: and none is counted. To settle when it is switched on: a block whose
#: frontmatter needs a key of its own cannot open with the theme line for line.
MERMAID_THEME: str | None = None

#: Fences a drawing hides under: no label, or one that says only "text", "a
#: drawing" or "do not highlight".
PLAIN_FENCES = frozenset(
    {
        "",
        "ascii",
        "ascii-art",
        "asciiart",
        "diagram",
        "drawing",
        "nohighlight",
        "none",
        "plain",
        "plaintext",
        "text",
        "txt",
    }
)
_PLAIN_LABELS = ", ".join(f"`{name}`" for name in sorted(PLAIN_FENCES - {""}))

HOW_TO_FIX = {
    DRAWN: (
        "write it as a ```mermaid block or an image file; if it is output or code, label "
        f"its fence with what it is, such as `console` or `sql` ({_PLAIN_LABELS} do not count)"
    ),
    UNTHEMED: "open the block with the shared theme, line for line",
    UNCAPTIONED: (
        "put one italic sentence under the image, as a paragraph of its own, saying what it shows"
    ),
}

#: How many lines of a plain block must carry a connector before it is a drawing.
#: One line is a sentence with an arrow in it; two are a picture.
DRAWN_LINES = 2

FENCE = re.compile(r"^\s*(?P<mark>`{3,}|~{3,})\s*(?P<info>.*)$")
QUOTE = re.compile(r"^(?:\s{0,3}>\s?)+")
#: A box corner or junction, drawn with box characters (light, heavy, double or
#: rounded) or with ``+--``.
JOINT = re.compile(r"[┌┐└┘├┤┬┴┼┏┓┗┛┣┫┳┻╋╔╗╚╝╠╣╦╩╬╭╮╰╯]|\+-{2,}|-{2,}\+")
#: An arrow with a shaft. ``->``, ``=>`` and ``==>`` are code or tool output, and
#: an arrow head alone (``→``) is prose.
ARROW = re.compile(r"(?:-{2,}|[─━═]+)[>▶►▷→]|[<◀◄◁←](?:-{2,}|[─━═]+)")
#: A line that holds nothing but upright connectors. A caret alone is not one:
#: that is how a compiler points at a column.
UPRIGHT = re.compile(r"^(?=.*[│┃║|▼▲↓↑v])[\s│┃║|v^▼▲↓↑]+$")
#: An arrow head on an upright line, which makes it a connection even in a tree.
UPRIGHT_HEAD = re.compile(r"[▼▲↓↑v]")
#: One branch of a tree (files, packages, processes, an outline), which is a
#: listing and not a drawing: a branch mark, its dashes, then a name or nothing.
TREE_BRANCH = re.compile(r"^[\s│┃|]*(?:[├└┣┗][─━┬┳]+|[|`+\\]-+)(?=\s|\w|$)")

CODE_SPAN = re.compile(r"`[^`]*`")
#: A comment that opens and closes on one line.
HTML_COMMENT = re.compile(r"<!--.*?-->")
#: The target is read up to the first space; ``<a b.png>`` is told apart from a URL
#: by its start, which is all that is asked of it.
IMAGE = re.compile(r"!\[[^\]]*\]\(\s*(?P<target>[^)\s]+)[^)]*\)")
HTML_IMAGE = re.compile(r"<img\b[^>]*?\bsrc\s*=\s*[\"'](?P<target>[^\"']+)[\"']", re.IGNORECASE)
#: A target fetched from somewhere else: a scheme (``https:``, ``data:``) or ``//host``.
REMOTE = re.compile(r"^(?:[a-z][a-z0-9+.-]*:|//)", re.IGNORECASE)
#: A whole paragraph in italics, once bold marks, code spans and the underscores
#: inside words are taken out of it.
CAPTION = re.compile(r"^(?:\*[^*\s](?:[^*]*[^*\s])?\*|_[^_\s](?:[^_]*[^_\s])?_)$")
INTRAWORD_UNDERSCORE = re.compile(r"(?<=\w)_(?=\w)")
#: The same in HTML. Inside an HTML block Markdown italics are not rendered, so
#: this is the only caption an ``<img>`` in a centred paragraph can have.
HTML_CAPTION = re.compile(
    r"^(?:<br\s*/?>\s*)?<(?P<tag>em|i|figcaption)\b[^>]*>(?:(?!</?(?P=tag)\b).)+</(?P=tag)>$",
    re.IGNORECASE,
)
#: Closing tags of the block an HTML caption sits in.
HTML_CLOSERS = re.compile(r"(?:\s*</(?:p|div|figure|center)>)+$", re.IGNORECASE)


class Block(NamedTuple):
    """One fenced code block."""

    line: int  # the opening fence's line, counted from 1
    language: str  # the fence's label, lower case; "" when there is none
    body: tuple[str, ...]


class Finding(NamedTuple):
    """One diagram that misses the standard."""

    line: int
    kind: str


def read_markdown(text: str) -> tuple[list[Block], list[tuple[int, str]]]:
    """The fenced blocks of ``text``, and its numbered lines outside every fence.

    A fence closes on the same mark, at least as long, with nothing after it; one
    left open runs to the end of the document. A block opened inside a quote has
    the quote marks taken off its lines. The label is the first word after the
    mark, up to a comma (``text,ignore`` is ``text``).
    """
    blocks: list[Block] = []
    prose: list[tuple[int, str]] = []
    mark = ""
    quoted = False
    start = 0
    language = ""
    body: list[str] = []
    for number, raw in enumerate(text.splitlines(), start=1):
        unquoted = QUOTE.sub("", raw)
        line = unquoted if (quoted or not mark) else raw
        fence = FENCE.match(line)
        if not mark:
            info = fence.group("info").strip() if fence else ""
            if fence and not (fence.group("mark")[0] == "`" and "`" in info):
                mark, quoted, start, body = fence.group("mark"), unquoted != raw, number, []
                language = info.split()[0].split(",")[0].lower().strip("{}.") if info else ""
            else:
                prose.append((number, unquoted))
        elif (
            fence
            and fence.group("mark")[0] == mark[0]
            and len(fence.group("mark")) >= len(mark)
            and not fence.group("info").strip()
        ):
            blocks.append(Block(start, language, tuple(body)))
            mark = ""
        else:
            body.append(line)
    if mark:
        blocks.append(Block(start, language, tuple(body)))
    return blocks, prose


def is_drawn(block: Block) -> bool:
    """Whether ``block`` is a diagram drawn with characters."""
    if block.language not in PLAIN_FENCES:
        return False
    lines = [line for line in block.body if "<!--" not in line]
    # A line that carries an arrow is a connection even when it starts like a
    # branch: that is how one call of a sequence drawing looks.
    branches = [bool(TREE_BRANCH.match(line)) and not ARROW.search(line) for line in lines]
    listing = any(branches)
    connected = 0
    for line, branch in zip(lines, branches):
        if branch:
            continue
        if JOINT.search(line) or ARROW.search(line):
            connected += 1
        elif UPRIGHT.match(line) and (not listing or UPRIGHT_HEAD.search(line)):
            # In a tree a bare upright line is spacing between branches; one with
            # an arrow head is a step of a flow that happens to branch.
            connected += 1
    return connected >= DRAWN_LINES


def _opening(text: str, count: int | None = None) -> list[str]:
    """The first ``count`` lines of ``text`` that hold something.

    The first line's indentation is taken off every line, so a block set inside a
    list reads like one that is not. Indentation after that is kept: in a
    frontmatter block it is the nesting.
    """
    lines = [line.rstrip() for line in text.splitlines() if line.strip()][:count]
    if not lines:
        return []
    indent = lines[0][: len(lines[0]) - len(lines[0].lstrip())]
    return [line[len(indent) :] if line.startswith(indent) else line for line in lines]


def is_themed(block: Block, theme: str) -> bool:
    """Whether a Mermaid ``block`` opens with ``theme``, line for line."""
    wanted = _opening(theme)
    return bool(wanted) and _opening("\n".join(block.body), len(wanted)) == wanted


def is_caption(paragraph: str) -> bool:
    """Whether ``paragraph`` is one sentence in italics, in Markdown or in HTML."""
    if HTML_CAPTION.match(HTML_CLOSERS.sub("", paragraph)):
        return True
    plain = CODE_SPAN.sub("code", paragraph).replace("**", "").replace("__", "")
    return CAPTION.match(INTRAWORD_UNDERSCORE.sub("-", plain)) is not None


def _has_caption(lines: list[str], number: int) -> bool:
    """Whether the paragraph under line ``number`` is a caption.

    The paragraph is the lines with text that follow, up to the next empty one,
    so a caption may wrap and may sit directly under the image or after a gap.
    """
    paragraph: list[str] = []
    for following in lines[number:]:
        stripped = QUOTE.sub("", following).strip()
        if stripped:
            paragraph.append(stripped)
        elif paragraph:
            break
    return bool(paragraph) and is_caption(" ".join(paragraph))


def diagram_findings(text: str, theme: str | None = None) -> list[Finding]:
    """Each diagram in ``text`` that misses the standard, in document order."""
    text = text.removeprefix("﻿")
    blocks, prose = read_markdown(text)
    lines = text.splitlines()
    findings = []
    for block in blocks:
        if block.language == "mermaid":
            if theme is not None and not is_themed(block, theme):
                findings.append(Finding(block.line, UNTHEMED))
        elif is_drawn(block):
            findings.append(Finding(block.line, DRAWN))
    for number, line in prose:
        shown = CODE_SPAN.sub("", HTML_COMMENT.sub("", line))
        targets = [found.group("target") for found in IMAGE.finditer(shown)]
        targets += [found.group("target") for found in HTML_IMAGE.finditer(shown)]
        ours = [target for target in targets if not REMOTE.match(target.strip("<>"))]
        if ours and not _has_caption(lines, number):
            findings.extend(Finding(number, UNCAPTIONED) for _ in ours)
    return sorted(findings)


def counts(findings: list[Finding]) -> dict[str, int]:
    """How many findings of each kind; a kind with none is left out."""
    return {kind: n for kind in KINDS if (n := sum(1 for f in findings if f.kind == kind))}


def _skipped_dir(name: str) -> bool:
    if name in SKIPPED_DIRS or name.endswith(".egg-info"):
        return True
    return name.startswith(".") and name not in KEPT_HIDDEN_DIRS


def _documents() -> list[Path]:
    files = []
    # os.walk with pruning, so .git, virtualenvs and node_modules are never entered.
    # It does not enter a linked directory, and a linked file is left out here: a
    # guide kept under two names is one document, and a link may point at nothing.
    for current, dirs, names in os.walk(ROOT):
        dirs[:] = sorted(name for name in dirs if not _skipped_dir(name))
        for name in sorted(names):
            path = Path(current) / name
            if path.suffix.lower() in SCANNED_SUFFIXES and not path.is_symlink():
                files.append(path)
    return files


def _found() -> dict[str, list[Finding]]:
    """Every document that holds a finding, by its path from the repository root."""
    found = {}
    for path in _documents():
        text = path.read_text(encoding="utf-8", errors="replace")
        findings = diagram_findings(text, MERMAID_THEME)
        if findings:
            found[path.relative_to(ROOT).as_posix()] = findings
    return found


def _once(pairs: list[tuple[str, object]]) -> dict[str, object]:
    """One JSON object, refusing a key written twice: the second would hide the first."""
    keys = [key for key, _ in pairs]
    twice = sorted({key for key in keys if keys.count(key) > 1})
    assert not twice, f"tests/docs_diagram_baseline.json writes {', '.join(twice)} twice"
    return dict(pairs)


def baseline_problems(baseline: object) -> list[str]:
    """What is wrong with the way a baseline is written; empty when nothing is."""
    if not isinstance(baseline, dict):
        return ["the file holds one object: document, then kind, then count"]
    problems = []
    if list(baseline) != sorted(baseline):
        problems.append("keep the documents in order")
    for document, recorded in baseline.items():
        if Path(document).is_absolute() or "\\" in document:
            problems.append(f"{document}: write the path from the repository root, with /")
        if not isinstance(recorded, dict) or not recorded:
            problems.append(f"{document}: an entry holds a kind and its count, or is removed")
            continue
        for kind, n in recorded.items():
            if kind not in KINDS:
                problems.append(f"{document}: {kind!r} is not one of {', '.join(KINDS)}")
            elif not isinstance(n, int) or isinstance(n, bool) or n < 1:
                problems.append(f"{document}: {kind} is {n!r}; a count is a whole number from 1")
    return problems


def _baseline() -> dict[str, dict[str, int]]:
    """The recorded counts, well formed; a repository with nothing to migrate has no file."""
    if not BASELINE.exists():
        return {}
    try:
        baseline = json.loads(BASELINE.read_text(encoding="utf-8"), object_pairs_hook=_once)
    except json.JSONDecodeError as error:
        raise AssertionError(f"tests/docs_diagram_baseline.json is not JSON: {error}") from error
    problems = baseline_problems(baseline)
    assert not problems, "tests/docs_diagram_baseline.json:\n  " + "\n  ".join(problems)
    return baseline


# -- the tree --------------------------------------------------------------------


def test_no_document_adds_a_diagram_outside_the_standard() -> None:
    baseline = _baseline()
    problems = []
    for document, findings in sorted(_found().items()):
        allowed = baseline.get(document, {})
        for kind, n in counts(findings).items():
            if n <= allowed.get(kind, 0):
                continue
            where = [str(f.line) for f in findings if f.kind == kind]
            lines = ("line " if len(where) == 1 else "lines ") + ", ".join(where)
            problems.append(
                f"{document}: {n} {kind} ({lines}), {allowed.get(kind, 0)} recorded "
                f"— {HOW_TO_FIX[kind]}"
            )
    assert not problems, (
        "diagrams outside the standard that tests/docs_diagram_baseline.json does not record "
        "(a document that moved takes its entry with it):\n  " + "\n  ".join(problems)
    )


def test_the_baseline_records_only_what_is_still_there() -> None:
    found = {document: counts(findings) for document, findings in _found().items()}
    stale = []
    for document, recorded in _baseline().items():
        now = found.get(document, {})
        for kind, n in recorded.items():
            if now.get(kind, 0) < n:
                held = now.get(kind, 0)
                change = f"lower it to {held}" if held else "remove it"
                stale.append(f'"{document}": "{kind}" says {n}, it holds {held} — {change}')
    assert not stale, (
        "tests/docs_diagram_baseline.json records more than is there; lower it in this pull "
        "request so the fixed diagrams cannot come back:\n  " + "\n  ".join(stale)
    )


def test_the_scan_reaches_this_repositorys_documents() -> None:
    """A scan that silently finds nothing would pass forever."""
    scanned = {path.relative_to(ROOT).as_posix() for path in _documents()}
    assert "README.md" in scanned
    assert len(scanned) > 1


def guides_naming_this_test() -> list[str]:
    """The guides that name this test and its baseline file."""
    guides = [ROOT / name for name in GUIDES if (ROOT / name).is_file()]
    return [
        guide.name
        for guide in guides
        if "tests/test_docs_diagrams.py" in (text := guide.read_text(encoding="utf-8"))
        and "tests/docs_diagram_baseline.json" in text
    ]


def test_a_guide_people_read_names_this_test_and_its_baseline() -> None:
    """A rule only CI knows is met first as a failure."""
    naming = guides_naming_this_test()
    assert naming, f"none of {', '.join(GUIDES)} names this test and its baseline file"


# -- the scan, on a small tree ----------------------------------------------------


def _fenced(body: str, language: str = "") -> str:
    return f"Before.\n\n```{language}\n{body}\n```\n\nAfter.\n"


BOXES = """\
┌──────────┐      ┌──────────┐
│ Postgres │─────▶│ ArangoDB │
└──────────┘      └──────────┘"""


@pytest.mark.parametrize(
    ("relative", "read"),
    [
        ("docs/PRD.md", True),
        ("docs/GUIDE.MD", True),
        ("docs/page.mdx", True),
        ("docs/notes.markdown", True),
        (".github/pull_request_template.md", True),
        ("docs/notes.txt", False),
        (".claude/rules/some-rule.md", False),
        (".venv/lib/python3.11/site-packages/pkg/README.md", False),
        ("env/lib/python3.11/site-packages/pkg/README.md", False),
        ("venv/README.md", False),
        ("frontend/node_modules/x/README.md", False),
        ("docs/build/how-to.md", False),
        ("dist/README.md", False),
        ("src/__pycache__/notes.md", False),
        ("pkg.egg-info/NOTES.md", False),
    ],
)
def test_the_scan_reads_only_what_is_ours(
    relative: str, read: bool, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = tmp_path / relative
    path.parent.mkdir(parents=True)
    path.write_text(_fenced(BOXES), encoding="utf-8")
    monkeypatch.setattr(sys.modules[__name__], "ROOT", tmp_path)
    assert (relative in _found()) is read


def test_a_document_that_is_not_utf8_is_still_read(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    (tmp_path / "README.md").write_bytes(b"caf\xe9\n\n" + _fenced(BOXES).encode("utf-8"))
    monkeypatch.setattr(sys.modules[__name__], "ROOT", tmp_path)
    found = {document: counts(findings) for document, findings in _found().items()}
    assert found == {"README.md": {DRAWN: 1}}


def test_a_linked_document_is_read_once_where_it_lives(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """One guide kept under two names is one document, and a link to nothing is not an error."""
    (tmp_path / "AGENTS.md").write_text(_fenced(BOXES), encoding="utf-8")
    try:
        os.symlink("AGENTS.md", tmp_path / "CLAUDE.md")
        os.symlink("gone.md", tmp_path / "MISSING.md")
    except (OSError, NotImplementedError):
        pytest.skip("this platform cannot make symbolic links")
    monkeypatch.setattr(sys.modules[__name__], "ROOT", tmp_path)
    found = {document: counts(findings) for document, findings in _found().items()}
    assert found == {"AGENTS.md": {DRAWN: 1}}


# -- a diagram drawn with characters ---------------------------------------------

PLUS_BOXES = """\
+----------+     +----------+
| Postgres | --> | ArangoDB |
+----------+     +----------+"""
HEAVY_BOXES = """\
┏━━━━━━━━┓      ┏━━━━━━━━┓
┃ Source ┃      ┃ Target ┃
┗━━━━━━━━┛      ┗━━━━━━━━┛"""
DOUBLE_BOXES = """\
╔════════╗      ╔════════╗
║ Source ║      ║ Target ║
╚════════╝      ╚════════╝"""
ROUNDED_BOXES = """\
╭────────╮      ╭────────╮
│ Source │      │ Target │
╰────────╯      ╰────────╯"""
ARROWS = """\
Topology edges --> EntityProxyIn --hasVersion--> Entity v0
                   EntityProxyOut <-- Entity"""
FAN_IN = """\
source.first_name ─┐
                   ├─► CONCAT ─► Person.fullName
source.last_name  ─┘"""
LANES = """\
Workstream A      Workstream B
    |                  |
    v                  |
    DONE -----> depends on A"""
FLOW_WITH_A_NOTE = """\
tables ──read──▶ schema ──derive──▶ graph
                   ▲
              the mapping"""
CALLS = """\
client          service
  |--- load ------>|
  |--- check ----->|"""
STEPS_THAT_BRANCH = """\
a record arrives
    │
    ▼
find its candidates
    │
    ├─ a match: merge
    ├─ no match: create
    │
    ▼
update the record"""


@pytest.mark.parametrize(
    "body",
    [
        BOXES,
        PLUS_BOXES,
        HEAVY_BOXES,
        DOUBLE_BOXES,
        ROUNDED_BOXES,
        ARROWS,
        FAN_IN,
        LANES,
        FLOW_WITH_A_NOTE,
        CALLS,
        STEPS_THAT_BRANCH,
    ],
)
@pytest.mark.parametrize("language", ["", "text", "ASCII"])
def test_a_drawing_in_a_plain_block_is_counted(body: str, language: str) -> None:
    assert diagram_findings(_fenced(body, language)) == [Finding(3, DRAWN)]


@pytest.mark.parametrize(
    "arrow",
    ["-->", "──>", "─▶", "━►", "═▷", "──→", "<--", "◀──", "◄━", "◁═", "←──"],
)
def test_an_arrow_with_a_shaft_connects(arrow: str) -> None:
    body = f"tables {arrow} schema\nschema {arrow} graph"
    assert diagram_findings(_fenced(body)) == [Finding(3, DRAWN)]


@pytest.mark.parametrize("arrow", ["->", "<-", "=>", "==>", "→", "←", "▶", ">"])
def test_an_arrow_with_no_shaft_is_prose_or_code(arrow: str) -> None:
    body = f"tables {arrow} schema\nschema {arrow} graph"
    assert diagram_findings(_fenced(body)) == []


@pytest.mark.parametrize(
    ("first", "second"),
    [("│", "▼"), ("┃", "▼"), ("|", "v"), ("║", "↓"), ("↑", "│"), ("▲", "|"), ("^ |", "|")],
)
def test_a_column_of_upright_connectors_is_a_drawing(first: str, second: str) -> None:
    body = f"read the tables\n   {first}\n   {second}\nwrite the graph"
    assert diagram_findings(_fenced(body)) == [Finding(3, DRAWN)]


@pytest.mark.parametrize("head", ["▼", "▲", "↓", "↑", "v"])
def test_an_arrow_head_on_an_upright_line_connects_even_beside_branches(head: str) -> None:
    body = (
        f"find the candidates\n    {head}\n    ├─ a match: merge\n"
        f"    └─ no match: create\n    {head}\nupdate the record"
    )
    assert diagram_findings(_fenced(body)) == [Finding(3, DRAWN)]


def test_a_corner_with_no_dash_after_it_is_a_bracket_and_not_a_branch() -> None:
    assert diagram_findings(_fenced("┌ load\n├ check\n└ write")) == [Finding(3, DRAWN)]


def test_a_box_corner_of_plus_and_dashes_counts_from_either_side() -> None:
    assert diagram_findings(_fenced("reads +--x\nloads +--y")) == [Finding(3, DRAWN)]
    assert diagram_findings(_fenced("x--+ reads\ny--+ loads")) == [Finding(3, DRAWN)]
    assert diagram_findings(_fenced("reads +-x\nloads +-y")) == []
    assert diagram_findings(_fenced("x-+ reads\ny-+ loads")) == []


FILE_TREE = """\
src/r2g/
├── main.py                # the CLI
├── cdc/
│   ├── models.py
│
│   └── parsers.py
└── topo_sort.py"""
PLAIN_TREE = """\
docs/
|-- README.md
|
`-- architecture/
    `-- deployment.md"""
SHORT_BRANCH_TREE = """\
Order
  +- Customer (name, city)
  |   +- Address
  |
  |
  +- Items
      +- Product"""
OUTLINE = """\
Release steps
  ├─ Tag the commit              ← on main
  ├─ Build the package
  └─ Publish it"""
PACKAGE_TREE = """\
app@1.0.0
├─┬ server@4.2.0
│ ├─┬ router@1.3.0
│ │ └── path@0.1.0
│ └── logger@2.0.1
└── client@0.9.0"""
BACKTICK_TREE = """\
docs/
`-- guide/
    |
    |
    `-- intro.md"""
PIPE_TREE = """\
docs/
|-- README.md
|
|
|-- guide.md"""
TIGHT_TREE = """\
project
├──README.md
│
│
└──docs"""
HEAVY_TREE = """\
project
┣━━ src
┃   ┗━━ core
┣━━ tests
┗━━ docs"""
PROCESS_TREE = """\
service.scope
├─1234 /usr/bin/worker --serve
│
│
└─1240 /usr/bin/helper"""
SCHEDULE = """\
Mon:  load the tables ║ write the mapping ║ review starts
Tue:  export the graph → check the edges  ║ review ends
Wed:  publish the notes → hand over"""
NUMBERED_STEPS = """\
1. Load the tables → check the counts
2. Export the graph → check the edges"""
SIGNATURES = """\
list_tables()        -> list[Table]        # schema → table descent
resolve(table)       -> Mapping            # the table→collection step
pick = (row) => row.id"""
ANNOTATED_PATHS = """\
guide/
  intro.md             ← start here
  reference.md         ← every option"""
ONE_LINE_FLOW = "tables ─▶ mapping ─▶ graph ─▶ report"
HTML_COMMENTS = """\
<!-- a first note -->
<!-- a second note -->"""
CARETS = """\
total = sum(rows
           ^
SyntaxError: '(' was never closed
    ^"""
TABLE_ROWS = """\
| id | name  |
| 1  | Ada   |
| 2  | Grace |"""


@pytest.mark.parametrize(
    "body",
    [
        FILE_TREE,
        PLAIN_TREE,
        SHORT_BRANCH_TREE,
        OUTLINE,
        PACKAGE_TREE,
        BACKTICK_TREE,
        PIPE_TREE,
        TIGHT_TREE,
        HEAVY_TREE,
        PROCESS_TREE,
        SCHEDULE,
        NUMBERED_STEPS,
        SIGNATURES,
        ANNOTATED_PATHS,
        ONE_LINE_FLOW,
        HTML_COMMENTS,
        CARETS,
        TABLE_ROWS,
    ],
)
def test_text_that_only_looks_like_a_drawing_is_not_counted(body: str) -> None:
    assert diagram_findings(_fenced(body)) == []


def test_a_flow_line_with_an_outline_under_it_is_read_as_a_listing() -> None:
    """A limit, kept on purpose: the outline's branches make the block a listing."""
    body = "extract ───▶ revise ───▶ judge\n   │\n   ├─ first pass\n   └─ second pass"
    assert diagram_findings(_fenced(body)) == []


@pytest.mark.parametrize("language", ["console", "sql", "python", "mermaid"])
def test_a_block_labelled_with_what_it_is_is_not_a_drawing(language: str) -> None:
    assert diagram_findings(_fenced(PLUS_BOXES, language)) == []


#: Written out, not read from ``PLAIN_FENCES``: a label dropped from the set fails here.
PLAIN_LABELS = [
    "ascii",
    "ascii-art",
    "asciiart",
    "diagram",
    "drawing",
    "nohighlight",
    "none",
    "plain",
    "plaintext",
    "text",
    "txt",
]


def test_the_labels_that_exempt_nothing_are_these() -> None:
    assert sorted(PLAIN_FENCES - {""}) == PLAIN_LABELS


@pytest.mark.parametrize("language", PLAIN_LABELS)
def test_a_label_that_says_only_text_or_drawing_exempts_nothing(language: str) -> None:
    """Someone told to label a block reaches for ``text`` first, so the remedy names it."""
    assert diagram_findings(_fenced(PLUS_BOXES, language)) == [Finding(3, DRAWN)]
    assert f"`{language}`" in HOW_TO_FIX[DRAWN]


@pytest.mark.parametrize("info", ["text,ignore", "{.text}", "TEXT title=flow"])
def test_the_label_is_the_first_word_up_to_a_comma(info: str) -> None:
    assert diagram_findings(_fenced(PLUS_BOXES, info)) == [Finding(3, DRAWN)]


def test_each_drawing_is_counted_where_its_block_opens() -> None:
    text = _fenced(BOXES) + _fenced(FILE_TREE) + _fenced(ARROWS)
    assert diagram_findings(text) == [Finding(3, DRAWN), Finding(25, DRAWN)]
    assert counts(diagram_findings(text)) == {DRAWN: 2}


def test_findings_come_in_document_order_whatever_their_kind() -> None:
    text = "![a](a.png)\n\nText.\n\n" + _fenced(BOXES)
    assert diagram_findings(text) == [Finding(1, UNCAPTIONED), Finding(7, DRAWN)]


def test_a_drawing_inside_a_quote_or_a_list_is_counted() -> None:
    quoted = "\n".join("> " + line for line in _fenced(ARROWS).splitlines())
    listed = "- a step:\n\n" + "\n".join("  " + line for line in _fenced(ARROWS).splitlines())
    assert [f.kind for f in diagram_findings(quoted)] == [DRAWN]
    assert [f.kind for f in diagram_findings(listed)] == [DRAWN]


def test_a_quoted_block_is_read_without_its_quote_marks() -> None:
    expected = tuple(BOXES.splitlines())
    for mark in ("> ", ">", "   > ", "> > "):
        quoted = "\n".join(mark + line for line in ("```", *expected, "```", "after"))
        blocks, prose = read_markdown(quoted)
        assert [block.body for block in blocks] == [expected], mark
        assert prose == [(6, "after")], mark


def test_a_line_that_starts_like_a_quote_does_not_close_a_block_outside_one() -> None:
    text = "```\n> ```\n" + BOXES + "\n```\n\nAfter.\n"
    blocks, prose = read_markdown(text)
    assert [(block.line, len(block.body)) for block in blocks] == [(1, 4)]
    assert blocks[0].body[0] == "> ```"
    assert [number for number, _ in prose] == [7, 8]


def test_a_longer_fence_holds_shorter_ones_as_text() -> None:
    """Documentation that shows a Mermaid block is one ``markdown`` block, not a diagram."""
    text = "````markdown\n```mermaid\nflowchart LR\n```\n````\n" + _fenced(BOXES)
    blocks, _ = read_markdown(text)
    assert [(block.line, block.language) for block in blocks] == [(1, "markdown"), (8, "")]
    assert diagram_findings(text, theme="%%{init: {}}%%") == [Finding(8, DRAWN)]


def test_a_tilde_fence_is_a_fence_and_only_tildes_close_it() -> None:
    text = "~~~\n```\n" + BOXES + "\n```\n~~~\n\nAfter.\n"
    blocks, prose = read_markdown(text)
    assert [(block.line, len(block.body)) for block in blocks] == [(1, 5)]
    assert [number for number, _ in prose] == [8, 9]
    assert diagram_findings(text) == [Finding(1, DRAWN)]


def test_a_fence_with_a_label_does_not_close_a_block() -> None:
    text = "```\n```python\n" + BOXES + "\n```\n"
    assert diagram_findings(text) == [Finding(1, DRAWN)]


def test_a_fence_left_open_runs_to_the_end() -> None:
    assert diagram_findings("Intro.\n\n```\n" + BOXES + "\n") == [Finding(3, DRAWN)]


def test_backticks_on_one_line_do_not_open_a_block() -> None:
    text = "```not a fence```\n\n" + BOXES + "\n"
    assert read_markdown(text)[0] == []


def test_a_byte_order_mark_does_not_hide_the_first_fence() -> None:
    assert diagram_findings("﻿```\n" + BOXES + "\n```\n") == [Finding(1, DRAWN)]


# -- a Mermaid block and the shared theme ----------------------------------------

THEME = '%%{init: {"theme": "base"}}%%'
MERMAID = "flowchart LR\n    A --> B"
FRONTMATTER = """\
---
config:
  theme: base
  themeVariables:
    lineColor: '#334455'
---"""


def test_no_mermaid_block_is_counted_until_the_theme_is_published() -> None:
    assert MERMAID_THEME is None
    assert diagram_findings(_fenced(MERMAID, "mermaid")) == []


def test_the_theme_switch_reaches_the_scan(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    module = sys.modules[__name__]
    (tmp_path / "README.md").write_text(_fenced(MERMAID, "mermaid"), encoding="utf-8")
    monkeypatch.setattr(module, "ROOT", tmp_path)
    assert _found() == {}
    monkeypatch.setattr(module, "MERMAID_THEME", THEME)
    found = {document: counts(findings) for document, findings in _found().items()}
    assert found == {"README.md": {UNTHEMED: 1}}


def test_a_mermaid_block_without_the_theme_line_is_counted() -> None:
    assert diagram_findings(_fenced(MERMAID, "mermaid"), THEME) == [Finding(3, UNTHEMED)]


@pytest.mark.parametrize("opening", [THEME + "\n", "\n  " + THEME + "  \n"])
def test_a_mermaid_block_that_opens_with_the_theme_line_passes(opening: str) -> None:
    assert diagram_findings(_fenced(opening + MERMAID, "mermaid"), THEME) == []


def test_a_theme_line_that_is_not_first_or_not_the_same_does_not_pass() -> None:
    late = _fenced(MERMAID + "\n" + THEME, "mermaid")
    other = _fenced('%%{init: {"theme": "dark"}}%%\n' + MERMAID, "mermaid")
    assert [f.kind for f in diagram_findings(late, THEME)] == [UNTHEMED]
    assert [f.kind for f in diagram_findings(other, THEME)] == [UNTHEMED]


def test_a_theme_of_several_lines_is_matched_line_for_line() -> None:
    """Mermaid sets a diagram's theme in a ``config:`` frontmatter block, not on one line."""
    themed = _fenced(FRONTMATTER + "\n" + MERMAID, "mermaid")
    assert diagram_findings(themed, FRONTMATTER) == []
    in_a_list = "- a step:\n\n" + "\n".join("  " + line for line in themed.splitlines())
    assert diagram_findings(in_a_list, FRONTMATTER) == []


@pytest.mark.parametrize(
    ("change", "why"),
    [
        (("theme: base", "theme: dark"), "another value"),
        (("  theme: base", "theme: base"), "the nesting is lost"),
        (("  themeVariables:\n    lineColor: '#334455'\n", ""), "lines are missing"),
    ],
)
def test_a_block_that_departs_from_a_theme_of_several_lines_is_counted(
    change: tuple[str, str], why: str
) -> None:
    block = _fenced(FRONTMATTER.replace(*change) + "\n" + MERMAID, "mermaid")
    assert [f.kind for f in diagram_findings(block, FRONTMATTER)] == [UNTHEMED], why


def test_an_empty_theme_matches_no_block() -> None:
    """A theme set to nothing by mistake must not pass every block."""
    assert [f.kind for f in diagram_findings(_fenced(MERMAID, "mermaid"), "")] == [UNTHEMED]


# -- an image and its caption ----------------------------------------------------


@pytest.mark.parametrize(
    "image",
    [
        "![The mapping studio](docs/assets/studio.png)",
        "![](docs/assets/studio.png)",
        "![The mapping studio]( docs/assets/studio.png )",
        '![The mapping studio](docs/assets/studio.png "Studio")',
        "![The mapping studio](<docs/assets/my studio.png>)",
        '<img src="docs/assets/studio.png" alt="The mapping studio" width="600">',
        "<IMG alt='The mapping studio' SRC = 'docs/assets/studio.png'>",
        "Text before ![The mapping studio](./studio.svg) and after.",
    ],
)
def test_an_image_of_ours_with_no_caption_is_counted(image: str) -> None:
    text = f"# Title\n\n{image}\n\nThe next paragraph is not a caption.\n"
    assert diagram_findings(text) == [Finding(3, UNCAPTIONED)]


@pytest.mark.parametrize(
    "caption",
    [
        "*Source fields on the left, the graph model on the right.*",
        "_Source fields on the left, the graph model on the right._",
        "*Source fields on the left,\nthe graph model on the right.*",
        "*The studio shows **two** panes.*",
        "*The `a*b` pattern is kept as it is written.*",
        "_The `load_all` command writes both collections._",
        "_The load_all command writes both collections._",
        "<em>Source fields on the left, the graph model on the right.</em>",
        '<EM class="caption">Source fields on the left.</EM>',
        "<br><i>Source fields on the left.</i>",
        "<figcaption>Source fields on the left.</figcaption>",
    ],
)
@pytest.mark.parametrize("gap", ["\n", "\n\n"])
def test_an_image_with_an_italic_paragraph_under_it_passes(caption: str, gap: str) -> None:
    text = f"![The mapping studio](docs/assets/studio.png){gap}{caption}\n\nMore text.\n"
    assert diagram_findings(text) == []


@pytest.mark.parametrize(
    "under",
    [
        "**Figure 1**",
        "__Figure 1__",
        "*Half* of the line is italic.",
        "*Half* of the *line*",
        "_Half_ of the _line_",
        "*An italic first line*\nand plain text in the same paragraph.",
        "A plain paragraph.\n\n*An italic line further down.*",
        "<strong>Figure 1</strong>",
        "<em>Half</em> of the line.",
        "<em>Half</em> of the <em>line</em>",
        "```\ncode\n```",
        "",
    ],
)
def test_what_is_not_one_italic_paragraph_is_not_a_caption(under: str) -> None:
    text = f"![The mapping studio](docs/assets/studio.png)\n\n{under}\n"
    assert [f.kind for f in diagram_findings(text)] == [UNCAPTIONED]


def test_an_image_in_a_centred_html_block_takes_an_em_caption() -> None:
    block = (
        '<p align="center">\n'
        '  <img src="docs/assets/studio.png" width="600"><br>\n'
        "  <em>Source fields on the left, the graph model on the right.</em>\n"
        "</p>\n"
    )
    assert diagram_findings(block) == []
    bare = block.replace("<em>", "").replace("</em>", "")
    assert diagram_findings(bare) == [Finding(2, UNCAPTIONED)]


def test_a_quoted_image_takes_a_quoted_caption() -> None:
    assert diagram_findings("> ![a](a.png)\n>\n> *What it shows.*\n\nText.\n") == []


@pytest.mark.parametrize(
    "line",
    [
        "[![CI](https://github.com/org/repo/actions/workflows/ci.yml/badge.svg)](https://x.test)",
        "![License](https://img.shields.io/badge/License-Apache_2.0-blue.svg)",
        "![Logo](HTTPS://example.test/logo.png)",
        "![Logo](<https://example.test/our logo.png>)",
        '<img src="//cdn.example.test/logo.png">',
        "![inline](data:image/png;base64,AAAA)",
        "Write an image as `![alt](path/to/file.png)`.",
        "<!-- ![The old screenshot](docs/assets/old.png) -->",
    ],
)
def test_a_fetched_image_or_one_shown_as_code_is_not_counted(line: str) -> None:
    assert diagram_findings(f"{line}\n\nText.\n") == []


def test_an_image_inside_a_code_block_is_not_counted() -> None:
    assert diagram_findings(_fenced("![alt](docs/a.png)", "markdown")) == []


def test_an_image_beside_a_comment_is_still_counted() -> None:
    text = "<!-- note --> ![a](a.png) <!-- another -->\n\nText.\n"
    assert diagram_findings(text) == [Finding(1, UNCAPTIONED)]


def test_two_images_on_one_line_are_two_findings() -> None:
    text = "![a](a.png) ![b](b.png)\n\nText.\n"
    assert counts(diagram_findings(text)) == {UNCAPTIONED: 2}


# -- the baseline file -------------------------------------------------------------


def test_a_well_written_baseline_has_no_problems() -> None:
    assert baseline_problems({}) == []
    assert baseline_problems({"README.md": {UNCAPTIONED: 1}, "docs/a.md": {DRAWN: 2}}) == []


@pytest.mark.parametrize(
    ("baseline", "problem"),
    [
        ([], "the file holds one object"),
        ({"docs/b.md": {DRAWN: 1}, "docs/a.md": {DRAWN: 1}}, "keep the documents in order"),
        ({"/abs/a.md": {DRAWN: 1}}, "write the path from the repository root"),
        ({"docs\\a.md": {DRAWN: 1}}, "write the path from the repository root"),
        ({"docs/a.md": {}}, "or is removed"),
        ({"docs/a.md": 3}, "or is removed"),
        ({"docs/a.md": {"sketched": 1}}, "'sketched' is not one of"),
        ({"docs/a.md": {DRAWN: 0}}, "a count is a whole number from 1"),
        ({"docs/a.md": {DRAWN: True}}, "a count is a whole number from 1"),
        ({"docs/a.md": {DRAWN: 1.0}}, "a count is a whole number from 1"),
        ({"docs/a.md": {DRAWN: "1"}}, "a count is a whole number from 1"),
    ],
)
def test_a_badly_written_baseline_is_named(baseline: object, problem: str) -> None:
    problems = baseline_problems(baseline)
    assert len(problems) == 1 and problem in problems[0], problems


@pytest.mark.parametrize(
    ("written", "message"),
    [
        ('{"docs/a.md": {"drawn": 1},}', "is not JSON"),
        ("", "is not JSON"),
        ('{"docs/a.md": {"drawn": 9, "drawn": 1}}', "writes drawn twice"),
        ('{"docs/a.md": {"drawn": 9}, "docs/a.md": {"drawn": 1}}', "writes docs/a.md twice"),
        ('{"docs/a.md": {"sketched": 1}}', "'sketched' is not one of"),
    ],
)
def test_a_baseline_file_that_cannot_be_read_fails_with_what_is_wrong(
    written: str, message: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    baseline = tmp_path / "docs_diagram_baseline.json"
    baseline.write_text(written, encoding="utf-8")
    monkeypatch.setattr(sys.modules[__name__], "BASELINE", baseline)
    with pytest.raises(AssertionError, match=re.escape(message)):
        _baseline()


def test_this_repositorys_baseline_is_well_written() -> None:
    _baseline()


# -- the two checks on the tree, shown on a small one -----------------------------


def _small_tree(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """An empty repository at ``tmp_path``; returns where its baseline goes."""
    module = sys.modules[__name__]
    (tmp_path / "tests").mkdir()
    (tmp_path / "docs").mkdir()
    (tmp_path / "README.md").write_text("# Project\n", encoding="utf-8")
    baseline = tmp_path / "tests" / "docs_diagram_baseline.json"
    monkeypatch.setattr(module, "ROOT", tmp_path)
    monkeypatch.setattr(module, "BASELINE", baseline)
    return baseline


def test_a_repository_whose_guides_do_not_name_the_test_fails(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _small_tree(tmp_path, monkeypatch)
    assert guides_naming_this_test() == []
    with pytest.raises(AssertionError, match="names this test and its baseline file"):
        test_a_guide_people_read_names_this_test_and_its_baseline()

    (tmp_path / "AGENTS.md").write_text("See tests/test_docs_diagrams.py.\n", encoding="utf-8")
    assert guides_naming_this_test() == []
    (tmp_path / "AGENTS.md").write_text("See tests/docs_diagram_baseline.json.\n", encoding="utf-8")
    assert guides_naming_this_test() == []

    both = "tests/test_docs_diagrams.py holds it; tests/docs_diagram_baseline.json counts.\n"
    (tmp_path / "CONTRIBUTING.md").write_text(both, encoding="utf-8")
    assert guides_naming_this_test() == ["CONTRIBUTING.md"]
    test_a_guide_people_read_names_this_test_and_its_baseline()


def test_a_repository_with_no_baseline_file_records_nothing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _small_tree(tmp_path, monkeypatch)
    assert _baseline() == {}
    test_no_document_adds_a_diagram_outside_the_standard()
    test_the_baseline_records_only_what_is_still_there()

    (tmp_path / "docs" / "new.md").write_text(_fenced(BOXES), encoding="utf-8")
    with pytest.raises(AssertionError, match=r"docs/new\.md: 1 drawn \(line 3\), 0 recorded"):
        test_no_document_adds_a_diagram_outside_the_standard()


def test_a_new_diagram_is_reported_with_where_it_is_and_what_to_write(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    baseline = _small_tree(tmp_path, monkeypatch)
    (tmp_path / "docs" / "old.md").write_text(_fenced(BOXES), encoding="utf-8")
    (tmp_path / "docs" / "new.md").write_text(_fenced(ARROWS) * 2, encoding="utf-8")
    (tmp_path / "docs" / "shot.md").write_text("![a](a.png)\n\nText.\n", encoding="utf-8")
    baseline.write_text(json.dumps({"docs/old.md": {DRAWN: 1}}), encoding="utf-8")

    with pytest.raises(AssertionError) as failure:
        test_no_document_adds_a_diagram_outside_the_standard()
    message = str(failure.value)
    assert "docs/new.md: 2 drawn (lines 3, 11), 0 recorded — write it as a ```mermaid" in message
    assert "such as `console` or `sql` (`ascii`, `ascii-art`" in message
    assert "docs/shot.md: 1 uncaptioned (line 1), 0 recorded — put one italic sentence" in message
    assert "docs/old.md" not in message


def test_a_fixed_diagram_is_reported_until_its_count_is_lowered(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    baseline = _small_tree(tmp_path, monkeypatch)
    (tmp_path / "docs" / "old.md").write_text(_fenced(BOXES), encoding="utf-8")
    baseline.write_text(json.dumps({"docs/old.md": {DRAWN: 2}}), encoding="utf-8")
    with pytest.raises(AssertionError, match=r'"docs/old\.md": "drawn" says 2.*lower it to 1'):
        test_the_baseline_records_only_what_is_still_there()

    baseline.write_text(json.dumps({"docs/old.md": {DRAWN: 1}}), encoding="utf-8")
    test_no_document_adds_a_diagram_outside_the_standard()
    test_the_baseline_records_only_what_is_still_there()

    (tmp_path / "docs" / "old.md").write_text("Rewritten as Mermaid.\n", encoding="utf-8")
    with pytest.raises(AssertionError, match=r'"docs/old\.md": "drawn" says 1.*remove it'):
        test_the_baseline_records_only_what_is_still_there()


def test_an_entry_for_a_document_that_is_gone_is_reported(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    baseline = _small_tree(tmp_path, monkeypatch)
    baseline.write_text(json.dumps({"docs/moved.md": {DRAWN: 1}}), encoding="utf-8")
    with pytest.raises(AssertionError, match=r'"docs/moved\.md": "drawn" says 1.*remove it'):
        test_the_baseline_records_only_what_is_still_there()

# -- README as the PyPI package description ----------------------------------------
#
# ``readme = "README.md"`` in ``pyproject.toml``: PyPI shows this file on the project
# page. A relative image or in-repo file link works on GitHub and leads nowhere there.


_REPO_FILE_LINK = re.compile(
    r'(?<!!)\[[^\]]+\]\((?P<target>[^)\s]+)(?:\s+"[^"]*")?\)'
)
_PACKAGE_OWNER = "arango-solutions-org/r2g-arango"
_RAW_IMAGE_PREFIX = f"https://raw.githubusercontent.com/{_PACKAGE_OWNER}/main/"
_BLOB_LINK_PREFIX = f"https://github.com/{_PACKAGE_OWNER}/blob/main/"


def _readme_markdown_targets(kind: str) -> list[tuple[int, str]]:
    """``(line, target)`` for images (``kind="image"``) or links (``kind="link"``)."""
    text = (ROOT / "README.md").read_text(encoding="utf-8")
    out: list[tuple[int, str]] = []
    in_fence = False
    for i, line in enumerate(text.splitlines(), start=1):
        # Skip fenced examples: a relative path shown as code is not a live link.
        if line.lstrip().startswith("```"):
            in_fence = not in_fence
            continue
        if in_fence:
            continue
        if kind == "image":
            for match in IMAGE.finditer(line):
                out.append((i, match.group("target")))
            for match in HTML_IMAGE.finditer(line):
                out.append((i, match.group("target")))
        else:
            for match in _REPO_FILE_LINK.finditer(line):
                out.append((i, match.group("target")))
    return out


def _is_fetched(target: str) -> bool:
    return bool(REMOTE.match(target))


def test_readme_images_are_absolute_for_pypi() -> None:
    """A relative image in README.md is invisible on the PyPI project page (#195)."""
    relative = [
        (line, target)
        for line, target in _readme_markdown_targets("image")
        if not _is_fetched(target)
    ]
    assert relative == [], (
        "README.md is the package description: give each image an absolute URL "
        f"(for a file in this repo, {_RAW_IMAGE_PREFIX}<path>). Relative: "
        + ", ".join(f"line {n}: {t}" for n, t in relative)
    )


def test_readme_repo_file_links_are_absolute_for_pypi() -> None:
    """A relative link to a repo file in README.md goes nowhere on PyPI (#195)."""
    relative = [
        (line, target)
        for line, target in _readme_markdown_targets("link")
        if (
            not _is_fetched(target)
            and not target.startswith("#")
            and not target.lower().startswith("mailto:")
        )
    ]
    assert relative == [], (
        "README.md is the package description: link repo files with "
        f"{_BLOB_LINK_PREFIX}<path>. Relative: "
        + ", ".join(f"line {n}: {t}" for n, t in relative)
    )


def test_readme_mapping_studio_image_matches_its_bytes() -> None:
    """The Mapping Studio screenshot is JPEG data; its name must say so (#195)."""
    images = [t for _, t in _readme_markdown_targets("image") if "r2g-mapping-studio" in t]
    assert len(images) == 1, images
    target = images[0]
    assert target.startswith(_RAW_IMAGE_PREFIX), target
    rel = target[len(_RAW_IMAGE_PREFIX) :]
    path = ROOT / rel
    assert path.is_file(), f"README image URL path missing in the repo: {rel}"
    assert path.suffix.lower() == ".jpg", f"expected .jpg, got {path.suffix}"
    assert path.read_bytes()[:3] == b"\xff\xd8\xff", f"{rel} is not JPEG data"


def test_package_urls_name_the_org_repo() -> None:
    """PyPI Homepage/Issues must not send readers to the ArthurKeen mirror (#195)."""
    text = (ROOT / "pyproject.toml").read_text(encoding="utf-8")
    assert f'Homepage = "https://github.com/{_PACKAGE_OWNER}"' in text
    assert f'Issues = "https://github.com/{_PACKAGE_OWNER}/issues"' in text
    assert "ArthurKeen/r2g-arango" not in text
