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
  it, on the next line that has text, saying what it shows. One that has none
  is counted as ``uncaptioned``. Badges and other images fetched from a URL are
  not ours and are not counted.

``tests/docs_diagram_baseline.json`` records, per document, how many of each
kind were there when the check arrived. Two tests hold it:

* a document may not hold more than its entry says, so nothing new is written
  outside the standard;
* an entry may not say more than the document holds, so a diagram that was
  brought to the standard cannot come back.

So a number goes down by hand, in the pull request that fixes the diagram, and
the migration is finished when the file holds ``{}``. What the tests cannot
hold is a number going up: a pull request that adds a drawing and raises or
adds its entry passes. It shows as a change to the baseline file, and review
refuses it.

What it reads: fenced code blocks, inline images (``![alt](file)``) and
``<img src=…>`` tags, in every ``.md`` and ``.mdx`` file outside hidden and
build directories. Reference-style images (``![alt][ref]``) are not read, and
a comment is recognised only when it opens and closes on one line. A symbolic
link is not followed: a document is counted once, where it lives. A file in a
working copy that is not committed is read like any other, so a local run can
report a document CI never sees.

A block that is sample output or code and happens to hold borders or arrows is
not a drawing: label its fence with what it is (``console``, ``sql``) and it is
not counted. A label that only says the block is text (``text``, ``txt``,
``plain``, ``plaintext``, ``ascii``) exempts nothing, because that is how a
drawing is usually labelled. A tree of files or of points is a listing and is
never counted.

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

SCANNED_SUFFIXES = frozenset({".md", ".mdx"})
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
#: and none is counted.
MERMAID_THEME: str | None = None

#: Fences a drawing hides under: no language, or one that only says "text".
PLAIN_FENCES = frozenset({"", "text", "txt", "plain", "plaintext", "ascii"})
_PLAIN_LABELS = ", ".join(f"`{name}`" for name in sorted(PLAIN_FENCES - {""}))

HOW_TO_FIX = {
    DRAWN: (
        "write it as a ```mermaid block or an image file; if it is output or code, label "
        f"its fence with what it is, such as `console` or `sql` ({_PLAIN_LABELS} do not count)"
    ),
    UNTHEMED: "open the block with the shared theme, line for line",
    UNCAPTIONED: "put one italic sentence under the image saying what it shows",
}
#: How many lines of a plain block must carry a connector before it is a drawing.
#: One line is a sentence with an arrow in it; two are a picture.
DRAWN_LINES = 2

FENCE = re.compile(r"^\s*(?P<mark>`{3,}|~{3,})\s*(?P<info>.*)$")
QUOTE = re.compile(r"^(?:\s{0,3}>\s?)+")
#: A box corner or junction, drawn with box characters (light, heavy, double or
#: rounded) or with ``+--``.
JOINT = re.compile(r"[┌┐└┘├┤┬┴┼┏┓┗┛┣┫┳┻╋╔╗╚╝╠╣╦╩╬╭╮╰╯]|\+-{2,}|-{2,}\+")
#: An arrow with a shaft. ``->`` and ``=>`` are code, and ``→`` alone is prose.
ARROW = re.compile(r"(?:-{2,}|[─━═]+)[>▶►▷]|[<◀◄◁](?:-{2,}|[─━═]+)")
#: A line that holds nothing but upright connectors.
UPRIGHT = re.compile(r"^[\s│┃|║v^]*[│┃|▼▲↓↑][\s│┃|║v^▼▲↓↑]*$")
#: One branch of a tree (files, an outline), which is a listing and not a drawing.
TREE_BRANCH = re.compile(r"^[\s│|]*(?:[├└]─+|[|`+]-+)\s")

CODE_SPAN = re.compile(r"`[^`]*`")
IMAGE = re.compile(r"!\[[^\]]*\]\(\s*(?P<target><[^>]*>|[^)\s]+)[^)]*\)")
HTML_IMAGE = re.compile(r"<img\b[^>]*?\bsrc\s*=\s*[\"'](?P<target>[^\"']+)[\"']", re.IGNORECASE)
#: A target fetched from somewhere else: a scheme (``https:``, ``data:``) or ``//host``.
REMOTE = re.compile(r"^(?:[a-z][a-z0-9+.-]*:|//)", re.IGNORECASE)
#: A comment that opens and closes on one line.
HTML_COMMENT = re.compile(r"<!--.*?-->")
#: A whole line in italics, once bold marks and code spans are taken out of it.
CAPTION = re.compile(r"^(?:\*[^*\s](?:[^*]*[^*\s])?\*|_[^_\s](?:.*[^_\s])?_)$")
#: The same in HTML. Inside an HTML block Markdown italics are not rendered, so
#: this is the only caption an ``<img>`` in a centred paragraph can have.
HTML_CAPTION = re.compile(
    r"^(?:<br\s*/?>\s*)?<(?P<tag>em|i)>(?:(?!</?(?P=tag)>).)+</(?P=tag)>$", re.IGNORECASE
)


class Block(NamedTuple):
    """One fenced code block."""

    line: int  # the opening fence's line, counted from 1
    language: str  # first word of the info string, lower case; "" when there is none
    body: tuple[str, ...]


class Finding(NamedTuple):
    """One diagram that misses the standard."""

    line: int
    kind: str


def read_markdown(text: str) -> tuple[list[Block], list[tuple[int, str]]]:
    """The fenced blocks of ``text``, and its numbered lines outside every fence.

    A fence closes on the same mark, at least as long, with nothing after it; one
    left open runs to the end of the document. A block opened inside a quote has
    the quote marks taken off its lines.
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
                language = info.split()[0].lower().strip("{}.") if info else ""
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
    listing = any(TREE_BRANCH.match(line) for line in lines)
    connected = 0
    for line in lines:
        if TREE_BRANCH.match(line):
            continue
        if JOINT.search(line) or ARROW.search(line):
            connected += 1
        elif not listing and UPRIGHT.match(line):
            # In a file tree an upright line is spacing between branches.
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


def is_caption(line: str) -> bool:
    """Whether ``line`` is one sentence in italics, in Markdown or in HTML."""
    if HTML_CAPTION.match(line):
        return True
    plain = CODE_SPAN.sub("code", line).replace("**", "").replace("__", "")
    return CAPTION.match(plain) is not None


def _has_caption(lines: list[str], number: int) -> bool:
    """Whether the first line with text after line ``number`` is a caption."""
    for following in lines[number:]:
        stripped = QUOTE.sub("", following).strip()
        if stripped:
            return is_caption(stripped)
    return False


def diagram_findings(text: str, theme: str | None = None) -> list[Finding]:
    """Each diagram in ``text`` that misses the standard, in document order."""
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


def _skipped(relative: Path) -> bool:
    return any(_skipped_dir(part) for part in relative.parts[:-1])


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


def _baseline() -> dict[str, dict[str, int]]:
    """The recorded counts; a repository with nothing to migrate has no file."""
    if not BASELINE.exists():
        return {}
    return json.loads(BASELINE.read_text(encoding="utf-8"))


# -- the tree --------------------------------------------------------------------


def test_no_document_adds_a_diagram_outside_the_standard() -> None:
    baseline = _baseline()
    problems = []
    for document, findings in sorted(_found().items()):
        allowed = baseline.get(document, {})
        for kind, n in counts(findings).items():
            if n <= allowed.get(kind, 0):
                continue
            where = ", ".join(str(f.line) for f in findings if f.kind == kind)
            problems.append(
                f"{document}: {n} {kind} (lines {where}), {allowed.get(kind, 0)} recorded "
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


def test_the_baseline_is_written_the_way_the_checks_read_it() -> None:
    baseline = _baseline()
    assert list(baseline) == sorted(baseline), "keep the documents in order"
    for document, recorded in baseline.items():
        assert not Path(document).is_absolute() and "\\" not in document, document
        assert recorded, f"{document}: an entry with nothing in it is removed"
        for kind, n in recorded.items():
            assert kind in KINDS, f"{document}: {kind!r} is not one of {KINDS}"
            assert isinstance(n, int) and not isinstance(n, bool) and n >= 1, (document, kind, n)


def test_the_scan_reaches_this_repositorys_documents() -> None:
    """A scan that silently finds nothing would pass forever."""
    scanned = {path.relative_to(ROOT).as_posix() for path in _documents()}
    assert "README.md" in scanned
    assert len(scanned) > 1


@pytest.mark.parametrize(
    ("relative", "skipped"),
    [
        ("docs/PRD.md", False),
        (".github/pull_request_template.md", False),
        (".venv/lib/python3.11/site-packages/pkg/README.md", True),
        ("frontend/node_modules/x/README.md", True),
        (".claude/rules/some-rule.md", True),
        ("pkg.egg-info/NOTES.md", True),
    ],
)
def test_the_scan_skips_only_what_is_not_ours(relative: str, skipped: bool) -> None:
    assert _skipped(Path(relative)) is skipped


# -- a diagram drawn with characters ---------------------------------------------


def _fenced(body: str, language: str = "") -> str:
    return f"Before.\n\n```{language}\n{body}\n```\n\nAfter.\n"


BOXES = """\
┌──────────┐      ┌──────────┐
│ Postgres │─────▶│ ArangoDB │
└──────────┘      └──────────┘"""
PLUS_BOXES = """\
+----------+     +----------+
| Postgres | --> | ArangoDB |
+----------+     +----------+"""
ARROWS = """\
Topology edges --> EntityProxyIn --hasVersion--> Entity v0
                   EntityProxyOut <-- Entity"""
FAN_IN = """\
source.first_name ─┐
                   ├─► CONCAT ─► Person.fullName
source.last_name  ─┘"""
STEPS_DOWN = """\
align the two sources
 │
 ▼
confirm the clues"""
LANES = """\
Workstream A      Workstream B
    |                  |
    v                  |
    DONE -----> depends on A"""
HEAVY_BOXES = """\
┏━━━━━━━━┓      ┏━━━━━━━━┓
┃ Source ┃      ┃ Target ┃
┗━━━━━━━━┛      ┗━━━━━━━━┛"""


@pytest.mark.parametrize(
    "body", [BOXES, PLUS_BOXES, ARROWS, FAN_IN, STEPS_DOWN, LANES, HEAVY_BOXES]
)
@pytest.mark.parametrize("language", ["", "text", "ASCII"])
def test_a_drawing_in_a_plain_block_is_counted(body: str, language: str) -> None:
    assert diagram_findings(_fenced(body, language)) == [Finding(3, DRAWN)]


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
Input: customer record
  +- Text attributes (name, company)
  |   +- Encoder
  |
  |
  +- Combine
      +- Similarity"""
OUTLINE = """\
Next build
  ├─ Pages emit the prefix        ← from the base path
  ├─ Asset URLs carry it too
  └─ The output tree is flat"""
SCHEDULE = """\
Day 1:  P1.8 (CI, morning) ║ P1.1 (structured) ║ P1.3 starts
Day 2:  P1.2 (mappings) → P1.4 (canonical join) ║ P1.3 completes
Day 3:  P1.6 (golden content) → P1.7 (demo)"""
NUMBERED_STEPS = """\
1. Add new function alongside old → verify (commit)
2. Migrate one caller → verify (commit)"""
SIGNATURES = """\
list_data_sources()    -> list[CatalogAsset]      # db → schema → table descent
resolve_source(asset)  -> ResolvedSource          # the discover→connect bridge
callback = (row) => row.id"""
ANNOTATED_PATHS = """\
docs/
  README.md            ← this file
  deployment.md        ← historical topology"""
ONE_LINE_FLOW = "sub-query ─▶ translate ─▶ AQL ─▶ ArangoDB"
HTML_COMMENTS = """\
<!-- quotes-retired-claim -->
<!-- a second marker -->"""


@pytest.mark.parametrize(
    "body",
    [
        FILE_TREE,
        PLAIN_TREE,
        SHORT_BRANCH_TREE,
        OUTLINE,
        SCHEDULE,
        NUMBERED_STEPS,
        SIGNATURES,
        ANNOTATED_PATHS,
        ONE_LINE_FLOW,
        HTML_COMMENTS,
    ],
)
def test_text_that_only_looks_like_a_drawing_is_not_counted(body: str) -> None:
    assert diagram_findings(_fenced(body)) == []


@pytest.mark.parametrize("language", ["console", "sql", "python", "mermaid"])
def test_a_block_labelled_with_what_it_is_is_not_a_drawing(language: str) -> None:
    assert diagram_findings(_fenced(PLUS_BOXES, language)) == []


@pytest.mark.parametrize("language", sorted(PLAIN_FENCES - {""}))
def test_the_remedy_names_each_label_that_does_not_exempt_a_block(language: str) -> None:
    """Someone told to label a block reaches for ``text`` first, and it is still counted."""
    assert diagram_findings(_fenced(PLUS_BOXES, language)) == [Finding(3, DRAWN)]
    assert f"`{language}`" in HOW_TO_FIX[DRAWN]


def test_each_drawing_is_counted_where_its_block_opens() -> None:
    text = _fenced(BOXES) + _fenced(FILE_TREE) + _fenced(ARROWS)
    assert diagram_findings(text) == [Finding(3, DRAWN), Finding(25, DRAWN)]
    assert counts(diagram_findings(text)) == {DRAWN: 2}


def test_a_drawing_inside_a_quote_or_a_list_is_counted() -> None:
    quoted = "\n".join("> " + line for line in _fenced(ARROWS).splitlines())
    listed = "- a step:\n\n" + "\n".join("  " + line for line in _fenced(ARROWS).splitlines())
    assert [f.kind for f in diagram_findings(quoted)] == [DRAWN]
    assert [f.kind for f in diagram_findings(listed)] == [DRAWN]


def test_a_longer_fence_holds_shorter_ones_as_text() -> None:
    """Documentation that shows a Mermaid block is one ``markdown`` block, not a diagram."""
    text = "````markdown\n```mermaid\nflowchart LR\n```\n````\n" + _fenced(BOXES)
    blocks, _ = read_markdown(text)
    assert [(block.line, block.language) for block in blocks] == [(1, "markdown"), (8, "")]
    assert diagram_findings(text, theme="%%{init: {}}%%") == [Finding(8, DRAWN)]


def test_a_fence_left_open_runs_to_the_end() -> None:
    assert diagram_findings("Intro.\n\n```\n" + BOXES + "\n") == [Finding(3, DRAWN)]


def test_backticks_on_one_line_do_not_open_a_block() -> None:
    text = "```not a fence```\n\n" + BOXES + "\n"
    assert read_markdown(text)[0] == []


# -- a Mermaid block and the shared theme ----------------------------------------

THEME = '%%{init: {"theme": "base"}}%%'
MERMAID = "flowchart LR\n    A --> B"


def test_no_mermaid_block_is_counted_until_the_theme_is_published() -> None:
    assert diagram_findings(_fenced(MERMAID, "mermaid")) == []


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


FRONTMATTER = """\
---
config:
  theme: base
  themeVariables:
    lineColor: '#002e3b'
---"""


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
        (("  themeVariables:\n    lineColor: '#002e3b'\n", ""), "lines are missing"),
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
        '![The mapping studio](docs/assets/studio.png "Studio")',
        '<img src="docs/assets/studio.png" alt="The mapping studio" width="600">',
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
        "*The studio shows **two** panes.*",
        "_The `load_all` command writes both collections._",
        "<em>Source fields on the left, the graph model on the right.</em>",
        "<br><i>Source fields on the left.</i>",
    ],
)
@pytest.mark.parametrize("gap", ["\n", "\n\n"])
def test_an_image_with_an_italic_line_under_it_passes(caption: str, gap: str) -> None:
    text = f"![The mapping studio](docs/assets/studio.png){gap}{caption}\n\nMore text.\n"
    assert diagram_findings(text) == []


@pytest.mark.parametrize(
    "under",
    [
        "**Figure 1**",
        "__Figure 1__",
        "*Half* of the line is italic.",
        "*Half* of the *line*",
        "<strong>Figure 1</strong>",
        "<em>Half</em> of the line.",
        "```\ncode\n```",
        "",
    ],
)
def test_what_is_not_one_italic_line_is_not_a_caption(under: str) -> None:
    text = f"![The mapping studio](docs/assets/studio.png)\n\n{under}\n"
    assert [f.kind for f in diagram_findings(text)] == [UNCAPTIONED]


@pytest.mark.parametrize(
    "line",
    [
        "[![CI](https://github.com/org/repo/actions/workflows/ci.yml/badge.svg)](https://x.test)",
        "![License](https://img.shields.io/badge/License-Apache_2.0-blue.svg)",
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


# -- the two checks on the tree, shown on a small one -----------------------------


def test_a_new_drawing_and_a_fixed_one_are_both_reported(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    module = sys.modules[__name__]
    (tmp_path / "tests").mkdir()
    (tmp_path / "README.md").write_text("# Project\n", encoding="utf-8")
    (tmp_path / "docs").mkdir()
    (tmp_path / "docs" / "old.md").write_text(_fenced(BOXES), encoding="utf-8")
    (tmp_path / "docs" / "new.md").write_text(_fenced(ARROWS), encoding="utf-8")
    baseline = tmp_path / "tests" / "docs_diagram_baseline.json"
    baseline.write_text(json.dumps({"docs/old.md": {DRAWN: 2}}), encoding="utf-8")
    monkeypatch.setattr(module, "ROOT", tmp_path)
    monkeypatch.setattr(module, "BASELINE", baseline)

    with pytest.raises(AssertionError, match=r"docs/new\.md: 1 drawn \(lines 3\), 0 recorded"):
        test_no_document_adds_a_diagram_outside_the_standard()
    with pytest.raises(AssertionError, match=r'"docs/old\.md": "drawn" says 2.*lower it to 1'):
        test_the_baseline_records_only_what_is_still_there()

    baseline.write_text(
        json.dumps({"docs/new.md": {DRAWN: 1}, "docs/old.md": {DRAWN: 1}}), encoding="utf-8"
    )
    test_no_document_adds_a_diagram_outside_the_standard()
    test_the_baseline_records_only_what_is_still_there()
    test_the_baseline_is_written_the_way_the_checks_read_it()

    (tmp_path / "docs" / "old.md").write_text("Rewritten as Mermaid.\n", encoding="utf-8")
    with pytest.raises(AssertionError, match=r'"docs/old\.md": "drawn" says 1.*remove it'):
        test_the_baseline_records_only_what_is_still_there()


def test_a_linked_document_is_read_once_where_it_lives(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """One guide kept under two names is one document, and a link to nothing is not an error."""
    (tmp_path / "AGENTS.md").write_text(_fenced(ARROWS), encoding="utf-8")
    try:
        os.symlink("AGENTS.md", tmp_path / "CLAUDE.md")
        os.symlink("gone.md", tmp_path / "MISSING.md")
    except (OSError, NotImplementedError):
        pytest.skip("this platform cannot make symbolic links")
    monkeypatch.setattr(sys.modules[__name__], "ROOT", tmp_path)
    found = {document: counts(findings) for document, findings in _found().items()}
    assert found == {"AGENTS.md": {DRAWN: 1}}
