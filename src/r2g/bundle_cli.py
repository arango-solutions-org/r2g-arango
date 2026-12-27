"""``r2g bundle``: build, review, approve and run an offline load package (PRD P6.14)."""

from __future__ import annotations

import os
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Optional

import typer
from rich.console import Console
from rich.markup import escape
from rich.table import Table

from r2g import approval_bundle as ab
from r2g.config import UnreachableEdgeError
from r2g.governance import DEFAULT_THRESHOLD
from r2g.log import get_logger
from r2g.security import one_line

bundle_app = typer.Typer(help="Offline load packages: build, review, approve, run")
console = Console()
log = get_logger(__name__)

_PACKAGE = typer.Argument(..., help="The package ZIP")
_APPROVAL = typer.Option(..., "--approval", help="The approval file from r2g bundle approve")
_RUNTIME = typer.Option(..., "--runtime", help="Folder for the extracted rows; keep it private")


@contextmanager
def _reported(doing: str) -> Iterator[None]:
    """Print why ``doing`` was refused or failed, and exit 1."""
    try:
        yield
    except (ab.BundleError, UnreachableEdgeError) as exc:
        console.print(f"[red]{escape(str(exc))}[/red]")
        raise typer.Exit(code=1) from None
    except Exception as exc:
        log.exception("bundle_failed", doing=doing)
        console.print(f"[red]{doing} failed:[/red] {escape(str(exc))}")
        raise typer.Exit(code=1) from None


def _shown(text: str) -> str:
    """A name from a package, as text that cannot move the cursor or hide."""
    return escape(one_line(text))


def _place(value: str) -> str:
    """One part of where a package reads or writes, in quotes so it cannot run into the
    next, with its ASCII spelling when a letter of it may only look like another."""
    text = one_line(value)
    return escape(f'"{text}"' if text.isascii() else f'"{text}" ({ascii(value)[1:-1]})')


#: How ``inspect`` names each list of sensitive columns in ``preflight.json``.
_SENSITIVE = (
    ("Sensitive columns left out", "columns_left_out"),
    ("Sensitive columns loaded as they are", "columns_loaded"),
    ("Sensitive columns loaded masked", "columns_loaded_masked"),
    ("Sensitive columns read but not loaded", "columns_read_not_loaded"),
    ("Sensitive columns used as keys, so their values are loaded", "sensitive_columns_in_keys"),
)


def _write_new(path: Path, data: bytes) -> None:
    try:
        with path.open("xb") as handle:
            handle.write(data)
    except FileExistsError:
        raise ab.BundleError(f"{path} already exists") from None


def _secret(name: str) -> str:
    value = os.environ.get(name)
    if value is None:
        raise ab.BundleError(f"Set {name} first")
    return value


@bundle_app.command("create")
def create(
    project: str = typer.Argument(..., help="The project whose saved mapping to package"),
    output: Path = typer.Option(..., "--output", "-o", help="The ZIP to write"),
    account: Optional[str] = typer.Option(
        None, "--snowflake-account", help="For a source registered without a connection"
    ),
    database: Optional[str] = typer.Option(None, "--snowflake-database", help="As above"),
    schema: Optional[str] = typer.Option(None, "--snowflake-schema", help="As above"),
    threshold: str = typer.Option(
        DEFAULT_THRESHOLD, "--sensitivity-threshold",
        help="Leave out unmasked columns classified above this level",
    ),
    allow_sensitive: bool = typer.Option(
        False, "--allow-sensitive", help="Keep columns above the threshold"
    ),
) -> None:
    """Build a project's load package. Connects to nothing."""
    from r2g.catalog import CatalogManager

    with _reported("Building the package"):
        built = ab.build_bundle(
            CatalogManager(), project,
            snowflake={"account": account, "database": database, "schema": schema},
            threshold=threshold, allow_sensitive=allow_sensitive,
        )
        _write_new(output, built.data)
    console.print(f"[green]Wrote[/green] {escape(str(output))}")
    console.print(f"Content root: {built.content_root}", soft_wrap=True)
    if built.excluded:
        console.print(f"[yellow]Sensitive columns left out:[/yellow] {_shown(', '.join(built.excluded))}")
    if built.fields_left_out:
        console.print(
            "[yellow]Fields not loaded, since each reads a sensitive column:[/yellow] "
            + _shown(", ".join(built.fields_left_out))
        )
    if built.sensitive_keys:
        console.print(
            "[yellow]Sensitive columns used as keys, so their values are loaded:[/yellow] "
            + _shown(", ".join(built.sensitive_keys))
        )


@bundle_app.command("inspect")
def inspect(package: Path = _PACKAGE) -> None:
    """Check a package's files and show what it would do."""
    with _reported("Reading the package"):
        bundle = ab.open_bundle(package)
        plan, preflight = bundle.plan, bundle.preflight
    source, target = plan["source"], plan["target"]
    console.print("[green]The package is what r2g writes from its mapping and snapshot.[/green]")
    console.print(f"Content root: {bundle.content_root}", soft_wrap=True)
    console.print(f"Built with r2g {bundle.manifest['r2g_version']}, project {_shown(bundle.manifest['project'])}")
    console.print(_shown(f"From: {source['account']} {source['database']}.{source['schema']}"), soft_wrap=True)
    console.print(
        f"To:   {_place(target['endpoint'])}, database {_place(target['database'])}, "
        f"as user {_place(target['username'])}", soft_wrap=True)
    table = Table()
    table.add_column("Table")
    table.add_column("Key")
    table.add_column("Columns read", justify="right")
    for item in plan["tables"]:
        table.add_row(_shown(item["table"]), _shown(", ".join(item["key"])), str(len(item["columns"])))
    console.print(table)
    kinds = [o["kind"] for o in plan["objects"]]
    console.print(f"Loads {kinds.count('document')} document and {kinds.count('edge')} edge collections.")
    for label, name in _SENSITIVE:
        if preflight[name]:
            console.print(f"[yellow]{label}:[/yellow] {_shown(', '.join(preflight[name]))}")
    odd = sorted({n for n in _names(plan) if one_line(n) != n})
    if odd:
        console.print(
            "[yellow]Names with control or invisible characters, which other programs may show "
            f"as something else:[/yellow] {_shown(', '.join(odd))}"
        )


def _names(plan: dict[str, Any]) -> Iterator[str]:
    for item in plan["tables"]:
        yield item["table"]
        yield from item["columns"]
    for item in plan["objects"]:
        yield item["collection"]


@bundle_app.command("approve")
def approve(
    package: Path = _PACKAGE,
    approver: str = typer.Option(..., "--approver", help="Who approves it"),
    note: str = typer.Option("", "--note", help="Kept in the approval"),
    output: Path = typer.Option(..., "--output", "-o", help="The approval file to write"),
) -> None:
    """Record an approval of exactly this package."""
    with _reported("Recording the approval"):
        bundle = ab.open_bundle(package)
        _write_new(output, ab.approve(bundle, approver, note))
    console.print(f"[green]Approved[/green] {bundle.content_root}", soft_wrap=True)


@bundle_app.command("extract")
def extract(package: Path = _PACKAGE, approval: Path = _APPROVAL, runtime: Path = _RUNTIME) -> None:
    """Read the approved package's rows from Snowflake. Set R2G_BUNDLE_SOURCE."""
    from r2g import bundle_runtime

    with _reported("The extraction"):
        bundle = ab.open_bundle(package)
        ab.check_approval(bundle, approval)
        receipt = bundle_runtime.extract(
            bundle, _secret(ab.SOURCE_ENV), runtime, progress=lambda m: console.print(_shown(m))
        )
    rows = sum(t["rows_read"] for t in receipt["tables"])
    console.print(
        f"[green]Read {rows:,} rows from {len(receipt['tables'])} tables[/green] into "
        + escape(str(runtime / bundle_runtime.DATA_DIR))
    )


@bundle_app.command("load")
def load(package: Path = _PACKAGE, approval: Path = _APPROVAL, runtime: Path = _RUNTIME) -> None:
    """Load the extracted rows into the approved target. Set ARANGO_PASSWORD."""
    from r2g import bundle_runtime

    with _reported("The load"):
        bundle = ab.open_bundle(package)
        record = ab.check_approval(bundle, approval)
        report = bundle_runtime.load(
            bundle, _secret("ARANGO_PASSWORD"), runtime, record,
            progress=lambda m: console.print(_shown(m)),
        )
    table = Table()
    table.add_column("Collection")
    table.add_column("Stored", justify="right")
    table.add_column("Links to no document", justify="right")
    for item in report["collections"]:
        table.add_row(_shown(item["collection"]), f"{item['stored']:,}",
                      str(item.get("pointing_at_no_document", "")))
    console.print(table)
    console.print("[green]Every extracted row was loaded.[/green]")
