"""Running an approved package (PRD P6.14): extract from Snowflake, load into ArangoDB.

:func:`extract` turns each source row into its document and edges with the transformers
every other r2g load uses, so a packaged load stores what a direct one would. The files
appear under ``data/`` only once all of them are complete. :func:`load` checks them, the
approval and the target before ``arangoimport`` writes anything, and counts what arrived.
"""

from __future__ import annotations

import hashlib
import json
import os
import shutil
import subprocess
import tempfile
import time
from collections.abc import Callable
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from r2g import __version__
from r2g.approval_bundle import (
    IMPORT_SCRIPT,
    SOURCE_ENV,
    VERIFIED_ENV,
    Bundle,
    BundleError,
    normalized_account,
    snowflake_identity,
)
from r2g.config import edge_end_collection, selected_keys
from r2g.connectors.base import create_source_connector, fetch_in_batches
from r2g.security import masked_errors
from r2g.soft_delete import SoftDeletes
from r2g.transformers.edge_transformer import EdgeTransformer
from r2g.transformers.node_transformer import NodeTransformer

RECEIPT = "extraction.json"
RECEIPT_FORMAT = "r2g-bundle-extraction"
LOAD_REPORT = "load-report.json"
DATA_DIR = "data"
_BATCH = 10_000
_POLL_SECONDS = 0.5

Progress = Callable[[str], None]


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def _check_version(bundle: Bundle) -> None:
    built = bundle.manifest["r2g_version"]
    if built != __version__:
        raise BundleError(
            f"The package was built and approved with r2g {built}, and this is {__version__}. "
            f"Install that version: pip install 'r2g-arango[snowflake]=={built}'"
        )


class _Output:
    """One collection's file, with its rows counted and its bytes hashed as written."""

    def __init__(self, path: Path) -> None:
        self.path = path
        self.rows = 0
        self.size = 0
        self._digest = hashlib.sha256()
        path.touch(mode=0o600)

    def open(self) -> None:
        self._file = self.path.open("ab")

    def write(self, document: dict[str, Any]) -> None:
        line = (json.dumps(document, ensure_ascii=False, allow_nan=False,
                           separators=(",", ":")) + "\n").encode("utf-8")
        self._file.write(line)
        self._digest.update(line)
        self.rows += 1
        self.size += len(line)

    def close(self) -> None:
        self._file.close()

    def described(self) -> dict[str, Any]:
        return {"rows": self.rows, "size": self.size, "sha256": self._digest.hexdigest()}


# ── Extraction ───────────────────────────────────────────────────────


def extract(
    bundle: Bundle, source_url: str, runtime: Path, *, progress: Progress = lambda _: None
) -> dict[str, Any]:
    """Read every table of the plan into ``runtime/data`` and return the receipt."""
    _check_version(bundle)
    plan = bundle.plan
    source = plan["source"]
    named = snowflake_identity(source_url)
    if named.get("account") != normalized_account(source["account"]):
        raise BundleError(
            f"The Snowflake connection is not to account {source['account']}, which the package "
            "was approved for"
        )
    final = runtime / DATA_DIR
    if final.exists():
        raise BundleError(f"{final} already exists; extract into a new folder or remove it first")
    runtime.mkdir(parents=True, exist_ok=True, mode=0o700)
    # In the same folder, so publishing is one rename.
    staging = Path(tempfile.mkdtemp(prefix=".extracting-", dir=runtime))
    try:
        with masked_errors(source_url, source_type="snowflake"):
            receipt = _extract_into(staging, bundle, plan, source_url, progress)
        (staging / RECEIPT).write_text(json.dumps(receipt, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        staging.rename(final)
    except BaseException:
        shutil.rmtree(staging, ignore_errors=True)
        raise
    return receipt


def _extract_into(
    staging: Path, bundle: Bundle, plan: dict[str, Any], source_url: str, progress: Progress
) -> dict[str, Any]:
    outputs = {o["collection"]: _Output(staging / o["file"]) for o in plan["objects"]}
    started = _now()
    connector = create_source_connector("snowflake", source_url, schema_name=plan["source"]["schema"])
    tables = []
    session: Any = connector.open_session()
    with session:
        cursor = session.connection.cursor()
        try:
            # Every key first: a bad one should be known before hours of reading.
            for table in plan["tables"]:
                if table["duplicate_key_sql"] is None:
                    continue
                cursor.execute(table["duplicate_key_sql"])
                repeated = int(cursor.fetchone()[0])
                if repeated:
                    raise BundleError(
                        f"{table['table']}: {repeated} value(s) of its key ({', '.join(table['key'])}) "
                        "are on more than one row, which would merge those rows. The key is wrong, or "
                        "the data is"
                    )
            for table in plan["tables"]:
                progress(f"Reading {table['table']}")
                tables.append(_extract_table(cursor, table, bundle, outputs))
        finally:
            cursor.close()
    return {
        "format": RECEIPT_FORMAT,
        "content_root": bundle.content_root,
        "started_at": started,
        "finished_at": _now(),
        "tables": tables,
        "files": {o["file"]: outputs[o["collection"]].described() for o in plan["objects"]},
    }


def _extract_table(
    cursor: Any, table: dict[str, Any], bundle: Bundle, outputs: dict[str, _Output]
) -> dict[str, Any]:
    name = table["table"]
    mapping, definition = bundle.mapping, bundle.schema.tables[table["table"]]
    documents = [
        (outputs[cm.target_collection], NodeTransformer(
            definition, collection_mapping=cm, key_separator=mapping.key_separator,
            type_overrides=mapping.type_overrides,
        ))
        for cm in mapping.collections.values()
        if cm.collection_type == "document" and cm.source_table == name
    ]
    edges = [
        (outputs[edge.edge_collection], EdgeTransformer(
            edge, definition, key_separator=mapping.key_separator,
            source_key_fields=selected_keys(mapping).get(name),
            from_name=edge_end_collection(mapping, edge, "from"),
            to_name=edge_end_collection(mapping, edge, "to"),
        ))
        for edge in mapping.edges if edge.from_collection == name
    ]
    soft_deletes = SoftDeletes(mapping)
    used = {id(out): out for out, _ in (*documents, *edges)}.values()

    cursor.execute(table["sql"])
    query_id = getattr(cursor, "sfqid", None)
    columns = [d[0] for d in cursor.description]
    if columns != table["columns"]:
        raise BundleError(f"{name} returned other columns than the package asks for")
    read = deleted = empty_links = 0
    for out in used:
        out.open()
    try:
        for values in fetch_in_batches(cursor, _BATCH):
            row = dict(zip(columns, values))
            read += 1
            if soft_deletes.drops(name, row):
                deleted += 1
                continue
            # Said here without the row: the transformers' own error prints it.
            missing = [c for c in table["key"] if row[c] is None]
            if missing:
                raise BundleError(f"{name}: row {read} has no value for its key ({', '.join(missing)})")
            try:
                for out, node in documents:
                    out.write(node.transform_row(row))
                for out, link in edges:
                    document = link.transform_row(row)
                    if document is None:
                        empty_links += 1
                    else:
                        out.write(document)
            except (TypeError, ValueError) as exc:
                raise BundleError(
                    f"{name}: row {read} holds a value that does not fit its column's type "
                    f"({type(exc).__name__}), so it cannot be written"
                ) from None
    finally:
        for out in used:
            out.close()
    return {
        "table": name, "query_id": query_id, "rows_read": read,
        "rows_flagged_deleted": deleted, "links_without_a_value": empty_links,
    }


# ── Loading ──────────────────────────────────────────────────────────


def _checked_data(bundle: Bundle, runtime: Path) -> dict[str, Any]:
    """The receipt of ``runtime/data``, refusing files that are not what it records."""
    data = runtime / DATA_DIR
    try:
        receipt = json.loads((data / RECEIPT).read_bytes())
        recorded = receipt["files"]
        root = receipt["content_root"]
    except (OSError, ValueError, KeyError, TypeError) as exc:
        raise BundleError(f"{data} holds no finished extraction; run r2g bundle extract first") from exc
    if root != bundle.content_root:
        raise BundleError(f"{data} was extracted with another package (content root {root})")
    expected = {o["file"] for o in bundle.plan["objects"]}
    present = {p.name for p in data.iterdir()} - {RECEIPT}
    if set(recorded) != expected or present != expected:
        names = ", ".join(sorted((present ^ expected) | (set(recorded) ^ expected)))
        raise BundleError(f"{data} does not hold exactly the package's files: {names}")
    for name, entry in recorded.items():
        digest = hashlib.sha256()
        with (data / name).open("rb") as handle:
            for block in iter(lambda: handle.read(1024 * 1024), b""):
                digest.update(block)
        if digest.hexdigest() != entry["sha256"]:
            raise BundleError(f"{data / name} changed after it was extracted")
    return receipt


def _comparable(definitions: list[dict[str, Any]]) -> list[tuple[str, list[str], list[str]]]:
    return sorted(
        (d["edge_collection"], sorted(d["from_vertex_collections"]), sorted(d["to_vertex_collections"]))
        for d in definitions
    )


def _check_target(db: Any, plan: dict[str, Any]) -> list[dict[str, Any]]:
    """Refuse a target that holds data or another graph; return the collections to create."""
    absent, full = [], []
    for item in plan["objects"]:
        name = item["collection"]
        if not db.has_collection(name):
            absent.append(item)
            continue
        collection = db.collection(name)
        if bool(collection.properties()["edge"]) != (item["kind"] == "edge"):
            raise BundleError(f"Collection {name} exists but does not hold {item['kind']}s")
        if collection.count():
            full.append(name)
    if full:
        raise BundleError(
            f"These collections already hold documents: {', '.join(full)}. Empty them first; r2g "
            "does not delete loaded data"
        )
    graph = plan["graph"]
    if graph and db.has_graph(graph["name"]):
        existing = db.graph(graph["name"]).edge_definitions()
        if _comparable(existing) != _comparable(graph["edge_definitions"]):
            raise BundleError(f"Graph {graph['name']} exists with another definition; r2g does not change it")
    return absent


def _unmatched_links(db: Any, collection: str) -> int:
    """How many edges point at a document that was not loaded. Run as a server job, because
    a large collection takes longer than one request may."""
    job = db.begin_async_execution(return_result=True).aql.execute(
        "RETURN COUNT(FOR e IN @@edges FILTER DOCUMENT(e._from) == null "
        "OR DOCUMENT(e._to) == null RETURN 1)",
        bind_vars={"@edges": collection},
    )
    while job.status() != "done":
        time.sleep(_POLL_SECONDS)
    return int(next(iter(job.result())))


def load(
    bundle: Bundle,
    password: str,
    runtime: Path,
    approval: dict[str, Any],
    *,
    progress: Progress = lambda _: None,
) -> dict[str, Any]:
    """Import ``runtime/data`` into the package's target and return the report."""
    from arango import ArangoClient

    from r2g.connectors.arango_client import open_client

    _check_version(bundle)
    receipt = _checked_data(bundle, runtime)
    if shutil.which("arangoimport") is None:
        raise BundleError("arangoimport is not on the PATH; install the ArangoDB client tools")
    plan, target = bundle.plan, bundle.plan["target"]
    client = open_client(ArangoClient, target["endpoint"], password)
    try:
        db = client.db(target["database"], username=target["username"], password=password)
        for item in _check_target(db, plan):
            db.create_collection(item["collection"], edge=item["kind"] == "edge")
        started = _now()
        _run_import(bundle, target, password, runtime / DATA_DIR)

        counted = []
        for item in plan["objects"]:
            expected = receipt["files"][item["file"]]["rows"]
            stored = db.collection(item["collection"]).count()
            if stored != expected:
                raise BundleError(f"{item['collection']} holds {stored} of {expected} extracted rows")
            entry = {"collection": item["collection"], "kind": item["kind"], "stored": stored}
            if item["kind"] == "edge":
                progress(f"Checking the links in {item['collection']}")
                entry["pointing_at_no_document"] = _unmatched_links(db, item["collection"])
            counted.append(entry)
        graph = plan["graph"]
        if graph and not db.has_graph(graph["name"]):
            db.create_graph(graph["name"], edge_definitions=graph["edge_definitions"])
    finally:
        client.close()
    report = {
        "content_root": bundle.content_root,
        "approver": approval["approver"],
        "approved_at": approval["approved_at"],
        "started_at": started,
        "finished_at": _now(),
        "collections": counted,
        "graph": graph["name"] if graph else None,
    }
    (runtime / LOAD_REPORT).write_text(json.dumps(report, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    return report


def _run_import(bundle: Bundle, target: dict[str, str], password: str, data: Path) -> None:
    """Run the package's import script, given the target the package names whatever the
    caller's environment says."""
    env = {
        # Without the Snowflake credentials the extraction may have left set.
        **{name: value for name, value in os.environ.items() if name != SOURCE_ENV},
        VERIFIED_ENV: bundle.content_root,
        "ARANGO_ENDPOINT": target["endpoint"],
        "ARANGO_DB": target["database"],
        "ARANGO_USER": target["username"],
        "ARANGO_PASSWORD": password,
    }
    with tempfile.TemporaryDirectory() as folder:
        script = Path(folder) / IMPORT_SCRIPT
        script.write_bytes(bundle.files[IMPORT_SCRIPT])
        result = subprocess.run(["bash", str(script)], cwd=data, env=env, check=False)
    if result.returncode != 0:
        raise BundleError(
            "The import stopped; the message above says at which collection. What was loaded "
            "before it is still there"
        )
