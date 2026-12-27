"""The offline approval package (PRD P6.14): one ZIP holding everything a load will do.

A project's saved mapping, pinned snapshot, ontology and key overlay go into a ZIP with
the exact SQL to run and the exact import commands, and no rows or credentials. Someone
who can reach both systems reads it, records an approval of its *content root*, and runs
it (:mod:`r2g.bundle_runtime`).

The content root is the SHA-256 of ``manifest.json``, which lists the SHA-256 of every
other file. Any changed input is a different root, so an approval of the old one does not
cover it. The same inputs give the same ZIP, byte for byte.

Building and opening share one step, :func:`_assemble`: it checks a package's inputs and
writes every file from them. Opening writes the whole package again that way and refuses
it unless it comes out the same, byte for byte, so what a person reviews is what runs and
the reports in it are true of it.

The checksums and the approval record catch mix-ups and changes. They are not a
signature: someone who can rewrite the ZIP and the approval can make them agree.
"""

from __future__ import annotations

import hashlib
import io
import json
import re
import unicodedata
import zipfile
import zlib
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path, PurePosixPath
from typing import Any
from urllib.parse import unquote, urlsplit

import yaml

from r2g import __version__
from r2g.catalog import (
    CatalogManager,
    OntologyBundle,
    Project,
    SchemaSnapshot,
    SourceConfig,
    validate_project_name,
)
from r2g.classification import SENSITIVITY_ORDER, exceeds_threshold, tier_of
from r2g.config import (
    ConfigManager,
    UnreachableEdgeError,
    refuse_unreachable_edges,
    validate_config,
)
from r2g.connectors.base import quote_double
from r2g.expressions import ExpressionError, extract_bind_references
from r2g.generators.arangoimport import IMPORT_GUARD, ArangoImportGenerator, _guarded
from r2g.governance import (
    DEFAULT_THRESHOLD,
    EntitlementReport,
    apply_sensitivity_gate,
    build_entitlement_report,
)
from r2g.keys import row_key_columns
from r2g.ontology_import import (
    OntologyImportError,
    canonical_digest,
    canonical_json,
    compile_ontology_mapping,
)
from r2g.security import (
    one_line,
    redact_connection_string,
    refuse_system_database,
    without_userinfo,
)
from r2g.snapshot import is_offline, overlay_fingerprint
from r2g.soft_delete import SoftDeletes
from r2g.transformers.node_transformer import NodeTransformer
from r2g.types import MappingConfig, Schema, Table

BUNDLE_FORMAT = "r2g-approval-bundle"
APPROVAL_FORMAT = "r2g-bundle-approval"
FORMAT_VERSION = 1

MANIFEST = "manifest.json"
CHECKSUMS = "SHA256SUMS"
PLAN = "plan.json"
SCHEMA_FILE = "schema/snapshot.json"
OVERLAY_FILE = "schema/key-overlay.json"
MAPPING_FILE = "mapping.yaml"
PREFLIGHT = "preflight.json"
EXTRACT_SQL = "extract.sql"
IMPORT_SCRIPT = "import.sh"
README = "README.md"

#: The mapping an imported ontology became, and the names r2g gives the documents it was
#: imported from.
NORMALIZED_ONTOLOGY = "ontology/normalized.json"
_ONTOLOGY_DOCUMENT = re.compile(r"ontology/(source|equivalent)/[A-Za-z0-9_.-]+")

#: Set by ``r2g bundle load`` once its checks pass; the import script refuses without it.
VERIFIED_ENV = "R2G_BUNDLE_CONTENT_ROOT"

#: The most a ZIP may unpack to. An ontology closure is at most 8 files of 50 MB.
MAX_BUNDLE_BYTES = 1024 * 1024 * 1024

#: The oldest time a ZIP entry can hold, so the ZIP does not depend on when it was made.
_ZIP_TIME = (1980, 1, 1, 0, 0, 0)

# What Snowflake allows in an account identifier and an unquoted name. Strict on purpose:
# a mistyped URL can leave part of its password where the account or database belongs.
_ACCOUNT = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]*")
_NAME = re.compile(r"[A-Za-z_][A-Za-z0-9_$]*")
_VERSION = re.compile(r"[0-9A-Za-z.+-]{1,40}")


class BundleError(ValueError):
    """A package could not be built, or may not be used."""


def _json(value: Any) -> bytes:
    return (json.dumps(value, ensure_ascii=False, indent=2, sort_keys=True) + "\n").encode("utf-8")


def sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


# ── Identities ───────────────────────────────────────────────────────


def normalized_account(account: str) -> str:
    """An account identifier as compared: Snowflake ignores its case."""
    return account.strip().lower().removesuffix(".snowflakecomputing.com")


def snowflake_identity(url: str) -> dict[str, str]:
    """The account, database and schema a ``snowflake://`` URL names, and nothing else of it.

    A part that is absent, a ``$VAR`` or not a plain name is left out rather than shown.
    """
    try:
        parts = urlsplit(url)
        host = parts.hostname or ""
    except ValueError:
        return {}
    if parts.scheme.lower() != "snowflake" or "@" not in parts.netloc:
        return {}
    path = [unquote(p) for p in parts.path.split("/") if p]
    found: dict[str, str] = {}
    if len(path) > 2 or any(not _NAME.fullmatch(p) for p in path):
        return {}
    if _ACCOUNT.fullmatch(host):
        found["account"] = normalized_account(host)
    for name, value in zip(("database", "schema"), path):
        found[name] = value.upper()
    return found


def _source_identity(
    source: SourceConfig, snapshot: SchemaSnapshot, given: Mapping[str, str | None]
) -> dict[str, str]:
    """Which Snowflake schema the package reads: what the source records, completed by what
    the caller gives for a source registered without a connection."""
    if source.source_type != "snowflake":
        raise BundleError(
            f"Source '{source.name}' is {source.source_type}; packages can be built only for "
            "Snowflake sources"
        )
    known = {} if is_offline(source) else snowflake_identity(source.connection_string)
    if snapshot.pg_schema and snapshot.pg_schema.lower() != "public":
        known["schema"] = snapshot.pg_schema.upper()
    asked: dict[str, str] = {}
    for part, value in given.items():
        if not value:
            continue
        pattern = _ACCOUNT if part == "account" else _NAME
        if not pattern.fullmatch(value):
            raise BundleError(f"The Snowflake {part} is not a plain identifier")
        asked[part] = normalized_account(value) if part == "account" else value.upper()
    for part, value in asked.items():
        if known.get(part, value) != value:
            raise BundleError(
                f"The Snowflake {part} given ({value}) is not the one source "
                f"'{source.name}' records ({known[part]})"
            )
    identity = {**known, **asked}
    missing = [p for p in ("account", "database", "schema") if p not in identity]
    if missing:
        raise BundleError(
            f"Source '{source.name}' does not record its Snowflake {', '.join(missing)}; give "
            + ", ".join(f"--snowflake-{p}" for p in missing)
        )
    return {"type": "snowflake", **{p: identity[p] for p in ("account", "database", "schema")}}


def _check_source(source: dict[str, str]) -> None:
    """Refuse a source other than one :func:`_source_identity` gives."""
    account, database, schema = source["account"], source["database"], source["schema"]
    if (
        source != {"type": "snowflake", "account": account, "database": database, "schema": schema}
        or not _ACCOUNT.fullmatch(account) or normalized_account(account) != account
        or any(not _NAME.fullmatch(n) or n.upper() != n for n in (database, schema))
    ):
        raise BundleError("The package's Snowflake source is not one r2g writes")


def _target_identity(catalog: CatalogManager, project: Project) -> dict[str, str]:
    target = catalog.get_target(project.target_name) if project.target_name else None
    if target is None:
        raise BundleError(f"Project '{project.name}' has no registered ArangoDB target")
    identity = {
        "endpoint": without_userinfo(target.endpoint)[0], "database": target.database,
        "username": target.username,
    }
    _check_target(identity)
    return identity


def _check_target(target: dict[str, str]) -> None:
    """Refuse a target that is not a plain endpoint, database and user."""
    endpoint, database, username = target["endpoint"], target["database"], target["username"]
    if target != {"endpoint": endpoint, "database": database, "username": username}:
        raise BundleError("The package's target is not one r2g writes")
    try:
        refuse_system_database(database)
    except ValueError as err:
        raise BundleError(str(err)) from err
    if without_userinfo(endpoint)[0] != endpoint or redact_connection_string(endpoint) != endpoint:
        raise BundleError("The target's endpoint is not a plain URL such as https://host:8529")
    for what, value in (("endpoint", endpoint), ("database", database), ("user", username)):
        # It could show a reviewer another target. Not the two joiners that emoji and Persian
        # names hold: what a reviewer reads shows those as escapes (one_line).
        if any(unicodedata.category(c) in ("Cc", "Cf", "Cn", "Co", "Cs", "Zl", "Zp")
               for c in value if c not in "\u200c\u200d"):
            raise BundleError(f"The target's {what} holds a control or invisible character")



# ── The plan ─────────────────────────────────────────────────────────


def _needed_columns(table: Table, mapping: MappingConfig, key: list[str]) -> list[str]:
    """The columns a load of ``table`` reads, in the table's order. A column the mapping
    leaves out is not read at all."""
    needed = set(key)
    for cm in mapping.collections.values():
        if cm.source_table != table.name or cm.collection_type != "document":
            continue
        kept = {c.name for c in table.columns} if cm.include_fields is None else set(cm.include_fields)
        needed |= kept - set(cm.exclude_fields)
        for fx in cm.field_expressions:
            needed |= set(fx.sources or [fx.target]) | set(extract_bind_references(fx.expression))
        if cm.soft_delete is not None:
            needed.add(cm.soft_delete.column)
    for edge in mapping.edges:
        if edge.from_collection == table.name:
            needed |= set(edge.from_fields)
    return [c.name for c in table.columns if c.name in needed]


def _slug(name: str) -> str:
    return re.sub(r"[^A-Za-z0-9_-]+", "_", name)[:80]


def build_plan(
    mapping: MappingConfig,
    schema: Schema,
    source: dict[str, str],
    target: dict[str, str],
    graph_name: str,
) -> dict[str, Any]:
    """Every query the package runs and every file, collection and graph it makes."""
    documents = [cm for cm in mapping.collections.values() if cm.collection_type == "document"]
    if not documents:
        raise BundleError("The mapping loads no document collections")
    keys = {cm.source_table: cm.key_fields for cm in documents if cm.key_fields}
    names = dict.fromkeys(
        [cm.source_table for cm in documents] + [e.from_collection for e in mapping.edges]
    )
    soft_deletes = SoftDeletes(mapping)
    tables = []
    for name in sorted(names):
        table = schema.tables[name]
        key = row_key_columns(table, key_fields=keys.get(name))
        columns = _needed_columns(table, mapping, key)
        qualified = ".".join(quote_double(p) for p in (source["database"], source["schema"], name))
        key_list = ", ".join(quote_double(c) for c in key)
        tables.append({
            "table": name,
            "kind": "view" if table.is_view else "table",
            "columns": columns,
            "sql": f"SELECT {', '.join(quote_double(c) for c in columns)} FROM {qualified}",  # noqa: S608
            "key": key,
            # A key that repeats would merge rows, so nothing is read while one does. Not
            # asked of a table whose deleted rows are left out: only those may repeat.
            "duplicate_key_sql": None if name in soft_deletes.tables else (
                f"SELECT COUNT(*) FROM (SELECT 1 AS N FROM {qualified} "  # noqa: S608
                f"GROUP BY {key_list} HAVING COUNT(*) > 1) AS REPEATED"
            ),
        })

    # Files are numbered: two collections may differ only in case, which some file systems
    # treat as one name.
    objects: list[dict[str, str]] = []
    for kind, collections in (
        ("document", dict.fromkeys(cm.target_collection for cm in documents)),
        ("edge", dict.fromkeys(e.edge_collection for e in mapping.edges)),
    ):
        for collection in collections:
            objects.append({
                "collection": collection,
                "kind": kind,
                "file": f"{len(objects) + 1:04d}-{_slug(collection)}.jsonl",
            })
    repeated = {o["collection"] for o in objects if o["kind"] == "document"} & {
        o["collection"] for o in objects if o["kind"] == "edge"
    }
    if repeated:
        raise BundleError(f"Used for both documents and edges: {', '.join(sorted(repeated))}")

    definitions = ConfigManager.graph_edge_definitions(mapping)
    return {
        "source": source,
        "target": target,
        "tables": tables,
        "objects": objects,
        "graph": {"name": graph_name, "edge_definitions": definitions} if definitions else None,
    }


def _refuse_unsupported(mapping: MappingConfig, schema: Schema, identity: dict[str, str]) -> None:
    if mapping.graph_layout == "lpg":
        raise BundleError("Packages do not support the LPG layout; load this mapping from the Studio")
    delegated = [
        f"{cm.target_collection}.{fx.target}"
        for cm in mapping.collections.values()
        if cm.collection_type == "document"
        for fx in NodeTransformer(schema.tables[cm.source_table], collection_mapping=cm).delegated_expressions
    ]
    if delegated:
        raise BundleError(
            "These fields are computed by ArangoDB during a load, which an offline package "
            f"cannot do: {', '.join(delegated)}"
        )
    elsewhere = sorted(
        name for name in {cm.source_table for cm in mapping.collections.values()}
        if (schema.tables[name].schema_name or "public").lower()
        not in ("public", identity["schema"].lower())
    )
    if elsewhere:
        raise BundleError(
            f"These tables are not in schema {identity['schema']}: {', '.join(elsewhere)}"
        )


def _import_script(plan: dict[str, Any], mapping: MappingConfig) -> str:
    target = plan["target"]
    generator = ArangoImportGenerator(
        mapping, endpoint=target["endpoint"], database=target["database"],
        username=target["username"], on_duplicate="error",
    )
    lines = [
        "#!/usr/bin/env bash",
        "# Generated by r2g bundle create. Loads the extracted files, stopping at the first",
        "# rejected row, repeated key or failed command. It creates and drops nothing.",
        "set -euo pipefail",
        f': "${{{VERIFIED_ENV}:?run this with r2g bundle load, which checks the approval first}}"',
        ': "${ARANGO_ENDPOINT:?}" "${ARANGO_DB:?}" "${ARANGO_USER:?}"',
        "export ARANGO_PASSWORD",
        IMPORT_GUARD,
    ]
    for item in plan["objects"]:
        command = generator._build_import_command_for_script(
            item["collection"], item["file"], collection_type=item["kind"], create_collection=False,
        )
        lines.append(_guarded(command, item["collection"]))
    return "\n".join(lines) + "\n"


def _extract_sql(plan: dict[str, Any]) -> str:
    out = ["-- Every query r2g bundle extract runs, in order. For review; plan.json is what runs."]
    checks = [t["duplicate_key_sql"] for t in plan["tables"] if t["duplicate_key_sql"]]
    out += ["", "-- Each must return 0: a key that repeats would merge rows.", *(f"{q};" for q in checks)]
    out += ["", "-- Rows to load.", *(f"{t['sql']};" for t in plan["tables"])]
    return "\n".join(out) + "\n"


_README = """# Load package: {project}

This package reads {tables} Snowflake tables or views and loads {documents} document and
{edges} edge collections into ArangoDB. It holds no rows and no credentials.

- From: account `{account}`, `{source_database}.{schema}`
- To: {endpoint}, database {target_database}, as user {username}

## Review it

- `extract.sql`: every query that will run.
- `mapping.yaml`: how tables become collections and links.
- `preflight.json`: what was checked, and each sensitive column: left out, masked, loaded or
  used in a key.
- `import.sh`: the import commands. `schema/` and `ontology/` hold what the mapping was built from.

## Run it

You need Python 3.10 or later, `arangoimport` on the PATH, and this exact r2g version:

```sh
pip install 'r2g-arango[snowflake]=={version}'
```

1. Check the package, and note its content root:

   ```sh
   r2g bundle inspect PACKAGE.zip
   ```

2. Approve it. The approval covers this content root only:

   ```sh
   r2g bundle approve PACKAGE.zip --approver "Your name" -o approval.json
   ```

3. Extract the rows. `{source_env}` is
   `snowflake://USER:PASSWORD@{account}/{source_database}/{schema}?warehouse=WAREHOUSE&role=ROLE`:

   ```sh
   export {source_env}=...
   r2g bundle extract PACKAGE.zip --approval approval.json --runtime ./run
   ```

4. Load them. The database must exist, and the collections must be empty or absent:

   ```sh
   export ARANGO_PASSWORD=...
   r2g bundle load PACKAGE.zip --approval approval.json --runtime ./run
   ```

`./run/data` then holds your rows as plain files. Protect it, and delete it when you are done.

If a load stops part-way, what it loaded stays. Empty those collections before you load again:
r2g never deletes loaded data.
"""

#: Where ``r2g bundle extract`` reads the Snowflake connection string.
SOURCE_ENV = "R2G_BUNDLE_SOURCE"


def _code(text: str) -> str:
    """``text`` as Markdown code, whatever backticks or invisible characters it holds."""
    text = one_line(text)
    fence = "`" * (max((len(run) for run in re.findall("`+", text)), default=0) + 1)
    pad = " " if "`" in text else ""
    return f"{fence}{pad}{text}{pad}{fence}"


def _derived_files(plan: dict[str, Any], mapping: MappingConfig, project: str) -> dict[str, bytes]:
    """What a person reviews and what runs, all written from one plan."""
    kinds = [o["kind"] for o in plan["objects"]]
    source, target = plan["source"], plan["target"]
    return {
        PLAN: _json(plan),
        EXTRACT_SQL: _extract_sql(plan).encode("utf-8"),
        IMPORT_SCRIPT: _import_script(plan, mapping).encode("utf-8"),
        README: _README.format(
            project=project, tables=len(plan["tables"]), documents=kinds.count("document"),
            edges=kinds.count("edge"), account=source["account"],
            source_database=source["database"], schema=source["schema"],
            endpoint=_code(target["endpoint"]), target_database=_code(target["database"]),
            username=_code(target["username"]), version=__version__, source_env=SOURCE_ENV,
        ).encode("utf-8"),
    }


def _sensitive_keys(report: EntitlementReport) -> list[str]:
    return sorted({f"{k.source_table}.{k.column}" for k in report.key_exposures})


def _sensitive_columns(
    schema: Schema, plan: dict[str, Any], report: EntitlementReport
) -> dict[str, list[str]]:
    """Every column at or above the threshold in the tables the package reads, by what
    becomes of it. A column may be in more than one list; none is in no list."""
    stored = {f"{f.source_table}.{c}" for f in report.above_threshold for c in f.source_columns}
    masked = {f"{f.source_table}.{c}" for f in report.masked_fields for c in f.source_columns}
    read: set[str] = set()
    left_out: set[str] = set()
    for item in plan["tables"]:
        for column in schema.tables[item["table"]].columns:
            if exceeds_threshold(tier_of(column.classification), report.threshold):
                (read if column.name in item["columns"] else left_out).add(f"{item['table']}.{column.name}")
    keys = _sensitive_keys(report)
    return {
        "columns_left_out": sorted(left_out),
        "columns_loaded": sorted(read & stored),
        "columns_loaded_masked": sorted(read & masked),
        "columns_read_not_loaded": sorted(read - stored - masked - set(keys)),
        "sensitive_columns_in_keys": keys,
    }


# ── Every file, from its inputs ──────────────────────────────────────


@dataclass(frozen=True)
class _Inputs:
    """What a package is made from. Everything else in it follows from these."""

    project: str
    source: dict[str, str]
    target: dict[str, str]
    snapshot: dict[str, Any]
    schema: Schema
    mapping: MappingConfig
    ontology: dict[str, Any] | None
    ontology_files: dict[str, bytes]
    overlay: dict[str, Any] | None
    threshold: str
    allow_sensitive: bool


def _assemble(given: _Inputs) -> dict[str, bytes]:
    """Every file of the package, after checking that its inputs may be packaged.

    Building calls this, and so does opening, with what it read back: a check made only
    when building could be got round by editing the ZIP.
    """
    schema, mapping, snapshot = given.schema, given.mapping, given.snapshot
    try:
        validate_project_name(given.project)
    except (TypeError, ValueError) as exc:
        raise BundleError("The package's project name is not one r2g accepts") from exc
    _check_source(given.source)
    _check_target(given.target)
    _check_mapping(schema, mapping)
    _refuse_unsupported(mapping, schema, given.source)
    if given.threshold not in SENSITIVITY_ORDER:
        raise BundleError(f"The sensitivity threshold is not one of {', '.join(SENSITIVITY_ORDER)}")
    if not isinstance(given.allow_sensitive, bool):
        raise BundleError("The package does not say whether sensitive columns are allowed")
    report = build_entitlement_report(mapping, schema, threshold=given.threshold, project=given.project)
    if report.above_threshold and not given.allow_sensitive:
        fields = sorted(f"{f.target_collection}.{f.target_property}" for f in report.above_threshold)
        raise BundleError(f"The mapping loads sensitive columns the package does not allow: {', '.join(fields)}")
    taken_from = snapshot["schema_name"]
    if taken_from and taken_from.lower() != "public" and taken_from.upper() != given.source["schema"]:
        raise BundleError(
            f"The package reads schema {given.source['schema']}, but its snapshot is of another")
    if overlay_fingerprint(given.overlay) != snapshot["key_overlay_sha256"]:
        raise BundleError(f"{OVERLAY_FILE} is not the key overlay the snapshot was taken with")
    _check_ontology_files(given.ontology, given.ontology_files)

    plan = build_plan(mapping, schema, given.source, given.target, given.project)
    files = dict(given.ontology_files)
    if given.overlay is not None:
        files[OVERLAY_FILE] = _json(given.overlay)
    files[SCHEMA_FILE] = _json(schema.model_dump(mode="json"))
    files[MAPPING_FILE] = ConfigManager.dump_config(mapping).encode("utf-8")
    files.update(_derived_files(plan, mapping, given.project))
    files[PREFLIGHT] = _json({
        "reconciliation": _checked_ontology(given),
        "sensitive_threshold": given.threshold,
        "sensitive_allowed": given.allow_sensitive,
        **_sensitive_columns(schema, plan, report),
    })
    files[MANIFEST] = _json({
        "format": BUNDLE_FORMAT,
        "format_version": FORMAT_VERSION,
        "r2g_version": __version__,
        "project": given.project,
        "source": given.source,
        "target": given.target,
        "ontology": given.ontology,
        "snapshot": {name: snapshot[name] for name in _SNAPSHOT_FACTS},
        "files": {name: {"sha256": sha256(data), "size": len(data)} for name, data in files.items()},
    })
    files[CHECKSUMS] = _checksums(files)
    return files


#: What the manifest says of the snapshot the package was built from.
_SNAPSHOT_FACTS = (
    "id", "captured_at", "schema_name", "schema_file", "schema_file_sha256", "key_overlay_sha256",
)


def _check_mapping(schema: Schema, mapping: MappingConfig) -> None:
    issues = validate_config(schema, mapping)
    if issues:
        raise BundleError(f"The mapping does not fit the pinned snapshot: {'; '.join(issues[:5])}")
    refuse_unreachable_edges(schema, mapping)


def _check_ontology_files(ontology: dict[str, Any] | None, files: Mapping[str, bytes]) -> None:
    """Refuse an ontology record r2g does not write, and any file but the mapping the
    ontology became and the documents the record gives the hashes of."""
    if ontology is None:
        if files:
            raise BundleError("The package holds ontology files but names no ontology")
        return
    unused = datetime.fromtimestamp(0, timezone.utc)
    record = OntologyBundle.model_validate({**ontology, "imported_at": unused, "updated_at": unused})
    if _json(_ontology_record(record)) != _json(ontology):  # as text: 1.0 is not 1
        raise BundleError("The package's ontology record is not one r2g writes")
    documents = {name: data for name, data in files.items() if name != NORMALIZED_ONTOLOGY}
    if len(documents) == len(files):
        raise BundleError(f"{NORMALIZED_ONTOLOGY} is missing")
    recorded = {a.sha256.removeprefix("sha256:"): a.filename for a in record.artifacts}
    present = {sha256(data) for data in documents.values()}
    for digest, filename in recorded.items():
        if digest not in present:
            raise BundleError(f"Ontology file '{one_line(filename)}' is missing or was changed")
    names = {f"ontology/{a.filename}" for a in record.artifacts}
    for name, data in documents.items():
        if name not in names or not _ONTOLOGY_DOCUMENT.fullmatch(name) or sha256(data) not in recorded:
            raise BundleError(f"{one_line(name)} is not a document of the package's ontology")
    # The mapping is compiled from this file, which the documents' hashes do not cover.
    normalized = json.loads(files[NORMALIZED_ONTOLOGY])
    if (canonical_json(normalized) + b"\n" != files[NORMALIZED_ONTOLOGY]
            or canonical_digest(normalized.get("physicalMapping") or {}) != record.mapping_digest):
        raise BundleError(f"{NORMALIZED_ONTOLOGY} is not what the ontology's record gives the hash of")


def _ontology_record(record: OntologyBundle) -> dict[str, Any]:
    return record.model_dump(mode="json", exclude={"imported_at", "updated_at"})


def _checked_ontology(given: _Inputs) -> dict[str, Any] | None:
    """The reconciliation report, refusing an ontology that does not fit the snapshot."""
    if given.ontology is None:
        return None
    try:
        compiled, report = compile_ontology_mapping(
            json.loads(given.ontology_files[NORMALIZED_ONTOLOGY]), given.schema,
            source_schema=given.snapshot["schema_name"], ontology_id=given.ontology["id"],
            snapshot_id=given.snapshot["id"],
        )
    except OntologyImportError as exc:
        raise BundleError(str(exc)) from exc
    if not report.executable:
        first = next(i for i in report.issues if i.severity == "error")
        raise BundleError(f"The ontology does not fit the pinned snapshot: {first.message}")
    # The mapping packaged is the one that is left after the sensitivity gate.
    as_imported, _ = apply_sensitivity_gate(
        compiled, build_entitlement_report(compiled, given.schema, threshold=given.threshold),
        allow_sensitive=given.allow_sensitive,
    )
    return {
        **report.model_dump(mode="json"),
        "mapping_edited_after_import":
            ConfigManager.dump_config(as_imported) != ConfigManager.dump_config(given.mapping),
    }


# ── Building ─────────────────────────────────────────────────────────


@dataclass(frozen=True)
class BuiltBundle:
    data: bytes
    content_root: str
    excluded: list[str]
    sensitive_keys: list[str]
    #: Properties not loaded because they read a sensitive column, as ``Collection.property``.
    fields_left_out: list[str]


def _ontology_files(catalog: CatalogManager, project: Project) -> tuple[dict[str, bytes], dict | None]:
    if not project.ontology_id:
        return {}, None
    record = catalog.get_ontology(project.ontology_id)
    if record is None:
        raise BundleError(f"Ontology '{project.ontology_id}' of project '{project.name}' is not in the catalog")
    if project.ontology_fingerprint and project.ontology_fingerprint != record.canonical_graph_digest:
        raise BundleError(f"Ontology '{record.name}' changed after project '{project.name}' was created")
    root = catalog.dir / "ontologies" / record.id
    recorded = {a.sha256.removeprefix("sha256:") for a in record.artifacts}
    files: dict[str, bytes] = {}
    for path in sorted(p for p in root.rglob("*") if p.is_file()):
        name, data = f"ontology/{path.relative_to(root).as_posix()}", path.read_bytes()
        # Not a stray file, such as the ones a Mac leaves in a folder.
        if name == NORMALIZED_ONTOLOGY or sha256(data) in recorded:
            files[name] = data
    return files, _ontology_record(record)


def build_bundle(
    catalog: CatalogManager,
    project_name: str,
    *,
    snowflake: Mapping[str, str | None] | None = None,
    threshold: str = DEFAULT_THRESHOLD,
    allow_sensitive: bool = False,
) -> BuiltBundle:
    """Build ``project_name``'s package from its saved mapping and pinned snapshot."""
    project = catalog.get_project(project_name)
    if project is None:
        raise BundleError(f"Project '{project_name}' not found")
    source = catalog.get_source(project.source_name)
    snapshot = catalog.get_project_snapshot(project)
    if source is None or snapshot is None:
        raise BundleError(f"Project '{project_name}' has no source or pinned snapshot in the catalog")
    try:
        saved = ConfigManager.load_config(project.mapping_config_path)
    except (OSError, ValueError, yaml.YAMLError) as exc:
        raise BundleError(f"The saved mapping of project '{project_name}' cannot be read: {exc}") from exc
    _check_mapping(snapshot.schema_data, saved)
    overlay = source.key_overlay if snapshot.key_overlay_fingerprint else None
    if overlay_fingerprint(overlay) != snapshot.key_overlay_fingerprint:
        raise BundleError(
            "The source's key overlay changed after the pinned snapshot was taken; take a "
            "new snapshot and rebase the project"
        )

    threshold = threshold.strip().lower()
    mapping, excluded = apply_sensitivity_gate(
        saved, build_entitlement_report(saved, snapshot.schema_data, threshold=threshold),
        allow_sensitive=allow_sensitive,
    )
    source_id = _source_identity(source, snapshot, snowflake or {})
    target_id = _target_identity(catalog, project)
    ontology_files, ontology = _ontology_files(catalog, project)
    data = _zip(_assemble(_Inputs(
        project=project.name, source=source_id, target=target_id,
        snapshot={
            "id": snapshot.id,
            "captured_at": snapshot.captured_at.isoformat(),
            "schema_name": snapshot.pg_schema,
            # The name only: the rest is a path on the machine that took the snapshot.
            "schema_file": Path(snapshot.schema_file_source).name if snapshot.schema_file_source else None,
            "schema_file_sha256": snapshot.schema_file_fingerprint,
            "key_overlay_sha256": snapshot.key_overlay_fingerprint,
        },
        schema=snapshot.schema_data, mapping=mapping, ontology=ontology,
        ontology_files=ontology_files, overlay=overlay, threshold=threshold,
        allow_sensitive=allow_sensitive,
    )))
    try:
        built = _read_bundle(data, "the new package")
    except BundleError as exc:
        raise BundleError(
            f"The package does not read back as it was written, so nobody could open it: {exc}. "
            "A name that holds a line-separator character does this"
        ) from exc
    preflight = built.preflight
    return BuiltBundle(
        data, built.content_root, preflight["columns_left_out"],
        preflight["sensitive_columns_in_keys"],
        sorted({f"{f.target_collection}.{f.target_property}" for f in excluded}),
    )


def _checksums(files: Mapping[str, bytes]) -> bytes:
    """``shasum -a 256 -c`` input for every file but itself."""
    return "".join(
        f"{sha256(files[name])}  {name}\n" for name in sorted(files) if name != CHECKSUMS
    ).encode("utf-8")


def _zip(files: Mapping[str, bytes]) -> bytes:
    buffer = io.BytesIO()
    # Stored, not compressed: compressed bytes differ between zlib versions.
    with zipfile.ZipFile(buffer, "w", zipfile.ZIP_STORED) as archive:
        for name in sorted(files):
            info = zipfile.ZipInfo(name, date_time=_ZIP_TIME)
            info.create_system = 3
            info.external_attr = (0o100755 if name.endswith(".sh") else 0o100644) << 16
            archive.writestr(info, files[name])
    return buffer.getvalue()


# ── Reading ──────────────────────────────────────────────────────────


@dataclass(frozen=True)
class Bundle:
    """A package whose every file matches its manifest."""

    files: dict[str, bytes]
    manifest: dict[str, Any]
    content_root: str

    @property
    def plan(self) -> dict[str, Any]:
        return json.loads(self.files[PLAN])

    @property
    def preflight(self) -> dict[str, Any]:
        return json.loads(self.files[PREFLIGHT])

    @property
    def schema(self) -> Schema:
        return Schema.model_validate_json(self.files[SCHEMA_FILE])

    @property
    def mapping(self) -> MappingConfig:
        return MappingConfig.model_validate(yaml.safe_load(self.files[MAPPING_FILE]))


def open_bundle(path: str | Path) -> Bundle:
    """Read a package, refusing any but one r2g wrote from the inputs in it."""
    try:
        if Path(path).stat().st_size > MAX_BUNDLE_BYTES:
            raise BundleError("The package is larger than r2g builds")
        data = Path(path).read_bytes()
    except OSError as exc:
        raise BundleError(f"Cannot read the package {path}: {exc}") from exc
    return _read_bundle(data, str(path))


def _read_bundle(data: bytes, path: str) -> Bundle:
    try:
        with zipfile.ZipFile(io.BytesIO(data)) as archive:
            infos = archive.infolist()
            if sum(i.file_size for i in infos) > MAX_BUNDLE_BYTES:
                raise BundleError("The package is larger than r2g builds")
            if len({i.filename for i in infos}) != len(infos):
                raise BundleError("The package holds two files of one name")
            files = {i.filename: archive.read(i) for i in infos}
    except (OSError, ValueError, NotImplementedError, RuntimeError, zipfile.BadZipFile, zlib.error) as exc:
        if isinstance(exc, BundleError):
            raise
        raise BundleError(f"Cannot read the package {path}: {exc}") from exc
    if any(PurePosixPath(n).is_absolute() or ".." in PurePosixPath(n).parts for n in files):
        raise BundleError("The package holds a file name that leaves its folder")
    try:
        manifest = json.loads(files[MANIFEST])
        listed = {name: entry["sha256"] for name, entry in manifest["files"].items()}
        header = (manifest["format"], manifest["format_version"])
    except (KeyError, TypeError, AttributeError, ValueError, RecursionError) as exc:
        raise BundleError(f"{path} is not an r2g package: it has no readable {MANIFEST}") from exc
    if header != (BUNDLE_FORMAT, FORMAT_VERSION):
        raise BundleError(f"{path} is not a package this version of r2g reads")
    expected = set(listed) | {MANIFEST, CHECKSUMS}
    if set(files) != expected:
        names = one_line(", ".join(sorted(set(files) ^ expected)))
        raise BundleError(f"The package's files are not the ones its manifest lists: {names}")
    changed = sorted(name for name, digest in listed.items() if sha256(files[name]) != digest)
    if files[CHECKSUMS] != _checksums(files):
        changed.append(CHECKSUMS)
    if changed:
        raise BundleError(f"Changed after the package was built: {one_line(', '.join(changed))}")
    bundle = Bundle(files, manifest, sha256(files[MANIFEST]))
    built = manifest.get("r2g_version")
    if built != __version__:
        said = built if isinstance(built, str) and _VERSION.fullmatch(built) else "another version"
        raise BundleError(
            f"The package was built with r2g {said}, and this is {__version__}. Only the "
            "version that built a package can check it: pip install 'r2g-arango[snowflake]==VERSION'"
        )
    try:
        written = _assemble(_inputs(bundle))
    except (BundleError, UnreachableEdgeError):
        raise
    except (KeyError, TypeError, AttributeError, ValueError, IndexError, RecursionError,
            ExpressionError, yaml.YAMLError) as exc:
        # The kind only: the text may quote the file.
        raise BundleError(f"The package's files cannot be read ({type(exc).__name__})") from exc
    wrong = sorted(n for n in set(files) | set(written) if files.get(n) != written.get(n))
    # The manifest and checksums follow the others; name them only when they alone differ.
    wrong = [n for n in wrong if n not in (MANIFEST, CHECKSUMS)] or wrong
    if wrong:
        raise BundleError(
            "These files are not what the package's mapping and snapshot give: "
            + one_line(", ".join(wrong))
        )
    if _zip(files) != data:
        # Another tool could unpack other files than the ones checked here.
        raise BundleError("The ZIP is not as r2g writes it; it may hold something else besides the package")
    return bundle


def _inputs(bundle: Bundle) -> _Inputs:
    files, manifest, preflight = bundle.files, bundle.manifest, bundle.preflight
    return _Inputs(
        project=manifest["project"], source=manifest["source"], target=manifest["target"],
        snapshot=manifest["snapshot"], schema=bundle.schema, mapping=bundle.mapping,
        ontology=manifest["ontology"],
        ontology_files={n: d for n, d in files.items() if n.startswith("ontology/")},
        overlay=json.loads(files[OVERLAY_FILE]) if OVERLAY_FILE in files else None,
        threshold=preflight["sensitive_threshold"], allow_sensitive=preflight["sensitive_allowed"],
    )


# ── Approval ─────────────────────────────────────────────────────────


def approve(bundle: Bundle, approver: str, note: str = "") -> bytes:
    """An approval record of exactly this package."""
    if not approver.strip():
        raise BundleError("An approval needs the approver's name")
    return _json({
        "format": APPROVAL_FORMAT,
        "format_version": FORMAT_VERSION,
        "content_root": bundle.content_root,
        "project": bundle.manifest["project"],
        "approver": approver.strip(),
        "note": note,
        "approved_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
    })


def check_approval(bundle: Bundle, path: str | Path) -> dict[str, Any]:
    """The approval at ``path``, refused unless it is of exactly this package."""
    try:
        record = json.loads(Path(path).read_bytes())
    except (OSError, ValueError) as exc:
        raise BundleError(f"Cannot read the approval {path}: {exc}") from exc
    if not isinstance(record, dict) or (record.get("format"), record.get("format_version")) != (
        APPROVAL_FORMAT, FORMAT_VERSION
    ):
        raise BundleError(f"{path} is not an r2g package approval")
    if not str(record.get("approver") or "").strip():
        raise BundleError(f"The approval {path} names no approver")
    if record.get("content_root") != bundle.content_root:
        raise BundleError(
            f"The approval is of another package (content root {record.get('content_root')}); "
            f"this one is {bundle.content_root}"
        )
    return record
