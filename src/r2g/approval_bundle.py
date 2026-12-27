"""The offline approval package (PRD P6.14): one ZIP holding everything a load will do.

A project's saved mapping, pinned snapshot, ontology and key overlay go into a ZIP with
the exact SQL to run and the exact import commands, and no rows or credentials. Someone
who can reach both systems reads it, records an approval of its *content root*, and runs
it (:mod:`r2g.bundle_runtime`).

The content root is the SHA-256 of ``manifest.json``, which lists the SHA-256 of every
other file. Any changed input is a different root, so an approval of the old one does not
cover it. The same inputs give the same ZIP, byte for byte.

Opening a package builds its plan, queries, import commands and README again from its
mapping and snapshot, and refuses it if any differs: what a person reviews is what runs.

The checksums and the approval record catch mix-ups and changes. They are not a
signature: someone who can rewrite the ZIP and the approval can make them agree.
"""

from __future__ import annotations

import hashlib
import io
import json
import re
import zipfile
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path, PurePosixPath
from typing import Any
from urllib.parse import unquote, urlsplit

import yaml

from r2g import __version__
from r2g.catalog import CatalogManager, Project, SchemaSnapshot, SourceConfig
from r2g.config import ConfigManager, refuse_unreachable_edges, validate_config
from r2g.connectors.base import quote_double
from r2g.expressions import extract_bind_references
from r2g.generators.arangoimport import IMPORT_GUARD, ArangoImportGenerator, _guarded
from r2g.governance import (
    DEFAULT_THRESHOLD,
    EntitlementReport,
    apply_sensitivity_gate,
    build_entitlement_report,
)
from r2g.keys import row_key_columns
from r2g.ontology_import import OntologyImportError, compile_ontology_mapping, load_normalized_ontology
from r2g.security import redact_connection_string, refuse_system_database, without_userinfo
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

#: Every file of a package but its ontology's.
_PACKAGE_FILES = frozenset({
    MANIFEST, CHECKSUMS, PLAN, SCHEMA_FILE, OVERLAY_FILE, MAPPING_FILE, PREFLIGHT, EXTRACT_SQL,
    IMPORT_SCRIPT, README,
})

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


def _target_identity(catalog: CatalogManager, project: Project) -> dict[str, str]:
    target = catalog.get_target(project.target_name) if project.target_name else None
    if target is None:
        raise BundleError(f"Project '{project.name}' has no registered ArangoDB target")
    try:
        refuse_system_database(target.database)
    except ValueError as err:
        raise BundleError(str(err)) from err
    endpoint = without_userinfo(target.endpoint)[0]
    if redact_connection_string(endpoint) != endpoint:
        raise BundleError(
            f"The endpoint of target '{target.name}' is not a plain URL such as https://host:8529"
        )
    return {"endpoint": endpoint, "database": target.database, "username": target.username}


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
- To: `{endpoint}`, database `{target_database}`, as user `{username}`

## Review it

- `extract.sql`: every query that will run.
- `mapping.yaml`: how tables become collections and links.
- `preflight.json`: what was checked, and which sensitive columns were left out.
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
            endpoint=target["endpoint"], target_database=target["database"],
            username=target["username"], version=__version__, source_env=SOURCE_ENV,
        ).encode("utf-8"),
    }


def _sensitive_keys(report: EntitlementReport) -> list[str]:
    return sorted({f"{k.source_table}.{k.column}" for k in report.key_exposures})


# ── Building ─────────────────────────────────────────────────────────


@dataclass(frozen=True)
class BuiltBundle:
    data: bytes
    content_root: str
    excluded: list[str]
    sensitive_keys: list[str]


def _ontology_files(catalog: CatalogManager, project: Project) -> tuple[dict[str, bytes], dict | None]:
    if not project.ontology_id:
        return {}, None
    record = catalog.get_ontology(project.ontology_id)
    if record is None:
        raise BundleError(f"Ontology '{project.ontology_id}' of project '{project.name}' is not in the catalog")
    if project.ontology_fingerprint and project.ontology_fingerprint != record.canonical_graph_digest:
        raise BundleError(f"Ontology '{record.name}' changed after project '{project.name}' was created")
    root = catalog.dir / "ontologies" / record.id
    files: dict[str, bytes] = {}
    for path in sorted(p for p in root.rglob("*") if p.is_file()):
        files[f"ontology/{path.relative_to(root).as_posix()}"] = path.read_bytes()
    present = {sha256(data) for data in files.values()}
    for artifact in record.artifacts:
        if artifact.sha256.removeprefix("sha256:") not in present:
            raise BundleError(f"Ontology file '{artifact.filename}' is missing or was changed")
    described = record.model_dump(mode="json", exclude={"imported_at", "updated_at"})
    return files, described


def _checked_ontology(
    catalog: CatalogManager, project: Project, snapshot: SchemaSnapshot, saved: MappingConfig
) -> dict[str, Any] | None:
    """The reconciliation report, refusing an ontology that does not fit the snapshot."""
    if not project.ontology_id:
        return None
    try:
        compiled, report = compile_ontology_mapping(
            load_normalized_ontology(catalog, project.ontology_id), snapshot.schema_data,
            source_schema=snapshot.pg_schema, ontology_id=project.ontology_id, snapshot_id=snapshot.id,
        )
    except OntologyImportError as exc:
        raise BundleError(str(exc)) from exc
    if not report.executable:
        first = next(i for i in report.issues if i.severity == "error")
        raise BundleError(f"The ontology does not fit the pinned snapshot: {first.message}")
    return {
        **report.model_dump(mode="json"),
        "mapping_edited_after_import": ConfigManager.dump_config(compiled) != ConfigManager.dump_config(saved),
    }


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
    schema = snapshot.schema_data
    try:
        saved = ConfigManager.load_config(project.mapping_config_path)
    except (OSError, ValueError, yaml.YAMLError) as exc:
        raise BundleError(f"The saved mapping of project '{project_name}' cannot be read: {exc}") from exc
    issues = validate_config(schema, saved)
    if issues:
        raise BundleError(f"The mapping does not fit the pinned snapshot: {'; '.join(issues[:5])}")
    refuse_unreachable_edges(schema, saved)

    report = build_entitlement_report(saved, schema, threshold=threshold, project=project_name)
    mapping, excluded = apply_sensitivity_gate(saved, report, allow_sensitive=allow_sensitive)
    left_out = sorted({f"{f.source_table}.{c}" for f in excluded for c in f.source_columns})
    in_keys = _sensitive_keys(report)

    source_id = _source_identity(source, snapshot, snowflake or {})
    target_id = _target_identity(catalog, project)
    _refuse_unsupported(mapping, schema, source_id)
    plan = build_plan(mapping, schema, source_id, target_id, project.name)

    files, ontology = _ontology_files(catalog, project)
    if snapshot.key_overlay_fingerprint:
        if overlay_fingerprint(source.key_overlay) != snapshot.key_overlay_fingerprint:
            raise BundleError(
                "The source's key overlay changed after the pinned snapshot was taken; take a "
                "new snapshot and rebase the project"
            )
        files[OVERLAY_FILE] = _json(source.key_overlay)
    files[SCHEMA_FILE] = _json(schema.model_dump(mode="json"))
    files[MAPPING_FILE] = ConfigManager.dump_config(mapping).encode("utf-8")
    files.update(_derived_files(plan, mapping, project.name))
    files[PREFLIGHT] = _json({
        "reconciliation": _checked_ontology(catalog, project, snapshot, saved),
        "sensitive_threshold": threshold,
        "sensitive_allowed": allow_sensitive,
        "columns_left_out": left_out,
        "sensitive_columns_in_keys": in_keys,
    })

    manifest = _json({
        "format": BUNDLE_FORMAT,
        "format_version": FORMAT_VERSION,
        "r2g_version": __version__,
        "project": project.name,
        "source": source_id,
        "target": target_id,
        "ontology": ontology,
        "snapshot": {
            "id": snapshot.id,
            "captured_at": snapshot.captured_at.isoformat(),
            # The name only: the rest is a path on the machine that took the snapshot.
            "schema_file": Path(snapshot.schema_file_source).name if snapshot.schema_file_source else None,
            "schema_file_sha256": snapshot.schema_file_fingerprint,
            "key_overlay_sha256": snapshot.key_overlay_fingerprint,
        },
        "files": {name: {"sha256": sha256(data), "size": len(data)} for name, data in files.items()},
    })
    files[MANIFEST] = manifest
    files[CHECKSUMS] = _checksums(files)
    return BuiltBundle(_zip(files), sha256(manifest), left_out, in_keys)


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
    """Read a package, refusing one with a changed, missing or extra file."""
    try:
        with zipfile.ZipFile(path) as archive:
            infos = archive.infolist()
            if sum(i.file_size for i in infos) > MAX_BUNDLE_BYTES:
                raise BundleError("The package is larger than r2g builds")
            if len({i.filename for i in infos}) != len(infos):
                raise BundleError("The package holds two files of one name")
            files = {i.filename: archive.read(i) for i in infos}
    except (OSError, zipfile.BadZipFile) as exc:
        raise BundleError(f"Cannot read the package {path}: {exc}") from exc
    if any(PurePosixPath(n).is_absolute() or ".." in PurePosixPath(n).parts for n in files):
        raise BundleError("The package holds a file name that leaves its folder")
    try:
        manifest = json.loads(files[MANIFEST])
        listed = {name: entry["sha256"] for name, entry in manifest["files"].items()}
        header = (manifest["format"], manifest["format_version"])
    except (KeyError, TypeError, AttributeError, ValueError) as exc:
        raise BundleError(f"{path} is not an r2g package: it has no readable {MANIFEST}") from exc
    if header != (BUNDLE_FORMAT, FORMAT_VERSION):
        raise BundleError(f"{path} is not a package this version of r2g reads")
    expected = set(listed) | {MANIFEST, CHECKSUMS}
    if set(files) != expected:
        names = ", ".join(sorted(set(files) ^ expected))
        raise BundleError(f"The package's files are not the ones its manifest lists: {names}")
    changed = sorted(name for name, digest in listed.items() if sha256(files[name]) != digest)
    if files[CHECKSUMS] != _checksums(files):
        changed.append(CHECKSUMS)
    if changed:
        raise BundleError(f"Changed after the package was built: {', '.join(changed)}")
    bundle = Bundle(files, manifest, sha256(files[MANIFEST]))
    built = manifest.get("r2g_version")
    if built != __version__:
        raise BundleError(
            f"The package was built with r2g {built}, and this is {__version__}. Only that "
            f"version can check it: pip install 'r2g-arango[snowflake]=={built}'"
        )
    try:
        _check_consistent(bundle)
    except BundleError:
        raise
    except (KeyError, TypeError, AttributeError, ValueError, IndexError, yaml.YAMLError) as exc:
        # The kind only: the text may quote the file.
        raise BundleError(f"The package's files cannot be read ({type(exc).__name__})") from exc
    return bundle


def _check_consistent(bundle: Bundle) -> None:
    """Refuse a package whose files do not all follow from its mapping and snapshot.

    The checksums say only that the files are the ones the manifest lists. A package whose
    ``extract.sql`` shows one query while ``plan.json`` runs another has good checksums too.
    """
    files, manifest = bundle.files, bundle.manifest
    other = sorted(
        name for name in files
        if name not in _PACKAGE_FILES and not (manifest["ontology"] and name.startswith("ontology/"))
    )
    if other:
        raise BundleError(f"r2g does not write these files: {', '.join(other)}")
    mapping, preflight = bundle.mapping, bundle.preflight
    # A name given twice in a file is read as its last value, whichever one a person sees.
    wrong = [name for name in (MANIFEST, SCHEMA_FILE, OVERLAY_FILE, PREFLIGHT)
             if name in files and _json(json.loads(files[name])) != files[name]]
    if ConfigManager.dump_config(mapping).encode("utf-8") != files[MAPPING_FILE]:
        wrong.append(MAPPING_FILE)
    try:
        refuse_system_database(manifest["target"]["database"])
    except ValueError as err:
        raise BundleError(str(err)) from err
    plan = build_plan(mapping, bundle.schema, manifest["source"], manifest["target"], manifest["project"])
    wrong += [name for name, data in _derived_files(plan, mapping, manifest["project"]).items()
              if files[name] != data]
    if not _preflight_holds(preflight, mapping, bundle.schema):
        wrong.append(PREFLIGHT)
    if wrong:
        raise BundleError(
            "These files are not what the package's mapping and snapshot give: "
            + ", ".join(sorted(set(wrong)))
        )


def _preflight_holds(preflight: dict[str, Any], mapping: MappingConfig, schema: Schema) -> bool:
    """Whether the report is true of the packaged mapping: every sensitive column still
    loaded is one it names, and every column it says was left out is."""
    allowed, left_out = preflight["sensitive_allowed"], preflight["columns_left_out"]
    report = build_entitlement_report(mapping, schema, threshold=preflight["sensitive_threshold"])
    _, still_loaded = apply_sensitivity_gate(mapping, report, allow_sensitive=allowed)
    excluded = {f"{cm.source_table}.{col}" for cm in mapping.collections.values()
                for col in cm.exclude_fields}
    return (
        isinstance(allowed, bool)
        and not still_loaded
        and preflight["sensitive_columns_in_keys"] == _sensitive_keys(report)
        and set(left_out) <= (set() if allowed else excluded)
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
