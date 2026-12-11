"""A project's published exports (#54): what ``export-csi --project`` and
``export-r2rml --project`` read, and the checks made before either writes anything.
"""

from __future__ import annotations

import errno
import hashlib
import json
import os
import stat
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import jsonschema
import yaml
from pydantic import ValidationError

from r2g import __version__, control_plane
from r2g.catalog import Catalog, CatalogManager, Project, validate_project_name
from r2g.config import AmbiguousEdgeEndError, ConfigManager, edge_end_mapping
from r2g.csi import is_entity_collection, validate_csi
from r2g.curated_labels import load_curated_labels
from r2g.expressions import extract_bind_references
from r2g.governed import _write_atomically
from r2g.log import get_logger
from r2g.r2rml import R2RMLError, summarize_r2rml
from r2g.security import ENC_PREFIX, SECRET_ENV, SECRET_FILENAME
from r2g.types import CollectionMapping, EdgeDefinition, FieldExpression, MappingConfig, Schema

#: export kind -> (its file, its receipt), fixed names in the project's directory.
ARTIFACTS = {
    "csi": ("mapping.csi.json", "mapping.csi.export.json"),
    "r2rml": ("mapping.r2rml.ttl", "mapping.r2rml.export.json"),
}
RECEIPT_FORMAT = 1
#: Readable by the writer and the project directory's group, never by everyone.
PUBLISHED_MODE = 0o640
#: The largest export the Studio reads, unless ``R2G_EXPORT_MAX_BYTES`` says otherwise.
DEFAULT_MAX_EXPORT_BYTES = 10 * 1024 * 1024
_RECEIPT_TEXT_FIELDS = ("project", "artifact_sha256", "mapping_sha256", "schema_sha256",
                        "snapshot_id", "generated_at", "r2g_version")
_RECEIPT_FIELDS = frozenset({*_RECEIPT_TEXT_FIELDS, "format_version", "tenant", "kind", "options"})
#: CSI's provenance stamps that a catalog snapshot does not keep.
_BITEMPORAL_FIELDS = ("transactionTime", "validTime", "validTimeSource", "predecessorFingerprint")

logger = get_logger(__name__)


class ProjectExportError(ValueError):
    """Why a project's mapping cannot be exported; nothing has been written."""


@dataclass(frozen=True)
class ProjectExport:
    """One command's inputs: the schema here is the object its emitter must be given."""

    name: str
    directory: Path
    other_directories: tuple[Path, ...]
    config: MappingConfig
    mapping_sha256: str
    schema: Schema
    schema_sha256: str
    snapshot_id: str
    source_type: str
    tenant: str | None


def resolve_project_export(name: str) -> ProjectExport:
    """Resolve a project's mapping and the latest snapshot of its source, which is the schema
    the Studio edits against, or refuse."""
    try:
        validate_project_name(name)
    except ValueError as exc:
        raise ProjectExportError(f"Project name {name!r} is not usable: {exc}") from exc
    catalog_dir = _catalog_dir()
    _require_usable_catalog(catalog_dir)
    catalog = CatalogManager(catalog_dir)
    project = catalog.get_project(name)
    if project is None:
        raise ProjectExportError(f"Project '{name}' not found in catalog {catalog_dir}")
    if project.name != name:
        # The export directory is built from the name, so it must be the one the catalog holds.
        raise ProjectExportError(
            f"Project '{name}' is stored in the catalog as {project.name!r}; refusing to export")
    if not Path(project.mapping_config_path).is_absolute():
        raise ProjectExportError(
            f"Project '{name}' has a relative mapping path ({project.mapping_config_path}), "
            "which would depend on the working directory")
    source = catalog.get_source(project.source_name)
    if source is None:
        raise ProjectExportError(f"Source '{project.source_name}' not found")
    snapshot = catalog.get_latest_snapshot(project.source_name)
    if snapshot is None:
        raise ProjectExportError(
            f"No schema snapshot for source '{project.source_name}'; run `r2g source snapshot`")
    config, mapping_sha256 = _read_mapping(Path(project.mapping_config_path))
    if not config.collections:
        raise ProjectExportError(f"Project '{name}' has an empty mapping")
    problems = check_mapping_coverage(config, snapshot.schema_data, project.source_name)
    if problems:
        raise ProjectExportError(
            f"The mapping names what snapshot {snapshot.id} does not have: " + "; ".join(problems))
    projects_root = catalog_dir.expanduser() / "projects"
    return ProjectExport(
        name=project.name,
        directory=projects_root / project.name,
        other_directories=tuple(projects_root / p.name for p in catalog.list_projects()
                                if p.name != project.name),
        config=config,
        mapping_sha256=mapping_sha256,
        schema=snapshot.schema_data,
        schema_sha256=_schema_sha256(snapshot.schema_data),
        snapshot_id=snapshot.id,
        source_type=source.source_type,
        tenant=os.environ["R2G_TENANT"].strip() if control_plane.mode() else None,
    )


def check_mapping_coverage(config: MappingConfig, schema: Schema, source_name: str) -> list[str]:
    """Every table and column the mapping names that ``schema`` lacks. The two emitters treat
    these differently, so each is refused here, before either writes. A shared key's binding
    on another source is that source's to check."""
    problems: dict[str, None] = {}

    def need(table: str | None, columns: list[str], where: str) -> None:
        found = schema.tables.get(table or "")
        if found is None:
            problems[f"{where}: table {table!r}"] = None
            return
        present = {c.name for c in found.columns}
        for column in columns:
            if column not in present:
                problems[f"{where}: column {table}.{column}"] = None

    for key, cm in config.collections.items():
        computed = [c for fx in cm.field_expressions for c in _expression_columns(fx)]
        need(cm.source_table, [*cm.field_mappings, *(cm.include_fields or []), *computed],
             f"collection {key}")
    for edge in config.edges:
        need(edge.from_collection, edge.from_fields, f"edge {edge.edge_collection}")
        need(edge.to_collection, edge.to_fields, f"edge {edge.edge_collection}")
    for shared in config.shared_keys:
        if shared.hub_kind == "entity" and shared.hub_source == source_name:
            need(shared.hub_table, [shared.hub_column or ""], f"shared key {shared.key}")
        for binding in shared.bindings:
            if binding.source == source_name:
                need(binding.table, [binding.column], f"shared key {shared.key}")
    return list(problems)


def _expression_columns(fx: FieldExpression) -> list[str]:
    """The source columns an expression can be shown to read: its declared ``sources``, the
    target of a pass-through that declares none (what the transformer reads), and AQL's
    ``@column`` references. KSQL and Python text is opaque, so a column named only there is
    not checked."""
    if not fx.expression.strip():
        return fx.sources or [fx.target]
    return [*fx.sources, *(extract_bind_references(fx.expression) if fx.engine == "aql" else [])]


def prepare_export_directory(export: ProjectExport) -> None:
    """Make sure the published files can go in the project's own directory. Under a control
    plane the Studio creates it, so that a directory made here cannot lock the Studio out."""
    if os.geteuid() == 0:
        raise ProjectExportError(
            "Refusing to publish as root: the Studio could not manage the files")
    try:
        info = os.lstat(export.directory)
    except FileNotFoundError:
        if control_plane.mode():
            raise ProjectExportError(
                f"Project '{export.name}' has no directory yet; open it in the Studio first"
            ) from None
        export.directory.mkdir(parents=True, exist_ok=True)
        info = os.lstat(export.directory)
    if not os.path.isdir(export.directory) or os.path.islink(export.directory):
        raise ProjectExportError(f"Project '{export.name}' directory is not a real directory")
    for other in export.other_directories:
        if other.exists() and os.path.samestat(info, os.stat(other)):
            raise ProjectExportError(
                f"Projects '{export.name}' and '{other.name}' share one directory")


def publish_export(export: ProjectExport, kind: str, text: str, generated_at: str,
                   options: dict[str, Any]) -> tuple[Path, list[str]]:
    """Replace one export, then its receipt. A failure between the two leaves a receipt that
    does not match the file, which reads as unverified. Returns the file and any warnings."""
    prepare_export_directory(export)
    name, receipt_name = ARTIFACTS[kind]
    path = export.directory / name
    warnings = _write_atomically(path, text, mode=PUBLISHED_MODE, durable=True)
    receipt = {
        "format_version": RECEIPT_FORMAT,
        "project": export.name,
        "tenant": export.tenant,
        "kind": kind,
        "artifact_sha256": hashlib.sha256(text.encode("utf-8")).hexdigest(),
        "mapping_sha256": export.mapping_sha256,
        "schema_sha256": export.schema_sha256,
        "snapshot_id": export.snapshot_id,
        "generated_at": generated_at,
        "r2g_version": __version__,
        "options": options,
    }
    warnings += _write_atomically(export.directory / receipt_name,
                                  json.dumps(receipt, indent=2) + "\n",
                                  mode=PUBLISHED_MODE, durable=True)
    return path, list(dict.fromkeys(warnings))


def read_curated_labels(path: str) -> tuple[dict[str, Any], str]:
    """The curated labels and the hash of the bytes that hold exactly those labels."""
    labels = load_curated_labels(path)
    try:
        raw = Path(path).read_bytes()
        unchanged = json.loads(raw) == labels
    except (OSError, ValueError) as exc:
        raise ProjectExportError(f"Cannot read the curated labels at {path}: {exc}") from exc
    if not unchanged:
        raise ProjectExportError(f"The curated labels at {path} changed while read; try again")
    return labels, hashlib.sha256(raw).hexdigest()


def read_project_exports(catalog: CatalogManager, project: Project) -> dict[str, Any]:
    """What is saved for this project and how far it can be trusted. Reads only: it never
    generates an export, and returns no filesystem path or operating-system error text."""
    directory = catalog.dir.expanduser() / "projects" / project.name
    limit = _max_export_bytes()
    tenant = os.environ.get("R2G_TENANT", "").strip() if control_plane.mode() else None
    current = _current_inputs(catalog, project)
    csi, r2rml = (_read_artifact(kind, directory, project.name, tenant, current, limit)
                  for kind in ("csi", "r2rml"))
    trusted = all(e["status"] in ("current", "stale") for e in (csi, r2rml))
    same_inputs = same_labels = None
    if trusted:
        same_inputs = all(csi["receipt"][f] == r2rml["receipt"][f]
                          for f in ("mapping_sha256", "schema_sha256"))
        same_labels = (csi["receipt"]["options"].get("curated_labels_sha256")
                       == r2rml["receipt"]["options"].get("curated_labels_sha256"))
    comparison = _compare(csi, r2rml, same_inputs, same_labels)
    return {
        "project": project.name,
        "state": _overall_state(csi["status"], r2rml["status"], same_inputs, same_labels),
        "same_inputs": same_inputs,
        "same_curated_labels": same_labels,
        "current": current,
        "csi": csi,
        "r2rml": r2rml,
        "comparison": comparison,
        "term_parity": _term_parity(catalog, project, csi, r2rml, same_labels),
    }


def _overall_state(csi: str, r2rml: str, same_inputs: bool | None, same_labels: bool | None) -> str:
    if "unreadable" in (csi, r2rml):
        return "attention"
    if csi == r2rml == "missing":
        return "none"
    if "missing" in (csi, r2rml):
        return "partial"
    return "complete" if csi == r2rml == "current" and same_inputs and same_labels else "attention"


def _current_inputs(catalog: CatalogManager, project: Project) -> dict[str, str | None]:
    """The hashes an export must match. One that cannot be read is ``None``, so nothing
    is reported as current against it."""
    mapping_sha256 = None
    path = Path(project.mapping_config_path)
    if path.is_absolute():
        try:
            mapping_sha256 = hashlib.sha256(path.read_bytes()).hexdigest()
        except (OSError, ValueError):  # ValueError: a path holding a NUL byte
            logger.warning("export_mapping_unreadable", project=project.name)
    snapshot = catalog.get_latest_snapshot(project.source_name)
    return {
        "mapping_sha256": mapping_sha256,
        "schema_sha256": _schema_sha256(snapshot.schema_data) if snapshot else None,
        "snapshot_id": snapshot.id if snapshot else None,
    }


def _read_artifact(kind: str, directory: Path, project: str, tenant: str | None,
                   current: dict[str, str | None], limit: int) -> dict[str, Any]:
    name, receipt_name = ARTIFACTS[kind]
    entry: dict[str, Any] = {"status": "missing", "reasons": [], "receipt": None,
                             "content": None, "structure": None}
    try:
        validate_project_name(project)
    except ValueError:  # never build a path from a name that could leave the projects root
        return {**entry, "status": "malformed"}
    state, raw = _read_file(directory, name, limit)
    if raw is None:
        entry["status"] = state
        return entry
    try:
        entry["content"] = raw.decode("utf-8")
        entry["structure"] = (_csi_structure(entry["content"]) if kind == "csi"
                              else summarize_r2rml(entry["content"]))
    except UnicodeDecodeError:
        return {**entry, "status": "malformed", "reasons": ["not_utf8"]}
    except R2RMLError as exc:
        return {**entry, "status": "malformed", "reasons": [f"invalid_r2rml: {exc}"]}
    except (ValueError, RecursionError, jsonschema.ValidationError):
        return {**entry, "status": "malformed", "reasons": ["invalid_csi"]}
    if kind == "csi":
        document = json.loads(entry["content"])["provenance"]
        missing = [f for f in _BITEMPORAL_FIELDS if document.get(f) is None]
        entry["bitemporal"] = {"status": "unavailable" if missing else "available",
                               "fields": missing}

    receipt_state, receipt_raw = _read_file(directory, receipt_name, limit)
    receipt, problem = _verified_receipt(receipt_state, receipt_raw, kind, project, tenant, raw)
    if receipt is None:
        return {**entry, "status": "unverified", "reasons": [problem]}
    entry["receipt"] = receipt
    entry["reasons"] = [
        f"{what}_changed" for what, key in (("mapping", "mapping_sha256"), ("schema", "schema_sha256"))
        if receipt[key] != current[key]]
    entry["status"] = "stale" if entry["reasons"] else "current"
    return entry


def _read_file(directory: Path, name: str, limit: int) -> tuple[str, bytes | None]:
    """``("ok", bytes)``, or why not. Nothing is resolved first, so a symlink is never read."""
    path = directory / name
    try:
        if not stat.S_ISDIR(os.lstat(directory).st_mode):
            return "malformed", None
        info = os.lstat(path)
        if not stat.S_ISREG(info.st_mode):
            return "malformed", None
        if info.st_size > limit:
            return "too_large", None
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
        with os.fdopen(fd, "rb") as f:
            if not stat.S_ISREG(os.fstat(f.fileno()).st_mode):
                return "malformed", None
            raw = f.read(limit + 1)
    except FileNotFoundError:
        return "missing", None
    except PermissionError:
        return "unreadable", None
    except OSError as exc:
        if exc.errno in (errno.ELOOP, errno.ENOTDIR, errno.ENAMETOOLONG):
            return "malformed", None
        raise
    except ValueError:  # a NUL byte or lone surrogate: refused before any system call
        return "malformed", None
    return ("too_large", None) if len(raw) > limit else ("ok", raw)


def _verified_receipt(state: str, raw: bytes | None, kind: str, project: str, tenant: str | None,
                      artifact: bytes) -> tuple[dict[str, Any] | None, str]:
    """The receipt if it vouches for exactly these bytes, else why it does not."""
    if raw is None:
        return None, {"missing": "receipt_missing",
                      "unreadable": "receipt_unreadable"}.get(state, "receipt_invalid")
    try:
        receipt = _load_sendable_json(raw)
    except (ValueError, RecursionError):
        return None, "receipt_invalid"
    if not _receipt_is_well_formed(receipt, kind):
        return None, "receipt_invalid"
    if receipt["project"] != project:
        return None, "project_mismatch"
    if receipt["tenant"] != tenant:
        return None, "tenant_mismatch"
    if receipt["artifact_sha256"] != hashlib.sha256(artifact).hexdigest():
        return None, "artifact_changed"
    return receipt, ""


def _load_sendable_json(raw: str | bytes) -> Any:
    """Parsed JSON the API can send back. Python's parser accepts ``NaN``, ``1e999`` and lone
    surrogates, which the response encoder refuses; here they raise ``ValueError``."""
    value = json.loads(raw)
    json.dumps(value, ensure_ascii=False, allow_nan=False).encode("utf-8")
    return value


def _receipt_is_well_formed(receipt: Any, kind: str) -> bool:
    """Every field has the type :func:`publish_export` writes, so the rest can rely on it."""
    if not isinstance(receipt, dict) or set(receipt) != _RECEIPT_FIELDS:
        return False
    options = receipt["options"]
    return (type(receipt["format_version"]) is int
            and receipt["format_version"] == RECEIPT_FORMAT
            and receipt["kind"] == kind
            and all(isinstance(receipt[f], str) for f in _RECEIPT_TEXT_FIELDS)
            and isinstance(receipt["tenant"], (str, type(None)))
            and isinstance(options, dict)
            and isinstance(options.get("curated_labels_sha256"), (str, type(None)))
            and isinstance(options.get("publisher_uri"), (str, type(None)))
            and isinstance(options.get("allow_collapsed_names", False), bool)
            and (kind != "r2rml" or isinstance(options.get("concept_base"), str)))


def _csi_structure(text: str) -> dict[str, Any]:
    document = _load_sendable_json(text)
    validate_csi(document)
    model, physical = document["conceptualModel"], document["arangoPhysicalMapping"]
    entities = []
    for entity in model["entities"]:
        spec = physical["entities"].get(entity["name"], {})
        fields = spec.get("properties", {})
        # The CSI schema requires an entity's name but not a property's.
        if not all(isinstance(p.get("name"), str) and p["name"] for p in entity.get("properties", [])):
            raise ValueError("a CSI property has no name")
        entities.append({
            "name": entity["name"],
            "collection": spec.get("collectionName"),
            "properties": [
                {"name": p["name"],
                 "field": fields.get(p["name"], {}).get("field", fields.get(p["name"], {}).get("path"))}
                for p in entity.get("properties", [])],
        })
    relationships = [
        {"type": r["type"], "from": r["fromEntity"], "to": r["toEntity"],
         "edge_collection": physical["relationships"].get(r["type"], {}).get("edgeCollectionName")}
        for r in model["relationships"]]
    return {"entities": entities, "relationships": relationships,
            "join_keys": model.get("joinKeys", [])}


def _compare(csi: dict[str, Any], r2rml: dict[str, Any], same_inputs: bool | None,
             same_labels: bool | None) -> dict[str, Any]:
    """Which classes and property names only one export has. Without one mapping, schema and
    set of curated labels behind both, a difference would say nothing, so none is claimed.
    Properties are listed, never paired: the two exports alone share no identity for a
    column. :func:`_term_parity` lines columns up through the saved mapping instead."""
    reason = ("an export is not verified" if same_inputs is None
              else "the exports came from different inputs" if not same_inputs
              else "the exports used different curated labels" if not same_labels else None)
    if reason is not None:
        return {"status": "not_comparable", "reason": reason, "classes": None, "properties": None}
    base = r2rml["receipt"]["options"].get("concept_base", "")

    def local(iri: str) -> str:
        return iri[len(base):] if base and iri.startswith(base) else iri

    csi_classes = {e["name"]: {p["name"] for p in e["properties"]}
                   for e in csi["structure"]["entities"]}
    r2rml_classes = {local(t["class"]): {local(c["predicate"]) for c in t["columns"]}
                     for t in r2rml["structure"]["tables"]}
    paired = sorted(csi_classes.keys() & r2rml_classes.keys())
    properties = []
    for name in paired:
        csi_only, r2rml_only = (sorted(csi_classes[name] - r2rml_classes[name]),
                                sorted(r2rml_classes[name] - csi_classes[name]))
        if csi_only or r2rml_only:
            properties.append({"class": name, "csi_only": csi_only, "r2rml_only": r2rml_only})
    return {
        "status": "comparable",
        "reason": None,
        "classes": {"paired": paired, "csi_only": sorted(csi_classes.keys() - r2rml_classes.keys()),
                    "r2rml_only": sorted(r2rml_classes.keys() - csi_classes.keys())},
        "properties": properties,
    }


def _term_parity(catalog: CatalogManager, project: Project, csi: dict[str, Any],
                 r2rml: dict[str, Any], same_labels: bool | None) -> dict[str, Any]:
    """The ontology terms saved in the Studio beside what each export carries (#54, term
    comparison).

    Rows are paired by physical identity only: a collection by its source table (R2RML
    logical table) and target collection (CSI entity), a column by its name (R2RML
    ``rr:column``) and stored field (CSI property field), a relationship by its join
    columns (R2RML join conditions) and edge collection (CSI relationship). A pairing that
    finds no candidate, or more than one, is reported, never guessed. A table mapped as an
    edge collection is exported as a relationship, not a class, so its terms get rows that
    no export element pairs with. Only R2RML carries IRIs, so only R2RML is compared, and
    only when its own export is current and its mapping and schema are those saved now; a
    CSI export, missing or not, never decides that. CSI names are shown beside the Studio
    IRI, never compared with it, and only when the CSI export is current and was made from
    the same inputs and curated labels. Every ``reason`` is a code; the viewer words it."""
    out: dict[str, Any] = {"status": "unavailable", "reason": None, "concept_base": None,
                           "csi_names": {"status": "not_shown", "reason": None}, "rows": []}
    path = Path(project.mapping_config_path)
    if not path.is_absolute():
        return {**out, "reason": "mapping_unreadable"}
    try:
        config, mapping_sha256 = _read_mapping(path)
    except ProjectExportError:
        logger.warning("export_terms_mapping_unreadable", project=project.name)
        return {**out, "reason": "mapping_unreadable"}
    reason = _export_problem(r2rml)
    schema = None
    if reason is None:
        if mapping_sha256 != r2rml["receipt"]["mapping_sha256"]:
            reason = "mapping_changed"  # saved after the receipts were checked
        else:
            snapshot = catalog.get_latest_snapshot(project.source_name)
            schema = snapshot.schema_data if snapshot else None
            if schema is None or _schema_sha256(schema) != r2rml["receipt"]["schema_sha256"]:
                reason = "schema_changed"
    if reason is not None or schema is None:
        unverified = {"status": "not_comparable", "reason": None}
        return {**out, "status": "not_comparable", "reason": reason, "rows": [
            {**row, "r2rml": {**unverified, "exported_term": None, "table": None},
             "csi": {**unverified, "name": None, "field": None}}
            for row, _ in _studio_rows(config)]}
    # Both current means both match the inputs saved now, so a CSI export from other inputs
    # is stale and says so itself; only the curated labels can still differ.
    csi_reason = _export_problem(csi) or (None if same_labels else "different_curated_labels")
    return {**out, "status": "comparable",
            "concept_base": r2rml["receipt"]["options"].get("concept_base"),
            "csi_names": {"status": "shown" if csi_reason is None else "not_shown",
                          "reason": csi_reason},
            "rows": _paired_rows(config, schema, csi["structure"] if csi_reason is None else None,
                                 r2rml["structure"])}


def _export_problem(entry: dict[str, Any]) -> str | None:
    """Why an export cannot be compared, as a code, or ``None`` when it is current."""
    if entry["status"] == "current":
        return None
    if entry["status"] == "missing":
        return "export_missing"
    if entry["status"] == "stale":
        return str(entry["reasons"][0])  # mapping_changed or schema_changed
    return "export_unverified"


def _studio_rows(config: MappingConfig) -> list[tuple[dict[str, Any], Any]]:
    """Each row the saved mapping implies, with the mapping it came from: a collection,
    each column it selected a term for, and each relationship. A collection mapped as an
    edge collection keeps its own kinds, so it is never read as a class."""
    rows: list[tuple[dict[str, Any], Any]] = []
    for cm in config.collections.values():
        entity = is_entity_collection(cm)
        base = {"collection": cm.target_collection, "source_table": cm.source_table,
                "column": None, "edge_collection": None if entity else cm.target_collection}
        rows.append(({**base, "kind": "class" if entity else "edge_collection",
                      "studio_term": cm.term}, cm))
        rows.extend(({**base, "kind": "property" if entity else "edge_column", "column": column,
                      "studio_term": term}, cm)
                    for column, term in sorted(cm.field_terms.items()))
    rows.extend(({"kind": "relationship", "collection": None, "source_table": edge.from_collection,
                  "column": None, "edge_collection": edge.edge_collection,
                  "studio_term": edge.term}, edge) for edge in config.edges)
    return rows


def _one(found: list[Any]) -> tuple[Any, str | None]:
    """The single candidate, else why there is none to use."""
    if len(found) == 1:
        return found[0], None
    return None, "unpaired" if not found else "ambiguous_alignment"


def _paired_rows(config: MappingConfig, schema: Schema, csi: dict[str, Any] | None,
                 r2rml: dict[str, Any]) -> list[dict[str, Any]]:
    """Each Studio row beside its R2RML element, and beside its CSI element when ``csi``
    is given; without it, the CSI side of every row is ``not_comparable``."""
    def r2rml_table(cm: CollectionMapping) -> tuple[Any, str | None]:
        # The logical table is written schema-qualified (r2rml.mapping_to_r2rml).
        table = schema.tables.get(cm.source_table)
        name = table.qualified_name() if table else cm.source_table
        return _one([t for t in r2rml["tables"] if t["table"] == name])

    rows: list[tuple[dict[str, Any], Any]] = []
    for row, owner in _studio_rows(config):
        if row["kind"] == "property":
            continue
        rows.append((row, owner))
        # A class is followed by its columns: those the Studio selected a term for and those
        # the export writes, so an exported column without a term still gets a row.
        if row["kind"] == "class":
            table, _ = r2rml_table(owner)
            columns = {c["column"] for c in table["columns"]} if table else set()
            rows.extend(({**row, "kind": "property", "column": column,
                          "studio_term": owner.field_terms.get(column)}, owner)
                        for column in sorted(columns | set(owner.field_terms)))
    out = []
    shown = csi or {"entities": [], "relationships": []}
    for row, owner in rows:
        if row["kind"] == "relationship":
            exported, r2rml_reason, table_name, name, field, csi_reason = _relationship_sides(
                config, owner, r2rml_table, shown)
        elif row["kind"] in ("edge_collection", "edge_column"):
            # Neither exporter writes a class or column for an edge collection
            # (is_entity_collection), so nothing can carry these terms.
            exported, r2rml_reason, table_name, name, field, csi_reason = (
                None, "exported_as_relationship", None, None, None, None)
        else:
            exported, r2rml_reason, table_name, name, field, csi_reason = _collection_sides(
                row, owner, r2rml_table, shown)
        studio = row["studio_term"]
        if studio is None:
            r2rml_status = csi_status = "missing_studio_term"
        else:
            r2rml_status = ("not_comparable" if r2rml_reason == "ambiguous_alignment"
                            else "missing_export_term" if exported is None
                            else "match" if studio == exported else "mismatch")
            csi_status = "not_comparable_for_csi" if csi_reason is None else "not_comparable"
        if csi is None:
            name, field, csi_reason = None, None, None
            csi_status = "missing_studio_term" if studio is None else "not_comparable"
        out.append({**row,
                    "r2rml": {"status": r2rml_status, "reason": r2rml_reason,
                              "exported_term": exported, "table": table_name},
                    "csi": {"status": csi_status, "reason": csi_reason, "name": name,
                            "field": field}})
    return out


def _collection_sides(row: dict[str, Any], cm: CollectionMapping, r2rml_table: Any,
                      csi: dict[str, Any]) -> tuple[Any, ...]:
    """(exported IRI, its reason, R2RML table, CSI name, CSI field, CSI reason) for a class
    or property row."""
    table, r2rml_reason = r2rml_table(cm)
    entity, csi_reason = _one([e for e in csi["entities"] if e["collection"] == cm.target_collection])
    if row["kind"] == "class":
        return (table["class"] if table else None, r2rml_reason, table and table["table"],
                entity and entity["name"], None, csi_reason)
    exported = None
    if table is not None:
        column, r2rml_reason = _one([c for c in table["columns"] if c["column"] == row["column"]])
        exported = column["predicate"] if column else None
    stored = cm.field_mappings.get(row["column"], row["column"])
    name = None
    if entity is not None:
        prop, csi_reason = _one([p for p in entity["properties"] if p["field"] == stored])
        name = prop["name"] if prop else None
    return exported, r2rml_reason, table and table["table"], name, stored, csi_reason


def _relationship_sides(config: MappingConfig, edge: EdgeDefinition, r2rml_table: Any,
                        csi: dict[str, Any]) -> tuple[Any, ...]:
    """(exported predicate, its reason, R2RML table, CSI type, edge collection, CSI reason)."""
    found, csi_reason = _one([r for r in csi["relationships"]
                              if r["edge_collection"] == edge.edge_collection])
    name = found["type"] if found else None
    try:
        ends = [edge_end_mapping(config, edge, end) for end in ("from", "to")]
    except AmbiguousEdgeEndError:
        return None, "ambiguous_alignment", None, name, edge.edge_collection, csi_reason
    if ends[0] is None or ends[1] is None:
        return None, "unpaired", None, name, edge.edge_collection, csi_reason
    (source, source_reason), (target, target_reason) = r2rml_table(ends[0]), r2rml_table(ends[1])
    if source is None or target is None:
        return None, source_reason or target_reason, None, name, edge.edge_collection, csi_reason
    on = [{"child": c, "parent": p} for c, p in zip(edge.from_fields, edge.to_fields)]
    join, reason = _one([j for j in source["joins"]
                         if j["parent"] == target["subject"] and j["conditions"] == on])
    return (join["predicate"] if join else None, reason, source["table"], name,
            edge.edge_collection, csi_reason)


def _max_export_bytes() -> int:
    configured = os.environ.get("R2G_EXPORT_MAX_BYTES", "").strip()
    if configured:
        try:
            if (limit := int(configured)) > 0:
                return limit
        except ValueError:
            pass
        logger.warning("export_max_bytes_invalid", value=configured)
    return DEFAULT_MAX_EXPORT_BYTES


def _schema_sha256(schema: Schema) -> str:
    return hashlib.sha256(schema.model_dump_json().encode()).hexdigest()


def _catalog_dir() -> Path:
    """The directory :class:`CatalogManager` would use, found without constructing it, since
    constructing it creates the directory and a key."""
    configured = os.environ.get("R2G_CATALOG_DIR", "").strip()
    if control_plane.mode() and not (configured and os.environ.get("R2G_TENANT", "").strip()):
        raise ProjectExportError(
            "CONTROL_PLANE_URL is set: R2G_CATALOG_DIR and R2G_TENANT must name this Studio's "
            "catalog and tenant")
    return Path(configured).expanduser() if configured else Path.home() / ".r2g"


def _require_usable_catalog(directory: Path) -> None:
    """Refuse a missing or invalid catalog, and an encrypted one whose key is gone: opening
    that would write a new key that cannot decrypt it."""
    path = directory / "catalog.json"
    try:
        catalog = Catalog.model_validate_json(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        raise ProjectExportError(f"No catalog at {directory}") from None
    except (OSError, ValueError, ValidationError) as exc:
        raise ProjectExportError(f"Cannot read the catalog at {directory}: {exc}") from exc
    credentials = [
        *(s.connection_string for s in catalog.sources.values()),
        *(t.password for t in catalog.targets.values()),
        *(c.token for c in catalog.catalog_providers.values()),
    ]
    if (any(value and value.startswith(ENC_PREFIX) for value in credentials)
            and not os.environ.get(SECRET_ENV) and not (directory / SECRET_FILENAME).exists()):
        raise ProjectExportError(
            f"The catalog at {directory} is encrypted, but neither {SECRET_FILENAME} nor "
            f"{SECRET_ENV} is available")


def _read_mapping(path: Path) -> tuple[MappingConfig, str]:
    """The mapping and the hash of the bytes it was loaded from, refused if a save moved it."""
    try:
        before = path.read_bytes()
        config = ConfigManager.load_config(path)
        after = path.read_bytes()
    except (OSError, ValueError, yaml.YAMLError) as exc:
        raise ProjectExportError(f"Cannot read the mapping at {path}: {exc}") from exc
    if before != after:
        raise ProjectExportError(f"The mapping at {path} changed while it was read; try again")
    return config, hashlib.sha256(before).hexdigest()
