"""The curated-ontology import against relational-schema-analyzer's real importer (P6.11).

``test_ontology_import`` replaces ``_rsa_import`` to test r2g's own handling; these tests
do not. They export a schema with RSA's OWL exporter, as a curated ontology starts, and
import it through ``import_ontology_bundle`` and ``import_owl_bundle`` (RSA >= 0.17 with
its ``owl`` extra, which r2g's ``ontology`` extra installs).
"""

from __future__ import annotations

import hashlib
from pathlib import Path

import pytest

rdflib = pytest.importorskip("rdflib")
rsa = pytest.importorskip("relational_schema_analyzer")
if not hasattr(rsa, "import_owl_bundle"):  # pragma: no cover - r2g requires RSA >= 0.17
    pytest.skip("relational-schema-analyzer has no OWL importer", allow_module_level=True)

from r2g.catalog import CatalogManager  # noqa: E402
from r2g.ontology_import import (  # noqa: E402
    OntologyImportError,
    UploadedOntology,
    compile_ontology_mapping,
    import_ontology_bundle,
    load_normalized_ontology,
)
from r2g.types import Column, ForeignKey, Schema, Table  # noqa: E402

ROOT = "http://arangodb.com/schema/relational#"


def _schema() -> Schema:
    return Schema(tables={
        "customer": Table(name="customer", primary_key=["id"], columns=[
            Column(name="id", data_type="integer", is_primary_key=True),
            Column(name="name", data_type="text")]),
        "order_line": Table(name="order_line", primary_key=["order_no", "line_no"], columns=[
            Column(name="order_no", data_type="integer", is_primary_key=True),
            Column(name="line_no", data_type="integer", is_primary_key=True),
            Column(name="customer_id", data_type="integer")],
            foreign_keys=[ForeignKey(column="customer_id", foreign_table="customer",
                                     foreign_column="id")]),
    })


def _turtle() -> str:
    return rsa.export_owl_turtle(rsa.RelationalSchemaAnalyzer().analyze(_schema()))


def _rdfxml(turtle: str) -> bytes:
    out = rdflib.Graph().parse(data=turtle, format="turtle").serialize(format="xml")
    return out.encode("utf-8") if isinstance(out, str) else out


def test_a_curated_ontology_imports_through_the_real_importer(tmp_path):
    """IRIs, ordered keys, style, file hashes and both fingerprints survive the import,
    with RDF/XML as equivalence evidence, and the files stay in the catalog."""
    turtle = _turtle().encode("utf-8")
    rdfxml = _rdfxml(turtle.decode("utf-8"))
    catalog = CatalogManager(catalog_dir=tmp_path)
    imported = import_ontology_bundle(
        catalog, name="CRM",
        root=UploadedOntology("crm.ttl", turtle),
        equivalent_root=UploadedOntology("crm.owl", rdfxml))

    record = imported.record
    assert record.root_ontology_iri == ROOT
    assert record.canonical_graph_digest.startswith("sha256:")
    assert record.mapping_digest and record.equivalent_serializations is True
    hashes = {a.serialization: a.sha256 for a in record.artifacts}
    assert hashes == {"turtle": hashlib.sha256(turtle).hexdigest(),
                      "rdfxml": hashlib.sha256(rdfxml).hexdigest()}
    stored = tmp_path / "ontologies" / record.id
    assert all((stored / a.filename).is_file() for a in record.artifacts)

    bundle = load_normalized_ontology(catalog, record.id)
    entities = {e["name"]: e for e in bundle["conceptualSchema"]["entities"]}
    assert entities["Customer"]["term"] == ROOT + "Customer"
    physical = bundle["physicalMapping"]["entities"]
    assert physical["OrderLine"]["primaryKey"] == ["order_no", "line_no"]  # order kept
    assert {e["style"] for e in physical.values()} == {"TABLE"}

    mapping, report = compile_ontology_mapping(bundle, _schema(), ontology_id=record.id,
                                               snapshot_id="snap-1")
    assert report.executable, report.model_dump()
    assert sorted(mapping.collections) == ["customer", "order_line"]
    assert len(mapping.edges) == 1


def test_a_view_style_survives_the_import(tmp_path):
    """``phys:mappingStyle "VIEW"`` is read back as a view, not a table (RSA 0.17)."""
    turtle = _turtle().replace(':Customer phys:mappingStyle "TABLE"',
                               ':Customer phys:mappingStyle "VIEW"')
    assert ':Customer phys:mappingStyle "VIEW"' in turtle
    catalog = CatalogManager(catalog_dir=tmp_path)
    imported = import_ontology_bundle(
        catalog, name="CRM", root=UploadedOntology("crm.ttl", turtle.encode("utf-8")))
    physical = load_normalized_ontology(catalog, imported.record.id)["physicalMapping"]
    assert physical["entities"]["Customer"]["style"] == "VIEW"
    assert physical["entities"]["OrderLine"]["style"] == "TABLE"


def test_an_import_it_was_not_given_is_refused_not_fetched(tmp_path):
    """No IRI is resolved over the network: an ``owl:imports`` that is not among the
    supplied files is refused, and nothing is stored."""
    turtle = _turtle() + f"\n<{ROOT}> owl:imports <https://example.invalid/upper> .\n"
    catalog = CatalogManager(catalog_dir=tmp_path)
    with pytest.raises(OntologyImportError):
        import_ontology_bundle(
            catalog, name="CRM", root=UploadedOntology("crm.ttl", turtle.encode("utf-8")))
    assert catalog.list_ontologies() == []
    assert not any(Path(tmp_path / "ontologies").glob("*/normalized.json"))
