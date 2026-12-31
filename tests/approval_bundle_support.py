"""A small synthetic Snowflake estate for the approval-package tests (PRD P6.14)."""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

import pytest

from r2g.catalog import CatalogManager
from r2g.config import ConfigManager
from r2g.ontology_import import (
    UploadedOntology,
    compile_ontology_mapping,
    import_ontology_bundle,
    load_normalized_ontology,
)
from r2g.types import Classification, Column, ForeignKey, Schema, Table

SOURCE_URL = "snowflake://loader:s3cret-Pw@Acme-Prod/CRM/SALES"
SNOWFLAKE = {"account": "acme-prod", "database": "CRM", "schema": "SALES"}

DDL = (
    "CREATE TABLE ACCOUNTS (ACCOUNT_ID INT, NAME VARCHAR, POSTCODE VARCHAR, ACTIVE BOOLEAN, "
    "SCORE NUMBER(10,2), SSN VARCHAR)",
    "CREATE TABLE ORDER_LINES (ORDER_NO INT, LINE_NO INT, ACCOUNT_ID INT, PLACED_AT TIMESTAMP_NTZ)",
)
ROWS = (
    "INSERT INTO ACCOUNTS VALUES (1, 'Zoë \"Z\" Ltd', '00789', FALSE, 1.50, '111-22-3333'), "
    "(2, 'true', NULL, NULL, NULL, NULL)",
    # The last line has no account, and the one before names an account that is not there.
    "INSERT INTO ORDER_LINES VALUES (7, 1, 1, '2026-01-02 03:04:05'), (7, 2, 2, NULL), "
    "(8, 1, 99, NULL), (8, 2, NULL, NULL)",
)


def schema() -> Schema:
    return Schema(tables={
        "ACCOUNTS": Table(name="ACCOUNTS", primary_key=["ACCOUNT_ID"], columns=[
            Column(name="ACCOUNT_ID", data_type="number(38,0)", is_nullable=False, is_primary_key=True),
            Column(name="NAME", data_type="text"),
            Column(name="POSTCODE", data_type="text"),
            Column(name="ACTIVE", data_type="boolean"),
            Column(name="SCORE", data_type="number(10,2)"),
            Column(name="SSN", data_type="text", classification=Classification(tier="Tier.Tier1")),
        ]),
        "ORDER_LINES": Table(
            name="ORDER_LINES", primary_key=["ORDER_NO", "LINE_NO"],
            columns=[
                Column(name="ORDER_NO", data_type="number(38,0)", is_nullable=False, is_primary_key=True),
                Column(name="LINE_NO", data_type="number(38,0)", is_nullable=False, is_primary_key=True),
                Column(name="ACCOUNT_ID", data_type="number(38,0)"),
                Column(name="PLACED_AT", data_type="timestamp_ntz"),
            ],
            foreign_keys=[ForeignKey(column="ACCOUNT_ID", foreign_table="ACCOUNTS",
                                     foreign_column="ACCOUNT_ID")],
        ),
    })


def make_catalog(
    folder: Path, *, endpoint: str = "https://db.example.test:8529", database: str = "crm",
    username: str = "loader", offline: bool = True,
) -> CatalogManager:
    """A catalog with project ``crm``, made the way the Studio makes one from an ontology."""
    rsa = pytest.importorskip("relational_schema_analyzer")
    pytest.importorskip("rdflib")
    catalog = CatalogManager(catalog_dir=folder / "catalog")
    catalog.add_source(
        "crm", "snowflake", "" if offline else SOURCE_URL,
        source_params={"offline": True} if offline else None,
    )
    snapshot = catalog.create_snapshot(
        "crm", schema(), schema_file_source="/home/someone/private/crm.json",
        schema_file_fingerprint="ab" * 32,
    )
    turtle = rsa.export_owl_turtle(rsa.RelationalSchemaAnalyzer().analyze(schema()))
    ontology = import_ontology_bundle(
        catalog, name="CRM", root=UploadedOntology("crm.ttl", turtle.encode("utf-8"))
    ).record
    mapping, report = compile_ontology_mapping(
        load_normalized_ontology(catalog, ontology.id), snapshot.schema_data,
        source_schema=snapshot.pg_schema, ontology_id=ontology.id, snapshot_id=snapshot.id,
    )
    assert report.executable, report
    # Named here, since the exporter's own names follow its version. The link differs from
    # a class only in case, which on a Mac or on Windows is one file name.
    mapping.collections["ACCOUNTS"].target_collection = "Account"
    mapping.collections["ORDER_LINES"].target_collection = "OrderLine"
    mapping.edges[0].edge_collection = "orderline"
    path = folder / "mapping.yaml"
    ConfigManager.save_config(mapping, path)
    catalog.add_target("graph", endpoint=endpoint, database=database, username=username,
                       password="t0p-Secret")
    catalog.create_project("crm", "crm", str(path), target_name="graph",
                           ontology_id=ontology.id, schema_snapshot_id=snapshot.id)
    return catalog


@contextmanager
def snowflake(*statements: str) -> Iterator[None]:
    """An in-process Snowflake holding the estate, then ``statements``."""
    fakesnow = pytest.importorskip("fakesnow")
    connector = pytest.importorskip("snowflake.connector")
    with fakesnow.patch():
        with connector.connect(database="CRM", schema="SALES") as connection:
            cursor = connection.cursor()
            for statement in (*DDL, *ROWS, *statements):
                cursor.execute(statement)
        yield
