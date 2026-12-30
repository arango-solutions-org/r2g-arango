"""An approved package loaded into a real ArangoDB by the real ``arangoimport`` (P6.14), and
a generated script whose collection cannot be created (P1.9).

Snowflake is emulated in process. ``arangoimport`` comes from the PATH, or else from the
ArangoDB image through Docker.
"""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys

import pytest
from approval_bundle_support import SNOWFLAKE, SOURCE_URL, make_catalog, snowflake

from r2g import bundle_runtime as rt
from r2g.approval_bundle import BundleError, build_bundle, open_bundle
from r2g.connectors.arango_writer import ArangoWriter
from r2g.connectors.snowflake import SnowflakeConnector
from r2g.generators.arangoimport import ArangoImportGenerator
from r2g.streaming.pipeline import StreamingPipeline
from r2g.types import CollectionMapping, MappingConfig

from .conftest import ARANGO_ENDPOINT, ARANGO_PASSWORD, ARANGO_USER, requires_arango

pytestmark = requires_arango

IMAGE = os.getenv("ARANGO_CLIENT_IMAGE", "arangodb:3.12.4")
APPROVAL = {"approver": "Ada", "approved_at": "2026-12-25T00:00:00+00:00"}

#: ``arangoimport`` in a container that sees the working folder. Docker Desktop's
#: containers reach the host by another name than localhost.
_SHIM = """#!/usr/bin/env bash
args=()
for a in "$@"; do args+=("${{a/localhost/{host}}}"); done
exec docker run --rm --network host -e ARANGO_PASSWORD -v "$PWD:/data" -w /data {image} \\
  arangoimport "${{args[@]}}"
"""


@pytest.fixture
def arangoimport(tmp_path, monkeypatch):
    if shutil.which("arangoimport"):
        return
    if not shutil.which("docker"):
        pytest.skip("neither arangoimport nor docker is installed")
    folder = tmp_path / "bin"
    folder.mkdir()
    shim = folder / "arangoimport"
    host = "host.docker.internal" if sys.platform == "darwin" else "localhost"
    shim.write_text(_SHIM.format(host=host, image=IMAGE))
    shim.chmod(0o755)
    monkeypatch.setenv("PATH", f"{folder}{os.pathsep}{os.environ['PATH']}")


@pytest.fixture
def extracted(tmp_path, arango_test_db, arangoimport):
    name, db = arango_test_db
    catalog = make_catalog(
        tmp_path, database=name, username=ARANGO_USER,
        endpoint=ARANGO_ENDPOINT.replace("127.0.0.1", "localhost"),
    )
    path = tmp_path / "crm.zip"
    path.write_bytes(build_bundle(catalog, "crm", snowflake=SNOWFLAKE).data)
    bundle, runtime = open_bundle(path), tmp_path / "run"
    with snowflake():
        rt.extract(bundle, SOURCE_URL, runtime)
    return bundle, runtime, db


def _load(bundle, runtime):
    return rt.load(bundle, ARANGO_PASSWORD, runtime, APPROVAL)


def test_a_package_loads_what_was_extracted(extracted, monkeypatch):
    bundle, runtime, db = extracted
    # The approved target is used, whatever the caller's shell names.
    monkeypatch.setenv("ARANGO_DB", "somewhere_else")
    report = _load(bundle, runtime)

    counted = {c["collection"]: c for c in report["collections"]}
    assert {name: c["stored"] for name, c in counted.items()} == {
        "Account": 2, "OrderLine": 4, "orderline": 3}
    # One line names an account the source does not hold.
    assert counted["orderline"]["pointing_at_no_document"] == 1
    assert json.loads((runtime / rt.LOAD_REPORT).read_text()) == report

    account = db.collection("Account").get("1")
    assert "00789" in account.values() and False in account.values()
    [order] = db.aql.execute(
        "FOR v IN 1..1 INBOUND 'Account/1' GRAPH 'crm' RETURN v._key")
    assert order == "7_1"

    with pytest.raises(BundleError, match="already hold documents"):
        _load(bundle, runtime)
    assert db.collection("Account").count() == 2


def test_it_stores_the_documents_a_direct_load_does(extracted, arango_test_db):
    """The direct load runs first, in the same database, and is then emptied."""
    bundle, runtime, db = extracted
    names = ("Account", "OrderLine", "orderline")

    def stored():
        return {n: sorted(({k: v for k, v in d.items() if k not in ("_id", "_rev")}
                           for d in db.collection(n).all()), key=lambda d: d["_key"]) for n in names}

    with snowflake():
        StreamingPipeline(
            arango_writer=ArangoWriter(ARANGO_ENDPOINT, arango_test_db[0], ARANGO_USER, ARANGO_PASSWORD),
            schema=bundle.schema, config=bundle.mapping,
            source_connector=SnowflakeConnector(SOURCE_URL, schema_name="SALES"),
        ).run()
    direct = stored()
    assert [len(direct[n]) for n in names] == [2, 4, 3]
    for name in names:
        db.collection(name).truncate()
    _load(bundle, runtime)
    assert stored() == direct


def test_a_row_arangodb_rejects_stops_the_load(extracted):
    """Its key is taken by a document written between the check and the import."""
    bundle, runtime, db = extracted
    run = rt._run_import

    def after_another_writer(*args):
        db.collection("OrderLine").insert({"_key": "7_1"})
        run(*args)

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(rt, "_run_import", after_another_writer)
        with pytest.raises(BundleError, match="The import stopped"):
            _load(bundle, runtime)
    assert db.collection("orderline").count() == 0
    assert not (runtime / rt.LOAD_REPORT).exists()


def test_a_target_that_does_not_fit_is_refused_before_loading(extracted):
    bundle, runtime, db = extracted
    db.create_collection("Account", edge=True)
    with pytest.raises(BundleError, match="does not hold documents"):
        _load(bundle, runtime)
    db.delete_collection("Account")
    db.create_graph("crm", edge_definitions=[{
        "edge_collection": "other", "from_vertex_collections": ["a"], "to_vertex_collections": ["b"]}])
    with pytest.raises(BundleError, match="another definition"):
        _load(bundle, runtime)
    assert not db.has_collection("OrderLine")


@pytest.mark.parametrize("rows", ['{"_key": "1"}\n', ""])
def test_a_collection_that_cannot_be_created_stops_the_script(
    tmp_path, arango_test_db, arangoimport, rows
):
    """ArangoDB refuses a name that starts with a digit. arangoimport logs that, sends no
    rows, counts no errors and exits 0."""
    database, db = arango_test_db
    names = ["ok", "2020_sales", "later"]
    script = tmp_path / "import.sh"
    ArangoImportGenerator(
        MappingConfig(collections={
            n: CollectionMapping(source_table=n, target_collection=n) for n in names}),
        database=database, data_dir=".",
    ).generate_script(str(script))
    for n in names:
        (tmp_path / f"{n}.jsonl").write_text(rows)
    run = subprocess.run(
        ["bash", str(script)], cwd=tmp_path, capture_output=True, text=True,
        env={
            **os.environ, "ARANGO_ENDPOINT": ARANGO_ENDPOINT.replace("127.0.0.1", "localhost"),
            "ARANGO_DB": database, "ARANGO_USER": ARANGO_USER, "ARANGO_PASSWORD": ARANGO_PASSWORD,
        },
    )
    assert "unable to create collection '2020_sales'" in run.stderr
    assert "FAILED: 2020_sales" in run.stderr
    assert run.returncode == 1
    assert db.has_collection("ok") and not db.has_collection("later")
