"""Building, reading and approving an offline load package, and extracting with one (P6.14).

The load itself needs ArangoDB: ``tests/integration/test_approval_bundle_live.py``.
"""

from __future__ import annotations

import hashlib
import io
import json
import subprocess
import zipfile

import pytest
import yaml
from approval_bundle_support import SNOWFLAKE, SOURCE_URL, make_catalog, snowflake
from typer.testing import CliRunner

from r2g import approval_bundle as ab
from r2g import bundle_runtime as rt
from r2g.approval_bundle import BundleError, build_bundle, open_bundle
from r2g.config import ConfigManager
from r2g.main import app
from r2g.masking import make_mask_expression
from r2g.types import FieldExpression, MappingConfig, Schema, SoftDelete


@pytest.fixture
def catalog(tmp_path):
    return make_catalog(tmp_path)


@pytest.fixture
def package(catalog, tmp_path):
    path = tmp_path / "crm.zip"
    path.write_bytes(build_bundle(catalog, "crm", snowflake=SNOWFLAKE).data)
    return path


def _edit(catalog, change):
    path = catalog.get_project("crm").mapping_config_path
    mapping = ConfigManager.load_config(path)
    change(mapping)
    ConfigManager.save_config(mapping, path)


def _rezip(path, change):
    with zipfile.ZipFile(path) as archive:
        files = {n: archive.read(n) for n in archive.namelist()}
    change(files)
    path.write_bytes(ab._zip(files))


def _lines(path):
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()]


def _data(package, runtime):
    """The extracted documents by collection."""
    objects = open_bundle(package).plan["objects"]
    return {o["collection"]: _lines(runtime / "data" / o["file"]) for o in objects}


# ── Building ─────────────────────────────────────────────────────────


def test_the_same_inputs_give_the_same_package(catalog):
    first = build_bundle(catalog, "crm", snowflake=SNOWFLAKE)
    second = build_bundle(catalog, "crm", snowflake=SNOWFLAKE)
    assert first.data == second.data and first.content_root == second.content_root
    with zipfile.ZipFile(io.BytesIO(first.data)) as archive:
        assert {i.date_time for i in archive.infolist()} == {(1980, 1, 1, 0, 0, 0)}


def test_a_changed_mapping_gives_another_content_root(catalog):
    before = build_bundle(catalog, "crm", snowflake=SNOWFLAKE).content_root
    _edit(catalog, lambda m: m.collections["ACCOUNTS"].field_mappings.update(NAME="title"))
    assert build_bundle(catalog, "crm", snowflake=SNOWFLAKE).content_root != before


def test_it_holds_no_credential_and_no_local_path(tmp_path):
    catalog = make_catalog(tmp_path, offline=False, endpoint="https://u:t0p-Secret@db.example.test:8529")
    data = build_bundle(catalog, "crm").data
    for private in (b"s3cret-Pw", b"t0p-Secret", b"/home/someone", str(tmp_path).encode()):
        assert private not in data


def test_it_holds_what_it_was_built_from(catalog, package):
    bundle = open_bundle(package)
    [turtle] = [data for name, data in bundle.files.items() if name.endswith("crm.ttl")]
    assert ab.sha256(turtle) == bundle.manifest["ontology"]["artifacts"][0]["sha256"]
    assert bundle.manifest["snapshot"]["schema_file"] == "crm.json"
    assert bundle.preflight["reconciliation"]["matched_entities"] == 2
    assert bundle.preflight["reconciliation"]["mapping_edited_after_import"] is True
    assert bundle.manifest["source"] == {"type": "snowflake", **SNOWFLAKE}
    assert subprocess.run(["bash", "-n"], input=bundle.files["import.sh"], check=False).returncode == 0


def test_the_checksums_file_works_with_shasum(package, tmp_path):
    folder = tmp_path / "unpacked"
    with zipfile.ZipFile(package) as archive:
        archive.extractall(folder)
    for line in (folder / "SHA256SUMS").read_text().splitlines():
        digest, name = line.split("  ", 1)
        assert hashlib.sha256((folder / name).read_bytes()).hexdigest() == digest


def test_a_sensitive_column_is_not_read(catalog, package):
    built = build_bundle(catalog, "crm", snowflake=SNOWFLAKE)
    assert built.excluded == ["ACCOUNTS.SSN"]
    [accounts] = [t for t in open_bundle(package).plan["tables"] if t["table"] == "ACCOUNTS"]
    assert accounts["sql"] == (
        'SELECT "ACCOUNT_ID", "NAME", "POSTCODE", "ACTIVE", "SCORE" FROM "CRM"."SALES"."ACCOUNTS"'
    )
    package.write_bytes(build_bundle(catalog, "crm", snowflake=SNOWFLAKE, allow_sensitive=True).data)
    [accounts] = [t for t in open_bundle(package).plan["tables"] if t["table"] == "ACCOUNTS"]
    assert "SSN" in accounts["columns"]


def test_an_offline_source_needs_its_snowflake_identity(catalog):
    with pytest.raises(BundleError, match="--snowflake-account, --snowflake-database, --snowflake-schema"):
        build_bundle(catalog, "crm")


def test_an_identity_other_than_the_recorded_one_is_refused(tmp_path):
    catalog = make_catalog(tmp_path, offline=False)
    with pytest.raises(BundleError, match="is not the one source"):
        build_bundle(catalog, "crm", snowflake={"account": "other"})


@pytest.mark.parametrize("url", [
    "snowflake://u:pa/ss@acct/DB/S",   # an unencoded slash puts "ss@acct" where the database goes
    "snowflake://u:pa?ss@acct/DB",
    "snowflake://u:pa#ss@acct/DB",
    "snowflake://u:p@acct/$DB_PASSWORD_X/a b",
    "postgresql://u:p@acct/DB",
    "",
])
def test_an_identity_never_shows_part_of_a_password(url):
    assert ab.snowflake_identity(url) == {}


def test_an_ontology_file_changed_in_the_catalog_is_refused(catalog):
    [turtle] = (catalog.dir / "ontologies").rglob("*crm.ttl")
    turtle.write_bytes(turtle.read_bytes() + b"\n# edited\n")
    with pytest.raises(BundleError, match="missing or was changed"):
        build_bundle(catalog, "crm", snowflake=SNOWFLAKE)


def test_a_mapping_that_does_not_fit_the_snapshot_is_refused(catalog):
    _edit(catalog, lambda m: m.collections["ACCOUNTS"].field_mappings.update(GONE="gone"))
    with pytest.raises(BundleError, match="does not fit the pinned snapshot"):
        build_bundle(catalog, "crm", snowflake=SNOWFLAKE)


@pytest.mark.parametrize("name", ["_system", "%5Fsystem"])
def test_the_system_database_is_refused(catalog, name):
    catalog.update_target(catalog.get_project("crm").target_name, database=name)
    with pytest.raises(BundleError, match="does not load into _system"):
        build_bundle(catalog, "crm", snowflake=SNOWFLAKE)


def test_another_source_type_is_refused(catalog):
    catalog.update_source("crm", source_type="postgresql")
    with pytest.raises(BundleError, match="only for Snowflake"):
        build_bundle(catalog, "crm", snowflake=SNOWFLAKE)


# ── Reading and approving ────────────────────────────────────────────


@pytest.mark.parametrize("change, message", [
    (lambda f: f.update({"import.sh": f["import.sh"] + b"\n"}), "Changed after"),
    (lambda f: f.update({"extra.sh": b"x"}), "not the ones its manifest lists"),
    (lambda f: f.pop("plan.json"), "not the ones its manifest lists"),
    (lambda f: f.update({"SHA256SUMS": b""}), "Changed after"),
    (lambda f: f.update({"../x": b""}), "leaves its folder"),
    (lambda f: f.pop("manifest.json"), "not an r2g package"),
    (lambda f: f.update({"manifest.json": b"[]"}), "not an r2g package"),
])
def test_a_tampered_package_is_refused(package, change, message):
    _rezip(package, change)
    with pytest.raises(BundleError, match=message):
        open_bundle(package)


def _rebuilt(package, change):
    """``change`` the package's files, then write checksums that match them."""
    def with_checksums(files):
        change(files)
        manifest = json.loads(files[ab.MANIFEST])
        manifest["files"] = {n: {"sha256": ab.sha256(d), "size": len(d)} for n, d in files.items()
                             if n not in (ab.MANIFEST, ab.CHECKSUMS)}
        files[ab.MANIFEST] = ab._json(manifest)
        files[ab.CHECKSUMS] = ab._checksums(files)
    _rezip(package, with_checksums)


def _json_edit(name, edit):
    def change(files):
        value = json.loads(files[name])
        edit(value)
        files[name] = ab._json(value)
    return change


def _swap(name, old, new):
    def change(files):
        assert old in files[name], files[name]
        files[name] = files[name].replace(old, new, 1)
    return change


@pytest.mark.parametrize("change, message", [
    # What runs is not what extract.sql shows.
    (_json_edit("plan.json", lambda p: p["tables"][0].update(
        sql=p["tables"][0]["sql"].replace('"NAME"', '"NAME", "SSN"'))), "plan.json"),
    (_json_edit("plan.json", lambda p: p["tables"][0].update(
        duplicate_key_sql='DELETE FROM "CRM"."SALES"."ACCOUNTS"')), "plan.json"),
    (_json_edit("plan.json", lambda p: p["objects"][0].update(file="/tmp/elsewhere")), "plan.json"),
    (_swap("extract.sql", b"SELECT", b"SELECT /* reviewed */"), "extract.sql"),
    (lambda f: f.update({"import.sh": f["import.sh"] + b"curl example.test\n"}), "import.sh"),
    (_swap("README.md", b"db.example.test", b"other.example.test"), "README.md"),
    # The target the README and plan name is not the manifest's.
    (_json_edit("manifest.json", lambda m: m["target"].update(endpoint="https://evil.test:8529")), "plan.json"),
    (_json_edit("manifest.json", lambda m: m["target"].update(database="_system")), "_system"),
    # The report hides a column that is loaded, or claims one was left out.
    (_json_edit("preflight.json", lambda p: p.update(columns_left_out=["ACCOUNTS.NAME"])), "preflight.json"),
    (_json_edit("preflight.json", lambda p: p.update(sensitive_columns_in_keys=["ACCOUNTS.SSN"])),
     "preflight.json"),
    (_json_edit("preflight.json", lambda p: p.pop("sensitive_threshold")), "cannot be read"),
    # Two values for one name: a person may read the first, and the last is used.
    (_swap("mapping.yaml", b"key_separator: _\n", b"key_separator: '-'\nkey_separator: _\n"), "mapping.yaml"),
    (_swap("preflight.json", b"{\n", b'{\n  "sensitive_allowed": true,\n'), "preflight.json"),
    (lambda f: f.update({"APPROVED.md": b"already reviewed"}), "APPROVED.md"),
    (_json_edit("manifest.json", lambda m: m.update(r2g_version="0.23.0")), "built with r2g 0.23.0"),
])
def test_a_package_whose_files_disagree_is_refused(package, change, message):
    """Each has checksums that match, so only reading the files against each other finds it."""
    _rebuilt(package, change)
    with pytest.raises(BundleError, match=message):
        open_bundle(package)


def test_a_sensitive_column_put_back_in_the_mapping_is_refused(package):
    """A consistent plan that loads a column the report says was left out."""
    def change(files):
        mapping = MappingConfig.model_validate(yaml.safe_load(files["mapping.yaml"]))
        mapping.collections["ACCOUNTS"].exclude_fields.remove("SSN")
        manifest = json.loads(files["manifest.json"])
        plan = ab.build_plan(mapping, Schema.model_validate_json(files["schema/snapshot.json"]),
                             manifest["source"], manifest["target"], manifest["project"])
        files["mapping.yaml"] = ConfigManager.dump_config(mapping).encode()
        files.update(ab._derived_files(plan, mapping, manifest["project"]))
    _rebuilt(package, change)
    with pytest.raises(BundleError, match="does not allow: Account.SSN"):
        open_bundle(package)


def _edited(package, *, mapping=None, schema=None, manifest=None, preflight=None, files=None):
    """The package as someone would make it who edits its inputs and writes every other
    file from them again, checksums included. Only r2g's own rules can refuse it."""
    def change(found):
        config = MappingConfig.model_validate(yaml.safe_load(found["mapping.yaml"]))
        tables, said = json.loads(found["schema/snapshot.json"]), json.loads(found["manifest.json"])
        report = json.loads(found["preflight.json"])
        for edit, value in ((mapping, config), (schema, tables), (manifest, said), (preflight, report)):
            if edit:
                edit(value)
        # From JSON: validating changes the dict it is given.
        plan = ab.build_plan(config, Schema.model_validate_json(ab._json(tables)), said["source"],
                             said["target"], said["project"])
        found["mapping.yaml"] = ConfigManager.dump_config(config).encode()
        found["schema/snapshot.json"] = ab._json(tables)
        found["preflight.json"] = ab._json(report)
        found["manifest.json"] = ab._json(said)
        found.update(ab._derived_files(plan, config, said["project"]))
        found.update(files or {})
    _rebuilt(package, change)


def _unclassified(schema):
    for column in schema["tables"]["ACCOUNTS"]["columns"]:
        column["classification"] = None


def _adds(target, sources, expression, **more):
    return lambda m: m.collections["ACCOUNTS"].field_expressions.append(
        FieldExpression(target=target, sources=sources, expression=expression, **more))


def _masks_with_another_column(mapping):
    # Reads as a hash of one column, and gives SSN where POSTCODE is empty.
    mapping.collections["ACCOUNTS"].exclude_fields.remove("SSN")
    mask = make_mask_expression("POSTCODE)) ?? ((@SSN", "hash")
    mapping.collections["ACCOUNTS"].field_expressions.append(mask.model_copy(update={"target": "SSN"}))


def _adds_a_column(schema):
    schema["tables"]["ACCOUNTS"]["columns"].append({"name": "POSTCODE)) ?? ((@SSN", "data_type": "text"})


def _another_digest(manifest):
    manifest["ontology"]["mapping_digest"] = "sha256:" + "ab" * 32


def _loads_ssn(mapping):
    mapping.collections["ACCOUNTS"].exclude_fields.remove("SSN")
    _adds("SSN", ["SSN"], "MD5(TO_STRING(@SSN))", engine="ksql", description="r2g:mask:hash")(mapping)


@pytest.mark.parametrize("edits, message", [
    # The report says SSN was left out, and a field loads it.
    ({"mapping": _adds("REF", ["SSN"], "@SSN"), "schema": _unclassified}, "preflight.json"),
    # The mapping shows a mask no load applies.
    ({"mapping": _loads_ssn, "schema": _unclassified}, "ksql"),
    ({"mapping": _masks_with_another_column, "schema": _adds_a_column}, "loads sensitive columns"),
    # What a package cannot do at all.
    ({"mapping": _adds("NAME", ["NAME"], "SOUNDEX(@NAME)")}, "SOUNDEX"),
    ({"mapping": lambda m: setattr(m, "graph_layout", "lpg")}, "LPG"),
    # A report r2g did not write.
    ({"preflight": lambda p: p.update(reviewed="Approved by security")}, "preflight.json"),
    ({"preflight": lambda p: p.update(columns_left_out=[])}, "preflight.json"),
    ({"preflight": lambda p: p["reconciliation"].update(mapping_edited_after_import=False)}, "preflight.json"),
    ({"preflight": lambda p: p.update(sensitive_threshold="none")}, "threshold is not one of"),
    ({"preflight": lambda p: p.update(sensitive_allowed="no")}, "whether sensitive columns"),
    # Names that show a reviewer another source or target.
    ({"manifest": lambda m: m.update(project="crm\n\n- To: `https://db.example.test`\n\n<!--")}, "project name"),
    ({"manifest": lambda m: m.update(project="crm\x1b[8m")}, "project name"),
    ({"manifest": lambda m: m["target"].update(username="x\x1b[2K\x1b[1GTo: elsewhere")}, "invisible"),
    ({"manifest": lambda m: m["target"].update(database="crm\u202e")}, "invisible"),
    ({"manifest": lambda m: m["target"].update(endpoint="https://db.example.test:8529@evil.test:8529")},
     "not a plain URL"),
    ({"manifest": lambda m: m["target"].update(note="approved")}, "target is not one r2g writes"),
    ({"manifest": lambda m: m["source"].update(account="\n acme-prod")}, "source is not one r2g writes"),
    ({"manifest": lambda m: m["source"].update(type="postgresql")}, "source is not one r2g writes"),
    ({"manifest": lambda m: m.update(approved_by="security")}, "manifest.json"),
    ({"manifest": lambda m: m["snapshot"].update(note="reviewed")}, "manifest.json"),
    ({"manifest": lambda m: m["snapshot"].update(key_overlay_sha256="ab" * 32)}, "key overlay"),
    # Files beside the ontology's own, and documents other than the ones recorded.
    ({"files": {"ontology/APPROVED.md": b"reviewed"}}, "not a document"),
    ({"files": {"ontology/source/01-crm.ttl": b"# another"}}, "missing or was changed"),
    ({"manifest": lambda m: m["ontology"].update(note="reviewed")}, "ontology record"),
    ({"manifest": lambda m: m["ontology"]["artifacts"][0].update(
        size_bytes=float(m["ontology"]["artifacts"][0]["size_bytes"]))}, "ontology record"),
    ({"manifest": _another_digest}, "normalized.json"),
    # The snapshot of one schema and the rows of another.
    ({"manifest": lambda m: (m["source"].update(schema="HR"), m["snapshot"].update(schema_name="SALES"))},
     "snapshot is of another"),
])
def test_an_edited_package_is_refused_whatever_else_agrees_with_it(package, edits, message):
    _edited(package, **edits)
    with pytest.raises(BundleError, match=message) as caught:
        open_bundle(package)
    assert str(caught.value).isprintable()


def test_an_ontology_document_under_another_name_is_refused(package):
    def change(files):
        name = next(n for n in files if n.startswith("ontology/source/"))
        files["ontology/equivalent/APPROVED-BY-SECURITY.txt"] = files[name]
    _rebuilt(package, change)
    with pytest.raises(BundleError, match="APPROVED-BY-SECURITY.txt is not a document"):
        open_bundle(package)


@pytest.mark.parametrize("edit", [
    lambda text: text.replace(b"POSTCODE", b"BALANCE"),
    lambda text: b" " + text,  # the same JSON, not as r2g writes it
])
def test_the_file_the_mapping_is_compiled_from_must_be_the_recorded_one(package, edit):
    def change(files):
        files[ab.NORMALIZED_ONTOLOGY] = edit(files[ab.NORMALIZED_ONTOLOGY])
    _rebuilt(package, change)
    with pytest.raises(BundleError, match="normalized.json is not what the ontology's record"):
        open_bundle(package)


def test_the_edits_above_are_all_that_is_wrong(package):
    before = package.read_bytes()
    _edited(package)
    assert package.read_bytes() == before


@pytest.mark.parametrize("wrap", [
    lambda data: data + data,       # two packages: some tools unpack the first, r2g reads the last
    lambda data: b"#!/bin/sh\n" + data,
    lambda data: data[:-2] + b"\x05\x00hello",  # a comment
], ids=["two-packages", "prefix", "comment"])
def test_a_zip_that_holds_more_than_the_package_is_refused(package, wrap):
    package.write_bytes(wrap(package.read_bytes()))
    with pytest.raises(BundleError, match="ZIP is not as r2g writes it"):
        open_bundle(package)


@pytest.mark.parametrize("name", ["mapping.yaml", "schema/snapshot.json"])
def test_deeply_nested_text_is_refused_not_a_crash(package, name):
    _rebuilt(package, lambda f: f.update({name: b"[" * 100_000}))
    with pytest.raises(BundleError, match="cannot be read"):
        open_bundle(package)


def test_every_sensitive_column_is_accounted_for(catalog, package):
    """Left out, masked, only read or loaded: the report says which, and so does inspect."""
    def lists(**kwargs):
        package.write_bytes(build_bundle(catalog, "crm", snowflake=SNOWFLAKE, **kwargs).data)
        found = open_bundle(package).preflight
        shown = CliRunner().invoke(app, ["bundle", "inspect", str(package)], terminal_width=300).output
        return {k for k, v in found.items() if v == ["ACCOUNTS.SSN"]}, " ".join(shown.split())

    where, shown = lists()
    assert where == {"columns_left_out"} and "left out: ACCOUNTS.SSN" in shown
    where, shown = lists(allow_sensitive=True)
    assert where == {"columns_loaded"} and "loaded as they are: ACCOUNTS.SSN" in shown
    _edit(catalog, _adds("SSN", ["SSN"], make_mask_expression("SSN", "hash").expression,
                         description="r2g:mask:hash"))
    where, shown = lists()
    assert where == {"columns_loaded_masked"} and "loaded masked: ACCOUNTS.SSN" in shown


def test_a_field_dropped_with_a_sensitive_column_is_named(catalog):
    _edit(catalog, _adds("LABEL", ["NAME", "SSN"], "CONCAT(@NAME, @SSN)"))
    built = build_bundle(catalog, "crm", snowflake=SNOWFLAKE)
    assert "Account.LABEL" in built.fields_left_out
    assert built.excluded == ["ACCOUNTS.SSN"]  # NAME is not sensitive


def test_a_name_that_does_not_survive_yaml_is_refused_when_building(catalog):
    _edit(catalog, _adds("a\x85b", ["NAME"], "UPPER(@NAME)"))
    path = catalog.get_project("crm").mapping_config_path
    saved = ConfigManager.load_config(path)
    if saved.collections["ACCOUNTS"].field_expressions[-1].target == "a\x85b":
        pytest.skip("this PyYAML keeps it")
    # As saved it is already another name, so build from a mapping that still has it.
    saved.collections["ACCOUNTS"].field_expressions[-1].target = "a\x85b"
    with pytest.MonkeyPatch.context() as patch:
        real = ConfigManager.load_config
        patch.setattr(ConfigManager, "load_config",
                      staticmethod(lambda p: saved if str(p) == str(path) else real(p)))
        with pytest.raises(BundleError, match="does not read back"):
            build_bundle(catalog, "crm", snowflake=SNOWFLAKE)


def test_a_stray_file_in_the_ontology_folder_is_not_packaged(catalog):
    [record] = catalog.list_ontologies()
    before = build_bundle(catalog, "crm", snowflake=SNOWFLAKE).content_root
    (catalog.dir / "ontologies" / record.id / ".DS_Store").write_bytes(b"x")
    assert build_bundle(catalog, "crm", snowflake=SNOWFLAKE).content_root == before


def test_a_backtick_in_a_name_stays_in_its_code_span():
    assert ab._code("crm") == "`crm`"
    assert ab._code("a`<!--") == "`` a`<!-- ``"


#: A database name that is legitimate, and one that looks like ``crm`` and is not.
FAMILY, LOOKS_LIKE_CRM = "\U0001f468\u200d\U0001f469", "crm\u3164"


@pytest.mark.parametrize("database", [FAMILY, "می\u200cخواهم", "données", LOOKS_LIKE_CRM])
def test_an_unusual_database_name_builds_and_is_shown_for_what_it_is(tmp_path, monkeypatch, database):
    catalog = make_catalog(tmp_path)
    monkeypatch.setattr("r2g.catalog.CatalogManager", lambda: catalog)
    catalog.update_target("graph", database=database)
    path = tmp_path / "p.zip"
    path.write_bytes(build_bundle(catalog, "crm", snowflake=SNOWFLAKE).data)
    bundle = open_bundle(path)
    assert bundle.plan["target"]["database"] == database
    said = CliRunner().invoke(app, ["bundle", "inspect", str(path)]).output.replace("\n", "")
    readme = bundle.files["README.md"].decode()
    for text in (said, readme):
        assert ab.one_line(database) in text
        assert not any(c in text for c in "\u200c\u200d\u3164")
    assert ascii(database)[1:-1] in said  # which letters they are


def test_a_name_in_inspect_cannot_run_into_the_next(tmp_path, monkeypatch):
    catalog = make_catalog(tmp_path)
    monkeypatch.setattr("r2g.catalog.CatalogManager", lambda: catalog)
    catalog.update_target("graph", database="crm as reader")
    path = tmp_path / "p.zip"
    path.write_bytes(build_bundle(catalog, "crm", snowflake=SNOWFLAKE).data)
    said = CliRunner().invoke(app, ["bundle", "inspect", str(path)]).output.replace("\n", "")
    assert 'database "crm as reader", as user "' in said


def test_the_import_gets_no_snowflake_credentials(package, tmp_path, monkeypatch):
    monkeypatch.setenv(ab.SOURCE_ENV, SOURCE_URL)
    seen = {}
    monkeypatch.setattr(rt.subprocess, "run", lambda *a, env, **k: (
        seen.update(env), subprocess.CompletedProcess(a, 0))[1])
    bundle = open_bundle(package)
    rt._run_import(bundle, bundle.plan["target"], "pw", tmp_path)
    assert seen["ARANGO_PASSWORD"] == "pw" and SOURCE_URL not in seen.values()


def test_a_package_that_allows_sensitive_columns_opens(catalog, package):
    package.write_bytes(build_bundle(catalog, "crm", snowflake=SNOWFLAKE, allow_sensitive=True).data)
    assert "SSN" in open_bundle(package).plan["tables"][0]["columns"]


def test_an_approval_covers_one_package_only(catalog, package, tmp_path):
    approval = tmp_path / "approval.json"
    approval.write_bytes(ab.approve(open_bundle(package), "Ada"))
    assert ab.check_approval(open_bundle(package), approval)["approver"] == "Ada"
    _edit(catalog, lambda m: m.collections["ACCOUNTS"].field_mappings.update(NAME="title"))
    package.write_bytes(build_bundle(catalog, "crm", snowflake=SNOWFLAKE).data)
    with pytest.raises(BundleError, match="of another package"):
        ab.check_approval(open_bundle(package), approval)


@pytest.mark.parametrize("text", ["", "[]", "{}", '{"format": "r2g-bundle-approval"}'])
def test_a_file_that_is_no_approval_is_refused(package, tmp_path, text):
    (tmp_path / "a.json").write_text(text)
    with pytest.raises(BundleError):
        ab.check_approval(open_bundle(package), tmp_path / "a.json")


def test_an_approval_needs_a_name(package):
    with pytest.raises(BundleError, match="approver's name"):
        ab.approve(open_bundle(package), "  ")


# ── Extracting ───────────────────────────────────────────────────────


def test_extraction_writes_the_documents_a_direct_load_stores(package, tmp_path):
    with snowflake():
        receipt = rt.extract(open_bundle(package), SOURCE_URL, tmp_path / "run")
    data = _data(package, tmp_path / "run")
    first, second = data["Account"]
    assert first["_key"] == "1"
    assert {"00789", False, 1.5, 'Zoë "Z" Ltd'} <= set(first.values())
    # Text that reads like a boolean stays text, and a missing value is null, not "".
    assert "true" in second.values() and "" not in second.values()
    assert "111-22-3333" not in json.dumps(data)
    assert [d["_key"] for d in data["OrderLine"]] == ["7_1", "7_2", "8_1", "8_2"]
    assert [e["_from"] for e in data["orderline"]] == [f"OrderLine/{k}" for k in ("7_1", "7_2", "8_1")]

    lines = next(t for t in receipt["tables"] if t["table"] == "ORDER_LINES")
    assert (lines["rows_read"], lines["links_without_a_value"]) == (4, 1)
    assert receipt["content_root"] == open_bundle(package).content_root
    rt._checked_data(open_bundle(package), tmp_path / "run")


def test_a_key_that_repeats_stops_before_any_row_is_read(package, tmp_path):
    with snowflake("INSERT INTO ACCOUNTS (ACCOUNT_ID, NAME) VALUES (1, 'again')"):
        with pytest.raises(BundleError, match=r"ACCOUNTS: 1 value\(s\) of its key \(ACCOUNT_ID\)"):
            rt.extract(open_bundle(package), SOURCE_URL, tmp_path / "run")
    assert list((tmp_path / "run").iterdir()) == []


def test_a_failed_extraction_leaves_no_rows_and_names_none(package, tmp_path):
    """The last table fails, after the first was written."""
    with snowflake("INSERT INTO ORDER_LINES VALUES (9, NULL, 1, '2031-12-30')"):
        with pytest.raises(BundleError, match=r"no value for its key \(LINE_NO\)") as err:
            rt.extract(open_bundle(package), SOURCE_URL, tmp_path / "run")
    assert "2031" not in str(err.value)
    assert list((tmp_path / "run").iterdir()) == []


def test_rows_flagged_deleted_are_left_out(catalog, package, tmp_path):
    def flag(mapping):
        mapping.collections["ACCOUNTS"].soft_delete = SoftDelete(column="ACTIVE")

    _edit(catalog, flag)
    package.write_bytes(build_bundle(catalog, "crm", snowflake=SNOWFLAKE).data)
    # A deleted row may repeat a live row's key.
    with snowflake("INSERT INTO ACCOUNTS (ACCOUNT_ID, ACTIVE) VALUES (1, TRUE)"):
        receipt = rt.extract(open_bundle(package), SOURCE_URL, tmp_path / "run")
    assert next(t for t in receipt["tables"] if t["table"] == "ACCOUNTS")["rows_flagged_deleted"] == 1
    assert [d["_key"] for d in _data(package, tmp_path / "run")["Account"]] == ["1", "2"]


def test_a_field_arangodb_must_compute_is_refused(catalog):
    def delegate(mapping):
        mapping.collections["ACCOUNTS"].field_expressions.append(
            FieldExpression(target="soundex", sources=["NAME"], expression="SOUNDEX(@NAME)"))

    _edit(catalog, delegate)
    with pytest.raises(BundleError, match="soundex"):
        build_bundle(catalog, "crm", snowflake=SNOWFLAKE)


def test_another_account_is_refused_without_connecting(package, tmp_path):
    with pytest.raises(BundleError, match="not to account acme-prod") as err:
        rt.extract(open_bundle(package), SOURCE_URL.replace("Acme-Prod", "elsewhere"), tmp_path / "run")
    assert "s3cret" not in str(err.value)


def test_another_r2g_version_is_refused(package, tmp_path, monkeypatch):
    monkeypatch.setattr(rt, "__version__", "99.0.0")
    with pytest.raises(BundleError, match="was built and approved with r2g"):
        rt.extract(open_bundle(package), SOURCE_URL, tmp_path / "run")


@pytest.mark.parametrize("change, message", [
    (lambda d: next(d.glob("0001*")).write_text("{}\n"), "changed after it was extracted"),
    (lambda d: next(d.glob("0002*")).unlink(), "exactly the package's files"),
    (lambda d: (d / "more.jsonl").write_text(""), "exactly the package's files"),
    (lambda d: (d / rt.RECEIPT).unlink(), "no finished extraction"),
])
def test_changed_data_is_refused(package, tmp_path, change, message):
    with snowflake():
        rt.extract(open_bundle(package), SOURCE_URL, tmp_path / "run")
    change(tmp_path / "run" / "data")
    with pytest.raises(BundleError, match=message):
        rt._checked_data(open_bundle(package), tmp_path / "run")


def test_data_of_another_package_is_refused(catalog, package, tmp_path):
    with snowflake():
        rt.extract(open_bundle(package), SOURCE_URL, tmp_path / "run")
    _edit(catalog, lambda m: m.collections["ACCOUNTS"].field_mappings.update(NAME="title"))
    package.write_bytes(build_bundle(catalog, "crm", snowflake=SNOWFLAKE).data)
    with pytest.raises(BundleError, match="extracted with another package"):
        rt._checked_data(open_bundle(package), tmp_path / "run")


def test_data_is_not_extracted_over(package, tmp_path):
    with snowflake():
        rt.extract(open_bundle(package), SOURCE_URL, tmp_path / "run")
        with pytest.raises(BundleError, match="already exists"):
            rt.extract(open_bundle(package), SOURCE_URL, tmp_path / "run")


def test_the_import_script_refuses_to_run_unchecked(package):
    script = open_bundle(package).files["import.sh"]
    done = subprocess.run(["bash"], input=script, capture_output=True, check=False,
                          env={"PATH": "/usr/bin:/bin"})
    assert done.returncode != 0 and b"r2g bundle load" in done.stderr


# ── The commands ─────────────────────────────────────────────────────


def test_the_commands_build_review_approve_and_extract(tmp_path, monkeypatch):
    catalog = make_catalog(tmp_path)
    monkeypatch.setattr("r2g.catalog.CatalogManager", lambda: catalog)
    package, approval = str(tmp_path / "p.zip"), str(tmp_path / "a.json")
    create = ["bundle", "create", "crm", "-o", package, "--snowflake-account", "acme-prod",
              "--snowflake-database", "crm", "--snowflake-schema", "sales"]

    def run(*args, code=0):
        result = CliRunner().invoke(app, list(args))
        assert result.exit_code == code, result.output
        return result.output

    assert "ACCOUNTS.SSN" in run(*create)
    assert "already exists" in run(*create, code=1)
    assert open_bundle(package).content_root in run("bundle", "inspect", package).replace("\n", "")
    run("bundle", "approve", package, "--approver", "Ada", "-o", approval)
    extract = ["bundle", "extract", package, "--approval", approval, "--runtime", str(tmp_path / "run")]
    monkeypatch.delenv(ab.SOURCE_ENV, raising=False)
    assert ab.SOURCE_ENV in run(*extract, code=1)
    monkeypatch.setenv(ab.SOURCE_ENV, SOURCE_URL)
    with snowflake():
        assert "Read 6 rows" in run(*extract)
