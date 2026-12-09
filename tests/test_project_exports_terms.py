"""#54 G1: the ontology terms saved in the Studio beside what the exports carry.

The Studio saves a term per table, column and relationship (P14.8). R2RML carries IRIs, so
its rows are compared; CSI carries names only, so its rows show the Studio IRI beside the
CSI name and are never compared. Rows are paired by physical identity, never by name, and
nothing is compared for exports the existing receipt checks do not vouch for.
"""

from __future__ import annotations

from typing import Any

import test_project_exports as exports
from fastapi.testclient import TestClient

from r2g import project_exports
from r2g.catalog import CatalogManager
from r2g.config import ConfigManager

# The catalog and Studio fixtures #54's own tests use, so both read the same project.
shop, api = exports.shop, exports.api
_reset_structlog, _log_to_stderr_uncached = exports._reset_structlog, exports._log_to_stderr_uncached

BASE = "urn:arango-sparql:concept#"
PERSON = "https://schema.org/Person"
ORDER = "https://schema.org/Order"
CUSTOMER = "https://schema.org/customer"
PLACED = "https://ex.org/shop#placed"


def _collections(**terms: dict[str, Any]) -> dict[str, Any]:
    return {t: {"source_table": t, "target_collection": t, **terms.get(t, {})}
            for t in ("users", "orders")}


def _save(catalog: CatalogManager, **changes: Any) -> None:
    ConfigManager.save_config(exports._shop_mapping(**changes), exports._mapping_path(catalog))


def _edge(**changes: Any) -> list[dict[str, Any]]:
    return [{"edge_collection": "placed", "from_collection": "orders", "to_collection": "users",
             "from_field": "user_id", "to_field": "id", **changes}]


def _parity(api: TestClient) -> dict[str, Any]:
    return exports._read(api)["term_parity"]


def _row(parity: dict[str, Any], kind: str, collection: str | None = None,
         column: str | None = None) -> dict[str, Any]:
    found = [r for r in parity["rows"] if r["kind"] == kind and r["column"] == column
             and (kind == "relationship" or r["collection"] == collection)]
    assert len(found) == 1, parity["rows"]
    return found[0]


def _export_with(catalog: CatalogManager, **changes: Any) -> None:
    _save(catalog, **changes)
    exports._export_both()


class TestR2RMLIsCompared:
    def test_a_selected_term_equal_to_the_exported_iri_matches(self, shop, api):
        _export_with(shop, collections=_collections(users={"term": f"{BASE}User"}))
        row = _row(_parity(api), "class", "users")
        assert row["studio_term"] == f"{BASE}User"
        assert row["r2rml"] == {"status": "match", "reason": None,
                                "exported_term": f"{BASE}User", "table": "users"}

    def test_a_different_iri_is_a_mismatch_showing_both(self, shop, api):
        _export_with(shop, collections=_collections(users={"term": PERSON}))
        row = _row(_parity(api), "class", "users")
        assert row["r2rml"]["status"] == "mismatch"
        assert (row["studio_term"], row["r2rml"]["exported_term"]) == (PERSON, f"{BASE}User")

    def test_no_selected_term_is_missing_studio_term_on_both_sides(self, shop, api):
        exports._export_both()
        row = _row(_parity(api), "class", "orders")
        assert row["studio_term"] is None
        assert row["r2rml"]["status"] == row["csi"]["status"] == "missing_studio_term"
        assert row["r2rml"]["exported_term"] == f"{BASE}Order"

    def test_a_term_on_a_column_the_export_leaves_out_is_missing_export_term(self, shop, api):
        _export_with(shop, collections=_collections(orders={
            "exclude_fields": ["user_id"], "field_terms": {"user_id": CUSTOMER}}))
        row = _row(_parity(api), "property", "orders", "user_id")
        assert row["r2rml"] == {"status": "missing_export_term", "reason": "unpaired",
                                "exported_term": None, "table": "orders"}

    def test_every_table_and_column_gets_its_own_row(self, shop, api):
        _export_with(shop, collections=_collections(
            users={"term": PERSON}, orders={"term": ORDER, "field_terms": {"user_id": CUSTOMER}}))
        parity = _parity(api)
        assert [(r["kind"], r["collection"], r["column"]) for r in parity["rows"]] == [
            ("class", "users", None), ("property", "users", "id"),
            ("class", "orders", None), ("property", "orders", "id"),
            ("property", "orders", "user_id"), ("relationship", None, None)]
        column = _row(parity, "property", "orders", "user_id")
        assert column["r2rml"]["exported_term"] == f"{BASE}userId"
        assert column["r2rml"]["status"] == "mismatch"
        assert _row(parity, "property", "orders", "id")["r2rml"]["status"] == "missing_studio_term"
        assert parity["status"] == "comparable" and parity["concept_base"] == BASE


class TestRelationships:
    def test_an_edge_term_is_compared_with_its_join_predicate(self, shop, api):
        _export_with(shop, edges=_edge(term=PLACED))
        row = _row(_parity(api), "relationship")
        assert row["edge_collection"] == "placed" and row["studio_term"] == PLACED
        assert row["r2rml"] == {"status": "mismatch", "reason": None,
                                "exported_term": f"{BASE}placed", "table": "orders"}
        assert row["csi"] == {"status": "not_comparable_for_csi", "reason": None,
                              "name": "placed", "field": "placed"}

    def test_an_edge_term_equal_to_its_join_predicate_matches(self, shop, api):
        _export_with(shop, edges=_edge(term=f"{BASE}placed"))
        assert _row(_parity(api), "relationship")["r2rml"]["status"] == "match"


class TestCSIIsShownNotCompared:
    def test_a_csi_name_sits_beside_the_studio_iri_and_is_never_an_iri(self, shop, api):
        _export_with(shop, collections=_collections(
            users={"term": PERSON},
            orders={"field_terms": {"user_id": CUSTOMER}}))
        parity = _parity(api)
        for row in parity["rows"]:
            assert row["csi"]["status"] in ("not_comparable_for_csi", "missing_studio_term")
            assert "exported_term" not in row["csi"]
        column = _row(parity, "property", "orders", "user_id")
        assert column["csi"] == {"status": "not_comparable_for_csi", "reason": None,
                                 "name": "userId", "field": "user_id"}

    def test_a_csi_name_equal_to_the_terms_local_name_is_still_not_a_match(self, shop, api):
        _export_with(shop, collections=_collections(users={"term": "https://ex.org/User"}))
        row = _row(_parity(api), "class", "users")
        assert row["csi"]["name"] == "User"
        assert row["csi"]["status"] == "not_comparable_for_csi"


class TestAlignment:
    def test_rows_pair_by_physical_identity_not_by_name(self, shop, api):
        # The column is renamed in the store; the pairing follows the source column and the
        # stored field, so the term stays on the column it was selected for.
        _export_with(shop, collections=_collections(orders={
            "field_mappings": {"user_id": "buyer"}, "field_terms": {"user_id": CUSTOMER}}))
        row = _row(_parity(api), "property", "orders", "user_id")
        assert row["r2rml"]["exported_term"] == f"{BASE}buyer"
        assert (row["csi"]["name"], row["csi"]["field"]) == ("buyer", "buyer")

    def test_a_table_mapped_twice_is_not_guessed(self, shop, api):
        collections = {**_collections(users={"term": PERSON}),
                       "people": {"source_table": "users", "target_collection": "people"}}
        _export_with(shop, collections=collections, edges=_edge(to_target_collection="users",
                                                                term=PLACED))
        parity = _parity(api)
        users = _row(parity, "class", "users")
        assert users["r2rml"] == {"status": "not_comparable", "reason": "ambiguous_alignment",
                                  "exported_term": None, "table": None}
        assert users["csi"]["name"] == "User"   # one CSI entity per collection: unambiguous
        relationship = _row(parity, "relationship")
        assert relationship["r2rml"]["status"] == "not_comparable"
        assert relationship["r2rml"]["reason"] == "ambiguous_alignment"


class TestOnlyVerifiedExportsAreCompared:
    def _all_unverified(self, parity: dict[str, Any]) -> None:
        assert parity["status"] == "not_comparable" and parity["concept_base"] is None
        assert parity["rows"], "the Studio's terms are still listed"
        for row in parity["rows"]:
            assert row["r2rml"]["status"] == row["csi"]["status"] == "not_comparable"
            assert row["r2rml"]["exported_term"] is None and row["csi"]["name"] is None

    def test_a_mapping_saved_after_the_export_is_not_compared(self, shop, api):
        exports._export_both()
        _save(shop, collections=_collections(users={"term": PERSON}))
        parity = _parity(api)
        self._all_unverified(parity)
        assert parity["reason"] == "mapping_changed"
        assert _row(parity, "class", "users")["studio_term"] == PERSON

    def test_exports_from_different_inputs_are_not_compared(self, shop, api):
        assert exports._project("csi").exit_code == 0
        _save(shop, collections=_collections(users={"term": PERSON}))
        assert exports._project("r2rml").exit_code == 0
        parity = _parity(api)
        self._all_unverified(parity)
        assert parity["reason"] == "the exports came from different inputs"

    def test_an_export_without_its_receipt_is_not_compared(self, shop, api):
        _export_with(shop, collections=_collections(users={"term": PERSON}))
        (exports._files(shop) / project_exports.ARTIFACTS["r2rml"][1]).unlink()
        parity = _parity(api)
        self._all_unverified(parity)
        assert parity["reason"] == "an export is not verified"

    def test_a_schema_captured_after_the_export_is_not_compared(self, shop, api):
        _export_with(shop, collections=_collections(users={"term": PERSON}))
        shop.create_snapshot("src", exports._shop_schema("email"))
        parity = _parity(api)
        self._all_unverified(parity)
        assert parity["reason"] == "schema_changed"
        assert _row(parity, "class", "users")["studio_term"] == PERSON

    def test_a_schema_captured_between_the_receipt_check_and_the_read_is_not_compared(
            self, shop, monkeypatch):
        _export_with(shop, collections=_collections(users={"term": PERSON}))
        latest = shop.get_latest_snapshot
        calls: list[str] = []

        def snapshot_then_newer(source: str) -> Any:
            calls.append(source)
            found = latest(source)
            if len(calls) > 1:  # the parity read sees a schema the receipts do not name
                found.schema_data = exports._shop_schema("email")
            return found

        monkeypatch.setattr(shop, "get_latest_snapshot", snapshot_then_newer)
        parity = project_exports.read_project_exports(shop, shop.get_project("shop"))["term_parity"]
        assert len(calls) == 2
        self._all_unverified(parity)
        assert parity["reason"] == "schema_changed"

    def test_a_mapping_saved_between_the_receipt_check_and_the_read_is_not_compared(
            self, shop, monkeypatch):
        _export_with(shop, collections=_collections(users={"term": PERSON}))
        read = project_exports._read_mapping
        monkeypatch.setattr(project_exports, "_read_mapping",
                            lambda path: (read(path)[0], "0" * 64))
        parity = project_exports.read_project_exports(shop, shop.get_project("shop"))["term_parity"]
        self._all_unverified(parity)
        assert parity["reason"] == "mapping_changed"

    def test_an_unreadable_mapping_is_unavailable_not_an_error(self, shop, api):
        exports._export_both()
        exports._mapping_path(shop).write_text("collections: [", encoding="utf-8")
        assert _parity(api) == {"status": "unavailable", "reason": "mapping_unreadable",
                                "concept_base": None, "rows": []}

    def test_no_exports_still_lists_the_studio_terms(self, shop, api):
        _save(shop, collections=_collections(users={"term": PERSON}))
        parity = _parity(api)
        self._all_unverified(parity)
        assert _row(parity, "class", "users")["studio_term"] == PERSON


class TestTheReadStaysAsItWas:
    def test_terms_come_from_the_saved_mapping_file(self, shop, api):
        _export_with(shop, collections=_collections(users={"term": PERSON}))
        reopened = ConfigManager.load_config(exports._mapping_path(shop))
        assert reopened.collections["users"].term == PERSON
        assert _row(_parity(api), "class", "users")["studio_term"] == PERSON

    def test_reading_writes_nothing_and_regenerates_nothing(self, shop, api):
        _export_with(shop, collections=_collections(users={"term": PERSON}))
        directory = exports._files(shop)
        before = {p.name: (p.read_bytes(), p.stat().st_mtime_ns) for p in directory.iterdir()}
        _parity(api)
        assert {p.name: (p.read_bytes(), p.stat().st_mtime_ns)
                for p in directory.iterdir()} == before

    def test_another_projects_terms_never_appear(self, shop, api, tmp_path):
        other = tmp_path / "other.yaml"
        ConfigManager.save_config(exports._shop_mapping(
            collections=_collections(users={"term": "https://ex.org/other#Secret"})), other)
        shop.create_project("other", "src", str(other))
        exports._export_both()
        terms = {r["studio_term"] for r in _parity(api)["rows"]}
        assert "https://ex.org/other#Secret" not in terms

    def test_the_response_only_gains_term_parity(self, shop, api):
        exports._export_both()
        body = exports._read(api)
        assert set(body) == {"project", "state", "same_inputs", "same_curated_labels", "current",
                             "csi", "r2rml", "comparison", "term_parity"}
        assert body["state"] == "complete" and body["comparison"]["status"] == "comparable"


class TestTheViewer:
    """The Studio's viewer, run under node on what the API really returns."""

    def test_it_shows_selected_and_exported_terms_apart_with_text_statuses(self, shop, api):
        _export_with(shop, collections=_collections(users={"term": f"{BASE}User"},
                                                    orders={"term": ORDER}))
        html = exports._rendered(exports._read(api))
        assert "Selected in the Studio" in html and "Exported in R2RML" in html
        assert f'<code title="{ORDER}">{ORDER}</code>' in html   # the full IRI, also as a tooltip
        assert "✓</span> Match" in html and "✗</span> Mismatch" in html
        assert "No term selected" in html and "CSI has no IRI" in html
        assert "<code>Order</code> <span class=\"exports-note\">field</span>" in html
        assert "not the terms selected in the Studio" in html

    def test_unverified_exports_say_so_and_still_list_the_terms(self, shop, api):
        exports._export_both()
        _save(shop, collections=_collections(users={"term": PERSON}))
        html = exports._rendered(exports._read(api))
        assert "Not compared: The mapping changed after this export." in html
        assert "unverified against the exports" in html and PERSON in html
        assert "Mismatch" not in html and "✓</span> Match" not in html

    def test_an_ambiguous_pairing_explains_itself(self, shop, api):
        collections = {**_collections(users={"term": PERSON}),
                       "people": {"source_table": "users", "target_collection": "people"}}
        _export_with(shop, collections=collections, edges=_edge(to_target_collection="users"))
        html = exports._rendered(exports._read(api))
        assert "More than one exported element could pair with it" in html

    def test_an_unreadable_mapping_is_named_not_hidden(self, shop, api):
        exports._export_both()
        exports._mapping_path(shop).write_text("collections: [", encoding="utf-8")
        assert "The saved mapping cannot be read." in exports._rendered(exports._read(api))

    def test_iris_are_escaped(self, shop, api):
        _export_with(shop, collections=_collections(users={"term": "https://ex.org/t?a=1&b=2"}))
        html = exports._rendered(exports._read(api))
        assert "a=1&amp;b=2" in html and "a=1&b=2" not in html
