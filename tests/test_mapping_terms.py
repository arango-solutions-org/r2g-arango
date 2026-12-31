"""P14.8: a mapping element names the ontology term it stands for.

A table names a class, a column or relationship a property, each an IRI from the project
ontology. The terms are optional and kept in the mapping file. Under a control plane a save
that names a new term is checked against the project ontology, read from AOE with the
user's context; without one nothing reads them. Each refusal has a positive control.
"""

from __future__ import annotations

import json
import re
import shutil
import subprocess
from html import unescape
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock

import pytest
import yaml
from fastapi.testclient import TestClient
from pydantic import ValidationError

from r2g import control_plane
from r2g.catalog import CatalogManager
from r2g.config import ConfigManager
from r2g.types import CollectionMapping, EdgeDefinition, MappingConfig
from r2g.ui.server import create_app

TOKEN = "context-for-equity"
BOOK = "https://ex.org/lending#Book"
AUTHOR = "https://ex.org/lending#Author"
TITLE = "https://ex.org/lending#title"
WROTE = "https://ex.org/lending#wrote"
ONTOLOGY = {"ontology_id": "lending", "version": "working", "problem": None,
            "classes": [{"uri": BOOK, "label": "Book"}, {"uri": AUTHOR, "label": "Author"}],
            "properties": [{"uri": TITLE, "label": "title"}, {"uri": WROTE, "label": "wrote"}]}
STATIC = Path(__file__).resolve().parents[1] / "src" / "r2g" / "ui" / "static"


def mapping(**collection: Any) -> dict[str, Any]:
    books = {"source_table": "books", "target_collection": "books", **collection}
    return {"collections": {"books": books,
                            "authors": {"source_table": "authors", "target_collection": "authors"}},
            "edges": [{"edge_collection": "wrote", "from_collection": "books",
                       "to_collection": "authors", "from_field": "author_id", "to_field": "id"}]}


class TestTheMappingFile:
    def test_a_mapping_without_terms_is_written_as_before(self):
        dumped = MappingConfig.model_validate(mapping()).model_dump()
        assert "term" not in dumped["collections"]["books"]
        assert "field_terms" not in dumped["collections"]["books"]
        assert "term" not in dumped["edges"][0]

    def test_terms_round_trip_through_the_yaml_file(self, tmp_path):
        body = mapping(term=BOOK, field_terms={"title": TITLE})
        body["edges"][0]["term"] = WROTE
        path = tmp_path / "mapping.yaml"
        ConfigManager.save_config(MappingConfig.model_validate(body), path)
        on_disk = yaml.safe_load(path.read_text())
        assert on_disk["collections"]["books"]["term"] == BOOK
        assert on_disk["collections"]["books"]["field_terms"] == {"title": TITLE}
        assert on_disk["edges"][0]["term"] == WROTE
        loaded = ConfigManager.load_config(path)
        assert loaded.collections["books"].term == BOOK and loaded.edges[0].term == WROTE

    def test_a_term_must_be_an_absolute_iri(self):
        with pytest.raises(ValidationError, match="absolute IRI"):
            CollectionMapping(source_table="books", target_collection="books", term="Book")
        with pytest.raises(ValidationError, match="absolute IRI"):
            CollectionMapping(source_table="books", target_collection="books",
                              field_terms={"title": "has title"})
        with pytest.raises(ValidationError, match="absolute IRI"):
            EdgeDefinition(edge_collection="wrote", from_collection="books",
                           to_collection="authors", from_field="author_id", to_field="id",
                           term="wrote by")
        # Positive control: an IRI is kept, trimmed; a blank one is no term at all.
        coll = CollectionMapping(source_table="books", target_collection="books",
                                 term=f" {BOOK} ", field_terms={"title": TITLE, "isbn": " "})
        assert coll.term == BOOK and coll.field_terms == {"title": TITLE}


class TestWhichTermsAreChecked:
    def test_only_a_term_that_is_new_or_changed_where_it_is_named(self):
        saved = MappingConfig.model_validate(mapping(term="https://ex.org/gone#Book"))
        new = MappingConfig.model_validate(mapping(term="https://ex.org/gone#Book",
                                                   field_terms={"title": "https://ex.org/x"}))
        # The saved class is no longer in the ontology, but it is not checked again.
        assert control_plane.unknown_terms(saved, new, ONTOLOGY) == [
            "collections/books/title: https://ex.org/x is not a property of lending"]

    def test_a_table_needs_a_class_and_a_column_or_relationship_a_property(self):
        body = mapping(term=TITLE, field_terms={"title": BOOK})
        body["edges"][0]["term"] = AUTHOR
        unknown = control_plane.unknown_terms(None, MappingConfig.model_validate(body), ONTOLOGY)
        assert unknown == [
            f"collections/books: {TITLE} is not a class of lending",
            f"collections/books/title: {BOOK} is not a property of lending",
            f"edges/wrote(books.author_id -> authors.id): {AUTHOR} is not a property of lending",
        ]
        # Positive control: the right kinds are accepted.
        body = mapping(term=BOOK, field_terms={"title": TITLE})
        body["edges"][0]["term"] = WROTE
        assert control_plane.unknown_terms(None, MappingConfig.model_validate(body),
                                           ONTOLOGY) == []


    def test_a_term_on_one_of_two_same_named_relationships_is_still_checked(self):
        """Two foreign keys can share an edge collection; each keeps its own term."""
        def wrote(from_field: str, term: str) -> dict[str, Any]:
            return {"edge_collection": "wrote", "from_collection": "books",
                    "to_collection": "authors", "from_field": from_field, "to_field": "id",
                    "term": term}

        saved = MappingConfig.model_validate({**mapping(), "edges": [wrote("author_id", WROTE)]})
        unknown = "https://ex.org/x#unknown"
        new = MappingConfig.model_validate(
            {**mapping(), "edges": [wrote("co_author_id", unknown), wrote("author_id", WROTE)]})
        assert [e.edge_collection for e in new.edges] == ["wrote", "wrote"]
        assert control_plane.unknown_terms(saved, new, ONTOLOGY) == [
            f"edges/wrote(books.co_author_id -> authors.id): {unknown} is not a property of lending"]
        # Even the same foreign key twice: the unknown term is new there, so it is checked.
        twice = MappingConfig.model_validate(
            {**mapping(), "edges": [wrote("author_id", unknown), wrote("author_id", WROTE)]})
        assert control_plane.unknown_terms(saved, twice, ONTOLOGY) == [
            f"edges/wrote(books.author_id -> authors.id): {unknown} is not a property of lending"]


class FakeControlPlane:
    def verify(self, token: str) -> control_plane.Identity:
        if token != TOKEN:
            raise control_plane.ContextRejected("bad signature")
        return control_plane.Identity("pj@example.com", ("analyst",), "local", "library",
                                      ("lending", "working"), token=token)

    def project(self, identity: control_plane.Identity) -> control_plane.Project:
        return control_plane.Project("library", "Library", "library-catalog")

    def decide(self, identity, action, term):  # tests/test_governed_changes.py covers this
        return control_plane.Decision("permitted", "permitted by rule 'all'", 1)

    def record(self, token, entry):
        pass


@pytest.fixture
def catalog_dir(tmp_path: Path) -> Path:
    catalog = CatalogManager(tmp_path)
    catalog.add_source("src", "csv", str(tmp_path))
    (tmp_path / "library-catalog.yaml").write_text(yaml.safe_dump(mapping()))
    catalog.create_project("library-catalog", "src", str(tmp_path / "library-catalog.yaml"), arango_database="graphdb")
    return tmp_path


@pytest.fixture
def governed(catalog_dir: Path, monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setenv("CONTROL_PLANE_URL", "http://cp.test/api")
    monkeypatch.setenv("R2G_TENANT", "local")
    control_plane.set_instance(FakeControlPlane())
    reads: list[str] = []

    def ontology_terms(identity: control_plane.Identity, **_: Any) -> dict[str, Any]:
        reads.append(identity.token)
        return ontology_terms.answer

    ontology_terms.answer = ONTOLOGY  # type: ignore[attr-defined]
    monkeypatch.setattr(control_plane, "ontology_terms", ontology_terms)
    client = TestClient(create_app(catalog_dir=str(catalog_dir), host="0.0.0.0"))
    yield client, ontology_terms, reads
    control_plane.set_instance(None)


def save(client: TestClient, body: dict[str, Any]):
    return client.put("/api/projects/library-catalog/mapping", json=body,
                      headers={"Authorization": f"Bearer {TOKEN}"})


def saved_books(catalog_dir: Path) -> dict[str, Any]:
    return yaml.safe_load((catalog_dir / "library-catalog.yaml").read_text())["collections"]["books"]


class TestSavingUnderAControlPlane:
    def test_terms_from_the_project_ontology_are_saved(self, governed, catalog_dir):
        client, _, reads = governed
        r = save(client, mapping(term=BOOK, field_terms={"title": TITLE}))
        assert r.status_code == 200, r.text
        assert saved_books(catalog_dir)["term"] == BOOK
        assert reads == [TOKEN]                     # read with the user's own context

    def test_a_term_not_in_the_project_ontology_is_refused_and_nothing_is_written(
            self, governed, catalog_dir):
        client, _, _ = governed
        r = save(client, mapping(term="https://ex.org/other#Invoice"))
        assert r.status_code == 400
        assert "https://ex.org/other#Invoice is not a class of lending" in r.text
        assert "term" not in saved_books(catalog_dir)

    def test_an_unreadable_ontology_refuses_a_new_term_but_not_other_edits(
            self, governed, catalog_dir):
        client, ontology_terms, _ = governed
        ontology_terms.answer = {**ONTOLOGY, "classes": [], "properties": [],
                                 "problem": "cannot reach AOE: timed out"}
        r = save(client, mapping(term=BOOK))
        assert r.status_code == 503 and "cannot reach AOE" in r.text
        assert "term" not in saved_books(catalog_dir)
        # Positive control: a save naming no new term needs no ontology, and goes through.
        r = save(client, mapping(field_mappings={"title": "name"}))
        assert r.status_code == 200, r.text
        assert saved_books(catalog_dir)["field_mappings"] == {"title": "name"}

    def test_an_unreadable_saved_mapping_means_every_term_is_checked(self, governed, catalog_dir):
        client, _, reads = governed
        (catalog_dir / "library-catalog.yaml").write_text("collections: [not, a, mapping]\n")
        r = save(client, mapping(term="https://ex.org/other#Invoice"))
        assert r.status_code == 400 and "is not a class of lending" in r.text
        # Positive control: a term in the ontology is saved over the unreadable file.
        assert save(client, mapping(term=BOOK)).status_code == 200
        assert saved_books(catalog_dir)["term"] == BOOK and len(reads) == 2

    def test_a_save_that_names_no_new_term_does_not_read_the_ontology(self, governed):
        client, _, reads = governed
        assert save(client, mapping(term=BOOK)).status_code == 200
        reads.clear()
        assert save(client, mapping(term=BOOK, field_mappings={"title": "name"})).status_code == 200
        assert reads == []


def test_without_a_control_plane_terms_are_kept_and_not_looked_up(catalog_dir, monkeypatch):
    monkeypatch.delenv("CONTROL_PLANE_URL", raising=False)
    monkeypatch.setattr(control_plane, "ontology_terms",
                        MagicMock(side_effect=AssertionError("not read outside a control plane")))
    client = TestClient(create_app(catalog_dir=str(catalog_dir)))
    r = client.put("/api/projects/library-catalog/mapping",
                   json=mapping(term="https://ex.org/anything#Book"))
    assert r.status_code == 200, r.text
    assert saved_books(catalog_dir)["term"] == "https://ex.org/anything#Book"


def test_the_page_carries_terms_both_ways_so_a_save_never_drops_them():
    """The Studio rebuilds the mapping from its own state on save, so a field it does not
    carry is lost. It reads and writes every term in any mode."""
    page = (STATIC / "index.html").read_text(encoding="utf-8")
    for needle in ("term: c.term || null", "fieldTerms: c.field_terms || c.fieldTerms || {}",
                   "term: e.term || null", "if (c.term) entry.term = c.term;",
                   "entry.field_terms = c.fieldTerms", "if (e.term) base.term = e.term;"):
        assert needle in page, needle


def test_the_editors_copy_of_the_mapping_carries_the_terms():
    """Opening a project builds the Studio's editor from ``/graph-data``'s config, and a
    save rebuilds the mapping from the editor: a term left out there is dropped."""
    from r2g.generators.visualizer import MappingVisualizer
    from r2g.types import Schema

    body = mapping(term=BOOK, field_terms={"title": TITLE})
    body["edges"][0]["term"] = WROTE
    data = MappingVisualizer(Schema(tables={}),
                             MappingConfig.model_validate(body))._build_config_data()
    assert data["collections"]["books"]["term"] == BOOK
    assert data["collections"]["books"]["fieldTerms"] == {"title": TITLE}
    assert data["collections"]["authors"]["term"] is None
    assert [e["term"] for e in data["edges"]] == [WROTE]


def _function(page: str, name: str) -> str:
    """The source of one top-level function of the page, so a check cannot match elsewhere."""
    start = page.index(f"\nfunction {name}(")
    return page[start:page.index("\n}\n", start) + 3]


class TestTheCanvasShowsTheTerms:
    """Each source table shows the class it maps to, each source column the property, on the
    canvas itself and not only in the inspector."""

    page = (STATIC / "index.html").read_text(encoding="utf-8")

    def test_a_table_shows_the_class_of_every_collection_it_feeds(self):
        pane = _function(self.page, "renderSourcePane")
        # Every collection of the table, not only the first one found.
        assert "_collKeysForTable(sourceTable)" in pane
        assert "_collEntryForSourceTable" not in _function(self.page, "_termChips")
        assert "_termChips(termKeys, (coll) => coll.term, CP.classes, 'class')" in pane

    def test_a_column_shows_the_property_each_collection_names_for_that_source_column(self):
        pane = _function(self.page, "renderSourcePane")
        # Keyed by the source column, as the inspector writes them, not a target name.
        assert ("_termChips(termKeys, (coll) => (coll.fieldTerms || {})[c.name], "
                "CP.properties, 'property')") in pane

    def test_the_chips_sit_on_a_row_of_their_own_below_the_drag_handles(self):
        # Inline chips pushed the count, the details button and the type out of a 160-250px
        # pane; on a row below, the original row keeps its height, so its dot stays centred.
        pane = _function(self.page, "renderSourcePane")
        header = pane[pane.index('class="source-card-header"'):pane.index('class="source-card-body')]
        assert header.index('class="source-dot"') < header.index("_termChips(")
        assert header.index("</div>") < header.index("_termChips(")
        row = pane[pane.index('class="source-col-row'):]
        assert row.index('class="source-col-dot"') < row.index("CP.properties")
        assert row.index("</div>\n            </div>") < row.index("CP.properties")
        assert "'<div class=\"term-chip-row\">'" in _function(self.page, "_termChips")

    def test_a_column_chip_row_stands_for_its_column(self):
        # The chips left the column row, so whatever read the row has to follow them to the row
        # after it; a table's chips come after its header, not a column row, so stay the table's.
        menu = self.page[self.page.index("document.addEventListener('contextmenu'"):]
        column = menu[menu.index("['.source-col-row .source-col-dot"):menu.index("['.source-card'")]
        assert "'.source-col-row .source-col-dot, .source-col-row, .source-col-row + .term-chip-row'" in column
        assert "el.closest('.source-col-row') || el.previousElementSibling" in column
        assert "_menuSourceColumn(t, c)" in column
        hover = _function(self.page, "_onMapperHover")
        row = ("e.target.closest('.source-col-row') || "
               "e.target.closest('.source-col-row + .term-chip-row')?.previousElementSibling")
        assert hover.index(row) < hover.index("e.target.closest('.source-card')")
        assert ".source-col-row.hl + .term-chip-row" in self.page
        lens = self.page[self.page.index("/* Lens: sensitivity"):self.page.index("/* Lens: diff")]
        assert "body.lens-sensitivity .source-col-row + .term-chip-row," in lens
        assert 'body.lens-sensitivity .source-col-row[class*="sens-"] + .term-chip-row,' in lens
        assert "body.lens-sensitivity .term-chip-row" not in lens

    def test_the_chip_row_wraps_and_never_hides_a_term(self):
        css = self.page[self.page.index(".term-chip-row {"):]
        rule = css[:css.index("}")]
        assert "flex-wrap: wrap" in rule
        assert "overflow" not in rule and "max-height" not in rule

    def test_one_chip_per_distinct_term_naming_every_collection_that_uses_it(self):
        chips = _function(self.page, "_termChips")
        # Grouped by IRI, in the order the collections name them; different IRIs stay apart.
        assert "for (const key of collKeys)" in chips
        assert "byIri.get(iri).push(key)" in chips
        assert "keys.join(', ')" in chips and "${iri}" in chips
        assert "sort(" not in chips

    def test_a_term_reads_as_its_label_else_its_local_name_else_the_iri(self):
        text = _function(self.page, "_termText")
        assert "_termLabel(uri, terms)" in text
        assert "split(/[#/]/).pop()" in text
        assert "return local || String(uri);" in text

    def test_every_chip_value_is_escaped(self):
        chips = _function(self.page, "_termChips")
        assert 'title="${escHtml(' in chips
        assert ">${escHtml(_termText(iri, terms))}</span>" in chips

    def _chips(self, cp_on: bool, collections: dict[str, Any], kind: str = "class",
               terms: list[dict[str, str]] | None = None) -> tuple[str, list[tuple[str, str]]]:
        """Run the page's own _termChips under node: its HTML, and each chip's tooltip and text."""
        node = shutil.which("node")
        assert node, "node is required: this test runs the canvas's JavaScript"
        script = "".join(_function(self.page, name) for name in
                         ("_htmlEscape", "escHtml", "_termLabel", "_termText", "_termChips"))
        script += f"""
const CP = {{ on: {json.dumps(cp_on)} }};
const editState = {{ collections: {json.dumps(collections)} }};
const termOf = {json.dumps(kind)} === 'class' ? (c) => c.term : (c) => (c.fieldTerms || {{}}).id;
process.stdout.write(_termChips(Object.keys(editState.collections), termOf,
                                {json.dumps(terms or [])}, {json.dumps(kind)}));
"""
        out = subprocess.run([node, "-"], input=script, capture_output=True, text=True,
                             check=True, timeout=30).stdout
        chips = re.findall(r'<span class="term-chip" title="([^"]*)">([^<]*)</span>', out)
        return out, [(unescape(title), unescape(text)) for title, text in chips]

    def test_the_canvas_names_terms_only_under_a_control_plane(self):
        books = {"books": {"term": BOOK}}
        assert self._chips(False, books, terms=ONTOLOGY["classes"]) == ("", [])
        assert self._chips(True, books, terms=ONTOLOGY["classes"])[1] == [
            (f"Ontology class of books: Book ({BOOK})", "Book")]

    def test_the_chips_as_the_canvas_draws_them(self):
        bare = "https://ex.org/lending/"
        hashed = "https://ex.org/lending#"
        collections = {
            "authors": {"term": AUTHOR}, "books": {"term": BOOK}, "novels": {"term": BOOK},
            "untyped": {}, "nulled": {"term": None},
            "shelves": {"term": "https://ex.org/lending#Shelf"}, "slash": {"term": bare},
            "hash": {"term": hashed}, "a<b": {"term": "https://ex.org/x#T"},
        }
        risky = "<i>&\"'"
        terms = [{"uri": BOOK, "label": "Book"}, {"uri": AUTHOR, "label": ""},
                 {"uri": "https://ex.org/x#T", "label": risky}]
        html, chips = self._chips(True, collections, terms=terms)
        assert chips == [
            (f"Ontology class of authors: Author ({AUTHOR})", "Author"),  # empty label
            (f"Ontology class of books, novels: Book ({BOOK})", "Book"),  # grouped, first seen
            ("Ontology class of shelves: Shelf (https://ex.org/lending#Shelf)", "Shelf"),
            (f"Ontology class of slash: {bare} ({bare})", bare),
            (f"Ontology class of hash: {hashed} ({hashed})", hashed),
            (f"Ontology class of a<b: {risky} (https://ex.org/x#T)", risky),
        ]
        assert "<i>" not in html and "a<b" not in html and "'" not in html
        assert self._chips(True, {"books": {"fieldTerms": {"id": TITLE}}, "authors": {}},
                           kind="property")[1] == [(f"Ontology property of books: title ({TITLE})", "title")]

    def test_editing_a_table_or_column_term_redraws_the_cards(self):
        for name in ("setCollectionTerm", "setFieldTerm"):
            body = _function(self.page, name)
            assert body.index("markDirty();") < body.index("renderMapper();"), name
        # A relationship's term shows on no card, so its edit redraws nothing.
        assert "renderMapper" not in _function(self.page, "setEdgeTerm")
