"""The opt-in arangox loader for generated import scripts.

arangoimport stays the default; these tests cover what ``loader="arangox"``
changes. The bash tests run the generated guard against arangox's real output:
the JSON lines below are copied verbatim from arangox 0.1.1 runs against
ArangoDB 3.12.12.
"""

from __future__ import annotations

import json
import shlex
import shutil
import subprocess

import pytest
from test_csv_import_generator import ecommerce_config, ecommerce_schema  # noqa: F401

from r2g.generators.arangoimport import (
    ARANGOX_EMPTY_CHECK,
    ARANGOX_GUARD,
    ARANGOX_NO_OVERWRITE_WARNING,
    ArangoImportGenerator,
    CsvImportGenerator,
)
from r2g.types import CollectionMapping, EdgeDefinition, MappingConfig

needs_bash = pytest.mark.skipif(shutil.which("bash") is None, reason="needs bash")


@pytest.fixture
def csv_arangox(ecommerce_config, ecommerce_schema) -> CsvImportGenerator:  # noqa: F811
    return CsvImportGenerator(
        ecommerce_config, ecommerce_schema, password="baked-pw", loader="arangox"
    )


@pytest.fixture
def jsonl_arangox(ecommerce_config) -> ArangoImportGenerator:  # noqa: F811
    return ArangoImportGenerator(ecommerce_config, password="baked-pw", loader="arangox")


def _flat(script: str) -> str:
    """``script`` with each backslash-continued command joined onto one line."""
    return script.replace(" \\\n    ", " ")


def _invocations(script: str) -> list[list[str]]:
    """Every command line of ``script`` that runs a loader, as shell words."""
    joined = _flat(script)
    return [
        shlex.split(line)
        for line in joined.splitlines()
        if line.lstrip().startswith(("run_import", "run_arangox", "arangox", "arangoimport"))
    ]


class TestLoaderChoice:
    def test_arangoimport_is_the_default(self, ecommerce_config, ecommerce_schema):  # noqa: F811
        assert CsvImportGenerator(ecommerce_config, ecommerce_schema).loader == "arangoimport"
        assert ArangoImportGenerator(ecommerce_config).loader == "arangoimport"

    @pytest.mark.parametrize("make", ["csv", "jsonl"])
    def test_an_unknown_loader_is_refused(self, make, ecommerce_config, ecommerce_schema):  # noqa: F811
        with pytest.raises(ValueError, match="loader must be one of"):
            if make == "csv":
                CsvImportGenerator(ecommerce_config, ecommerce_schema, loader="arangoimportx")
            else:
                ArangoImportGenerator(ecommerce_config, loader="arangoimportx")


class TestCsvCommands:
    def test_every_import_is_an_arangox_import_through_its_guard(self, csv_arangox):
        script = csv_arangox.render_script(graph_name="shop")
        runs = [words for words in _invocations(script) if words[0] in ("run_arangox", "run_import")]
        assert len(runs) == 6  # four document collections, two edge collections
        for words in runs:
            assert words[0] == "run_arangox"
            assert words[3:7] == ["arangox", "--output-format", "json", "import"]
            assert words[words.index("--format") + 1] == "csv"
            assert "--create-collection" in words
        assert "arangoimport" not in script
        assert "run_import" not in script
        assert script.index("run_arangox() {") < script.index("\nrun_arangox ")

    def test_password_is_read_from_the_environment_never_from_argv(self, csv_arangox):
        plan = csv_arangox.build_plan(graph_name="shop", secret_safe=False)
        for words in _invocations(plan.script):
            if "arangox" not in words:
                continue
            assert words[words.index("--password-env") + 1] == "ARANGO_PASSWORD"
            assert "baked-pw" not in words
            assert "--password" not in words

    def test_no_overwrite_and_no_ignore_missing(self, csv_arangox):
        script = csv_arangox.render_script(overwrite_on_initial=True)
        for words in _invocations(script):
            assert "--overwrite" not in words or words[:3] == ["arangox", "graph", "create"]
            assert "--ignore-missing" not in words

    def test_edge_imports_are_edges(self, csv_arangox):
        edges = csv_arangox.build_edge_specs()
        documents = csv_arangox.build_document_specs()
        assert all("--edge" in shlex.split(_flat(spec.command)) for spec in edges)
        assert all("--edge" not in shlex.split(_flat(spec.command)) for spec in documents)

    def test_nullable_numbers_and_booleans_are_typed_only_under_arangox(
        self, ecommerce_config, ecommerce_schema  # noqa: F811
    ):
        """arangox stores an empty number or boolean as null; arangoimport loses the row."""
        args = (ecommerce_config, ecommerce_schema)
        arangox = CsvImportGenerator(*args, loader="arangox")._datatype_flags("orders")
        default = CsvImportGenerator(*args)._datatype_flags("orders")
        assert "referrer_id=number" in arangox
        assert "referrer_id=number" not in default
        # Nullable text stays untyped under both: typed string, a NULL becomes "".
        assert not any(flag.startswith("notes=") for flag in (*arangox, *default))

    def test_the_text_warning_describes_arangox(self, csv_arangox):
        (warning,) = csv_arangox.text_conversion_warnings()
        assert warning.startswith("arangox converts")
        assert "00789" in warning and "orders.notes" in warning


class TestNoTruncation:
    def test_initial_load_warns_and_checks_the_collections_are_empty(self, csv_arangox):
        plan = csv_arangox.build_plan(graph_name="shop", overwrite_on_initial=True)
        assert ARANGOX_NO_OVERWRITE_WARNING in plan.warnings
        assert f"# WARNING: {ARANGOX_NO_OVERWRITE_WARNING}" in plan.script
        (call,) = [
            shlex.split(line) for line in plan.script.splitlines() if line.startswith("require_empty ")
        ]
        assert json.loads(call[1]) == {"names": [
            "customers", "orders", "products", "order_items",
            "orders_to_customers", "orders_to_customers_referrer_id",
        ]}
        assert plan.script.index("\nrequire_empty ") < plan.script.index("\nrun_arangox ")

    def test_without_overwrite_neither_the_warning_nor_the_check(self, csv_arangox):
        plan = csv_arangox.build_plan(graph_name="shop", overwrite_on_initial=False)
        assert ARANGOX_NO_OVERWRITE_WARNING not in plan.warnings
        assert "\nrequire_empty " not in plan.script

    def test_jsonl_initial_load_checks_too(self, jsonl_arangox):
        plan = jsonl_arangox.build_plan(graph_name="shop", overwrite_on_initial=True)
        assert plan.warnings == (ARANGOX_NO_OVERWRITE_WARNING,)
        assert "\nrequire_empty '" in plan.script

    def test_arangoimport_scripts_are_unchanged(self, ecommerce_config, ecommerce_schema):  # noqa: F811
        script = CsvImportGenerator(ecommerce_config, ecommerce_schema).render_script()
        assert "require_empty" not in script and "arangox" not in script
        assert "--overwrite true" in _flat(script)


class TestGraphStep:
    def test_graph_is_created_by_arangox_not_arangosh(self, csv_arangox):
        plan = csv_arangox.build_plan(graph_name="shop")
        for script in (plan.script, plan.graph_script):
            assert "arangosh" not in script
            (create,) = [w for w in _invocations(script) if w[:3] == ["arangox", "graph", "create"]]
            definitions = [create[i + 1] for i, w in enumerate(create) if w == "--edge-definition"]
            assert definitions == [
                "orders_to_customers:orders->customers",
                "orders_to_customers_referrer_id:orders->customers",
            ]
            # --overwrite replaces only the definition; the loaded collections stay.
            assert "--overwrite" in create
            assert create[create.index("--password-env") + 1] == "ARANGO_PASSWORD"

    def test_relationships_sharing_a_collection_are_one_definition(self, ecommerce_schema):  # noqa: F811
        config = MappingConfig(
            collections={
                t: CollectionMapping(source_table=t, target_collection=t)
                for t in ("customers", "orders", "products")
            },
            edges=[
                EdgeDefinition(edge_collection="links", from_collection="orders",
                               to_collection="customers", from_field="customer_id", to_field="id"),
                EdgeDefinition(edge_collection="links", from_collection="orders",
                               to_collection="products", from_field="referrer_id", to_field="id"),
            ],
        )
        script = ArangoImportGenerator(config, loader="arangox").render_script(graph_name="g")
        assert "--edge-definition 'links:orders->customers,products'" in _flat(script)

    def test_a_mapping_without_edges_names_its_collections_as_orphans(self):
        config = MappingConfig(collections={
            "customers": CollectionMapping(source_table="customers", target_collection="customers"),
        })
        script = ArangoImportGenerator(config, loader="arangox").render_script(graph_name="g")
        assert "--orphan-collection customers" in _flat(script)

    @pytest.mark.parametrize("name", ["a:b", "a,b", "a->b", " padded"])
    def test_a_name_arangox_would_misread_is_refused(self, name):
        config = MappingConfig(
            collections={
                "orders": CollectionMapping(source_table="orders", target_collection="orders"),
                "customers": CollectionMapping(source_table="customers", target_collection="customers"),
            },
            edges=[EdgeDefinition(edge_collection=name, from_collection="orders",
                                  to_collection="customers", from_field="customer_id", to_field="id")],
        )
        with pytest.raises(ValueError, match="cannot be written in an arangox --edge-definition"):
            ArangoImportGenerator(config, loader="arangox").render_script(graph_name="g")


class TestJsonlCommands:
    def test_jsonl_imports_use_arangox(self, jsonl_arangox):
        documents = jsonl_arangox.build_document_specs(overwrite=True)
        edges = jsonl_arangox.build_edge_specs(overwrite=True)
        for spec in (*documents, *edges):
            words = shlex.split(spec.command)
            assert words[:4] == ["arangox", "--output-format", "json", "import"]
            assert words[words.index("--format") + 1] == "jsonl"
            assert words[words.index("--threads") + 1] == "4"
            assert ("--edge" in words) == (spec.kind == "edge")
            assert "--overwrite" not in words

    def test_the_graph_step_goes_in_the_script(self, jsonl_arangox, tmp_path):
        content = jsonl_arangox.generate_script(str(tmp_path / "import.sh"), graph_name="shop")
        assert "arangox graph create" in _flat(content)


# arangox 0.1.1, `--output-format json import`, verbatim.
_CLEAN = (
    '{"batches":1,"bytes_sent":229,"collection":"customers","created":3,'
    '"docs_per_sec":1905.7189991926105,"documents_sent":3,"elapsed_secs":0.001574209,'
    '"empty":0,"errors":0,"ignored":0,"operation":"import","skipped_no_edge":0,'
    '"status":"ok","updated":0}'
)
_SKIPPED_TWO = (
    '{"batches":1,"bytes_sent":27,"collection":"orders_to_customers_referrer_id",'
    '"created":1,"docs_per_sec":1306.7624959163672,"documents_sent":1,'
    '"elapsed_secs":0.00076525,"empty":0,"errors":0,"ignored":0,"operation":"import",'
    '"skipped_no_edge":2,"status":"ok","updated":0}'
)
_ERROR = (
    '{"message":"parse error: column \'is_premium\' value \'t\' is not a valid boolean '
    '(requested by --datatype is_premium=boolean)","status":"error"}'
)


def _run(preamble: str, fake: str, call: str) -> subprocess.CompletedProcess:
    script = "\n".join(["set -euo pipefail", preamble, fake, call, 'echo "SCRIPT CONTINUED"'])
    return subprocess.run(["bash", "-c", script], capture_output=True, text=True, timeout=30)


def _run_guard(output: str, *, policy: str = "strict", status: int = 0):
    fake = f"fake_arangox() {{ printf '%s\\n' {shlex.quote(output)}; return {status}; }}"
    return _run(ARANGOX_GUARD, fake, f"run_arangox demo {policy} fake_arangox")


@needs_bash
class TestGuardBehaviour:
    def test_clean_import_continues(self):
        result = _run_guard(_CLEAN)
        assert result.returncode == 0, result.stderr
        assert "SCRIPT CONTINUED" in result.stdout

    def test_skipped_edges_fail_a_not_null_foreign_key(self):
        result = _run_guard(_SKIPPED_TWO)
        assert result.returncode == 1
        assert "FAILED: demo skipped 2 edge row(s)" in result.stderr

    def test_skipped_edges_are_noted_for_a_nullable_foreign_key(self):
        result = _run_guard(_SKIPPED_TWO, policy="null-fk-ok")
        assert result.returncode == 0
        assert "skipped 2 edge(s) whose foreign key is NULL" in result.stdout

    def test_non_zero_exit_fails_and_shows_arangox_message(self):
        result = _run_guard(_ERROR, status=1)
        assert result.returncode == 1
        assert "is_premium" in result.stderr
        assert "arangox returned non-zero" in result.stderr

    def test_missing_result_fails_closed(self):
        result = _run_guard("")
        assert result.returncode == 1
        assert "cannot confirm every row loaded" in result.stderr

    def test_a_result_that_is_not_ok_fails(self):
        result = _run_guard(_CLEAN.replace('"status":"ok"', '"status":"completed_with_errors"'))
        assert result.returncode == 1


def _run_empty_check(count: str, *, status: int = 0):
    """``require_empty`` against a stand-in arangox that writes ``count`` to --output."""
    fake = (
        "arangox() { local out=''; while [ $# -gt 0 ]; do "
        '[ "$1" = --output ] && out="$2"; shift; done; '
        f"printf '%s\\n' {shlex.quote(count)} > \"$out\"; return {status}; }}"
    )
    env = 'ARANGO_ENDPOINT=x ARANGO_DB=x ARANGO_USER=x ARANGO_PASSWORD=x'
    return _run(env + "\n" + ARANGOX_EMPTY_CHECK, fake, "require_empty '{\"names\":[\"a\"]}'")


@needs_bash
class TestEmptyCheckBehaviour:
    def test_empty_collections_continue(self):
        result = _run_empty_check("0")
        assert result.returncode == 0, result.stderr
        assert "SCRIPT CONTINUED" in result.stdout

    def test_documents_already_there_stop_the_script(self):
        result = _run_empty_check("15")
        assert result.returncode == 1
        assert "already hold 15 document(s)" in result.stderr

    def test_a_failed_count_stops_the_script(self):
        result = _run_empty_check("0", status=1)
        assert result.returncode == 1
        assert "could not count" in result.stderr

    def test_an_empty_answer_is_not_taken_for_zero(self):
        result = _run_empty_check("")
        assert result.returncode == 1
