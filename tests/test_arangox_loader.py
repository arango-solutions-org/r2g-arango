"""The opt-in arangox loader for generated import scripts.

arangoimport stays the default; these tests cover what ``loader="arangox"``
changes. The bash tests run the generated guard against arangox's real output:
the JSON lines below are copied verbatim from arangox 0.1.4 runs against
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
    ARANGOX_VERSION_CHECK,
    ArangoImportGenerator,
    CsvImportGenerator,
)
from r2g.types import CollectionMapping, EdgeDefinition, MappingConfig

needs_bash = pytest.mark.skipif(shutil.which("bash") is None, reason="needs bash")


@pytest.fixture
def csv_arangox(ecommerce_config, ecommerce_schema) -> CsvImportGenerator:  # noqa: F811
    return CsvImportGenerator(
        ecommerce_config, ecommerce_schema, password="baked-pw", loader="arangox", database="graphdb"
    )


@pytest.fixture
def jsonl_arangox(ecommerce_config) -> ArangoImportGenerator:  # noqa: F811
    return ArangoImportGenerator(ecommerce_config, password="baked-pw", loader="arangox", database="graphdb")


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
        assert CsvImportGenerator(ecommerce_config, ecommerce_schema, database="graphdb").loader == "arangoimport"
        assert ArangoImportGenerator(ecommerce_config, database="graphdb").loader == "arangoimport"

    @pytest.mark.parametrize("make", ["csv", "jsonl"])
    def test_an_unknown_loader_is_refused(self, make, ecommerce_config, ecommerce_schema):  # noqa: F811
        with pytest.raises(ValueError, match="loader must be one of"):
            if make == "csv":
                CsvImportGenerator(ecommerce_config, ecommerce_schema, loader="arangoimportx", database="graphdb")
            else:
                ArangoImportGenerator(ecommerce_config, loader="arangoimportx", database="graphdb")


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

    def test_a_row_with_the_wrong_field_count_is_never_ignored(self, csv_arangox):
        for words in _invocations(csv_arangox.render_script()):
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
        arangox = CsvImportGenerator(*args, loader="arangox", database="graphdb")._datatype_flags("orders")
        default = CsvImportGenerator(*args, database="graphdb")._datatype_flags("orders")
        assert "referrer_id=number" in arangox
        assert "referrer_id=number" not in default
        # Nullable text stays untyped under both: typed string, a NULL becomes "".
        assert not any(flag.startswith("notes=") for flag in (*arangox, *default))

    def test_the_text_warning_describes_arangox(self, csv_arangox):
        (warning,) = csv_arangox.text_conversion_warnings()
        assert warning.startswith("arangox converts")
        assert "00789" in warning and "orders.notes" in warning


def _shared_edges_config() -> MappingConfig:
    """Two relationships of ``orders`` that load one edge collection."""
    return MappingConfig(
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


def _empties(spec) -> bool:
    """Whether the command overwrites: arangoimport's flag takes a value, arangox's does not."""
    words = shlex.split(_flat(spec.command))
    if "--overwrite" not in words:
        return False
    after = words[words.index("--overwrite") + 1:]
    return after[:1] != ["false"]


class TestOverwrite:
    @pytest.mark.parametrize("make", ["csv_arangox", "jsonl_arangox"])
    def test_an_initial_load_empties_every_collection(self, make, request):
        plan = request.getfixturevalue(make).build_plan(graph_name="shop", overwrite_on_initial=True)
        runs = [words for words in _invocations(plan.script) if words[0] == "run_arangox"]
        assert len(runs) == 6
        assert all(words.count("--overwrite") == 1 for words in runs)
        assert not any("truncate" in warning for warning in plan.warnings)

    @pytest.mark.parametrize("make", ["csv_arangox", "jsonl_arangox"])
    def test_without_overwrite_no_import_has_the_flag(self, make, request):
        plan = request.getfixturevalue(make).build_plan(graph_name="shop", overwrite_on_initial=False)
        runs = [words for words in _invocations(plan.script) if words[0] == "run_arangox"]
        assert len(runs) == 6
        assert not any("--overwrite" in words for words in runs)

    @pytest.mark.parametrize("loader", ["arangoimport", "arangox"])
    def test_only_the_first_import_into_a_shared_collection_empties_it(
        self, loader, ecommerce_schema  # noqa: F811
    ):
        """A second --overwrite would delete the edges the first import loaded."""
        generator = CsvImportGenerator(_shared_edges_config(), ecommerce_schema, loader=loader, database="graphdb")
        edges = generator.build_edge_specs(overwrite=True)
        assert [spec.target_collection for spec in edges] == ["links", "links"]
        assert [_empties(spec) for spec in edges] == [True, False]

    def test_jsonl_empties_a_shared_collection_every_time(self):
        """Both imports load the same file, which holds every row; without the flag the
        second would collide with the first under --on-duplicate error."""
        edges = ArangoImportGenerator(_shared_edges_config(), loader="arangox", database="graphdb").build_edge_specs(
            overwrite=True
        )
        assert len({spec.command for spec in edges}) == 1
        assert "--overwrite" in shlex.split(edges[0].command)

    @pytest.mark.parametrize("loader", ["arangoimport", "arangox"])
    def test_two_tables_loading_one_document_collection(self, loader, ecommerce_schema):  # noqa: F811
        config = MappingConfig(collections={
            t: CollectionMapping(source_table=t, target_collection="parties")
            for t in ("customers", "products")
        })
        specs = CsvImportGenerator(config, ecommerce_schema, loader=loader, database="graphdb").build_document_specs()
        assert [_empties(spec) for spec in specs] == [True, False]

    @pytest.mark.parametrize("make", ["csv_arangox", "jsonl_arangox"])
    def test_the_version_is_checked_before_any_import(self, make, request):
        script = request.getfixturevalue(make).render_script(graph_name="shop")
        assert script.index("\nrequire_arangox\n") < script.index("\nrun_arangox ")

    def test_arangoimport_scripts_call_nothing_of_arangox(self, ecommerce_config, ecommerce_schema):  # noqa: F811
        script = CsvImportGenerator(ecommerce_config, ecommerce_schema, database="graphdb").render_script()
        assert "arangox" not in script and "check_emptied" not in script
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

    def test_relationships_sharing_a_collection_are_one_definition(self):
        config = _shared_edges_config()
        script = ArangoImportGenerator(config, loader="arangox", database="graphdb").render_script(graph_name="g")
        assert "--edge-definition 'links:orders->customers,products'" in _flat(script)

    def test_a_mapping_without_edges_names_its_collections_as_orphans(self):
        config = MappingConfig(collections={
            "customers": CollectionMapping(source_table="customers", target_collection="customers"),
        })
        script = ArangoImportGenerator(config, loader="arangox", database="graphdb").render_script(graph_name="g")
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
            ArangoImportGenerator(config, loader="arangox", database="graphdb").render_script(graph_name="g")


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
            assert "--overwrite" in words

    def test_the_graph_step_goes_in_the_script(self, jsonl_arangox, tmp_path):
        content = jsonl_arangox.generate_script(str(tmp_path / "import.sh"), graph_name="shop")
        assert "arangox graph create" in _flat(content)


# arangox 0.1.4, `--output-format json import`, verbatim.
_CLEAN = (
    '{"batches":1,"bytes_sent":72,"collection":"customers","created":3,"docs_per_sec":1344.31'
    '18803562427,"documents_sent":3,"elapsed_secs":0.002231625,"empty":0,"errors":0,"ignored"'
    ':0,"operation":"import","skipped_no_edge":0,"status":"ok","updated":0}'
)
_SKIPPED_TWO = (
    '{"batches":1,"bytes_sent":41,"collection":"orders_to_customers_referrer_id","created":1,'
    '"docs_per_sec":1035.821826216029,"documents_sent":1,"elapsed_secs":0.000965417,"empty":0'
    ',"errors":0,"ignored":0,"operation":"import","skipped_no_edge":2,"status":"ok","updated"'
    ':0}'
)
_NOTHING_SENT = (
    '{"batches":0,"bytes_sent":0,"collection":"orders_to_customers_referrer_id","created":0,"'
    'docs_per_sec":0.0,"documents_sent":0,"elapsed_secs":0.000150833,"empty":0,"errors":0,"ig'
    'nored":0,"operation":"import","skipped_no_edge":2,"status":"ok","updated":0}'
)
_ERROR = (
    '{"message":"parse error at line 3: column \'is_premium\' value \'t\' is not a valid boolean '
    '(requested by --datatype is_premium=boolean)","status":"error"}'
)


def _run(preamble: str, fake: str, call: str) -> subprocess.CompletedProcess:
    script = "\n".join(["set -euo pipefail", preamble, fake, call, 'echo "SCRIPT CONTINUED"'])
    return subprocess.run(["bash", "-c", script], capture_output=True, text=True, timeout=30)


def _run_guard(output: str, *, policy: str = "strict", status: int = 0, flags: str = ""):
    fake = (
        f"fake_arangox() {{ printf '%s\\n' {shlex.quote(output)}; return {status}; }}\n"
        'check_emptied() { echo "CHECKED $1"; }'
    )
    return _run(ARANGOX_GUARD, fake, f"run_arangox demo {policy} fake_arangox {flags}")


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

    @pytest.mark.parametrize("output, flags, checked", [
        (_NOTHING_SENT, "--overwrite", True),
        (_NOTHING_SENT, "", False),
        (_CLEAN, "--overwrite", False),
    ])
    def test_an_overwrite_that_sent_nothing_is_checked(self, output, flags, checked):
        """arangox empties the collection with its first batch, so with none it does not."""
        result = _run_guard(output, policy="null-fk-ok", flags=flags)
        assert result.returncode == 0, result.stderr
        assert ("CHECKED demo" in result.stdout) == checked

    def test_a_result_that_is_not_ok_fails(self):
        result = _run_guard(_CLEAN.replace('"status":"ok"', '"status":"completed_with_errors"'))
        assert result.returncode == 1


def _run_empty_check(count: str, *, status: int = 0, name: str = "a"):
    """``check_emptied`` against a stand-in arangox that writes ``count`` to --output."""
    fake = (
        "arangox() { local out=''; while [ $# -gt 0 ]; do "
        '[ "$1" = --output ] && out="$2"; [ "$1" = --bind-vars ] && echo "BIND $2" >&2; shift; done; '
        f"printf '%s\\n' {shlex.quote(count)} > \"$out\"; return {status}; }}"
    )
    env = 'ARANGO_ENDPOINT=x ARANGO_DB=x ARANGO_USER=x ARANGO_PASSWORD=x'
    return _run(env + "\n" + ARANGOX_EMPTY_CHECK, fake, f"check_emptied {shlex.quote(name)}")


@needs_bash
class TestEmptyCheckBehaviour:
    def test_an_empty_collection_continues(self):
        result = _run_empty_check("0")
        assert result.returncode == 0, result.stderr
        assert "SCRIPT CONTINUED" in result.stdout

    def test_documents_left_from_before_stop_the_script(self):
        result = _run_empty_check("15")
        assert result.returncode == 1
        assert "a had nothing to load" in result.stderr
        assert "15 document(s) from before" in result.stderr

    def test_a_failed_count_stops_the_script(self):
        result = _run_empty_check("0", status=1)
        assert result.returncode == 1
        assert "could not count" in result.stderr

    def test_an_empty_answer_is_not_taken_for_zero(self):
        result = _run_empty_check("")
        assert result.returncode == 1

    def test_the_name_is_valid_json(self):
        result = _run_empty_check("0", name='we"ird\\name')
        (bind,) = [line for line in result.stderr.splitlines() if line.startswith("BIND ")]
        assert json.loads(bind[5:]) == {"name": 'we"ird\\name'}


@needs_bash
class TestVersionCheck:
    """0.1.3 and earlier keep only the last batch of an --overwrite import and exit 0."""

    @staticmethod
    def _check(body: str) -> subprocess.CompletedProcess:
        preamble, call = ARANGOX_VERSION_CHECK.rsplit("require_arangox\n", 1)[0], "require_arangox"
        return _run(preamble, f"arangox() {{ {body}; }}", call)

    @pytest.mark.parametrize("version", ["0.1.4", "0.1.10", "0.2.0", "1.0.0", "0.1.5-rc.1"])
    def test_this_release_and_later_are_accepted(self, version):
        result = self._check(f"echo 'arangox {version}'")
        assert result.returncode == 0, result.stderr
        assert "SCRIPT CONTINUED" in result.stdout

    @pytest.mark.parametrize("version", ["0.1.0", "0.1.1", "0.1.3", "0.0.9"])
    def test_an_earlier_release_stops_the_script(self, version):
        result = self._check(f"echo 'arangox {version}'")
        assert result.returncode == 1
        assert "needs arangox 0.1.4 or later" in result.stderr
        assert f"found {version}" in result.stderr
        assert "SCRIPT CONTINUED" not in result.stdout

    @pytest.mark.parametrize("body", ["return 127", "echo unexpected", "true"])
    def test_a_version_it_cannot_read_stops_the_script(self, body):
        result = self._check(body)
        assert result.returncode == 1
        assert "none it can read" in result.stderr
