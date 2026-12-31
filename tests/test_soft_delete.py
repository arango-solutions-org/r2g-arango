"""Soft deletes from a source flag column (PRD P6.20, issue #65).

A table whose source marks a deleted row with a boolean flag, rather than deleting it,
says so in its mapping. With action ``delete`` the copy holds no document and no edges
for a flagged row, whether it was loaded or captured; with ``keep`` the document stays
and carries the flag.
"""

from __future__ import annotations

from typing import Any
from unittest.mock import MagicMock

import pytest
from typer.testing import CliRunner

from r2g.cdc.delta_transformer import DeltaTransformer
from r2g.cdc.handler import CDCHandler
from r2g.cdc.models import ArangoOperation, ChangeEvent, ChangeOperation
from r2g.cdc.polled_capture import apply_rows_as_inserts, sweep_owned
from r2g.config import UnreachableEdgeError, refuse_unreachable_edges, validate_config
from r2g.connectors.arango_writer import ArangoWriter
from r2g.generators.arangoimport import CsvDirectUnsupportedError, CsvImportGenerator
from r2g.soft_delete import SoftDeletes, is_flagged, soft_delete_issues
from r2g.streaming.pipeline import StreamingPipeline
from r2g.types import (
    CollectionMapping,
    Column,
    EdgeDefinition,
    FieldExpression,
    ForeignKey,
    MappingConfig,
    Schema,
    SoftDelete,
    Table,
)

# ── Fixtures ────────────────────────────────────────────────────────


def _schema(flag_type: str = "boolean") -> Schema:
    account = Table(
        name="ACCOUNT",
        columns=[
            Column(name="ID", data_type="integer", is_nullable=False, is_primary_key=True),
            Column(name="NAME", data_type="text"),
            Column(name="IS_DELETED", data_type=flag_type),
        ],
        primary_key=["ID"],
    )
    case = Table(
        name="CASES",
        columns=[
            Column(name="ID", data_type="integer", is_nullable=False, is_primary_key=True),
            Column(name="ACCOUNT_ID", data_type="integer"),
            Column(name="IS_DELETED", data_type="boolean"),
        ],
        primary_key=["ID"],
        foreign_keys=[ForeignKey(column="ACCOUNT_ID", foreign_table="ACCOUNT",
                                 foreign_column="ID", constraint_name="fk_account")],
    )
    return Schema(tables={"ACCOUNT": account, "CASES": case})


def _config(action: str | None = "delete", *, cases: str | None = "delete", **account_kw) -> MappingConfig:
    def sd(a: str | None) -> SoftDelete | None:
        return SoftDelete(column="IS_DELETED", action=a) if a else None

    return MappingConfig(
        collections={
            "Account": CollectionMapping(source_table="ACCOUNT", target_collection="Account",
                                         soft_delete=sd(action), **account_kw),
            "Case": CollectionMapping(source_table="CASES", target_collection="Case",
                                      soft_delete=sd(cases)),
        },
        edges=[EdgeDefinition(edge_collection="case_account", from_collection="CASES",
                              to_collection="ACCOUNT", from_field="ACCOUNT_ID", to_field="ID")],
    )


def _event(op: ChangeOperation, table: str, new: dict | None = None,
           old: dict | None = None) -> ChangeEvent:
    return ChangeEvent(operation=op, schema_name="PUBLIC", table_name=table,
                       new_row=new, old_row=old)


def _ops(deltas) -> list[tuple[str, str, str]]:
    return [(d.operation.value.lower(), d.collection, d.effective_key) for d in deltas]


# ── The mapping ─────────────────────────────────────────────────────


class TestMapping:
    def test_unset_is_left_out_so_existing_mappings_serialize_alike(self):
        dumped = CollectionMapping(source_table="t", target_collection="t").model_dump()
        assert "soft_delete" not in dumped

    def test_a_setting_round_trips(self):
        config = _config("keep")
        again = MappingConfig.model_validate_json(config.model_dump_json())
        assert again.collections["Account"].soft_delete == SoftDelete(column="IS_DELETED",
                                                                      action="keep")

    def test_delete_is_the_default_action(self):
        assert SoftDelete(column="X").action == "delete"

    def test_an_unknown_action_is_refused(self):
        with pytest.raises(ValueError):
            SoftDelete(column="X", action="hide")


class TestIsFlagged:
    @pytest.mark.parametrize("value", [True, 1, "t", "TRUE", "true", "1", "yes"])
    def test_true_values(self, value):
        assert is_flagged(value)

    @pytest.mark.parametrize("value", [False, 0, "f", "false", "0", "no", None, "", "  "])
    def test_false_values(self, value):
        assert not is_flagged(value)


class TestIssues:
    def test_a_valid_setting_has_none(self):
        assert soft_delete_issues(_schema(), _config()) == []
        assert soft_delete_issues(_schema(), _config("keep", cases="delete")) == []

    def test_a_missing_column(self):
        config = _config()
        config.collections["Account"].soft_delete = SoftDelete(column="GONE")
        [issue] = soft_delete_issues(_schema(), config)
        assert "'GONE' is not a column in table 'ACCOUNT'" in issue

    def test_a_column_that_is_not_boolean(self):
        [issue] = soft_delete_issues(_schema("timestamp"), _config())
        assert "not boolean" in issue

    def test_a_type_override_to_boolean_is_accepted(self):
        config = _config()
        config.type_overrides["IS_DELETED"] = "boolean"
        assert soft_delete_issues(_schema("text"), config) == []

    def test_keep_needs_the_flag_in_the_document(self):
        for kw in ({"exclude_fields": ["IS_DELETED"]}, {"include_fields": ["ID", "NAME"]},
                   {"field_expressions": [FieldExpression(target="IS_DELETED",
                                                          expression="false")]}):
            [issue] = soft_delete_issues(_schema(), _config("keep", **kw))
            assert "leave out 'IS_DELETED'" in issue, kw

    def test_keep_on_a_renamed_flag_is_fine(self):
        config = _config("keep", field_mappings={"IS_DELETED": "deleted"})
        assert soft_delete_issues(_schema(), config) == []

    def test_mappings_of_one_table_must_agree(self):
        config = _config()
        config.collections["Account2"] = CollectionMapping(
            source_table="ACCOUNT", target_collection="Account2")
        [issue] = soft_delete_issues(_schema(), config)
        assert "treat deleted rows of ACCOUNT differently" in issue

    def test_keep_on_an_edge_collection(self):
        config = _config()
        config.collections["Case"].collection_type = "edge"
        config.collections["Case"].soft_delete = SoftDelete(column="IS_DELETED", action="keep")
        [issue] = soft_delete_issues(_schema(), config)
        assert "edge collection" in issue

    def test_every_load_refuses_and_validation_reports(self):
        with pytest.raises(UnreachableEdgeError, match="not boolean"):
            refuse_unreachable_edges(_schema("text"), _config())
        assert any("not boolean" in i for i in validate_config(_schema("text"), _config()))


# ── Change capture ──────────────────────────────────────────────────


class TestChangeCapture:
    def test_a_flagged_insert_deletes_the_document_and_its_edges(self):
        t = DeltaTransformer(_schema(), _config())
        deltas = t.transform(_event(ChangeOperation.INSERT, "CASES",
                                    {"ID": 5, "ACCOUNT_ID": 1, "IS_DELETED": True}))
        assert _ops(deltas) == [("delete", "Case", "5"), ("delete", "case_account", deltas[1].key)]
        assert deltas[1].is_edge

    def test_setting_the_flag_deletes(self):
        t = DeltaTransformer(_schema(), _config())
        deltas = t.transform(_event(ChangeOperation.UPDATE, "ACCOUNT",
                                    {"ID": 1, "NAME": "a", "IS_DELETED": "t"},
                                    {"ID": 1, "NAME": "a", "IS_DELETED": "f"}))
        assert _ops(deltas) == [("delete", "Account", "1")]

    def test_clearing_the_flag_writes_the_document_again(self):
        t = DeltaTransformer(_schema(), _config())
        deltas = t.transform(_event(ChangeOperation.UPDATE, "ACCOUNT",
                                    {"ID": 1, "NAME": "a", "IS_DELETED": False},
                                    {"ID": 1, "NAME": "a", "IS_DELETED": True}))
        assert _ops(deltas) == [("replace", "Account", "1")]
        assert deltas[0].document["IS_DELETED"] is False

    def test_an_update_that_sets_the_flag_and_moves_a_foreign_key_leaves_no_edge(self):
        t = DeltaTransformer(_schema(), _config())
        deltas = t.transform(_event(ChangeOperation.UPDATE, "CASES",
                                    {"ID": 5, "ACCOUNT_ID": 2, "IS_DELETED": True},
                                    {"ID": 5, "ACCOUNT_ID": 1, "IS_DELETED": False}))
        edges = [d.document or d.key for d in deltas if d.is_edge]
        assert [d.operation for d in deltas] == [ArangoOperation.DELETE] * 3
        assert len(edges) == 2 and len(set(edges)) == 2  # the old edge and the new
        assert [d.key for d in deltas if not d.is_edge] == ["5"]  # once, not twice

    def test_a_partial_old_row_does_not_say_which_edges_it_had(self):
        """PostgreSQL without REPLICA IDENTITY FULL sends only the key, so all are deleted."""
        t = DeltaTransformer(_schema(), _config())
        deltas = t.transform(_event(ChangeOperation.UPDATE, "CASES",
                                    {"ID": 5, "ACCOUNT_ID": 2, "IS_DELETED": True}, {"ID": 5}))
        assert _ops(deltas)[0] == ("delete", "Case", "5")
        assert [d.from_ref for d in deltas if d.from_ref] == ["Case/5"]

    def test_keep_writes_the_document_with_its_flag(self):
        t = DeltaTransformer(_schema(), _config("keep"))
        deltas = t.transform(_event(ChangeOperation.INSERT, "ACCOUNT",
                                    {"ID": 1, "NAME": "a", "IS_DELETED": True}))
        assert _ops(deltas) == [("insert", "Account", "1")]
        assert deltas[0].document["IS_DELETED"] is True

    def test_a_table_without_the_setting_is_unaffected(self):
        t = DeltaTransformer(_schema(), _config(None, cases=None))
        deltas = t.transform(_event(ChangeOperation.INSERT, "ACCOUNT",
                                    {"ID": 1, "NAME": "a", "IS_DELETED": True}))
        assert _ops(deltas) == [("insert", "Account", "1")]

    def test_an_edit_to_a_flagged_row_writes_nothing(self):
        handler = CDCHandler(MagicMock(), _schema(), _config(), skip_noop_updates=True)
        deltas = handler.handle_event(_event(ChangeOperation.UPDATE, "ACCOUNT",
                                             {"ID": 1, "NAME": "b", "IS_DELETED": True},
                                             {"ID": 1, "NAME": "a", "IS_DELETED": True}))
        assert deltas == [] and handler.stats.noop_updates_skipped == 1


class TestResync:
    def _handler(self, present: dict[str, set[str]] | None = None) -> CDCHandler:
        writer = MagicMock()
        present = present or {}
        writer.db.has_collection.side_effect = lambda c: c in present
        writer.db.aql.execute.side_effect = (
            lambda q, bind_vars, stream: iter(sorted(present.get(bind_vars["@c"], set()))))
        return CDCHandler(writer, _schema(), _config())

    def test_flagged_rows_are_counted_apart_and_write_nothing_to_keep(self):
        handler = self._handler()
        read = apply_rows_as_inserts(handler, "ACCOUNT", "PUBLIC", [
            {"ID": 1, "NAME": "a", "IS_DELETED": False},
            {"ID": 2, "NAME": "b", "IS_DELETED": True},
        ])
        assert (read.rows_read, read.soft_deleted, read.rows_to_write) == (2, 1, 1)
        assert read.written == {"Account": {"1"}}
        handler.writer.delete_document.assert_called_once_with("Account", "2")

    def test_a_resync_whose_rows_are_all_flagged_still_sweeps(self):
        """Every row flagged is not a mapping fault: the copy should end empty."""
        handler = self._handler({"Account": {"1", "2"}})
        read = apply_rows_as_inserts(handler, "ACCOUNT", "PUBLIC", [
            {"ID": 1, "NAME": "a", "IS_DELETED": True},
        ])
        swept, not_swept = sweep_owned(handler, "ACCOUNT", read.written, read.rows_to_write)
        assert (swept, not_swept) == (2, [])


# ── Bulk loads ──────────────────────────────────────────────────────


class _Session:
    def __init__(self, tables):
        self.tables = tables

    def count_rows(self, table, **_):
        return len(self.tables.get(table, []))

    def stream_rows(self, table, **_):
        yield from self.tables.get(table, [])

    def close(self):
        pass


class _Connector:
    connection_string = "fake://"
    schema_name = "public"

    def __init__(self, tables):
        self.tables = tables

    def open_session(self):
        return _Session(self.tables)


ROWS: dict[str, list[dict[str, Any]]] = {
    "ACCOUNT": [{"ID": 1, "NAME": "a", "IS_DELETED": False},
                {"ID": 2, "NAME": "b", "IS_DELETED": True}],
    "CASES": [{"ID": 5, "ACCOUNT_ID": 1, "IS_DELETED": "f"},
              {"ID": 6, "ACCOUNT_ID": 1, "IS_DELETED": "t"}],
}


def _writer() -> MagicMock:
    writer = MagicMock(spec=ArangoWriter)
    writer.import_batch.return_value = {"created": 0, "errors": 0}
    return writer


def _imported(writer) -> dict[str, list[str]]:
    out: dict[str, list[str]] = {}
    for c in writer.import_batch.call_args_list:
        out.setdefault(c.args[0], []).extend(d["_key"] for d in c.args[1])
    return out


def _removed(writer) -> dict[str, list[str]]:
    return {c.args[0]: list(c.args[1]) for c in writer.delete_keys.call_args_list}


class TestStreamingLoad:
    def _run(self, config, **kw) -> tuple[MagicMock, dict]:
        writer = _writer()
        pipeline = StreamingPipeline(source_connector=_Connector(ROWS), arango_writer=writer,
                                     schema=_schema(), config=config, **kw)
        return writer, pipeline.run()

    def test_flagged_rows_are_left_out_and_what_they_left_is_removed(self):
        writer, result = self._run(_config())
        imported, removed = _imported(writer), _removed(writer)
        assert imported["Account"] == ["1"] and imported["Case"] == ["5"]
        assert len(imported["case_account"]) == 1
        assert removed["Account"] == ["2"] and removed["Case"] == ["6"]
        assert len(removed["case_account"]) == 1
        assert removed["case_account"] != imported["case_account"]
        assert result["soft_deleted"] == {"Account": 1, "Case": 1, "case_account": 1}

    def test_keep_loads_every_row(self):
        writer, result = self._run(_config("keep", cases="keep"))
        assert _imported(writer)["Account"] == ["1", "2"]
        writer.delete_keys.assert_not_called()
        assert "soft_deleted" not in result

    def test_a_dry_run_removes_nothing_but_still_counts(self):
        writer, result = self._run(_config(), dry_run=True)
        writer.delete_keys.assert_not_called()
        assert result["soft_deleted"]["Account"] == 1

    def test_removals_are_batched(self):
        rows = {"ACCOUNT": [{"ID": i, "NAME": "x", "IS_DELETED": True} for i in range(5)]}
        writer = _writer()
        StreamingPipeline(source_connector=_Connector(rows), arango_writer=writer,
                          schema=_schema(), config=_config(), batch_size=2).run()
        sizes = [len(c.args[1]) for c in writer.delete_keys.call_args_list
                 if c.args[0] == "Account"]
        assert sizes == [2, 2, 1]


class TestWriterDeleteKeys:
    def test_removes_ignoring_missing_and_counts_what_went(self):
        writer = ArangoWriter(max_retries=0, database="graphdb")
        db = MagicMock()
        db.aql.execute.return_value = iter(["a", None])
        writer._db = db
        assert writer.delete_keys("C", ["a", "b"]) == 1
        query = db.aql.execute.call_args.args[0]
        assert "ignoreErrors: true" in query
        assert db.aql.execute.call_args.kwargs["bind_vars"] == {"@c": "C", "keys": ["a", "b"]}

    def test_nothing_to_remove_sends_nothing(self):
        writer = ArangoWriter(max_retries=0, database="graphdb")
        writer._db = MagicMock()
        assert writer.delete_keys("C", []) == 0
        writer._db.aql.execute.assert_not_called()


class TestTransformCommands:
    def _files(self, tmp_path, config):
        import csv

        schema_file, config_file = tmp_path / "schema.json", tmp_path / "mapping.json"
        _schema().save_to_file(str(schema_file))
        config.save_to_file(str(config_file))
        dumps = tmp_path / "dumps"
        dumps.mkdir()
        for table, rows in ROWS.items():
            with (dumps / f"{table}.csv").open("w", newline="") as f:
                w = csv.DictWriter(f, fieldnames=list(rows[0]))
                w.writeheader()
                w.writerows(rows)
        return schema_file, config_file, dumps

    def test_transform_all_leaves_flagged_rows_out_and_says_so(self, tmp_path):
        from r2g.main import app

        schema_file, config_file, dumps = self._files(tmp_path, _config())
        out = tmp_path / "out"
        result = CliRunner().invoke(app, [
            "transform-all", "-s", str(schema_file), "-c", str(config_file),
            "--input-dir", str(dumps), "--output-dir", str(out)])
        assert result.exit_code == 0, result.output
        assert (out / "Account.jsonl").read_text().count("\n") == 1
        assert (out / "Case.jsonl").read_text().count("\n") == 1
        assert (out / "case_account.jsonl").read_text().count("\n") == 1
        assert "flagged deleted" in result.output

    def test_transform_nodes_leaves_flagged_rows_out(self, tmp_path):
        from r2g.main import app

        schema_file, config_file, dumps = self._files(tmp_path, _config())
        out = tmp_path / "accounts.jsonl"
        result = CliRunner().invoke(app, [
            "transform-nodes", "-s", str(schema_file), "-c", str(config_file),
            "-t", "ACCOUNT", "-i", str(dumps / "ACCOUNT.csv"), "-o", str(out)])
        assert result.exit_code == 0, result.output
        assert out.read_text().count("\n") == 1

    def test_transform_edges_leaves_flagged_rows_out(self, tmp_path):
        from r2g.main import app

        schema_file, config_file, dumps = self._files(tmp_path, _config())
        out = tmp_path / "edges.jsonl"
        result = CliRunner().invoke(app, [
            "transform-edges", "-s", str(schema_file), "-c", str(config_file),
            "-t", "CASES", "-i", str(dumps / "CASES.csv"), "-o", str(out)])
        assert result.exit_code == 0, result.output
        assert out.read_text().count("\n") == 1


class TestCsvDirect:
    def test_delete_is_refused_whatever_the_loader(self):
        for loader in ("arangoimport", "arangox"):
            gen = CsvImportGenerator(_config(), _schema(), loader=loader, database="graphdb")
            with pytest.raises(CsvDirectUnsupportedError, match="cannot leave out"):
                gen._refuse_unfaithful_mapping()

    def test_keep_is_not_refused_for_it(self):
        gen = CsvImportGenerator(_config("keep", cases="keep"), _schema(), loader="arangox", database="graphdb")
        gen._refuse_unfaithful_mapping()

    def test_soft_deletes_lists_the_delete_tables(self):
        assert SoftDeletes(_config("keep")).tables == frozenset({"CASES"})
        assert not SoftDeletes(_config(None, cases=None))
