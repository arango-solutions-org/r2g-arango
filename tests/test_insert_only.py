"""Insert-only tables (PRD P6.21, issue #65).

A table whose rows never change once written, such as closed cases, says so in its
mapping. Change capture then carries its inserts and ignores every update and delete,
whatever the source; Snowflake's own stream for it is covered in
``test_cdc_snowflake_streams.py`` and Delta's change feed in ``test_cdc_delta_listener.py``.
"""

from __future__ import annotations

from unittest.mock import MagicMock

import pytest

from r2g.cdc.handler import CDCHandler
from r2g.cdc.models import ChangeEvent, ChangeOperation
from r2g.config import (
    UnreachableEdgeError,
    insert_only_issues,
    insert_only_tables,
    refuse_unreachable_edges,
    validate_config,
)
from r2g.types import CollectionMapping, Column, MappingConfig, Schema, Table


def _schema() -> Schema:
    def table(name: str) -> Table:
        return Table(name=name, primary_key=["ID"], columns=[
            Column(name="ID", data_type="integer", is_nullable=False, is_primary_key=True),
            Column(name="STATUS", data_type="text"),
        ])

    return Schema(tables={"CASES": table("CASES"), "ACCOUNT": table("ACCOUNT")})


def _config(*, cases: bool = True, account: bool = False) -> MappingConfig:
    return MappingConfig(collections={
        "Case": CollectionMapping(source_table="CASES", target_collection="Case",
                                  insert_only=cases),
        "Account": CollectionMapping(source_table="ACCOUNT", target_collection="Account",
                                     insert_only=account),
    })


def _event(op: ChangeOperation, table: str = "CASES") -> ChangeEvent:
    new = None if op == ChangeOperation.DELETE else {"ID": 1, "STATUS": "closed"}
    old = None if op == ChangeOperation.INSERT else {"ID": 1, "STATUS": "open"}
    return ChangeEvent(operation=op, schema_name="PUBLIC", table_name=table,
                       new_row=new, old_row=old)


def _handler(config: MappingConfig | None = None) -> CDCHandler:
    writer = MagicMock()
    writer.insert_document.return_value = {"_key": "1"}
    writer.replace_document.return_value = {"_key": "1"}
    writer.delete_document.return_value = True
    return CDCHandler(writer, _schema(), config or _config(), skip_noop_updates=True)


# ── The mapping ─────────────────────────────────────────────────────


class TestMapping:
    def test_unset_is_left_out_so_existing_mappings_serialize_alike(self):
        dumped = CollectionMapping(source_table="t", target_collection="t").model_dump()
        assert "insert_only" not in dumped

    def test_a_setting_round_trips(self):
        again = MappingConfig.model_validate_json(_config().model_dump_json())
        assert again.collections["Case"].insert_only is True
        assert again.collections["Account"].insert_only is False

    def test_the_tables_are_named_by_source_table(self):
        assert insert_only_tables(_config()) == frozenset({"CASES"})
        assert insert_only_tables(_config(cases=False)) == frozenset()


class TestIssues:
    def test_a_consistent_setting_has_none(self):
        assert insert_only_issues(_schema(), _config()) == []

    def test_mappings_of_one_table_must_agree(self):
        config = _config()
        config.collections["Closed"] = CollectionMapping(source_table="CASES",
                                                         target_collection="Closed")
        [issue] = insert_only_issues(_schema(), config)
        assert issue == (
            "Collections 'Case' and 'Closed' map CASES as insert-only and not insert-only; "
            "every mapping of one table must agree, because one table has one change stream")

    def test_mappings_that_agree_are_fine(self):
        config = _config()
        config.collections["Closed"] = CollectionMapping(source_table="CASES",
                                                         target_collection="Closed",
                                                         insert_only=True)
        assert insert_only_issues(_schema(), config) == []

    def test_a_table_not_in_the_schema_is_left_to_other_checks(self):
        config = _config()
        config.collections["Ghost"] = CollectionMapping(source_table="GHOST",
                                                        target_collection="Ghost")
        config.collections["Ghost2"] = CollectionMapping(source_table="GHOST",
                                                         target_collection="Ghost2",
                                                         insert_only=True)
        assert insert_only_issues(_schema(), config) == []

    def test_every_load_refuses_and_validation_reports(self):
        config = _config()
        config.collections["Closed"] = CollectionMapping(source_table="CASES",
                                                         target_collection="Closed")
        with pytest.raises(UnreachableEdgeError, match="must agree"):
            refuse_unreachable_edges(_schema(), config)
        assert any("must agree" in i for i in validate_config(_schema(), config))


# ── Change capture ──────────────────────────────────────────────────


class TestHandler:
    def test_an_insert_is_carried(self):
        handler = _handler()
        deltas = handler.handle_event(_event(ChangeOperation.INSERT))
        assert len(deltas) == 1
        handler.writer.insert_document.assert_called_once()
        assert handler.stats.insert_only_skipped == 0

    @pytest.mark.parametrize("op", [ChangeOperation.UPDATE, ChangeOperation.DELETE])
    def test_an_update_or_delete_is_counted_and_not_carried(self, op):
        handler = _handler()
        assert handler.handle_event(_event(op)) == []
        handler.writer.replace_document.assert_not_called()
        handler.writer.delete_document.assert_not_called()
        assert handler.stats.insert_only_skipped == 1
        assert handler.stats.events_received == 1
        assert handler.stats.as_dict()["insert_only_skipped"] == 1

    @pytest.mark.parametrize("op", [ChangeOperation.UPDATE, ChangeOperation.DELETE])
    def test_another_table_is_unaffected(self, op):
        handler = _handler()
        assert handler.handle_event(_event(op, "ACCOUNT")) != []
        assert handler.stats.insert_only_skipped == 0

    def test_it_is_counted_apart_from_a_no_op_update(self):
        """An insert-only update is not compared with what it would write."""
        handler = _handler()
        handler.transformer.transform = MagicMock(  # type: ignore[method-assign]
            side_effect=AssertionError("transformed"))
        handler.handle_event(_event(ChangeOperation.UPDATE))
        assert (handler.stats.insert_only_skipped, handler.stats.noop_updates_skipped) == (1, 0)

    def test_a_transaction_carries_its_inserts_alone(self):
        handler = _handler()
        batch = handler.handle_transaction([
            _event(ChangeOperation.UPDATE),
            _event(ChangeOperation.INSERT),
            _event(ChangeOperation.DELETE),
            _event(ChangeOperation.DELETE, "ACCOUNT"),
        ])
        assert [(d.operation.value, d.collection) for d in batch.deltas] == [
            ("INSERT", "Case"), ("DELETE", "Account")]
        assert batch.source_events == 4
        assert handler.stats.insert_only_skipped == 2
        assert handler.stats.events_received == 4
