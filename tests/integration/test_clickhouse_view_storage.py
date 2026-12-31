"""The hidden table in which ClickHouse keeps a view's rows is not a source table (#283)."""

from __future__ import annotations

import uuid
from collections.abc import Iterator
from typing import Any
from urllib.parse import urlparse

import pytest

from r2g.connectors.clickhouse import ClickHouseConnector

from .conftest import CLICKHOUSE_DSN, requires_clickhouse

pytestmark = [pytest.mark.integration, requires_clickhouse]


@pytest.fixture(params=["Atomic", "Ordinary"])
def database(request: pytest.FixtureRequest) -> Iterator[tuple[Any, str]]:
    """A client and a throwaway database: the engine decides the hidden table's name."""
    import clickhouse_connect

    client = clickhouse_connect.get_client(dsn=CLICKHOUSE_DSN)
    client.set_client_setting("allow_deprecated_database_ordinary", 1)
    name = f"r2g_view_storage_{uuid.uuid4().hex[:8]}"
    client.command(f"CREATE DATABASE {name} ENGINE = {request.param}")
    try:
        yield client, name
    finally:
        client.command(f"DROP DATABASE IF EXISTS {name}")
        client.close()


def test_a_materialized_view_adds_no_table(database: tuple[Any, str]) -> None:
    client, name = database
    client.command(
        f"CREATE TABLE {name}.events (id Int64, customer_id Int64) ENGINE = MergeTree ORDER BY id"
    )
    client.command(
        f"CREATE TABLE {name}.totals (customer_id Int64, id Int64) "
        "ENGINE = MergeTree ORDER BY customer_id"
    )
    query = f"AS SELECT customer_id, id FROM {name}.events"
    client.command(
        f"CREATE MATERIALIZED VIEW {name}.by_customer "
        f"ENGINE = MergeTree ORDER BY customer_id {query}"
    )
    client.command(f"CREATE MATERIALIZED VIEW {name}.to_totals TO {name}.totals {query}")
    listed = client.query(
        "SELECT name FROM system.tables WHERE database = {db:String}", parameters={"db": name}
    ).result_rows
    assert [t for (t,) in listed if t.startswith(".inner")], "ClickHouse made a hidden table"

    dsn = urlparse(CLICKHOUSE_DSN)._replace(path=f"/{name}").geturl()
    assert set(ClickHouseConnector(dsn).get_schema().tables) == {"events", "totals"}
