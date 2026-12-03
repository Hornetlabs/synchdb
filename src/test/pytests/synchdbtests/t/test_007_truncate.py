"""Live single-table TRUNCATE replication with capture enabled."""
from contextlib import ExitStack, contextmanager
import time

import pytest

from common import (
    create_synchdb_connector, drop_repslot_and_pub, getConnectorName, getDbname,
    getSchema, run_pg_query_one, run_remote_query, stop_and_delete_synchdb_connector,
    update_guc_conf,
)


def wait_for(cursor, query, expected, name):
    deadline = time.monotonic() + 120
    while time.monotonic() < deadline:
        row = run_pg_query_one(cursor, query)
        if row == expected:
            return
        status = run_pg_query_one(cursor, f"SELECT state, err FROM synchdb_state_view WHERE name='{name}'")
        if status and status[0] in ("stopped", "paused") and status[1] != "no error":
            pytest.fail(f"{name}: {status}; waiting for {query}")
        time.sleep(1)
    pytest.fail(f"{name}: {query} returned {row}, expected {expected}; connector: {status}")


@contextmanager
def setting(cursor, key, value):
    previous, = run_pg_query_one(cursor, f"SHOW {key}")
    try:
        update_guc_conf(cursor, key, f"'{value}'", True)
        yield
    finally:
        update_guc_conf(cursor, key, f"'{previous}'", True)


def replicate_truncate(pg_cursor, dbvendor, table, mapping=None, check_stats=False):
    if dbvendor == "sqlserver":
        pytest.skip("SQL Server CDC does not capture TRUNCATE")
    db = getDbname(dbvendor)
    schema = getSchema(dbvendor)
    oracle = dbvendor in ("oracle", "oracle23ai", "olr")
    with ExitStack() as cleanup:
        cleanup.enter_context(setting(pg_cursor, "synchdb.dbz_skipped_oeprations", "none"))
        cleanup.enter_context(setting(pg_cursor, "synchdb.letter_casing_strategy", "lowercase"))
        name = f"{getConnectorName(dbvendor)}_{table.lower()}"
        source = f'`{table}`' if dbvendor == "mysql" else f'"{table}"'
        target = mapping or f"{db.lower()}.{table.lower()}"
        if "." not in target:
            target = f"public.{target}"
        run_remote_query(dbvendor, f"CREATE TABLE {source} (id {'NUMBER(10)' if oracle else 'INT'} PRIMARY KEY)")
        cleanup.callback(run_remote_query, dbvendor, f"DROP TABLE {source}")
        if oracle:
            run_remote_query(dbvendor, f"ALTER TABLE {source} ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS")
        run_remote_query(dbvendor, f"INSERT INTO {source} VALUES (1)")
        if dbvendor == "postgres":
            # pgoutput snapshots require an existing destination table.
            pg_cursor.execute(f"CREATE SCHEMA IF NOT EXISTS {target.split('.')[0]}")
            pg_cursor.execute(f"CREATE TABLE {target} (id int PRIMARY KEY)")
        cleanup.callback(pg_cursor.execute, f"DROP TABLE IF EXISTS {target}")

        assert create_synchdb_connector(pg_cursor, dbvendor, name) == (0,)
        cleanup.callback(drop_repslot_and_pub, dbvendor, name, "postgres")
        cleanup.callback(stop_and_delete_synchdb_connector, pg_cursor, name)
        pg_cursor.execute("UPDATE synchdb_conninfo SET data=jsonb_set(data, '{table}', to_jsonb(%s::text)) "
                          "WHERE name=%s", (f"{schema or db}.{table}", name))
        if mapping:
            source_id = f"{db}.{schema}.{table}" if schema else f"{db}.{table}"
            pg_cursor.execute("SELECT synchdb_add_objmap(%s, 'table', %s, %s)", (name, source_id, mapping))
            assert pg_cursor.fetchone() == (0,)
        pg_cursor.execute("SELECT synchdb_start_engine_bgw(%s, 'initial')", (name,))
        assert pg_cursor.fetchone() == (0,)

        wait_for(pg_cursor, f"SELECT to_regclass('{target}') IS NOT NULL", (True,), name)
        rows = f"SELECT array_agg(id ORDER BY id) FROM {target}"
        wait_for(pg_cursor, rows, ([1],), name)
        wait_for(pg_cursor, f"SELECT stage FROM synchdb_state_view WHERE name='{name}'",
                 ("change data capture",), name)
        # A streamed INSERT confirms the connector has finished snapshotting.
        run_remote_query(dbvendor, f"INSERT INTO {source} VALUES (2)")
        wait_for(pg_cursor, rows, ([1, 2],), name)
        if check_stats:
            stats = f"FROM synchdb_cdcstats WHERE name='{name}'"
            wait_for(pg_cursor, f"SELECT creates >= 1 {stats}", (True,), name)
            ddls, truncates = run_pg_query_one(pg_cursor, f"SELECT ddls, truncates {stats}")

        run_remote_query(dbvendor, f"TRUNCATE TABLE {source}")
        wait_for(pg_cursor, rows, (None,), name)
        run_remote_query(dbvendor, f"INSERT INTO {source} VALUES (3)")
        wait_for(pg_cursor, rows, ([3],), name)
        if check_stats:
            wait_for(pg_cursor, f"SELECT ddls, truncates {stats}", (ddls + 1, truncates + 1), name)


def test_truncate_replication(pg_cursor, dbvendor):
    # The snapshot row-count query uses an unquoted source table name.
    table = "TRUNCATE_BASIC" if dbvendor in ("oracle", "oracle23ai", "olr") else "truncate_basic"
    replicate_truncate(pg_cursor, dbvendor, table, check_stats=True)


def test_truncate_lowercase_target(pg_cursor, dbvendor):
    if dbvendor not in ("mysql", "oracle", "oracle23ai"):
        pytest.skip("Uses an uppercase source name on MySQL or Oracle")
    replicate_truncate(pg_cursor, dbvendor, "TRUNCATE_CASE")


def test_truncate_public_mapping(pg_cursor, dbvendor):
    if dbvendor != "postgres":
        pytest.skip("Exercises the shared converter using pgoutput")
    pg_cursor.execute("CREATE SCHEMA truncate_shadow")
    try:
        pg_cursor.execute("CREATE TABLE truncate_shadow.truncate_copy (id int)")
        pg_cursor.execute("INSERT INTO truncate_shadow.truncate_copy VALUES (99)")
        with setting(pg_cursor, "search_path", "truncate_shadow, public"):
            replicate_truncate(pg_cursor, dbvendor, "truncate_path", mapping="truncate_copy")
        assert run_pg_query_one(pg_cursor, "SELECT array_agg(id) FROM truncate_shadow.truncate_copy") == ([99],)
    finally:
        pg_cursor.execute("DROP SCHEMA truncate_shadow CASCADE")


def test_truncate_olr_mapping(pg_cursor, dbvendor):
    if dbvendor != "olr":
        pytest.skip("Uses native OLR source identifiers")
    replicate_truncate(pg_cursor, dbvendor, "TRUNCATE_OLR", mapping="public.truncate_mapped")
