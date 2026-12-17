import common
import time
from datetime import datetime
from common import run_pg_query, run_pg_query_one, run_remote_query, create_synchdb_connector, getConnectorName, getDbname, verify_default_type_mappings, stop_and_delete_synchdb_connector, drop_default_pg_schema, create_and_start_synchdb_connector, update_guc_conf, getSchema, drop_repslot_and_pub, restart_remote_db

import psycopg2
import pytest


def wait_for_connector_cdc(cursor, name, timeout=180, interval=2):
    """Wait until a connector is polling in the CDC stage."""
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        last = run_pg_query_one(
            cursor,
            f"SELECT stage, state, err FROM synchdb_state_view WHERE name = '{name}'")
        if last is not None:
            stage, state, err = last
            if stage == "change data capture" and state == "polling":
                return last
            if state in ("paused", "stopped") and err != "no error":
                pytest.fail(f"connector failed before CDC: stage={stage}, state={state}, err={err}")
        time.sleep(interval)
    pytest.fail(f"connector did not reach CDC within {timeout}s; last state: {last}")


def wait_for_pg_row(cursor, query, timeout=60, interval=1):
    """Poll a PostgreSQL query until it returns one row."""
    deadline = time.time() + timeout
    while time.time() < deadline:
        row = run_pg_query_one(cursor, query)
        if row is not None:
            return row
        time.sleep(interval)
    pytest.fail(f"row did not arrive within {timeout}s: {query}")


def test_ConnectorCreate(pg_cursor, dbvendor):
    name = getConnectorName(dbvendor)
    result = create_synchdb_connector(pg_cursor, dbvendor, name)
    assert result[0] == 0

    result = run_pg_query_one(pg_cursor, f"SELECT name, isactive, data->>'connector' FROM synchdb_conninfo WHERE name = '{name}'")
    assert result[0] == name
    assert result[1] == False
    if dbvendor in ('oracle', 'oracle23ai'):
        assert result[2] == 'oracle'
    else:
        assert result[2] == dbvendor

    result = run_pg_query_one(pg_cursor, f"SELECT synchdb_add_extra_conninfo('{name}', 'verify_ca', '/path/ks', 'kspass', '/path/ts/', 'tspass')")
    assert result[0] == 0

    result = run_pg_query_one(pg_cursor, f"SELECT data->>'ssl_mode', data->>'ssl_keystore', data->>'ssl_keystore_pass', data->>'ssl_truststore', data->>'ssl_truststore_pass' FROM synchdb_conninfo WHERE name = '{name}'")
    assert result[0] == "verify_ca"
    assert result[1] == "/path/ks"
    assert result[3] == "/path/ts/"

    stop_and_delete_synchdb_connector(pg_cursor, name)


def test_CreateExtraConninfo(pg_cursor, dbvendor):
    name = getConnectorName(dbvendor)
    dbname = getDbname(dbvendor).lower()
    result = create_synchdb_connector(pg_cursor, dbvendor, name)
    assert result[0] == 0

    row = run_pg_query_one(pg_cursor, f"SELECT synchdb_add_extra_conninfo('{name}', 'verify_ca', 'keystore', 'pass', 'truststore', 'pass')")
    assert row[0] == 0

    row = run_pg_query_one(pg_cursor, f"SELECT data->'ssl_mode', data->'ssl_keystore', data->'ssl_truststore' FROM synchdb_conninfo WHERE name = '{name}'")
    assert row[0] == "verify_ca"
    assert row[1] == "keystore"
    assert row[2] == "truststore"

    stop_and_delete_synchdb_connector(pg_cursor, name)


def test_RemoveExtraConninfo(pg_cursor, dbvendor):
    name = getConnectorName(dbvendor)
    dbname = getDbname(dbvendor).lower()
    result = create_synchdb_connector(pg_cursor, dbvendor, name)
    assert result[0] == 0

    row = run_pg_query_one(pg_cursor, f"SELECT synchdb_add_extra_conninfo('{name}', 'verify_ca', 'keystore', 'pass', 'truststore', 'pass')")
    assert row[0] == 0

    row = run_pg_query_one(pg_cursor, f"SELECT synchdb_del_extra_conninfo('{name}')")
    assert row[0] == 0

    row = run_pg_query_one(pg_cursor, f"SELECT data->'ssl_mode', data->'ssl_keystore', data->'ssl_truststore' FROM synchdb_conninfo WHERE name = '{name}'")
    assert row[0] == None
    assert row[1] == None
    assert row[2] == None

    stop_and_delete_synchdb_connector(pg_cursor, name)


def test_ConnectorStart(pg_cursor, dbvendor):
    name = getConnectorName(dbvendor)
    dbname = getDbname(dbvendor).lower()

    if dbvendor == "postgres":
        update_guc_conf(pg_cursor, "synchdb.snapshot_engine", "'fdw'", True)

    result = create_synchdb_connector(pg_cursor, dbvendor, name)
    assert result[0] == 0

    row = run_pg_query_one(pg_cursor, f"SELECT synchdb_start_engine_bgw('{name}')")
    assert row[0] == 0

    # oracle takes longer to start initial snapshot
    if dbvendor in ("oracle", "oracle23ai", "olr"):
        time.sleep(20)
    else:
        time.sleep(10)

    row = run_pg_query_one(pg_cursor, f"SELECT name, connector_type, pid, stage, state, err FROM synchdb_state_view WHERE name = '{name}'")
    assert row[0] == name
    if dbvendor in ('oracle', 'oracle23ai'):
        assert row[1] == 'oracle'
    else:
        assert row[1] == dbvendor
    assert row[2] > -1
    assert row[3] == "initial snapshot" or row[3] == "change data capture"
    assert row[4] == "polling"
    assert row[5] == "no error"

    stop_and_delete_synchdb_connector(pg_cursor, name)
    drop_default_pg_schema(pg_cursor, dbvendor)

    if dbvendor == "postgres":
        update_guc_conf(pg_cursor, "synchdb.snapshot_engine", "'debezium'", True)


def test_InitialSnapshotDBZ(pg_cursor, dbvendor):
    name = getConnectorName(dbvendor) + "_dbzsnap"
    dbname = getDbname(dbvendor).lower()
    schema = getSchema(dbvendor)
    
    if dbvendor == "postgres":
        # postgres in debezium snapshot needs to create tables manually
        run_pg_query_one(pg_cursor, f"CREATE SCHEMA IF NOT EXISTS {dbname}")
        run_pg_query_one(pg_cursor, f"CREATE TABLE {dbname}.orders (order_number int primary key, order_date timestamp without time zone, purchaser int, quantity int , product_id int)")

    result = create_and_start_synchdb_connector(pg_cursor, dbvendor, name, "initial")
    assert result == 0

    if dbvendor in ("oracle", "oracle23ai", "olr"):
        time.sleep(30)
    else:
        time.sleep(10)

    # check table counts
    pgtblcount = run_pg_query_one(pg_cursor, f"SELECT count(*) FROM information_schema.tables where table_schema='{dbname}' and table_type = 'BASE TABLE'")
    if dbvendor == "mysql":
        exttblcount = run_remote_query(dbvendor, f"SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = DATABASE()")
    elif dbvendor == "sqlserver":
        exttblcount = run_remote_query(dbvendor, f"SELECT COUNT(*) FROM information_schema.tables WHERE TABLE_CATALOG=DB_NAME() AND TABLE_SCHEMA=schema_name() AND TABLE_NAME NOT LIKE 'systranschemas%'")
    elif dbvendor == "postgres":
        exttblcount = run_remote_query(dbvendor, f"SELECT count(*) FROM information_schema.tables where table_schema='{schema}' and table_type = 'BASE TABLE'")
    else:
        exttblcount = run_remote_query(dbvendor, f"SELECT COUNT(*) FROM user_tables WHERE table_name NOT LIKE 'LOG_MINING%'")
    assert int(pgtblcount[0]) == int(exttblcount[0][0])
    
    # check row counts or orders table
    pgrowcount = run_pg_query_one(pg_cursor, f"SELECT count(*) FROM {dbname}.orders")
    extrowcount = run_remote_query(dbvendor, f"SELECT count(*) FROM orders")
    assert int(pgrowcount[0]) == int(extrowcount[0][0])

    if dbvendor != "postgres":
        # check table name mappings
        if dbvendor == "oracle23ai":
            rows = run_pg_query(pg_cursor, f"SELECT ext_tbname, pg_tbname FROM synchdb_att_view WHERE name = '{name}' AND type = 'oracle'")
        else:
            rows = run_pg_query(pg_cursor, f"SELECT ext_tbname, pg_tbname FROM synchdb_att_view WHERE name = '{name}' AND type = '{dbvendor}'")
        assert len(rows) > 0
        for row in rows:
            id = row[0].split(".")
            if len(id) == 3:
                assert id[0].lower() + "." + id[2].lower() == row[1]
            else:
                assert row[0].lower() == row[1]
        # check attname mappings
        if dbvendor == "oracle23ai":
            rows = run_pg_query(pg_cursor, f"SELECT ext_attname, pg_attname FROM synchdb_att_view WHERE name = '{name}' AND type = 'oracle'")
        else:
            rows = run_pg_query(pg_cursor, f"SELECT ext_attname, pg_attname FROM synchdb_att_view WHERE name = '{name}' AND type = '{dbvendor}'")
        assert len(rows) > 0
        for row in rows:
            assert row[0].lower() == row[1]

        # check data type mappings
        if dbvendor == "oracle23ai":
            rows = run_pg_query(pg_cursor, f"SELECT ext_atttypename, pg_atttypename FROM synchdb_att_view WHERE name = '{name}' AND type = 'oracle'")
        else:
            rows = run_pg_query(pg_cursor, f"SELECT ext_atttypename, pg_atttypename FROM synchdb_att_view WHERE name = '{name}' AND type = '{dbvendor}'")
        assert len(rows) > 0
        for row in rows:
            assert verify_default_type_mappings(row[0], row[1], dbvendor) == True

    # check data consistency of orders table
    pgrow = run_pg_query_one(pg_cursor, f"SELECT order_number, order_date, purchaser, quantity, product_id FROM {dbname}.orders WHERE order_number = 10003")
    extrow = run_remote_query(dbvendor, f"SELECT order_number, order_date, purchaser, quantity, product_id FROM orders WHERE order_number = 10003")
    assert int(pgrow[0]) == int(extrow[0][0])
    if dbvendor in ("oracle", "oracle23ai", "olr"):
        assert pgrow[1] == datetime.strptime(extrow[0][1], '%d-%b-%y')
    elif dbvendor == "postgres":
        assert pgrow[1] == datetime.strptime(extrow[0][1], '%Y-%m-%d %H:%M:%S')
    else:
        assert pgrow[1] == datetime.strptime(extrow[0][1], '%Y-%m-%d').date()
    assert int(pgrow[2]) == int(extrow[0][2])
    assert int(pgrow[3]) == int(extrow[0][3])
    assert int(pgrow[4]) == int(extrow[0][4])

    stop_and_delete_synchdb_connector(pg_cursor, name)
    drop_default_pg_schema(pg_cursor, dbvendor)
    drop_repslot_and_pub(dbvendor, name, "postgres")


@pytest.mark.parametrize("scenario", ["off", "on", "disconnect"])
def test_fdw_snapshot_selected_table_locks(pg_cursor, dbvendor, scenario):
    if dbvendor not in ("mysql", "sqlserver"):
        pytest.skip("source table locks apply to MySQL and SQL Server")
    fdw = "mysql_fdw" if dbvendor == "mysql" else "tds_fdw"
    pg_cursor.execute("SELECT 1 FROM pg_available_extensions WHERE name = %s", (fdw,))
    if pg_cursor.fetchone() is None:
        pytest.skip(f"{fdw} is not installed")

    db = getDbname(dbvendor).lower()
    schema = getSchema(dbvendor) or db
    locking = "off" if scenario == "off" else "on"
    name = f"{dbvendor}_locks_{scenario}"
    if dbvendor == "mysql":
        lock_query = """
            SELECT object_name, processlist_id FROM performance_schema.metadata_locks l
              JOIN performance_schema.threads t ON t.thread_id = l.owner_thread_id
             WHERE object_schema = DATABASE() AND object_type = 'TABLE'
               AND lock_status = 'GRANTED' AND lock_type = 'SHARED_READ_ONLY'
        """
    else:
        lock_query = """
            SELECT OBJECT_NAME(resource_associated_entity_id), request_session_id
              FROM sys.dm_tran_locks
             WHERE resource_database_id = DB_ID() AND resource_type = 'OBJECT'
               AND request_status = 'GRANT' AND request_mode = 'S'
               AND OBJECT_SCHEMA_NAME(resource_associated_entity_id) = 'dbo'
        """

    guc = "synchdb.fdw_snapshot_lock_tables"
    old_locks = run_pg_query_one(pg_cursor, "SHOW synchdb.fdw_snapshot_lock_tables")[0]
    old_engine = run_pg_query_one(pg_cursor, "SHOW synchdb.snapshot_engine")[0]
    assert create_synchdb_connector(pg_cursor, dbvendor, name)[0] == 0
    try:
        update_guc_conf(pg_cursor, guc, locking, True)
        update_guc_conf(pg_cursor, "synchdb.snapshot_engine", "'fdw'", True)
        tables = f"{schema}.orders,{schema}.products"
        pg_cursor.execute(
            "UPDATE synchdb_conninfo SET data = jsonb_set(data, '{table}', to_jsonb(%s::text)) "
            "WHERE name = %s", (tables, name))
        pg_cursor.execute(f"CREATE SCHEMA IF NOT EXISTS {db}")
        pg_cursor.execute(f"CREATE TABLE {db}.orders (dummy int)")
        pg_cursor.execute(f"INSERT INTO {db}.orders VALUES (719)")

        # Hold the worker at destination table replacement, after it read the cutoff.
        blocker = psycopg2.connect(pg_cursor.connection.dsn)
        try:
            with blocker.cursor() as cur:
                cur.execute(f"LOCK TABLE {db}.orders IN ACCESS SHARE MODE")
            pg_cursor.execute("SELECT synchdb_start_engine_bgw(%s, 'initial')", (name,))
            assert pg_cursor.fetchone()[0] == 0
            wait_for_pg_row(pg_cursor,
                f"SELECT 1 FROM pg_locks WHERE relation = '{db}.orders'::regclass AND NOT granted")
            held = run_remote_query(dbvendor, lock_query)
            assert {row[0] for row in held} == ({"orders", "products"} if locking == "on" else set())
            if scenario == "disconnect":
                session_id, = {int(row[1]) for row in held}
                run_remote_query(dbvendor, f"KILL {session_id}")
        finally:
            blocker.close()

        if scenario == "disconnect":
            wait_for_pg_row(pg_cursor, f"""
                SELECT 1 FROM synchdb_state_view
                WHERE name = '{name}' AND pid <= 0 AND state = 'stopped'
            """)
            assert run_pg_query_one(pg_cursor, f"SELECT dummy FROM {db}.orders") == (719,)
            assert run_pg_query_one(pg_cursor, f"SELECT to_regclass('{db}.products')") == (None,)
            pg_cursor.execute("SELECT synchdb_start_engine_bgw(%s, 'initial')", (name,))
            assert pg_cursor.fetchone()[0] == 0
            # The old worker's error remains visible until the new worker initializes.
            wait_for_pg_row(pg_cursor, f"""
                SELECT 1 FROM synchdb_state_view
                WHERE name = '{name}' AND pid > 0 AND state <> 'stopped'
            """)
        wait_for_connector_cdc(pg_cursor, name)
        assert not run_remote_query(dbvendor, lock_query)
        for table in ("orders", "products"):
            expected = int(run_remote_query(dbvendor, f"SELECT count(*) FROM {table}")[0][0])
            assert run_pg_query_one(pg_cursor, f"SELECT count(*) FROM {db}.{table}")[0] == expected
    finally:
        stop_and_delete_synchdb_connector(pg_cursor, name)
        drop_default_pg_schema(pg_cursor, dbvendor)
        update_guc_conf(pg_cursor, guc, old_locks, True)
        update_guc_conf(pg_cursor, "synchdb.snapshot_engine", f"'{old_engine}'", True)


def test_InitialSnapshotFDW(pg_cursor, dbvendor):
    name = getConnectorName(dbvendor) + "_fdwsnap"
    dbname = getDbname(dbvendor).lower()
    schema = getSchema(dbvendor)

    if dbvendor == "mysql":
        isfdw = run_pg_query_one(pg_cursor, f"SELECT EXISTS ( SELECT 1 FROM pg_available_extensions WHERE name = 'mysql_fdw' ) AS mysql_fdw_available")
        if isfdw[0] == False:
            pytest.skip("mysql_fdw is not available for install")
    elif dbvendor == "sqlserver":
        isfdw = run_pg_query_one(pg_cursor, f"SELECT EXISTS ( SELECT 1 FROM pg_available_extensions WHERE name = 'tds_fdw' ) AS tds_fdw_available")
        if isfdw[0] == False:
            pytest.skip("tds_fdw is not available for install")
    elif dbvendor == "postgres":
        isfdw = run_pg_query_one(pg_cursor, f"SELECT EXISTS ( SELECT 1 FROM pg_available_extensions WHERE name = 'postgres_fdw' ) AS postgres_fdw_available")
        if isfdw[0] == False:
            pytest.skip("postgres_fdw is not available for install")
    else:
        isfdw = run_pg_query_one(pg_cursor, f"SELECT EXISTS ( SELECT 1 FROM pg_available_extensions WHERE name = 'oracle_fdw' ) AS oracle_fdw_available")
        if isfdw[0] == False:
            pytest.skip("oracle_fdw is not available for install")

    update_guc_conf(pg_cursor, "synchdb.snapshot_engine", "'fdw'", True)
    update_guc_conf(pg_cursor, "synchdb.letter_casing_strategy", "'lowercase'", True)

    result = create_and_start_synchdb_connector(pg_cursor, dbvendor, name, "initial")
    assert result == 0

    wait_for_connector_cdc(pg_cursor, name, timeout=240)

    # check table counts
    pgtblcount = run_pg_query_one(pg_cursor, f"SELECT count(*) FROM information_schema.tables where table_schema='{dbname}' and table_type = 'BASE TABLE'")
    if dbvendor == "mysql":
        exttblcount = run_remote_query(dbvendor, f"SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = DATABASE()")
    elif dbvendor == "sqlserver":
        exttblcount = run_remote_query(dbvendor, f"SELECT COUNT(*) FROM information_schema.tables WHERE TABLE_CATALOG=DB_NAME() AND TABLE_SCHEMA=schema_name() AND TABLE_NAME NOT LIKE 'systranschemas%'")
    elif dbvendor == "postgres":
        exttblcount = run_remote_query(dbvendor, f"SELECT count(*) FROM information_schema.tables where table_schema='{schema}' and table_type = 'BASE TABLE'")
    else:
        exttblcount = run_remote_query(dbvendor, f"SELECT COUNT(*) FROM user_tables WHERE table_name NOT LIKE 'LOG_MINING%'")

    assert int(pgtblcount[0]) == int(exttblcount[0][0])

    # check row counts or orders table
    pgrowcount = run_pg_query_one(pg_cursor, f"SELECT count(*) FROM {dbname}.orders")
    extrowcount = run_remote_query(dbvendor, f"SELECT count(*) FROM orders")
    assert int(pgrowcount[0]) == int(extrowcount[0][0])

    # check table name mappings
    if dbvendor == "oracle23ai":
        rows = run_pg_query(pg_cursor, f"SELECT ext_tbname, pg_tbname FROM synchdb_att_view WHERE name = '{name}' AND type = 'oracle'")
    else:
        rows = run_pg_query(pg_cursor, f"SELECT ext_tbname, pg_tbname FROM synchdb_att_view WHERE name = '{name}' AND type = '{dbvendor}'")
    assert len(rows) > 0
    for row in rows:
        id = row[0].split(".")
        if len(id) == 3:
            assert id[0].lower() + "." + id[2].lower() == row[1]
        else:
            assert row[0].lower() == row[1]

    # check attname mappings
    if dbvendor == "oracle23ai":
        rows = run_pg_query(pg_cursor, f"SELECT ext_attname, pg_attname FROM synchdb_att_view WHERE name = '{name}' AND type = 'oracle'")
    else:
        rows = run_pg_query(pg_cursor, f"SELECT ext_attname, pg_attname FROM synchdb_att_view WHERE name = '{name}' AND type = '{dbvendor}'")
    assert len(rows) > 0
    for row in rows:
        assert row[0].lower() == row[1]

    # check data type mappings
    if dbvendor == "oracle23ai":
        rows = run_pg_query(pg_cursor, f"SELECT ext_atttypename, pg_atttypename FROM synchdb_att_view WHERE name = '{name}' AND type = 'oracle'")
    else:
        rows = run_pg_query(pg_cursor, f"SELECT ext_atttypename, pg_atttypename FROM synchdb_att_view WHERE name = '{name}' AND type = '{dbvendor}'")
    assert len(rows) > 0
    for row in rows:
        assert verify_default_type_mappings(row[0], row[1], dbvendor) == True

    # check data consistency of orders table
    pgrow = run_pg_query_one(pg_cursor, f"SELECT order_number, order_date, purchaser, quantity, product_id FROM {dbname}.orders WHERE order_number = 10003")
    extrow = run_remote_query(dbvendor, f"SELECT order_number, order_date, purchaser, quantity, product_id FROM orders WHERE order_number = 10003")
    assert int(pgrow[0]) == int(extrow[0][0])
    if dbvendor in ("oracle", "oracle23ai", "olr"):
        assert pgrow[1] == datetime.strptime(extrow[0][1], '%d-%b-%y')
    elif dbvendor == "postgres":
        assert pgrow[1] == datetime.strptime(extrow[0][1], '%Y-%m-%d %H:%M:%S')
    else:
        assert pgrow[1] == datetime.strptime(extrow[0][1], '%Y-%m-%d').date()
    assert int(pgrow[2]) == int(extrow[0][2])
    assert int(pgrow[3]) == int(extrow[0][3])
    assert int(pgrow[4]) == int(extrow[0][4])

    # test cdc now
    if dbvendor in ("postgres", "mysql"):
        query = """
            INSERT INTO orders(order_number, order_date, purchaser, quantity,
            product_id) VALUES (10005, '2025-12-12', 1002, 10000, 102);
        """
    elif dbvendor == "sqlserver":
        query = """
            INSERT INTO orders(order_date, purchaser, quantity, product_id)
            VALUES ('2025-12-12', 1002, 10000, 102);
        """
    else:
        query = """
            INSERT INTO orders(order_number, order_date, purchaser, quantity,
            product_id) VALUES (10005, TO_DATE('2025-12-12', 'YYYY-MM-DD'),
            1002, 10000, 102);
        """
    
    run_remote_query(dbvendor, query)
    pgrow = wait_for_pg_row(
        pg_cursor,
        f"SELECT order_number, order_date, purchaser, quantity, product_id "
        f"FROM {dbname}.orders WHERE order_number >= 10005",
        timeout=120)
    assert pgrow != None
    assert int(pgrow[3]) == 10000

    stop_and_delete_synchdb_connector(pg_cursor, name)
    drop_default_pg_schema(pg_cursor, dbvendor)
    run_remote_query(dbvendor, f"DELETE FROM orders WHERE order_number > 10004")
    update_guc_conf(pg_cursor, "synchdb.snapshot_engine", "'debezium'", True)
    drop_repslot_and_pub(dbvendor, name, "postgres")
    time.sleep(10)


def test_InitialSnapshotDBZ_uppercase(pg_cursor, dbvendor):
    
    if dbvendor == "oracle23ai":
        restart_remote_db(dbvendor)

    name = getConnectorName(dbvendor) + "_dbzsnap_upper"
    dbname = getDbname(dbvendor).upper()
    schema = getSchema(dbvendor)

    update_guc_conf(pg_cursor, "synchdb.letter_casing_strategy", "'uppercase'", True)

    if dbvendor == "postgres":
        # postgres in debezium snapshot needs to create tables manually
        run_pg_query_one(pg_cursor, f"CREATE SCHEMA IF NOT EXISTS \"{dbname}\"")
        run_pg_query_one(pg_cursor, f"CREATE TABLE \"{dbname}\".\"ORDERS\" (\"ORDER_NUMBER\" int primary key, \"ORDER_DATE\" timestamp without time zone, \"PURCHASER\" int, \"QUANTITY\" int , \"PRODUCT_ID\" int)")

    result = create_and_start_synchdb_connector(pg_cursor, dbvendor, name, "initial")
    assert result == 0

    if dbvendor in ("oracle", "oracle23ai", "olr"):
        time.sleep(30)
    else:
        time.sleep(10)

    # check table counts
    pgtblcount = run_pg_query_one(pg_cursor, f"SELECT count(*) FROM information_schema.tables where table_schema='{dbname}' and table_type = 'BASE TABLE'")
    if dbvendor == "mysql":
        exttblcount = run_remote_query(dbvendor, f"SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = DATABASE()")
    elif dbvendor == "sqlserver":
        exttblcount = run_remote_query(dbvendor, f"SELECT COUNT(*) FROM information_schema.tables WHERE TABLE_CATALOG=DB_NAME() AND TABLE_SCHEMA=schema_name() AND TABLE_NAME NOT LIKE 'systranschemas%'")
    elif dbvendor == "postgres":
        exttblcount = run_remote_query(dbvendor, f"SELECT count(*) FROM information_schema.tables where table_schema='{schema}' and table_type = 'BASE TABLE'")
    else:
        exttblcount = run_remote_query(dbvendor, f"SELECT COUNT(*) FROM user_tables WHERE table_name NOT LIKE 'LOG_MINING%'")
    assert int(pgtblcount[0]) == int(exttblcount[0][0])

    # check row counts or orders table
    pgrowcount = run_pg_query_one(pg_cursor, f"SELECT count(*) FROM \"{dbname}\".\"ORDERS\"")
    extrowcount = run_remote_query(dbvendor, f"SELECT count(*) FROM orders")
    assert int(pgrowcount[0]) == int(extrowcount[0][0])

    if dbvendor != "postgres":
        # check table name mappings
        if dbvendor == "oracle23ai":
            rows = run_pg_query(pg_cursor, f"SELECT ext_tbname, pg_tbname FROM synchdb_att_view WHERE name = '{name}' AND type = 'oracle'")
        else:
            rows = run_pg_query(pg_cursor, f"SELECT ext_tbname, pg_tbname FROM synchdb_att_view WHERE name = '{name}' AND type = '{dbvendor}'")
        assert len(rows) > 0
        for row in rows:
            id = row[0].split(".")
            if len(id) == 3:
                assert id[0].upper() + "." + id[2].upper() == row[1]
            else:
                assert row[0].upper() == row[1]

        # check attname mappings
        if dbvendor == "oracle23ai":
            rows = run_pg_query(pg_cursor, f"SELECT ext_attname, pg_attname FROM synchdb_att_view WHERE name = '{name}' AND type = 'oracle'")
        else:
            rows = run_pg_query(pg_cursor, f"SELECT ext_attname, pg_attname FROM synchdb_att_view WHERE name = '{name}' AND type = '{dbvendor}'")
        assert len(rows) > 0
        for row in rows:
            assert row[0].upper() == row[1]

        # check data type mappings
        if dbvendor == "oracle23ai":
            rows = run_pg_query(pg_cursor, f"SELECT ext_atttypename, pg_atttypename FROM synchdb_att_view WHERE name = '{name}' AND type = 'oracle'")
        else:
            rows = run_pg_query(pg_cursor, f"SELECT ext_atttypename, pg_atttypename FROM synchdb_att_view WHERE name = '{name}' AND type = '{dbvendor}'")
        assert len(rows) > 0
        for row in rows:
            assert verify_default_type_mappings(row[0], row[1], dbvendor) == True

    # check data consistency of orders table
    pgrow = run_pg_query_one(pg_cursor, f"SELECT \"ORDER_NUMBER\", \"ORDER_DATE\", \"PURCHASER\", \"QUANTITY\", \"PRODUCT_ID\" FROM \"{dbname}\".\"ORDERS\" WHERE \"ORDER_NUMBER\" = 10003")
    extrow = run_remote_query(dbvendor, f"SELECT order_number, order_date, purchaser, quantity, product_id FROM orders WHERE order_number = 10003")
    assert int(pgrow[0]) == int(extrow[0][0])
    if dbvendor in ("oracle", "oracle23ai", "olr"):
        assert pgrow[1] == datetime.strptime(extrow[0][1], '%d-%b-%y')
    elif dbvendor == "postgres":
        assert pgrow[1] == datetime.strptime(extrow[0][1], '%Y-%m-%d %H:%M:%S')
    else:
        assert pgrow[1] == datetime.strptime(extrow[0][1], '%Y-%m-%d').date()
    assert int(pgrow[2]) == int(extrow[0][2])
    assert int(pgrow[3]) == int(extrow[0][3])
    assert int(pgrow[4]) == int(extrow[0][4])

    # test cdc now
    if dbvendor == "mysql":
        query = """
            INSERT INTO orders(order_number, order_date, purchaser, quantity,
            product_id) VALUES (10005, '2025-12-12', 1002, 10000, 102);
        """
    elif dbvendor == "sqlserver":
        query = """
            INSERT INTO orders(order_date, purchaser, quantity, product_id) VALUES
            ('2025-12-12', 1002, 10000, 102)
        """
    elif dbvendor == "postgres":
        query = """
            INSERT INTO orders(order_number, order_date, purchaser, quantity,
            product_id) VALUES (10005, '2025-12-12', 1002, 10000, 102);
        """
    else:
        query = """
            INSERT INTO orders(order_number, order_date, purchaser, quantity,
            product_id) VALUES (10005, TO_DATE('2025-12-12', 'YYYY-MM-DD'),
            1002, 10000, 102);
        """

    run_remote_query(dbvendor, query)
    if dbvendor in ("oracle", "olr"):
        time.sleep(50)
    elif dbvendor == "oracle23ai":
        time.sleep(80)
    else:
        time.sleep(10)

    pgrow = run_pg_query_one(pg_cursor, f"SELECT \"ORDER_NUMBER\", \"ORDER_DATE\", \"PURCHASER\", \"QUANTITY\", \"PRODUCT_ID\" FROM \"{dbname}\".\"ORDERS\" WHERE \"ORDER_NUMBER\" >= 10005")
    assert pgrow != None
    assert int(pgrow[3]) == 10000

    stop_and_delete_synchdb_connector(pg_cursor, name)
    drop_default_pg_schema(pg_cursor, dbvendor)
    run_remote_query(dbvendor, f"DELETE FROM orders WHERE order_number > 10004")
    update_guc_conf(pg_cursor, "synchdb.letter_casing_strategy", "'lowercase'", True)
    drop_repslot_and_pub(dbvendor, name, "postgres")
    time.sleep(10)


def test_InitialSnapshotFDW_uppercase(pg_cursor, dbvendor):
    name = getConnectorName(dbvendor) + "_fdwsnap_upper"
    dbname = getDbname(dbvendor).upper()
    schema = getSchema(dbvendor)

    if dbvendor == "mysql":
        isfdw = run_pg_query_one(pg_cursor, f"SELECT EXISTS ( SELECT 1 FROM pg_available_extensions WHERE name = 'mysql_fdw' ) AS mysql_fdw_available")
        if isfdw[0] == False:
            print ("test_InitialSnapshotFDW_uppercase skipped - mysql_fdw not available for install")
            assert True
            return
    elif dbvendor == "sqlserver":
        isfdw = run_pg_query_one(pg_cursor, f"SELECT EXISTS ( SELECT 1 FROM pg_available_extensions WHERE name = 'tds_fdw' ) AS tds_fdw_available")
        if isfdw[0] == False:
            print ("test_InitialSnapshotFDW_uppercase skipped - tds_fdw not available for install")
            assert True
            return
    elif dbvendor == "postgres":
        isfdw = run_pg_query_one(pg_cursor, f"SELECT EXISTS ( SELECT 1 FROM pg_available_extensions WHERE name = 'postgres_fdw' ) AS postgres_fdw_available")
        if isfdw[0] == False:
            print ("test_InitialSnapshotFDW_uppercase skipped - postgres_fdw not available for install")
            assert True
            return
    else:
        isfdw = run_pg_query_one(pg_cursor, f"SELECT EXISTS ( SELECT 1 FROM pg_available_extensions WHERE name = 'oracle_fdw' ) AS oracle_fdw_available")
        if isfdw[0] == False:
            print ("test_InitialSnapshotFDW_uppercase skipped - oracle_fdw not available for install")
            assert True
            return

    update_guc_conf(pg_cursor, "synchdb.snapshot_engine", "'fdw'", True)
    update_guc_conf(pg_cursor, "synchdb.letter_casing_strategy", "'uppercase'", True)

    result = create_and_start_synchdb_connector(pg_cursor, dbvendor, name, "initial")
    assert result == 0

    if dbvendor in ("oracle", "oracle23ai", "olr"):
        time.sleep(80)
    else:
        time.sleep(10)

    # check table counts
    pgtblcount = run_pg_query_one(pg_cursor, f"SELECT count(*) FROM information_schema.tables where table_schema='{dbname}' and table_type = 'BASE TABLE'")
    if dbvendor == "mysql":
        exttblcount = run_remote_query(dbvendor, f"SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = DATABASE()")
    elif dbvendor == "sqlserver":
        exttblcount = run_remote_query(dbvendor, f"SELECT COUNT(*) FROM information_schema.tables WHERE TABLE_CATALOG=DB_NAME() AND TABLE_SCHEMA=schema_name() AND TABLE_NAME NOT LIKE 'systranschemas%'")
    elif dbvendor == "postgres":
        exttblcount = run_remote_query(dbvendor, f"SELECT count(*) FROM information_schema.tables where table_schema='{schema}' and table_type = 'BASE TABLE'")
    else:
        exttblcount = run_remote_query(dbvendor, f"SELECT COUNT(*) FROM user_tables WHERE table_name NOT LIKE 'LOG_MINING%'")
    assert int(pgtblcount[0]) == int(exttblcount[0][0])

    # check row counts or orders table
    pgrowcount = run_pg_query_one(pg_cursor, f"SELECT count(*) FROM \"{dbname}\".\"ORDERS\"")
    extrowcount = run_remote_query(dbvendor, f"SELECT count(*) FROM orders")
    assert int(pgrowcount[0]) == int(extrowcount[0][0])

    # check table name mappings
    if dbvendor == "oracle23ai":
        rows = run_pg_query(pg_cursor, f"SELECT ext_tbname, pg_tbname FROM synchdb_att_view WHERE name = '{name}' AND type = 'oracle'")
    else:
        rows = run_pg_query(pg_cursor, f"SELECT ext_tbname, pg_tbname FROM synchdb_att_view WHERE name = '{name}' AND type = '{dbvendor}'")
    assert len(rows) > 0
    for row in rows:
        id = row[0].split(".")
        if len(id) == 3:
            assert id[0].upper() + "." + id[2].upper() == row[1]
        else:
            assert row[0].upper() == row[1]

    # check attname mappings
    if dbvendor == "oracle23ai":
        rows = run_pg_query(pg_cursor, f"SELECT ext_attname, pg_attname FROM synchdb_att_view WHERE name = '{name}' AND type = 'oracle'")
    else:
        rows = run_pg_query(pg_cursor, f"SELECT ext_attname, pg_attname FROM synchdb_att_view WHERE name = '{name}' AND type = '{dbvendor}'")
    assert len(rows) > 0
    for row in rows:
        assert row[0].upper() == row[1]

    # check data type mappings
    if dbvendor == "oracle23ai":
        rows = run_pg_query(pg_cursor, f"SELECT ext_atttypename, pg_atttypename FROM synchdb_att_view WHERE name = '{name}' AND type = 'oracle'")
    else:
        rows = run_pg_query(pg_cursor, f"SELECT ext_atttypename, pg_atttypename FROM synchdb_att_view WHERE name = '{name}' AND type = '{dbvendor}'")
    assert len(rows) > 0
    for row in rows:
        assert verify_default_type_mappings(row[0], row[1], dbvendor) == True

    # check data consistency of orders table
    pgrow = run_pg_query_one(pg_cursor, f"SELECT \"ORDER_NUMBER\", \"ORDER_DATE\", \"PURCHASER\", \"QUANTITY\", \"PRODUCT_ID\" FROM \"{dbname}\".\"ORDERS\" WHERE \"ORDER_NUMBER\" = 10003")
    extrow = run_remote_query(dbvendor, f"SELECT order_number, order_date, purchaser, quantity, product_id FROM orders WHERE order_number = 10003")
    assert int(pgrow[0]) == int(extrow[0][0])
    if dbvendor in ("oracle", "oracle23ai", "olr"):
        assert pgrow[1] == datetime.strptime(extrow[0][1], '%d-%b-%y')
    elif dbvendor == "postgres":
        assert pgrow[1] == datetime.strptime(extrow[0][1], '%Y-%m-%d %H:%M:%S')
    else:
        assert pgrow[1] == datetime.strptime(extrow[0][1], '%Y-%m-%d').date()
    assert int(pgrow[2]) == int(extrow[0][2])
    assert int(pgrow[3]) == int(extrow[0][3])
    assert int(pgrow[4]) == int(extrow[0][4])

    # test cdc now
    if dbvendor == "mysql":
        query = """
            INSERT INTO orders(order_number, order_date, purchaser, quantity,
            product_id) VALUES (10005, "2025-12-12", 1002, 10000, 102)
        """
    elif dbvendor == "sqlserver":
        query = """
            INSERT INTO orders(order_date, purchaser, quantity, product_id) VALUES
            ('2025-12-12', 1002, 10000, 102)
        """
    elif dbvendor == "postgres":
        query = """
            INSERT INTO orders(order_number, order_date, purchaser, quantity,
            product_id) VALUES (10005, '2025-12-12', 1002, 10000, 102);
        """
    else:
        query = """
            INSERT INTO orders(order_number, order_date, purchaser, quantity,
            product_id) VALUES (10005, TO_DATE('2025-12-12', 'YYYY-MM-DD'),
            1002, 10000, 102);
        """

    run_remote_query(dbvendor, query)
    if dbvendor in ("oracle", "oracle23ai", "olr"):
        time.sleep(50)
    else:
        time.sleep(10)

    pgrow = run_pg_query_one(pg_cursor, f"SELECT \"ORDER_NUMBER\", \"ORDER_DATE\", \"PURCHASER\", \"QUANTITY\", \"PRODUCT_ID\" FROM \"{dbname}\".\"ORDERS\" WHERE \"ORDER_NUMBER\" >= 10005")
    assert pgrow != None
    assert int(pgrow[3]) == 10000

    stop_and_delete_synchdb_connector(pg_cursor, name)
    drop_default_pg_schema(pg_cursor, dbvendor)
    run_remote_query(dbvendor, f"DELETE FROM orders WHERE order_number > 10004")
    update_guc_conf(pg_cursor, "synchdb.snapshot_engine", "'debezium'", True)
    update_guc_conf(pg_cursor, "synchdb.letter_casing_strategy", "'lowercase'", True)
    drop_repslot_and_pub(dbvendor, name, "postgres")
    time.sleep(10)


def test_InitialSnapshotDBZ_asis(pg_cursor, dbvendor):
    
    if dbvendor == "oracle23ai":
        restart_remote_db(dbvendor)
    
    name = getConnectorName(dbvendor) + "_dbzsnap_asis"
    dbname = getDbname(dbvendor)
    schema = getSchema(dbvendor)

    if dbvendor == "postgres":
        # postgres in debezium snapshot needs to create tables manually
        run_pg_query_one(pg_cursor, f"CREATE SCHEMA IF NOT EXISTS {dbname}")
        run_pg_query_one(pg_cursor, f"CREATE TABLE {dbname}.orders (order_number int primary key, order_date timestamp without time zone, purchaser int, quantity int , product_id int)")

    update_guc_conf(pg_cursor, "synchdb.letter_casing_strategy", "'asis'", True)

    result = create_and_start_synchdb_connector(pg_cursor, dbvendor, name, "initial")
    assert result == 0

    if dbvendor in ("oracle", "oracle23ai", "olr"):
        time.sleep(30)
    else:
        time.sleep(10)

    # check table counts
    pgtblcount = run_pg_query_one(pg_cursor, f"SELECT count(*) FROM information_schema.tables where table_schema='{dbname}' and table_type = 'BASE TABLE'")
    if dbvendor == "mysql":
        exttblcount = run_remote_query(dbvendor, f"SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = DATABASE()")
    elif dbvendor == "sqlserver":
        exttblcount = run_remote_query(dbvendor, f"SELECT COUNT(*) FROM information_schema.tables WHERE TABLE_CATALOG=DB_NAME() AND TABLE_SCHEMA=schema_name() AND TABLE_NAME NOT LIKE 'systranschemas%'")
    elif dbvendor == "postgres":
        exttblcount = run_remote_query(dbvendor, f"SELECT count(*) FROM information_schema.tables where table_schema='{schema}' and table_type = 'BASE TABLE'")
    else:
        exttblcount = run_remote_query(dbvendor, f"SELECT COUNT(*) FROM user_tables WHERE table_name NOT LIKE 'LOG_MINING%'")
    assert int(pgtblcount[0]) == int(exttblcount[0][0])

    # check row counts or orders table
    if dbvendor in ("oracle", "oracle23ai", "olr"):
        pgrowcount = run_pg_query_one(pg_cursor, f"SELECT count(*) FROM \"{dbname}\".\"ORDERS\"")
    else:
        pgrowcount = run_pg_query_one(pg_cursor, f"SELECT count(*) FROM \"{dbname}\".\"orders\"")
    extrowcount = run_remote_query(dbvendor, f"SELECT count(*) FROM orders")
    assert int(pgrowcount[0]) == int(extrowcount[0][0])

    if dbvendor != "postgres":
        # check table name mappings
        if dbvendor == "oracle23ai":
            rows = run_pg_query(pg_cursor, f"SELECT ext_tbname, pg_tbname FROM synchdb_att_view WHERE name = '{name}' AND type = 'oracle'")
        else:
            rows = run_pg_query(pg_cursor, f"SELECT ext_tbname, pg_tbname FROM synchdb_att_view WHERE name = '{name}' AND type = '{dbvendor}'")
        assert len(rows) > 0
        for row in rows:
            id = row[0].split(".")
            if len(id) == 3:
                assert id[0] + "." + id[2] == row[1]
            else:
                assert row[0] == row[1]

        # check attname mappings
        if dbvendor == "oracle23ai":
            rows = run_pg_query(pg_cursor, f"SELECT ext_attname, pg_attname FROM synchdb_att_view WHERE name = '{name}' AND type = 'oracle'")
        else:
            rows = run_pg_query(pg_cursor, f"SELECT ext_attname, pg_attname FROM synchdb_att_view WHERE name = '{name}' AND type = '{dbvendor}'")
        assert len(rows) > 0
        for row in rows:
            assert row[0] == row[1]

        # check data type mappings
        if dbvendor == "oracle23ai":
            rows = run_pg_query(pg_cursor, f"SELECT ext_atttypename, pg_atttypename FROM synchdb_att_view WHERE name = '{name}' AND type = 'oracle'")
        else:
            rows = run_pg_query(pg_cursor, f"SELECT ext_atttypename, pg_atttypename FROM synchdb_att_view WHERE name = '{name}' AND type = '{dbvendor}'")
        assert len(rows) > 0
        for row in rows:
            assert verify_default_type_mappings(row[0], row[1], dbvendor) == True

    # check data consistency of orders table
    if dbvendor in ("oracle", "oracle23ai", "olr"):
        pgrow = run_pg_query_one(pg_cursor, f"SELECT \"ORDER_NUMBER\", \"ORDER_DATE\", \"PURCHASER\", \"QUANTITY\", \"PRODUCT_ID\" FROM \"{dbname}\".\"ORDERS\" WHERE \"ORDER_NUMBER\" = 10003")
    else:
        pgrow = run_pg_query_one(pg_cursor, f"SELECT order_number, order_date, purchaser, quantity, product_id FROM \"{dbname}\".orders WHERE order_number = 10003")
    extrow = run_remote_query(dbvendor, f"SELECT order_number, order_date, purchaser, quantity, product_id FROM orders WHERE order_number = 10003")
    assert int(pgrow[0]) == int(extrow[0][0])
    if dbvendor in ("oracle", "oracle23ai", "olr"):
        assert pgrow[1] == datetime.strptime(extrow[0][1], '%d-%b-%y')
    elif dbvendor == "postgres":
        assert pgrow[1] == datetime.strptime(extrow[0][1], '%Y-%m-%d %H:%M:%S')
    else:
        assert pgrow[1] == datetime.strptime(extrow[0][1], '%Y-%m-%d').date()
    assert int(pgrow[2]) == int(extrow[0][2])
    assert int(pgrow[3]) == int(extrow[0][3])
    assert int(pgrow[4]) == int(extrow[0][4])

    # test cdc now
    if dbvendor == "mysql":
        query = """
            INSERT INTO orders(order_number, order_date, purchaser, quantity,
            product_id) VALUES (10005, '2025-12-12', 1002, 10000, 102)
        """
    elif dbvendor == "sqlserver":
        query = """
            INSERT INTO orders(order_date, purchaser, quantity, product_id) VALUES
            ('2025-12-12', 1002, 10000, 102)
        """
    elif dbvendor == "postgres":
        query = """
            INSERT INTO orders(order_number, order_date, purchaser, quantity,
            product_id) VALUES (10005, '2025-12-12', 1002, 10000, 102);
        """
    else:
        query = """
            INSERT INTO orders(order_number, order_date, purchaser, quantity,
            product_id) VALUES (10005, TO_DATE('2025-12-12', 'YYYY-MM-DD'),
            1002, 10000, 102);
        """

    run_remote_query(dbvendor, query)
    if dbvendor in ("oracle", "olr"):
        time.sleep(50)
    elif dbvendor == "oracle23ai":
        time.sleep(100)
    else:
        time.sleep(10)

    if dbvendor in ("oracle", "oracle23ai", "olr"):
        pgrow = run_pg_query_one(pg_cursor, f"SELECT \"ORDER_NUMBER\", \"ORDER_DATE\", \"PURCHASER\", \"QUANTITY\", \"PRODUCT_ID\" FROM \"{dbname}\".\"ORDERS\" WHERE \"ORDER_NUMBER\" >= 10005")
    else:
        pgrow = run_pg_query_one(pg_cursor, f"SELECT order_number, order_date, purchaser, quantity, product_id FROM \"{dbname}\".orders WHERE order_number >= 10005")
    assert pgrow != None
    assert int(pgrow[3]) == 10000

    stop_and_delete_synchdb_connector(pg_cursor, name)
    drop_default_pg_schema(pg_cursor, dbvendor)
    run_remote_query(dbvendor, f"DELETE FROM orders WHERE order_number > 10004")
    update_guc_conf(pg_cursor, "synchdb.letter_casing_strategy", "'lowercase'", True)
    drop_repslot_and_pub(dbvendor, name, "postgres")
    time.sleep(10)


def test_InitialSnapshotFDW_asis(pg_cursor, dbvendor):

    if dbvendor == "oracle23ai":
        restart_remote_db(dbvendor)
    
    name = getConnectorName(dbvendor) + "_fdwsnap_asis"
    dbname = getDbname(dbvendor)
    schema = getSchema(dbvendor)

    if dbvendor == "mysql":
        isfdw = run_pg_query_one(pg_cursor, f"SELECT EXISTS ( SELECT 1 FROM pg_available_extensions WHERE name = 'mysql_fdw' ) AS mysql_fdw_available")
        if isfdw[0] == False:
            print ("test_InitialSnapshotFDW_asis skipped - mysql_fdw not available for install")
            assert True
            return
    elif dbvendor == "sqlserver":
        isfdw = run_pg_query_one(pg_cursor, f"SELECT EXISTS ( SELECT 1 FROM pg_available_extensions WHERE name = 'tds_fdw' ) AS tds_fdw_available")
        if isfdw[0] == False:
            print ("test_InitialSnapshotFDW_asis skipped - tds_fdw not available for install")
            assert True
            return
    elif dbvendor == "postgres":
        isfdw = run_pg_query_one(pg_cursor, f"SELECT EXISTS ( SELECT 1 FROM pg_available_extensions WHERE name = 'postgres_fdw' ) AS postgres_fdw_available")
        if isfdw[0] == False:
            print ("test_InitialSnapshotFDW_asis skipped - postgres_fdw not available for install")
            assert True
            return
    else:
        isfdw = run_pg_query_one(pg_cursor, f"SELECT EXISTS ( SELECT 1 FROM pg_available_extensions WHERE name = 'oracle_fdw' ) AS oracle_fdw_available")
        if isfdw[0] == False:
            print ("test_InitialSnapshotFDW_asis skipped - oracle_fdw not available for install")
            assert True
            return

    update_guc_conf(pg_cursor, "synchdb.snapshot_engine", "'fdw'", True)
    update_guc_conf(pg_cursor, "synchdb.letter_casing_strategy", "'asis'", True)

    result = create_and_start_synchdb_connector(pg_cursor, dbvendor, name, "initial")
    assert result == 0

    if dbvendor in ("oracle", "oracle23ai", "olr"):
        time.sleep(30)
    else:
        time.sleep(10)

    # check table counts
    pgtblcount = run_pg_query_one(pg_cursor, f"SELECT count(*) FROM information_schema.tables where table_schema='{dbname}' and table_type = 'BASE TABLE'")
    if dbvendor == "mysql":
        exttblcount = run_remote_query(dbvendor, f"SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = DATABASE()")
    elif dbvendor == "sqlserver":
        exttblcount = run_remote_query(dbvendor, f"SELECT COUNT(*) FROM information_schema.tables WHERE TABLE_CATALOG=DB_NAME() AND TABLE_SCHEMA=schema_name() AND TABLE_NAME NOT LIKE 'systranschemas%'")
    elif dbvendor == "postgres":
        exttblcount = run_remote_query(dbvendor, f"SELECT count(*) FROM information_schema.tables where table_schema='{schema}' and table_type = 'BASE TABLE'")
    else:
        exttblcount = run_remote_query(dbvendor, f"SELECT COUNT(*) FROM user_tables WHERE table_name NOT LIKE 'LOG_MINING%'")
    assert int(pgtblcount[0]) == int(exttblcount[0][0])

    # check row counts or orders table
    if dbvendor in ("oracle", "oracle23ai", "olr"):
        pgrowcount = run_pg_query_one(pg_cursor, f"SELECT count(*) FROM \"{dbname}\".\"ORDERS\"")
    else:
        pgrowcount = run_pg_query_one(pg_cursor, f"SELECT count(*) FROM \"{dbname}\".\"orders\"")
    extrowcount = run_remote_query(dbvendor, f"SELECT count(*) FROM orders")
    assert int(pgrowcount[0]) == int(extrowcount[0][0])

    # check table name mappings
    if dbvendor == "oracle23ai":
        rows = run_pg_query(pg_cursor, f"SELECT ext_tbname, pg_tbname FROM synchdb_att_view WHERE name = '{name}' AND type = 'oracle'")
    else:
        rows = run_pg_query(pg_cursor, f"SELECT ext_tbname, pg_tbname FROM synchdb_att_view WHERE name = '{name}' AND type = '{dbvendor}'")
    assert len(rows) > 0
    for row in rows:
        id = row[0].split(".")
        if len(id) == 3:
            assert id[0] + "." + id[2] == row[1]
        else:
            assert row[0] == row[1]

    # check attname mappings
    if dbvendor == "oracle23ai":
        rows = run_pg_query(pg_cursor, f"SELECT ext_attname, pg_attname FROM synchdb_att_view WHERE name = '{name}' AND type = 'oracle'")
    else:
        rows = run_pg_query(pg_cursor, f"SELECT ext_attname, pg_attname FROM synchdb_att_view WHERE name = '{name}' AND type = '{dbvendor}'")
    assert len(rows) > 0
    for row in rows:
        assert row[0] == row[1]

    # check data type mappings
    if dbvendor == "oracle23ai":
        rows = run_pg_query(pg_cursor, f"SELECT ext_atttypename, pg_atttypename FROM synchdb_att_view WHERE name = '{name}' AND type = 'oracle'")
    else:
        rows = run_pg_query(pg_cursor, f"SELECT ext_atttypename, pg_atttypename FROM synchdb_att_view WHERE name = '{name}' AND type = '{dbvendor}'")
    assert len(rows) > 0
    for row in rows:
        assert verify_default_type_mappings(row[0], row[1], dbvendor) == True

    # check data consistency of orders table
    if dbvendor in ("oracle", "oracle23ai", "olr"):
        pgrow = run_pg_query_one(pg_cursor, f"SELECT \"ORDER_NUMBER\", \"ORDER_DATE\", \"PURCHASER\", \"QUANTITY\", \"PRODUCT_ID\" FROM \"{dbname}\".\"ORDERS\" WHERE \"ORDER_NUMBER\" = 10003")
    else:
        pgrow = run_pg_query_one(pg_cursor, f"SELECT order_number, order_date, purchaser, quantity, product_id FROM \"{dbname}\".orders WHERE order_number = 10003")
    extrow = run_remote_query(dbvendor, f"SELECT order_number, order_date, purchaser, quantity, product_id FROM orders WHERE order_number = 10003")
    assert int(pgrow[0]) == int(extrow[0][0])
    if dbvendor in ("oracle", "oracle23ai", "olr"):
        assert pgrow[1] == datetime.strptime(extrow[0][1], '%d-%b-%y')
    elif dbvendor == "postgres":
        assert pgrow[1] == datetime.strptime(extrow[0][1], '%Y-%m-%d %H:%M:%S')
    else:
        assert pgrow[1] == datetime.strptime(extrow[0][1], '%Y-%m-%d').date()
    assert int(pgrow[2]) == int(extrow[0][2])
    assert int(pgrow[3]) == int(extrow[0][3])
    assert int(pgrow[4]) == int(extrow[0][4])


    # test cdc now
    if dbvendor == "mysql":
        query = """
            INSERT INTO orders(order_number, order_date, purchaser, quantity,
            product_id) VALUES (10005, '2025-12-12', 1002, 10000, 102)
        """
    elif dbvendor == "sqlserver":
        query = """
            INSERT INTO orders(order_date, purchaser, quantity, product_id) VALUES
            ('2025-12-12', 1002, 10000, 102)
        """
    elif dbvendor == "postgres":
        query = """
            INSERT INTO orders(order_number, order_date, purchaser, quantity,
            product_id) VALUES (10005, '2025-12-12', 1002, 10000, 102);
        """
    else:
        query = """
            INSERT INTO orders(order_number, order_date, purchaser, quantity,
            product_id) VALUES (10005, TO_DATE('2025-12-12', 'YYYY-MM-DD'),
            1002, 10000, 102);
        """

    run_remote_query(dbvendor, query)
    if dbvendor in ("oracle", "olr"):
        time.sleep(50)
    elif dbvendor == "oracle23ai":
        time.sleep(100)
    else:
        time.sleep(10)

    if dbvendor in ("oracle", "oracle23ai", "olr"):
        pgrow = run_pg_query_one(pg_cursor, f"SELECT \"ORDER_NUMBER\", \"ORDER_DATE\", \"PURCHASER\", \"QUANTITY\", \"PRODUCT_ID\" FROM \"{dbname}\".\"ORDERS\" WHERE \"ORDER_NUMBER\" >= 10005")
    else:
        pgrow = run_pg_query_one(pg_cursor, f"SELECT order_number, order_date, purchaser, quantity, product_id FROM \"{dbname}\".orders WHERE order_number >= 10005")
    assert pgrow != None
    assert int(pgrow[3]) == 10000

    stop_and_delete_synchdb_connector(pg_cursor, name)
    drop_default_pg_schema(pg_cursor, dbvendor)
    run_remote_query(dbvendor, f"DELETE FROM orders WHERE order_number > 10004")
    update_guc_conf(pg_cursor, "synchdb.snapshot_engine", "'debezium'", True)
    update_guc_conf(pg_cursor, "synchdb.letter_casing_strategy", "'lowercase'", True)
    drop_repslot_and_pub(dbvendor, name, "postgres")
    time.sleep(10)

def test_ConnectorStartSchemaSyncModeDBZ(pg_cursor, dbvendor):
    name = getConnectorName(dbvendor) + "_dbz_schemasync"
    dbname = getDbname(dbvendor).lower()
    schema = getSchema(dbvendor)

    if dbvendor == "postgres":
        # postgres in debezium snapshot needs to create tables manually
        run_pg_query_one(pg_cursor, f"CREATE SCHEMA IF NOT EXISTS {dbname}")
        run_pg_query_one(pg_cursor, f"CREATE TABLE {dbname}.orders (order_number int primary key, order_date timestamp without time zone, purchaser int, quantity int , product_id int)")

    result = create_and_start_synchdb_connector(pg_cursor, dbvendor, name, "schemasync")
    assert result == 0

    if dbvendor in ("oracle", "oracle23ai", "olr"):
        time.sleep(30)
    else:
        time.sleep(10)

    # check table counts
    pgtblcount = run_pg_query_one(pg_cursor, f"SELECT count(*) FROM information_schema.tables where table_schema='{dbname}' and table_type = 'BASE TABLE'")
    if dbvendor == "mysql":
        exttblcount = run_remote_query(dbvendor, f"SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = DATABASE()")
    elif dbvendor == "sqlserver":
        exttblcount = run_remote_query(dbvendor, f"SELECT COUNT(*) FROM information_schema.tables WHERE TABLE_CATALOG=DB_NAME() AND TABLE_SCHEMA=schema_name() AND TABLE_NAME NOT LIKE 'systranschemas%'")
    elif dbvendor == "postgres":
        exttblcount = run_remote_query(dbvendor, f"SELECT count(*) FROM information_schema.tables where table_schema='{schema}' and table_type = 'BASE TABLE'")
    else:
        exttblcount = run_remote_query(dbvendor, f"SELECT COUNT(*) FROM user_tables WHERE table_name NOT LIKE 'LOG_MINING%'")
    assert int(pgtblcount[0]) == int(exttblcount[0][0])

    if dbvendor != "postgres":
        # check table name mappings
        if dbvendor == "oracle23ai":
            rows = run_pg_query(pg_cursor, f"SELECT ext_tbname, pg_tbname FROM synchdb_att_view WHERE name = '{name}' AND type = 'oracle'")
        else:
            rows = run_pg_query(pg_cursor, f"SELECT ext_tbname, pg_tbname FROM synchdb_att_view WHERE name = '{name}' AND type = '{dbvendor}'")
        assert len(rows) > 0
        for row in rows:
            id = row[0].split(".")
            if len(id) == 3:
                assert id[0].lower() + "." + id[2].lower() == row[1]
            else:
                assert row[0].lower() == row[1]

        # check attname mappings
        if dbvendor == "oracle23ai":
            rows = run_pg_query(pg_cursor, f"SELECT ext_attname, pg_attname FROM synchdb_att_view WHERE name = '{name}' AND type = 'oracle'")
        else:   
            rows = run_pg_query(pg_cursor, f"SELECT ext_attname, pg_attname FROM synchdb_att_view WHERE name = '{name}' AND type = '{dbvendor}'")
        assert len(rows) > 0
        for row in rows:
            assert row[0].lower() == row[1]

        # check data type mappings
        if dbvendor == "oracle23ai":
            rows = run_pg_query(pg_cursor, f"SELECT ext_atttypename, pg_atttypename FROM synchdb_att_view WHERE name = '{name}' AND type = 'oracle'")
        else:
            rows = run_pg_query(pg_cursor, f"SELECT ext_atttypename, pg_atttypename FROM synchdb_att_view WHERE name = '{name}' AND type = '{dbvendor}'")
        assert len(rows) > 0
        for row in rows:
            assert verify_default_type_mappings(row[0], row[1], dbvendor) == True

    # check data consistency of orders table
    pgrow = run_pg_query_one(pg_cursor, f"SELECT count(*) FROM {dbname}.orders;")
    assert int(pgrow[0]) == 0

    # check state = paused
    row = run_pg_query_one(pg_cursor, f"SELECT name, connector_type, pid, stage, state, err FROM synchdb_state_view WHERE name = '{name}'")
    assert row[0] == name
    if dbvendor == "oracle23ai":
        assert row[1] == "oracle"
    else:
        assert row[1] == dbvendor
    assert int(row[2]) > 0
    assert row[3] == "schema sync" or row[3] == "change data capture"
    assert row[4] == "paused"
    assert row[5] == "no error"

    run_pg_query_one(pg_cursor, f"SELECT synchdb_resume_engine('{name}')")

    # test a bit of cdc
    if dbvendor == "mysql":
        query = """
            INSERT INTO orders(order_number, order_date, purchaser, quantity,
            product_id) VALUES (10005, '2025-12-12',
            1002, 10000, 102);
        """
    elif dbvendor == "sqlserver":
        query = """
            INSERT INTO orders(order_date, purchaser, quantity,
            product_id) VALUES ('12-DEC-2025',
            1002, 10000, 102);
        """
    elif dbvendor == "postgres":
        query = """
            INSERT INTO orders(order_number, order_date, purchaser, quantity,
            product_id) VALUES (10005, '2025-12-12', 1002, 10000, 102);
        """
    else:
        query = """
            INSERT INTO orders(order_number, order_date, purchaser, quantity,
            product_id) VALUES (10005, TO_DATE('2025-12-12', 'YYYY-MM-DD'),
            1002, 10000, 102);
        """

    run_remote_query(dbvendor, query)
    if dbvendor in ("oracle", "olr"):
        time.sleep(50)
    elif dbvendor == "oracle23ai":
        time.sleep(100)
    else:
        time.sleep(10)

    pgrow = run_pg_query_one(pg_cursor, f"SELECT count(*) FROM {dbname}.orders;")
    assert int(pgrow[0]) == 1 or int(pgrow[0]) == 5 or int(pgrow[0]) == 4 # sqlserver would have 5 - fixme

    stop_and_delete_synchdb_connector(pg_cursor, name)
    drop_default_pg_schema(pg_cursor, dbvendor)
    run_remote_query(dbvendor, f"DELETE FROM orders WHERE order_number > 10004")
    drop_repslot_and_pub(dbvendor, name, "postgres")
    time.sleep(10)

def test_ConnectorStartSchemaSyncModeFDW(pg_cursor, dbvendor):
    name = getConnectorName(dbvendor) + "_fdw_schemasync"
    dbname = getDbname(dbvendor).lower()
    schema = getSchema(dbvendor)

    if dbvendor == "mysql":
        isfdw = run_pg_query_one(pg_cursor, f"SELECT EXISTS ( SELECT 1 FROM pg_available_extensions WHERE name = 'mysql_fdw' ) AS mysql_fdw_available")
        if isfdw[0] == False:
            print ("test_ConnectorStartSchemaSyncModeFDW skipped - mysql_fdw not available for install")
            assert True
            return
    elif dbvendor == "sqlserver":
        isfdw = run_pg_query_one(pg_cursor, f"SELECT EXISTS ( SELECT 1 FROM pg_available_extensions WHERE name = 'tds_fdw' ) AS tds_fdw_available")
        if isfdw[0] == False:
            print ("test_ConnectorStartSchemaSyncModeFDW skipped - tds_fdw not available for install")
            assert True
            return
    elif dbvendor == "postgres":
        isfdw = run_pg_query_one(pg_cursor, f"SELECT EXISTS ( SELECT 1 FROM pg_available_extensions WHERE name = 'postgres_fdw' ) AS postgres_fdw_available")
        if isfdw[0] == False:
            print ("test_ConnectorStartSchemaSyncModeFDW skipped - postgres_fdw not available for install")
            assert True
            return
    else:
        isfdw = run_pg_query_one(pg_cursor, f"SELECT EXISTS ( SELECT 1 FROM pg_available_extensions WHERE name = 'oracle_fdw' ) AS oracle_fdw_available")
        if isfdw[0] == False:
            print ("test_ConnectorStartSchemaSyncModeFDW skipped - oracle_fdw not available for install")
            assert True
            return

    update_guc_conf(pg_cursor, "synchdb.snapshot_engine", "'fdw'", True)

    result = create_and_start_synchdb_connector(pg_cursor, dbvendor, name, "schemasync")
    assert result == 0

    if dbvendor in ("oracle", "oracle23ai", "olr"):
        time.sleep(30)
    else:
        time.sleep(10)

    # check table counts
    pgtblcount = run_pg_query_one(pg_cursor, f"SELECT count(*) FROM information_schema.tables where table_schema='{dbname}' and table_type = 'BASE TABLE'")
    if dbvendor == "mysql":
        exttblcount = run_remote_query(dbvendor, f"SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = DATABASE()")
    elif dbvendor == "sqlserver":
        exttblcount = run_remote_query(dbvendor, f"SELECT COUNT(*) FROM information_schema.tables WHERE TABLE_CATALOG=DB_NAME() AND TABLE_SCHEMA=schema_name() AND TABLE_NAME NOT LIKE 'systranschemas%'")
    elif dbvendor == "postgres":
        exttblcount = run_remote_query(dbvendor, f"SELECT count(*) FROM information_schema.tables where table_schema='{schema}' and table_type = 'BASE TABLE'")
    else:
        exttblcount = run_remote_query(dbvendor, f"SELECT COUNT(*) FROM user_tables WHERE table_name NOT LIKE 'LOG_MINING%'")
    assert int(pgtblcount[0]) == int(exttblcount[0][0])

    # check table name mappings
    if dbvendor == "oracle23ai":
        rows = run_pg_query(pg_cursor, f"SELECT ext_tbname, pg_tbname FROM synchdb_att_view WHERE name = '{name}' AND type = 'oracle'")
    else:
        rows = run_pg_query(pg_cursor, f"SELECT ext_tbname, pg_tbname FROM synchdb_att_view WHERE name = '{name}' AND type = '{dbvendor}'")
    assert len(rows) > 0
    for row in rows:
        id = row[0].split(".")
        if len(id) == 3:
            assert id[0].lower() + "." + id[2].lower() == row[1]
        else:
            assert row[0].lower() == row[1]

    # check attname mappings
    if dbvendor == "oracle23ai":
        rows = run_pg_query(pg_cursor, f"SELECT ext_attname, pg_attname FROM synchdb_att_view WHERE name = '{name}' AND type = 'oracle'")
    else:
        rows = run_pg_query(pg_cursor, f"SELECT ext_attname, pg_attname FROM synchdb_att_view WHERE name = '{name}' AND type = '{dbvendor}'")
    assert len(rows) > 0
    for row in rows:
        assert row[0].lower() == row[1]

    # check data type mappings
    if dbvendor == "oracle23ai":
        rows = run_pg_query(pg_cursor, f"SELECT ext_atttypename, pg_atttypename FROM synchdb_att_view WHERE name = '{name}' AND type = 'oracle'")
    else:
        rows = run_pg_query(pg_cursor, f"SELECT ext_atttypename, pg_atttypename FROM synchdb_att_view WHERE name = '{name}' AND type = '{dbvendor}'")
    assert len(rows) > 0
    for row in rows:
        assert verify_default_type_mappings(row[0], row[1], dbvendor) == True

    # check data consistency of orders table
    pgrow = run_pg_query_one(pg_cursor, f"SELECT count(*) FROM {dbname}.orders;")
    assert int(pgrow[0]) == 0

    # check state = paused
    row = run_pg_query_one(pg_cursor, f"SELECT name, connector_type, pid, stage, state, err FROM synchdb_state_view WHERE name = '{name}'")
    assert row[0] == name
    if dbvendor == "oracle23ai":
        assert row[1] == "oracle"
    else:
        assert row[1] == dbvendor
    assert int(row[2]) > 0
    assert row[3] == "schema sync" or row[3] == "change data capture"
    assert row[4] == "paused"
    assert row[5] == "no error"

    run_pg_query_one(pg_cursor, f"SELECT synchdb_resume_engine('{name}')")

    time.sleep(20)
    # test a bit of cdc
    if dbvendor in ("postgres", "mysql"):
        query = """
			INSERT INTO orders(order_number, order_date, purchaser, quantity,
			product_id) VALUES (10005, '2025-12-12', 1002, 10000, 102);
		"""
    elif dbvendor == "sqlserver":
        query = """
            INSERT INTO orders(order_date, purchaser, quantity, product_id)
            VALUES ('2025-12-12', 1002, 10000, 102);
        """
    else:
        query = """
            INSERT INTO orders(order_number, order_date, purchaser, quantity,
            product_id) VALUES (10005, TO_DATE('2025-12-12', 'YYYY-MM-DD'),
            1002, 10000, 102);
        """

    run_remote_query(dbvendor, query)
    if dbvendor in ("oracle", "olr"):
        time.sleep(50)
    elif dbvendor == "oracle23ai":
        time.sleep(100)
    else:
        time.sleep(10)

    pgrow = run_pg_query_one(pg_cursor, f"SELECT count(*) FROM {dbname}.orders;")
    assert int(pgrow[0]) == 1

    stop_and_delete_synchdb_connector(pg_cursor, name)
    drop_default_pg_schema(pg_cursor, dbvendor)
    run_remote_query(dbvendor, f"DELETE FROM orders WHERE order_number > 10004")
    update_guc_conf(pg_cursor, "synchdb.snapshot_engine", "'debezium'", True)
    drop_repslot_and_pub(dbvendor, name, "postgres")
    time.sleep(10)


def test_ConnectorStartAlwaysModeDBZ(pg_cursor, dbvendor):
    name = getConnectorName(dbvendor) + "_dbz_always"
    dbname = getDbname(dbvendor).lower()
    schema = getSchema(dbvendor)

    if dbvendor == "postgres":
        # postgres in debezium snapshot needs to create tables manually
        run_pg_query_one(pg_cursor, f"CREATE SCHEMA IF NOT EXISTS {dbname}")
        run_pg_query_one(pg_cursor, f"CREATE TABLE {dbname}.orders (order_number int primary key, order_date timestamp without time zone, purchaser int, quantity int , product_id int)")

    result = create_and_start_synchdb_connector(pg_cursor, dbvendor, name, "always")
    assert result == 0

    if dbvendor in ("oracle", "oracle23ai", "olr"):
        time.sleep(30)
    else:
        time.sleep(10)

    # check table counts
    pgtblcount = run_pg_query_one(pg_cursor, f"SELECT count(*) FROM information_schema.tables where table_schema='{dbname}' and table_type = 'BASE TABLE'")
    if dbvendor == "mysql":
        exttblcount = run_remote_query(dbvendor, f"SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = DATABASE()")
    elif dbvendor == "sqlserver":
        exttblcount = run_remote_query(dbvendor, f"SELECT COUNT(*) FROM information_schema.tables WHERE TABLE_CATALOG=DB_NAME() AND TABLE_SCHEMA=schema_name() AND TABLE_NAME NOT LIKE 'systranschemas%'")
    elif dbvendor == "postgres":
        exttblcount = run_remote_query(dbvendor, f"SELECT count(*) FROM information_schema.tables where table_schema='{schema}' and table_type = 'BASE TABLE'")
    else:
        exttblcount = run_remote_query(dbvendor, f"SELECT COUNT(*) FROM user_tables WHERE table_name NOT LIKE 'LOG_MINING%'")
    assert int(pgtblcount[0]) == int(exttblcount[0][0])

    if dbvendor != "postgres":
        # check table name mappings
        if dbvendor == "oracle23ai":
            rows = run_pg_query(pg_cursor, f"SELECT ext_tbname, pg_tbname FROM synchdb_att_view WHERE name = '{name}' AND type = 'oracle'")
        else:
            rows = run_pg_query(pg_cursor, f"SELECT ext_tbname, pg_tbname FROM synchdb_att_view WHERE name = '{name}' AND type = '{dbvendor}'")
        assert len(rows) > 0
        for row in rows:
            id = row[0].split(".")
            if len(id) == 3:
                assert id[0].lower() + "." + id[2].lower() == row[1]
            else:
                assert row[0].lower() == row[1]

        # check attname mappings
        if dbvendor == "oracle23ai":
            rows = run_pg_query(pg_cursor, f"SELECT ext_attname, pg_attname FROM synchdb_att_view WHERE name = '{name}' AND type = 'oracle'")
        else:
            rows = run_pg_query(pg_cursor, f"SELECT ext_attname, pg_attname FROM synchdb_att_view WHERE name = '{name}' AND type = '{dbvendor}'")
        assert len(rows) > 0
        for row in rows:
            assert row[0].lower() == row[1]

        # check data type mappings
        if dbvendor == "oracle23ai":
            rows = run_pg_query(pg_cursor, f"SELECT ext_atttypename, pg_atttypename FROM synchdb_att_view WHERE name = '{name}' AND type = 'oracle'")
        else:
            rows = run_pg_query(pg_cursor, f"SELECT ext_atttypename, pg_atttypename FROM synchdb_att_view WHERE name = '{name}' AND type = '{dbvendor}'")
        assert len(rows) > 0
        for row in rows:
            assert verify_default_type_mappings(row[0], row[1], dbvendor) == True

    # check data consistency of orders table
    pgrow = run_pg_query_one(pg_cursor, f"SELECT count(*) FROM {dbname}.orders;")
    assert int(pgrow[0]) == 4
    
    row = run_pg_query_one(pg_cursor, f"SELECT name, connector_type, pid, stage, state, err FROM synchdb_state_view WHERE name = '{name}'")
    assert row[0] == name
    if dbvendor == "oracle23ai":
        assert row[1] == "oracle"
    else:
        assert row[1] == dbvendor
    assert int(row[2]) > 0
    assert row[3] == "initial snapshot" or row[3] == "change data capture"
    assert row[4] == "polling"
    assert row[5] == "no error"

    stop_and_delete_synchdb_connector(pg_cursor, name)
    drop_default_pg_schema(pg_cursor, dbvendor)
    drop_repslot_and_pub(dbvendor, name, "postgres")

def test_ConnectorStartAlwaysModeFDW(pg_cursor, dbvendor):
    name = getConnectorName(dbvendor) + "_dbz_always"
    dbname = getDbname(dbvendor).lower()
    schema = getSchema(dbvendor)

    if dbvendor == "mysql":
        isfdw = run_pg_query_one(pg_cursor, f"SELECT EXISTS ( SELECT 1 FROM pg_available_extensions WHERE name = 'mysql_fdw' ) AS mysql_fdw_available")
        if isfdw[0] == False:
            print ("test_InitialSnapshotFDW_asis skipped - mysql_fdw not available for install")
            assert True
            return
    elif dbvendor == "sqlserver":
        isfdw = run_pg_query_one(pg_cursor, f"SELECT EXISTS ( SELECT 1 FROM pg_available_extensions WHERE name = 'tds_fdw' ) AS tds_fdw_available")
        if isfdw[0] == False:
            print ("test_ConnectorStartAlwaysModeFDW skipped - tds_fdw not available for install")
            assert True
            return
    elif dbvendor == "postgres":
        isfdw = run_pg_query_one(pg_cursor, f"SELECT EXISTS ( SELECT 1 FROM pg_available_extensions WHERE name = 'postgres_fdw' ) AS postgres_fdw_available")
        if isfdw[0] == False:
            print ("test_InitialSnapshotFDW_asis skipped - postgres_fdw not available for install")
            assert True
            return
    else:
        isfdw = run_pg_query_one(pg_cursor, f"SELECT EXISTS ( SELECT 1 FROM pg_available_extensions WHERE name = 'oracle_fdw' ) AS oracle_fdw_available")
        if isfdw[0] == False:
            print ("test_ConnectorStartAlwaysModeFDW skipped - oracle_fdw not available for install")
            assert True
            return

    update_guc_conf(pg_cursor, "synchdb.snapshot_engine", "'fdw'", True)

    result = create_and_start_synchdb_connector(pg_cursor, dbvendor, name, "always")
    assert result == 0

    if dbvendor in ("oracle", "oracle23ai", "olr"):
        time.sleep(30)
    else:
        time.sleep(10)

    # check table counts
    pgtblcount = run_pg_query_one(pg_cursor, f"SELECT count(*) FROM information_schema.tables where table_schema='{dbname}' and table_type = 'BASE TABLE'")
    if dbvendor == "mysql":
        exttblcount = run_remote_query(dbvendor, f"SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = DATABASE()")
    elif dbvendor == "sqlserver":
        exttblcount = run_remote_query(dbvendor, f"SELECT COUNT(*) FROM information_schema.tables WHERE TABLE_CATALOG=DB_NAME() AND TABLE_SCHEMA=schema_name() AND TABLE_NAME NOT LIKE 'systranschemas%'")
    elif dbvendor == "postgres":
        exttblcount = run_remote_query(dbvendor, f"SELECT count(*) FROM information_schema.tables where table_schema='{schema}' and table_type = 'BASE TABLE'")
    else:
        exttblcount = run_remote_query(dbvendor, f"SELECT COUNT(*) FROM user_tables WHERE table_name NOT LIKE 'LOG_MINING%'")
    assert int(pgtblcount[0]) == int(exttblcount[0][0])

    # check table name mappings
    if dbvendor == "oracle23ai":
        rows = run_pg_query(pg_cursor, f"SELECT ext_tbname, pg_tbname FROM synchdb_att_view WHERE name = '{name}' AND type = 'oracle'")
    else:
        rows = run_pg_query(pg_cursor, f"SELECT ext_tbname, pg_tbname FROM synchdb_att_view WHERE name = '{name}' AND type = '{dbvendor}'")
    assert len(rows) > 0
    for row in rows:
        id = row[0].split(".")
        if len(id) == 3:
            assert id[0].lower() + "." + id[2].lower() == row[1]
        else:
            assert row[0].lower() == row[1]

    # check attname mappings
    if dbvendor == "oracle23ai":
        rows = run_pg_query(pg_cursor, f"SELECT ext_attname, pg_attname FROM synchdb_att_view WHERE name = '{name}' AND type = 'oracle'")
    else:
        rows = run_pg_query(pg_cursor, f"SELECT ext_attname, pg_attname FROM synchdb_att_view WHERE name = '{name}' AND type = '{dbvendor}'")
    assert len(rows) > 0
    for row in rows:
        assert row[0].lower() == row[1]

    # check data type mappings
    if dbvendor == "oracle23ai":
        rows = run_pg_query(pg_cursor, f"SELECT ext_atttypename, pg_atttypename FROM synchdb_att_view WHERE name = '{name}' AND type = 'oracle'")
    else:
        rows = run_pg_query(pg_cursor, f"SELECT ext_atttypename, pg_atttypename FROM synchdb_att_view WHERE name = '{name}' AND type = '{dbvendor}'")
    assert len(rows) > 0
    for row in rows:
        assert verify_default_type_mappings(row[0], row[1], dbvendor) == True

    # check data consistency of orders table
    pgrow = run_pg_query_one(pg_cursor, f"SELECT count(*) FROM {dbname}.orders;")
    assert int(pgrow[0]) == 4

    row = run_pg_query_one(pg_cursor, f"SELECT name, connector_type, pid, stage, state, err FROM synchdb_state_view WHERE name = '{name}'")
    assert row[0] == name
    if dbvendor == "oracle23ai":
        assert row[1] == "oracle"
    else:
        assert row[1] == dbvendor
    assert int(row[2]) > 0
    assert row[3] == "initial snapshot" or row[3] == "change data capture"
    assert row[4] == "polling"
    assert row[5] == "no error"

    stop_and_delete_synchdb_connector(pg_cursor, name)
    drop_default_pg_schema(pg_cursor, dbvendor)
    update_guc_conf(pg_cursor, "synchdb.snapshot_engine", "'debezium'", True)
    drop_repslot_and_pub(dbvendor, name, "postgres")


def test_ConnectorStartNodataModeDBZ(pg_cursor, dbvendor):
    name = getConnectorName(dbvendor) + "_dbz_nodata"
    dbname = getDbname(dbvendor).lower()
    schema = getSchema(dbvendor)

    if dbvendor == "postgres":
        # postgres in debezium snapshot needs to create tables manually
        run_pg_query_one(pg_cursor, f"CREATE SCHEMA IF NOT EXISTS {dbname}")
        run_pg_query_one(pg_cursor, f"CREATE TABLE {dbname}.orders (order_number int primary key, order_date timestamp without time zone, purchaser int, quantity int , product_id int)")

    result = create_and_start_synchdb_connector(pg_cursor, dbvendor, name, "no_data")
    assert result == 0

    if dbvendor in ("oracle", "oracle23ai", "olr"):
        time.sleep(30)
    else:
        time.sleep(10)

    # check table counts
    pgtblcount = run_pg_query_one(pg_cursor, f"SELECT count(*) FROM information_schema.tables where table_schema='{dbname}' and table_type = 'BASE TABLE'")
    if dbvendor == "mysql":
        exttblcount = run_remote_query(dbvendor, f"SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = DATABASE()")
    elif dbvendor == "sqlserver":
        exttblcount = run_remote_query(dbvendor, f"SELECT COUNT(*) FROM information_schema.tables WHERE TABLE_CATALOG=DB_NAME() AND TABLE_SCHEMA=schema_name() AND TABLE_NAME NOT LIKE 'systranschemas%'")
    elif dbvendor == "postgres":
        exttblcount = run_remote_query(dbvendor, f"SELECT count(*) FROM information_schema.tables where table_schema='{schema}' and table_type = 'BASE TABLE'")
    else:
        exttblcount = run_remote_query(dbvendor, f"SELECT COUNT(*) FROM user_tables WHERE table_name NOT LIKE 'LOG_MINING%'")
    assert int(pgtblcount[0]) == int(exttblcount[0][0])

    if dbvendor != "postgres":
        # check table name mappings
        if dbvendor == "oracle23ai":
            rows = run_pg_query(pg_cursor, f"SELECT ext_tbname, pg_tbname FROM synchdb_att_view WHERE name = '{name}' AND type = 'oracle'")
        else:
            rows = run_pg_query(pg_cursor, f"SELECT ext_tbname, pg_tbname FROM synchdb_att_view WHERE name = '{name}' AND type = '{dbvendor}'")
        assert len(rows) > 0
        for row in rows:
            id = row[0].split(".")
            if len(id) == 3:
                assert id[0].lower() + "." + id[2].lower() == row[1]
            else:
                assert row[0].lower() == row[1]

        # check attname mappings
        if dbvendor == "oracle23ai":
            rows = run_pg_query(pg_cursor, f"SELECT ext_attname, pg_attname FROM synchdb_att_view WHERE name = '{name}' AND type = 'oracle'")
        else:
            rows = run_pg_query(pg_cursor, f"SELECT ext_attname, pg_attname FROM synchdb_att_view WHERE name = '{name}' AND type = '{dbvendor}'")
        assert len(rows) > 0
        for row in rows:
            assert row[0].lower() == row[1]

        # check data type mappings
        if dbvendor == "oracle23ai":
            rows = run_pg_query(pg_cursor, f"SELECT ext_atttypename, pg_atttypename FROM synchdb_att_view WHERE name = '{name}' AND type = 'oracle'")
        else:
            rows = run_pg_query(pg_cursor, f"SELECT ext_atttypename, pg_atttypename FROM synchdb_att_view WHERE name = '{name}' AND type = '{dbvendor}'")
        assert len(rows) > 0
        for row in rows:
            assert verify_default_type_mappings(row[0], row[1], dbvendor) == True

    # check data consistency of orders table
    pgrow = run_pg_query_one(pg_cursor, f"SELECT count(*) FROM {dbname}.orders;")
    assert int(pgrow[0]) == 0

    row = run_pg_query_one(pg_cursor, f"SELECT name, connector_type, pid, stage, state, err FROM synchdb_state_view WHERE name = '{name}'")
    assert row[0] == name
    if dbvendor == "oracle23ai":
        assert row[1] == "oracle"
    else:
        assert row[1] == dbvendor
    assert int(row[2]) > 0
    assert row[3] == "initial snapshot" or row[3] == "change data capture"
    assert row[4] == "polling"
    assert row[5] == "no error"

    stop_and_delete_synchdb_connector(pg_cursor, name)
    drop_default_pg_schema(pg_cursor, dbvendor)
    drop_repslot_and_pub(dbvendor, name, "postgres")

def test_ConnectorStartNodataModeFDW(pg_cursor, dbvendor):
    name = getConnectorName(dbvendor) + "_dbz_nodata"
    dbname = getDbname(dbvendor).lower()
    schema = getSchema(dbvendor)

    if dbvendor == "mysql":
        isfdw = run_pg_query_one(pg_cursor, f"SELECT EXISTS ( SELECT 1 FROM pg_available_extensions WHERE name = 'mysql_fdw' ) AS mysql_fdw_available")
        if isfdw[0] == False:
            print ("test_ConnectorStartNodataModeFDW skipped - mysql_fdw not available for install")
            assert True
            return
    elif dbvendor == "sqlserver":
        isfdw = run_pg_query_one(pg_cursor, f"SELECT EXISTS ( SELECT 1 FROM pg_available_extensions WHERE name = 'tds_fdw' ) AS tds_fdw_available")
        if isfdw[0] == False:
            print ("test_ConnectorStartNodataModeFDW skipped - tds_fdw not available for install")
            assert True
            return
    elif dbvendor == "postgres":
        isfdw = run_pg_query_one(pg_cursor, f"SELECT EXISTS ( SELECT 1 FROM pg_available_extensions WHERE name = 'postgres_fdw' ) AS postgres_fdw_available")
        if isfdw[0] == False:
            print ("test_ConnectorStartNodataModeFDW skipped - postgres_fdw not available for install")
            assert True
            return
    else:
        isfdw = run_pg_query_one(pg_cursor, f"SELECT EXISTS ( SELECT 1 FROM pg_available_extensions WHERE name = 'oracle_fdw' ) AS oracle_fdw_available")
        if isfdw[0] == False:
            print ("test_ConnectorStartNodataModeFDW skipped - oracle_fdw not available for install")
            assert True
            return

    update_guc_conf(pg_cursor, "synchdb.snapshot_engine", "'fdw'", True)

    result = create_and_start_synchdb_connector(pg_cursor, dbvendor, name, "no_data")
    assert result == 0

    if dbvendor in ("oracle", "olr"):
        time.sleep(30)
    elif dbvendor == "oracle23ai":
        time.sleep(60)
    else:
        time.sleep(10)

    # check table counts
    pgtblcount = run_pg_query_one(pg_cursor, f"SELECT count(*) FROM information_schema.tables where table_schema='{dbname}' and table_type = 'BASE TABLE'")
    if dbvendor == "mysql":
        exttblcount = run_remote_query(dbvendor, f"SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = DATABASE()")
    elif dbvendor == "sqlserver":
        exttblcount = run_remote_query(dbvendor, f"SELECT COUNT(*) FROM information_schema.tables WHERE TABLE_CATALOG=DB_NAME() AND TABLE_SCHEMA=schema_name() AND TABLE_NAME NOT LIKE 'systranschemas%'")
    elif dbvendor == "postgres":
        exttblcount = run_remote_query(dbvendor, f"SELECT count(*) FROM information_schema.tables where table_schema='{schema}' and table_type = 'BASE TABLE'")
    else:
        exttblcount = run_remote_query(dbvendor, f"SELECT COUNT(*) FROM user_tables WHERE table_name NOT LIKE 'LOG_MINING%'")
    assert int(pgtblcount[0]) == int(exttblcount[0][0])

    # check table name mappings
    if dbvendor == "oracle23ai":
        rows = run_pg_query(pg_cursor, f"SELECT ext_tbname, pg_tbname FROM synchdb_att_view WHERE name = '{name}' AND type = 'oracle'")
    else:
        rows = run_pg_query(pg_cursor, f"SELECT ext_tbname, pg_tbname FROM synchdb_att_view WHERE name = '{name}' AND type = '{dbvendor}'")
    assert len(rows) > 0
    for row in rows:
        id = row[0].split(".")
        if len(id) == 3:
            assert id[0].lower() + "." + id[2].lower() == row[1]
        else:
            assert row[0].lower() == row[1]

    # check attname mappings
    if dbvendor == "oracle23ai":
        rows = run_pg_query(pg_cursor, f"SELECT ext_attname, pg_attname FROM synchdb_att_view WHERE name = '{name}' AND type = 'oracle'")
    else:
        rows = run_pg_query(pg_cursor, f"SELECT ext_attname, pg_attname FROM synchdb_att_view WHERE name = '{name}' AND type = '{dbvendor}'")
    assert len(rows) > 0
    for row in rows:
        assert row[0].lower() == row[1]

    # check data type mappings
    if dbvendor == "oracle23ai":
        rows = run_pg_query(pg_cursor, f"SELECT ext_atttypename, pg_atttypename FROM synchdb_att_view WHERE name = '{name}' AND type = 'oracle'")
    else:
        rows = run_pg_query(pg_cursor, f"SELECT ext_atttypename, pg_atttypename FROM synchdb_att_view WHERE name = '{name}' AND type = '{dbvendor}'")
    assert len(rows) > 0
    for row in rows:
        assert verify_default_type_mappings(row[0], row[1], dbvendor) == True

    # check data consistency of orders table
    pgrow = run_pg_query_one(pg_cursor, f"SELECT count(*) FROM {dbname}.orders;")
    assert int(pgrow[0]) == 0

    row = run_pg_query_one(pg_cursor, f"SELECT name, connector_type, pid, stage, state, err FROM synchdb_state_view WHERE name = '{name}'")
    assert row[0] == name
    if dbvendor == "oracle23ai":
        assert row[1] == "oracle"
    else:
        assert row[1] == dbvendor
    assert int(row[2]) > 0
    assert row[3] == "initial snapshot" or row[3] == "change data capture"
    assert row[4] == "polling"
    assert row[5] == "no error"

    stop_and_delete_synchdb_connector(pg_cursor, name)
    drop_default_pg_schema(pg_cursor, dbvendor)
    update_guc_conf(pg_cursor, "synchdb.snapshot_engine", "'debezium'", True)
    drop_repslot_and_pub(dbvendor, name, "postgres")


def test_ConnectorRestart(pg_cursor, dbvendor):
    name = getConnectorName(dbvendor)
    dbname = getDbname(dbvendor).lower()

    if dbvendor == "postgres":
        # postgres in debezium snapshot needs to create tables manually
        run_pg_query_one(pg_cursor, f"CREATE SCHEMA IF NOT EXISTS {dbname}")
        run_pg_query_one(pg_cursor, f"CREATE TABLE {dbname}.orders (order_number int primary key, order_date timestamp without time zone, purchaser int, quantity int , product_id int)")

    result = create_and_start_synchdb_connector(pg_cursor, dbvendor, name, "no_data")
    assert result == 0

    if dbvendor in ("oracle", "oracle23ai", "olr"):
        time.sleep(10)
    else:
        time.sleep(5)

    row = run_pg_query_one(pg_cursor, f"SELECT name, connector_type, pid, stage, state, err FROM synchdb_state_view WHERE name = '{name}'")
    assert row[0] == name
    if dbvendor == "oracle23ai":
        assert row[1] == "oracle"
    else:
        assert row[1] == dbvendor
    oldpid = row[2]
    assert row[2] > -1
    assert row[3] == "initial snapshot" or row[3] == "change data capture"
    assert row[4] == "polling"
    assert row[5] == "no error"

    row = run_pg_query_one(pg_cursor, f"SELECT synchdb_restart_connector('{name}', 'initial')")
    assert row[0] == 0

    if dbvendor in ("oracle", "oracle23ai", "olr"):
        time.sleep(10)
    else:
        time.sleep(5)

    row = run_pg_query_one(pg_cursor, f"SELECT name, connector_type, pid, stage, state, err FROM synchdb_state_view WHERE name = '{name}'")
    assert row[0] == name
    if dbvendor == "oracle23ai":
        assert row[1] == "oracle"
    else:
        assert row[1] == dbvendor
    oldpid = row[2]
    assert row[2] == oldpid
    assert row[3] == "initial snapshot" or row[3] == "change data capture"
    if row[4] == "polling" or row[4] == "restarting":
        assert True
    else:
        assert False
    assert row[5] == "no error"

    stop_and_delete_synchdb_connector(pg_cursor, name)
    drop_default_pg_schema(pg_cursor, dbvendor)
    drop_repslot_and_pub(dbvendor, name, "postgres")


def test_ConnectorStop(pg_cursor, dbvendor):
    name = getConnectorName(dbvendor)
    dbname = getDbname(dbvendor).lower()
    
    if dbvendor == "postgres":
        # postgres in debezium snapshot needs to create tables manually
        run_pg_query_one(pg_cursor, f"CREATE SCHEMA IF NOT EXISTS {dbname}")
        run_pg_query_one(pg_cursor, f"CREATE TABLE {dbname}.orders (order_number int primary key, order_date timestamp without time zone, purchaser int, quantity int , product_id int)")

    result = create_and_start_synchdb_connector(pg_cursor, dbvendor, name, "no_data")
    assert result == 0

    if dbvendor == "oracle":
        time.sleep(10)
    else:
        time.sleep(5)

    row = run_pg_query_one(pg_cursor, f"SELECT synchdb_stop_engine_bgw('{name}')")
    assert row[0] == 0

    time.sleep(5)
    row = run_pg_query_one(pg_cursor, f"SELECT name, connector_type, pid, stage, state, err FROM synchdb_state_view WHERE name = '{name}'")
    assert row[0] == name
    if dbvendor == "oracle23ai":
        assert row[1] == "oracle"
    else:
        assert row[1] == dbvendor
    assert row[2] == -1
    assert row[4] == "stopped"

    stop_and_delete_synchdb_connector(pg_cursor, name)
    drop_default_pg_schema(pg_cursor, dbvendor)
    drop_repslot_and_pub(dbvendor, name, "postgres")


def test_ConnectorDelete(pg_cursor, dbvendor):
    name = getConnectorName(dbvendor)

    result = create_synchdb_connector(pg_cursor, dbvendor, name)
    assert result[0] == 0

    result = run_pg_query_one(pg_cursor, f"SELECT synchdb_del_conninfo('{name}')")
    assert result[0] == 0

    result = run_pg_query_one(pg_cursor, f"SELECT name FROM synchdb_conninfo WHERE name = '{name}'")
    assert result == None

    stop_and_delete_synchdb_connector(pg_cursor, name)
    drop_default_pg_schema(pg_cursor, dbvendor)
