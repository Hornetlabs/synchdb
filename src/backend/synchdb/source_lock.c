/* The FDW reads on its usual connections. One separate source session holds
 * shared table locks until the last read, or until its local owner aborts. */
#include "postgres.h"
#include "commands/defrem.h"
#include "foreign/foreign.h"
#include "fmgr.h"
#include "miscadmin.h"
#include "mb/pg_wchar.h"
#include "utils/array.h"
#include "utils/builtins.h"
#include "utils/resowner.h"
#include <dlfcn.h>

/* mysql_fdw selects the native client suffix separately from PostgreSQL. */
#ifdef __APPLE__
#define MYSQL_CLIENT_SUFFIX ".dylib"
#else
#define MYSQL_CLIENT_SUFFIX DLSUFFIX
#endif

/* Only use the public client ABI. The FDWs own their loaded libraries;
 * SynchDB owns only the dedicated lock sessions created through them. */
typedef struct st_mysql MYSQL;
typedef struct tds_dblib_dbprocess DBPROCESS;
typedef struct tds_dblib_loginrec LOGINREC;
typedef int (*TdsErrorHandler)(DBPROCESS *, int, int, int, char *, char *);

static struct
{
	MYSQL *(*mysql_init)(MYSQL *);
	bool (*mysql_ssl_set)(MYSQL *, const char *, const char *, const char *, const char *, const char *);
	MYSQL *(*mysql_real_connect)(MYSQL *, const char *, const char *, const char *, const char *,
								 unsigned int, const char *, unsigned long);
	int (*mysql_set_character_set)(MYSQL *, const char *);
	int (*mysql_query)(MYSQL *, const char *);
	unsigned long (*mysql_thread_id)(MYSQL *);
	const char *(*mysql_error)(MYSQL *);
	void (*mysql_close)(MYSQL *);
} my;

static struct
{
	int (*dbinit)(void);
	TdsErrorHandler (*dberrhandle)(TdsErrorHandler);
	LOGINREC *(*dblogin)(void);
	int (*dbsetlname)(LOGINREC *, const char *, int);
	DBPROCESS *(*tdsdbopen)(LOGINREC *, const char *, int);
	int (*dbcmd)(DBPROCESS *, const char *);
	int (*dbsqlexec)(DBPROCESS *);
	int (*dbresults)(DBPROCESS *);
	int (*dbnextrow)(DBPROCESS *);
	void (*dbclose)(DBPROCESS *);
	void (*dbloginfree)(LOGINREC *);
	void (*dbexit)(void);
} tds;

/* FreeTDS DB-Library ABI values from sybdb.h. */
enum { DBSETUSER = 2, DBSETPWD = 3, DBSETCHARSET = 10, DBSETDBNAME = 14 };
enum { FAIL = 0, SUCCEED = 1, NO_MORE_RESULTS = 2, REG_ROW = -1, NO_MORE_ROWS = -2 };
enum { INT_CANCEL = 2 };

static MYSQL *mysql_lock;
static unsigned long mysql_lock_id;
static DBPROCESS *tds_lock;
static LOGINREC *tds_login;
static bool tds_initialized;

static void *
client_symbol(void *handle, const char *symbol)
{
	void *address = lookup_external_function(handle, symbol);

	if (!address)
		elog(ERROR, "FDW snapshot lock requires client function %s", symbol);
	return address;
}

static void
load_client(bool mysql)
{
	static bool mysql_ready, tds_ready;
	void *handle;

	if (mysql ? mysql_ready : tds_ready)
		return;
#define RESOLVE(api, member) api.member = client_symbol(handle, #member)
	if (mysql)
	{
		load_external_function("$libdir/mysql_fdw", "mysql_fdw_handler", true, &handle);
		/* Some builds link the client; mysql_fdw 2.9.3 loads it privately
		 * in _PG_init. Reopen that same object without loading another. */
		if (!lookup_external_function(handle, "mysql_init"))
		{
			static void *private_client;
			const char *const names[] = {"libmysqlclient" MYSQL_CLIENT_SUFFIX,
				"libmariadbclient" MYSQL_CLIENT_SUFFIX, "libmariadb" MYSQL_CLIENT_SUFFIX};

			for (int i = 0; !private_client && i < lengthof(names); i++)
				private_client = dlopen(names[i], RTLD_LAZY | RTLD_NOLOAD);
			if (!private_client)
				elog(ERROR, "could not locate the MySQL client loaded by mysql_fdw");
			handle = private_client;
		}
		RESOLVE(my, mysql_init);
		RESOLVE(my, mysql_ssl_set);
		RESOLVE(my, mysql_real_connect);
		RESOLVE(my, mysql_set_character_set);
		RESOLVE(my, mysql_query);
		RESOLVE(my, mysql_thread_id);
		RESOLVE(my, mysql_error);
		RESOLVE(my, mysql_close);
		mysql_ready = true;
	}
	else
	{
		load_external_function("$libdir/tds_fdw", "tds_fdw_handler", true, &handle);
		RESOLVE(tds, dbinit);
		RESOLVE(tds, dberrhandle);
		RESOLVE(tds, dblogin);
		RESOLVE(tds, dbsetlname);
		RESOLVE(tds, tdsdbopen);
		RESOLVE(tds, dbcmd);
		RESOLVE(tds, dbsqlexec);
		RESOLVE(tds, dbresults);
		RESOLVE(tds, dbnextrow);
		RESOLVE(tds, dbclose);
		RESOLVE(tds, dbloginfree);
		RESOLVE(tds, dbexit);
		tds_ready = true;
	}
#undef RESOLVE
}

PG_FUNCTION_INFO_V1(synchdb_fdw_lock_tables);
PG_FUNCTION_INFO_V1(synchdb_fdw_unlock_tables);

static ResourceOwner lock_owner;

/* tds_fdw's handler can raise a PostgreSQL ERROR inside FreeTDS. Let the
 * library finish unwinding its network operation before we report failure
 * or close the session. Restore the FDW's handler before its next call. */
static int
tds_cancel_on_error(DBPROCESS *proc, int severity, int dberr, int oserr,
					char *dbmsg, char *osmsg)
{
	return INT_CANCEL;
}

static void
close_lock(void)
{
	if (mysql_lock)
		my.mysql_close(mysql_lock);
	mysql_lock = NULL;
	if (tds_initialized)
	{
		TdsErrorHandler previous = tds.dberrhandle(tds_cancel_on_error);

		if (tds_lock)
			tds.dbclose(tds_lock);
		if (tds_login)
			tds.dbloginfree(tds_login);
		tds.dbexit();
		tds.dberrhandle(previous);
	}
	tds_lock = NULL;
	tds_login = NULL;
	tds_initialized = false;
	lock_owner = NULL;
}

static void
release_lock(ResourceReleasePhase phase, bool isCommit, bool isTopLevel, void *arg)
{
	if (phase == RESOURCE_RELEASE_BEFORE_LOCKS && lock_owner && lock_owner == CurrentResourceOwner)
		close_lock();
}

static char *
option(List *options, const char *name)
{
	ListCell *lc;

	foreach(lc, options)
	{
		DefElem *d = lfirst_node(DefElem, lc);
		if (strcmp(d->defname, name) == 0)
			return defGetString(d);
	}
	return NULL;
}

static void
append_identifier(StringInfo sql, const char *name, bool mysql)
{
	char end = mysql ? '`' : ']';

	name = pg_server_to_any(name, strlen(name), PG_UTF8);

	appendStringInfoChar(sql, mysql ? '`' : '[');
	for (; *name; name++)
	{
		if (*name == end)
			appendStringInfoChar(sql, end);
		appendStringInfoChar(sql, *name);
	}
	appendStringInfoChar(sql, end);
}

static bool
tds_run_batch(const char *sql)
{
	int rc;

	if (tds.dbcmd(tds_lock, sql) == FAIL || tds.dbsqlexec(tds_lock) == FAIL)
		return false;
	while ((rc = tds.dbresults(tds_lock)) == SUCCEED)
	{
		while ((rc = tds.dbnextrow(tds_lock)) == REG_ROW)
			;
		if (rc != NO_MORE_ROWS)
			return false;
	}
	return rc == NO_MORE_RESULTS;
}

static void
tds_execute(const char *sql)
{
	TdsErrorHandler previous = tds.dberrhandle(tds_cancel_on_error);
	bool success = tds_run_batch(sql);

	tds.dberrhandle(previous);
	if (!success)
		elog(ERROR, "SQL Server snapshot lock batch failed");
}

Datum
synchdb_fdw_lock_tables(PG_FUNCTION_ARGS)
{
	ForeignServer *server = GetForeignServer(PG_GETARG_OID(0));
	UserMapping *mapping = GetUserMapping(GetUserId(), server->serverid);
	const char *port = option(server->options, "port");
	const char *fdw = GetForeignDataWrapper(server->fdwid)->fdwname;
	bool mysql = strcmp(fdw, "mysql_fdw") == 0;
	ArrayType *names = PG_GETARG_ARRAYTYPE_P(1);
	ArrayIterator tables;
	StringInfoData sql;
	Datum schema;
	Datum table;
	bool isnull;
	int count = 0;
	static bool registered;

	if (!mysql && strcmp(fdw, "tds_fdw") != 0)
		elog(ERROR, "table locks are unsupported for %s", fdw);
	if (lock_owner)
		elog(ERROR, "this backend already holds FDW snapshot locks");
	if (ARR_NDIM(names) == 0)
		PG_RETURN_VOID();
	if (ARR_NDIM(names) != 2 || ARR_DIMS(names)[1] != 2)
		elog(ERROR, "expected pairs of FDW snapshot schema and table names");
	initStringInfo(&sql);
	appendStringInfoString(&sql, mysql ? "LOCK TABLES " :
		"SET XACT_ABORT ON; SET LOCK_TIMEOUT 10000; SET TRANSACTION ISOLATION LEVEL SERIALIZABLE; BEGIN TRANSACTION; DECLARE @v int;");
	tables = array_create_iterator(names, 0, NULL);
	while (array_iterate(tables, &schema, &isnull))
	{
		if (isnull || !array_iterate(tables, &table, &isnull) || isnull)
			elog(ERROR, "null FDW snapshot schema or table name");
		if (!mysql)
			appendStringInfoString(&sql, "SELECT TOP (1) @v=1 FROM ");
		else if (count > 0)
			appendStringInfoString(&sql, ", ");
		append_identifier(&sql, TextDatumGetCString(schema), mysql);
		appendStringInfoChar(&sql, '.');
		append_identifier(&sql, TextDatumGetCString(table), mysql);
		appendStringInfoString(&sql, mysql ? " READ" : " WITH (TABLOCK,HOLDLOCK);");
		count++;
	}
	array_free_iterator(tables);
	if (!registered)
	{
		RegisterResourceReleaseCallback(release_lock, NULL);
		registered = true;
	}
	load_client(mysql);
	lock_owner = CurTransactionResourceOwner;
	if (mysql)
	{
		mysql_lock = my.mysql_init(NULL);
		if (!mysql_lock)
			elog(ERROR, "could not allocate MySQL snapshot lock connection");
		my.mysql_ssl_set(mysql_lock, option(server->options, "ssl_key"), option(server->options, "ssl_cert"),
					  option(server->options, "ssl_ca"), NULL, option(server->options, "ssl_cipher"));
		if (!my.mysql_real_connect(mysql_lock, option(server->options, "host"),
								option(mapping->options, "username"), option(mapping->options, "password"),
								NULL, port ? atoi(port) : 3306, NULL, 0) ||
			my.mysql_set_character_set(mysql_lock, "utf8mb4") ||
			my.mysql_query(mysql_lock, "SET SESSION lock_wait_timeout = 10") ||
			my.mysql_query(mysql_lock, sql.data))
			elog(ERROR, "could not lock MySQL snapshot tables: %s", my.mysql_error(mysql_lock));
		mysql_lock_id = my.mysql_thread_id(mysql_lock);
	}
	else
	{
		char *address = psprintf("%s:%s", option(server->options, "servername"), port ? port : "1433");
		const char *user = option(mapping->options, "username");
		const char *password = option(mapping->options, "password");
		const char *database = option(server->options, "database");
		TdsErrorHandler previous = tds.dberrhandle(tds_cancel_on_error);

		tds_initialized = tds.dbinit() != FAIL;
		if (tds_initialized)
			tds_login = tds.dblogin();
		if (tds_login &&
			tds.dbsetlname(tds_login, user, DBSETUSER) == SUCCEED &&
			tds.dbsetlname(tds_login, password, DBSETPWD) == SUCCEED &&
			tds.dbsetlname(tds_login, "UTF-8", DBSETCHARSET) == SUCCEED &&
			tds.dbsetlname(tds_login, database, DBSETDBNAME) == SUCCEED)
			tds_lock = tds.tdsdbopen(tds_login, address, 0);
		tds.dberrhandle(previous);
		if (!tds_lock)
			elog(ERROR, "could not connect to SQL Server to lock snapshot tables");
		tds_execute(sql.data);
	}
	PG_RETURN_VOID();
}

Datum
synchdb_fdw_unlock_tables(PG_FUNCTION_ARGS)
{
	/* A lost session also lost its locks. Surface that before publishing. */
	if (mysql_lock)
	{
		if (my.mysql_query(mysql_lock, "DO 1"))
			elog(ERROR, "lost MySQL snapshot locks: %s", my.mysql_error(mysql_lock));
		if (my.mysql_thread_id(mysql_lock) != mysql_lock_id)
			elog(ERROR, "MySQL snapshot lock session reconnected during the copy");
	}
	else if (tds_lock)
		tds_execute("IF XACT_STATE() <> 1 THROW 50000, 'Snapshot lock transaction ended', 1;");
	else
		elog(ERROR, "FDW snapshot lock session ended before the copy completed");
	close_lock();
	PG_RETURN_VOID();
}
