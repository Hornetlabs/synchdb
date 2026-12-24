/*
 * Oracle-only parse nodes shared by the standalone PG18 and PG19 parsers.
 * Extracted from IvorySQL nodes/parsenodes.h.
 * Portions Copyright (c) 2023-2025, IvorySQL Global Development Team
 * Portions Copyright (c) 1996-2025, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 */
#ifndef SYNCHDB_ORA_NODES_H
#define SYNCHDB_ORA_NODES_H

/*
 * OraParamRef - specifies a :a parameter reference
 */
typedef struct OraParamRef
{
	NodeTag		type;
	int			number;			/* the number of the parameter */
	ParseLoc		location;		/* token location, or -1 if unknown */
	char			*name;			/* placeholder variable name */
} OraParamRef;

typedef enum AccessorItemUnitKind
{
	ACCESSOR_FUNCTION,
	ACCESSOR_PROCEDURE,
	ACCESSOR_PACKAGE,
	ACCESSOR_TRIGGER,
	ACCESSOR_TYPE,
	ACCESSOR_UNKNOW
} AccessorItemUnitKind;

typedef struct AccessorItem
{
	NodeTag		type;
	List		*unitname;			/* qualified name (list of Value strings) */
	AccessorItemUnitKind unitkind;	/* ACCESSOR_FUNCTION, etc */
} AccessorItem;

typedef struct AccessibleByClause
{
	NodeTag		type;
	List		*accessors;		/* List of AccessorItem nodes */
} AccessibleByClause;

/*
 * support alter a function like:
 * alter function func editable|noneditable or compile
 * we don't use the AlterFunctionStmt, because we don't
 * want to use AlterFunction function, which will modify the
 * pg_proc catalog table,compile doesn't change the system catalog.
 * another reason is AlterFunction which should
 * bring function arguments and find function rely on its
 * arguments, this struct will not consider function arguments.
 */
typedef struct CompileFunctionStmt
{
	NodeTag		type;
	ObjectType	objtype;
	ObjectWithArgs *func;		/* name and args of function */
	bool		is_compile;
	bool		editable;
	List		*parameters;
} CompileFunctionStmt;

typedef struct ColumnRefOrFuncCall
{
	NodeTag		type;
	ColumnRef	*cref;
	FuncCall	*func;
} ColumnRefOrFuncCall;

/* ----------------------
 *		Create Package Statement
 * ----------------------
 */
typedef struct CreatePackageStmt
{
	NodeTag		type;
	bool		replace;		/* T => replace if already exists */
	List		*pkgname;
	List		*propers;		/* invok rigth or access by or default collation */
	bool		editable;		/* EDITIONABLE */
	char		*pkgsrc;
} CreatePackageStmt;


typedef struct CreatePackageBodyStmt
{
	NodeTag		type;
	bool		replace;
	List		*pkgname;
	bool		editable;
	char		*bodysrc;
} CreatePackageBodyStmt;

typedef enum package_alter_flag
{
	alter_editable_flag = 0,
	alter_compile_all,
	alter_compile_body,
	alter_compile_package,
	alter_compile_specification,
	alter_compile_parameter
} package_alter_flag;

typedef struct AlterPackageStmt
{
	NodeTag					type;
	List					*pkgname;
	package_alter_flag		alter_flag;
	bool					editable;
	List					*parameters;
} AlterPackageStmt;

#endif
