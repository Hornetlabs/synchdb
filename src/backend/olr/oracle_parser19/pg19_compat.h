/*
 * Only stock PostgreSQL needs private tags for Oracle-only syntax. Never
 * override IvorySQL's native node tags or the layout of shared parse nodes.
 */
#ifndef SYNCHDB_PG19_COMPAT_H
#define SYNCHDB_PG19_COMPAT_H

#ifndef PACKAGE_IVORYSQL_VERSION
#include "../oracle_parser18/include/nodes/nodetags_ext.h"
#include "../oracle_parser18/include/nodes/ora_nodes.h"

/* Private values for syntax parsed but never executed by the OLR handler. */
#define AT_ForceViewCompile       ((AlterTableType) 1000)
#define AT_SetInvisible           ((AlterTableType) 1001)
#define AT_DropInvisible          ((AlterTableType) 1002)
#define AT_AddRowids              ((AlterTableType) 1003)
#define AT_DropRowids             ((AlterTableType) 1004)
#define OBJECT_PACKAGE            ((ObjectType) 1000)
#define OBJECT_PACKAGE_BODY       ((ObjectType) 1001)
#define DISCARD_PACKAGES          ((DiscardMode) 1000)
#define IS_UPDATEXML              ((XmlExprOp) 1000)
#define CREATE_TABLE_LIKE_INVISIBLE (1 << 9)
#define ATTRIBUTE_IDENTITY_DEFAULT_ON_NULL 'n'
#define ATTRIBUTE_ORA_IDENTITY_ALWAYS 'i'
#define ATTRIBUTE_ORA_IDENTITY_BY_DEFAULT 'o'
#endif

#endif
