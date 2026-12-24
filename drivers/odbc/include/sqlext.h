/* Minimal ODBC extension definitions (ABI-compatible subset).
 * Fallback for machines without unixODBC headers; see sqltypes.h.
 * Constant values follow the ODBC 3.x specification.
 */
#ifndef VAZI_ODBC_FALLBACK_SQLEXT_H
#define VAZI_ODBC_FALLBACK_SQLEXT_H

#include "sql.h"

#ifdef __cplusplus
extern "C" {
#endif

/* SQLGetInfo info types */
#define SQL_MAX_DRIVER_CONNECTIONS 0
#define SQL_MAX_CONCURRENT_ACTIVITIES 1
#define SQL_DATA_SOURCE_NAME 2
#define SQL_FETCH_DIRECTION 8
#define SQL_ODBC_VER 10
#define SQL_SERVER_NAME 13
#define SQL_SEARCH_PATTERN_ESCAPE 14
#define SQL_ODBC_API_CONFORMANCE 15
#define SQL_DATABASE_NAME 16
#define SQL_DBMS_NAME 17
#define SQL_DBMS_VER 18
#define SQL_ACCESSIBLE_TABLES 19
#define SQL_ACCESSIBLE_PROCEDURES 20
#define SQL_CURSOR_COMMIT_BEHAVIOR 23
#define SQL_CURSOR_ROLLBACK_BEHAVIOR 24
#define SQL_DATA_SOURCE_READ_ONLY 25
#define SQL_DEFAULT_TXN_ISOLATION 26
#define SQL_EXPRESSIONS_IN_ORDERBY 27
#define SQL_IDENTIFIER_CASE 28
#define SQL_IDENTIFIER_QUOTE_CHAR 29
#define SQL_MAX_COLUMN_NAME_LEN 30
#define SQL_MAX_CURSOR_NAME_LEN 31
#define SQL_MAX_SCHEMA_NAME_LEN 32
#define SQL_MAX_CATALOG_NAME_LEN 34
#define SQL_MAX_TABLE_NAME_LEN 35
#define SQL_SCROLL_CONCURRENCY 43
#define SQL_SCROLL_OPTIONS 44
#define SQL_TABLE_TERM 45
#define SQL_TXN_CAPABLE 46
#define SQL_USER_NAME 47
#define SQL_TXN_ISOLATION_OPTION 72
#define SQL_INTEGRITY 73
#define SQL_GETDATA_EXTENSIONS 81
#define SQL_NULL_COLLATION 85
#define SQL_ALTER_TABLE 86
#define SQL_COLUMN_ALIAS 87
#define SQL_GROUP_BY 88
#define SQL_KEYWORDS 89
#define SQL_ORDER_BY_COLUMNS_IN_SELECT 90
#define SQL_SPECIAL_CHARACTERS 94
#define SQL_SUBQUERIES 95
#define SQL_UNION 96
#define SQL_MAX_COLUMNS_IN_GROUP_BY 97
#define SQL_MAX_COLUMNS_IN_INDEX 98
#define SQL_MAX_COLUMNS_IN_ORDER_BY 99
#define SQL_MAX_COLUMNS_IN_SELECT 100
#define SQL_MAX_COLUMNS_IN_TABLE 75
#define SQL_MAX_INDEX_SIZE 102
#define SQL_MAX_ROW_SIZE 104
#define SQL_MAX_STATEMENT_LEN 105
#define SQL_MAX_TABLES_IN_SELECT 106
#define SQL_MAX_USER_NAME_LEN 107
#define SQL_MAX_CHAR_LITERAL_LEN 108
#define SQL_TIMEDATE_ADD_INTERVALS 109
#define SQL_TIMEDATE_DIFF_INTERVALS 110
#define SQL_NEED_LONG_DATA_LEN 111
#define SQL_MAX_BINARY_LITERAL_LEN 112
#define SQL_LIKE_ESCAPE_CLAUSE 113
#define SQL_QUALIFIER_LOCATION 114
#define SQL_ACTIVE_ENVIRONMENTS 116
#define SQL_OJ_CAPABILITIES 115
#define SQL_SQL_CONFORMANCE 118
#define SQL_DRIVER_NAME 6
#define SQL_DRIVER_VER 7
#define SQL_ODBC_SAG_CLI_CONFORMANCE 12
#define SQL_CATALOG_USAGE 92
#define SQL_CATALOG_NAME 10003
#define SQL_CATALOG_NAME_SEPARATOR 41
#define SQL_CATALOG_TERM 42
#define SQL_SCHEMA_TERM 39
#define SQL_SCHEMA_USAGE 91
#define SQL_DRIVER_ODBC_VER 77
#define SQL_ODBC_INTERFACE_CONFORMANCE 152
#define SQL_PARAM_ARRAY_ROW_COUNTS 153
#define SQL_PARAM_ARRAY_SELECTS 154
#define SQL_ASYNC_MODE 10021
#define SQL_BATCH_ROW_COUNT 120
#define SQL_BATCH_SUPPORT 121
#define SQL_DYNAMIC_CURSOR_ATTRIBUTES1 144
#define SQL_DYNAMIC_CURSOR_ATTRIBUTES2 145
#define SQL_FORWARD_ONLY_CURSOR_ATTRIBUTES1 146
#define SQL_FORWARD_ONLY_CURSOR_ATTRIBUTES2 147
#define SQL_KEYSET_CURSOR_ATTRIBUTES1 150
#define SQL_KEYSET_CURSOR_ATTRIBUTES2 151
#define SQL_STATIC_CURSOR_ATTRIBUTES1 167
#define SQL_STATIC_CURSOR_ATTRIBUTES2 168
#define SQL_STATIC_SENSITIVITY 83
#define SQL_MAX_IDENTIFIER_LEN 10005
#define SQL_AGGREGATE_FUNCTIONS 169
#define SQL_DDL_INDEX 170
#define SQL_NUMERIC_FUNCTIONS 49
#define SQL_STRING_FUNCTIONS 50
#define SQL_SYSTEM_FUNCTIONS 51
#define SQL_TIMEDATE_FUNCTIONS 52
#define SQL_CONVERT_FUNCTIONS 48
#define SQL_CONVERT_BIGINT 53
#define SQL_CONVERT_BINARY 54
#define SQL_CONVERT_BIT 55
#define SQL_CONVERT_CHAR 56
#define SQL_CONVERT_DATE 57
#define SQL_CONVERT_DECIMAL 58
#define SQL_CONVERT_DOUBLE 59
#define SQL_CONVERT_FLOAT 60
#define SQL_CONVERT_INTEGER 61
#define SQL_CONVERT_LONGVARCHAR 62
#define SQL_CONVERT_NUMERIC 63
#define SQL_CONVERT_REAL 64
#define SQL_CONVERT_SMALLINT 65
#define SQL_CONVERT_TIME 66
#define SQL_CONVERT_TIMESTAMP 67
#define SQL_CONVERT_TINYINT 68
#define SQL_CONVERT_VARBINARY 69
#define SQL_CONVERT_VARCHAR 70
#define SQL_CONVERT_LONGVARBINARY 71
#define SQL_CONVERT_GUID 173

/* Catalog-function constants (standard ODBC values). */
#define SQL_INDEX_UNIQUE 0
#define SQL_INDEX_ALL 1
#define SQL_TABLE_STAT 0
#define SQL_INDEX_CLUSTERED 1
#define SQL_INDEX_HASHED 2
#define SQL_INDEX_OTHER 3
#define SQL_BEST_ROWID 1
#define SQL_ROWVER 2
#define SQL_SCOPE_CURROW 0
#define SQL_SCOPE_TRANSACTION 1
#define SQL_SCOPE_SESSION 2
#define SQL_PC_UNKNOWN 0
#define SQL_PC_NOT_PSEUDO 1
#define SQL_PC_PSEUDO 2
#define SQL_CASCADE 0
#define SQL_RESTRICT 1
#define SQL_SET_NULL 2
#define SQL_NO_ACTION 3
#define SQL_SET_DEFAULT 4
#define SQL_PT_UNKNOWN 0
#define SQL_PT_PROCEDURE 1
#define SQL_PT_FUNCTION 2
#define SQL_IS_GRANTABLE 1
#define SQL_NOSCAN_OFF 0
#define SQL_NOSCAN_ON 1
#define SQL_IS_NOT_GRANTABLE 0

/* SQLGetInfo function-capability bits (standard ODBC values). */
#define SQL_FN_STR_CONCAT 0x00000001L
#define SQL_FN_STR_INSERT 0x00000002L
#define SQL_FN_STR_LEFT 0x00000004L
#define SQL_FN_STR_LTRIM 0x00000008L
#define SQL_FN_STR_LENGTH 0x00000010L
#define SQL_FN_STR_LOCATE 0x00000020L
#define SQL_FN_STR_LCASE 0x00000040L
#define SQL_FN_STR_REPEAT 0x00000080L
#define SQL_FN_STR_REPLACE 0x00000100L
#define SQL_FN_STR_RIGHT 0x00000200L
#define SQL_FN_STR_RTRIM 0x00000400L
#define SQL_FN_STR_SUBSTRING 0x00000800L
#define SQL_FN_STR_UCASE 0x00001000L
#define SQL_FN_STR_SPACE 0x00040000L
#define SQL_FN_NUM_ABS 0x00000001L
#define SQL_FN_NUM_CEILING 0x00000020L
#define SQL_FN_NUM_EXP 0x00000100L
#define SQL_FN_NUM_FLOOR 0x00000200L
#define SQL_FN_NUM_LOG 0x00000400L
#define SQL_FN_NUM_LOG10 0x00000800L
#define SQL_FN_NUM_MOD 0x00001000L
#define SQL_FN_NUM_PI 0x00020000L
#define SQL_FN_NUM_POWER 0x00200000L
#define SQL_FN_NUM_ROUND 0x00400000L
#define SQL_FN_NUM_SIGN 0x00002000L
#define SQL_FN_NUM_SQRT 0x00008000L
#define SQL_FN_NUM_TRUNCATE 0x00800000L
#define SQL_FN_TD_CURDATE 0x00000001L
#define SQL_FN_TD_CURTIME 0x00000002L
#define SQL_FN_TD_DAYOFMONTH 0x00000008L
#define SQL_FN_TD_DAYOFWEEK 0x00000010L
#define SQL_FN_TD_DAYOFYEAR 0x00000020L
#define SQL_FN_TD_HOUR 0x00000040L
#define SQL_FN_TD_MINUTE 0x00000080L
#define SQL_FN_TD_MONTH 0x00000100L
#define SQL_FN_TD_NOW 0x00000400L
#define SQL_FN_TD_QUARTER 0x00000800L
#define SQL_FN_TD_SECOND 0x00001000L
#define SQL_FN_TD_TIMESTAMPADD 0x00002000L
#define SQL_FN_TD_TIMESTAMPDIFF 0x00004000L
#define SQL_FN_TD_WEEK 0x00008000L
#define SQL_FN_TD_YEAR 0x00010000L
#define SQL_FN_SYS_DBNAME 0x00000002L
#define SQL_FN_SYS_IFNULL 0x00000004L
#define SQL_FN_SYS_USERNAME 0x00000001L
#define SQL_FN_CVT_CONVERT 0x00000001L
#define SQL_FN_TSI_SECOND 0x00000002L
#define SQL_FN_TSI_MINUTE 0x00000004L
#define SQL_FN_TSI_HOUR 0x00000008L
#define SQL_FN_TSI_DAY 0x00000010L
#define SQL_FN_TSI_WEEK 0x00000020L
#define SQL_FN_TSI_MONTH 0x00000040L
#define SQL_FN_TSI_QUARTER 0x00000080L
#define SQL_FN_TSI_YEAR 0x00000100L
#define SQL_OJ_LEFT 0x00000001L
#define SQL_OJ_RIGHT 0x00000002L
#define SQL_OJ_FULL 0x00000004L
#define SQL_OJ_NESTED 0x00000008L
#define SQL_OJ_NOT_ORDERED 0x00000010L
#define SQL_OJ_INNER 0x00000020L
#define SQL_OJ_ALL_COMPARISON_OPS 0x00000040L

/* SQLGetInfo values */
#define SQL_CB_DELETE 0
#define SQL_CB_CLOSE 1
#define SQL_CB_PRESERVE 2
#define SQL_TC_NONE 0
#define SQL_TC_DML 1
#define SQL_TC_DDL_COMMIT 2
#define SQL_TC_DDL_IGNORE 3
#define SQL_TC_ALL 4
#define SQL_IC_UPPER 1
#define SQL_IC_LOWER 2
#define SQL_IC_SENSITIVE 3
#define SQL_IC_MIXED 4
#define SQL_SO_FORWARD_ONLY 0x00000001UL
#define SQL_SO_KEYSET_DRIVEN 0x00000002UL
#define SQL_SO_DYNAMIC 0x00000004UL
#define SQL_SO_MIXED 0x00000008UL
#define SQL_SO_STATIC 0x00000010UL
#define SQL_GD_ANY_COLUMN 0x00000001UL
#define SQL_GD_ANY_ORDER 0x00000002UL
#define SQL_GD_BLOCK 0x00000004UL
#define SQL_GD_BOUND 0x00000008UL
#define SQL_GD_OUTPUT_PARAMS 0x00000010UL
#define SQL_GD_CONCURRENT 0x00000020UL
#define SQL_OIC_CORE 1
#define SQL_OIC_LEVEL1 2
#define SQL_OIC_LEVEL2 3
#define SQL_SC_SQL92_ENTRY 0x00000001UL
#define SQL_SC_FIPS127_2_TRANSITIONAL 0x00000002UL
#define SQL_SC_SQL92_INTERMEDIATE 0x00000004UL
#define SQL_SC_SQL92_FULL 0x00000008UL
#define SQL_AM_NONE 0
#define SQL_AM_CONNECTION 1
#define SQL_AM_STATEMENT 2
#define SQL_CA1_NEXT 0x00000001UL
#define SQL_CA1_ABSOLUTE 0x00000002UL
#define SQL_CA1_RELATIVE 0x00000004UL
#define SQL_CA1_BOOKMARK 0x00000008UL
#define SQL_CA1_LOCK_EXCLUSIVE 0x00000010UL
#define SQL_CA1_LOCK_NO_CHANGE 0x00000020UL
#define SQL_CA1_LOCK_UNLOCK 0x00000040UL
#define SQL_CA1_POS_POSITION 0x00000080UL
#define SQL_CA1_POS_UPDATE 0x00000100UL
#define SQL_CA1_POS_DELETE 0x00000200UL
#define SQL_CA1_POS_REFRESH 0x00000400UL
#define SQL_CA1_POSITIONED_UPDATE 0x00000800UL
#define SQL_CA1_POSITIONED_DELETE 0x00001000UL
#define SQL_CA1_SELECT_FOR_UPDATE 0x00002000UL
#define SQL_CA1_BULK_ADD 0x00004000UL
#define SQL_CA1_BULK_UPDATE_BY_BOOKMARK 0x00008000UL
#define SQL_CA1_BULK_DELETE_BY_BOOKMARK 0x00010000UL
#define SQL_CA1_BULK_FETCH_BY_BOOKMARK 0x00020000UL
#define SQL_FD_FETCH_NEXT 0x00000001UL
#define SQL_FD_FETCH_FIRST 0x00000002UL
#define SQL_FD_FETCH_LAST 0x00000004UL
#define SQL_FD_FETCH_PRIOR 0x00000008UL
#define SQL_FD_FETCH_ABSOLUTE 0x00000010UL
#define SQL_FD_FETCH_RELATIVE 0x00000020UL
#define SQL_FD_FETCH_BOOKMARK 0x00000080UL
#define SQL_NC_HIGH 0
#define SQL_NC_LOW 1
#define SQL_NC_START 2
#define SQL_NC_END 4
#define SQL_GB_NOT_SUPPORTED 0
#define SQL_GB_GROUP_BY_EQUALS_SELECT 1
#define SQL_GB_GROUP_BY_CONTAINS_SELECT 2
#define SQL_GB_NO_RELATION 3
#define SQL_GB_COLLATE 4
#define SQL_SQ_COMPARISON 0x00000001UL
#define SQL_SQ_EXISTS 0x00000002UL
#define SQL_SQ_IN 0x00000004UL
#define SQL_SQ_QUANTIFIED 0x00000008UL
#define SQL_SQ_CORRELATED_SUBQUERIES 0x00000010UL
#define SQL_U_UNION 0x00000001UL
#define SQL_U_UNION_ALL 0x00000002UL
#define SQL_CU_DML_STATEMENTS 0x00000001UL
#define SQL_CU_PROCEDURE_INVOCATION 0x00000002UL
#define SQL_CU_TABLE_DEFINITION 0x00000004UL
#define SQL_CU_INDEX_DEFINITION 0x00000008UL
#define SQL_CU_PRIVILEGE_DEFINITION 0x00000010UL
#define SQL_SU_DML_STATEMENTS 0x00000001UL
#define SQL_SU_PROCEDURE_INVOCATION 0x00000002UL
#define SQL_SU_TABLE_DEFINITION 0x00000004UL
#define SQL_SU_INDEX_DEFINITION 0x00000008UL
#define SQL_SU_PRIVILEGE_DEFINITION 0x00000010UL
#define SQL_QL_START 1
#define SQL_QL_END 2
#define SQL_OAC_NONE 0
#define SQL_OAC_LEVEL1 1
#define SQL_OAC_LEVEL2 2
#define SQL_OSCC_NOT_COMPLIANT 0
#define SQL_OSCC_COMPLIANT 1
#define SQL_AF_ALL 0x00000001UL
#define SQL_AF_AVG 0x00000002UL
#define SQL_AF_COUNT 0x00000004UL
#define SQL_AF_DISTINCT 0x00000008UL
#define SQL_AF_MAX 0x00000010UL
#define SQL_AF_MIN 0x00000020UL
#define SQL_AF_SUM 0x00000040UL
#define SQL_DI_CREATE_INDEX 0x00000001UL
#define SQL_DI_DROP_INDEX 0x00000002UL

/* SQLGetFunctions */
#define SQL_API_ALL_FUNCTIONS 0
#define SQL_API_ODBC3_ALL_FUNCTIONS 999
#define SQL_API_ODBC3_ALL_FUNCTIONS_SIZE 250
#define SQL_FUNC_EXISTS(pf_exists, uw_api) \
    (((pf_exists)[(uw_api) >> 4] & (1 << ((uw_api) & 0x000F))) ? SQL_TRUE : SQL_FALSE)
#define SQL_TRUE 1
#define SQL_FALSE 0
#define SQL_API_SQLALLOCCONNECT 1
#define SQL_API_SQLALLOCENV 2
#define SQL_API_SQLALLOCSTMT 3
#define SQL_API_SQLBINDCOL 4
#define SQL_API_SQLCANCEL 5
#define SQL_API_SQLCOLATTRIBUTES 6
#define SQL_API_SQLCONNECT 7
#define SQL_API_SQLDESCRIBECOL 8
#define SQL_API_SQLDISCONNECT 9
#define SQL_API_SQLERROR 10
#define SQL_API_SQLEXECDIRECT 11
#define SQL_API_SQLEXECUTE 12
#define SQL_API_SQLFETCH 13
#define SQL_API_SQLFREECONNECT 14
#define SQL_API_SQLFREEENV 15
#define SQL_API_SQLFREESTMT 16
#define SQL_API_SQLGETCURSORNAME 17
#define SQL_API_SQLNUMRESULTCOLS 18
#define SQL_API_SQLPREPARE 19
#define SQL_API_SQLROWCOUNT 20
#define SQL_API_SQLSETCURSORNAME 21
#define SQL_API_SQLSETPARAM 22
#define SQL_API_SQLTRANSACT 23
#define SQL_API_SQLBULKOPERATIONS 24
#define SQL_API_SQLDRIVERCONNECT 41
#define SQL_API_SQLGETCONNECTOPTION 42
#define SQL_API_SQLGETDATA 43
#define SQL_API_SQLGETFUNCTIONS 44
#define SQL_API_SQLGETINFO 45
#define SQL_API_SQLGETSTMTOPTION 46
#define SQL_API_SQLGETTYPEINFO 47
#define SQL_API_SQLPARAMDATA 48
#define SQL_API_SQLPUTDATA 49
#define SQL_API_SQLSETCONNECTOPTION 50
#define SQL_API_SQLSETSTMTOPTION 51
#define SQL_API_SQLSPECIALCOLUMNS 52
#define SQL_API_SQLSTATISTICS 53
#define SQL_API_SQLTABLES 54
#define SQL_API_SQLBROWSECONNECT 55
#define SQL_API_SQLCOLUMNS 56
#define SQL_API_SQLFOREIGNKEYS 57
#define SQL_API_SQLMORERESULTS 61
#define SQL_API_SQLNATIVESQL 62
#define SQL_API_SQLNUMPARAMS 63
#define SQL_API_SQLPARAMOPTIONS 64
#define SQL_API_SQLPRIMARYKEYS 65
#define SQL_API_SQLPROCEDURECOLUMNS 66
#define SQL_API_SQLPROCEDURES 67
#define SQL_API_SQLSETPOS 68
#define SQL_API_SQLSETSCROLLOPTIONS 69
#define SQL_API_SQLTABLEPRIVILEGES 70
#define SQL_API_SQLCOLUMNPRIVILEGES 71
#define SQL_API_SQLDESCRIBEPARAM 72
#define SQL_API_SQLEXTENDEDFETCH 73
#define SQL_API_SQLBINDPARAMETER 1002
#define SQL_API_SQLALLOCHANDLE 1001
#define SQL_API_SQLCLOSECURSOR 1003
#define SQL_API_SQLCOLATTRIBUTE 1004
#define SQL_API_SQLCOPYDESC 1005
#define SQL_API_SQLENDTRAN 1006
#define SQL_API_SQLFETCHSCROLL 1007
#define SQL_API_SQLFREEHANDLE 1008
#define SQL_API_SQLGETCONNECTATTR 1009
#define SQL_API_SQLGETDESCFIELD 1010
#define SQL_API_SQLGETDESCREC 1011
#define SQL_API_SQLGETDIAGFIELD 1012
#define SQL_API_SQLGETDIAGREC 1013
#define SQL_API_SQLGETENVATTR 1014
#define SQL_API_SQLGETSTMTATTR 1015
#define SQL_API_SQLSETCONNECTATTR 1016
#define SQL_API_SQLSETDESCFIELD 1017
#define SQL_API_SQLSETDESCREC 1018
#define SQL_API_SQLSETENVATTR 1019
#define SQL_API_SQLSETSTMTATTR 1020

/* Additional function prototypes implemented by this driver */
SQLRETURN SQL_API SQLGetTypeInfo(SQLHSTMT statement_handle,
                                 SQLSMALLINT data_type);
SQLRETURN SQL_API SQLNativeSql(SQLHDBC connection_handle,
                               SQLCHAR *in_statement_text,
                               SQLINTEGER text_length1,
                               SQLCHAR *out_statement_text,
                               SQLINTEGER buffer_length,
                               SQLINTEGER *text_length2_ptr);
SQLRETURN SQL_API SQLCancel(SQLHSTMT statement_handle);
SQLRETURN SQL_API SQLDescribeParam(SQLHSTMT statement_handle,
                                   SQLUSMALLINT parameter_number,
                                   SQLSMALLINT *data_type_ptr,
                                   SQLULEN *parameter_size_ptr,
                                   SQLSMALLINT *decimal_digits_ptr,
                                   SQLSMALLINT *nullable_ptr);
SQLRETURN SQL_API SQLSetCursorName(SQLHSTMT statement_handle,
                                   SQLCHAR *cursor_name,
                                   SQLSMALLINT name_length);
SQLRETURN SQL_API SQLGetCursorName(SQLHSTMT statement_handle,
                                   SQLCHAR *cursor_name,
                                   SQLSMALLINT buffer_length,
                                   SQLSMALLINT *name_length_ptr);
SQLRETURN SQL_API SQLStatistics(SQLHSTMT statement_handle,
                                SQLCHAR *catalog_name,
                                SQLSMALLINT name_length1,
                                SQLCHAR *schema_name,
                                SQLSMALLINT name_length2, SQLCHAR *table_name,
                                SQLSMALLINT name_length3,
                                SQLUSMALLINT unique, SQLUSMALLINT reserved);
SQLRETURN SQL_API SQLSpecialColumns(SQLHSTMT statement_handle,
                                    SQLUSMALLINT identifier_type,
                                    SQLCHAR *catalog_name,
                                    SQLSMALLINT name_length1,
                                    SQLCHAR *schema_name,
                                    SQLSMALLINT name_length2,
                                    SQLCHAR *table_name,
                                    SQLSMALLINT name_length3,
                                    SQLUSMALLINT scope,
                                    SQLUSMALLINT nullable);
SQLRETURN SQL_API SQLForeignKeys(SQLHSTMT statement_handle,
                                 SQLCHAR *pk_catalog_name,
                                 SQLSMALLINT name_length1,
                                 SQLCHAR *pk_schema_name,
                                 SQLSMALLINT name_length2,
                                 SQLCHAR *pk_table_name,
                                 SQLSMALLINT name_length3,
                                 SQLCHAR *fk_catalog_name,
                                 SQLSMALLINT name_length4,
                                 SQLCHAR *fk_schema_name,
                                 SQLSMALLINT name_length5,
                                 SQLCHAR *fk_table_name,
                                 SQLSMALLINT name_length6);
SQLRETURN SQL_API SQLProcedures(SQLHSTMT statement_handle,
                                SQLCHAR *catalog_name,
                                SQLSMALLINT name_length1,
                                SQLCHAR *schema_name,
                                SQLSMALLINT name_length2,
                                SQLCHAR *proc_name, SQLSMALLINT name_length3);
SQLRETURN SQL_API SQLProcedureColumns(SQLHSTMT statement_handle,
                                      SQLCHAR *catalog_name,
                                      SQLSMALLINT name_length1,
                                      SQLCHAR *schema_name,
                                      SQLSMALLINT name_length2,
                                      SQLCHAR *proc_name,
                                      SQLSMALLINT name_length3,
                                      SQLCHAR *column_name,
                                      SQLSMALLINT name_length4);
SQLRETURN SQL_API SQLTablePrivileges(SQLHSTMT statement_handle,
                                     SQLCHAR *catalog_name,
                                     SQLSMALLINT name_length1,
                                     SQLCHAR *schema_name,
                                     SQLSMALLINT name_length2,
                                     SQLCHAR *table_name,
                                     SQLSMALLINT name_length3);
SQLRETURN SQL_API SQLColumnPrivileges(SQLHSTMT statement_handle,
                                      SQLCHAR *catalog_name,
                                      SQLSMALLINT name_length1,
                                      SQLCHAR *schema_name,
                                      SQLSMALLINT name_length2,
                                      SQLCHAR *table_name,
                                      SQLSMALLINT name_length3,
                                      SQLCHAR *column_name,
                                      SQLSMALLINT name_length4);

/* Wide-character variants implemented by this driver */
SQLRETURN SQL_API SQLConnectW(SQLHDBC connection_handle,
                              SQLWCHAR *server_name, SQLSMALLINT name_length1,
                              SQLWCHAR *user_name, SQLSMALLINT name_length2,
                              SQLWCHAR *authentication,
                              SQLSMALLINT name_length3);
SQLRETURN SQL_API SQLDriverConnectW(SQLHDBC connection_handle,
                                    SQLHWND window_handle,
                                    SQLWCHAR *in_connection_string,
                                    SQLSMALLINT string_length1,
                                    SQLWCHAR *out_connection_string,
                                    SQLSMALLINT buffer_length,
                                    SQLSMALLINT *string_length2_ptr,
                                    SQLUSMALLINT driver_completion);
SQLRETURN SQL_API SQLExecDirectW(SQLHSTMT statement_handle,
                                 SQLWCHAR *statement_text,
                                 SQLINTEGER text_length);
SQLRETURN SQL_API SQLPrepareW(SQLHSTMT statement_handle,
                              SQLWCHAR *statement_text,
                              SQLINTEGER text_length);
SQLRETURN SQL_API SQLDescribeColW(SQLHSTMT statement_handle,
                                  SQLUSMALLINT column_number,
                                  SQLWCHAR *column_name,
                                  SQLSMALLINT buffer_length,
                                  SQLSMALLINT *name_length_ptr,
                                  SQLSMALLINT *data_type_ptr,
                                  SQLULEN *column_size_ptr,
                                  SQLSMALLINT *decimal_digits_ptr,
                                  SQLSMALLINT *nullable_ptr);
SQLRETURN SQL_API SQLColAttributeW(SQLHSTMT statement_handle,
                                   SQLUSMALLINT column_number,
                                   SQLUSMALLINT field_identifier,
                                   SQLPOINTER character_attribute_ptr,
                                   SQLSMALLINT buffer_length,
                                   SQLSMALLINT *string_length_ptr,
                                   SQLLEN *numeric_attribute_ptr);
SQLRETURN SQL_API SQLGetDiagRecW(SQLSMALLINT handle_type, SQLHANDLE handle,
                                 SQLSMALLINT rec_number, SQLWCHAR *sqlstate,
                                 SQLINTEGER *native_error_ptr,
                                 SQLWCHAR *message_text,
                                 SQLSMALLINT buffer_length,
                                 SQLSMALLINT *text_length_ptr);
SQLRETURN SQL_API SQLGetDiagFieldW(SQLSMALLINT handle_type, SQLHANDLE handle,
                                   SQLSMALLINT rec_number,
                                   SQLSMALLINT diag_identifier,
                                   SQLPOINTER diag_info_ptr,
                                   SQLSMALLINT buffer_length,
                                   SQLSMALLINT *string_length_ptr);
SQLRETURN SQL_API SQLGetInfoW(SQLHDBC connection_handle,
                              SQLUSMALLINT info_type,
                              SQLPOINTER info_value_ptr,
                              SQLSMALLINT buffer_length,
                              SQLSMALLINT *string_length_ptr);
SQLRETURN SQL_API SQLTablesW(SQLHSTMT statement_handle,
                             SQLWCHAR *catalog_name, SQLSMALLINT name_length1,
                             SQLWCHAR *schema_name, SQLSMALLINT name_length2,
                             SQLWCHAR *table_name, SQLSMALLINT name_length3,
                             SQLWCHAR *table_type, SQLSMALLINT name_length4);
SQLRETURN SQL_API SQLColumnsW(SQLHSTMT statement_handle,
                              SQLWCHAR *catalog_name,
                              SQLSMALLINT name_length1,
                              SQLWCHAR *schema_name,
                              SQLSMALLINT name_length2,
                              SQLWCHAR *table_name, SQLSMALLINT name_length3,
                              SQLWCHAR *column_name,
                              SQLSMALLINT name_length4);
SQLRETURN SQL_API SQLNativeSqlW(SQLHDBC connection_handle,
                                SQLWCHAR *in_statement_text,
                                SQLINTEGER text_length1,
                                SQLWCHAR *out_statement_text,
                                SQLINTEGER buffer_length,
                                SQLINTEGER *text_length2_ptr);
SQLRETURN SQL_API SQLGetCursorNameW(SQLHSTMT statement_handle,
                                    SQLWCHAR *cursor_name,
                                    SQLSMALLINT buffer_length,
                                    SQLSMALLINT *name_length_ptr);
SQLRETURN SQL_API SQLSetCursorNameW(SQLHSTMT statement_handle,
                                    SQLWCHAR *cursor_name,
                                    SQLSMALLINT name_length);
SQLRETURN SQL_API SQLPrimaryKeysW(SQLHSTMT statement_handle,
                                  SQLWCHAR *catalog_name,
                                  SQLSMALLINT name_length1,
                                  SQLWCHAR *schema_name,
                                  SQLSMALLINT name_length2,
                                  SQLWCHAR *table_name,
                                  SQLSMALLINT name_length3);
SQLRETURN SQL_API SQLStatisticsW(SQLHSTMT statement_handle,
                                 SQLWCHAR *catalog_name,
                                 SQLSMALLINT name_length1,
                                 SQLWCHAR *schema_name,
                                 SQLSMALLINT name_length2,
                                 SQLWCHAR *table_name,
                                 SQLSMALLINT name_length3,
                                 SQLUSMALLINT unique, SQLUSMALLINT reserved);
SQLRETURN SQL_API SQLSpecialColumnsW(SQLHSTMT statement_handle,
                                     SQLUSMALLINT identifier_type,
                                     SQLWCHAR *catalog_name,
                                     SQLSMALLINT name_length1,
                                     SQLWCHAR *schema_name,
                                     SQLSMALLINT name_length2,
                                     SQLWCHAR *table_name,
                                     SQLSMALLINT name_length3,
                                     SQLUSMALLINT scope,
                                     SQLUSMALLINT nullable);
SQLRETURN SQL_API SQLForeignKeysW(SQLHSTMT statement_handle,
                                  SQLWCHAR *pk_catalog_name,
                                  SQLSMALLINT name_length1,
                                  SQLWCHAR *pk_schema_name,
                                  SQLSMALLINT name_length2,
                                  SQLWCHAR *pk_table_name,
                                  SQLSMALLINT name_length3,
                                  SQLWCHAR *fk_catalog_name,
                                  SQLSMALLINT name_length4,
                                  SQLWCHAR *fk_schema_name,
                                  SQLSMALLINT name_length5,
                                  SQLWCHAR *fk_table_name,
                                  SQLSMALLINT name_length6);
SQLRETURN SQL_API SQLProceduresW(SQLHSTMT statement_handle,
                                 SQLWCHAR *catalog_name,
                                 SQLSMALLINT name_length1,
                                 SQLWCHAR *schema_name,
                                 SQLSMALLINT name_length2,
                                 SQLWCHAR *proc_name,
                                 SQLSMALLINT name_length3);
SQLRETURN SQL_API SQLProcedureColumnsW(SQLHSTMT statement_handle,
                                       SQLWCHAR *catalog_name,
                                       SQLSMALLINT name_length1,
                                       SQLWCHAR *schema_name,
                                       SQLSMALLINT name_length2,
                                       SQLWCHAR *proc_name,
                                       SQLSMALLINT name_length3,
                                       SQLWCHAR *column_name,
                                       SQLSMALLINT name_length4);
SQLRETURN SQL_API SQLTablePrivilegesW(SQLHSTMT statement_handle,
                                      SQLWCHAR *catalog_name,
                                      SQLSMALLINT name_length1,
                                      SQLWCHAR *schema_name,
                                      SQLSMALLINT name_length2,
                                      SQLWCHAR *table_name,
                                      SQLSMALLINT name_length3);
SQLRETURN SQL_API SQLColumnPrivilegesW(SQLHSTMT statement_handle,
                                       SQLWCHAR *catalog_name,
                                       SQLSMALLINT name_length1,
                                       SQLWCHAR *schema_name,
                                       SQLSMALLINT name_length2,
                                       SQLWCHAR *table_name,
                                       SQLSMALLINT name_length3,
                                       SQLWCHAR *column_name,
                                       SQLSMALLINT name_length4);

#ifdef __cplusplus
}
#endif

#endif /* VAZI_ODBC_FALLBACK_SQLEXT_H */
