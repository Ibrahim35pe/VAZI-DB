/* Minimal ODBC core definitions (ABI-compatible subset).
 * See sqltypes.h in this directory for why this exists: it is a
 * fallback for machines without unixODBC headers. The Makefile uses
 * the system headers whenever they are installed. Constant values
 * follow the ODBC 3.x specification.
 */
#ifndef VAZI_ODBC_FALLBACK_SQL_H
#define VAZI_ODBC_FALLBACK_SQL_H

#include "sqltypes.h"

#ifdef __cplusplus
extern "C" {
#endif

#if defined(_WIN32)
#define SQL_API __stdcall
#else
#define SQL_API
#endif

/* Return codes */
#define SQL_SUCCESS 0
#define SQL_SUCCESS_WITH_INFO 1
#define SQL_NO_DATA 100
#define SQL_ERROR (-1)
#define SQL_INVALID_HANDLE (-2)
#define SQL_STILL_EXECUTING 2
#define SQL_NEED_DATA 99
#define SQL_SUCCEEDED(rc) (((rc) & (~1)) == 0)

/* Special length/indicator values */
#define SQL_NTS (-3)
#define SQL_NULL_DATA (-1)
#define SQL_DATA_AT_EXEC (-2)
#define SQL_DEFAULT_PARAM (-5)
#define SQL_IGNORE (-6)
#define SQL_COLUMN_IGNORE (-6)
#define SQL_LEN_DATA_AT_EXEC_OFFSET (-100)
#define SQL_LEN_DATA_AT_EXEC(length) (-(length) + SQL_LEN_DATA_AT_EXEC_OFFSET)

/* Handle types */
#define SQL_HANDLE_ENV 1
#define SQL_HANDLE_DBC 2
#define SQL_HANDLE_STMT 3
#define SQL_HANDLE_DESC 4

/* Environment attributes */
#define SQL_ATTR_ODBC_VERSION 200
#define SQL_OV_ODBC2 2
#define SQL_OV_ODBC3 3
#define SQL_OV_ODBC3_80 380
#define SQL_ATTR_CONNECTION_POOLING 201
#define SQL_ATTR_CP_MATCH 202
#define SQL_ATTR_OUTPUT_NTS 10001

/* Connection attributes */
#define SQL_ATTR_ACCESS_MODE 101
#define SQL_MODE_READ_WRITE 0
#define SQL_MODE_READ_ONLY 1
#define SQL_ATTR_AUTOCOMMIT 102
#define SQL_AUTOCOMMIT_OFF 0
#define SQL_AUTOCOMMIT_ON 1
#define SQL_ATTR_LOGIN_TIMEOUT 103
#define SQL_ATTR_TRACE 104
#define SQL_ATTR_TRACEFILE 105
#define SQL_ATTR_TRANSLATE_LIB 106
#define SQL_ATTR_TRANSLATE_OPTION 107
#define SQL_ATTR_TXN_ISOLATION 108
#define SQL_ATTR_CURRENT_CATALOG 109
#define SQL_ATTR_ODBC_CURSORS 110
#define SQL_ATTR_QUIET_MODE 111
#define SQL_ATTR_PACKET_SIZE 112
#define SQL_ATTR_CONNECTION_TIMEOUT 113
#define SQL_ATTR_DISCONNECT_BEHAVIOR 114
#define SQL_ATTR_ENLIST_IN_DTC 1207
#define SQL_ATTR_ENLIST_IN_XA 1208
#define SQL_ATTR_CONNECTION_DEAD 1209
#define SQL_ATTR_METADATA_ID 10014

/* Statement attributes */
#define SQL_ATTR_QUERY_TIMEOUT 0
#define SQL_ATTR_MAX_ROWS 1
#define SQL_ATTR_NOSCAN 2
#define SQL_ATTR_MAX_LENGTH 3
#define SQL_ATTR_ASYNC_ENABLE 4
#define SQL_ASYNC_ENABLE_OFF 0
#define SQL_ASYNC_ENABLE_ON 1
#define SQL_BIND_TYPE 5
#define SQL_ATTR_BIND_TYPE SQL_BIND_TYPE
#define SQL_ATTR_CURSOR_TYPE 6
#define SQL_CURSOR_FORWARD_ONLY 0
#define SQL_CURSOR_KEYSET_DRIVEN 1
#define SQL_CURSOR_DYNAMIC 2
#define SQL_CURSOR_STATIC 3
#define SQL_ATTR_CONCURRENCY 7
#define SQL_CONCUR_READ_ONLY 1
#define SQL_CONCUR_LOCK 2
#define SQL_CONCUR_ROWVER 3
#define SQL_CONCUR_VALUES 4
#define SQL_ATTR_KEYSET_SIZE 8
#define SQL_ROWSET_SIZE 9
#define SQL_ATTR_ROWSET_SIZE SQL_ROWSET_SIZE
#define SQL_ATTR_SIMULATE_CURSOR 10
#define SQL_ATTR_RETRIEVE_DATA 11
#define SQL_ATTR_USE_BOOKMARKS 12
#define SQL_UB_OFF 0
#define SQL_UB_ON 1
#define SQL_ATTR_ROW_NUMBER 14
#define SQL_ATTR_CURSOR_SCROLLABLE (-1)
#define SQL_NONSCROLLABLE 0
#define SQL_SCROLLABLE 1
#define SQL_ATTR_CURSOR_SENSITIVITY (-2)
#define SQL_UNSPECIFIED 0
#define SQL_INSENSITIVE 1
#define SQL_SENSITIVE 2
#define SQL_ATTR_PARAM_BIND_OFFSET_PTR 17
#define SQL_ATTR_PARAM_BIND_TYPE 18
#define SQL_ATTR_PARAM_OPERATION_PTR 19
#define SQL_ATTR_PARAM_STATUS_PTR 20
#define SQL_ATTR_PARAMS_PROCESSED_PTR 21
#define SQL_ATTR_PARAMSET_SIZE 22
#define SQL_ATTR_ROW_BIND_OFFSET_PTR 23
#define SQL_ATTR_ROW_OPERATION_PTR 24
#define SQL_ATTR_ROW_STATUS_PTR 25
#define SQL_ATTR_ROWS_FETCHED_PTR 26
#define SQL_ATTR_ROW_ARRAY_SIZE 27
#define SQL_ATTR_ROW_BIND_TYPE SQL_ATTR_BIND_TYPE
#define SQL_ATTR_APP_PARAM_DESC 10010
#define SQL_ATTR_APP_ROW_DESC 10011
#define SQL_ATTR_IMP_PARAM_DESC 10012
#define SQL_ATTR_IMP_ROW_DESC 10013
#define SQL_ATTR_ENABLE_AUTO_IPD 15
#define SQL_ATTR_FETCH_BOOKMARK_PTR 16

/* Transaction isolation levels */
#define SQL_TXN_READ_UNCOMMITTED 1
#define SQL_TXN_READ_COMMITTED 2
#define SQL_TXN_REPEATABLE_READ 4
#define SQL_TXN_SERIALIZABLE 8

/* SQL data types */
#define SQL_UNKNOWN_TYPE 0
#define SQL_ALL_TYPES 0
#define SQL_CHAR 1
#define SQL_NUMERIC 2
#define SQL_DECIMAL 3
#define SQL_INTEGER 4
#define SQL_SMALLINT 5
#define SQL_FLOAT 6
#define SQL_REAL 7
#define SQL_DOUBLE 8
#define SQL_DATETIME 9
#define SQL_INTERVAL 10
#define SQL_VARCHAR 12
#define SQL_TYPE_DATE 91
#define SQL_TYPE_TIME 92
#define SQL_TYPE_TIMESTAMP 93
#define SQL_LONGVARCHAR (-1)
#define SQL_BINARY (-2)
#define SQL_VARBINARY (-3)
#define SQL_LONGVARBINARY (-4)
#define SQL_BIGINT (-5)
#define SQL_TINYINT (-6)
#define SQL_BIT (-7)
#define SQL_WCHAR (-8)
#define SQL_WVARCHAR (-9)
#define SQL_WLONGVARCHAR (-10)
#define SQL_GUID (-11)

/* Datetime subcodes */
#define SQL_CODE_DATE 1
#define SQL_CODE_TIME 2
#define SQL_CODE_TIMESTAMP 3

/* C data types */
#define SQL_C_CHAR 1
#define SQL_C_NUMERIC 2
#define SQL_C_LONG 4
#define SQL_C_SHORT 5
#define SQL_C_FLOAT 7
#define SQL_C_DOUBLE 8
#define SQL_C_TYPE_DATE 91
#define SQL_C_TYPE_TIME 92
#define SQL_C_TYPE_TIMESTAMP 93
#define SQL_C_BINARY (-2)
#define SQL_C_BIT (-7)
#define SQL_C_WCHAR (-8)
#define SQL_C_GUID (-11)
#define SQL_C_SBIGINT (-25)
#define SQL_C_UBIGINT (-27)
#define SQL_C_TINYINT (-6)
#define SQL_C_STINYINT (-26)
#define SQL_C_UTINYINT (-28)
#define SQL_C_SSHORT (-15)
#define SQL_C_USHORT (-17)
#define SQL_C_SLONG (-16)
#define SQL_C_ULONG (-18)
#define SQL_C_DEFAULT 99

/* Fetch orientations */
#define SQL_FETCH_NEXT 1
#define SQL_FETCH_FIRST 2
#define SQL_FETCH_LAST 3
#define SQL_FETCH_PRIOR 4
#define SQL_FETCH_ABSOLUTE 5
#define SQL_FETCH_RELATIVE 6
#define SQL_FETCH_BOOKMARK 8

/* SQLFreeStmt options */
#define SQL_CLOSE 0
#define SQL_DROP 1
#define SQL_UNBIND 2
#define SQL_RESET_PARAMS 3

/* SQLEndTran / SQLTransact completion types */
#define SQL_COMMIT 0
#define SQL_ROLLBACK 1

/* Parameter types */
#define SQL_PARAM_TYPE_UNKNOWN 0
#define SQL_PARAM_INPUT 1
#define SQL_PARAM_INPUT_OUTPUT 2
#define SQL_RESULT_COL 3
#define SQL_PARAM_OUTPUT 4
#define SQL_RETURN_VALUE 5

/* Nullability */
#define SQL_NO_NULLS 0
#define SQL_NULLABLE 1
#define SQL_NULLABLE_UNKNOWN 2

/* DriverConnect completion */
#define SQL_DRIVER_NOPROMPT 0
#define SQL_DRIVER_COMPLETE 1
#define SQL_DRIVER_PROMPT 2
#define SQL_DRIVER_COMPLETE_REQUIRED 3

/* String-length sentinels for attribute values */
#define SQL_IS_POINTER (-4)
#define SQL_IS_UINTEGER (-5)
#define SQL_IS_INTEGER (-6)
#define SQL_IS_USMALLINT (-7)
#define SQL_IS_SMALLINT (-8)

#define SQL_MAX_MESSAGE_LENGTH 512
#define SQL_SQLSTATE_SIZE 5
#define SQL_MAX_DSN_LENGTH 32

/* Column/descriptor field identifiers (SQLColAttribute) */
#define SQL_COLUMN_COUNT 0
#define SQL_COLUMN_NAME 1
#define SQL_COLUMN_TYPE 2
#define SQL_COLUMN_LENGTH 3
#define SQL_COLUMN_PRECISION 4
#define SQL_COLUMN_SCALE 5
#define SQL_COLUMN_DISPLAY_SIZE 6
#define SQL_COLUMN_NULLABLE 7
#define SQL_COLUMN_UNSIGNED 8
#define SQL_COLUMN_MONEY 9
#define SQL_COLUMN_UPDATABLE 10
#define SQL_COLUMN_AUTO_INCREMENT 11
#define SQL_COLUMN_CASE_SENSITIVE 12
#define SQL_COLUMN_SEARCHABLE 13
#define SQL_COLUMN_TYPE_NAME 14
#define SQL_COLUMN_TABLE_NAME 15
#define SQL_COLUMN_OWNER_NAME 16
#define SQL_COLUMN_QUALIFIER_NAME 17
#define SQL_COLUMN_LABEL 18

#define SQL_DESC_COUNT 1001
#define SQL_DESC_TYPE 1002
#define SQL_DESC_LENGTH 1003
#define SQL_DESC_OCTET_LENGTH_PTR 1004
#define SQL_DESC_PRECISION 1005
#define SQL_DESC_SCALE 1006
#define SQL_DESC_DATETIME_INTERVAL_CODE 1007
#define SQL_DESC_NULLABLE 1008
#define SQL_DESC_INDICATOR_PTR 1009
#define SQL_DESC_DATA_PTR 1010
#define SQL_DESC_NAME 1011
#define SQL_DESC_UNNAMED 1012
#define SQL_DESC_OCTET_LENGTH 1013
#define SQL_DESC_ALLOC_TYPE 1099
#define SQL_DESC_ARRAY_SIZE 20
#define SQL_DESC_ARRAY_STATUS_PTR 21
#define SQL_DESC_AUTO_UNIQUE_VALUE 11
#define SQL_DESC_BASE_COLUMN_NAME 22
#define SQL_DESC_BASE_TABLE_NAME 23
#define SQL_DESC_BIND_OFFSET_PTR 24
#define SQL_DESC_BIND_TYPE 25
#define SQL_DESC_CASE_SENSITIVE 12
#define SQL_DESC_CATALOG_NAME 17
#define SQL_DESC_CONCISE_TYPE 2
#define SQL_DESC_DISPLAY_SIZE 6
#define SQL_DESC_FIXED_PREC_SCALE 9
#define SQL_DESC_LABEL 18
#define SQL_DESC_LITERAL_PREFIX 27
#define SQL_DESC_LITERAL_SUFFIX 28
#define SQL_DESC_LOCAL_TYPE_NAME 29
#define SQL_DESC_NUM_PREC_RADIX 32
#define SQL_DESC_PARAMETER_TYPE 33
#define SQL_DESC_ROWVER 34
#define SQL_DESC_SCHEMA_NAME 16
#define SQL_DESC_SEARCHABLE 13
#define SQL_DESC_TABLE_NAME 15
#define SQL_DESC_TYPE_NAME 14
#define SQL_DESC_UNSIGNED 8
#define SQL_DESC_UPDATABLE 10

#define SQL_NAMED 0
#define SQL_UNNAMED 1
#define SQL_ATTR_READONLY 0
#define SQL_ATTR_WRITE 1
#define SQL_ATTR_READWRITE_UNKNOWN 2
#define SQL_PRED_NONE 0
#define SQL_PRED_CHAR 1
#define SQL_PRED_BASIC 2
#define SQL_PRED_SEARCHABLE 3

/* Diagnostic fields */
#define SQL_DIAG_RETURNCODE 1
#define SQL_DIAG_NUMBER 2
#define SQL_DIAG_ROW_COUNT 3
#define SQL_DIAG_SQLSTATE 4
#define SQL_DIAG_NATIVE 5
#define SQL_DIAG_MESSAGE_TEXT 6
#define SQL_DIAG_DYNAMIC_FUNCTION 7
#define SQL_DIAG_CLASS_ORIGIN 8
#define SQL_DIAG_SUBCLASS_ORIGIN 9
#define SQL_DIAG_CONNECTION_NAME 10
#define SQL_DIAG_SERVER_NAME 11
#define SQL_DIAG_DYNAMIC_FUNCTION_CODE 12
#define SQL_DIAG_CURSOR_ROW_COUNT (-1249)
#define SQL_DIAG_ROW_NUMBER (-1)
#define SQL_DIAG_COLUMN_NUMBER (-2)

/* Core function prototypes (subset implemented by this driver) */
SQLRETURN SQL_API SQLAllocHandle(SQLSMALLINT handle_type,
                                 SQLHANDLE input_handle,
                                 SQLHANDLE *output_handle);
SQLRETURN SQL_API SQLFreeHandle(SQLSMALLINT handle_type, SQLHANDLE handle);
SQLRETURN SQL_API SQLSetEnvAttr(SQLHENV environment_handle,
                                SQLINTEGER attribute, SQLPOINTER value,
                                SQLINTEGER string_length);
SQLRETURN SQL_API SQLGetEnvAttr(SQLHENV environment_handle,
                                SQLINTEGER attribute, SQLPOINTER value,
                                SQLINTEGER buffer_length,
                                SQLINTEGER *string_length);
SQLRETURN SQL_API SQLConnect(SQLHDBC connection_handle,
                             SQLCHAR *server_name, SQLSMALLINT name_length1,
                             SQLCHAR *user_name, SQLSMALLINT name_length2,
                             SQLCHAR *authentication,
                             SQLSMALLINT name_length3);
SQLRETURN SQL_API SQLDriverConnect(SQLHDBC connection_handle,
                                   SQLHWND window_handle,
                                   SQLCHAR *in_connection_string,
                                   SQLSMALLINT string_length1,
                                   SQLCHAR *out_connection_string,
                                   SQLSMALLINT buffer_length,
                                   SQLSMALLINT *string_length2_ptr,
                                   SQLUSMALLINT driver_completion);
SQLRETURN SQL_API SQLDisconnect(SQLHDBC connection_handle);
SQLRETURN SQL_API SQLSetConnectAttr(SQLHDBC connection_handle,
                                    SQLINTEGER attribute, SQLPOINTER value,
                                    SQLINTEGER string_length);
SQLRETURN SQL_API SQLGetConnectAttr(SQLHDBC connection_handle,
                                    SQLINTEGER attribute, SQLPOINTER value,
                                    SQLINTEGER buffer_length,
                                    SQLINTEGER *string_length);
SQLRETURN SQL_API SQLSetStmtAttr(SQLHSTMT statement_handle,
                                 SQLINTEGER attribute, SQLPOINTER value,
                                 SQLINTEGER string_length);
SQLRETURN SQL_API SQLGetStmtAttr(SQLHSTMT statement_handle,
                                 SQLINTEGER attribute, SQLPOINTER value,
                                 SQLINTEGER buffer_length,
                                 SQLINTEGER *string_length);
SQLRETURN SQL_API SQLEndTran(SQLSMALLINT handle_type, SQLHANDLE handle,
                             SQLSMALLINT completion_type);
SQLRETURN SQL_API SQLPrepare(SQLHSTMT statement_handle,
                             SQLCHAR *statement_text,
                             SQLINTEGER text_length);
SQLRETURN SQL_API SQLExecute(SQLHSTMT statement_handle);
SQLRETURN SQL_API SQLExecDirect(SQLHSTMT statement_handle,
                                SQLCHAR *statement_text,
                                SQLINTEGER text_length);
SQLRETURN SQL_API SQLNumParams(SQLHSTMT statement_handle,
                               SQLSMALLINT *parameter_count_ptr);
SQLRETURN SQL_API SQLBindParameter(SQLHSTMT statement_handle,
                                   SQLUSMALLINT parameter_number,
                                   SQLSMALLINT input_output_type,
                                   SQLSMALLINT value_type,
                                   SQLSMALLINT parameter_type,
                                   SQLULEN column_size,
                                   SQLSMALLINT decimal_digits,
                                   SQLPOINTER parameter_value_ptr,
                                   SQLLEN buffer_length,
                                   SQLLEN *str_len_or_ind_ptr);
SQLRETURN SQL_API SQLNumResultCols(SQLHSTMT statement_handle,
                                   SQLSMALLINT *column_count_ptr);
SQLRETURN SQL_API SQLDescribeCol(SQLHSTMT statement_handle,
                                 SQLUSMALLINT column_number,
                                 SQLCHAR *column_name,
                                 SQLSMALLINT buffer_length,
                                 SQLSMALLINT *name_length_ptr,
                                 SQLSMALLINT *data_type_ptr,
                                 SQLULEN *column_size_ptr,
                                 SQLSMALLINT *decimal_digits_ptr,
                                 SQLSMALLINT *nullable_ptr);
SQLRETURN SQL_API SQLColAttribute(SQLHSTMT statement_handle,
                                  SQLUSMALLINT column_number,
                                  SQLUSMALLINT field_identifier,
                                  SQLPOINTER character_attribute_ptr,
                                  SQLSMALLINT buffer_length,
                                  SQLSMALLINT *string_length_ptr,
                                  SQLLEN *numeric_attribute_ptr);
SQLRETURN SQL_API SQLBindCol(SQLHSTMT statement_handle,
                             SQLUSMALLINT column_number,
                             SQLSMALLINT target_type,
                             SQLPOINTER target_value_ptr,
                             SQLLEN buffer_length,
                             SQLLEN *str_len_or_ind_ptr);
SQLRETURN SQL_API SQLFetch(SQLHSTMT statement_handle);
SQLRETURN SQL_API SQLFetchScroll(SQLHSTMT statement_handle,
                                 SQLSMALLINT fetch_orientation,
                                 SQLLEN fetch_offset);
SQLRETURN SQL_API SQLGetData(SQLHSTMT statement_handle,
                             SQLUSMALLINT column_number,
                             SQLSMALLINT target_type,
                             SQLPOINTER target_value_ptr,
                             SQLLEN buffer_length,
                             SQLLEN *str_len_or_ind_ptr);
SQLRETURN SQL_API SQLRowCount(SQLHSTMT statement_handle,
                              SQLLEN *row_count_ptr);
SQLRETURN SQL_API SQLCloseCursor(SQLHSTMT statement_handle);
SQLRETURN SQL_API SQLFreeStmt(SQLHSTMT statement_handle,
                              SQLUSMALLINT option);
SQLRETURN SQL_API SQLMoreResults(SQLHSTMT statement_handle);
SQLRETURN SQL_API SQLGetDiagRec(SQLSMALLINT handle_type, SQLHANDLE handle,
                                SQLSMALLINT rec_number, SQLCHAR *sqlstate,
                                SQLINTEGER *native_error_ptr,
                                SQLCHAR *message_text,
                                SQLSMALLINT buffer_length,
                                SQLSMALLINT *text_length_ptr);
SQLRETURN SQL_API SQLGetDiagField(SQLSMALLINT handle_type, SQLHANDLE handle,
                                  SQLSMALLINT rec_number,
                                  SQLSMALLINT diag_identifier,
                                  SQLPOINTER diag_info_ptr,
                                  SQLSMALLINT buffer_length,
                                  SQLSMALLINT *string_length_ptr);
SQLRETURN SQL_API SQLGetInfo(SQLHDBC connection_handle,
                             SQLUSMALLINT info_type, SQLPOINTER info_value_ptr,
                             SQLSMALLINT buffer_length,
                             SQLSMALLINT *string_length_ptr);
SQLRETURN SQL_API SQLGetFunctions(SQLHDBC connection_handle,
                                  SQLUSMALLINT function_id,
                                  SQLUSMALLINT *supported_ptr);
SQLRETURN SQL_API SQLTables(SQLHSTMT statement_handle, SQLCHAR *catalog_name,
                            SQLSMALLINT name_length1, SQLCHAR *schema_name,
                            SQLSMALLINT name_length2, SQLCHAR *table_name,
                            SQLSMALLINT name_length3, SQLCHAR *table_type,
                            SQLSMALLINT name_length4);
SQLRETURN SQL_API SQLColumns(SQLHSTMT statement_handle, SQLCHAR *catalog_name,
                             SQLSMALLINT name_length1, SQLCHAR *schema_name,
                             SQLSMALLINT name_length2, SQLCHAR *table_name,
                             SQLSMALLINT name_length3, SQLCHAR *column_name,
                             SQLSMALLINT name_length4);
SQLRETURN SQL_API SQLPrimaryKeys(SQLHSTMT statement_handle,
                                 SQLCHAR *catalog_name,
                                 SQLSMALLINT name_length1,
                                 SQLCHAR *schema_name,
                                 SQLSMALLINT name_length2,
                                 SQLCHAR *table_name,
                                 SQLSMALLINT name_length3);

#ifdef __cplusplus
}
#endif

#endif /* VAZI_ODBC_FALLBACK_SQL_H */
