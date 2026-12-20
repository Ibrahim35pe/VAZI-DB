/* VAZI ODBC driver skeleton — EXPERIMENTAL / UNTESTED.
 * See vazi_odbc.h. Handle allocation/freeing and diagnostics are
 * implemented; connection and statement execution are explicit
 * SQL_ERROR stubs until an VZP/1 client is ported to C and the
 * driver can be built/tested against a real ODBC driver manager
 * (unixODBC) — neither was available on the build machine.
 */
#include "vazi_odbc.h"

#include <stdlib.h>
#include <string.h>

static void set_diag(SQLCHAR *state, SQLCHAR *message,
                     const char *sqlstate, const char *text) {
    strncpy((char *)state, sqlstate, 5);
    state[5] = '\0';
    strncpy((char *)message, text, 255);
    message[255] = '\0';
}

SQLRETURN SQL_API SQLAllocHandle(SQLSMALLINT handle_type,
                                 SQLHANDLE input_handle,
                                 SQLHANDLE *output_handle) {
    if (output_handle == NULL) {
        return SQL_ERROR;
    }
    switch (handle_type) {
        case SQL_HANDLE_ENV: {
            VaziEnv *env = (VaziEnv *)calloc(1, sizeof(VaziEnv));
            if (env == NULL) return SQL_ERROR;
            set_diag(env->diag_state, env->diag_message, "00000", "");
            *output_handle = env;
            return SQL_SUCCESS;
        }
        case SQL_HANDLE_DBC: {
            VaziDbc *dbc = (VaziDbc *)calloc(1, sizeof(VaziDbc));
            if (dbc == NULL) return SQL_ERROR;
            dbc->env = (VaziEnv *)input_handle;
            dbc->port = 7654;
            set_diag(dbc->diag_state, dbc->diag_message, "00000", "");
            *output_handle = dbc;
            return SQL_SUCCESS;
        }
        case SQL_HANDLE_STMT: {
            VaziStmt *stmt = (VaziStmt *)calloc(1, sizeof(VaziStmt));
            if (stmt == NULL) return SQL_ERROR;
            stmt->dbc = (VaziDbc *)input_handle;
            set_diag(stmt->diag_state, stmt->diag_message, "00000", "");
            *output_handle = stmt;
            return SQL_SUCCESS;
        }
        default:
            return SQL_ERROR;
    }
}

SQLRETURN SQL_API SQLFreeHandle(SQLSMALLINT handle_type, SQLHANDLE handle) {
    (void)handle_type;
    free(handle);
    return SQL_SUCCESS;
}

SQLRETURN SQL_API SQLSetEnvAttr(SQLHENV environment_handle,
                                SQLINTEGER attribute,
                                SQLPOINTER value,
                                SQLINTEGER string_length) {
    (void)environment_handle;
    (void)value;
    (void)string_length;
    if (attribute == SQL_ATTR_ODBC_VERSION) {
        return SQL_SUCCESS;
    }
    return SQL_SUCCESS_WITH_INFO;
}

SQLRETURN SQL_API SQLDriverConnect(SQLHDBC connection_handle,
                                   SQLHWND window_handle,
                                   SQLCHAR *in_connection_string,
                                   SQLSMALLINT string_length1,
                                   SQLCHAR *out_connection_string,
                                   SQLSMALLINT buffer_length,
                                   SQLSMALLINT *string_length2_ptr,
                                   SQLUSMALLINT driver_completion) {
    VaziDbc *dbc = (VaziDbc *)connection_handle;
    (void)window_handle;
    (void)in_connection_string;
    (void)string_length1;
    (void)out_connection_string;
    (void)buffer_length;
    (void)string_length2_ptr;
    (void)driver_completion;
    if (dbc == NULL) return SQL_INVALID_HANDLE;
    /* TODO(phase-10): parse SERVER/PORT/DATABASE/UID/PWD, open VZP/1
     * socket, HELLO/AUTH. Until then: fail loudly, never fake success. */
    set_diag(dbc->diag_state, dbc->diag_message, "08001",
             "VAZI ODBC driver is an EXPERIMENTAL/UNTESTED skeleton; "
             "connection is not implemented yet");
    return SQL_ERROR;
}

SQLRETURN SQL_API SQLDisconnect(SQLHDBC connection_handle) {
    VaziDbc *dbc = (VaziDbc *)connection_handle;
    if (dbc == NULL) return SQL_INVALID_HANDLE;
    dbc->connected = 0;
    return SQL_SUCCESS;
}

SQLRETURN SQL_API SQLExecDirect(SQLHSTMT statement_handle,
                                SQLCHAR *statement_text,
                                SQLINTEGER text_length) {
    VaziStmt *stmt = (VaziStmt *)statement_handle;
    (void)statement_text;
    (void)text_length;
    if (stmt == NULL) return SQL_INVALID_HANDLE;
    set_diag(stmt->diag_state, stmt->diag_message, "0A000",
             "VAZI ODBC driver is an EXPERIMENTAL/UNTESTED skeleton; "
             "statement execution is not implemented yet");
    return SQL_ERROR;
}

SQLRETURN SQL_API SQLPrepare(SQLHSTMT statement_handle,
                             SQLCHAR *statement_text,
                             SQLINTEGER text_length) {
    return SQLExecDirect(statement_handle, statement_text, text_length);
}

SQLRETURN SQL_API SQLExecute(SQLHSTMT statement_handle) {
    VaziStmt *stmt = (VaziStmt *)statement_handle;
    if (stmt == NULL) return SQL_INVALID_HANDLE;
    set_diag(stmt->diag_state, stmt->diag_message, "0A000",
             "VAZI ODBC driver is an EXPERIMENTAL/UNTESTED skeleton");
    return SQL_ERROR;
}

SQLRETURN SQL_API SQLFetch(SQLHSTMT statement_handle) {
    (void)statement_handle;
    return SQL_NO_DATA;
}

SQLRETURN SQL_API SQLGetDiagRec(SQLSMALLINT handle_type,
                                SQLHANDLE handle,
                                SQLSMALLINT rec_number,
                                SQLCHAR *sqlstate,
                                SQLINTEGER *native_error_ptr,
                                SQLCHAR *message_text,
                                SQLSMALLINT buffer_length,
                                SQLSMALLINT *text_length_ptr) {
    const SQLCHAR *state = NULL;
    const SQLCHAR *message = NULL;
    if (rec_number != 1 || handle == NULL) return SQL_NO_DATA;
    switch (handle_type) {
        case SQL_HANDLE_ENV:
            state = ((VaziEnv *)handle)->diag_state;
            message = ((VaziEnv *)handle)->diag_message;
            break;
        case SQL_HANDLE_DBC:
            state = ((VaziDbc *)handle)->diag_state;
            message = ((VaziDbc *)handle)->diag_message;
            break;
        case SQL_HANDLE_STMT:
            state = ((VaziStmt *)handle)->diag_state;
            message = ((VaziStmt *)handle)->diag_message;
            break;
        default:
            return SQL_INVALID_HANDLE;
    }
    if (sqlstate != NULL) memcpy(sqlstate, state, 6);
    if (native_error_ptr != NULL) *native_error_ptr = 0;
    if (message_text != NULL && buffer_length > 0) {
        strncpy((char *)message_text, (const char *)message,
                (size_t)buffer_length - 1);
        message_text[buffer_length - 1] = '\0';
    }
    if (text_length_ptr != NULL) {
        *text_length_ptr = (SQLSMALLINT)strlen((const char *)message);
    }
    return SQL_SUCCESS;
}
