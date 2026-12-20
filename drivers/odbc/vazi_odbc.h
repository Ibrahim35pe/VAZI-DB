/* VAZI ODBC driver skeleton — EXPERIMENTAL / UNTESTED.
 *
 * No ODBC headers (sql.h) or driver manager were available on the
 * build machine (Phase 9, 2026-12-19), so this skeleton has never
 * been compiled against real ODBC headers or loaded by a driver
 * manager. It defines the handle/state layout and the core entry
 * points an VAZI ODBC driver needs; every function that would talk
 * to the server currently returns SQL_ERROR with a diagnostic saying
 * so. Nothing here is claimed to work.
 */
#ifndef VAZI_ODBC_H
#define VAZI_ODBC_H

#include <sql.h>
#include <sqlext.h>

#ifdef __cplusplus
extern "C" {
#endif

/* Driver-private handle types (opaque to the driver manager). */
typedef struct VaziEnv {
    SQLCHAR diag_state[6];
    SQLCHAR diag_message[256];
} VaziEnv;

typedef struct VaziDbc {
    VaziEnv *env;
    int connected;
    char host[256];
    int port;
    char database[128];
    SQLCHAR diag_state[6];
    SQLCHAR diag_message[256];
} VaziDbc;

typedef struct VaziStmt {
    VaziDbc *dbc;
    SQLCHAR diag_state[6];
    SQLCHAR diag_message[256];
} VaziStmt;

#ifdef __cplusplus
}
#endif

#endif /* VAZI_ODBC_H */
