/* Direct driver-API test harness for the VAZI ODBC driver.
 *
 * Links the driver directly (no driver manager) and exercises it
 * against a real running vazi-server. Connection settings come from
 * the environment:
 *   VAZI_ODBC_HOST      default 127.0.0.1
 *   VAZI_ODBC_PORT      default 7654
 *   VAZI_ODBC_USER      default admin
 *   VAZI_ODBC_PASSWORD  default (empty)
 *   VAZI_ODBC_DATABASE  default (empty = server default)
 *
 * Exit code 0 = all checks passed. Every check prints PASS/FAIL so
 * the output is usable as test evidence.
 */
#include <sql.h>
#include <sqlext.h>

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

static int g_pass = 0;
static int g_fail = 0;

static void check(int condition, const char *what) {
    if (condition) {
        g_pass++;
        printf("PASS: %s\n", what);
    } else {
        g_fail++;
        printf("FAIL: %s\n", what);
    }
}

static void print_diag(SQLSMALLINT handle_type, SQLHANDLE handle,
                       const char *where) {
    SQLCHAR state[6];
    SQLCHAR message[512];
    SQLINTEGER native = 0;
    SQLSMALLINT len = 0;
    if (SQLGetDiagRec(handle_type, handle, 1, state, &native, message,
                      (SQLSMALLINT)sizeof(message), &len) == SQL_SUCCESS) {
        printf("  diag at %s: SQLSTATE=%s native=%d message=%s\n", where,
               state, (int)native, message);
    }
}

static int diag_state_is(SQLSMALLINT handle_type, SQLHANDLE handle,
                         const char *want_state, SQLINTEGER want_native) {
    SQLCHAR state[6];
    SQLCHAR message[512];
    SQLINTEGER native = 0;
    SQLSMALLINT len = 0;
    SQLRETURN rc = SQLGetDiagRec(handle_type, handle, 1, state, &native,
                                 message, (SQLSMALLINT)sizeof(message),
                                 &len);
    if (rc != SQL_SUCCESS) return 0;
    if (strcmp((const char *)state, want_state) != 0) return 0;
    if (want_native != 0 && native != want_native) return 0;
    return 1;
}

static const char *env_or(const char *name, const char *fallback) {
    const char *v = getenv(name);
    return (v != NULL && v[0] != '\0') ? v : fallback;
}

static SQLRETURN exec_sql(SQLHSTMT stmt, const char *sql, const char *what) {
    SQLRETURN rc = SQLExecDirect(stmt, (SQLCHAR *)sql, SQL_NTS);
    if (rc != SQL_SUCCESS && rc != SQL_SUCCESS_WITH_INFO) {
        printf("  exec failed (%s): %s\n", what, sql);
        print_diag(SQL_HANDLE_STMT, stmt, what);
    }
    check(rc == SQL_SUCCESS || rc == SQL_SUCCESS_WITH_INFO, what);
    return rc;
}

int main(void) {
    const char *host = env_or("VAZI_ODBC_HOST", "127.0.0.1");
    const char *port = env_or("VAZI_ODBC_PORT", "7654");
    const char *user = env_or("VAZI_ODBC_USER", "admin");
    const char *password = getenv("VAZI_ODBC_PASSWORD");
    const char *database = getenv("VAZI_ODBC_DATABASE");
    char conn_str[1024];
    char out_conn[1024];
    SQLSMALLINT out_len = 0;
    SQLHENV env = NULL;
    SQLHDBC dbc = NULL;
    SQLHSTMT stmt = NULL;
    SQLRETURN rc;

    if (password == NULL) password = "";
    snprintf(conn_str, sizeof(conn_str),
             "SERVER=%s;PORT=%s;UID=%s;PWD=%s;%s%s%s",
             host, port, user, password,
             (database != NULL && database[0]) ? "DATABASE=" : "",
             (database != NULL && database[0]) ? database : "",
             (database != NULL && database[0]) ? ";" : "");

    rc = SQLAllocHandle(SQL_HANDLE_ENV, NULL, &env);
    check(rc == SQL_SUCCESS && env != NULL, "SQLAllocHandle(ENV)");
    rc = SQLSetEnvAttr(env, SQL_ATTR_ODBC_VERSION,
                       (SQLPOINTER)(long)SQL_OV_ODBC3, 0);
    check(rc == SQL_SUCCESS, "SQLSetEnvAttr(ODBC_VERSION=3)");
    rc = SQLAllocHandle(SQL_HANDLE_DBC, env, &dbc);
    check(rc == SQL_SUCCESS && dbc != NULL, "SQLAllocHandle(DBC)");

    rc = SQLDriverConnect(dbc, NULL, (SQLCHAR *)conn_str, SQL_NTS,
                          (SQLCHAR *)out_conn,
                          (SQLSMALLINT)sizeof(out_conn), &out_len,
                          SQL_DRIVER_NOPROMPT);
    if (rc != SQL_SUCCESS) print_diag(SQL_HANDLE_DBC, dbc, "DriverConnect");
    check(rc == SQL_SUCCESS, "SQLDriverConnect (HELLO+AUTH)");
    check(strstr(out_conn, "SERVER=") != NULL &&
              strstr(out_conn, "PWD=") == NULL,
          "completed connection string has SERVER and no password");
    if (rc != SQL_SUCCESS) {
        printf("\n%d passed, %d failed (cannot continue)\n", g_pass, g_fail);
        SQLFreeHandle(SQL_HANDLE_DBC, dbc);
        SQLFreeHandle(SQL_HANDLE_ENV, env);
        return 1;
    }

    /* SQLGetInfo */
    {
        char buf[128];
        SQLSMALLINT len = 0;
        SQLUSMALLINT txn_capable = 0;
        SQLUINTEGER isolation = 0;
        rc = SQLGetInfo(dbc, SQL_DBMS_NAME, buf, (SQLSMALLINT)sizeof(buf),
                        &len);
        check(rc == SQL_SUCCESS && buf[0] != '\0', "SQLGetInfo(DBMS_NAME)");
        printf("  DBMS_NAME=%s\n", buf);
        rc = SQLGetInfo(dbc, SQL_DRIVER_VER, buf,
                        (SQLSMALLINT)sizeof(buf), &len);
        check(rc == SQL_SUCCESS && strcmp(buf, "01.00.0000") == 0,
              "SQLGetInfo(DRIVER_VER)");
        rc = SQLGetInfo(dbc, SQL_TXN_CAPABLE, &txn_capable, 0, &len);
        check(rc == SQL_SUCCESS && txn_capable == SQL_TC_ALL,
              "SQLGetInfo(TXN_CAPABLE=SQL_TC_ALL)");
        rc = SQLGetInfo(dbc, SQL_TXN_ISOLATION_OPTION, &isolation, 0, &len);
        check(rc == SQL_SUCCESS &&
                  (isolation & SQL_TXN_SERIALIZABLE) != 0,
              "SQLGetInfo(TXN_ISOLATION_OPTION includes SERIALIZABLE)");
        rc = SQLGetInfo(dbc, 9999, buf, (SQLSMALLINT)sizeof(buf), &len);
        check(rc == SQL_ERROR &&
                  diag_state_is(SQL_HANDLE_DBC, dbc, "HY096", 0),
              "SQLGetInfo(unknown) -> HY096");
    }

    /* SQLGetFunctions */
    {
        SQLUSMALLINT supported = SQL_FALSE;
        SQLUSMALLINT bitmap[100];
        rc = SQLGetFunctions(dbc, SQL_API_SQLEXECDIRECT, &supported);
        check(rc == SQL_SUCCESS && supported == SQL_TRUE,
              "SQLGetFunctions(SQLExecDirect) = TRUE");
        rc = SQLGetFunctions(dbc, SQL_API_SQLBULKOPERATIONS, &supported);
        check(rc == SQL_SUCCESS && supported == SQL_FALSE,
              "SQLGetFunctions(SQLBulkOperations) = FALSE");
        rc = SQLGetFunctions(dbc, SQL_API_ALL_FUNCTIONS, bitmap);
        check(rc == SQL_SUCCESS &&
                  (bitmap[SQL_API_SQLTABLES >> 4] &
                   (1u << (SQL_API_SQLTABLES & 0xF))) != 0,
              "SQLGetFunctions(ALL) bitmap has SQLTables");
    }

    rc = SQLAllocHandle(SQL_HANDLE_STMT, dbc, &stmt);
    check(rc == SQL_SUCCESS && stmt != NULL, "SQLAllocHandle(STMT)");

    exec_sql(stmt, "DROP TABLE IF EXISTS odbc_test", "DROP TABLE IF EXISTS");
    exec_sql(stmt,
             "CREATE TABLE odbc_test ("
             "id BIGINT PRIMARY KEY, name TEXT, amount DECIMAL(12,2), "
             "price MONEY(USD), data BINARY, note TEXT, "
             "active BOOLEAN, created TIMESTAMP, ratio DOUBLE)",
             "CREATE TABLE odbc_test");

    /* Prepared insert with bound parameters, row 1. */
    rc = SQLPrepare(stmt,
                    (SQLCHAR *)"INSERT INTO odbc_test VALUES "
                               "(?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    SQL_NTS);
    if (rc != SQL_SUCCESS) print_diag(SQL_HANDLE_STMT, stmt, "Prepare");
    check(rc == SQL_SUCCESS, "SQLPrepare(INSERT ... ? x9)");
    {
        SQLSMALLINT nparams = 0;
        rc = SQLNumParams(stmt, &nparams);
        check(rc == SQL_SUCCESS && nparams == 9,
              "SQLNumParams = 9");
    }
    {
        SQLBIGINT id = 1;
        char name[] = "\xD8\xA5\xD8\xA8\xD8\xB1\xD8\xA7\xD9\x87\xD9\x8A"
                      "\xD9\x85"; /* Arabic name, UTF-8 */
        char amount[] = "1234.50";
        char price[] = "12.50 USD";
        unsigned char data[] = {0x00, 0x01, 0xFF, 0x41, 0x42};
        SQLLEN note_ind = SQL_NULL_DATA;
        unsigned char active = 1;
        TIMESTAMP_STRUCT created;
        double ratio = 2.5;
        SQLLEN row_count = 0;
        memset(&created, 0, sizeof(created));
        created.year = 2026;
        created.month = 12;
        created.day = 20;
        created.hour = 3;
        created.minute = 21;
        created.second = 20;
        created.fraction = 123456000;
        SQLBindParameter(stmt, 1, SQL_PARAM_INPUT, SQL_C_SBIGINT,
                         SQL_BIGINT, 0, 0, &id, 0, NULL);
        SQLBindParameter(stmt, 2, SQL_PARAM_INPUT, SQL_C_CHAR,
                         SQL_VARCHAR, 0, 0, name, 0, NULL);
        SQLBindParameter(stmt, 3, SQL_PARAM_INPUT, SQL_C_CHAR,
                         SQL_DECIMAL, 12, 2, amount, 0, NULL);
        SQLBindParameter(stmt, 4, SQL_PARAM_INPUT, SQL_C_CHAR,
                         SQL_VARCHAR, 0, 0, price, 0, NULL);
        SQLBindParameter(stmt, 5, SQL_PARAM_INPUT, SQL_C_BINARY,
                         SQL_VARBINARY, 0, 0, data, (SQLLEN)sizeof(data),
                         NULL);
        SQLBindParameter(stmt, 6, SQL_PARAM_INPUT, SQL_C_CHAR,
                         SQL_VARCHAR, 0, 0, NULL, 0, &note_ind);
        SQLBindParameter(stmt, 7, SQL_PARAM_INPUT, SQL_C_BIT, SQL_BIT,
                         0, 0, &active, 0, NULL);
        SQLBindParameter(stmt, 8, SQL_PARAM_INPUT, SQL_C_TYPE_TIMESTAMP,
                         SQL_TYPE_TIMESTAMP, 0, 0, &created, 0, NULL);
        SQLBindParameter(stmt, 9, SQL_PARAM_INPUT, SQL_C_DOUBLE,
                         SQL_DOUBLE, 0, 0, &ratio, 0, NULL);
        rc = SQLExecute(stmt);
        if (rc != SQL_SUCCESS) print_diag(SQL_HANDLE_STMT, stmt, "Execute#1");
        check(rc == SQL_SUCCESS, "SQLExecute row 1 (Arabic/decimal/money/"
                                 "binary/NULL/bit/timestamp/double)");
        rc = SQLRowCount(stmt, &row_count);
        check(rc == SQL_SUCCESS && row_count == 1,
              "SQLRowCount after INSERT = 1");
    }

    /* Row 2 through the same prepared statement, different C types. */
    {
        SQLBIGINT id = 2;
        char name[] = "second";
        SQL_NUMERIC_STRUCT amount;
        char price[] = "7.25";
        char note[] = "hello";
        SQLLEN note_ind = SQL_NTS;
        unsigned char active = 0;
        char created[] = "2026-01-02 03:04:05";
        float ratio = 0.5f;
        memset(&amount, 0, sizeof(amount));
        amount.precision = 4;
        amount.scale = 2;
        amount.sign = 1;
        amount.val[0] = (SQLCHAR)(9999 & 0xFF);        /* 99.99 */
        amount.val[1] = (SQLCHAR)((9999 >> 8) & 0xFF);
        SQLBindParameter(stmt, 1, SQL_PARAM_INPUT, SQL_C_SBIGINT,
                         SQL_BIGINT, 0, 0, &id, 0, NULL);
        SQLBindParameter(stmt, 2, SQL_PARAM_INPUT, SQL_C_CHAR,
                         SQL_VARCHAR, 0, 0, name, 0, NULL);
        SQLBindParameter(stmt, 3, SQL_PARAM_INPUT, SQL_C_NUMERIC,
                         SQL_DECIMAL, 12, 2, &amount, 0, NULL);
        SQLBindParameter(stmt, 4, SQL_PARAM_INPUT, SQL_C_CHAR,
                         SQL_DECIMAL, 12, 2, price, 0, NULL);
        SQLBindParameter(stmt, 5, SQL_PARAM_INPUT, SQL_C_BINARY,
                         SQL_VARBINARY, 0, 0, (SQLPOINTER) "", 0, NULL);
        SQLBindParameter(stmt, 6, SQL_PARAM_INPUT, SQL_C_CHAR,
                         SQL_VARCHAR, 0, 0, note, 0, &note_ind);
        SQLBindParameter(stmt, 7, SQL_PARAM_INPUT, SQL_C_BIT, SQL_BIT,
                         0, 0, &active, 0, NULL);
        SQLBindParameter(stmt, 8, SQL_PARAM_INPUT, SQL_C_CHAR,
                         SQL_TYPE_TIMESTAMP, 0, 0, created, 0, NULL);
        SQLBindParameter(stmt, 9, SQL_PARAM_INPUT, SQL_C_FLOAT,
                         SQL_DOUBLE, 0, 0, &ratio, 0, NULL);
        rc = SQLExecute(stmt);
        if (rc != SQL_SUCCESS) print_diag(SQL_HANDLE_STMT, stmt, "Execute#2");
        check(rc == SQL_SUCCESS,
              "SQLExecute row 2 (numeric struct/float/empty binary)");
    }

    /* Select back: metadata, BindCol, GetData. */
    exec_sql(stmt,
             "SELECT id, name, amount, price, data, note, active, "
             "created, ratio FROM odbc_test ORDER BY id",
             "SELECT ordered");
    {
        SQLSMALLINT ncols = 0;
        char col_name[64];
        SQLSMALLINT name_len = 0, data_type = 0, digits = 0, nullable = 0;
        SQLULEN col_size = 0;
        char type_name[64];
        SQLSMALLINT type_len = 0;
        SQLLEN numeric_attr = 0;
        rc = SQLNumResultCols(stmt, &ncols);
        check(rc == SQL_SUCCESS && ncols == 9, "SQLNumResultCols = 9");
        rc = SQLDescribeCol(stmt, 1, (SQLCHAR *)col_name,
                            (SQLSMALLINT)sizeof(col_name), &name_len,
                            &data_type, &col_size, &digits, &nullable);
        check(rc == SQL_SUCCESS && strcmp(col_name, "id") == 0 &&
                  data_type == SQL_BIGINT,
              "SQLDescribeCol(id) = BIGINT");
        rc = SQLDescribeCol(stmt, 3, (SQLCHAR *)col_name,
                            (SQLSMALLINT)sizeof(col_name), &name_len,
                            &data_type, &col_size, &digits, &nullable);
        check(rc == SQL_SUCCESS && data_type == SQL_DECIMAL &&
                  digits == 2,
              "SQLDescribeCol(amount) = DECIMAL scale 2");
        rc = SQLColAttribute(stmt, 4, SQL_DESC_TYPE_NAME, type_name,
                             (SQLSMALLINT)sizeof(type_name), &type_len,
                             &numeric_attr);
        check(rc == SQL_SUCCESS && strcmp(type_name, "MONEY(USD)") == 0,
              "SQLColAttribute(price, TYPE_NAME) = MONEY(USD)");
        rc = SQLDescribeCol(stmt, 8, (SQLCHAR *)col_name,
                            (SQLSMALLINT)sizeof(col_name), &name_len,
                            &data_type, &col_size, &digits, &nullable);
        check(rc == SQL_SUCCESS && data_type == SQL_TYPE_TIMESTAMP,
              "SQLDescribeCol(created) = TIMESTAMP");
    }
    {
        SQLBIGINT id = 0;
        char name[64];
        char amount[32];
        char price[32];
        SQLLEN id_ind = 0, name_ind = 0, amount_ind = 0, price_ind = 0;
        unsigned char data[16];
        SQLLEN data_ind = 0;
        char note[64];
        SQLLEN note_ind = 0;
        unsigned char active = 9;
        SQLLEN active_ind = 0;
        TIMESTAMP_STRUCT created;
        SQLLEN created_ind = 0;
        double ratio = 0;
        SQLLEN ratio_ind = 0;
        const char *arabic = "\xD8\xA5\xD8\xA8\xD8\xB1\xD8\xA7\xD9\x87"
                             "\xD9\x8A\xD9\x85";
        SQLBindCol(stmt, 1, SQL_C_SBIGINT, &id, 0, &id_ind);
        SQLBindCol(stmt, 2, SQL_C_CHAR, name, (SQLLEN)sizeof(name),
                   &name_ind);
        SQLBindCol(stmt, 3, SQL_C_CHAR, amount, (SQLLEN)sizeof(amount),
                   &amount_ind);
        SQLBindCol(stmt, 4, SQL_C_CHAR, price, (SQLLEN)sizeof(price),
                   &price_ind);

        rc = SQLFetch(stmt);
        check(rc == SQL_SUCCESS, "SQLFetch row 1");
        check(id == 1, "row1 id = 1 (BindCol SBIGINT)");
        check(strcmp(name, arabic) == 0 &&
                  name_ind == (SQLLEN)strlen(arabic),
              "row1 name = Arabic UTF-8 (BindCol CHAR)");
        check(strcmp(amount, "1234.50") == 0,
              "row1 amount text = 1234.50");
        check(strcmp(price, "12.50 USD") == 0,
              "row1 price text = 12.50 USD (money)");
        rc = SQLGetData(stmt, 5, SQL_C_BINARY, data, (SQLLEN)sizeof(data),
                        &data_ind);
        check(rc == SQL_SUCCESS && data_ind == 5 && data[0] == 0x00 &&
                  data[1] == 0x01 && data[2] == 0xFF && data[3] == 0x41 &&
                  data[4] == 0x42,
              "row1 data binary bytes (GetData)");
        rc = SQLGetData(stmt, 6, SQL_C_CHAR, note, (SQLLEN)sizeof(note),
                        &note_ind);
        check(rc == SQL_SUCCESS && note_ind == SQL_NULL_DATA,
              "row1 note is NULL (indicator)");
        rc = SQLGetData(stmt, 7, SQL_C_BIT, &active, 0, &active_ind);
        check(rc == SQL_SUCCESS && active == 1, "row1 active = 1 (BIT)");
        memset(&created, 0, sizeof(created));
        rc = SQLGetData(stmt, 8, SQL_C_TYPE_TIMESTAMP, &created, 0,
                        &created_ind);
        check(rc == SQL_SUCCESS && created.year == 2026 &&
                  created.month == 12 && created.day == 20 &&
                  created.hour == 3 && created.minute == 21 &&
                  created.second == 20 &&
                  created.fraction == 123456000,
              "row1 created TIMESTAMP_STRUCT exact");
        rc = SQLGetData(stmt, 9, SQL_C_DOUBLE, &ratio, 0, &ratio_ind);
        check(rc == SQL_SUCCESS && ratio == 2.5, "row1 ratio = 2.5");

        rc = SQLFetch(stmt);
        check(rc == SQL_SUCCESS && id == 2 &&
                  strcmp(name, "second") == 0 &&
                  strcmp(amount, "99.99") == 0 &&
                  strcmp(price, "7.25 USD") == 0,
              "row2 BindCol values (numeric struct round-trip)");
        {
            double amount_d = 0;
            SQLLEN ind = 0;
            rc = SQLGetData(stmt, 3, SQL_C_DOUBLE, &amount_d, 0, &ind);
            check(rc == SQL_SUCCESS && amount_d > 99.989 &&
                      amount_d < 99.991,
                  "row2 amount as DOUBLE = 99.99");
        }
        rc = SQLGetData(stmt, 6, SQL_C_CHAR, note, (SQLLEN)sizeof(note),
                        &note_ind);
        check(rc == SQL_SUCCESS && strcmp(note, "hello") == 0,
              "row2 note = hello");
        rc = SQLGetData(stmt, 7, SQL_C_BIT, &active, 0, &active_ind);
        check(rc == SQL_SUCCESS && active == 0, "row2 active = 0");

        rc = SQLFetch(stmt);
        check(rc == SQL_NO_DATA, "SQLFetch past end = SQL_NO_DATA");
        rc = SQLCloseCursor(stmt);
        check(rc == SQL_SUCCESS, "SQLCloseCursor");
        rc = SQLMoreResults(stmt);
        check(rc == SQL_NO_DATA, "SQLMoreResults = SQL_NO_DATA");
        SQLFreeStmt(stmt, SQL_UNBIND);
        SQLFreeStmt(stmt, SQL_RESET_PARAMS);
    }

    /* SQLGetData chunking / truncation. */
    exec_sql(stmt, "SELECT name FROM odbc_test WHERE id = 1",
             "SELECT name for truncation test");
    rc = SQLFetch(stmt);
    check(rc == SQL_SUCCESS, "fetch for GetData truncation");
    {
        char chunk[5];
        char assembled[64];
        SQLLEN ind = 0;
        size_t total = 0;
        int saw_info = 0;
        const char *arabic = "\xD8\xA5\xD8\xA8\xD8\xB1\xD8\xA7\xD9\x87"
                             "\xD9\x8A\xD9\x85";
        assembled[0] = '\0';
        for (int guard = 0; guard < 32; guard++) {
            rc = SQLGetData(stmt, 1, SQL_C_CHAR, chunk,
                            (SQLLEN)sizeof(chunk), &ind);
            if (rc == SQL_NO_DATA || rc == SQL_ERROR) break;
            if (rc == SQL_SUCCESS_WITH_INFO) {
                saw_info = 1;
                check(diag_state_is(SQL_HANDLE_STMT, stmt, "01004", 0),
                      "truncation diag SQLSTATE 01004");
                check(ind == (SQLLEN)(strlen(arabic) - total),
                      "truncation indicator = remaining length");
            }
            check(rc == SQL_SUCCESS || rc == SQL_SUCCESS_WITH_INFO,
                  "GetData chunk returns success/info");
            strcat(assembled, chunk);
            total = strlen(assembled);
            if (rc == SQL_SUCCESS) break;
        }
        check(saw_info, "GetData truncation reported SUCCESS_WITH_INFO");
        check(strcmp(assembled, arabic) == 0,
              "GetData chunks reassemble Arabic name");
        rc = SQLGetData(stmt, 1, SQL_C_CHAR, chunk,
                        (SQLLEN)sizeof(chunk), &ind);
        check(rc == SQL_NO_DATA,
              "GetData after full delivery = SQL_NO_DATA");
    }
    SQLFreeStmt(stmt, SQL_CLOSE);

    /* Wide-character parameter + fetch. */
    {
        SQLBIGINT id = 3;
        /* Arabic greeting in UTF-16 units. */
        SQLWCHAR wide_name[] = {0x0645, 0x0631, 0x062D, 0x0628, 0x0627,
                                0x0000};
        const char *utf8_name = "\xD9\x85\xD8\xB1\xD8\xAD\xD8\xA8\xD8\xA7";
        char back[64];
        SQLLEN ind = 0;
        SQLWCHAR wide_back[32];
        rc = SQLPrepare(stmt,
                        (SQLCHAR *)"INSERT INTO odbc_test (id, name) "
                                   "VALUES (?, ?)",
                        SQL_NTS);
        check(rc == SQL_SUCCESS, "SQLPrepare wide-param insert");
        SQLBindParameter(stmt, 1, SQL_PARAM_INPUT, SQL_C_SBIGINT,
                         SQL_BIGINT, 0, 0, &id, 0, NULL);
        SQLBindParameter(stmt, 2, SQL_PARAM_INPUT, SQL_C_WCHAR,
                         SQL_WVARCHAR, 0, 0, wide_name, 0, NULL);
        rc = SQLExecute(stmt);
        if (rc != SQL_SUCCESS) print_diag(SQL_HANDLE_STMT, stmt, "wide exec");
        check(rc == SQL_SUCCESS, "SQLExecute with SQL_C_WCHAR parameter");
        exec_sql(stmt, "SELECT name FROM odbc_test WHERE id = 3",
                 "SELECT wide-inserted row");
        rc = SQLFetch(stmt);
        check(rc == SQL_SUCCESS, "fetch wide row");
        rc = SQLGetData(stmt, 1, SQL_C_CHAR, back, (SQLLEN)sizeof(back),
                        &ind);
        check(rc == SQL_SUCCESS && strcmp(back, utf8_name) == 0,
              "wide parameter stored as UTF-8 Arabic");
        SQLFreeStmt(stmt, SQL_CLOSE);
        exec_sql(stmt, "SELECT name FROM odbc_test WHERE id = 3",
                 "SELECT for wide fetch");
        rc = SQLFetch(stmt);
        memset(wide_back, 0, sizeof(wide_back));
        rc = SQLGetData(stmt, 1, SQL_C_WCHAR, wide_back,
                        (SQLLEN)sizeof(wide_back), &ind);
        check(rc == SQL_SUCCESS && wide_back[0] == 0x0645 &&
                  wide_back[4] == 0x0627 && wide_back[5] == 0 &&
                  ind == 10,
              "SQL_C_WCHAR fetch returns UTF-16 units, byte indicator");
        SQLFreeStmt(stmt, SQL_CLOSE);
    }

    /* Catalog functions. */
    {
        char table_name[128];
        char table_type[32];
        SQLLEN name_ind = 0, type_ind = 0;
        int found = 0;
        rc = SQLTables(stmt, NULL, 0, NULL, 0, (SQLCHAR *)"odbc_%",
                       SQL_NTS, (SQLCHAR *)"'TABLE'", SQL_NTS);
        if (rc != SQL_SUCCESS) print_diag(SQL_HANDLE_STMT, stmt, "SQLTables");
        check(rc == SQL_SUCCESS, "SQLTables(pattern odbc_%)");
        SQLBindCol(stmt, 3, SQL_C_CHAR, table_name,
                   (SQLLEN)sizeof(table_name), &name_ind);
        SQLBindCol(stmt, 4, SQL_C_CHAR, table_type,
                   (SQLLEN)sizeof(table_type), &type_ind);
        while (SQLFetch(stmt) == SQL_SUCCESS) {
            if (strcmp(table_name, "odbc_test") == 0 &&
                strcmp(table_type, "TABLE") == 0)
                found = 1;
        }
        check(found, "SQLTables lists odbc_test as TABLE");
        SQLFreeStmt(stmt, SQL_CLOSE);
        SQLFreeStmt(stmt, SQL_UNBIND);
    }
    {
        char column_name[128];
        char type_name[128];
        char is_nullable[8];
        SQLSMALLINT data_type = 0;
        SQLLEN name_ind = 0, type_ind = 0, null_ind = 0, dt_ind = 0;
        int rows = 0, amount_ok = 0, id_not_null = 0;
        rc = SQLColumns(stmt, NULL, 0, NULL, 0,
                        (SQLCHAR *)"odbc_test", SQL_NTS, NULL, 0);
        if (rc != SQL_SUCCESS) print_diag(SQL_HANDLE_STMT, stmt, "SQLColumns");
        check(rc == SQL_SUCCESS, "SQLColumns(odbc_test)");
        SQLBindCol(stmt, 4, SQL_C_CHAR, column_name,
                   (SQLLEN)sizeof(column_name), &name_ind);
        SQLBindCol(stmt, 5, SQL_C_SSHORT, &data_type, 0, &dt_ind);
        SQLBindCol(stmt, 6, SQL_C_CHAR, type_name,
                   (SQLLEN)sizeof(type_name), &type_ind);
        SQLBindCol(stmt, 18, SQL_C_CHAR, is_nullable,
                   (SQLLEN)sizeof(is_nullable), &null_ind);
        while (SQLFetch(stmt) == SQL_SUCCESS) {
            rows++;
            if (strcmp(column_name, "amount") == 0 &&
                data_type == SQL_DECIMAL &&
                strcmp(type_name, "DECIMAL(12,2)") == 0)
                amount_ok = 1;
            if (strcmp(column_name, "id") == 0 &&
                strcmp(is_nullable, "NO") == 0)
                id_not_null = 1;
        }
        check(rows == 9, "SQLColumns returns 9 columns");
        check(amount_ok, "SQLColumns amount = DECIMAL(12,2)");
        check(id_not_null, "SQLColumns id IS_NULLABLE = NO");
        SQLFreeStmt(stmt, SQL_CLOSE);
        SQLFreeStmt(stmt, SQL_UNBIND);
    }
    {
        char column_name[128];
        SQLSMALLINT key_seq = 0;
        SQLLEN name_ind = 0, seq_ind = 0;
        int rows = 0, ok = 0;
        rc = SQLPrimaryKeys(stmt, NULL, 0, NULL, 0,
                            (SQLCHAR *)"odbc_test", SQL_NTS);
        check(rc == SQL_SUCCESS, "SQLPrimaryKeys(odbc_test)");
        SQLBindCol(stmt, 4, SQL_C_CHAR, column_name,
                   (SQLLEN)sizeof(column_name), &name_ind);
        SQLBindCol(stmt, 5, SQL_C_SSHORT, &key_seq, 0, &seq_ind);
        while (SQLFetch(stmt) == SQL_SUCCESS) {
            rows++;
            if (strcmp(column_name, "id") == 0 && key_seq == 1) ok = 1;
        }
        check(rows == 1 && ok, "SQLPrimaryKeys = id KEY_SEQ 1");
        SQLFreeStmt(stmt, SQL_CLOSE);
        SQLFreeStmt(stmt, SQL_UNBIND);
    }
    {
        char type_name[64];
        SQLLEN ind = 0;
        int rows = 0;
        rc = SQLGetTypeInfo(stmt, SQL_DECIMAL);
        check(rc == SQL_SUCCESS, "SQLGetTypeInfo(SQL_DECIMAL)");
        SQLBindCol(stmt, 1, SQL_C_CHAR, type_name,
                   (SQLLEN)sizeof(type_name), &ind);
        while (SQLFetch(stmt) == SQL_SUCCESS) rows++;
        check(rows >= 3, "SQLGetTypeInfo DECIMAL rows (DECIMAL/MONEY/"
                         "PERCENTAGE)");
        SQLFreeStmt(stmt, SQL_CLOSE);
        SQLFreeStmt(stmt, SQL_UNBIND);
    }
    rc = SQLStatistics(stmt, NULL, 0, NULL, 0, (SQLCHAR *)"odbc_test",
                       SQL_NTS, 0, 0);
    check(rc == SQL_ERROR &&
              diag_state_is(SQL_HANDLE_STMT, stmt, "0A000", 0),
          "SQLStatistics honestly unsupported (0A000)");

    /* Transactions via autocommit + SQLEndTran. */
    rc = SQLSetConnectAttr(dbc, SQL_ATTR_AUTOCOMMIT,
                           (SQLPOINTER)(long)SQL_AUTOCOMMIT_OFF, 0);
    check(rc == SQL_SUCCESS, "autocommit OFF");
    exec_sql(stmt, "INSERT INTO odbc_test (id, name) VALUES (100, 'txn')",
             "insert inside transaction");
    rc = SQLEndTran(SQL_HANDLE_DBC, dbc, SQL_ROLLBACK);
    check(rc == SQL_SUCCESS, "SQLEndTran(ROLLBACK)");
    rc = SQLSetConnectAttr(dbc, SQL_ATTR_AUTOCOMMIT,
                           (SQLPOINTER)(long)SQL_AUTOCOMMIT_ON, 0);
    check(rc == SQL_SUCCESS, "autocommit ON");
    exec_sql(stmt, "SELECT id FROM odbc_test WHERE id = 100",
             "select rolled-back row");
    rc = SQLFetch(stmt);
    check(rc == SQL_NO_DATA, "rolled-back row is invisible");
    SQLFreeStmt(stmt, SQL_CLOSE);

    rc = SQLSetConnectAttr(dbc, SQL_ATTR_AUTOCOMMIT,
                           (SQLPOINTER)(long)SQL_AUTOCOMMIT_OFF, 0);
    exec_sql(stmt, "INSERT INTO odbc_test (id, name) VALUES (101, 'txn')",
             "insert inside transaction 2");
    rc = SQLEndTran(SQL_HANDLE_DBC, dbc, SQL_COMMIT);
    check(rc == SQL_SUCCESS, "SQLEndTran(COMMIT)");
    rc = SQLSetConnectAttr(dbc, SQL_ATTR_AUTOCOMMIT,
                           (SQLPOINTER)(long)SQL_AUTOCOMMIT_ON, 0);
    check(rc == SQL_SUCCESS, "autocommit ON after commit");
    exec_sql(stmt, "SELECT id FROM odbc_test WHERE id = 101",
             "select committed row");
    rc = SQLFetch(stmt);
    check(rc == SQL_SUCCESS, "committed row is visible");
    SQLFreeStmt(stmt, SQL_CLOSE);
    exec_sql(stmt, "DELETE FROM odbc_test WHERE id = 101",
             "delete committed row");

    /* UPDATE row count. */
    exec_sql(stmt, "UPDATE odbc_test SET note = 'x' WHERE id = 2",
             "UPDATE one row");
    {
        SQLLEN row_count = -1;
        SQLSMALLINT ncols = -1;
        rc = SQLRowCount(stmt, &row_count);
        check(rc == SQL_SUCCESS && row_count == 1,
              "SQLRowCount after UPDATE = 1");
        rc = SQLNumResultCols(stmt, &ncols);
        check(rc == SQL_SUCCESS && ncols == 0,
              "SQLNumResultCols after UPDATE = 0");
    }

    /* Error diagnostics. */
    rc = SQLExecDirect(stmt,
                       (SQLCHAR *)"SELECT id FROM no_such_table_xyz",
                       SQL_NTS);
    check(rc == SQL_ERROR, "SELECT from missing table errors");
    check(diag_state_is(SQL_HANDLE_STMT, stmt, "42S02", 6002),
          "missing table diag 42S02 native 6002");
    {
        SQLLEN number = 0;
        SQLCHAR state[6];
        SQLSMALLINT len = 0;
        rc = SQLGetDiagField(SQL_HANDLE_STMT, stmt, 0, SQL_DIAG_NUMBER,
                             &number, 0, NULL);
        check(rc == SQL_SUCCESS && number == 1,
              "SQLGetDiagField(NUMBER) = 1");
        rc = SQLGetDiagField(SQL_HANDLE_STMT, stmt, 1, SQL_DIAG_SQLSTATE,
                             state, (SQLSMALLINT)sizeof(state), &len);
        check(rc == SQL_SUCCESS && strcmp((const char *)state, "42S02") == 0,
              "SQLGetDiagField(SQLSTATE) = 42S02");
        rc = SQLGetDiagRec(SQL_HANDLE_STMT, stmt, 2, state, NULL, NULL, 0,
                           NULL);
        check(rc == SQL_NO_DATA, "SQLGetDiagRec(2) = SQL_NO_DATA");
    }
    rc = SQLExecDirect(stmt, (SQLCHAR *)"SELEC oops", SQL_NTS);
    check(rc == SQL_ERROR &&
              diag_state_is(SQL_HANDLE_STMT, stmt, "42601", 6001),
          "syntax error diag 42601 native 6001");
    /* Connection still usable after errors. */
    exec_sql(stmt, "SELECT id FROM odbc_test WHERE id = 1",
             "connection usable after SQL errors");
    SQLFreeStmt(stmt, SQL_CLOSE);

    /* SQLConnect with host:port as the DSN argument. */
    {
        SQLHDBC dbc2 = NULL;
        SQLHSTMT stmt2 = NULL;
        char server_arg[256];
        SQLBIGINT id = 0;
        SQLLEN ind = 0;
        snprintf(server_arg, sizeof(server_arg), "%s:%s", host, port);
        SQLAllocHandle(SQL_HANDLE_DBC, env, &dbc2);
        rc = SQLConnect(dbc2, (SQLCHAR *)server_arg, SQL_NTS,
                        (SQLCHAR *)user, SQL_NTS, (SQLCHAR *)password,
                        SQL_NTS);
        if (rc != SQL_SUCCESS) print_diag(SQL_HANDLE_DBC, dbc2, "SQLConnect");
        check(rc == SQL_SUCCESS, "SQLConnect(host:port, user, password)");
        SQLAllocHandle(SQL_HANDLE_STMT, dbc2, &stmt2);
        rc = SQLExecDirect(stmt2,
                           (SQLCHAR *)"SELECT id FROM odbc_test "
                                      "WHERE id = 2",
                           SQL_NTS);
        check(rc == SQL_SUCCESS, "second connection SELECT");
        SQLBindCol(stmt2, 1, SQL_C_SBIGINT, &id, 0, &ind);
        rc = SQLFetch(stmt2);
        check(rc == SQL_SUCCESS && id == 2, "second connection fetch");
        SQLFreeHandle(SQL_HANDLE_STMT, stmt2);
        rc = SQLDisconnect(dbc2);
        check(rc == SQL_SUCCESS, "SQLDisconnect");
        rc = SQLDisconnect(dbc2);
        check(rc == SQL_ERROR &&
                  diag_state_is(SQL_HANDLE_DBC, dbc2, "08003", 0),
              "double SQLDisconnect -> 08003");
        SQLFreeHandle(SQL_HANDLE_DBC, dbc2);
    }

    /* Wrong password and unreachable server diagnostics. */
    if (password[0] != '\0') {
        SQLHDBC dbc3 = NULL;
        char bad[1024];
        snprintf(bad, sizeof(bad), "SERVER=%s;PORT=%s;UID=%s;PWD=wrong-%s",
                 host, port, user, password);
        SQLAllocHandle(SQL_HANDLE_DBC, env, &dbc3);
        rc = SQLDriverConnect(dbc3, NULL, (SQLCHAR *)bad, SQL_NTS, NULL, 0,
                              NULL, SQL_DRIVER_NOPROMPT);
        check(rc == SQL_ERROR &&
                  diag_state_is(SQL_HANDLE_DBC, dbc3, "28000", 1010),
              "wrong password -> 28000 native 1010");
        SQLFreeHandle(SQL_HANDLE_DBC, dbc3);
    }
    {
        SQLHDBC dbc4 = NULL;
        char bad[256];
        snprintf(bad, sizeof(bad),
                 "SERVER=127.0.0.1;PORT=59998;UID=%s;PWD=%s", user,
                 password);
        SQLAllocHandle(SQL_HANDLE_DBC, env, &dbc4);
        SQLSetConnectAttr(dbc4, SQL_ATTR_LOGIN_TIMEOUT,
                          (SQLPOINTER)(long)3, 0);
        rc = SQLDriverConnect(dbc4, NULL, (SQLCHAR *)bad, SQL_NTS, NULL, 0,
                              NULL, SQL_DRIVER_NOPROMPT);
        check(rc == SQL_ERROR &&
                  diag_state_is(SQL_HANDLE_DBC, dbc4, "08001", 0),
              "unreachable server -> 08001");
        SQLFreeHandle(SQL_HANDLE_DBC, dbc4);
    }


    /* Extended VAZI types round-trip as text (+ struct fetches). */
    exec_sql(stmt, "DROP TABLE IF EXISTS odbc_types", "DROP odbc_types");
    exec_sql(stmt,
             "CREATE TABLE odbc_types ("
             "d DATE, t TIME, u UUID, j JSON, pct PERCENTAGE, g GEO, "
             "e EMAIL, en ENUM('a','b'), arr BIGINT[], iv INTERVAL, "
             "tz TIMESTAMPTZ, len LENGTH(m))",
             "CREATE TABLE odbc_types (extended types)");
    {
        static const char *values[12] = {
            "2026-12-20", "12:34:56",
            "11111111-2222-3333-4444-555555555555", "{\"a\":1}",
            "12.5%", "(30.0444,31.2357)", "user@example.com", "b",
            "{1,2,3}", "1 day", "2026-12-20 12:00:00+02", "2.5 m"
        };
        static const char *expected[12] = {
            "2026-12-20", "12:34:56",
            "11111111-2222-3333-4444-555555555555", "{\"a\":1}",
            "12.5%", "(30.0444,31.2357)", "user@example.com", "b",
            "{1,2,3}", "1 day", "2026-12-20 12:00:00 +02:00", "2.5 m"
        };
        int i;
        rc = SQLPrepare(stmt,
                        (SQLCHAR *)"INSERT INTO odbc_types VALUES "
                                   "(?,?,?,?,?,?,?,?,?,?,?,?)",
                        SQL_NTS);
        check(rc == SQL_SUCCESS, "prepare extended-types insert");
        for (i = 0; i < 12; i++) {
            SQLBindParameter(stmt, (SQLUSMALLINT)(i + 1), SQL_PARAM_INPUT,
                             SQL_C_CHAR, SQL_VARCHAR, 0, 0,
                             (SQLPOINTER)values[i], SQL_NTS, NULL);
        }
        rc = SQLExecute(stmt);
        if (rc != SQL_SUCCESS)
            print_diag(SQL_HANDLE_STMT, stmt, "extended insert");
        check(rc == SQL_SUCCESS,
              "insert extended types via text coercion");
        exec_sql(stmt, "SELECT * FROM odbc_types",
                 "SELECT extended types");
        rc = SQLFetch(stmt);
        check(rc == SQL_SUCCESS, "fetch extended types row");
        for (i = 0; i < 12; i++) {
            char buf[128];
            SQLLEN ind = 0;
            char what[96];
            rc = SQLGetData(stmt, (SQLUSMALLINT)(i + 1), SQL_C_CHAR, buf,
                            (SQLLEN)sizeof(buf), &ind);
            snprintf(what, sizeof(what),
                     "extended type col %d text = %s", i + 1,
                     expected[i]);
            if (!(rc == SQL_SUCCESS && strcmp(buf, expected[i]) == 0))
                printf("  got '%s' (rc=%d)\n", buf, (int)rc);
            check(rc == SQL_SUCCESS && strcmp(buf, expected[i]) == 0,
                  what);
        }
        SQLFreeStmt(stmt, SQL_CLOSE);
        /* Fresh cursor: GetData chunk offsets are per column, so
         * struct-typed reads need a new fetch. */
        exec_sql(stmt, "SELECT d, t, u FROM odbc_types",
                 "SELECT for struct fetches");
        rc = SQLFetch(stmt);
        check(rc == SQL_SUCCESS, "fetch for struct types");
        {
            DATE_STRUCT ds;
            TIME_STRUCT ts;
            SQLGUID guid;
            SQLLEN ind = 0;
            memset(&ds, 0, sizeof(ds));
            rc = SQLGetData(stmt, 1, SQL_C_TYPE_DATE, &ds, 0, &ind);
            check(rc == SQL_SUCCESS && ds.year == 2026 && ds.month == 12 &&
                      ds.day == 20,
                  "DATE_STRUCT fetch");
            memset(&ts, 0, sizeof(ts));
            rc = SQLGetData(stmt, 2, SQL_C_TYPE_TIME, &ts, 0, &ind);
            check(rc == SQL_SUCCESS && ts.hour == 12 && ts.minute == 34 &&
                      ts.second == 56,
                  "TIME_STRUCT fetch");
            memset(&guid, 0, sizeof(guid));
            rc = SQLGetData(stmt, 3, SQL_C_GUID, &guid, 0, &ind);
            check(rc == SQL_SUCCESS && guid.Data1 == 0x11111111u &&
                      guid.Data2 == 0x2222 && guid.Data3 == 0x3333 &&
                      guid.Data4[0] == 0x44 && guid.Data4[7] == 0x55,
                  "SQL_C_GUID fetch");
        }
        SQLFreeStmt(stmt, SQL_CLOSE);
    }
    exec_sql(stmt, "DROP TABLE IF EXISTS odbc_types",
             "DROP odbc_types cleanup");

    /* Streaming: 300 rows cross several ROW_BATCH frames. */
    exec_sql(stmt, "DROP TABLE IF EXISTS odbc_bulk", "DROP odbc_bulk");
    exec_sql(stmt, "CREATE TABLE odbc_bulk (id BIGINT PRIMARY KEY)",
             "CREATE odbc_bulk");
    {
        SQLBIGINT id = 0;
        long fetched = 0;
        SQLBIGINT sum = 0;
        int i, ok = 1;
        rc = SQLPrepare(stmt,
                        (SQLCHAR *)"INSERT INTO odbc_bulk VALUES (?)",
                        SQL_NTS);
        check(rc == SQL_SUCCESS, "prepare bulk insert");
        SQLBindParameter(stmt, 1, SQL_PARAM_INPUT, SQL_C_SBIGINT,
                         SQL_BIGINT, 0, 0, &id, 0, NULL);
        for (i = 1; i <= 300; i++) {
            id = i;
            if (SQLExecute(stmt) != SQL_SUCCESS) {
                ok = 0;
                print_diag(SQL_HANDLE_STMT, stmt, "bulk insert");
                break;
            }
        }
        check(ok, "300 prepared inserts");
        exec_sql(stmt, "SELECT id FROM odbc_bulk ORDER BY id",
                 "SELECT 300 rows");
        {
            SQLLEN row_count = 0;
            SQLRowCount(stmt, &row_count);
            check(row_count == 300, "SQLRowCount SELECT = 300");
        }
        SQLBindCol(stmt, 1, SQL_C_SBIGINT, &id, 0, NULL);
        while (SQLFetch(stmt) == SQL_SUCCESS) {
            fetched++;
            sum += id;
        }
        check(fetched == 300 && sum == 300 * 301 / 2,
              "fetched all 300 streamed rows, checksum ok");
        SQLFreeStmt(stmt, SQL_CLOSE);
        SQLFreeStmt(stmt, SQL_UNBIND);
        SQLFreeStmt(stmt, SQL_RESET_PARAMS);
    }
    exec_sql(stmt, "DROP TABLE IF EXISTS odbc_bulk",
             "DROP odbc_bulk cleanup");

    /* Cleanup. */
    exec_sql(stmt, "DROP TABLE IF EXISTS odbc_test", "DROP TABLE cleanup");
    rc = SQLFreeHandle(SQL_HANDLE_STMT, stmt);
    check(rc == SQL_SUCCESS, "SQLFreeHandle(STMT)");
    rc = SQLDisconnect(dbc);
    check(rc == SQL_SUCCESS, "SQLDisconnect main");
    rc = SQLFreeHandle(SQL_HANDLE_DBC, dbc);
    check(rc == SQL_SUCCESS, "SQLFreeHandle(DBC)");
    rc = SQLFreeHandle(SQL_HANDLE_ENV, env);
    check(rc == SQL_SUCCESS, "SQLFreeHandle(ENV)");

    printf("\n%d passed, %d failed\n", g_pass, g_fail);
    return g_fail == 0 ? 0 : 1;
}
