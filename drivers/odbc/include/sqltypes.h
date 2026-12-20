/* Minimal ODBC type definitions (ABI-compatible subset).
 *
 * This header exists ONLY so the driver and its direct-API test harness
 * can be compiled on a machine without the unixODBC development package
 * (no /usr/include/sql.h). The Makefile prefers the system headers
 * whenever they are present; production builds should use the real
 * unixODBC / Windows SDK headers. Type sizes and constant values here
 * follow the ODBC 3.x specification (and match unixODBC on Linux:
 * SQLINTEGER is int, SQLLEN/SQLULEN are pointer-sized long, SQLWCHAR
 * is a 16-bit UTF-16 code unit).
 */
#ifndef VAZI_ODBC_FALLBACK_SQLTYPES_H
#define VAZI_ODBC_FALLBACK_SQLTYPES_H

#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

typedef unsigned char SQLCHAR;
typedef signed char SQLSCHAR;
typedef short SQLSMALLINT;
typedef unsigned short SQLUSMALLINT;
typedef int SQLINTEGER;
typedef unsigned int SQLUINTEGER;
typedef long SQLLEN;
typedef unsigned long SQLULEN;
typedef void *SQLPOINTER;
typedef void *SQLHANDLE;
typedef SQLHANDLE SQLHENV;
typedef SQLHANDLE SQLHDBC;
typedef SQLHANDLE SQLHSTMT;
typedef SQLHANDLE SQLHDESC;
typedef SQLHANDLE SQLHWND;
typedef short SQLRETURN;
typedef float SQLREAL;
typedef double SQLDOUBLE;
typedef double SQLFLOAT;
typedef long long SQLBIGINT;
typedef unsigned long long SQLUBIGINT;
typedef uint16_t SQLWCHAR;
typedef SQLULEN SQLSETPOSIROW;
typedef SQLLEN SQLROWOFFSET;
typedef SQLULEN SQLROWSETSIZE;

typedef struct tagDATE_STRUCT {
    SQLSMALLINT year;
    SQLUSMALLINT month;
    SQLUSMALLINT day;
} DATE_STRUCT;

typedef struct tagTIME_STRUCT {
    SQLUSMALLINT hour;
    SQLUSMALLINT minute;
    SQLUSMALLINT second;
} TIME_STRUCT;

typedef struct tagTIMESTAMP_STRUCT {
    SQLSMALLINT year;
    SQLUSMALLINT month;
    SQLUSMALLINT day;
    SQLUSMALLINT hour;
    SQLUSMALLINT minute;
    SQLUSMALLINT second;
    SQLUINTEGER fraction; /* nanoseconds */
} TIMESTAMP_STRUCT;

#define SQL_MAX_NUMERIC_LEN 16
typedef struct tagSQL_NUMERIC_STRUCT {
    SQLCHAR precision;
    SQLCHAR scale;
    SQLCHAR sign; /* 1 = positive, 0 = negative */
    SQLCHAR val[SQL_MAX_NUMERIC_LEN]; /* little-endian magnitude */
} SQL_NUMERIC_STRUCT;

typedef struct tagSQLGUID {
    SQLUINTEGER Data1;
    SQLUSMALLINT Data2;
    SQLUSMALLINT Data3;
    SQLCHAR Data4[8];
} SQLGUID;

#ifdef __cplusplus
}
#endif

#endif /* VAZI_ODBC_FALLBACK_SQLTYPES_H */
