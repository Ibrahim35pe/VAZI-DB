/* VAZI ODBC driver — ODBC 3.x C API over the VZP/1 wire protocol.
 *
 * Implementation notes (see README.md for the support matrix):
 * - TCP (POSIX sockets; Winsock guards for Windows builds), with
 *   optional TLS via OpenSSL when built with VAZI_ODBC_HAVE_OPENSSL
 *   (the Makefile enables it when the OpenSSL headers are present).
 *   TLS is implicit (handshake right after TCP connect, like the
 *   other VZP/1 SDKs), always verifies the certificate chain and —
 *   except in explicit SSLMODE=verify-ca — the host name, and has
 *   no skip-verify mode. Requesting TLS in a build without OpenSSL
 *   fails the connect; it never falls back to plaintext. Without
 *   TLS, run on loopback or a trusted network only.
 * - One connection handle = one VZP/1 session. Statements on the same
 *   connection share the socket; a per-connection mutex serialises
 *   wire access so different statement handles may be used from
 *   different threads (a single handle is not thread-safe, as usual).
 * - Results are materialised in memory at execute time (the server
 *   streams ROW_BATCH frames; the driver assembles them). Column
 *   types for SQLDescribeCol/SQLColAttribute are inferred from the
 *   first non-NULL value of each column because RESULT_BEGIN carries
 *   column names only; catalog functions (SQLTables/SQLColumns/
 *   SQLPrimaryKeys) use SHOW TABLES / DESCRIBE and therefore report
 *   declared types.
 * - SQLPrepare uses the server-side VZP PREPARE/EXECUTE messages.
 * - No globals except immutable tables; all state is per-handle.
 */

#if !defined(_WIN32)
#define _POSIX_C_SOURCE 200809L
#define _DEFAULT_SOURCE 1
#endif

#include "vazi_odbc.h"

#include <ctype.h>
#include <errno.h>
#include <limits.h>
#include <math.h>
#include <stdarg.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

#if defined(_WIN32)
#define WIN32_LEAN_AND_MEAN
#include <winsock2.h>
#include <ws2tcpip.h>
typedef SOCKET vz_socket;
#define VZ_INVALID_SOCKET INVALID_SOCKET
#define vz_close_socket closesocket
#else
#include <arpa/inet.h>
#include <netdb.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <pthread.h>
#include <sys/socket.h>
#include <sys/types.h>
#include <unistd.h>
typedef int vz_socket;
#define VZ_INVALID_SOCKET (-1)
#define vz_close_socket close
#endif

#if defined(VAZI_ODBC_HAVE_OPENSSL) && !defined(_WIN32)
#include <openssl/err.h>
#include <openssl/ssl.h>
#define VZ_HAVE_TLS 1
#else
#define VZ_HAVE_TLS 0
#endif

/* ------------------------------------------------------------------ */
/* Diagnostics                                                         */
/* ------------------------------------------------------------------ */

typedef struct VzDiag {
    char state[6];
    char message[512];
    SQLINTEGER native; /* VAZI error code when the server sent one */
    /* ODBC 2.x SQLError cursor: SQLError returns successive
     * records and must end with SQL_NO_DATA, or a driver manager
     * in ODBC 2 mode (unixODBC/isql) loops on it forever. Reset
     * whenever a new diagnostic is set or cleared. */
    int sqleerror_returned;
} VzDiag;

static void diag_clear(VzDiag *d) {
    memcpy(d->state, "00000", 6);
    d->message[0] = '\0';
    d->native = 0;
    d->sqleerror_returned = 0;
}

static void diag_set(VzDiag *d, const char *state, SQLINTEGER native,
                     const char *fmt, ...) {
    va_list ap;
    memcpy(d->state, state, 6);
    d->native = native;
    d->sqleerror_returned = 0;
    va_start(ap, fmt);
    vsnprintf(d->message, sizeof(d->message), fmt, ap);
    va_end(ap);
}

/* Map a VAZI server error code (crates/vazi-core ErrorCode) to an
 * SQLSTATE. The native code is preserved in the diagnostic record. */
static const char *sqlstate_for_vazi_code(uint32_t code) {
    switch (code) {
        case 1010: return "28000"; /* authentication failed */
        case 1011: return "42501"; /* permission denied */
        case 1004: return "08004"; /* unsupported version */
        case 1012: return "08S01"; /* protocol error */
        case 6001: return "42601"; /* syntax error */
        case 6002: return "42S02"; /* undefined table */
        case 6003: return "42S22"; /* undefined column */
        case 4001: return "23505"; /* duplicate key */
        case 6004: return "23000"; /* constraint violation */
        case 1001: return "22000"; /* invalid value */
        case 1002: return "42804"; /* type mismatch */
        case 5003: return "40001"; /* serialization failure */
        case 5004: return "40001"; /* lock conflict */
        case 7005: return "08003"; /* session lease expired */
        case 1014: return "54000"; /* payload too large */
        case 9003: return "0A000"; /* not implemented */
        default:   return "HY000";
    }
}

/* ------------------------------------------------------------------ */
/* Small utilities                                                     */
/* ------------------------------------------------------------------ */

static char *vz_strdup(const char *s) {
    size_t n = strlen(s) + 1;
    char *p = (char *)malloc(n);
    if (p != NULL) memcpy(p, s, n);
    return p;
}

static char *vz_strndup(const char *s, size_t n) {
    char *p = (char *)malloc(n + 1);
    if (p != NULL) {
        memcpy(p, s, n);
        p[n] = '\0';
    }
    return p;
}

static int vz_strcasecmp(const char *a, const char *b) {
    for (;;) {
        int ca = tolower((unsigned char)*a);
        int cb = tolower((unsigned char)*b);
        if (ca != cb) return ca - cb;
        if (ca == 0) return 0;
        a++;
        b++;
    }
}

static int vz_strncasecmp(const char *a, const char *b, size_t n) {
    size_t i;
    for (i = 0; i < n; i++) {
        int ca = tolower((unsigned char)a[i]);
        int cb = tolower((unsigned char)b[i]);
        if (ca != cb) return ca - cb;
        if (ca == 0) return 0;
    }
    return 0;
}

/* Growable byte buffer. */
typedef struct VzBuf {
    unsigned char *data;
    size_t len;
    size_t cap;
    int oom;
} VzBuf;

static void buf_init(VzBuf *b) {
    b->data = NULL;
    b->len = 0;
    b->cap = 0;
    b->oom = 0;
}

static void buf_free(VzBuf *b) {
    free(b->data);
    buf_init(b);
}

static void buf_reserve(VzBuf *b, size_t extra) {
    size_t need, cap;
    unsigned char *p;
    if (b->oom) return;
    need = b->len + extra;
    if (need <= b->cap) return;
    cap = b->cap ? b->cap : 256;
    while (cap < need) {
        if (cap > (size_t)-1 / 2) { b->oom = 1; return; }
        cap *= 2;
    }
    p = (unsigned char *)realloc(b->data, cap);
    if (p == NULL) { b->oom = 1; return; }
    b->data = p;
    b->cap = cap;
}

static void buf_put(VzBuf *b, const void *src, size_t n) {
    if (n == 0) return;
    buf_reserve(b, n);
    if (b->oom) return;
    memcpy(b->data + b->len, src, n);
    b->len += n;
}

static void buf_u8(VzBuf *b, unsigned v) {
    unsigned char c = (unsigned char)v;
    buf_put(b, &c, 1);
}

static void buf_u16be(VzBuf *b, unsigned v) {
    unsigned char c[2];
    c[0] = (unsigned char)(v >> 8);
    c[1] = (unsigned char)v;
    buf_put(b, c, 2);
}

static void buf_u32be(VzBuf *b, uint32_t v) {
    unsigned char c[4];
    c[0] = (unsigned char)(v >> 24);
    c[1] = (unsigned char)(v >> 16);
    c[2] = (unsigned char)(v >> 8);
    c[3] = (unsigned char)v;
    buf_put(b, c, 4);
}

static void buf_u64be(VzBuf *b, uint64_t v) {
    unsigned char c[8];
    int i;
    for (i = 0; i < 8; i++) c[i] = (unsigned char)(v >> (56 - 8 * i));
    buf_put(b, c, 8);
}

static void buf_str(VzBuf *b, const char *s) { /* VZP string: u32be + bytes */
    size_t n = strlen(s);
    buf_u32be(b, (uint32_t)n);
    buf_put(b, s, n);
}

static void buf_printf(VzBuf *b, const char *fmt, ...) {
    char tmp[1024];
    va_list ap;
    int n;
    va_start(ap, fmt);
    n = vsnprintf(tmp, sizeof(tmp), fmt, ap);
    va_end(ap);
    if (n < 0) return;
    if ((size_t)n < sizeof(tmp)) {
        buf_put(b, tmp, (size_t)n);
    } else {
        char *big = (char *)malloc((size_t)n + 1);
        if (big == NULL) { b->oom = 1; return; }
        va_start(ap, fmt);
        vsnprintf(big, (size_t)n + 1, fmt, ap);
        va_end(ap);
        buf_put(b, big, (size_t)n);
        free(big);
    }
}

/* Bounds-checked payload reader (big-endian primitives). */
typedef struct VzReader {
    const unsigned char *data;
    size_t len;
    size_t pos;
    int error;
} VzReader;

static const unsigned char *rd_take(VzReader *r, size_t n) {
    const unsigned char *p;
    if (r->error || r->pos + n > r->len) {
        r->error = 1;
        return NULL;
    }
    p = r->data + r->pos;
    r->pos += n;
    return p;
}

static unsigned rd_u8(VzReader *r) {
    const unsigned char *p = rd_take(r, 1);
    return p ? p[0] : 0;
}

static unsigned rd_u16be(VzReader *r) {
    const unsigned char *p = rd_take(r, 2);
    return p ? ((unsigned)p[0] << 8) | p[1] : 0;
}

static uint32_t rd_u32be(VzReader *r) {
    const unsigned char *p = rd_take(r, 4);
    if (!p) return 0;
    return ((uint32_t)p[0] << 24) | ((uint32_t)p[1] << 16) |
           ((uint32_t)p[2] << 8) | (uint32_t)p[3];
}

static uint64_t rd_u64be(VzReader *r) {
    const unsigned char *p = rd_take(r, 8);
    uint64_t v = 0;
    int i;
    if (!p) return 0;
    for (i = 0; i < 8; i++) v = (v << 8) | p[i];
    return v;
}

static char *rd_string(VzReader *r) {
    uint32_t n = rd_u32be(r);
    const unsigned char *p;
    if (r->error) return NULL;
    p = rd_take(r, n);
    if (!p) return NULL;
    return vz_strndup((const char *)p, n);
}

static int rd_opt_u64(VzReader *r, uint64_t *out) {
    unsigned present = rd_u8(r);
    if (r->error) return 0;
    if (!present) return 0;
    *out = rd_u64be(r);
    return r->error ? 0 : 1;
}

/* CRC-32 (IEEE), table built on the stack per call to keep the driver
 * free of mutable globals. Frames can be large, so build once per
 * frame into a caller-provided table. */
static void crc32_table(uint32_t table[256]) {
    uint32_t i, j, c;
    for (i = 0; i < 256; i++) {
        c = i;
        for (j = 0; j < 8; j++)
            c = (c & 1) ? (0xEDB88320u ^ (c >> 1)) : (c >> 1);
        table[i] = c;
    }
}

static uint32_t crc32_update(const uint32_t table[256], uint32_t crc,
                             const unsigned char *data, size_t len) {
    size_t i;
    crc = ~crc;
    for (i = 0; i < len; i++)
        crc = table[(crc ^ data[i]) & 0xFF] ^ (crc >> 8);
    return ~crc;
}

/* ------------------------------------------------------------------ */
/* UTF-8 <-> UTF-16 (SQLWCHAR is 16-bit on unixODBC and Windows)       */
/* ------------------------------------------------------------------ */

/* Decode one UTF-8 code point; returns bytes consumed (1 on error,
 * with *cp set to U+FFFD). */
static size_t utf8_decode(const unsigned char *s, size_t len, uint32_t *cp) {
    unsigned char c;
    if (len == 0) { *cp = 0xFFFD; return 0; }
    c = s[0];
    if (c < 0x80) { *cp = c; return 1; }
    if ((c & 0xE0) == 0xC0 && len >= 2 && (s[1] & 0xC0) == 0x80) {
        *cp = ((uint32_t)(c & 0x1F) << 6) | (s[1] & 0x3F);
        if (*cp >= 0x80) return 2;
    } else if ((c & 0xF0) == 0xE0 && len >= 3 &&
               (s[1] & 0xC0) == 0x80 && (s[2] & 0xC0) == 0x80) {
        *cp = ((uint32_t)(c & 0x0F) << 12) | ((uint32_t)(s[1] & 0x3F) << 6) |
              (s[2] & 0x3F);
        if (*cp >= 0x800 && !(*cp >= 0xD800 && *cp <= 0xDFFF)) return 3;
    } else if ((c & 0xF8) == 0xF0 && len >= 4 &&
               (s[1] & 0xC0) == 0x80 && (s[2] & 0xC0) == 0x80 &&
               (s[3] & 0xC0) == 0x80) {
        *cp = ((uint32_t)(c & 0x07) << 18) | ((uint32_t)(s[1] & 0x3F) << 12) |
              ((uint32_t)(s[2] & 0x3F) << 6) | (s[3] & 0x3F);
        if (*cp >= 0x10000 && *cp <= 0x10FFFF) return 4;
    }
    *cp = 0xFFFD;
    return 1;
}

static void utf8_encode(VzBuf *b, uint32_t cp) {
    unsigned char tmp[4];
    if (cp < 0x80) {
        buf_u8(b, cp);
    } else if (cp < 0x800) {
        tmp[0] = (unsigned char)(0xC0 | (cp >> 6));
        tmp[1] = (unsigned char)(0x80 | (cp & 0x3F));
        buf_put(b, tmp, 2);
    } else if (cp < 0x10000) {
        tmp[0] = (unsigned char)(0xE0 | (cp >> 12));
        tmp[1] = (unsigned char)(0x80 | ((cp >> 6) & 0x3F));
        tmp[2] = (unsigned char)(0x80 | (cp & 0x3F));
        buf_put(b, tmp, 3);
    } else {
        tmp[0] = (unsigned char)(0xF0 | (cp >> 18));
        tmp[1] = (unsigned char)(0x80 | ((cp >> 12) & 0x3F));
        tmp[2] = (unsigned char)(0x80 | ((cp >> 6) & 0x3F));
        tmp[3] = (unsigned char)(0x80 | (cp & 0x3F));
        buf_put(b, tmp, 4);
    }
}

/* UTF-16 units -> malloc'd UTF-8 string. len_units < 0 means
 * NUL-terminated. */
static char *utf16_to_utf8(const SQLWCHAR *src, long len_units) {
    VzBuf b;
    long i = 0;
    if (src == NULL) return NULL;
    buf_init(&b);
    while (len_units < 0 ? src[i] != 0 : i < len_units) {
        uint32_t unit = (uint32_t)src[i++];
        uint32_t cp = unit;
        if (unit >= 0xD800 && unit <= 0xDBFF) {
            if ((len_units < 0 || i < len_units) &&
                src[i] >= 0xDC00 && src[i] <= 0xDFFF) {
                cp = 0x10000 + ((unit - 0xD800) << 10) +
                     ((uint32_t)src[i] - 0xDC00);
                i++;
            } else {
                cp = 0xFFFD;
            }
        } else if (unit >= 0xDC00 && unit <= 0xDFFF) {
            cp = 0xFFFD;
        }
        if (cp == 0 && len_units >= 0) break;
        utf8_encode(&b, cp);
    }
    buf_u8(&b, 0);
    if (b.oom) { buf_free(&b); return NULL; }
    return (char *)b.data;
}

/* Number of UTF-16 units needed for a UTF-8 string (excluding NUL). */
static size_t utf8_utf16_units(const char *s, size_t len) {
    size_t units = 0, i = 0;
    while (i < len) {
        uint32_t cp;
        size_t n = utf8_decode((const unsigned char *)s + i, len - i, &cp);
        if (n == 0) break;
        i += n;
        units += (cp >= 0x10000) ? 2 : 1;
    }
    return units;
}

/* Write UTF-8 text into a SQLWCHAR buffer of buffer_bytes bytes.
 * Returns total units the full string needs (excluding NUL) and sets
 * *truncated when it did not fit (NUL terminator is written whenever
 * there is room for at least one unit). */
static size_t utf8_to_utf16_buf(const char *s, size_t len, SQLWCHAR *dst,
                                size_t buffer_bytes, int *truncated) {
    size_t cap_units = buffer_bytes / sizeof(SQLWCHAR);
    size_t written = 0, i = 0;
    size_t total = utf8_utf16_units(s, len);
    *truncated = 0;
    if (dst != NULL && cap_units > 0) {
        while (i < len) {
            uint32_t cp;
            size_t n = utf8_decode((const unsigned char *)s + i, len - i, &cp);
            size_t need;
            if (n == 0) break;
            need = (cp >= 0x10000) ? 2 : 1;
            if (written + need >= cap_units) { /* keep room for NUL */
                *truncated = 1;
                break;
            }
            if (need == 1) {
                dst[written++] = (SQLWCHAR)cp;
            } else {
                cp -= 0x10000;
                dst[written++] = (SQLWCHAR)(0xD800 + (cp >> 10));
                dst[written++] = (SQLWCHAR)(0xDC00 + (cp & 0x3FF));
            }
            i += n;
        }
        if (i < len) *truncated = 1;
        dst[written] = 0;
    } else if (total > 0) {
        *truncated = 1;
    }
    return total;
}

/* ------------------------------------------------------------------ */
/* 128-bit decimal helpers                                             */
/* ------------------------------------------------------------------ */

#if defined(__SIZEOF_INT128__)
typedef __int128 vz_i128;
typedef unsigned __int128 vz_u128;
#define VZ_HAVE_I128 1
#else
typedef long long vz_i128;
typedef unsigned long long vz_u128;
#define VZ_HAVE_I128 0
#endif

static vz_u128 u128_abs(vz_i128 v) {
    return v < 0 ? (vz_u128)(-(v + 1)) + 1 : (vz_u128)v;
}

/* Format a scaled decimal: value = scaled / 10^scale. */
static void format_scaled_decimal(VzBuf *b, vz_i128 scaled, int scale) {
    char digits[48];
    int nd = 0, i;
    vz_u128 mag = u128_abs(scaled);
    if (mag == 0) {
        digits[nd++] = '0';
    } else {
        char rev[48];
        int nr = 0;
        while (mag > 0) {
            rev[nr++] = (char)('0' + (int)(mag % 10));
            mag /= 10;
        }
        while (nr > 0) digits[nd++] = rev[--nr];
    }
    digits[nd] = '\0';
    if (scaled < 0) buf_u8(b, '-');
    if (scale <= 0) {
        buf_put(b, digits, (size_t)nd);
        for (i = 0; i < -scale; i++) buf_u8(b, '0');
        return;
    }
    if (nd > scale) {
        buf_put(b, digits, (size_t)(nd - scale));
        buf_u8(b, '.');
        buf_put(b, digits + (nd - scale), (size_t)scale);
    } else {
        buf_put(b, "0.", 2);
        for (i = nd; i < scale; i++) buf_u8(b, '0');
        buf_put(b, digits, (size_t)nd);
    }
}

/* Parse "[+-]ddd[.ddd][eE[+-]ddd]" into scaled/scale. Returns 1 on
 * success. Trailing spaces are allowed; other trailing junk is not. */
static int parse_decimal_text(const char *s, vz_i128 *scaled_out,
                              int *scale_out) {
    const char *p = s;
    int neg = 0, scale = 0, any_digit = 0, overflow = 0;
    vz_u128 mag = 0;
    long exp10 = 0;
    while (*p == ' ' || *p == '\t') p++;
    if (*p == '+' || *p == '-') { neg = (*p == '-'); p++; }
    while (isdigit((unsigned char)*p)) {
        any_digit = 1;
        if (mag > (~(vz_u128)0 - 9) / 10) overflow = 1;
        else mag = mag * 10 + (vz_u128)(*p - '0');
        p++;
    }
    if (*p == '.') {
        p++;
        while (isdigit((unsigned char)*p)) {
            any_digit = 1;
            if (mag > (~(vz_u128)0 - 9) / 10) overflow = 1;
            else { mag = mag * 10 + (vz_u128)(*p - '0'); scale++; }
            p++;
        }
    }
    if (!any_digit) return 0;
    if (*p == 'e' || *p == 'E') {
        char *end = NULL;
        long e;
        p++;
        e = strtol(p, &end, 10);
        if (end == p) return 0;
        exp10 = e;
        p = end;
    }
    while (*p == ' ' || *p == '\t') p++;
    if (*p != '\0' || overflow) return 0;
    scale = (int)(scale - exp10);
    while (scale < 0) {
        if (mag > ~(vz_u128)0 / 10) return 0;
        mag *= 10;
        scale++;
    }
    if (scale > 255) {
        /* Shed precision rather than failing outright. */
        while (scale > 255 && mag > 0) { mag /= 10; scale--; }
        if (scale > 255) return 0;
    }
    {
        vz_u128 limit = neg ? (vz_u128)1 << (sizeof(vz_i128) * 8 - 1)
                            : (((vz_u128)1 << (sizeof(vz_i128) * 8 - 1)) - 1);
        if (mag > limit) return 0;
    }
    *scaled_out = neg ? -(vz_i128)mag : (vz_i128)mag;
    if (neg && mag == ((vz_u128)1 << (sizeof(vz_i128) * 8 - 1))) {
        /* -(2^127) is representable; the cast above already yields it
         * on two's-complement targets. */
        *scaled_out = (vz_i128)(-(vz_i128)(mag - 1) - 1);
    }
    *scale_out = scale;
    return 1;
}

/* ------------------------------------------------------------------ */
/* Calendar helpers (proleptic Gregorian, days since 1970-01-01)       */
/* ------------------------------------------------------------------ */

static int is_leap(long y) {
    return (y % 4 == 0 && y % 100 != 0) || (y % 400 == 0);
}

static int days_in_month(long y, int m) {
    static const int dm[12] = {31,28,31,30,31,30,31,31,30,31,30,31};
    if (m == 2) return dm[m - 1] + (is_leap(y) ? 1 : 0);
    return dm[m - 1];
}

/* Howard Hinnant's civil-from-days algorithm. */
static void days_to_ymd(int64_t z, long *year, int *month, int *day) {
    int64_t era, doe, yoe, y, doy, mp, d, m;
    z += 719468;
    era = (z >= 0 ? z : z - 146096) / 146097;
    doe = z - era * 146097;
    yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    y = yoe + era * 400;
    doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    mp = (5 * doy + 2) / 153;
    d = doy - (153 * mp + 2) / 5 + 1;
    m = mp + (mp < 10 ? 3 : -9);
    y += (m <= 2);
    *year = (long)y;
    *month = (int)m;
    *day = (int)d;
}

static int64_t ymd_to_days(long y, int m, int d) {
    int64_t era, yoe, doy, doe;
    y -= (m <= 2);
    era = (y >= 0 ? y : y - 399) / 400;
    yoe = y - era * 400;
    doy = (153 * (m + (m > 2 ? -3 : 9)) + 2) / 5 + d - 1;
    doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    return era * 146097 + doe - 719468;
}

static int valid_ymd(long y, int m, int d) {
    return m >= 1 && m <= 12 && d >= 1 && d <= days_in_month(y, m);
}

/* ------------------------------------------------------------------ */
/* Typed values (crates/vazi-types versioned encoding, version 1)      */
/* ------------------------------------------------------------------ */

enum VzTag {
    VZ_NULL = 0, VZ_BOOL = 1, VZ_INT16 = 2, VZ_INT32 = 3, VZ_INT64 = 4,
    VZ_UINT64 = 5, VZ_FLOAT64 = 6, VZ_DECIMAL = 7, VZ_TEXT = 8,
    VZ_BINARY = 9, VZ_UUID = 10, VZ_JSON = 11, VZ_DATE = 12,
    VZ_TIME = 13, VZ_TIMESTAMP = 14, VZ_MONEY = 15, VZ_PERCENTAGE = 16,
    VZ_EMAIL = 17, VZ_PHONE = 18, VZ_GEO = 19, VZ_FLOAT32 = 20,
    VZ_ENUM = 21, VZ_ARRAY = 22, VZ_INTERVAL = 23, VZ_TIMESTAMPTZ = 24,
    VZ_LENGTH = 25, VZ_WEIGHT = 26, VZ_TEMPERATURE = 27, VZ_DURATION = 28
};

typedef struct VzValue {
    int tag;
    int64_t i64;        /* bool/int/date-days/time-us/timestamp-us/pct */
    uint64_t u64;       /* uint64 */
    double f64;         /* float32/float64 */
    vz_i128 i128;       /* decimal scaled / money minor / quantity amount */
    int scale;          /* decimal / quantity scale */
    char *text;         /* text/json/email/phone/enum (owned, NUL-term.) */
    size_t text_len;
    unsigned char *bin; /* binary (owned) */
    size_t bin_len;
    unsigned char uuid[16];
    char currency[4];   /* money, NUL-terminated */
    double lat, lon;    /* geo */
    int32_t months;     /* interval */
    int64_t micros;     /* interval / timestamptz (UTC) */
    int offset_minutes; /* timestamptz */
    char *unit;         /* quantity unit (owned) */
    struct VzValue *items; /* array elements (owned) */
    size_t n_items;
} VzValue;

static void value_init(VzValue *v) { memset(v, 0, sizeof(*v)); v->tag = VZ_NULL; }

static void value_clear(VzValue *v) {
    size_t i;
    free(v->text);
    free(v->bin);
    free(v->unit);
    for (i = 0; i < v->n_items; i++) value_clear(&v->items[i]);
    free(v->items);
    value_init(v);
}

/* Little-endian readers over a bounded cursor (value encoding). */
typedef struct VzCursor {
    const unsigned char *data;
    size_t len;
    size_t pos;
    int error;
} VzCursor;

static const unsigned char *cur_take(VzCursor *c, size_t n) {
    const unsigned char *p;
    if (c->error || c->pos + n > c->len) { c->error = 1; return NULL; }
    p = c->data + c->pos;
    c->pos += n;
    return p;
}

static uint64_t cur_uint_le(VzCursor *c, int nbytes) {
    const unsigned char *p = cur_take(c, (size_t)nbytes);
    uint64_t v = 0;
    int i;
    if (!p) return 0;
    for (i = nbytes - 1; i >= 0; i--) v = (v << 8) | p[i];
    return v;
}

static vz_i128 cur_i128_le(VzCursor *c) {
    const unsigned char *p = cur_take(c, 16);
    vz_u128 v = 0;
    int i;
    if (!p) return 0;
    for (i = 15; i >= 0; i--) v = (v << 8) | (vz_u128)p[i];
#if VZ_HAVE_I128
    return (vz_i128)v;
#else
    /* No 128-bit ints: keep the low 64 bits (documented limit). */
    return (vz_i128)(uint64_t)v;
#endif
}

static char *cur_text(VzCursor *c, size_t *len_out) {
    uint32_t n = (uint32_t)cur_uint_le(c, 4);
    const unsigned char *p;
    if (c->error) return NULL;
    p = cur_take(c, n);
    if (!p) return NULL;
    if (len_out) *len_out = n;
    return vz_strndup((const char *)p, n);
}

static int value_decode_body(VzCursor *c, VzValue *v, int depth);

static int value_decode_quantity(VzCursor *c, VzValue *v) {
    v->i128 = cur_i128_le(c);
    v->scale = (int)cur_uint_le(c, 1);
    v->unit = cur_text(c, NULL);
    return !c->error && v->unit != NULL;
}

static int value_decode_body(VzCursor *c, VzValue *v, int depth) {
    const unsigned char *p;
    if (depth > 32) { c->error = 1; return 0; }
    value_init(v);
    v->tag = (int)cur_uint_le(c, 1);
    if (c->error) return 0;
    switch (v->tag) {
        case VZ_NULL:
            break;
        case VZ_BOOL:
            v->i64 = cur_uint_le(c, 1) ? 1 : 0;
            break;
        case VZ_INT16:
            v->i64 = (int16_t)cur_uint_le(c, 2);
            break;
        case VZ_INT32:
        case VZ_DATE:
            v->i64 = (int32_t)cur_uint_le(c, 4);
            break;
        case VZ_INT64:
        case VZ_TIME:
        case VZ_TIMESTAMP:
        case VZ_PERCENTAGE:
            v->i64 = (int64_t)cur_uint_le(c, 8);
            break;
        case VZ_UINT64:
            v->u64 = cur_uint_le(c, 8);
            break;
        case VZ_FLOAT64: {
            uint64_t bits = cur_uint_le(c, 8);
            memcpy(&v->f64, &bits, 8);
            break;
        }
        case VZ_FLOAT32: {
            uint32_t bits = (uint32_t)cur_uint_le(c, 4);
            float f;
            memcpy(&f, &bits, 4);
            v->f64 = (double)f;
            break;
        }
        case VZ_DECIMAL:
            v->i128 = cur_i128_le(c);
            v->scale = (int)cur_uint_le(c, 1);
            break;
        case VZ_TEXT:
        case VZ_JSON:
        case VZ_EMAIL:
        case VZ_PHONE:
        case VZ_ENUM:
            v->text = cur_text(c, &v->text_len);
            if (v->text == NULL) c->error = 1;
            break;
        case VZ_BINARY: {
            uint32_t n = (uint32_t)cur_uint_le(c, 4);
            p = c->error ? NULL : cur_take(c, n);
            if (!p && n > 0) break;
            v->bin = (unsigned char *)malloc(n ? n : 1);
            if (v->bin == NULL) { c->error = 1; break; }
            if (n) memcpy(v->bin, p, n);
            v->bin_len = n;
            break;
        }
        case VZ_UUID:
            p = cur_take(c, 16);
            if (p) memcpy(v->uuid, p, 16);
            break;
        case VZ_MONEY:
            v->i128 = cur_i128_le(c);
            p = cur_take(c, 3);
            if (p) {
                memcpy(v->currency, p, 3);
                v->currency[3] = '\0';
            }
            break;
        case VZ_GEO: {
            uint64_t bits;
            bits = cur_uint_le(c, 8);
            memcpy(&v->lat, &bits, 8);
            bits = cur_uint_le(c, 8);
            memcpy(&v->lon, &bits, 8);
            break;
        }
        case VZ_ARRAY: {
            uint32_t n = (uint32_t)cur_uint_le(c, 4);
            uint32_t i;
            if (c->error || n > 1000000u) { c->error = 1; break; }
            v->items = (VzValue *)calloc(n ? n : 1, sizeof(VzValue));
            if (v->items == NULL) { c->error = 1; break; }
            v->n_items = n;
            for (i = 0; i < n; i++) {
                if (!value_decode_body(c, &v->items[i], depth + 1)) break;
            }
            break;
        }
        case VZ_INTERVAL:
            v->months = (int32_t)cur_uint_le(c, 4);
            v->micros = (int64_t)cur_uint_le(c, 8);
            break;
        case VZ_TIMESTAMPTZ:
            v->micros = (int64_t)cur_uint_le(c, 8);
            v->offset_minutes = (int16_t)cur_uint_le(c, 2);
            break;
        case VZ_LENGTH:
        case VZ_WEIGHT:
        case VZ_TEMPERATURE:
        case VZ_DURATION:
            if (!value_decode_quantity(c, v)) c->error = 1;
            break;
        default:
            c->error = 1;
            break;
    }
    if (c->error) {
        value_clear(v);
        return 0;
    }
    return 1;
}

/* Decode one length-prefixed value from a VZP payload reader. */
static int value_decode_wire(VzReader *r, VzValue *v) {
    uint32_t n = rd_u32be(r);
    const unsigned char *p;
    VzCursor c;
    if (r->error) return 0;
    p = rd_take(r, n);
    if (!p || n < 2) { r->error = 1; return 0; }
    if (p[0] != 1) { r->error = 1; return 0; } /* encoding version */
    c.data = p + 1;
    c.len = n - 1;
    c.pos = 0;
    c.error = 0;
    if (!value_decode_body(&c, v, 0)) { r->error = 1; return 0; }
    if (c.pos != c.len) {
        value_clear(v);
        r->error = 1;
        return 0;
    }
    return 1;
}

static void put_uint_le(VzBuf *b, uint64_t v, int nbytes) {
    int i;
    for (i = 0; i < nbytes; i++) buf_u8(b, (unsigned)(v >> (8 * i)));
}

static void put_i128_le(VzBuf *b, vz_i128 v) {
    vz_u128 u = (vz_u128)v;
    int i;
    for (i = 0; i < 16; i++) buf_u8(b, (unsigned)(u >> (8 * i)));
}

static void put_text_le(VzBuf *b, const char *s, size_t n) {
    put_uint_le(b, (uint64_t)n, 4);
    buf_put(b, s, n);
}

static void value_encode_body(VzBuf *b, const VzValue *v);

static void value_encode_body(VzBuf *b, const VzValue *v) {
    size_t i;
    buf_u8(b, (unsigned)v->tag);
    switch (v->tag) {
        case VZ_NULL:
            break;
        case VZ_BOOL:
            buf_u8(b, v->i64 ? 1 : 0);
            break;
        case VZ_INT16:
            put_uint_le(b, (uint64_t)(uint16_t)v->i64, 2);
            break;
        case VZ_INT32:
        case VZ_DATE:
            put_uint_le(b, (uint64_t)(uint32_t)v->i64, 4);
            break;
        case VZ_INT64:
        case VZ_TIME:
        case VZ_TIMESTAMP:
        case VZ_PERCENTAGE:
            put_uint_le(b, (uint64_t)v->i64, 8);
            break;
        case VZ_UINT64:
            put_uint_le(b, v->u64, 8);
            break;
        case VZ_FLOAT64: {
            uint64_t bits;
            memcpy(&bits, &v->f64, 8);
            put_uint_le(b, bits, 8);
            break;
        }
        case VZ_FLOAT32: {
            float f = (float)v->f64;
            uint32_t bits;
            memcpy(&bits, &f, 4);
            put_uint_le(b, bits, 4);
            break;
        }
        case VZ_DECIMAL:
            put_i128_le(b, v->i128);
            buf_u8(b, (unsigned)v->scale);
            break;
        case VZ_TEXT:
        case VZ_JSON:
        case VZ_EMAIL:
        case VZ_PHONE:
        case VZ_ENUM:
            put_text_le(b, v->text ? v->text : "", v->text_len);
            break;
        case VZ_BINARY:
            put_uint_le(b, (uint64_t)v->bin_len, 4);
            if (v->bin_len) buf_put(b, v->bin, v->bin_len);
            break;
        case VZ_UUID:
            buf_put(b, v->uuid, 16);
            break;
        case VZ_MONEY:
            put_i128_le(b, v->i128);
            buf_put(b, v->currency, 3);
            break;
        case VZ_GEO: {
            uint64_t bits;
            memcpy(&bits, &v->lat, 8);
            put_uint_le(b, bits, 8);
            memcpy(&bits, &v->lon, 8);
            put_uint_le(b, bits, 8);
            break;
        }
        case VZ_ARRAY:
            put_uint_le(b, (uint64_t)v->n_items, 4);
            for (i = 0; i < v->n_items; i++)
                value_encode_body(b, &v->items[i]);
            break;
        case VZ_INTERVAL:
            put_uint_le(b, (uint64_t)(uint32_t)v->months, 4);
            put_uint_le(b, (uint64_t)v->micros, 8);
            break;
        case VZ_TIMESTAMPTZ:
            put_uint_le(b, (uint64_t)v->micros, 8);
            put_uint_le(b, (uint64_t)(uint16_t)v->offset_minutes, 2);
            break;
        case VZ_LENGTH:
        case VZ_WEIGHT:
        case VZ_TEMPERATURE:
        case VZ_DURATION:
            put_i128_le(b, v->i128);
            buf_u8(b, (unsigned)v->scale);
            put_text_le(b, v->unit ? v->unit : "",
                        v->unit ? strlen(v->unit) : 0);
            break;
        default:
            break;
    }
}

/* Append one value to a VZP payload: u32be length + version + body. */
static void value_encode_wire(VzBuf *payload, const VzValue *v) {
    VzBuf body;
    buf_init(&body);
    buf_u8(&body, 1); /* encoding version */
    value_encode_body(&body, v);
    if (body.oom) payload->oom = 1;
    buf_u32be(payload, (uint32_t)body.len);
    buf_put(payload, body.data, body.len);
    buf_free(&body);
}

/* ------------------------------------------------------------------ */
/* Value -> text representation                                        */
/* ------------------------------------------------------------------ */

static void format_double_text(VzBuf *b, double x, int force_dot_zero) {
    char tmp[64];
    if (isnan(x)) { buf_put(b, "NaN", 3); return; }
    if (isinf(x)) {
        if (x < 0) buf_u8(b, '-');
        buf_put(b, "Infinity", 8);
        return;
    }
    if (force_dot_zero && x == (double)(int64_t)x &&
        x < 1e15 && x > -1e15) {
        snprintf(tmp, sizeof(tmp), "%.1f", x);
        buf_put(b, tmp, strlen(tmp));
        return;
    }
    snprintf(tmp, sizeof(tmp), "%.15g", x);
    if (strtod(tmp, NULL) != x)
        snprintf(tmp, sizeof(tmp), "%.17g", x);
    buf_put(b, tmp, strlen(tmp));
}

static void format_date_text(VzBuf *b, int64_t days) {
    long y;
    int m, d;
    days_to_ymd(days, &y, &m, &d);
    buf_printf(b, "%04ld-%02d-%02d", y, m, d);
}

static void format_time_text(VzBuf *b, int64_t micros) {
    int64_t secs, frac;
    if (micros < 0) micros = 0;
    secs = micros / 1000000;
    frac = micros % 1000000;
    buf_printf(b, "%02lld:%02lld:%02lld",
               (long long)(secs / 3600), (long long)((secs / 60) % 60),
               (long long)(secs % 60));
    if (frac != 0) {
        char tmp[16];
        int n;
        snprintf(tmp, sizeof(tmp), ".%06lld", (long long)frac);
        n = (int)strlen(tmp);
        while (n > 1 && tmp[n - 1] == '0') tmp[--n] = '\0';
        buf_put(b, tmp, (size_t)n);
    }
}

static void format_timestamp_text(VzBuf *b, int64_t micros) {
    int64_t days = micros / 86400000000LL;
    int64_t rem = micros % 86400000000LL;
    if (rem < 0) { rem += 86400000000LL; days--; }
    format_date_text(b, days);
    buf_u8(b, ' ');
    format_time_text(b, rem);
}

static void format_uuid_text(VzBuf *b, const unsigned char uuid[16]) {
    buf_printf(b,
               "%02x%02x%02x%02x-%02x%02x-%02x%02x-%02x%02x-"
               "%02x%02x%02x%02x%02x%02x",
               uuid[0], uuid[1], uuid[2], uuid[3], uuid[4], uuid[5],
               uuid[6], uuid[7], uuid[8], uuid[9], uuid[10], uuid[11],
               uuid[12], uuid[13], uuid[14], uuid[15]);
}

static void value_to_text(VzBuf *b, const VzValue *v);

static void value_to_text(VzBuf *b, const VzValue *v) {
    size_t i;
    switch (v->tag) {
        case VZ_NULL:
            buf_put(b, "NULL", 4);
            break;
        case VZ_BOOL:
            /* ODBC convention for SQL_BIT as character data. */
            buf_u8(b, v->i64 ? '1' : '0');
            break;
        case VZ_INT16:
        case VZ_INT32:
        case VZ_INT64:
            buf_printf(b, "%lld", (long long)v->i64);
            break;
        case VZ_UINT64:
            buf_printf(b, "%llu", (unsigned long long)v->u64);
            break;
        case VZ_FLOAT32:
        case VZ_FLOAT64:
            format_double_text(b, v->f64, 1);
            break;
        case VZ_DECIMAL:
            format_scaled_decimal(b, v->i128, v->scale);
            break;
        case VZ_TEXT:
        case VZ_JSON:
        case VZ_EMAIL:
        case VZ_PHONE:
        case VZ_ENUM:
            if (v->text) buf_put(b, v->text, v->text_len);
            break;
        case VZ_BINARY:
            /* Engine text form; SQL_C_CHAR conversion uses bare hex
             * (see convert_value) per the ODBC conversion table. */
            buf_put(b, "\\x", 2);
            for (i = 0; i < v->bin_len; i++)
                buf_printf(b, "%02x", v->bin[i]);
            break;
        case VZ_UUID:
            format_uuid_text(b, v->uuid);
            break;
        case VZ_DATE:
            format_date_text(b, v->i64);
            break;
        case VZ_TIME:
            format_time_text(b, v->i64);
            break;
        case VZ_TIMESTAMP:
            format_timestamp_text(b, v->i64);
            break;
        case VZ_MONEY:
            format_scaled_decimal(b, v->i128, 2);
            buf_u8(b, ' ');
            buf_put(b, v->currency, 3);
            break;
        case VZ_PERCENTAGE: {
            VzBuf tmp;
            buf_init(&tmp);
            format_scaled_decimal(&tmp, (vz_i128)v->i64, 2);
            buf_u8(&tmp, 0);
            if (!tmp.oom) {
                char *s = (char *)tmp.data;
                size_t n = strlen(s);
                if (strchr(s, '.') != NULL) {
                    while (n > 0 && s[n - 1] == '0') s[--n] = '\0';
                    if (n > 0 && s[n - 1] == '.') s[--n] = '\0';
                }
                buf_put(b, s, n);
            }
            buf_free(&tmp);
            buf_u8(b, '%');
            break;
        }
        case VZ_GEO:
            buf_u8(b, '(');
            format_double_text(b, v->lat, 0);
            buf_u8(b, ',');
            format_double_text(b, v->lon, 0);
            buf_u8(b, ')');
            break;
        case VZ_ARRAY:
            buf_u8(b, '{');
            for (i = 0; i < v->n_items; i++) {
                const VzValue *it = &v->items[i];
                if (i) buf_u8(b, ',');
                if ((it->tag == VZ_TEXT || it->tag == VZ_ENUM) && it->text &&
                    strpbrk(it->text, ",{}\" ") != NULL) {
                    size_t j;
                    buf_u8(b, '"');
                    for (j = 0; j < it->text_len; j++) {
                        if (it->text[j] == '"' || it->text[j] == '\\')
                            buf_u8(b, '\\');
                        buf_u8(b, (unsigned char)it->text[j]);
                    }
                    buf_u8(b, '"');
                } else {
                    value_to_text(b, it);
                }
            }
            buf_u8(b, '}');
            break;
        case VZ_INTERVAL: {
            int wrote = 0;
            if (v->months != 0) {
                int y = v->months / 12;
                int m = v->months % 12;
                if (y != 0) {
                    buf_printf(b, "%d year%s", y, (y == 1 || y == -1) ? "" : "s");
                    wrote = 1;
                }
                if (m != 0) {
                    if (wrote) buf_u8(b, ' ');
                    buf_printf(b, "%d mon%s", m, (m == 1 || m == -1) ? "" : "s");
                    wrote = 1;
                }
            }
            if (v->micros != 0 || !wrote) {
                int64_t a = v->micros < 0 ? -v->micros : v->micros;
                int64_t days = a / 86400000000LL;
                int64_t rem = a % 86400000000LL;
                if (days != 0) {
                    if (wrote) buf_u8(b, ' ');
                    buf_printf(b, "%s%lld day%s", v->micros < 0 ? "-" : "",
                               (long long)days, days == 1 ? "" : "s");
                    wrote = 1;
                }
                if (rem != 0 || days == 0) {
                    if (wrote) buf_u8(b, ' ');
                    if (v->micros < 0 && days == 0) buf_u8(b, '-');
                    format_time_text(b, rem);
                }
            }
            break;
        }
        case VZ_TIMESTAMPTZ: {
            int off = v->offset_minutes;
            int a = off < 0 ? -off : off;
            format_timestamp_text(b, v->micros + (int64_t)off * 60000000LL);
            buf_printf(b, " %c%02d:%02d", off < 0 ? '-' : '+',
                       a / 60, a % 60);
            break;
        }
        case VZ_LENGTH:
        case VZ_WEIGHT:
        case VZ_TEMPERATURE:
        case VZ_DURATION:
            format_scaled_decimal(b, v->i128, v->scale);
            buf_u8(b, ' ');
            if (v->unit) buf_put(b, v->unit, strlen(v->unit));
            break;
        default:
            break;
    }
}

/* Numeric view of a value for C numeric targets. Returns 1 and fills
 * the outputs that apply; *fraction_lost set when truncation to an
 * integer would drop a nonzero fraction. */
static int value_as_i128(const VzValue *v, vz_i128 *out, int *fraction_lost) {
    *fraction_lost = 0;
    switch (v->tag) {
        case VZ_BOOL:
        case VZ_INT16:
        case VZ_INT32:
        case VZ_INT64:
            *out = (vz_i128)v->i64;
            return 1;
        case VZ_UINT64:
            *out = (vz_i128)v->u64;
            return 1;
        case VZ_DECIMAL:
        case VZ_LENGTH:
        case VZ_WEIGHT:
        case VZ_TEMPERATURE:
        case VZ_DURATION: {
            vz_i128 scaled = v->i128;
            int i;
            for (i = 0; i < v->scale; i++) {
                if (scaled % 10 != 0) *fraction_lost = 1;
                scaled /= 10;
            }
            for (i = 0; i < -v->scale; i++) scaled *= 10;
            *out = scaled;
            return 1;
        }
        case VZ_MONEY: {
            vz_i128 minor = v->i128;
            if (minor % 100 != 0) *fraction_lost = 1;
            *out = minor / 100;
            return 1;
        }
        case VZ_PERCENTAGE:
            if (v->i64 % 100 != 0) *fraction_lost = 1;
            *out = (vz_i128)(v->i64 / 100);
            return 1;
        case VZ_FLOAT32:
        case VZ_FLOAT64: {
            double x = v->f64;
            if (isnan(x) || isinf(x)) return 0;
            if (x != (double)(int64_t)x && (x > 9.0e18 || x < -9.0e18)) {
                /* Beyond exact int64 range; still convert via i128. */
            }
            *fraction_lost = (x != (double)(int64_t)x) &&
                             !(x > 9.0e18 || x < -9.0e18);
            *out = (vz_i128)x; /* C cast truncates toward zero */
            return 1;
        }
        case VZ_TEXT:
        case VZ_ENUM:
        case VZ_EMAIL:
        case VZ_PHONE: {
            vz_i128 scaled;
            int scale;
            if (!v->text || !parse_decimal_text(v->text, &scaled, &scale))
                return 0;
            while (scale > 0) {
                if (scaled % 10 != 0) *fraction_lost = 1;
                scaled /= 10;
                scale--;
            }
            while (scale < 0) { scaled *= 10; scale++; }
            *out = scaled;
            return 1;
        }
        default:
            return 0;
    }
}

static int value_as_double(const VzValue *v, double *out) {
    switch (v->tag) {
        case VZ_BOOL:
        case VZ_INT16:
        case VZ_INT32:
        case VZ_INT64:
            *out = (double)v->i64;
            return 1;
        case VZ_UINT64:
            *out = (double)v->u64;
            return 1;
        case VZ_FLOAT32:
        case VZ_FLOAT64:
            *out = v->f64;
            return 1;
        case VZ_DECIMAL:
        case VZ_LENGTH:
        case VZ_WEIGHT:
        case VZ_TEMPERATURE:
        case VZ_DURATION: {
            VzBuf b;
            char *end = NULL;
            buf_init(&b);
            format_scaled_decimal(&b, v->i128, v->scale);
            buf_u8(&b, 0);
            if (b.oom) { buf_free(&b); return 0; }
            *out = strtod((char *)b.data, &end);
            {
                int ok = end != NULL && *end == '\0';
                buf_free(&b);
                return ok;
            }
        }
        case VZ_MONEY: {
            VzBuf b;
            buf_init(&b);
            format_scaled_decimal(&b, v->i128, 2);
            buf_u8(&b, 0);
            if (b.oom) { buf_free(&b); return 0; }
            *out = strtod((char *)b.data, NULL);
            buf_free(&b);
            return 1;
        }
        case VZ_PERCENTAGE:
            *out = (double)v->i64 / 100.0;
            return 1;
        case VZ_TEXT:
        case VZ_ENUM:
        case VZ_EMAIL:
        case VZ_PHONE: {
            char *end = NULL;
            if (!v->text) return 0;
            *out = strtod(v->text, &end);
            if (end == v->text) return 0;
            while (*end == ' ' || *end == '\t') end++;
            return *end == '\0';
        }
        default:
            return 0;
    }
}

/* ------------------------------------------------------------------ */
/* Handles                                                             */
/* ------------------------------------------------------------------ */

typedef struct VzEnv {
    VzDiag diag;
    SQLINTEGER odbc_version;
} VzEnv;

typedef struct VzStmt VzStmt;

typedef struct VzDbc {
    VzEnv *env;
    VzDiag diag;
    vz_socket sock;
    int connected;
    int autocommit;      /* default 1 */
    int in_transaction;  /* driver-known (BEGIN sent / autocommit off) */
    int txn_isolation;   /* SQL_TXN_* bit, 0 = server default */
    int access_mode;     /* SQL_MODE_READ_WRITE / READ_ONLY (advisory) */
    int login_timeout;   /* seconds, 0 = none */
    int connection_timeout;
    char *host;
    int port;
    char *database;      /* as requested ("" = server default) */
    char *server_name;   /* from HELLO_OK */
    char *server_version;
    char *database_name; /* effective database from HELLO_OK */
    char *user_name;
    char *dsn;           /* DSN attribute from connection string, if any */
    int tls_active;      /* TLS handshake completed on this socket */
    int last_io_timed_out; /* last transport failure was a timeout */
#if VZ_HAVE_TLS
    SSL *ssl;
    SSL_CTX *ssl_ctx;
#endif
#if !defined(_WIN32)
    pthread_mutex_t lock;
#endif
    VzStmt *stmts;       /* intrusive list for cleanup on disconnect */
} VzDbc;

/* One result column: name plus type metadata (inferred or declared). */
typedef struct VzColumn {
    char *name;
    char *type_name;
    SQLSMALLINT sql_type;      /* concise type */
    SQLULEN column_size;
    SQLSMALLINT decimal_digits;
    SQLSMALLINT nullable;
    SQLLEN display_size;
    SQLLEN octet_length;
    SQLSMALLINT num_prec_radix; /* 0 = n/a, 2 or 10 */
    int unsigned_attr;
    int money;
    int case_sensitive;
    int fixed_prec_scale;
    int auto_unique;
    char *table_name;           /* catalog results only, may be NULL */
    char *column_def;           /* SQLColumns only, may be NULL */
} VzColumn;

typedef struct VzResult {
    VzColumn *cols;
    size_t n_cols;
    VzValue **rows;      /* rows[i] is an array of n_cols values */
    size_t n_rows;
    size_t cap_rows;
    uint64_t rows_affected;
    char *message;
} VzResult;

static void result_init(VzResult *r) { memset(r, 0, sizeof(*r)); }

static void column_clear(VzColumn *c) {
    free(c->name);
    free(c->type_name);
    free(c->table_name);
    free(c->column_def);
    memset(c, 0, sizeof(*c));
}

static void result_clear(VzResult *r) {
    size_t i, j;
    for (i = 0; i < r->n_cols; i++) column_clear(&r->cols[i]);
    free(r->cols);
    for (i = 0; i < r->n_rows; i++) {
        for (j = 0; j < r->n_cols; j++) value_clear(&r->rows[i][j]);
        free(r->rows[i]);
    }
    free(r->rows);
    free(r->message);
    result_init(r);
}

static int result_add_row(VzResult *r, VzValue *row) {
    if (r->n_rows == r->cap_rows) {
        size_t cap = r->cap_rows ? r->cap_rows * 2 : 64;
        VzValue **p = (VzValue **)realloc(r->rows, cap * sizeof(VzValue *));
        if (p == NULL) return 0;
        r->rows = p;
        r->cap_rows = cap;
    }
    r->rows[r->n_rows++] = row;
    return 1;
}

typedef struct VzParam {
    int bound;
    SQLSMALLINT io_type;
    SQLSMALLINT c_type;
    SQLSMALLINT sql_type;
    SQLULEN column_size;
    SQLSMALLINT decimal_digits;
    SQLPOINTER value_ptr;
    SQLLEN buffer_length;
    SQLLEN *ind_ptr;
} VzParam;

typedef struct VzBinding {
    int bound;
    SQLSMALLINT c_type;
    SQLPOINTER value_ptr;
    SQLLEN buffer_length;
    SQLLEN *ind_ptr;
} VzBinding;

struct VzStmt {
    VzDbc *dbc;
    VzDiag diag;
    VzStmt *next;            /* in dbc->stmts */
    char *sql;               /* prepared SQL text */
    uint64_t prepared_id;    /* server-side id, 0 = none */
    int has_prepared;
    SQLSMALLINT param_count; /* from PREPARED, -1 = unknown */
    VzParam *params;
    size_t n_params;         /* allocated param slots */
    VzResult result;
    int has_result;
    long cursor;             /* -1 = before first row, else row index */
    int cursor_open;
    VzBinding *bindings;
    size_t n_bindings;
    size_t *getdata_offset;  /* per-column chunk offset for SQLGetData */
    size_t getdata_cap;
    char *cursor_name;
    /* statement attributes */
    SQLULEN query_timeout;
    SQLULEN max_rows;
    SQLULEN max_length;
    int noscan;
    int retrieve_data;
    SQLULEN row_array_size;
    SQLULEN paramset_size;
    SQLULEN *rows_fetched_ptr;
    SQLUSMALLINT *row_status_ptr;
    SQLULEN *params_processed_ptr;
    SQLUSMALLINT *param_status_ptr;
    SQLULEN bind_type;       /* row-wise binding stride, 0 = column-wise */
    SQLULEN param_bind_type;
    SQLLEN *row_bind_offset_ptr;
    SQLLEN *param_bind_offset_ptr;
};

static void dbc_lock(VzDbc *dbc) {
#if !defined(_WIN32)
    pthread_mutex_lock(&dbc->lock);
#else
    (void)dbc;
#endif
}

static void dbc_unlock(VzDbc *dbc) {
#if !defined(_WIN32)
    pthread_mutex_unlock(&dbc->lock);
#else
    (void)dbc;
#endif
}

/* ------------------------------------------------------------------ */
/* Socket + VZP/1 framing                                              */
/* ------------------------------------------------------------------ */

enum VzMsg {
    MSG_HELLO = 1, MSG_AUTH = 2, MSG_QUERY = 3, MSG_PREPARE = 4,
    MSG_EXECUTE = 5, MSG_BEGIN = 6, MSG_COMMIT = 7, MSG_ROLLBACK = 8,
    MSG_PING = 9, MSG_BYE = 10, MSG_CLOSE_PREPARED = 11,
    MSG_HELLO_OK = 101, MSG_AUTH_OK = 102, MSG_RESULT_BEGIN = 103,
    MSG_ROW_BATCH = 104, MSG_RESULT_END = 105, MSG_PREPARED = 106,
    MSG_OK = 107, MSG_PONG = 108, MSG_ERROR = 109, MSG_BYE_OK = 110
};

#define VZ_MAX_FRAME (160u * 1024u * 1024u + 16u * 1024u * 1024u)

/* Transport I/O: plain socket, or TLS when the connection completed
 * a TLS handshake. A receive/send timeout (SO_RCVTIMEO/SO_SNDTIMEO)
 * is recorded in dbc->last_io_timed_out so callers can report
 * HYT00 instead of a generic connection loss. */
static int io_timed_out(void) {
#if defined(_WIN32)
    return WSAGetLastError() == WSAETIMEDOUT;
#else
    return errno == EAGAIN || errno == EWOULDBLOCK || errno == ETIMEDOUT;
#endif
}

static int sock_send_all(VzDbc *dbc, const unsigned char *data,
                         size_t len) {
    size_t sent = 0;
    while (sent < len) {
#if VZ_HAVE_TLS
        if (dbc->ssl != NULL) {
            int chunk = (int)((len - sent) > 0x40000000u
                                  ? 0x40000000u : (len - sent));
            int n = SSL_write(dbc->ssl, data + sent, chunk);
            if (n <= 0) {
                int e = SSL_get_error(dbc->ssl, n);
                if (e == SSL_ERROR_WANT_READ ||
                    e == SSL_ERROR_WANT_WRITE) {
                    if (io_timed_out()) {
                        dbc->last_io_timed_out = 1;
                        return 0;
                    }
                    continue;
                }
                if (io_timed_out()) dbc->last_io_timed_out = 1;
                return 0;
            }
            sent += (size_t)n;
            continue;
        }
#endif
#if defined(_WIN32)
        {
            int n = send(dbc->sock, (const char *)data + sent,
                         (int)(len - sent > 0x40000000u ? 0x40000000u
                                                        : len - sent), 0);
            if (n == SOCKET_ERROR) {
                if (io_timed_out()) dbc->last_io_timed_out = 1;
                return 0;
            }
            if (n == 0) return 0;
            sent += (size_t)n;
        }
#else
        {
            ssize_t n = send(dbc->sock, data + sent, len - sent,
                             MSG_NOSIGNAL);
            if (n < 0) {
                if (errno == EINTR) continue;
                if (io_timed_out()) dbc->last_io_timed_out = 1;
                return 0;
            }
            if (n == 0) return 0;
            sent += (size_t)n;
        }
#endif
    }
    return 1;
}

static int sock_recv_all(VzDbc *dbc, unsigned char *data, size_t len) {
    size_t got = 0;
    while (got < len) {
#if VZ_HAVE_TLS
        if (dbc->ssl != NULL) {
            int chunk = (int)((len - got) > 0x40000000u
                                  ? 0x40000000u : (len - got));
            int n = SSL_read(dbc->ssl, data + got, chunk);
            if (n <= 0) {
                int e = SSL_get_error(dbc->ssl, n);
                if (e == SSL_ERROR_WANT_READ ||
                    e == SSL_ERROR_WANT_WRITE) {
                    if (io_timed_out()) {
                        dbc->last_io_timed_out = 1;
                        return 0;
                    }
                    continue;
                }
                if (io_timed_out()) dbc->last_io_timed_out = 1;
                return 0;
            }
            got += (size_t)n;
            continue;
        }
#endif
#if defined(_WIN32)
        {
            int n = recv(dbc->sock, (char *)data + got,
                         (int)(len - got > 0x40000000u ? 0x40000000u
                                                       : len - got), 0);
            if (n == SOCKET_ERROR || n == 0) {
                if (n == SOCKET_ERROR && io_timed_out())
                    dbc->last_io_timed_out = 1;
                return 0;
            }
            got += (size_t)n;
        }
#else
        {
            ssize_t n = recv(dbc->sock, data + got, len - got, 0);
            if (n < 0) {
                if (errno == EINTR) continue;
                if (io_timed_out()) dbc->last_io_timed_out = 1;
                return 0;
            }
            if (n == 0) return 0;
            got += (size_t)n;
        }
#endif
    }
    return 1;
}

/* Free TLS state (optionally with a graceful close_notify first).
 * The socket itself is closed by the caller. */
static void dbc_tls_teardown(VzDbc *dbc, int graceful) {
#if VZ_HAVE_TLS
    if (dbc->ssl != NULL) {
        if (graceful) (void)SSL_shutdown(dbc->ssl);
        SSL_free(dbc->ssl);
        dbc->ssl = NULL;
    }
    if (dbc->ssl_ctx != NULL) {
        SSL_CTX_free(dbc->ssl_ctx);
        dbc->ssl_ctx = NULL;
    }
#else
    (void)dbc;
    (void)graceful;
#endif
    dbc->tls_active = 0;
}

static int vz_send_frame(VzDbc *dbc, unsigned type, const VzBuf *payload) {
    unsigned char header[12];
    unsigned char crc_bytes[4];
    uint32_t table[256];
    uint32_t crc;
    memcpy(header, "EVP1", 4);
    header[4] = 1; /* frame version */
    header[5] = (unsigned char)type;
    header[6] = 0; /* flags */
    header[7] = 0; /* reserved */
    header[8] = (unsigned char)(payload->len >> 24);
    header[9] = (unsigned char)(payload->len >> 16);
    header[10] = (unsigned char)(payload->len >> 8);
    header[11] = (unsigned char)payload->len;
    crc32_table(table);
    crc = crc32_update(table, 0, header, 12);
    if (payload->len) crc = crc32_update(table, crc, payload->data,
                                         payload->len);
    crc_bytes[0] = (unsigned char)(crc >> 24);
    crc_bytes[1] = (unsigned char)(crc >> 16);
    crc_bytes[2] = (unsigned char)(crc >> 8);
    crc_bytes[3] = (unsigned char)crc;
    if (!sock_send_all(dbc, header, 12)) return 0;
    if (payload->len && !sock_send_all(dbc, payload->data,
                                       payload->len))
        return 0;
    return sock_send_all(dbc, crc_bytes, 4);
}

/* Receive one frame. On success *payload_out is malloc'd (may be NULL
 * for an empty payload). Returns 1 on success. */
static int vz_recv_frame(VzDbc *dbc, unsigned *type_out,
                         unsigned char **payload_out, size_t *len_out) {
    unsigned char header[12];
    unsigned char crc_bytes[4];
    uint32_t payload_len, want_crc, crc;
    uint32_t table[256];
    unsigned char *payload = NULL;
    *payload_out = NULL;
    *len_out = 0;
    if (!sock_recv_all(dbc, header, 12)) return 0;
    if (memcmp(header, "EVP1", 4) != 0 || header[4] != 1 ||
        header[7] != 0)
        return 0;
    payload_len = ((uint32_t)header[8] << 24) | ((uint32_t)header[9] << 16) |
                  ((uint32_t)header[10] << 8) | (uint32_t)header[11];
    if (payload_len > VZ_MAX_FRAME) return 0;
    if (payload_len > 0) {
        payload = (unsigned char *)malloc(payload_len);
        if (payload == NULL) return 0;
        if (!sock_recv_all(dbc, payload, payload_len)) {
            free(payload);
            return 0;
        }
    }
    if (!sock_recv_all(dbc, crc_bytes, 4)) {
        free(payload);
        return 0;
    }
    want_crc = ((uint32_t)crc_bytes[0] << 24) |
               ((uint32_t)crc_bytes[1] << 16) |
               ((uint32_t)crc_bytes[2] << 8) | (uint32_t)crc_bytes[3];
    crc32_table(table);
    crc = crc32_update(table, 0, header, 12);
    if (payload_len) crc = crc32_update(table, crc, payload, payload_len);
    if (crc != want_crc) {
        free(payload);
        return 0;
    }
    *type_out = header[5];
    *payload_out = payload;
    *len_out = payload_len;
    return 1;
}

/* A server ERROR frame decoded. */
typedef struct VzServerError {
    uint32_t code;
    char *message;
    int fatal;
} VzServerError;

static int parse_error_frame(const unsigned char *payload, size_t len,
                             VzServerError *err) {
    VzReader r;
    r.data = payload;
    r.len = len;
    r.pos = 0;
    r.error = 0;
    err->code = rd_u32be(&r);
    err->message = rd_string(&r);
    err->fatal = rd_u8(&r) ? 1 : 0;
    if (r.error || err->message == NULL) {
        free(err->message);
        err->code = 1012;
        err->message = vz_strdup("malformed ERROR frame from server");
        err->fatal = 1;
        return err->message != NULL;
    }
    return 1;
}

/* Mark the connection dead after a transport failure. Caller holds
 * the connection lock. */
static void dbc_mark_dead(VzDbc *dbc) {
    dbc_tls_teardown(dbc, 0);
    if (dbc->sock != VZ_INVALID_SOCKET) {
        vz_close_socket(dbc->sock);
        dbc->sock = VZ_INVALID_SOCKET;
    }
    dbc->connected = 0;
    dbc->in_transaction = 0;
}

/* Send a request frame and read frames until a non-streaming reply.
 * Used for HELLO/AUTH/PREPARE/BEGIN/COMMIT/ROLLBACK/PING/BYE.
 * Returns: 1 = reply of expected type in payload_out, 0 = server
 * ERROR (err filled), -1 = transport failure. */
static int vz_request(VzDbc *dbc, unsigned type, const VzBuf *payload,
                      unsigned expect, unsigned char **payload_out,
                      size_t *len_out, VzServerError *err) {
    unsigned rtype;
    *payload_out = NULL;
    *len_out = 0;
    err->code = 0;
    err->message = NULL;
    err->fatal = 0;
    if (!vz_send_frame(dbc, type, payload)) {
        dbc_mark_dead(dbc);
        return -1;
    }
    if (!vz_recv_frame(dbc, &rtype, payload_out, len_out)) {
        dbc_mark_dead(dbc);
        return -1;
    }
    if (rtype == MSG_ERROR) {
        parse_error_frame(*payload_out, *len_out, err);
        free(*payload_out);
        *payload_out = NULL;
        *len_out = 0;
        if (err->fatal) dbc_mark_dead(dbc);
        return 0;
    }
    if (rtype != expect) {
        free(*payload_out);
        *payload_out = NULL;
        *len_out = 0;
        return -1;
    }
    return 1;
}

/* Run QUERY/EXECUTE and materialise the result stream.
 * Returns 1 ok, 0 server error, -1 transport failure, -2 OOM. */
static int vz_run_query(VzDbc *dbc, unsigned type, const VzBuf *payload,
                        VzResult *result, VzServerError *err) {
    unsigned rtype;
    unsigned char *frame = NULL;
    size_t frame_len = 0;
    err->code = 0;
    err->message = NULL;
    err->fatal = 0;
    result_clear(result);
    if (!vz_send_frame(dbc, type, payload)) {
        dbc_mark_dead(dbc);
        return -1;
    }
    for (;;) {
        VzReader r;
        if (!vz_recv_frame(dbc, &rtype, &frame, &frame_len)) {
            result_clear(result);
            dbc_mark_dead(dbc);
            return -1;
        }
        r.data = frame;
        r.len = frame_len;
        r.pos = 0;
        r.error = 0;
        if (rtype == MSG_ERROR) {
            parse_error_frame(frame, frame_len, err);
            free(frame);
            result_clear(result);
            if (err->fatal) dbc_mark_dead(dbc);
            return 0;
        }
        if (rtype == MSG_RESULT_BEGIN) {
            uint32_t ncols = rd_u32be(&r);
            uint32_t i;
            if (r.error || ncols > 100000u) goto proto_fail;
            result->cols = (VzColumn *)calloc(ncols ? ncols : 1,
                                               sizeof(VzColumn));
            if (result->cols == NULL) goto oom_fail;
            result->n_cols = ncols;
            for (i = 0; i < ncols; i++) {
                result->cols[i].name = rd_string(&r);
                if (result->cols[i].name == NULL) goto proto_fail;
                result->cols[i].sql_type = SQL_VARCHAR;
                result->cols[i].nullable = SQL_NULLABLE_UNKNOWN;
                result->cols[i].type_name = vz_strdup("VARCHAR");
                if (result->cols[i].type_name == NULL) goto oom_fail;
            }
        } else if (rtype == MSG_ROW_BATCH) {
            uint32_t nrows = rd_u32be(&r);
            uint32_t i;
            if (r.error) goto proto_fail;
            for (i = 0; i < nrows; i++) {
                uint32_t nvals = rd_u32be(&r);
                uint32_t j;
                VzValue *row;
                if (r.error || nvals != result->n_cols) goto proto_fail;
                row = (VzValue *)calloc(nvals ? nvals : 1, sizeof(VzValue));
                if (row == NULL) goto oom_fail;
                for (j = 0; j < nvals; j++) value_init(&row[j]);
                for (j = 0; j < nvals; j++) {
                    if (!value_decode_wire(&r, &row[j])) {
                        uint32_t k;
                        for (k = 0; k < nvals; k++) value_clear(&row[k]);
                        free(row);
                        goto proto_fail;
                    }
                }
                if (!result_add_row(result, row)) {
                    uint32_t k;
                    for (k = 0; k < nvals; k++) value_clear(&row[k]);
                    free(row);
                    goto oom_fail;
                }
            }
        } else if (rtype == MSG_RESULT_END) {
            result->rows_affected = rd_u64be(&r);
            result->message = rd_string(&r);
            (void)rd_u64be(&r); /* total rows (we counted them) */
            if (r.error) goto proto_fail;
            free(frame);
            return 1;
        } else {
            goto proto_fail;
        }
        free(frame);
        frame = NULL;
    }
proto_fail:
    free(frame);
    result_clear(result);
    dbc_mark_dead(dbc);
    return -1;
oom_fail:
    free(frame);
    result_clear(result);
    /* The stream is still in flight; the connection cannot be reused
     * safely because unread frames would desynchronise it. */
    dbc_mark_dead(dbc);
    return -2;
}

/* ------------------------------------------------------------------ */
/* Column metadata                                                     */
/* ------------------------------------------------------------------ */

static void column_set_type(VzColumn *c, SQLSMALLINT sql_type,
                            const char *type_name, SQLULEN size,
                            SQLSMALLINT scale, SQLLEN display,
                            SQLLEN octet, SQLSMALLINT radix) {
    free(c->type_name);
    c->type_name = vz_strdup(type_name);
    c->sql_type = sql_type;
    c->column_size = size;
    c->decimal_digits = scale;
    c->display_size = display;
    c->octet_length = octet;
    c->num_prec_radix = radix;
}

/* Infer metadata from the first non-NULL value in the column (the
 * result is fully materialised, so this is exact for this result). */
static void infer_column_types(VzResult *r) {
    size_t col, row;
    for (col = 0; col < r->n_cols; col++) {
        VzColumn *c = &r->cols[col];
        const VzValue *sample = NULL;
        size_t max_text = 0, max_bin = 0;
        for (row = 0; row < r->n_rows; row++) {
            const VzValue *v = &r->rows[row][col];
            if (v->tag == VZ_NULL) continue;
            if (sample == NULL) sample = v;
            if (v->text_len > max_text) max_text = v->text_len;
            if (v->bin_len > max_bin) max_bin = v->bin_len;
        }
        if (sample == NULL) {
            column_set_type(c, SQL_VARCHAR, "VARCHAR", 0, 0, 0, 0, 0);
            continue;
        }
        switch (sample->tag) {
            case VZ_BOOL:
                column_set_type(c, SQL_BIT, "BOOLEAN", 1, 0, 1, 1, 0);
                break;
            case VZ_INT16:
                column_set_type(c, SQL_SMALLINT, "SMALLINT", 5, 0, 6, 2, 10);
                break;
            case VZ_INT32:
                column_set_type(c, SQL_INTEGER, "INT", 10, 0, 11, 4, 10);
                break;
            case VZ_INT64:
                column_set_type(c, SQL_BIGINT, "BIGINT", 19, 0, 20, 8, 10);
                break;
            case VZ_UINT64:
                column_set_type(c, SQL_BIGINT, "UBIGINT", 20, 0, 20, 8, 10);
                c->unsigned_attr = 1;
                break;
            case VZ_FLOAT32:
                column_set_type(c, SQL_REAL, "REAL", 7, 0, 13, 4, 2);
                break;
            case VZ_FLOAT64:
                column_set_type(c, SQL_DOUBLE, "DOUBLE", 15, 0, 22, 8, 2);
                break;
            case VZ_DECIMAL: {
                /* Precision unknown from values alone; report the
                 * widest observed integer part + scale, at least the
                 * sample's own digits. */
                SQLULEN prec = 38;
                column_set_type(c, SQL_DECIMAL, "DECIMAL", prec,
                                (SQLSMALLINT)sample->scale,
                                (SQLLEN)prec + 2, 16, 10);
                c->fixed_prec_scale = 1;
                break;
            }
            case VZ_MONEY: {
                char name[24];
                snprintf(name, sizeof(name), "MONEY(%s)", sample->currency);
                column_set_type(c, SQL_DECIMAL, name, 19, 2, 24, 16, 10);
                c->money = 1;
                c->fixed_prec_scale = 1;
                break;
            }
            case VZ_PERCENTAGE:
                column_set_type(c, SQL_DECIMAL, "PERCENTAGE", 12, 2, 14,
                                8, 10);
                c->fixed_prec_scale = 1;
                break;
            case VZ_BINARY:
                column_set_type(c, SQL_VARBINARY, "BINARY",
                                max_bin ? max_bin : 1, 0,
                                (SQLLEN)(max_bin * 2),
                                (SQLLEN)(max_bin ? max_bin : 1), 0);
                break;
            case VZ_UUID:
                column_set_type(c, SQL_GUID, "UUID", 36, 0, 36, 16, 0);
                break;
            case VZ_DATE:
                column_set_type(c, SQL_TYPE_DATE, "DATE", 10, 0, 10, 6, 0);
                break;
            case VZ_TIME:
                column_set_type(c, SQL_TYPE_TIME, "TIME", 15, 6, 15, 6, 0);
                break;
            case VZ_TIMESTAMP:
                column_set_type(c, SQL_TYPE_TIMESTAMP, "TIMESTAMP", 26, 6,
                                26, 16, 0);
                break;
            case VZ_TIMESTAMPTZ:
                column_set_type(c, SQL_TYPE_TIMESTAMP, "TIMESTAMPTZ", 32, 6,
                                32, 16, 0);
                break;
            case VZ_JSON:
                column_set_type(c, SQL_LONGVARCHAR, "JSON",
                                max_text ? max_text : 1, 0,
                                (SQLLEN)(max_text ? max_text : 1),
                                (SQLLEN)(max_text ? max_text : 1), 0);
                c->case_sensitive = 1;
                break;
            case VZ_EMAIL:
                column_set_type(c, SQL_VARCHAR, "EMAIL",
                                max_text ? max_text : 1, 0,
                                (SQLLEN)(max_text ? max_text : 1),
                                (SQLLEN)(max_text ? max_text : 1), 0);
                c->case_sensitive = 1;
                break;
            case VZ_PHONE:
                column_set_type(c, SQL_VARCHAR, "PHONE",
                                max_text ? max_text : 1, 0,
                                (SQLLEN)(max_text ? max_text : 1),
                                (SQLLEN)(max_text ? max_text : 1), 0);
                break;
            case VZ_ENUM:
                column_set_type(c, SQL_VARCHAR, "ENUM",
                                max_text ? max_text : 1, 0,
                                (SQLLEN)(max_text ? max_text : 1),
                                (SQLLEN)(max_text ? max_text : 1), 0);
                c->case_sensitive = 1;
                break;
            case VZ_GEO:
                column_set_type(c, SQL_VARCHAR, "GEO", 48, 0, 48, 48, 0);
                break;
            case VZ_ARRAY:
                column_set_type(c, SQL_LONGVARCHAR, "ARRAY", 0, 0, 0, 0, 0);
                c->case_sensitive = 1;
                break;
            case VZ_INTERVAL:
                column_set_type(c, SQL_VARCHAR, "INTERVAL", 64, 0, 64, 64, 0);
                break;
            case VZ_LENGTH:
                column_set_type(c, SQL_VARCHAR, "LENGTH", 48, 0, 48, 48, 0);
                break;
            case VZ_WEIGHT:
                column_set_type(c, SQL_VARCHAR, "WEIGHT", 48, 0, 48, 48, 0);
                break;
            case VZ_TEMPERATURE:
                column_set_type(c, SQL_VARCHAR, "TEMPERATURE", 48, 0, 48,
                                48, 0);
                break;
            case VZ_DURATION:
                column_set_type(c, SQL_VARCHAR, "DURATION", 48, 0, 48, 48, 0);
                break;
            case VZ_TEXT:
            default:
                column_set_type(c, SQL_VARCHAR, "TEXT",
                                max_text ? max_text : 1, 0,
                                (SQLLEN)(max_text ? max_text : 1),
                                (SQLLEN)(max_text ? max_text : 1), 0);
                c->case_sensitive = 1;
                break;
        }
    }
}

/* Parse a declared type string from DESCRIBE (SqlType::display form:
 * BOOLEAN, SMALLINT, INT, BIGINT, UBIGINT, DOUBLE, DECIMAL(p,s), TEXT,
 * BINARY, UUID, JSON, DATE, TIME, TIMESTAMP, MONEY(USD), PERCENTAGE,
 * EMAIL, PHONE, GEO, REAL, VARCHAR(n), <inner>[], ENUM('a','b'),
 * INTERVAL, TIMESTAMPTZ, LENGTH(unit), ...) into column metadata. */
static void column_from_declared_type(VzColumn *c, const char *decl) {
    char base[64];
    size_t i = 0;
    long arg1 = -1, arg2 = -1;
    const char *p;
    while (decl[i] && decl[i] != '(' && decl[i] != '[' && i < sizeof(base) - 1) {
        base[i] = decl[i];
        i++;
    }
    base[i] = '\0';
    p = decl + i;
    if (*p == '(') {
        char *end = NULL;
        arg1 = strtol(p + 1, &end, 10);
        if (end != p + 1 && *end == ',')
            arg2 = strtol(end + 1, NULL, 10);
        if (end == p + 1) arg1 = -1;
    }
    /* Arrays: "<inner>[]" */
    if (strstr(decl, "[]") != NULL) {
        column_set_type(c, SQL_LONGVARCHAR, decl, 0, 0, 0, 0, 0);
        c->case_sensitive = 1;
        return;
    }
    if (strcmp(base, "BOOLEAN") == 0)
        column_set_type(c, SQL_BIT, decl, 1, 0, 1, 1, 0);
    else if (strcmp(base, "SMALLINT") == 0)
        column_set_type(c, SQL_SMALLINT, decl, 5, 0, 6, 2, 10);
    else if (strcmp(base, "INT") == 0)
        column_set_type(c, SQL_INTEGER, decl, 10, 0, 11, 4, 10);
    else if (strcmp(base, "BIGINT") == 0)
        column_set_type(c, SQL_BIGINT, decl, 19, 0, 20, 8, 10);
    else if (strcmp(base, "UBIGINT") == 0) {
        column_set_type(c, SQL_BIGINT, decl, 20, 0, 20, 8, 10);
        c->unsigned_attr = 1;
    } else if (strcmp(base, "DOUBLE") == 0)
        column_set_type(c, SQL_DOUBLE, decl, 15, 0, 22, 8, 2);
    else if (strcmp(base, "REAL") == 0)
        column_set_type(c, SQL_REAL, decl, 7, 0, 13, 4, 2);
    else if (strcmp(base, "DECIMAL") == 0) {
        SQLULEN prec = arg1 > 0 ? (SQLULEN)arg1 : 38;
        SQLSMALLINT scale = arg2 >= 0 ? (SQLSMALLINT)arg2 : 0;
        column_set_type(c, SQL_DECIMAL, decl, prec, scale,
                        (SQLLEN)prec + 2, 16, 10);
        c->fixed_prec_scale = 1;
    } else if (strcmp(base, "MONEY") == 0) {
        column_set_type(c, SQL_DECIMAL, decl, 19, 2, 24, 16, 10);
        c->money = 1;
        c->fixed_prec_scale = 1;
    } else if (strcmp(base, "PERCENTAGE") == 0) {
        column_set_type(c, SQL_DECIMAL, decl, 12, 2, 14, 8, 10);
        c->fixed_prec_scale = 1;
    } else if (strcmp(base, "TEXT") == 0) {
        column_set_type(c, SQL_LONGVARCHAR, decl, 0, 0, 0, 0, 0);
        c->case_sensitive = 1;
    } else if (strcmp(base, "VARCHAR") == 0) {
        SQLULEN n = arg1 > 0 ? (SQLULEN)arg1 : 0;
        column_set_type(c, SQL_VARCHAR, decl, n, 0, (SQLLEN)n, (SQLLEN)n, 0);
        c->case_sensitive = 1;
    } else if (strcmp(base, "BINARY") == 0)
        column_set_type(c, SQL_LONGVARBINARY, decl, 0, 0, 0, 0, 0);
    else if (strcmp(base, "UUID") == 0)
        column_set_type(c, SQL_GUID, decl, 36, 0, 36, 16, 0);
    else if (strcmp(base, "JSON") == 0) {
        column_set_type(c, SQL_LONGVARCHAR, decl, 0, 0, 0, 0, 0);
        c->case_sensitive = 1;
    } else if (strcmp(base, "DATE") == 0)
        column_set_type(c, SQL_TYPE_DATE, decl, 10, 0, 10, 6, 0);
    else if (strcmp(base, "TIME") == 0)
        column_set_type(c, SQL_TYPE_TIME, decl, 15, 6, 15, 6, 0);
    else if (strcmp(base, "TIMESTAMP") == 0)
        column_set_type(c, SQL_TYPE_TIMESTAMP, decl, 26, 6, 26, 16, 0);
    else if (strcmp(base, "TIMESTAMPTZ") == 0)
        column_set_type(c, SQL_TYPE_TIMESTAMP, decl, 32, 6, 32, 16, 0);
    else if (strcmp(base, "EMAIL") == 0 || strcmp(base, "PHONE") == 0 ||
             strcmp(base, "ENUM") == 0) {
        column_set_type(c, SQL_VARCHAR, decl, 0, 0, 0, 0, 0);
        c->case_sensitive = 1;
    } else {
        /* GEO, INTERVAL, LENGTH/WEIGHT/TEMPERATURE/DURATION, unknown:
         * exposed as character data with the declared type name. */
        column_set_type(c, SQL_VARCHAR, decl, 0, 0, 0, 0, 0);
    }
}

/* Helpers to build synthetic (catalog) result sets. */
static VzValue make_text_value(const char *s) {
    VzValue v;
    value_init(&v);
    if (s == NULL) {
        v.tag = VZ_NULL;
        return v;
    }
    v.tag = VZ_TEXT;
    v.text = vz_strdup(s);
    v.text_len = strlen(s);
    return v;
}

static VzValue make_int_value(int64_t x, int tag) {
    VzValue v;
    value_init(&v);
    v.tag = tag;
    v.i64 = x;
    return v;
}

static VzValue make_null_value(void) {
    VzValue v;
    value_init(&v);
    v.tag = VZ_NULL;
    return v;
}

static int result_set_columns(VzResult *r, const char *const *names,
                              const SQLSMALLINT *types, size_t n) {
    size_t i;
    result_clear(r);
    r->cols = (VzColumn *)calloc(n ? n : 1, sizeof(VzColumn));
    if (r->cols == NULL) return 0;
    r->n_cols = n;
    for (i = 0; i < n; i++) {
        VzColumn *c = &r->cols[i];
        c->name = vz_strdup(names[i]);
        c->nullable = SQL_NULLABLE;
        switch (types[i]) {
            case SQL_VARCHAR:
                column_set_type(c, SQL_VARCHAR, "VARCHAR", 128, 0, 128,
                                128, 0);
                c->case_sensitive = 1;
                break;
            case SQL_SMALLINT:
                column_set_type(c, SQL_SMALLINT, "SMALLINT", 5, 0, 6, 2, 10);
                break;
            case SQL_INTEGER:
                column_set_type(c, SQL_INTEGER, "INT", 10, 0, 11, 4, 10);
                break;
            case SQL_BIGINT:
                column_set_type(c, SQL_BIGINT, "BIGINT", 19, 0, 20, 8, 10);
                break;
            default:
                column_set_type(c, types[i], "VARCHAR", 128, 0, 128, 128, 0);
                break;
        }
        if (c->name == NULL || c->type_name == NULL) return 0;
    }
    return 1;
}

/* SQL pattern match (% and _, backslash escape), ASCII
 * case-insensitive. NULL pattern matches everything. */
static int pattern_match(const char *pattern, const char *value) {
    if (pattern == NULL) return 1;
    if (value == NULL) value = "";
    while (*pattern) {
        if (*pattern == '%') {
            const char *rest = pattern + 1;
            const char *v;
            if (*rest == '\0') return 1;
            for (v = value;; v++) {
                if (pattern_match(rest, v)) return 1;
                if (*v == '\0') return 0;
            }
        } else if (*pattern == '_') {
            if (*value == '\0') return 0;
            pattern++;
            value++;
        } else {
            char pc = *pattern;
            if (pc == '\\' && pattern[1] != '\0') {
                pattern++;
                pc = *pattern;
            }
            if (tolower((unsigned char)pc) !=
                tolower((unsigned char)*value))
                return 0;
            pattern++;
            value++;
        }
    }
    return *value == '\0';
}

/* ------------------------------------------------------------------ */
/* Connection                                                          */
/* ------------------------------------------------------------------ */

typedef struct VzConnParams {
    char *host;
    int port;
    char *database;
    char *user;
    char *password;
    char *dsn;
    char *driver;
    char *sslmode;       /* disable|require|verify-ca|verify-full */
    char *sslca;         /* CA bundle PEM path (implies TLS) */
    char *sslcert;       /* client certificate PEM path (mTLS) */
    char *sslkey;        /* client key PEM path (mTLS) */
    char *sslservername; /* TLS server name / hostname to verify */
} VzConnParams;

static void conn_params_clear(VzConnParams *p) {
    free(p->host);
    free(p->database);
    free(p->user);
    free(p->password);
    free(p->dsn);
    free(p->driver);
    free(p->sslmode);
    free(p->sslca);
    free(p->sslcert);
    free(p->sslkey);
    free(p->sslservername);
    memset(p, 0, sizeof(*p));
}

static void conn_param_set(char **slot, const char *value, size_t len) {
    free(*slot);
    *slot = vz_strndup(value, len);
}

/* Parse "KEY=value;KEY={va;lue};..." connection strings. Recognised
 * keys: SERVER/HOST/ADDRESS/HOSTNAME, PORT, DATABASE/DB,
 * UID/USER/USERNAME, PWD/PASSWORD, DSN, DRIVER, and the TLS keys
 * SSLMODE, SSLCA/SSLROOTCERT/TLS_CA, SSLCERT/TLS_CERT,
 * SSLKEY/TLS_KEY, SSLSERVERNAME/TLS_SERVER_NAME. Unknown keys are
 * ignored (the driver manager may add its own). Returns 0 only on
 * allocation failure. */
static int parse_connection_string(const char *cs, VzConnParams *out) {
    const char *p = cs;
    memset(out, 0, sizeof(*out));
    out->port = 7654;
    if (cs == NULL) return 1;
    while (*p) {
        const char *key_start, *eq;
        char key[64];
        size_t key_len;
        VzBuf value;
        while (*p == ';' || *p == ' ' || *p == '\t') p++;
        if (*p == '\0') break;
        key_start = p;
        eq = strchr(p, '=');
        if (eq == NULL) break; /* trailing junk without '=' */
        key_len = (size_t)(eq - key_start);
        while (key_len > 0 &&
               (key_start[key_len - 1] == ' ' || key_start[key_len - 1] == '\t'))
            key_len--;
        if (key_len >= sizeof(key)) key_len = sizeof(key) - 1;
        memcpy(key, key_start, key_len);
        key[key_len] = '\0';
        p = eq + 1;
        while (*p == ' ' || *p == '\t') p++;
        buf_init(&value);
        if (*p == '{') {
            p++;
            while (*p) {
                if (*p == '}') {
                    if (p[1] == '}') { buf_u8(&value, '}'); p += 2; }
                    else { p++; break; }
                } else {
                    buf_u8(&value, (unsigned char)*p);
                    p++;
                }
            }
            while (*p && *p != ';') p++;
        } else {
            const char *start = p;
            size_t len;
            while (*p && *p != ';') p++;
            len = (size_t)(p - start);
            while (len > 0 && (start[len - 1] == ' ' ||
                               start[len - 1] == '\t'))
                len--;
            buf_put(&value, start, len);
        }
        buf_u8(&value, 0);
        if (value.oom) {
            buf_free(&value);
            return 0;
        }
        {
            const char *v = (const char *)value.data;
            size_t vlen = strlen(v);
            if (vz_strcasecmp(key, "SERVER") == 0 ||
                vz_strcasecmp(key, "HOST") == 0 ||
                vz_strcasecmp(key, "ADDRESS") == 0 ||
                vz_strcasecmp(key, "HOSTNAME") == 0) {
                /* Allow host:port in SERVER. */
                const char *colon = strrchr(v, ':');
                if (colon != NULL && colon != v &&
                    strchr(v, ']') == NULL) {
                    char *end = NULL;
                    long port = strtol(colon + 1, &end, 10);
                    if (end != colon + 1 && *end == '\0' &&
                        port > 0 && port <= 65535) {
                        conn_param_set(&out->host, v,
                                       (size_t)(colon - v));
                        out->port = (int)port;
                    } else {
                        conn_param_set(&out->host, v, vlen);
                    }
                } else {
                    conn_param_set(&out->host, v, vlen);
                }
            } else if (vz_strcasecmp(key, "PORT") == 0) {
                long port = strtol(v, NULL, 10);
                if (port > 0 && port <= 65535) out->port = (int)port;
            } else if (vz_strcasecmp(key, "DATABASE") == 0 ||
                       vz_strcasecmp(key, "DB") == 0) {
                conn_param_set(&out->database, v, vlen);
            } else if (vz_strcasecmp(key, "UID") == 0 ||
                       vz_strcasecmp(key, "USER") == 0 ||
                       vz_strcasecmp(key, "USERNAME") == 0) {
                conn_param_set(&out->user, v, vlen);
            } else if (vz_strcasecmp(key, "PWD") == 0 ||
                       vz_strcasecmp(key, "PASSWORD") == 0) {
                conn_param_set(&out->password, v, vlen);
            } else if (vz_strcasecmp(key, "DSN") == 0) {
                conn_param_set(&out->dsn, v, vlen);
            } else if (vz_strcasecmp(key, "DRIVER") == 0) {
                conn_param_set(&out->driver, v, vlen);
            } else if (vz_strcasecmp(key, "SSLMODE") == 0 ||
                       vz_strcasecmp(key, "TLS_MODE") == 0) {
                conn_param_set(&out->sslmode, v, vlen);
            } else if (vz_strcasecmp(key, "SSLCA") == 0 ||
                       vz_strcasecmp(key, "SSLROOTCERT") == 0 ||
                       vz_strcasecmp(key, "TLS_CA") == 0 ||
                       vz_strcasecmp(key, "CA") == 0) {
                conn_param_set(&out->sslca, v, vlen);
            } else if (vz_strcasecmp(key, "SSLCERT") == 0 ||
                       vz_strcasecmp(key, "TLS_CERT") == 0) {
                conn_param_set(&out->sslcert, v, vlen);
            } else if (vz_strcasecmp(key, "SSLKEY") == 0 ||
                       vz_strcasecmp(key, "TLS_KEY") == 0) {
                conn_param_set(&out->sslkey, v, vlen);
            } else if (vz_strcasecmp(key, "SSLSERVERNAME") == 0 ||
                       vz_strcasecmp(key, "TLS_SERVER_NAME") == 0 ||
                       vz_strcasecmp(key, "SSLSERVER") == 0) {
                conn_param_set(&out->sslservername, v, vlen);
            }
            /* Unknown keys: ignored on purpose. */
        }
        buf_free(&value);
        if (*p == ';') p++;
    }
    return 1;
}

static void set_socket_timeouts(vz_socket sock, int seconds) {
    if (seconds < 0) seconds = 0; /* 0 clears any previous timeout */
#if defined(_WIN32)
    DWORD ms = (DWORD)seconds * 1000;
    setsockopt(sock, SOL_SOCKET, SO_RCVTIMEO, (const char *)&ms,
               sizeof(ms));
    setsockopt(sock, SOL_SOCKET, SO_SNDTIMEO, (const char *)&ms,
               sizeof(ms));
#else
    struct timeval tv;
    tv.tv_sec = seconds;
    tv.tv_usec = 0;
    setsockopt(sock, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
    setsockopt(sock, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof(tv));
#endif
}

static vz_socket tcp_connect(const char *host, int port, int timeout_secs,
                             char *errbuf, size_t errbuf_len) {
    struct addrinfo hints;
    struct addrinfo *res = NULL, *ai;
    char port_str[16];
    vz_socket sock = VZ_INVALID_SOCKET;
    int gai;
    memset(&hints, 0, sizeof(hints));
    hints.ai_family = AF_UNSPEC;
    hints.ai_socktype = SOCK_STREAM;
    snprintf(port_str, sizeof(port_str), "%d", port);
    gai = getaddrinfo(host, port_str, &hints, &res);
    if (gai != 0) {
        snprintf(errbuf, errbuf_len, "cannot resolve host '%s': %s",
                 host, gai_strerror(gai));
        return VZ_INVALID_SOCKET;
    }
    for (ai = res; ai != NULL; ai = ai->ai_next) {
        int one = 1;
        sock = socket(ai->ai_family, ai->ai_socktype, ai->ai_protocol);
        if (sock == VZ_INVALID_SOCKET) continue;
        set_socket_timeouts(sock, timeout_secs);
        if (connect(sock, ai->ai_addr, (socklen_t)ai->ai_addrlen) == 0) {
            setsockopt(sock, IPPROTO_TCP, TCP_NODELAY,
                       (const char *)&one, sizeof(one));
            break;
        }
        vz_close_socket(sock);
        sock = VZ_INVALID_SOCKET;
    }
    if (sock == VZ_INVALID_SOCKET) {
#if defined(_WIN32)
        snprintf(errbuf, errbuf_len, "cannot connect to %s:%d (Winsock error %d)",
                 host, port, WSAGetLastError());
#else
        snprintf(errbuf, errbuf_len, "cannot connect to %s:%d: %s",
                 host, port, strerror(errno));
#endif
    }
    freeaddrinfo(res);
    return sock;
}


/* Decide whether TLS is wanted and validate the SSLMODE value.
 * Returns 1 = TLS wanted (verify_hostname set), 0 = plaintext,
 * -1 = invalid/conflicting options (diag set). There is no
 * skip-verify mode: "require"/"verify-full" verify chain + host
 * name, "verify-ca" verifies the chain only. Setting SSLCA (or a
 * client cert/key) implies TLS, like tls_ca in the other SDKs. */
static int tls_wanted(VzDbc *dbc, const VzConnParams *params,
                      int *verify_hostname) {
    const char *mode = params->sslmode;
    int implied = (params->sslca && params->sslca[0]) ||
                  (params->sslcert && params->sslcert[0]) ||
                  (params->sslkey && params->sslkey[0]);
    *verify_hostname = 1;
    if (mode == NULL || mode[0] == '\0')
        return implied ? 1 : 0;
    if (vz_strcasecmp(mode, "disable") == 0 ||
        vz_strcasecmp(mode, "false") == 0 ||
        vz_strcasecmp(mode, "0") == 0 ||
        vz_strcasecmp(mode, "off") == 0) {
        if (implied) {
            diag_set(&dbc->diag, "08001", 0,
                     "SSLMODE=disable conflicts with SSLCA/SSLCERT/"
                     "SSLKEY; refusing to silently use plaintext");
            return -1;
        }
        return 0;
    }
    if (vz_strcasecmp(mode, "require") == 0 ||
        vz_strcasecmp(mode, "verify-full") == 0 ||
        vz_strcasecmp(mode, "verify_full") == 0 ||
        vz_strcasecmp(mode, "true") == 0 ||
        vz_strcasecmp(mode, "1") == 0 ||
        vz_strcasecmp(mode, "on") == 0)
        return 1;
    if (vz_strcasecmp(mode, "verify-ca") == 0 ||
        vz_strcasecmp(mode, "verify_ca") == 0) {
        *verify_hostname = 0;
        return 1;
    }
    diag_set(&dbc->diag, "08001", 0,
             "invalid SSLMODE '%s' (expected disable, require, "
             "verify-ca or verify-full; there is no skip-verify mode)",
             mode);
    return -1;
}

/* Implicit TLS handshake on the already-connected socket, before
 * HELLO — the same contract as the other VZP/1 SDKs (tls_ca). The
 * certificate chain is always verified (against SSLCA when given,
 * else the system trust store) and the host name is verified
 * against SSLSERVERNAME or the connect host, except in explicit
 * SSLMODE=verify-ca. Returns SQL_SUCCESS or SQL_ERROR (diag set);
 * on failure the caller closes the socket. */
static SQLRETURN dbc_tls_handshake(VzDbc *dbc,
                                   const VzConnParams *params,
                                   int verify_hostname) {
#if VZ_HAVE_TLS
    const char *server_name = (params->sslservername &&
                               params->sslservername[0])
                                  ? params->sslservername
                                  : params->host;
    char errbuf[256];
    long verify_result;
    dbc->ssl_ctx = SSL_CTX_new(TLS_client_method());
    if (dbc->ssl_ctx == NULL) {
        diag_set(&dbc->diag, "08001", 0, "TLS: cannot create context");
        return SQL_ERROR;
    }
    SSL_CTX_set_min_proto_version(dbc->ssl_ctx, TLS1_2_VERSION);
    SSL_CTX_set_verify(dbc->ssl_ctx, SSL_VERIFY_PEER, NULL);
    if (params->sslca && params->sslca[0]) {
        if (SSL_CTX_load_verify_locations(dbc->ssl_ctx, params->sslca,
                                          NULL) != 1) {
            ERR_error_string_n(ERR_get_error(), errbuf, sizeof(errbuf));
            diag_set(&dbc->diag, "08001", 0,
                     "TLS: cannot load CA bundle '%s': %s",
                     params->sslca, errbuf);
            return SQL_ERROR;
        }
    } else if (SSL_CTX_set_default_verify_paths(dbc->ssl_ctx) != 1) {
        diag_set(&dbc->diag, "08001", 0,
                 "TLS: cannot load the system trust store; "
                 "set SSLCA to a CA bundle path");
        return SQL_ERROR;
    }
    if ((params->sslcert && params->sslcert[0]) ||
        (params->sslkey && params->sslkey[0])) {
        if (!params->sslcert || !params->sslcert[0] ||
            !params->sslkey || !params->sslkey[0]) {
            diag_set(&dbc->diag, "08001", 0,
                     "TLS: SSLCERT and SSLKEY must be given together");
            return SQL_ERROR;
        }
        if (SSL_CTX_use_certificate_chain_file(dbc->ssl_ctx,
                                               params->sslcert) != 1 ||
            SSL_CTX_use_PrivateKey_file(dbc->ssl_ctx, params->sslkey,
                                        SSL_FILETYPE_PEM) != 1 ||
            SSL_CTX_check_private_key(dbc->ssl_ctx) != 1) {
            ERR_error_string_n(ERR_get_error(), errbuf, sizeof(errbuf));
            diag_set(&dbc->diag, "08001", 0,
                     "TLS: cannot load client certificate/key: %s",
                     errbuf);
            return SQL_ERROR;
        }
    }
    dbc->ssl = SSL_new(dbc->ssl_ctx);
    if (dbc->ssl == NULL) {
        diag_set(&dbc->diag, "08001", 0, "TLS: cannot create session");
        return SQL_ERROR;
    }
    if (server_name && server_name[0])
        SSL_set_tlsext_host_name(dbc->ssl, server_name);
    if (verify_hostname && server_name && server_name[0]) {
        SSL_set_hostflags(dbc->ssl, 0);
        if (SSL_set1_host(dbc->ssl, server_name) != 1) {
            diag_set(&dbc->diag, "08001", 0,
                     "TLS: cannot set host name to verify");
            return SQL_ERROR;
        }
    }
    if (SSL_set_fd(dbc->ssl, dbc->sock) != 1) {
        diag_set(&dbc->diag, "08001", 0, "TLS: cannot bind socket");
        return SQL_ERROR;
    }
    if (SSL_connect(dbc->ssl) != 1) {
        unsigned long e = ERR_get_error();
        if (e != 0)
            ERR_error_string_n(e, errbuf, sizeof(errbuf));
        else
            snprintf(errbuf, sizeof(errbuf),
                     "handshake failed (is the server speaking TLS "
                     "on this port?)");
        diag_set(&dbc->diag, "08001", 0, "TLS handshake with %s:%d "
                 "failed: %s", dbc->host, dbc->port, errbuf);
        return SQL_ERROR;
    }
    verify_result = SSL_get_verify_result(dbc->ssl);
    if (verify_result != X509_V_OK) {
        diag_set(&dbc->diag, "08001", 0,
                 "TLS certificate verification failed for %s:%d: %s",
                 dbc->host, dbc->port,
                 X509_verify_cert_error_string(verify_result));
        return SQL_ERROR;
    }
    dbc->tls_active = 1;
    return SQL_SUCCESS;
#else
    (void)params;
    (void)verify_hostname;
    diag_set(&dbc->diag, "0A000", 0,
             "TLS was requested (SSLMODE/SSLCA) but this build of "
             "the VAZI ODBC driver has no OpenSSL support; rebuild "
             "with the OpenSSL headers installed. Refusing to fall "
             "back to plaintext");
    return SQL_ERROR;
#endif
}

/* HELLO (+ AUTH when the server requires it). Caller holds no lock;
 * dbc->sock must already be connected. Returns SQL_SUCCESS or
 * SQL_ERROR with dbc diag set. */
static SQLRETURN vz_handshake(VzDbc *dbc, const VzConnParams *params) {
    VzBuf payload;
    unsigned char *reply = NULL;
    size_t reply_len = 0;
    VzServerError err;
    int rc;
    int auth_required = 0;

    buf_init(&payload);
    buf_u16be(&payload, 1); /* min version */
    buf_u16be(&payload, 1); /* max version */
    buf_str(&payload, params->database ? params->database : "");
    buf_u8(&payload, 0);    /* no schema-revision pin */
    buf_str(&payload, "vazi-odbc");
    buf_str(&payload, "1.0.0");
    buf_u8(&payload, 0);    /* allow_retired = false */
    if (payload.oom) {
        buf_free(&payload);
        diag_set(&dbc->diag, "HY001", 0, "out of memory");
        return SQL_ERROR;
    }
    rc = vz_request(dbc, MSG_HELLO, &payload, MSG_HELLO_OK,
                    &reply, &reply_len, &err);
    buf_free(&payload);
    if (rc == -1) {
        diag_set(&dbc->diag, "08S01", 0,
                 "connection to %s:%d failed during HELLO handshake",
                 dbc->host, dbc->port);
        return SQL_ERROR;
    }
    if (rc == 0) {
        diag_set(&dbc->diag, sqlstate_for_vazi_code(err.code),
                 (SQLINTEGER)err.code, "%s", err.message);
        free(err.message);
        return SQL_ERROR;
    }
    {
        VzReader r;
        uint64_t opt;
        r.data = reply;
        r.len = reply_len;
        r.pos = 0;
        r.error = 0;
        (void)rd_u16be(&r); /* negotiated version */
        free(dbc->server_name);
        free(dbc->server_version);
        free(dbc->database_name);
        dbc->server_name = rd_string(&r);
        dbc->server_version = rd_string(&r);
        dbc->database_name = rd_string(&r);
        (void)rd_opt_u64(&r, &opt); /* active revision */
        auth_required = rd_u8(&r) ? 1 : 0;
        (void)rd_u32be(&r);         /* max frame */
        /* Optional pin/lease/role follow only in anonymous mode;
         * trailing bytes are tolerated. */
        free(reply);
        if (r.error) {
            diag_set(&dbc->diag, "08S01", 0,
                     "malformed HELLO_OK from server");
            return SQL_ERROR;
        }
    }
    if (auth_required) {
        const char *user = params->user ? params->user : "";
        const char *pass = params->password ? params->password : "";
        if (user[0] == '\0') {
            diag_set(&dbc->diag, "28000", 1010,
                     "server requires authentication but no UID was "
                     "given in the connection string");
            return SQL_ERROR;
        }
        buf_init(&payload);
        buf_str(&payload, user);
        buf_str(&payload, pass);
        if (payload.oom) {
            buf_free(&payload);
            diag_set(&dbc->diag, "HY001", 0, "out of memory");
            return SQL_ERROR;
        }
        rc = vz_request(dbc, MSG_AUTH, &payload, MSG_AUTH_OK,
                        &reply, &reply_len, &err);
        buf_free(&payload);
        if (rc == -1) {
            diag_set(&dbc->diag, "08S01", 0,
                     "connection lost during AUTH");
            return SQL_ERROR;
        }
        if (rc == 0) {
            diag_set(&dbc->diag, sqlstate_for_vazi_code(err.code),
                     (SQLINTEGER)err.code, "%s", err.message);
            free(err.message);
            return SQL_ERROR;
        }
        free(reply);
    }
    free(dbc->user_name);
    dbc->user_name = vz_strdup(params->user ? params->user : "");
    return SQL_SUCCESS;
}

static SQLRETURN dbc_connect(VzDbc *dbc, VzConnParams *params) {
    char errbuf[256];
    SQLRETURN rc;
    if (dbc->connected) {
        diag_set(&dbc->diag, "08002", 0,
                 "connection handle is already connected");
        return SQL_ERROR;
    }
    if (params->host == NULL || params->host[0] == '\0') {
        free(params->host);
        params->host = vz_strdup("127.0.0.1");
    }
    free(dbc->host);
    free(dbc->database);
    free(dbc->dsn);
    dbc->host = vz_strdup(params->host);
    dbc->port = params->port;
    dbc->database = vz_strdup(params->database ? params->database : "");
    dbc->dsn = params->dsn ? vz_strdup(params->dsn) : NULL;
    if (dbc->host == NULL || dbc->database == NULL) {
        diag_set(&dbc->diag, "HY001", 0, "out of memory");
        return SQL_ERROR;
    }
#if defined(_WIN32)
    {
        WSADATA wsa;
        WSAStartup(MAKEWORD(2, 2), &wsa);
    }
#endif
    errbuf[0] = '\0';
    dbc->sock = tcp_connect(params->host, params->port,
                            dbc->login_timeout > 0 ? dbc->login_timeout
                                                   : dbc->connection_timeout,
                            errbuf, sizeof(errbuf));
    if (dbc->sock == VZ_INVALID_SOCKET) {
        diag_set(&dbc->diag, "08001", 0, "%s", errbuf);
        return SQL_ERROR;
    }
    set_socket_timeouts(dbc->sock,
                        dbc->login_timeout > 0 ? dbc->login_timeout
                                               : dbc->connection_timeout);
    {
        int verify_hostname = 1;
        int want_tls = tls_wanted(dbc, params, &verify_hostname);
        if (want_tls < 0) {
            vz_close_socket(dbc->sock);
            dbc->sock = VZ_INVALID_SOCKET;
            dbc->connected = 0;
            return SQL_ERROR;
        }
        if (want_tls > 0) {
            rc = dbc_tls_handshake(dbc, params, verify_hostname);
            if (rc != SQL_SUCCESS) {
                dbc_tls_teardown(dbc, 0);
                vz_close_socket(dbc->sock);
                dbc->sock = VZ_INVALID_SOCKET;
                dbc->connected = 0;
                return rc;
            }
        }
    }
    rc = vz_handshake(dbc, params);
    set_socket_timeouts(dbc->sock, dbc->connection_timeout);
    if (rc != SQL_SUCCESS) {
        dbc_tls_teardown(dbc, 0);
        vz_close_socket(dbc->sock);
        dbc->sock = VZ_INVALID_SOCKET;
        dbc->connected = 0;
        return rc;
    }
    dbc->connected = 1;
    dbc->in_transaction = 0;
    diag_clear(&dbc->diag);
    return SQL_SUCCESS;
}

/* Send BYE (best effort) and close. Caller holds the lock or the
 * handle is being freed. */
static void dbc_close_socket(VzDbc *dbc, int send_bye) {
    if (dbc->sock != VZ_INVALID_SOCKET) {
        if (send_bye && dbc->connected) {
            VzBuf empty;
            unsigned char *reply = NULL;
            size_t reply_len = 0;
            VzServerError err;
            buf_init(&empty);
            (void)vz_request(dbc, MSG_BYE, &empty, MSG_BYE_OK,
                             &reply, &reply_len, &err);
            free(reply);
            free(err.message);
        }
        dbc_tls_teardown(dbc, 1);
        vz_close_socket(dbc->sock);
        dbc->sock = VZ_INVALID_SOCKET;
    }
    dbc->connected = 0;
    dbc->in_transaction = 0;
}

/* Transaction control helpers. Caller holds the connection lock. */
static SQLRETURN dbc_txn_message(VzDbc *dbc, VzDiag *diag, unsigned type,
                                 const char *what) {
    VzBuf payload;
    unsigned char *reply = NULL;
    size_t reply_len = 0;
    VzServerError err;
    int rc;
    buf_init(&payload);
    if (type == MSG_BEGIN) {
        unsigned iso = 0;
        switch (dbc->txn_isolation) {
            case SQL_TXN_READ_COMMITTED: iso = 1; break;
            case SQL_TXN_REPEATABLE_READ: iso = 2; break;
            case SQL_TXN_SERIALIZABLE: iso = 3; break;
            default: iso = 0; break;
        }
        buf_u8(&payload, iso);
    }
    rc = vz_request(dbc, type, &payload, MSG_OK, &reply, &reply_len, &err);
    buf_free(&payload);
    if (rc == -1) {
        dbc_mark_dead(dbc);
        diag_set(diag, "08S01", 0, "connection lost during %s", what);
        return SQL_ERROR;
    }
    if (rc == 0) {
        diag_set(diag, sqlstate_for_vazi_code(err.code),
                 (SQLINTEGER)err.code, "%s", err.message);
        free(err.message);
        return SQL_ERROR;
    }
    free(reply);
    if (type == MSG_BEGIN) dbc->in_transaction = 1;
    else dbc->in_transaction = 0;
    return SQL_SUCCESS;
}

/* With autocommit off, BEGIN lazily before the next statement.
 * Caller holds the lock. */
static SQLRETURN dbc_ensure_transaction(VzDbc *dbc, VzDiag *diag) {
    if (dbc->autocommit || dbc->in_transaction) return SQL_SUCCESS;
    return dbc_txn_message(dbc, diag, MSG_BEGIN, "BEGIN");
}

/* ------------------------------------------------------------------ */
/* Parameter encoding (application C value -> VzValue)                 */
/* ------------------------------------------------------------------ */

static int parse_date_text(const char *s, int64_t *days_out) {
    long y;
    int m, d;
    char *end = NULL;
    while (*s == ' ') s++;
    y = strtol(s, &end, 10);
    if (end == s || *end != '-') return 0;
    m = (int)strtol(end + 1, &end, 10);
    if (*end != '-') return 0;
    d = (int)strtol(end + 1, &end, 10);
    while (*end == ' ') end++;
    if (*end != '\0' || !valid_ymd(y, m, d)) return 0;
    *days_out = ymd_to_days(y, m, d);
    return 1;
}

static int parse_time_text(const char *s, int64_t *micros_out) {
    long h, mi, sec = 0;
    char *end = NULL;
    int64_t frac_us = 0;
    while (*s == ' ') s++;
    h = strtol(s, &end, 10);
    if (end == s || *end != ':') return 0;
    mi = strtol(end + 1, &end, 10);
    if (*end == ':') {
        sec = strtol(end + 1, &end, 10);
        if (*end == '.') {
            const char *f = end + 1;
            int digits = 0;
            int64_t frac = 0;
            while (isdigit((unsigned char)*f) && digits < 6) {
                frac = frac * 10 + (*f - '0');
                f++;
                digits++;
            }
            while (isdigit((unsigned char)*f)) f++;
            while (digits < 6) { frac *= 10; digits++; }
            frac_us = frac;
            end = (char *)f;
        }
    }
    while (*end == ' ') end++;
    if (*end != '\0') return 0;
    if (h < 0 || h > 23 || mi < 0 || mi > 59 || sec < 0 || sec > 60)
        return 0;
    *micros_out = ((h * 3600 + mi * 60 + sec) * 1000000LL) + frac_us;
    return 1;
}

static int parse_timestamp_text(const char *s, int64_t *micros_out) {
    /* "YYYY-MM-DD[ T]HH:MM[:SS[.frac]]" or a bare date. */
    char date_part[32];
    const char *sep = strchr(s, ' ');
    const char *tsep = strchr(s, 'T');
    int64_t days, tod = 0;
    if (sep == NULL || (tsep != NULL && tsep < sep)) sep = tsep;
    if (sep == NULL) {
        if (!parse_date_text(s, &days)) return 0;
        *micros_out = days * 86400000000LL;
        return 1;
    }
    if ((size_t)(sep - s) >= sizeof(date_part)) return 0;
    memcpy(date_part, s, (size_t)(sep - s));
    date_part[sep - s] = '\0';
    if (!parse_date_text(date_part, &days)) return 0;
    if (!parse_time_text(sep + 1, &tod)) return 0;
    *micros_out = days * 86400000000LL + tod;
    return 1;
}

static int parse_uuid_text(const char *s, unsigned char uuid[16]) {
    int nibbles = 0;
    const char *p;
    memset(uuid, 0, 16);
    while (*s == ' ' || *s == '{') s++;
    for (p = s; *p && nibbles < 32; p++) {
        int v;
        if (*p == '-') continue;
        if (*p >= '0' && *p <= '9') v = *p - '0';
        else if (*p >= 'a' && *p <= 'f') v = *p - 'a' + 10;
        else if (*p >= 'A' && *p <= 'F') v = *p - 'A' + 10;
        else return 0;
        if (nibbles % 2 == 0) uuid[nibbles / 2] = (unsigned char)(v << 4);
        else uuid[nibbles / 2] |= (unsigned char)v;
        nibbles++;
    }
    return nibbles == 32;
}

static int parse_bool_text(const char *s, int *out) {
    while (*s == ' ') s++;
    if (vz_strcasecmp(s, "true") == 0 || vz_strcasecmp(s, "t") == 0 ||
        vz_strcasecmp(s, "yes") == 0 || strcmp(s, "1") == 0) {
        *out = 1;
        return 1;
    }
    if (vz_strcasecmp(s, "false") == 0 || vz_strcasecmp(s, "f") == 0 ||
        vz_strcasecmp(s, "no") == 0 || strcmp(s, "0") == 0) {
        *out = 0;
        return 1;
    }
    return 0;
}

/* Effective C type when the application bound SQL_C_DEFAULT. */
static SQLSMALLINT default_c_type(SQLSMALLINT sql_type) {
    switch (sql_type) {
        case SQL_BIT: return SQL_C_BIT;
        case SQL_TINYINT: return SQL_C_STINYINT;
        case SQL_SMALLINT: return SQL_C_SSHORT;
        case SQL_INTEGER: return SQL_C_SLONG;
        case SQL_BIGINT: return SQL_C_SBIGINT;
        case SQL_REAL: return SQL_C_FLOAT;
        case SQL_FLOAT:
        case SQL_DOUBLE: return SQL_C_DOUBLE;
        case SQL_DECIMAL:
        case SQL_NUMERIC: return SQL_C_CHAR;
        case SQL_TYPE_DATE: return SQL_C_TYPE_DATE;
        case SQL_TYPE_TIME: return SQL_C_TYPE_TIME;
        case SQL_TYPE_TIMESTAMP: return SQL_C_TYPE_TIMESTAMP;
        case SQL_BINARY:
        case SQL_VARBINARY:
        case SQL_LONGVARBINARY: return SQL_C_BINARY;
        case SQL_GUID: return SQL_C_GUID;
        default: return SQL_C_CHAR;
    }
}

/* Convert one bound parameter. Returns SQL_SUCCESS or SQL_ERROR with
 * the statement diag set. bind_offset implements row/param-wise
 * binding strides (SQL_ATTR_PARAM_BIND_TYPE / offset ptr). */
static SQLRETURN param_to_value(VzStmt *stmt, const VzParam *param,
                                SQLUSMALLINT number, VzValue *out) {
    /* A NULL indicator pointer means the value is NUL-terminated
     * (character data) or buffer_length bytes (binary data). */
    SQLLEN ind = param->ind_ptr ? *param->ind_ptr : SQL_NTS;
    SQLSMALLINT c_type = param->c_type;
    const unsigned char *ptr = (const unsigned char *)param->value_ptr;
    value_init(out);
    if (stmt->param_bind_offset_ptr != NULL && ptr != NULL)
        ptr += *stmt->param_bind_offset_ptr;
    if (ind == SQL_NULL_DATA) {
        out->tag = VZ_NULL;
        return SQL_SUCCESS;
    }
    if (ind == SQL_DATA_AT_EXEC || ind <= SQL_LEN_DATA_AT_EXEC_OFFSET) {
        diag_set(&stmt->diag, "0A000", 0,
                 "data-at-execution parameters (SQLParamData/SQLPutData) "
                 "are not supported by the VAZI ODBC driver");
        return SQL_ERROR;
    }
    if (ptr == NULL) {
        diag_set(&stmt->diag, "HY009", 0,
                 "parameter %u has a NULL value pointer but its "
                 "indicator is not SQL_NULL_DATA", (unsigned)number);
        return SQL_ERROR;
    }
    if (c_type == SQL_C_DEFAULT) c_type = default_c_type(param->sql_type);

    switch (c_type) {
        case SQL_C_CHAR:
        case SQL_C_WCHAR: {
            char *text;
            if (c_type == SQL_C_WCHAR) {
                long units;
                if (ind == SQL_NTS) units = -1;
                else if (ind >= 0)
                    units = (long)(ind / (SQLLEN)sizeof(SQLWCHAR));
                else
                    units = -1;
                text = utf16_to_utf8((const SQLWCHAR *)ptr, units);
            } else {
                size_t len;
                if (ind == SQL_NTS) len = strlen((const char *)ptr);
                else if (ind >= 0) len = (size_t)ind;
                else if (param->buffer_length > 0)
                    len = strlen((const char *)ptr);
                else len = 0;
                text = vz_strndup((const char *)ptr, len);
            }
            if (text == NULL) {
                diag_set(&stmt->diag, "HY001", 0, "out of memory");
                return SQL_ERROR;
            }
            switch (param->sql_type) {
                case SQL_DECIMAL:
                case SQL_NUMERIC: {
                    vz_i128 scaled;
                    int scale;
                    if (!parse_decimal_text(text, &scaled, &scale)) {
                        diag_set(&stmt->diag, "22018", 0,
                                 "parameter %u: '%s' is not a valid "
                                 "decimal value", (unsigned)number, text);
                        free(text);
                        return SQL_ERROR;
                    }
                    out->tag = VZ_DECIMAL;
                    out->i128 = scaled;
                    out->scale = scale;
                    free(text);
                    return SQL_SUCCESS;
                }
                case SQL_BIT: {
                    int b;
                    if (!parse_bool_text(text, &b)) {
                        diag_set(&stmt->diag, "22018", 0,
                                 "parameter %u: '%s' is not a valid "
                                 "boolean value", (unsigned)number, text);
                        free(text);
                        return SQL_ERROR;
                    }
                    out->tag = VZ_BOOL;
                    out->i64 = b;
                    free(text);
                    return SQL_SUCCESS;
                }
                case SQL_TINYINT:
                case SQL_SMALLINT:
                case SQL_INTEGER:
                case SQL_BIGINT: {
                    char *end = NULL;
                    long long v;
                    errno = 0;
                    v = strtoll(text, &end, 10);
                    if (end == text || errno == ERANGE) {
                        diag_set(&stmt->diag, "22018", 0,
                                 "parameter %u: '%s' is not a valid "
                                 "integer value", (unsigned)number, text);
                        free(text);
                        return SQL_ERROR;
                    }
                    while (*end == ' ') end++;
                    if (*end != '\0') {
                        diag_set(&stmt->diag, "22018", 0,
                                 "parameter %u: '%s' is not a valid "
                                 "integer value", (unsigned)number, text);
                        free(text);
                        return SQL_ERROR;
                    }
                    out->tag = VZ_INT64;
                    out->i64 = (int64_t)v;
                    free(text);
                    return SQL_SUCCESS;
                }
                case SQL_REAL:
                case SQL_FLOAT:
                case SQL_DOUBLE: {
                    char *end = NULL;
                    double v = strtod(text, &end);
                    if (end == text) {
                        diag_set(&stmt->diag, "22018", 0,
                                 "parameter %u: '%s' is not a valid "
                                 "floating-point value",
                                 (unsigned)number, text);
                        free(text);
                        return SQL_ERROR;
                    }
                    while (*end == ' ') end++;
                    if (*end != '\0') {
                        diag_set(&stmt->diag, "22018", 0,
                                 "parameter %u: '%s' is not a valid "
                                 "floating-point value",
                                 (unsigned)number, text);
                        free(text);
                        return SQL_ERROR;
                    }
                    out->tag = VZ_FLOAT64;
                    out->f64 = v;
                    free(text);
                    return SQL_SUCCESS;
                }
                case SQL_TYPE_DATE:
                    out->tag = VZ_DATE;
                    if (!parse_date_text(text, &out->i64)) {
                        diag_set(&stmt->diag, "22007", 0,
                                 "parameter %u: '%s' is not a valid "
                                 "date (YYYY-MM-DD)",
                                 (unsigned)number, text);
                        free(text);
                        return SQL_ERROR;
                    }
                    free(text);
                    return SQL_SUCCESS;
                case SQL_TYPE_TIME:
                    out->tag = VZ_TIME;
                    if (!parse_time_text(text, &out->i64)) {
                        diag_set(&stmt->diag, "22007", 0,
                                 "parameter %u: '%s' is not a valid "
                                 "time (HH:MM:SS)",
                                 (unsigned)number, text);
                        free(text);
                        return SQL_ERROR;
                    }
                    free(text);
                    return SQL_SUCCESS;
                case SQL_TYPE_TIMESTAMP:
                    out->tag = VZ_TIMESTAMP;
                    if (!parse_timestamp_text(text, &out->i64)) {
                        diag_set(&stmt->diag, "22007", 0,
                                 "parameter %u: '%s' is not a valid "
                                 "timestamp", (unsigned)number, text);
                        free(text);
                        return SQL_ERROR;
                    }
                    free(text);
                    return SQL_SUCCESS;
                case SQL_GUID:
                    out->tag = VZ_UUID;
                    if (!parse_uuid_text(text, out->uuid)) {
                        diag_set(&stmt->diag, "22018", 0,
                                 "parameter %u: '%s' is not a valid UUID",
                                 (unsigned)number, text);
                        free(text);
                        return SQL_ERROR;
                    }
                    free(text);
                    return SQL_SUCCESS;
                case SQL_BINARY:
                case SQL_VARBINARY:
                case SQL_LONGVARBINARY:
                    out->tag = VZ_BINARY;
                    out->bin_len = strlen(text);
                    out->bin = (unsigned char *)text; /* take ownership */
                    return SQL_SUCCESS;
                default:
                    /* VARCHAR/TEXT/JSON/ENUM/MONEY-as-text/etc: send as
                     * text and let the server coerce into the column
                     * type (e.g. "12.50 USD" into MONEY(USD)). */
                    out->tag = VZ_TEXT;
                    out->text = text;
                    out->text_len = strlen(text);
                    return SQL_SUCCESS;
            }
        }
        case SQL_C_BIT:
            out->tag = VZ_BOOL;
            out->i64 = *ptr ? 1 : 0;
            return SQL_SUCCESS;
        case SQL_C_TINYINT:
        case SQL_C_STINYINT:
            out->tag = VZ_INT64;
            out->i64 = (int64_t)*(const signed char *)ptr;
            return SQL_SUCCESS;
        case SQL_C_UTINYINT:
            out->tag = VZ_INT64;
            out->i64 = (int64_t)*ptr;
            return SQL_SUCCESS;
        case SQL_C_SHORT:
        case SQL_C_SSHORT: {
            int16_t v;
            memcpy(&v, ptr, 2);
            out->tag = VZ_INT64;
            out->i64 = v;
            return SQL_SUCCESS;
        }
        case SQL_C_USHORT: {
            uint16_t v;
            memcpy(&v, ptr, 2);
            out->tag = VZ_INT64;
            out->i64 = v;
            return SQL_SUCCESS;
        }
        case SQL_C_LONG:
        case SQL_C_SLONG: {
            int32_t v;
            memcpy(&v, ptr, 4);
            out->tag = VZ_INT64;
            out->i64 = v;
            return SQL_SUCCESS;
        }
        case SQL_C_ULONG: {
            uint32_t v;
            memcpy(&v, ptr, 4);
            out->tag = VZ_INT64;
            out->i64 = (int64_t)v;
            return SQL_SUCCESS;
        }
        case SQL_C_SBIGINT: {
            int64_t v;
            memcpy(&v, ptr, 8);
            out->tag = VZ_INT64;
            out->i64 = v;
            return SQL_SUCCESS;
        }
        case SQL_C_UBIGINT: {
            uint64_t v;
            memcpy(&v, ptr, 8);
            if (v <= (uint64_t)INT64_MAX) {
                out->tag = VZ_INT64;
                out->i64 = (int64_t)v;
            } else {
                out->tag = VZ_UINT64;
                out->u64 = v;
            }
            return SQL_SUCCESS;
        }
        case SQL_C_FLOAT: {
            float v;
            memcpy(&v, ptr, 4);
            out->tag = VZ_FLOAT64;
            out->f64 = (double)v;
            return SQL_SUCCESS;
        }
        case SQL_C_DOUBLE: {
            double v;
            memcpy(&v, ptr, 8);
            out->tag = VZ_FLOAT64;
            out->f64 = v;
            return SQL_SUCCESS;
        }
        case SQL_C_BINARY: {
            SQLLEN len = ind >= 0 ? ind : param->buffer_length;
            if (len < 0) len = 0;
            out->tag = VZ_BINARY;
            out->bin_len = (size_t)len;
            out->bin = (unsigned char *)malloc(len ? (size_t)len : 1);
            if (out->bin == NULL) {
                diag_set(&stmt->diag, "HY001", 0, "out of memory");
                return SQL_ERROR;
            }
            if (len) memcpy(out->bin, ptr, (size_t)len);
            return SQL_SUCCESS;
        }
        case SQL_C_TYPE_DATE: {
            DATE_STRUCT ds;
            memcpy(&ds, ptr, sizeof(ds));
            if (!valid_ymd(ds.year, ds.month, ds.day)) {
                diag_set(&stmt->diag, "22007", 0,
                         "parameter %u: invalid DATE_STRUCT",
                         (unsigned)number);
                return SQL_ERROR;
            }
            out->tag = VZ_DATE;
            out->i64 = ymd_to_days(ds.year, ds.month, ds.day);
            return SQL_SUCCESS;
        }
        case SQL_C_TYPE_TIME: {
            TIME_STRUCT ts;
            memcpy(&ts, ptr, sizeof(ts));
            if (ts.hour > 23 || ts.minute > 59 || ts.second > 60) {
                diag_set(&stmt->diag, "22007", 0,
                         "parameter %u: invalid TIME_STRUCT",
                         (unsigned)number);
                return SQL_ERROR;
            }
            out->tag = VZ_TIME;
            out->i64 = ((int64_t)ts.hour * 3600 + ts.minute * 60 +
                        ts.second) * 1000000LL;
            return SQL_SUCCESS;
        }
        case SQL_C_TYPE_TIMESTAMP: {
            TIMESTAMP_STRUCT ts;
            memcpy(&ts, ptr, sizeof(ts));
            if (!valid_ymd(ts.year, ts.month, ts.day) || ts.hour > 23 ||
                ts.minute > 59 || ts.second > 60) {
                diag_set(&stmt->diag, "22007", 0,
                         "parameter %u: invalid TIMESTAMP_STRUCT",
                         (unsigned)number);
                return SQL_ERROR;
            }
            out->tag = VZ_TIMESTAMP;
            out->i64 = ymd_to_days(ts.year, ts.month, ts.day) *
                           86400000000LL +
                       ((int64_t)ts.hour * 3600 + ts.minute * 60 +
                        ts.second) * 1000000LL +
                       (int64_t)(ts.fraction / 1000);
            return SQL_SUCCESS;
        }
        case SQL_C_NUMERIC: {
            SQL_NUMERIC_STRUCT ns;
            vz_u128 mag = 0;
            int i;
            memcpy(&ns, ptr, sizeof(ns));
            for (i = SQL_MAX_NUMERIC_LEN - 1; i >= 0; i--)
                mag = (mag << 8) | (vz_u128)ns.val[i];
            out->tag = VZ_DECIMAL;
            out->i128 = ns.sign ? (vz_i128)mag : -(vz_i128)mag;
            out->scale = ns.scale;
            return SQL_SUCCESS;
        }
        case SQL_C_GUID: {
            SQLGUID g;
            memcpy(&g, ptr, sizeof(g));
            out->tag = VZ_UUID;
            out->uuid[0] = (unsigned char)(g.Data1 >> 24);
            out->uuid[1] = (unsigned char)(g.Data1 >> 16);
            out->uuid[2] = (unsigned char)(g.Data1 >> 8);
            out->uuid[3] = (unsigned char)g.Data1;
            out->uuid[4] = (unsigned char)(g.Data2 >> 8);
            out->uuid[5] = (unsigned char)g.Data2;
            out->uuid[6] = (unsigned char)(g.Data3 >> 8);
            out->uuid[7] = (unsigned char)g.Data3;
            memcpy(out->uuid + 8, g.Data4, 8);
            return SQL_SUCCESS;
        }
        default:
            diag_set(&stmt->diag, "HY003", 0,
                     "parameter %u: unsupported C data type %d",
                     (unsigned)number, (int)c_type);
            return SQL_ERROR;
    }
}


/* Count ? / $n placeholders outside string literals (the same way
 * the server counts them for PREPARE). */
static int count_placeholders(const char *sql) {
    const char *p = sql;
    int count = 0, max_dollar = 0, in_string = 0;
    /* $n inside a CREATE PROCEDURE/FUNCTION/TRIGGER body refers to
     * the routine's own arguments, not to statement parameters. */
    {
        const char *q = sql;
        static const char *const routines[] = {
            "procedure", "function", "trigger"
        };
        size_t ri;
        while (*q == ' ' || *q == '\t' || *q == '\n' || *q == '\r')
            q++;
        if (vz_strncasecmp(q, "create", 6) == 0 &&
            !isalnum((unsigned char)q[6]) && q[6] != '_') {
            q += 6;
            for (;;) {
                while (*q == ' ' || *q == '\t' || *q == '\n' ||
                       *q == '\r')
                    q++;
                if (vz_strncasecmp(q, "or", 2) == 0 &&
                    !isalnum((unsigned char)q[2])) {
                    q += 2;
                    continue;
                }
                if (vz_strncasecmp(q, "replace", 7) == 0 &&
                    !isalnum((unsigned char)q[7])) {
                    q += 7;
                    continue;
                }
                break;
            }
            for (ri = 0; ri < sizeof(routines) / sizeof(routines[0]);
                 ri++) {
                size_t len = strlen(routines[ri]);
                if (vz_strncasecmp(q, routines[ri], len) == 0 &&
                    !isalnum((unsigned char)q[len]) && q[len] != '_')
                    return 0;
            }
        }
    }
    while (*p) {
        if (in_string) {
            if (*p == '\'') {
                if (p[1] == '\'') p++;
                else in_string = 0;
            }
        } else if (*p == '\'') {
            in_string = 1;
        } else if (*p == '?') {
            count++;
        } else if (*p == '$' && isdigit((unsigned char)p[1])) {
            int n = 0;
            p++;
            while (isdigit((unsigned char)*p)) {
                n = n * 10 + (*p - '0');
                p++;
            }
            if (n > max_dollar) max_dollar = n;
            continue;
        }
        p++;
    }
    return count > max_dollar ? count : max_dollar;
}

/* ------------------------------------------------------------------ */
/* ODBC escape-sequence translation                                    */
/* ------------------------------------------------------------------ */

/* Translate ODBC escape sequences to VAZI SQL, unless
 * SQL_ATTR_NOSCAN is set:
 *   {d '...'} {t '...'} {ts '...'}  -> DATE/TIME/TIMESTAMP '...'
 *   {guid '...'}                     -> CAST('...' AS UUID)
 *   {fn NAME(args)}                  -> mapped server function (below)
 *   {call proc(args)}                -> CALL proc(args)
 *   {oj ...}                         -> inner join text (OUTER dropped)
 *   {escape '\'}                     -> dropped (server default)
 * Unknown {fn} functions and malformed escapes are an honest error
 * (0A000/HY000), never passed through to fail as a server syntax
 * error. Braces inside string literals, quoted identifiers and
 * comments are left alone, as are unknown {keyword ...} groups
 * (they are not ODBC escapes). Returns malloc'd SQL or NULL with
 * diag set. */

static int escape_keyword_is(const char *kw, size_t len, const char *want) {
    size_t i;
    if (strlen(want) != len) return 0;
    for (i = 0; i < len; i++)
        if (tolower((unsigned char)kw[i]) != want[i]) return 0;
    return 1;
}

/* Find the '}' matching the '{' at sql[0], honouring string
 * literals, quoted identifiers and nested braces. Returns the
 * index of the matching '}' or (size_t)-1. */
static size_t escape_find_close(const char *sql) {
    size_t i = 1;
    int depth = 1;
    while (sql[i]) {
        char c = sql[i];
        if (c == '\'' || c == '"') {
            char quote = c;
            i++;
            while (sql[i]) {
                if (sql[i] == quote) {
                    if (sql[i + 1] == quote) { i += 2; continue; }
                    i++;
                    break;
                }
                i++;
            }
            continue;
        }
        if (c == '{') depth++;
        else if (c == '}') {
            depth--;
            if (depth == 0) return i;
        }
        i++;
    }
    return (size_t)-1;
}

static char *translate_escapes(VzDiag *diag, const char *sql,
                               const char *database_name);

/* Split a function argument list on top-level commas (parens,
 * strings and braces nest). Returns a malloc'd array of malloc'd
 * trimmed strings; *count_out receives the count (0 for empty). */
static char **split_fn_args(const char *args, size_t *count_out) {
    char **out = NULL;
    size_t count = 0, cap = 0, i = 0, start = 0;
    int depth = 0;
    *count_out = 0;
    /* Empty argument list. */
    {
        const char *p = args;
        while (*p == ' ' || *p == '\t') p++;
        if (*p == '\0') return NULL;
    }
    for (;;) {
        char c = args[i];
        if (c == '\'' || c == '"') {
            char quote = c;
            i++;
            while (args[i]) {
                if (args[i] == quote) {
                    if (args[i + 1] == quote) { i += 2; continue; }
                    i++;
                    break;
                }
                i++;
            }
            continue;
        }
        if (c == '(' || c == '{') depth++;
        else if (c == ')' || c == '}') depth--;
        if ((c == ',' && depth == 0) || c == '\0') {
            size_t a = start, b = i;
            char *piece;
            while (a < b && (args[a] == ' ' || args[a] == '\t')) a++;
            while (b > a && (args[b - 1] == ' ' || args[b - 1] == '\t'))
                b--;
            piece = vz_strndup(args + a, b - a);
            if (piece == NULL) goto oom;
            if (count == cap) {
                size_t ncap = cap ? cap * 2 : 4;
                char **p = (char **)realloc(out, ncap * sizeof(char *));
                if (p == NULL) { free(piece); goto oom; }
                out = p;
                cap = ncap;
            }
            out[count++] = piece;
            if (c == '\0') break;
            start = i + 1;
        }
        i++;
    }
    *count_out = count;
    return out;
oom:
    while (count > 0) free(out[--count]);
    free(out);
    return NULL;
}

static void free_fn_args(char **args, size_t count) {
    size_t i;
    for (i = 0; i < count; i++) free(args[i]);
    free(args);
}

static int arg_is_integer_literal(const char *s, long *out) {
    char *end = NULL;
    long v;
    while (*s == ' ') s++;
    v = strtol(s, &end, 10);
    if (end == s) return 0;
    while (*end == ' ') end++;
    if (*end != '\0') return 0;
    *out = v;
    return 1;
}

/* Map one {fn NAME(args)} (args already escape-translated) to VAZI
 * SQL appended to out. Returns 1 on success, 0 with diag set. */
static int translate_fn(VzDiag *diag, VzBuf *out, const char *name,
                        char **args, size_t nargs,
                        const char *database_name) {
    static const struct { const char *odbc; const char *vazi; } rename[] = {
        {"ucase", "upper"}, {"lcase", "lower"}, {"length", "length"},
        {"char_length", "length"}, {"character_length", "length"},
        {"concat", "concat"}, {"substring", "substring"},
        {"abs", "abs"}, {"left", "left"}, {"right", "right"},
        {"replace", "replace"}, {"repeat", "repeat"},
        {"ltrim", "ltrim"}, {"rtrim", "rtrim"}, {"round", "round"},
        {"floor", "floor"}, {"ceiling", "ceiling"}, {"sqrt", "sqrt"},
        {"exp", "exp"}, {"log10", "log10"}, {"power", "power"},
        {"sign", "sign"}, {"coalesce", "coalesce"},
        {"ifnull", "coalesce"}, {"reverse", "reverse"},
        {"initcap", "initcap"}, {"split_part", "split_part"},
    };
    static const struct { const char *odbc; const char *field; } extract[] = {
        {"year", "year"}, {"month", "month"}, {"dayofmonth", "day"},
        {"hour", "hour"}, {"minute", "minute"}, {"second", "second"},
        {"quarter", "quarter"}, {"week", "week"},
        {"dayofyear", "doy"},
    };
    size_t i;
    char lname[48];
    size_t nlen = strlen(name);
    if (nlen >= sizeof(lname)) goto unsupported;
    for (i = 0; i < nlen; i++)
        lname[i] = (char)tolower((unsigned char)name[i]);
    lname[nlen] = '\0';

    for (i = 0; i < sizeof(rename) / sizeof(rename[0]); i++) {
        if (strcmp(lname, rename[i].odbc) == 0) {
            buf_printf(out, "%s(", rename[i].vazi);
            for (i = 0; i < nargs; i++)
                buf_printf(out, "%s%s", i ? ", " : "", args[i]);
            buf_u8(out, ')');
            return 1;
        }
    }
    for (i = 0; i < sizeof(extract) / sizeof(extract[0]); i++) {
        if (strcmp(lname, extract[i].odbc) == 0 && nargs == 1) {
            buf_printf(out, "extract(%s from (%s))", extract[i].field,
                       args[0]);
            return 1;
        }
    }
    if (strcmp(lname, "dayofweek") == 0 && nargs == 1) {
        /* ODBC: 1 = Sunday .. 7 = Saturday; extract(dow): 0..6. */
        buf_printf(out, "(extract(dow from (%s)) + 1)", args[0]);
        return 1;
    }
    if (strcmp(lname, "curdate") == 0 && nargs == 0) {
        buf_printf(out, "current_date()");
        return 1;
    }
    if (strcmp(lname, "curtime") == 0 && nargs == 0) {
        buf_printf(out, "current_time()");
        return 1;
    }
    if (strcmp(lname, "now") == 0 && nargs == 0) {
        buf_printf(out, "now()");
        return 1;
    }
    if (strcmp(lname, "user") == 0 && nargs == 0) {
        buf_printf(out, "current_user()");
        return 1;
    }
    if (strcmp(lname, "database") == 0 && nargs == 0) {
        const char *p;
        buf_u8(out, '\'');
        for (p = database_name ? database_name : ""; *p; p++) {
            if (*p == '\'') buf_u8(out, '\'');
            buf_u8(out, (unsigned char)*p);
        }
        buf_u8(out, '\'');
        return 1;
    }
    if (strcmp(lname, "log") == 0 && nargs == 1) {
        /* ODBC LOG is the natural logarithm; the server's log() is
         * base 10, ln() is natural. */
        buf_printf(out, "ln(%s)", args[0]);
        return 1;
    }
    if (strcmp(lname, "pi") == 0 && nargs == 0) {
        buf_printf(out, "3.141592653589793");
        return 1;
    }
    if (strcmp(lname, "mod") == 0 && nargs == 2) {
        buf_printf(out, "((%s) %% (%s))", args[0], args[1]);
        return 1;
    }
    if (strcmp(lname, "space") == 0 && nargs == 1) {
        buf_printf(out, "repeat(' ', %s)", args[0]);
        return 1;
    }
    if (strcmp(lname, "locate") == 0 && (nargs == 2 || nargs == 3)) {
        if (nargs == 2) {
            buf_printf(out, "position((%s) in (%s))", args[0], args[1]);
        } else {
            buf_printf(out,
                       "(case when position((%s) in substring((%s) "
                       "from (%s))) = 0 then 0 else position((%s) in "
                       "substring((%s) from (%s))) + (%s) - 1 end)",
                       args[0], args[1], args[2], args[0], args[1],
                       args[2], args[2]);
        }
        return 1;
    }
    if (strcmp(lname, "insert") == 0 && nargs == 4) {
        buf_printf(out,
                   "concat(left((%s), (%s) - 1), (%s), "
                   "substring((%s) from (%s) + (%s)))",
                   args[0], args[1], args[3], args[0], args[1], args[2]);
        return 1;
    }
    if (strcmp(lname, "truncate") == 0 && nargs == 2) {
        long places;
        if (arg_is_integer_literal(args[1], &places) && places == 0) {
            buf_printf(out, "trunc(%s)", args[0]);
            return 1;
        }
        if (arg_is_integer_literal(args[1], &places) && places > 0 &&
            places <= 15) {
            buf_printf(out,
                       "(trunc((%s) * power(10, %ld)) / power(10, %ld))",
                       args[0], places, places);
            return 1;
        }
        diag_set(diag, "0A000", 0,
                 "{fn TRUNCATE(x, n)} is only supported with a "
                 "literal n in 0..15");
        return 0;
    }
    if (strcmp(lname, "convert") == 0 && nargs == 2) {
        static const struct { const char *odbc; const char *vazi; }
            types[] = {
                {"sql_char", "TEXT"}, {"sql_varchar", "TEXT"},
                {"sql_longvarchar", "TEXT"}, {"sql_integer", "INT"},
                {"sql_bigint", "BIGINT"}, {"sql_smallint", "SMALLINT"},
                {"sql_tinyint", "SMALLINT"}, {"sql_double", "DOUBLE"},
                {"sql_float", "DOUBLE"}, {"sql_real", "REAL"},
                {"sql_decimal", "DECIMAL(38,10)"},
                {"sql_numeric", "DECIMAL(38,10)"},
                {"sql_bit", "BOOLEAN"}, {"sql_date", "DATE"},
                {"sql_time", "TIME"}, {"sql_timestamp", "TIMESTAMP"},
                {"sql_binary", "BINARY"}, {"sql_varbinary", "BINARY"},
                {"sql_longvarbinary", "BINARY"}, {"sql_guid", "UUID"},
            };
        char tname[48];
        size_t tlen = strlen(args[1]);
        if (tlen < sizeof(tname)) {
            for (i = 0; i < tlen; i++)
                tname[i] = (char)tolower((unsigned char)args[1][i]);
            tname[tlen] = '\0';
            for (i = 0; i < sizeof(types) / sizeof(types[0]); i++) {
                if (strcmp(tname, types[i].odbc) == 0) {
                    buf_printf(out, "cast((%s) as %s)", args[0],
                               types[i].vazi);
                    return 1;
                }
            }
        }
        diag_set(diag, "0A000", 0,
                 "{fn CONVERT(x, %s)}: unsupported target type",
                 args[1]);
        return 0;
    }
    if ((strcmp(lname, "timestampadd") == 0 ||
         strcmp(lname, "timestampdiff") == 0) && nargs == 3) {
        static const struct { const char *unit; const char *interval;
                              long seconds; } units[] = {
            {"sql_tsi_second", "second", 1},
            {"sql_tsi_minute", "minute", 60},
            {"sql_tsi_hour", "hour", 3600},
            {"sql_tsi_day", "day", 86400},
            {"sql_tsi_week", "week", 604800},
            {"sql_tsi_month", "month", 0},
            {"sql_tsi_quarter", "quarter", 0},
            {"sql_tsi_year", "year", 0},
        };
        char uname[48];
        size_t ulen = strlen(args[0]);
        if (ulen >= sizeof(uname)) goto unsupported;
        for (i = 0; i < ulen; i++)
            uname[i] = (char)tolower((unsigned char)args[0][i]);
        uname[ulen] = '\0';
        for (i = 0; i < sizeof(units) / sizeof(units[0]); i++) {
            if (strcmp(uname, units[i].unit) != 0) continue;
            if (strcmp(lname, "timestampadd") == 0) {
                long count;
                if (arg_is_integer_literal(args[1], &count)) {
                    buf_printf(out, "((%s) + interval '%ld %s')",
                               args[2], count, units[i].interval);
                    return 1;
                }
                /* The server has no interval multiplication, so a
                 * non-literal count cannot be expressed honestly. */
                diag_set(diag, "0A000", 0,
                         "{fn TIMESTAMPADD(unit, n, ts)} is only "
                         "supported with a literal integer n");
                return 0;
            }
            /* TIMESTAMPDIFF(unit, start, end): whole units between
             * the two timestamps (boundary counting for calendar
             * units, elapsed whole units for clock units). */
            if (units[i].seconds > 0) {
                buf_printf(out,
                           "cast((extract(epoch from (%s)) - "
                           "extract(epoch from (%s))) / %ld as bigint)",
                           args[2], args[1], units[i].seconds);
                return 1;
            }
            if (strcmp(units[i].interval, "month") == 0) {
                buf_printf(out,
                           "((extract(year from (%s)) - "
                           "extract(year from (%s))) * 12 + "
                           "extract(month from (%s)) - "
                           "extract(month from (%s)))",
                           args[2], args[1], args[2], args[1]);
                return 1;
            }
            if (strcmp(units[i].interval, "quarter") == 0) {
                buf_printf(out,
                           "((extract(year from (%s)) - "
                           "extract(year from (%s))) * 4 + "
                           "extract(quarter from (%s)) - "
                           "extract(quarter from (%s)))",
                           args[2], args[1], args[2], args[1]);
                return 1;
            }
            buf_printf(out,
                       "(extract(year from (%s)) - "
                       "extract(year from (%s)))",
                       args[2], args[1]);
            return 1;
        }
        diag_set(diag, "0A000", 0,
                 "{fn %s(%s, ...)}: unsupported interval unit",
                 name, args[0]);
        return 0;
    }
unsupported:
    diag_set(diag, "0A000", 0,
             "ODBC escape {fn %s(...)} is not supported by the VAZI "
             "ODBC driver", name);
    return 0;
}

/* Translate the inside of one {fn ...} group (already recursively
 * escape-translated). Appends to out; returns 1 on success. */
static int translate_fn_group(VzDiag *diag, VzBuf *out,
                              const char *inner,
                              const char *database_name) {
    const char *p = inner;
    const char *name_start;
    size_t name_len;
    char *name, *arg_text;
    char **args;
    size_t nargs = 0;
    int ok;
    while (*p == ' ' || *p == '\t') p++;
    name_start = p;
    while (isalnum((unsigned char)*p) || *p == '_') p++;
    name_len = (size_t)(p - name_start);
    if (name_len == 0) {
        diag_set(diag, "HY000", 0, "malformed {fn ...} escape");
        return 0;
    }
    name = vz_strndup(name_start, name_len);
    while (*p == ' ' || *p == '\t') p++;
    if (*p != '(') {
        /* Bare {fn CURDATE} style is not standard ODBC; treat a
         * parenthesis-free known nullary function as a call. */
        arg_text = vz_strdup("");
    } else {
        const char *close = strrchr(p, ')');
        if (close == NULL) {
            diag_set(diag, "HY000", 0,
                     "malformed {fn %s(...)} escape", name);
            free(name);
            return 0;
        }
        arg_text = vz_strndup(p + 1, (size_t)(close - (p + 1)));
    }
    if (name == NULL || arg_text == NULL) {
        free(name);
        free(arg_text);
        diag_set(diag, "HY001", 0, "out of memory");
        return 0;
    }
    args = split_fn_args(arg_text, &nargs);
    free(arg_text);
    if (args == NULL && nargs != 0) {
        free(name);
        diag_set(diag, "HY001", 0, "out of memory");
        return 0;
    }
    ok = translate_fn(diag, out, name, args, nargs, database_name);
    free_fn_args(args, nargs);
    free(name);
    return ok;
}

static char *translate_escapes(VzDiag *diag, const char *sql,
                               const char *database_name) {
    VzBuf out;
    size_t i = 0;
    buf_init(&out);
    while (sql[i]) {
        char c = sql[i];
        if (c == '\'' || c == '"') {
            char quote = c;
            buf_u8(&out, (unsigned char)c);
            i++;
            while (sql[i]) {
                buf_u8(&out, (unsigned char)sql[i]);
                if (sql[i] == quote) {
                    if (sql[i + 1] == quote) {
                        buf_u8(&out, (unsigned char)quote);
                        i += 2;
                        continue;
                    }
                    i++;
                    break;
                }
                i++;
            }
            continue;
        }
        if (c == '-' && sql[i + 1] == '-') {
            while (sql[i] && sql[i] != '\n')
                buf_u8(&out, (unsigned char)sql[i++]);
            continue;
        }
        if (c == '/' && sql[i + 1] == '*') {
            buf_u8(&out, '/');
            buf_u8(&out, '*');
            i += 2;
            while (sql[i] && !(sql[i] == '*' && sql[i + 1] == '/'))
                buf_u8(&out, (unsigned char)sql[i++]);
            if (sql[i]) {
                buf_u8(&out, '*');
                buf_u8(&out, '/');
                i += 2;
            }
            continue;
        }
        if (c != '{') {
            buf_u8(&out, (unsigned char)c);
            i++;
            continue;
        }
        /* Possible escape: { keyword ... } */
        {
            size_t j = i + 1, kw_start, kw_len, close;
            const char *kw;
            int known;
            while (sql[j] == ' ' || sql[j] == '\t') j++;
            kw_start = j;
            while (isalpha((unsigned char)sql[j])) j++;
            kw = sql + kw_start;
            kw_len = j - kw_start;
            known = escape_keyword_is(kw, kw_len, "d") ||
                    escape_keyword_is(kw, kw_len, "t") ||
                    escape_keyword_is(kw, kw_len, "ts") ||
                    escape_keyword_is(kw, kw_len, "fn") ||
                    escape_keyword_is(kw, kw_len, "call") ||
                    escape_keyword_is(kw, kw_len, "oj") ||
                    escape_keyword_is(kw, kw_len, "escape") ||
                    escape_keyword_is(kw, kw_len, "guid");
            if (!known) {
                /* Not an ODBC escape (e.g. a literal brace): copy
                 * it and let the server judge the SQL. Also covers
                 * "{?=call ...}" only when '?' follows — handled
                 * below before this point is not possible, so check
                 * that form explicitly. */
                if (sql[i + 1] == '?') {
                    diag_set(diag, "0A000", 0,
                             "{?=call ...} return-value escapes are "
                             "not supported (no output parameters)");
                    buf_free(&out);
                    return NULL;
                }
                buf_u8(&out, '{');
                i++;
                continue;
            }
            close = escape_find_close(sql + i);
            if (close == (size_t)-1) {
                diag_set(diag, "HY000", 0,
                         "unterminated ODBC escape sequence");
                buf_free(&out);
                return NULL;
            }
            {
                char *inner_raw = vz_strndup(sql + j, close - (j - i));
                char *inner;
                if (inner_raw == NULL) {
                    diag_set(diag, "HY001", 0, "out of memory");
                    buf_free(&out);
                    return NULL;
                }
                inner = translate_escapes(diag, inner_raw,
                                          database_name);
                free(inner_raw);
                if (inner == NULL) {
                    buf_free(&out);
                    return NULL;
                }
                if (escape_keyword_is(kw, kw_len, "d") ||
                    escape_keyword_is(kw, kw_len, "t") ||
                    escape_keyword_is(kw, kw_len, "ts") ||
                    escape_keyword_is(kw, kw_len, "guid")) {
                    const char *type =
                        escape_keyword_is(kw, kw_len, "d") ? "date"
                        : escape_keyword_is(kw, kw_len, "t") ? "time"
                        : escape_keyword_is(kw, kw_len, "ts")
                            ? "timestamp" : NULL;
                    const char *p = inner;
                    while (*p == ' ' || *p == '\t') p++;
                    if (*p != '\'') {
                        diag_set(diag, "HY000", 0,
                                 "malformed ODBC literal escape "
                                 "(expected a quoted literal)");
                        free(inner);
                        buf_free(&out);
                        return NULL;
                    }
                    if (type != NULL &&
                        escape_keyword_is(kw, kw_len, "t"))
                        /* The server has DATE/TIMESTAMP literals
                         * but no TIME literal; CAST is equivalent. */
                        buf_printf(&out, "cast(%s as time)", p);
                    else if (type != NULL)
                        buf_printf(&out, "%s %s", type, p);
                    else
                        buf_printf(&out, "cast(%s as uuid)", p);
                } else if (escape_keyword_is(kw, kw_len, "fn")) {
                    if (!translate_fn_group(diag, &out, inner,
                                            database_name)) {
                        free(inner);
                        buf_free(&out);
                        return NULL;
                    }
                } else if (escape_keyword_is(kw, kw_len, "call")) {
                    buf_printf(&out, "call %s", inner);
                } else if (escape_keyword_is(kw, kw_len, "oj")) {
                    /* Outer-join escape: emit the join text with
                     * the OUTER keyword dropped (the server speaks
                     * LEFT/RIGHT/FULL JOIN). Word-boundary,
                     * case-insensitive removal outside literals is
                     * approximated by the recursive translation
                     * above plus this scan. */
                    size_t k = 0;
                    while (inner[k]) {
                        if ((k == 0 || inner[k - 1] == ' ') &&
                            (inner[k] == 'O' || inner[k] == 'o') &&
                            vz_strcasecmp(
                                (char[]){inner[k], inner[k + 1],
                                         inner[k + 2], inner[k + 3],
                                         inner[k + 4], '\0'},
                                "outer") == 0 &&
                            (inner[k + 5] == ' ' ||
                             inner[k + 5] == '\t')) {
                            k += 5;
                            continue;
                        }
                        buf_u8(&out, (unsigned char)inner[k++]);
                    }
                } else { /* escape */
                    const char *p = inner;
                    while (*p == ' ' || *p == '\t') p++;
                    if (strcmp(p, "'\\\\'") == 0) {
                        /* Backslash is the server's LIKE escape
                         * already; nothing to emit. */
                    } else {
                        diag_set(diag, "0A000", 0,
                                 "{escape %s}: only the backslash "
                                 "LIKE escape is supported", p);
                        free(inner);
                        buf_free(&out);
                        return NULL;
                    }
                }
                free(inner);
            }
            i += close + 1;
        }
    }
    buf_u8(&out, 0);
    if (out.oom) {
        buf_free(&out);
        diag_set(diag, "HY001", 0, "out of memory");
        return NULL;
    }
    return (char *)out.data;
}

/* Translate unless SQL_ATTR_NOSCAN is set on the statement. Takes
 * ownership of sql; returns the (possibly new) SQL or NULL with the
 * statement diag set. */
static char *stmt_translate_sql(VzStmt *stmt, char *sql) {
    char *translated;
    if (stmt->noscan) return sql;
    translated = translate_escapes(&stmt->diag, sql,
                                   stmt->dbc->database_name);
    free(sql);
    return translated;
}

/* Build the parameter values to send. expected_count is the number
 * of parameter markers in the statement (from PREPARED for prepared
 * execution, counted from the SQL text for direct execution); a
 * marker with no bound parameter is an error (07002), per ODBC. */
static SQLRETURN build_param_values(VzStmt *stmt, long expected_count,
                                    VzValue **values_out,
                                    size_t *count_out) {
    size_t count, i;
    VzValue *values;
    *values_out = NULL;
    *count_out = 0;
    count = expected_count >= 0 ? (size_t)expected_count : 0;
    values = (VzValue *)calloc(count ? count : 1, sizeof(VzValue));
    if (values == NULL) {
        diag_set(&stmt->diag, "HY001", 0, "out of memory");
        return SQL_ERROR;
    }
    for (i = 0; i < count; i++) value_init(&values[i]);
    for (i = 0; i < count; i++) {
        if (i >= stmt->n_params || !stmt->params[i].bound) {
            diag_set(&stmt->diag, "07002", 0,
                     "parameter %u is not bound", (unsigned)(i + 1));
            goto fail;
        }
        if (stmt->params[i].io_type == SQL_PARAM_OUTPUT ||
            stmt->params[i].io_type == SQL_RETURN_VALUE) {
            diag_set(&stmt->diag, "0A000", 0,
                     "output/return parameters are not supported "
                     "(VAZI has no stored-procedure output parameters)");
            goto fail;
        }
        if (param_to_value(stmt, &stmt->params[i],
                           (SQLUSMALLINT)(i + 1), &values[i]) != SQL_SUCCESS)
            goto fail;
    }
    *values_out = values;
    *count_out = count;
    return SQL_SUCCESS;
fail:
    for (i = 0; i < count; i++) value_clear(&values[i]);
    free(values);
    return SQL_ERROR;
}

static void free_param_values(VzValue *values, size_t count) {
    size_t i;
    if (values == NULL) return;
    for (i = 0; i < count; i++) value_clear(&values[i]);
    free(values);
}


/* SQL_ATTR_MAX_ROWS: drop materialised rows beyond the limit
 * (0 = no limit). The server has already streamed the full result;
 * this bounds what the application can fetch, per the attribute's
 * contract. DML rows-affected is not affected. */
static void result_apply_max_rows(VzStmt *stmt, VzResult *result) {
    size_t i, j;
    if (stmt->max_rows == 0) return;
    if (result->n_rows <= (size_t)stmt->max_rows) return;
    for (i = (size_t)stmt->max_rows; i < result->n_rows; i++) {
        for (j = 0; j < result->n_cols; j++)
            value_clear(&result->rows[i][j]);
        free(result->rows[i]);
        result->rows[i] = NULL;
    }
    result->n_rows = (size_t)stmt->max_rows;
}

/* SQL_ATTR_QUERY_TIMEOUT (seconds, 0 = no timeout): applied as the
 * socket send/receive timeout for the duration of one wire
 * operation. Caller holds the connection lock. A timeout leaves the
 * stream desynchronised, so the connection is closed (the usual
 * ODBC outcome) and the diag is HYT00. */
static void stmt_timeout_begin(VzStmt *stmt) {
    stmt->dbc->last_io_timed_out = 0;
    if (stmt->query_timeout > 0)
        set_socket_timeouts(stmt->dbc->sock,
                            stmt->query_timeout > 0x7fffffffUL
                                ? 0x7fffffff
                                : (int)stmt->query_timeout);
}

static void stmt_timeout_end(VzStmt *stmt) {
    if (stmt->query_timeout > 0 && stmt->dbc->sock != VZ_INVALID_SOCKET)
        set_socket_timeouts(stmt->dbc->sock,
                            stmt->dbc->connection_timeout);
}

static SQLRETURN stmt_transport_error(VzStmt *stmt, const char *what) {
    if (stmt->dbc->last_io_timed_out) {
        diag_set(&stmt->diag, "HYT00", 0,
                 "query timeout expired (%lu seconds) during %s; "
                 "the connection was closed",
                 (unsigned long)stmt->query_timeout, what);
    } else {
        diag_set(&stmt->diag, "08S01", 0,
                 "connection to the server was lost during %s", what);
    }
    return SQL_ERROR;
}

/* Execute SQL text (QUERY) or a prepared id (EXECUTE) on a statement,
 * materialising the result. Caller does NOT hold the lock. */
static SQLRETURN stmt_execute_wire(VzStmt *stmt, const char *sql,
                                   int use_prepared) {
    VzDbc *dbc = stmt->dbc;
    VzValue *values = NULL;
    size_t n_values = 0, i;
    VzBuf payload;
    VzServerError err;
    int rc;
    SQLRETURN ret;

    if (!dbc->connected) {
        diag_set(&stmt->diag, "08003", 0, "connection is not open");
        return SQL_ERROR;
    }
    if (build_param_values(stmt,
                           use_prepared ? (long)stmt->param_count
                                        : (long)count_placeholders(sql),
                           &values, &n_values) != SQL_SUCCESS)
        return SQL_ERROR;

    buf_init(&payload);
    if (use_prepared) {
        buf_u64be(&payload, stmt->prepared_id);
    } else {
        buf_str(&payload, sql);
    }
    buf_u32be(&payload, (uint32_t)n_values);
    for (i = 0; i < n_values; i++) value_encode_wire(&payload, &values[i]);
    free_param_values(values, n_values);
    if (payload.oom) {
        buf_free(&payload);
        diag_set(&stmt->diag, "HY001", 0, "out of memory");
        return SQL_ERROR;
    }

    dbc_lock(dbc);
    stmt_timeout_begin(stmt);
    ret = dbc_ensure_transaction(dbc, &stmt->diag);
    if (ret != SQL_SUCCESS) {
        stmt_timeout_end(stmt);
        dbc_unlock(dbc);
        buf_free(&payload);
        return ret;
    }
    result_clear(&stmt->result);
    stmt->has_result = 0;
    stmt->cursor = -1;
    stmt->cursor_open = 0;
    rc = vz_run_query(dbc, use_prepared ? MSG_EXECUTE : MSG_QUERY,
                      &payload, &stmt->result, &err);
    buf_free(&payload);
    stmt_timeout_end(stmt);
    dbc_unlock(dbc);

    if (rc == 1) {
        result_apply_max_rows(stmt, &stmt->result);
        infer_column_types(&stmt->result);
        stmt->has_result = 1;
        stmt->cursor_open = stmt->result.n_cols > 0;
        diag_clear(&stmt->diag);
        return SQL_SUCCESS;
    }
    if (rc == 0) {
        diag_set(&stmt->diag, sqlstate_for_vazi_code(err.code),
                 (SQLINTEGER)err.code, "%s", err.message);
        free(err.message);
        return SQL_ERROR;
    }
    if (rc == -2) {
        diag_set(&stmt->diag, "HY001", 0,
                 "out of memory while receiving the result set; "
                 "connection closed");
        return SQL_ERROR;
    }
    return stmt_transport_error(stmt, "execution");
}

/* Run an internal query (catalog functions) into a fresh result.
 * Caller does NOT hold the lock. */
static SQLRETURN run_internal_query(VzStmt *stmt, const char *sql,
                                   VzResult *result) {
    VzDbc *dbc = stmt->dbc;
    VzBuf payload;
    VzServerError err;
    int rc;
    SQLRETURN ret;
    if (!dbc->connected) {
        diag_set(&stmt->diag, "08003", 0, "connection is not open");
        return SQL_ERROR;
    }
    buf_init(&payload);
    buf_str(&payload, sql);
    buf_u32be(&payload, 0); /* no parameters */
    if (payload.oom) {
        buf_free(&payload);
        diag_set(&stmt->diag, "HY001", 0, "out of memory");
        return SQL_ERROR;
    }
    dbc_lock(dbc);
    stmt_timeout_begin(stmt);
    ret = dbc_ensure_transaction(dbc, &stmt->diag);
    if (ret != SQL_SUCCESS) {
        stmt_timeout_end(stmt);
        dbc_unlock(dbc);
        buf_free(&payload);
        return ret;
    }
    rc = vz_run_query(dbc, MSG_QUERY, &payload, result, &err);
    buf_free(&payload);
    stmt_timeout_end(stmt);
    dbc_unlock(dbc);
    if (rc == 1) return SQL_SUCCESS;
    if (rc == 0) {
        diag_set(&stmt->diag, sqlstate_for_vazi_code(err.code),
                 (SQLINTEGER)err.code, "%s", err.message);
        free(err.message);
        return SQL_ERROR;
    }
    if (rc == -2) {
        diag_set(&stmt->diag, "HY001", 0,
                 "out of memory while receiving the result set");
        return SQL_ERROR;
    }
    return stmt_transport_error(stmt, "catalog query");
}

/* ------------------------------------------------------------------ */
/* Output helpers                                                      */
/* ------------------------------------------------------------------ */

/* Copy a NUL-terminated string into an ODBC character buffer.
 * Returns SQL_SUCCESS, or SQL_SUCCESS_WITH_INFO (01004) on
 * truncation. *len_out always receives the full length. */
static SQLRETURN copy_out_string(VzDiag *diag, const char *src,
                                 SQLCHAR *dst, SQLSMALLINT buffer_length,
                                 SQLSMALLINT *len_out) {
    size_t full = strlen(src);
    if (len_out) *len_out = (SQLSMALLINT)full;
    if (dst != NULL && buffer_length > 0) {
        size_t copy = full;
        if (copy > (size_t)buffer_length - 1)
            copy = (size_t)buffer_length - 1;
        memcpy(dst, src, copy);
        dst[copy] = '\0';
        if (copy < full) {
            diag_set(diag, "01004", 0, "string data, right truncated");
            return SQL_SUCCESS_WITH_INFO;
        }
    } else if (full > 0 && buffer_length == 0 && dst != NULL) {
        diag_set(diag, "01004", 0, "string data, right truncated");
        return SQL_SUCCESS_WITH_INFO;
    }
    return SQL_SUCCESS;
}

static SQLRETURN copy_out_wstring(VzDiag *diag, const char *src_utf8,
                                  SQLWCHAR *dst, SQLSMALLINT buffer_length,
                                  SQLSMALLINT *len_out) {
    /* buffer_length / len_out are in characters for wide APIs
     * (SQLDescribeColW etc.), except SQLGetDiagRecW where they are
     * also character counts. */
    int truncated = 0;
    size_t units = utf8_to_utf16_buf(src_utf8, strlen(src_utf8), dst,
                                     buffer_length > 0
                                         ? (size_t)buffer_length *
                                               sizeof(SQLWCHAR)
                                         : 0,
                                     &truncated);
    if (len_out) *len_out = (SQLSMALLINT)units;
    if (truncated) {
        diag_set(diag, "01004", 0, "string data, right truncated");
        return SQL_SUCCESS_WITH_INFO;
    }
    return SQL_SUCCESS;
}

/* Extract an input string argument (SQL_NTS aware). Returns malloc'd
 * copy or NULL when the argument itself is NULL. */
static char *input_string(const SQLCHAR *s, SQLINTEGER length) {
    if (s == NULL) return NULL;
    if (length == SQL_NTS) return vz_strdup((const char *)s);
    if (length < 0) return vz_strdup((const char *)s);
    return vz_strndup((const char *)s, (size_t)length);
}

static char *input_wstring(const SQLWCHAR *s, SQLINTEGER length) {
    if (s == NULL) return NULL;
    if (length == SQL_NTS) return utf16_to_utf8(s, -1);
    if (length < 0) return utf16_to_utf8(s, -1);
    return utf16_to_utf8(s, (long)length);
}

/* ------------------------------------------------------------------ */
/* Value -> application C buffer (SQLFetch bindings / SQLGetData)      */
/* ------------------------------------------------------------------ */

/* Convert one value. offset/chunking applies to SQL_C_CHAR,
 * SQL_C_WCHAR and SQL_C_BINARY (SQLGetData continuation); pass
 * offset 0 and allow_chunk 0 for bound columns.
 * Returns SQL_SUCCESS / SQL_SUCCESS_WITH_INFO (01004 truncation or
 * 01S07 fraction truncated) / SQL_ERROR. *next_offset receives the
 * continuation offset, or (size_t)-1 when fully delivered. */
static SQLRETURN convert_value(VzStmt *stmt, const VzValue *v,
                               SQLSMALLINT c_type, SQLPOINTER target,
                               SQLLEN buffer_length, SQLLEN *ind_ptr,
                               size_t offset, size_t *next_offset) {
    *next_offset = (size_t)-1;
    if (c_type == SQL_C_DEFAULT) {
        /* Default C type follows the value's own type. */
        switch (v->tag) {
            case VZ_BOOL: c_type = SQL_C_BIT; break;
            case VZ_INT16: c_type = SQL_C_SSHORT; break;
            case VZ_INT32: c_type = SQL_C_SLONG; break;
            case VZ_INT64: c_type = SQL_C_SBIGINT; break;
            case VZ_UINT64: c_type = SQL_C_UBIGINT; break;
            case VZ_FLOAT32: c_type = SQL_C_FLOAT; break;
            case VZ_FLOAT64: c_type = SQL_C_DOUBLE; break;
            case VZ_BINARY: c_type = SQL_C_BINARY; break;
            case VZ_UUID: c_type = SQL_C_GUID; break;
            case VZ_DATE: c_type = SQL_C_TYPE_DATE; break;
            case VZ_TIME: c_type = SQL_C_TYPE_TIME; break;
            case VZ_TIMESTAMP:
            case VZ_TIMESTAMPTZ: c_type = SQL_C_TYPE_TIMESTAMP; break;
            default: c_type = SQL_C_CHAR; break;
        }
    }
    if (v->tag == VZ_NULL) {
        if (ind_ptr == NULL) {
            diag_set(&stmt->diag, "22002", 0,
                     "NULL value fetched into a buffer with no "
                     "indicator variable");
            return SQL_ERROR;
        }
        *ind_ptr = SQL_NULL_DATA;
        return SQL_SUCCESS;
    }
    if (target == NULL && c_type != SQL_C_CHAR && c_type != SQL_C_WCHAR &&
        c_type != SQL_C_BINARY) {
        diag_set(&stmt->diag, "HY009", 0, "NULL target buffer");
        return SQL_ERROR;
    }

    switch (c_type) {
        case SQL_C_CHAR:
        case SQL_C_WCHAR: {
            VzBuf text;
            SQLRETURN ret = SQL_SUCCESS;
            buf_init(&text);
            if (v->tag == VZ_BINARY) {
                /* ODBC conversion table: binary -> character is the
                 * hexadecimal representation. */
                size_t i;
                for (i = 0; i < v->bin_len; i++)
                    buf_printf(&text, "%02x", v->bin[i]);
            } else {
                value_to_text(&text, v);
            }
            if (text.oom) {
                buf_free(&text);
                diag_set(&stmt->diag, "HY001", 0, "out of memory");
                return SQL_ERROR;
            }
            /* SQL_ATTR_MAX_LENGTH caps the total character/binary
             * data returned for the column (0 = no cap). The cap is
             * not an error and is not signalled with 01004; buffer
             * truncation within the capped length still is. */
            if (stmt->max_length > 0 && text.len > (size_t)stmt->max_length)
                text.len = (size_t)stmt->max_length;
            if (offset > text.len) offset = text.len;
            if (c_type == SQL_C_CHAR) {
                size_t remaining = text.len - offset;
                if (ind_ptr) *ind_ptr = (SQLLEN)remaining;
                if (target != NULL && buffer_length > 0) {
                    size_t copy = remaining;
                    if (copy > (size_t)buffer_length - 1)
                        copy = (size_t)buffer_length - 1;
                    memcpy(target, text.data + offset, copy);
                    ((char *)target)[copy] = '\0';
                    if (copy < remaining) {
                        *next_offset = offset + copy;
                        diag_set(&stmt->diag, "01004", 0,
                                 "string data, right truncated");
                        ret = SQL_SUCCESS_WITH_INFO;
                    }
                } else if (remaining > 0) {
                    *next_offset = offset;
                    diag_set(&stmt->diag, "01004", 0,
                             "string data, right truncated");
                    ret = SQL_SUCCESS_WITH_INFO;
                }
            } else {
                int truncated = 0;
                size_t units;
                /* Chunking wide data by byte offset into the UTF-8
                 * text is only exact at code-point boundaries; the
                 * offset we hand back is the byte position after the
                 * last fully written code point. */
                const char *start = (const char *)text.data + offset;
                size_t remaining = text.len - offset;
                units = utf8_to_utf16_buf(start, remaining,
                                          (SQLWCHAR *)target,
                                          buffer_length > 0
                                              ? (size_t)buffer_length
                                              : 0,
                                          &truncated);
                if (ind_ptr)
                    *ind_ptr = (SQLLEN)(units * sizeof(SQLWCHAR));
                if (truncated) {
                    /* Advance past the code points that fit. */
                    size_t cap_units = buffer_length > 0
                        ? (size_t)buffer_length / sizeof(SQLWCHAR) : 0;
                    size_t used_units = 0, pos = 0;
                    while (pos < remaining) {
                        uint32_t cp;
                        size_t n = utf8_decode(
                            (const unsigned char *)start + pos,
                            remaining - pos, &cp);
                        size_t need = cp >= 0x10000 ? 2 : 1;
                        if (n == 0) break;
                        if (used_units + need >= cap_units) break;
                        used_units += need;
                        pos += n;
                    }
                    *next_offset = offset + pos;
                    diag_set(&stmt->diag, "01004", 0,
                             "string data, right truncated");
                    ret = SQL_SUCCESS_WITH_INFO;
                }
            }
            buf_free(&text);
            return ret;
        }
        case SQL_C_BINARY: {
            const unsigned char *src;
            size_t src_len;
            VzBuf text;
            buf_init(&text);
            if (v->tag == VZ_BINARY) {
                src = v->bin;
                src_len = v->bin_len;
            } else if (v->tag == VZ_UUID) {
                src = v->uuid;
                src_len = 16;
            } else if (v->tag == VZ_TEXT || v->tag == VZ_JSON ||
                       v->tag == VZ_EMAIL || v->tag == VZ_PHONE ||
                       v->tag == VZ_ENUM) {
                src = (const unsigned char *)v->text;
                src_len = v->text_len;
            } else {
                diag_set(&stmt->diag, "07006", 0,
                         "restricted data type attribute violation: "
                         "value cannot be converted to SQL_C_BINARY");
                return SQL_ERROR;
            }
            if (stmt->max_length > 0 &&
                src_len > (size_t)stmt->max_length)
                src_len = (size_t)stmt->max_length;
            if (offset > src_len) offset = src_len;
            {
                size_t remaining = src_len - offset;
                SQLRETURN ret = SQL_SUCCESS;
                if (ind_ptr) *ind_ptr = (SQLLEN)remaining;
                if (target != NULL && buffer_length > 0) {
                    size_t copy = remaining;
                    if (copy > (size_t)buffer_length)
                        copy = (size_t)buffer_length;
                    memcpy(target, src + offset, copy);
                    if (copy < remaining) {
                        *next_offset = offset + copy;
                        diag_set(&stmt->diag, "01004", 0,
                                 "string data, right truncated");
                        ret = SQL_SUCCESS_WITH_INFO;
                    }
                } else if (remaining > 0) {
                    *next_offset = offset;
                    diag_set(&stmt->diag, "01004", 0,
                             "string data, right truncated");
                    ret = SQL_SUCCESS_WITH_INFO;
                }
                buf_free(&text);
                return ret;
            }
        }
        case SQL_C_BIT: {
            int b;
            if (v->tag == VZ_BOOL) {
                b = v->i64 ? 1 : 0;
            } else if (v->tag == VZ_TEXT || v->tag == VZ_ENUM) {
                if (!v->text || !parse_bool_text(v->text, &b)) {
                    diag_set(&stmt->diag, "22018", 0,
                             "value cannot be converted to SQL_C_BIT");
                    return SQL_ERROR;
                }
            } else {
                vz_i128 x;
                int frac;
                if (!value_as_i128(v, &x, &frac) || (x != 0 && x != 1)) {
                    diag_set(&stmt->diag, "22003", 0,
                             "numeric value out of range for SQL_C_BIT");
                    return SQL_ERROR;
                }
                b = (int)x;
            }
            *(unsigned char *)target = (unsigned char)b;
            if (ind_ptr) *ind_ptr = 1;
            return SQL_SUCCESS;
        }
        case SQL_C_TINYINT:
        case SQL_C_STINYINT:
        case SQL_C_UTINYINT:
        case SQL_C_SHORT:
        case SQL_C_SSHORT:
        case SQL_C_USHORT:
        case SQL_C_LONG:
        case SQL_C_SLONG:
        case SQL_C_ULONG:
        case SQL_C_SBIGINT:
        case SQL_C_UBIGINT: {
            vz_i128 x;
            int frac = 0;
            int is_unsigned = (c_type == SQL_C_UTINYINT ||
                               c_type == SQL_C_USHORT ||
                               c_type == SQL_C_ULONG ||
                               c_type == SQL_C_UBIGINT);
            int nbytes = (c_type == SQL_C_TINYINT ||
                          c_type == SQL_C_STINYINT ||
                          c_type == SQL_C_UTINYINT) ? 1
                         : (c_type == SQL_C_SHORT ||
                            c_type == SQL_C_SSHORT ||
                            c_type == SQL_C_USHORT) ? 2
                         : (c_type == SQL_C_LONG ||
                            c_type == SQL_C_SLONG ||
                            c_type == SQL_C_ULONG) ? 4 : 8;
            vz_i128 lo, hi;
            if (!value_as_i128(v, &x, &frac)) {
                diag_set(&stmt->diag, "22018", 0,
                         "value cannot be converted to an integer type");
                return SQL_ERROR;
            }
            if (is_unsigned) {
                lo = 0;
                hi = (vz_i128)(((vz_u128)1 << (nbytes * 8)) - 1);
            } else {
                hi = (vz_i128)(((vz_u128)1 << (nbytes * 8 - 1)) - 1);
                lo = -hi - 1;
            }
            if (x < lo || x > hi) {
                diag_set(&stmt->diag, "22003", 0,
                         "numeric value out of range");
                return SQL_ERROR;
            }
            {
                uint64_t bits = (uint64_t)x;
                int i;
                unsigned char *dst = (unsigned char *)target;
                for (i = 0; i < nbytes; i++)
                    dst[i] = (unsigned char)(bits >> (8 * i));
            }
            if (ind_ptr) *ind_ptr = nbytes;
            if (frac) {
                diag_set(&stmt->diag, "01S07", 0,
                         "fractional truncation");
                return SQL_SUCCESS_WITH_INFO;
            }
            return SQL_SUCCESS;
        }
        case SQL_C_FLOAT:
        case SQL_C_DOUBLE: {
            double x;
            if (!value_as_double(v, &x)) {
                diag_set(&stmt->diag, "22018", 0,
                         "value cannot be converted to a floating-point "
                         "type");
                return SQL_ERROR;
            }
            if (c_type == SQL_C_FLOAT) {
                float f = (float)x;
                memcpy(target, &f, 4);
                if (ind_ptr) *ind_ptr = 4;
            } else {
                memcpy(target, &x, 8);
                if (ind_ptr) *ind_ptr = 8;
            }
            return SQL_SUCCESS;
        }
        case SQL_C_TYPE_DATE: {
            DATE_STRUCT ds;
            int64_t days;
            long y;
            int m, d;
            if (v->tag == VZ_DATE) days = v->i64;
            else if (v->tag == VZ_TIMESTAMP)
                days = v->i64 / 86400000000LL -
                       (v->i64 % 86400000000LL < 0 ? 1 : 0);
            else if (v->tag == VZ_TIMESTAMPTZ) {
                int64_t local = v->micros +
                                (int64_t)v->offset_minutes * 60000000LL;
                days = local / 86400000000LL -
                       (local % 86400000000LL < 0 ? 1 : 0);
            } else if (v->tag == VZ_TEXT && v->text &&
                       parse_date_text(v->text, &days)) {
                /* parsed above */
            } else {
                diag_set(&stmt->diag, "07006", 0,
                         "value cannot be converted to SQL_C_TYPE_DATE");
                return SQL_ERROR;
            }
            days_to_ymd(days, &y, &m, &d);
            ds.year = (SQLSMALLINT)y;
            ds.month = (SQLUSMALLINT)m;
            ds.day = (SQLUSMALLINT)d;
            memcpy(target, &ds, sizeof(ds));
            if (ind_ptr) *ind_ptr = (SQLLEN)sizeof(ds);
            return SQL_SUCCESS;
        }
        case SQL_C_TYPE_TIME: {
            TIME_STRUCT ts;
            int64_t micros;
            if (v->tag == VZ_TIME) micros = v->i64;
            else if (v->tag == VZ_TIMESTAMP) {
                micros = v->i64 % 86400000000LL;
                if (micros < 0) micros += 86400000000LL;
            } else if (v->tag == VZ_TIMESTAMPTZ) {
                int64_t local = v->micros +
                                (int64_t)v->offset_minutes * 60000000LL;
                micros = local % 86400000000LL;
                if (micros < 0) micros += 86400000000LL;
            } else if (v->tag == VZ_TEXT && v->text &&
                       parse_time_text(v->text, &micros)) {
                /* parsed above */
            } else {
                diag_set(&stmt->diag, "07006", 0,
                         "value cannot be converted to SQL_C_TYPE_TIME");
                return SQL_ERROR;
            }
            ts.hour = (SQLUSMALLINT)(micros / 3600000000LL);
            ts.minute = (SQLUSMALLINT)((micros / 60000000LL) % 60);
            ts.second = (SQLUSMALLINT)((micros / 1000000LL) % 60);
            memcpy(target, &ts, sizeof(ts));
            if (ind_ptr) *ind_ptr = (SQLLEN)sizeof(ts);
            return SQL_SUCCESS;
        }
        case SQL_C_TYPE_TIMESTAMP: {
            TIMESTAMP_STRUCT ts;
            int64_t micros;
            long y;
            int m, d;
            int64_t days, rem;
            if (v->tag == VZ_TIMESTAMP) micros = v->i64;
            else if (v->tag == VZ_TIMESTAMPTZ)
                micros = v->micros +
                         (int64_t)v->offset_minutes * 60000000LL;
            else if (v->tag == VZ_DATE) micros = v->i64 * 86400000000LL;
            else if (v->tag == VZ_TEXT && v->text &&
                     parse_timestamp_text(v->text, &micros)) {
                /* parsed above */
            } else {
                diag_set(&stmt->diag, "07006", 0,
                         "value cannot be converted to "
                         "SQL_C_TYPE_TIMESTAMP");
                return SQL_ERROR;
            }
            days = micros / 86400000000LL;
            rem = micros % 86400000000LL;
            if (rem < 0) { rem += 86400000000LL; days--; }
            days_to_ymd(days, &y, &m, &d);
            ts.year = (SQLSMALLINT)y;
            ts.month = (SQLUSMALLINT)m;
            ts.day = (SQLUSMALLINT)d;
            ts.hour = (SQLUSMALLINT)(rem / 3600000000LL);
            ts.minute = (SQLUSMALLINT)((rem / 60000000LL) % 60);
            ts.second = (SQLUSMALLINT)((rem / 1000000LL) % 60);
            ts.fraction = (SQLUINTEGER)((rem % 1000000LL) * 1000);
            memcpy(target, &ts, sizeof(ts));
            if (ind_ptr) *ind_ptr = (SQLLEN)sizeof(ts);
            return SQL_SUCCESS;
        }
        case SQL_C_NUMERIC: {
            SQL_NUMERIC_STRUCT ns;
            vz_i128 scaled;
            int scale, i;
            vz_u128 mag;
            if (v->tag == VZ_DECIMAL || v->tag == VZ_LENGTH ||
                v->tag == VZ_WEIGHT || v->tag == VZ_TEMPERATURE ||
                v->tag == VZ_DURATION) {
                scaled = v->i128;
                scale = v->scale;
            } else if (v->tag == VZ_MONEY) {
                scaled = v->i128;
                scale = 2;
            } else if (v->tag == VZ_PERCENTAGE) {
                scaled = (vz_i128)v->i64;
                scale = 2;
            } else {
                int frac;
                if (!value_as_i128(v, &scaled, &frac)) {
                    diag_set(&stmt->diag, "22018", 0,
                             "value cannot be converted to "
                             "SQL_C_NUMERIC");
                    return SQL_ERROR;
                }
                scale = 0;
            }
            memset(&ns, 0, sizeof(ns));
            mag = u128_abs(scaled);
            {
                vz_u128 tmp = mag;
                int digits = 0;
                if (tmp == 0) digits = 1;
                while (tmp > 0) { digits++; tmp /= 10; }
                ns.precision = (SQLCHAR)(digits > 38 ? 38 : digits);
            }
            ns.scale = (SQLCHAR)(scale < 0 ? 0 : scale);
            if (scale < 0) {
                int k;
                for (k = 0; k < -scale; k++) mag *= 10;
            }
            ns.sign = scaled < 0 ? 0 : 1;
            for (i = 0; i < SQL_MAX_NUMERIC_LEN; i++) {
                ns.val[i] = (SQLCHAR)(mag & 0xFF);
                mag >>= 8;
            }
            memcpy(target, &ns, sizeof(ns));
            if (ind_ptr) *ind_ptr = (SQLLEN)sizeof(ns);
            return SQL_SUCCESS;
        }
        case SQL_C_GUID: {
            SQLGUID g;
            unsigned char uuid[16];
            if (v->tag == VZ_UUID) {
                memcpy(uuid, v->uuid, 16);
            } else if (v->tag == VZ_TEXT && v->text &&
                       parse_uuid_text(v->text, uuid)) {
                /* parsed above */
            } else {
                diag_set(&stmt->diag, "07006", 0,
                         "value cannot be converted to SQL_C_GUID");
                return SQL_ERROR;
            }
            g.Data1 = ((SQLUINTEGER)uuid[0] << 24) |
                      ((SQLUINTEGER)uuid[1] << 16) |
                      ((SQLUINTEGER)uuid[2] << 8) | uuid[3];
            g.Data2 = (SQLUSMALLINT)(((unsigned)uuid[4] << 8) | uuid[5]);
            g.Data3 = (SQLUSMALLINT)(((unsigned)uuid[6] << 8) | uuid[7]);
            memcpy(g.Data4, uuid + 8, 8);
            memcpy(target, &g, sizeof(g));
            if (ind_ptr) *ind_ptr = (SQLLEN)sizeof(g);
            return SQL_SUCCESS;
        }
        default:
            diag_set(&stmt->diag, "HY003", 0,
                     "unsupported C data type %d", (int)c_type);
            return SQL_ERROR;
    }
}

/* ------------------------------------------------------------------ */
/* Handle management                                                   */
/* ------------------------------------------------------------------ */

static void stmt_free_internals(VzStmt *stmt);
static void stmt_close_prepared(VzStmt *stmt);

SQLRETURN SQL_API SQLAllocHandle(SQLSMALLINT handle_type,
                                 SQLHANDLE input_handle,
                                 SQLHANDLE *output_handle) {
    if (output_handle == NULL) return SQL_ERROR;
    *output_handle = NULL;
    switch (handle_type) {
        case SQL_HANDLE_ENV: {
            VzEnv *env = (VzEnv *)calloc(1, sizeof(VzEnv));
            if (env == NULL) return SQL_ERROR;
            diag_clear(&env->diag);
            env->odbc_version = SQL_OV_ODBC3;
            *output_handle = env;
            return SQL_SUCCESS;
        }
        case SQL_HANDLE_DBC: {
            VzDbc *dbc = (VzDbc *)calloc(1, sizeof(VzDbc));
            if (dbc == NULL) return SQL_ERROR;
            diag_clear(&dbc->diag);
            dbc->env = (VzEnv *)input_handle;
            dbc->sock = VZ_INVALID_SOCKET;
            dbc->port = 7654;
            dbc->autocommit = 1;
            dbc->access_mode = SQL_MODE_READ_WRITE;
#if !defined(_WIN32)
            pthread_mutex_init(&dbc->lock, NULL);
#endif
            *output_handle = dbc;
            return SQL_SUCCESS;
        }
        case SQL_HANDLE_STMT: {
            VzDbc *dbc = (VzDbc *)input_handle;
            VzStmt *stmt;
            if (dbc == NULL) return SQL_INVALID_HANDLE;
            stmt = (VzStmt *)calloc(1, sizeof(VzStmt));
            if (stmt == NULL) return SQL_ERROR;
            diag_clear(&stmt->diag);
            stmt->dbc = dbc;
            stmt->param_count = -1;
            stmt->cursor = -1;
            stmt->retrieve_data = 1;
            stmt->row_array_size = 1;
            stmt->paramset_size = 1;
            result_init(&stmt->result);
            dbc_lock(dbc);
            stmt->next = dbc->stmts;
            dbc->stmts = stmt;
            dbc_unlock(dbc);
            *output_handle = stmt;
            return SQL_SUCCESS;
        }
        case SQL_HANDLE_DESC:
            if (input_handle != NULL) {
                VzDbc *dbc = (VzDbc *)input_handle;
                diag_set(&dbc->diag, "0A000", 0,
                         "explicit descriptor handles are not supported "
                         "by the VAZI ODBC driver");
            }
            return SQL_ERROR;
        default:
            return SQL_ERROR;
    }
}

SQLRETURN SQL_API SQLFreeHandle(SQLSMALLINT handle_type, SQLHANDLE handle) {
    if (handle == NULL) return SQL_INVALID_HANDLE;
    switch (handle_type) {
        case SQL_HANDLE_ENV:
            free(handle);
            return SQL_SUCCESS;
        case SQL_HANDLE_DBC: {
            VzDbc *dbc = (VzDbc *)handle;
            VzStmt *stmt;
            /* Freeing a connected handle disconnects it (rolling back
             * any open transaction server-side via BYE). Statement
             * handles owned by this connection are freed too, so the
             * application must not use them afterwards. */
            dbc_lock(dbc);
            dbc_close_socket(dbc, 1);
            stmt = dbc->stmts;
            dbc->stmts = NULL;
            dbc_unlock(dbc);
            while (stmt != NULL) {
                VzStmt *next = stmt->next;
                stmt->next = NULL;
                stmt_free_internals(stmt);
                free(stmt);
                stmt = next;
            }
            free(dbc->host);
            free(dbc->database);
            free(dbc->server_name);
            free(dbc->server_version);
            free(dbc->database_name);
            free(dbc->user_name);
            free(dbc->dsn);
#if !defined(_WIN32)
            pthread_mutex_destroy(&dbc->lock);
#endif
            free(dbc);
            return SQL_SUCCESS;
        }
        case SQL_HANDLE_STMT: {
            VzStmt *stmt = (VzStmt *)handle;
            VzDbc *dbc = stmt->dbc;
            if (dbc != NULL) {
                VzStmt **link;
                dbc_lock(dbc);
                link = &dbc->stmts;
                while (*link != NULL && *link != stmt)
                    link = &(*link)->next;
                if (*link == stmt) *link = stmt->next;
                dbc_unlock(dbc);
                stmt_close_prepared(stmt);
            }
            stmt_free_internals(stmt);
            free(stmt);
            return SQL_SUCCESS;
        }
        default:
            return SQL_ERROR;
    }
}

static void stmt_free_internals(VzStmt *stmt) {
    free(stmt->sql);
    stmt->sql = NULL;
    free(stmt->params);
    stmt->params = NULL;
    stmt->n_params = 0;
    free(stmt->bindings);
    stmt->bindings = NULL;
    stmt->n_bindings = 0;
    free(stmt->getdata_offset);
    stmt->getdata_offset = NULL;
    stmt->getdata_cap = 0;
    free(stmt->cursor_name);
    stmt->cursor_name = NULL;
    result_clear(&stmt->result);
    stmt->has_result = 0;
    stmt->cursor = -1;
    stmt->cursor_open = 0;
}

/* Best-effort CLOSE_PREPARED for a server-side prepared statement. */
static void stmt_close_prepared(VzStmt *stmt) {
    VzDbc *dbc = stmt->dbc;
    if (!stmt->has_prepared) return;
    stmt->has_prepared = 0;
    if (dbc == NULL || !dbc->connected) return;
    {
        VzBuf payload;
        unsigned char *reply = NULL;
        size_t reply_len = 0;
        VzServerError err;
        buf_init(&payload);
        buf_u64be(&payload, stmt->prepared_id);
        dbc_lock(dbc);
        if (dbc->connected)
            (void)vz_request(dbc, MSG_CLOSE_PREPARED, &payload, MSG_OK,
                             &reply, &reply_len, &err);
        dbc_unlock(dbc);
        free(reply);
        free(err.message);
        buf_free(&payload);
    }
}

/* Legacy ODBC 2.x allocation entry points (driver managers may use
 * them for old applications). */
SQLRETURN SQL_API SQLAllocEnv(SQLHENV *environment_handle) {
    return SQLAllocHandle(SQL_HANDLE_ENV, NULL,
                          (SQLHANDLE *)environment_handle);
}

SQLRETURN SQL_API SQLAllocConnect(SQLHENV environment_handle,
                                  SQLHDBC *connection_handle) {
    return SQLAllocHandle(SQL_HANDLE_DBC, environment_handle,
                          (SQLHANDLE *)connection_handle);
}

SQLRETURN SQL_API SQLAllocStmt(SQLHDBC connection_handle,
                               SQLHSTMT *statement_handle) {
    return SQLAllocHandle(SQL_HANDLE_STMT, connection_handle,
                          (SQLHANDLE *)statement_handle);
}

SQLRETURN SQL_API SQLFreeEnv(SQLHENV environment_handle) {
    return SQLFreeHandle(SQL_HANDLE_ENV, environment_handle);
}

SQLRETURN SQL_API SQLFreeConnect(SQLHDBC connection_handle) {
    return SQLFreeHandle(SQL_HANDLE_DBC, connection_handle);
}

/* ------------------------------------------------------------------ */
/* Environment / connection / statement attributes                     */
/* ------------------------------------------------------------------ */

SQLRETURN SQL_API SQLSetEnvAttr(SQLHENV environment_handle,
                                SQLINTEGER attribute, SQLPOINTER value,
                                SQLINTEGER string_length) {
    VzEnv *env = (VzEnv *)environment_handle;
    (void)string_length;
    if (env == NULL) return SQL_INVALID_HANDLE;
    diag_clear(&env->diag);
    switch (attribute) {
        case SQL_ATTR_ODBC_VERSION:
            env->odbc_version = (SQLINTEGER)(intptr_t)value;
            return SQL_SUCCESS;
        case SQL_ATTR_CONNECTION_POOLING:
        case SQL_ATTR_CP_MATCH:
        case SQL_ATTR_OUTPUT_NTS:
            diag_set(&env->diag, "01S02", 0,
                     "option value changed: attribute %d is accepted "
                     "but has no effect in this driver", (int)attribute);
            return SQL_SUCCESS_WITH_INFO;
        default:
            diag_set(&env->diag, "HY092", 0,
                     "invalid attribute/option identifier %d",
                     (int)attribute);
            return SQL_ERROR;
    }
}

SQLRETURN SQL_API SQLGetEnvAttr(SQLHENV environment_handle,
                                SQLINTEGER attribute, SQLPOINTER value,
                                SQLINTEGER buffer_length,
                                SQLINTEGER *string_length) {
    VzEnv *env = (VzEnv *)environment_handle;
    (void)buffer_length;
    if (env == NULL) return SQL_INVALID_HANDLE;
    diag_clear(&env->diag);
    switch (attribute) {
        case SQL_ATTR_ODBC_VERSION:
            if (value) *(SQLINTEGER *)value = env->odbc_version;
            if (string_length) *string_length = SQL_IS_INTEGER;
            return SQL_SUCCESS;
        case SQL_ATTR_CONNECTION_POOLING:
            if (value) *(SQLINTEGER *)value = 0; /* pooling off */
            if (string_length) *string_length = SQL_IS_INTEGER;
            return SQL_SUCCESS;
        case SQL_ATTR_OUTPUT_NTS:
            if (value) *(SQLINTEGER *)value = 1;
            if (string_length) *string_length = SQL_IS_INTEGER;
            return SQL_SUCCESS;
        default:
            diag_set(&env->diag, "HY092", 0,
                     "invalid attribute/option identifier %d",
                     (int)attribute);
            return SQL_ERROR;
    }
}

SQLRETURN SQL_API SQLSetConnectAttr(SQLHDBC connection_handle,
                                    SQLINTEGER attribute, SQLPOINTER value,
                                    SQLINTEGER string_length) {
    VzDbc *dbc = (VzDbc *)connection_handle;
    if (dbc == NULL) return SQL_INVALID_HANDLE;
    diag_clear(&dbc->diag);
    switch (attribute) {
        case SQL_ATTR_AUTOCOMMIT: {
            int on = (int)(intptr_t)value != SQL_AUTOCOMMIT_OFF;
            if (!on && dbc->autocommit) {
                /* Turning autocommit off: transaction begins lazily
                 * before the next statement. */
                dbc->autocommit = 0;
            } else if (on && !dbc->autocommit) {
                /* Turning autocommit on commits any open transaction
                 * (ODBC semantics). */
                if (dbc->connected && dbc->in_transaction) {
                    SQLRETURN rc;
                    dbc_lock(dbc);
                    rc = dbc_txn_message(dbc, &dbc->diag, MSG_COMMIT,
                                         "COMMIT");
                    dbc_unlock(dbc);
                    if (rc != SQL_SUCCESS) return rc;
                }
                dbc->autocommit = 1;
            }
            return SQL_SUCCESS;
        }
        case SQL_ATTR_TXN_ISOLATION: {
            SQLUINTEGER level = (SQLUINTEGER)(uintptr_t)value;
            if (level == SQL_TXN_READ_UNCOMMITTED) {
                diag_set(&dbc->diag, "01S02", 0,
                         "option value changed: READ UNCOMMITTED is "
                         "not offered by VAZI; the server default "
                         "isolation will be used");
                dbc->txn_isolation = 0;
                return SQL_SUCCESS_WITH_INFO;
            }
            if (level != SQL_TXN_READ_COMMITTED &&
                level != SQL_TXN_REPEATABLE_READ &&
                level != SQL_TXN_SERIALIZABLE) {
                diag_set(&dbc->diag, "HY024", 0,
                         "invalid transaction isolation level %u",
                         (unsigned)level);
                return SQL_ERROR;
            }
            dbc->txn_isolation = (int)level;
            return SQL_SUCCESS;
        }
        case SQL_ATTR_ACCESS_MODE:
            /* Advisory only: the server enforces the authenticated
             * role. Recorded so SQLGetConnectAttr round-trips. */
            dbc->access_mode = (int)(intptr_t)value;
            return SQL_SUCCESS;
        case SQL_ATTR_LOGIN_TIMEOUT:
            dbc->login_timeout = (int)(intptr_t)value;
            return SQL_SUCCESS;
        case SQL_ATTR_CONNECTION_TIMEOUT:
            dbc->connection_timeout = (int)(intptr_t)value;
            if (dbc->connected)
                set_socket_timeouts(dbc->sock, dbc->connection_timeout);
            return SQL_SUCCESS;
        case SQL_ATTR_CURRENT_CATALOG: {
            char *name = input_string((const SQLCHAR *)value, string_length);
            if (name == NULL) {
                diag_set(&dbc->diag, "HY009", 0,
                         "SQL_ATTR_CURRENT_CATALOG needs a value");
                return SQL_ERROR;
            }
            if (dbc->connected && dbc->database_name != NULL &&
                vz_strcasecmp(name, dbc->database_name) != 0) {
                diag_set(&dbc->diag, "3D000", 0,
                         "invalid catalog name '%s': this connection "
                         "is bound to database '%s' and VAZI sessions "
                         "cannot switch databases", name,
                         dbc->database_name);
                free(name);
                return SQL_ERROR;
            }
            free(dbc->database);
            dbc->database = name;
            return SQL_SUCCESS;
        }
        case SQL_ATTR_PACKET_SIZE:
        case SQL_ATTR_QUIET_MODE:
        case SQL_ATTR_TRACE:
        case SQL_ATTR_TRACEFILE:
        case SQL_ATTR_TRANSLATE_LIB:
        case SQL_ATTR_TRANSLATE_OPTION:
        case SQL_ATTR_ODBC_CURSORS:
        case SQL_ATTR_DISCONNECT_BEHAVIOR:
        case SQL_ATTR_METADATA_ID:
            diag_set(&dbc->diag, "01S02", 0,
                     "option value changed: attribute %d is accepted "
                     "but has no effect in this driver", (int)attribute);
            return SQL_SUCCESS_WITH_INFO;
        default:
            diag_set(&dbc->diag, "HY092", 0,
                     "invalid attribute/option identifier %d",
                     (int)attribute);
            return SQL_ERROR;
    }
}

SQLRETURN SQL_API SQLGetConnectAttr(SQLHDBC connection_handle,
                                    SQLINTEGER attribute, SQLPOINTER value,
                                    SQLINTEGER buffer_length,
                                    SQLINTEGER *string_length) {
    VzDbc *dbc = (VzDbc *)connection_handle;
    if (dbc == NULL) return SQL_INVALID_HANDLE;
    diag_clear(&dbc->diag);
    switch (attribute) {
        case SQL_ATTR_AUTOCOMMIT:
            if (value)
                *(SQLUINTEGER *)value = dbc->autocommit
                    ? SQL_AUTOCOMMIT_ON : SQL_AUTOCOMMIT_OFF;
            if (string_length) *string_length = SQL_IS_UINTEGER;
            return SQL_SUCCESS;
        case SQL_ATTR_TXN_ISOLATION:
            if (value)
                *(SQLUINTEGER *)value = dbc->txn_isolation
                    ? (SQLUINTEGER)dbc->txn_isolation
                    : SQL_TXN_READ_COMMITTED;
            if (string_length) *string_length = SQL_IS_UINTEGER;
            return SQL_SUCCESS;
        case SQL_ATTR_ACCESS_MODE:
            if (value) *(SQLUINTEGER *)value = (SQLUINTEGER)dbc->access_mode;
            if (string_length) *string_length = SQL_IS_UINTEGER;
            return SQL_SUCCESS;
        case SQL_ATTR_LOGIN_TIMEOUT:
            if (value) *(SQLUINTEGER *)value = (SQLUINTEGER)dbc->login_timeout;
            if (string_length) *string_length = SQL_IS_UINTEGER;
            return SQL_SUCCESS;
        case SQL_ATTR_CONNECTION_TIMEOUT:
            if (value)
                *(SQLUINTEGER *)value = (SQLUINTEGER)dbc->connection_timeout;
            if (string_length) *string_length = SQL_IS_UINTEGER;
            return SQL_SUCCESS;
        case SQL_ATTR_CONNECTION_DEAD:
            if (value)
                *(SQLUINTEGER *)value = dbc->connected ? 0 : 1;
            if (string_length) *string_length = SQL_IS_UINTEGER;
            return SQL_SUCCESS;
        case SQL_ATTR_CURRENT_CATALOG: {
            const char *name = dbc->database_name ? dbc->database_name
                             : dbc->database ? dbc->database : "";
            SQLSMALLINT len = 0;
            SQLRETURN rc = copy_out_string(&dbc->diag, name,
                                           (SQLCHAR *)value,
                                           (SQLSMALLINT)buffer_length,
                                           &len);
            if (string_length) *string_length = len;
            return rc;
        }
        case SQL_ATTR_PACKET_SIZE:
            if (value) *(SQLUINTEGER *)value = 0;
            if (string_length) *string_length = SQL_IS_UINTEGER;
            return SQL_SUCCESS;
        case SQL_ATTR_ODBC_CURSORS:
            if (value) *(SQLUINTEGER *)value = 0; /* SQL_CUR_USE_DRIVER */
            if (string_length) *string_length = SQL_IS_UINTEGER;
            return SQL_SUCCESS;
        case SQL_ATTR_METADATA_ID:
            if (value) *(SQLUINTEGER *)value = 0;
            if (string_length) *string_length = SQL_IS_UINTEGER;
            return SQL_SUCCESS;
        default:
            diag_set(&dbc->diag, "HY092", 0,
                     "invalid attribute/option identifier %d",
                     (int)attribute);
            return SQL_ERROR;
    }
}

SQLRETURN SQL_API SQLSetStmtAttr(SQLHSTMT statement_handle,
                                 SQLINTEGER attribute, SQLPOINTER value,
                                 SQLINTEGER string_length) {
    VzStmt *stmt = (VzStmt *)statement_handle;
    (void)string_length;
    if (stmt == NULL) return SQL_INVALID_HANDLE;
    diag_clear(&stmt->diag);
    switch (attribute) {
        case SQL_ATTR_QUERY_TIMEOUT:
            stmt->query_timeout = (SQLULEN)(uintptr_t)value;
            return SQL_SUCCESS;
        case SQL_ATTR_MAX_ROWS:
            stmt->max_rows = (SQLULEN)(uintptr_t)value;
            return SQL_SUCCESS;
        case SQL_ATTR_MAX_LENGTH:
            stmt->max_length = (SQLULEN)(uintptr_t)value;
            return SQL_SUCCESS;
        case SQL_ATTR_NOSCAN:
            stmt->noscan = (int)(intptr_t)value;
            return SQL_SUCCESS;
        case SQL_ATTR_ASYNC_ENABLE:
            if ((int)(intptr_t)value != SQL_ASYNC_ENABLE_OFF) {
                diag_set(&stmt->diag, "0A000", 0,
                         "asynchronous execution is not supported");
                return SQL_ERROR;
            }
            return SQL_SUCCESS;
        case SQL_ATTR_CURSOR_TYPE:
            if ((int)(intptr_t)value != SQL_CURSOR_FORWARD_ONLY) {
                diag_set(&stmt->diag, "01S02", 0,
                         "option value changed: only forward-only "
                         "cursors are supported");
                return SQL_SUCCESS_WITH_INFO;
            }
            return SQL_SUCCESS;
        case SQL_ATTR_CURSOR_SCROLLABLE:
            if ((int)(intptr_t)value != SQL_NONSCROLLABLE) {
                diag_set(&stmt->diag, "01S02", 0,
                         "option value changed: cursors are "
                         "forward-only (non-scrollable)");
                return SQL_SUCCESS_WITH_INFO;
            }
            return SQL_SUCCESS;
        case SQL_ATTR_CONCURRENCY:
            if ((int)(intptr_t)value != SQL_CONCUR_READ_ONLY) {
                diag_set(&stmt->diag, "01S02", 0,
                         "option value changed: cursors are read-only");
                return SQL_SUCCESS_WITH_INFO;
            }
            return SQL_SUCCESS;
        case SQL_ATTR_RETRIEVE_DATA:
            stmt->retrieve_data = (int)(intptr_t)value;
            return SQL_SUCCESS;
        case SQL_ATTR_USE_BOOKMARKS:
            if ((int)(intptr_t)value != SQL_UB_OFF) {
                diag_set(&stmt->diag, "0A000", 0,
                         "bookmarks are not supported");
                return SQL_ERROR;
            }
            return SQL_SUCCESS;
        case SQL_ATTR_ROW_ARRAY_SIZE:
        case SQL_ROWSET_SIZE:
            stmt->row_array_size = (SQLULEN)(uintptr_t)value;
            if (stmt->row_array_size != 1) {
                diag_set(&stmt->diag, "01S02", 0,
                         "option value changed: block cursors are not "
                         "supported; rows are fetched one at a time");
                stmt->row_array_size = 1;
                return SQL_SUCCESS_WITH_INFO;
            }
            return SQL_SUCCESS;
        case SQL_ATTR_PARAMSET_SIZE:
            stmt->paramset_size = (SQLULEN)(uintptr_t)value;
            if (stmt->paramset_size != 1) {
                diag_set(&stmt->diag, "01S02", 0,
                         "option value changed: parameter arrays are "
                         "not supported; one parameter set per execute");
                stmt->paramset_size = 1;
                return SQL_SUCCESS_WITH_INFO;
            }
            return SQL_SUCCESS;
        case SQL_BIND_TYPE:
            stmt->bind_type = (SQLULEN)(uintptr_t)value;
            return SQL_SUCCESS;
        case SQL_ATTR_PARAM_BIND_TYPE:
            stmt->param_bind_type = (SQLULEN)(uintptr_t)value;
            return SQL_SUCCESS;
        case SQL_ATTR_ROW_BIND_OFFSET_PTR:
            stmt->row_bind_offset_ptr = (SQLLEN *)value;
            return SQL_SUCCESS;
        case SQL_ATTR_PARAM_BIND_OFFSET_PTR:
            stmt->param_bind_offset_ptr = (SQLLEN *)value;
            return SQL_SUCCESS;
        case SQL_ATTR_ROWS_FETCHED_PTR:
            stmt->rows_fetched_ptr = (SQLULEN *)value;
            return SQL_SUCCESS;
        case SQL_ATTR_ROW_STATUS_PTR:
            stmt->row_status_ptr = (SQLUSMALLINT *)value;
            return SQL_SUCCESS;
        case SQL_ATTR_PARAMS_PROCESSED_PTR:
            stmt->params_processed_ptr = (SQLULEN *)value;
            return SQL_SUCCESS;
        case SQL_ATTR_PARAM_STATUS_PTR:
            stmt->param_status_ptr = (SQLUSMALLINT *)value;
            return SQL_SUCCESS;
        case SQL_ATTR_PARAM_OPERATION_PTR:
        case SQL_ATTR_ROW_OPERATION_PTR:
        case SQL_ATTR_KEYSET_SIZE:
        case SQL_ATTR_SIMULATE_CURSOR:
        case SQL_ATTR_METADATA_ID:
            diag_set(&stmt->diag, "01S02", 0,
                     "option value changed: attribute %d is accepted "
                     "but has no effect in this driver", (int)attribute);
            return SQL_SUCCESS_WITH_INFO;
        case SQL_ATTR_APP_PARAM_DESC:
        case SQL_ATTR_APP_ROW_DESC:
        case SQL_ATTR_IMP_PARAM_DESC:
        case SQL_ATTR_IMP_ROW_DESC:
            diag_set(&stmt->diag, "0A000", 0,
                     "explicit descriptor handles are not supported");
            return SQL_ERROR;
        default:
            diag_set(&stmt->diag, "HY092", 0,
                     "invalid attribute/option identifier %d",
                     (int)attribute);
            return SQL_ERROR;
    }
}

SQLRETURN SQL_API SQLGetStmtAttr(SQLHSTMT statement_handle,
                                 SQLINTEGER attribute, SQLPOINTER value,
                                 SQLINTEGER buffer_length,
                                 SQLINTEGER *string_length) {
    VzStmt *stmt = (VzStmt *)statement_handle;
    (void)buffer_length;
    if (stmt == NULL) return SQL_INVALID_HANDLE;
    diag_clear(&stmt->diag);
    switch (attribute) {
        case SQL_ATTR_QUERY_TIMEOUT:
            if (value) *(SQLULEN *)value = stmt->query_timeout;
            if (string_length) *string_length = SQL_IS_UINTEGER;
            return SQL_SUCCESS;
        case SQL_ATTR_MAX_ROWS:
            if (value) *(SQLULEN *)value = stmt->max_rows;
            if (string_length) *string_length = SQL_IS_UINTEGER;
            return SQL_SUCCESS;
        case SQL_ATTR_MAX_LENGTH:
            if (value) *(SQLULEN *)value = stmt->max_length;
            if (string_length) *string_length = SQL_IS_UINTEGER;
            return SQL_SUCCESS;
        case SQL_ATTR_NOSCAN:
            if (value) *(SQLULEN *)value = (SQLULEN)stmt->noscan;
            if (string_length) *string_length = SQL_IS_UINTEGER;
            return SQL_SUCCESS;
        case SQL_ATTR_ASYNC_ENABLE:
            if (value) *(SQLULEN *)value = SQL_ASYNC_ENABLE_OFF;
            if (string_length) *string_length = SQL_IS_UINTEGER;
            return SQL_SUCCESS;
        case SQL_ATTR_CURSOR_TYPE:
            if (value) *(SQLULEN *)value = SQL_CURSOR_FORWARD_ONLY;
            if (string_length) *string_length = SQL_IS_UINTEGER;
            return SQL_SUCCESS;
        case SQL_ATTR_CURSOR_SCROLLABLE:
            if (value) *(SQLULEN *)value = SQL_NONSCROLLABLE;
            if (string_length) *string_length = SQL_IS_UINTEGER;
            return SQL_SUCCESS;
        case SQL_ATTR_CONCURRENCY:
            if (value) *(SQLULEN *)value = SQL_CONCUR_READ_ONLY;
            if (string_length) *string_length = SQL_IS_UINTEGER;
            return SQL_SUCCESS;
        case SQL_ATTR_RETRIEVE_DATA:
            if (value) *(SQLULEN *)value = (SQLULEN)stmt->retrieve_data;
            if (string_length) *string_length = SQL_IS_UINTEGER;
            return SQL_SUCCESS;
        case SQL_ATTR_USE_BOOKMARKS:
            if (value) *(SQLULEN *)value = SQL_UB_OFF;
            if (string_length) *string_length = SQL_IS_UINTEGER;
            return SQL_SUCCESS;
        case SQL_ATTR_ROW_ARRAY_SIZE:
        case SQL_ROWSET_SIZE:
            if (value) *(SQLULEN *)value = stmt->row_array_size;
            if (string_length) *string_length = SQL_IS_UINTEGER;
            return SQL_SUCCESS;
        case SQL_ATTR_PARAMSET_SIZE:
            if (value) *(SQLULEN *)value = stmt->paramset_size;
            if (string_length) *string_length = SQL_IS_UINTEGER;
            return SQL_SUCCESS;
        case SQL_BIND_TYPE:
            if (value) *(SQLULEN *)value = stmt->bind_type;
            if (string_length) *string_length = SQL_IS_UINTEGER;
            return SQL_SUCCESS;
        case SQL_ATTR_PARAM_BIND_TYPE:
            if (value) *(SQLULEN *)value = stmt->param_bind_type;
            if (string_length) *string_length = SQL_IS_UINTEGER;
            return SQL_SUCCESS;
        case SQL_ATTR_ROW_NUMBER:
            if (value)
                *(SQLULEN *)value = stmt->cursor >= 0
                    ? (SQLULEN)(stmt->cursor + 1) : 0;
            if (string_length) *string_length = SQL_IS_UINTEGER;
            return SQL_SUCCESS;
        case SQL_ATTR_ROW_BIND_OFFSET_PTR:
            if (value) *(SQLLEN **)value = stmt->row_bind_offset_ptr;
            if (string_length) *string_length = SQL_IS_POINTER;
            return SQL_SUCCESS;
        case SQL_ATTR_PARAM_BIND_OFFSET_PTR:
            if (value) *(SQLLEN **)value = stmt->param_bind_offset_ptr;
            if (string_length) *string_length = SQL_IS_POINTER;
            return SQL_SUCCESS;
        case SQL_ATTR_ROWS_FETCHED_PTR:
            if (value) *(SQLULEN **)value = stmt->rows_fetched_ptr;
            if (string_length) *string_length = SQL_IS_POINTER;
            return SQL_SUCCESS;
        case SQL_ATTR_ROW_STATUS_PTR:
            if (value) *(SQLUSMALLINT **)value = stmt->row_status_ptr;
            if (string_length) *string_length = SQL_IS_POINTER;
            return SQL_SUCCESS;
        case SQL_ATTR_PARAMS_PROCESSED_PTR:
            if (value) *(SQLULEN **)value = stmt->params_processed_ptr;
            if (string_length) *string_length = SQL_IS_POINTER;
            return SQL_SUCCESS;
        case SQL_ATTR_PARAM_STATUS_PTR:
            if (value) *(SQLUSMALLINT **)value = stmt->param_status_ptr;
            if (string_length) *string_length = SQL_IS_POINTER;
            return SQL_SUCCESS;
        case SQL_ATTR_APP_PARAM_DESC:
        case SQL_ATTR_APP_ROW_DESC:
        case SQL_ATTR_IMP_PARAM_DESC:
        case SQL_ATTR_IMP_ROW_DESC:
            diag_set(&stmt->diag, "0A000", 0,
                     "explicit descriptor handles are not supported");
            return SQL_ERROR;
        default:
            diag_set(&stmt->diag, "HY092", 0,
                     "invalid attribute/option identifier %d",
                     (int)attribute);
            return SQL_ERROR;
    }
}

/* Legacy option APIs. */
SQLRETURN SQL_API SQLSetConnectOption(SQLHDBC connection_handle,
                                      SQLUSMALLINT option, SQLULEN value) {
    return SQLSetConnectAttr(connection_handle, (SQLINTEGER)option,
                             (SQLPOINTER)(uintptr_t)value, SQL_IS_UINTEGER);
}

SQLRETURN SQL_API SQLGetConnectOption(SQLHDBC connection_handle,
                                      SQLUSMALLINT option,
                                      SQLPOINTER value) {
    return SQLGetConnectAttr(connection_handle, (SQLINTEGER)option, value,
                             0, NULL);
}

SQLRETURN SQL_API SQLSetStmtOption(SQLHSTMT statement_handle,
                                   SQLUSMALLINT option, SQLULEN value) {
    return SQLSetStmtAttr(statement_handle, (SQLINTEGER)option,
                          (SQLPOINTER)(uintptr_t)value, SQL_IS_UINTEGER);
}

SQLRETURN SQL_API SQLGetStmtOption(SQLHSTMT statement_handle,
                                   SQLUSMALLINT option, SQLPOINTER value) {
    return SQLGetStmtAttr(statement_handle, (SQLINTEGER)option, value,
                          0, NULL);
}

/* ------------------------------------------------------------------ */
/* Connect / disconnect / transactions                                 */
/* ------------------------------------------------------------------ */

SQLRETURN SQL_API SQLDriverConnect(SQLHDBC connection_handle,
                                   SQLHWND window_handle,
                                   SQLCHAR *in_connection_string,
                                   SQLSMALLINT string_length1,
                                   SQLCHAR *out_connection_string,
                                   SQLSMALLINT buffer_length,
                                   SQLSMALLINT *string_length2_ptr,
                                   SQLUSMALLINT driver_completion) {
    VzDbc *dbc = (VzDbc *)connection_handle;
    char *cs;
    VzConnParams params;
    SQLRETURN rc;
    (void)window_handle;
    (void)driver_completion; /* no prompting: NOPROMPT semantics */
    if (dbc == NULL) return SQL_INVALID_HANDLE;
    diag_clear(&dbc->diag);
    cs = input_string(in_connection_string, string_length1);
    if (cs == NULL) cs = vz_strdup("");
    if (cs == NULL) {
        diag_set(&dbc->diag, "HY001", 0, "out of memory");
        return SQL_ERROR;
    }
    if (!parse_connection_string(cs, &params)) {
        free(cs);
        diag_set(&dbc->diag, "HY001", 0, "out of memory");
        return SQL_ERROR;
    }
    free(cs);
    rc = dbc_connect(dbc, &params);
    if (rc == SQL_SUCCESS) {
        /* Completed connection string (password deliberately omitted). */
        VzBuf out;
        buf_init(&out);
        if (params.dsn) buf_printf(&out, "DSN=%s;", params.dsn);
        buf_printf(&out, "SERVER=%s;PORT=%d;", dbc->host, dbc->port);
        if (dbc->database_name && dbc->database_name[0])
            buf_printf(&out, "DATABASE=%s;", dbc->database_name);
        if (dbc->user_name && dbc->user_name[0])
            buf_printf(&out, "UID=%s;", dbc->user_name);
        if (dbc->tls_active) {
            buf_printf(&out, "SSLMODE=%s;",
                       params.sslmode && params.sslmode[0]
                           ? params.sslmode : "require");
            if (params.sslca && params.sslca[0])
                buf_printf(&out, "SSLCA=%s;", params.sslca);
            if (params.sslservername && params.sslservername[0])
                buf_printf(&out, "SSLSERVERNAME=%s;",
                           params.sslservername);
        }
        buf_u8(&out, 0);
        if (!out.oom) {
            SQLRETURN crc = copy_out_string(&dbc->diag,
                                            (const char *)out.data,
                                            out_connection_string,
                                            buffer_length,
                                            string_length2_ptr);
            if (crc == SQL_SUCCESS_WITH_INFO) rc = crc;
        }
        buf_free(&out);
    }
    conn_params_clear(&params);
    return rc;
}

/* DSN lookup for SQLConnect: a driver manager passes only the DSN
 * name, so the driver must read the DSN's attributes (Server, Port,
 * Database, UID, PWD, SSLMODE, ...) from odbc.ini itself — the
 * unixODBC convention is $ODBCINI, then $ODBCSYSINI/odbc.ini, then
 * ~/.odbc.ini, then /etc/odbc.ini. Returns 1 and fills params when
 * a matching section with attributes beyond Driver= was found. */
static int dsn_lookup_in_file(const char *path, const char *dsn,
                              VzConnParams *params) {
    FILE *f;
    char line[1024];
    int in_section = 0;
    int found = 0;
    VzBuf cs;
    if (path == NULL || path[0] == '\0') return 0;
    f = fopen(path, "r");
    if (f == NULL) return 0;
    buf_init(&cs);
    while (fgets(line, sizeof(line), f) != NULL) {
        char *p = line;
        char *end;
        while (*p == ' ' || *p == '\t') p++;
        end = p + strlen(p);
        while (end > p &&
               (end[-1] == '\n' || end[-1] == '\r' || end[-1] == ' ' ||
                end[-1] == '\t'))
            *--end = '\0';
        if (*p == '\0' || *p == ';' || *p == '#') continue;
        if (*p == '[') {
            char *close = strchr(p, ']');
            in_section = 0;
            if (close != NULL) {
                *close = '\0';
                in_section = vz_strcasecmp(p + 1, dsn) == 0;
                if (in_section) found = 1;
            }
            continue;
        }
        if (!in_section) continue;
        {
            char *eq = strchr(p, '=');
            char *key_end;
            const char *value;
            if (eq == NULL) continue;
            key_end = eq;
            while (key_end > p &&
                   (key_end[-1] == ' ' || key_end[-1] == '\t'))
                key_end--;
            value = eq + 1;
            while (*value == ' ' || *value == '\t') value++;
            /* Driver= names this driver; not a connection attribute. */
            if ((size_t)(key_end - p) == 6 &&
                vz_strncasecmp(p, "Driver", 6) == 0)
                continue;
            buf_put(&cs, p, (size_t)(key_end - p));
            buf_put(&cs, "={", 2);
            for (; *value != '\0'; value++) {
                if (*value == '}') buf_u8(&cs, '}');
                buf_u8(&cs, (unsigned char)*value);
            }
            buf_put(&cs, "};", 2);
        }
    }
    fclose(f);
    if (!found || cs.len == 0 || cs.oom) {
        buf_free(&cs);
        return 0;
    }
    buf_u8(&cs, 0);
    if (!parse_connection_string((const char *)cs.data, params)) {
        buf_free(&cs);
        return 0;
    }
    buf_free(&cs);
    if (params->dsn == NULL) params->dsn = vz_strdup(dsn);
    return 1;
}

static int dsn_lookup(const char *dsn, VzConnParams *params) {
    const char *odbcini = getenv("ODBCINI");
    const char *sysini = getenv("ODBCSYSINI");
    const char *home = getenv("HOME");
    char path[1024];
    if (dsn_lookup_in_file(odbcini, dsn, params)) return 1;
    if (sysini != NULL && sysini[0] != '\0') {
        snprintf(path, sizeof(path), "%s/odbc.ini", sysini);
        if (dsn_lookup_in_file(path, dsn, params)) return 1;
    }
    if (home != NULL && home[0] != '\0') {
        snprintf(path, sizeof(path), "%s/.odbc.ini", home);
        if (dsn_lookup_in_file(path, dsn, params)) return 1;
    }
    return dsn_lookup_in_file("/etc/odbc.ini", dsn, params);
}

SQLRETURN SQL_API SQLConnect(SQLHDBC connection_handle,
                             SQLCHAR *server_name, SQLSMALLINT name_length1,
                             SQLCHAR *user_name, SQLSMALLINT name_length2,
                             SQLCHAR *authentication,
                             SQLSMALLINT name_length3) {
    VzDbc *dbc = (VzDbc *)connection_handle;
    char *server, *user, *pass;
    VzConnParams params;
    SQLRETURN rc;
    if (dbc == NULL) return SQL_INVALID_HANDLE;
    diag_clear(&dbc->diag);
    server = input_string(server_name, name_length1);
    user = input_string(user_name, name_length2);
    pass = input_string(authentication, name_length3);
    memset(&params, 0, sizeof(params));
    params.port = 7654;
    if (server != NULL && strchr(server, '=') != NULL) {
        /* Treat the DSN argument as a full connection string. */
        if (!parse_connection_string(server, &params)) {
            free(server);
            free(user);
            free(pass);
            diag_set(&dbc->diag, "HY001", 0, "out of memory");
            return SQL_ERROR;
        }
    } else if (server != NULL && server[0] != '\0' &&
               dsn_lookup(server, &params)) {
        /* Real DSN: attributes read from odbc.ini (a driver manager
         * passes only the DSN name to SQLConnect). Explicit
         * user/password arguments below still override the DSN. */
    } else if (server != NULL && server[0] != '\0') {
        /* No such DSN: treat the argument as a host name,
         * optionally host:port. */
        const char *colon = strrchr(server, ':');
        params.dsn = vz_strdup(server);
        if (colon != NULL && colon != server) {
            char *end = NULL;
            long port = strtol(colon + 1, &end, 10);
            if (end != colon + 1 && *end == '\0' && port > 0 &&
                port <= 65535) {
                params.host = vz_strndup(server, (size_t)(colon - server));
                params.port = (int)port;
            } else {
                params.host = vz_strdup(server);
            }
        } else {
            params.host = vz_strdup(server);
        }
    }
    if (user != NULL && user[0] != '\0') {
        free(params.user);
        params.user = vz_strdup(user);
    }
    if (pass != NULL && pass[0] != '\0') {
        free(params.password);
        params.password = vz_strdup(pass);
    }
    free(server);
    free(user);
    free(pass);
    rc = dbc_connect(dbc, &params);
    conn_params_clear(&params);
    return rc;
}

SQLRETURN SQL_API SQLBrowseConnect(SQLHDBC connection_handle,
                                   SQLCHAR *in_connection_string,
                                   SQLSMALLINT string_length1,
                                   SQLCHAR *out_connection_string,
                                   SQLSMALLINT buffer_length,
                                   SQLSMALLINT *string_length2_ptr) {
    VzDbc *dbc = (VzDbc *)connection_handle;
    (void)in_connection_string;
    (void)string_length1;
    (void)out_connection_string;
    (void)buffer_length;
    (void)string_length2_ptr;
    if (dbc == NULL) return SQL_INVALID_HANDLE;
    diag_set(&dbc->diag, "0A000", 0,
             "SQLBrowseConnect is not supported; use SQLDriverConnect "
             "with SERVER/PORT/DATABASE/UID/PWD");
    return SQL_ERROR;
}

SQLRETURN SQL_API SQLDisconnect(SQLHDBC connection_handle) {
    VzDbc *dbc = (VzDbc *)connection_handle;
    if (dbc == NULL) return SQL_INVALID_HANDLE;
    diag_clear(&dbc->diag);
    if (!dbc->connected) {
        diag_set(&dbc->diag, "08003", 0, "connection is not open");
        return SQL_ERROR;
    }
    dbc_lock(dbc);
    /* BYE rolls back any open transaction server-side. */
    dbc_close_socket(dbc, 1);
    dbc_unlock(dbc);
    return SQL_SUCCESS;
}

SQLRETURN SQL_API SQLEndTran(SQLSMALLINT handle_type, SQLHANDLE handle,
                             SQLSMALLINT completion_type) {
    VzDbc *dbc;
    SQLRETURN rc;
    if (handle == NULL) return SQL_INVALID_HANDLE;
    if (handle_type == SQL_HANDLE_ENV) {
        /* Committing/rolling back every connection of an environment
         * is not tracked by this driver (no env->dbc registry). */
        VzEnv *env = (VzEnv *)handle;
        diag_set(&env->diag, "0A000", 0,
                 "SQLEndTran on an environment handle is not "
                 "supported; call it on each connection handle");
        return SQL_ERROR;
    }
    if (handle_type != SQL_HANDLE_DBC) return SQL_INVALID_HANDLE;
    dbc = (VzDbc *)handle;
    diag_clear(&dbc->diag);
    if (completion_type != SQL_COMMIT && completion_type != SQL_ROLLBACK) {
        diag_set(&dbc->diag, "HY012", 0, "invalid transaction "
                 "operation code %d", (int)completion_type);
        return SQL_ERROR;
    }
    if (!dbc->connected) {
        diag_set(&dbc->diag, "08003", 0, "connection is not open");
        return SQL_ERROR;
    }
    dbc_lock(dbc);
    if (!dbc->in_transaction && dbc->autocommit) {
        /* Nothing driver-known to end. Still forward the request so
         * an explicit BEGIN issued as SQL text is ended too; the
         * server treats COMMIT/ROLLBACK with no transaction as a
         * no-op warning, which we surface as success. */
        rc = dbc_txn_message(dbc, &dbc->diag,
                             completion_type == SQL_COMMIT ? MSG_COMMIT
                                                           : MSG_ROLLBACK,
                             completion_type == SQL_COMMIT ? "COMMIT"
                                                           : "ROLLBACK");
    } else if (!dbc->in_transaction) {
        /* Autocommit off but no statement yet: nothing to end, and
         * the next statement will BEGIN a fresh transaction. */
        rc = SQL_SUCCESS;
    } else {
        rc = dbc_txn_message(dbc, &dbc->diag,
                             completion_type == SQL_COMMIT ? MSG_COMMIT
                                                           : MSG_ROLLBACK,
                             completion_type == SQL_COMMIT ? "COMMIT"
                                                           : "ROLLBACK");
    }
    dbc_unlock(dbc);
    return rc;
}

SQLRETURN SQL_API SQLTransact(SQLHENV environment_handle,
                              SQLHDBC connection_handle,
                              SQLUSMALLINT completion_type) {
    (void)environment_handle;
    return SQLEndTran(SQL_HANDLE_DBC, connection_handle,
                      (SQLSMALLINT)completion_type);
}

/* ------------------------------------------------------------------ */
/* Statement execution                                                 */
/* ------------------------------------------------------------------ */

SQLRETURN SQL_API SQLPrepare(SQLHSTMT statement_handle,
                             SQLCHAR *statement_text,
                             SQLINTEGER text_length) {
    VzStmt *stmt = (VzStmt *)statement_handle;
    VzDbc *dbc;
    char *sql;
    VzBuf payload;
    unsigned char *reply = NULL;
    size_t reply_len = 0;
    VzServerError err;
    int rc;
    SQLRETURN ret;
    if (stmt == NULL) return SQL_INVALID_HANDLE;
    dbc = stmt->dbc;
    diag_clear(&stmt->diag);
    sql = input_string(statement_text, text_length);
    if (sql == NULL || sql[0] == '\0') {
        free(sql);
        diag_set(&stmt->diag, "HY009", 0, "empty statement text");
        return SQL_ERROR;
    }
    if (!dbc->connected) {
        free(sql);
        diag_set(&stmt->diag, "08003", 0, "connection is not open");
        return SQL_ERROR;
    }
    sql = stmt_translate_sql(stmt, sql);
    if (sql == NULL) return SQL_ERROR;
    stmt_close_prepared(stmt);
    free(stmt->sql);
    stmt->sql = sql;
    stmt->param_count = -1;
    result_clear(&stmt->result);
    stmt->has_result = 0;
    stmt->cursor = -1;
    stmt->cursor_open = 0;

    buf_init(&payload);
    buf_str(&payload, sql);
    if (payload.oom) {
        buf_free(&payload);
        diag_set(&stmt->diag, "HY001", 0, "out of memory");
        return SQL_ERROR;
    }
    dbc_lock(dbc);
    stmt_timeout_begin(stmt);
    ret = dbc_ensure_transaction(dbc, &stmt->diag);
    if (ret != SQL_SUCCESS) {
        stmt_timeout_end(stmt);
        dbc_unlock(dbc);
        buf_free(&payload);
        return ret;
    }
    rc = vz_request(dbc, MSG_PREPARE, &payload, MSG_PREPARED,
                    &reply, &reply_len, &err);
    buf_free(&payload);
    stmt_timeout_end(stmt);
    dbc_unlock(dbc);
    if (rc == 1) {
        VzReader r;
        r.data = reply;
        r.len = reply_len;
        r.pos = 0;
        r.error = 0;
        stmt->prepared_id = rd_u64be(&r);
        stmt->param_count = (SQLSMALLINT)rd_u32be(&r);
        free(reply);
        if (r.error) {
            diag_set(&stmt->diag, "08S01", 0,
                     "malformed PREPARED reply from server");
            return SQL_ERROR;
        }
        stmt->has_prepared = 1;
        return SQL_SUCCESS;
    }
    if (rc == 0) {
        diag_set(&stmt->diag, sqlstate_for_vazi_code(err.code),
                 (SQLINTEGER)err.code, "%s", err.message);
        free(err.message);
        return SQL_ERROR;
    }
    return stmt_transport_error(stmt, "SQLPrepare");
}

SQLRETURN SQL_API SQLExecute(SQLHSTMT statement_handle) {
    VzStmt *stmt = (VzStmt *)statement_handle;
    if (stmt == NULL) return SQL_INVALID_HANDLE;
    diag_clear(&stmt->diag);
    if (!stmt->has_prepared) {
        diag_set(&stmt->diag, "HY010", 0,
                 "function sequence error: SQLExecute without a "
                 "successful SQLPrepare");
        return SQL_ERROR;
    }
    return stmt_execute_wire(stmt, NULL, 1);
}

SQLRETURN SQL_API SQLExecDirect(SQLHSTMT statement_handle,
                                SQLCHAR *statement_text,
                                SQLINTEGER text_length) {
    VzStmt *stmt = (VzStmt *)statement_handle;
    char *sql;
    SQLRETURN rc;
    if (stmt == NULL) return SQL_INVALID_HANDLE;
    diag_clear(&stmt->diag);
    sql = input_string(statement_text, text_length);
    if (sql == NULL || sql[0] == '\0') {
        free(sql);
        diag_set(&stmt->diag, "HY009", 0, "empty statement text");
        return SQL_ERROR;
    }
    /* Direct execution supersedes any prepared statement. Bound
     * parameters are honoured (many applications bind then
     * ExecDirect); the parameter count is taken from the bindings. */
    sql = stmt_translate_sql(stmt, sql);
    if (sql == NULL) return SQL_ERROR;
    stmt_close_prepared(stmt);
    free(stmt->sql);
    stmt->sql = sql;
    stmt->param_count = -1;
    rc = stmt_execute_wire(stmt, sql, 0);
    return rc;
}

SQLRETURN SQL_API SQLBindParameter(SQLHSTMT statement_handle,
                                   SQLUSMALLINT parameter_number,
                                   SQLSMALLINT input_output_type,
                                   SQLSMALLINT value_type,
                                   SQLSMALLINT parameter_type,
                                   SQLULEN column_size,
                                   SQLSMALLINT decimal_digits,
                                   SQLPOINTER parameter_value_ptr,
                                   SQLLEN buffer_length,
                                   SQLLEN *str_len_or_ind_ptr) {
    VzStmt *stmt = (VzStmt *)statement_handle;
    VzParam *param;
    if (stmt == NULL) return SQL_INVALID_HANDLE;
    diag_clear(&stmt->diag);
    if (parameter_number < 1) {
        diag_set(&stmt->diag, "HY093", 0,
                 "invalid parameter number %u",
                 (unsigned)parameter_number);
        return SQL_ERROR;
    }
    if (parameter_number > stmt->n_params) {
        size_t want = parameter_number;
        VzParam *p = (VzParam *)realloc(stmt->params,
                                        want * sizeof(VzParam));
        size_t i;
        if (p == NULL) {
            diag_set(&stmt->diag, "HY001", 0, "out of memory");
            return SQL_ERROR;
        }
        for (i = stmt->n_params; i < want; i++)
            memset(&p[i], 0, sizeof(VzParam));
        stmt->params = p;
        stmt->n_params = want;
    }
    param = &stmt->params[parameter_number - 1];
    param->bound = 1;
    param->io_type = input_output_type;
    param->c_type = value_type;
    param->sql_type = parameter_type;
    param->column_size = column_size;
    param->decimal_digits = decimal_digits;
    param->value_ptr = parameter_value_ptr;
    param->buffer_length = buffer_length;
    param->ind_ptr = str_len_or_ind_ptr;
    return SQL_SUCCESS;
}

/* Legacy parameter binding. */
SQLRETURN SQL_API SQLBindParam(SQLHSTMT statement_handle,
                               SQLUSMALLINT parameter_number,
                               SQLSMALLINT value_type,
                               SQLSMALLINT parameter_type,
                               SQLULEN column_size,
                               SQLSMALLINT decimal_digits,
                               SQLPOINTER parameter_value_ptr,
                               SQLLEN *str_len_or_ind_ptr) {
    return SQLBindParameter(statement_handle, parameter_number,
                            SQL_PARAM_INPUT, value_type, parameter_type,
                            column_size, decimal_digits,
                            parameter_value_ptr, 0, str_len_or_ind_ptr);
}

SQLRETURN SQL_API SQLSetParam(SQLHSTMT statement_handle,
                              SQLUSMALLINT parameter_number,
                              SQLSMALLINT value_type,
                              SQLSMALLINT parameter_type,
                              SQLULEN column_size,
                              SQLSMALLINT decimal_digits,
                              SQLPOINTER parameter_value_ptr,
                              SQLLEN *str_len_or_ind_ptr) {
    return SQLBindParam(statement_handle, parameter_number, value_type,
                        parameter_type, column_size, decimal_digits,
                        parameter_value_ptr, str_len_or_ind_ptr);
}

SQLRETURN SQL_API SQLNumParams(SQLHSTMT statement_handle,
                               SQLSMALLINT *parameter_count_ptr) {
    VzStmt *stmt = (VzStmt *)statement_handle;
    if (stmt == NULL) return SQL_INVALID_HANDLE;
    diag_clear(&stmt->diag);
    if (stmt->param_count >= 0) {
        if (parameter_count_ptr) *parameter_count_ptr = stmt->param_count;
        return SQL_SUCCESS;
    }
    if (stmt->sql != NULL) {
        if (parameter_count_ptr)
            *parameter_count_ptr =
                (SQLSMALLINT)count_placeholders(stmt->sql);
        return SQL_SUCCESS;
    }
    diag_set(&stmt->diag, "HY010", 0,
             "function sequence error: no statement has been prepared");
    return SQL_ERROR;
}

SQLRETURN SQL_API SQLDescribeParam(SQLHSTMT statement_handle,
                                   SQLUSMALLINT parameter_number,
                                   SQLSMALLINT *data_type_ptr,
                                   SQLULEN *parameter_size_ptr,
                                   SQLSMALLINT *decimal_digits_ptr,
                                   SQLSMALLINT *nullable_ptr) {
    VzStmt *stmt = (VzStmt *)statement_handle;
    (void)parameter_number;
    if (stmt == NULL) return SQL_INVALID_HANDLE;
    /* The server does not report parameter types (VZP PREPARED
     * carries only the count), so this is honestly unknown rather
     * than invented metadata. */
    if (data_type_ptr) *data_type_ptr = SQL_VARCHAR;
    if (parameter_size_ptr) *parameter_size_ptr = 0;
    if (decimal_digits_ptr) *decimal_digits_ptr = 0;
    if (nullable_ptr) *nullable_ptr = SQL_NULLABLE_UNKNOWN;
    diag_set(&stmt->diag, "01S07", 0,
             "parameter type is not known to the driver; VARCHAR "
             "reported as a placeholder");
    return SQL_SUCCESS_WITH_INFO;
}

SQLRETURN SQL_API SQLParamData(SQLHSTMT statement_handle,
                               SQLPOINTER *value_ptr_ptr) {
    VzStmt *stmt = (VzStmt *)statement_handle;
    (void)value_ptr_ptr;
    if (stmt == NULL) return SQL_INVALID_HANDLE;
    diag_set(&stmt->diag, "0A000", 0,
             "data-at-execution parameters (SQLParamData/SQLPutData) "
             "are not supported");
    return SQL_ERROR;
}

SQLRETURN SQL_API SQLPutData(SQLHSTMT statement_handle, SQLPOINTER data_ptr,
                             SQLLEN str_len_or_ind) {
    VzStmt *stmt = (VzStmt *)statement_handle;
    (void)data_ptr;
    (void)str_len_or_ind;
    if (stmt == NULL) return SQL_INVALID_HANDLE;
    diag_set(&stmt->diag, "0A000", 0,
             "data-at-execution parameters (SQLParamData/SQLPutData) "
             "are not supported");
    return SQL_ERROR;
}

/* ------------------------------------------------------------------ */
/* Result metadata                                                     */
/* ------------------------------------------------------------------ */

SQLRETURN SQL_API SQLNumResultCols(SQLHSTMT statement_handle,
                                   SQLSMALLINT *column_count_ptr) {
    VzStmt *stmt = (VzStmt *)statement_handle;
    if (stmt == NULL) return SQL_INVALID_HANDLE;
    diag_clear(&stmt->diag);
    if (!stmt->has_result) {
        diag_set(&stmt->diag, "HY010", 0,
                 "function sequence error: no result set is available");
        return SQL_ERROR;
    }
    if (column_count_ptr)
        *column_count_ptr = (SQLSMALLINT)stmt->result.n_cols;
    return SQL_SUCCESS;
}

static VzColumn *stmt_column(VzStmt *stmt, SQLUSMALLINT column_number) {
    if (!stmt->has_result) return NULL;
    if (column_number < 1 || column_number > stmt->result.n_cols)
        return NULL;
    return &stmt->result.cols[column_number - 1];
}

SQLRETURN SQL_API SQLDescribeCol(SQLHSTMT statement_handle,
                                 SQLUSMALLINT column_number,
                                 SQLCHAR *column_name,
                                 SQLSMALLINT buffer_length,
                                 SQLSMALLINT *name_length_ptr,
                                 SQLSMALLINT *data_type_ptr,
                                 SQLULEN *column_size_ptr,
                                 SQLSMALLINT *decimal_digits_ptr,
                                 SQLSMALLINT *nullable_ptr) {
    VzStmt *stmt = (VzStmt *)statement_handle;
    VzColumn *col;
    if (stmt == NULL) return SQL_INVALID_HANDLE;
    diag_clear(&stmt->diag);
    col = stmt_column(stmt, column_number);
    if (col == NULL) {
        diag_set(&stmt->diag, "HY000", 0,
                 "invalid column number %u", (unsigned)column_number);
        return SQL_ERROR;
    }
    if (data_type_ptr) *data_type_ptr = col->sql_type;
    if (column_size_ptr) *column_size_ptr = col->column_size;
    if (decimal_digits_ptr) *decimal_digits_ptr = col->decimal_digits;
    if (nullable_ptr) *nullable_ptr = col->nullable;
    return copy_out_string(&stmt->diag, col->name ? col->name : "",
                           column_name, buffer_length, name_length_ptr);
}

SQLRETURN SQL_API SQLColAttribute(SQLHSTMT statement_handle,
                                  SQLUSMALLINT column_number,
                                  SQLUSMALLINT field_identifier,
                                  SQLPOINTER character_attribute_ptr,
                                  SQLSMALLINT buffer_length,
                                  SQLSMALLINT *string_length_ptr,
                                  SQLLEN *numeric_attribute_ptr) {
    VzStmt *stmt = (VzStmt *)statement_handle;
    VzColumn *col;
    const char *str_value = NULL;
    SQLLEN num_value = 0;
    int is_string = 0;
    if (stmt == NULL) return SQL_INVALID_HANDLE;
    diag_clear(&stmt->diag);
    if (field_identifier == SQL_DESC_COUNT ||
        field_identifier == SQL_COLUMN_COUNT) {
        if (!stmt->has_result) {
            diag_set(&stmt->diag, "HY010", 0,
                     "function sequence error: no result set");
            return SQL_ERROR;
        }
        if (numeric_attribute_ptr)
            *numeric_attribute_ptr = (SQLLEN)stmt->result.n_cols;
        return SQL_SUCCESS;
    }
    col = stmt_column(stmt, column_number);
    if (col == NULL) {
        diag_set(&stmt->diag, "HY000", 0,
                 "invalid column number %u", (unsigned)column_number);
        return SQL_ERROR;
    }
    switch (field_identifier) {
        case SQL_DESC_NAME:
        case SQL_COLUMN_NAME:
        case SQL_DESC_LABEL: /* = SQL_COLUMN_LABEL */
        case SQL_DESC_BASE_COLUMN_NAME:
            str_value = col->name ? col->name : "";
            is_string = 1;
            break;
        case SQL_DESC_TYPE_NAME: /* = SQL_COLUMN_TYPE_NAME */
        case SQL_DESC_LOCAL_TYPE_NAME:
            str_value = col->type_name ? col->type_name : "";
            is_string = 1;
            break;
        case SQL_DESC_TABLE_NAME: /* = SQL_COLUMN_TABLE_NAME */
        case SQL_DESC_BASE_TABLE_NAME:
            str_value = col->table_name ? col->table_name : "";
            is_string = 1;
            break;
        case SQL_DESC_CATALOG_NAME: /* = SQL_COLUMN_QUALIFIER_NAME */
            str_value = stmt->dbc->database_name
                            ? stmt->dbc->database_name : "";
            is_string = 1;
            break;
        case SQL_DESC_SCHEMA_NAME: /* = SQL_COLUMN_OWNER_NAME */
            str_value = "";
            is_string = 1;
            break;
        case SQL_DESC_LITERAL_PREFIX:
        case SQL_DESC_LITERAL_SUFFIX:
            if (col->sql_type == SQL_VARCHAR ||
                col->sql_type == SQL_LONGVARCHAR ||
                col->sql_type == SQL_CHAR ||
                col->sql_type == SQL_WVARCHAR ||
                col->sql_type == SQL_TYPE_DATE ||
                col->sql_type == SQL_TYPE_TIME ||
                col->sql_type == SQL_TYPE_TIMESTAMP)
                str_value = "'";
            else if (col->sql_type == SQL_BINARY ||
                     col->sql_type == SQL_VARBINARY ||
                     col->sql_type == SQL_LONGVARBINARY)
                str_value = field_identifier == SQL_DESC_LITERAL_PREFIX
                                ? "\\x" : "";
            else
                str_value = "";
            is_string = 1;
            break;
        case SQL_DESC_TYPE:
            /* Verbose type: datetime types report SQL_DATETIME. */
            if (col->sql_type == SQL_TYPE_DATE ||
                col->sql_type == SQL_TYPE_TIME ||
                col->sql_type == SQL_TYPE_TIMESTAMP)
                num_value = SQL_DATETIME;
            else
                num_value = col->sql_type;
            break;
        case SQL_DESC_CONCISE_TYPE: /* = SQL_COLUMN_TYPE */
            num_value = col->sql_type;
            break;
        case SQL_DESC_DATETIME_INTERVAL_CODE:
            if (col->sql_type == SQL_TYPE_DATE) num_value = SQL_CODE_DATE;
            else if (col->sql_type == SQL_TYPE_TIME)
                num_value = SQL_CODE_TIME;
            else if (col->sql_type == SQL_TYPE_TIMESTAMP)
                num_value = SQL_CODE_TIMESTAMP;
            else
                num_value = 0;
            break;
        case SQL_DESC_LENGTH:
        case SQL_COLUMN_LENGTH:
            num_value = (SQLLEN)col->column_size;
            break;
        case SQL_DESC_OCTET_LENGTH:
            num_value = col->octet_length;
            break;
        case SQL_DESC_PRECISION:
        case SQL_COLUMN_PRECISION:
            num_value = (SQLLEN)col->column_size;
            break;
        case SQL_DESC_SCALE:
        case SQL_COLUMN_SCALE:
            num_value = col->decimal_digits;
            break;
        case SQL_DESC_DISPLAY_SIZE: /* = SQL_COLUMN_DISPLAY_SIZE */
            num_value = col->display_size;
            break;
        case SQL_DESC_NULLABLE:
        case SQL_COLUMN_NULLABLE:
            num_value = col->nullable;
            break;
        case SQL_DESC_UNSIGNED: /* = SQL_COLUMN_UNSIGNED */
            num_value = col->unsigned_attr;
            break;
        case SQL_DESC_FIXED_PREC_SCALE: /* = SQL_COLUMN_MONEY */
            /* Both share identifier 9; money columns also have a
             * fixed precision/scale in this driver's metadata. */
            num_value = col->money || col->fixed_prec_scale;
            break;
        case SQL_DESC_AUTO_UNIQUE_VALUE: /* = SQL_COLUMN_AUTO_INCREMENT */
            num_value = col->auto_unique;
            break;
        case SQL_DESC_CASE_SENSITIVE: /* = SQL_COLUMN_CASE_SENSITIVE */
            num_value = col->case_sensitive;
            break;
        case SQL_DESC_SEARCHABLE: /* = SQL_COLUMN_SEARCHABLE */
            num_value = SQL_PRED_SEARCHABLE;
            break;
        case SQL_DESC_UPDATABLE: /* = SQL_COLUMN_UPDATABLE */
            num_value = SQL_ATTR_READONLY;
            break;
        case SQL_DESC_NUM_PREC_RADIX:
            num_value = col->num_prec_radix;
            break;
        case SQL_DESC_UNNAMED:
            num_value = (col->name && col->name[0]) ? SQL_NAMED
                                                   : SQL_UNNAMED;
            break;
        default:
            diag_set(&stmt->diag, "HY091", 0,
                     "invalid descriptor field identifier %u",
                     (unsigned)field_identifier);
            return SQL_ERROR;
    }
    if (is_string) {
        return copy_out_string(&stmt->diag, str_value,
                               (SQLCHAR *)character_attribute_ptr,
                               buffer_length, string_length_ptr);
    }
    if (numeric_attribute_ptr) *numeric_attribute_ptr = num_value;
    if (string_length_ptr) *string_length_ptr = 0;
    return SQL_SUCCESS;
}

/* Legacy column attributes (ODBC 2.x). */
SQLRETURN SQL_API SQLColAttributes(SQLHSTMT statement_handle,
                                   SQLUSMALLINT column_number,
                                   SQLUSMALLINT field_identifier,
                                   SQLPOINTER character_attribute_ptr,
                                   SQLSMALLINT buffer_length,
                                   SQLSMALLINT *string_length_ptr,
                                   SQLLEN *numeric_attribute_ptr) {
    return SQLColAttribute(statement_handle, column_number,
                           field_identifier, character_attribute_ptr,
                           buffer_length, string_length_ptr,
                           numeric_attribute_ptr);
}

/* ------------------------------------------------------------------ */
/* Fetching                                                            */
/* ------------------------------------------------------------------ */

SQLRETURN SQL_API SQLBindCol(SQLHSTMT statement_handle,
                             SQLUSMALLINT column_number,
                             SQLSMALLINT target_type,
                             SQLPOINTER target_value_ptr,
                             SQLLEN buffer_length,
                             SQLLEN *str_len_or_ind_ptr) {
    VzStmt *stmt = (VzStmt *)statement_handle;
    if (stmt == NULL) return SQL_INVALID_HANDLE;
    diag_clear(&stmt->diag);
    if (column_number < 1) {
        diag_set(&stmt->diag, "HY000", 0,
                 "invalid column number %u (bookmarks are not "
                 "supported)", (unsigned)column_number);
        return SQL_ERROR;
    }
    if (target_value_ptr == NULL) {
        /* Unbind this column. */
        if (column_number <= stmt->n_bindings)
            stmt->bindings[column_number - 1].bound = 0;
        return SQL_SUCCESS;
    }
    if (column_number > stmt->n_bindings) {
        size_t want = column_number;
        VzBinding *p = (VzBinding *)realloc(stmt->bindings,
                                            want * sizeof(VzBinding));
        size_t i;
        if (p == NULL) {
            diag_set(&stmt->diag, "HY001", 0, "out of memory");
            return SQL_ERROR;
        }
        for (i = stmt->n_bindings; i < want; i++)
            memset(&p[i], 0, sizeof(VzBinding));
        stmt->bindings = p;
        stmt->n_bindings = want;
    }
    stmt->bindings[column_number - 1].bound = 1;
    stmt->bindings[column_number - 1].c_type = target_type;
    stmt->bindings[column_number - 1].value_ptr = target_value_ptr;
    stmt->bindings[column_number - 1].buffer_length = buffer_length;
    stmt->bindings[column_number - 1].ind_ptr = str_len_or_ind_ptr;
    return SQL_SUCCESS;
}

static void stmt_reset_getdata(VzStmt *stmt) {
    size_t i;
    if (stmt->getdata_cap < stmt->result.n_cols) {
        size_t *p = (size_t *)realloc(
            stmt->getdata_offset, stmt->result.n_cols * sizeof(size_t));
        if (p == NULL) return; /* SQLGetData will retry the grow */
        stmt->getdata_offset = p;
        stmt->getdata_cap = stmt->result.n_cols;
    }
    for (i = 0; i < stmt->result.n_cols; i++)
        stmt->getdata_offset[i] = 0;
}

static SQLRETURN stmt_fetch_next(VzStmt *stmt) {
    SQLRETURN overall = SQL_SUCCESS;
    size_t col;
    if (!stmt->has_result || !stmt->cursor_open) {
        diag_set(&stmt->diag, "24000", 0,
                 "invalid cursor state: no open result set");
        return SQL_ERROR;
    }
    if (stmt->cursor + 1 >= (long)stmt->result.n_rows) {
        stmt->cursor = (long)stmt->result.n_rows;
        if (stmt->rows_fetched_ptr) *stmt->rows_fetched_ptr = 0;
        return SQL_NO_DATA;
    }
    stmt->cursor++;
    stmt_reset_getdata(stmt);
    if (stmt->rows_fetched_ptr) *stmt->rows_fetched_ptr = 1;
    if (stmt->row_status_ptr) stmt->row_status_ptr[0] = 0; /* SQL_ROW_SUCCESS */
    if (!stmt->retrieve_data) return SQL_SUCCESS;
    for (col = 0; col < stmt->n_bindings && col < stmt->result.n_cols;
         col++) {
        VzBinding *binding = &stmt->bindings[col];
        SQLPOINTER target;
        SQLLEN *ind_ptr;
        size_t next_offset;
        SQLRETURN rc;
        if (!binding->bound) continue;
        target = binding->value_ptr;
        ind_ptr = binding->ind_ptr;
        if (stmt->bind_type != 0) {
            /* Row-wise binding: buffers are fields of a struct array;
             * with a one-row array size the stride only matters via
             * the bind offset pointer. */
        }
        if (stmt->row_bind_offset_ptr != NULL) {
            if (target != NULL)
                target = (SQLPOINTER)((char *)target +
                                      *stmt->row_bind_offset_ptr);
            if (ind_ptr != NULL)
                ind_ptr = (SQLLEN *)((char *)ind_ptr +
                                     *stmt->row_bind_offset_ptr);
        }
        rc = convert_value(stmt, &stmt->result.rows[stmt->cursor][col],
                           binding->c_type, target,
                           binding->buffer_length, ind_ptr, 0,
                           &next_offset);
        if (rc == SQL_ERROR) return SQL_ERROR;
        if (rc == SQL_SUCCESS_WITH_INFO) overall = SQL_SUCCESS_WITH_INFO;
    }
    if (overall == SQL_SUCCESS) diag_clear(&stmt->diag);
    return overall;
}

SQLRETURN SQL_API SQLFetch(SQLHSTMT statement_handle) {
    VzStmt *stmt = (VzStmt *)statement_handle;
    if (stmt == NULL) return SQL_INVALID_HANDLE;
    diag_clear(&stmt->diag);
    return stmt_fetch_next(stmt);
}

SQLRETURN SQL_API SQLFetchScroll(SQLHSTMT statement_handle,
                                 SQLSMALLINT fetch_orientation,
                                 SQLLEN fetch_offset) {
    VzStmt *stmt = (VzStmt *)statement_handle;
    (void)fetch_offset;
    if (stmt == NULL) return SQL_INVALID_HANDLE;
    diag_clear(&stmt->diag);
    if (fetch_orientation != SQL_FETCH_NEXT) {
        diag_set(&stmt->diag, "0A000", 0,
                 "only SQL_FETCH_NEXT is supported (forward-only "
                 "cursor)");
        return SQL_ERROR;
    }
    return stmt_fetch_next(stmt);
}

SQLRETURN SQL_API SQLExtendedFetch(SQLHSTMT statement_handle,
                                   SQLUSMALLINT fetch_orientation,
                                   SQLLEN fetch_offset,
                                   SQLULEN *row_count_ptr,
                                   SQLUSMALLINT *row_status_array) {
    VzStmt *stmt = (VzStmt *)statement_handle;
    SQLRETURN rc;
    if (stmt == NULL) return SQL_INVALID_HANDLE;
    rc = SQLFetchScroll(statement_handle, (SQLSMALLINT)fetch_orientation,
                        fetch_offset);
    if (row_count_ptr)
        *row_count_ptr = (rc == SQL_SUCCESS ||
                          rc == SQL_SUCCESS_WITH_INFO) ? 1 : 0;
    if (row_status_array)
        row_status_array[0] = (rc == SQL_SUCCESS ||
                               rc == SQL_SUCCESS_WITH_INFO) ? 0 : 5;
    return rc;
}

SQLRETURN SQL_API SQLGetData(SQLHSTMT statement_handle,
                             SQLUSMALLINT column_number,
                             SQLSMALLINT target_type,
                             SQLPOINTER target_value_ptr,
                             SQLLEN buffer_length,
                             SQLLEN *str_len_or_ind_ptr) {
    VzStmt *stmt = (VzStmt *)statement_handle;
    size_t offset = 0, next_offset;
    SQLRETURN rc;
    if (stmt == NULL) return SQL_INVALID_HANDLE;
    diag_clear(&stmt->diag);
    if (!stmt->has_result || stmt->cursor < 0 ||
        stmt->cursor >= (long)stmt->result.n_rows) {
        diag_set(&stmt->diag, "24000", 0,
                 "invalid cursor state: SQLGetData requires a "
                 "fetched row");
        return SQL_ERROR;
    }
    if (column_number < 1 || column_number > stmt->result.n_cols) {
        diag_set(&stmt->diag, "HY000", 0,
                 "invalid column number %u", (unsigned)column_number);
        return SQL_ERROR;
    }
    if (stmt->getdata_cap < stmt->result.n_cols) {
        size_t *p = (size_t *)realloc(
            stmt->getdata_offset, stmt->result.n_cols * sizeof(size_t));
        size_t i;
        if (p == NULL) {
            diag_set(&stmt->diag, "HY001", 0, "out of memory");
            return SQL_ERROR;
        }
        for (i = stmt->getdata_cap; i < stmt->result.n_cols; i++)
            p[i] = 0;
        stmt->getdata_offset = p;
        stmt->getdata_cap = stmt->result.n_cols;
    }
    offset = stmt->getdata_offset[column_number - 1];
    if (offset == (size_t)-1) return SQL_NO_DATA;
    rc = convert_value(stmt,
                       &stmt->result.rows[stmt->cursor][column_number - 1],
                       target_type, target_value_ptr, buffer_length,
                       str_len_or_ind_ptr, offset, &next_offset);
    if (rc == SQL_SUCCESS || rc == SQL_SUCCESS_WITH_INFO)
        stmt->getdata_offset[column_number - 1] = next_offset;
    return rc;
}

SQLRETURN SQL_API SQLRowCount(SQLHSTMT statement_handle,
                              SQLLEN *row_count_ptr) {
    VzStmt *stmt = (VzStmt *)statement_handle;
    if (stmt == NULL) return SQL_INVALID_HANDLE;
    diag_clear(&stmt->diag);
    if (!stmt->has_result) {
        diag_set(&stmt->diag, "HY010", 0,
                 "function sequence error: no statement has been "
                 "executed");
        return SQL_ERROR;
    }
    if (row_count_ptr) {
        /* For row-returning statements the materialised row count is
         * exact; for DML/DDL the server's rows_affected is used. */
        *row_count_ptr = stmt->result.n_cols > 0
                             ? (SQLLEN)stmt->result.n_rows
                             : (SQLLEN)stmt->result.rows_affected;
    }
    return SQL_SUCCESS;
}

SQLRETURN SQL_API SQLCloseCursor(SQLHSTMT statement_handle) {
    VzStmt *stmt = (VzStmt *)statement_handle;
    if (stmt == NULL) return SQL_INVALID_HANDLE;
    diag_clear(&stmt->diag);
    if (!stmt->cursor_open) {
        diag_set(&stmt->diag, "24000", 0,
                 "invalid cursor state: cursor is not open");
        return SQL_ERROR;
    }
    stmt->cursor_open = 0;
    stmt->cursor = -1;
    return SQL_SUCCESS;
}

SQLRETURN SQL_API SQLFreeStmt(SQLHSTMT statement_handle,
                              SQLUSMALLINT option) {
    VzStmt *stmt = (VzStmt *)statement_handle;
    size_t i;
    if (stmt == NULL) return SQL_INVALID_HANDLE;
    diag_clear(&stmt->diag);
    switch (option) {
        case SQL_CLOSE:
            stmt->cursor_open = 0;
            stmt->cursor = -1;
            result_clear(&stmt->result);
            stmt->has_result = 0;
            return SQL_SUCCESS;
        case SQL_UNBIND:
            for (i = 0; i < stmt->n_bindings; i++)
                stmt->bindings[i].bound = 0;
            return SQL_SUCCESS;
        case SQL_RESET_PARAMS:
            for (i = 0; i < stmt->n_params; i++)
                stmt->params[i].bound = 0;
            return SQL_SUCCESS;
        case SQL_DROP:
            return SQLFreeHandle(SQL_HANDLE_STMT, statement_handle);
        default:
            diag_set(&stmt->diag, "HY092", 0,
                     "invalid SQLFreeStmt option %u", (unsigned)option);
            return SQL_ERROR;
    }
}

SQLRETURN SQL_API SQLMoreResults(SQLHSTMT statement_handle) {
    VzStmt *stmt = (VzStmt *)statement_handle;
    if (stmt == NULL) return SQL_INVALID_HANDLE;
    diag_clear(&stmt->diag);
    /* One result set per execution; there is never a next one. */
    stmt->cursor_open = 0;
    return SQL_NO_DATA;
}

SQLRETURN SQL_API SQLCancel(SQLHSTMT statement_handle) {
    VzStmt *stmt = (VzStmt *)statement_handle;
    if (stmt == NULL) return SQL_INVALID_HANDLE;
    /* Execution is synchronous on the calling thread; there is no
     * in-flight operation another thread could cancel through this
     * API. Closing the connection is the only way to abort a running
     * statement. */
    diag_clear(&stmt->diag);
    return SQL_SUCCESS;
}

SQLRETURN SQL_API SQLSetCursorName(SQLHSTMT statement_handle,
                                   SQLCHAR *cursor_name,
                                   SQLSMALLINT name_length) {
    VzStmt *stmt = (VzStmt *)statement_handle;
    char *name;
    if (stmt == NULL) return SQL_INVALID_HANDLE;
    diag_clear(&stmt->diag);
    name = input_string(cursor_name, name_length);
    if (name == NULL) {
        diag_set(&stmt->diag, "HY009", 0, "NULL cursor name");
        return SQL_ERROR;
    }
    free(stmt->cursor_name);
    stmt->cursor_name = name;
    return SQL_SUCCESS;
}

SQLRETURN SQL_API SQLGetCursorName(SQLHSTMT statement_handle,
                                   SQLCHAR *cursor_name,
                                   SQLSMALLINT buffer_length,
                                   SQLSMALLINT *name_length_ptr) {
    VzStmt *stmt = (VzStmt *)statement_handle;
    char generated[64];
    const char *name;
    if (stmt == NULL) return SQL_INVALID_HANDLE;
    diag_clear(&stmt->diag);
    if (stmt->cursor_name != NULL) {
        name = stmt->cursor_name;
    } else {
        snprintf(generated, sizeof(generated), "vazi_cursor_%p",
                 (void *)stmt);
        name = generated;
    }
    return copy_out_string(&stmt->diag, name, cursor_name, buffer_length,
                           name_length_ptr);
}

SQLRETURN SQL_API SQLNativeSql(SQLHDBC connection_handle,
                               SQLCHAR *in_statement_text,
                               SQLINTEGER text_length1,
                               SQLCHAR *out_statement_text,
                               SQLINTEGER buffer_length,
                               SQLINTEGER *text_length2_ptr) {
    VzDbc *dbc = (VzDbc *)connection_handle;
    char *sql;
    SQLSMALLINT len = 0;
    SQLRETURN rc;
    if (dbc == NULL) return SQL_INVALID_HANDLE;
    diag_clear(&dbc->diag);
    sql = input_string(in_statement_text, text_length1);
    if (sql == NULL) {
        diag_set(&dbc->diag, "HY009", 0, "NULL statement text");
        return SQL_ERROR;
    }
    /* Show exactly what would be sent to the server: ODBC escape
     * sequences translated, everything else unchanged. */
    {
        char *translated = translate_escapes(&dbc->diag, sql,
                                             dbc->database_name);
        free(sql);
        if (translated == NULL) return SQL_ERROR;
        sql = translated;
    }
    rc = copy_out_string(&dbc->diag, sql, out_statement_text,
                         (SQLSMALLINT)buffer_length, &len);
    if (text_length2_ptr) *text_length2_ptr = len;
    free(sql);
    return rc;
}

/* ------------------------------------------------------------------ */
/* Catalog functions (SHOW TABLES / DESCRIBE)                          */
/* ------------------------------------------------------------------ */

static SQLRETURN stmt_adopt_result(VzStmt *stmt, VzResult *result) {
    result_apply_max_rows(stmt, result);
    result_clear(&stmt->result);
    stmt->result = *result;
    result_init(result);
    stmt->has_result = 1;
    stmt->cursor = -1;
    stmt->cursor_open = 1;
    diag_clear(&stmt->diag);
    return SQL_SUCCESS;
}

static int add_catalog_row(VzResult *r, VzValue *values) {
    if (!result_add_row(r, values)) {
        size_t i;
        for (i = 0; i < r->n_cols; i++) value_clear(&values[i]);
        free(values);
        return 0;
    }
    return 1;
}

SQLRETURN SQL_API SQLTables(SQLHSTMT statement_handle, SQLCHAR *catalog_name,
                            SQLSMALLINT name_length1, SQLCHAR *schema_name,
                            SQLSMALLINT name_length2, SQLCHAR *table_name,
                            SQLSMALLINT name_length3, SQLCHAR *table_type,
                            SQLSMALLINT name_length4) {
    static const char *const names[5] = {
        "TABLE_CAT", "TABLE_SCHEM", "TABLE_NAME", "TABLE_TYPE", "REMARKS"
    };
    static const SQLSMALLINT types[5] = {
        SQL_VARCHAR, SQL_VARCHAR, SQL_VARCHAR, SQL_VARCHAR, SQL_VARCHAR
    };
    VzStmt *stmt = (VzStmt *)statement_handle;
    char *cat_pat, *schem_pat, *table_pat, *type_pat;
    VzResult raw, out;
    SQLRETURN rc;
    size_t i;
    if (stmt == NULL) return SQL_INVALID_HANDLE;
    diag_clear(&stmt->diag);
    cat_pat = input_string(catalog_name, name_length1);
    schem_pat = input_string(schema_name, name_length2);
    table_pat = input_string(table_name, name_length3);
    type_pat = input_string(table_type, name_length4);

    result_init(&raw);
    result_init(&out);
    rc = run_internal_query(stmt, "SHOW TABLES", &raw);
    if (rc != SQL_SUCCESS) goto done;
    if (!result_set_columns(&out, names, types, 5)) {
        diag_set(&stmt->diag, "HY001", 0, "out of memory");
        rc = SQL_ERROR;
        goto done;
    }
    /* SHOW TABLES lists tables and views together and does not say
     * which is which, so every row is reported as TABLE. Catalog and
     * schema are NULL (VAZI has a single database per connection and
     * no schemas); a non-trivial catalog/schema pattern therefore
     * matches nothing, and a type list without TABLE matches
     * nothing. */
    {
        int cat_ok = cat_pat == NULL || cat_pat[0] == '\0' ||
                     strcmp(cat_pat, "%") == 0;
        int schem_ok = schem_pat == NULL || schem_pat[0] == '\0' ||
                       strcmp(schem_pat, "%") == 0;
        int type_ok = 1;
        if (type_pat != NULL && type_pat[0] != '\0') {
            /* Comma-separated list, values optionally quoted. */
            char *copy = vz_strdup(type_pat);
            char *tok, *save = NULL;
            type_ok = 0;
            if (copy != NULL) {
                for (tok = strtok_r(copy, ",", &save); tok != NULL;
                     tok = strtok_r(NULL, ",", &save)) {
                    while (*tok == ' ' || *tok == '\'') tok++;
                    {
                        size_t n = strlen(tok);
                        while (n > 0 && (tok[n - 1] == ' ' ||
                                         tok[n - 1] == '\''))
                            tok[--n] = '\0';
                    }
                    if (vz_strcasecmp(tok, "TABLE") == 0 ||
                        vz_strcasecmp(tok, "VIEW") == 0)
                        type_ok = 1;
                }
                free(copy);
            }
        }
        if (cat_ok && schem_ok && type_ok) {
            for (i = 0; i < raw.n_rows; i++) {
                const VzValue *name = &raw.rows[i][0];
                VzValue *row;
                if (name->tag != VZ_TEXT || name->text == NULL) continue;
                if (!pattern_match(table_pat, name->text)) continue;
                row = (VzValue *)calloc(5, sizeof(VzValue));
                if (row == NULL) {
                    diag_set(&stmt->diag, "HY001", 0, "out of memory");
                    rc = SQL_ERROR;
                    goto done;
                }
                row[0] = make_null_value();
                row[1] = make_null_value();
                row[2] = make_text_value(name->text);
                row[3] = make_text_value("TABLE");
                row[4] = make_null_value();
                if (!add_catalog_row(&out, row)) {
                    diag_set(&stmt->diag, "HY001", 0, "out of memory");
                    rc = SQL_ERROR;
                    goto done;
                }
            }
        }
    }
    out.rows_affected = out.n_rows;
    rc = stmt_adopt_result(stmt, &out);
done:
    result_clear(&raw);
    result_clear(&out);
    free(cat_pat);
    free(schem_pat);
    free(table_pat);
    free(type_pat);
    return rc;
}

/* Shared DESCRIBE fetch for SQLColumns / SQLPrimaryKeys. The table
 * name is validated to a plain identifier before interpolation. */
static SQLRETURN describe_table(VzStmt *stmt, const char *table,
                                VzResult *raw) {
    VzBuf sql;
    SQLRETURN rc;
    const char *p;
    if (table == NULL || table[0] == '\0') {
        diag_set(&stmt->diag, "HY009", 0, "table name is required");
        return SQL_ERROR;
    }
    for (p = table; *p; p++) {
        if (!isalnum((unsigned char)*p) && *p != '_' && *p != '$' &&
            *p != '.') {
            diag_set(&stmt->diag, "HY009", 0,
                     "table name '%s' is not a plain identifier; "
                     "catalog lookup by pattern is supported by "
                     "SQLColumns, which enumerates SHOW TABLES first",
                     table);
            return SQL_ERROR;
        }
    }
    buf_init(&sql);
    buf_printf(&sql, "DESCRIBE %s", table);
    buf_u8(&sql, 0);
    if (sql.oom) {
        buf_free(&sql);
        diag_set(&stmt->diag, "HY001", 0, "out of memory");
        return SQL_ERROR;
    }
    rc = run_internal_query(stmt, (const char *)sql.data, raw);
    buf_free(&sql);
    return rc;
}

SQLRETURN SQL_API SQLColumns(SQLHSTMT statement_handle, SQLCHAR *catalog_name,
                             SQLSMALLINT name_length1, SQLCHAR *schema_name,
                             SQLSMALLINT name_length2, SQLCHAR *table_name,
                             SQLSMALLINT name_length3, SQLCHAR *column_name,
                             SQLSMALLINT name_length4) {
    static const char *const names[18] = {
        "TABLE_CAT", "TABLE_SCHEM", "TABLE_NAME", "COLUMN_NAME",
        "DATA_TYPE", "TYPE_NAME", "COLUMN_SIZE", "BUFFER_LENGTH",
        "DECIMAL_DIGITS", "NUM_PREC_RADIX", "NULLABLE", "REMARKS",
        "COLUMN_DEF", "SQL_DATA_TYPE", "SQL_DATETIME_SUB",
        "CHAR_OCTET_LENGTH", "ORDINAL_POSITION", "IS_NULLABLE"
    };
    static const SQLSMALLINT types[18] = {
        SQL_VARCHAR, SQL_VARCHAR, SQL_VARCHAR, SQL_VARCHAR,
        SQL_SMALLINT, SQL_VARCHAR, SQL_INTEGER, SQL_INTEGER,
        SQL_SMALLINT, SQL_SMALLINT, SQL_SMALLINT, SQL_VARCHAR,
        SQL_VARCHAR, SQL_SMALLINT, SQL_SMALLINT,
        SQL_INTEGER, SQL_INTEGER, SQL_VARCHAR
    };
    VzStmt *stmt = (VzStmt *)statement_handle;
    char *cat_pat, *schem_pat, *table_pat, *column_pat;
    VzResult tables, out;
    SQLRETURN rc;
    size_t ti;
    if (stmt == NULL) return SQL_INVALID_HANDLE;
    diag_clear(&stmt->diag);
    cat_pat = input_string(catalog_name, name_length1);
    schem_pat = input_string(schema_name, name_length2);
    table_pat = input_string(table_name, name_length3);
    column_pat = input_string(column_name, name_length4);
    (void)cat_pat;
    (void)schem_pat;

    result_init(&tables);
    result_init(&out);
    if (!result_set_columns(&out, names, types, 18)) {
        diag_set(&stmt->diag, "HY001", 0, "out of memory");
        rc = SQL_ERROR;
        goto done;
    }
    /* Enumerate tables, then DESCRIBE each match. DESCRIBE columns:
     * column, type, nullable, primary_key, unique, field_id, default. */
    rc = run_internal_query(stmt, "SHOW TABLES", &tables);
    if (rc != SQL_SUCCESS) goto done;
    for (ti = 0; ti < tables.n_rows; ti++) {
        const VzValue *tname = &tables.rows[ti][0];
        VzResult desc;
        size_t ci;
        if (tname->tag != VZ_TEXT || tname->text == NULL) continue;
        if (!pattern_match(table_pat, tname->text)) continue;
        result_init(&desc);
        rc = describe_table(stmt, tname->text, &desc);
        if (rc != SQL_SUCCESS) {
            result_clear(&desc);
            goto done;
        }
        for (ci = 0; ci < desc.n_rows; ci++) {
            VzValue *drow = desc.rows[ci];
            VzColumn meta;
            VzValue *row;
            int nullable;
            if (desc.n_cols < 7 || drow[0].tag != VZ_TEXT ||
                drow[1].tag != VZ_TEXT)
                continue;
            if (!pattern_match(column_pat, drow[0].text)) continue;
            memset(&meta, 0, sizeof(meta));
            meta.nullable = SQL_NULLABLE_UNKNOWN;
            column_from_declared_type(&meta, drow[1].text);
            nullable = (drow[2].tag == VZ_BOOL && drow[2].i64)
                           ? SQL_NULLABLE : SQL_NO_NULLS;
            row = (VzValue *)calloc(18, sizeof(VzValue));
            if (row == NULL) {
                column_clear(&meta);
                result_clear(&desc);
                diag_set(&stmt->diag, "HY001", 0, "out of memory");
                rc = SQL_ERROR;
                goto done;
            }
            row[0] = make_null_value();
            row[1] = make_null_value();
            row[2] = make_text_value(tname->text);
            row[3] = make_text_value(drow[0].text);
            row[4] = make_int_value(meta.sql_type, VZ_INT16);
            row[5] = make_text_value(meta.type_name);
            row[6] = meta.column_size
                         ? make_int_value((int64_t)meta.column_size,
                                          VZ_INT32)
                         : make_null_value();
            row[7] = meta.octet_length
                         ? make_int_value(meta.octet_length, VZ_INT32)
                         : make_null_value();
            row[8] = (meta.sql_type == SQL_DECIMAL ||
                      meta.sql_type == SQL_NUMERIC ||
                      meta.sql_type == SQL_TYPE_TIME ||
                      meta.sql_type == SQL_TYPE_TIMESTAMP)
                         ? make_int_value(meta.decimal_digits, VZ_INT16)
                         : make_null_value();
            row[9] = meta.num_prec_radix
                         ? make_int_value(meta.num_prec_radix, VZ_INT16)
                         : make_null_value();
            row[10] = make_int_value(nullable, VZ_INT16);
            row[11] = make_null_value(); /* REMARKS */
            row[12] = drow[6].tag == VZ_TEXT
                          ? make_text_value(drow[6].text)
                          : make_null_value();
            if (meta.sql_type == SQL_TYPE_DATE ||
                meta.sql_type == SQL_TYPE_TIME ||
                meta.sql_type == SQL_TYPE_TIMESTAMP) {
                row[13] = make_int_value(SQL_DATETIME, VZ_INT16);
                row[14] = make_int_value(
                    meta.sql_type == SQL_TYPE_DATE ? SQL_CODE_DATE
                    : meta.sql_type == SQL_TYPE_TIME ? SQL_CODE_TIME
                                                     : SQL_CODE_TIMESTAMP,
                    VZ_INT16);
            } else {
                row[13] = make_int_value(meta.sql_type, VZ_INT16);
                row[14] = make_null_value();
            }
            row[15] = (meta.sql_type == SQL_CHAR ||
                       meta.sql_type == SQL_VARCHAR ||
                       meta.sql_type == SQL_LONGVARCHAR ||
                       meta.sql_type == SQL_BINARY ||
                       meta.sql_type == SQL_VARBINARY ||
                       meta.sql_type == SQL_LONGVARBINARY)
                          ? (meta.octet_length
                                 ? make_int_value(meta.octet_length,
                                                  VZ_INT32)
                                 : make_null_value())
                          : make_null_value();
            row[16] = make_int_value((int64_t)ci + 1, VZ_INT32);
            row[17] = make_text_value(nullable == SQL_NULLABLE ? "YES"
                                                               : "NO");
            column_clear(&meta);
            if (!add_catalog_row(&out, row)) {
                result_clear(&desc);
                diag_set(&stmt->diag, "HY001", 0, "out of memory");
                rc = SQL_ERROR;
                goto done;
            }
        }
        result_clear(&desc);
    }
    out.rows_affected = out.n_rows;
    rc = stmt_adopt_result(stmt, &out);
done:
    result_clear(&tables);
    result_clear(&out);
    free(cat_pat);
    free(schem_pat);
    free(table_pat);
    free(column_pat);
    return rc;
}

SQLRETURN SQL_API SQLPrimaryKeys(SQLHSTMT statement_handle,
                                 SQLCHAR *catalog_name,
                                 SQLSMALLINT name_length1,
                                 SQLCHAR *schema_name,
                                 SQLSMALLINT name_length2,
                                 SQLCHAR *table_name,
                                 SQLSMALLINT name_length3) {
    static const char *const names[6] = {
        "TABLE_CAT", "TABLE_SCHEM", "TABLE_NAME", "COLUMN_NAME",
        "KEY_SEQ", "PK_NAME"
    };
    static const SQLSMALLINT types[6] = {
        SQL_VARCHAR, SQL_VARCHAR, SQL_VARCHAR, SQL_VARCHAR,
        SQL_SMALLINT, SQL_VARCHAR
    };
    VzStmt *stmt = (VzStmt *)statement_handle;
    char *table;
    VzResult desc, out;
    SQLRETURN rc;
    size_t i;
    int seq = 0;
    (void)catalog_name;
    (void)name_length1;
    (void)schema_name;
    (void)name_length2;
    if (stmt == NULL) return SQL_INVALID_HANDLE;
    diag_clear(&stmt->diag);
    table = input_string(table_name, name_length3);
    result_init(&desc);
    result_init(&out);
    if (!result_set_columns(&out, names, types, 6)) {
        diag_set(&stmt->diag, "HY001", 0, "out of memory");
        rc = SQL_ERROR;
        goto done;
    }
    rc = describe_table(stmt, table, &desc);
    if (rc != SQL_SUCCESS) goto done;
    for (i = 0; i < desc.n_rows; i++) {
        VzValue *drow = desc.rows[i];
        VzValue *row;
        if (desc.n_cols < 7 || drow[0].tag != VZ_TEXT) continue;
        if (!(drow[3].tag == VZ_BOOL && drow[3].i64)) continue;
        row = (VzValue *)calloc(6, sizeof(VzValue));
        if (row == NULL) {
            diag_set(&stmt->diag, "HY001", 0, "out of memory");
            rc = SQL_ERROR;
            goto done;
        }
        row[0] = make_null_value();
        row[1] = make_null_value();
        row[2] = make_text_value(table);
        row[3] = make_text_value(drow[0].text);
        row[4] = make_int_value(++seq, VZ_INT16);
        row[5] = make_null_value(); /* PK constraint name unknown */
        if (!add_catalog_row(&out, row)) {
            diag_set(&stmt->diag, "HY001", 0, "out of memory");
            rc = SQL_ERROR;
            goto done;
        }
    }
    out.rows_affected = out.n_rows;
    rc = stmt_adopt_result(stmt, &out);
done:
    result_clear(&desc);
    result_clear(&out);
    free(table);
    return rc;
}

/* ------------------------------------------------------------------ */
/* Catalog functions backed by SHOW INDEXES / SHOW FOREIGN KEYS /    */
/* SHOW FUNCTIONS / SHOW GRANTS / DESCRIBE. Where the server has no  */
/* such object (no procedures, no rowversion column, no grants) the  */
/* result is an empty set with the correct column shape — never an  */
/* invented row and never 0A000 for a question that has an answer.   */
/* ------------------------------------------------------------------ */

static const char *value_text_or_null(const VzValue *v) {
    return (v->tag == VZ_TEXT && v->text != NULL) ? v->text : NULL;
}

/* Catalog/schema patterns: VAZI has one database per connection and
 * reports catalog/schema as NULL (see SQLTables), so only a NULL,
 * empty or "%" pattern can match. */
static int catalog_pattern_matches(const char *pat) {
    return pat == NULL || pat[0] == '\0' || strcmp(pat, "%") == 0;
}

static VzValue *catalog_row_alloc(VzStmt *stmt, VzResult *out, size_t n) {
    VzValue *row = (VzValue *)calloc(n, sizeof(VzValue));
    (void)out;
    if (row == NULL)
        diag_set(&stmt->diag, "HY001", 0, "out of memory");
    return row;
}

SQLRETURN SQL_API SQLStatistics(SQLHSTMT statement_handle,
                                SQLCHAR *catalog_name,
                                SQLSMALLINT name_length1,
                                SQLCHAR *schema_name,
                                SQLSMALLINT name_length2, SQLCHAR *table_name,
                                SQLSMALLINT name_length3,
                                SQLUSMALLINT unique, SQLUSMALLINT reserved) {
    static const char *const names[13] = {
        "TABLE_CAT", "TABLE_SCHEM", "TABLE_NAME", "NON_UNIQUE",
        "INDEX_QUALIFIER", "INDEX_NAME", "TYPE", "ORDINAL_POSITION",
        "COLUMN_NAME", "ASC_OR_DESC", "CARDINALITY", "PAGES",
        "FILTER_CONDITION"
    };
    static const SQLSMALLINT types[13] = {
        SQL_VARCHAR, SQL_VARCHAR, SQL_VARCHAR, SQL_SMALLINT,
        SQL_VARCHAR, SQL_VARCHAR, SQL_SMALLINT, SQL_SMALLINT,
        SQL_VARCHAR, SQL_VARCHAR, SQL_INTEGER, SQL_INTEGER, SQL_VARCHAR
    };
    VzStmt *stmt = (VzStmt *)statement_handle;
    char *cat_pat, *schem_pat, *table_pat;
    VzResult raw, out;
    SQLRETURN rc;
    size_t i;
    (void)reserved;
    if (stmt == NULL) return SQL_INVALID_HANDLE;
    diag_clear(&stmt->diag);
    cat_pat = input_string(catalog_name, name_length1);
    schem_pat = input_string(schema_name, name_length2);
    table_pat = input_string(table_name, name_length3);
    result_init(&raw);
    result_init(&out);
    if (!result_set_columns(&out, names, types, 13)) {
        diag_set(&stmt->diag, "HY001", 0, "out of memory");
        rc = SQL_ERROR;
        goto done;
    }
    /* SHOW INDEXES columns: table, index, unique, column, seq,
     * expression, predicate, row_count (NULL until ANALYZE). */
    rc = run_internal_query(stmt, "SHOW INDEXES", &raw);
    if (rc != SQL_SUCCESS) goto done;
    if (catalog_pattern_matches(cat_pat) &&
        catalog_pattern_matches(schem_pat)) {
        const char *stat_table = NULL;
        for (i = 0; i < raw.n_rows; i++) {
            VzValue *r = raw.rows[i];
            const char *table, *index_name, *column, *predicate;
            int is_unique;
            VzValue *row;
            if (raw.n_cols < 8) continue;
            table = value_text_or_null(&r[0]);
            index_name = value_text_or_null(&r[1]);
            column = value_text_or_null(&r[3]);
            predicate = value_text_or_null(&r[6]);
            if (table == NULL || index_name == NULL) continue;
            if (!pattern_match(table_pat, table)) continue;
            is_unique = (r[2].tag == VZ_BOOL && r[2].i64);
            if (unique == SQL_INDEX_UNIQUE && !is_unique) continue;
            /* One SQL_TABLE_STAT row per table, only when ANALYZE
             * statistics actually exist (row_count non-NULL). */
            if (r[7].tag != VZ_NULL &&
                (stat_table == NULL || strcmp(stat_table, table) != 0)) {
                row = catalog_row_alloc(stmt, &out, 13);
                if (row == NULL) { rc = SQL_ERROR; goto done; }
                row[0] = make_null_value();
                row[1] = make_null_value();
                row[2] = make_text_value(table);
                row[3] = make_null_value(); /* NON_UNIQUE */
                row[4] = make_null_value(); /* INDEX_QUALIFIER */
                row[5] = make_null_value(); /* INDEX_NAME */
                row[6] = make_int_value(SQL_TABLE_STAT, VZ_INT16);
                row[7] = make_int_value(0, VZ_INT16);
                row[8] = make_null_value(); /* COLUMN_NAME */
                row[9] = make_null_value(); /* ASC_OR_DESC */
                row[10] = make_int_value(r[7].i64, VZ_INT32);
                row[11] = make_null_value(); /* PAGES: not tracked */
                row[12] = make_null_value(); /* FILTER_CONDITION */
                if (!add_catalog_row(&out, row)) {
                    diag_set(&stmt->diag, "HY001", 0, "out of memory");
                    rc = SQL_ERROR;
                    goto done;
                }
                stat_table = table;
            }
            row = catalog_row_alloc(stmt, &out, 13);
            if (row == NULL) { rc = SQL_ERROR; goto done; }
            row[0] = make_null_value();
            row[1] = make_null_value();
            row[2] = make_text_value(table);
            row[3] = make_int_value(is_unique ? 0 : 1, VZ_INT16);
            row[4] = make_null_value();
            row[5] = make_text_value(index_name);
            row[6] = make_int_value(SQL_INDEX_OTHER, VZ_INT16);
            row[7] = make_int_value(r[4].i64, VZ_INT16);
            /* NULL column = expression index (see SHOW INDEXES). */
            row[8] = column ? make_text_value(column)
                            : make_null_value();
            row[9] = make_text_value("A");
            row[10] = r[7].tag != VZ_NULL
                          ? make_int_value(r[7].i64, VZ_INT32)
                          : make_null_value();
            row[11] = make_null_value();
            row[12] = predicate ? make_text_value(predicate)
                                : make_null_value();
            if (!add_catalog_row(&out, row)) {
                diag_set(&stmt->diag, "HY001", 0, "out of memory");
                rc = SQL_ERROR;
                goto done;
            }
        }
    }
    out.rows_affected = out.n_rows;
    rc = stmt_adopt_result(stmt, &out);
done:
    result_clear(&raw);
    result_clear(&out);
    free(cat_pat);
    free(schem_pat);
    free(table_pat);
    return rc;
}

SQLRETURN SQL_API SQLSpecialColumns(SQLHSTMT statement_handle,
                                    SQLUSMALLINT identifier_type,
                                    SQLCHAR *catalog_name,
                                    SQLSMALLINT name_length1,
                                    SQLCHAR *schema_name,
                                    SQLSMALLINT name_length2,
                                    SQLCHAR *table_name,
                                    SQLSMALLINT name_length3,
                                    SQLUSMALLINT scope,
                                    SQLUSMALLINT nullable) {
    static const char *const names[8] = {
        "SCOPE", "COLUMN_NAME", "DATA_TYPE", "TYPE_NAME",
        "COLUMN_SIZE", "BUFFER_LENGTH", "DECIMAL_DIGITS",
        "PSEUDO_COLUMN"
    };
    static const SQLSMALLINT types[8] = {
        SQL_SMALLINT, SQL_VARCHAR, SQL_SMALLINT, SQL_VARCHAR,
        SQL_INTEGER, SQL_INTEGER, SQL_SMALLINT, SQL_SMALLINT
    };
    VzStmt *stmt = (VzStmt *)statement_handle;
    char *table;
    VzResult desc, out;
    SQLRETURN rc;
    size_t i;
    (void)catalog_name; (void)name_length1;
    (void)schema_name; (void)name_length2;
    (void)scope; /* PK identity is valid for the whole session */
    if (stmt == NULL) return SQL_INVALID_HANDLE;
    diag_clear(&stmt->diag);
    if (identifier_type != SQL_BEST_ROWID &&
        identifier_type != SQL_ROWVER) {
        diag_set(&stmt->diag, "HY097", 0,
                 "invalid identifier type %u for SQLSpecialColumns",
                 (unsigned)identifier_type);
        return SQL_ERROR;
    }
    table = input_string(table_name, name_length3);
    result_init(&desc);
    result_init(&out);
    if (!result_set_columns(&out, names, types, 8)) {
        diag_set(&stmt->diag, "HY001", 0, "out of memory");
        rc = SQL_ERROR;
        goto done;
    }
    rc = describe_table(stmt, table, &desc);
    if (rc != SQL_SUCCESS) goto done;
    /* SQL_ROWVER: VAZI has no automatically-updated rowversion
     * column, so the honest answer is zero rows. SQL_BEST_ROWID:
     * the primary-key columns (stable for the session). */
    if (identifier_type == SQL_BEST_ROWID) {
        for (i = 0; i < desc.n_rows; i++) {
            VzValue *drow = desc.rows[i];
            VzColumn meta;
            VzValue *row;
            int col_nullable;
            if (desc.n_cols < 7 || drow[0].tag != VZ_TEXT ||
                drow[1].tag != VZ_TEXT)
                continue;
            if (!(drow[3].tag == VZ_BOOL && drow[3].i64)) continue;
            col_nullable = (drow[2].tag == VZ_BOOL && drow[2].i64);
            if (nullable == SQL_NO_NULLS && col_nullable) continue;
            memset(&meta, 0, sizeof(meta));
            meta.nullable = SQL_NULLABLE_UNKNOWN;
            column_from_declared_type(&meta, drow[1].text);
            row = catalog_row_alloc(stmt, &out, 8);
            if (row == NULL) {
                column_clear(&meta);
                rc = SQL_ERROR;
                goto done;
            }
            row[0] = make_int_value(SQL_SCOPE_SESSION, VZ_INT16);
            row[1] = make_text_value(drow[0].text);
            row[2] = make_int_value(meta.sql_type, VZ_INT16);
            row[3] = make_text_value(meta.type_name);
            row[4] = meta.column_size
                         ? make_int_value((int64_t)meta.column_size,
                                          VZ_INT32)
                         : make_null_value();
            row[5] = meta.octet_length
                         ? make_int_value(meta.octet_length, VZ_INT32)
                         : make_null_value();
            row[6] = (meta.sql_type == SQL_DECIMAL ||
                      meta.sql_type == SQL_NUMERIC ||
                      meta.sql_type == SQL_TYPE_TIME ||
                      meta.sql_type == SQL_TYPE_TIMESTAMP)
                         ? make_int_value(meta.decimal_digits, VZ_INT16)
                         : make_null_value();
            row[7] = make_int_value(SQL_PC_NOT_PSEUDO, VZ_INT16);
            column_clear(&meta);
            if (!add_catalog_row(&out, row)) {
                diag_set(&stmt->diag, "HY001", 0, "out of memory");
                rc = SQL_ERROR;
                goto done;
            }
        }
    }
    out.rows_affected = out.n_rows;
    rc = stmt_adopt_result(stmt, &out);
done:
    result_clear(&desc);
    result_clear(&out);
    free(table);
    return rc;
}

static int fk_action_code(const char *action) {
    if (action == NULL) return SQL_NO_ACTION;
    if (strcmp(action, "CASCADE") == 0) return SQL_CASCADE;
    if (strcmp(action, "RESTRICT") == 0) return SQL_RESTRICT;
    if (strcmp(action, "SET_NULL") == 0) return SQL_SET_NULL;
    if (strcmp(action, "SET_DEFAULT") == 0) return SQL_SET_DEFAULT;
    return SQL_NO_ACTION;
}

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
                                 SQLSMALLINT name_length6) {
    static const char *const names[14] = {
        "PKTABLE_CAT", "PKTABLE_SCHEM", "PKTABLE_NAME",
        "PKCOLUMN_NAME", "FKTABLE_CAT", "FKTABLE_SCHEM",
        "FKTABLE_NAME", "FKCOLUMN_NAME", "KEY_SEQ", "UPDATE_RULE",
        "DELETE_RULE", "FK_NAME", "PK_NAME", "DEFERRABILITY"
    };
    static const SQLSMALLINT types[14] = {
        SQL_VARCHAR, SQL_VARCHAR, SQL_VARCHAR, SQL_VARCHAR,
        SQL_VARCHAR, SQL_VARCHAR, SQL_VARCHAR, SQL_VARCHAR,
        SQL_SMALLINT, SQL_SMALLINT, SQL_SMALLINT, SQL_VARCHAR,
        SQL_VARCHAR, SQL_SMALLINT
    };
    VzStmt *stmt = (VzStmt *)statement_handle;
    char *pk_cat, *pk_schem, *pk_table, *fk_cat, *fk_schem, *fk_table;
    VzResult raw, out;
    SQLRETURN rc;
    size_t i;
    if (stmt == NULL) return SQL_INVALID_HANDLE;
    diag_clear(&stmt->diag);
    pk_cat = input_string(pk_catalog_name, name_length1);
    pk_schem = input_string(pk_schema_name, name_length2);
    pk_table = input_string(pk_table_name, name_length3);
    fk_cat = input_string(fk_catalog_name, name_length4);
    fk_schem = input_string(fk_schema_name, name_length5);
    fk_table = input_string(fk_table_name, name_length6);
    result_init(&raw);
    result_init(&out);
    if (!result_set_columns(&out, names, types, 14)) {
        diag_set(&stmt->diag, "HY001", 0, "out of memory");
        rc = SQL_ERROR;
        goto done;
    }
    /* SHOW FOREIGN KEYS columns: table, constraint, column, seq,
     * ref_table, ref_column, on_delete, on_update. */
    rc = run_internal_query(stmt, "SHOW FOREIGN KEYS", &raw);
    if (rc != SQL_SUCCESS) goto done;
    if (catalog_pattern_matches(pk_cat) &&
        catalog_pattern_matches(pk_schem) &&
        catalog_pattern_matches(fk_cat) &&
        catalog_pattern_matches(fk_schem)) {
        for (i = 0; i < raw.n_rows; i++) {
            VzValue *r = raw.rows[i];
            const char *ftable, *constraint, *fcolumn, *ptable,
                *pcolumn;
            VzValue *row;
            if (raw.n_cols < 8) continue;
            ftable = value_text_or_null(&r[0]);
            constraint = value_text_or_null(&r[1]);
            fcolumn = value_text_or_null(&r[2]);
            ptable = value_text_or_null(&r[4]);
            pcolumn = value_text_or_null(&r[5]);
            if (ftable == NULL || ptable == NULL) continue;
            if (!pattern_match(pk_table, ptable)) continue;
            if (!pattern_match(fk_table, ftable)) continue;
            row = catalog_row_alloc(stmt, &out, 14);
            if (row == NULL) { rc = SQL_ERROR; goto done; }
            row[0] = make_null_value();
            row[1] = make_null_value();
            row[2] = make_text_value(ptable);
            row[3] = pcolumn ? make_text_value(pcolumn)
                             : make_null_value();
            row[4] = make_null_value();
            row[5] = make_null_value();
            row[6] = make_text_value(ftable);
            row[7] = fcolumn ? make_text_value(fcolumn)
                             : make_null_value();
            row[8] = make_int_value(r[3].i64, VZ_INT16);
            row[9] = make_int_value(
                fk_action_code(value_text_or_null(&r[7])), VZ_INT16);
            row[10] = make_int_value(
                fk_action_code(value_text_or_null(&r[6])), VZ_INT16);
            row[11] = constraint ? make_text_value(constraint)
                                 : make_null_value();
            row[12] = make_null_value(); /* PK constraint name */
            row[13] = make_int_value(7, VZ_INT16); /* NOT DEFERRABLE */
            if (!add_catalog_row(&out, row)) {
                diag_set(&stmt->diag, "HY001", 0, "out of memory");
                rc = SQL_ERROR;
                goto done;
            }
        }
    }
    out.rows_affected = out.n_rows;
    rc = stmt_adopt_result(stmt, &out);
done:
    result_clear(&raw);
    result_clear(&out);
    free(pk_cat); free(pk_schem); free(pk_table);
    free(fk_cat); free(fk_schem); free(fk_table);
    return rc;
}

/* Parse a SHOW FUNCTIONS argument list ("name TYPE, name2 TYPE2")
 * into (name, type) pairs. Types may contain commas inside parens
 * or quotes (DECIMAL(10,2), ENUM('a','b')). Returns count, or -1 on
 * allocation failure. Caller frees with free_fn_args on both arrays. */
static long parse_proc_args(const char *arg_text, char ***names_out,
                            char ***types_out) {
    char **pieces;
    size_t count = 0, i;
    char **names, **types;
    *names_out = NULL;
    *types_out = NULL;
    pieces = split_fn_args(arg_text, &count);
    if (pieces == NULL) return count == 0 ? 0 : -1;
    names = (char **)calloc(count, sizeof(char *));
    types = (char **)calloc(count, sizeof(char *));
    if (names == NULL || types == NULL) {
        free(names);
        free(types);
        free_fn_args(pieces, count);
        return -1;
    }
    for (i = 0; i < count; i++) {
        const char *p = pieces[i];
        const char *space;
        while (*p == ' ' || *p == '\t') p++;
        space = p;
        while (*space && *space != ' ' && *space != '\t') space++;
        names[i] = vz_strndup(p, (size_t)(space - p));
        while (*space == ' ' || *space == '\t') space++;
        types[i] = vz_strdup(*space ? space : "TEXT");
        if (names[i] == NULL || types[i] == NULL) {
            free_fn_args(pieces, count);
            free_fn_args(names, count);
            free_fn_args(types, count);
            return -1;
        }
    }
    free_fn_args(pieces, count);
    *names_out = names;
    *types_out = types;
    return (long)count;
}

SQLRETURN SQL_API SQLProcedures(SQLHSTMT statement_handle,
                                SQLCHAR *catalog_name,
                                SQLSMALLINT name_length1,
                                SQLCHAR *schema_name,
                                SQLSMALLINT name_length2,
                                SQLCHAR *proc_name, SQLSMALLINT name_length3) {
    static const char *const names[9] = {
        "PROCEDURE_CAT", "PROCEDURE_SCHEM", "PROCEDURE_NAME",
        "NUM_INPUT_PARAMS", "NUM_OUTPUT_PARAMS", "NUM_RESULT_SETS",
        "REMARKS", "PROCEDURE_TYPE", "SPECIFIC_NAME"
    };
    static const SQLSMALLINT types[9] = {
        SQL_VARCHAR, SQL_VARCHAR, SQL_VARCHAR, SQL_INTEGER,
        SQL_INTEGER, SQL_INTEGER, SQL_VARCHAR, SQL_SMALLINT, SQL_VARCHAR
    };
    VzStmt *stmt = (VzStmt *)statement_handle;
    char *cat_pat, *schem_pat, *proc_pat;
    VzResult raw, out;
    SQLRETURN rc;
    size_t i;
    if (stmt == NULL) return SQL_INVALID_HANDLE;
    diag_clear(&stmt->diag);
    cat_pat = input_string(catalog_name, name_length1);
    schem_pat = input_string(schema_name, name_length2);
    proc_pat = input_string(proc_name, name_length3);
    result_init(&raw);
    result_init(&out);
    if (!result_set_columns(&out, names, types, 9)) {
        diag_set(&stmt->diag, "HY001", 0, "out of memory");
        rc = SQL_ERROR;
        goto done;
    }
    /* SHOW FUNCTIONS columns: function, arguments, returns,
     * volatility. Procedures are the rows with returns='procedure';
     * scalar functions are not procedures and are not listed. */
    rc = run_internal_query(stmt, "SHOW FUNCTIONS", &raw);
    if (rc != SQL_SUCCESS) goto done;
    if (catalog_pattern_matches(cat_pat) &&
        catalog_pattern_matches(schem_pat)) {
        for (i = 0; i < raw.n_rows; i++) {
            VzValue *r = raw.rows[i];
            const char *name, *arg_text, *returns;
            char **arg_names = NULL, **arg_types = NULL;
            long nargs;
            VzValue *row;
            if (raw.n_cols < 4) continue;
            name = value_text_or_null(&r[0]);
            arg_text = value_text_or_null(&r[1]);
            returns = value_text_or_null(&r[2]);
            if (name == NULL || returns == NULL) continue;
            if (strcmp(returns, "procedure") != 0) continue;
            if (!pattern_match(proc_pat, name)) continue;
            nargs = parse_proc_args(arg_text ? arg_text : "",
                                    &arg_names, &arg_types);
            if (nargs < 0) {
                diag_set(&stmt->diag, "HY001", 0, "out of memory");
                rc = SQL_ERROR;
                goto done;
            }
            free_fn_args(arg_names, (size_t)nargs);
            free_fn_args(arg_types, (size_t)nargs);
            row = catalog_row_alloc(stmt, &out, 9);
            if (row == NULL) { rc = SQL_ERROR; goto done; }
            row[0] = make_null_value();
            row[1] = make_null_value();
            row[2] = make_text_value(name);
            row[3] = make_int_value(nargs, VZ_INT32);
            row[4] = make_int_value(0, VZ_INT32); /* no OUT params */
            row[5] = make_null_value(); /* result sets: unknown */
            row[6] = make_null_value();
            row[7] = make_int_value(SQL_PT_PROCEDURE, VZ_INT16);
            row[8] = make_text_value(name);
            if (!add_catalog_row(&out, row)) {
                diag_set(&stmt->diag, "HY001", 0, "out of memory");
                rc = SQL_ERROR;
                goto done;
            }
        }
    }
    out.rows_affected = out.n_rows;
    rc = stmt_adopt_result(stmt, &out);
done:
    result_clear(&raw);
    result_clear(&out);
    free(cat_pat); free(schem_pat); free(proc_pat);
    return rc;
}

SQLRETURN SQL_API SQLProcedureColumns(SQLHSTMT statement_handle,
                                      SQLCHAR *catalog_name,
                                      SQLSMALLINT name_length1,
                                      SQLCHAR *schema_name,
                                      SQLSMALLINT name_length2,
                                      SQLCHAR *proc_name,
                                      SQLSMALLINT name_length3,
                                      SQLCHAR *column_name,
                                      SQLSMALLINT name_length4) {
    static const char *const names[19] = {
        "PROCEDURE_CAT", "PROCEDURE_SCHEM", "PROCEDURE_NAME",
        "COLUMN_NAME", "COLUMN_TYPE", "DATA_TYPE", "TYPE_NAME",
        "COLUMN_SIZE", "BUFFER_LENGTH", "DECIMAL_DIGITS",
        "NUM_PREC_RADIX", "NULLABLE", "REMARKS", "COLUMN_DEF",
        "SQL_DATA_TYPE", "SQL_DATETIME_SUB", "CHAR_OCTET_LENGTH",
        "ORDINAL_POSITION", "IS_NULLABLE"
    };
    static const SQLSMALLINT types[19] = {
        SQL_VARCHAR, SQL_VARCHAR, SQL_VARCHAR, SQL_VARCHAR,
        SQL_SMALLINT, SQL_SMALLINT, SQL_VARCHAR, SQL_INTEGER,
        SQL_INTEGER, SQL_SMALLINT, SQL_SMALLINT, SQL_SMALLINT,
        SQL_VARCHAR, SQL_VARCHAR, SQL_SMALLINT, SQL_SMALLINT,
        SQL_INTEGER, SQL_INTEGER, SQL_VARCHAR
    };
    VzStmt *stmt = (VzStmt *)statement_handle;
    char *cat_pat, *schem_pat, *proc_pat, *column_pat;
    VzResult raw, out;
    SQLRETURN rc;
    size_t i;
    if (stmt == NULL) return SQL_INVALID_HANDLE;
    diag_clear(&stmt->diag);
    cat_pat = input_string(catalog_name, name_length1);
    schem_pat = input_string(schema_name, name_length2);
    proc_pat = input_string(proc_name, name_length3);
    column_pat = input_string(column_name, name_length4);
    result_init(&raw);
    result_init(&out);
    if (!result_set_columns(&out, names, types, 19)) {
        diag_set(&stmt->diag, "HY001", 0, "out of memory");
        rc = SQL_ERROR;
        goto done;
    }
    rc = run_internal_query(stmt, "SHOW FUNCTIONS", &raw);
    if (rc != SQL_SUCCESS) goto done;
    if (catalog_pattern_matches(cat_pat) &&
        catalog_pattern_matches(schem_pat)) {
        for (i = 0; i < raw.n_rows; i++) {
            VzValue *r = raw.rows[i];
            const char *name, *arg_text, *returns;
            char **arg_names = NULL, **arg_types = NULL;
            long nargs, a;
            if (raw.n_cols < 4) continue;
            name = value_text_or_null(&r[0]);
            arg_text = value_text_or_null(&r[1]);
            returns = value_text_or_null(&r[2]);
            if (name == NULL || returns == NULL) continue;
            if (strcmp(returns, "procedure") != 0) continue;
            if (!pattern_match(proc_pat, name)) continue;
            nargs = parse_proc_args(arg_text ? arg_text : "",
                                    &arg_names, &arg_types);
            if (nargs < 0) {
                diag_set(&stmt->diag, "HY001", 0, "out of memory");
                rc = SQL_ERROR;
                goto done;
            }
            for (a = 0; a < nargs; a++) {
                VzColumn meta;
                VzValue *row;
                if (!pattern_match(column_pat, arg_names[a])) continue;
                memset(&meta, 0, sizeof(meta));
                meta.nullable = SQL_NULLABLE_UNKNOWN;
                column_from_declared_type(&meta, arg_types[a]);
                row = catalog_row_alloc(stmt, &out, 19);
                if (row == NULL) {
                    column_clear(&meta);
                    free_fn_args(arg_names, (size_t)nargs);
                    free_fn_args(arg_types, (size_t)nargs);
                    rc = SQL_ERROR;
                    goto done;
                }
                row[0] = make_null_value();
                row[1] = make_null_value();
                row[2] = make_text_value(name);
                row[3] = make_text_value(arg_names[a]);
                row[4] = make_int_value(SQL_PARAM_INPUT, VZ_INT16);
                row[5] = make_int_value(meta.sql_type, VZ_INT16);
                row[6] = make_text_value(meta.type_name);
                row[7] = meta.column_size
                             ? make_int_value((int64_t)meta.column_size,
                                              VZ_INT32)
                             : make_null_value();
                row[8] = meta.octet_length
                             ? make_int_value(meta.octet_length,
                                              VZ_INT32)
                             : make_null_value();
                row[9] = (meta.sql_type == SQL_DECIMAL ||
                          meta.sql_type == SQL_NUMERIC ||
                          meta.sql_type == SQL_TYPE_TIME ||
                          meta.sql_type == SQL_TYPE_TIMESTAMP)
                             ? make_int_value(meta.decimal_digits,
                                              VZ_INT16)
                             : make_null_value();
                row[10] = meta.num_prec_radix
                              ? make_int_value(meta.num_prec_radix,
                                               VZ_INT16)
                              : make_null_value();
                row[11] = make_int_value(SQL_NULLABLE_UNKNOWN,
                                         VZ_INT16);
                row[12] = make_null_value(); /* REMARKS */
                row[13] = make_null_value(); /* COLUMN_DEF */
                if (meta.sql_type == SQL_TYPE_DATE ||
                    meta.sql_type == SQL_TYPE_TIME ||
                    meta.sql_type == SQL_TYPE_TIMESTAMP) {
                    row[14] = make_int_value(SQL_DATETIME, VZ_INT16);
                    row[15] = make_int_value(
                        meta.sql_type == SQL_TYPE_DATE ? SQL_CODE_DATE
                        : meta.sql_type == SQL_TYPE_TIME
                            ? SQL_CODE_TIME : SQL_CODE_TIMESTAMP,
                        VZ_INT16);
                } else {
                    row[14] = make_int_value(meta.sql_type, VZ_INT16);
                    row[15] = make_null_value();
                }
                row[16] = (meta.sql_type == SQL_CHAR ||
                           meta.sql_type == SQL_VARCHAR ||
                           meta.sql_type == SQL_LONGVARCHAR ||
                           meta.sql_type == SQL_BINARY ||
                           meta.sql_type == SQL_VARBINARY ||
                           meta.sql_type == SQL_LONGVARBINARY)
                              ? (meta.octet_length
                                     ? make_int_value(meta.octet_length,
                                                      VZ_INT32)
                                     : make_null_value())
                              : make_null_value();
                row[17] = make_int_value(a + 1, VZ_INT32);
                row[18] = make_text_value(""); /* nullability unknown */
                column_clear(&meta);
                if (!add_catalog_row(&out, row)) {
                    free_fn_args(arg_names, (size_t)nargs);
                    free_fn_args(arg_types, (size_t)nargs);
                    diag_set(&stmt->diag, "HY001", 0, "out of memory");
                    rc = SQL_ERROR;
                    goto done;
                }
            }
            free_fn_args(arg_names, (size_t)nargs);
            free_fn_args(arg_types, (size_t)nargs);
        }
    }
    out.rows_affected = out.n_rows;
    rc = stmt_adopt_result(stmt, &out);
done:
    result_clear(&raw);
    result_clear(&out);
    free(cat_pat); free(schem_pat); free(proc_pat); free(column_pat);
    return rc;
}

/* Privileges come from SHOW GRANTS, which reports the grants of the
 * connected user plus PUBLIC grants (admins may see their own;
 * other users' grants are not visible through it). Role-baseline
 * access (admin/readwrite/readonly without explicit grants) has no
 * grant rows and is therefore not represented here — see README.
 * An "ALL" privilege is expanded to SELECT/INSERT/UPDATE/DELETE and
 * a "*" table grant is expanded over the known tables. GRANTOR and
 * IS_GRANTABLE are NULL (not tracked by the server). */
static const char *const vz_all_privileges[4] = {
    "SELECT", "INSERT", "UPDATE", "DELETE"
};

SQLRETURN SQL_API SQLTablePrivileges(SQLHSTMT statement_handle,
                                     SQLCHAR *catalog_name,
                                     SQLSMALLINT name_length1,
                                     SQLCHAR *schema_name,
                                     SQLSMALLINT name_length2,
                                     SQLCHAR *table_name,
                                     SQLSMALLINT name_length3) {
    static const char *const names[7] = {
        "TABLE_CAT", "TABLE_SCHEM", "TABLE_NAME", "GRANTOR",
        "GRANTEE", "PRIVILEGE", "IS_GRANTABLE"
    };
    static const SQLSMALLINT types[7] = {
        SQL_VARCHAR, SQL_VARCHAR, SQL_VARCHAR, SQL_VARCHAR,
        SQL_VARCHAR, SQL_VARCHAR, SQL_VARCHAR
    };
    VzStmt *stmt = (VzStmt *)statement_handle;
    char *cat_pat, *schem_pat, *table_pat;
    VzResult grants, tables, out;
    SQLRETURN rc;
    size_t i;
    if (stmt == NULL) return SQL_INVALID_HANDLE;
    diag_clear(&stmt->diag);
    cat_pat = input_string(catalog_name, name_length1);
    schem_pat = input_string(schema_name, name_length2);
    table_pat = input_string(table_name, name_length3);
    result_init(&grants);
    result_init(&tables);
    result_init(&out);
    if (!result_set_columns(&out, names, types, 7)) {
        diag_set(&stmt->diag, "HY001", 0, "out of memory");
        rc = SQL_ERROR;
        goto done;
    }
    /* SHOW GRANTS columns: grantee, table, privilege, columns,
     * restricted. Table-level grants have columns='*'. */
    rc = run_internal_query(stmt, "SHOW GRANTS", &grants);
    if (rc != SQL_SUCCESS) goto done;
    rc = run_internal_query(stmt, "SHOW TABLES", &tables);
    if (rc != SQL_SUCCESS) goto done;
    if (catalog_pattern_matches(cat_pat) &&
        catalog_pattern_matches(schem_pat)) {
        for (i = 0; i < grants.n_rows; i++) {
            VzValue *r = grants.rows[i];
            const char *grantee, *table, *privilege, *columns;
            size_t ti;
            int p, np;
            if (grants.n_cols < 5) continue;
            grantee = value_text_or_null(&r[0]);
            table = value_text_or_null(&r[1]);
            privilege = value_text_or_null(&r[2]);
            columns = value_text_or_null(&r[3]);
            if (grantee == NULL || table == NULL ||
                privilege == NULL || columns == NULL)
                continue;
            if (strcmp(columns, "*") != 0) continue; /* column-level */
            np = strcmp(privilege, "ALL") == 0 ? 4 : 1;
            for (ti = 0; ti < tables.n_rows; ti++) {
                const char *tname =
                    value_text_or_null(&tables.rows[ti][0]);
                if (tname == NULL) continue;
                if (strcmp(table, "*") != 0 &&
                    vz_strcasecmp(table, tname) != 0)
                    continue;
                if (!pattern_match(table_pat, tname)) continue;
                for (p = 0; p < np; p++) {
                    VzValue *row = catalog_row_alloc(stmt, &out, 7);
                    if (row == NULL) { rc = SQL_ERROR; goto done; }
                    row[0] = make_null_value();
                    row[1] = make_null_value();
                    row[2] = make_text_value(tname);
                    row[3] = make_null_value(); /* GRANTOR */
                    row[4] = make_text_value(grantee);
                    row[5] = make_text_value(
                        np == 4 ? vz_all_privileges[p] : privilege);
                    row[6] = make_null_value(); /* IS_GRANTABLE */
                    if (!add_catalog_row(&out, row)) {
                        diag_set(&stmt->diag, "HY001", 0,
                                 "out of memory");
                        rc = SQL_ERROR;
                        goto done;
                    }
                }
            }
        }
    }
    out.rows_affected = out.n_rows;
    rc = stmt_adopt_result(stmt, &out);
done:
    result_clear(&grants);
    result_clear(&tables);
    result_clear(&out);
    free(cat_pat); free(schem_pat); free(table_pat);
    return rc;
}

SQLRETURN SQL_API SQLColumnPrivileges(SQLHSTMT statement_handle,
                                      SQLCHAR *catalog_name,
                                      SQLSMALLINT name_length1,
                                      SQLCHAR *schema_name,
                                      SQLSMALLINT name_length2,
                                      SQLCHAR *table_name,
                                      SQLSMALLINT name_length3,
                                      SQLCHAR *column_name,
                                      SQLSMALLINT name_length4) {
    static const char *const names[8] = {
        "TABLE_CAT", "TABLE_SCHEM", "TABLE_NAME", "COLUMN_NAME",
        "GRANTOR", "GRANTEE", "PRIVILEGE", "IS_GRANTABLE"
    };
    static const SQLSMALLINT types[8] = {
        SQL_VARCHAR, SQL_VARCHAR, SQL_VARCHAR, SQL_VARCHAR,
        SQL_VARCHAR, SQL_VARCHAR, SQL_VARCHAR, SQL_VARCHAR
    };
    VzStmt *stmt = (VzStmt *)statement_handle;
    char *cat_pat, *schem_pat, *table_pat, *column_pat;
    VzResult grants, tables, out;
    SQLRETURN rc;
    size_t i;
    if (stmt == NULL) return SQL_INVALID_HANDLE;
    diag_clear(&stmt->diag);
    cat_pat = input_string(catalog_name, name_length1);
    schem_pat = input_string(schema_name, name_length2);
    table_pat = input_string(table_name, name_length3);
    column_pat = input_string(column_name, name_length4);
    result_init(&grants);
    result_init(&tables);
    result_init(&out);
    if (!result_set_columns(&out, names, types, 8)) {
        diag_set(&stmt->diag, "HY001", 0, "out of memory");
        rc = SQL_ERROR;
        goto done;
    }
    rc = run_internal_query(stmt, "SHOW GRANTS", &grants);
    if (rc != SQL_SUCCESS) goto done;
    rc = run_internal_query(stmt, "SHOW TABLES", &tables);
    if (rc != SQL_SUCCESS) goto done;
    if (catalog_pattern_matches(cat_pat) &&
        catalog_pattern_matches(schem_pat)) {
        for (i = 0; i < grants.n_rows; i++) {
            VzValue *r = grants.rows[i];
            const char *grantee, *table, *privilege, *columns;
            size_t ti;
            int p, np;
            if (grants.n_cols < 5) continue;
            grantee = value_text_or_null(&r[0]);
            table = value_text_or_null(&r[1]);
            privilege = value_text_or_null(&r[2]);
            columns = value_text_or_null(&r[3]);
            if (grantee == NULL || table == NULL ||
                privilege == NULL || columns == NULL)
                continue;
            np = strcmp(privilege, "ALL") == 0 ? 4 : 1;
            for (ti = 0; ti < tables.n_rows; ti++) {
                const char *tname =
                    value_text_or_null(&tables.rows[ti][0]);
                char **col_names = NULL;
                size_t ncols = 0, ci;
                if (tname == NULL) continue;
                if (strcmp(table, "*") != 0 &&
                    vz_strcasecmp(table, tname) != 0)
                    continue;
                if (!pattern_match(table_pat, tname)) continue;
                if (strcmp(columns, "*") == 0) {
                    /* Table-level grant covers every column. */
                    VzResult desc;
                    size_t di;
                    result_init(&desc);
                    rc = describe_table(stmt, tname, &desc);
                    if (rc != SQL_SUCCESS) {
                        result_clear(&desc);
                        goto done;
                    }
                    col_names = (char **)calloc(
                        desc.n_rows ? desc.n_rows : 1, sizeof(char *));
                    if (col_names == NULL) {
                        result_clear(&desc);
                        diag_set(&stmt->diag, "HY001", 0,
                                 "out of memory");
                        rc = SQL_ERROR;
                        goto done;
                    }
                    for (di = 0; di < desc.n_rows; di++) {
                        const char *cname = desc.n_cols >= 1
                            ? value_text_or_null(&desc.rows[di][0])
                            : NULL;
                        if (cname != NULL)
                            col_names[ncols++] = vz_strdup(cname);
                    }
                    result_clear(&desc);
                } else {
                    col_names = split_fn_args(columns, &ncols);
                    if (col_names == NULL && ncols != 0) {
                        diag_set(&stmt->diag, "HY001", 0,
                                 "out of memory");
                        rc = SQL_ERROR;
                        goto done;
                    }
                }
                for (ci = 0; ci < ncols; ci++) {
                    if (col_names[ci] == NULL) continue;
                    if (!pattern_match(column_pat, col_names[ci]))
                        continue;
                    for (p = 0; p < np; p++) {
                        VzValue *row =
                            catalog_row_alloc(stmt, &out, 8);
                        if (row == NULL) {
                            free_fn_args(col_names, ncols);
                            rc = SQL_ERROR;
                            goto done;
                        }
                        row[0] = make_null_value();
                        row[1] = make_null_value();
                        row[2] = make_text_value(tname);
                        row[3] = make_text_value(col_names[ci]);
                        row[4] = make_null_value();
                        row[5] = make_text_value(grantee);
                        row[6] = make_text_value(
                            np == 4 ? vz_all_privileges[p] : privilege);
                        row[7] = make_null_value();
                        if (!add_catalog_row(&out, row)) {
                            free_fn_args(col_names, ncols);
                            diag_set(&stmt->diag, "HY001", 0,
                                     "out of memory");
                            rc = SQL_ERROR;
                            goto done;
                        }
                    }
                }
                free_fn_args(col_names, ncols);
            }
        }
    }
    out.rows_affected = out.n_rows;
    rc = stmt_adopt_result(stmt, &out);
done:
    result_clear(&grants);
    result_clear(&tables);
    result_clear(&out);
    free(cat_pat); free(schem_pat); free(table_pat); free(column_pat);
    return rc;
}

static SQLRETURN catalog_not_supported(VzStmt *stmt, const char *what) {
    if (stmt == NULL) return SQL_INVALID_HANDLE;
    diag_set(&stmt->diag, "0A000", 0,
             "%s is not supported by the VAZI ODBC driver", what);
    return SQL_ERROR;
}

SQLRETURN SQL_API SQLBulkOperations(SQLHSTMT statement_handle,
                                    SQLSMALLINT operation) {
    (void)operation;
    return catalog_not_supported((VzStmt *)statement_handle,
                                 "SQLBulkOperations");
}

SQLRETURN SQL_API SQLSetPos(SQLHSTMT statement_handle, SQLSETPOSIROW row_number,
                            SQLUSMALLINT operation, SQLUSMALLINT lock_type) {
    (void)row_number; (void)operation; (void)lock_type;
    return catalog_not_supported((VzStmt *)statement_handle, "SQLSetPos");
}

/* ------------------------------------------------------------------ */
/* SQLGetTypeInfo                                                      */
/* ------------------------------------------------------------------ */

typedef struct VzTypeInfo {
    const char *name;
    SQLSMALLINT data_type;
    int32_t column_size;      /* -1 = NULL */
    const char *prefix;
    const char *suffix;
    const char *create_params;
    int case_sensitive;
    int searchable;           /* SQL_PRED_* */
    int unsigned_attr;        /* -1 = NULL */
    int fixed_prec_scale;
    int16_t min_scale;        /* -1 = NULL */
    int16_t max_scale;
    int16_t radix;            /* 0 = NULL */
} VzTypeInfo;

static const VzTypeInfo vz_type_info[] = {
    {"BOOLEAN", SQL_BIT, 1, NULL, NULL, NULL, 0, SQL_PRED_BASIC, 1, 0,
     -1, -1, 0},
    {"SMALLINT", SQL_SMALLINT, 5, NULL, NULL, NULL, 0, SQL_PRED_BASIC, 0,
     0, -1, -1, 10},
    {"INT", SQL_INTEGER, 10, NULL, NULL, NULL, 0, SQL_PRED_BASIC, 0, 0,
     -1, -1, 10},
    {"BIGINT", SQL_BIGINT, 19, NULL, NULL, NULL, 0, SQL_PRED_BASIC, 0, 0,
     -1, -1, 10},
    {"UBIGINT", SQL_BIGINT, 20, NULL, NULL, NULL, 0, SQL_PRED_BASIC, 1, 0,
     -1, -1, 10},
    {"REAL", SQL_REAL, 7, NULL, NULL, NULL, 0, SQL_PRED_BASIC, 0, 0,
     -1, -1, 2},
    {"DOUBLE", SQL_DOUBLE, 15, NULL, NULL, NULL, 0, SQL_PRED_BASIC, 0, 0,
     -1, -1, 2},
    {"DECIMAL", SQL_DECIMAL, 38, NULL, NULL, "precision,scale", 0,
     SQL_PRED_BASIC, 0, 1, 0, 38, 10},
    {"MONEY", SQL_DECIMAL, 19, NULL, NULL, "currency", 0, SQL_PRED_BASIC,
     0, 1, 2, 2, 10},
    {"PERCENTAGE", SQL_DECIMAL, 12, NULL, NULL, NULL, 0, SQL_PRED_BASIC,
     0, 1, 2, 2, 10},
    {"TEXT", SQL_LONGVARCHAR, -1, "'", "'", NULL, 1, SQL_PRED_CHAR, -1, 0,
     -1, -1, 0},
    {"VARCHAR", SQL_VARCHAR, -1, "'", "'", "length", 1, SQL_PRED_CHAR, -1,
     0, -1, -1, 0},
    {"BINARY", SQL_LONGVARBINARY, -1, "\\x", "", NULL, 0, SQL_PRED_BASIC,
     -1, 0, -1, -1, 0},
    {"UUID", SQL_GUID, 36, "'", "'", NULL, 0, SQL_PRED_BASIC, -1, 0,
     -1, -1, 0},
    {"JSON", SQL_LONGVARCHAR, -1, "'", "'", NULL, 1, SQL_PRED_CHAR, -1, 0,
     -1, -1, 0},
    {"DATE", SQL_TYPE_DATE, 10, "'", "'", NULL, 0, SQL_PRED_BASIC, -1, 0,
     -1, -1, 0},
    {"TIME", SQL_TYPE_TIME, 15, "'", "'", NULL, 0, SQL_PRED_BASIC, -1, 0,
     0, 6, 0},
    {"TIMESTAMP", SQL_TYPE_TIMESTAMP, 26, "'", "'", NULL, 0,
     SQL_PRED_BASIC, -1, 0, 0, 6, 0},
    {"TIMESTAMPTZ", SQL_TYPE_TIMESTAMP, 32, "'", "'", NULL, 0,
     SQL_PRED_BASIC, -1, 0, 0, 6, 0},
    {"EMAIL", SQL_VARCHAR, -1, "'", "'", NULL, 1, SQL_PRED_CHAR, -1, 0,
     -1, -1, 0},
    {"PHONE", SQL_VARCHAR, -1, "'", "'", NULL, 0, SQL_PRED_CHAR, -1, 0,
     -1, -1, 0},
    {"GEO", SQL_VARCHAR, 48, "'", "'", NULL, 0, SQL_PRED_BASIC, -1, 0,
     -1, -1, 0},
    {"ENUM", SQL_VARCHAR, -1, "'", "'", "labels", 1, SQL_PRED_CHAR, -1, 0,
     -1, -1, 0},
    {"INTERVAL", SQL_VARCHAR, 64, "'", "'", NULL, 0, SQL_PRED_BASIC, -1,
     0, -1, -1, 0},
};

SQLRETURN SQL_API SQLGetTypeInfo(SQLHSTMT statement_handle,
                                 SQLSMALLINT data_type) {
    static const char *const names[19] = {
        "TYPE_NAME", "DATA_TYPE", "COLUMN_SIZE", "LITERAL_PREFIX",
        "LITERAL_SUFFIX", "CREATE_PARAMS", "NULLABLE", "CASE_SENSITIVE",
        "SEARCHABLE", "UNSIGNED_ATTRIBUTE", "FIXED_PREC_SCALE",
        "AUTO_UNIQUE_VALUE", "LOCAL_TYPE_NAME", "MINIMUM_SCALE",
        "MAXIMUM_SCALE", "SQL_DATA_TYPE", "SQL_DATETIME_SUB",
        "NUM_PREC_RADIX", "INTERVAL_PRECISION"
    };
    static const SQLSMALLINT types[19] = {
        SQL_VARCHAR, SQL_SMALLINT, SQL_INTEGER, SQL_VARCHAR,
        SQL_VARCHAR, SQL_VARCHAR, SQL_SMALLINT, SQL_SMALLINT,
        SQL_SMALLINT, SQL_SMALLINT, SQL_SMALLINT, SQL_SMALLINT,
        SQL_VARCHAR, SQL_SMALLINT, SQL_SMALLINT, SQL_SMALLINT,
        SQL_SMALLINT, SQL_INTEGER, SQL_SMALLINT
    };
    VzStmt *stmt = (VzStmt *)statement_handle;
    VzResult out;
    size_t i;
    if (stmt == NULL) return SQL_INVALID_HANDLE;
    diag_clear(&stmt->diag);
    result_init(&out);
    if (!result_set_columns(&out, names, types, 19)) {
        diag_set(&stmt->diag, "HY001", 0, "out of memory");
        result_clear(&out);
        return SQL_ERROR;
    }
    for (i = 0; i < sizeof(vz_type_info) / sizeof(vz_type_info[0]); i++) {
        const VzTypeInfo *t = &vz_type_info[i];
        VzValue *row;
        if (data_type != SQL_ALL_TYPES && data_type != t->data_type)
            continue;
        row = (VzValue *)calloc(19, sizeof(VzValue));
        if (row == NULL) {
            result_clear(&out);
            diag_set(&stmt->diag, "HY001", 0, "out of memory");
            return SQL_ERROR;
        }
        row[0] = make_text_value(t->name);
        row[1] = make_int_value(t->data_type, VZ_INT16);
        row[2] = t->column_size >= 0
                     ? make_int_value(t->column_size, VZ_INT32)
                     : make_null_value();
        row[3] = make_text_value(t->prefix);
        row[4] = make_text_value(t->suffix);
        row[5] = make_text_value(t->create_params);
        row[6] = make_int_value(SQL_NULLABLE, VZ_INT16);
        row[7] = make_int_value(t->case_sensitive, VZ_INT16);
        row[8] = make_int_value(t->searchable, VZ_INT16);
        row[9] = t->unsigned_attr >= 0
                     ? make_int_value(t->unsigned_attr, VZ_INT16)
                     : make_null_value();
        row[10] = make_int_value(t->fixed_prec_scale, VZ_INT16);
        row[11] = make_null_value(); /* AUTO_UNIQUE_VALUE */
        row[12] = make_text_value(t->name);
        row[13] = t->min_scale >= 0
                      ? make_int_value(t->min_scale, VZ_INT16)
                      : make_null_value();
        row[14] = t->max_scale >= 0
                      ? make_int_value(t->max_scale, VZ_INT16)
                      : make_null_value();
        if (t->data_type == SQL_TYPE_DATE ||
            t->data_type == SQL_TYPE_TIME ||
            t->data_type == SQL_TYPE_TIMESTAMP) {
            row[15] = make_int_value(SQL_DATETIME, VZ_INT16);
            row[16] = make_int_value(
                t->data_type == SQL_TYPE_DATE ? SQL_CODE_DATE
                : t->data_type == SQL_TYPE_TIME ? SQL_CODE_TIME
                                                : SQL_CODE_TIMESTAMP,
                VZ_INT16);
        } else {
            row[15] = make_int_value(t->data_type, VZ_INT16);
            row[16] = make_null_value();
        }
        row[17] = t->radix ? make_int_value(t->radix, VZ_INT32)
                           : make_null_value();
        row[18] = make_null_value();
        if (!add_catalog_row(&out, row)) {
            result_clear(&out);
            diag_set(&stmt->diag, "HY001", 0, "out of memory");
            return SQL_ERROR;
        }
    }
    out.rows_affected = out.n_rows;
    return stmt_adopt_result(stmt, &out);
}

/* ------------------------------------------------------------------ */
/* Diagnostics                                                         */
/* ------------------------------------------------------------------ */

static VzDiag *diag_for_handle(SQLSMALLINT handle_type, SQLHANDLE handle) {
    if (handle == NULL) return NULL;
    switch (handle_type) {
        case SQL_HANDLE_ENV: return &((VzEnv *)handle)->diag;
        case SQL_HANDLE_DBC: return &((VzDbc *)handle)->diag;
        case SQL_HANDLE_STMT: return &((VzStmt *)handle)->diag;
        default: return NULL;
    }
}

SQLRETURN SQL_API SQLGetDiagRec(SQLSMALLINT handle_type, SQLHANDLE handle,
                                SQLSMALLINT rec_number, SQLCHAR *sqlstate,
                                SQLINTEGER *native_error_ptr,
                                SQLCHAR *message_text,
                                SQLSMALLINT buffer_length,
                                SQLSMALLINT *text_length_ptr) {
    VzDiag *diag = diag_for_handle(handle_type, handle);
    SQLRETURN rc = SQL_SUCCESS;
    if (diag == NULL) return SQL_INVALID_HANDLE;
    if (rec_number < 1) return SQL_ERROR;
    if (rec_number > 1) return SQL_NO_DATA;
    if (sqlstate != NULL) memcpy(sqlstate, diag->state, 6);
    if (native_error_ptr != NULL) *native_error_ptr = diag->native;
    if (message_text != NULL || text_length_ptr != NULL) {
        VzDiag scratch;
        diag_clear(&scratch);
        rc = copy_out_string(&scratch, diag->message, message_text,
                             buffer_length, text_length_ptr);
    }
    return rc;
}

SQLRETURN SQL_API SQLGetDiagField(SQLSMALLINT handle_type, SQLHANDLE handle,
                                  SQLSMALLINT rec_number,
                                  SQLSMALLINT diag_identifier,
                                  SQLPOINTER diag_info_ptr,
                                  SQLSMALLINT buffer_length,
                                  SQLSMALLINT *string_length_ptr) {
    VzDiag *diag = diag_for_handle(handle_type, handle);
    const char *str_value = NULL;
    SQLLEN num_value = 0;
    int is_string = 0;
    if (diag == NULL) return SQL_INVALID_HANDLE;
    /* Header fields are read with rec_number 0; record fields with
     * rec_number >= 1. This driver keeps a single diagnostic record. */
    switch (diag_identifier) {
        case SQL_DIAG_NUMBER:
            num_value = 1;
            break;
        case SQL_DIAG_RETURNCODE:
            num_value = strcmp(diag->state, "00000") == 0 ? SQL_SUCCESS
                        : (diag->state[0] == '0' && diag->state[1] == '1')
                            ? SQL_SUCCESS_WITH_INFO : SQL_ERROR;
            break;
        case SQL_DIAG_ROW_COUNT:
        case SQL_DIAG_CURSOR_ROW_COUNT:
            if (handle_type == SQL_HANDLE_STMT) {
                VzStmt *stmt = (VzStmt *)handle;
                num_value = stmt->has_result
                                ? (SQLLEN)(stmt->result.n_cols > 0
                                               ? stmt->result.n_rows
                                               : stmt->result.rows_affected)
                                : 0;
            }
            break;
        case SQL_DIAG_SQLSTATE:
            if (rec_number > 1) return SQL_NO_DATA;
            str_value = diag->state;
            is_string = 1;
            break;
        case SQL_DIAG_NATIVE:
            if (rec_number > 1) return SQL_NO_DATA;
            num_value = diag->native;
            break;
        case SQL_DIAG_MESSAGE_TEXT:
            if (rec_number > 1) return SQL_NO_DATA;
            str_value = diag->message;
            is_string = 1;
            break;
        case SQL_DIAG_CLASS_ORIGIN:
        case SQL_DIAG_SUBCLASS_ORIGIN:
            if (rec_number > 1) return SQL_NO_DATA;
            str_value = "ISO 9075";
            is_string = 1;
            break;
        case SQL_DIAG_CONNECTION_NAME:
            if (rec_number > 1) return SQL_NO_DATA;
            str_value = "";
            is_string = 1;
            break;
        case SQL_DIAG_SERVER_NAME:
            if (rec_number > 1) return SQL_NO_DATA;
            if (handle_type == SQL_HANDLE_DBC) {
                VzDbc *dbc = (VzDbc *)handle;
                str_value = dbc->server_name ? dbc->server_name : "";
            } else if (handle_type == SQL_HANDLE_STMT) {
                VzDbc *dbc = ((VzStmt *)handle)->dbc;
                str_value = dbc->server_name ? dbc->server_name : "";
            } else {
                str_value = "";
            }
            is_string = 1;
            break;
        case SQL_DIAG_DYNAMIC_FUNCTION:
            if (rec_number > 1) return SQL_NO_DATA;
            str_value = "";
            is_string = 1;
            break;
        case SQL_DIAG_DYNAMIC_FUNCTION_CODE:
            if (rec_number > 1) return SQL_NO_DATA;
            num_value = 0;
            break;
        case SQL_DIAG_ROW_NUMBER:
        case SQL_DIAG_COLUMN_NUMBER:
            if (rec_number > 1) return SQL_NO_DATA;
            num_value = -1; /* SQL_NO_ROW_NUMBER / no column */
            break;
        default:
            return SQL_ERROR;
    }
    if (is_string) {
        VzDiag scratch;
        diag_clear(&scratch);
        return copy_out_string(&scratch, str_value,
                               (SQLCHAR *)diag_info_ptr, buffer_length,
                               string_length_ptr);
    }
    if (diag_info_ptr != NULL) *(SQLLEN *)diag_info_ptr = num_value;
    if (string_length_ptr) *string_length_ptr = SQL_IS_INTEGER;
    return SQL_SUCCESS;
}

/* Legacy SQLError. */
SQLRETURN SQL_API SQLError(SQLHENV environment_handle,
                           SQLHDBC connection_handle,
                           SQLHSTMT statement_handle, SQLCHAR *sqlstate,
                           SQLINTEGER *native_error_ptr,
                           SQLCHAR *message_text, SQLSMALLINT buffer_length,
                           SQLSMALLINT *text_length_ptr) {
    /* Single diagnostic record per handle: first call returns it,
     * subsequent calls return SQL_NO_DATA until a new diagnostic
     * is set. Returning the record forever hangs driver managers
     * that drain SQLError in a loop (unixODBC/isql, CI #91). */
    {
        SQLSMALLINT type;
        SQLHANDLE handle;
        VzDiag *diag;
        if (statement_handle != NULL) {
            type = SQL_HANDLE_STMT;
            handle = statement_handle;
        } else if (connection_handle != NULL) {
            type = SQL_HANDLE_DBC;
            handle = connection_handle;
        } else if (environment_handle != NULL) {
            type = SQL_HANDLE_ENV;
            handle = environment_handle;
        } else {
            return SQL_INVALID_HANDLE;
        }
        diag = diag_for_handle(type, handle);
        if (diag == NULL) return SQL_INVALID_HANDLE;
        if (diag->sqleerror_returned ||
            strcmp(diag->state, "00000") == 0)
            return SQL_NO_DATA;
        diag->sqleerror_returned = 1;
        return SQLGetDiagRec(type, handle, 1, sqlstate,
                             native_error_ptr, message_text,
                             buffer_length, text_length_ptr);
    }
}

/* ------------------------------------------------------------------ */
/* SQLGetInfo / SQLGetFunctions                                        */
/* ------------------------------------------------------------------ */

SQLRETURN SQL_API SQLGetInfo(SQLHDBC connection_handle,
                             SQLUSMALLINT info_type, SQLPOINTER info_value_ptr,
                             SQLSMALLINT buffer_length,
                             SQLSMALLINT *string_length_ptr) {
    VzDbc *dbc = (VzDbc *)connection_handle;
    const char *str_value = NULL;
    SQLUINTEGER num_value = 0;
    SQLUSMALLINT short_value = 0;
    int kind = 0; /* 1 = string, 2 = u32, 3 = u16 */
    if (dbc == NULL) return SQL_INVALID_HANDLE;
    diag_clear(&dbc->diag);
    switch (info_type) {
        case SQL_DRIVER_NAME:
            str_value = VAZI_ODBC_DRIVER_NAME;
            kind = 1;
            break;
        case SQL_DRIVER_VER:
            str_value = VAZI_ODBC_DRIVER_VERSION;
            kind = 1;
            break;
        case SQL_DRIVER_ODBC_VER:
            str_value = VAZI_ODBC_DRIVER_ODBC_VER;
            kind = 1;
            break;
        case SQL_ODBC_VER:
            str_value = "03.80.0000";
            kind = 1;
            break;
        case SQL_DBMS_NAME:
            str_value = dbc->server_name ? dbc->server_name : "VAZI";
            kind = 1;
            break;
        case SQL_DBMS_VER: {
            /* "##.##.####" form; server reports e.g. "3.0.0". */
            static const char fallback[] = "00.01.0000";
            str_value = fallback;
            if (dbc->server_version != NULL) {
                int major = 0, minor = 0, patch = 0;
                if (sscanf(dbc->server_version, "%d.%d.%d", &major,
                           &minor, &patch) >= 1) {
                    /* Format into a per-connection buffer would need
                     * storage; use a small static thread-local. */
#if defined(_WIN32)
                    static char buf[16];
#else
                    static _Thread_local char buf[16];
#endif
                    snprintf(buf, sizeof(buf), "%02d.%02d.%04d", major,
                             minor, patch);
                    str_value = buf;
                }
            }
            kind = 1;
            break;
        }
        case SQL_DATABASE_NAME:
            str_value = dbc->database_name ? dbc->database_name
                        : dbc->database ? dbc->database : "";
            kind = 1;
            break;
        case SQL_DATA_SOURCE_NAME:
            str_value = dbc->dsn ? dbc->dsn : "";
            kind = 1;
            break;
        case SQL_SERVER_NAME:
            str_value = dbc->host ? dbc->host : "";
            kind = 1;
            break;
        case SQL_USER_NAME:
            str_value = dbc->user_name ? dbc->user_name : "";
            kind = 1;
            break;
        case SQL_IDENTIFIER_QUOTE_CHAR:
            str_value = "\"";
            kind = 1;
            break;
        case SQL_SEARCH_PATTERN_ESCAPE:
            str_value = "\\";
            kind = 1;
            break;
        case SQL_CATALOG_NAME_SEPARATOR:
            str_value = ".";
            kind = 1;
            break;
        case SQL_CATALOG_TERM:
            str_value = "database";
            kind = 1;
            break;
        case SQL_SCHEMA_TERM:
            str_value = "";
            kind = 1;
            break;
        case SQL_TABLE_TERM:
            str_value = "table";
            kind = 1;
            break;
        case SQL_KEYWORDS:
            str_value = "";
            kind = 1;
            break;
        case SQL_SPECIAL_CHARACTERS:
            str_value = "";
            kind = 1;
            break;
        case SQL_MAX_DRIVER_CONNECTIONS:
        case SQL_MAX_CONCURRENT_ACTIVITIES:
        case SQL_ACTIVE_ENVIRONMENTS:
            /* 0 = no driver-imposed limit (the server caps
             * connections itself, default 128). */
            short_value = 0;
            kind = 3;
            break;
        case SQL_CURSOR_COMMIT_BEHAVIOR:
        case SQL_CURSOR_ROLLBACK_BEHAVIOR:
            /* Result sets are materialised client-side, so an open
             * cursor survives commit/rollback. */
            short_value = SQL_CB_PRESERVE;
            kind = 3;
            break;
        case SQL_TXN_CAPABLE:
            short_value = SQL_TC_ALL;
            kind = 3;
            break;
        case SQL_DATA_SOURCE_READ_ONLY:
            str_value = dbc->access_mode == SQL_MODE_READ_ONLY ? "Y" : "N";
            kind = 1;
            break;
        case SQL_ACCESSIBLE_TABLES:
        case SQL_ACCESSIBLE_PROCEDURES:
            str_value = "Y";
            kind = 1;
            break;
        case SQL_EXPRESSIONS_IN_ORDERBY:
        case SQL_COLUMN_ALIAS:
        case SQL_ORDER_BY_COLUMNS_IN_SELECT:
        case SQL_LIKE_ESCAPE_CLAUSE:
            str_value = "Y";
            kind = 1;
            break;
        case SQL_NEED_LONG_DATA_LEN:
            str_value = "N";
            kind = 1;
            break;
        case SQL_CATALOG_NAME:
            str_value = "Y";
            kind = 1;
            break;
        case SQL_IDENTIFIER_CASE:
            short_value = SQL_IC_MIXED;
            kind = 3;
            break;
        case SQL_NULL_COLLATION:
            short_value = SQL_NC_HIGH;
            kind = 3;
            break;
        case SQL_GROUP_BY:
            short_value = SQL_GB_GROUP_BY_EQUALS_SELECT;
            kind = 3;
            break;
        case SQL_MAX_COLUMN_NAME_LEN:
        case SQL_MAX_TABLE_NAME_LEN:
        case SQL_MAX_CURSOR_NAME_LEN:
        case SQL_MAX_USER_NAME_LEN:
        case SQL_MAX_IDENTIFIER_LEN:
            short_value = 128;
            kind = 3;
            break;
        case SQL_MAX_CATALOG_NAME_LEN:
            short_value = 128;
            kind = 3;
            break;
        case SQL_MAX_SCHEMA_NAME_LEN:
            short_value = 0; /* no schemas */
            kind = 3;
            break;
        case SQL_DEFAULT_TXN_ISOLATION:
            num_value = SQL_TXN_READ_COMMITTED;
            kind = 2;
            break;
        case SQL_TXN_ISOLATION_OPTION:
            num_value = SQL_TXN_READ_COMMITTED |
                        SQL_TXN_REPEATABLE_READ | SQL_TXN_SERIALIZABLE;
            kind = 2;
            break;
        case SQL_SCROLL_OPTIONS:
            num_value = SQL_SO_FORWARD_ONLY;
            kind = 2;
            break;
        case SQL_FETCH_DIRECTION:
            num_value = SQL_FD_FETCH_NEXT;
            kind = 2;
            break;
        case SQL_FORWARD_ONLY_CURSOR_ATTRIBUTES1:
            num_value = SQL_CA1_NEXT;
            kind = 2;
            break;
        case SQL_DYNAMIC_CURSOR_ATTRIBUTES1:
        case SQL_KEYSET_CURSOR_ATTRIBUTES1:
        case SQL_STATIC_CURSOR_ATTRIBUTES1:
        case SQL_DYNAMIC_CURSOR_ATTRIBUTES2:
        case SQL_KEYSET_CURSOR_ATTRIBUTES2:
        case SQL_STATIC_CURSOR_ATTRIBUTES2:
        case SQL_FORWARD_ONLY_CURSOR_ATTRIBUTES2:
        case SQL_STATIC_SENSITIVITY:
            num_value = 0;
            kind = 2;
            break;
        case SQL_GETDATA_EXTENSIONS:
            num_value = SQL_GD_ANY_COLUMN | SQL_GD_ANY_ORDER |
                        SQL_GD_BOUND;
            kind = 2;
            break;
        case SQL_ODBC_INTERFACE_CONFORMANCE:
            num_value = SQL_OIC_CORE;
            kind = 2;
            break;
        case SQL_SQL_CONFORMANCE:
            num_value = SQL_SC_SQL92_ENTRY;
            kind = 2;
            break;
        case SQL_ODBC_API_CONFORMANCE:
            short_value = SQL_OAC_LEVEL1;
            kind = 3;
            break;
        case SQL_ASYNC_MODE:
            num_value = SQL_AM_NONE;
            kind = 2;
            break;
        case SQL_BATCH_ROW_COUNT:
        case SQL_BATCH_SUPPORT:
            num_value = 0;
            kind = 2;
            break;
        case SQL_PARAM_ARRAY_ROW_COUNTS:
            num_value = 1; /* SQL_PARC_NO_BATCH */
            kind = 2;
            break;
        case SQL_PARAM_ARRAY_SELECTS:
            num_value = 1; /* SQL_PAS_NO_BATCH */
            kind = 2;
            break;
        case SQL_CATALOG_USAGE:
            num_value = SQL_CU_DML_STATEMENTS |
                        SQL_CU_TABLE_DEFINITION |
                        SQL_CU_INDEX_DEFINITION |
                        SQL_CU_PRIVILEGE_DEFINITION;
            kind = 2;
            break;
        case SQL_SCHEMA_USAGE:
            num_value = 0;
            kind = 2;
            break;
        case SQL_QUALIFIER_LOCATION:
            short_value = 0;
            kind = 3;
            break;
        case SQL_SUBQUERIES:
            num_value = SQL_SQ_COMPARISON | SQL_SQ_EXISTS | SQL_SQ_IN |
                        SQL_SQ_QUANTIFIED |
                        SQL_SQ_CORRELATED_SUBQUERIES;
            kind = 2;
            break;
        case SQL_UNION:
            num_value = SQL_U_UNION | SQL_U_UNION_ALL;
            kind = 2;
            break;
        case SQL_AGGREGATE_FUNCTIONS:
            num_value = SQL_AF_ALL | SQL_AF_AVG | SQL_AF_COUNT |
                        SQL_AF_DISTINCT | SQL_AF_MAX | SQL_AF_MIN |
                        SQL_AF_SUM;
            kind = 2;
            break;
        case SQL_DDL_INDEX:
            num_value = SQL_DI_CREATE_INDEX | SQL_DI_DROP_INDEX;
            kind = 2;
            break;
        case SQL_MAX_COLUMNS_IN_TABLE:
        case SQL_MAX_COLUMNS_IN_SELECT:
        case SQL_MAX_COLUMNS_IN_GROUP_BY:
        case SQL_MAX_COLUMNS_IN_ORDER_BY:
        case SQL_MAX_COLUMNS_IN_INDEX:
        case SQL_MAX_TABLES_IN_SELECT:
        case SQL_MAX_STATEMENT_LEN:
        case SQL_MAX_ROW_SIZE:
        case SQL_MAX_INDEX_SIZE:
        case SQL_MAX_CHAR_LITERAL_LEN:
        case SQL_MAX_BINARY_LITERAL_LEN:
            /* 0 = no driver-imposed limit known. */
            num_value = 0;
            kind = 2;
            break;
        case SQL_SCROLL_CONCURRENCY:
            num_value = 1; /* SQL_SCCO_READ_ONLY */
            kind = 2;
            break;
        case SQL_ALTER_TABLE:
            num_value = 0;
            kind = 2;
            break;
        case SQL_STRING_FUNCTIONS:
            num_value = SQL_FN_STR_CONCAT | SQL_FN_STR_INSERT |
                        SQL_FN_STR_LEFT | SQL_FN_STR_LTRIM |
                        SQL_FN_STR_LENGTH | SQL_FN_STR_LOCATE |
                        SQL_FN_STR_LCASE | SQL_FN_STR_REPEAT |
                        SQL_FN_STR_REPLACE | SQL_FN_STR_RIGHT |
                        SQL_FN_STR_RTRIM | SQL_FN_STR_SUBSTRING |
                        SQL_FN_STR_UCASE | SQL_FN_STR_SPACE;
            kind = 2;
            break;
        case SQL_NUMERIC_FUNCTIONS:
            num_value = SQL_FN_NUM_ABS | SQL_FN_NUM_CEILING |
                        SQL_FN_NUM_EXP | SQL_FN_NUM_FLOOR |
                        SQL_FN_NUM_LOG | SQL_FN_NUM_LOG10 |
                        SQL_FN_NUM_MOD | SQL_FN_NUM_PI |
                        SQL_FN_NUM_POWER | SQL_FN_NUM_ROUND |
                        SQL_FN_NUM_SIGN | SQL_FN_NUM_SQRT |
                        SQL_FN_NUM_TRUNCATE;
            kind = 2;
            break;
        case SQL_SYSTEM_FUNCTIONS:
            num_value = SQL_FN_SYS_DBNAME | SQL_FN_SYS_IFNULL |
                        SQL_FN_SYS_USERNAME;
            kind = 2;
            break;
        case SQL_TIMEDATE_FUNCTIONS:
            num_value = SQL_FN_TD_CURDATE | SQL_FN_TD_CURTIME |
                        SQL_FN_TD_DAYOFMONTH | SQL_FN_TD_DAYOFWEEK |
                        SQL_FN_TD_DAYOFYEAR | SQL_FN_TD_HOUR |
                        SQL_FN_TD_MINUTE | SQL_FN_TD_MONTH |
                        SQL_FN_TD_NOW | SQL_FN_TD_QUARTER |
                        SQL_FN_TD_SECOND | SQL_FN_TD_TIMESTAMPADD |
                        SQL_FN_TD_TIMESTAMPDIFF | SQL_FN_TD_WEEK |
                        SQL_FN_TD_YEAR;
            kind = 2;
            break;
        case SQL_TIMEDATE_ADD_INTERVALS:
        case SQL_TIMEDATE_DIFF_INTERVALS:
            num_value = SQL_FN_TSI_SECOND | SQL_FN_TSI_MINUTE |
                        SQL_FN_TSI_HOUR | SQL_FN_TSI_DAY |
                        SQL_FN_TSI_WEEK | SQL_FN_TSI_MONTH |
                        SQL_FN_TSI_QUARTER | SQL_FN_TSI_YEAR;
            kind = 2;
            break;
        case SQL_CONVERT_FUNCTIONS:
            num_value = SQL_FN_CVT_CONVERT;
            kind = 2;
            break;
        case SQL_OJ_CAPABILITIES:
            num_value = SQL_OJ_LEFT | SQL_OJ_RIGHT | SQL_OJ_FULL |
                        SQL_OJ_INNER | SQL_OJ_ALL_COMPARISON_OPS;
            kind = 2;
            break;
        default:
            if (info_type >= SQL_CONVERT_BIGINT &&
                info_type <= SQL_CONVERT_LONGVARBINARY) {
                num_value = 0;
                kind = 2;
                break;
            }
            if (info_type == SQL_CONVERT_GUID) {
                num_value = 0;
                kind = 2;
                break;
            }
            diag_set(&dbc->diag, "HY096", 0,
                     "invalid information type %u", (unsigned)info_type);
            return SQL_ERROR;
    }
    if (kind == 1) {
        return copy_out_string(&dbc->diag, str_value,
                               (SQLCHAR *)info_value_ptr, buffer_length,
                               string_length_ptr);
    }
    if (kind == 2) {
        if (info_value_ptr != NULL)
            *(SQLUINTEGER *)info_value_ptr = num_value;
        if (string_length_ptr) *string_length_ptr = SQL_IS_UINTEGER;
        return SQL_SUCCESS;
    }
    if (info_value_ptr != NULL)
        *(SQLUSMALLINT *)info_value_ptr = short_value;
    if (string_length_ptr) *string_length_ptr = SQL_IS_USMALLINT;
    return SQL_SUCCESS;
}

static const SQLUSMALLINT vz_supported_functions[] = {
    SQL_API_SQLALLOCCONNECT, SQL_API_SQLALLOCENV, SQL_API_SQLALLOCSTMT,
    SQL_API_SQLBINDCOL, SQL_API_SQLCANCEL, SQL_API_SQLCOLATTRIBUTES,
    SQL_API_SQLCONNECT, SQL_API_SQLDESCRIBECOL, SQL_API_SQLDISCONNECT,
    SQL_API_SQLERROR, SQL_API_SQLEXECDIRECT, SQL_API_SQLEXECUTE,
    SQL_API_SQLFETCH, SQL_API_SQLFREECONNECT, SQL_API_SQLFREEENV,
    SQL_API_SQLFREESTMT, SQL_API_SQLGETCURSORNAME,
    SQL_API_SQLNUMRESULTCOLS, SQL_API_SQLPREPARE, SQL_API_SQLROWCOUNT,
    SQL_API_SQLSETCURSORNAME, SQL_API_SQLSETPARAM, SQL_API_SQLTRANSACT,
    SQL_API_SQLDRIVERCONNECT, SQL_API_SQLGETCONNECTOPTION,
    SQL_API_SQLGETDATA, SQL_API_SQLGETFUNCTIONS, SQL_API_SQLGETINFO,
    SQL_API_SQLGETSTMTOPTION, SQL_API_SQLGETTYPEINFO,
    SQL_API_SQLSETCONNECTOPTION, SQL_API_SQLSETSTMTOPTION,
    SQL_API_SQLTABLES, SQL_API_SQLCOLUMNS, SQL_API_SQLMORERESULTS,
    SQL_API_SQLNATIVESQL, SQL_API_SQLNUMPARAMS, SQL_API_SQLPRIMARYKEYS,
    SQL_API_SQLDESCRIBEPARAM, SQL_API_SQLSTATISTICS,
    SQL_API_SQLSPECIALCOLUMNS, SQL_API_SQLFOREIGNKEYS,
    SQL_API_SQLPROCEDURES, SQL_API_SQLPROCEDURECOLUMNS,
    SQL_API_SQLTABLEPRIVILEGES, SQL_API_SQLCOLUMNPRIVILEGES,
    SQL_API_SQLALLOCHANDLE, SQL_API_SQLBINDPARAMETER,
    SQL_API_SQLCLOSECURSOR, SQL_API_SQLCOLATTRIBUTE, SQL_API_SQLENDTRAN,
    SQL_API_SQLFETCHSCROLL, SQL_API_SQLFREEHANDLE,
    SQL_API_SQLGETCONNECTATTR, SQL_API_SQLGETDIAGFIELD,
    SQL_API_SQLGETDIAGREC, SQL_API_SQLGETENVATTR,
    SQL_API_SQLGETSTMTATTR, SQL_API_SQLSETCONNECTATTR,
    SQL_API_SQLSETENVATTR, SQL_API_SQLSETSTMTATTR
};

SQLRETURN SQL_API SQLGetFunctions(SQLHDBC connection_handle,
                                  SQLUSMALLINT function_id,
                                  SQLUSMALLINT *supported_ptr) {
    VzDbc *dbc = (VzDbc *)connection_handle;
    size_t i;
    if (dbc == NULL) return SQL_INVALID_HANDLE;
    diag_clear(&dbc->diag);
    if (supported_ptr == NULL) {
        diag_set(&dbc->diag, "HY009", 0, "NULL supported pointer");
        return SQL_ERROR;
    }
    if (function_id == SQL_API_ALL_FUNCTIONS) {
        memset(supported_ptr, 0, 100 * sizeof(SQLUSMALLINT));
        for (i = 0; i < sizeof(vz_supported_functions) /
                            sizeof(vz_supported_functions[0]); i++) {
            SQLUSMALLINT id = vz_supported_functions[i];
            if (id < 100)
                supported_ptr[id >> 4] |=
                    (SQLUSMALLINT)(1u << (id & 0xF));
        }
        return SQL_SUCCESS;
    }
    if (function_id == SQL_API_ODBC3_ALL_FUNCTIONS) {
        memset(supported_ptr, 0,
               SQL_API_ODBC3_ALL_FUNCTIONS_SIZE * sizeof(SQLUSMALLINT));
        for (i = 0; i < sizeof(vz_supported_functions) /
                            sizeof(vz_supported_functions[0]); i++) {
            SQLUSMALLINT id = vz_supported_functions[i];
            supported_ptr[id >> 4] |= (SQLUSMALLINT)(1u << (id & 0xF));
        }
        return SQL_SUCCESS;
    }
    *supported_ptr = SQL_FALSE;
    for (i = 0; i < sizeof(vz_supported_functions) /
                        sizeof(vz_supported_functions[0]); i++) {
        if (vz_supported_functions[i] == function_id) {
            *supported_ptr = SQL_TRUE;
            break;
        }
    }
    return SQL_SUCCESS;
}

/* ------------------------------------------------------------------ */
/* Wide-character entry points (UTF-16 <-> UTF-8 delegation)           */
/* ------------------------------------------------------------------ */

SQLRETURN SQL_API SQLConnectW(SQLHDBC connection_handle,
                              SQLWCHAR *server_name, SQLSMALLINT name_length1,
                              SQLWCHAR *user_name, SQLSMALLINT name_length2,
                              SQLWCHAR *authentication,
                              SQLSMALLINT name_length3) {
    char *server = input_wstring(server_name, name_length1);
    char *user = input_wstring(user_name, name_length2);
    char *pass = input_wstring(authentication, name_length3);
    SQLRETURN rc = SQLConnect(connection_handle, (SQLCHAR *)server,
                              SQL_NTS, (SQLCHAR *)user, SQL_NTS,
                              (SQLCHAR *)pass, SQL_NTS);
    free(server);
    free(user);
    free(pass);
    return rc;
}

SQLRETURN SQL_API SQLDriverConnectW(SQLHDBC connection_handle,
                                    SQLHWND window_handle,
                                    SQLWCHAR *in_connection_string,
                                    SQLSMALLINT string_length1,
                                    SQLWCHAR *out_connection_string,
                                    SQLSMALLINT buffer_length,
                                    SQLSMALLINT *string_length2_ptr,
                                    SQLUSMALLINT driver_completion) {
    VzDbc *dbc = (VzDbc *)connection_handle;
    char *cs = input_wstring(in_connection_string, string_length1);
    char out_buf[1024];
    SQLSMALLINT out_len = 0;
    SQLRETURN rc;
    if (dbc == NULL) {
        free(cs);
        return SQL_INVALID_HANDLE;
    }
    rc = SQLDriverConnect(connection_handle, window_handle, (SQLCHAR *)cs,
                          SQL_NTS, (SQLCHAR *)out_buf,
                          (SQLSMALLINT)sizeof(out_buf), &out_len,
                          driver_completion);
    free(cs);
    if ((rc == SQL_SUCCESS || rc == SQL_SUCCESS_WITH_INFO) &&
        out_connection_string != NULL) {
        SQLRETURN wrc = copy_out_wstring(&dbc->diag, out_buf,
                                         out_connection_string,
                                         buffer_length, string_length2_ptr);
        if (wrc == SQL_SUCCESS_WITH_INFO) rc = wrc;
    } else if (string_length2_ptr != NULL) {
        *string_length2_ptr = 0;
    }
    return rc;
}

SQLRETURN SQL_API SQLBrowseConnectW(SQLHDBC connection_handle,
                                    SQLWCHAR *in_connection_string,
                                    SQLSMALLINT string_length1,
                                    SQLWCHAR *out_connection_string,
                                    SQLSMALLINT buffer_length,
                                    SQLSMALLINT *string_length2_ptr) {
    (void)in_connection_string; (void)string_length1;
    (void)out_connection_string; (void)buffer_length;
    (void)string_length2_ptr;
    return SQLBrowseConnect(connection_handle, NULL, 0, NULL, 0, NULL);
}

SQLRETURN SQL_API SQLExecDirectW(SQLHSTMT statement_handle,
                                 SQLWCHAR *statement_text,
                                 SQLINTEGER text_length) {
    char *sql = input_wstring(statement_text, text_length);
    SQLRETURN rc = SQLExecDirect(statement_handle, (SQLCHAR *)sql, SQL_NTS);
    free(sql);
    return rc;
}

SQLRETURN SQL_API SQLPrepareW(SQLHSTMT statement_handle,
                              SQLWCHAR *statement_text,
                              SQLINTEGER text_length) {
    char *sql = input_wstring(statement_text, text_length);
    SQLRETURN rc = SQLPrepare(statement_handle, (SQLCHAR *)sql, SQL_NTS);
    free(sql);
    return rc;
}

SQLRETURN SQL_API SQLDescribeColW(SQLHSTMT statement_handle,
                                  SQLUSMALLINT column_number,
                                  SQLWCHAR *column_name,
                                  SQLSMALLINT buffer_length,
                                  SQLSMALLINT *name_length_ptr,
                                  SQLSMALLINT *data_type_ptr,
                                  SQLULEN *column_size_ptr,
                                  SQLSMALLINT *decimal_digits_ptr,
                                  SQLSMALLINT *nullable_ptr) {
    VzStmt *stmt = (VzStmt *)statement_handle;
    VzColumn *col;
    if (stmt == NULL) return SQL_INVALID_HANDLE;
    diag_clear(&stmt->diag);
    col = stmt_column(stmt, column_number);
    if (col == NULL) {
        diag_set(&stmt->diag, "HY000", 0,
                 "invalid column number %u", (unsigned)column_number);
        return SQL_ERROR;
    }
    if (data_type_ptr) *data_type_ptr = col->sql_type;
    if (column_size_ptr) *column_size_ptr = col->column_size;
    if (decimal_digits_ptr) *decimal_digits_ptr = col->decimal_digits;
    if (nullable_ptr) *nullable_ptr = col->nullable;
    return copy_out_wstring(&stmt->diag, col->name ? col->name : "",
                            column_name, buffer_length, name_length_ptr);
}

SQLRETURN SQL_API SQLColAttributeW(SQLHSTMT statement_handle,
                                   SQLUSMALLINT column_number,
                                   SQLUSMALLINT field_identifier,
                                   SQLPOINTER character_attribute_ptr,
                                   SQLSMALLINT buffer_length,
                                   SQLSMALLINT *string_length_ptr,
                                   SQLLEN *numeric_attribute_ptr) {
    VzStmt *stmt = (VzStmt *)statement_handle;
    char buf[512];
    SQLSMALLINT len = 0;
    SQLRETURN rc;
    if (stmt == NULL) return SQL_INVALID_HANDLE;
    /* String attributes come back through a UTF-8 scratch buffer;
     * numeric attributes pass straight through. buffer_length for
     * the wide variant is in bytes. */
    rc = SQLColAttribute(statement_handle, column_number, field_identifier,
                         buf, (SQLSMALLINT)sizeof(buf), &len,
                         numeric_attribute_ptr);
    if ((rc == SQL_SUCCESS || rc == SQL_SUCCESS_WITH_INFO) &&
        character_attribute_ptr != NULL && len > 0) {
        int truncated = 0;
        size_t units = utf8_to_utf16_buf(buf, strlen(buf),
                                         (SQLWCHAR *)character_attribute_ptr,
                                         buffer_length > 0
                                             ? (size_t)buffer_length : 0,
                                         &truncated);
        if (string_length_ptr)
            *string_length_ptr =
                (SQLSMALLINT)(units * sizeof(SQLWCHAR));
        if (truncated) {
            diag_set(&stmt->diag, "01004", 0,
                     "string data, right truncated");
            return SQL_SUCCESS_WITH_INFO;
        }
    } else if (string_length_ptr != NULL &&
               (rc == SQL_SUCCESS || rc == SQL_SUCCESS_WITH_INFO)) {
        *string_length_ptr = 0;
    }
    return rc;
}

SQLRETURN SQL_API SQLGetDiagRecW(SQLSMALLINT handle_type, SQLHANDLE handle,
                                 SQLSMALLINT rec_number, SQLWCHAR *sqlstate,
                                 SQLINTEGER *native_error_ptr,
                                 SQLWCHAR *message_text,
                                 SQLSMALLINT buffer_length,
                                 SQLSMALLINT *text_length_ptr) {
    VzDiag *diag = diag_for_handle(handle_type, handle);
    SQLRETURN rc = SQL_SUCCESS;
    if (diag == NULL) return SQL_INVALID_HANDLE;
    if (rec_number < 1) return SQL_ERROR;
    if (rec_number > 1) return SQL_NO_DATA;
    if (sqlstate != NULL) {
        int i;
        for (i = 0; i < 6; i++) sqlstate[i] = (SQLWCHAR)diag->state[i];
    }
    if (native_error_ptr != NULL) *native_error_ptr = diag->native;
    if (message_text != NULL || text_length_ptr != NULL) {
        VzDiag scratch;
        diag_clear(&scratch);
        rc = copy_out_wstring(&scratch, diag->message, message_text,
                              buffer_length, text_length_ptr);
    }
    return rc;
}

SQLRETURN SQL_API SQLGetDiagFieldW(SQLSMALLINT handle_type, SQLHANDLE handle,
                                   SQLSMALLINT rec_number,
                                   SQLSMALLINT diag_identifier,
                                   SQLPOINTER diag_info_ptr,
                                   SQLSMALLINT buffer_length,
                                   SQLSMALLINT *string_length_ptr) {
    char buf[512];
    SQLSMALLINT len = 0;
    SQLRETURN rc = SQLGetDiagField(handle_type, handle, rec_number,
                                   diag_identifier, buf,
                                   (SQLSMALLINT)sizeof(buf), &len);
    if ((rc == SQL_SUCCESS || rc == SQL_SUCCESS_WITH_INFO) &&
        diag_info_ptr != NULL && len > 0 &&
        diag_identifier != SQL_DIAG_NUMBER &&
        diag_identifier != SQL_DIAG_RETURNCODE &&
        diag_identifier != SQL_DIAG_ROW_COUNT &&
        diag_identifier != SQL_DIAG_NATIVE &&
        diag_identifier != SQL_DIAG_DYNAMIC_FUNCTION_CODE &&
        diag_identifier != SQL_DIAG_CURSOR_ROW_COUNT &&
        diag_identifier != SQL_DIAG_ROW_NUMBER &&
        diag_identifier != SQL_DIAG_COLUMN_NUMBER) {
        int truncated = 0;
        size_t units = utf8_to_utf16_buf(buf, strlen(buf),
                                         (SQLWCHAR *)diag_info_ptr,
                                         buffer_length > 0
                                             ? (size_t)buffer_length : 0,
                                         &truncated);
        if (string_length_ptr)
            *string_length_ptr =
                (SQLSMALLINT)(units * sizeof(SQLWCHAR));
        if (truncated) return SQL_SUCCESS_WITH_INFO;
    } else if ((rc == SQL_SUCCESS || rc == SQL_SUCCESS_WITH_INFO) &&
               diag_info_ptr != NULL) {
        /* Numeric field: the ANSI call wrote it into buf. */
        memcpy(diag_info_ptr, buf, sizeof(SQLLEN));
        if (string_length_ptr) *string_length_ptr = len;
    }
    return rc;
}

SQLRETURN SQL_API SQLGetInfoW(SQLHDBC connection_handle,
                              SQLUSMALLINT info_type,
                              SQLPOINTER info_value_ptr,
                              SQLSMALLINT buffer_length,
                              SQLSMALLINT *string_length_ptr) {
    VzDbc *dbc = (VzDbc *)connection_handle;
    char buf[512];
    SQLSMALLINT len = 0;
    SQLRETURN rc;
    if (dbc == NULL) return SQL_INVALID_HANDLE;
    rc = SQLGetInfo(connection_handle, info_type, buf,
                    (SQLSMALLINT)sizeof(buf), &len);
    if (rc != SQL_SUCCESS && rc != SQL_SUCCESS_WITH_INFO) return rc;
    if (len == SQL_IS_UINTEGER || len == SQL_IS_USMALLINT ||
        len == SQL_IS_INTEGER || len == SQL_IS_SMALLINT) {
        if (info_value_ptr != NULL)
            memcpy(info_value_ptr, buf, sizeof(SQLUINTEGER));
        if (string_length_ptr) *string_length_ptr = len;
        return rc;
    }
    if (info_value_ptr != NULL) {
        int truncated = 0;
        size_t units = utf8_to_utf16_buf(buf, strlen(buf),
                                         (SQLWCHAR *)info_value_ptr,
                                         buffer_length > 0
                                             ? (size_t)buffer_length : 0,
                                         &truncated);
        if (string_length_ptr)
            *string_length_ptr =
                (SQLSMALLINT)(units * sizeof(SQLWCHAR));
        if (truncated) {
            diag_set(&dbc->diag, "01004", 0,
                     "string data, right truncated");
            return SQL_SUCCESS_WITH_INFO;
        }
    } else if (string_length_ptr != NULL) {
        *string_length_ptr =
            (SQLSMALLINT)(utf8_utf16_units(buf, strlen(buf)) *
                          sizeof(SQLWCHAR));
    }
    return rc;
}

SQLRETURN SQL_API SQLTablesW(SQLHSTMT statement_handle,
                             SQLWCHAR *catalog_name, SQLSMALLINT name_length1,
                             SQLWCHAR *schema_name, SQLSMALLINT name_length2,
                             SQLWCHAR *table_name, SQLSMALLINT name_length3,
                             SQLWCHAR *table_type, SQLSMALLINT name_length4) {
    char *cat = input_wstring(catalog_name, name_length1);
    char *schem = input_wstring(schema_name, name_length2);
    char *table = input_wstring(table_name, name_length3);
    char *type = input_wstring(table_type, name_length4);
    SQLRETURN rc = SQLTables(statement_handle, (SQLCHAR *)cat, SQL_NTS,
                             (SQLCHAR *)schem, SQL_NTS,
                             (SQLCHAR *)table, SQL_NTS,
                             (SQLCHAR *)type, SQL_NTS);
    free(cat);
    free(schem);
    free(table);
    free(type);
    return rc;
}

SQLRETURN SQL_API SQLColumnsW(SQLHSTMT statement_handle,
                              SQLWCHAR *catalog_name,
                              SQLSMALLINT name_length1,
                              SQLWCHAR *schema_name,
                              SQLSMALLINT name_length2,
                              SQLWCHAR *table_name, SQLSMALLINT name_length3,
                              SQLWCHAR *column_name,
                              SQLSMALLINT name_length4) {
    char *cat = input_wstring(catalog_name, name_length1);
    char *schem = input_wstring(schema_name, name_length2);
    char *table = input_wstring(table_name, name_length3);
    char *column = input_wstring(column_name, name_length4);
    SQLRETURN rc = SQLColumns(statement_handle, (SQLCHAR *)cat, SQL_NTS,
                              (SQLCHAR *)schem, SQL_NTS,
                              (SQLCHAR *)table, SQL_NTS,
                              (SQLCHAR *)column, SQL_NTS);
    free(cat);
    free(schem);
    free(table);
    free(column);
    return rc;
}

SQLRETURN SQL_API SQLPrimaryKeysW(SQLHSTMT statement_handle,
                                  SQLWCHAR *catalog_name,
                                  SQLSMALLINT name_length1,
                                  SQLWCHAR *schema_name,
                                  SQLSMALLINT name_length2,
                                  SQLWCHAR *table_name,
                                  SQLSMALLINT name_length3) {
    char *cat = input_wstring(catalog_name, name_length1);
    char *schem = input_wstring(schema_name, name_length2);
    char *table = input_wstring(table_name, name_length3);
    SQLRETURN rc = SQLPrimaryKeys(statement_handle, (SQLCHAR *)cat, SQL_NTS,
                                  (SQLCHAR *)schem, SQL_NTS,
                                  (SQLCHAR *)table, SQL_NTS);
    free(cat);
    free(schem);
    free(table);
    return rc;
}

SQLRETURN SQL_API SQLStatisticsW(SQLHSTMT statement_handle,
                                 SQLWCHAR *catalog_name,
                                 SQLSMALLINT name_length1,
                                 SQLWCHAR *schema_name,
                                 SQLSMALLINT name_length2,
                                 SQLWCHAR *table_name,
                                 SQLSMALLINT name_length3,
                                 SQLUSMALLINT unique, SQLUSMALLINT reserved) {
    char *cat = input_wstring(catalog_name, name_length1);
    char *schem = input_wstring(schema_name, name_length2);
    char *table = input_wstring(table_name, name_length3);
    SQLRETURN rc = SQLStatistics(statement_handle, (SQLCHAR *)cat, SQL_NTS,
                                 (SQLCHAR *)schem, SQL_NTS,
                                 (SQLCHAR *)table, SQL_NTS, unique,
                                 reserved);
    free(cat);
    free(schem);
    free(table);
    return rc;
}

SQLRETURN SQL_API SQLSpecialColumnsW(SQLHSTMT statement_handle,
                                     SQLUSMALLINT identifier_type,
                                     SQLWCHAR *catalog_name,
                                     SQLSMALLINT name_length1,
                                     SQLWCHAR *schema_name,
                                     SQLSMALLINT name_length2,
                                     SQLWCHAR *table_name,
                                     SQLSMALLINT name_length3,
                                     SQLUSMALLINT scope,
                                     SQLUSMALLINT nullable) {
    char *cat = input_wstring(catalog_name, name_length1);
    char *schem = input_wstring(schema_name, name_length2);
    char *table = input_wstring(table_name, name_length3);
    SQLRETURN rc = SQLSpecialColumns(
        statement_handle, identifier_type, (SQLCHAR *)cat, SQL_NTS,
        (SQLCHAR *)schem, SQL_NTS, (SQLCHAR *)table, SQL_NTS, scope,
        nullable);
    free(cat);
    free(schem);
    free(table);
    return rc;
}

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
                                  SQLSMALLINT name_length6) {
    char *pk_cat = input_wstring(pk_catalog_name, name_length1);
    char *pk_schem = input_wstring(pk_schema_name, name_length2);
    char *pk_table = input_wstring(pk_table_name, name_length3);
    char *fk_cat = input_wstring(fk_catalog_name, name_length4);
    char *fk_schem = input_wstring(fk_schema_name, name_length5);
    char *fk_table = input_wstring(fk_table_name, name_length6);
    SQLRETURN rc = SQLForeignKeys(
        statement_handle, (SQLCHAR *)pk_cat, SQL_NTS,
        (SQLCHAR *)pk_schem, SQL_NTS, (SQLCHAR *)pk_table, SQL_NTS,
        (SQLCHAR *)fk_cat, SQL_NTS, (SQLCHAR *)fk_schem, SQL_NTS,
        (SQLCHAR *)fk_table, SQL_NTS);
    free(pk_cat); free(pk_schem); free(pk_table);
    free(fk_cat); free(fk_schem); free(fk_table);
    return rc;
}

SQLRETURN SQL_API SQLProceduresW(SQLHSTMT statement_handle,
                                 SQLWCHAR *catalog_name,
                                 SQLSMALLINT name_length1,
                                 SQLWCHAR *schema_name,
                                 SQLSMALLINT name_length2,
                                 SQLWCHAR *proc_name,
                                 SQLSMALLINT name_length3) {
    char *cat = input_wstring(catalog_name, name_length1);
    char *schem = input_wstring(schema_name, name_length2);
    char *proc = input_wstring(proc_name, name_length3);
    SQLRETURN rc = SQLProcedures(statement_handle, (SQLCHAR *)cat, SQL_NTS,
                                 (SQLCHAR *)schem, SQL_NTS,
                                 (SQLCHAR *)proc, SQL_NTS);
    free(cat);
    free(schem);
    free(proc);
    return rc;
}

SQLRETURN SQL_API SQLProcedureColumnsW(SQLHSTMT statement_handle,
                                       SQLWCHAR *catalog_name,
                                       SQLSMALLINT name_length1,
                                       SQLWCHAR *schema_name,
                                       SQLSMALLINT name_length2,
                                       SQLWCHAR *proc_name,
                                       SQLSMALLINT name_length3,
                                       SQLWCHAR *column_name,
                                       SQLSMALLINT name_length4) {
    char *cat = input_wstring(catalog_name, name_length1);
    char *schem = input_wstring(schema_name, name_length2);
    char *proc = input_wstring(proc_name, name_length3);
    char *column = input_wstring(column_name, name_length4);
    SQLRETURN rc = SQLProcedureColumns(
        statement_handle, (SQLCHAR *)cat, SQL_NTS, (SQLCHAR *)schem,
        SQL_NTS, (SQLCHAR *)proc, SQL_NTS, (SQLCHAR *)column, SQL_NTS);
    free(cat);
    free(schem);
    free(proc);
    free(column);
    return rc;
}

SQLRETURN SQL_API SQLTablePrivilegesW(SQLHSTMT statement_handle,
                                      SQLWCHAR *catalog_name,
                                      SQLSMALLINT name_length1,
                                      SQLWCHAR *schema_name,
                                      SQLSMALLINT name_length2,
                                      SQLWCHAR *table_name,
                                      SQLSMALLINT name_length3) {
    char *cat = input_wstring(catalog_name, name_length1);
    char *schem = input_wstring(schema_name, name_length2);
    char *table = input_wstring(table_name, name_length3);
    SQLRETURN rc = SQLTablePrivileges(
        statement_handle, (SQLCHAR *)cat, SQL_NTS, (SQLCHAR *)schem,
        SQL_NTS, (SQLCHAR *)table, SQL_NTS);
    free(cat);
    free(schem);
    free(table);
    return rc;
}

SQLRETURN SQL_API SQLColumnPrivilegesW(SQLHSTMT statement_handle,
                                       SQLWCHAR *catalog_name,
                                       SQLSMALLINT name_length1,
                                       SQLWCHAR *schema_name,
                                       SQLSMALLINT name_length2,
                                       SQLWCHAR *table_name,
                                       SQLSMALLINT name_length3,
                                       SQLWCHAR *column_name,
                                       SQLSMALLINT name_length4) {
    char *cat = input_wstring(catalog_name, name_length1);
    char *schem = input_wstring(schema_name, name_length2);
    char *table = input_wstring(table_name, name_length3);
    char *column = input_wstring(column_name, name_length4);
    SQLRETURN rc = SQLColumnPrivileges(
        statement_handle, (SQLCHAR *)cat, SQL_NTS, (SQLCHAR *)schem,
        SQL_NTS, (SQLCHAR *)table, SQL_NTS, (SQLCHAR *)column, SQL_NTS);
    free(cat);
    free(schem);
    free(table);
    free(column);
    return rc;
}

SQLRETURN SQL_API SQLNativeSqlW(SQLHDBC connection_handle,
                                SQLWCHAR *in_statement_text,
                                SQLINTEGER text_length1,
                                SQLWCHAR *out_statement_text,
                                SQLINTEGER buffer_length,
                                SQLINTEGER *text_length2_ptr) {
    VzDbc *dbc = (VzDbc *)connection_handle;
    char *sql = input_wstring(in_statement_text, text_length1);
    SQLRETURN rc = SQL_SUCCESS;
    if (dbc == NULL) {
        free(sql);
        return SQL_INVALID_HANDLE;
    }
    diag_clear(&dbc->diag);
    if (sql == NULL) {
        diag_set(&dbc->diag, "HY009", 0, "NULL statement text");
        return SQL_ERROR;
    }
    if (out_statement_text != NULL && buffer_length > 0) {
        int truncated = 0;
        size_t units = utf8_to_utf16_buf(sql, strlen(sql),
                                         out_statement_text,
                                         (size_t)buffer_length *
                                             sizeof(SQLWCHAR),
                                         &truncated);
        if (text_length2_ptr) *text_length2_ptr = (SQLINTEGER)units;
        if (truncated) {
            diag_set(&dbc->diag, "01004", 0,
                     "string data, right truncated");
            rc = SQL_SUCCESS_WITH_INFO;
        }
    } else if (text_length2_ptr != NULL) {
        *text_length2_ptr =
            (SQLINTEGER)utf8_utf16_units(sql, strlen(sql));
    }
    free(sql);
    return rc;
}

SQLRETURN SQL_API SQLSetCursorNameW(SQLHSTMT statement_handle,
                                    SQLWCHAR *cursor_name,
                                    SQLSMALLINT name_length) {
    char *name = input_wstring(cursor_name, name_length);
    SQLRETURN rc = SQLSetCursorName(statement_handle, (SQLCHAR *)name,
                                    SQL_NTS);
    free(name);
    return rc;
}

SQLRETURN SQL_API SQLGetCursorNameW(SQLHSTMT statement_handle,
                                    SQLWCHAR *cursor_name,
                                    SQLSMALLINT buffer_length,
                                    SQLSMALLINT *name_length_ptr) {
    VzStmt *stmt = (VzStmt *)statement_handle;
    char buf[256];
    SQLSMALLINT len = 0;
    SQLRETURN rc;
    if (stmt == NULL) return SQL_INVALID_HANDLE;
    rc = SQLGetCursorName(statement_handle, (SQLCHAR *)buf,
                          (SQLSMALLINT)sizeof(buf), &len);
    if (rc != SQL_SUCCESS && rc != SQL_SUCCESS_WITH_INFO) return rc;
    return copy_out_wstring(&stmt->diag, buf, cursor_name, buffer_length,
                            name_length_ptr);
}

SQLRETURN SQL_API SQLSetConnectAttrW(SQLHDBC connection_handle,
                                     SQLINTEGER attribute, SQLPOINTER value,
                                     SQLINTEGER string_length) {
    if (attribute == SQL_ATTR_CURRENT_CATALOG && value != NULL) {
        char *name = input_wstring((SQLWCHAR *)value, string_length);
        SQLRETURN rc = SQLSetConnectAttr(connection_handle, attribute,
                                         name, SQL_NTS);
        free(name);
        return rc;
    }
    return SQLSetConnectAttr(connection_handle, attribute, value,
                             string_length);
}

SQLRETURN SQL_API SQLGetConnectAttrW(SQLHDBC connection_handle,
                                     SQLINTEGER attribute, SQLPOINTER value,
                                     SQLINTEGER buffer_length,
                                     SQLINTEGER *string_length) {
    if (attribute == SQL_ATTR_CURRENT_CATALOG) {
        VzDbc *dbc = (VzDbc *)connection_handle;
        char buf[256];
        SQLINTEGER len = 0;
        SQLRETURN rc;
        if (dbc == NULL) return SQL_INVALID_HANDLE;
        rc = SQLGetConnectAttr(connection_handle, attribute, buf,
                               (SQLINTEGER)sizeof(buf), &len);
        if (rc != SQL_SUCCESS && rc != SQL_SUCCESS_WITH_INFO) return rc;
        if (value != NULL) {
            int truncated = 0;
            size_t units = utf8_to_utf16_buf(buf, strlen(buf),
                                             (SQLWCHAR *)value,
                                             buffer_length > 0
                                                 ? (size_t)buffer_length
                                                 : 0,
                                             &truncated);
            if (string_length)
                *string_length =
                    (SQLINTEGER)(units * sizeof(SQLWCHAR));
            if (truncated) return SQL_SUCCESS_WITH_INFO;
        } else if (string_length != NULL) {
            *string_length = (SQLINTEGER)(utf8_utf16_units(
                                              buf, strlen(buf)) *
                                          sizeof(SQLWCHAR));
        }
        return rc;
    }
    return SQLGetConnectAttr(connection_handle, attribute, value,
                             buffer_length, string_length);
}
