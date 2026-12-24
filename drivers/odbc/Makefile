# VAZI ODBC driver build.
#
# Uses the system unixODBC headers when installed (/usr/include/sql.h);
# otherwise falls back to the bundled ABI-compatible subset in
# include/ so the driver and its direct-API test harness can still be
# built and tested. Production builds should install unixODBC dev
# headers (Debian/Ubuntu: unixodbc-dev) and a driver manager.
#
# TLS: when the OpenSSL headers are present (/usr/include/openssl/
# ssl.h, Debian/Ubuntu: libssl-dev) the driver is built with TLS
# support (SSLMODE/SSLCA connection keys, certificate + hostname
# verification, no skip-verify) and linked against libssl/libcrypto.
# Force with VAZI_ODBC_TLS=1 or disable with VAZI_ODBC_TLS=0. A build
# without TLS refuses TLS connection strings instead of falling back
# to plaintext.

CC ?= cc
CFLAGS ?= -O2 -g
WARN := -Wall -Wextra -Werror
STD := -std=gnu11

ifeq ($(wildcard /usr/include/sql.h),)
ODBC_INCLUDE := -Iinclude
ODBC_NOTE := bundled fallback headers (no system sql.h found)
else
ODBC_INCLUDE :=
ODBC_NOTE := system ODBC headers
endif

VAZI_ODBC_TLS ?= $(if $(wildcard /usr/include/openssl/ssl.h),1,0)
ifeq ($(VAZI_ODBC_TLS),1)
TLS_CFLAGS := -DVAZI_ODBC_HAVE_OPENSSL
TLS_LIBS := -lssl -lcrypto
TLS_NOTE := TLS via OpenSSL
else
TLS_CFLAGS :=
TLS_LIBS :=
TLS_NOTE := no TLS (OpenSSL headers not found or VAZI_ODBC_TLS=0)
endif

all: libvazi_odbc.so
	@echo "built with $(ODBC_NOTE); $(TLS_NOTE)"

# -Bsymbolic (Linux/GNU ld): bind the driver's internal calls to
# its own SQL* entry points. Without it, when a driver manager
# (unixODBC/isql) dlopens the driver into a process that already
# has libodbc loaded, internal calls such as SQLAllocConnect ->
# SQLAllocHandle interpose to the driver manager's symbols and
# fail with IM005 (seen in CI #91's isql smoke test).
ifeq ($(shell uname -s),Linux)
SYMBOLIC := -Wl,-Bsymbolic
else
SYMBOLIC :=
endif

libvazi_odbc.so: vazi_odbc.c vazi_odbc.h
	$(CC) $(STD) $(CFLAGS) $(WARN) -fPIC -shared $(ODBC_INCLUDE) \
		$(TLS_CFLAGS) $(SYMBOLIC) -o $@ vazi_odbc.c $(TLS_LIBS)

tests/odbc_test: tests/odbc_test.c vazi_odbc.c vazi_odbc.h
	$(CC) $(STD) $(CFLAGS) $(WARN) $(ODBC_INCLUDE) $(TLS_CFLAGS) \
		-o $@ tests/odbc_test.c vazi_odbc.c $(TLS_LIBS)

# Build the harness and run it against a throwaway vazi-server.
# Invoke via bash explicitly: run_tests.sh is stored mode 100644 in
# git (connector pushes do not preserve the executable bit), so a
# fresh CI checkout cannot exec it directly ("Permission denied",
# make exit 2 — CI #91/#92/#93).
test: tests/odbc_test
	bash ./run_tests.sh

clean:
	rm -f libvazi_odbc.so tests/odbc_test

.PHONY: all test clean
