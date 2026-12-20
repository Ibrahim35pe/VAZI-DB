# VAZI ODBC driver build.
#
# Uses the system unixODBC headers when installed (/usr/include/sql.h);
# otherwise falls back to the bundled ABI-compatible subset in
# include/ so the driver and its direct-API test harness can still be
# built and tested. Production builds should install unixODBC dev
# headers (Debian/Ubuntu: unixodbc-dev) and a driver manager.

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

all: libvazi_odbc.so
	@echo "built with $(ODBC_NOTE)"

libvazi_odbc.so: vazi_odbc.c vazi_odbc.h
	$(CC) $(STD) $(CFLAGS) $(WARN) -fPIC -shared $(ODBC_INCLUDE) \
		-o $@ vazi_odbc.c

tests/odbc_test: tests/odbc_test.c vazi_odbc.c vazi_odbc.h
	$(CC) $(STD) $(CFLAGS) $(WARN) $(ODBC_INCLUDE) \
		-o $@ tests/odbc_test.c vazi_odbc.c

# Build the harness and run it against a throwaway vazi-server.
test: tests/odbc_test
	./run_tests.sh

clean:
	rm -f libvazi_odbc.so tests/odbc_test

.PHONY: all test clean
