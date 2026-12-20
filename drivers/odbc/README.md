# VAZI ODBC driver — EXPERIMENTAL / UNTESTED skeleton

**Status: skeleton only, never compiled against real ODBC headers.**
No `sql.h` / unixODBC was available on the build machine (Phase 9,
2026-12-19). Handle allocation/freeing, environment attributes and
diagnostics (`SQLGetDiagRec`) are implemented; `SQLDriverConnect`,
`SQLExecDirect`, `SQLPrepare`, `SQLExecute` return `SQL_ERROR` with
an explicit "not implemented yet" diagnostic — they never fake
success. The C syntax was checked against locally stubbed ODBC type
definitions only (see docs/INTEGRATIONS.md); that is not a build
against real ODBC and not a test.

Next steps (Phase 10): port the VZP/1 client to C, implement
connect/exec/fetch/getdata against unixODBC, add driver-manager
registration (`odbcinst.ini`) and conformance tests.
