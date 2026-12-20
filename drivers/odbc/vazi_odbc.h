/* VAZI ODBC driver — public header.
 *
 * The driver implements the ODBC 3.x C API over the VZP/1 wire
 * protocol (docs/VZP_PROTOCOL.md). All handle types are opaque;
 * applications use the standard sql.h / sqlext.h declarations.
 * See README.md in this directory for the exact supported /
 * unsupported matrix and how the driver was tested.
 */
#ifndef VAZI_ODBC_H
#define VAZI_ODBC_H

#include <sql.h>
#include <sqlext.h>

#define VAZI_ODBC_DRIVER_NAME "libvazi_odbc.so"
#define VAZI_ODBC_DRIVER_VERSION "01.00.0000"
#define VAZI_ODBC_DRIVER_ODBC_VER "03.80"

#endif /* VAZI_ODBC_H */
