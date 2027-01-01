//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb_v2_shell.h
//
//
//===----------------------------------------------------------------------===//

// The DuckDB command line shell, run inside another program instead of as a process of its own, on the V2 C API's
// instance and connection handles.
//
// The host gives the shell a terminal (the two ends of a pseudo-terminal, typically the slave side of a pty whose
// master side a terminal emulator draws) and a database. The shell then behaves as `duckdb` does in a terminal:
// line editing, highlighting, completion, dot commands, rendering and history. It runs on the calling thread.
//
// What an embedded shell does NOT do, because it must not touch the host: it installs no signal handler (the host
// calls duckdb_v2_shell_interrupt when the user presses Ctrl-C), it never calls exit(), it uses no pager and runs no
// external commands (!, .shell, .system), it does not detect AI agents, and `.open` is refused (it runs on the host's
// database). The TERM environment variable is read for what the terminal understands, so the host sets it, and so
// is COLORFGBG for the background colour (without it the shell asks the terminal, which has to answer).
//
// Errors follow the V2 contract: every function returns a DUCKDB_V2_ERROR and, when `err` is not NULL, fills it with
// a handle to destroy with duckdb_v2_error_info_destroy on failure.
//
// Several embedded shells can run at once: each owns its state (line editor, history, colours, timer) and shares
// nothing with the others. Not on Windows yet.
#pragma once

#include "duckdb.h"
#include "duckdb_v2.h"

#ifdef __cplusplus
extern "C" {
#endif

/*!
 * An opaque, owned handle to a shell that runs inside the host process. Always destroy via
 * `duckdb_v2_shell_destroy()`.
 */
typedef struct _duckdb_v2_shell {
	void *internal_ptr;
} * duckdb_v2_shell_handle;

/*!
 * Creates a shell that runs on a new connection to `instance`. It sees the instance's catalog, attached databases and
 * GLOBAL settings, but not the temporary objects, SESSION settings or transaction of the host's own connections.
 *
 * `input_fd` and `output_fd` are the terminal; they stay the host's, the shell does not close them.
 *
 * @param instance The instance. It must outlive the shell.
 * @param input_fd The terminal's input.
 * @param output_fd The terminal's output.
 * @param out_shell Receives the shell handle.
 * @param err Optional. On failure, receives an opaque info handle the caller must destroy via
 * `duckdb_v2_error_info_destroy()`.
 * @return DUCKDB_V2_ERROR
 */
DUCKDB_C_API DUCKDB_V2_ERROR duckdb_v2_shell_create(duckdb_v2_instance_handle instance, int input_fd, int output_fd,
                                                    duckdb_v2_shell_handle *out_shell,
                                                    duckdb_v2_error_info_handle *err);

/*!
 * Like `duckdb_v2_shell_create()`, but the shell runs on `conn` itself: it shares that connection's temporary objects,
 * SESSION settings and transaction. The host must not use the connection while the shell runs a command. The shell
 * adds its own grammar (bare expressions) and progress bar to the connection.
 *
 * @param conn The connection. It must outlive the shell.
 * @param input_fd The terminal's input.
 * @param output_fd The terminal's output.
 * @param out_shell Receives the shell handle.
 * @param err Optional. On failure, receives an opaque info handle the caller must destroy via
 * `duckdb_v2_error_info_destroy()`.
 * @return DUCKDB_V2_ERROR
 */
DUCKDB_C_API DUCKDB_V2_ERROR duckdb_v2_shell_create_on_connection(duckdb_v2_connection_handle conn, int input_fd,
                                                                  int output_fd, duckdb_v2_shell_handle *out_shell,
                                                                  duckdb_v2_error_info_handle *err);

/*!
 * Like `duckdb_v2_shell_create_on_connection()`, for a host whose connection is a V1 C API `duckdb_connection` (from
 * `duckdb_connect()`). The connection and its database must outlive the shell.
 *
 * @param conn The V1 connection.
 * @param input_fd The terminal's input.
 * @param output_fd The terminal's output.
 * @param out_shell Receives the shell handle.
 * @param err Optional. On failure, receives an opaque info handle the caller must destroy via
 * `duckdb_v2_error_info_destroy()`.
 * @return DUCKDB_V2_ERROR
 */
DUCKDB_C_API DUCKDB_V2_ERROR duckdb_v2_shell_create_on_v1_connection(duckdb_connection conn, int input_fd,
                                                                     int output_fd, duckdb_v2_shell_handle *out_shell,
                                                                     duckdb_v2_error_info_handle *err);

/*!
 * Runs the shell until the user quits (.quit, Ctrl-D). Blocks the calling thread. `out_exit_code` is 0, or the code the
 * shell ended with when it could not go on (statements that failed during the session do not count).
 * Returns ERROR_RESOURCE_IN_USE when the shell is running already.
 *
 * @param shell The shell.
 * @param out_exit_code Receives the exit code.
 * @param err Optional. On failure, receives an opaque info handle the caller must destroy via
 * `duckdb_v2_error_info_destroy()`.
 * @return DUCKDB_V2_ERROR
 */
DUCKDB_C_API DUCKDB_V2_ERROR duckdb_v2_shell_run(duckdb_v2_shell_handle shell, int *out_exit_code,
                                                 duckdb_v2_error_info_handle *err);

/*!
 * Interrupts the command the shell is running (the host calls this when the user presses Ctrl-C). Does nothing while
 * the shell waits for input, where Ctrl-C is a key of the line editor. Callable from any thread.
 *
 * @param shell The shell.
 * @param err Optional. On failure, receives an opaque info handle the caller must destroy via
 * `duckdb_v2_error_info_destroy()`.
 * @return DUCKDB_V2_ERROR
 */
DUCKDB_C_API DUCKDB_V2_ERROR duckdb_v2_shell_interrupt(duckdb_v2_shell_handle shell, duckdb_v2_error_info_handle *err);

/*!
 * Destroys the shell and sets the handle to NULL. Refuses with ERROR_RESOURCE_IN_USE while `duckdb_v2_shell_run()` is
 * still running: end it (send ".quit") and wait for it first.
 *
 * @param shell The shell handle to destroy. May be NULL, or point to NULL.
 * @return DUCKDB_V2_ERROR
 */
DUCKDB_C_API DUCKDB_V2_ERROR duckdb_v2_shell_destroy(duckdb_v2_shell_handle *shell);

#ifdef __cplusplus
}
#endif
