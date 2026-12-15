//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb_shell.h
//
//
//===----------------------------------------------------------------------===//

// The DuckDB command line shell, run inside another program instead of as a process of its own.
//
// The host gives the shell a terminal (the two ends of a pseudo-terminal, typically the slave side of a pty whose
// master side a terminal emulator draws) and a database. The shell then behaves as `duckdb` does in a terminal:
// line editing, highlighting, completion, dot commands, rendering and history. It runs on the calling thread.
//
// What an embedded shell does NOT do, because it must not touch the host: it installs no signal handler (the host
// calls duckdb_shell_interrupt when the user presses Ctrl-C), it never calls exit(), it uses no pager and runs no
// external commands (!, .shell, .system), it does not detect AI agents, and `.open` is refused (it runs on the host's
// database). The TERM environment variable is read for what the terminal understands, so the host sets it.
//
// Limits: one embedded shell per process (the shell keeps process-wide state, e.g. its history), not on Windows yet.
#pragma once

#include "duckdb.h"

#ifdef __cplusplus
extern "C" {
#endif

typedef struct _duckdb_embedded_shell *duckdb_embedded_shell;

//! Creates a shell that runs on a new connection to `database`. It sees the database's catalog, attached databases and
//! instance settings, but not the temporary objects, settings or transaction of the host's own connections.
//! `input_fd` and `output_fd` are the terminal. They stay the host's: the shell does not close them.
//! On failure, returns DuckDBError and, if `out_error` is not NULL, a message to free with duckdb_free.
DUCKDB_C_API duckdb_state duckdb_shell_create(duckdb_database database, int input_fd, int output_fd,
                                              duckdb_embedded_shell *out_shell, char **out_error);

//! Like duckdb_shell_create, but runs on `connection` itself: it shares that connection's temporary objects, settings
//! and transaction, and the host must not use the connection while the shell runs a command. The connection must
//! outlive the shell. The shell adds its own grammar (bare expressions) and progress bar to the connection.
DUCKDB_C_API duckdb_state duckdb_shell_create_on_connection(duckdb_connection connection, int input_fd, int output_fd,
                                                            duckdb_embedded_shell *out_shell, char **out_error);

//! Runs the shell until the user quits (.quit, Ctrl-D). Blocks the calling thread. Returns 0, or the exit code the
//! shell ended with when it could not go on (statements that failed during the session do not count).
DUCKDB_C_API int duckdb_shell_run(duckdb_embedded_shell shell);

//! Interrupts the command the shell is running (the host calls this when the user presses Ctrl-C). Does nothing while
//! the shell waits for input, where Ctrl-C is a key of the line editor. Callable from any thread.
DUCKDB_C_API void duckdb_shell_interrupt(duckdb_embedded_shell shell);

//! Destroys the shell. Not while duckdb_shell_run is still running: end it (send ".quit") and wait first.
DUCKDB_C_API void duckdb_shell_destroy(duckdb_embedded_shell *shell);

#ifdef __cplusplus
}
#endif
