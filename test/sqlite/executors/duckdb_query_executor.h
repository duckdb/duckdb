//===----------------------------------------------------------------------===//
//                         DuckDB
//
// executors/duckdb_query_executor.h
//
//
//===----------------------------------------------------------------------===//

// The C registration interface for sqllogic query executors. A client in any language implements the
// callbacks below over its own DuckDB binding, registers the definition, and the sqllogic runner
// drives the full test corpus through that binding. This is testing infrastructure: it lives in
// the sqllogictest runner, not in libduckdb, and makes no stability promises beyond the test tree
// that ships it.
//
// Lifecycle: duckdb_register_executor copies the definition (the registration does not borrow the
// struct, the name string or the session-init array; `state` and everything the callbacks return are
// still the client's). The runner then opens one database per test through `open_database`, connects
// through `connect` (the main connection, named connections and concurrentloop workers alike), and
// feeds every sqllogic statement to `execute_statement`.
//
// Degradation rules - what an executor loses when it cannot expose the engine:
// * Without `try_get_engine_connection` the runner cannot cast comparison values or read
//   `SET VARIABLE` values through the session: query results are compared as text only, and
//   variable replacement (`<variable:...>`) fails the test with a clear message.
// * Without `try_get_engine_connection` the runner also cannot apply its in-process harness setup
//   (statically linked test extensions, default temp directory, extension search path) to the
//   executor's database: tests that `require` such an extension are skipped, exactly as they are for
//   any executor that hides its engine (the cli_shell treatment).
// * `restart` commands and forced reloads run only when `can_restart` consents. A NULL `can_restart`
//   falls back to the engine's own restart check when the engine connection is exposed, and declines
//   every restart otherwise; the runner then skips the reload while the test keeps running. Session
//   state does not survive a restart unless the engine connection is exposed.
// * Without `try_get_result` (or with `results_are_checked` false) query blocks execute and must
//   succeed, but their rows are not compared.

#ifndef DUCKDB_QUERY_EXECUTOR_H
#define DUCKDB_QUERY_EXECUTOR_H

#include "duckdb.h"

#ifdef __cplusplus
extern "C" {
#endif

//===--------------------------------------------------------------------===//
// Result codes
//===--------------------------------------------------------------------===//

// Return values for `execute_statement`. Any other non-zero value is
// treated as DUCKDB_EXECUTOR_ERROR.
#define DUCKDB_EXECUTOR_SUCCESS 0
#define DUCKDB_EXECUTOR_ERROR   1
// The statement failed because it was interrupted (the engine's INTERRUPT error class). The runner's
// watchdog uses this to tell a timeout from a genuine error; report it when the binding can.
#define DUCKDB_EXECUTOR_ERROR_INTERRUPTED 2

//===--------------------------------------------------------------------===//
// Structs
//===--------------------------------------------------------------------===//

// The rows of the last executed statement, rendered as text by the client. The value-to-string
// conversion is part of what the corpus checks on a client path, so it belongs to the client.
typedef struct duckdb_executor_result {
	uint64_t column_count;
	uint64_t row_count;
	// column_count entries
	const char **names;
	// column_count entries with the result's SQL type names (as DuckDB spells them, e.g. "DECIMAL(4,1)").
	// May be NULL when the binding does not know them; the comparison then loses its numeric-tolerance
	// fallback and degrades to text. Individual entries may also be NULL.
	const char **type_names;
	// row-major, column_count * row_count entries; a NULL value is rendered as the string "NULL"
	const char **values;
	// When non-NULL, rendering the rows to text failed (e.g. a throwing cast) and `values` need not be
	// usable: the row comparison fails with this message instead of a crash or a silent pass.
	const char *render_error;
} duckdb_executor_result;

// What `open_database` must honor: the database path and the DBConfig options the test configuration
// requests. Option values are strings in the same format `duckdb_set_config` accepts.
typedef struct duckdb_executor_open_config {
	// Versioning: the registry fills fields beyond what a caller compiled against with zeros.
	uint64_t struct_size;
	// the database path; "" or NULL means an in-memory database
	const char *path;
	uint64_t option_count;
	const char *const *option_names;
	const char *const *option_values;
	// the corpus' sqlite-compat mode (integer division, float results compared as integers)
	bool original_sqlite_test;
} duckdb_executor_open_config;

//===--------------------------------------------------------------------===//
// Callbacks
//===--------------------------------------------------------------------===//
// Error convention: a callback that can fail returns a DUCKDB_EXECUTOR_* code and, when `out_error`
// is provided, may set *out_error to a message allocated with duckdb_malloc; the caller frees it
// with duckdb_free. A NULL *out_error on failure is allowed (a generic message is reported).

// Opens the database under test; *out_database receives an opaque client handle.
typedef int (*duckdb_executor_open_database_t)(void *state, const duckdb_executor_open_config *config,
                                               void **out_database, char **out_error);
typedef void (*duckdb_executor_close_database_t)(void *state, void *database);
// Opens one connection on `database`; *out_connection receives an opaque client handle.
typedef int (*duckdb_executor_connect_t)(void *state, void *database, void **out_connection, char **out_error);
typedef void (*duckdb_executor_disconnect_t)(void *state, void *connection);
// Executes `sql` (which may contain several statements) and drains all results fully. Returns
// DUCKDB_EXECUTOR_SUCCESS, DUCKDB_EXECUTOR_ERROR or DUCKDB_EXECUTOR_ERROR_INTERRUPTED.
typedef int (*duckdb_executor_execute_statement_t)(void *connection, const char *sql, size_t sql_length,
                                                   char **out_error);
// The rows of the last execute_statement as text; returns false when there is nothing to compare
// (a non-query statement). Only called when `results_are_checked`. The result's arrays stay owned by
// the client and are released by the matching `free_result` call.
typedef bool (*duckdb_executor_try_get_result_t)(void *connection, duckdb_executor_result *out_result);
typedef void (*duckdb_executor_free_result_t)(void *connection, duckdb_executor_result *result);
// Interrupts the running statement. Called from the watchdog thread while `execute_statement` runs on
// another thread: this callback must be thread-safe against the connection's own use.
typedef void (*duckdb_executor_interrupt_t)(void *connection);
// Clears an interrupt that raced a successful completion, so it cannot abort the next statement.
// Optional; without it (and without an engine connection) a raced interrupt may spuriously abort the
// following statement.
typedef void (*duckdb_executor_clear_interrupt_t)(void *connection);
// Whether the database can be restarted before running `sql` (no open transactions, prepared
// statements, temporary objects or extra attached databases). Optional; NULL declines every restart.
typedef bool (*duckdb_executor_can_restart_t)(void *connection, const char *sql, size_t sql_length);
// The engine connection behind this path, for executors that run in process (a duckdb_connection of
// the host's own libduckdb). The runner uses it only for harness utilities; returning NULL degrades
// them as documented above. Out-of-process executors return NULL (or leave the callback NULL).
typedef duckdb_connection (*duckdb_executor_try_get_engine_connection_t)(void *connection);

//===--------------------------------------------------------------------===//
// The executor definition
//===--------------------------------------------------------------------===//

typedef struct duckdb_executor_definition {
	// Versioning: set to sizeof(duckdb_executor_definition) as compiled. The registry copies this many
	// bytes and defaults every later field, so a client built against an older header keeps working.
	uint64_t struct_size;
	// the executor's registry name, selected with the "executor" test configuration key
	const char *name;
	// opaque client state passed to the database-level callbacks
	void *state;
	// whether query-block rows are compared; requires `try_get_result` and `free_result`
	bool results_are_checked;

	// required callbacks
	duckdb_executor_open_database_t open_database;
	duckdb_executor_close_database_t close_database;
	duckdb_executor_connect_t connect;
	duckdb_executor_disconnect_t disconnect;
	duckdb_executor_execute_statement_t execute_statement;
	// required when results_are_checked
	duckdb_executor_try_get_result_t try_get_result;
	duckdb_executor_free_result_t free_result;
	// required (the watchdog aborts hanging statements through it)
	duckdb_executor_interrupt_t interrupt;

	// optional callbacks, NULL allowed
	duckdb_executor_clear_interrupt_t clear_interrupt;
	duckdb_executor_can_restart_t can_restart;
	duckdb_executor_try_get_engine_connection_t try_get_engine_connection;

	// session SET statements the executor needs on every new connection (NULL-able array)
	const char *const *session_init_statements;
	uint64_t session_init_count;
} duckdb_executor_definition;

//===--------------------------------------------------------------------===//
// Registration
//===--------------------------------------------------------------------===//

typedef struct duckdb_executor_handle_t *duckdb_executor_handle;

// Registers an executor. The definition is copied; returns NULL and sets *out_error (duckdb_malloc'd,
// free with duckdb_free) when the definition is invalid or the name is taken.
duckdb_executor_handle duckdb_register_executor(const duckdb_executor_definition *definition, char **out_error);
// A handle for the executor registered under `name` - built-ins and C-registered ones alike - or NULL.
duckdb_executor_handle duckdb_lookup_executor(const char *name);
// Releases the handle. A handle from duckdb_register_executor also unregisters the executor; it must
// not be running tests.
void duckdb_unregister_executor(duckdb_executor_handle handle);
// The registry name behind the handle; owned by the handle.
const char *duckdb_executor_name(duckdb_executor_handle handle);

#ifdef __cplusplus
}
#endif

#endif
