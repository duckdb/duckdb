#include "duckdb_shell.h"

#include "shell_state.hpp"
#include "duckdb/main/capi/capi_internal.hpp"

using namespace duckdb_shell;

struct _duckdb_embedded_shell {
	unique_ptr<ShellState> state;
	//! The shell that ShellState::Get() returned before this one took its place
	ShellState *previous = nullptr;
};

namespace {

//! Whether an embedded shell exists: the shell's extensions and renderers find the shell through ShellState::Get()
atomic<bool> embedded_shell_exists {false};

duckdb_state Fail(const string &message, char **out_error) {
	if (out_error) {
		*out_error = static_cast<char *>(duckdb_malloc(message.size() + 1));
		if (*out_error) {
			memcpy(*out_error, message.c_str(), message.size() + 1);
		}
	}
	return DuckDBError;
}

duckdb_state CreateShell(duckdb::DatabaseInstance &database, duckdb::Connection *connection, int input_fd,
                         int output_fd, duckdb_embedded_shell *out_shell, char **out_error) {
	if (!out_shell) {
		return Fail("no output shell given", out_error);
	}
	*out_shell = nullptr;
	if (embedded_shell_exists.exchange(true)) {
		return Fail("there is an embedded shell already: there can be one per process", out_error);
	}
	auto shell = new _duckdb_embedded_shell(); // NOLINT: handed out through the C API
	try {
		shell->state = make_uniq<ShellState>();
		string error;
		if (!shell->state->SetupEmbedded(database, connection, input_fd, output_fd, error)) {
			delete shell; // NOLINT
			embedded_shell_exists = false;
			return Fail(error, out_error);
		}
	} catch (std::exception &ex) {
		delete shell; // NOLINT
		embedded_shell_exists = false;
		return Fail(ex.what(), out_error);
	}
	shell->previous = ShellState::GetReference();
	ShellState::GetReference() = shell->state.get();
	*out_shell = shell;
	return DuckDBSuccess;
}

} // namespace

duckdb_state duckdb_shell_create(duckdb_database database, int input_fd, int output_fd,
                                 duckdb_embedded_shell *out_shell, char **out_error) {
	if (!database) {
		return Fail("no database given", out_error);
	}
	auto wrapper = reinterpret_cast<duckdb::DatabaseWrapper *>(database);
	return CreateShell(*wrapper->database->instance, nullptr, input_fd, output_fd, out_shell, out_error);
}

duckdb_state duckdb_shell_create_on_connection(duckdb_connection connection, int input_fd, int output_fd,
                                               duckdb_embedded_shell *out_shell, char **out_error) {
	if (!connection) {
		return Fail("no connection given", out_error);
	}
	auto conn = reinterpret_cast<duckdb::Connection *>(connection);
	return CreateShell(*conn->context->db, conn, input_fd, output_fd, out_shell, out_error);
}

int duckdb_shell_run(duckdb_embedded_shell shell) {
	if (!shell) {
		return 1;
	}
	return shell->state->RunEmbedded();
}

void duckdb_shell_interrupt(duckdb_embedded_shell shell) {
	if (shell) {
		shell->state->Interrupt();
	}
}

void duckdb_shell_destroy(duckdb_embedded_shell *shell) {
	if (!shell || !*shell) {
		return;
	}
	auto &state = **shell;
	ShellState::GetReference() = state.previous;
	delete *shell; // NOLINT
	*shell = nullptr;
	embedded_shell_exists = false;
}
