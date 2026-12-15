#include "duckdb_v2_shell.h"

#include "shell_state.hpp"
#include "duckdb/main/capi_v2/capi_v2_internal.hpp"

using namespace duckdb_shell;

namespace {

//! Whether an embedded shell exists: the shell's extensions and renderers find the shell through ShellState::Get()
atomic<bool> embedded_shell_exists {false};

class EmbeddedShell {
public:
	EmbeddedShell() : state(make_uniq<ShellState>()) {
	}

	~EmbeddedShell() {
		ShellState::GetReference() = previous;
		state.reset();
		embedded_shell_exists = false;
	}

	//! Takes the place of the process's shell state
	void Install() {
		previous = ShellState::GetReference();
		ShellState::GetReference() = state.get();
	}

public:
	unique_ptr<ShellState> state;
	atomic<bool> running {false};

private:
	//! The shell that ShellState::Get() returned before this one took its place
	ShellState *previous = nullptr;
};

inline EmbeddedShell *Convert(duckdb_v2_shell_handle shell) {
	return reinterpret_cast<EmbeddedShell *>(shell);
}

inline duckdb_v2_shell_handle Convert(EmbeddedShell *shell) {
	return reinterpret_cast<duckdb_v2_shell_handle>(shell);
}

DUCKDB_V2_ERROR CreateShell(duckdb::DatabaseInstance &database, duckdb::Connection *connection, int input_fd,
                            int output_fd, duckdb_v2_shell_handle *out_shell, duckdb_v2_error_info_handle *err) {
	return duckdb::capiv2::WithErrorHandler(err, [&]() {
		if (embedded_shell_exists.exchange(true)) {
			throw duckdb::ResourceInUseException("there is an embedded shell already: there can be one per process");
		}
		unique_ptr<EmbeddedShell> shell;
		try {
			shell = make_uniq<EmbeddedShell>();
			string error;
			if (!shell->state->SetupEmbedded(database, connection, input_fd, output_fd, error)) {
				throw duckdb::InvalidInputException(error);
			}
		} catch (...) {
			// (the shell resets the flag when it is destroyed)
			if (!shell) {
				embedded_shell_exists = false;
			}
			throw;
		}
		shell->Install();
		*out_shell = Convert(shell.release());
	});
}

} // namespace

DUCKDB_V2_ERROR duckdb_v2_shell_create(duckdb_v2_instance_handle instance, int input_fd, int output_fd,
                                       duckdb_v2_shell_handle *out_shell, duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(instance);
	DUCKDB_CHECK_ARG(out_shell);
	*out_shell = nullptr;
	auto &database = *duckdb::capiv2::Convert(instance)->GetDatabase().instance;
	return CreateShell(database, nullptr, input_fd, output_fd, out_shell, err);
}

DUCKDB_V2_ERROR duckdb_v2_shell_create_on_connection(duckdb_v2_connection_handle conn, int input_fd, int output_fd,
                                                     duckdb_v2_shell_handle *out_shell,
                                                     duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(conn);
	DUCKDB_CHECK_ARG(out_shell);
	*out_shell = nullptr;
	auto &connection = *duckdb::capiv2::Convert(conn);
	return CreateShell(*connection.context->db, &connection, input_fd, output_fd, out_shell, err);
}

DUCKDB_V2_ERROR duckdb_v2_shell_run(duckdb_v2_shell_handle shell, int *out_exit_code,
                                    duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(shell);
	DUCKDB_CHECK_ARG(out_exit_code);
	return duckdb::capiv2::WithErrorHandler(err, [&]() {
		auto &embedded = *Convert(shell);
		if (embedded.running.exchange(true)) {
			throw duckdb::ResourceInUseException("the shell is running already");
		}
		*out_exit_code = embedded.state->RunEmbedded();
		embedded.running = false;
	});
}

DUCKDB_V2_ERROR duckdb_v2_shell_interrupt(duckdb_v2_shell_handle shell, duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(shell);
	return duckdb::capiv2::WithErrorHandler(err, [&]() { Convert(shell)->state->Interrupt(); });
}

DUCKDB_V2_ERROR duckdb_v2_shell_destroy(duckdb_v2_shell_handle *shell) {
	return duckdb::capiv2::WithErrorHandler(nullptr, [&]() {
		if (!shell || !*shell) {
			return;
		}
		if (Convert(*shell)->running) {
			throw duckdb::ResourceInUseException("the shell is running: quit it before destroying it");
		}
		delete Convert(*shell); // NOLINT: handed out through the C API
		*shell = nullptr;
	});
}
