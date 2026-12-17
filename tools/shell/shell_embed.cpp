#include "duckdb_v2_shell.h"

#include "shell_state.hpp"
#include "duckdb/main/capi_v2/capi_v2_internal.hpp"

using namespace duckdb_shell;

namespace {

class EmbeddedShell {
public:
	EmbeddedShell() : state(make_uniq<ShellState>()) {
	}

public:
	unique_ptr<ShellState> state;
	atomic<bool> running {false};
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
		auto shell = make_uniq<EmbeddedShell>();
		string error;
		if (!shell->state->SetupEmbedded(database, connection, input_fd, output_fd, error)) {
			throw duckdb::InvalidInputException(error);
		}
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

DUCKDB_V2_ERROR duckdb_v2_shell_create_on_v1_connection(duckdb_connection conn, int input_fd, int output_fd,
                                                        duckdb_v2_shell_handle *out_shell,
                                                        duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(conn);
	DUCKDB_CHECK_ARG(out_shell);
	*out_shell = nullptr;
	auto &connection = *reinterpret_cast<duckdb::Connection *>(conn);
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
