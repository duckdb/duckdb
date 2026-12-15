// Runs the embedded shell on a pseudo-terminal, the way a host application with a terminal view does, and checks that
// it works on the host's database: what the host created is there, what the shell creates is seen by the host,
// Ctrl-C interrupts a running statement, and quitting returns control to the host.
#include "duckdb_shell.h"

#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <string>
#include <thread>

#include <poll.h>
#include <unistd.h>
#if defined(__APPLE__)
#include <util.h>
#else
#include <pty.h>
#endif

static int failures = 0;

#define CHECK(condition)                                                                                               \
	do {                                                                                                               \
		if (!(condition)) {                                                                                            \
			fprintf(stderr, "%s:%d: check failed: %s\n", __FILE__, __LINE__, #condition);                              \
			failures++;                                                                                                \
		}                                                                                                              \
	} while (0)

//! The host's side of the terminal
struct Terminal {
	int master = -1;
	int slave = -1;
	std::string seen;

	Terminal() {
		struct winsize size {};
		size.ws_row = 24;
		size.ws_col = 100;
		if (openpty(&master, &slave, nullptr, nullptr, &size) != 0) {
			perror("openpty");
			exit(2);
		}
	}

	void Type(const std::string &text) {
		if (write(master, text.data(), text.size()) < 0) {
			perror("write");
		}
	}

	//! Waits until the shell has finished what was typed so far: a query whose answer is not in what was typed
	void Sync() {
		auto marker = "sync" + std::to_string(++syncs);
		Type("SELECT 'sy' || 'nc" + std::to_string(syncs) + "';\r");
		if (!WaitFor(marker)) {
			exit(1);
		}
	}

	//! Reads until `text` has been printed (after what was waited for before), or the time is up
	bool WaitFor(const std::string &text, int timeout_ms = 20000) {
		auto start = std::chrono::steady_clock::now();
		size_t from = consumed;
		while (true) {
			auto position = seen.find(text, from);
			if (position != std::string::npos) {
				consumed = position + text.size();
				return true;
			}
			auto elapsed =
			    std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - start);
			if (elapsed.count() >= timeout_ms) {
				fprintf(stderr, "timeout waiting for \"%s\"; the terminal showed:\n%s\n", text.c_str(), seen.c_str());
				return false;
			}
			struct pollfd poll_fd {};
			poll_fd.fd = master;
			poll_fd.events = POLLIN;
			if (poll(&poll_fd, 1, 50) > 0 && (poll_fd.revents & POLLIN)) {
				char buffer[4096];
				auto count = read(master, buffer, sizeof(buffer));
				if (count > 0) {
					seen.append(buffer, static_cast<size_t>(count));
				}
			}
		}
	}

private:
	size_t consumed = 0;
	int syncs = 0;
};

static void Run(duckdb_connection host, Terminal &terminal, duckdb_database database, bool on_connection) {
	duckdb_embedded_shell shell = nullptr;
	char *error = nullptr;
	auto state = on_connection ? duckdb_shell_create_on_connection(host, terminal.slave, terminal.slave, &shell, &error)
	                           : duckdb_shell_create(database, terminal.slave, terminal.slave, &shell, &error);
	if (state != DuckDBSuccess) {
		fprintf(stderr, "cannot create the shell: %s\n", error ? error : "?");
		failures++;
		return;
	}

	// a second shell is refused while the first exists
	duckdb_embedded_shell second = nullptr;
	char *second_error = nullptr;
	CHECK(duckdb_shell_create(database, terminal.slave, terminal.slave, &second, &second_error) == DuckDBError);
	CHECK(second == nullptr);
	CHECK(second_error != nullptr);
	duckdb_free(second_error);

	int exit_code = -1;
	std::thread shell_thread([&] { exit_code = duckdb_shell_run(shell); });

	CHECK(terminal.WaitFor("Enter \".help\" for usage hints."));
	terminal.Sync();

	// the shell sees what the host made
	terminal.Type("SELECT answer FROM host_table;\r");
	CHECK(terminal.WaitFor("42"));

	// the host sees what the shell makes
	terminal.Type("CREATE TABLE shell_table AS SELECT 7 AS seven;\r");
	terminal.Sync();
	duckdb_result result;
	CHECK(duckdb_query(host, "SELECT seven FROM shell_table", &result) == DuckDBSuccess);
	CHECK(duckdb_value_int32(&result, 0, 0) == 7);
	duckdb_destroy_result(&result);

	// temporary objects are shared only when the shell runs on the host's connection
	terminal.Type("SELECT count(*) FROM host_temp;\r");
	if (on_connection) {
		CHECK(terminal.WaitFor("│"));
	} else {
		CHECK(terminal.WaitFor("Catalog Error"));
	}

	// what the shell must not do inside a host
	terminal.Type("!echo hello\r");
	CHECK(terminal.WaitFor("cannot be used in an embedded shell"));
	terminal.Type(".open other.db\r");
	CHECK(terminal.WaitFor("cannot be used in an embedded shell"));

	// Ctrl-C while a statement runs: the host interrupts, the prompt comes back
	terminal.Type("SELECT count(*) FROM range(100000000000) a, range(1000) b;\r");
	std::this_thread::sleep_for(std::chrono::milliseconds(1500));
	terminal.Type("\x03");
	duckdb_shell_interrupt(shell);
	// (an interrupted statement prints nothing: the prompt comes back, and the shell goes on)
	terminal.Type("SELECT 'af' || 'ter' AS word;\r");
	CHECK(terminal.WaitFor("after"));

	terminal.Type(".quit\r");
	shell_thread.join();
	if (exit_code != 0) {
		fprintf(stderr, "exit code %d\n", exit_code);
	}
	CHECK(exit_code == 0);

	duckdb_shell_destroy(&shell);
	CHECK(shell == nullptr);
	duckdb_shell_destroy(&shell);
}

int main() {
	setenv("TERM", "xterm-256color", 1);
	// the host's terminal answers no colour queries here: say what the background is
	setenv("COLORFGBG", "15;0", 1);
	setenv("HOME", "/tmp", 1);
	setenv("DUCKDB_HISTORY", "/dev/null", 1);

	duckdb_database database;
	duckdb_connection host;
	if (duckdb_open(nullptr, &database) != DuckDBSuccess || duckdb_connect(database, &host) != DuckDBSuccess) {
		fprintf(stderr, "cannot open the database\n");
		return 2;
	}
	duckdb_result result;
	CHECK(duckdb_query(host, "CREATE TABLE host_table AS SELECT 42 AS answer", &result) == DuckDBSuccess);
	duckdb_destroy_result(&result);
	CHECK(duckdb_query(host, "CREATE TEMP TABLE host_temp AS SELECT 1 AS x", &result) == DuckDBSuccess);
	duckdb_destroy_result(&result);

	for (int on_connection = 0; on_connection < 2; on_connection++) {
		Terminal terminal;
		if (on_connection) {
			// the table of the first round is still there: the database is the host's
			CHECK(duckdb_query(host, "DROP TABLE shell_table", &result) == DuckDBSuccess);
			duckdb_destroy_result(&result);
		}
		Run(host, terminal, database, on_connection != 0);
		close(terminal.master);
		close(terminal.slave);
	}

	duckdb_disconnect(&host);
	duckdb_close(&database);
	if (failures) {
		fprintf(stderr, "%d check(s) failed\n", failures);
		return 1;
	}
	printf("embedded shell test passed\n");
	return 0;
}
