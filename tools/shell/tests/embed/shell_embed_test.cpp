// Runs the embedded shell on a pseudo-terminal, the way a host application with a terminal view does, and checks that
// it works on the host's database: what the host created is there, what the shell creates is seen by the host,
// Ctrl-C interrupts a running statement, and quitting returns control to the host.
#define DUCKDB_V2_API_ALLOW_UNSTABLE 1
#include "duckdb_v2_shell.h"
#include "duckdb/main/capi_v2/capi_v2_internal.hpp"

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

//! Runs a statement on the host's connection (the host's own queries are not what is tested: the internal handle
//! is the shortest way to run one)
static bool HostQuery(duckdb_v2_connection_handle host, const char *sql, std::string *first_value = nullptr) {
	auto result = duckdb::capiv2::Convert(host)->Query(sql);
	if (result->HasError()) {
		fprintf(stderr, "host query failed: %s\n", result->GetError().c_str());
		return false;
	}
	if (first_value) {
		*first_value = result->Fetch()->GetValue(0, 0).ToString();
	}
	return true;
}

static void Run(duckdb_v2_connection_handle host, Terminal &terminal, duckdb_v2_instance_handle instance,
                bool on_connection) {
	duckdb_v2_shell_handle shell = nullptr;
	duckdb_v2_error_info_handle error = nullptr;
	auto state = on_connection
	                 ? duckdb_v2_shell_create_on_connection(host, terminal.slave, terminal.slave, &shell, &error)
	                 : duckdb_v2_shell_create(instance, terminal.slave, terminal.slave, &shell, &error);
	if (state != DUCKDB_V2_ERROR_NONE) {
		const char *text = "?";
		if (error) {
			duckdb_v2_error_info_get_text(error, &text, nullptr);
		}
		fprintf(stderr, "cannot create the shell: %s\n", text);
		failures++;
		return;
	}

	int exit_code = -1;
	std::thread shell_thread([&] { CHECK(duckdb_v2_shell_run(shell, &exit_code, nullptr) == DUCKDB_V2_ERROR_NONE); });

	CHECK(terminal.WaitFor("Enter \".help\" for usage hints."));
	terminal.Sync();

	// the shell sees what the host made
	terminal.Type("SELECT answer FROM host_table;\r");
	CHECK(terminal.WaitFor("42"));

	// the host sees what the shell makes
	terminal.Type("CREATE TABLE shell_table AS SELECT 7 AS seven;\r");
	terminal.Sync();
	std::string seven;
	CHECK(HostQuery(host, "SELECT seven FROM shell_table", &seven));
	CHECK(seven == "7");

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
	CHECK(duckdb_v2_shell_interrupt(shell, nullptr) == DUCKDB_V2_ERROR_NONE);
	// (an interrupted statement prints nothing: the prompt comes back, and the shell goes on)
	terminal.Type("SELECT 'af' || 'ter' AS word;\r");
	CHECK(terminal.WaitFor("after"));

	terminal.Type(".quit\r");
	shell_thread.join();
	if (exit_code != 0) {
		fprintf(stderr, "exit code %d\n", exit_code);
	}
	CHECK(exit_code == 0);

	CHECK(duckdb_v2_shell_destroy(&shell) == DUCKDB_V2_ERROR_NONE);
	CHECK(shell == nullptr);
	CHECK(duckdb_v2_shell_destroy(&shell) == DUCKDB_V2_ERROR_NONE);

	// the host's connection keeps working: nothing of the destroyed shell is left on it
	for (int i = 0; i < 20; i++) {
		CHECK(HostQuery(host, "SELECT 1"));
	}
}

//! Two shells at once, each on a terminal of its own: what one sets does not reach the other
static void Concurrent(duckdb_v2_instance_handle instance) {
	Terminal first_terminal, second_terminal;
	duckdb_v2_shell_handle first = nullptr, second = nullptr;
	CHECK(duckdb_v2_shell_create(instance, first_terminal.slave, first_terminal.slave, &first, nullptr) ==
	      DUCKDB_V2_ERROR_NONE);
	CHECK(duckdb_v2_shell_create(instance, second_terminal.slave, second_terminal.slave, &second, nullptr) ==
	      DUCKDB_V2_ERROR_NONE);
	if (!first || !second) {
		return;
	}
	int first_code = -1, second_code = -1;
	std::thread first_thread([&] { duckdb_v2_shell_run(first, &first_code, nullptr); });
	std::thread second_thread([&] { duckdb_v2_shell_run(second, &second_code, nullptr); });
	first_terminal.Sync();
	second_terminal.Sync();

	// the first shell prints CSV, the second keeps its boxes
	first_terminal.Type(".mode csv\r");
	first_terminal.Sync();
	first_terminal.Type("SELECT 1 AS first_a, 2 AS first_b;\r");
	CHECK(first_terminal.WaitFor("first_a,first_b"));
	CHECK(first_terminal.WaitFor("1,2"));
	second_terminal.Type("SELECT 3 AS second_c;\r");
	CHECK(second_terminal.WaitFor("second_c"));
	CHECK(second_terminal.WaitFor("\xe2\x94\x82")); // a box drawing character
	CHECK(second_terminal.seen.find("first_a") == std::string::npos);
	CHECK(second_terminal.seen.find("second_c,") == std::string::npos);

	// one runs a long statement while the other keeps answering, and interrupting one leaves the other alone
	first_terminal.Type("SELECT count(*) FROM range(100000000000) a, range(1000) b;\r");
	std::this_thread::sleep_for(std::chrono::milliseconds(500));
	second_terminal.Type("SELECT 'st' || 'ill' AS alive;\r");
	CHECK(second_terminal.WaitFor("still"));
	CHECK(duckdb_v2_shell_interrupt(second, nullptr) == DUCKDB_V2_ERROR_NONE); // between statements: no effect
	second_terminal.Type("SELECT 'st' || 'ill2' AS alive;\r");
	CHECK(second_terminal.WaitFor("still2"));
	first_terminal.Type("\x03");
	CHECK(duckdb_v2_shell_interrupt(first, nullptr) == DUCKDB_V2_ERROR_NONE);
	first_terminal.Type("SELECT 'af' || 'ter' AS word;\r");
	CHECK(first_terminal.WaitFor("after"));

	first_terminal.Type(".quit\r");
	second_terminal.Type(".quit\r");
	first_thread.join();
	second_thread.join();
	CHECK(first_code == 0 && second_code == 0);
	CHECK(duckdb_v2_shell_destroy(&first) == DUCKDB_V2_ERROR_NONE);
	CHECK(duckdb_v2_shell_destroy(&second) == DUCKDB_V2_ERROR_NONE);
}

int main() {
	setenv("TERM", "xterm-256color", 1);
	// the host's terminal answers no colour queries here: say what the background is
	setenv("COLORFGBG", "15;0", 1);
	setenv("HOME", "/tmp", 1);
	setenv("DUCKDB_HISTORY", "/dev/null", 1);

	duckdb_v2_environment_handle environment = nullptr;
	duckdb_v2_instance_handle instance = nullptr;
	duckdb_v2_connection_handle host = nullptr;
	if (duckdb_v2_environment_create(&environment, nullptr) != DUCKDB_V2_ERROR_NONE ||
	    duckdb_v2_instance_create(environment, &instance, nullptr) != DUCKDB_V2_ERROR_NONE ||
	    duckdb_v2_instance_attach(instance, "db", 2, ":memory:", 8, nullptr, true, nullptr) != DUCKDB_V2_ERROR_NONE ||
	    duckdb_v2_connection_create(instance, &host, nullptr) != DUCKDB_V2_ERROR_NONE) {
		fprintf(stderr, "cannot open the database\n");
		return 2;
	}
	CHECK(HostQuery(host, "CREATE TABLE host_table AS SELECT 42 AS answer"));
	CHECK(HostQuery(host, "CREATE TEMP TABLE host_temp AS SELECT 1 AS x"));

	for (int on_connection = 0; on_connection < 2; on_connection++) {
		Terminal terminal;
		if (on_connection) {
			// the table of the first round is still there: the database is the host's
			CHECK(HostQuery(host, "DROP TABLE shell_table"));
		}
		Run(host, terminal, instance, on_connection != 0);
		close(terminal.master);
		close(terminal.slave);
	}

	Concurrent(instance);

	duckdb_v2_connection_destroy(&host);
	duckdb_v2_instance_destroy(&instance);
	duckdb_v2_environment_destroy(&environment);
	if (failures) {
		fprintf(stderr, "%d check(s) failed\n", failures);
		return 1;
	}
	printf("embedded shell test passed\n");
	return 0;
}
