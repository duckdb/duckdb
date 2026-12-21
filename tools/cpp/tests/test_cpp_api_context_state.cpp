#include "catch.hpp"
#include "duckdb_cpp.hpp"
#include "duckdb_v2.h"
#include "test_cpp_api.hpp"

#include <string>
#include <vector>

// ---------------------------------------------------------------------------
// Stable C++ API tests: ContextState. State of our own on a connection, told
// when queries begin and end and adding to the profile of a query.
// ---------------------------------------------------------------------------

namespace {

using namespace duckdb::cxx;

constexpr const char *STATE_KEY = "cpp_counting_state";

class CountingState : public ContextState {
public:
	idx_t queries_begun = 0;
	idx_t queries_ended = 0;
	idx_t queries_failed = 0;
	idx_t transactions_begun = 0;
	idx_t commits = 0;
	idx_t rollbacks = 0;

	void OnQueryBegin(Context &) override {
		queries_begun++;
	}
	void OnQueryEnd(Context &, std::optional<std::string_view> error) override {
		queries_ended++;
		queries_failed += error.has_value();
	}
	void OnTransactionBegin(Context &) override {
		transactions_begun++;
	}
	void OnTransactionCommit(Context &) override {
		commits++;
	}
	void OnTransactionRollback(Context &) override {
		rollbacks++;
	}
	void OnProfile(ProfileWriter &writer) override {
		writer.Write("cpp-state-profile: " + std::to_string(queries_ended) + "\n");
	}
};

class OtherState : public ContextState {};

// What the last pragma call saw.
CountingState *seen_state = nullptr;
bool seen_wrong_type = false;
idx_t creations = 0;

void StatePragma(PragmaFunction::ExecInput &input) {
	auto action = std::string(input.GetConstantArgument(0).Get<varchar_t>().view());
	auto &context = input.GetContext();
	if (action == "touch") {
		seen_state = &context.GetOrCreateState<CountingState>(STATE_KEY, [](Context &) {
			creations++;
			return new CountingState();
		});
	} else if (action == "get") {
		seen_state = context.GetState<CountingState>(STATE_KEY);
	} else if (action == "get_other") {
		seen_wrong_type = context.GetState<OtherState>(STATE_KEY) != nullptr;
	} else if (action == "touch_other") {
		context.GetOrCreateState<OtherState>(STATE_KEY, [](Context &) { return new OtherState(); });
	} else if (action == "remove") {
		context.RemoveState(STATE_KEY);
		seen_state = nullptr;
	} else if (action == "refuse") {
		context.GetOrCreateState<OtherState>("cpp_refusing_state", [](Context &) -> OtherState * { return nullptr; });
	}
}

void RegisterStatePragma(Connection &conn) {
	auto &factory = conn.GetFactory();
	auto function = PragmaFunction::Create(factory);
	function.SetName("cpp_state").SetExecCallback(StatePragma);
	function.GetSignature().AddArgs("action", factory.ParseType("VARCHAR"));
	conn.Register(function);
}

std::string ExplainAnalyze(Connection &conn) {
	std::string text;
	auto result = conn.Execute("EXPLAIN ANALYZE SELECT 42");
	while (auto chunk = result.FetchChunk()) {
		auto view = chunk.GetVector(1).GetView();
		for (idx_t i = 0; i < chunk.GetRowCount(); i++) {
			text += std::string(view.Data<varchar_t>()[view.SelAt(i)].view());
		}
	}
	return text;
}

} // namespace

TEST_CASE("Stable C++API: a connection state is told when queries begin and end", "[cpp_api]") {
	auto db = Instance(":memory:");
	auto conn = db.Connect();
	RegisterStatePragma(conn);

	seen_state = nullptr;
	creations = 0;
	conn.Execute("PRAGMA cpp_state('touch')").Drain();
	REQUIRE(seen_state != nullptr);
	REQUIRE(creations == 1);
	// Created while its first query ran: that query ended, but did not begin, with the state
	REQUIRE(seen_state->queries_begun == 0);
	REQUIRE(seen_state->queries_ended == 1);

	conn.Execute("PRAGMA cpp_state('touch')").Drain();
	REQUIRE(creations == 1);
	REQUIRE(seen_state->queries_begun == 1);
	REQUIRE(seen_state->queries_ended == 2);
	REQUIRE(seen_state->queries_failed == 0);

	REQUIRE_THROWS(conn.Execute("SELECT * FROM table_that_does_not_exist").Drain());
	REQUIRE(seen_state->queries_ended == 3);
	REQUIRE(seen_state->queries_failed == 1);

	// A second connection has a state of its own
	auto other = db.Connect();
	auto first_state = seen_state;
	other.Execute("PRAGMA cpp_state('touch')").Drain();
	REQUIRE(seen_state != first_state);
	REQUIRE(creations == 2);
}

TEST_CASE("Stable C++API: a connection state is told about transactions", "[cpp_api]") {
	auto db = Instance(":memory:");
	auto conn = db.Connect();
	RegisterStatePragma(conn);
	conn.Execute("PRAGMA cpp_state('touch')").Drain();
	auto &state = *seen_state;

	auto begun = state.transactions_begun;
	auto commits = state.commits;
	auto rollbacks = state.rollbacks;
	conn.Execute("BEGIN").Drain();
	conn.Execute("SELECT 1").Drain();
	conn.Execute("COMMIT").Drain();
	REQUIRE(state.transactions_begun == begun + 1);
	REQUIRE(state.commits == commits + 1);
	REQUIRE(state.rollbacks == rollbacks);

	conn.Execute("BEGIN").Drain();
	conn.Execute("ROLLBACK").Drain();
	REQUIRE(state.transactions_begun == begun + 2);
	REQUIRE(state.rollbacks == rollbacks + 1);
}

TEST_CASE("Stable C++API: a connection state adds to the query profile", "[cpp_api]") {
	auto db = Instance(":memory:");
	auto conn = db.Connect();
	RegisterStatePragma(conn);

	REQUIRE(ExplainAnalyze(conn).find("cpp-state-profile") == std::string::npos);
	conn.Execute("PRAGMA cpp_state('touch')").Drain();
	REQUIRE(ExplainAnalyze(conn).find("cpp-state-profile: ") != std::string::npos);
}

TEST_CASE("Stable C++API: connection states are looked up and removed by key", "[cpp_api]") {
	auto db = Instance(":memory:");
	auto conn = db.Connect();
	RegisterStatePragma(conn);

	seen_state = nullptr;
	conn.Execute("PRAGMA cpp_state('get')").Drain();
	REQUIRE(seen_state == nullptr);

	conn.Execute("PRAGMA cpp_state('touch')").Drain();
	auto *created = seen_state;
	seen_state = nullptr;
	conn.Execute("PRAGMA cpp_state('get')").Drain();
	REQUIRE(seen_state == created);

	// A key holds one type of state
	seen_wrong_type = true;
	conn.Execute("PRAGMA cpp_state('get_other')").Drain();
	REQUIRE(!seen_wrong_type);
	REQUIRE_THROWS_AS(conn.Execute("PRAGMA cpp_state('touch_other')").Drain(), InvalidInputException);

	conn.Execute("PRAGMA cpp_state('remove')").Drain();
	conn.Execute("PRAGMA cpp_state('get')").Drain();
	REQUIRE(seen_state == nullptr);
	// Removing what is not there is not an error
	conn.Execute("PRAGMA cpp_state('remove')").Drain();

	REQUIRE_THROWS_AS(conn.Execute("PRAGMA cpp_state('refuse')").Drain(), InvalidInputException);
}
