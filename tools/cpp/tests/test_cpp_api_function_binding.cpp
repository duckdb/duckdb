#include "catch.hpp"
#include "duckdb_cpp.hpp"
#include "duckdb_v2.h"
#include "test_cpp_api.hpp"

#include <string>
#include <vector>

// ---------------------------------------------------------------------------
// Stable C++ API tests: what a scalar function can decide when it is bound -- the
// replacement of a call by another function or by the overload it overrode, the
// stability and monotonicity of a call.
// ---------------------------------------------------------------------------

namespace {

using namespace duckdb::cxx;

std::vector<std::string> CollectStrings(QueryResult result, idx_t column = 0) {
	std::vector<std::string> out;
	while (auto chunk = result.FetchChunk()) {
		auto view = chunk.GetVector(column).GetView();
		for (idx_t i = 0; i < chunk.GetRowCount(); i++) {
			out.emplace_back(view.IsValid(i) ? std::string(view.Data<varchar_t>()[view.SelAt(i)].view()) : "NULL");
		}
	}
	return out;
}

std::vector<int64_t> CollectBigints(QueryResult result) {
	std::vector<int64_t> out;
	while (auto chunk = result.FetchChunk()) {
		auto view = chunk.GetVector(0).GetView();
		for (idx_t i = 0; i < chunk.GetRowCount(); i++) {
			REQUIRE(view.IsValid(i));
			out.push_back(view.Data<int64_t>()[view.SelAt(i)]);
		}
	}
	return out;
}

std::string Plan(Connection &conn, const std::string &sql) {
	std::string plan;
	for (auto &line : CollectStrings(conn.Execute("EXPLAIN " + sql), 1)) {
		plan += line;
	}
	return plan;
}

//----------------------------------------------------------------------------------------------------------------------
// Scalar functions
//----------------------------------------------------------------------------------------------------------------------
void TimesTenExec(ScalarFunction::ExecInput &input) {
	ScalarExecutor::Execute<int64_t, int64_t>(input, [](int64_t a) { return a * 10; });
}

void PickExec(ScalarFunction::ExecInput &input) {
	ScalarExecutor::Execute<int64_t, int64_t, int64_t>(input, [](int64_t, int64_t b) { return b; });
}

// pick(selector, value): a constant selector 10 replaces the call with times_ten(value)
void PickBind(ScalarFunction::BindInput &input) {
	auto selector = input.TryGetConstantArgument(0);
	if (selector && !selector->IsNull() && selector->Get<int64_t>() == 10) {
		input.ReplaceCall("times_ten", {1});
	}
}

// A replacement of the built-in lower(VARCHAR) that only handles the text "magic"
void LowerExec(ScalarFunction::ExecInput &input) {
	auto result = input.GetResult();
	for (idx_t i = 0; i < input.GetRowCount(); i++) {
		result.AssignString(i, "replaced");
	}
}

void LowerBind(ScalarFunction::BindInput &input) {
	auto text = input.TryGetConstantArgument(0);
	if (!text || text->IsNull() || text->Get<varchar_t>().view() != "magic") {
		input.CallOverridden();
	}
}

void StableBind(ScalarFunction::BindInput &input) {
	input.SetStability(FunctionStability::CONSISTENT_WITHIN_QUERY);
	input.SetArgumentMonotonicity(0, FunctionMonotonicity::UNKNOWN);
}

} // namespace

TEST_CASE("Stable C++API: a scalar call replaces itself with another function", "[cpp_api]") {
	auto db = Instance(":memory:");
	auto conn = db.Connect();
	auto &factory = conn.GetFactory();
	auto bigint = factory.ParseType("BIGINT");

	auto times_ten = ScalarFunction::Create(factory);
	times_ten.SetName("times_ten").SetExecCallback(TimesTenExec);
	times_ten.GetSignature().AddParameter("a", bigint).SetReturnType(bigint);
	conn.Register(times_ten);

	auto pick = ScalarFunction::Create(factory);
	pick.SetName("pick").SetBindCallback(PickBind).SetExecCallback(PickExec);
	pick.GetSignature().AddParameter("selector", bigint).AddParameter("value", bigint).SetReturnType(bigint);
	conn.Register(pick);

	REQUIRE(CollectBigints(conn.Execute("SELECT pick(10, i) FROM (VALUES (0::BIGINT), (1), (2)) t(i)")) ==
	        std::vector<int64_t> {0, 10, 20});
	REQUIRE(Plan(conn, "SELECT pick(10, i) FROM (VALUES (0::BIGINT), (1), (2)) t(i)").find("times_ten") !=
	        std::string::npos);
	// a selector that is not constant keeps the call
	REQUIRE(CollectBigints(conn.Execute("SELECT pick(i, i) FROM (VALUES (0::BIGINT), (1), (2)) t(i)")) ==
	        std::vector<int64_t> {0, 1, 2});
}

TEST_CASE("Stable C++API: a scalar function hands calls back to the overload it overrode", "[cpp_api]") {
	auto db = Instance(":memory:");
	auto conn = db.Connect();
	auto &factory = conn.GetFactory();
	auto varchar = factory.ParseType("VARCHAR");

	auto lower = ScalarFunction::Create(factory);
	lower.SetName("lower").SetBindCallback(LowerBind).SetExecCallback(LowerExec);
	lower.GetSignature().AddParameter("string", varchar).SetReturnType(varchar);
	conn.Register(lower);

	REQUIRE(CollectStrings(conn.Execute("SELECT lower('magic')")) == std::vector<std::string> {"replaced"});
	REQUIRE(CollectStrings(conn.Execute("SELECT lower('HeLLo')")) == std::vector<std::string> {"hello"});

	// A function that overrode nothing cannot hand a call back
	auto fresh = ScalarFunction::Create(factory);
	fresh.SetName("fresh_lower").SetBindCallback(LowerBind).SetExecCallback(LowerExec);
	fresh.GetSignature().AddParameter("string", varchar).SetReturnType(varchar);
	conn.Register(fresh);
	REQUIRE_THROWS_WITH(conn.Execute("SELECT fresh_lower('x')").Drain(),
	                    Catch::Contains("did not override an overload"));
}

TEST_CASE("Stable C++API: the stability and monotonicity of a call", "[cpp_api]") {
	auto db = Instance(":memory:");
	auto conn = db.Connect();
	auto &factory = conn.GetFactory();
	auto bigint = factory.ParseType("BIGINT");

	// declared monotone at registration, withdrawn per call
	auto stable = ScalarFunction::Create(factory);
	stable.SetName("stable_ten").SetBindCallback(StableBind).SetExecCallback(TimesTenExec);
	stable.SetArgumentMonotonicity(0, FunctionMonotonicity::STRICTLY_INCREASING);
	stable.GetSignature().AddParameter("a", bigint).SetReturnType(bigint);
	conn.Register(stable);
	REQUIRE(CollectBigints(conn.Execute("SELECT stable_ten(4)")) == std::vector<int64_t> {40});
	conn.Execute("CREATE TABLE t (i BIGINT)").Drain();
	// a call that is consistent only within a query cannot be part of an index expression
	REQUIRE_THROWS(conn.Execute("CREATE INDEX idx ON t (stable_ten(i))").Drain());
}
