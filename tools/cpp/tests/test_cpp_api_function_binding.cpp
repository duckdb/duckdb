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

namespace {

void SelfReplaceBind(ScalarFunction::BindInput &input) {
	input.ReplaceCall("self_rep", {0});
}

void PingBind(ScalarFunction::BindInput &input) {
	input.ReplaceCall("pong", {0});
}

void PongBind(ScalarFunction::BindInput &input) {
	input.ReplaceCall("ping", {0});
}

void ToTypeofBind(ScalarFunction::BindInput &input) {
	input.ReplaceCall("typeof", {0});
}

void StableToTimesTenBind(ScalarFunction::BindInput &input) {
	input.ReplaceCall("times_ten", {0});
}

// Picks its replacement from state outside the query, so it declares the call consistent only within a query
bool route_to_abs = true;

void RouteBind(ScalarFunction::BindInput &input) {
	input.SetStability(FunctionStability::CONSISTENT_WITHIN_QUERY);
	input.ReplaceCall(route_to_abs ? "abs" : "times_ten", {0});
}

void VolatileRouteBind(ScalarFunction::BindInput &input) {
	input.SetStability(FunctionStability::CONSISTENT_WITHIN_QUERY);
	input.ReplaceCall(route_to_abs ? "abs" : "volatile_ten", {0});
}

void VolatileAbsBind(ScalarFunction::BindInput &input) {
	input.SetStability(FunctionStability::VOLATILE);
	input.ReplaceCall("abs", {0});
}

void ReadVarBind(ScalarFunction::BindInput &input) {
	input.ReplaceCall("getvariable", {0});
}

void TypeofExec(ScalarFunction::ExecInput &input) {
	auto result = input.GetResult();
	for (idx_t i = 0; i < input.GetRowCount(); i++) {
		result.AssignString(i, "replaced");
	}
}

void OverriddenBind(ScalarFunction::BindInput &input) {
	input.CallOverridden();
}

void BadIndexBind(ScalarFunction::BindInput &input) {
	input.ReplaceCall("times_ten", {5});
}

void UnknownNameBind(ScalarFunction::BindInput &input) {
	input.ReplaceCall("no_such_function", {0});
}

void BadMonotonicityBind(ScalarFunction::BindInput &input) {
	input.SetArgumentMonotonicity(3, FunctionMonotonicity::UNKNOWN);
}

void WithdrawBind(ScalarFunction::BindInput &input) {
	input.SetArgumentMonotonicity(0, FunctionMonotonicity::UNKNOWN);
}

bool monotone_bounds_propagated = false;

void MonotoneStats(ScalarFunction::StatsInput &input) {
	monotone_bounds_propagated = input.PropagateMonotoneBounds();
}

bool ran_without_context = false;
bool get_context_threw = false;

void ContextProbeExec(ScalarFunction::ExecInput &input) {
	if (!input.HasContext()) {
		ran_without_context = true;
		try {
			input.GetContext();
		} catch (std::exception &) {
			get_context_threw = true;
		}
	}
	TimesTenExec(input);
}

ScalarFunction MakeBigintFunction(Connection &conn, const std::string &name, ScalarFunction::BindCallback bind,
                                  ScalarFunction::ExecCallback exec = TimesTenExec) {
	auto bigint = conn.GetFactory().ParseType("BIGINT");
	auto function = ScalarFunction::Create(conn.GetFactory());
	function.SetName(name).SetExecCallback(exec);
	if (bind) {
		function.SetBindCallback(bind);
	}
	function.GetSignature().AddParameter("a", bigint).SetReturnType(bigint);
	return function;
}

void RegisterBigintFunction(Connection &conn, const std::string &name, ScalarFunction::BindCallback bind,
                            ScalarFunction::ExecCallback exec = TimesTenExec) {
	auto function = MakeBigintFunction(conn, name, bind, exec);
	conn.Register(function);
}

} // namespace

TEST_CASE("Stable C++API: replacement calls that nest too deep fail to bind", "[cpp_api]") {
	auto db = Instance(":memory:");
	auto conn = db.Connect();
	RegisterBigintFunction(conn, "self_rep", SelfReplaceBind);
	RegisterBigintFunction(conn, "ping", PingBind);
	RegisterBigintFunction(conn, "pong", PongBind);

	REQUIRE_THROWS_WITH(conn.Execute("SELECT self_rep(1::BIGINT)").Drain(), Catch::Contains("nest more than"));
	REQUIRE_THROWS_WITH(conn.Execute("SELECT ping(1::BIGINT)").Drain(), Catch::Contains("nest more than"));
	// the connection stays usable
	REQUIRE(CollectBigints(conn.Execute("SELECT 42::BIGINT")) == std::vector<int64_t> {42});
}

TEST_CASE("Stable C++API: a call is replaced by any expression the replacement binds to", "[cpp_api]") {
	auto db = Instance(":memory:");
	auto conn = db.Connect();
	// typeof binds to a constant, not to a function call
	RegisterBigintFunction(conn, "to_typeof", ToTypeofBind);
	REQUIRE(CollectStrings(conn.Execute("SELECT to_typeof(1::BIGINT)")) == std::vector<std::string> {"BIGINT"});
	REQUIRE(CollectStrings(conn.Execute("SELECT to_typeof(i) FROM (VALUES (1::BIGINT), (2)) t(i)")) ==
	        std::vector<std::string> {"BIGINT", "BIGINT"});
}

TEST_CASE("Stable C++API: a replacement that depends on the query rebinds prepared statements", "[cpp_api]") {
	auto db = Instance(":memory:");
	auto conn = db.Connect();
	auto &factory = conn.GetFactory();
	auto read_var = ScalarFunction::Create(factory);
	read_var.SetName("read_var").SetBindCallback(ReadVarBind).SetExecCallback(TimesTenExec);
	read_var.GetSignature()
	    .AddParameter("name", factory.ParseType("VARCHAR"))
	    .SetReturnType(factory.ParseType("BIGINT"));
	conn.Register(read_var);

	// getvariable folds to a constant, which a prepared statement must not keep once the variable changes
	conn.Execute("SET VARIABLE replacement_probe = 1::BIGINT").Drain();
	conn.Execute("PREPARE p AS SELECT read_var('replacement_probe')").Drain();
	REQUIRE(CollectBigints(conn.Execute("EXECUTE p")) == std::vector<int64_t> {1});
	conn.Execute("SET VARIABLE replacement_probe = 2::BIGINT").Drain();
	REQUIRE(CollectBigints(conn.Execute("EXECUTE p")) == std::vector<int64_t> {2});
}

TEST_CASE("Stable C++API: a call replaced with a stable function is stable", "[cpp_api]") {
	auto db = Instance(":memory:");
	auto conn = db.Connect();
	RegisterBigintFunction(conn, "times_ten", nullptr);
	// declared consistent only within a query, but every call is replaced with the stable times_ten
	auto replaced = MakeBigintFunction(conn, "replaced_ten", StableToTimesTenBind);
	replaced.SetStability(FunctionStability::CONSISTENT_WITHIN_QUERY);
	conn.Register(replaced);

	conn.Execute("CREATE TABLE t (i BIGINT)").Drain();
	conn.Execute("CREATE INDEX idx ON t (replaced_ten(i))").Drain();
	conn.Execute("INSERT INTO t VALUES (1), (2)").Drain();
	REQUIRE(CollectBigints(conn.Execute("SELECT replaced_ten(i) FROM t ORDER BY i")) == std::vector<int64_t> {10, 20});
}

TEST_CASE("Stable C++API: a bind that declares its call query-stable keeps it so when replaced", "[cpp_api]") {
	auto db = Instance(":memory:");
	auto conn = db.Connect();
	RegisterBigintFunction(conn, "times_ten", nullptr);
	RegisterBigintFunction(conn, "route", RouteBind);

	// both replacements are stable, but which one applies depends on state outside the query
	route_to_abs = true;
	conn.Execute("PREPARE p AS SELECT route(-3::BIGINT)").Drain();
	REQUIRE(CollectBigints(conn.Execute("EXECUTE p")) == std::vector<int64_t> {3});
	route_to_abs = false;
	REQUIRE(CollectBigints(conn.Execute("EXECUTE p")) == std::vector<int64_t> {-30});

	conn.Execute("CREATE TABLE t (i BIGINT)").Drain();
	REQUIRE_THROWS(conn.Execute("CREATE INDEX idx ON t (route(i))").Drain());
	route_to_abs = true;
}

TEST_CASE("Stable C++API: a bind that declares its call volatile keeps it so when replaced", "[cpp_api]") {
	auto db = Instance(":memory:");
	auto conn = db.Connect();
	RegisterBigintFunction(conn, "vol_abs", VolatileAbsBind);

	REQUIRE(CollectBigints(conn.Execute("SELECT vol_abs(-3::BIGINT)")) == std::vector<int64_t> {3});
	// the replacement abs is stable, but the call is volatile: it is neither folded nor an index key
	REQUIRE(Plan(conn, "SELECT vol_abs(-3::BIGINT)").find("abs") != std::string::npos);
	conn.Execute("CREATE TABLE t (i BIGINT)").Drain();
	REQUIRE_THROWS(conn.Execute("CREATE INDEX idx ON t (vol_abs(i))").Drain());
}

TEST_CASE("Stable C++API: a query-stable bind with a volatile replacement rebinds prepared statements", "[cpp_api]") {
	auto db = Instance(":memory:");
	auto conn = db.Connect();
	auto volatile_ten = MakeBigintFunction(conn, "volatile_ten", nullptr);
	volatile_ten.SetStability(FunctionStability::VOLATILE);
	conn.Register(volatile_ten);
	RegisterBigintFunction(conn, "volatile_route", VolatileRouteBind);

	route_to_abs = false;
	conn.Execute("PREPARE p AS SELECT volatile_route(-3::BIGINT)").Drain();
	REQUIRE(CollectBigints(conn.Execute("EXECUTE p")) == std::vector<int64_t> {-30});
	route_to_abs = true;
	REQUIRE(CollectBigints(conn.Execute("EXECUTE p")) == std::vector<int64_t> {3});
}

TEST_CASE("Stable C++API: a call handed back to an overload that folds to a constant", "[cpp_api]") {
	auto db = Instance(":memory:");
	auto conn = db.Connect();
	auto &factory = conn.GetFactory();
	// typeof(ANY) binds to a constant, not to a function call
	auto type_of = ScalarFunction::Create(factory);
	type_of.SetName("typeof").SetBindCallback(OverriddenBind).SetExecCallback(TypeofExec);
	type_of.GetSignature()
	    .AddParameter("expression", factory.CreateType(LogicalTypeId::ANY))
	    .SetReturnType(factory.ParseType("VARCHAR"));
	conn.Register(type_of);
	REQUIRE(CollectStrings(conn.Execute("SELECT typeof(1::BIGINT)")) == std::vector<std::string> {"BIGINT"});
}

TEST_CASE("Stable C++API: replacement calls with a bad argument index or name", "[cpp_api]") {
	auto db = Instance(":memory:");
	auto conn = db.Connect();
	RegisterBigintFunction(conn, "times_ten", nullptr);
	RegisterBigintFunction(conn, "bad_index", BadIndexBind);
	RegisterBigintFunction(conn, "unknown_name", UnknownNameBind);

	REQUIRE_THROWS_WITH(conn.Execute("SELECT bad_index(1::BIGINT)").Drain(), Catch::Contains("out of range"));
	REQUIRE_THROWS_WITH(conn.Execute("SELECT unknown_name(1::BIGINT)").Drain(), Catch::Contains("no_such_function"));
}

TEST_CASE("Stable C++API: argument monotonicity rejects indexes the function has no argument for", "[cpp_api]") {
	auto db = Instance(":memory:");
	auto conn = db.Connect();

	auto wrapping = MakeBigintFunction(conn, "wrapping_mono", nullptr);
	REQUIRE_THROWS_WITH(wrapping.SetArgumentMonotonicity(static_cast<idx_t>(-1), FunctionMonotonicity::UNKNOWN),
	                    Catch::Contains("out of range"));

	// the function has one parameter: index 3 names none
	auto past_end = MakeBigintFunction(conn, "past_end_mono", nullptr);
	past_end.SetArgumentMonotonicity(3, FunctionMonotonicity::STRICTLY_INCREASING);
	REQUIRE_THROWS_WITH(conn.Register(past_end), Catch::Contains("monotonicity"));

	// at bind time the index is checked against the arguments of the call
	RegisterBigintFunction(conn, "bind_mono", BadMonotonicityBind);
	REQUIRE_THROWS_WITH(conn.Execute("SELECT bind_mono(1::BIGINT)").Drain(), Catch::Contains("out of range"));
}

TEST_CASE("Stable C++API: monotone bounds narrow the result statistics unless a call withdraws them", "[cpp_api]") {
	auto db = Instance(":memory:");
	auto conn = db.Connect();
	auto mono = MakeBigintFunction(conn, "mono_ten", nullptr);
	mono.SetArgumentMonotonicity(0, FunctionMonotonicity::STRICTLY_INCREASING).SetStatsCallback(MonotoneStats);
	conn.Register(mono);
	auto withdrawn = MakeBigintFunction(conn, "withdrawn_ten", WithdrawBind);
	withdrawn.SetArgumentMonotonicity(0, FunctionMonotonicity::STRICTLY_INCREASING).SetStatsCallback(MonotoneStats);
	conn.Register(withdrawn);
	conn.Execute("CREATE TABLE t AS SELECT range::BIGINT i FROM range(1, 11)").Drain();

	monotone_bounds_propagated = false;
	auto stats = CollectStrings(conn.Execute("SELECT stats(mono_ten(i))::VARCHAR FROM t LIMIT 1"));
	REQUIRE(monotone_bounds_propagated);
	REQUIRE(stats.size() == 1);
	REQUIRE(stats[0].find("'min': 10") != std::string::npos);
	REQUIRE(stats[0].find("'max': 100") != std::string::npos);

	// the call withdrew the monotonicity, so there is nothing to propagate
	monotone_bounds_propagated = true;
	stats = CollectStrings(conn.Execute("SELECT stats(withdrawn_ten(i))::VARCHAR FROM t LIMIT 1"));
	REQUIRE(!monotone_bounds_propagated);
	REQUIRE(stats.size() == 1);
	REQUIRE(stats[0].find("'max': 100") == std::string::npos);
}

TEST_CASE("Stable C++API: a scalar function maintains index keys without a context", "[cpp_api]") {
	auto db = Instance(":memory:");
	auto conn = db.Connect();
	RegisterBigintFunction(conn, "ctx_ten", nullptr, ContextProbeExec);
	conn.Execute("CREATE TABLE t (i BIGINT)").Drain();
	conn.Execute("CREATE INDEX idx ON t (ctx_ten(i))").Drain();

	ran_without_context = false;
	get_context_threw = false;
	conn.Execute("INSERT INTO t VALUES (1), (2), (3)").Drain();
	REQUIRE(ran_without_context);
	REQUIRE(get_context_threw);
	REQUIRE(CollectBigints(conn.Execute("SELECT ctx_ten(i) FROM t ORDER BY i")) == std::vector<int64_t> {10, 20, 30});
}
