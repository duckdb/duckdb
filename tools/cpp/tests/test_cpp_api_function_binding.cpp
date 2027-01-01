#include "catch.hpp"
#include "duckdb_cpp.hpp"
#include "duckdb_v2.h"
#include "test_cpp_api.hpp"

#include <atomic>
#include <string>
#include <utility>
#include <vector>

// ---------------------------------------------------------------------------
// Stable C++ API tests: what a function can decide when it is bound -- the bind
// and init callbacks and the stability of a cast, the replacement of a scalar
// call by another function or by the overload it overrode, the stability and
// monotonicity of a call -- and table in-out functions built on an Operator.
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
// Casts
//----------------------------------------------------------------------------------------------------------------------
// Casts an INTEGER wrapped in a custom type to VARCHAR, with the setting `cast_prefix` read at bind time
struct PrefixBind {
	std::string prefix;
	bool operator==(const PrefixBind &other) const {
		return prefix == other.prefix;
	}
};

struct CallCounter {
	int64_t rows = 0;
};

std::atomic<int64_t> init_calls {0};
std::atomic<int64_t> bind_calls {0};

void PrefixCastBind(ScalarFunction::BindInput &input) {
	bind_calls++;
	REQUIRE_NOTHROW(input.GetArgType(0));
	auto prefix = input.GetContext().GetConfig().GetOption("cast_prefix").value;
	if (prefix.IsNull()) {
		throw InvalidInputException("cast_prefix is not set");
	}
	input.SetBindData<PrefixBind>(PrefixBind {std::string(prefix.Get<varchar_t>().view())});
}

void PrefixCastInit(ScalarFunction::InitInput &input) {
	init_calls++;
	input.SetInitData<CallCounter>();
}

void PrefixCastExec(ScalarFunction::ExecInput &input) {
	auto &bind = input.GetBindData<PrefixBind>();
	auto &counter = input.GetInitData<CallCounter>();
	auto in = input.GetArg(0).GetView();
	auto out = input.GetResult();
	for (idx_t i = 0; i < input.GetRowCount(); i++) {
		counter.rows++;
		out.AssignString(i, bind.prefix + std::to_string(in.Data<int32_t>()[in.SelAt(i)]));
	}
}

void RegisterPrefixCast(Connection &conn) {
	auto &factory = conn.GetFactory();
	auto type = CustomType::Create(factory);
	type.SetName("PREFIXED").SetBaseType(factory.ParseType("INTEGER"));
	conn.Register(type);

	auto option = CustomOption::Create(factory);
	option.SetName("cast_prefix").SetType(factory.ParseType("VARCHAR"));
	conn.Register(option);

	auto make = [&](const char *name) {
		auto function = ScalarFunction::Create(factory);
		function.SetName(name)
		    .SetBindCallback(PrefixCastBind)
		    .SetInitCallback(PrefixCastInit)
		    .SetExecCallback(PrefixCastExec)
		    .SetStability(FunctionStability::CONSISTENT_WITHIN_QUERY);
		function.GetSignature()
		    .AddParameter("value", factory.ParseType("PREFIXED"))
		    .SetReturnType(factory.ParseType("VARCHAR"));
		return function;
	};
	auto cast_function = make("prefixed_to_varchar");
	auto try_function = make("try_prefixed_to_varchar");
	auto cast = CastFunction::Create(factory);
	cast.SetSourceType(factory.ParseType("PREFIXED"))
	    .SetTargetType(factory.ParseType("VARCHAR"))
	    .SetFunction(cast_function)
	    .SetTryFunction(try_function);
	conn.Register(cast);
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

// The transaction start time, read through SQL on a connection in the caller's transaction
void NowishExec(ScalarFunction::ExecInput &input) {
	auto connection = input.GetContext().ConnectInTransaction();
	const auto now = CollectBigints(connection.Execute("SELECT epoch_us(get_current_timestamp())"));
	ScalarExecutor::Execute<int64_t>(input, [&]() { return now[0]; });
}

void StableBind(ScalarFunction::BindInput &input) {
	input.SetStability(FunctionStability::CONSISTENT_WITHIN_QUERY);
	input.SetArgumentMonotonicity(0, FunctionMonotonicity::UNKNOWN);
}

void CountForeverExec(ScalarFunction::ExecInput &input) {
	// a long loop checks for interrupts
	while (true) {
		input.GetContext().InterruptCheck();
	}
}

//----------------------------------------------------------------------------------------------------------------------
// In-out table functions
//----------------------------------------------------------------------------------------------------------------------
struct RepeatState {
	idx_t row = 0;
	int64_t emitted = 0;
};

struct RepeatBindProbe {
	idx_t arg_count = 0;
	std::string arg_type;
	bool arg_constant = false;
};
RepeatBindProbe repeat_bind_probe;

void RepeatBind(TableFunction::BindInput &input) {
	// an input row has a type when the function is bound, but no value
	repeat_bind_probe.arg_count = input.GetArgCount();
	repeat_bind_probe.arg_type = input.GetArgType(0).ToText();
	repeat_bind_probe.arg_constant = input.TryGetConstantArgument(0).has_value();
	input.AddResultColumn("value", input.GetContext().GetFactory().ParseType("BIGINT"));
}

void RepeatInitLocal(Operator::InitLocalInput &input) {
	input.SetLocalState<RepeatState>();
}

// repeat_each(n): emits n, n times, for every input row
void RepeatExecute(Operator::ExecInput &input) {
	auto &state = input.GetLocalState<RepeatState>();
	auto chunk = input.GetInputChunk();
	chunk.GetVector(0).Flatten();
	auto in = chunk.GetVector(0).GetView();
	auto output = input.GetOutputChunk();
	auto out = output.GetVector(0);
	auto data = out.GetDataMutable<int64_t>();
	idx_t size = 0;
	while (state.row < chunk.GetRowCount() && size < output.GetCapacity()) {
		const auto n = in.Data<int64_t>()[in.SelAt(state.row)];
		if (state.emitted >= n) {
			state.row++;
			state.emitted = 0;
			continue;
		}
		data[size++] = n;
		state.emitted++;
	}
	out.SetSize(size);
	if (state.row >= chunk.GetRowCount()) {
		state.row = 0;
		input.SetResult(Operator::Result::NEED_MORE_INPUT);
	} else {
		input.SetResult(Operator::Result::HAVE_MORE_OUTPUT);
	}
}

void RepeatProgress(TableFunction::ProgressInput &input) {
	input.SetProgress(0.5);
}

// echo(x) returns its input rows as they arrive, in a column of the argument's type
std::string echo_arg_type;

void EchoBind(TableFunction::BindInput &input) {
	echo_arg_type = input.GetArgType(0).ToText();
	input.AddResultColumn("value", input.GetArgType(0));
}

void EchoExecute(Operator::ExecInput &input) {
	auto chunk = input.GetInputChunk();
	auto output = input.GetOutputChunk();
	auto out = output.GetVector(0);
	out.Reference(chunk.GetVector(0));
	out.SetSize(chunk.GetRowCount());
	input.SetResult(Operator::Result::NEED_MORE_INPUT);
}

// The type and the first value of the single column of a query
std::pair<std::string, std::string> TypeAndFirstValue(QueryResult result) {
	auto type = result.GetSchema().GetFieldType(0).ToText();
	auto chunk = result.FetchChunk();
	REQUIRE(chunk);
	return {type, chunk.GetVector(0).GetValue(0).ToText()};
}

} // namespace

TEST_CASE("Stable C++API: cast bind, init and stability", "[cpp_api]") {
	auto db = Instance(":memory:");
	auto conn = db.Connect();
	RegisterPrefixCast(conn);

	// The bind refuses the cast while the setting is unset, which fails the statement
	REQUIRE_THROWS_WITH(conn.Execute("SELECT 1::PREFIXED::VARCHAR").Drain(), Catch::Contains("cast_prefix is not set"));

	conn.Execute("SET cast_prefix = 'n='").Drain();
	init_calls = 0;
	REQUIRE(CollectStrings(conn.Execute("SELECT i::PREFIXED::VARCHAR FROM (VALUES (0::BIGINT), (1), (2)) t(i)")) ==
	        std::vector<std::string> {"n=0", "n=1", "n=2"});
	REQUIRE(init_calls > 0);

	// The bind reads the setting again for every query
	conn.Execute("SET cast_prefix = 'v='").Drain();
	REQUIRE(CollectStrings(conn.Execute("SELECT 7::PREFIXED::VARCHAR")) == std::vector<std::string> {"v=7"});

	// A cast that is consistent only within a query cannot be part of an index expression
	conn.Execute("CREATE TABLE t (i PREFIXED)").Drain();
	REQUIRE_THROWS(conn.Execute("CREATE INDEX idx ON t ((i::VARCHAR))").Drain());
}

TEST_CASE("Stable C++API: implicit cast cost", "[cpp_api]") {
	auto db = Instance(":memory:");
	auto conn = db.Connect();
	auto &factory = conn.GetFactory();

	auto cost = factory.GetImplicitCastCost(factory.ParseType("INTEGER"), factory.ParseType("BIGINT"));
	REQUIRE(cost >= 0);
	REQUIRE(factory.GetImplicitCastCost(factory.ParseType("VARCHAR"), factory.ParseType("INTEGER")) == -1);
}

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

	// the transaction start time is the same for every statement of a transaction
	auto nowish = ScalarFunction::Create(factory);
	nowish.SetName("nowish").SetExecCallback(NowishExec);
	nowish.SetStability(FunctionStability::CONSISTENT_WITHIN_QUERY);
	nowish.GetSignature().SetReturnType(bigint);
	conn.Register(nowish);
	conn.Execute("BEGIN").Drain();
	auto first = CollectBigints(conn.Execute("SELECT nowish()"));
	auto second = CollectBigints(conn.Execute("SELECT nowish()"));
	REQUIRE(first == second);
	REQUIRE(first == CollectBigints(conn.Execute("SELECT epoch_us(get_current_timestamp())")));
	conn.Execute("COMMIT").Drain();
}

TEST_CASE("Stable C++API: a long callback can be interrupted", "[cpp_api]") {
	auto db = Instance(":memory:");
	auto conn = db.Connect();
	auto &factory = conn.GetFactory();
	auto bigint = factory.ParseType("BIGINT");

	auto forever = ScalarFunction::Create(factory);
	forever.SetName("count_forever").SetExecCallback(CountForeverExec);
	forever.SetStability(FunctionStability::VOLATILE);
	forever.GetSignature().SetReturnType(bigint);
	conn.Register(forever);
	conn.Execute("SET max_execution_time = 200").Drain();
	REQUIRE_THROWS_AS(conn.Execute("SELECT count_forever()").Drain(), InterruptException);
}

TEST_CASE("Stable C++API: a table in-out function on an operator, with progress", "[cpp_api]") {
	auto db = Instance(":memory:");
	auto conn = db.Connect();
	auto &factory = conn.GetFactory();

	auto op = Operator::Create(factory);
	op.SetInitLocalCallback(RepeatInitLocal).SetExecCallback(RepeatExecute);

	auto repeat = TableFunction::Create(factory);
	// a progress callback applies next to an operator
	repeat.SetName("repeat_each").SetBindCallback(RepeatBind).SetProgressCallback(RepeatProgress);
	repeat.GetSignature().AddParameter("n", factory.ParseType("BIGINT"), FunctionParameterKind::POSITIONAL_ONLY);
	repeat.SetOperator(op, TableFunction::OperatorInput::ARGUMENTS);
	conn.Register(repeat);

	// constant arguments
	REQUIRE(CollectBigints(conn.Execute("SELECT * FROM repeat_each(3)")) == std::vector<int64_t> {3, 3, 3});
	REQUIRE(repeat_bind_probe.arg_count == 1);
	REQUIRE(repeat_bind_probe.arg_type == "BIGINT");
	REQUIRE(repeat_bind_probe.arg_constant);
	// lateral arguments, one input row per row of the table
	repeat_bind_probe = RepeatBindProbe {};
	REQUIRE(CollectBigints(conn.Execute("SELECT value FROM range(1, 4) t(i), repeat_each(i) ORDER BY ALL")) ==
	        std::vector<int64_t> {1, 2, 2, 3, 3, 3});
	REQUIRE(repeat_bind_probe.arg_count == 1);
	REQUIRE(repeat_bind_probe.arg_type == "BIGINT");
	REQUIRE_FALSE(repeat_bind_probe.arg_constant);
	// the input row of a narrower column has the type of the parameter
	repeat_bind_probe = RepeatBindProbe {};
	REQUIRE(CollectBigints(conn.Execute("SELECT value FROM (VALUES (2::INTEGER)) t(i), repeat_each(i)")) ==
	        std::vector<int64_t> {2, 2});
	REQUIRE(repeat_bind_probe.arg_type == "BIGINT");
	REQUIRE_FALSE(repeat_bind_probe.arg_constant);
	// more rows than fit an output chunk
	REQUIRE(CollectBigints(conn.Execute("SELECT count(*) FROM repeat_each(5000)")) == std::vector<int64_t> {5000});
}

TEST_CASE("Stable C++API: the argument types of a table in-out function are the types of its input rows", "[cpp_api]") {
	auto db = Instance(":memory:");
	auto conn = db.Connect();
	auto &factory = conn.GetFactory();

	auto op = Operator::Create(factory);
	op.SetExecCallback(EchoExecute);
	auto echo_any = TableFunction::Create(factory);
	echo_any.SetName("echo_any").SetBindCallback(EchoBind);
	echo_any.GetSignature().AddParameter("x", factory.CreateType(LogicalTypeId::ANY),
	                                     FunctionParameterKind::POSITIONAL_ONLY);
	echo_any.SetOperator(op, TableFunction::OperatorInput::ARGUMENTS);
	conn.Register(echo_any);
	auto echo_list = TableFunction::Create(factory);
	echo_list.SetName("echo_list").SetBindCallback(EchoBind);
	echo_list.GetSignature().AddParameter("x", factory.ParseType("BIGINT[]"), FunctionParameterKind::POSITIONAL_ONLY);
	echo_list.SetOperator(op, TableFunction::OperatorInput::ARGUMENTS);
	conn.Register(echo_list);

	// an ANY parameter has the type of its argument, constant or lateral
	auto expected = std::make_pair(std::string("BIGINT"), std::string("3"));
	REQUIRE(TypeAndFirstValue(conn.Execute("SELECT value FROM echo_any(3::BIGINT)")) == expected);
	REQUIRE(echo_arg_type == "BIGINT");
	expected = std::make_pair(std::string("VARCHAR"), std::string("x"));
	REQUIRE(TypeAndFirstValue(conn.Execute("SELECT value FROM (VALUES ('x')) t(s), echo_any(s)")) == expected);
	REQUIRE(echo_arg_type == "VARCHAR");
	// the input rows of a list parameter keep the type of their column
	expected = std::make_pair(std::string("INTEGER[]"), std::string("[1, 2]"));
	REQUIRE(TypeAndFirstValue(conn.Execute("SELECT value FROM (VALUES ([1::INTEGER, 2])) t(l), echo_list(l)")) ==
	        expected);
	REQUIRE(echo_arg_type == "INTEGER[]");
}

TEST_CASE("Stable C++API: typed exceptions", "[cpp_api]") {
	auto db = Instance(":memory:");
	auto conn = db.Connect();
	REQUIRE_THROWS_AS(conn.Execute("SELECT 'x'::INTEGER").Drain(), ConversionException);
	REQUIRE_THROWS_AS(conn.Execute("SELECT * FROM no_such_table").Drain(), Exception);
	REQUIRE_THROWS_AS(conn.Execute("SELECT 1 + 'a'::DATE").Drain(), Exception);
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
	// without a stats callback, the engine narrows the result statistics through the declared monotonicity
	auto mono = MakeBigintFunction(conn, "mono_ten", nullptr);
	mono.SetArgumentMonotonicity(0, FunctionMonotonicity::STRICTLY_INCREASING);
	conn.Register(mono);
	auto withdrawn = MakeBigintFunction(conn, "withdrawn_ten", WithdrawBind);
	withdrawn.SetArgumentMonotonicity(0, FunctionMonotonicity::STRICTLY_INCREASING);
	conn.Register(withdrawn);
	conn.Execute("CREATE TABLE t AS SELECT range::BIGINT i FROM range(1, 11)").Drain();

	auto stats = CollectStrings(conn.Execute("SELECT stats(mono_ten(i))::VARCHAR FROM t LIMIT 1"));
	REQUIRE(stats.size() == 1);
	REQUIRE(stats[0].find("'min': 10") != std::string::npos);
	REQUIRE(stats[0].find("'max': 100") != std::string::npos);

	// the call withdrew the monotonicity, so there is nothing to propagate
	stats = CollectStrings(conn.Execute("SELECT stats(withdrawn_ten(i))::VARCHAR FROM t LIMIT 1"));
	REQUIRE(stats.size() == 1);
	REQUIRE(stats[0].find("'max': 100") == std::string::npos);
}

TEST_CASE("Stable C++API: a stats callback propagates the monotone bounds", "[cpp_api]") {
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
