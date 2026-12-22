#include "catch.hpp"
#include "duckdb_cpp.hpp"
#include "duckdb_v2.h"
#include "test_cpp_api.hpp"

#include "duckdb/common/vector_size.hpp"

#include <atomic>
#include <string>
#include <vector>

// ---------------------------------------------------------------------------
// Stable C++ API tests: Operator, handed to a TableFunction as its in-out
// operator.
// ---------------------------------------------------------------------------

namespace {

using namespace duckdb::cxx;

// One row, read as BIGINTs.
std::vector<int64_t> FirstRow(QueryResult result) {
	std::vector<int64_t> out;
	auto chunk = result.FetchChunk();
	REQUIRE(chunk);
	for (idx_t col = 0; col < chunk.GetVectorCount(); col++) {
		out.push_back(chunk.GetVector(col).GetValue(0).Get<int64_t>());
	}
	return out;
}

// ---------------------------------------------------------------------------
// cpp_double((table)): value = 2 * the first column; finalize adds one row per thread holding the rows it saw, marked
// by is_total. The bind callback latches the input columns it sees.
// ---------------------------------------------------------------------------

struct DoubleBind {
	idx_t input_columns = 0;
};
struct DoubleGlobal {
	std::atomic<int64_t> exec_calls {0};
};
struct DoubleLocal {
	int64_t rows = 0;
};
struct DoubleUser {
	int64_t factor = 0;
};

std::vector<std::string> input_names;
std::vector<std::string> input_types;

void DoubleBind_(TableFunction::BindInput &input) {
	input_names.clear();
	input_types.clear();
	for (idx_t i = 0; i < input.GetInputColumnCount(); i++) {
		input_names.push_back(input.GetInputColumnName(i));
		input_types.push_back(input.GetInputColumnType(i).ToText());
	}
	auto &factory = input.GetContext().GetFactory();
	input.AddResultColumn("value", factory.ParseType("BIGINT"));
	input.AddResultColumn("is_total", factory.ParseType("BOOLEAN"));
	input.SetBindData<DoubleBind>(DoubleBind {input.GetInputColumnCount()});
}

void DoubleInitGlobal(Operator::InitGlobalInput &input) {
	input.SetGlobalState<DoubleGlobal>();
}

void DoubleInitLocal(Operator::InitLocalInput &input) {
	input.SetLocalState<DoubleLocal>();
}

void DoubleExec(Operator::ExecInput &input) {
	auto &global = input.GetGlobalState<DoubleGlobal>();
	auto &local = input.GetLocalState<DoubleLocal>();
	const auto factor = input.GetUserData<DoubleUser>().factor;
	global.exec_calls++;

	auto in = input.GetInputChunk();
	auto source = in.GetVector(0);
	source.Flatten();
	auto view = source.GetView();
	auto out = input.GetOutputChunk();
	auto values = out.GetVector(0);
	auto totals = out.GetVector(1);
	auto *value_data = values.GetDataMutable<int64_t>();
	auto *total_data = totals.GetDataMutable<bool>();
	const auto count = in.GetRowCount();
	for (idx_t i = 0; i < count; i++) {
		value_data[i] = view.Data<int64_t>()[view.SelAt(i)] * factor;
		total_data[i] = false;
	}
	local.rows += static_cast<int64_t>(count);
	values.SetSize(count);
}

void DoubleFinalize(Operator::FinalizeInput &input) {
	auto &local = input.GetLocalState<DoubleLocal>();
	auto out = input.GetOutputChunk();
	auto values = out.GetVector(0);
	auto totals = out.GetVector(1);
	values.GetDataMutable<int64_t>()[0] = local.rows;
	totals.GetDataMutable<bool>()[0] = true;
	values.SetSize(1);
}

void RegisterDouble(Connection &conn, const std::string &name, int64_t factor) {
	auto &factory = conn.GetFactory();
	auto op = Operator::Create(factory);
	op.SetUserData<DoubleUser>(DoubleUser {factor});
	op.SetInitGlobalCallback(DoubleInitGlobal)
	    .SetInitLocalCallback(DoubleInitLocal)
	    .SetExecCallback(DoubleExec)
	    .SetFinalizeCallback(DoubleFinalize);

	auto function = TableFunction::Create(factory);
	function.SetName(name);
	function.SetBindCallback(DoubleBind_);
	function.SetOperator(op, TableFunction::OperatorInput::TABLE);
	conn.Register(function);
}

// ---------------------------------------------------------------------------
// cpp_dup((table)): every input row twice, resuming through HAVE_MORE_OUTPUT: a full input chunk does not fit the
// output chunk twice.
// ---------------------------------------------------------------------------

struct DupLocal {
	idx_t position = 0;
};

void DupBind_(TableFunction::BindInput &input) {
	input.AddResultColumn("value", input.GetContext().GetFactory().ParseType("BIGINT"));
	input.SetBindData<DoubleBind>(DoubleBind {input.GetInputColumnCount()});
}

void DupInitLocal(Operator::InitLocalInput &input) {
	input.SetLocalState<DupLocal>();
}

void DupExec(Operator::ExecInput &input) {
	auto &local = input.GetLocalState<DupLocal>();
	auto in = input.GetInputChunk();
	auto source = in.GetVector(0);
	source.Flatten();
	auto view = source.GetView();
	auto out = input.GetOutputChunk();
	auto values = out.GetVector(0);
	auto *value_data = values.GetDataMutable<int64_t>();

	const auto total = in.GetRowCount() * 2;
	idx_t produced = 0;
	while (local.position < total && produced < STANDARD_VECTOR_SIZE) {
		value_data[produced++] = view.Data<int64_t>()[view.SelAt(local.position / 2)];
		local.position++;
	}
	values.SetSize(produced);
	if (local.position < total) {
		input.SetResult(Operator::Result::HAVE_MORE_OUTPUT);
	} else {
		local.position = 0;
	}
}

void RegisterDup(Connection &conn, const std::string &name) {
	auto &factory = conn.GetFactory();
	auto op = Operator::Create(factory);
	op.SetInitLocalCallback(DupInitLocal).SetExecCallback(DupExec);

	auto function = TableFunction::Create(factory);
	function.SetName(name);
	function.SetBindCallback(DupBind_);
	function.SetOperator(op, TableFunction::OperatorInput::TABLE);
	conn.Register(function);
}

// ---------------------------------------------------------------------------
// cpp_plus_one(x): operator input from the arguments.
// ---------------------------------------------------------------------------

void PlusOneBind_(TableFunction::BindInput &input) {
	input_names.clear();
	input_types.clear();
	for (idx_t i = 0; i < input.GetInputColumnCount(); i++) {
		input_names.push_back(input.GetInputColumnName(i));
		input_types.push_back(input.GetInputColumnType(i).ToText());
	}
	input.AddResultColumn("value", input.GetContext().GetFactory().ParseType("BIGINT"));
}

void PlusOneExec(Operator::ExecInput &input) {
	auto in = input.GetInputChunk();
	auto source = in.GetVector(0);
	source.Flatten();
	auto view = source.GetView();
	auto out = input.GetOutputChunk();
	auto values = out.GetVector(0);
	auto *value_data = values.GetDataMutable<int64_t>();
	const auto count = in.GetRowCount();
	for (idx_t i = 0; i < count; i++) {
		value_data[i] = view.Data<int64_t>()[view.SelAt(i)] + 1;
	}
	values.SetSize(count);
}

void ThrowingExec(Operator::ExecInput &) {
	throw InvalidInputException("operator exec failed on purpose");
}

// value = the first column plus the user data factor; no total rows.
void OffsetExec(Operator::ExecInput &input) {
	const auto factor = input.GetUserData<DoubleUser>().factor;
	auto in = input.GetInputChunk();
	auto source = in.GetVector(0);
	source.Flatten();
	auto view = source.GetView();
	auto out = input.GetOutputChunk();
	auto values = out.GetVector(0);
	auto totals = out.GetVector(1);
	auto *value_data = values.GetDataMutable<int64_t>();
	auto *total_data = totals.GetDataMutable<bool>();
	const auto count = in.GetRowCount();
	for (idx_t i = 0; i < count; i++) {
		value_data[i] = view.Data<int64_t>()[view.SelAt(i)] + factor;
		total_data[i] = false;
	}
	values.SetSize(count);
}

void RegisterOperator(Connection &conn, const Operator &op, const std::string &name) {
	auto function = TableFunction::Create(conn.GetFactory());
	function.SetName(name);
	function.SetBindCallback(DoubleBind_);
	function.SetOperator(op, TableFunction::OperatorInput::TABLE);
	conn.Register(function);
}

// Over range(100): the sum of the non-total values, and how many total rows finalize added.
std::vector<int64_t> SumAndTotals(Connection &conn, const std::string &name) {
	return FirstRow(conn.Execute("SELECT (sum(value) FILTER (NOT is_total))::BIGINT, (count(*) FILTER (is_total)) "
	                             "FROM " +
	                             name + "((SELECT i AS x FROM range(100) t(i)))"));
}

// ---------------------------------------------------------------------------
// cpp_threads((table)): DoubleExec/DoubleFinalize, with the thread cap taken from the user data factor.
// ---------------------------------------------------------------------------

void CappedInitGlobal(Operator::InitGlobalInput &input) {
	input.SetGlobalState<DoubleGlobal>();
	input.SetMaxThreads(static_cast<idx_t>(input.GetUserData<DoubleUser>().factor));
}

// ---------------------------------------------------------------------------
// cpp_hold((table)): holds every input row back and writes them all from finalize, at most a vector per call, resuming
// through SetHaveMoreOutput.
// ---------------------------------------------------------------------------

struct HoldLocal {
	std::vector<int64_t> rows;
	idx_t position = 0;
};

std::atomic<int64_t> hold_finalize_calls {0};
std::atomic<int64_t> hold_empty_outputs {0};

void HoldBind_(TableFunction::BindInput &input) {
	input.AddResultColumn("value", input.GetContext().GetFactory().ParseType("BIGINT"));
}

void HoldInitLocal(Operator::InitLocalInput &input) {
	input.SetLocalState<HoldLocal>();
}

void HoldExec(Operator::ExecInput &input) {
	auto &local = input.GetLocalState<HoldLocal>();
	auto in = input.GetInputChunk();
	auto source = in.GetVector(0);
	source.Flatten();
	auto view = source.GetView();
	for (idx_t i = 0; i < in.GetRowCount(); i++) {
		local.rows.push_back(view.Data<int64_t>()[view.SelAt(i)]);
	}
	input.GetOutputChunk().GetVector(0).SetSize(0);
}

void HoldFinalize(Operator::FinalizeInput &input) {
	hold_finalize_calls++;
	auto &local = input.GetLocalState<HoldLocal>();
	auto out = input.GetOutputChunk();
	if (out.GetRowCount() == 0) {
		hold_empty_outputs++;
	}
	auto values = out.GetVector(0);
	auto *value_data = values.GetDataMutable<int64_t>();
	idx_t produced = 0;
	while (local.position < local.rows.size() && produced < STANDARD_VECTOR_SIZE) {
		value_data[produced++] = local.rows[local.position++];
	}
	values.SetSize(produced);
	input.SetHaveMoreOutput(local.position < local.rows.size());
}

} // namespace

TEST_CASE("Stable C++API: Operator as a table in-out operator", "[cpp_api][operator]") {
	auto db = Instance(":memory:");
	auto conn = db.Connect();
	RegisterDouble(conn, "cpp_double", 2);

	// 10000 rows span several input chunks.
	auto row = FirstRow(
	    conn.Execute("SELECT (sum(value) FILTER (NOT is_total))::BIGINT, (sum(value) FILTER (is_total))::BIGINT, "
	                 "(count(*) FILTER (is_total) > 0)::BIGINT FROM cpp_double((SELECT i AS x FROM range(10000) "
	                 "t(i)))"));
	REQUIRE(row.size() == 3);
	REQUIRE(row[0] == 2 * 49995000);
	REQUIRE(row[1] == 10000);
	REQUIRE(row[2] == 1);

	// The bind callback sees the columns of the table argument.
	REQUIRE(input_names == std::vector<std::string> {"x"});
	REQUIRE(input_types == std::vector<std::string> {"BIGINT"});

	// An empty input produces no rows.
	row = FirstRow(conn.Execute(
	    "SELECT coalesce(sum(value) FILTER (is_total), 0)::BIGINT FROM cpp_double((SELECT 1::BIGINT AS x WHERE "
	    "false))"));
	REQUIRE(row[0] == 0);
}

TEST_CASE("Stable C++API: Operator user data is shared by every function it is handed to", "[cpp_api][operator]") {
	auto db = Instance(":memory:");
	auto conn = db.Connect();

	auto &factory = conn.GetFactory();
	auto op = Operator::Create(factory);
	op.SetUserData<DoubleUser>(DoubleUser {5});
	op.SetInitGlobalCallback(DoubleInitGlobal)
	    .SetInitLocalCallback(DoubleInitLocal)
	    .SetExecCallback(DoubleExec)
	    .SetFinalizeCallback(DoubleFinalize);
	for (const char *name : {"cpp_times_a", "cpp_times_b"}) {
		auto function = TableFunction::Create(factory);
		function.SetName(name);
		function.SetBindCallback(DoubleBind_);
		function.SetOperator(op, TableFunction::OperatorInput::TABLE);
		conn.Register(function);
	}
	// The operator may go away once it is handed over.
	op = Operator::Create(factory);

	for (const char *name : {"cpp_times_a", "cpp_times_b"}) {
		auto row = FirstRow(conn.Execute(std::string("SELECT (sum(value) FILTER (NOT is_total))::BIGINT FROM ") + name +
		                                 "((SELECT i AS x FROM range(100) t(i)))"));
		REQUIRE(row[0] == 5 * 4950);
	}
}

TEST_CASE("Stable C++API: Operator resumes through HAVE_MORE_OUTPUT", "[cpp_api][operator]") {
	auto db = Instance(":memory:");
	auto conn = db.Connect();
	RegisterDup(conn, "cpp_dup");

	auto row =
	    FirstRow(conn.Execute("SELECT count(*), sum(value)::BIGINT FROM cpp_dup((SELECT i FROM range(5000) t(i)))"));
	REQUIRE(row[0] == 10000);
	REQUIRE(row[1] == 2 * 12497500);
}

TEST_CASE("Stable C++API: Operator input from the arguments", "[cpp_api][operator]") {
	auto db = Instance(":memory:");
	auto conn = db.Connect();
	auto &factory = conn.GetFactory();

	auto op = Operator::Create(factory);
	op.SetExecCallback(PlusOneExec);
	auto function = TableFunction::Create(factory);
	function.SetName("cpp_plus_one");
	function.GetSignature().AddParameter("x", factory.ParseType("BIGINT"));
	function.SetBindCallback(PlusOneBind_);
	function.SetOperator(op, TableFunction::OperatorInput::ARGUMENTS);
	conn.Register(function);

	auto row = FirstRow(conn.Execute("SELECT value FROM cpp_plus_one(41)"));
	REQUIRE(row[0] == 42);
	REQUIRE(input_types == std::vector<std::string> {"BIGINT"});

	// One input row per row of the table it is joined to.
	row = FirstRow(conn.Execute("SELECT sum(value)::BIGINT FROM range(10) t(i), cpp_plus_one(t.i)"));
	REQUIRE(row[0] == 55);
}

TEST_CASE("Stable C++API: Operator reports its progress", "[cpp_api][operator]") {
	auto db = Instance(":memory:");
	auto conn = db.Connect();
	conn.Execute("SET threads=1").Drain();
	// fails a query whose progress is malformed or never completes
	conn.Execute("SET debug_verify_progress='error'").Drain();
	conn.Execute("SET debug_verify_progress_ignore=''").Drain();

	// the user data is the number of rows the operator expects
	auto op = Operator::Create(conn.GetFactory());
	op.SetInitGlobalCallback([](Operator::InitGlobalInput &input) { input.SetGlobalState<std::atomic<int64_t>>(0); })
	    .SetExecCallback([](Operator::ExecInput &input) {
		    PlusOneExec(input);
		    input.GetGlobalState<std::atomic<int64_t>>() += static_cast<int64_t>(input.GetInputChunk().GetRowCount());
	    })
	    .SetProgressCallback([](Operator::ProgressInput &input) {
		    const auto rows = static_cast<double>(input.GetGlobalState<std::atomic<int64_t>>().load());
		    input.SetProgress(rows / static_cast<double>(input.GetUserData<int64_t>()));
	    });
	for (int64_t expected : {200000, 400000}) {
		op.SetUserData<int64_t>(expected);
		auto function = TableFunction::Create(conn.GetFactory());
		function.SetName("cpp_progress_" + std::to_string(expected)).SetBindCallback(PlusOneBind_);
		function.SetOperator(op, TableFunction::OperatorInput::TABLE);
		conn.Register(function);
	}

	auto row = FirstRow(conn.Execute("SELECT count(*) FROM cpp_progress_200000((SELECT i FROM range(200000) t(i)))"));
	REQUIRE(row[0] == 200000);
	// the progress of the operator holds back the progress of its input
	REQUIRE_THROWS_WITH(
	    conn.Execute("SELECT count(*) FROM cpp_progress_400000((SELECT i FROM range(200000) t(i)))").Drain(),
	    Catch::Contains("INCOMPLETE"));
}

TEST_CASE("Stable C++API: Operator errors", "[cpp_api][operator]") {
	auto db = Instance(":memory:");
	auto conn = db.Connect();
	auto &factory = conn.GetFactory();

	// An exception from a callback fails the query.
	{
		auto op = Operator::Create(factory);
		op.SetExecCallback(ThrowingExec);
		auto function = TableFunction::Create(factory);
		function.SetName("cpp_throwing_op");
		function.SetBindCallback(PlusOneBind_);
		function.SetOperator(op, TableFunction::OperatorInput::TABLE);
		conn.Register(function);
		REQUIRE_THROWS_WITH(FirstRow(conn.Execute("SELECT * FROM cpp_throwing_op((SELECT 1::BIGINT))")),
		                    Catch::Contains("operator exec failed on purpose"));
	}

	// An operator without an execute callback is rejected when the function is registered.
	{
		auto op = Operator::Create(factory);
		auto function = TableFunction::Create(factory);
		function.SetName("cpp_no_exec_op");
		function.SetBindCallback(PlusOneBind_);
		function.SetOperator(op, TableFunction::OperatorInput::TABLE);
		REQUIRE_THROWS(conn.Register(function));
	}

	// Scanning callbacks do not combine with an operator.
	{
		auto op = Operator::Create(factory);
		op.SetExecCallback(PlusOneExec);
		auto function = TableFunction::Create(factory);
		function.SetName("cpp_scan_and_op");
		function.SetBindCallback(PlusOneBind_);
		function.SetInitGlobalCallback([](TableFunction::InitGlobalInput &) {});
		function.SetOperator(op, TableFunction::OperatorInput::TABLE);
		REQUIRE_THROWS(conn.Register(function));
	}

	// Neither does the progress callback of a scan: the operator has its own.
	{
		auto op = Operator::Create(factory);
		op.SetExecCallback(PlusOneExec);
		auto function = TableFunction::Create(factory);
		function.SetName("cpp_scan_progress_and_op");
		function.SetBindCallback(PlusOneBind_);
		function.SetProgressCallback([](TableFunction::ProgressInput &) {});
		function.SetOperator(op, TableFunction::OperatorInput::TABLE);
		REQUIRE_THROWS_WITH(conn.Register(function), Catch::Contains("a progress callback"));
	}

	// Missing user data names the missing piece instead of crashing.
	{
		auto op = Operator::Create(factory);
		op.SetExecCallback([](Operator::ExecInput &input) { input.GetUserData<DoubleUser>(); });
		auto function = TableFunction::Create(factory);
		function.SetName("cpp_no_user_data_op");
		function.SetBindCallback(PlusOneBind_);
		function.SetOperator(op, TableFunction::OperatorInput::TABLE);
		conn.Register(function);
		REQUIRE_THROWS_WITH(FirstRow(conn.Execute("SELECT * FROM cpp_no_user_data_op((SELECT 1::BIGINT))")),
		                    Catch::Contains("no user data was set"));
	}
}

TEST_CASE("Stable C++API: Operator handovers keep the callbacks they were given", "[cpp_api][operator]") {
	auto db = Instance(":memory:");
	auto conn = db.Connect();

	auto op = Operator::Create(conn.GetFactory());
	op.SetUserData<DoubleUser>(DoubleUser {5});
	op.SetInitGlobalCallback(DoubleInitGlobal)
	    .SetInitLocalCallback(DoubleInitLocal)
	    .SetExecCallback(DoubleExec)
	    .SetFinalizeCallback(DoubleFinalize);
	RegisterOperator(conn, op, "cpp_handover_a");

	// Clearing a callback after the handover leaves the registered function alone.
	op.SetExecCallback(nullptr);
	auto row = SumAndTotals(conn, "cpp_handover_a");
	REQUIRE(row[0] == 5 * 4950);
	REQUIRE(row[1] == 1);

	// A second handover sees the new callbacks and user data; the first keeps the old ones.
	op.SetUserData<DoubleUser>(DoubleUser {7});
	op.SetExecCallback(OffsetExec).SetFinalizeCallback(nullptr);
	RegisterOperator(conn, op, "cpp_handover_b");
	op.SetExecCallback(DoubleExec);

	row = SumAndTotals(conn, "cpp_handover_b");
	REQUIRE(row[0] == 4950 + 7 * 100);
	REQUIRE(row[1] == 0);
	row = SumAndTotals(conn, "cpp_handover_a");
	REQUIRE(row[0] == 5 * 4950);
	REQUIRE(row[1] == 1);

	// A function keeps the operator as it was when SetOperator was called, not when it is registered.
	op.SetExecCallback(OffsetExec);
	auto function = TableFunction::Create(conn.GetFactory());
	function.SetName("cpp_handover_c");
	function.SetBindCallback(DoubleBind_);
	function.SetOperator(op, TableFunction::OperatorInput::TABLE);
	op.SetExecCallback(DoubleExec).SetUserData<DoubleUser>(DoubleUser {9});
	op = Operator::Create(conn.GetFactory());
	conn.Register(function);
	row = SumAndTotals(conn, "cpp_handover_c");
	REQUIRE(row[0] == 4950 + 7 * 100);
	REQUIRE(row[1] == 0);
}

TEST_CASE("Stable C++API: Operator thread cap", "[cpp_api][operator]") {
	auto db = Instance(":memory:");
	auto conn = db.Connect();
	conn.Execute("SET threads = 4").Drain();
	// Enough row groups for a parallel scan on every thread.
	conn.Execute("CREATE TABLE t AS SELECT i AS x FROM range(1000000) t(i)").Drain();

	auto &factory = conn.GetFactory();
	auto query = [&](const std::string &name) {
		return FirstRow(conn.Execute("SELECT (sum(value) FILTER (NOT is_total))::BIGINT, (sum(value) FILTER "
		                             "(is_total))::BIGINT, count(*) FILTER (is_total) FROM " +
		                             name + "((SELECT x FROM t))"));
	};
	// Finalize adds one total row per thread that ran the operator.
	RegisterDouble(conn, "cpp_uncapped", 1);
	auto row = query("cpp_uncapped");
	REQUIRE(row[0] == 499999500000);
	REQUIRE(row[1] == 1000000);
	REQUIRE(row[2] > 1);

	for (int64_t cap : {1, 2}) {
		auto op = Operator::Create(factory);
		op.SetUserData<DoubleUser>(DoubleUser {cap});
		op.SetInitGlobalCallback(CappedInitGlobal)
		    .SetInitLocalCallback(DoubleInitLocal)
		    .SetExecCallback(DoubleExec)
		    .SetFinalizeCallback(DoubleFinalize);
		auto name = "cpp_capped_" + std::to_string(cap);
		RegisterOperator(conn, op, name);
		row = query(name);
		REQUIRE(row[0] == cap * 499999500000);
		REQUIRE(row[1] == 1000000);
		REQUIRE(row[2] == cap);
	}

	// A cap of zero fails the query.
	auto op = Operator::Create(factory);
	op.SetUserData<DoubleUser>(DoubleUser {0});
	op.SetInitGlobalCallback(CappedInitGlobal).SetInitLocalCallback(DoubleInitLocal).SetExecCallback(DoubleExec);
	RegisterOperator(conn, op, "cpp_capped_0");
	REQUIRE_THROWS_WITH(query("cpp_capped_0"), Catch::Contains("must be at least 1"));
}

TEST_CASE("Stable C++API: Operator finalize resumes through SetHaveMoreOutput", "[cpp_api][operator]") {
	auto db = Instance(":memory:");
	auto conn = db.Connect();
	conn.Execute("SET threads = 1").Drain();
	auto &factory = conn.GetFactory();

	auto op = Operator::Create(factory);
	op.SetInitLocalCallback(HoldInitLocal).SetExecCallback(HoldExec).SetFinalizeCallback(HoldFinalize);
	auto function = TableFunction::Create(factory);
	function.SetName("cpp_hold");
	function.SetBindCallback(HoldBind_);
	function.SetOperator(op, TableFunction::OperatorInput::TABLE);
	conn.Register(function);

	// Every finalize call gets an empty output chunk, and is called again until it reports no more output.
	const idx_t rows = 2 * STANDARD_VECTOR_SIZE + 5;
	hold_finalize_calls = 0;
	hold_empty_outputs = 0;
	auto row = FirstRow(conn.Execute("SELECT count(*), sum(value)::BIGINT FROM cpp_hold((SELECT i FROM range(" +
	                                 std::to_string(rows) + ") t(i)))"));
	REQUIRE(row[0] == static_cast<int64_t>(rows));
	REQUIRE(row[1] == static_cast<int64_t>(rows * (rows - 1) / 2));
	// each finalize call emits at most one vector of the held-back rows
	const auto expected_calls = static_cast<int64_t>((rows + STANDARD_VECTOR_SIZE - 1) / STANDARD_VECTOR_SIZE);
	REQUIRE(hold_finalize_calls == expected_calls);
	REQUIRE(hold_empty_outputs == expected_calls);

	// A thread whose input turned out empty still runs finalize once.
	hold_finalize_calls = 0;
	row = FirstRow(conn.Execute("SELECT count(*) FROM cpp_hold((SELECT i FROM range(10) t(i) WHERE i > 100))"));
	REQUIRE(row[0] == 0);
	REQUIRE(hold_finalize_calls == 1);
}
