#include "duckdb/common/exception/binder_exception.hpp"
#include "duckdb/function/aggregate_function_input.hpp"
#include "catch.hpp"
#include "test_helpers.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types/vector.hpp"
#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/common/vector/vector_iterator.hpp"
#include "duckdb/common/vector/vector_writer.hpp"
#include "duckdb/execution/expression_executor.hpp"
#include "duckdb/function/aggregate_function.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/parser/parsed_data/create_aggregate_function_info.hpp"
#include "duckdb/planner/expression.hpp"

using namespace duckdb;

// A custom aggregate whose per-group initial value comes from bind data. offset_sum(v, k) returns
// k + sum(v) for each group. The offset k is a constant argument, folded at bind time and stored in
// bind data. State init reads it back to seed every group's state, and state size dereferences the bind
// data. This exercises that the state size and state init callbacks receive the bind data the bind
// callback produced. A call site that threaded the wrong or no bind data would seed a wrong offset (a
// wrong result) or hit the null check in size (a query error), so the wiring is checked, not assumed.

namespace {

struct OffsetSumBindData : public FunctionData {
	explicit OffsetSumBindData(int64_t offset_p) : offset(offset_p) {
	}

	int64_t offset;

	unique_ptr<FunctionData> Copy() const override {
		return make_uniq<OffsetSumBindData>(offset);
	}
	bool Equals(const FunctionData &other_p) const override {
		return offset == other_p.Cast<OffsetSumBindData>().offset;
	}
};

struct OffsetSumState {
	int64_t sum;
	int64_t offset_seen;
};

unique_ptr<FunctionData> OffsetSumBind(BindAggregateFunctionInput &input) {
	auto &arguments = input.GetArguments();
	D_ASSERT(arguments.size() == 2);
	if (!arguments[1]->IsFoldable()) {
		throw BinderException("offset_sum: the offset argument must be constant");
	}
	Value offset_val = ExpressionExecutor::EvaluateScalar(input.GetClientContext(), *arguments[1]);
	return make_uniq<OffsetSumBindData>(offset_val.GetValue<int64_t>());
}

// Reads the bind data: a call site that threads no bind data trips this in every build.
idx_t OffsetSumSize(AggregateStateInput &input) {
	if (!input.bind_data) {
		throw InternalException("offset_sum: state size callback received no bind data");
	}
	return sizeof(OffsetSumState);
}

// Batched init: seeds each state's offset from the bind data.
void OffsetSumInit(AggregateStateInput &input, data_ptr_t *states, idx_t count) {
	auto &bind = input.bind_data->Cast<OffsetSumBindData>();
	for (idx_t i = 0; i < count; i++) {
		auto &state = *reinterpret_cast<OffsetSumState *>(states[i]);
		state.sum = 0;
		state.offset_seen = bind.offset;
	}
}

void OffsetSumUpdate(Vector inputs[], AggregateInputData &, idx_t input_count, Vector &state_vector, idx_t count) {
	D_ASSERT(input_count == 2);
	UnifiedVectorFormat sdata;
	state_vector.ToUnifiedFormat(sdata);
	auto states = UnifiedVectorFormat::GetData<OffsetSumState *>(sdata);

	UnifiedVectorFormat vdata;
	inputs[0].ToUnifiedFormat(vdata);
	auto vals = UnifiedVectorFormat::GetData<int64_t>(vdata);
	for (idx_t i = 0; i < count; i++) {
		auto vidx = vdata.sel->get_index(i);
		if (!vdata.validity.RowIsValid(vidx)) {
			continue;
		}
		auto &state = *states[sdata.sel->get_index(i)];
		state.sum += vals[vidx];
	}
}

void OffsetSumCombine(Vector &source, Vector &target, AggregateInputData &, idx_t count) {
	UnifiedVectorFormat sdata;
	source.ToUnifiedFormat(sdata);
	auto sources = UnifiedVectorFormat::GetData<OffsetSumState *>(sdata);
	auto targets = FlatVector::GetDataMutable<OffsetSumState *>(target);
	for (idx_t i = 0; i < count; i++) {
		auto &s = *sources[sdata.sel->get_index(i)];
		auto &t = *targets[i];
		// offset_seen is identical across partials (same bind data); only the running sum merges
		t.sum += s.sum;
	}
}

void OffsetSumFinalize(Vector &state_vector, AggregateFinalizeInputData &, Vector &result, idx_t count, idx_t offset) {
	UnifiedVectorFormat sdata;
	state_vector.ToUnifiedFormat(sdata);
	auto states = UnifiedVectorFormat::GetData<OffsetSumState *>(sdata);
	auto res = FlatVector::GetDataMutable<int64_t>(result);
	for (idx_t i = 0; i < count; i++) {
		auto &state = *states[sdata.sel->get_index(i)];
		res[offset + i] = state.sum + state.offset_seen;
	}
}

void RegisterOffsetSum(Connection &con) {
	AggregateFunction fn("offset_sum", {LogicalType::BIGINT, LogicalType::BIGINT}, LogicalType::BIGINT, OffsetSumSize,
	                     OffsetSumInit, OffsetSumUpdate, OffsetSumCombine, OffsetSumFinalize,
	                     FunctionNullHandling::DEFAULT_NULL_HANDLING, nullptr, OffsetSumBind);
	CreateAggregateFunctionInfo info(fn);
	con.context->RunFunctionInTransaction(
	    [&]() { Catalog::GetSystemCatalog(*con.context).CreateFunction(*con.context, info); });
}

void RegisterOffsetSumWithoutCombine(Connection &con) {
	AggregateFunction fn("offset_sum_no_combine", {LogicalType::BIGINT, LogicalType::BIGINT}, LogicalType::BIGINT,
	                     OffsetSumSize, OffsetSumInit, OffsetSumUpdate, nullptr, OffsetSumFinalize,
	                     FunctionNullHandling::DEFAULT_NULL_HANDLING, nullptr, OffsetSumBind);
	fn.SetOrderDependent(AggregateOrderDependent::NOT_ORDER_DEPENDENT);
	CreateAggregateFunctionInfo info(fn);
	con.context->RunFunctionInTransaction(
	    [&]() { Catalog::GetSystemCatalog(*con.context).CreateFunction(*con.context, info); });
}

// Aggregates whose state type holds the constant of their second argument. const_sum(v, c) returns sum(v) plus 1000
// times a code for the type the bind callback received c under (1 DECIMAL, 2 DOUBLE, 3 VARCHAR, 4 STRUCT, 9 other), so
// a result shows which constant the callback was handed.
enum class ConstSumKind {
	//! Holds c as received
	PLAIN,
	//! Holds c as received, raises an internal error for a c that is neither a number nor a VARCHAR
	STRICT,
	//! Holds c as received, sets the type of its argument to DOUBLE
	SPECIALIZED,
	//! Holds c as the list [c], takes a list back as the constant it holds
	LISTED,
	//! Holds c as received, returns the code 8 for a c that is not of the type of its argument
	TEMPLATED,
	//! Raises an internal error for a c that is not of the type of its argument
	STRICT_TEMPLATED
};

struct ConstSumBindData : public FunctionData {
	ConstSumBindData(int64_t offset_p, const Value &held_p) : offset(offset_p), held(held_p) {
	}

	//! What finalize adds to the sum
	int64_t offset;
	//! The constant the state type holds
	Value held;

	unique_ptr<FunctionData> Copy() const override {
		return make_uniq<ConstSumBindData>(offset, held);
	}
	bool Equals(const FunctionData &other_p) const override {
		auto &other = other_p.Cast<ConstSumBindData>();
		return offset == other.offset && held.type() == other.held.type() && Value::NotDistinctFrom(held, other.held);
	}
};

template <ConstSumKind KIND>
unique_ptr<FunctionData> ConstSumBind(BindAggregateFunctionInput &input) {
	auto constant = input.GetConstant(1);
	if (KIND == ConstSumKind::SPECIALIZED) {
		input.GetBoundFunction().GetArguments()[1] = LogicalType::DOUBLE;
	}
	if (KIND == ConstSumKind::LISTED && constant.type().id() == LogicalTypeId::LIST) {
		constant = ListValue::GetChildren(constant)[0];
	}
	auto &type = constant.type();
	if (KIND == ConstSumKind::STRICT && !type.IsNumeric() && type.id() != LogicalTypeId::VARCHAR) {
		throw InternalException("const_sum: the strict bind callback received a %s constant", type.ToString());
	}
	int64_t offset = 9000;
	switch (type.id()) {
	case LogicalTypeId::DECIMAL:
		offset = 1000;
		break;
	case LogicalTypeId::DOUBLE:
		offset = 2000;
		break;
	case LogicalTypeId::VARCHAR:
		offset = 3000;
		break;
	case LogicalTypeId::STRUCT:
		offset = 4000;
		break;
	default:
		break;
	}
	auto &argument_type = input.GetBoundFunction().GetArguments()[1];
	if (KIND == ConstSumKind::TEMPLATED && type != argument_type) {
		offset = 8000;
	}
	if (KIND == ConstSumKind::STRICT_TEMPLATED && type != argument_type) {
		throw InternalException("const_sum: the bind callback received a %s constant for a %s argument",
		                        type.ToString(), argument_type.ToString());
	}
	if (KIND == ConstSumKind::LISTED) {
		constant = Value::LIST(type, {constant});
	}
	return make_uniq<ConstSumBindData>(offset, constant);
}

idx_t ConstSumSize(AggregateStateInput &) {
	return sizeof(int64_t);
}

void ConstSumInit(AggregateStateInput &, data_ptr_t *states, idx_t count) {
	for (idx_t i = 0; i < count; i++) {
		*reinterpret_cast<int64_t *>(states[i]) = 0;
	}
}

void ConstSumUpdate(Vector inputs[], AggregateInputData &, idx_t, Vector &state_vector, idx_t count) {
	auto states = state_vector.Values<int64_t *>();
	auto values = inputs[0].Values<int64_t>();
	for (idx_t i = 0; i < count; i++) {
		const auto value = values[i];
		if (value.IsValid()) {
			*states[i].GetValue() += value.GetValue();
		}
	}
}

void ConstSumCombine(Vector &source, Vector &target, AggregateInputData &, idx_t count) {
	auto sources = source.Values<int64_t *>();
	auto targets = target.Values<int64_t *>();
	for (idx_t i = 0; i < count; i++) {
		*targets[i].GetValue() += *sources[i].GetValue();
	}
}

void ConstSumFinalize(Vector &state_vector, AggregateFinalizeInputData &input, Vector &result, idx_t count,
                      idx_t offset) {
	auto states = state_vector.Values<int64_t *>();
	auto writer = FlatVector::Writer<int64_t>(result, count, offset);
	auto &bind = input.bind_data->Cast<ConstSumBindData>();
	for (idx_t i = 0; i < count; i++) {
		writer.WriteValue(*states[i].GetValue() + bind.offset);
	}
}

AggregateStateLayout ConstSumStateType(AggregateLayoutInput &input) {
	AggregateStateLayout layout(LogicalType::BIGINT, sizeof(int64_t));
	if (input.bind_data) {
		layout.constant_parameters.emplace(1, input.bind_data->Cast<ConstSumBindData>().held);
	}
	return layout;
}

//! <name>(BIGINT, <constant types>...). The state type holds the first constant
template <ConstSumKind KIND>
AggregateFunction ConstSumFunction(const string &name, const vector<LogicalType> &constant_types) {
	vector<LogicalType> arguments {LogicalType::BIGINT};
	arguments.insert(arguments.end(), constant_types.begin(), constant_types.end());
	AggregateFunction fn(Identifier(name), arguments, LogicalType::BIGINT, ConstSumSize, ConstSumInit, ConstSumUpdate,
	                     ConstSumCombine, ConstSumFinalize, FunctionNullHandling::DEFAULT_NULL_HANDLING, nullptr,
	                     ConstSumBind<KIND>);
	fn.SetStructStateExport(ConstSumStateType);
	return fn;
}

void RegisterConstSum(Connection &con, AggregateFunctionSet functions) {
	CreateAggregateFunctionInfo info(std::move(functions));
	con.context->RunFunctionInTransaction(
	    [&]() { Catalog::GetSystemCatalog(*con.context).CreateFunction(*con.context, info); });
}

template <ConstSumKind KIND>
void RegisterConstSum(Connection &con, const string &name, const vector<LogicalType> &constant_types) {
	RegisterConstSum(con, AggregateFunctionSet(ConstSumFunction<KIND>(name, constant_types)));
}

//! Finalizes the state of <name>(v, 0.5) over the values 1, 2 and 3 as the state of the given signature (by default
//! <name>(BIGINT, DOUBLE)) with the given fourth argument of to_aggregate_state
string ConstSumFromText(const string &name, const string &constants, const string &signature = "['BIGINT', 'DOUBLE']") {
	return "SELECT finalize(to_aggregate_state(" + name + "(v, 0.5) EXPORT_STATE, '" + name + "', " + signature + ", " +
	       constants + ")) FROM numbers";
}

void RequireBigint(Connection &con, const string &query, int64_t expected) {
	auto result = con.Query(query);
	REQUIRE_NO_FAIL(*result);
	REQUIRE(result->Collection().GetValue(0, 0) == Value::BIGINT(expected));
}

void RequireBinderError(Connection &con, const string &query, const string &message) {
	auto result = con.Query(query);
	REQUIRE_FAIL(result);
	REQUIRE(result->GetErrorType() == ExceptionType::BINDER);
	REQUIRE(StringUtil::Contains(result->GetError(), message));
}

//! The error of the cast of a constant parameter to the argument type of the signature
void RequireCastError(Connection &con, const string &query) {
	auto result = con.Query(query);
	REQUIRE_FAIL(result);
	REQUIRE(result->GetErrorType() == ExceptionType::INVALID_INPUT);
	REQUIRE(StringUtil::Contains(result->GetError(), "Failed to cast value"));
}

} // namespace

TEST_CASE("Aggregate state size and init callbacks receive bind data", "[api][aggregate_function]") {
	DuckDB db(nullptr);
	Connection con(db);
	RegisterOffsetSum(con);

	// Ungrouped aggregation: the single state is seeded from the bound offset via init.
	{
		auto result = con.Query("SELECT offset_sum(v, 100) FROM (VALUES (1),(2),(3)) t(v)");
		REQUIRE_NO_FAIL(*result);
		REQUIRE(result->Collection().GetValue(0, 0) == Value::BIGINT(106));
	}

	// Grouped aggregation: every group's state must be seeded with the same bound offset.
	{
		auto result = con.Query("SELECT k, offset_sum(v, 10) FROM (VALUES ('a', 1), ('a', 2), ('b', 5)) t(k, v) "
		                        "GROUP BY k ORDER BY k");
		REQUIRE_NO_FAIL(*result);
		REQUIRE(result->Collection().GetValue(1, 0) == Value::BIGINT(13)); // a: 10 + (1 + 2)
		REQUIRE(result->Collection().GetValue(1, 1) == Value::BIGINT(15)); // b: 10 + 5
	}

	// Windowed aggregation exercises the window state size and init call sites.
	{
		auto result = con.Query("SELECT offset_sum(v, 1000) OVER () FROM (VALUES (1),(2),(3)) t(v)");
		REQUIRE_NO_FAIL(*result);
		REQUIRE(result->Collection().GetValue(0, 0) == Value::BIGINT(1006));
	}

	// A different offset must produce a different result: proves init reads the value, not a constant.
	{
		auto result = con.Query("SELECT offset_sum(v, 0) FROM (VALUES (1),(2),(3)) t(v)");
		REQUIRE_NO_FAIL(*result);
		REQUIRE(result->Collection().GetValue(0, 0) == Value::BIGINT(6));
	}

	// NULL values are skipped, but the offset still seeds the state.
	{
		auto result = con.Query("SELECT offset_sum(v, 7) FROM (VALUES (1), (NULL), (2)) t(v)");
		REQUIRE_NO_FAIL(*result);
		REQUIRE(result->Collection().GetValue(0, 0) == Value::BIGINT(10)); // 7 + (1 + 2)
	}
}

TEST_CASE("USING KEY UNION falls back for an aggregate without combine", "[api][aggregate_function][recursive_cte]") {
	DuckDB db(nullptr);
	Connection con(db);
	RegisterOffsetSumWithoutCombine(con);

	auto result = con.Query("WITH RECURSIVE t(k, v) USING KEY (k, offset_sum_no_combine(v, 0) AS v) AS ("
	                        "VALUES (1::BIGINT, 1::BIGINT) UNION SELECT k, v + 1 FROM t WHERE v < 4) TABLE t");
	REQUIRE_NO_FAIL(*result);
	REQUIRE(result->RowCount() == 1);
	REQUIRE(result->Collection().GetValue(0, 0) == Value::BIGINT(1));
	REQUIRE(result->Collection().GetValue(1, 0) == Value::BIGINT(7));
}

// The cases below need an aggregate with a bind callback and a state layout of its own, which SQL cannot register, and
// no aggregate in the tree has a bind callback of one of these shapes: the shape is named with each case.
//
// No aggregate in the tree raises an internal error for the type of a constant.
TEST_CASE("to_aggregate_state hands a bind callback only a constant that a call hands it",
          "[api][aggregate_function]") {
	DuckDB db(nullptr);
	Connection con(db);
	RegisterConstSum<ConstSumKind::STRICT>(con, "strict_const_sum", {LogicalType::DOUBLE});
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE numbers AS SELECT * FROM (VALUES (1), (2), (3)) t(v)"));

	// a call hands the callback a DECIMAL, a DOUBLE and the VARCHAR of a string literal as they are
	RequireBigint(con, "SELECT strict_const_sum(v, 0.5) FROM numbers", 1006);
	RequireBigint(con, "SELECT strict_const_sum(v, 0.5::DOUBLE) FROM numbers", 2006);
	RequireBigint(con, "SELECT strict_const_sum(v, '0.5') FROM numbers", 3006);
	// a BOOLEAN and a VARCHAR[] bind to no DOUBLE parameter and never reach it
	RequireBinderError(con, "SELECT strict_const_sum(v, true) FROM numbers", "No function matches");
	RequireBinderError(con, "SELECT strict_const_sum(v, ['0.5']) FROM numbers", "No function matches");

	// a VARIANT of the constant parameters keeps its type where such a call binds: the callback is handed what the
	// call hands it
	RequireBigint(con, ConstSumFromText("strict_const_sum", "list_value(NULL::VARIANT, 0.5::VARIANT)"), 1006);
	RequireBigint(con, ConstSumFromText("strict_const_sum", "list_value(NULL::VARIANT, 0.5::DOUBLE::VARIANT)"), 2006);
	RequireBigint(con, ConstSumFromText("strict_const_sum", "list_value(NULL::VARIANT, '0.5'::VARIANT)"), 3006);
	// What binds to no DOUBLE parameter never reaches the callback under its type. It is cast to the DOUBLE of the
	// signature, and what does not cast is the error of that cast
	RequireBigint(con, ConstSumFromText("strict_const_sum", "list_value(NULL::VARIANT, true::VARIANT)"), 2006);
	for (auto constant : {"['0.5']", "[0.5]", "DATE '2020-01-01'", "{'a': 0.5}"}) {
		RequireCastError(
		    con, ConstSumFromText("strict_const_sum", string("list_value(NULL::VARIANT, ") + constant + "::VARIANT)"));
	}
	// a constant that is no VARIANT is cast as well
	RequireBigint(con, ConstSumFromText("strict_const_sum", "[NULL, 0.5]"), 2006);
	RequireBigint(con, ConstSumFromText("strict_const_sum", "[NULL, true]"), 2006);
	RequireBigint(con, ConstSumFromText("strict_const_sum", "[NULL, '0.5']"), 2006);
}

// No aggregate in the tree holds a constant for a parameter it declares ANY.
TEST_CASE("Native replay keeps the constant of an ANY parameter under the type it was bound with",
          "[api][aggregate_function]") {
	DuckDB db(nullptr);
	Connection con(db);
	RegisterConstSum<ConstSumKind::SPECIALIZED>(con, "any_const_sum", {LogicalType::ANY});
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE numbers AS SELECT * FROM (VALUES (1), (2), (3)) t(v)"));
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE states AS SELECT {'st': any_const_sum(v, 0.5) EXPORT_STATE} AS w, "
	                          "{'st': any_const_sum(v, 0.5::DOUBLE) EXPORT_STATE} AS d FROM numbers"));

	// both state types have the signature [BIGINT, DOUBLE]
	RequireBigint(con, "SELECT any_const_sum(v, 0.5) FROM numbers", 1006);
	RequireBigint(con, "SELECT any_const_sum(v, 0.5::DOUBLE) FROM numbers", 2006);
	// finalize, combine and combine_aggr bind the aggregate from the constant the state type holds, with the DECIMAL,
	// and so does the SQL text of a statement that reads the state, which the second pass runs beside each statement:
	// the exporter writes the state type of a column as a type, which carries its constants
	for (idx_t pass = 0; pass < 2; pass++) {
		RequireBigint(con, "SELECT finalize(w.st) FROM states", 1006);
		RequireBigint(con, "SELECT finalize(d.st) FROM states", 2006);
		RequireBigint(con, "SELECT finalize(combine(w.st, w.st)) FROM states", 1012);
		RequireBigint(con, "SELECT finalize(combine_aggr(w.st)) FROM states", 1006);
		REQUIRE_NO_FAIL(con.Query("SET debug_verify_statement = 'explain_sql_strict'"));
	}
	REQUIRE_NO_FAIL(con.Query("SET debug_verify_statement = 'none'"));
	RequireBigint(con, "SELECT finalize((CASE WHEN v > 0 THEN w END).st) FROM states, numbers LIMIT 1", 1006);
	RequireBigint(con, "SELECT finalize((CASE WHEN v > 0 THEN d END).st) FROM states, numbers LIMIT 1", 2006);
	RequireBigint(con, "SELECT finalize([w.st][1]) FROM states", 1006);
	// The documented limit. The exporter writes the state type of any other value (the CASE and the list) with
	// to_aggregate_state, under the signature [BIGINT, DOUBLE] the aggregate was bound with. A VARIANT keeps its type
	// only at a parameter that has the argument type of the signature. This parameter is declared ANY: that the bind
	// callback sets the argument to DOUBLE is known only once it has run. The DECIMAL is cast, which is what the text
	// gave before, and the text of the state of the DOUBLE constant is unaffected
	REQUIRE_NO_FAIL(con.Query("SET debug_verify_statement = 'explain_sql_strict'"));
	RequireBigint(con, "SELECT finalize((CASE WHEN v > 0 THEN w END).st) FROM states, numbers LIMIT 1", 2006);
	RequireBigint(con, "SELECT finalize((CASE WHEN v > 0 THEN d END).st) FROM states, numbers LIMIT 1", 2006);
	RequireBigint(con, "SELECT finalize([w.st][1]) FROM states", 2006);
	REQUIRE_NO_FAIL(con.Query("SET debug_verify_statement = 'none'"));
	// the same text by hand, and a constant that is no VARIANT
	RequireBigint(con, ConstSumFromText("any_const_sum", "list_value(NULL::VARIANT, 0.5::VARIANT)"), 2006);
	RequireBigint(con, ConstSumFromText("any_const_sum", "list_value(NULL::VARIANT, 0.5::DOUBLE::VARIANT)"), 2006);
	RequireBigint(con, ConstSumFromText("any_const_sum", "[NULL, 0.5]"), 2006);
	// a call hands the callback every constant, since the parameter is declared ANY. The text casts it
	RequireBigint(con, "SELECT any_const_sum(v, true) FROM numbers", 9006);
	RequireBigint(con, ConstSumFromText("any_const_sum", "list_value(NULL::VARIANT, true::VARIANT)"), 2006);
	// the signature that would describe the DECIMAL does not bind the aggregate, and no state type has it
	RequireBinderError(
	    con, ConstSumFromText("any_const_sum", "list_value(NULL::VARIANT, 0.5::VARIANT)", "['BIGINT', 'DECIMAL(2,1)']"),
	    "bound=[BIGINT, DOUBLE] requested=[BIGINT, DECIMAL(2,1)]");
}

// No aggregate in the tree holds its constant under a type that its parameter does not take.
TEST_CASE("The SQL text of a state type does not hand a bind callback a constant that no call binds",
          "[api][aggregate_function]") {
	DuckDB db(nullptr);
	Connection con(db);
	RegisterConstSum<ConstSumKind::LISTED>(con, "listed_const_sum", {LogicalType::DOUBLE});
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE numbers AS SELECT * FROM (VALUES (1), (2), (3)) t(v)"));
	REQUIRE_NO_FAIL(
	    con.Query("CREATE TABLE states AS SELECT {'st': listed_const_sum(v, 0.5) EXPORT_STATE} AS w FROM numbers"));

	// the state type holds [0.5] for the DOUBLE parameter, and finalize, combine and combine_aggr hand it back
	RequireBigint(con, "SELECT listed_const_sum(v, 0.5) FROM numbers", 1006);
	RequireBigint(con, "SELECT finalize(w.st) FROM states", 1006);
	RequireBigint(con, "SELECT finalize(combine(w.st, w.st)) FROM states", 1012);
	RequireBigint(con, "SELECT finalize(combine_aggr(w.st)) FROM states", 1006);
	RequireBigint(con, "SELECT finalize((CASE WHEN v > 0 THEN w END).st) FROM states, numbers LIMIT 1", 1006);
	// No call binds a list to the DOUBLE parameter, so the callback takes the list only from a state type. The text
	// of this state type holds the list in a VARIANT: it is cast to the DOUBLE of the signature, which fails
	RequireBinderError(con, "SELECT listed_const_sum(v, [0.5]) FROM numbers", "No function matches");
	RequireCastError(con, ConstSumFromText("listed_const_sum", "list_value(NULL::VARIANT, [0.5]::VARIANT)"));
	// the constant the call was written with binds
	RequireBigint(con, ConstSumFromText("listed_const_sum", "list_value(NULL::VARIANT, 0.5::VARIANT)"), 1006);
}

// No aggregate in the tree holds a constant for a TUPLE parameter.
TEST_CASE("to_aggregate_state casts a constant whose decoded STRUCT has duplicate member names",
          "[api][aggregate_function]") {
	DuckDB db(nullptr);
	Connection con(db);
	RegisterConstSum<ConstSumKind::PLAIN>(con, "tuple_const_sum",
	                                      {LogicalType::TUPLE({LogicalType::BIGINT, LogicalType::BIGINT})});
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE numbers AS SELECT * FROM (VALUES (1), (2), (3)) t(v)"));
	auto from_text = [](const string &constant) {
		return "SELECT finalize(to_aggregate_state(tuple_const_sum(v, row(1::BIGINT, 2::BIGINT)) EXPORT_STATE, "
		       "'tuple_const_sum', ['BIGINT', 'TUPLE(BIGINT, BIGINT)'], list_value(NULL::VARIANT, " +
		       constant + "))) FROM numbers";
	};

	// a TUPLE parameter takes the members of a STRUCT by position, and a call hands the callback the STRUCT as it is
	RequireBigint(con, "SELECT tuple_const_sum(v, row(1::BIGINT, 2::BIGINT)) FROM numbers", 9006);
	RequireBigint(con, "SELECT tuple_const_sum(v, {'x': 1, 'y': 2}) FROM numbers", 4006);
	// a VARIANT keeps that type
	RequireBigint(con, from_text("{'x': 1, 'y': 2}::VARIANT"), 4006);
	// An object with the keys a and A decodes to a STRUCT with duplicate member names, which the parameter would take
	// by position as well. No call has an argument of that type, so it is cast and the callback is handed no STRUCT
	REQUIRE_NO_FAIL(con.Query("SET VARIABLE colliding = (SELECT variant_group_object(k, x::VARIANT) "
	                          "FROM (VALUES ('a', 1), ('A', 2)) t(k, x))"));
	RequireBigint(con, from_text("getvariable('colliding')"), 9006);
}

// No aggregate in the tree that has a state type has both a templated parameter and a bind callback.
TEST_CASE("to_aggregate_state keeps a constant only where a call deduces the parameter types of the signature",
          "[api][aggregate_function]") {
	DuckDB db(nullptr);
	Connection con(db);
	RegisterConstSum<ConstSumKind::TEMPLATED>(con, "templated_const_sum",
	                                          {LogicalType::TEMPLATE("T"), LogicalType::TEMPLATE("T")});
	RegisterConstSum<ConstSumKind::STRICT_TEMPLATED>(con, "strict_templated_const_sum",
	                                                 {LogicalType::TEMPLATE("T"), LogicalType::TEMPLATE("T")});
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE numbers AS SELECT * FROM (VALUES (1), (2), (3)) t(v)"));
	// finalizes the state of templated_const_sum over the values 1, 2 and 3 as the state of the given signature with
	// the given constants
	auto from_text = [](const string &signature, const string &constants) {
		return "SELECT finalize(to_aggregate_state(templated_const_sum(v, 0.5, 1.5) EXPORT_STATE, "
		       "'templated_const_sum', " +
		       signature + ", list_value(NULL::VARIANT, " + constants + "))) FROM numbers";
	};

	// a call deduces T from its constants and hands them to the callback as they are: under T where they are of one
	// type, and the DECIMAL beside a DOUBLE under another type than the DOUBLE it deduces
	RequireBigint(con, "SELECT templated_const_sum(v, 0.5, 1.5) FROM numbers", 1006);
	RequireBigint(con, "SELECT templated_const_sum(v, 0.5::DOUBLE, 1.5::DOUBLE) FROM numbers", 2006);
	RequireBigint(con, "SELECT templated_const_sum(v, 0.5, 1.5::DOUBLE) FROM numbers", 8006);
	// VARIANTs keep their types where the call with them deduces the T of the signature
	const string decimals = "['BIGINT', 'DECIMAL(2,1)', 'DECIMAL(2,1)']";
	const string doubles = "['BIGINT', 'DOUBLE', 'DOUBLE']";
	RequireBigint(con, from_text(decimals, "0.5::VARIANT, 1.5::VARIANT"), 1006);
	RequireBigint(con, from_text(doubles, "0.5::DOUBLE::VARIANT, 1.5::DOUBLE::VARIANT"), 2006);
	RequireBigint(con, from_text(doubles, "0.5::VARIANT, 1.5::DOUBLE::VARIANT"), 8006);
	// The call with two DECIMAL constants selects the overload of the signature and deduces another T than its DOUBLE:
	// the callback is not handed a DECIMAL for a DOUBLE argument, the constants are cast to the signature. This is the
	// half of the agreement test that compares the parameter types - the overload is the same in both selections
	RequireBigint(con, from_text(doubles, "0.5::VARIANT, 1.5::VARIANT"), 2006);
	RequireBigint(con, from_text(decimals, "0.5::DOUBLE::VARIANT, 1.5::DOUBLE::VARIANT"), 1006);
	RequireBigint(con, from_text(decimals, "0.5::VARIANT, 1.5::DOUBLE::VARIANT"), 1006);
	// A VARIANT of the type of the signature is the argument of the signature, not a literal. The call deduces
	// TINYINT from the literal 1 beside a TINYINT, and INTEGER from two literals
	const string tinyints = "['BIGINT', 'TINYINT', 'TINYINT']";
	RequireBigint(con, "SELECT templated_const_sum(v, 1, 2::TINYINT) FROM numbers", 8006);
	RequireBigint(con, from_text(tinyints, "1::VARIANT, 2::TINYINT::VARIANT"), 8006);

	// Two DECIMAL constants of one template have a common type only within the decimal width limit, so the limit of
	// the session decides whether the call with them binds. The limit the function binder carries is another one when
	// a deserialized expression is rebound, and the constants have to be taken the way the bind took them
	REQUIRE_NO_FAIL(con.Query("SET VARIABLE wide = [get_type(NULL::BIGINT), get_type(NULL::DECIMAL(80,40)), "
	                          "get_type(NULL::DECIMAL(80,40))]"));
	const string wide = "SELECT finalize(to_aggregate_state(v, 'templated_const_sum', getvariable('wide'), "
	                    "list_value(NULL::VARIANT, 0.5::DECIMAL(40,40)::VARIANT, 1::DECIMAL(40,0)::VARIANT))) "
	                    "FROM numbers WHERE v = 1";
	const string strict_wide = StringUtil::Replace(wide, "templated_const_sum", "strict_templated_const_sum");
	REQUIRE_NO_FAIL(con.Query("SET max_decimal_width = 80"));
	// the call binds with T = DECIMAL(80,40), which the DECIMAL(40,40) it hands over is not
	RequireBigint(con, "SELECT templated_const_sum(v, 0.5::DECIMAL(40,40), 1::DECIMAL(40,0)) FROM numbers", 8006);
	REQUIRE_NO_FAIL(con.Query("SET max_decimal_width = 40"));
	// the call does not bind at that limit
	REQUIRE_FAIL(con.Query("SELECT templated_const_sum(v, 0.5::DECIMAL(40,40), 1::DECIMAL(40,0)) FROM numbers"));
	for (auto verify_serializer : {"false", "true"}) {
		REQUIRE_NO_FAIL(con.Query(string("SET debug_verify_serializer = ") + verify_serializer));
		REQUIRE_NO_FAIL(con.Query("SET max_decimal_width = 80"));
		RequireBigint(con, wide, 8001);
		// the constants are cast to the DECIMAL(80,40) of the signature, as the callback reports. The rebind of the
		// deserialized expression takes them the same way: a callback raising for the DECIMAL(40,40) is not handed it
		REQUIRE_NO_FAIL(con.Query("SET max_decimal_width = 40"));
		RequireBigint(con, wide, 1001);
		RequireBigint(con, strict_wide, 1001);
	}
	REQUIRE_NO_FAIL(con.Query("SET debug_verify_serializer = false"));
}

// No aggregate in the tree has an overload of a template beside the overload of a state type that holds a constant.
TEST_CASE("to_aggregate_state keeps a constant only where a call selects the overload of the signature",
          "[api][aggregate_function]") {
	DuckDB db(nullptr);
	Connection con(db);
	AggregateFunctionSet functions(Identifier("overloaded_const_sum"));
	functions.AddFunction(
	    ConstSumFunction<ConstSumKind::STRICT>("overloaded_const_sum", {LogicalType::BIGINT, LogicalType::BIGINT}));
	functions.AddFunction(ConstSumFunction<ConstSumKind::TEMPLATED>(
	    "overloaded_const_sum", {LogicalType::TEMPLATE("T"), LogicalType::TEMPLATE("T")}));
	RegisterConstSum(con, std::move(functions));
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE numbers AS SELECT * FROM (VALUES (1), (2), (3)) t(v)"));
	auto from_text = [](const string &constants) {
		return "SELECT finalize(to_aggregate_state(overloaded_const_sum(v, 1::BIGINT, 2::BIGINT) EXPORT_STATE, "
		       "'overloaded_const_sum', ['BIGINT', 'BIGINT', 'BIGINT'], list_value(NULL::VARIANT, " +
		       constants + "))) FROM numbers";
	};

	// two BIGINT constants select the overload of two BIGINT parameters
	RequireBigint(con, "SELECT overloaded_const_sum(v, 1::BIGINT, 2::BIGINT) FROM numbers", 9006);
	RequireBigint(con, from_text("1::BIGINT::VARIANT, 2::BIGINT::VARIANT"), 9006);
	// A BOOLEAN casts implicitly to no BIGINT parameter, and has BIGINT as the common type with one. The call with it
	// selects the template and deduces BIGINT for it: the parameter types of the signature, in another overload
	RequireBigint(con, "SELECT overloaded_const_sum(v, true, 2::BIGINT) FROM numbers", 8006);
	// the strict bind callback of the overload of the signature is not handed the BOOLEAN: it is cast to the BIGINT
	RequireBigint(con, from_text("true::VARIANT, 2::BIGINT::VARIANT"), 9006);
}

// No aggregate in the tree has an overload with a template inside a named STRUCT parameter.
TEST_CASE("to_aggregate_state casts a constant whose call raises in template inference", "[api][aggregate_function]") {
	DuckDB db(nullptr);
	Connection con(db);
	AggregateFunctionSet functions(Identifier("inferred_const_sum"));
	functions.AddFunction(ConstSumFunction<ConstSumKind::STRICT>("inferred_const_sum", {LogicalType::VARCHAR}));
	functions.AddFunction(ConstSumFunction<ConstSumKind::TEMPLATED>(
	    "inferred_const_sum", {LogicalType::STRUCT({{"a", LogicalType::TEMPLATE("T")}})}));
	RegisterConstSum(con, std::move(functions));
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE numbers AS SELECT * FROM (VALUES (1), (2), (3)) t(v)"));
	auto from_text = [](const string &constant) {
		return "SELECT finalize(to_aggregate_state(inferred_const_sum(v, 'x'::VARCHAR) EXPORT_STATE, "
		       "'inferred_const_sum', ['BIGINT', 'VARCHAR'], list_value(NULL::VARIANT, " +
		       constant + "))) FROM numbers";
	};

	RequireBigint(con, "SELECT inferred_const_sum(v, 'x'::VARCHAR) FROM numbers", 3006);
	RequireBigint(con, from_text("'x'::VARCHAR::VARIANT"), 3006);
	// a call with a STRUCT constant reaches the template of the second overload, which is not implemented
	auto result = con.Query("SELECT inferred_const_sum(v, {'a': 1}) FROM numbers");
	REQUIRE_FAIL(result);
	REQUIRE(result->GetErrorType() == ExceptionType::NOT_IMPLEMENTED);
	// such a call does not bind, so the STRUCT is cast to the VARCHAR of the signature
	RequireBigint(con, from_text("{'a': 1}::VARIANT"), 3006);
}
