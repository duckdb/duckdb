#include "catch.hpp"
#include "test_helpers.hpp"

#include "duckdb/common/smaller_binary.hpp"
#include "duckdb/common/types/timestamp.hpp"
#include "duckdb/common/vector/vector_iterator.hpp"
#include "duckdb/common/vector/vector_writer.hpp"
#include "duckdb/function/cast/cast_function_set.hpp"
#include "duckdb/function/cast/vector_cast_helpers.hpp"
#include "duckdb/main/appender.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/main/extension_helper.hpp"
#include "duckdb/optimizer/optimizer.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/planner/expression/bound_cast_expression.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/planner/logical_operator_visitor.hpp"
#include "duckdb/planner/planner.hpp"
#include "duckdb/storage/statistics/numeric_stats.hpp"

using namespace duckdb;

namespace {

struct CastCounts {
	idx_t checked = 0;
	idx_t specialized = 0;
};

static BoundCastInfo GetDefaultCast(const LogicalType &source, const LogicalType &target) {
	CastFunctionSet function_set;
	auto input = GetCastFunctionInput::Default();
	return function_set.GetCastFunction(source, target, input);
}

static BaseStatistics CreateNumericStats(const LogicalType &type, const Value &min, const Value &max) {
	auto result = NumericStats::CreateEmpty(type);
	NumericStats::SetMin(result, min);
	NumericStats::SetMax(result, max);
	result.Set(StatsInfo::CAN_HAVE_VALID_VALUES);
	return result;
}

static unique_ptr<LogicalOperator> OptimizeQuery(Connection &connection, const string &query) {
	Parser parser(*connection.context);
	parser.ParseQuery(query);
	REQUIRE(parser.statements.size() == 1);
	Planner planner(*connection.context);
	planner.CreatePlan(std::move(parser.statements[0]));
	Optimizer optimizer(*planner.binder, *connection.context);
	return optimizer.Optimize(std::move(planner.plan));
}

static void CountExpressionCasts(const Expression &expr, CastCounts &counts) {
	if (BoundCastExpression::IsCast(expr)) {
		auto &cast = expr.Cast<BoundFunctionExpression>();
		auto checked_cast =
		    GetDefaultCast(BoundCastExpression::SourceType(cast), BoundCastExpression::TargetType(cast));
		if (BoundCastExpression::GetBoundCast(cast).Equals(checked_cast)) {
			counts.checked++;
		} else {
			counts.specialized++;
		}
	}
	ExpressionIterator::EnumerateChildren(expr, [&](const Expression &child) { CountExpressionCasts(child, counts); });
}

static CastCounts CountPlanCasts(const LogicalOperator &op) {
	CastCounts result;
	LogicalOperatorVisitor::EnumerateExpressions(
	    op, [&](const unique_ptr<Expression> *expr) { CountExpressionCasts(**expr, result); });
	for (auto &child : op.children) {
		auto child_counts = CountPlanCasts(*child);
		result.checked += child_counts.checked;
		result.specialized += child_counts.specialized;
	}
	return result;
}

static void RequireSingleCast(const LogicalOperator &op, bool specialized) {
	auto counts = CountPlanCasts(op);
	REQUIRE(counts.checked == (specialized ? 0 : 1));
	REQUIRE(counts.specialized == (specialized ? 1 : 0));
}

static optional_ptr<const BoundFunctionExpression> FindCast(const LogicalOperator &op) {
	optional_ptr<const BoundFunctionExpression> result;
	LogicalOperatorVisitor::EnumerateExpressions(op, [&](const unique_ptr<Expression> *expr) {
		ExpressionIterator::VisitExpression<BoundFunctionExpression>(
		    **expr, [&](const BoundFunctionExpression &function) {
			    if (!result && BoundCastExpression::IsCast(function)) {
				    result = function;
			    }
		    });
	});
	if (result) {
		return result;
	}
	for (auto &child : op.children) {
		result = FindCast(*child);
		if (result) {
			return result;
		}
	}
	return nullptr;
}

struct OffsetCast {
	template <class SRC, class DST>
	static DST Operation(SRC input) {
		return static_cast<DST>(input + 1);
	}
};

static bool BigintToTinyintOffsetCast(Vector &source, Vector &result, idx_t count, CastParameters &parameters) {
	return VectorCastHelpers::TemplatedCastLoop<int64_t, int8_t, OffsetCast>(source, result, count, parameters);
}

static bool TinyintToBigintOffsetCast(Vector &source, Vector &result, idx_t count, CastParameters &parameters) {
	return VectorCastHelpers::TemplatedCastLoop<int8_t, int64_t, OffsetCast>(source, result, count, parameters);
}

static unique_ptr<BaseStatistics> TinyintToBigintOffsetStatistics(CastStatisticsInput &input) {
	if (input.child_stats.GetStatsType() != StatisticsType::NUMERIC_STATS ||
	    !NumericStats::HasMinMax(input.child_stats)) {
		return nullptr;
	}
	auto result = NumericStats::CreateEmpty(input.target_type);
	result.CopyBase(input.child_stats);
	auto min = NumericStats::Min(input.child_stats).GetValue<int8_t>();
	auto max = NumericStats::Max(input.child_stats).GetValue<int8_t>();
	NumericStats::SetMin(result, Value::BIGINT(static_cast<int64_t>(min) + 1));
	NumericStats::SetMax(result, Value::BIGINT(static_cast<int64_t>(max) + 1));
	return result.ToUnique();
}

static unique_ptr<BaseStatistics> BigintToTinyintOffsetStatistics(CastStatisticsInput &input) {
	if (input.child_stats.GetStatsType() != StatisticsType::NUMERIC_STATS ||
	    !NumericStats::HasMinMax(input.child_stats)) {
		return nullptr;
	}
	auto min = BigIntValue::Get(NumericStats::Min(input.child_stats));
	auto max = BigIntValue::Get(NumericStats::Max(input.child_stats));
	if (min < -129 || max > 126) {
		return nullptr;
	}
	auto result = NumericStats::CreateEmpty(input.target_type);
	result.CopyBase(input.child_stats);
	NumericStats::SetMin(result, Value::TINYINT(static_cast<int8_t>(min + 1)));
	NumericStats::SetMax(result, Value::TINYINT(static_cast<int8_t>(max + 1)));
	return result.ToUnique();
}

static bool IntegerToAbsVarcharCast(Vector &source, Vector &result, idx_t count, CastParameters &parameters) {
	auto values = source.Values<int32_t>();
	auto writer = FlatVector::Writer<string_t>(result, count);
	for (auto entry : values) {
		if (!entry.IsValid()) {
			writer.WriteNull();
			continue;
		}
		auto text = std::to_string(std::abs(static_cast<int64_t>(entry.GetValue())));
		writer.WriteValue(string_t(text));
	}
	return true;
}

static bool BigintToPrefixedVarcharCast(Vector &source, Vector &result, idx_t count, CastParameters &parameters) {
	auto values = source.Values<int64_t>();
	auto writer = FlatVector::Writer<string_t>(result, count);
	for (auto entry : values) {
		if (!entry.IsValid()) {
			writer.WriteNull();
			continue;
		}
		auto text = "num_" + std::to_string(entry.GetValue());
		writer.WriteValue(string_t(text));
	}
	return true;
}

static bool IntegerToAbsBigintCast(Vector &source, Vector &result, idx_t count, CastParameters &parameters) {
	auto values = source.Values<int32_t>();
	auto writer = FlatVector::Writer<int64_t>(result, count);
	for (auto entry : values) {
		if (!entry.IsValid()) {
			writer.WriteNull();
			continue;
		}
		writer.WriteValue(std::abs(static_cast<int64_t>(entry.GetValue())));
	}
	return true;
}

static bool DoubleToIntegerPlusTenCast(Vector &source, Vector &result, idx_t count, CastParameters &parameters) {
	auto values = source.Values<double>();
	auto writer = FlatVector::Writer<int32_t>(result, count);
	for (auto entry : values) {
		if (!entry.IsValid()) {
			writer.WriteNull();
			continue;
		}
		writer.WriteValue(static_cast<int32_t>(entry.GetValue()) + 10);
	}
	return true;
}

// Converts INTEGER to DOUBLE, then turns its source into a dictionary over a flat copy of itself
static bool IntegerToDoubleSlicingSourceCast(Vector &source, Vector &result, idx_t count, CastParameters &parameters) {
	VectorCastHelpers::TemplatedCastLoop<int32_t, double, Cast>(source, result, count, parameters);
	// slicing a constant vector keeps it constant
	source.Flatten();
	auto sel = SelectionVector::Incremental(count);
	source.Slice(sel, count);
	return true;
}

#if DUCKDB_SMALLER_BINARY(unchecked_numeric_casts)
static constexpr bool UNCHECKED_CASTS_ENABLED = false;
#else
static constexpr bool UNCHECKED_CASTS_ENABLED = true;
#endif

} // namespace

TEST_CASE("Cast statistics only specialize proven native integer ranges", "[optimizer][cast]") {
	auto checked_cast = GetDefaultCast(LogicalType::BIGINT, LogicalType::TINYINT);
	REQUIRE(checked_cast.HasStatisticsCallback());

	auto safe_stats = CreateNumericStats(LogicalType::BIGINT, Value::BIGINT(-128), Value::BIGINT(127));
	auto safe_cast = checked_cast.Copy();
	auto propagated = safe_cast.PropagateStatistics(LogicalType::BIGINT, LogicalType::TINYINT, safe_stats);
	REQUIRE(propagated);
	REQUIRE(NumericStats::Min(*propagated) == Value::TINYINT(-128));
	REQUIRE(NumericStats::Max(*propagated) == Value::TINYINT(127));
	REQUIRE(safe_cast.Equals(checked_cast) != UNCHECKED_CASTS_ENABLED);

	auto all_null_stats = NumericStats::CreateEmpty(LogicalType::BIGINT);
	all_null_stats.Set(StatsInfo::CAN_HAVE_NULL_VALUES);
	auto all_null_cast = checked_cast.Copy();
	auto all_null_result = all_null_cast.PropagateStatistics(LogicalType::BIGINT, LogicalType::TINYINT, all_null_stats);
	REQUIRE(all_null_result);
	REQUIRE(all_null_result->CanHaveNull());
	REQUIRE(!all_null_result->CanHaveNoNull());
	REQUIRE(all_null_cast.Equals(checked_cast) != UNCHECKED_CASTS_ENABLED);

	// Re-running propagation with unsafe statistics must restore the checked implementation.
	auto unsafe_stats = CreateNumericStats(LogicalType::BIGINT, Value::BIGINT(-129), Value::BIGINT(127));
	REQUIRE(!safe_cast.PropagateStatistics(LogicalType::BIGINT, LogicalType::TINYINT, unsafe_stats));
	REQUIRE(safe_cast.Equals(checked_cast));

	auto boolean_cast = GetDefaultCast(LogicalType::INTEGER, LogicalType::BOOLEAN);
	auto boolean_stats = CreateNumericStats(LogicalType::INTEGER, Value::INTEGER(0), Value::INTEGER(1));
	auto checked_boolean_cast = boolean_cast.Copy();
	REQUIRE(!boolean_cast.PropagateStatistics(LogicalType::INTEGER, LogicalType::BOOLEAN, boolean_stats));
	REQUIRE(boolean_cast.Equals(checked_boolean_cast));

	auto hugeint_cast = GetDefaultCast(LogicalType::HUGEINT, LogicalType::TINYINT);
	REQUIRE(hugeint_cast.HasStatisticsCallback());
	auto floating_cast = GetDefaultCast(LogicalType::DOUBLE, LogicalType::TINYINT);
	REQUIRE(floating_cast.HasStatisticsCallback());

	auto copy = checked_cast.Copy();
	REQUIRE(copy.Equals(checked_cast));
	copy.SetFunction(DefaultCasts::NopCast);
	REQUIRE(!copy.HasStatisticsCallback());
	REQUIRE(!copy.Equals(checked_cast));
}

TEST_CASE("Specialized casts preserve vector encodings and validity", "[optimizer][cast]") {
	auto checked_cast = GetDefaultCast(LogicalType::BIGINT, LogicalType::TINYINT);
	auto cast = checked_cast.Copy();
	auto stats = CreateNumericStats(LogicalType::BIGINT, Value::BIGINT(-128), Value::BIGINT(127));
	REQUIRE(cast.PropagateStatistics(LogicalType::BIGINT, LogicalType::TINYINT, stats));
	REQUIRE(cast.Equals(checked_cast) != UNCHECKED_CASTS_ENABLED);

	Vector flat(LogicalType::BIGINT, 4);
	auto flat_data = FlatVector::GetDataMutable<int64_t>(flat);
	flat_data[0] = -128;
	flat_data[1] = 0;
	flat_data[2] = 42;
	flat_data[3] = 127;
	FlatVector::ValidityMutable(flat).SetInvalid(2);
	Vector flat_result(LogicalType::TINYINT, 4);
	CastParameters parameters;
	REQUIRE(cast.Cast(flat, flat_result, 4, parameters));
	REQUIRE(flat_result.GetValue(0) == Value::TINYINT(-128));
	REQUIRE(flat_result.GetValue(1) == Value::TINYINT(0));
	REQUIRE(flat_result.GetValue(2).IsNull());
	REQUIRE(flat_result.GetValue(3) == Value::TINYINT(127));

	SelectionVector selection(4);
	selection.set_index(0, 3);
	selection.set_index(1, 2);
	selection.set_index(2, 1);
	selection.set_index(3, 0);
	Vector dictionary(LogicalType::BIGINT, 4);
	dictionary.Slice(flat, selection, 4);
	Vector dictionary_result(LogicalType::TINYINT, 4);
	REQUIRE(cast.Cast(dictionary, dictionary_result, 4, parameters));
	REQUIRE(dictionary_result.GetValue(0) == Value::TINYINT(127));
	REQUIRE(dictionary_result.GetValue(1).IsNull());
	REQUIRE(dictionary_result.GetValue(2) == Value::TINYINT(0));
	REQUIRE(dictionary_result.GetValue(3) == Value::TINYINT(-128));

	Vector constant(Value::BIGINT(127), count_t(4));
	Vector constant_result(LogicalType::TINYINT, 4);
	REQUIRE(cast.Cast(constant, constant_result, 4, parameters));
	REQUIRE(constant_result.GetVectorType() == VectorType::CONSTANT_VECTOR);
	REQUIRE(constant_result.GetValue(0) == Value::TINYINT(127));
}

TEST_CASE("Optimizer specialization respects exact integer cast boundaries", "[optimizer][cast]") {
	DuckDB db;
	Connection connection(db);
	REQUIRE_NO_FAIL(connection.Query("CREATE TABLE signed_safe AS SELECT * FROM (VALUES (-128::BIGINT), (127)) t(i)"));
	REQUIRE_NO_FAIL(connection.Query("CREATE TABLE signed_low AS SELECT * FROM (VALUES (-129::BIGINT), (127)) t(i)"));
	REQUIRE_NO_FAIL(connection.Query("CREATE TABLE signed_high AS SELECT * FROM (VALUES (-128::BIGINT), (128)) t(i)"));
	REQUIRE_NO_FAIL(connection.Query("CREATE TABLE unsigned_safe AS SELECT * FROM (VALUES (0::BIGINT), (255)) t(i)"));
	REQUIRE_NO_FAIL(connection.Query("CREATE TABLE unsigned_low AS SELECT * FROM (VALUES (-1::BIGINT), (255)) t(i)"));
	REQUIRE_NO_FAIL(connection.Query("CREATE TABLE unsigned_high AS SELECT * FROM (VALUES (0::BIGINT), (256)) t(i)"));
	REQUIRE_NO_FAIL(connection.Query("CREATE TABLE boolean_values AS SELECT * FROM (VALUES (0::INTEGER), (1)) t(i)"));

	connection.BeginTransaction();
	RequireSingleCast(*OptimizeQuery(connection, "SELECT i::TINYINT FROM signed_safe"), UNCHECKED_CASTS_ENABLED);
	RequireSingleCast(*OptimizeQuery(connection, "SELECT TRY_CAST(i AS TINYINT) FROM signed_safe"),
	                  UNCHECKED_CASTS_ENABLED);
	RequireSingleCast(*OptimizeQuery(connection, "SELECT i::TINYINT FROM signed_low"), false);
	RequireSingleCast(*OptimizeQuery(connection, "SELECT i::TINYINT FROM signed_high"), false);
	RequireSingleCast(*OptimizeQuery(connection, "SELECT i::UTINYINT FROM unsigned_safe"), UNCHECKED_CASTS_ENABLED);
	RequireSingleCast(*OptimizeQuery(connection, "SELECT i::UTINYINT FROM unsigned_low"), false);
	RequireSingleCast(*OptimizeQuery(connection, "SELECT i::UTINYINT FROM unsigned_high"), false);
	RequireSingleCast(*OptimizeQuery(connection, "SELECT i::BOOLEAN FROM boolean_values"), false);
	connection.Rollback();
}

TEST_CASE("Statistics specialize casts only after a successful proof", "[optimizer][cast]") {
	DuckDB db;
	Connection connection(db);
	REQUIRE_NO_FAIL(connection.Query("CREATE TABLE safe_values AS SELECT i::BIGINT i FROM range(128) t(i)"));
	REQUIRE_NO_FAIL(connection.Query("CREATE TABLE unsafe_values AS SELECT i::BIGINT i FROM range(256) t(i)"));
	REQUIRE_NO_FAIL(connection.Query("CREATE TABLE huge_values AS SELECT i::HUGEINT i FROM range(128) t(i)"));

	connection.BeginTransaction();
	auto safe_plan = OptimizeQuery(connection, "SELECT i::TINYINT FROM safe_values");
	RequireSingleCast(*safe_plan, UNCHECKED_CASTS_ENABLED);
	auto unsafe_plan = OptimizeQuery(connection, "SELECT i::TINYINT FROM unsafe_values");
	RequireSingleCast(*unsafe_plan, false);
	RequireSingleCast(*OptimizeQuery(connection, "SELECT i::TINYINT FROM huge_values"), false);

	auto safe_cast = FindCast(*safe_plan);
	auto unsafe_cast = FindCast(*unsafe_plan);
	REQUIRE(safe_cast);
	REQUIRE(unsafe_cast);
	REQUIRE(safe_cast->Equals(*unsafe_cast) != UNCHECKED_CASTS_ENABLED);
	auto safe_copy = safe_cast->Copy();
	REQUIRE(safe_copy->Equals(*safe_cast));
	connection.Rollback();

	auto safe_result = connection.Query("SELECT min(i::TINYINT), max(i::TINYINT) FROM safe_values");
	REQUIRE_NO_FAIL(*safe_result);
	REQUIRE(CHECK_COLUMN(safe_result, 0, {0}));
	REQUIRE(CHECK_COLUMN(safe_result, 1, {127}));
	auto unsafe_result = connection.Query("SELECT count(*) FILTER (WHERE TRY_CAST(i AS TINYINT) IS NULL) "
	                                      "FROM unsafe_values");
	REQUIRE_NO_FAIL(*unsafe_result);
	REQUIRE(CHECK_COLUMN(unsafe_result, 0, {128}));
	REQUIRE_FAIL(connection.Query("SELECT sum(i::TINYINT) FROM unsafe_values"));
}

TEST_CASE("Statistics specialize the child casts of nested casts", "[optimizer][cast]") {
	DuckDB db;
	Connection connection(db);
	REQUIRE_NO_FAIL(
	    connection.Query("CREATE TABLE safe_values AS SELECT [i, i + 1]::BIGINT[] l, [i, i + 1]::BIGINT[2] a, "
	                     "{'x': i, 'y': i::VARCHAR}::STRUCT(x BIGINT, y VARCHAR) s FROM range(126) t(i)"));
	REQUIRE_NO_FAIL(
	    connection.Query("CREATE TABLE unsafe_values AS SELECT [i, i + 1]::BIGINT[] l, [i, i + 1]::BIGINT[2] "
	                     "a, {'x': i, 'y': i::VARCHAR}::STRUCT(x BIGINT, y VARCHAR) s FROM range(255) t(i)"));

	auto checked_element_cast = GetDefaultCast(LogicalType::BIGINT, LogicalType::TINYINT);
	struct NestedCastQuery {
		const char *expression;
		idx_t child_idx;
	};
	const NestedCastQuery queries[] = {{"l::TINYINT[]", 0}, {"a::TINYINT[2]", 0}, {"s::STRUCT(x TINYINT)", 0}};
	connection.BeginTransaction();
	for (auto &query : queries) {
		for (auto safe : {true, false}) {
			auto sql =
			    StringUtil::Format("SELECT %s FROM %s", query.expression, safe ? "safe_values" : "unsafe_values");
			auto plan = OptimizeQuery(connection, sql);
			auto cast = FindCast(*plan);
			REQUIRE(cast);
			auto &child_cast = BoundCastExpression::GetBoundCast(*cast).GetChildCast(query.child_idx);
			REQUIRE(child_cast.Equals(checked_element_cast) != (safe && UNCHECKED_CASTS_ENABLED));
		}
	}
	connection.Rollback();

	auto safe_result = connection.Query(
	    "SELECT max(list_max(l::TINYINT[])), max(list_max(a::TINYINT[2])), max((s::STRUCT(x TINYINT)).x) "
	    "FROM safe_values");
	REQUIRE_NO_FAIL(*safe_result);
	REQUIRE(CHECK_COLUMN(safe_result, 0, {126}));
	REQUIRE(CHECK_COLUMN(safe_result, 1, {126}));
	REQUIRE(CHECK_COLUMN(safe_result, 2, {125}));
	REQUIRE_FAIL(connection.Query("SELECT max(list_max(l::TINYINT[])) FROM unsafe_values"));
	REQUIRE_FAIL(connection.Query("SELECT max(list_max(a::TINYINT[2])) FROM unsafe_values"));
	REQUIRE_FAIL(connection.Query("SELECT max((s::STRUCT(x TINYINT)).x) FROM unsafe_values"));
}

TEST_CASE("Compressed materialization uses cast-owned proofs", "[optimizer][cast]") {
	DuckDB db;
	Connection connection(db);
	REQUIRE_NO_FAIL(connection.Query("CREATE TABLE safe_values AS SELECT i::BIGINT i FROM range(128) t(i)"));
	REQUIRE_NO_FAIL(connection.Query("CREATE TABLE huge_values AS SELECT i::HUGEINT i FROM range(128) t(i)"));

	connection.BeginTransaction();
	auto order_counts = CountPlanCasts(*OptimizeQuery(connection, "SELECT i FROM safe_values ORDER BY i"));
	REQUIRE(order_counts.specialized == (UNCHECKED_CASTS_ENABLED ? 2 : 0));
	REQUIRE(order_counts.checked == (UNCHECKED_CASTS_ENABLED ? 0 : 2));

	auto cte_counts = CountPlanCasts(*OptimizeQuery(
	    connection, "WITH cte AS MATERIALIZED (SELECT i FROM safe_values) SELECT i FROM cte ORDER BY i"));
	REQUIRE(cte_counts.specialized == (UNCHECKED_CASTS_ENABLED ? 2 : 0));
	REQUIRE(cte_counts.checked == (UNCHECKED_CASTS_ENABLED ? 0 : 2));

	auto huge_counts = CountPlanCasts(*OptimizeQuery(connection, "SELECT i FROM huge_values ORDER BY i"));
	REQUIRE(huge_counts.specialized == 0);
	REQUIRE(huge_counts.checked == 2);
	connection.Rollback();

	auto result = connection.Query("SELECT sum(i) FROM (SELECT i FROM safe_values ORDER BY i)");
	REQUIRE_NO_FAIL(*result);
	REQUIRE(CHECK_COLUMN(result, 0, {8128}));
}

#ifndef DEBUG
struct IdentityCast {
	template <class SRC, class DST>
	static DST Operation(SRC input) {
		return static_cast<DST>(input);
	}
};

static bool BigintToTinyintIdentityCast(Vector &source, Vector &result, idx_t count, CastParameters &parameters) {
	return VectorCastHelpers::TemplatedCastLoop<int64_t, int8_t, IdentityCast>(source, result, count, parameters);
}

static string ExplainPhysicalPlan(Connection &connection, const string &sql) {
	auto result = connection.Query("EXPLAIN " + sql);
	REQUIRE_NO_FAIL(*result);
	for (idx_t row = 0; row < result->RowCount(); row++) {
		if (result->Collection().GetValue(0, row).ToString() == "physical_plan") {
			return result->Collection().GetValue(1, row).ToString();
		}
	}
	FAIL("Missing physical_plan row in EXPLAIN output");
	return "";
}

static bool PlanContainsFunction(const LogicalOperator &op, const string &name) {
	bool found = false;
	LogicalOperatorVisitor::EnumerateExpressions(op, [&](const unique_ptr<Expression> *expr) {
		ExpressionIterator::VisitExpression<BoundFunctionExpression>(**expr,
		                                                             [&](const BoundFunctionExpression &function) {
			                                                             if (function.Function().GetName() == name) {
				                                                             found = true;
			                                                             }
		                                                             });
	});
	if (found) {
		return true;
	}
	for (auto &child : op.children) {
		if (PlanContainsFunction(*child, name)) {
			return true;
		}
	}
	return false;
}

TEST_CASE("Compressed materialization skips small integer aggregate casts", "[optimizer][compressed_materialization]") {
	DuckDB db;
	Connection connection(db);
	REQUIRE_NO_FAIL(connection.Query("SET threads=1"));
	REQUIRE_NO_FAIL(connection.Query("SET profiling_renderer_settings = MAP {'operator_casing': 'upper'}"));
	REQUIRE_NO_FAIL(connection.Query(
	    "CREATE TABLE t_2048 AS SELECT chr(65 + (hash(i) % 26)::INTEGER) AS s, (hash(i) % 26)::BIGINT AS k, "
	    "(hash(i) % 26)::HUGEINT AS h, (2000 + (hash(i) % 26))::INTEGER AS off, (i % 5)::BIGINT AS b, "
	    "(i % 3)::BIGINT AS c FROM range(2048) r(i)"));
	REQUIRE_NO_FAIL(connection.Query(
	    "CREATE TABLE t_2049 AS SELECT chr(65 + (hash(i) % 26)::INTEGER) AS s, (hash(i) % 26)::BIGINT AS k, "
	    "(i % 5)::BIGINT AS b, (i % 3)::BIGINT AS c FROM range(2049) r(i)"));
	REQUIRE_NO_FAIL(connection.Query("CREATE TABLE t_1000 AS SELECT (i % 10)::BIGINT AS a, (i % 5)::BIGINT AS b, "
	                                 "(i % 3)::BIGINT AS c FROM range(1000) r(i)"));

	// Perfect hashing is preserved for small VARCHAR, HUGEINT, BIGINT, and mixed group keys at the 2048 cutoff
	REQUIRE(
	    ExplainPhysicalPlan(connection, "SELECT k, count(*) FROM t_2048 GROUP BY k").find("PERFECT_HASH_GROUP_BY") !=
	    string::npos);
	REQUIRE(
	    ExplainPhysicalPlan(connection, "SELECT s, count(*) FROM t_2048 GROUP BY s").find("PERFECT_HASH_GROUP_BY") !=
	    string::npos);
	REQUIRE(
	    ExplainPhysicalPlan(connection, "SELECT h, count(*) FROM t_2048 GROUP BY h").find("PERFECT_HASH_GROUP_BY") !=
	    string::npos);
	REQUIRE(ExplainPhysicalPlan(connection, "SELECT k, s, count(*) FROM t_2048 GROUP BY k, s")
	            .find("PERFECT_HASH_GROUP_BY") != string::npos);

	connection.BeginTransaction();
	// ORDER BY still compresses small inputs
	auto small_order = CountPlanCasts(*OptimizeQuery(connection, "SELECT k FROM t_2048 ORDER BY k"));
	REQUIRE(small_order.specialized + small_order.checked > 0);

	// 8-64-bit integer GROUP BY / DISTINCT skips CAST at 2048 rows, compresses at 2049 rows
	auto small_group = CountPlanCasts(*OptimizeQuery(connection, "SELECT k, count(*) FROM t_2048 GROUP BY k"));
	REQUIRE(small_group.specialized + small_group.checked == 0);

	auto small_distinct = CountPlanCasts(*OptimizeQuery(connection, "SELECT DISTINCT k FROM t_2048"));
	REQUIRE(small_distinct.specialized + small_distinct.checked == 0);

	auto small_computed =
	    CountPlanCasts(*OptimizeQuery(connection, "SELECT k * 2, count(*) FROM t_2048 GROUP BY k * 2"));
	REQUIRE(small_computed.specialized + small_computed.checked == 0);

	// Removing a parent operator (e.g., redundant LIMIT) does not re-compress an already-propagated aggregate
	auto small_limit =
	    CountPlanCasts(*OptimizeQuery(connection, "SELECT k, count(*) FROM t_2048 GROUP BY k LIMIT 5000"));
	REQUIRE(small_limit.specialized + small_limit.checked == 0);

	// Offset-encoded integer keys (no value-preserving narrowing cast) keep function-based compression at 2048 rows
	auto offset_plan = OptimizeQuery(connection, "SELECT off, count(*) FROM t_2048 GROUP BY off");
	REQUIRE(PlanContainsFunction(*offset_plan, "__internal_compress_integral_utinyint"));

	auto large_group = CountPlanCasts(*OptimizeQuery(connection, "SELECT k, count(*) FROM t_2049 GROUP BY k"));
	REQUIRE(large_group.specialized + large_group.checked > 0);

	// HUGEINT (128-bit) still compresses at 2048 rows so it remains eligible for perfect hashing
	auto huge_group = CountPlanCasts(*OptimizeQuery(connection, "SELECT h, count(*) FROM t_2048 GROUP BY h"));
	REQUIRE(huge_group.specialized + huge_group.checked > 0);

	// Mixed key: BIGINT skips CAST while VARCHAR is still compressed via function
	auto mixed_group = CountPlanCasts(*OptimizeQuery(connection, "SELECT k, s, count(*) FROM t_2048 GROUP BY k, s"));
	REQUIRE(mixed_group.specialized + mixed_group.checked == 0);

	// Unknown input max cardinality keeps compression
	auto unknown_max = CountPlanCasts(
	    *OptimizeQuery(connection, "SELECT a, count(*) FROM (SELECT a FROM t_1000, range(a) u(x)) GROUP BY a"));
	REQUIRE(unknown_max.specialized + unknown_max.checked > 0);

	// keep ROLLUP as a single aggregate with multiple grouping sets instead of a cascade of single-set aggregates
	REQUIRE_NO_FAIL(connection.Query("SET disabled_optimizers='grouping_sets'"));

	// 1000 input rows with 4 ROLLUP grouping sets has output max cardinality 3001, but input max cardinality 1000 <=
	// 2048
	auto small_rollup =
	    CountPlanCasts(*OptimizeQuery(connection, "SELECT a, b, c, count(*) FROM t_1000 GROUP BY ROLLUP(a, b, c)"));
	REQUIRE(small_rollup.specialized + small_rollup.checked == 0);

	// 2049 input rows exceeds the 2048 threshold -> compressed
	auto large_rollup =
	    CountPlanCasts(*OptimizeQuery(connection, "SELECT k, b, c, count(*) FROM t_2049 GROUP BY ROLLUP(k, b, c)"));
	REQUIRE(large_rollup.specialized + large_rollup.checked > 0);
	connection.Rollback();

	// A value-preserving BIGINT -> TINYINT cast without a statistics callback falls back to function compression
	DuckDB custom_db;
	Connection custom_connection(custom_db);
	auto &custom_casts = DBConfig::GetConfig(*custom_connection.context).GetCastFunctions();
	custom_casts.RegisterCastFunction(LogicalType::BIGINT, LogicalType::TINYINT,
	                                  BoundCastInfo(BigintToTinyintIdentityCast));
	REQUIRE_NO_FAIL(
	    custom_connection.Query("CREATE TABLE t_2048 AS SELECT (hash(i) % 26)::BIGINT AS k FROM range(2048) r(i)"));
	custom_connection.BeginTransaction();
	auto fallback_plan = OptimizeQuery(custom_connection, "SELECT k, count(*) FROM t_2048 GROUP BY k");
	REQUIRE(PlanContainsFunction(*fallback_plan, "__internal_compress_integral_utinyint"));
	custom_connection.Rollback();
}
#endif

TEST_CASE("Custom casts without statistics callbacks are not specialized", "[optimizer][cast]") {
	DuckDB db;
	Connection connection(db);
	auto &casts = DBConfig::GetConfig(*connection.context).GetCastFunctions();
	casts.RegisterCastFunction(LogicalType::BIGINT, LogicalType::TINYINT, BoundCastInfo(BigintToTinyintOffsetCast));

	GetCastFunctionInput input(*connection.context);
	auto custom_cast = casts.GetCastFunction(LogicalType::BIGINT, LogicalType::TINYINT, input);
	REQUIRE(!custom_cast.HasStatisticsCallback());
	REQUIRE_NO_FAIL(connection.Query("CREATE TABLE custom_values AS SELECT i::BIGINT i FROM range(3) t(i)"));
	auto result = connection.Query("SELECT i::TINYINT FROM custom_values ORDER BY i");
	REQUIRE_NO_FAIL(*result);
	REQUIRE(CHECK_COLUMN(result, 0, {1, 2, 3}));

	DuckDB reverse_db;
	Connection reverse_connection(reverse_db);
	auto &reverse_casts = DBConfig::GetConfig(*reverse_connection.context).GetCastFunctions();
	reverse_casts.RegisterCastFunction(LogicalType::TINYINT, LogicalType::BIGINT,
	                                   BoundCastInfo(TinyintToBigintOffsetCast));
	REQUIRE_NO_FAIL(reverse_connection.Query("CREATE TABLE reverse_values AS SELECT i::BIGINT i FROM range(128) t(i)"));
	auto reverse_result = reverse_connection.Query("SELECT sum(i) FROM (SELECT i FROM reverse_values ORDER BY i)");
	REQUIRE_NO_FAIL(*reverse_result);
	REQUIRE(CHECK_COLUMN(reverse_result, 0, {8128}));
}

TEST_CASE("Join filters preserve registered integer casts", "[optimizer][cast]") {
	DuckDB db;
	Connection connection(db);
	auto &casts = CastFunctionSet::Get(*connection.context);
	casts.RegisterCastFunction(LogicalType::BIGINT, LogicalType::TINYINT, BoundCastInfo(BigintToTinyintOffsetCast));
	REQUIRE_NO_FAIL(
	    connection.Query("SET disabled_optimizers="
	                     "'statistics_propagation,join_order,build_side_probe_side,compressed_materialization'"));
	REQUIRE_NO_FAIL(connection.Query("CREATE TABLE probe AS SELECT 100::BIGINT k FROM range(10000)"));
	unique_ptr<QueryResult> result;
	SECTION("An intermediate cast changes the value") {
		REQUIRE_NO_FAIL(connection.Query("CREATE TABLE build AS SELECT 101::BIGINT k"));
		result = connection.Query("SELECT count(*) FROM probe p JOIN build b ON p.k::TINYINT::BIGINT=b.k");
	}
	SECTION("A direct cast would introduce an override") {
		REQUIRE_NO_FAIL(connection.Query("CREATE TABLE build AS SELECT 100::TINYINT k"));
		result = connection.Query("SELECT count(*) FROM probe p JOIN build b ON p.k::SMALLINT::TINYINT=b.k");
	}
	REQUIRE_NO_FAIL(*result);
	REQUIRE(CHECK_COLUMN(result, 0, {10000}));
}

TEST_CASE("Join statistics filters preserve registered widening casts", "[optimizer][cast]") {
	DuckDB db;
	Connection connection(db);
	REQUIRE_NO_FAIL(connection.Query("CREATE TABLE probe(a TINYINT)"));
	REQUIRE_NO_FAIL(connection.Query("INSERT INTO probe VALUES (1), (100)"));
	REQUIRE_NO_FAIL(connection.Query("CREATE TABLE build(b BIGINT)"));
	REQUIRE_NO_FAIL(connection.Query("INSERT INTO build VALUES (101), (102)"));

	BoundCastInfo custom_cast(TinyintToBigintOffsetCast);
	custom_cast.SetStatisticsCallback(TinyintToBigintOffsetStatistics);
	CastFunctionSet::Get(*connection.context)
	    .RegisterCastFunction(LogicalType::TINYINT, LogicalType::BIGINT, std::move(custom_cast));
	REQUIRE_NO_FAIL(
	    connection.Query("SET disabled_optimizers='join_order,build_side_probe_side,compressed_materialization'"));
	auto result = connection.Query("SELECT count(*) FROM probe JOIN build ON CAST(a AS BIGINT) = b");
	REQUIRE_NO_FAIL(*result);
	REQUIRE(CHECK_COLUMN(result, 0, {1}));
}

TEST_CASE("Compressed materialization uses value-preserving default casts", "[optimizer][cast]") {
	DuckDB db;
	Connection connection(db);
	auto &casts = DBConfig::GetConfig(*connection.context).GetCastFunctions();
	BoundCastInfo custom_cast(BigintToTinyintOffsetCast);
	custom_cast.SetStatisticsCallback(BigintToTinyintOffsetStatistics);
	casts.RegisterCastFunction(LogicalType::BIGINT, LogicalType::TINYINT, std::move(custom_cast));

	REQUIRE_NO_FAIL(connection.Query("CREATE TABLE custom_values AS SELECT i::BIGINT i FROM range(101) t(i)"));
	REQUIRE_NO_FAIL(connection.Query("SET debug_verify_serializer=true"));
	auto explicit_cast = connection.Query("SELECT sum(i::TINYINT) FROM custom_values");
	REQUIRE_NO_FAIL(*explicit_cast);
	REQUIRE(CHECK_COLUMN(explicit_cast, 0, {5151}));

	auto materialized = connection.Query("SELECT sum(i) FROM (SELECT i FROM custom_values ORDER BY i)");
	REQUIRE_NO_FAIL(*materialized);
	REQUIRE(CHECK_COLUMN(materialized, 0, {5050}));

	REQUIRE_NO_FAIL(connection.Query("SET storage_compatibility_version='v1.5.2'"));
	auto legacy_explicit_cast = connection.Query("SELECT sum(i::TINYINT) FROM custom_values");
	REQUIRE_NO_FAIL(*legacy_explicit_cast);
	REQUIRE(CHECK_COLUMN(legacy_explicit_cast, 0, {5151}));
	auto legacy_materialized = connection.Query("SELECT sum(i) FROM (SELECT i FROM custom_values ORDER BY i)");
	REQUIRE_NO_FAIL(*legacy_materialized);
	REQUIRE(CHECK_COLUMN(legacy_materialized, 0, {5050}));
}

TEST_CASE("Equality comparisons keep registered casts to VARCHAR", "[optimizer][cast]") {
	DuckDB db;
	Connection connection(db);
	auto &casts = CastFunctionSet::Get(*connection.context);
	casts.RegisterCastFunction(LogicalType::INTEGER, LogicalType::VARCHAR, BoundCastInfo(IntegerToAbsVarcharCast));
	casts.RegisterCastFunction(LogicalType::BIGINT, LogicalType::VARCHAR, BoundCastInfo(BigintToPrefixedVarcharCast));
	REQUIRE_NO_FAIL(connection.Query("CREATE TABLE ints AS SELECT * FROM (VALUES (-7), (7), (3), (NULL)) t(i)"));
	REQUIRE_NO_FAIL(connection.Query("CREATE TABLE bigints AS SELECT i::BIGINT i FROM ints"));

	auto check_count = [&](const string &query, int64_t expected) {
		auto result = connection.Query(query);
		REQUIRE_NO_FAIL(*result);
		REQUIRE(CHECK_COLUMN(result, 0, {expected}));
	};
	// the registered cast maps both -7 and 7 to '7'
	check_count("SELECT count(*) FROM ints WHERE i::VARCHAR = '7'", 2);
	check_count("SELECT count(*) FROM ints WHERE i::VARCHAR <> '7'", 1);
	check_count("SELECT count(*) FROM ints WHERE i::VARCHAR IS NOT DISTINCT FROM '7'", 2);
	check_count("SELECT count(*) FROM ints WHERE i::VARCHAR IN ('7', '3')", 3);
	// 'num_7' does not cast to BIGINT, but the registered cast produces it
	check_count("SELECT count(*) FROM bigints WHERE i::VARCHAR = 'num_7'", 1);
	check_count("SELECT count(*) FROM bigints WHERE i::VARCHAR <> 'num_7'", 2);
	check_count("SELECT count(*) FROM bigints WHERE i::VARCHAR IS DISTINCT FROM 'num_7'", 3);
	check_count("SELECT count(*) FROM bigints WHERE i::VARCHAR IN ('num_7', 'num_-7')", 2);
}

TEST_CASE("Comparisons keep registered widening integer casts", "[optimizer][cast]") {
	DuckDB db;
	Connection connection(db);
	auto &casts = CastFunctionSet::Get(*connection.context);
	casts.RegisterCastFunction(LogicalType::INTEGER, LogicalType::BIGINT, BoundCastInfo(IntegerToAbsBigintCast));
	REQUIRE_NO_FAIL(connection.Query("CREATE TABLE ints AS SELECT * FROM (VALUES (-7), (7), (3), (NULL)) t(i)"));

	auto check_count = [&](const string &query, int64_t expected) {
		auto result = connection.Query(query);
		REQUIRE_NO_FAIL(*result);
		REQUIRE(CHECK_COLUMN(result, 0, {expected}));
	};
	// the registered cast maps both -7 and 7 to 7
	check_count("SELECT count(*) FROM ints WHERE i::BIGINT = 7", 2);
	check_count("SELECT count(*) FROM ints WHERE i::BIGINT <> 7", 1);
	check_count("SELECT count(*) FROM ints WHERE i::BIGINT IS NOT DISTINCT FROM 7", 2);
	check_count("SELECT count(*) FROM ints WHERE i::BIGINT < 5", 1);
	check_count("SELECT count(*) FROM ints WHERE i::BIGINT IN (7, 3)", 3);
}

TEST_CASE("Comparisons keep casts when the reverse cast is registered", "[optimizer][cast]") {
	DuckDB db;
	Connection connection(db);
	auto &casts = CastFunctionSet::Get(*connection.context);
	casts.RegisterCastFunction(LogicalType::BIGINT, LogicalType::TINYINT, BoundCastInfo(BigintToTinyintOffsetCast));
	casts.RegisterCastFunction(LogicalType::DOUBLE, LogicalType::INTEGER, BoundCastInfo(DoubleToIntegerPlusTenCast));
	REQUIRE_NO_FAIL(connection.Query("CREATE TABLE tiny AS SELECT * FROM (VALUES (1::TINYINT), (5::TINYINT), "
	                                 "(10::TINYINT), (NULL::TINYINT)) t(i)"));
	REQUIRE_NO_FAIL(connection.Query("CREATE TABLE ints AS SELECT * FROM (VALUES (1), (5), (10), (NULL)) t(i)"));

	auto check_count = [&](const string &query, int64_t expected) {
		auto result = connection.Query(query);
		REQUIRE_NO_FAIL(*result);
		REQUIRE(CHECK_COLUMN(result, 0, {expected}));
	};
	// without skipping on reverse registered casts, 5::BIGINT casts to 6::TINYINT and 5.4::DOUBLE casts to 15::INTEGER
	check_count("SELECT count(*) FROM tiny WHERE i::BIGINT < 5", 1);
	check_count("SELECT count(*) FROM tiny WHERE i::BIGINT <= 5", 2);
	check_count("SELECT count(*) FROM tiny WHERE i::BIGINT > 5", 1);
	check_count("SELECT count(*) FROM tiny WHERE i::BIGINT >= 5", 2);
	check_count("SELECT count(*) FROM ints WHERE i::DOUBLE < 5.4", 2);
	check_count("SELECT count(*) FROM ints WHERE i::DOUBLE <= 5.4", 2);
	check_count("SELECT count(*) FROM ints WHERE i::DOUBLE > 5.4", 1);
	check_count("SELECT count(*) FROM ints WHERE i::DOUBLE >= 5.4", 1);
}

TEST_CASE("Cast expression index scan respects registered casts", "[optimizer][cast]") {
	DuckDB db;
	Connection connection(db);
	auto &casts = CastFunctionSet::Get(*connection.context);
	casts.RegisterCastFunction(LogicalType::INTEGER, LogicalType::BIGINT, BoundCastInfo(IntegerToAbsBigintCast));
	REQUIRE_NO_FAIL(connection.Query("CREATE TABLE ints AS SELECT (i - 5000)::INTEGER AS i FROM range(0, 10000) t(i)"));
	REQUIRE_NO_FAIL(connection.Query("CREATE INDEX idx ON ints ((i::BIGINT))"));

	auto check_count = [&](const string &query, int64_t expected) {
		auto result = connection.Query(query);
		REQUIRE_NO_FAIL(*result);
		REQUIRE(CHECK_COLUMN(result, 0, {expected}));
	};
	// the index stores abs(i), so raw predicates on negative values must not rewrite into key space
	check_count("SELECT count(*) FROM ints WHERE i = -7", 1);
	check_count("SELECT count(*) FROM ints WHERE i >= -7 AND i <= -5", 3);
	// exact key predicates still match the cast expression directly
	check_count("SELECT count(*) FROM ints WHERE i::BIGINT = 7", 2);
}

TEST_CASE("MATCH_RECOGNIZE reads each row through a registered cast that replaces its source", "[optimizer][cast]") {
	DuckDB db;
	Connection connection(db);
	// fsum takes a DOUBLE, so each INTEGER row a DEFINE folds goes through the registered cast
	CastFunctionSet::Get(*connection.context)
	    .RegisterCastFunction(LogicalType::INTEGER, LogicalType::DOUBLE,
	                          BoundCastInfo(IntegerToDoubleSlicingSourceCast), 1);
	// the running sums 1, 3, 6, 10 and 15 equal i * (i + 1) / 2, so all five rows form one match
	auto result =
	    connection.Query("SELECT count(*) FROM (SELECT i::INTEGER AS i FROM range(1, 6) t(i)) MATCH_RECOGNIZE "
	                     "(ORDER BY i ALL ROWS PER MATCH PATTERN (A+) DEFINE A AS fsum(A.i) = (i * (i + 1)) // 2)");
	REQUIRE_NO_FAIL(*result);
	REQUIRE(CHECK_COLUMN(result, 0, {5}));
}

TEST_CASE("Parquet Bloom filters keep registered casts to VARCHAR", "[optimizer][cast][parquet]") {
	DuckDB db;
	if (ExtensionHelper::LoadExtension(db, "parquet") != ExtensionLoadResult::LOADED_EXTENSION) {
		SKIP_TEST("require parquet");
	}
	Connection connection(db);
	auto int_path = TestCreatePath("bloom_registered_cast_int.parquet");
	auto bigint_path = TestCreatePath("bloom_registered_cast_bigint.parquet");
	auto varchar_path = TestCreatePath("bloom_registered_cast_varchar.parquet");
	// only negative values are stored, so a Bloom filter probe for the positive value finds nothing
	REQUIRE_NO_FAIL(connection.Query("COPY (SELECT (-1 - i % 32)::INTEGER AS i FROM range(4096) t(i)) TO '" + int_path +
	                                 "' (FORMAT parquet, ROW_GROUP_SIZE 2048)"));
	REQUIRE_NO_FAIL(connection.Query("COPY (SELECT (-1 - i % 32)::BIGINT AS i FROM range(4096) t(i)) TO '" +
	                                 bigint_path + "' (FORMAT parquet, ROW_GROUP_SIZE 2048)"));
	REQUIRE_NO_FAIL(connection.Query("COPY (SELECT 'x' || (i % 32) AS i FROM range(4096) t(i)) TO '" + varchar_path +
	                                 "' (FORMAT parquet, ROW_GROUP_SIZE 2048)"));

	auto &casts = CastFunctionSet::Get(*connection.context);
	casts.RegisterCastFunction(LogicalType::INTEGER, LogicalType::VARCHAR, BoundCastInfo(IntegerToAbsVarcharCast));
	casts.RegisterCastFunction(LogicalType::BIGINT, LogicalType::VARCHAR, BoundCastInfo(BigintToPrefixedVarcharCast));
	casts.RegisterCastFunction(LogicalType::INTEGER, LogicalType::BIGINT, BoundCastInfo(IntegerToAbsBigintCast));

	auto check_count = [&](const string &query, int64_t expected) {
		auto result = connection.Query(query);
		REQUIRE_NO_FAIL(*result);
		REQUIRE(CHECK_COLUMN(result, 0, {expected}));
	};
	check_count("SELECT count(*) FROM '" + int_path + "' WHERE i::VARCHAR = '7'", 128);
	check_count("SELECT count(*) FROM '" + int_path + "' WHERE i::VARCHAR IN ('7', '8')", 256);
	check_count("SELECT count(*) FROM '" + bigint_path + "' WHERE i::VARCHAR = 'num_-7'", 128);
	check_count("SELECT count(*) FROM '" + bigint_path + "' WHERE i::VARCHAR IN ('num_-7', 'num_-8')", 256);
	// the INTEGER file is read through the registered cast to the VARCHAR or BIGINT column type
	check_count("SELECT count(*) FROM read_parquet(['" + int_path + "', '" + varchar_path +
	                "'], union_by_name = true) WHERE i = '7'",
	            128);
	check_count("SELECT count(*) FROM read_parquet(['" + int_path + "', '" + bigint_path +
	                "'], union_by_name = true) WHERE i = 7",
	            128);
	check_count("SELECT count(*) FROM read_parquet(['" + int_path + "', '" + bigint_path +
	                "'], union_by_name = true) WHERE i > 0",
	            4096);
}

static bool TimestampToDatePlusTenCast(Vector &source, Vector &result, idx_t count, CastParameters &parameters) {
	auto values = source.Values<timestamp_t>();
	auto writer = FlatVector::Writer<date_t>(result, count);
	for (auto entry : values) {
		if (!entry.IsValid()) {
			writer.WriteNull();
			continue;
		}
		writer.WriteValue(date_t(Timestamp::GetDate(entry.GetValue()).days + 10));
	}
	return true;
}

TEST_CASE("Comparisons over a cast DATE column keep all rows when the reverse cast is registered",
          "[optimizer][cast]") {
	DuckDB db;
	Connection connection(db);
	auto &casts = CastFunctionSet::Get(*connection.context);
	casts.RegisterCastFunction(LogicalType::TIMESTAMP, LogicalType::DATE, BoundCastInfo(TimestampToDatePlusTenCast));

	REQUIRE_NO_FAIL(
	    connection.Query("CREATE TABLE dates AS SELECT unnest([DATE '1999-01-01', DATE '2000-01-01']) AS d"));

	auto result = connection.Query("SELECT count(*) FROM dates WHERE d::TIMESTAMP >= TIMESTAMP '2000-01-01'");
	REQUIRE_NO_FAIL(*result);
	CHECK(CHECK_COLUMN(result, 0, {1}));

	result = connection.Query("SELECT count(*) FROM dates WHERE d::TIMESTAMP = TIMESTAMP '2000-01-01'");
	REQUIRE_NO_FAIL(*result);
	CHECK(CHECK_COLUMN(result, 0, {1}));
}

TEST_CASE("Join on a column with a VARCHAR cast index accepts any timestamp", "[optimizer][cast]") {
	DuckDB db;
	Connection connection(db);
	REQUIRE_NO_FAIL(connection.Query("CREATE TABLE events AS SELECT (TIMESTAMP '2000-01-01' + INTERVAL (i) "
	                                 "DAY)::TIMESTAMP_MS AS ts FROM range(20000) t(i)"));
	REQUIRE_NO_FAIL(connection.Query("CREATE INDEX events_idx ON events ((ts::VARCHAR))"));
	REQUIRE_NO_FAIL(connection.Query("CREATE TABLE keys AS SELECT TIMESTAMP_MS '2000-01-05' AS ts"));
	Appender appender(connection, "keys");
	appender.AppendRow(Value::TIMESTAMPMS(timestamp_ms_t(10000000000000000)));
	appender.Close();
	auto result = connection.Query("SELECT count(*) FROM events JOIN keys USING (ts)");
	REQUIRE_NO_FAIL(*result);
	CHECK(CHECK_COLUMN(result, 0, {1}));
}
