#include "catch.hpp"
#include "test_helpers.hpp"
#include "duckdb/common/vector_operations/unary_executor.hpp"
#include "duckdb/execution/expression_executor.hpp"
#include "duckdb/execution/operator/join/join_filter_pushdown.hpp"
#include "duckdb/optimizer/join_filter_pushdown_optimizer.hpp"
#include "duckdb/function/scalar/compressed_materialization_utils.hpp"
#include "duckdb/planner/expression/bound_cast_expression.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"
#include "duckdb/planner/operator/logical_aggregate.hpp"
#include "duckdb/planner/operator/logical_comparison_join.hpp"
#include "duckdb/planner/operator/logical_cteref.hpp"
#include "duckdb/planner/operator/logical_dummy_scan.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/operator/logical_projection.hpp"
#include "duckdb/planner/operator/logical_secure_view.hpp"

using namespace duckdb;

namespace {

struct RuntimeFilterCastData : public BoundCastData {
	explicit RuntimeFilterCastData(int64_t offset_p) : offset(offset_p) {
	}

	int64_t offset;

	unique_ptr<BoundCastData> Copy() const override {
		return make_uniq<RuntimeFilterCastData>(offset);
	}
};

bool RuntimeFilterOffsetCast(Vector &source, Vector &result, idx_t count, CastParameters &parameters) {
	auto offset = parameters.cast_data->Cast<RuntimeFilterCastData>().offset;
	UnaryExecutor::Execute<int32_t, int64_t>(source, result, count,
	                                         [offset](int32_t value) { return int64_t(value) + offset; });
	return true;
}

struct RuntimeFilterTargetState {
	idx_t calls = 0;
	bool supported = true;
};

struct RuntimeFilterTargetData : public TableFunctionData {
	explicit RuntimeFilterTargetData(shared_ptr<RuntimeFilterTargetState> state_p) : state(std::move(state_p)) {
	}

	shared_ptr<RuntimeFilterTargetState> state;
};

unique_ptr<LogicalGet> CreateRuntimeFilterTargetScan(idx_t index, shared_ptr<RuntimeFilterTargetState> state) {
	TableFunction function("runtime_filter_target", {}, nullptr);
	function.filter_pushdown = true;
	function.supports_pushdown_type = [](const FunctionData &bind_data, idx_t) {
		auto &state = *bind_data.Cast<RuntimeFilterTargetData>().state;
		state.calls++;
		return state.supported;
	};
	auto result = make_uniq<LogicalGet>(TableIndex(index), BoundTableFunction(function),
	                                    make_uniq<RuntimeFilterTargetData>(std::move(state)),
	                                    vector<LogicalType> {LogicalType::INTEGER}, vector<Identifier> {"k"});
	result->AddColumnId(0);
	return result;
}

unique_ptr<Expression> RuntimeFilterKey(ColumnBinding binding) {
	return make_uniq<BoundColumnRefExpression>(LogicalType::INTEGER, binding);
}

unique_ptr<LogicalAggregate> CreateRuntimeFilterGroup(idx_t index, unique_ptr<LogicalOperator> child) {
	auto result =
	    make_uniq<LogicalAggregate>(TableIndex(index), TableIndex(index + 1000), vector<unique_ptr<Expression>> {});
	result->groups.push_back(RuntimeFilterKey(child->GetColumnBindings()[0]));
	result->children.push_back(std::move(child));
	return result;
}

bool LegacyRuntimeFilterTargets(LogicalAggregate &aggregate, bool cross_secure_views = false) {
	JoinFilterPushdownBinding column;
	if (!column.Pushdown(*aggregate.groups[0])) {
		return false;
	}
	vector<JoinFilterPushdownBinding> columns;
	columns.push_back(std::move(column));
	vector<PushdownFilterTarget> targets;
	JoinFilterPushdownOptimizer::GetPushdownFilterTargets(*aggregate.children[0], columns, targets,
	                                                      EqualityPropagation::ENABLED, cross_secure_views);
	return !targets.empty();
}

unique_ptr<LogicalComparisonJoin> CreateRuntimeFilterEquality(unique_ptr<LogicalOperator> left,
                                                              unique_ptr<LogicalOperator> right) {
	auto result = make_uniq<LogicalComparisonJoin>(JoinType::INNER);
	result->conditions.emplace_back(RuntimeFilterKey(left->GetColumnBindings()[0]),
	                                RuntimeFilterKey(right->GetColumnBindings()[0]), ExpressionType::COMPARE_EQUAL);
	result->children.push_back(std::move(left));
	result->children.push_back(std::move(right));
	return result;
}

unique_ptr<Expression> RuntimeFilterVolatileExpression() {
	ScalarFunction function("runtime_filter_volatile", {}, LogicalType::INTEGER, nullptr);
	function.SetStability(FunctionStability::VOLATILE);
	return make_uniq<BoundFunctionExpression>(BoundScalarFunction(function), vector<unique_ptr<Expression>> {},
	                                          nullptr);
}

} // namespace

TEST_CASE("Runtime filter input preserves the original bound cast", "[api][runtime_filter_input]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto reference =
	    make_uniq<BoundColumnRefExpression>(LogicalType::INTEGER, ColumnBinding(TableIndex(0), ProjectionIndex(0)));
	BoundCastInfo cast(RuntimeFilterOffsetCast, make_uniq<RuntimeFilterCastData>(7));
	cast.SetStability(FunctionStability::CONSISTENT);
	auto expression = BoundCastExpression::Create(std::move(reference), LogicalType::BIGINT, std::move(cast));
	JoinFilterPushdownBinding binding;
	REQUIRE(binding.Pushdown(*expression));
	auto target = binding.BindTarget(LogicalType::INTEGER);
	REQUIRE(target);
	auto &column = *target;
	REQUIRE(RuntimeFilterCastUtil::RequiresRuntimeFilterExpressionReconstruction(column, LogicalType::BIGINT));
	REQUIRE_FALSE(RuntimeFilterCastUtil::PreservesStorageOrdering(column));
	REQUIRE(RuntimeFilterCastUtil::RuntimeFilterUsesTryCast(column));
	bool preserves_cast_errors;
	auto input = RuntimeFilterCastUtil::CreateRuntimeFilterInputExpression(*con.context, column, preserves_cast_errors);
	REQUIRE(preserves_cast_errors);
	BoundConstantExpression value(Value::INTEGER(10));
	ExpressionFilter::ReplaceExpressionRecursive(input, value);
	REQUIRE(ExpressionExecutor::EvaluateScalar(*con.context, *input) == Value::BIGINT(17));
}

TEST_CASE("Runtime filters bind only complete compression round trips", "[api][runtime_filter_input]") {
	auto column_ref = [](LogicalType type, idx_t table) -> unique_ptr<Expression> {
		return make_uniq<BoundColumnRefExpression>(type, ColumnBinding(TableIndex(table), ProjectionIndex(0)));
	};
	auto codec = [](const ScalarFunction &function, unique_ptr<Expression> input,
	                int32_t minimum) -> unique_ptr<Expression> {
		BoundScalarFunction bound(function);
		vector<unique_ptr<Expression>> args;
		args.push_back(std::move(input));
		if (bound.GetArguments().size() == 2) {
			args.push_back(make_uniq<BoundConstantExpression>(Value::INTEGER(minimum)));
		}
		return make_uniq<BoundFunctionExpression>(std::move(bound), std::move(args), nullptr);
	};
	for (bool string_key : {false, true}) {
		CAPTURE(string_key);
		auto type = string_key ? LogicalType::VARCHAR : LogicalType::INTEGER;
		auto width = LogicalType::USMALLINT;
		auto compress =
		    string_key ? CMStringCompressFun::GetFunction(width) : CMIntegralCompressFun::GetFunction(type, width);
		auto decompress =
		    string_key ? CMStringDecompressFun::GetFunction(width) : CMIntegralDecompressFun::GetFunction(width, type);
		auto encoded = codec(compress, column_ref(type, 1), 100000);
		auto decoded = codec(decompress, column_ref(width, 2), 100000);
		JoinFilterPushdownBinding binding;
		REQUIRE(binding.Pushdown(*decoded));
		REQUIRE_FALSE(binding.BindTarget(width));
		auto alias = column_ref(width, 3);
		REQUIRE(binding.Pushdown(*alias));
		if (!string_key) {
			auto different_offset = binding.Copy();
			REQUIRE(different_offset.Pushdown(*codec(compress, column_ref(type, 1), 99999)));
			REQUIRE_FALSE(different_offset.BindTarget(type));
		}
		auto other_width = LogicalType::UTINYINT;
		auto other = string_key ? CMStringCompressFun::GetFunction(other_width)
		                        : CMIntegralCompressFun::GetFunction(type, other_width);
		REQUIRE_FALSE(binding.Pushdown(*codec(other, column_ref(type, 1), 100000)));
		REQUIRE(binding.Pushdown(*encoded));
		auto result = binding.BindTarget(type);
		REQUIRE(result);
		REQUIRE(result->probe_column_index == ColumnBinding(TableIndex(1), ProjectionIndex(0)));
		REQUIRE(result->input_expression->GetExpressionClass() == ExpressionClass::BOUND_REF);
		REQUIRE(result->input_expression->GetReturnType() == type);

		JoinFilterPushdownBinding nested;
		REQUIRE(nested.Pushdown(*codec(decompress, encoded->Copy(), 100000)));
		result = nested.BindTarget(type);
		REQUIRE(result);
		REQUIRE(result->input_expression->GetExpressionClass() == ExpressionClass::BOUND_REF);

		JoinFilterPushdownBinding reversed;
		REQUIRE(reversed.Pushdown(*codec(compress, decoded->Copy(), 100000)));
		REQUIRE_FALSE(reversed.BindTarget(width));

		JoinFilterPushdownBinding isolated;
		REQUIRE(isolated.Pushdown(*encoded));
		REQUIRE_FALSE(isolated.BindTarget(type));
	}
}

TEST_CASE("Runtime filter target cache reuses nested aggregate answers", "[api][runtime_filter_input]") {
	for (bool supported : {false, true}) {
		for (idx_t depth : {idx_t(8), idx_t(64)}) {
			CAPTURE(supported, depth);
			auto state = make_shared_ptr<RuntimeFilterTargetState>();
			state->supported = supported;
			unique_ptr<LogicalOperator> plan = CreateRuntimeFilterTargetScan(10, state);
			vector<reference<LogicalAggregate>> groups;
			for (idx_t index = 0; index < depth; index++) {
				auto group = CreateRuntimeFilterGroup(100 + index, std::move(plan));
				groups.push_back(*group);
				plan = std::move(group);
			}
			JoinFilterTargetCache cache;
			for (auto &group : groups) {
				REQUIRE(cache.HasTargets(group.get()) == supported);
			}
			REQUIRE(state->calls == 1);
			for (idx_t index = groups.size(); index-- > 0;) {
				REQUIRE(cache.HasTargets(groups[index].get()) == supported);
			}
			REQUIRE(state->calls == 1);
			REQUIRE(LegacyRuntimeFilterTargets(groups.back().get()) == supported);
		}
	}
}

TEST_CASE("Runtime filter target cache refreshes equality targets after descendant changes",
          "[api][runtime_filter_input]") {
	auto left_state = make_shared_ptr<RuntimeFilterTargetState>();
	left_state->supported = false;
	auto right_state = make_shared_ptr<RuntimeFilterTargetState>();
	auto scan = CreateRuntimeFilterTargetScan(10, left_state);
	vector<unique_ptr<Expression>> expressions;
	expressions.push_back(RuntimeFilterKey(scan->GetColumnBindings()[0]));
	auto projection = make_uniq<LogicalProjection>(TableIndex(20), std::move(expressions));
	auto &changed = *projection;
	projection->children.push_back(std::move(scan));
	auto join = CreateRuntimeFilterEquality(std::move(projection), CreateRuntimeFilterTargetScan(30, right_state));
	auto &join_node = *join;
	auto inner = CreateRuntimeFilterGroup(40, std::move(join));
	auto &inner_group = *inner;
	auto outer = CreateRuntimeFilterGroup(50, std::move(inner));
	JoinFilterTargetCache cache;
	for (idx_t phase = 0; phase < 3; phase++) {
		CAPTURE(phase);
		if (phase == 1) {
			changed.expressions.push_back(RuntimeFilterVolatileExpression());
		} else if (phase == 2) {
			changed.expressions.pop_back();
		}
		if (phase != 0) {
			cache.Invalidate(changed);
			cache.Invalidate(join_node);
			cache.Invalidate(inner_group);
			cache.Invalidate(*outer);
		}
		const auto expected = phase != 1;
		REQUIRE(LegacyRuntimeFilterTargets(*outer) == expected);
		auto before = right_state->calls;
		REQUIRE(cache.HasTargets(*outer) == expected);
		REQUIRE(right_state->calls == before + 1);
		REQUIRE(cache.HasTargets(inner_group) == expected);
		REQUIRE(cache.HasTargets(*outer) == expected);
		REQUIRE(right_state->calls == before + 1);
	}
}

TEST_CASE("Right-side runtime filter targets cannot skip volatile or CTE inputs", "[api][runtime_filter_input]") {
	for (idx_t mode = 0; mode < 3; mode++) {
		CAPTURE(mode);
		unique_ptr<LogicalOperator> left = make_uniq<LogicalDummyScan>(TableIndex(10));
		if (mode == 1) {
			vector<unique_ptr<Expression>> expressions;
			expressions.push_back(RuntimeFilterKey(left->GetColumnBindings()[0]));
			expressions.push_back(RuntimeFilterVolatileExpression());
			auto projection = make_uniq<LogicalProjection>(TableIndex(20), std::move(expressions));
			projection->children.push_back(std::move(left));
			left = std::move(projection);
		} else if (mode == 2) {
			left = make_uniq<LogicalCTERef>(TableIndex(10), TableIndex(20), vector<LogicalType> {LogicalType::INTEGER},
			                                vector<Identifier> {"k"});
		}
		auto state = make_shared_ptr<RuntimeFilterTargetState>();
		auto group = CreateRuntimeFilterGroup(
		    40, CreateRuntimeFilterEquality(std::move(left), CreateRuntimeFilterTargetScan(30, state)));
		const auto expected = mode == 0;
		REQUIRE(LegacyRuntimeFilterTargets(*group) == expected);
		JoinFilterTargetCache cache;
		REQUIRE(cache.HasTargets(*group) == expected);
		auto calls = state->calls;
		REQUIRE(cache.HasTargets(*group) == expected);
		REQUIRE(state->calls == calls);
	}
}

TEST_CASE("Runtime filter target cache respects secure-view boundaries", "[api][runtime_filter_input]") {
	auto state = make_shared_ptr<RuntimeFilterTargetState>();
	auto group =
	    CreateRuntimeFilterGroup(20, make_uniq<LogicalSecureView>("private", CreateRuntimeFilterTargetScan(10, state)));
	JoinFilterTargetCache cache;
	REQUIRE_FALSE(LegacyRuntimeFilterTargets(*group));
	REQUIRE_FALSE(cache.HasTargets(*group));
	REQUIRE(state->calls == 0);
	REQUIRE(LegacyRuntimeFilterTargets(*group, true));
	auto calls = state->calls;
	REQUIRE_FALSE(cache.HasTargets(*group));
	REQUIRE(state->calls == calls);
}
