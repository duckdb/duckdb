#include "duckdb/planner/operator/logical_nearest_join.hpp"

#include "duckdb/common/enum_util.hpp"
#include "duckdb/common/operator/multiply.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/joinside.hpp"

namespace duckdb {

LogicalNearestJoin::LogicalNearestJoin(JoinType join_type)
    : LogicalJoin(join_type, LogicalOperatorType::LOGICAL_NEAREST_JOIN) {
}

LogicalNearestJoin::LogicalNearestJoin(JoinType join_type, unique_ptr<Expression> ranking, idx_t nearest_count,
                                       OrderType order_type, bool approx)
    : LogicalJoin(join_type, LogicalOperatorType::LOGICAL_NEAREST_JOIN), nearest_count(nearest_count),
      order_type(order_type), approx(approx) {
	D_ASSERT(join_type == JoinType::INNER || join_type == JoinType::LEFT);
	expressions.push_back(std::move(ranking));
}

ColumnBinding LogicalNearestJoin::GetRankingBinding() const {
	D_ASSERT(OutputsRanking());
	return ColumnBinding(ranking_index, ProjectionIndex(0));
}

vector<ColumnBinding> LogicalNearestJoin::GetColumnBindings() {
	auto result = LogicalJoin::GetColumnBindings();
	if (OutputsRanking()) {
		result.push_back(GetRankingBinding());
	}
	return result;
}

vector<TableIndex> LogicalNearestJoin::GetTableIndex() const {
	vector<TableIndex> result;
	if (OutputsRanking()) {
		result.push_back(ranking_index);
	}
	return result;
}

void LogicalNearestJoin::ResolveTypes() {
	LogicalJoin::ResolveTypes();
	if (OutputsRanking()) {
		types.push_back(GetRanking().GetReturnType());
	}
}

const Expression &LogicalNearestJoin::GetRanking() const {
	D_ASSERT(expressions.size() % 2 == 1);
	return *expressions[0];
}

unique_ptr<Expression> &LogicalNearestJoin::GetRankingMutable() {
	D_ASSERT(expressions.size() % 2 == 1);
	return expressions[0];
}

idx_t LogicalNearestJoin::KeyCount() const {
	D_ASSERT(expressions.size() % 2 == 1);
	return expressions.size() / 2;
}

const Expression &LogicalNearestJoin::GetLeftKey(idx_t index) const {
	D_ASSERT(index < KeyCount());
	return *expressions[1 + 2 * index];
}

const Expression &LogicalNearestJoin::GetRightKey(idx_t index) const {
	D_ASSERT(index < KeyCount());
	return *expressions[2 + 2 * index];
}

void LogicalNearestJoin::AddKey(unique_ptr<Expression> left, unique_ptr<Expression> right) {
	expressions.push_back(std::move(left));
	expressions.push_back(std::move(right));
}

InsertionOrderPreservingMap<string> LogicalNearestJoin::ParamsToString() const {
	InsertionOrderPreservingMap<string> result;
	result["Join Type"] = EnumUtil::ToString(join_type);
	result["Ranking"] = StringUtil::Format(
	    "%s %s", order_type == OrderType::DESCENDING ? "BY SIMILARITY" : "BY DISTANCE", GetRanking().ToString());
	if (HasKeys()) {
		vector<string> keys;
		for (idx_t i = 0; i < KeyCount(); i++) {
			keys.push_back(
			    StringUtil::Format("%s IS NOT DISTINCT FROM %s", GetLeftKey(i).ToString(), GetRightKey(i).ToString()));
		}
		result["Keys"] = StringUtil::Join(keys, "\n");
	}
	result["Count"] = to_string(nearest_count);
	result["Mode"] = approx ? "APPROX" : "EXACT";
	if (include_null_rankings) {
		result["NULL Rankings"] = "INCLUDED";
	}
	if (OutputsRanking()) {
		result["Outputs Ranking"] = "true";
	}
	SetParamsEstimatedCardinality(result);
	return result;
}

static bool ReferencesCTE(const LogicalOperator &op) {
	if (op.type == LogicalOperatorType::LOGICAL_CTE_REF) {
		return true;
	}
	for (auto &child : op.children) {
		if (ReferencesCTE(*child)) {
			return true;
		}
	}
	return false;
}

bool LogicalNearestJoin::SupportsTarget(const LogicalOperator &target) {
	// a CTE can depend on an outer query
	return !target.HasVolatileExpressions() && !ReferencesCTE(target);
}

optional_ptr<BoundFunctionExpression> LogicalNearestJoin::TrySplitRanking(idx_t &left_argument, idx_t &right_argument) {
	auto &ranking = *GetRankingMutable();
	if (ranking.GetExpressionClass() != ExpressionClass::BOUND_FUNCTION) {
		return nullptr;
	}
	auto &function = ranking.Cast<BoundFunctionExpression>();
	unordered_set<TableIndex> left_bindings, right_bindings;
	LogicalJoin::GetTableReferences(*children[0], left_bindings);
	LogicalJoin::GetTableReferences(*children[1], right_bindings);
	optional_idx left_index, right_index;
	auto &arguments = function.GetChildren();
	for (idx_t i = 0; i < arguments.size(); i++) {
		auto side = JoinSide::GetJoinSide(*arguments[i], left_bindings, right_bindings);
		if (side == JoinSide::LEFT && !left_index.IsValid()) {
			left_index = i;
		} else if (side == JoinSide::RIGHT && !right_index.IsValid()) {
			right_index = i;
		} else if (side != JoinSide::NONE || !arguments[i]->IsFoldable()) {
			return nullptr;
		}
	}
	if (!left_index.IsValid() || !right_index.IsValid()) {
		return nullptr;
	}
	left_argument = left_index.GetIndex();
	right_argument = right_index.GetIndex();
	return function;
}

idx_t LogicalNearestJoin::GetCardinality(idx_t left_cardinality, idx_t right_cardinality) const {
	auto matches = MinValue<idx_t>(nearest_count, right_cardinality);
	if (join_type == JoinType::LEFT) {
		matches = MaxValue<idx_t>(matches, 1);
	}
	idx_t result;
	if (!TryMultiplyOperator::Operation(left_cardinality, matches, result)) {
		return NumericLimits<idx_t>::Maximum();
	}
	return result;
}

idx_t LogicalNearestJoin::EstimateCardinality(ClientContext &context) {
	if (has_estimated_cardinality) {
		return estimated_cardinality;
	}
	auto left_cardinality = children[0]->EstimateCardinality(context);
	auto right_cardinality = children[1]->EstimateCardinality(context);
	has_estimated_cardinality = true;
	estimated_cardinality = GetCardinality(left_cardinality, right_cardinality);
	return estimated_cardinality;
}

} // namespace duckdb
