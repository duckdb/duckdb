#include "duckdb/planner/operator/logical_limit.hpp"

#include "duckdb/common/operator/add.hpp"
#include "duckdb/logging/logger.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_comparison_expression.hpp"
#include "duckdb/planner/expression/bound_conjunction_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/operator/logical_filter.hpp"
#include "duckdb/planner/operator/logical_window.hpp"

namespace duckdb {

LogicalLimit::LogicalLimit(BoundLimitNode limit_val, BoundLimitNode offset_val)
    : LogicalOperator(LogicalOperatorType::LOGICAL_LIMIT), limit_val(std::move(limit_val)),
      offset_val(std::move(offset_val)) {
}

vector<ColumnBinding> LogicalLimit::GetColumnBindings() {
	return children[0]->GetColumnBindings();
}

idx_t LogicalLimit::EstimateCardinality(ClientContext &context) {
	auto child_cardinality = children[0]->EstimateCardinality(context);
	switch (limit_val.Type()) {
	case LimitNodeType::CONSTANT_VALUE:
		if (limit_val.GetConstantValue() < child_cardinality) {
			child_cardinality = limit_val.GetConstantValue();
		}
		break;
	case LimitNodeType::CONSTANT_PERCENTAGE: {
		// GetConstantPercentage() returns the raw percentage (e.g. 50 for 50%); divide by 100 and clamp to the
		// child cardinality so the idx_t conversion cannot overflow for a large child cardinality
		auto estimate = double(child_cardinality) * limit_val.GetConstantPercentage() / 100.0;
		if (estimate < double(child_cardinality)) {
			child_cardinality = idx_t(estimate);
		}
		break;
	}
	default:
		break;
	}
	return child_cardinality;
}

optional_idx LogicalLimit::GetTotalRowsNeeded() const {
	if (limit_val.Type() != LimitNodeType::CONSTANT_VALUE) {
		return optional_idx();
	}
	if (offset_val.Type() != LimitNodeType::CONSTANT_VALUE && offset_val.Type() != LimitNodeType::UNSET) {
		return optional_idx();
	}
	idx_t total = limit_val.GetConstantValue();
	if (offset_val.Type() == LimitNodeType::CONSTANT_VALUE &&
	    !TryAddOperator::Operation(total, offset_val.GetConstantValue(), total)) {
		return optional_idx();
	}
	return optional_idx(total);
}

void LogicalLimit::WarnUnorderedOffset(ClientContext &context) {
	DUCKDB_LOG_WARNING(context,
	                   "OFFSET is applied to a query whose row order is not guaranteed - the result may "
	                   "differ between runs. This happens when the query contains order-breaking operators (e.g. "
	                   "hash joins or aggregations), reads from a source that does not preserve order, or when "
	                   "preserve_insertion_order=false. Add an ORDER BY to make the result deterministic.");
}

unique_ptr<LogicalOperator> LogicalLimit::CreatePartitionedLimit(Binder &binder, const BoundLimitNode &limit_val,
                                                                 const BoundLimitNode &offset_val,
                                                                 vector<unique_ptr<Expression>> partitions,
                                                                 vector<BoundOrderByNode> orders,
                                                                 unique_ptr<LogicalOperator> child) {
	auto child_column_count = child->GetColumnBindings().size();

	auto window_index = binder.GenerateTableIndex();
	auto window = LogicalWindow::CreateRowNumberWindow(binder, std::move(child), window_index, std::move(partitions),
	                                                   std::move(orders));

	auto filter = make_uniq<LogicalFilter>();
	auto row_num_ref = make_uniq<BoundColumnRefExpression>("limit_rownum", LogicalType::BIGINT,
	                                                       ColumnBinding(window_index, ProjectionIndex(0)));
	unique_ptr<Expression> condition = nullptr;

	if (limit_val.Type() == LimitNodeType::CONSTANT_VALUE) {
		auto last_row = limit_val.GetConstantValue();
		if (offset_val.Type() == LimitNodeType::CONSTANT_VALUE &&
		    !TryAddOperator::Operation(last_row, offset_val.GetConstantValue(), last_row)) {
			last_row = NumericLimits<idx_t>::Maximum();
		}
		last_row = MinValue<idx_t>(last_row, idx_t(NumericLimits<int64_t>::Maximum()));
		auto upper_bound = make_uniq<BoundConstantExpression>(int64_t(last_row));
		condition = BoundComparisonExpression::Create(ExpressionType::COMPARE_LESSTHANOREQUALTO, row_num_ref->Copy(),
		                                              std::move(upper_bound));
	}

	if (offset_val.Type() == LimitNodeType::CONSTANT_VALUE) {
		auto lower_bound = make_uniq<BoundConstantExpression>(int64_t(offset_val.GetConstantValue()));
		auto lower_comp = BoundComparisonExpression::Create(ExpressionType::COMPARE_GREATERTHAN, row_num_ref->Copy(),
		                                                    std::move(lower_bound));

		// Stitch together with AND if both bounds exist
		condition = condition ? make_uniq<BoundConjunctionExpression>(ExpressionType::CONJUNCTION_AND,
		                                                              std::move(lower_comp), std::move(condition))
		                      : std::move(lower_comp);
	}

	filter->expressions.push_back(std::move(condition));
	filter->children.push_back(std::move(window));
	for (idx_t i = 0; i < child_column_count; i++) {
		filter->projection_map.emplace_back(i);
	}
	return std::move(filter);
}

void LogicalLimit::ResolveTypes() {
	types = children[0]->types;
}

} // namespace duckdb
