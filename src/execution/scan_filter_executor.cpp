#include "duckdb/execution/scan_filter_executor.hpp"

#include "duckdb/planner/expression/bound_conjunction_expression.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"
#include "duckdb/planner/table_filter_set.hpp"

namespace duckdb {

ScanFilterExpression ScanFilterExpression::Bind(const TableFilterSet &filters, idx_t column_count) {
	ScanFilterExpression result;
	vector<unique_ptr<Expression>> predicates;
	for (auto entry : filters.GetMultiColumnFilters()) {
		const auto &filter = ExpressionFilter::GetExpressionFilter(*entry, "ScanFilterExpression");
		if (!ExpressionFilter::IsPruningOnlyExpression(*filter.expr)) {
			predicates.push_back(filter.CopyForScanInput(column_count));
		}
	}
	if (predicates.empty()) {
		return result;
	}
	result.expression = BoundConjunctionExpression::Create(ExpressionType::CONJUNCTION_AND, std::move(predicates));
	vector<bool> referenced(column_count, false);
	ExpressionIterator::VisitExpression<BoundReferenceExpression>(
	    *result.expression, [&](const BoundReferenceExpression &ref) { referenced[ref.Index()] = true; });
	for (auto column : ProjectionIndex::GetIndexes(column_count)) {
		if (referenced[column]) {
			result.inputs.push_back(column);
		}
	}
	return result;
}

ScanFilterExecutor::ScanFilterExecutor(Context &context, const Expression &expression)
    : executor(context, expression), output(STANDARD_VECTOR_SIZE) {
}

idx_t ScanFilterExecutor::Select(DataChunk &input, SelectionVector &selection, idx_t count) {
	D_ASSERT(count <= input.size() && input.size() <= STANDARD_VECTOR_SIZE);
	// A returned dictionary vector can keep these positions alive across the next scan.
	if (output.sel_data().use_count(std::memory_order_acquire) > 1) {
		if (spare.sel_data().use_count(std::memory_order_acquire) != 1) {
			spare.Initialize(STANDARD_VECTOR_SIZE);
		}
		std::swap(output, spare);
	}
	auto input_selection = selection.IsSet() || count < input.size() ? &selection : nullptr;
	auto selected = executor.SelectExpression(input, output, input_selection, count);
	if (selected < count) {
		selection.Initialize(output);
	}
	return selected;
}

} // namespace duckdb
