#include "duckdb/common/types/column/column_data_collection.hpp"
#include "duckdb/execution/expression_executor.hpp"
#include "duckdb/execution/operator/scan/physical_column_data_scan.hpp"
#include "duckdb/execution/operator/scan/physical_expression_scan.hpp"
#include "duckdb/execution/physical_plan_generator.hpp"
#include "duckdb/planner/operator/logical_expression_get.hpp"

namespace duckdb {

PhysicalOperator &PhysicalPlanGenerator::CreatePlan(LogicalExpressionGet &op) {
	D_ASSERT(op.children.size() == 1);
	auto &plan = CreatePlanRecursive(*op.children[0]);

	auto &expr_scan = Make<PhysicalExpressionScan>(op.types, std::move(op.expressions), op.estimated_cardinality);
	expr_scan.children.push_back(plan);

	auto &cast_expr_scan = expr_scan.Cast<PhysicalExpressionScan>();
	if (!cast_expr_scan.IsFoldable()) {
		return expr_scan;
	}

	auto &allocator = Allocator::Get(context);
	// simple expression scan (i.e. no subqueries to evaluate and no prepared statement parameters)
	// we can evaluate all the expressions right now and turn this into a chunk collection scan
	const idx_t expr_count = cast_expr_scan.expressions.size();
	auto &chunk_scan = Make<PhysicalColumnDataScan>(op.types, PhysicalOperatorType::COLUMN_DATA_SCAN, expr_count,
	                                                make_uniq<ColumnDataCollection>(context, op.types));
	auto &cast_chunk_scan = chunk_scan.Cast<PhysicalColumnDataScan>();
	if (expr_count == 0) {
		return chunk_scan;
	}

	const idx_t chunk_capacity = MinValue<idx_t>(expr_count, STANDARD_VECTOR_SIZE);
	DataChunk chunk;
	chunk.Initialize(allocator, op.types, chunk_capacity);
	DataChunk temp_chunk;
	temp_chunk.Initialize(allocator, op.types, 1);

	ColumnDataAppendState append_state;
	cast_chunk_scan.collection->InitializeAppend(append_state);
	ExpressionExecutor executor(context);
	for (idx_t expression_idx = 0; expression_idx < expr_count; expression_idx++) {
		if (chunk.size() == chunk_capacity) {
			cast_chunk_scan.collection->Append(append_state, chunk);
			chunk.Reset();
		}
		cast_expr_scan.EvaluateExpression(executor, expression_idx, nullptr, chunk, temp_chunk);
	}
	if (chunk.size() > 0) {
		cast_chunk_scan.collection->Append(append_state, chunk);
	}
	return chunk_scan;
}

} // namespace duckdb
