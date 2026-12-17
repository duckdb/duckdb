#include "duckdb/execution/generated_column_executor.hpp"

#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/planner/generated_column_plan.hpp"

namespace duckdb {

static vector<column_t> AllGeneratedColumns(const TableCatalogEntry &table) {
	vector<column_t> result;
	for (auto &column : table.GetColumns().Logical()) {
		if (column.Generated()) {
			result.push_back(column.Oid());
		}
	}
	return result;
}

GeneratedColumnExecutor::GeneratedColumnExecutor(ClientContext &context, const TableCatalogEntry &table)
    : GeneratedColumnExecutor(context, table, AllGeneratedColumns(table)) {
}

GeneratedColumnExecutor::GeneratedColumnExecutor(ClientContext &context, const TableCatalogEntry &table_p,
                                                 const vector<column_t> &requested)
    : table(table_p), executor(context) {
	GeneratedColumnPlan plan(context, table, requested);
	order = std::move(plan.order);
	slots.resize(table.GetColumns().LogicalColumnCount(), DConstants::INVALID_INDEX);
	auto types = table.GetTypes();
	vector<bool> initialize(types.size(), false);
	for (auto &col : table.GetColumns().Physical()) {
		slots[col.Oid()] = col.StorageOid();
	}
	for (auto id : order) {
		auto expr = ExpressionIterator::PreorderReplace<BoundColumnRefExpression>(
		    std::move(plan.definitions[id]), [&](const BoundColumnRefExpression &ref) {
			    auto slot = slots[ref.Binding().column_index];
			    D_ASSERT(slot != DConstants::INVALID_INDEX);
			    return make_uniq<BoundReferenceExpression>(ref.GetReturnType(), slot);
		    });
		slots[id] = types.size();
		types.push_back(expr->GetReturnType());
		initialize.push_back(true);
		executor.AddExpression(*expr);
		expressions.push_back(std::move(expr));
	}
	values.Initialize(Allocator::Get(context), types, initialize);
}

void GeneratedColumnExecutor::Execute(DataChunk &stored) {
	Execute(stored, false);
}

void GeneratedColumnExecutor::Validate(DataChunk &stored) {
	Execute(stored, true);
}

void GeneratedColumnExecutor::Execute(DataChunk &stored, bool validate) {
	values.Reset();
	D_ASSERT(stored.ColumnCount() == table.GetColumns().PhysicalColumnCount());
	values.Reference(stored);
	values.SetChildCardinality(stored.size());
	executor.SetChunk(values);
	for (idx_t i = 0; i < order.size() && stored.size() > 0; i++) {
		try {
			executor.ExecuteExpression(i, values.data[slots[order[i]]]);
		} catch (InternalException &) {
			throw;
		} catch (std::exception &ex) {
			if (!validate) {
				throw;
			}
			auto &col = table.GetColumn(LogicalIndex(order[i]));
			ErrorData error(ex);
			throw ConstraintException("Incorrect value for generated column '%s %s AS (%s)' : %s",
			                          SQLIdentifier(col.Name()), col.Type().ToString(),
			                          col.GeneratedExpression().ToString(), error.RawMessage());
		}
	}
}

void GeneratedColumnExecutor::ReferenceGeneratedColumns(DataChunk &result, const vector<column_t> &columns) const {
	auto offset = table.GetColumns().PhysicalColumnCount();
	D_ASSERT(result.ColumnCount() >= offset + columns.size());
	for (auto id : columns) {
		auto slot = slots[id];
		D_ASSERT(slot != DConstants::INVALID_INDEX);
		result.data[offset++].Reference(values.data[slot]);
	}
}

} // namespace duckdb
