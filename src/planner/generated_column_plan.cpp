#include "duckdb/planner/generated_column_plan.hpp"

#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/settings/sql.hpp"
#include "duckdb/parser/expression/positional_reference_expression.hpp"
#include "duckdb/parser/parsed_expression_iterator.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression_binder.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/operator/logical_projection.hpp"

namespace duckdb {

unique_ptr<Expression> GeneratedColumnPlan::BindDefinition(ExpressionBinder &binder, const ColumnDefinition &column) {
	auto &expression = column.GeneratedExpression();
	ParsedExpressionIterator::VisitExpression<PositionalReferenceExpression>(
	    expression, [&](const PositionalReferenceExpression &) {
		    throw BinderException(
		        "Failed to bind generated column %s because the expression contains a positional reference",
		        column.Name());
	    });
	auto result = binder.Bind(expression);
	// Macro expansion can introduce a subquery even when the stored definition has none.
	if (result->HasSubquery()) {
		throw BinderException("Failed to bind generated column %s because the expression contains a subquery",
		                      column.Name());
	}
	return result;
}

bool GeneratedColumnPlan::AppliesTo(const TableCatalogEntry &table) {
	return table.IsDuckTable() && table.HasGeneratedColumns();
}

GeneratedColumnPlan::GeneratedColumnPlan(ClientContext &context, const TableCatalogEntry &table,
                                         const vector<column_t> &requested, optional_ptr<Binder> parent) {
	auto binder = Binder::CreateBinder(context, parent, BinderType::VIEW_BINDER);
	binder->macro_binding = nullptr;
	binder->lambda_bindings = nullptr;
	table_index = binder->GenerateTableIndex();
	auto &columns = table.GetColumns();
	binder->bind_context.AddGenericBinding(table_index, table.name, columns.GetColumnIdentifiers(),
	                                       columns.GetColumnTypes());
	ExpressionBinder expression_binder(*binder, context);
	definitions.resize(columns.LogicalColumnCount());
	levels.resize(columns.LogicalColumnCount(), 0);

	// Only references surviving macro binding introduce execution dependencies.
	vector<pair<column_t, bool>> pending;
	for (auto requested_id : requested) {
		pending.emplace_back(requested_id, false);
		while (!pending.empty()) {
			context.InterruptCheck();
			auto item = pending.back();
			pending.pop_back();
			auto id = item.first;
			if (levels[id] != 0) {
				continue;
			}
			auto &column = columns.GetColumn(LogicalIndex(id));
			if (!column.Generated()) {
				continue;
			}
			if (item.second) {
				idx_t level = 1;
				ExpressionIterator::VisitExpression<BoundColumnRefExpression>(
				    *definitions[id], [&](const BoundColumnRefExpression &ref) {
					    level = MaxValue(level, levels[ref.Binding().column_index] + 1);
				    });
				levels[id] = level;
				order.push_back(id);
				continue;
			}
			if (definitions[id]) {
				throw BinderException("Circular generated column dependency: %s", column.Name());
			}
			expression_binder.target_type = column.Type();
			definitions[id] = BindDefinition(expression_binder, column);
			definitions[id]->SetAlias(column.Name());
			pending.emplace_back(id, true);
			ExpressionIterator::VisitExpression<BoundColumnRefExpression>(
			    *definitions[id], [&](const BoundColumnRefExpression &ref) {
				    D_ASSERT(ref.Binding().table_index == table_index && ref.Depth() == 0);
				    pending.emplace_back(ref.Binding().column_index.GetIndex(), false);
			    });
		}
	}
}

vector<ColumnBinding> GeneratedColumnPlan::GetSourceBindings(TableBinding &source) const {
	vector<ColumnBinding> bindings;
	for (idx_t i = 0; i < definitions.size(); i++) {
		bindings.emplace_back(table_index, ProjectionIndex(i));
	}
	auto &slots = source.GetBoundColumnIds();
	for (idx_t i = 0; i < slots.size(); i++) {
		if (!slots[i].IsVirtualColumn()) {
			bindings[slots[i].GetPrimaryIndex()] = ColumnBinding(source.GetIndex(), ProjectionIndex(i));
		}
	}
	return bindings;
}

unique_ptr<Expression> GeneratedColumnPlan::TakeDefinition(column_t id,
                                                           const std::function<ColumnBinding(column_t)> &request) {
	return ExpressionIterator::PreorderReplace<BoundColumnRefExpression>(
	    std::move(definitions[id]), [&](const BoundColumnRefExpression &ref) {
		    return ref.WithBinding(request(ref.Binding().column_index.GetIndex()));
	    });
}

static void ProjectGeneratedColumns(Binder &binder, unique_ptr<LogicalOperator> &op, LogicalGet &get,
                                    const TableCatalogEntry &table) {
	vector<column_t> requested;
	for (auto &column : get.GetColumnIds()) {
		if (!column.IsVirtualColumn() && table.GetColumn(column.ToLogical()).Generated()) {
			requested.push_back(column.GetPrimaryIndex());
		}
	}
	if (requested.empty()) {
		return;
	}
	D_ASSERT(get.projection_ids.empty() && get.projected_input.empty());
	GeneratedColumnPlan plan(binder.context, table, requested, binder);
	idx_t depth = 0;
	for (auto id : requested) {
		depth = MaxValue(depth, plan.levels[id]);
	}

	// Bound the number of layers before allocating any of their pass-through columns.
	auto limit = Settings::Get<MaxExpressionDepthSetting>(binder.context);
	if (depth >= limit) {
		throw ParserException("Maximum tree depth of %lld exceeded in logical planner", limit);
	}

	// Build from the consumers down. Each layer requests only the inputs it needs.
	auto outputs = std::move(get.GetMutableColumnIds());
	auto output_index = get.table_index;
	vector<unique_ptr<LogicalProjection>> layers;
	for (; depth > 0; depth--) {
		binder.context.InterruptCheck();
		auto input_index = binder.GenerateTableIndex();
		vector<ColumnIndex> inputs;
		unordered_map<column_t, ProjectionIndex> slots;
		auto request = [&](column_t id) {
			auto entry = slots.emplace(id, ProjectionIndex(inputs.size()));
			if (entry.second) {
				inputs.emplace_back(id);
			}
			return ColumnBinding(input_index, entry.first->second);
		};
		vector<unique_ptr<Expression>> expressions;
		for (auto &column : outputs) {
			auto id = column.GetPrimaryIndex();
			if (column.IsVirtualColumn() || plan.levels[id] < depth) {
				expressions.push_back(make_uniq<BoundColumnRefExpression>(get.GetColumnName(column),
				                                                          get.GetColumnType(column), request(id)));
				continue;
			}
			D_ASSERT(plan.levels[id] == depth && plan.definitions[id]);
			expressions.push_back(plan.TakeDefinition(id, request));
		}
		auto layer = make_uniq<LogicalProjection>(output_index, std::move(expressions));
		layer->is_generated_column_projection = true;
		layers.push_back(std::move(layer));
		outputs = std::move(inputs);
		output_index = input_index;
	}
	// The outermost projection retains the original table index and output order.
	get.table_index = output_index;
	get.SetColumnIds(std::move(outputs));
	while (!layers.empty()) {
		layers.back()->AddChild(std::move(op));
		op = std::move(layers.back());
		layers.pop_back();
	}
}

void Binder::FinalizeTableBindings(unique_ptr<LogicalOperator> &plan) {
	// Bind all references first, including row ids and additional columns needed by writes.
	vector<reference<unique_ptr<LogicalOperator>>> pending;
	pending.push_back(plan);
	while (!pending.empty()) {
		auto &op = pending.back().get();
		pending.pop_back();
		for (auto &child : op->children) {
			pending.push_back(child);
		}
		if (op->type != LogicalOperatorType::LOGICAL_GET) {
			continue;
		}
		auto &get = op->Cast<LogicalGet>();
		auto table = get.GetTable();
		if (table && GeneratedColumnPlan::AppliesTo(*table)) {
			ProjectGeneratedColumns(*this, op, get, *table);
		}
	}
}

} // namespace duckdb
