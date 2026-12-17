#include "duckdb/parser/statement/delete_statement.hpp"
#include "duckdb/parser/query_node/delete_query_node.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/expression_binder/where_binder.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/operator/logical_delete.hpp"
#include "duckdb/planner/operator/logical_filter.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/operator/logical_cross_product.hpp"
#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/storage/data_table.hpp"

namespace duckdb {

BoundStatement Binder::Bind(DeleteStatement &stmt) {
	return Bind(*stmt.node);
}

BoundStatement Binder::BindNode(DeleteQueryNode &node) {
	// visit the table reference
	auto bound_table = Bind(*node.table);
	auto root = std::move(bound_table.plan);
	if (root->type != LogicalOperatorType::LOGICAL_GET) {
		throw BinderException("Can only delete from base table");
	}
	auto &get = root->Cast<LogicalGet>();
	auto table_ptr = get.GetTable();
	if (!table_ptr) {
		throw BinderException("Can only delete from base table");
	}
	auto &table = *table_ptr;

	if (auto expanded = TryExpandTriggers(node, table, TriggerEventType::DELETE_EVENT)) {
		return std::move(*expanded);
	}
	if (auto expanded = TryExpandRowTriggers(node, node.returning_list, table, TriggerEventType::DELETE_EVENT)) {
		return std::move(*expanded);
	}

	GetStatementProperties().RegisterDBModify(table.catalog, context, DatabaseModificationType::DELETE_DATA);

	// plan any tables from the various using clauses
	if (!node.using_clauses.empty()) {
		unique_ptr<LogicalOperator> child_operator;
		for (auto &using_clause : node.using_clauses) {
			// bind the using clause
			auto using_binder = Binder::CreateBinder(context, this);
			auto op = using_binder->Bind(*using_clause);
			if (child_operator) {
				// already bound a child: create a cross product to unify the two
				child_operator = LogicalCrossProduct::Create(std::move(child_operator), std::move(op.plan));
			} else {
				child_operator = std::move(op.plan);
			}
			bind_context.AddContext(std::move(using_binder->bind_context));
		}
		if (child_operator) {
			root = LogicalCrossProduct::Create(std::move(root), std::move(child_operator));
		}
	}

	// project any additional columns required for the condition
	unique_ptr<Expression> condition;
	if (node.condition) {
		WhereBinder binder(*this, context);
		condition = binder.Bind(*node.condition);

		PlanSubqueries(condition, root);
		auto filter = make_uniq<LogicalFilter>(std::move(condition));
		filter->AddChild(std::move(root));
		root = std::move(filter);
	}
	// create the delete node
	auto del = make_uniq<LogicalDelete>(table, GenerateTableIndex());
	del->bound_constraints = BindConstraints(table);

	del->AddChild(std::move(root));
	BoundStatement result;
	del->return_chunk = !node.returning_list.empty();
	if (del->return_chunk) {
		result = BindReturning(std::move(node.returning_list), table, node.table->alias, del->table_index,
		                       del->returning.generated, table.GetVirtualColumns());
	}
	if (table.IsDuckTable()) {
		// The first delete expression carries the row id.
		BindRowIdColumns(table, get, del->expressions);
		BindDeleteColumns(table, get, del->return_chunk, del->returning.generated, del->return_columns,
		                  del->expressions);
	} else {
		BindDeleteColumns(table, get, del->return_chunk, del->returning.generated, del->return_columns, nullptr);
		BindRowIdColumns(table, get, del->expressions);
	}
	if (del->return_chunk) {
		result.plan->AddChild(std::move(del));
		return result;
	}
	result.plan = std::move(del);
	result.names = {"Count"};
	result.types = {LogicalType::BIGINT};

	auto &properties = GetStatementProperties();
	properties.return_type = StatementReturnType::CHANGED_ROWS;

	return result;
}

} // namespace duckdb
