#include "duckdb/planner/binder.hpp"

#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/catalog/entry_lookup_info.hpp"
#include "duckdb/parser/expression/constant_expression.hpp"
#include "duckdb/parser/query_node/delete_query_node.hpp"
#include "duckdb/parser/query_node/insert_query_node.hpp"
#include "duckdb/parser/query_node/merge_query_node.hpp"
#include "duckdb/parser/query_node/select_node.hpp"
#include "duckdb/parser/query_node/update_query_node.hpp"
#include "duckdb/parser/statement/insert_statement.hpp"
#include "duckdb/parser/statement/merge_into_statement.hpp"
#include "duckdb/parser/tableref/basetableref.hpp"
#include "duckdb/parser/tableref/expressionlistref.hpp"
#include "duckdb/planner/expression_binder.hpp"

namespace duckdb {

BoundStatement Binder::BindDMLTableNames(QueryNode &node) {
	// DML targets are names even if the table does not exist or a CTE shadows it.
	// Read inputs and expressions still need the enclosing binder for CTEs, views and macros.
	auto reads = CreateBinder(context, *this);
	QualifiedName target_name;
	Identifier target_alias;
	SelectNode returning;
	auto bind_target = [&](const QualifiedName &name, const Identifier &alias) {
		AddTableName(GetBindingMode() == BindingMode::EXTRACT_QUALIFIED_NAMES ? name.ToString()
		                                                                      : name.Name().GetIdentifierName());
		target_name = name;
		target_alias = alias.empty() ? name.Name() : alias;
		reads->BindDummyTableForNames(target_alias);
	};
	auto bind_table_target = [&](TableRef &target) {
		bind_target(target.Cast<BaseTableRef>().GetQualifiedName(), target.alias);
	};
	// Some source bindings reference column IDs owned by their scan. Retain those plans while binding expressions.
	vector<BoundStatement> sources;
	auto bind_source = [&](TableRef &source) {
		sources.push_back(reads->Bind(source));
	};
	auto bind_expression = [&](unique_ptr<ParsedExpression> &expression) {
		if (expression && expression->GetExpressionType() != ExpressionType::VALUE_DEFAULT) {
			ExpressionBinder binder(*reads, context);
			binder.Bind(expression);
		}
	};
	auto bind_expressions = [&](vector<unique_ptr<ParsedExpression>> &expressions) {
		for (auto &expression : expressions) {
			bind_expression(expression);
		}
	};
	auto bind_set = [&](unique_ptr<UpdateSetInfo> &set) {
		if (set) {
			bind_expressions(set->expressions);
			bind_expression(set->condition);
		}
	};

	switch (node.type) {
	case QueryNodeType::INSERT_QUERY_NODE: {
		auto &insert = node.Cast<InsertQueryNode>();
		bind_target(insert.qualified_name, insert.table_ref ? insert.table_ref->alias : Identifier());
		// DEFAULT in a VALUES row requires a write target during normal binding. Here it contributes no name.
		if (auto values = insert.GetValuesList()) {
			for (auto &row : values->values) {
				for (auto &value : row) {
					if (value->GetExpressionType() == ExpressionType::VALUE_DEFAULT) {
						value = ConstantExpression::Null();
					}
				}
			}
		}
		if (insert.select_statement) {
			auto source_binder = CreateBinder(context, *this);
			source_binder->Bind(*insert.select_statement);
		}
		if (insert.on_conflict_info) {
			bind_expression(insert.on_conflict_info->condition);
			bind_set(insert.on_conflict_info->set_info);
		}
		returning.select_list = std::move(insert.returning_list);
		break;
	}
	case QueryNodeType::UPDATE_QUERY_NODE: {
		auto &update = node.Cast<UpdateQueryNode>();
		bind_table_target(*update.table);
		if (update.from_table) {
			bind_source(*update.from_table);
		}
		bind_set(update.set_info);
		returning.select_list = std::move(update.returning_list);
		break;
	}
	case QueryNodeType::DELETE_QUERY_NODE: {
		auto &del = node.Cast<DeleteQueryNode>();
		bind_table_target(*del.table);
		for (auto &source : del.using_clauses) {
			bind_source(*source);
		}
		bind_expression(del.condition);
		returning.select_list = std::move(del.returning_list);
		break;
	}
	case QueryNodeType::MERGE_QUERY_NODE: {
		auto &merge = node.Cast<MergeQueryNode>();
		bind_table_target(*merge.target);
		bind_source(*merge.source);
		bind_expression(merge.join_condition);
		for (auto &group : merge.actions) {
			for (auto &action : group.second) {
				bind_expression(action->condition);
				bind_set(action->update_info);
				bind_expressions(action->expressions);
			}
		}
		returning.select_list = std::move(merge.returning_list);
		break;
	}
	default:
		throw InternalException("Expected a DML query node during table name extraction");
	}

	// A writable CTE exposes RETURNING columns, including target-only wildcard expansion.
	// Predicates, assignments and source columns cannot contribute to its output width.
	if (returning.select_list.empty()) {
		auto count = ConstantExpression::FromValue(Value::BIGINT(0));
		count->SetAlias("Count");
		returning.select_list.push_back(std::move(count));
	}
	// A known target supplies the width and names for RETURNING * (including EXCLUDE/REPLACE).
	// Use a metadata-only row; discovery never needs a scan of the destination.
	for (auto &expr : returning.select_list) {
		if (expr->GetExpressionClass() != ExpressionClass::STAR) {
			continue;
		}
		EntryLookupInfo lookup(CatalogType::TABLE_ENTRY, BindTableName(target_name));
		auto entry = entry_retriever.GetEntry(lookup, OnEntryNotFound::RETURN_NULL);
		if (entry && entry->type == CatalogType::TABLE_ENTRY) {
			ExpressionListRef shape;
			shape.alias = target_alias;
			vector<unique_ptr<ParsedExpression>> row;
			for (auto &column : entry->Cast<TableCatalogEntry>().GetColumns().Logical()) {
				shape.expected_names.push_back(column.Name());
				row.push_back(ConstantExpression::Null());
			}
			shape.values.push_back(std::move(row));
			return BindSelectNode(returning, Bind(shape));
		}
		break;
	}
	return BindSelectNode(returning, BindDummyTableForNames(target_alias));
}

} // namespace duckdb
