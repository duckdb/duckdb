#include "duckdb/planner/binder.hpp"

#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/catalog/entry_lookup_info.hpp"
#include "duckdb/common/exception/binder_exception.hpp"
#include "duckdb/parser/expression/constant_expression.hpp"
#include "duckdb/parser/query_node/delete_query_node.hpp"
#include "duckdb/parser/query_node/insert_query_node.hpp"
#include "duckdb/parser/query_node/merge_query_node.hpp"
#include "duckdb/parser/query_node/select_node.hpp"
#include "duckdb/parser/query_node/update_query_node.hpp"
#include "duckdb/parser/statement/insert_statement.hpp"
#include "duckdb/parser/statement/merge_into_statement.hpp"
#include "duckdb/parser/tableref/basetableref.hpp"
#include "duckdb/parser/tableref/emptytableref.hpp"
#include "duckdb/parser/tableref/expressionlistref.hpp"
#include "duckdb/planner/expression_binder.hpp"

namespace duckdb {

static optional_ptr<TableCatalogEntry> LookupDMLTargetForNames(CatalogEntryRetriever &retriever,
                                                               const QualifiedName &name) {
	QualifiedName bound_name;
	try {
		bound_name = Binder::BindTableName(retriever, name);
	} catch (const BinderException &) {
		// A qualifier can name both a schema and a catalog. Its columns are unknown during discovery.
		return nullptr;
	}
	EntryLookupInfo lookup(CatalogType::TABLE_ENTRY, std::move(bound_name));
	auto entry = retriever.GetEntry(lookup, OnEntryNotFound::RETURN_NULL);
	if (!entry || entry->type != CatalogType::TABLE_ENTRY) {
		return nullptr;
	}
	return entry->Cast<TableCatalogEntry>();
}

unique_ptr<ExpressionListRef> Binder::MakeTableMetadataForNames(const TableCatalogEntry &table,
                                                                const Identifier &alias) {
	auto shape = make_uniq<ExpressionListRef>();
	shape->alias = alias;
	vector<unique_ptr<ParsedExpression>> row;
	for (auto &column : table.GetColumns().Logical()) {
		shape->expected_names.push_back(column.Name());
		shape->expected_types.push_back(column.Type());
		row.push_back(ConstantExpression::Null());
	}
	shape->values.push_back(std::move(row));
	return shape;
}

BoundStatement Binder::BindTableMetadataForNames(const TableCatalogEntry &table, const Identifier &alias,
                                                 const vector<Identifier> &column_aliases) {
	auto shape = MakeTableMetadataForNames(table, alias);
	if (!column_aliases.empty()) {
		shape->expected_names = BindContext::AliasColumnNames(alias, shape->expected_names, column_aliases);
	}
	return Bind(*shape);
}

BoundStatement Binder::BindDMLTableNames(QueryNode &node) {
	// DML targets are names even if the table does not exist or a CTE shadows it.
	// Read inputs and expressions still need the enclosing binder for CTEs, views and macros.
	auto reads = CreateBinder(context, *this);
	optional_ptr<TableCatalogEntry> target_table;
	Identifier target_alias;
	SelectNode returning;
	// Retain plans while the DML expression bindings use their metadata.
	vector<BoundStatement> bound_tables;
	auto bind_target = [&](const QualifiedName &name, const Identifier &alias) {
		AddTableName(GetBindingMode() == BindingMode::EXTRACT_QUALIFIED_NAMES ? name.ToString()
		                                                                      : name.Name().GetIdentifierName());
		target_alias = alias.empty() ? name.Name() : alias;
		target_table = LookupDMLTargetForNames(entry_retriever, name);
		bound_tables.push_back(target_table ? reads->BindTableMetadataForNames(*target_table, target_alias)
		                                    : reads->BindDummyTableForNames(target_alias));
	};
	auto bind_table_target = [&](TableRef &target) {
		bind_target(target.Cast<BaseTableRef>().GetQualifiedName(), target.alias);
	};
	auto bind_source = [&](TableRef &source) {
		bound_tables.push_back(reads->Bind(source));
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
			if (insert.on_conflict_info->set_info) {
				const Identifier excluded("excluded");
				bound_tables.push_back(target_table ? reads->BindTableMetadataForNames(*target_table, excluded)
				                                    : reads->BindDummyTableForNames(excluded));
				reads->bind_context.GetBindingsList().back()->requires_qualification = true;
			}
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
		auto source = CreateBinder(context, *this);
		bound_tables.push_back(source->Bind(*merge.source));
		auto bind_actions = [&](MergeActionCondition condition) {
			auto group = merge.actions.find(condition);
			if (group == merge.actions.end()) {
				return;
			}
			for (auto &action : group->second) {
				bind_expression(action->condition);
				bind_set(action->update_info);
				bind_expressions(action->expressions);
			}
		};

		// Unmatched actions can only reference the side that exists.
		bind_actions(MergeActionCondition::WHEN_NOT_MATCHED_BY_SOURCE);
		auto target = std::move(reads);
		reads = source;
		bind_actions(MergeActionCondition::WHEN_NOT_MATCHED_BY_TARGET);

		// Reuse both bindings for the join and matched actions.
		reads = std::move(target);
		for (auto &column : merge.using_columns) {
			auto left = source->bind_context.GetMatchingBindings(column);
			auto right = reads->bind_context.GetMatchingBindings(column);
			if (left.empty() || right.size() != 1 || reads->bind_context.GetUsingBinding(column)) {
				continue;
			}
			auto &source_alias = left.front().get().GetBindingAlias();
			auto source_key =
			    source_alias.IsSet() ? source->bind_context.GetUsingBinding(column, source_alias) : nullptr;
			if (left.size() > 1 && (!source_key || source_key->bindings.size() != left.size())) {
				continue;
			}
			auto key = make_uniq<UsingColumnSet>();
			if (source_key) {
				key->bindings = source_key->bindings;
			} else {
				key->bindings.push_back(source_alias);
			}
			auto &target_binding = right.front().get().GetBindingAlias();
			key->bindings.push_back(target_binding);
			auto join_type = merge.GetJoinType();
			if (join_type == JoinType::RIGHT) {
				key->primary_binding = target_binding;
			} else if (join_type != JoinType::OUTER) {
				key->primary_binding = source_key ? source_key->primary_binding : source_alias;
			}
			reads->bind_context.TransferUsingBinding(source->bind_context, source_key, *key, column);
			AddUsingBindingSet(std::move(key));
		}
		reads->bind_context.AddContext(std::move(source->bind_context));
		bind_expression(merge.join_condition);
		bind_actions(MergeActionCondition::WHEN_MATCHED);
		returning.select_list = std::move(merge.returning_list);
		break;
	}
	default:
		throw InternalException("Expected a DML query node during table name extraction");
	}

	if (target_table) {
		BindTriggerTableNames(node, *target_table);
	}

	// A writable CTE exposes RETURNING columns, including target-only wildcard expansion.
	// Predicates, assignments and source columns cannot contribute to its output width.
	if (returning.select_list.empty()) {
		auto count = ConstantExpression::FromValue(Value::BIGINT(0));
		count->SetAlias("Count");
		returning.select_list.push_back(std::move(count));
		EmptyTableRef from;
		return BindSelectNode(returning, Bind(from));
	}
	if (target_table) {
		return BindSelectNode(returning, BindTableMetadataForNames(*target_table, target_alias));
	}
	return BindSelectNode(returning, BindDummyTableForNames(target_alias));
}

} // namespace duckdb
