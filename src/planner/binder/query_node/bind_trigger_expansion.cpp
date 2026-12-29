#include "duckdb/planner/binder.hpp"

#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/trigger_catalog_entry.hpp"
#include "duckdb/common/enums/cte_materialize.hpp"
#include "duckdb/common/enums/trigger_type.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types/uuid.hpp"
#include "duckdb/parser/common_table_expression_info.hpp"
#include "duckdb/parser/expression/columnref_expression.hpp"
#include "duckdb/parser/expression/constant_expression.hpp"
#include "duckdb/parser/expression/function_expression.hpp"
#include "duckdb/parser/expression/star_expression.hpp"
#include "duckdb/parser/query_node/delete_query_node.hpp"
#include "duckdb/parser/query_node/insert_query_node.hpp"
#include "duckdb/parser/query_node/select_node.hpp"
#include "duckdb/parser/query_node/update_query_node.hpp"
#include "duckdb/parser/statement/insert_statement.hpp"
#include "duckdb/parser/statement/select_statement.hpp"
#include "duckdb/parser/tableref/basetableref.hpp"
#include "duckdb/parser/tableref/subqueryref.hpp"
#include "duckdb/common/column_index.hpp"
#include "duckdb/common/identifier.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_subquery_expression.hpp"
#include "duckdb/planner/expression_binder.hpp"
#include "duckdb/planner/logical_operator_visitor.hpp"
#include "duckdb/planner/trigger_transition.hpp"
#include "duckdb/planner/operator/logical_projection.hpp"
#include "duckdb/planner/operator/logical_cteref.hpp"
#include "duckdb/planner/operator/logical_delete.hpp"
#include "duckdb/planner/operator/logical_insert.hpp"
#include "duckdb/planner/operator/logical_materialized_cte.hpp"
#include "duckdb/planner/operator/logical_trigger.hpp"
#include "duckdb/planner/operator/logical_update.hpp"

#include <algorithm>

namespace duckdb {

unique_ptr<BoundStatement> Binder::TryExpandTriggers(QueryNode &node, TableCatalogEntry &table,
                                                     TriggerEventType event_type) {
	D_ASSERT(node.type == QueryNodeType::INSERT_QUERY_NODE || node.type == QueryNodeType::UPDATE_QUERY_NODE ||
	         node.type == QueryNodeType::DELETE_QUERY_NODE);
	auto &expanded_tables = global_binder_state->trigger_expanded_tables;
	if (expanded_tables.find(table) != expanded_tables.end()) {
		if (global_binder_state->trigger_creation_table == &table) {
			throw NotImplementedException("Recursive trigger chains are not yet supported (trigger cycle detected "
			                              "through trigger %s on table %s)",
			                              global_binder_state->trigger_creation_name, table.name);
		}
		return nullptr;
	}
	auto txn = table.ParentCatalog().GetCatalogTransaction(context);
	// FOR EACH ROW triggers are expanded separately via TryExpandRowTriggers; this path only fires statement triggers.
	auto before_triggers = table.GetTriggersForEvent(txn, TriggerTiming::BEFORE, event_type, TriggerForEach::STATEMENT);
	auto after_triggers = table.GetTriggersForEvent(txn, TriggerTiming::AFTER, event_type, TriggerForEach::STATEMENT);

	// UPDATE OF <cols>: drop triggers whose OF list is disjoint from the SET list.
	// Triggers without an OF list are unrestricted and always fire.
	if (event_type == TriggerEventType::UPDATE_EVENT && node.type == QueryNodeType::UPDATE_QUERY_NODE) {
		auto &update_node = node.Cast<UpdateQueryNode>();
		identifier_set_t updated_columns;
		if (update_node.set_info) {
			updated_columns.insert(update_node.set_info->columns.begin(), update_node.set_info->columns.end());
		}
		auto trigger_does_not_fire = [&](const_reference<TriggerCatalogEntry> trig) {
			const auto &of_cols = trig.get().columns;
			return !of_cols.empty() && std::none_of(of_cols.begin(), of_cols.end(),
			                                        [&](const Identifier &c) { return updated_columns.count(c) > 0; });
		};
		auto drop_non_firing = [&](vector<const_reference<TriggerCatalogEntry>> &triggers) {
			triggers.erase(std::remove_if(triggers.begin(), triggers.end(), trigger_does_not_fire), triggers.end());
		};
		drop_non_firing(before_triggers);
		drop_non_firing(after_triggers);
	}

	if (before_triggers.empty() && after_triggers.empty()) {
		return nullptr;
	}
	if (node.type == QueryNodeType::INSERT_QUERY_NODE) {
		auto &insert_node = node.Cast<InsertQueryNode>();
		if (insert_node.on_conflict_info && insert_node.on_conflict_info->action_type != OnConflictAction::NOTHING) {
			// Only AFTER triggers can carry REFERENCING NEW TABLE — BEFORE rejects it at CREATE time.
			for (auto &trigger : after_triggers) {
				if (!trigger.get().referencing_new_table.empty()) {
					throw NotImplementedException(
					    "ON CONFLICT DO UPDATE is not yet supported with REFERENCING NEW TABLE AS triggers");
				}
			}
		}
	}
	expanded_tables.insert(table);
	auto bound = ExpandTriggers(node, table, before_triggers, after_triggers);

	// Only track this table as expanded for the duration of its own subtree in the trigger chain.
	expanded_tables.erase(table);
	return make_uniq<BoundStatement>(std::move(bound));
}

static constexpr const char *TRIGGER_BASE_CTE_PREFIX = "__duckdb_trigger_base_";
static constexpr const char *TRIGGER_BODY_CTE_PREFIX = "__duckdb_trigger_body_";
static constexpr const char *TRIGGER_BEFORE_BODY_CTE_PREFIX = "__duckdb_trigger_before_body_";

// Reserve an OLD prefix distinct from every user column, including case-insensitive matches.
static vector<Identifier> OldCaptureColumnNames(const TableCatalogEntry &table) {
	string prefix = "__duckdb_old_col_";
	bool collides = true;
	while (collides) {
		collides = false;
		for (auto &column : table.GetColumns().Logical()) {
			auto &name = column.Name();
			if (name.size() >= prefix.size() &&
			    StringUtil::CIEquals(name.c_str(), prefix.size(), prefix.c_str(), prefix.size())) {
				prefix += "_";
				collides = true;
				break;
			}
		}
	}
	auto names = vector<Identifier>::WithCapacity(table.GetColumns().LogicalColumnCount());
	for (auto &column : table.GetColumns().Logical()) {
		names.emplace_back(prefix + to_string(column.Oid()));
	}
	return names;
}

static vector<unique_ptr<ParsedExpression>> &GetDMLReturningList(QueryNode &node) {
	switch (node.type) {
	case QueryNodeType::INSERT_QUERY_NODE:
		return node.Cast<InsertQueryNode>().returning_list;
	case QueryNodeType::UPDATE_QUERY_NODE:
		return node.Cast<UpdateQueryNode>().returning_list;
	case QueryNodeType::DELETE_QUERY_NODE:
		return node.Cast<DeleteQueryNode>().returning_list;
	default:
		throw InternalException("GetDMLReturningList: unexpected node type");
	}
}

TriggerTransition::TriggerTransition(const TableCatalogEntry &table)
    : table(table), names(table.GetColumns().GetColumnIdentifiers()), types(table.GetColumns().GetColumnTypes()),
      requested(names.size(), false), old_requested(names.size(), false) {
}

optional_ptr<TriggerTransition> TriggerTransition::Find(GlobalBinderState &state, QueryNode &node) {
	auto entry = state.trigger_transitions.find(node);
	if (entry == state.trigger_transitions.end()) {
		return nullptr;
	}
	return entry->second.get();
}

optional_ptr<TriggerTransition> TriggerTransition::PrepareCTE(GlobalBinderState &state, QueryNode &node,
                                                              TableIndex index) {
	auto transition = Find(state, node);
	if (!transition || transition->base == &node) {
		return transition;
	}
	transition->readers.emplace(index, transition->aliases.at(node));
	return nullptr;
}

//! Translate bound column references through CTE scans to the corresponding OLD or NEW row.
class TransitionReferences : public LogicalOperatorVisitor {
public:
	explicit TransitionReferences(const unordered_map<TableIndex, reference<vector<bool>>> &readers)
	    : readers(readers) {
	}

	void VisitOperator(LogicalOperator &op) override {
		if (op.type == LogicalOperatorType::LOGICAL_CTE_REF) {
			auto &ref = op.Cast<LogicalCTERef>();
			auto reader = readers.find(ref.cte_index);
			if (reader != readers.end()) {
				scans.emplace(ref.table_index, reader->second);
			}
		}
		LogicalOperatorVisitor::VisitOperator(op);
	}

	unique_ptr<Expression> VisitReplace(BoundColumnRefExpression &ref, unique_ptr<Expression> *) override {
		auto scan = scans.find(ref.Binding().table_index);
		if (scan != scans.end()) {
			scan->second.get()[ref.Binding().column_index.GetIndex()] = true;
		}
		return nullptr;
	}

	unique_ptr<Expression> VisitReplace(BoundSubqueryExpression &expr, unique_ptr<Expression> *) override {
		if (expr.Subquery().plan) {
			VisitOperator(*expr.Subquery().plan);
		}
		return nullptr;
	}

private:
	const unordered_map<TableIndex, reference<vector<bool>>> &readers;
	unordered_map<TableIndex, reference<vector<bool>>> scans;
};

void TriggerTransition::BindColumns(LogicalOperator &consumers) {
	if (table.HasGeneratedColumns() && !readers.empty()) {
		TransitionReferences(readers).VisitOperator(consumers);
	}

	// Keep the declared schema for the already-bound aliases without evaluating unused definitions.
	auto &returning = GetDMLReturningList(*base);
	for (auto &column : table.GetColumns().Logical()) {
		if (column.Generated() && !requested[column.Oid()]) {
			auto unused = ConstantExpression::FromValue(Value(column.Type()));
			unused->SetAlias(column.Name());
			returning.push_back(std::move(unused));
		} else {
			returning.push_back(make_uniq<ColumnRefExpression>(column.Name()));
		}
	}
	for (idx_t i = requested.size(); i < names.size() - old_names.size(); i++) {
		returning.push_back(make_uniq<ColumnRefExpression>(names[i]));
	}
}

static Identifier GetTableAlias(const QueryNode &node, const Identifier &fallback) {
	switch (node.type) {
	case QueryNodeType::INSERT_QUERY_NODE: {
		auto &n = node.Cast<InsertQueryNode>();
		if (n.table_ref && !n.table_ref->alias.empty()) {
			return n.table_ref->alias;
		}
		return fallback;
	}
	case QueryNodeType::UPDATE_QUERY_NODE: {
		auto &n = node.Cast<UpdateQueryNode>();
		if (n.table && !n.table->alias.empty()) {
			return n.table->alias;
		}
		return fallback;
	}
	case QueryNodeType::DELETE_QUERY_NODE: {
		auto &n = node.Cast<DeleteQueryNode>();
		if (n.table && !n.table->alias.empty()) {
			return n.table->alias;
		}
		return fallback;
	}
	default:
		D_ASSERT(false);
		return fallback;
	}
}

// Raw table_ref alias (empty if none) — an empty alias lets the binding derive
// catalog.schema.table from the entry, so qualified RETURNING columns resolve.
static Identifier GetReturningAlias(const QueryNode &node) {
	switch (node.type) {
	case QueryNodeType::INSERT_QUERY_NODE:
		return node.Cast<InsertQueryNode>().table_ref ? node.Cast<InsertQueryNode>().table_ref->alias : Identifier();
	case QueryNodeType::UPDATE_QUERY_NODE:
		return node.Cast<UpdateQueryNode>().table ? node.Cast<UpdateQueryNode>().table->alias : Identifier();
	case QueryNodeType::DELETE_QUERY_NODE:
		return node.Cast<DeleteQueryNode>().table ? node.Cast<DeleteQueryNode>().table->alias : Identifier();
	default:
		return Identifier();
	}
}

static void AddAfterTriggerCTEs(SelectNode &outer, const vector<const_reference<TriggerCatalogEntry>> &after_triggers,
                                const Identifier &base_cte_name, const string &uuid_suffix,
                                TriggerTransition &transition) {
	for (idx_t i = 0; i < after_triggers.size(); i++) {
		auto &trigger = after_triggers[i].get();
		Identifier body_cte_name(string(TRIGGER_BODY_CTE_PREFIX) + to_string(i + 1) + "_" + uuid_suffix);

		auto trig_cte = make_uniq<CommonTableExpressionInfo>();
		trig_cte->query_node = trigger.trigger_action->Copy();
		trig_cte->materialized = CTEMaterialize::CTE_MATERIALIZE_DEFAULT;
		trig_cte->is_trigger_generated = true;

		// Scoped to this body so sibling triggers can't see the alias.
		auto &body_map = trig_cte->query_node->cte_map.map;
		auto add_alias = [&](const Identifier &name, bool capture_old) {
			if (name.empty() || body_map.find(name) != body_map.end()) {
				return;
			}
			auto select = make_uniq<SelectNode>();
			for (auto &column : transition.table.GetColumns().Logical()) {
				auto &source = capture_old ? transition.old_names[column.Oid()] : column.Name();
				auto ref = make_uniq<ColumnRefExpression>(source);
				ref->SetAlias(column.Name());
				select->select_list.push_back(std::move(ref));
			}
			auto from = make_uniq<BaseTableRef>();
			from->SetTable(base_cte_name);
			select->from_table = std::move(from);
			transition.aliases.emplace(*select, capture_old ? transition.old_requested : transition.requested);
			auto alias = make_uniq<CommonTableExpressionInfo>();
			alias->query_node = std::move(select);
			body_map[name] = std::move(alias);
		};
		add_alias(trigger.referencing_new_table, false);
		add_alias(trigger.referencing_old_table, !transition.old_names.empty());

		outer.cte_map.map[body_cte_name] = std::move(trig_cte);
	}
}

// Build the trigger CTE chain as a SelectNode: BEFORE bodies → base DML → AFTER bodies.
// The outer SELECT supplies the input slots of the user's RETURNING projection.
static unique_ptr<SelectNode> BuildTriggerChain(const QueryNode &node, const TableCatalogEntry &table,
                                                const vector<const_reference<TriggerCatalogEntry>> &before_triggers,
                                                const vector<const_reference<TriggerCatalogEntry>> &after_triggers,
                                                const string &uuid_suffix, const Identifier &base_cte_name,
                                                vector<unique_ptr<ParsedExpression>> result_columns,
                                                TriggerTransition &transition) {
	auto outer = make_uniq<SelectNode>();
	outer->select_list = std::move(result_columns);
	if (outer->select_list.empty()) {
		outer->select_list.push_back(
		    make_uniq<FunctionExpression>("count_star", vector<unique_ptr<ParsedExpression>>()));
	}
	auto from_ref = make_uniq<BaseTableRef>();
	from_ref->SetTable(base_cte_name);
	from_ref->alias = GetTableAlias(node, table.name);
	outer->from_table = std::move(from_ref);

	// BEFORE bodies (no transition tables — REFERENCING is rejected at CREATE time).
	for (idx_t i = 0; i < before_triggers.size(); i++) {
		Identifier body_cte_name(string(TRIGGER_BEFORE_BODY_CTE_PREFIX) + to_string(i + 1) + "_" + uuid_suffix);
		auto trig_cte = make_uniq<CommonTableExpressionInfo>();
		trig_cte->query_node = before_triggers[i].get().trigger_action->Copy();
		trig_cte->materialized = CTEMaterialize::CTE_MATERIALIZE_DEFAULT;
		trig_cte->is_trigger_generated = true;
		outer->cte_map.map[body_cte_name] = std::move(trig_cte);
	}

	auto base_cte = make_uniq<CommonTableExpressionInfo>();
	base_cte->query_node = node.Copy();
	// The enclosing binder already owns the WITH clause, including any enclosing transition aliases.
	base_cte->query_node->cte_map = CommonTableExpressionMap();
	base_cte->materialized = CTEMaterialize::CTE_MATERIALIZE_ALWAYS;
	base_cte->is_trigger_generated = true;
	transition.base = *base_cte->query_node;
	outer->cte_map.map[base_cte_name] = std::move(base_cte);

	AddAfterTriggerCTEs(*outer, after_triggers, base_cte_name, uuid_suffix, transition);
	return outer;
}

// Keep each expansion's transition bindings and catalog-owned macro scopes local to its CTE chain.
class TriggerBindingScope {
public:
	TriggerBindingScope(GlobalBinderState &state, TriggerTransition &transition, SelectNode &outer)
	    : state(state), transition(transition), outer(outer) {
		state.trigger_transitions.emplace(*transition.base, transition);
		for (auto &alias : transition.aliases) {
			state.trigger_transitions.emplace(alias.first, transition);
		}
		for (auto &cte : outer.cte_map.map) {
			if (transition.base != cte.second->query_node.get()) {
				state.scoped_macro_barriers.insert(*cte.second->query_node);
			}
		}
	}

	~TriggerBindingScope() {
		for (auto &cte : outer.cte_map.map) {
			state.scoped_macro_barriers.erase(*cte.second->query_node);
		}
		for (auto &alias : transition.aliases) {
			state.trigger_transitions.erase(alias.first);
		}
		state.trigger_transitions.erase(*transition.base);
	}

private:
	GlobalBinderState &state;
	TriggerTransition &transition;
	SelectNode &outer;
};

BoundStatement Binder::ExpandTriggers(QueryNode &node, TableCatalogEntry &table,
                                      const vector<const_reference<TriggerCatalogEntry>> &before_triggers,
                                      const vector<const_reference<TriggerCatalogEntry>> &after_triggers) {
	D_ASSERT(!before_triggers.empty() || !after_triggers.empty());
	D_ASSERT(node.type == QueryNodeType::INSERT_QUERY_NODE || node.type == QueryNodeType::UPDATE_QUERY_NODE ||
	         node.type == QueryNodeType::DELETE_QUERY_NODE);

	// Drain before copying so the base CTE copy's returning_list starts empty.
	auto user_returning_list = std::move(GetDMLReturningList(node));
	bool has_returning = !user_returning_list.empty();

	// Bind against the transition row first. Only resolved virtual references need extra CTE columns.
	BoundStatement returning;
	TableIndex returning_index;
	TriggerTransition transition(table);
	vector<unique_ptr<ParsedExpression>> result_columns;
	if (has_returning) {
		returning_index = GenerateTableIndex();
		vector<ColumnIndex> columns;
		auto virtual_columns =
		    node.type == QueryNodeType::DELETE_QUERY_NODE ? table.GetVirtualColumns() : virtual_column_map_t();
		returning = BindReturningProjection(std::move(user_returning_list), table, GetReturningAlias(node),
		                                    returning_index, virtual_columns, columns, true);
		for (auto &column : columns) {
			auto id = column.GetPrimaryIndex();
			if (column.IsVirtualColumn()) {
				auto &vc = virtual_columns.at(id);
				transition.names.push_back(vc.name);
				transition.types.push_back(vc.type);
				result_columns.push_back(make_uniq<ColumnRefExpression>(vc.name));
			} else {
				transition.requested[id] = true;
				result_columns.push_back(make_uniq<ColumnRefExpression>(transition.names[id]));
			}
		}
		// A constant RETURNING still emits one result per affected row.
		if (result_columns.empty()) {
			result_columns.push_back(ConstantExpression::Integer(1));
		}
	}

	auto uuid_suffix = UUID::ToString(UUID::GenerateRandomUUID());
	Identifier base_cte_name(TRIGGER_BASE_CTE_PREFIX + uuid_suffix);

	// Capture the pre-update (OLD) image when this is an UPDATE and at least one AFTER trigger references OLD.
	// The reserved OLD-capture column names are computed once here and threaded to every consumer.
	if (node.type == QueryNodeType::UPDATE_QUERY_NODE &&
	    std::any_of(after_triggers.begin(), after_triggers.end(),
	                [](const_reference<TriggerCatalogEntry> t) { return !t.get().referencing_old_table.empty(); })) {
		transition.old_names = OldCaptureColumnNames(table);
		for (auto &column : table.GetColumns().Logical()) {
			transition.names.push_back(transition.old_names[column.Oid()]);
			transition.types.push_back(column.Type());
		}
	}

	auto outer = BuildTriggerChain(node, table, before_triggers, after_triggers, uuid_suffix, base_cte_name,
	                               std::move(result_columns), transition);
	TriggerBindingScope scope(*global_binder_state, transition, *outer);
	auto chain = Bind(*outer);

	// The outer statement determines the result kind after binding the trigger bodies.
	GetStatementProperties().return_type =
	    has_returning ? StatementReturnType::QUERY_RESULT : StatementReturnType::CHANGED_ROWS;
	if (!has_returning) {
		return chain;
	}

	RebindReturning(returning, returning_index, chain.plan->GetColumnBindings());
	returning.plan->AddChild(std::move(chain.plan));
	return returning;
}

static bool BoundBodyTargetsTable(const LogicalOperator &op, const TableCatalogEntry &table) {
	if (op.type == LogicalOperatorType::LOGICAL_INSERT) {
		return &op.Cast<LogicalInsert>().table == &table;
	}
	if (op.type == LogicalOperatorType::LOGICAL_DELETE) {
		return &op.Cast<LogicalDelete>().table == &table;
	}
	if (op.type == LogicalOperatorType::LOGICAL_UPDATE) {
		return &op.Cast<LogicalUpdate>().table == &table;
	}
	for (auto &child : op.children) {
		if (child && BoundBodyTargetsTable(*child, table)) {
			return true;
		}
	}
	return false;
}

// Detects a nested LogicalTrigger in a bound trigger body, which means the body targets a table that itself has a
// FOR EACH ROW trigger (a cascade). Cascades are rejected for now for two reasons:
//  1. Over-firing: the inner trigger's affected-row set gets cross-joined with the outer rows during decorrelation,
//     so it fires once per (outer row x inner row) instead of once per inner row.
//  2. all firings run as one set-based batch against a single snapshot, so a downstream trigger cannot
//     see rows an upstream trigger wrote earlier in the same statement. Correct semantics need per-row execution.
bool BoundBodyContainsTrigger(const LogicalOperator &op) {
	if (op.type == LogicalOperatorType::LOGICAL_TRIGGER) {
		return true;
	}
	for (auto &child : op.children) {
		if (child && BoundBodyContainsTrigger(*child)) {
			return true;
		}
	}
	return false;
}

unique_ptr<BoundStatement> Binder::TryExpandRowTriggers(QueryNode &node,
                                                        vector<unique_ptr<ParsedExpression>> &returning_list,
                                                        TableCatalogEntry &table, TriggerEventType event_type) {
	auto &expanded_tables = global_binder_state->trigger_expanded_tables;
	if (expanded_tables.find(table) != expanded_tables.end()) {
		return nullptr;
	}
	auto triggers = table.GetTriggersForEvent(table.ParentCatalog().GetCatalogTransaction(context),
	                                          TriggerTiming::AFTER, event_type, TriggerForEach::ROW);
	if (triggers.empty()) {
		return nullptr;
	}
	if (node.type == QueryNodeType::INSERT_QUERY_NODE && node.Cast<InsertQueryNode>().on_conflict_info) {
		// Updated rows via ON CONFLICT currently appear in the INSERT affected-row set. This would fire INSERT triggers
		// for those rows. Therefore, the combination is currently rejected.
		throw NotImplementedException("ON CONFLICT is not yet supported on tables with FOR EACH ROW triggers");
	}
	if (!returning_list.empty()) {
		throw NotImplementedException("RETURNING is not yet supported on tables with FOR EACH ROW triggers");
	}
	expanded_tables.insert(table);
	auto bound = ExpandRowTriggers(node, returning_list, table, triggers, event_type);
	expanded_tables.erase(table);
	return make_uniq<BoundStatement>(std::move(bound));
}

string Binder::RowScopeName(TriggerEventType event_type) {
	switch (event_type) {
	case TriggerEventType::DELETE_EVENT:
		return "old";
	default:
		return "new";
	}
}

unique_ptr<ExpressionBinder> Binder::SetupRowScope(TableIndex table_index, const vector<Identifier> &col_names,
                                                   const vector<LogicalType> &col_types, const string &scope_name) {
	bind_context.AddGenericBinding(table_index, Identifier(scope_name), col_names, col_types);
	auto scope_binder = make_uniq<ExpressionBinder>(*this, context);
	PushScope(*scope_binder);
	return scope_binder;
}

BoundStatement Binder::ExpandRowTriggers(QueryNode &node, vector<unique_ptr<ParsedExpression>> &returning_list,
                                         const TableCatalogEntry &table,
                                         const vector<const_reference<TriggerCatalogEntry>> &triggers,
                                         TriggerEventType event_type) {
	D_ASSERT(!triggers.empty());
	D_ASSERT(returning_list.empty());
	returning_list.push_back(make_uniq<StarExpression>());

	auto uuid_suffix = UUID::ToString(UUID::GenerateRandomUUID());
	Identifier base_cte_name(TRIGGER_BASE_CTE_PREFIX + uuid_suffix);

	auto base_cte = make_uniq<CommonTableExpressionInfo>();
	base_cte->query_node = node.Copy();
	// Reuse the enclosing WITH bindings, including any enclosing transition aliases.
	base_cte->query_node->cte_map = CommonTableExpressionMap();
	base_cte->materialized = CTEMaterialize::CTE_MATERIALIZE_ALWAYS;
	base_cte->is_trigger_generated = true;

	auto outer = make_uniq<SelectNode>();
	outer->select_list.push_back(make_uniq<FunctionExpression>("count_star", vector<unique_ptr<ParsedExpression>>()));
	auto from_ref = make_uniq<BaseTableRef>();
	from_ref->SetTable(base_cte_name);
	outer->from_table = std::move(from_ref);
	outer->cte_map.map[base_cte_name] = std::move(base_cte);

	auto bound = Bind(*outer);
	auto &base_mat_cte = bound.plan->Cast<LogicalMaterializedCTE>();
	auto cte_table_idx = base_mat_cte.table_index;

	// proj_idx is the binding source for NEW.col (INSERT) / OLD.col (DELETE) refs in trigger bodies.
	auto col_names = vector<Identifier>::WithCapacity(table.GetColumns().PhysicalColumnCount());
	auto col_types = vector<LogicalType>::WithCapacity(table.GetColumns().PhysicalColumnCount());
	for (auto &col : table.GetColumns().Physical()) {
		col_names.push_back(col.GetName());
		col_types.push_back(col.GetType());
	}

	auto cte_ref_idx = GenerateTableIndex();
	auto cte_ref = make_uniq<LogicalCTERef>(cte_ref_idx, cte_table_idx, col_types, col_names, false);
	cte_ref->ResolveOperatorTypes();

	auto proj_idx = GenerateTableIndex(); // the table_index for NEW/OLD bindings
	auto proj_exprs = vector<unique_ptr<Expression>>::WithCapacity(col_types.size());
	for (idx_t i = 0; i < col_types.size(); i++) {
		proj_exprs.push_back(make_uniq<BoundColumnRefExpression>(col_names[i], col_types[i],
		                                                         ColumnBinding(cte_ref_idx, ProjectionIndex(i))));
	}
	auto new_rows_proj = make_uniq<LogicalProjection>(proj_idx, std::move(proj_exprs));
	new_rows_proj->children.push_back(std::move(cte_ref));
	new_rows_proj->ResolveOperatorTypes();

	auto row_scope_name = RowScopeName(event_type);
	auto new_scope_binder = SetupRowScope(proj_idx, col_names, col_types, row_scope_name);

	unique_ptr<LogicalOperator> trigger_plan = std::move(new_rows_proj);
	for (idx_t i = 0; i < triggers.size(); i++) {
		auto &trigger = triggers[i].get();

		auto child_binder = Binder::CreateBinder(context, this);
		// the trigger body is owned by the catalog, so it does not see the macros of the triggering statement
		child_binder->HideEnclosingScopedMacros();
		auto body_copy = trigger.trigger_action->Copy();
		auto bound_body = child_binder->Bind(*body_copy);

		CorrelatedColumns corr_cols = std::move(child_binder->correlated_columns);
		if (corr_cols.empty()) {
			throw BinderException("FOR EACH ROW trigger %s on table %s must reference at least one NEW or OLD "
			                      "column in the trigger body (use FOR EACH STATEMENT if row data is not needed)",
			                      trigger.name, table.name);
		}

		if (BoundBodyTargetsTable(*bound_body.plan, table)) {
			throw BinderException("FOR EACH ROW trigger %s on table %s writes to the trigger table "
			                      "(self-referential triggers are not supported)",
			                      trigger.name, table.name);
		}

		if (BoundBodyContainsTrigger(*bound_body.plan)) {
			throw NotImplementedException("FOR EACH ROW trigger %s on table %s writes to a table that has its "
			                              "own FOR EACH ROW trigger (cascading row triggers are not yet supported)",
			                              trigger.name, table.name);
		}

		auto logi_trig = make_uniq<LogicalTrigger>(trigger.name.GetIdentifierName(), trigger.timing, trigger.event_type,
		                                           std::move(corr_cols));
		logi_trig->children.push_back(std::move(trigger_plan));
		logi_trig->children.push_back(std::move(bound_body.plan));
		logi_trig->ResolveOperatorTypes();
		trigger_plan = std::move(logi_trig);
	}
	// remove row_scope_binder
	PopScope();

	Identifier trigger_cte_name(string(TRIGGER_BODY_CTE_PREFIX) + "row_" + uuid_suffix);
	auto trigger_cte_idx = GenerateTableIndex();
	auto outer_query = std::move(bound.plan->children[1]);

	auto trigger_mat_cte =
	    make_uniq<LogicalMaterializedCTE>(trigger_cte_name, trigger_cte_idx, col_types.size(), std::move(trigger_plan),
	                                      std::move(outer_query), CTEMaterialize::CTE_MATERIALIZE_DEFAULT);
	trigger_mat_cte->ResolveOperatorTypes();

	bound.plan->children[1] = std::move(trigger_mat_cte);
	bound.plan->ResolveOperatorTypes();

	auto &properties = GetStatementProperties();
	properties.return_type = StatementReturnType::CHANGED_ROWS;
	return bound;
}

} // namespace duckdb
