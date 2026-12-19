#include "duckdb/parser/parsed_expression_iterator.hpp"

#include "duckdb/parser/expression/list.hpp"
#include "duckdb/parser/query_node.hpp"
#include "duckdb/parser/query_node/recursive_cte_node.hpp"
#include "duckdb/parser/query_node/select_node.hpp"
#include "duckdb/parser/query_node/set_operation_node.hpp"
#include "duckdb/parser/query_node/update_query_node.hpp"
#include "duckdb/parser/query_node/delete_query_node.hpp"
#include "duckdb/parser/query_node/insert_query_node.hpp"
#include "duckdb/parser/statement/insert_statement.hpp"
#include "duckdb/parser/query_node/merge_query_node.hpp"
#include "duckdb/parser/query_node/copy_query_node.hpp"
#include "duckdb/parser/parsed_data/copy_info.hpp"
#include "duckdb/parser/statement/merge_into_statement.hpp"
#include "duckdb/parser/tableref/list.hpp"
#include "duckdb/parser/tableref/match_recognize_ref.hpp"

namespace duckdb {

ConstChildrenView ParsedExpressionIterator::ChildrenInScope(const ParsedExpression &expr) {
	if (expr.GetExpressionType() != ExpressionType::LIST_QUANTIFIER) {
		return expr.Children();
	}
	ConstChildrenView children;
	children.Append(expr.Cast<OperatorExpression>().GetQuantifiedComparison().Left());
	return children;
}

ChildrenView ParsedExpressionIterator::ChildrenInScopeMutable(ParsedExpression &expr) {
	if (expr.GetExpressionType() != ExpressionType::LIST_QUANTIFIER) {
		return expr.ChildrenMutable();
	}
	ChildrenView children;
	children.Append(expr.Cast<OperatorExpression>().GetQuantifiedComparisonMutable().LeftMutable());
	return children;
}

void ParsedExpressionIterator::EnumerateChildren(const ParsedExpression &expression,
                                                 const std::function<void(const ParsedExpression &child)> &callback) {
	for (const auto &child : expression.Children()) {
		callback(child);
	}
}

void ParsedExpressionIterator::EnumerateChildren(ParsedExpression &expr,
                                                 const std::function<void(ParsedExpression &child)> &callback) {
	EnumerateChildren(expr, [&](unique_ptr<ParsedExpression> &child) {
		D_ASSERT(child);
		callback(*child);
	});
}

void ParsedExpressionIterator::EnumerateChildren(
    ParsedExpression &expr, const std::function<void(unique_ptr<ParsedExpression> &child)> &callback) {
	for (auto &child : expr.ChildrenMutable()) {
		callback(child);
	}
}

static void EnumerateModifierExpressions(QueryNode &node,
                                         const std::function<void(unique_ptr<ParsedExpression> &child)> &callback,
                                         bool include_limit) {
	for (auto &modifier : node.modifiers) {
		switch (modifier->type) {
		case ResultModifierType::LIMIT_MODIFIER: {
			if (!include_limit) {
				break;
			}
			auto &limit_modifier = modifier->Cast<LimitModifier>();
			if (limit_modifier.limit) {
				callback(limit_modifier.limit);
			}
			if (limit_modifier.offset) {
				callback(limit_modifier.offset);
			}
		} break;
		case ResultModifierType::LIMIT_BY_MODIFIER: {
			auto &limit_by_modifier = modifier->Cast<LimitByModifier>();
			callback(limit_by_modifier.limit);
			if (limit_by_modifier.offset) {
				callback(limit_by_modifier.offset);
			}
			for (auto &target : limit_by_modifier.targets) {
				callback(target);
			}
		} break;
		case ResultModifierType::ORDER_MODIFIER: {
			auto &order_modifier = modifier->Cast<OrderModifier>();
			for (auto &order : order_modifier.orders) {
				callback(order.expression);
			}
		} break;

		case ResultModifierType::DISTINCT_MODIFIER: {
			auto &distinct_modifier = modifier->Cast<DistinctModifier>();
			for (auto &target : distinct_modifier.distinct_on_targets) {
				callback(target);
			}
		} break;

		// do nothing
		default:
			break;
		}
	}
}

void ParsedExpressionIterator::EnumerateQueryNodeModifiers(
    QueryNode &node, const std::function<void(unique_ptr<ParsedExpression> &child)> &callback) {
	EnumerateModifierExpressions(node, callback, true);
}

namespace {

static bool CanBindByName(const ParsedExpression &expr) {
	switch (expr.GetExpressionClass()) {
	case ExpressionClass::COLUMN_REF:
	case ExpressionClass::FUNCTION:
	case ExpressionClass::SUBQUERY:
	case ExpressionClass::WINDOW:
		return true;
	case ExpressionClass::STAR: {
		auto &star = expr.Cast<StarExpression>();
		return star.IsColumns() || !star.RelationName().empty() || !star.ExcludeList().empty() ||
		       !star.ReplaceList().empty() || !star.RenameList().empty() || star.Expression();
	}
	default:
		for (auto &child : expr.Children()) {
			if (CanBindByName(child)) {
				return true;
			}
		}
		return false;
	}
}

static bool HasNamedModifiers(QueryNode &node) {
	bool found = false;
	// LIMIT and OFFSET bind in a separate scope without projection aliases.
	EnumerateModifierExpressions(
	    node, [&](unique_ptr<ParsedExpression> &expr) { found = found || CanBindByName(*expr); }, false);
	return found;
}

struct QueryExpressionIterator {
	using named_select_callback_t = std::function<void(SelectNode &, idx_t)>;
	const std::function<void(unique_ptr<ParsedExpression> &)> &expr_callback;
	const std::function<void(TableRef &)> &ref_callback;
	bool all_expressions;
	const std::function<void(QueryNode &)> &node_callback;
	optional_ptr<const named_select_callback_t> named_select_callback = nullptr;
	optional_ptr<QueryNode> scope = nullptr;

	void Visit(TableRef &ref);
	void Visit(QueryNode &node, bool output_names_used = true, idx_t aliased_columns = 0);
};

static void VisitSelectsInTableFunction(FunctionExpression &function,
                                        const QueryExpressionIterator::named_select_callback_t &callback);

void QueryExpressionIterator::Visit(TableRef &ref) {
	switch (ref.type) {
	case TableReferenceType::EXPRESSION_LIST: {
		auto &el_ref = ref.Cast<ExpressionListRef>();
		for (idx_t i = 0; i < el_ref.values.size(); i++) {
			for (idx_t j = 0; j < el_ref.values[i].size(); j++) {
				expr_callback(el_ref.values[i][j]);
			}
		}
		break;
	}
	case TableReferenceType::JOIN: {
		auto &j_ref = ref.Cast<JoinRef>();
		Visit(*j_ref.left);
		Visit(*j_ref.right);
		if (j_ref.condition) {
			expr_callback(j_ref.condition);
		}
		for (auto &column : j_ref.duplicate_eliminated_columns) {
			expr_callback(column);
		}
		if (j_ref.ranking_expression) {
			expr_callback(j_ref.ranking_expression);
		}
		break;
	}
	case TableReferenceType::PIVOT: {
		auto &p_ref = ref.Cast<PivotRef>();
		Visit(*p_ref.source);
		for (auto &aggr : p_ref.aggregates) {
			expr_callback(aggr);
		}
		for (auto &pivot : p_ref.pivots) {
			for (auto &expr : pivot.pivot_expressions) {
				expr_callback(expr);
			}
			for (auto &entry : pivot.entries) {
				if (entry.expr) {
					expr_callback(entry.expr);
				}
			}
			if (pivot.subquery) {
				Visit(*pivot.subquery);
			}
		}
		break;
	}
	case TableReferenceType::SUBQUERY: {
		auto &sq_ref = ref.Cast<SubqueryRef>();
		Visit(*sq_ref.subquery->node, true, sq_ref.column_name_alias.size());
		break;
	}
	case TableReferenceType::TABLE_FUNCTION: {
		auto &tf_ref = ref.Cast<TableFunctionRef>();
		if (named_select_callback && tf_ref.function->GetExpressionClass() == ExpressionClass::FUNCTION) {
			VisitSelectsInTableFunction(tf_ref.function->Cast<FunctionExpression>(), *named_select_callback);
		} else {
			expr_callback(tf_ref.function);
		}
		if (all_expressions && tf_ref.subquery) {
			Visit(*tf_ref.subquery->node);
		}
		break;
	}
	case TableReferenceType::MATCH_RECOGNIZE: {
		auto &mr_ref = ref.Cast<MatchRecognizeRef>();
		for (auto &expr : mr_ref.config->partition_expressions) {
			expr_callback(expr);
		}
		for (auto &order : mr_ref.config->order_by_expressions) {
			expr_callback(order.expression);
		}
		for (auto &expr : mr_ref.config->measures_expression_list) {
			expr_callback(expr);
		}
		for (auto &expr : mr_ref.config->defines_expression_list) {
			expr_callback(expr);
		}
		if (mr_ref.config->pattern) {
			expr_callback(mr_ref.config->pattern);
		}
		if (mr_ref.input) {
			Visit(*mr_ref.input);
		}
		break;
	}
	case TableReferenceType::SHOW_REF: {
		auto &show_ref = ref.Cast<ShowRef>();
		if (show_ref.query) {
			Visit(*show_ref.query);
		}
		break;
	}
	case TableReferenceType::BASE_TABLE: {
		auto &base_ref = ref.Cast<BaseTableRef>();
		if (base_ref.at_clause && base_ref.at_clause->ExpressionMutable()) {
			expr_callback(base_ref.at_clause->ExpressionMutable());
		}
		break;
	}
	case TableReferenceType::EMPTY_FROM:
	case TableReferenceType::COLUMN_DATA:
	case TableReferenceType::DELIM_GET:
		// these TableRefs do not need to be unfolded
		break;
	case TableReferenceType::INVALID:
	case TableReferenceType::CTE:
	case TableReferenceType::BOUND_TABLE_REF:
		throw NotImplementedException("TableRef type not implemented for traversal");
	}
	ref_callback(ref);
}

void QueryExpressionIterator::Visit(QueryNode &node, bool output_names_used, idx_t aliased_columns) {
	if (scope && !RefersToSameObject(*scope, node)) {
		return;
	}
	switch (node.type) {
	case QueryNodeType::RECURSIVE_CTE_NODE: {
		auto &rcte_node = node.Cast<RecursiveCTENode>();
		if (all_expressions) {
			for (auto &expr : rcte_node.key_targets) {
				expr_callback(expr);
			}
		}
		Visit(*rcte_node.left, output_names_used, MaxValue<idx_t>(aliased_columns, rcte_node.aliases.size()));
		Visit(*rcte_node.right, false);
		break;
	}
	case QueryNodeType::SELECT_NODE: {
		auto &sel_node = node.Cast<SelectNode>();
		// SELECT clauses can reference explicit aliases, but not inferred projection names.
		if (named_select_callback && output_names_used) {
			(*named_select_callback)(sel_node, aliased_columns);
		}
		for (idx_t i = 0; i < sel_node.select_list.size(); i++) {
			expr_callback(sel_node.select_list[i]);
		}
		for (idx_t i = 0; i < sel_node.groups.group_expressions.size(); i++) {
			expr_callback(sel_node.groups.group_expressions[i]);
		}
		if (sel_node.where_clause) {
			expr_callback(sel_node.where_clause);
		}
		if (sel_node.having) {
			expr_callback(sel_node.having);
		}
		if (sel_node.qualify) {
			expr_callback(sel_node.qualify);
		}

		if (sel_node.from_table) {
			Visit(*sel_node.from_table);
		}
		break;
	}
	case QueryNodeType::SET_OPERATION_NODE: {
		auto &setop_node = node.Cast<SetOperationNode>();
		const bool combines_names = setop_node.setop_type == SetOperationType::UNION_BY_NAME ||
		                            (named_select_callback && HasNamedModifiers(node));
		for (idx_t i = 0; i < setop_node.children.size(); i++) {
			Visit(*setop_node.children[i], combines_names || (output_names_used && i == 0),
			      combines_names ? 0 : aliased_columns);
		}
		break;
	}
	case QueryNodeType::UPDATE_QUERY_NODE: {
		auto &upd_node = node.Cast<UpdateQueryNode>();
		if (upd_node.table) {
			Visit(*upd_node.table);
		}
		if (upd_node.from_table) {
			Visit(*upd_node.from_table);
		}
		if (upd_node.set_info) {
			for (auto &expr : upd_node.set_info->expressions) {
				expr_callback(expr);
			}
			if (upd_node.set_info->condition) {
				expr_callback(upd_node.set_info->condition);
			}
		}
		for (auto &expr : upd_node.returning_list) {
			expr_callback(expr);
		}
		break;
	}
	case QueryNodeType::DELETE_QUERY_NODE: {
		auto &del_node = node.Cast<DeleteQueryNode>();
		if (del_node.table) {
			Visit(*del_node.table);
		}
		for (auto &using_clause : del_node.using_clauses) {
			Visit(*using_clause);
		}
		if (del_node.condition) {
			expr_callback(del_node.condition);
		}
		for (auto &expr : del_node.returning_list) {
			expr_callback(expr);
		}
		break;
	}
	case QueryNodeType::INSERT_QUERY_NODE: {
		auto &ins_node = node.Cast<InsertQueryNode>();
		if (ins_node.select_statement) {
			Visit(*ins_node.select_statement->node);
		}
		if (ins_node.table_ref) {
			Visit(*ins_node.table_ref);
		}
		for (auto &expr : ins_node.returning_list) {
			expr_callback(expr);
		}
		if (ins_node.on_conflict_info && ins_node.on_conflict_info->set_info) {
			for (auto &expr : ins_node.on_conflict_info->set_info->expressions) {
				expr_callback(expr);
			}
			if (ins_node.on_conflict_info->set_info->condition) {
				expr_callback(ins_node.on_conflict_info->set_info->condition);
			}
		}
		if (ins_node.on_conflict_info && ins_node.on_conflict_info->condition) {
			expr_callback(ins_node.on_conflict_info->condition);
		}
		break;
	}
	case QueryNodeType::MERGE_QUERY_NODE: {
		auto &merge_node = node.Cast<MergeQueryNode>();
		if (merge_node.target) {
			Visit(*merge_node.target);
		}
		if (merge_node.source) {
			Visit(*merge_node.source);
		}
		if (merge_node.join_condition) {
			expr_callback(merge_node.join_condition);
		}
		for (auto &entry : merge_node.actions) {
			for (auto &action : entry.second) {
				if (action->condition) {
					expr_callback(action->condition);
				}
				if (action->update_info) {
					for (auto &expr : action->update_info->expressions) {
						expr_callback(expr);
					}
					if (action->update_info->condition) {
						expr_callback(action->update_info->condition);
					}
				}
				for (auto &expr : action->expressions) {
					expr_callback(expr);
				}
			}
		}
		for (auto &expr : merge_node.returning_list) {
			expr_callback(expr);
		}
		break;
	}
	case QueryNodeType::COPY_QUERY_NODE: {
		auto &copy_node = node.Cast<CopyQueryNode>();
		auto &copy_info = *copy_node.info;
		if (copy_info.select_statement) {
			Visit(*copy_info.select_statement);
		}
		if (copy_info.file_path_expression) {
			expr_callback(copy_info.file_path_expression);
		}
		for (auto &option : copy_info.parsed_options) {
			if (option.second) {
				expr_callback(option.second);
			}
		}
		break;
	}
	default:
		throw NotImplementedException("QueryNode type not implemented for traversal");
	}

	if (!node.modifiers.empty()) {
		ParsedExpressionIterator::EnumerateQueryNodeModifiers(node, expr_callback);
	}

	for (auto &kv : node.cte_map.map) {
		if (all_expressions) {
			for (auto &expr : kv.second->key_targets) {
				expr_callback(expr);
			}
			for (auto &expr : kv.second->payload_aggregates) {
				expr_callback(expr);
			}
		}
		if (kv.second->query_node) {
			Visit(*kv.second->query_node, true, kv.second->aliases.size());
		}
	}
	node_callback(node);
}

} // namespace

void ParsedExpressionIterator::EnumerateExpressionsInScope(
    QueryNode &node, const std::function<void(unique_ptr<ParsedExpression> &)> &callback) {
	QueryExpressionIterator {callback, DefaultRefCallback, true, DefaultNodeCallback, nullptr, node}.Visit(node);
}

void ParsedExpressionIterator::EnumerateTableRefChildren(
    TableRef &ref, const std::function<void(unique_ptr<ParsedExpression> &child)> &expr_callback,
    const std::function<void(TableRef &ref)> &ref_callback) {
	QueryExpressionIterator {expr_callback, ref_callback, false, DefaultNodeCallback}.Visit(ref);
}

void ParsedExpressionIterator::EnumerateQueryNodeChildren(
    QueryNode &node, const std::function<void(unique_ptr<ParsedExpression> &child)> &expr_callback,
    const std::function<void(TableRef &ref)> &ref_callback) {
	QueryExpressionIterator {expr_callback, ref_callback, false, DefaultNodeCallback}.Visit(node);
}

void ParsedExpressionIterator::EnumerateQueryNodeChildren(
    QueryNode &node, const std::function<void(unique_ptr<ParsedExpression> &child)> &expr_callback,
    const std::function<void(TableRef &ref)> &ref_callback, const std::function<void(QueryNode &node)> &node_callback) {
	QueryExpressionIterator {expr_callback, ref_callback, false, node_callback}.Visit(node);
}

void ParsedExpressionIterator::EnumerateAllQueryNodeChildren(
    QueryNode &node, const std::function<void(unique_ptr<ParsedExpression> &child)> &expr_callback) {
	QueryExpressionIterator {expr_callback, DefaultRefCallback, true, DefaultNodeCallback}.Visit(node);
}

void ParsedExpressionIterator::EnumerateAllQueryNodeChildren(
    QueryNode &node, const std::function<void(unique_ptr<ParsedExpression> &child)> &expr_callback,
    const std::function<void(TableRef &ref)> &ref_callback, const std::function<void(QueryNode &node)> &node_callback) {
	QueryExpressionIterator {expr_callback, ref_callback, true, node_callback}.Visit(node);
}

namespace {

static void VisitNamedSelects(QueryNode &node, const QueryExpressionIterator::named_select_callback_t &callback,
                              bool output_names_used);

static void VisitSelectsInExpression(ParsedExpression &expr,
                                     const QueryExpressionIterator::named_select_callback_t &callback,
                                     bool subquery_output_names_used = false) {
	if (expr.GetExpressionClass() == ExpressionClass::SUBQUERY) {
		auto &subquery = expr.Cast<SubqueryExpression>().Subquery();
		VisitNamedSelects(*subquery->node, callback, subquery_output_names_used);
	}
	for (auto &child : expr.ChildrenMutable()) {
		VisitSelectsInExpression(*child, callback);
	}
}

static void VisitSelectsInTableFunction(FunctionExpression &function,
                                        const QueryExpressionIterator::named_select_callback_t &callback) {
	auto &arguments = function.GetArgumentsMutable();
	auto argument = arguments.begin();
	for (auto &child : function.ChildrenMutable()) {
		bool subquery_output_names_used = false;
		if (argument != arguments.end() && &child == &argument->GetExpressionMutable()) {
			// A direct subquery argument can supply a table whose column names the function publishes.
			subquery_output_names_used = true;
			++argument;
		}
		VisitSelectsInExpression(*child, callback, subquery_output_names_used);
	}
}

static void VisitNamedSelects(QueryNode &node, const QueryExpressionIterator::named_select_callback_t &callback,
                              bool output_names_used) {
	const std::function<void(unique_ptr<ParsedExpression> &)> visit_expression =
	    [&](unique_ptr<ParsedExpression> &expr) {
		    VisitSelectsInExpression(*expr, callback);
	    };
	const std::function<void(TableRef &)> visit_ref = [](TableRef &) {
	};
	const std::function<void(QueryNode &)> visit_node = [](QueryNode &) {
	};
	QueryExpressionIterator {visit_expression, visit_ref, true, visit_node, callback}.Visit(node, output_names_used);
}

} // namespace

void ParsedExpressionIterator::EnumerateNamedSelects(
    QueryNode &node, const std::function<void(SelectNode &, idx_t aliased_columns)> &callback, bool output_names_used) {
	VisitNamedSelects(node, callback, output_names_used);
}

void ParsedExpressionIterator::EnumerateNamedSelects(
    ParsedExpression &expr, const std::function<void(SelectNode &, idx_t aliased_columns)> &callback) {
	VisitSelectsInExpression(expr, callback);
}

void ParsedExpressionIterator::EnumerateQueryNodes(QueryNode &node,
                                                   const std::function<void(QueryNode &node)> &callback) {
	std::function<void(unique_ptr<ParsedExpression> &)> expr_callback = [&](unique_ptr<ParsedExpression> &expr) {
		EnumerateQueryNodes(*expr, callback);
	};
	QueryExpressionIterator {expr_callback, DefaultRefCallback, true, callback}.Visit(node);
}

void ParsedExpressionIterator::EnumerateQueryNodes(const ParsedExpression &expression,
                                                   const std::function<void(QueryNode &node)> &callback) {
	// a work list instead of recursion, the expression tree is user data
	vector<reference<const ParsedExpression>> work;
	work.emplace_back(expression);
	while (!work.empty()) {
		auto &expr = work.back().get();
		work.pop_back();
		if (expr.GetExpressionClass() == ExpressionClass::SUBQUERY) {
			EnumerateQueryNodes(*expr.Cast<SubqueryExpression>().Subquery()->node, callback);
		}
		EnumerateChildren(expr, [&](const ParsedExpression &child) { work.emplace_back(child); });
	}
}

void ParsedExpressionIterator::VisitExpressionClass(
    const ParsedExpression &expr, ExpressionClass expr_class,
    const std::function<void(const ParsedExpression &child)> &callback) {
	if (expr.GetExpressionClass() == expr_class) {
		callback(expr);
		return;
	}
	ParsedExpressionIterator::EnumerateChildren(
	    expr, [&](const ParsedExpression &child) { VisitExpressionClass(child, expr_class, callback); });
}

void ParsedExpressionIterator::VisitExpressionClassMutable(
    ParsedExpression &expr, ExpressionClass expr_class, const std::function<void(ParsedExpression &child)> &callback) {
	if (expr.GetExpressionClass() == expr_class) {
		callback(expr);
		return;
	}
	ParsedExpressionIterator::EnumerateChildren(
	    expr, [&](ParsedExpression &child) { VisitExpressionClassMutable(child, expr_class, callback); });
}

} // namespace duckdb
