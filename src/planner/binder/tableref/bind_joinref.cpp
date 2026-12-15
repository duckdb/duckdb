#include "duckdb/parser/tableref/joinref.hpp"
#include "duckdb/parser/tableref/basetableref.hpp"
#include "duckdb/parser/tableref/subqueryref.hpp"
#include "duckdb/parser/query_node/select_node.hpp"
#include "duckdb/parser/result_modifier.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/expression_binder/where_binder.hpp"
#include "duckdb/planner/tableref/bound_joinref.hpp"
#include "duckdb/parser/expression/comparison_expression.hpp"
#include "duckdb/parser/expression/columnref_expression.hpp"
#include "duckdb/parser/expression/constant_expression.hpp"
#include "duckdb/parser/expression/conjunction_expression.hpp"
#include "duckdb/parser/expression/operator_expression.hpp"
#include "duckdb/parser/expression/star_expression.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/case_insensitive_map.hpp"
#include "duckdb/planner/expression_binder/lateral_binder.hpp"
#include "duckdb/planner/query_node/bound_select_node.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_operator_expression.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/planner/operator/logical_filter.hpp"
#include "duckdb/planner/operator/logical_limit.hpp"
#include "duckdb/planner/operator/logical_nearest_join.hpp"
#include "duckdb/planner/operator/logical_order.hpp"
#include "duckdb/planner/operator/logical_projection.hpp"
#include "duckdb/planner/expression/bound_conjunction_expression.hpp"

namespace duckdb {

static unique_ptr<Expression> BindColumn(Binder &binder, ClientContext &context, const BindingAlias &alias,
                                         const Identifier &column_name) {
	auto expr = make_uniq_base<ParsedExpression, ColumnRefExpression>(column_name, alias);
	ExpressionBinder expr_binder(binder, context);
	return expr_binder.Bind(*expr);
}

//! Build the bound comparison of a USING/NATURAL column. Each side is bound against its own binder,
//! which is why the condition is built bound rather than as a parsed expression.
static unique_ptr<Expression> AddCondition(ClientContext &context, Binder &left_binder, Binder &right_binder,
                                           const BindingAlias &left_alias, const BindingAlias &right_alias,
                                           const Identifier &column_name, ExpressionType type) {
	ExpressionBinder expr_binder(left_binder, context);
	auto left = BindColumn(left_binder, context, left_alias, column_name);
	auto right = BindColumn(right_binder, context, right_alias, column_name);
	ErrorData error;
	auto condition = expr_binder.CreateBoundComparison(type, std::move(left), std::move(right), error);
	if (!condition) {
		error.Throw();
	}
	return condition;
}

bool Binder::TryFindBinding(const Identifier &using_column, const string &join_side, BindingAlias &result) {
	// for each using column, get the matching binding
	auto bindings = bind_context.GetMatchingBindings(using_column);
	if (bindings.empty()) {
		return false;
	}
	// find the join binding
	for (auto &binding : bindings) {
		if (result.IsSet()) {
			string error = "Column name \"";
			error += using_column;
			error += "\" is ambiguous: it exists more than once on ";
			error += join_side;
			error += " side of join.\nCandidates:";
			for (auto &binding_ref : bindings) {
				auto &other_binding = binding_ref.get();
				error += "\n\t";
				error += other_binding.GetAlias();
				error += ".";
				error += bind_context.GetActualColumnName(other_binding, using_column);
			}
			throw BinderException(error);
		} else {
			result = binding.get().GetBindingAlias();
		}
	}
	return true;
}

BindingAlias Binder::FindBinding(const Identifier &using_column, const string &join_side) {
	BindingAlias result;
	if (!TryFindBinding(using_column, join_side, result)) {
		throw BinderException("Column %s does not exist on %s side of join!", using_column, join_side);
	}
	return result;
}

static void AddUsingBindings(UsingColumnSet &set, optional_ptr<UsingColumnSet> input_set,
                             const BindingAlias &input_binding) {
	if (input_set) {
		for (auto &entry : input_set->bindings) {
			set.bindings.push_back(entry);
		}
	} else {
		set.bindings.push_back(input_binding);
	}
}

static void SetPrimaryBinding(UsingColumnSet &set, JoinType join_type, const BindingAlias &left_binding,
                              const BindingAlias &right_binding) {
	switch (join_type) {
	case JoinType::LEFT:
	case JoinType::INNER:
	case JoinType::SEMI:
	case JoinType::ANTI:
		set.primary_binding = left_binding;
		break;
	case JoinType::RIGHT:
	case JoinType::RIGHT_SEMI:
	case JoinType::RIGHT_ANTI:
		set.primary_binding = right_binding;
		break;
	default:
		break;
	}
}

BindingAlias Binder::RetrieveUsingBinding(Binder &current_binder, optional_ptr<UsingColumnSet> current_set,
                                          const Identifier &using_column, const string &join_side) {
	BindingAlias binding;
	if (!current_set) {
		binding = current_binder.FindBinding(using_column, join_side);
	} else {
		binding = current_set->primary_binding;
	}
	return binding;
}

static vector<Identifier> RemoveDuplicateUsingColumns(const vector<Identifier> &using_columns) {
	vector<Identifier> result;
	identifier_set_t handled_columns;
	for (auto &using_column : using_columns) {
		if (handled_columns.find(using_column) == handled_columns.end()) {
			handled_columns.insert(using_column);
			result.push_back(using_column);
		}
	}
	return result;
}

BoundStatement Binder::BindJoin(Binder &parent_binder, TableRef &ref) {
	unnamed_subquery_index = parent_binder.unnamed_subquery_index;
	auto result = Bind(ref);
	parent_binder.unnamed_subquery_index = unnamed_subquery_index;
	return result;
}

//! The name under which the target of a NEAREST BY join remains visible to the outer query
static Identifier GetNearestTargetAlias(const TableRef &target) {
	if (!target.alias.empty()) {
		return target.alias;
	}
	if (target.type == TableReferenceType::BASE_TABLE) {
		return target.Cast<BaseTableRef>().Table();
	}
	return Identifier();
}

BoundStatement Binder::BindNearestJoin(JoinRef &ref) {
	auto join = make_uniq<BoundJoinRef>(JoinRefType::REGULAR);
	join->type = ref.type;
	join->delim_flipped = false;
	join->left_binder = Binder::CreateBinder(context, this);
	join->right_binder = Binder::CreateBinder(context, this);
	auto &left_binder = *join->left_binder;
	auto &right_binder = *join->right_binder;
	left_binder.from_clause_lateral_scopes = from_clause_lateral_scopes;
	right_binder.from_clause_lateral_scopes = from_clause_lateral_scopes + 1;

	join->left = left_binder.BindJoin(*this, *ref.left);
	unique_ptr<Expression> ranking;
	bool correlated_target;
	{
		LateralBinder lateral_binder(left_binder, context);
		right_binder.BeginSubqueryBind(left_binder, lateral_binder);
		join->right = right_binder.BindJoin(*this, *ref.right);
		correlated_target = !right_binder.correlated_columns.empty();
		// names in the ranking resolve to the target before the left side
		WhereBinder ranking_binder(right_binder, context);
		ranking_binder.target_type = LogicalType::INVALID;
		ranking = ranking_binder.Bind(*ref.ranking_expression);
		right_binder.FinishSubqueryBind();
	}
	join->correlated_columns = right_binder.correlated_columns;
	bool references_parent = !left_binder.correlated_columns.empty();
	for (auto &correlated : join->correlated_columns) {
		if (correlated.depth == 1) {
			join->lateral = true;
		} else {
			references_parent = true;
		}
	}

	BoundStatement result;
	result.types = join->left.types;
	result.names = join->left.names;
	// A LogicalNearestJoin ranks the pairs of two independent inputs, and evaluates the ranking once per pair.
	// A ranking that does not reference the left side only has to rank the target once.
	// Volatile inputs are evaluated per row of an outer query, which the operator cannot be flattened for.
	const bool plan_operator = join->lateral && !correlated_target && !references_parent && !ranking->HasSubquery() &&
	                           !ranking->IsVolatile() && !join->left.plan->HasVolatileExpressions() &&
	                           !join->right.plan->HasVolatileExpressions();
	if (plan_operator) {
		ExpressionIterator::VisitExpressionMutable<BoundColumnRefExpression>(
		    ranking, [&](BoundColumnRefExpression &col, unique_ptr<Expression> &expr) {
			    if (col.Depth() == 1) {
				    auto left_ref = col.WithDepth(0);
				    expr = std::move(left_ref);
			    }
		    });
		auto nearest_join = make_uniq<LogicalNearestJoin>(ref.type, std::move(ranking), ref.nearest_count,
		                                                  ref.nearest_order_type, ref.nearest_approx);
		nearest_join->children.push_back(std::move(join->left.plan));
		nearest_join->children.push_back(std::move(join->right.plan));
		if (ref.type == JoinType::LEFT) {
			for (auto &binding : right_binder.bind_context.GetBindingsList()) {
				binding->SetNullExtended(*nearest_join->children[1]);
			}
		}
		bind_context.AddContext(std::move(left_binder.bind_context));
		bind_context.AddContext(std::move(right_binder.bind_context));
		result.types.insert(result.types.end(), join->right.types.begin(), join->right.types.end());
		result.names.insert(result.names.end(), join->right.names.begin(), join->right.names.end());
		result.plan = std::move(nearest_join);
		return result;
	}

	// Otherwise join the left side with the top-k rows of the target, like the lateral join
	//   <left> JOIN (SELECT * FROM <target> WHERE <ranking> IS NOT NULL
	//                ORDER BY <ranking> LIMIT <k>) <target_alias> ON TRUE
	StarExpression star;
	vector<unique_ptr<ParsedExpression>> target_columns;
	right_binder.bind_context.GenerateAllColumnExpressions(star, target_columns);
	vector<Identifier> target_names;
	vector<LogicalType> target_types;
	vector<unique_ptr<Expression>> select_list;
	ExpressionBinder target_binder(right_binder, context);
	for (auto &column : target_columns) {
		auto bound_column = target_binder.Bind(*column);
		target_names.push_back(column->GetName());
		target_types.push_back(bound_column->GetReturnType());
		select_list.push_back(std::move(bound_column));
	}
	const auto ranking_type = ranking->GetReturnType();
	const auto projection_index = GenerateTableIndex();
	const ColumnBinding ranking_binding(projection_index, ProjectionIndex(select_list.size()));
	PlanSubqueries(ranking, join->right.plan);
	select_list.push_back(std::move(ranking));
	unique_ptr<LogicalOperator> target = make_uniq<LogicalProjection>(projection_index, std::move(select_list));
	target->AddChild(std::move(join->right.plan));

	auto is_not_null = make_uniq<BoundOperatorExpression>(ExpressionType::OPERATOR_IS_NOT_NULL, LogicalType::BOOLEAN);
	is_not_null->GetChildrenMutable().push_back(make_uniq<BoundColumnRefExpression>(ranking_type, ranking_binding));
	auto filter = make_uniq<LogicalFilter>(std::move(is_not_null));
	filter->AddChild(std::move(target));

	unique_ptr<Expression> sort_key = make_uniq<BoundColumnRefExpression>(ranking_type, ranking_binding);
	ExpressionBinder::PushCollation(context, sort_key, ranking_type);
	vector<BoundOrderByNode> orders;
	orders.emplace_back(ref.nearest_order_type, OrderByNullType::NULLS_LAST, std::move(sort_key));
	auto order = make_uniq<LogicalOrder>(std::move(orders));
	order->AddChild(std::move(filter));
	auto limit = make_uniq<LogicalLimit>(BoundLimitNode::ConstantValue(NumericCast<int64_t>(ref.nearest_count)),
	                                     BoundLimitNode());
	limit->AddChild(std::move(order));

	const auto target_index = GenerateTableIndex();
	vector<unique_ptr<Expression>> output_list;
	for (idx_t i = 0; i < target_types.size(); i++) {
		output_list.push_back(
		    make_uniq<BoundColumnRefExpression>(target_types[i], ColumnBinding(projection_index, ProjectionIndex(i))));
	}
	join->right.plan = make_uniq<LogicalProjection>(target_index, std::move(output_list));
	join->right.plan->AddChild(std::move(limit));
	join->condition = make_uniq<BoundConstantExpression>(Value::BOOLEAN(true));

	auto target_alias = GetNearestTargetAlias(*ref.right);
	if (target_alias.empty()) {
		auto index = unnamed_subquery_index++;
		target_alias = "unnamed_subquery";
		if (index > 1) {
			target_alias = Identifier(target_alias + to_string(index));
		}
	}
	bind_context.AddContext(std::move(left_binder.bind_context));
	target_names = BindContext::AliasColumnNames(target_alias, target_names, vector<Identifier>());
	bind_context.AddGenericBinding(target_index, target_alias, target_names, target_types);
	if (ref.type == JoinType::LEFT) {
		for (auto &binding : bind_context.GetBindingsList()) {
			if (binding->GetIndex() == target_index) {
				binding->SetNullExtended(*join->right.plan);
			}
		}
	}
	// correlations with the parent binder, the lateral binder adds a level to those of the right side
	for (const auto &col : left_binder.correlated_columns) {
		if (col.depth >= 1) {
			AddCorrelatedColumn(col);
		}
	}
	for (auto col : right_binder.correlated_columns) {
		if (col.depth > 1) {
			col.depth--;
			AddCorrelatedColumn(col);
		}
	}
	result.types.insert(result.types.end(), target_types.begin(), target_types.end());
	result.names.insert(result.names.end(), target_names.begin(), target_names.end());
	result.plan = CreatePlan(*join);
	return result;
}

BoundStatement Binder::Bind(JoinRef &ref) {
	if (ref.ref_type == JoinRefType::NEAREST) {
		return BindNearestJoin(ref);
	}
	auto result = make_uniq<BoundJoinRef>(ref.ref_type);
	result->left_binder = Binder::CreateBinder(context, this);
	result->right_binder = Binder::CreateBinder(context, this);
	auto &left_binder = *result->left_binder;
	auto &right_binder = *result->right_binder;
	// the right side can see the left side, and every FROM item the left side of an enclosing join can see
	left_binder.from_clause_lateral_scopes = from_clause_lateral_scopes;
	right_binder.from_clause_lateral_scopes = from_clause_lateral_scopes + 1;

	result->type = ref.type;
	result->left = left_binder.BindJoin(*this, *ref.left);
	result->delim_flipped = ref.delim_flipped;

	{
		LateralBinder lateral_binder(left_binder, context);

		right_binder.BeginSubqueryBind(left_binder, lateral_binder);
		result->right = right_binder.BindJoin(*this, *ref.right);
		if (!ref.duplicate_eliminated_columns.empty()) {
			if (ref.delim_flipped) {
				// We gotta use the expression binder of the right side
				ExpressionBinder expr_binder(right_binder, context);
				for (auto &col : ref.duplicate_eliminated_columns) {
					result->duplicate_eliminated_columns.emplace_back(expr_binder.Bind(*col));
				}
			} else {
				// We use the left side
				ExpressionBinder expr_binder(left_binder, context);
				for (auto &col : ref.duplicate_eliminated_columns) {
					result->duplicate_eliminated_columns.emplace_back(expr_binder.Bind(*col));
				}
			}
		}
		right_binder.FinishSubqueryBind();
		bool is_lateral = false;
		// Store the correlated columns in the right binder in bound ref for planning of LATERALs
		// Ignore the correlated columns in the left binder, flattening handles those correlations
		result->correlated_columns = right_binder.correlated_columns;
		// Find correlations for the current join
		for (auto &cor_col : result->correlated_columns) {
			if (cor_col.depth == 1) {
				// Depth 1 indicates columns binding from the left indicating a lateral join
				is_lateral = true;
				break;
			}
		}
		result->lateral = is_lateral;
		if (result->lateral) {
			// lateral join: can only be an INNER or LEFT join
			if (result->type != JoinType::INNER && result->type != JoinType::LEFT) {
				throw BinderException("The combining JOIN type must be INNER or LEFT for a LATERAL reference");
			}
		}
	}

	vector<unique_ptr<Expression>> extra_conditions;
	vector<Identifier> extra_using_columns;
	switch (ref.ref_type) {
	case JoinRefType::NATURAL: {
		// natural join, figure out which column names are present in both sides of the join
		// first bind the left hand side and get a list of all the tables and column names
		identifier_set_t lhs_columns;
		auto &lhs_binding_list = left_binder.bind_context.GetBindingsList();
		for (auto &binding : lhs_binding_list) {
			for (auto &column_name : binding->GetColumnNames()) {
				lhs_columns.insert(column_name);
			}
		}
		// now bind the rhs
		for (auto &column_name : lhs_columns) {
			auto right_using_binding = right_binder.bind_context.GetUsingBinding(column_name);

			BindingAlias right_binding;
			// loop over the set of lhs columns, and figure out if there is a table in the rhs with the same name
			if (!right_using_binding) {
				if (!right_binder.TryFindBinding(column_name, "right", right_binding)) {
					// no match found for this column on the rhs: skip
					continue;
				}
			}
			extra_using_columns.push_back(column_name);
		}
		if (extra_using_columns.empty()) {
			// no matching bindings found in natural join: throw an exception
			string error_msg = "No columns found to join on in NATURAL JOIN.\n";
			error_msg += "Use CROSS JOIN if you intended for this to be a cross-product.";
			// gather all left/right candidates
			string left_candidates, right_candidates;
			auto &rhs_binding_list = right_binder.bind_context.GetBindingsList();
			for (auto &binding_ref : lhs_binding_list) {
				auto &binding = *binding_ref;
				for (auto &column_name : binding.GetColumnNames()) {
					if (!left_candidates.empty()) {
						left_candidates += ", ";
					}
					left_candidates += binding.GetAlias() + "." + column_name;
				}
			}
			for (auto &binding_ref : rhs_binding_list) {
				auto &binding = *binding_ref;
				for (auto &column_name : binding.GetColumnNames()) {
					if (!right_candidates.empty()) {
						right_candidates += ", ";
					}
					right_candidates += binding.GetAlias() + "." + column_name;
				}
			}
			error_msg += "\n   Left candidates: " + left_candidates;
			error_msg += "\n   Right candidates: " + right_candidates;
			throw BinderException(ref, error_msg);
		}
		break;
	}
	case JoinRefType::REGULAR:
	case JoinRefType::ASOF:
		if (!ref.using_columns.empty()) {
			// USING columns
			D_ASSERT(!result->condition);
			extra_using_columns = ref.using_columns;
		}
		break;

	case JoinRefType::CROSS:
	case JoinRefType::POSITIONAL:
	case JoinRefType::DEPENDENT:
		break;
	case JoinRefType::NEAREST:
		throw InternalException("NEAREST BY should have been rewritten by BindNearestJoin");
	}
	extra_using_columns = RemoveDuplicateUsingColumns(extra_using_columns);

	if (!extra_using_columns.empty()) {
		auto left_using_bindings = vector<optional_ptr<UsingColumnSet>>::WithCapacity(extra_using_columns.size());
		auto right_using_bindings = vector<optional_ptr<UsingColumnSet>>::WithCapacity(extra_using_columns.size());
		extra_conditions.reserve(extra_conditions.size() + extra_using_columns.size());
		for (idx_t i = 0; i < extra_using_columns.size(); i++) {
			auto &using_column = extra_using_columns[i];
			// we check if there is ALREADY a using column of the same name in the left and right set
			// this can happen if we chain USING clauses
			// e.g. x JOIN y USING (c) JOIN z USING (c)
			auto left_using_binding = left_binder.bind_context.GetUsingBinding(using_column);
			auto right_using_binding = right_binder.bind_context.GetUsingBinding(using_column);
			if (!left_using_binding) {
				left_binder.bind_context.GetMatchingBinding(using_column);
			}
			if (!right_using_binding) {
				right_binder.bind_context.GetMatchingBinding(using_column);
			}
			left_using_bindings.push_back(left_using_binding);
			right_using_bindings.push_back(right_using_binding);
		}

		for (idx_t i = 0; i < extra_using_columns.size(); i++) {
			auto &using_column = extra_using_columns[i];
			BindingAlias left_binding;
			BindingAlias right_binding;

			auto set = make_uniq<UsingColumnSet>();
			auto &left_using_binding = left_using_bindings[i];
			auto &right_using_binding = right_using_bindings[i];
			left_binding = RetrieveUsingBinding(left_binder, left_using_binding, using_column, "left");
			right_binding = RetrieveUsingBinding(right_binder, right_using_binding, using_column, "right");

			// Last column of ASOF JOIN ... USING is >=
			const auto type = (ref.ref_type == JoinRefType::ASOF && i == extra_using_columns.size() - 1)
			                      ? ExpressionType::COMPARE_GREATERTHANOREQUALTO
			                      : ExpressionType::COMPARE_EQUAL;

			extra_conditions.push_back(
			    AddCondition(context, left_binder, right_binder, left_binding, right_binding, using_column, type));

			AddUsingBindings(*set, left_using_binding, left_binding);
			AddUsingBindings(*set, right_using_binding, right_binding);
			SetPrimaryBinding(*set, result->type, left_binding, right_binding);
			bind_context.TransferUsingBinding(left_binder.bind_context, left_using_binding, *set, using_column);
			bind_context.TransferUsingBinding(right_binder.bind_context, right_using_binding, *set, using_column);
			AddUsingBindingSet(std::move(set));
		}
	}

	// a positional join pads the shorter side with NULLs
	const bool full_outer = result->type == JoinType::OUTER || ref.ref_type == JoinRefType::POSITIONAL;
	if (result->type == JoinType::LEFT || full_outer) {
		for (auto &binding : right_binder.bind_context.GetBindingsList()) {
			binding->SetNullExtended(*result->right.plan);
		}
	}
	if (result->type == JoinType::RIGHT || full_outer) {
		for (auto &binding : left_binder.bind_context.GetBindingsList()) {
			binding->SetNullExtended(*result->left.plan);
		}
	}
	auto right_bindings = right_binder.bind_context.GetBindingAliases();
	auto left_bindings = left_binder.bind_context.GetBindingAliases();
	bind_context.AddContext(std::move(left_binder.bind_context));
	bind_context.AddContext(std::move(right_binder.bind_context));
	if (ref.condition) {
		WhereBinder condition_binder(*this, context);
		result->condition = condition_binder.Bind(*ref.condition);
	}
	// AND the USING/NATURAL conditions onto the condition written in the query, in that order
	for (auto &condition : extra_conditions) {
		if (result->condition) {
			auto conjunction = make_uniq<BoundConjunctionExpression>(
			    ExpressionType::CONJUNCTION_AND, std::move(result->condition), std::move(condition));
			result->condition = std::move(conjunction);
		} else {
			result->condition = std::move(condition);
		}
	}

	// Update the correlated columns for the parent binder
	// For the left binder, depth >= 1 indicates correlations from the parent binder
	for (const auto &col : left_binder.correlated_columns) {
		if (col.depth >= 1) {
			AddCorrelatedColumn(col);
		}
	}
	// For the right binder, depth > 1 indicates correlations from the parent binder
	// (depth = 1 indicates correlations from the left side of the join)
	for (auto col : right_binder.correlated_columns) {
		if (col.depth > 1) {
			// Decrement the depth to account for the effect of the lateral binder
			col.depth--;
			AddCorrelatedColumn(col);
		}
	}

	if (result->type == JoinType::SEMI || result->type == JoinType::ANTI || result->type == JoinType::MARK) {
		bind_context.RemoveContext(right_bindings);
		if (result->type == JoinType::MARK) {
			auto mark_join_idx = GenerateTableIndex();
			string mark_join_alias = "__internal_mark_join_ref" + to_string(mark_join_idx.index);
			bind_context.AddGenericBinding(mark_join_idx, Identifier(mark_join_alias), {"__mark_join_marker"},
			                               {LogicalType::BOOLEAN});
			result->mark_index = mark_join_idx;
		}
	}
	if (result->type == JoinType::RIGHT_SEMI || result->type == JoinType::RIGHT_ANTI) {
		bind_context.RemoveContext(left_bindings);
	}

	BoundStatement result_stmt;
	result_stmt.types.insert(result_stmt.types.end(), result->left.types.begin(), result->left.types.end());
	result_stmt.types.insert(result_stmt.types.end(), result->right.types.begin(), result->right.types.end());
	result_stmt.names.insert(result_stmt.names.end(), result->left.names.begin(), result->left.names.end());
	result_stmt.names.insert(result_stmt.names.end(), result->right.names.begin(), result->right.names.end());
	result_stmt.plan = CreatePlan(*result);
	return result_stmt;
}

} // namespace duckdb
