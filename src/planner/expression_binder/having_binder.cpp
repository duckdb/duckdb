#include "duckdb/planner/expression_binder/having_binder.hpp"

#include "duckdb/parser/expression/columnref_expression.hpp"
#include "duckdb/parser/expression/window_expression.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/planner/query_node/bound_select_node.hpp"
#include "duckdb/planner/column_qualifier.hpp"

namespace duckdb {

HavingBinder::HavingBinder(Binder &binder, ClientContext &context, BoundSelectNode &node,
                           AggregateHandling aggregate_handling)
    : BaseSelectBinder(binder, context, node), column_alias_binder(node.bind_state),
      aggregate_handling(aggregate_handling) {
	target_type = LogicalType(LogicalTypeId::BOOLEAN);
}

BindResult HavingBinder::BindLambdaReference(const LambdaRefExpression &expr, idx_t depth) {
	D_ASSERT(lambda_bindings && expr.LambdaIndex() < lambda_bindings->size());
	auto &lambda_ref = expr.Cast<LambdaRefExpression>();
	return (*lambda_bindings)[expr.LambdaIndex()].Bind(lambda_ref, depth);
}

BindResult HavingBinder::BindColumnRef(const ParsedExpression &expr_p, idx_t depth, bool root_expression) {
	// Keep the original column name to return a meaningful error message.
	auto &col_ref = expr_p.Cast<ColumnRefExpression>();
	const auto &column_name = col_ref.GetColumnName();

	if (!col_ref.IsQualified()) {
		// Try binding as a lambda parameter.
		auto lambda_ref = LambdaRefExpression::FindMatchingBinding(lambda_bindings, col_ref.GetColumnName());
		if (lambda_ref) {
			return BindLambdaReference(lambda_ref->Cast<LambdaRefExpression>(), depth);
		}
		// column was not found - check if it is a SQL value function
		auto value_function = GetSQLValueFunction(col_ref.GetColumnName());
		if (value_function) {
			return BindExpression(*value_function, depth);
		}
	}

	// Reuse an already-bound SELECT alias expression when it references an aggregate (and only group/aggregate
	// columns) so volatile aggregates referenced by alias (e.g. HAVING k = k) are not re-evaluated.
	if (ExpressionBinder::IsPotentialAlias(col_ref)) {
		auto alias_entry = node.bind_state.alias_map.find(col_ref.ColumnNames().back());
		if (alias_entry != node.bind_state.alias_map.end() && alias_entry->second < node.select_list.size() &&
		    node.select_list[alias_entry->second]) {
			auto &select_expr = *node.select_list[alias_entry->second];
			bool valid_in_having = !select_expr.HasSubquery();
			bool has_aggregate_ref = false;
			if (valid_in_having) {
				ExpressionIterator::VisitExpression<BoundColumnRefExpression>(
				    select_expr, [&](const BoundColumnRefExpression &bound_colref) {
					    if (bound_colref.Depth() != 0 || (bound_colref.Binding().table_index != node.group_index &&
					                                      bound_colref.Binding().table_index != node.aggregate_index)) {
						    valid_in_having = false;
					    } else if (bound_colref.Binding().table_index == node.aggregate_index) {
						    has_aggregate_ref = true;
					    }
				    });
			}
			if (valid_in_having && has_aggregate_ref) {
				if (depth > 0) {
					throw BinderException("Having clause cannot reference alias %s in correlated subquery",
					                      column_name);
				}
				return BindResult(select_expr.Copy());
			}
		}
	}

	// Bind the alias.
	BindResult alias_result;
	auto found_alias = column_alias_binder.BindAlias(*this, col_ref, depth, root_expression, alias_result);
	if (found_alias) {
		if (depth > 0) {
			throw BinderException("Having clause cannot reference alias %s in correlated subquery", column_name);
		}
		return alias_result;
	}

	if (aggregate_handling != AggregateHandling::FORCE_AGGREGATES) {
		// the name is not a group of this query, but it may belong to an enclosing one
		ErrorData local_error(
		    ExceptionType::BINDER,
		    StringUtil::Format("column %s must appear in the GROUP BY clause or be used in an aggregate function",
		                       column_name));
		return BindInEnclosingScope(col_ref, depth, std::move(local_error));
	}

	if (depth > 0) {
		throw BinderException("Having clause cannot reference column %s in correlated subquery and group by all",
		                      column_name);
	}

	auto expr = duckdb::BaseSelectBinder::BindColumnRef(col_ref, depth, root_expression);
	if (expr.HasError()) {
		return expr;
	}

	// Return a GROUP BY column reference expression.
	auto return_type = expr.expression->GetReturnType();
	auto group_idx = ColumnBinding::PushExpression(node.groups.group_expressions, std::move(expr.expression));
	auto column_binding = ColumnBinding(node.group_index, group_idx);
	auto group_ref = make_uniq<BoundColumnRefExpression>(std::move(return_type), column_binding);
	return BindResult(std::move(group_ref));
}

BindResult HavingBinder::BindWindowExpression(const WindowExpression &expr, idx_t depth) {
	throw BinderException::Unsupported(expr, "HAVING clause cannot contain window functions!");
}

unique_ptr<ColumnQualifier> HavingBinder::CreateColumnQualifier() {
	return make_uniq<ColumnQualifier>(binder, lambda_bindings, nullptr, *this);
}

void ExpressionBinder::QualifyColumnNames(HavingBinder &having_binder, unique_ptr<ParsedExpression> &expr) {
	ColumnQualifier qualifier(having_binder.binder, having_binder.lambda_bindings, nullptr, having_binder);
	vector<identifier_set_t> lambda_params;
	qualifier.QualifyColumnNames(expr, lambda_params);
}

bool HavingBinder::ClaimsAlias(const ColumnRefExpression &colref) {
	return column_alias_binder.DoesColumnAliasExist(colref);
}

} // namespace duckdb
