#include "duckdb/optimizer/constant_propagation.hpp"

#include "duckdb/optimizer/relation_properties.hpp"
#include "duckdb/optimizer/rule/constant_folding.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_window_expression.hpp"
#include "duckdb/planner/expression/expression_barrier.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/planner/logical_operator_visitor.hpp"
#include "duckdb/planner/operator/logical_expression_get.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/operator/logical_join.hpp"
#include "duckdb/planner/operator/logical_projection.hpp"
#include "duckdb/planner/operator/logical_window.hpp"

namespace duckdb {

ConstantPropagation::ConstantPropagation(ClientContext &context) : context(context) {
}

bool ConstantPropagation::RewriteExpression(unique_ptr<Expression> &expr, const ConstantMap &constants) {
	if (expr->GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
		auto &colref = expr->Cast<BoundColumnRefExpression>();
		auto entry = constants.find(colref.Binding());
		if (colref.Depth() != 0 || entry == constants.end()) {
			return false;
		}
		auto replacement = make_uniq<BoundConstantExpression>(entry->second);
		replacement->SetAlias(expr->GetAlias());
		expr = std::move(replacement);
		return true;
	}
	bool changed = false;
	ExpressionIterator::EnumerateChildren(
	    *expr, [&](unique_ptr<Expression> &child) { changed |= RewriteExpression(child, constants); });
	if (changed && !ExpressionBarrier::Contains(*expr)) {
		auto replacement = ConstantFoldingRule::TryFold(context, *expr);
		if (replacement) {
			replacement->SetAlias(expr->GetAlias());
			expr = std::move(replacement);
		}
	}
	return changed;
}

static bool CanPropagateConstants(const LogicalOperator &op) {
	switch (op.type) {
	case LogicalOperatorType::LOGICAL_COMPARISON_JOIN:
	case LogicalOperatorType::LOGICAL_ANY_JOIN:
		// Null extension and the cardinality checks of other join types need their own proofs.
		return op.Cast<LogicalJoin>().join_type == JoinType::INNER;
	case LogicalOperatorType::LOGICAL_PROJECTION:
	case LogicalOperatorType::LOGICAL_EXPRESSION_GET:
	case LogicalOperatorType::LOGICAL_FILTER:
	case LogicalOperatorType::LOGICAL_CROSS_PRODUCT:
	case LogicalOperatorType::LOGICAL_ORDER_BY:
	case LogicalOperatorType::LOGICAL_TOP_N:
	case LogicalOperatorType::LOGICAL_LIMIT:
	case LogicalOperatorType::LOGICAL_DISTINCT:
	case LogicalOperatorType::LOGICAL_WINDOW:
		return true;
	default:
		return false;
	}
}

void ConstantPropagation::RewriteExpressions(LogicalOperator &op, const ConstantMap &constants) {
	if (constants.empty()) {
		return;
	}
	// LIMIT validates its dynamic values at execution; rebinding a constant can change those errors.
	if (op.type == LogicalOperatorType::LOGICAL_LIMIT) {
		return;
	}

	const bool preserve_effects = op.type == LogicalOperatorType::LOGICAL_FILTER ||
	                              op.type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN ||
	                              op.type == LogicalOperatorType::LOGICAL_ANY_JOIN;
	if (preserve_effects) {
		vector<unique_ptr<Expression>> rewritten_expressions;
		bool has_effects = false;
		LogicalOperatorVisitor::EnumerateExpressions(op, [&](unique_ptr<Expression> *expr) {
			auto rewritten = (*expr)->Copy();
			RewriteExpression(rewritten, constants);
			has_effects |= ExpressionBarrier::Required(*rewritten);
			rewritten_expressions.push_back(std::move(rewritten));
		});
		// Keep bindings and predicate order if any expression still has an observable effect.
		if (!has_effects) {
			idx_t expression_index = 0;
			LogicalOperatorVisitor::EnumerateExpressions(op, [&](unique_ptr<Expression> *expr) {
				*expr = std::move(rewritten_expressions[expression_index++]);
			});
		}
		return;
	}
	LogicalOperatorVisitor::EnumerateExpressions(op, [&](unique_ptr<Expression> *expr) {
		if ((*expr)->CanThrow()) {
			auto rewritten = (*expr)->Copy();
			RewriteExpression(rewritten, constants);
			// Retain the original bindings unless folding removes the possible error.
			if (!rewritten->CanThrow()) {
				*expr = std::move(rewritten);
			}
			return;
		}
		RewriteExpression(*expr, constants);
	});
}

ConstantPropagation::ConstantMap
ConstantPropagation::ExtractConstants(TableIndex table_index, const vector<unique_ptr<Expression>> &expressions) {
	ConstantMap result;
	for (idx_t i = 0; i < expressions.size(); i++) {
		auto &expr = *expressions[i];
		if (expr.GetExpressionClass() == ExpressionClass::BOUND_CONSTANT) {
			result.emplace(ColumnBinding(table_index, ProjectionIndex(i)),
			               expr.Cast<BoundConstantExpression>().GetValue());
		}
	}
	return result;
}

ConstantPropagation::ConstantMap
ConstantPropagation::GetOutputConstants(LogicalOperator &op, const ConstantMap &constants, bool has_effects) {
	switch (op.type) {
	case LogicalOperatorType::LOGICAL_PROJECTION: {
		auto &projection = op.Cast<LogicalProjection>();
		return ExtractConstants(projection.table_index, projection.expressions);
	}
	case LogicalOperatorType::LOGICAL_EXPRESSION_GET: {
		auto &get = op.Cast<LogicalExpressionGet>();
		if (get.expressions.size() != 1) {
			return {};
		}
		return ExtractConstants(get.table_index, get.expressions[0]);
	}
	default:
		break;
	}

	ConstantMap result;
	for (auto &binding : op.GetColumnBindings()) {
		auto entry = constants.find(binding);
		if (entry != constants.end()) {
			result.emplace(binding, entry->second);
		}
	}
	if (op.type == LogicalOperatorType::LOGICAL_WINDOW && !has_effects) {
		auto &window = op.Cast<LogicalWindow>();
		RelationProperties properties(DistinctnessPropagation::UNARY_OPERATORS_AND_JOINS, &context);
		for (auto index : ProjectionIndex::GetIndexes(window.expressions.size())) {
			auto &expr = window.expressions[index]->Cast<BoundWindowExpression>();
			switch (expr.GetExpressionType()) {
			case ExpressionType::WINDOW_ROW_NUMBER:
			case ExpressionType::WINDOW_RANK:
			case ExpressionType::WINDOW_RANK_DENSE:
				break;
			default:
				continue;
			}
			if (!properties.IsDistinctOn(*window.children[0], expr.Partitions())) {
				continue;
			}
			// A partition containing at most one row always assigns that row rank one.
			result.emplace(ColumnBinding(window.window_index, index), Value::BIGINT(1));
		}
	}
	return result;
}

ConstantPropagation::ConstantMap ConstantPropagation::Propagate(LogicalOperator &op, bool &has_effects) {
	ConstantMap constants;
	has_effects = false;
	for (auto &child : op.children) {
		bool child_has_effects;
		auto child_constants = Propagate(*child, child_has_effects);
		constants.insert(child_constants.begin(), child_constants.end());
		has_effects |= child_has_effects;
	}
	// Column references do not carry effects from their producers.
	LogicalOperatorVisitor::EnumerateExpressions(op, [&](unique_ptr<Expression> *expr) {
		has_effects |= ExpressionBarrier::Required(**expr);
		if ((*expr)->GetExpressionClass() == ExpressionClass::BOUND_WINDOW) {
			auto &window = (*expr)->Cast<BoundWindowExpression>();
			// Frame validation can throw even when its boundary expressions cannot.
			has_effects |= window.StartExpr() || window.EndExpr();
		}
	});
	switch (op.type) {
	case LogicalOperatorType::LOGICAL_GET:
		has_effects |= op.Cast<LogicalGet>().function.stability == FunctionStability::VOLATILE;
		break;
	case LogicalOperatorType::LOGICAL_COMPARISON_JOIN:
	case LogicalOperatorType::LOGICAL_ANY_JOIN:
	case LogicalOperatorType::LOGICAL_DELIM_JOIN:
	case LogicalOperatorType::LOGICAL_DEPENDENT_JOIN:
		// Scalar subqueries validate their cardinality inside the join.
		has_effects |= op.Cast<LogicalJoin>().join_type == JoinType::SINGLE;
		break;
	case LogicalOperatorType::LOGICAL_CTE_REF:
		// A CTE reference can hide effects in its producer.
		has_effects = true;
		break;
	default:
		break;
	}
	if (!CanPropagateConstants(op)) {
		return {};
	}

	RewriteExpressions(op, constants);
	return GetOutputConstants(op, constants, has_effects);
}

void ConstantPropagation::Optimize(LogicalOperator &op) {
	bool has_effects;
	Propagate(op, has_effects);
}

} // namespace duckdb
