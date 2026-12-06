#include "duckdb/planner/operator/logical_filter.hpp"
#include "duckdb/planner/expression/bound_comparison_expression.hpp"
#include "duckdb/planner/expression/bound_conjunction_expression.hpp"
#include "duckdb/planner/operator/logical_join.hpp"

namespace duckdb {

LogicalFilter::LogicalFilter(unique_ptr<Expression> expression) : LogicalOperator(LogicalOperatorType::LOGICAL_FILTER) {
	expressions.push_back(std::move(expression));
	SplitPredicates(expressions);
}

LogicalFilter::LogicalFilter() : LogicalOperator(LogicalOperatorType::LOGICAL_FILTER) {
}

void LogicalFilter::ResolveTypes() {
	types = MapTypes(children[0]->types, projection_map);
}

vector<ColumnBinding> LogicalFilter::GetColumnBindings() {
	return MapBindings(children[0]->GetColumnBindings(), projection_map);
}

bool LogicalFilter::HasFalliblePredicate() const {
	for (auto &expression : expressions) {
		if (IsFallibleFilter(*expression, *children[0])) {
			return true;
		}
	}
	return false;
}

bool LogicalFilter::IsFallibleFilter(const Expression &expression, const LogicalOperator &input) {
	// Volatile predicates have their own placement rules.
	if (!expression.CanThrow() || expression.IsVolatile()) {
		return false;
	}
	if (input.type != LogicalOperatorType::LOGICAL_CROSS_PRODUCT ||
	    !BoundComparisonExpression::IsComparison(expression)) {
		return true;
	}
	// Comparisons between distinct inputs can supply join keys in a comma join.
	auto &comparison = expression.Cast<BoundFunctionExpression>();
	unordered_set<TableIndex> left_bindings, right_bindings;
	LogicalJoin::GetExpressionBindings(BoundComparisonExpression::Left(comparison), left_bindings);
	LogicalJoin::GetExpressionBindings(BoundComparisonExpression::Right(comparison), right_bindings);
	if (left_bindings.empty() || right_bindings.empty()) {
		return true;
	}
	for (auto &binding : left_bindings) {
		if (right_bindings.count(binding)) {
			return true;
		}
	}
	return false;
}

// Split the predicates separated by AND statements
// These are the predicates that are safe to push down because all of them MUST
// be true
bool LogicalFilter::SplitPredicates(vector<unique_ptr<Expression>> &expressions) {
	bool found_conjunction = false;
	for (idx_t i = 0; i < expressions.size(); i++) {
		if (expressions[i]->GetExpressionType() == ExpressionType::CONJUNCTION_AND) {
			auto &conjunction = expressions[i]->Cast<BoundConjunctionExpression>();
			found_conjunction = true;
			// AND expression, append the other children
			for (idx_t k = 1; k < conjunction.GetChildren().size(); k++) {
				expressions.push_back(std::move(conjunction.GetChildrenMutable()[k]));
			}
			// replace this expression with the first child of the conjunction
			expressions[i] = std::move(conjunction.GetChildrenMutable()[0]);
			// we move back by one so the right child is checked again
			// in case it is an AND expression as well
			i--;
		}
	}
	return found_conjunction;
}

} // namespace duckdb
