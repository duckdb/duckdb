#include "duckdb/planner/expression_binder/select_bind_state.hpp"
#include "duckdb/common/exception/binder_exception.hpp"
#include "duckdb/parser/expression/case_expression.hpp"

namespace duckdb {

static bool ContainsCase(const ParsedExpression &expr) {
	if (expr.GetExpressionClass() == ExpressionClass::CASE) {
		return true;
	}
	for (auto &child : expr.Children()) {
		if (ContainsCase(child)) {
			return true;
		}
	}
	return false;
}

static void NormalizeCaseGroupKey(ParsedExpression &expr) {
	for (auto &child : expr.ChildrenMutable()) {
		NormalizeCaseGroupKey(*child);
	}
	if (expr.GetExpressionClass() == ExpressionClass::CASE) {
		expr.Cast<CaseExpression>().ConvertToSearched();
	}
}

unique_ptr<ParsedExpression> SelectBindState::SearchedCaseGroupKey(const ParsedExpression &expr) {
	if (!ContainsCase(expr)) {
		return nullptr;
	}
	auto key = expr.Copy();
	NormalizeCaseGroupKey(*key);
	return key;
}

void SelectBindState::RegisterCaseGroup(const ParsedExpression &parsed, const Expression &bound,
                                        ProjectionIndex index) {
	if (bound.HasSubquery() || bound.IsVolatile()) {
		return;
	}
	auto key = SearchedCaseGroupKey(parsed);
	if (key && searched_case_groups.emplace(*key, index).second) {
		unbound_groups.push_back(std::move(key));
	}
}

ProjectionIndex SelectBindState::BindVolatileAggregate(vector<unique_ptr<Expression>> &aggregates,
                                                       unique_ptr<Expression> aggregate) {
	if (!active_scope) {
		return ColumnBinding::PushExpression(aggregates, std::move(aggregate));
	}
	auto &indices = volatile_aggregates[active_scope->index];
	auto position = active_scope->position++;
	if (position < indices.size()) {
		return indices[position];
	}
	auto index = ColumnBinding::PushExpression(aggregates, std::move(aggregate));
	indices.push_back(index);
	return index;
}

unique_ptr<ParsedExpression> SelectBindState::BindAlias(idx_t index) {
	if (volatile_expressions.find(index) != volatile_expressions.end()) {
		throw BinderException("Alias %s referenced - but the expression has side "
		                      "effects. This is not yet supported.",
		                      original_expressions[index]->GetAlias());
	}
	referenced_aliases.insert(index);
	return original_expressions[index]->Copy();
}

void SelectBindState::SetExpressionIsVolatile(idx_t index) {
	// check if this expression has been referenced before
	if (referenced_aliases.find(index) != referenced_aliases.end()) {
		throw BinderException("Alias %s referenced - but the expression has side "
		                      "effects. This is not yet supported.",
		                      original_expressions[index]->GetAlias());
	}
	volatile_expressions.insert(index);
}

void SelectBindState::SetExpressionHasSubquery(idx_t index) {
	subquery_expressions.insert(index);
}

bool SelectBindState::AliasHasSubquery(idx_t index) const {
	return subquery_expressions.find(index) != subquery_expressions.end();
}

void SelectBindState::AddExpandedColumn(idx_t expand_count) {
	if (expanded_column_indices.empty()) {
		expanded_column_indices.emplace_back(0);
	}
	expanded_column_indices.push_back(ProjectionIndex(expanded_column_indices.back() + expand_count));
}

void SelectBindState::AddRegularColumn() {
	AddExpandedColumn(1);
}

ProjectionIndex SelectBindState::GetFinalIndex(idx_t index) const {
	if (index >= expanded_column_indices.size()) {
		return ProjectionIndex(index);
	}
	return expanded_column_indices[index];
}

} // namespace duckdb
