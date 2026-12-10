#include "duckdb/optimizer/duplicate_eliminated_domain/domain_restriction.hpp"
#include "duckdb/optimizer/duplicate_eliminated_domain/domain_aggregate.hpp"
#include "duckdb/optimizer/duplicate_eliminated_domain/domain_expression.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_operator_expression.hpp"
#include "duckdb/planner/operator/logical_filter.hpp"
#include "duckdb/parser/expression_map.hpp"

namespace duckdb {

DomainRestriction::DomainRestriction(DomainAnalysis &scopes, LogicalAggregate &aggregate_p,
                                     ExpressionType consumer_comparison_p)
    : DomainRestriction(scopes, aggregate_p, vector<ExpressionType> {consumer_comparison_p}) {
}

DomainRestriction::DomainRestriction(DomainAnalysis &scopes, LogicalAggregate &aggregate_p,
                                     const vector<ExpressionType> &comparisons)
    : aggregate(aggregate_p), analysis(scopes), consumer_comparisons(comparisons) {
	vector<reference<const Expression>> keys;
	for (auto &group : aggregate.groups) {
		keys.push_back(*group);
	}
	D_ASSERT(keys.size() == comparisons.size());
	join = Find(*aggregate.children[0], keys);
}

optional_ptr<LogicalComparisonJoin> DomainRestriction::Find(LogicalOperator &input,
                                                            const vector<reference<const Expression>> &keys) {
	auto projected = keys;
	optional_ptr<LogicalOperator> current = input;
	while (current->type == LogicalOperatorType::LOGICAL_PROJECTION) {
		for (auto &key : projected) {
			auto index = analysis.ReferenceIndex(key, *current);
			if (!index.IsValid()) {
				return nullptr;
			}
			key = *current->expressions[index.GetIndex()];
		}
		projections.push_back(current->Cast<LogicalProjection>());
		current = *current->children[0];
	}
	if (current->type != LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
		return nullptr;
	}
	auto &join = current->Cast<LogicalComparisonJoin>();
	if (join.join_type != JoinType::SEMI || join.conditions.size() != projected.size() || !join.expressions.empty() ||
	    !join.duplicate_eliminated_columns.empty() || join.filter_pushdown) {
		return nullptr;
	}
	expression_map_t<idx_t> matched;
	for (idx_t index = 0; index < join.conditions.size(); index++) {
		auto &condition = join.conditions[index];
		if (!condition.IsComparison() ||
		    (condition.GetComparisonType() != ExpressionType::COMPARE_EQUAL &&
		     condition.GetComparisonType() != ExpressionType::COMPARE_NOT_DISTINCT_FROM) ||
		    !analysis.ReferenceIndex(condition.GetLHS(), *join.children[0]).IsValid() ||
		    !analysis.ReferenceIndex(condition.GetRHS(), *join.children[1]).IsValid() ||
		    !matched.emplace(condition.GetLHS(), index).second) {
			return nullptr;
		}
	}
	for (auto &key : projected) {
		auto entry = matched.find(key.get());
		if (entry == matched.end()) {
			return nullptr;
		}
		conditions.push_back(entry->second);
		matched.erase(entry);
	}
	return join;
}

bool DomainRestriction::HasSimpleProjections() const {
	for (auto &projection : projections) {
		for (auto &expression : projection.get().expressions) {
			if (!DomainExpression::IsWorkReference(*expression)) {
				return false;
			}
		}
	}
	return true;
}

bool DomainRestriction::CanRemove() const {
	if (!HasSimpleProjections()) {
		return false;
	}
	for (idx_t key = 0; key < conditions.size(); key++) {
		if (FiltersNullKey(key) && GetCondition(key).GetLHS().GetReturnType().id() == LogicalTypeId::UNION) {
			// An active NULL member fails equality but passes IS NOT NULL on the union.
			return false;
		}
	}
	return analysis.Estimate(aggregate).aggregate_can_expand;
}

bool DomainRestriction::ContainsDemand(LogicalOperator &demand, const vector<idx_t> &demand_indices) const {
	if (!join || !HasSimpleProjections()) {
		return false;
	}
	if (!analysis.Get(*join->children[1]).can_change_readers) {
		return false;
	}
	vector<idx_t> keys;
	for (idx_t key = 0; key < demand_indices.size(); key++) {
		auto &condition = GetCondition(key);
		keys.push_back(analysis.ReferenceIndex(condition.GetRHS(), *join->children[1]).GetIndex());
	}
	return analysis.ContainsKeys(*join->children[1], keys, demand, demand_indices);
}

void DomainRestriction::Replace(unique_ptr<LogicalAggregate> &domain) {
	D_ASSERT(conditions.size() == 1 && domain);
	auto &restriction = *join;
	restriction.conditions[0].RightReference() = DomainAggregate::GroupKey(*domain);
	analysis.RemoveSubtree(*restriction.children[1]);
	analysis.Invalidate(restriction);
	for (auto &projection : projections) {
		analysis.Invalidate(projection.get());
	}
	analysis.Invalidate(aggregate);
	restriction.children[1] = std::move(domain);
}

void DomainRestriction::Remove() {
	auto &restriction = *join;
	auto &slot = projections.empty() ? aggregate.children[0] : projections.back().get().children[0];
	D_ASSERT(slot.get() == &restriction);
	auto input = std::move(restriction.children[0]);
	analysis.RemoveSubtree(restriction);
	for (auto &projection : projections) {
		analysis.Invalidate(projection.get());
	}
	analysis.Invalidate(aggregate);
	auto filter = make_uniq<LogicalFilter>();
	for (idx_t key = 0; key < conditions.size(); key++) {
		if (FiltersNullKey(key)) {
			filter->expressions.push_back(make_uniq<BoundOperatorExpression>(
			    ExpressionType::OPERATOR_IS_NOT_NULL, LogicalType::BOOLEAN, GetCondition(key).GetLHS().Copy()));
		}
	}
	filter->projection_map = std::move(restriction.left_projection_map);
	if (!filter->expressions.empty() || !filter->projection_map.empty()) {
		if (filter->expressions.empty() && input->has_estimated_cardinality) {
			filter->SetEstimatedCardinality(input->estimated_cardinality);
		}
		filter->children.push_back(std::move(input));
		filter->ResolveOperatorTypesFromChildren();
		input = std::move(filter);
	}
	slot = std::move(input);
	join = nullptr;
}

} // namespace duckdb
