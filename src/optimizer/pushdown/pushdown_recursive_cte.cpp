#include "duckdb/optimizer/filter_pushdown.hpp"

#include "duckdb/optimizer/column_binding_replacer.hpp"
#include "duckdb/optimizer/cte_filter_helpers.hpp"
#include "duckdb/optimizer/duplicate_eliminated_domain/domain_expression.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"
#include "duckdb/planner/logical_operator_repeatability.hpp"
#include "duckdb/planner/operator/logical_join.hpp"
#include "duckdb/planner/operator/logical_cteref.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/operator/logical_materialized_cte.hpp"
#include "duckdb/planner/operator/logical_projection.hpp"
#include "duckdb/planner/operator/logical_recursive_cte.hpp"

namespace duckdb {

struct RecursiveColumnSource {
	TableIndex cte_index;
	column_binding_map_t<ProjectionIndex> columns;
};

// Track columns forwarded unchanged from a single CTE reader through row-local operators.
static bool FindRecursiveColumnSource(LogicalOperator &op, RecursiveColumnSource &source) {
	if (ClassifyLogicalOperatorLocalRepeatability(op) != LogicalOperatorRepeatability::REPEATABLE) {
		return false;
	}
	switch (op.type) {
	case LogicalOperatorType::LOGICAL_CTE_REF: {
		auto &ref = op.Cast<LogicalCTERef>();
		if (ref.is_recurring || ref.correlated_columns) {
			return false;
		}
		source.cte_index = ref.cte_index;
		for (auto &binding : ref.GetColumnBindings()) {
			source.columns.emplace(binding, binding.column_index);
		}
		return true;
	}
	case LogicalOperatorType::LOGICAL_GET: {
		auto &get = op.Cast<LogicalGet>();
		return op.children.empty() && !get.extra_info.sample_options && get.GetTable();
	}
	case LogicalOperatorType::LOGICAL_FILTER:
		return FindRecursiveColumnSource(*op.children[0], source);
	case LogicalOperatorType::LOGICAL_PROJECTION: {
		auto &proj = op.Cast<LogicalProjection>();
		if (!FindRecursiveColumnSource(*proj.children[0], source)) {
			return false;
		}
		column_binding_map_t<ProjectionIndex> projected;
		for (idx_t i = 0; i < proj.expressions.size(); i++) {
			auto ref = DomainExpression::DirectColumn(*proj.expressions[i]);
			if (ref) {
				auto it = source.columns.find(ref->Binding());
				if (it != source.columns.end()) {
					projected.emplace(ColumnBinding(proj.table_index, ProjectionIndex(i)), it->second);
				}
			}
		}
		source.columns = std::move(projected);
		return true;
	}
	case LogicalOperatorType::LOGICAL_MATERIALIZED_CTE: {
		auto &cte = op.Cast<LogicalMaterializedCTE>();
		RecursiveColumnSource producer;
		if (!FindRecursiveColumnSource(*cte.children[1], source) || source.cte_index != cte.table_index ||
		    !FindRecursiveColumnSource(*cte.children[0], producer)) {
			return false;
		}
		auto outputs = cte.children[0]->GetColumnBindings();
		column_binding_map_t<ProjectionIndex> forwarded;
		for (auto &entry : source.columns) {
			auto it = producer.columns.find(outputs.at(entry.second));
			if (it != producer.columns.end()) {
				forwarded.emplace(entry.first, it->second);
			}
		}
		source.cte_index = producer.cte_index;
		source.columns = std::move(forwarded);
		return true;
	}
	case LogicalOperatorType::LOGICAL_COMPARISON_JOIN:
	case LogicalOperatorType::LOGICAL_ANY_JOIN: {
		auto type = op.Cast<LogicalJoin>().join_type;
		if (type != JoinType::INNER && type != JoinType::SEMI && type != JoinType::ANTI &&
		    type != JoinType::RIGHT_SEMI && type != JoinType::RIGHT_ANTI) {
			return false;
		}
		break;
	}
	case LogicalOperatorType::LOGICAL_CROSS_PRODUCT:
		break;
	default:
		return false;
	}
	for (idx_t i = 0; i < op.children.size(); i++) {
		RecursiveColumnSource child;
		if (!FindRecursiveColumnSource(*op.children[i], child)) {
			return false;
		}
		if (child.cte_index.IsValid()) {
			if (source.cte_index.IsValid() ||
			    (op.type != LogicalOperatorType::LOGICAL_CROSS_PRODUCT && !op.Cast<LogicalJoin>().ProjectsInput(i))) {
				return false;
			}
			source = std::move(child);
		}
	}
	return true;
}

unique_ptr<LogicalOperator> FilterPushdown::PushdownRecursiveCTE(unique_ptr<LogicalOperator> op) {
	auto &cte = op->Cast<LogicalRecursiveCTE>();
	if (filters.empty() || !cte.union_all || cte.ref_recurring || !cte.key_targets.empty() ||
	    !cte.payload_aggregates.empty() || !cte.correlated_columns.empty()) {
		return FinishPushdown(std::move(op));
	}
	for (auto &filter : filters) {
		if (filter->filter->IsVolatile()) {
			return FinishPushdown(std::move(op));
		}
	}
	// Restricting the seed could eliminate the last reader of an external, possibly volatile CTE.
	RecursiveColumnSource source;
	auto &step = *cte.children[1];
	if (!FindRecursiveColumnSource(step, source) || source.cte_index != cte.table_index || source.columns.empty() ||
	    !LogicalSubtreeIsRepeatable(*cte.children[0]) || CTEFilterInfo::HasExternalCTEReferences(*cte.children[0])) {
		return FinishPushdown(std::move(op));
	}
	// Push the seed's own filters before preserving computed outputs for the transferred filters.
	CreateChildPushdown().RewriteChild(cte, 0);
	// An output is invariant only if the recursive step forwards the same input position.
	auto step_bindings = step.GetColumnBindings();
	auto seed_bindings = cte.children[0]->GetColumnBindings();
	BindingReplacementGraph invariant_columns;
	for (idx_t i = 0; i < step_bindings.size(); i++) {
		auto it = source.columns.find(step_bindings[i]);
		if (it != source.columns.end() && it->second == ProjectionIndex(i)) {
			invariant_columns.Add(ColumnBinding(cte.table_index, ProjectionIndex(i)), seed_bindings[i]);
		}
	}
	ColumnBindingReplacer replacer(invariant_columns);
	auto seed_pushdown = CreateChildPushdown(ProjectionMode::PRESERVE_COMPUTED_EXPRESSIONS);
	vector<unique_ptr<Filter>> remaining;
	for (auto &filter : filters) {
		auto &expr = *filter->filter;
		bool can_push = !filter->bindings.empty() && !ExpressionFilter::IsOptionalExpression(expr) &&
		                DomainExpression::IsSafe(expr, DomainExpressionScope::NAMED_COLUMNS_ONLY);
		if (can_push) {
			ExpressionIterator::VisitExpression<BoundColumnRefExpression>(
			    expr, [&](const BoundColumnRefExpression &ref) {
				    can_push = can_push && invariant_columns.Find(ref.Binding());
			    });
		}
		if (!can_push) {
			remaining.push_back(std::move(filter));
			continue;
		}
		replacer.VisitExpression(&filter->filter);
		filter->ExtractBindings();
		seed_pushdown.filters.push_back(std::move(filter));
	}
	filters = std::move(remaining);
	if (!seed_pushdown.filters.empty()) {
		seed_pushdown.RewriteChild(cte, 0);
	}
	CreateChildPushdown().RewriteChild(cte, 1);
	return PushFinalFilters(std::move(op));
}

} // namespace duckdb
