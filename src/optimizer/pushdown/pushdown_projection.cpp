#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/function/scalar/compressed_materialization_utils.hpp"
#include "duckdb/optimizer/filter_pushdown.hpp"
#include "duckdb/optimizer/optimizer.hpp"
#include "duckdb/optimizer/statistics_propagator.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/column_binding_map.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_comparison_expression.hpp"
#include "duckdb/planner/expression/bound_conjunction_expression.hpp"
#include "duckdb/planner/expression/expression_barrier.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/planner/operator/logical_empty_result.hpp"
#include "duckdb/planner/operator/logical_filter.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/operator/logical_projection.hpp"

namespace duckdb {

enum class ProjectionFilterAction : uint8_t { KEEP, SPLIT, PUSH, REWRITE };

static bool CanSplitThrowingFilter(LogicalProjection &proj) {
	auto &child = *proj.children[0];
	if (child.type != LogicalOperatorType::LOGICAL_GET) {
		return false;
	}
	auto &get = child.Cast<LogicalGet>();
	auto table = get.GetTable();
	if (!table || !table->IsDuckTable() || !get.SupportsFilterPushdown()) {
		return false;
	}
	bool has_computation = false;
	for (auto &expr : proj.expressions) {
		if (expr->IsVolatile() || ExpressionBarrier::Contains(*expr) || CMUtils::CompressesInput(*expr)) {
			return false;
		}
		has_computation |= expr->GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF;
	}
	return has_computation;
}

static ProjectionFilterAction ClassifyProjectionFilter(Optimizer &optimizer, LogicalProjection &proj,
                                                       const FilterPushdown::Filter &filter,
                                                       FilterPushdown::ProjectionMode mode, bool has_siblings) {
	auto &expr = *filter.filter;
	const bool throwing = !filter.has_barrier && expr.CanThrow();
	// Moving a fallible predicate must not cross a sibling that could guard it.
	if (throwing &&
	    (!proj.is_generated_column_projection || has_siblings || expr.IsVolatile() || filter.bindings.empty() ||
	     mode == FilterPushdown::ProjectionMode::PRESERVE_COMPUTED_EXPRESSIONS)) {
		return ProjectionFilterAction::KEEP;
	}
	bool keep = false;
	bool computed = false;
	bool can_throw = false;
	ExpressionIterator::VisitExpression<BoundColumnRefExpression>(expr, [&](const BoundColumnRefExpression &ref) {
		D_ASSERT(ref.Depth() == 0);
		auto &input = proj.GetExpression(ref.Binding());
		// Moving a volatile input duplicates it. Compression only holds at its chosen position.
		keep |= input.IsVolatile() || CMUtils::CompressesInput(input);
		computed |= input.GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF;
		can_throw |= input.CanThrow();
	});
	if (keep) {
		return ProjectionFilterAction::KEEP;
	}
	if (throwing) {
		return !computed && CanSplitThrowingFilter(proj) ? ProjectionFilterAction::SPLIT : ProjectionFilterAction::KEEP;
	}
	if (!computed) {
		return ProjectionFilterAction::PUSH;
	}
	if (mode == FilterPushdown::ProjectionMode::PRESERVE_COMPUTED_EXPRESSIONS) {
		return ProjectionFilterAction::SPLIT;
	}
	if (filter.has_barrier) {
		return ProjectionFilterAction::PUSH;
	}

	// Substitution can expose a comparison that simplifies to a scan filter.
	auto &child = proj.children[0];
	const bool rewrite = child->type == LogicalOperatorType::LOGICAL_GET &&
	                     child->Cast<LogicalGet>().SupportsFilterPushdown() &&
	                     BoundComparisonExpression::IsComparison(expr) && !expr.IsVolatile() &&
	                     !optimizer.OptimizerDisabled(OptimizerType::EXPRESSION_REWRITER);
	if (can_throw) {
		// A rewrite can eliminate a checked operation. Prove it safe on the original input first.
		if (!rewrite || !optimizer.binder.GetStatementProperties().IsReadOnly() ||
		    optimizer.OptimizerDisabled(OptimizerType::STATISTICS_PROPAGATION)) {
			return ProjectionFilterAction::SPLIT;
		}
		bool unsafe = false;
		ExpressionIterator::VisitExpression<BoundColumnRefExpression>(expr, [&](const BoundColumnRefExpression &ref) {
			unsafe |= StatisticsPropagator::ExpressionCanThrow(optimizer, child, proj.GetExpression(ref.Binding()));
		});
		if (unsafe) {
			return ProjectionFilterAction::SPLIT;
		}
	}
	return rewrite ? ProjectionFilterAction::REWRITE : ProjectionFilterAction::PUSH;
}

static unique_ptr<Expression> CreateColumnReference(const Expression &expr, ColumnBinding binding) {
	unique_ptr<Expression> result = make_uniq<BoundColumnRefExpression>(expr.GetAlias(), expr.GetReturnType(), binding);
	return result;
}

static unique_ptr<Expression> ReplaceProjectionBindings(LogicalProjection &proj, unique_ptr<Expression> root_expr) {
	ExpressionIterator::VisitExpressionMutable<BoundColumnRefExpression>(
	    root_expr, [&](BoundColumnRefExpression &colref, unique_ptr<Expression> &expr) {
		    D_ASSERT(colref.Depth() == 0);
		    // replace the binding with a copy to the expression at the referenced index
		    auto &proj_expr = proj.GetExpression(colref.Binding());
		    auto copy = proj_expr.Copy();
		    if (colref.HasAlias()) {
			    copy->SetAlias(colref.GetAlias());
		    }
		    expr = std::move(copy);
	    });
	return root_expr;
}

static void CollectReferencedProjections(LogicalProjection &proj, const Expression &expr,
                                         vector<bool> &referenced_projections) {
	ExpressionIterator::VisitExpression<BoundColumnRefExpression>(expr, [&](const BoundColumnRefExpression &colref) {
		D_ASSERT(colref.Depth() == 0);
		D_ASSERT(colref.Binding().table_index == proj.table_index);
		referenced_projections[colref.Binding().column_index] = true;
	});
}

static void ReplaceFilterBindings(LogicalProjection &proj, unique_ptr<Expression> &expr, TableIndex lower_table_index,
                                  const vector<ProjectionIndex> &lower_projection_indexes) {
	expr = ExpressionIterator::PreorderReplace<BoundColumnRefExpression>(
	    std::move(expr), [&](const BoundColumnRefExpression &colref) {
		    D_ASSERT(colref.Depth() == 0);
		    D_ASSERT(colref.Binding().table_index == proj.table_index);
		    const auto projection_index = lower_projection_indexes[colref.Binding().column_index];
		    D_ASSERT(projection_index.IsValid());
		    return colref.WithBinding(ColumnBinding(lower_table_index, projection_index));
	    });
}

static void AddPassThroughColumns(unique_ptr<Expression> &expr, TableIndex lower_table_index,
                                  vector<unique_ptr<Expression>> &lower_expressions,
                                  column_binding_map_t<ProjectionIndex> &pass_through_indexes) {
	expr = ExpressionIterator::PreorderReplace<BoundColumnRefExpression>(
	    std::move(expr), [&](const BoundColumnRefExpression &colref) -> unique_ptr<Expression> {
		    if (colref.Depth() != 0) {
			    return nullptr;
		    }
		    auto entry = pass_through_indexes.find(colref.Binding());
		    if (entry == pass_through_indexes.end()) {
			    const auto projection_index = ProjectionIndex(lower_expressions.size());
			    entry = pass_through_indexes.emplace(colref.Binding(), projection_index).first;
			    lower_expressions.push_back(colref.Copy());
		    }
		    return colref.WithBinding(ColumnBinding(lower_table_index, entry->second));
	    });
}

unique_ptr<LogicalOperator> FilterPushdown::SplitProjection(unique_ptr<LogicalOperator> op,
                                                            vector<unique_ptr<Expression>> split_expressions) {
	auto &proj = op->Cast<LogicalProjection>();
	vector<bool> referenced_projections(proj.expressions.size(), false);
	for (auto &expr : split_expressions) {
		CollectReferencedProjections(proj, *expr, referenced_projections);
	}
	bool all_projections_referenced = true;
	bool needs_lower_projection = false;
	for (idx_t i = 0; i < proj.expressions.size(); i++) {
		all_projections_referenced &= referenced_projections[i];
		needs_lower_projection |=
		    referenced_projections[i] && proj.expressions[i]->GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF;
	}
	if (all_projections_referenced) {
		return AddLogicalFilter(std::move(op), std::move(split_expressions));
	}

	if (!needs_lower_projection) {
		// The split has no computations below the filter. Rebind directly to the child.
		for (auto &expr : split_expressions) {
			expr = ReplaceProjectionBindings(proj, std::move(expr));
		}
		auto pushdown = CreateChildPushdown();
		auto filtered_child = AddLogicalFilter(std::move(proj.children[0]), std::move(split_expressions));
		proj.children[0] = pushdown.Rewrite(std::move(filtered_child));
		return op;
	}

	const auto lower_table_index = optimizer.binder.GenerateTableIndex();
	vector<ProjectionIndex> lower_projection_indexes(proj.expressions.size());
	vector<unique_ptr<Expression>> lower_expressions;
	for (idx_t projection_index = 0; projection_index < proj.expressions.size(); projection_index++) {
		if (!referenced_projections[projection_index]) {
			continue;
		}
		lower_projection_indexes[projection_index] = ProjectionIndex(lower_expressions.size());
		lower_expressions.push_back(std::move(proj.expressions[projection_index]));
		proj.expressions[projection_index] = CreateColumnReference(
		    *lower_expressions.back(), ColumnBinding(lower_table_index, lower_projection_indexes[projection_index]));
	}

	column_binding_map_t<ProjectionIndex> pass_through_indexes;
	for (idx_t projection_index = 0; projection_index < proj.expressions.size(); projection_index++) {
		if (!referenced_projections[projection_index]) {
			AddPassThroughColumns(proj.expressions[projection_index], lower_table_index, lower_expressions,
			                      pass_through_indexes);
		}
	}
	for (auto &expr : split_expressions) {
		ReplaceFilterBindings(proj, expr, lower_table_index, lower_projection_indexes);
	}

	auto lower_projection = make_uniq<LogicalProjection>(lower_table_index, std::move(lower_expressions));
	if (op->children[0]->has_estimated_cardinality) {
		lower_projection->SetEstimatedCardinality(op->children[0]->estimated_cardinality);
	}
	lower_projection->children.push_back(std::move(op->children[0]));
	op->children[0] = AddLogicalFilter(std::move(lower_projection), std::move(split_expressions));
	return op;
}

unique_ptr<LogicalOperator> FilterPushdown::PushdownProjection(unique_ptr<LogicalOperator> op) {
	D_ASSERT(op->type == LogicalOperatorType::LOGICAL_PROJECTION);
	auto &proj = op->Cast<LogicalProjection>();
	auto child_pushdown = CreateChildPushdown();
	vector<unique_ptr<Expression>> remain_expressions;
	vector<unique_ptr<Expression>> split_expressions;
	auto actions = vector<ProjectionFilterAction>::WithCapacity(filters.size());
	// A barrier cannot pass a filter that stays above the scan.
	bool hold_back_barriers = false;
	for (auto &filter : filters) {
		auto action = ClassifyProjectionFilter(optimizer, proj, *filter, projection_mode, filters.size() > 1);
		if (!filter->has_barrier &&
		    (action == ProjectionFilterAction::KEEP || action == ProjectionFilterAction::SPLIT)) {
			hold_back_barriers = true;
		}
		actions.push_back(action);
	}
	for (idx_t i = 0; i < filters.size(); i++) {
		auto &f = *filters[i];
		D_ASSERT(f.bindings.size() <= 1);
		auto action = actions[i];
		if (action == ProjectionFilterAction::KEEP || (f.has_barrier && hold_back_barriers)) {
			remain_expressions.push_back(std::move(f.filter));
			continue;
		}
		if (action == ProjectionFilterAction::SPLIT) {
			split_expressions.push_back(std::move(f.filter));
			continue;
		}
		auto pushed = ReplaceProjectionBindings(proj, std::move(f.filter));
		if (action == ProjectionFilterAction::REWRITE) {
			LogicalFilter rewritten(std::move(pushed));
			optimizer.rewriter.VisitOperator(rewritten);
			pushed =
			    BoundConjunctionExpression::Create(ExpressionType::CONJUNCTION_AND, std::move(rewritten.expressions));
		}
		if (child_pushdown.AddFilter(std::move(pushed)) == FilterResult::UNSATISFIABLE) {
			return make_uniq<LogicalEmptyResult>(std::move(op));
		}
	}
	child_pushdown.GenerateFilters();
	// now push into children
	op->children[0] = child_pushdown.Rewrite(std::move(op->children[0]));
	if (op->children[0]->type == LogicalOperatorType::LOGICAL_EMPTY_RESULT) {
		// child returns an empty result: generate an empty result here too
		return make_uniq<LogicalEmptyResult>(std::move(op));
	}
	if (!split_expressions.empty()) {
		op = SplitProjection(std::move(op), std::move(split_expressions));
	}
	return AddLogicalFilter(std::move(op), std::move(remain_expressions));
}

} // namespace duckdb
