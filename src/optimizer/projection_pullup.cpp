#include "duckdb/optimizer/projection_pullup.hpp"
#include "duckdb/planner/operator/logical_projection.hpp"
#include "duckdb/planner/operator/logical_comparison_join.hpp"
#include "duckdb/planner/operator/logical_filter.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/optimizer/optimizer.hpp"
#include "duckdb/planner/binder.hpp"

namespace duckdb {

void ProjectionPullup::PopParents(const LogicalOperator &op) {
	// pop back elements until the last operator in the stack is THIS operator
	while (!parents.empty() && &parents.back().op.get() != &op) {
		parents.pop_back();
	}
	// then pop THIS operator back, and stop
	if (!parents.empty()) {
		parents.pop_back();
	}
}

void ProjectionPullup::ClearParentProjectionMaps() {
	for (auto &parent : parents) {
		if (parent.projection_map) {
			parent.projection_map->clear();
		}
	}
}

optional_ptr<LogicalOperator> ProjectionPullup::FindParent(LogicalOperator &target, LogicalOperator &current) {
	if (&current == &target) {
		return nullptr;
	}
	for (auto &child : current.children) {
		if (child.get() == &target) {
			return &current;
		}
		if (child) {
			auto result = FindParent(target, *child);
			if (result) {
				return result;
			}
		}
	}
	return nullptr;
}

void ProjectionPullup::InsertProjectionBelowOp(unique_ptr<LogicalOperator> &op, unique_ptr<LogicalOperator> &child,
                                               bool stop_at_op) {
	// Insertion rewrites bindings eagerly, and the child starts an independent replacement scope.
	FlushReplacements();
	if (child->type != LogicalOperatorType::LOGICAL_PROJECTION) {
		auto proj_index = optimizer.binder.GenerateTableIndex();
		auto child_bindings = child->GetColumnBindings();

		ColumnBindingReplacer replacer;
		for (idx_t col_idx = 0; col_idx < child_bindings.size(); col_idx++) {
			const auto &old_binding = child_bindings[col_idx];
			replacer.replacement_bindings.emplace_back(old_binding,
			                                           ColumnBinding(proj_index, ProjectionIndex(col_idx)));
		}

		auto new_projection = LogicalProjection::CreateIdentity(proj_index, std::move(child));
		if (new_projection->children[0]->has_estimated_cardinality) {
			new_projection->SetEstimatedCardinality(new_projection->children[0]->estimated_cardinality);
		}
		child = std::move(new_projection);

		if (stop_at_op) {
			replacer.stop_operator = op.get();
		} else {
			replacer.stop_operator = child.get();
		}
		replacer.VisitOperator(*root);
	}
	// the projection kept below this operator is a binding barrier: nothing above it
	// can reference bindings produced underneath, so the subtree runs its own pass
	// with the projection as replacement root instead of walking the whole plan for
	// every pull inside it
	OptimizeSubtree(optimizer, child, child->children[0]);
}

void ProjectionPullup::RemoveProjection(unique_ptr<LogicalOperator> &op, LogicalProjection &proj,
                                        vector<ColumnBinding> &proj_bindings) {
	for (idx_t i = 0; i < proj.expressions.size(); i++) {
		if (proj.expressions[i]->GetExpressionType() != ExpressionType::BOUND_COLUMN_REF) {
			D_ASSERT(proj.expressions[i]->GetExpressionType() == ExpressionType::VALUE_CONSTANT);
			continue;
		}
		auto &colref = proj.expressions[i]->Cast<BoundColumnRefExpression>();
		replacements.Add(proj_bindings[i], colref.Binding());
	}

	// Continue through the exposed child. Resolve pending bindings when inspecting operators,
	// instead of rewriting the entire root for every projection removed.
	auto child = std::move(op->children[0]);
	op = std::move(child);
	VisitOperator(op);

	return;
}
void ProjectionPullup::PullUpNonColrefProjection(unique_ptr<LogicalOperator> &op, LogicalProjection &proj,
                                                 vector<ColumnBinding> &proj_bindings, idx_t pull_up_to_here) {
	// Moving a projection inspects output layouts and performs its own eager binding rewrites.
	FlushReplacements();
	// Not all expressions are colrefs. We can pull up instead of removing
	for (idx_t i = 0; i < parents.size(); i++) {
		LogicalOperator &parent_op = parents[i].op.get();

		// Do not pull non-colref expressions through outer joins.
		// non-colref expressions on the nullable side of a LEFT/RIGHT/OUTER JOIN must not be pulled above the
		// join. If pulled up, expressions (e.g COALESCE) evaluate after the join and return non-null for
		// unmatched rows instead of null.
		if (parent_op.type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN ||
		    parent_op.type == LogicalOperatorType::LOGICAL_ANY_JOIN) {
			auto &join = parent_op.Cast<LogicalComparisonJoin>();
			if (join.join_type == JoinType::LEFT || join.join_type == JoinType::RIGHT ||
			    join.join_type == JoinType::OUTER) {
				// Recurse into child without pulling up
				ProjectionPullup next(optimizer, root, replacements, true);
				next.VisitOperator(proj.children[0]);
				return;
			}
		}
	}

	LogicalOperator &insert_at_node = parents[parents.size() - pull_up_to_here].op.get();

	// FIXME: this can be done faster/better
	auto parent_of_insert = FindParent(insert_at_node, *root);

	// Prepare the column binding replacer once
	ColumnBindingReplacer replacer;
	for (idx_t i = 0; i < proj.expressions.size(); i++) {
		if (proj.expressions[i]->GetExpressionType() == ExpressionType::BOUND_COLUMN_REF) {
			auto &colref = proj.expressions[i]->Cast<BoundColumnRefExpression>();
			replacer.replacement_bindings.emplace_back(proj_bindings[i], colref.Binding());
		}
	}
	for (idx_t i = 0; i < pull_up_to_here; i++) {
		replacer.VisitOperator(parents[i].op.get());
	}
	replacer.replacement_bindings.clear();

	// Clear active ancestor projection maps before reading insert_at_node and lifting the projection above them.
	ClearParentProjectionMaps();

	// actually pull up the projection
	insert_at_node.ResolveOperatorTypes();
	auto insert_bindings = insert_at_node.GetColumnBindings();
	const auto insert_types = insert_at_node.types;

	column_binding_set_t existing_bindings(proj_bindings.begin(), proj_bindings.end());
	auto projection_to_move = std::move(op);
	op = std::move(projection_to_move->children[0]);
	projection_to_move->has_estimated_cardinality = insert_at_node.has_estimated_cardinality;
	projection_to_move->estimated_cardinality = insert_at_node.estimated_cardinality;

	idx_t next_col = proj.expressions.size();
	for (idx_t i = 0; i < insert_bindings.size(); i++) {
		if (existing_bindings.find(insert_bindings[i]) == existing_bindings.end()) {
			proj.expressions.push_back(make_uniq<BoundColumnRefExpression>(insert_types[i], insert_bindings[i]));
			replacer.replacement_bindings.emplace_back(insert_bindings[i],
			                                           ColumnBinding(proj.table_index, ProjectionIndex(next_col)));
			next_col++;
		}
	}
	replacer.stop_operator = &insert_at_node;
	replacer.VisitOperator(*root);

	// Find where to rewire the plan
	if (!parent_of_insert) {
		projection_to_move->children[0] = std::move(root);
		root = std::move(projection_to_move);
	} else {
		for (auto &child_ptr : parent_of_insert->children) {
			if (child_ptr.get() == &insert_at_node) {
				projection_to_move->children[0] = std::move(child_ptr);
				child_ptr = std::move(projection_to_move);
				break;
			}
		}
	}

	// The caller's traversal no longer reaches the subtree left behind by the moved projection.
	ProjectionPullup next(optimizer, root, replacements, true);
	next.VisitOperator(op);
}

static bool IsProjectionBarrier(const LogicalOperator &op) {
	return op.type == LogicalOperatorType::LOGICAL_PROJECTION ||
	       op.type == LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY;
}

static bool ResetsProjectionBarrier(const LogicalOperator &op) {
	switch (op.type) {
	case LogicalOperatorType::LOGICAL_CREATE_TABLE:
	case LogicalOperatorType::LOGICAL_INSERT:
	case LogicalOperatorType::LOGICAL_UPDATE:
	case LogicalOperatorType::LOGICAL_DELETE:
	case LogicalOperatorType::LOGICAL_MERGE_INTO:
		return true;
	default:
		return false;
	}
}

static bool IsIdentityProjection(const LogicalProjection &proj) {
	auto child_bindings = proj.children[0]->GetColumnBindings();
	if (proj.expressions.size() != child_bindings.size()) {
		return false;
	}
	for (idx_t i = 0; i < proj.expressions.size(); i++) {
		if (proj.expressions[i]->GetExpressionType() != ExpressionType::BOUND_COLUMN_REF) {
			return false;
		}
		if (proj.expressions[i]->Cast<BoundColumnRefExpression>().Binding() != child_bindings[i]) {
			return false;
		}
	}
	return true;
}

static bool HasComputedExpression(const column_binding_map_t<unique_ptr<Expression>> &projection_map) {
	for (auto &entry : projection_map) {
		auto type = entry.second->GetExpressionType();
		if (type != ExpressionType::BOUND_COLUMN_REF && type != ExpressionType::VALUE_CONSTANT) {
			return true;
		}
	}
	return false;
}

static bool IsInnerJoin(const LogicalOperator &op) {
	if (op.type != LogicalOperatorType::LOGICAL_COMPARISON_JOIN && op.type != LogicalOperatorType::LOGICAL_ANY_JOIN) {
		return false;
	}
	return op.Cast<LogicalJoin>().join_type == JoinType::INNER;
}

static bool HasJoinBelow(const LogicalOperator &op) {
	reference<const LogicalOperator> current = op;
	while (current.get().children.size() == 1) {
		current = *current.get().children[0];
	}
	return current.get().children.size() > 1;
}

// Filter pushdown keeps throwing expressions above projections. Removing a projection over a join would let the join
// order optimizer evaluate them before the joins that remove rows, also when they reference other relations.
static bool IsThrowingProjectionFilter(const Expression &expr,
                                       const column_binding_map_t<unique_ptr<Expression>> &projection_map) {
	if (!expr.CanThrow()) {
		return false;
	}
	bool references_projection = false;
	ExpressionIterator::VisitExpression<BoundColumnRefExpression>(expr, [&](const BoundColumnRefExpression &colref) {
		if (projection_map.find(colref.Binding()) != projection_map.end()) {
			references_projection = true;
		}
	});
	return references_projection;
}

void ProjectionPullup::CanPullThrough(column_binding_map_t<unique_ptr<Expression>> &projection_map,
                                      const LogicalProjection &proj, bool &can_pull_through) {
	const auto has_join_below = HasJoinBelow(proj);
	// Keep computations close to their inputs when pulling them up would only cross an inner join.
	const auto keep_below_inner_joins = !has_join_below && HasComputedExpression(projection_map);
	// if expressions in the projections are colrefs, we can always pull it up
	// if it's not a colref, we can pull it up only if it does not appear in the operator enumerate expressions
	for (idx_t i = parents.size(); i > 0; i--) {
		idx_t parent_idx = i - 1;
		LogicalOperator &parent_op = parents[parent_idx].op.get();
		// Ancestors may still reference removed projections. Normalize their own bindings before
		// inspecting expressions so eligibility checks can use ordinary binding lookups.
		ColumnBindingRewrite::ApplyToOperatorBindings(parent_op, replacements);
		can_pull_through = true;

		if (parent_op.type == LogicalOperatorType::LOGICAL_CROSS_PRODUCT) {
			// Aggregate and scalar output projections do not hide join relations.
			if (proj.children[0]->type == LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY ||
			    proj.children[0]->type == LogicalOperatorType::LOGICAL_DUMMY_SCAN) {
				can_pull_through = false;
				break;
			}
			// Keep computations below a cross product to avoid multiplying their evaluation.
			if (HasComputedExpression(projection_map)) {
				can_pull_through = false;
				return;
			}
		}
		if (keep_below_inner_joins && IsInnerJoin(parent_op)) {
			can_pull_through = false;
			return;
		}

		LogicalOperatorVisitor::EnumerateExpressions(parent_op, [&](unique_ptr<Expression> *expr) {
			if (has_join_below && IsThrowingProjectionFilter(**expr, projection_map)) {
				can_pull_through = false;
				return;
			}
			ExpressionIterator::EnumerateExpression(*expr, [&](unique_ptr<Expression> &child_expr) {
				if (child_expr->GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF) {
					return;
				}

				auto &colref = child_expr->Cast<BoundColumnRefExpression>();
				auto entry = projection_map.find(colref.Binding());

				if (entry == projection_map.end()) {
					return;
				}

				// This parent references a projection output
				// If that output is NOT a simple column ref, we cannot pull through
				if (entry->second->GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF) {
					can_pull_through = false;
				}
			});
		});

		if (!can_pull_through) {
			break;
		}
	}
}

void ProjectionPullup::Optimize(Optimizer &optimizer, unique_ptr<LogicalOperator> &op) {
	OptimizeSubtree(optimizer, op, op);
}

void ProjectionPullup::OptimizeSubtree(Optimizer &optimizer, unique_ptr<LogicalOperator> &root,
                                       unique_ptr<LogicalOperator> &op) {
	BindingReplacementGraph pending;
	ProjectionPullup next(optimizer, root, pending, IsProjectionBarrier(*root));
	next.VisitOperator(op);
	next.FlushReplacements();
}

void ProjectionPullup::FlushReplacements() {
	if (replacements.Empty()) {
		return;
	}
	CorrelatedColumnBindingReplacer replacer(replacements);
	replacer.VisitOperator(*root);
	replacements = BindingReplacementGraph();
}

void ProjectionPullup::VisitOperator(unique_ptr<LogicalOperator> &op) {
	ColumnBindingRewrite::ApplyToOperatorBindings(*op, replacements);
	switch (op->type) {
	// These operators depend on column order.
	// If their immediate child is a projection, keep it and recurse into the projection’s child.
	// If no projection is present, insert one, then recurse into the newly added projection’s child.
	case LogicalOperatorType::LOGICAL_INTERSECT:
	case LogicalOperatorType::LOGICAL_EXCEPT:
	case LogicalOperatorType::LOGICAL_UNION: {
		for (auto &child : op->children) {
			InsertProjectionBelowOp(op, child, true);
		}
		return;
	}
	case LogicalOperatorType::LOGICAL_RECURSIVE_CTE:
	case LogicalOperatorType::LOGICAL_MATERIALIZED_CTE:
	case LogicalOperatorType::LOGICAL_CTE_REF:
	case LogicalOperatorType::LOGICAL_COPY_TO_FILE:
	case LogicalOperatorType::LOGICAL_PIVOT: {
		for (auto &child : op->children) {
			InsertProjectionBelowOp(op, child, false);
		}
		return;
	}
	case LogicalOperatorType::LOGICAL_CROSS_PRODUCT: {
		auto &cross_product = *op;
		parents.emplace_back(cross_product);
		VisitOperatorChildren(cross_product);
		PopParents(cross_product);
		return;
	}
	case LogicalOperatorType::LOGICAL_ANY_JOIN:
	case LogicalOperatorType::LOGICAL_COMPARISON_JOIN: {
		auto &comp_join = op->Cast<LogicalComparisonJoin>();
		if (comp_join.join_type == JoinType::MARK || comp_join.join_type == JoinType::SINGLE) {
			break; // bail
		}

		// We can pull through this operator, add it to the stack
		parents.emplace_back(comp_join, comp_join.left_projection_map);
		VisitChildOfOperatorWithProjectionMap(comp_join.children[0], comp_join.left_projection_map);
		if (comp_join.join_type == JoinType::SEMI || comp_join.join_type == JoinType::ANTI) {
			// RHS: Cannot pull through. Add a projection "barrier"
			InsertProjectionBelowOp(op, comp_join.children[1], false);
		} else {
			// All other joins: recurse normally on RHS
			D_ASSERT(!parents.empty() && &parents.back().op.get() == &comp_join);
			parents.back().projection_map = comp_join.right_projection_map;
			VisitChildOfOperatorWithProjectionMap(comp_join.children[1], comp_join.right_projection_map);
		}

		PopParents(comp_join);
		return;
	}
	case LogicalOperatorType::LOGICAL_FILTER: {
		// We can pull through this operator, add it to the stack
		auto &filter = op->Cast<LogicalFilter>();
		parents.emplace_back(filter, filter.projection_map);

		// Recurse
		VisitChildOfOperatorWithProjectionMap(filter.children[0], filter.projection_map);

		PopParents(filter);
		return;
	}
	case LogicalOperatorType::LOGICAL_PROJECTION: {
		auto &proj = op->Cast<LogicalProjection>();
		auto proj_bindings = proj.GetColumnBindings();
		// Check if all expressions are simple column refs
		// Cannot pull this projection up safely if any expression is not a column ref
		bool all_column_refs = true;
		column_binding_map_t<unique_ptr<Expression>> projection_map;
		for (idx_t i = 0; i < proj.expressions.size(); i++) {
			projection_map[proj_bindings[i]] = proj.expressions[i]->Copy();
			if (proj.expressions[i]->GetExpressionType() != ExpressionType::BOUND_COLUMN_REF) {
				all_column_refs = false;
			}
			if (proj.expressions[i]->IsVolatile() || proj.expressions[i]->CanThrow()) {
				ProjectionPullup next(optimizer, root, replacements, true);
				next.VisitOperator(proj.children[0]);
				return; // bail
			}
		}

		bool can_pull_through = true;

		// if expressions in the projections are colrefs, we can always pull it up
		// if it's not a colref, we can pull it up only if it does not appear in the operator enumerate expressions
		idx_t pull_up_to_here = parents.size();
		CanPullThrough(projection_map, proj, can_pull_through);

		// Partial pullup is intentionally not implemented.
		// Pulling a projection only partially up could leave it in an intermediate state between operators. This would
		// reduce the opportunities for join reordering without providing any benefit.
		if (!can_pull_through) {
			// Recurse into child;
			ProjectionPullup next(optimizer, root, replacements, true);
			next.VisitOperator(proj.children[0]);
			return;
		}

		// after the loop we figured out how far we can pull it up
		// If we can pull up, replace bindings along parents and remove this projection
		if (pull_up_to_here > 0) {
			// Do not remove projections above UNNEST. The projection above the unnest extracts just the required
			// fields. Removing it forces all other operators to carry the full struct, eventually causing the
			// memory blowup.
			if (op->children[0]->type == LogicalOperatorType::LOGICAL_UNNEST) {
				parents.emplace_back(*op);
				VisitOperator(op->children[0]);
				PopParents(*op);
				return;
			}
			if (all_column_refs) {
				// Without a projection barrier above, removing a narrowing or reordering projection widens
				// pass-through ancestors (e.g., Filter/OrderBy above EXCEPT ALL/INTERSECT ALL joins).
				if (!has_projection_barrier && !IsIdentityProjection(proj)) {
					ProjectionPullup next(optimizer, root, replacements, true);
					next.VisitOperator(proj.children[0]);
					return;
				}
				RemoveProjection(op, proj, proj_bindings);
				return;
			}
			PullUpNonColrefProjection(op, proj, proj_bindings, pull_up_to_here);
			return;
		}

		// Recurse on child
		ProjectionPullup next(optimizer, root, replacements, true);
		next.VisitOperator(op->children[0]);
		PopParents(*op);
		return;
	}
	default: {
		break;
	}
	}

	// Start a fresh pullup scope for the children, sharing pending binding replacements.
	const bool child_has_barrier =
	    IsProjectionBarrier(*op) || (!ResetsProjectionBarrier(*op) && has_projection_barrier);
	ProjectionPullup next(optimizer, root, replacements, child_has_barrier);
	next.VisitOperatorChildren(*op);
	ColumnBindingRewrite::ApplyToOperatorBindings(*op, replacements);
	if (op->type == LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY &&
	    op->children[0]->type == LogicalOperatorType::LOGICAL_PROJECTION) {
		auto &projection = op->children[0]->Cast<LogicalProjection>();
		if (projection.children[0]->type != LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
			return;
		}
		for (auto &expr : projection.expressions) {
			if (expr->GetExpressionType() != ExpressionType::BOUND_COLUMN_REF &&
			    expr->GetExpressionType() != ExpressionType::VALUE_CONSTANT) {
				return;
			}
		}
		bool can_remove = true;
		LogicalOperatorVisitor::EnumerateExpressions(*op, [&](unique_ptr<Expression> *expr) {
			ExpressionIterator::VisitExpression<BoundColumnRefExpression>(
			    **expr, [&](const BoundColumnRefExpression &ref) {
				    if (ref.Binding().table_index == projection.table_index) {
					    auto &projected = *projection.expressions[ref.Binding().column_index.GetIndex()];
					    can_remove &= projected.GetExpressionType() == ExpressionType::BOUND_COLUMN_REF;
				    }
			    });
		});
		if (!can_remove) {
			return;
		}
		// Aggregate outputs do not depend on the child's column order.
		auto bindings = projection.GetColumnBindings();
		next.RemoveProjection(op->children[0], projection, bindings);
	}
}
} // namespace duckdb
