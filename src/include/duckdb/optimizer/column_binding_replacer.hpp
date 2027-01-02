//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/optimizer/column_binding_replacer.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/planner/column_binding_map.hpp"
#include "duckdb/planner/logical_operator.hpp"

#include <functional>

namespace duckdb {

class BoundColumnRefExpression;
class BoundSubqueryExpression;
class ColumnBindingReplacer;

struct ReplacementBinding {
public:
	ReplacementBinding(ColumnBinding old_binding, ColumnBinding new_binding);
	ReplacementBinding(ColumnBinding old_binding, ColumnBinding new_binding, LogicalType new_type);

public:
	ColumnBinding old_binding;
	ColumnBinding new_binding;

	bool replace_type;
	LogicalType new_type;
};

//! A validated graph of direct binding replacement edges.
//! Resolution follows these edges transitively and is independent of insertion order.
class BindingReplacementGraph {
public:
	ColumnBinding Resolve(ColumnBinding binding) const;
	//! Resolve a binding and any type replacement through the graph.
	ReplacementBinding ResolveReplacement(ColumnBinding binding) const;
	//! Find the direct replacement edge for a binding, if any
	optional_ptr<const ReplacementBinding> Find(ColumnBinding old_binding) const;
	bool TryAdd(const ReplacementBinding &replacement);
	void Add(ColumnBinding old_binding, ColumnBinding new_binding);
	void Add(const ReplacementBinding &replacement);
	void Merge(const BindingReplacementGraph &replacements);
	void AddTo(ColumnBindingReplacer &replacer) const;
	//! Collapse the graph to single edges that resolve into the given output boundary, dropping edges that do not.
	//! Resolution at any enclosing boundary is unaffected because operators above cannot see bindings dropped here.
	BindingReplacementGraph ScopedToBoundary(const vector<ColumnBinding> &boundary) const;

	bool Empty() const {
		return replacement_bindings.empty();
	}
	vector<ReplacementBinding>::const_iterator begin() const {
		return replacement_bindings.begin();
	}
	vector<ReplacementBinding>::const_iterator end() const {
		return replacement_bindings.end();
	}

private:
	struct CachedReplacement {
		CachedReplacement(const ReplacementBinding &replacement_p, idx_t type_version_p)
		    : replacement(replacement_p), type_version(type_version_p) {
		}

		ReplacementBinding replacement;
		idx_t type_version;
	};

	optional_ptr<ReplacementBinding> FindCached(ColumnBinding binding) const;

private:
	vector<ReplacementBinding> replacement_bindings;
	//! Index into replacement_bindings by old_binding (unique by construction)
	column_binding_map_t<idx_t> binding_slots;
	//! Same slots as replacement_bindings; shortcuts must not overwrite direct edges used at output boundaries.
	mutable vector<CachedReplacement> cached_replacements;
	//! Enriching an existing edge's type invalidates shortcuts lazily.
	idx_t type_version = 0;
};

//! The ColumnBindingReplacer updates column bindings (e.g., after changing the operator plan), utility for optimizers
class ColumnBindingReplacer : public LogicalOperatorVisitor {
public:
	ColumnBindingReplacer();
	//! Borrow a graph for transitive lookups without copying its replacement edges.
	explicit ColumnBindingReplacer(const BindingReplacementGraph &replacements);

public:
	//! Update each operator of the plan, recursing directly into children without resolving projection maps
	void VisitOperator(LogicalOperator &op) override;
	//! Update bindings owned by this operator without visiting its children
	virtual void VisitOperatorBindings(LogicalOperator &op);
	void VisitExpression(unique_ptr<Expression> *expression) override;
	//! Add binding replacements by position
	void AddReplacements(const vector<ColumnBinding> &old_bindings, const vector<ColumnBinding> &new_bindings);
	//! Index replacement_bindings by old_binding for O(1) lookup. Only takes effect for replacement lists that
	//! sequential application cannot chain (no new_binding occurs as an old_binding); otherwise lookups stay linear.
	//! Call after the replacement list is complete; later list changes invalidate the index.
	void BuildIndex();
	//! Apply the replacement list to a single binding (and optionally its type)
	void Replace(ColumnBinding &binding) const;
	void Replace(ColumnBinding &binding, LogicalType &type) const;

protected:
	unique_ptr<Expression> VisitReplace(BoundColumnRefExpression &expr, unique_ptr<Expression> *expr_ptr) override;
	//! Find the applicable replacement, using the index if one was built
	optional_ptr<const ReplacementBinding> FindReplacement(ColumnBinding binding) const;

public:
	//! Do not recurse further than this operator (optional)
	optional_ptr<LogicalOperator> stop_operator;

	//! Contains all bindings that need to be updated
	vector<ReplacementBinding> replacement_bindings;

private:
	optional_ptr<const BindingReplacementGraph> replacement_graph;
	column_binding_map_t<idx_t> replacement_index;
	bool use_index = false;
};

//! Like ColumnBindingReplacer, but also updates correlated-column metadata and nested subquery plans.
class CorrelatedColumnBindingReplacer : public ColumnBindingReplacer {
public:
	using ColumnBindingReplacer::ColumnBindingReplacer;

	void VisitOperatorBindings(LogicalOperator &op) override;

protected:
	using ColumnBindingReplacer::VisitReplace;
	unique_ptr<Expression> VisitReplace(BoundSubqueryExpression &expr, unique_ptr<Expression> *expr_ptr) override;
};

//! Applies binding replacements together with their projection-layout invariants.
class ColumnBindingRewrite {
public:
	//! Map corresponding output positions after a value/type-preserving replacement of the same arity.
	//! Restore repeated binding identities with a selection if the replacement gave them distinct bindings.
	static void ReplaceOutputBindings(unique_ptr<LogicalOperator> &op, const vector<ColumnBinding> &old_bindings,
	                                  BindingReplacementGraph &replacements);
	//! Rewrite a child, preserving the parent's explicit and implicit projection selections and updating its bindings.
	//! The callback may replace or wrap the child and must record its binding replacements in the supplied graph.
	//! Callers must still rewrite affected ancestors and resolve operator types after the complete transformation.
	static void
	RewriteChild(unique_ptr<LogicalOperator> &op, idx_t child_index,
	             const std::function<void(unique_ptr<LogicalOperator> &, BindingReplacementGraph &)> &rewrite);
	//! Apply the output-boundary view of a complete replacement graph to one parent-child edge.
	static void ApplyToChild(unique_ptr<LogicalOperator> &op, idx_t child_index,
	                         vector<ColumnBinding> old_child_bindings, const BindingReplacementGraph &replacements);
	static void ApplyToOperatorBindings(LogicalOperator &op, const BindingReplacementGraph &replacements);
	//! Verify that every previous public output binding is still reachable at the rewritten output boundary.
	static void ValidateOutput(const vector<ColumnBinding> &old_output, const vector<ColumnBinding> &new_output,
	                           const BindingReplacementGraph &replacements);
	//! Preserve the selected child bindings across a layout change, failing if any selected binding is lost.
	static void RemapProjectionMapStrict(vector<ProjectionIndex> &projection_map,
	                                     const vector<ColumnBinding> &child_bindings_before,
	                                     const vector<ColumnBinding> &child_bindings_after);
};

//! Iterative postorder rewrites that preserve output positions and repeated binding identities.
//! Requires fully planned input: bound subqueries must already have been flattened into operators.
class LayoutPreservingRewriter {
public:
	virtual ~LayoutPreservingRewriter() = default;

	//! Repair each original operator's bindings and types before rewriting it; skip generated subtrees.
	void RewritePlan(unique_ptr<LogicalOperator> &op);

protected:
	//! Return false to skip this operator and its subtree. Entry hooks must not change the tree.
	virtual bool EnterOperator(LogicalOperator &op) {
		return true;
	}
	virtual void EnterChild(LogicalOperator &op, idx_t child_index) {
	}
	//! Preserve public output values/types by position and record their renames for original consumers.
	//! Mutate only this subtree, preserve repeated binding identities and resolve new/modified operator types.
	virtual void RewriteOperator(unique_ptr<LogicalOperator> &op, BindingReplacementGraph &replacements) = 0;
};

} // namespace duckdb
