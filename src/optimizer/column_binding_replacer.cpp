#include "duckdb/optimizer/column_binding_replacer.hpp"

#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_subquery_expression.hpp"
#include "duckdb/planner/operator/logical_cte.hpp"
#include "duckdb/planner/operator/logical_dependent_join.hpp"
#include "duckdb/planner/operator/logical_filter.hpp"
#include "duckdb/planner/operator/logical_secure_view.hpp"
#include "duckdb/planner/column_binding_map.hpp"

namespace duckdb {

ReplacementBinding::ReplacementBinding(ColumnBinding old_binding, ColumnBinding new_binding)
    : old_binding(old_binding), new_binding(new_binding), replace_type(false) {
}

ReplacementBinding::ReplacementBinding(ColumnBinding old_binding, ColumnBinding new_binding, LogicalType new_type)
    : old_binding(old_binding), new_binding(new_binding), replace_type(true), new_type(std::move(new_type)) {
}

ReplacementBinding BindingReplacementGraph::ResolveReplacement(ColumnBinding binding) const {
	ReplacementBinding result(binding, binding);
	auto last_type_binding = binding;
	idx_t traversed_edges = 0;
	while (auto replacement = FindCached(result.new_binding)) {
		if (++traversed_edges > replacement_bindings.size()) {
			throw InternalException("Cyclic column binding replacements");
		}
		result.new_binding = replacement->new_binding;
		if (replacement->replace_type) {
			last_type_binding = replacement->old_binding;
			result.replace_type = true;
			result.new_type = replacement->new_type;
		}
	}
	auto replace_type = result.replace_type;
	while (auto replacement = FindCached(binding)) {
		auto next = replacement->new_binding;
		replacement->new_binding = result.new_binding;
		replacement->replace_type = replace_type;
		replacement->new_type = replace_type ? result.new_type : LogicalType();
		if (binding == last_type_binding) {
			replace_type = false;
		}
		binding = next;
	}
	return result;
}

optional_ptr<ReplacementBinding> BindingReplacementGraph::FindCached(ColumnBinding binding) const {
	auto entry = binding_slots.find(binding);
	if (entry == binding_slots.end()) {
		return nullptr;
	}
	auto &cached = cached_replacements[entry->second];
	if (cached.type_version != type_version) {
		cached.replacement = replacement_bindings[entry->second];
		cached.type_version = type_version;
	}
	return cached.replacement;
}

optional_ptr<const ReplacementBinding> BindingReplacementGraph::Find(ColumnBinding old_binding) const {
	auto entry = binding_slots.find(old_binding);
	if (entry == binding_slots.end()) {
		return nullptr;
	}
	return replacement_bindings[entry->second];
}

ColumnBinding BindingReplacementGraph::Resolve(ColumnBinding binding) const {
	return ResolveReplacement(binding).new_binding;
}

void BindingReplacementGraph::Add(ColumnBinding old_binding, ColumnBinding new_binding) {
	Add(ReplacementBinding(old_binding, new_binding));
}

bool BindingReplacementGraph::TryAdd(const ReplacementBinding &replacement) {
	auto resolved_new = ResolveReplacement(replacement.new_binding);
	if (replacement.old_binding == resolved_new.new_binding) {
		if (replacement.old_binding != replacement.new_binding) {
			return false;
		}
		return true;
	}
	auto slot = binding_slots.find(replacement.old_binding);
	if (slot != binding_slots.end()) {
		auto &existing = replacement_bindings[slot->second];
		if (existing.new_binding != replacement.new_binding ||
		    (existing.replace_type && replacement.replace_type && existing.new_type != replacement.new_type)) {
			return false;
		}
		if (!existing.replace_type && replacement.replace_type) {
			existing.replace_type = true;
			existing.new_type = replacement.new_type;
			type_version++;
		}
		return true;
	}
	binding_slots.emplace(replacement.old_binding, replacement_bindings.size());
	if (replacement.replace_type) {
		replacement_bindings.emplace_back(replacement.old_binding, replacement.new_binding, replacement.new_type);
	} else {
		replacement_bindings.emplace_back(replacement.old_binding, replacement.new_binding);
	}
	cached_replacements.emplace_back(replacement_bindings.back(), type_version);
	return true;
}

void BindingReplacementGraph::Add(const ReplacementBinding &replacement) {
	if (!TryAdd(replacement)) {
		throw InternalException("Conflicting or cyclic column binding replacement for %s",
		                        replacement.old_binding.ToString());
	}
}

void BindingReplacementGraph::Merge(const BindingReplacementGraph &replacements) {
	for (auto &replacement : replacements.replacement_bindings) {
		Add(replacement);
	}
}

void BindingReplacementGraph::AddTo(ColumnBindingReplacer &replacer) const {
	for (auto &replacement : replacement_bindings) {
		auto resolved = ResolveReplacement(replacement.old_binding);
		if (resolved.replace_type) {
			replacer.replacement_bindings.emplace_back(replacement.old_binding, resolved.new_binding,
			                                           resolved.new_type);
		} else {
			replacer.replacement_bindings.emplace_back(replacement.old_binding, resolved.new_binding);
		}
	}
}

ColumnBindingReplacer::ColumnBindingReplacer() {
}

ColumnBindingReplacer::ColumnBindingReplacer(const BindingReplacementGraph &replacements)
    : replacement_graph(replacements) {
}

void ColumnBindingReplacer::AddReplacements(const vector<ColumnBinding> &old_bindings,
                                            const vector<ColumnBinding> &new_bindings) {
	D_ASSERT(!replacement_graph);
	if (old_bindings.size() != new_bindings.size()) {
		throw InternalException("Column binding replacement lists must have the same size");
	}
	replacement_bindings.reserve(replacement_bindings.size() + old_bindings.size());
	for (idx_t i = 0; i < old_bindings.size(); i++) {
		if (old_bindings[i] != new_bindings[i]) {
			replacement_bindings.emplace_back(old_bindings[i], new_bindings[i]);
		}
	}
}

void ColumnBindingReplacer::BuildIndex() {
	D_ASSERT(!replacement_graph);
	replacement_index.clear();
	use_index = false;
	column_binding_map_t<idx_t> index;
	index.reserve(replacement_bindings.size());
	for (idx_t i = 0; i < replacement_bindings.size(); i++) {
		// Sequential application takes the first match, so keep the first slot for duplicate old bindings
		index.emplace(replacement_bindings[i].old_binding, i);
	}
	for (auto &replacement : replacement_bindings) {
		if (index.find(replacement.new_binding) != index.end()) {
			// Sequential application could chain through this new binding; an indexed lookup could not
			return;
		}
	}
	replacement_index = std::move(index);
	use_index = true;
}

optional_ptr<const ReplacementBinding> ColumnBindingReplacer::FindReplacement(ColumnBinding binding) const {
	D_ASSERT(use_index);
	auto entry = replacement_index.find(binding);
	if (entry == replacement_index.end()) {
		return nullptr;
	}
	return replacement_bindings[entry->second];
}

void ColumnBindingReplacer::Replace(ColumnBinding &binding) const {
	if (replacement_graph) {
		D_ASSERT(replacement_bindings.empty());
		binding = replacement_graph->Resolve(binding);
		return;
	}
	if (use_index) {
		auto replacement = FindReplacement(binding);
		if (replacement) {
			binding = replacement->new_binding;
		}
		return;
	}
	for (auto &replacement : replacement_bindings) {
		if (binding == replacement.old_binding) {
			binding = replacement.new_binding;
		}
	}
}

void ColumnBindingReplacer::Replace(ColumnBinding &binding, LogicalType &type) const {
	if (replacement_graph) {
		D_ASSERT(replacement_bindings.empty());
		auto replacement = replacement_graph->ResolveReplacement(binding);
		binding = replacement.new_binding;
		if (replacement.replace_type) {
			type = replacement.new_type;
		}
		return;
	}
	if (use_index) {
		auto replacement = FindReplacement(binding);
		if (replacement) {
			binding = replacement->new_binding;
			if (replacement->replace_type) {
				type = replacement->new_type;
			}
		}
		return;
	}
	for (auto &replacement : replacement_bindings) {
		if (binding != replacement.old_binding) {
			continue;
		}
		binding = replacement.new_binding;
		if (replacement.replace_type) {
			type = replacement.new_type;
		}
	}
}

static void ReplaceCorrelatedColumns(CorrelatedColumns &columns, const ColumnBindingReplacer &replacer) {
	for (auto &column : columns) {
		replacer.Replace(column.binding, column.type);
	}
}

void ColumnBindingReplacer::VisitOperator(LogicalOperator &op) {
	if (stop_operator && stop_operator.get() == &op) {
		return;
	}
	// Binding replacement keeps child layouts intact, so projection maps are left untouched
	for (auto &child : op.children) {
		VisitOperator(*child);
	}
	VisitOperatorBindings(op);
}

void ColumnBindingReplacer::VisitOperatorBindings(LogicalOperator &op) {
	if (op.type == LogicalOperatorType::LOGICAL_SECURE_VIEW) {
		auto &view = op.Cast<LogicalSecureView>();
		for (auto &binding : view.output_bindings) {
			Replace(binding);
		}
	}
	VisitOperatorExpressions(op);
}

void ColumnBindingReplacer::VisitExpression(unique_ptr<Expression> *expression) {
	VisitExpressionIteratively(expression);
}

unique_ptr<Expression> ColumnBindingReplacer::VisitReplace(BoundColumnRefExpression &expr,
                                                           unique_ptr<Expression> *expr_ptr) {
	if (replacement_graph) {
		D_ASSERT(replacement_bindings.empty());
		auto replacement = replacement_graph->ResolveReplacement(expr.Binding());
		if (replacement.replace_type) {
			return expr.WithBinding(replacement.new_binding, replacement.new_type);
		}
		if (replacement.new_binding == expr.Binding()) {
			return nullptr;
		}
		return expr.WithBinding(replacement.new_binding);
	}
	if (use_index) {
		auto replacement = FindReplacement(expr.Binding());
		if (!replacement) {
			return nullptr;
		}
		if (replacement->replace_type) {
			return expr.WithBinding(replacement->new_binding, replacement->new_type);
		}
		return expr.WithBinding(replacement->new_binding);
	}
	// replacements are applied in order, so a later replacement can apply to the result of an earlier one
	auto binding = expr.Binding();
	optional_ptr<const LogicalType> new_type;
	bool replaced = false;
	for (auto &replacement : replacement_bindings) {
		if (binding != replacement.old_binding) {
			continue;
		}
		binding = replacement.new_binding;
		replaced = true;
		if (replacement.replace_type) {
			new_type = replacement.new_type;
		}
	}
	if (!replaced) {
		return nullptr;
	}
	if (new_type) {
		return expr.WithBinding(binding, *new_type);
	}
	return expr.WithBinding(binding);
}

void CorrelatedColumnBindingReplacer::VisitOperatorBindings(LogicalOperator &op) {
	switch (op.type) {
	case LogicalOperatorType::LOGICAL_DEPENDENT_JOIN: {
		auto &dependent_join = op.Cast<LogicalDependentJoin>();
		ReplaceCorrelatedColumns(dependent_join.correlated_columns, *this);
		break;
	}
	case LogicalOperatorType::LOGICAL_RECURSIVE_CTE:
	case LogicalOperatorType::LOGICAL_MATERIALIZED_CTE:
	case LogicalOperatorType::LOGICAL_TRAMPOLINE:
		ReplaceCorrelatedColumns(op.Cast<LogicalCTE>().correlated_columns, *this);
		break;
	default:
		break;
	}
	ColumnBindingReplacer::VisitOperatorBindings(op);
}

unique_ptr<Expression> CorrelatedColumnBindingReplacer::VisitReplace(BoundSubqueryExpression &expr,
                                                                     unique_ptr<Expression> *expr_ptr) {
	ReplaceCorrelatedColumns(expr.GetBinder()->correlated_columns, *this);
	if (expr.Subquery().plan) {
		VisitOperator(*expr.Subquery().plan);
	}
	return nullptr;
}

void ColumnBindingRewrite::RemapProjectionMapStrict(vector<ProjectionIndex> &projection_map,
                                                    const vector<ColumnBinding> &child_bindings_before,
                                                    const vector<ColumnBinding> &child_bindings_after) {
	vector<ColumnBinding> selected_bindings;
	if (projection_map.empty()) {
		selected_bindings = child_bindings_before;
	} else {
		selected_bindings.reserve(projection_map.size());
		for (auto projection_index : projection_map) {
			if (projection_index.GetIndex() >= child_bindings_before.size()) {
				throw InternalException("Projection map references column %llu in a child with %llu columns",
				                        projection_index.GetIndex(), child_bindings_before.size());
			}
			selected_bindings.push_back(child_bindings_before[projection_index.GetIndex()]);
		}
	}
	if (selected_bindings == child_bindings_after) {
		projection_map.clear();
		return;
	}
	vector<ProjectionIndex> new_projection_map;
	new_projection_map.reserve(selected_bindings.size());
	for (auto &binding : selected_bindings) {
		auto entry = std::find(child_bindings_after.begin(), child_bindings_after.end(), binding);
		if (entry == child_bindings_after.end()) {
			throw InternalException("Binding rewrite lost projected child binding %s (selected %s, child output %s)",
			                        binding.ToString(), LogicalOperator::ColumnBindingsToString(selected_bindings),
			                        LogicalOperator::ColumnBindingsToString(child_bindings_after));
		}
		new_projection_map.emplace_back(NumericCast<idx_t>(entry - child_bindings_after.begin()));
	}
	projection_map = std::move(new_projection_map);
}

void ColumnBindingRewrite::ApplyToOperatorBindings(LogicalOperator &op, const BindingReplacementGraph &replacements) {
	if (replacements.Empty()) {
		return;
	}
	CorrelatedColumnBindingReplacer replacer(replacements);
	replacer.VisitOperatorBindings(op);
}

void ColumnBindingRewrite::ReplaceOutputBindings(unique_ptr<LogicalOperator> &op,
                                                 const vector<ColumnBinding> &old_bindings,
                                                 BindingReplacementGraph &replacements) {
	auto new_bindings = op->GetColumnBindings();
	if (old_bindings.size() != new_bindings.size()) {
		throw InternalException("Binding replacement must preserve output arity");
	}
	column_binding_map_t<ProjectionIndex> first_occurrence;
	vector<ProjectionIndex> selection;
	bool needs_selection = false;
	for (idx_t index = 0; index < old_bindings.size(); index++) {
		auto entry = first_occurrence.emplace(old_bindings[index], ProjectionIndex(index));
		selection.push_back(entry.first->second);
		if (entry.second) {
			replacements.Add(old_bindings[index], new_bindings[index]);
		} else {
			needs_selection |= new_bindings[index] != new_bindings[entry.first->second];
		}
	}
	if (needs_selection) {
		auto filter = make_uniq<LogicalFilter>();
		filter->projection_map = std::move(selection);
		filter->children.push_back(std::move(op));
		filter->ResolveOperatorTypesFromChildren();
		op = std::move(filter);
	}
}

void LayoutPreservingRewriter::RewritePlan(unique_ptr<LogicalOperator> &op) {
	struct Frame {
		explicit Frame(unique_ptr<LogicalOperator> &op_p) : op(op_p) {
		}

		reference<unique_ptr<LogicalOperator>> op;
		idx_t child_index = 0;
	};
	if (!EnterOperator(*op)) {
		return;
	}
	vector<Frame> pending;
	BindingReplacementGraph replacements;
	pending.emplace_back(op);
	while (!pending.empty()) {
		auto &frame = pending.back();
		auto &current = frame.op.get();
		if (frame.child_index < current->children.size()) {
			auto child_index = frame.child_index++;
			EnterChild(*current, child_index);
			auto &child = current->children[child_index];
			if (EnterOperator(*child)) {
				pending.emplace_back(child);
			}
			continue;
		}
		ColumnBindingRewrite::ApplyToOperatorBindings(*current, replacements);
		current->ResolveOperatorTypesFromChildren();
		RewriteOperator(current, replacements);
		pending.pop_back();
	}
}

static bool TryResolveToOutput(ColumnBinding binding, const column_binding_set_t &new_bindings,
                               const BindingReplacementGraph &replacements, ReplacementBinding &result) {
	result = ReplacementBinding(binding, binding);
	column_binding_set_t visited;
	while (new_bindings.find(result.new_binding) == new_bindings.end()) {
		if (!visited.insert(result.new_binding).second) {
			throw InternalException("Cyclic column binding replacements");
		}
		auto next = replacements.Find(result.new_binding);
		if (!next) {
			return false;
		}
		result.new_binding = next->new_binding;
		if (next->replace_type) {
			result.replace_type = true;
			result.new_type = next->new_type;
		}
	}
	return true;
}

BindingReplacementGraph BindingReplacementGraph::ScopedToBoundary(const vector<ColumnBinding> &boundary) const {
	column_binding_set_t boundary_bindings(boundary.begin(), boundary.end());
	BindingReplacementGraph result;
	for (auto &replacement : replacement_bindings) {
		// Resolve from the edge target so that edges departing from a boundary binding keep their continuation
		ReplacementBinding resolved(replacement.old_binding, replacement.old_binding);
		if (!TryResolveToOutput(replacement.new_binding, boundary_bindings, *this, resolved)) {
			continue;
		}
		resolved.old_binding = replacement.old_binding;
		if (replacement.replace_type && !resolved.replace_type) {
			resolved.replace_type = true;
			resolved.new_type = replacement.new_type;
		}
		if (resolved.old_binding == resolved.new_binding) {
			continue;
		}
		result.Add(resolved);
	}
	return result;
}

static vector<ReplacementBinding> ScopeToOutput(const column_binding_set_t &new_bindings,
                                                const BindingReplacementGraph &replacements) {
	vector<ReplacementBinding> result;
	for (auto &replacement : replacements) {
		if (new_bindings.find(replacement.old_binding) != new_bindings.end()) {
			continue;
		}

		ReplacementBinding output_replacement(replacement.old_binding, replacement.old_binding);
		if (!TryResolveToOutput(replacement.old_binding, new_bindings, replacements, output_replacement)) {
			continue;
		}
		result.push_back(std::move(output_replacement));
	}
	return result;
}

void ColumnBindingRewrite::ValidateOutput(const vector<ColumnBinding> &old_output,
                                          const vector<ColumnBinding> &new_output,
                                          const BindingReplacementGraph &replacements) {
	column_binding_set_t new_bindings(new_output.begin(), new_output.end());
	for (auto &binding : old_output) {
		ReplacementBinding resolved(binding, binding);
		if (!TryResolveToOutput(binding, new_bindings, replacements, resolved)) {
			throw InternalException("Binding rewrite lost output binding %s (resolved to %s, output %s)",
			                        binding.ToString(), resolved.new_binding.ToString(),
			                        LogicalOperator::ColumnBindingsToString(new_output));
		}
	}
}

void ColumnBindingRewrite::RewriteChild(
    unique_ptr<LogicalOperator> &op, idx_t child_index,
    const std::function<void(unique_ptr<LogicalOperator> &, BindingReplacementGraph &)> &rewrite) {
	if (child_index >= op->children.size()) {
		throw InternalException("Binding rewrite child index %llu out of range", child_index);
	}
	auto old_child_bindings = op->children[child_index]->GetColumnBindings();
	auto projection_map = LogicalOperatorVisitor::GetProjectionMap(*op, child_index);
	if (projection_map && projection_map->empty()) {
		// Freeze the implicit selection before the callback can change the child's output layout.
		for (idx_t i = 0; i < old_child_bindings.size(); i++) {
			projection_map->emplace_back(i);
		}
	}
	BindingReplacementGraph replacements;
	rewrite(op->children[child_index], replacements);
	if (!op->children[child_index]) {
		throw InternalException("Child rewrite requires a non-null child");
	}
	if (projection_map && old_child_bindings.empty() && !op->children[child_index]->GetColumnBindings().empty()) {
		throw InternalException("Child rewrite cannot preserve an empty implicit projection");
	}
	ApplyToChild(op, child_index, std::move(old_child_bindings), replacements);
}

void ColumnBindingRewrite::ApplyToChild(unique_ptr<LogicalOperator> &op, idx_t child_index,
                                        vector<ColumnBinding> old_child_bindings,
                                        const BindingReplacementGraph &replacements) {
	if (child_index >= op->children.size()) {
		throw InternalException("Binding rewrite child index %llu out of range", child_index);
	}
	if (replacements.Empty()) {
		if (op->HasProjectionMap()) {
			auto projection_map = LogicalOperatorVisitor::GetProjectionMap(*op, child_index);
			D_ASSERT(projection_map);
			RemapProjectionMapStrict(*projection_map, old_child_bindings,
			                         op->children[child_index]->GetColumnBindings());
		}
		return;
	}
	auto new_child_bindings = op->children[child_index]->GetColumnBindings();
	column_binding_set_t new_bindings(new_child_bindings.begin(), new_child_bindings.end());
	auto boundary_replacements = ScopeToOutput(new_bindings, replacements);
	CorrelatedColumnBindingReplacer replacer;
	replacer.replacement_bindings = std::move(boundary_replacements);
	replacer.BuildIndex();
	for (auto &binding : old_child_bindings) {
		if (new_bindings.find(binding) == new_bindings.end() && replacements.Find(binding)) {
			ReplacementBinding resolved(binding, binding);
			if (!TryResolveToOutput(binding, new_bindings, replacements, resolved)) {
				throw InternalException("Binding rewrite moved child binding %s outside rewritten child output %s",
				                        binding.ToString(),
				                        LogicalOperator::ColumnBindingsToString(new_child_bindings));
			}
		}
		replacer.Replace(binding);
	}
	if (op->HasProjectionMap()) {
		auto projection_map = LogicalOperatorVisitor::GetProjectionMap(*op, child_index);
		D_ASSERT(projection_map);
		RemapProjectionMapStrict(*projection_map, old_child_bindings, new_child_bindings);
	}
	if (replacer.replacement_bindings.empty()) {
		return;
	}
	if (op->type == LogicalOperatorType::LOGICAL_DEPENDENT_JOIN && child_index == 0) {
		replacer.stop_operator = *op->children[child_index];
		replacer.VisitOperator(*op);
	} else {
		replacer.VisitOperatorBindings(*op);
	}
}

} // namespace duckdb
