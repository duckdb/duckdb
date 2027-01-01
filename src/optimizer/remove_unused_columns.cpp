#include "duckdb/optimizer/remove_unused_columns.hpp"
#include "duckdb/common/enum_util.hpp"

#include "duckdb/common/assert.hpp"
#include "duckdb/common/pair.hpp"
#include "duckdb/function/aggregate/distributive_functions.hpp"
#include "duckdb/function/function_binder.hpp"
#include "duckdb/function/lambda_functions.hpp"
#include "duckdb/function/scalar/struct_functions.hpp"
#include "duckdb/function/scalar/variant_functions.hpp"
#include "duckdb/function/builtin_function_lookup.hpp"
#include "duckdb/parser/parsed_data/vacuum_info.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/column_binding_map.hpp"
#include "duckdb/planner/expression/bound_aggregate_expression.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_cast_expression.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/expression/bound_lambda_expression.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/planner/expression/bound_unnest_expression.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"
#include "duckdb/planner/operator/logical_aggregate.hpp"
#include "duckdb/planner/operator/logical_column_data_get.hpp"
#include "duckdb/planner/operator/logical_comparison_join.hpp"
#include "duckdb/planner/operator/logical_filter.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/operator/logical_order.hpp"
#include "duckdb/planner/operator/logical_projection.hpp"
#include "duckdb/planner/operator/logical_recursive_cte.hpp"
#include "duckdb/planner/operator/logical_set_operation.hpp"
#include "duckdb/planner/operator/logical_unnest.hpp"
#include "duckdb/planner/operator/logical_secure_view.hpp"
#include "duckdb/planner/operator/logical_cte.hpp"
#include "duckdb/planner/operator/logical_cteref.hpp"
#include "duckdb/planner/operator/logical_window.hpp"
#include "duckdb/function/scalar/struct_utils.hpp"
#include "duckdb/function/scalar/variant_utils.hpp"
#include "duckdb/function/scalar/nested_functions.hpp"
#include "duckdb/optimizer/filter_combiner.hpp"
#include "duckdb/optimizer/optimizer.hpp"
#include "duckdb/planner/logical_operator_repeatability.hpp"
#include "duckdb/planner/subquery/column_binding_layout.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include <utility>

namespace duckdb {

static void GatherCTEScans(const TableIndex cte_index, const LogicalOperator &op,
                           unordered_set<TableIndex> &expected_readers) {
	if (op.type == LogicalOperatorType::LOGICAL_CTE_REF) {
		auto &cte_scan = op.Cast<LogicalCTERef>();
		if (cte_scan.cte_index != cte_index) {
			return;
		}
		expected_readers.insert(cte_scan.table_index);
	}
	for (auto &child : op.children) {
		GatherCTEScans(cte_index, *child, expected_readers);
	}
}

//! Copy only integer primary-index paths (rejecting VARIANT field names and stripping cast types)
static bool ExtractPrimaryColumnIndexes(const vector<ColumnIndex> &columns, vector<ColumnIndex> &result) {
	result.reserve(columns.size());
	for (auto &col : columns) {
		if (!col.HasPrimaryIndex()) {
			return false;
		}
		vector<ColumnIndex> children;
		if (!ExtractPrimaryColumnIndexes(col.GetChildIndexes(), children)) {
			return false;
		}
		result.emplace_back(col.GetPrimaryIndex(), std::move(children));
	}
	return true;
}

static vector<ColumnIndex> WrapChildColumns(idx_t index, vector<ColumnIndex> children) {
	vector<ColumnIndex> result;
	result.emplace_back(index, std::move(children));
	return result;
}

RemoveUnusedColumns::RemoveUnusedColumns(Optimizer &optimizer)
    : optimizer(optimizer), binder(optimizer.binder), context(optimizer.context), everything_referenced(true),
      root(*this) {
}

RemoveUnusedColumns::RemoveUnusedColumns(RemoveUnusedColumns &parent, bool is_root)
    : optimizer(parent.optimizer), binder(parent.binder), context(parent.context), everything_referenced(is_root),
      allow_missing_cte_references(parent.allow_missing_cte_references), mode(parent.mode), root(parent.root) {
}

unordered_map<TableIndex, MaterializedCTEInfo> &RemoveUnusedColumns::GetCTEMap() {
	if (!root.root_cte_map) {
		root.root_cte_map = make_uniq<unordered_map<TableIndex, MaterializedCTEInfo>>();
	}
	return *root.root_cte_map;
}

optional_ptr<unordered_map<TableIndex, MaterializedCTEInfo>> RemoveUnusedColumns::TryGetCTEMap() {
	return root.root_cte_map.get();
}

void RemoveUnusedColumns::GatherRecursiveDependencies(unique_ptr<LogicalOperator> &bottom, TableIndex cte_index,
                                                      const unordered_set<ProjectionIndex> &required_columns,
                                                      unordered_set<ProjectionIndex> &recursive_dependencies) {
	auto bindings = bottom->GetColumnBindings();

	RemoveUnusedColumns analysis(optimizer);
	analysis.everything_referenced = false;
	analysis.allow_missing_cte_references = true;
	analysis.mode = RemoveUnusedColumnsMode::ANALYZE;
	analysis.GetCTEMap().insert({cte_index, MaterializedCTEInfo()});
	for (auto column_idx : required_columns) {
		if (column_idx.GetIndex() >= bindings.size()) {
			throw InternalException("Recursive CTE liveness column is out of range");
		}
		analysis.column_references.emplace(bindings[column_idx.GetIndex()], ReferencedColumn());
	}
	analysis.VisitOperator(bottom);

	auto cte_map = analysis.TryGetCTEMap();
	D_ASSERT(cte_map);
	auto cte_entry = cte_map->find(cte_index);
	D_ASSERT(cte_entry != cte_map->end());
	for (auto &entry : cte_entry->second.column_references) {
		recursive_dependencies.insert(entry.first.column_index);
	}
}

bool RemoveUnusedColumns::ComputeRecursiveRequiredColumns(LogicalRecursiveCTE &rec,
                                                          unordered_set<ProjectionIndex> &required_columns) {
	for (auto &entry : column_references) {
		if (entry.first.table_index == rec.table_index) {
			required_columns.insert(entry.first.column_index);
		}
	}
	if (required_columns.empty()) {
		required_columns.insert(ProjectionIndex(0));
	}
	while (true) {
		unordered_set<ProjectionIndex> recursive_dependencies;
		GatherRecursiveDependencies(rec.children[1], rec.table_index, required_columns, recursive_dependencies);
		const auto old_count = required_columns.size();
		required_columns.insert(recursive_dependencies.begin(), recursive_dependencies.end());
		if (required_columns.size() >= rec.column_count) {
			return false;
		}
		if (required_columns.size() == old_count) {
			return true;
		}
	}
}

void RemoveUnusedColumns::ApplyRecursiveProjections(LogicalRecursiveCTE &rec,
                                                    const unordered_set<ProjectionIndex> &required_columns) {
	D_ASSERT(mode == RemoveUnusedColumnsMode::APPLY);
	for (auto column_idx : required_columns) {
		column_references.emplace(ColumnBinding(rec.table_index, column_idx), ReferencedColumn());
	}
	vector<idx_t> entries;
	for (idx_t i = 0; i < rec.column_count; i++) {
		entries.push_back(i);
	}
	ClearUnusedExpressions(entries, rec.table_index);
	ApplySecureViewReplacements();

	for (auto &child : rec.children) {
		child->ResolveOperatorTypes();
		auto bindings = child->GetColumnBindings();
		vector<unique_ptr<Expression>> expressions;
		expressions.reserve(entries.size());
		for (auto column_idx : entries) {
			expressions.push_back(make_uniq<BoundColumnRefExpression>(child->types[column_idx], bindings[column_idx]));
		}
		auto projection = make_uniq<LogicalProjection>(binder.GenerateTableIndex(), std::move(expressions));
		if (child->has_estimated_cardinality) {
			projection->SetEstimatedCardinality(child->estimated_cardinality);
		}
		projection->children.push_back(std::move(child));
		child = std::move(projection);
	}
	vector<LogicalType> internal_types;
	internal_types.reserve(entries.size());
	for (auto column_idx : entries) {
		internal_types.push_back(rec.internal_types[column_idx]);
	}
	rec.internal_types = std::move(internal_types);
	rec.column_count = entries.size();
}

vector<ReplacementBinding>
RemoveUnusedColumns::RewriteRecursiveCTEReferences(LogicalRecursiveCTE &rec,
                                                   const unordered_set<ProjectionIndex> &required_columns) {
	D_ASSERT(mode == RemoveUnusedColumnsMode::APPLY);
	CTERefPruner cte_ref_pruner(rec.table_index, required_columns);
	cte_ref_pruner.VisitOperator(*rec.children[1]);
	auto binding_replacements = std::move(cte_ref_pruner.binding_replacements);
	ColumnBindingReplacer column_binding_replacer;
	column_binding_replacer.replacement_bindings = binding_replacements;
	column_binding_replacer.VisitOperator(*rec.children[1]);
	return binding_replacements;
}

bool RemoveUnusedColumns::TryPruneRecursiveCTE(LogicalRecursiveCTE &rec) {
	D_ASSERT(mode == RemoveUnusedColumnsMode::APPLY);
	GetCTEMap().insert({rec.table_index, MaterializedCTEInfo()});
	if (!rec.union_all || !rec.key_targets.empty() || everything_referenced ||
	    !LogicalSubtreeIsRepeatable(*rec.children[0]) || !LogicalSubtreeIsRepeatable(*rec.children[1])) {
		return false;
	}
	unordered_set<ProjectionIndex> required_columns;
	if (!ComputeRecursiveRequiredColumns(rec, required_columns)) {
		return false;
	}
	ApplyRecursiveProjections(rec, required_columns);
	auto reference_replacements = RewriteRecursiveCTEReferences(rec, required_columns);
	for (auto &child : rec.children) {
		RemoveUnusedColumns remove(*this, true);
		remove.VisitOperator(child);
	}
	for (auto &replacement : reference_replacements) {
		root.projection_map_replacements[replacement.old_binding] = {replacement.new_binding};
		RecordSecureViewReplacement(replacement.old_binding, replacement.new_binding);
	}
	ApplySecureViewReplacements();
	return true;
}

idx_t BaseColumnPruner::ReplaceBinding(ColumnBinding current_binding, ColumnBinding new_binding) {
	auto colrefs = column_references.find(current_binding);
	if (colrefs == column_references.end()) {
		return 1;
	}

	auto &col = colrefs->second;
	idx_t created_bindings;
	if (!col.child_columns.empty() && col.supports_pushdown_extract == PushdownExtractSupport::ENABLED) {
		D_ASSERT(!col.unique_paths.empty());
		//! Pushdown extract is supported, so we are potentially creating multiple bindings, 1 for each unique extract
		//! path
		created_bindings = col.unique_paths.size();
	} else {
		//! No pushdown extract, just rewrite the existing bindings
		for (auto &colref_p : col.bindings) {
			auto &colref_slot = colref_p.get();
			auto &colref = colref_slot->Cast<BoundColumnRefExpression>();
			D_ASSERT(colref.Binding() == current_binding);
			colref_slot = colref.WithBinding(new_binding);
		}
		created_bindings = 1;
	}
	return created_bindings;
}

template <class T>
void RemoveUnusedColumns::ClearUnusedExpressions(vector<T> &list, TableIndex table_idx, bool replace) {
	D_ASSERT(mode == RemoveUnusedColumnsMode::APPLY);
	idx_t new_col_idx = 0;
	// entries that are referred to are moved to the front of the list, the rest is erased at the end
	idx_t kept_count = 0;
	for (idx_t col_idx = 0; col_idx < list.size(); col_idx++) {
		auto current_binding = ColumnBinding(table_idx, ProjectionIndex(col_idx));
		if (replace && !root.active_secure_views.empty()) {
			root.secure_view_replacements[current_binding].clear();
		}
		auto entry = column_references.find(current_binding);
		if (entry == column_references.end()) {
			if (replace) {
				root.projection_map_replacements[current_binding].clear();
			}
			// this entry is not referred to, erase it from the set of expressions
			continue;
		}
		if (kept_count != col_idx) {
			list[kept_count] = std::move(list[col_idx]);
		}
		kept_count++;
		if (!replace) {
			continue;
		}
		bool should_replace = false;
		if (col_idx != new_col_idx) {
			should_replace = true;
		}
		if (!entry->second.child_columns.empty() &&
		    entry->second.supports_pushdown_extract == PushdownExtractSupport::ENABLED) {
			//! One or more children of this column are referenced, and pushdown-extract is enabled
			should_replace = true;
		}
		if (should_replace) {
			// column is used but the ColumnBinding has changed because of removed columns
			auto new_binding = ColumnBinding(table_idx, ProjectionIndex(new_col_idx));
			auto created_bindings = ReplaceBinding(current_binding, new_binding);
			auto &map_replacements = root.projection_map_replacements[current_binding];
			map_replacements.clear();
			for (idx_t binding_idx = 0; binding_idx < created_bindings; binding_idx++) {
				map_replacements.emplace_back(table_idx, ProjectionIndex(new_col_idx + binding_idx));
			}
			if (entry->second.child_columns.empty() ||
			    entry->second.supports_pushdown_extract != PushdownExtractSupport::ENABLED) {
				RecordSecureViewReplacement(current_binding, new_binding);
			}
			new_col_idx += created_bindings;
		} else {
			RecordSecureViewReplacement(current_binding, current_binding);
			new_col_idx++;
		}
	}
	list.erase(list.begin() + NumericCast<int64_t>(kept_count), list.end());
}

enum class ProjectionBindingResolution : uint8_t { SELECTED, REPLACEMENT };

static void ResolveProjectionBindings(ColumnBinding binding, const column_binding_set_t &new_bindings,
                                      const column_binding_map_t<vector<ColumnBinding>> &replacements,
                                      column_binding_set_t &active_bindings, vector<ColumnBinding> &resolved_bindings,
                                      ProjectionBindingResolution resolution) {
	if (resolution == ProjectionBindingResolution::REPLACEMENT && new_bindings.find(binding) != new_bindings.end()) {
		resolved_bindings.push_back(binding);
		return;
	}
	auto replacement = replacements.find(binding);
	if (replacement != replacements.end()) {
		if (!active_bindings.insert(binding).second) {
			throw InternalException("Cyclic column pruning replacement for %s", binding.ToString());
		}
		for (auto &new_binding : replacement->second) {
			if (new_binding == binding) {
				if (new_bindings.find(new_binding) != new_bindings.end()) {
					resolved_bindings.push_back(new_binding);
				}
			} else {
				ResolveProjectionBindings(new_binding, new_bindings, replacements, active_bindings, resolved_bindings,
				                          ProjectionBindingResolution::REPLACEMENT);
			}
		}
		active_bindings.erase(binding);
		return;
	}
	if (new_bindings.find(binding) != new_bindings.end()) {
		resolved_bindings.push_back(binding);
	}
}

static void RemapPrunedProjectionMap(LogicalOperator &op, idx_t child_index,
                                     const vector<ColumnBinding> &old_child_bindings,
                                     const column_binding_map_t<vector<ColumnBinding>> &replacements) {
	auto projection_map = LogicalOperatorVisitor::GetProjectionMap(op, child_index);
	D_ASSERT(projection_map);
	vector<ColumnBinding> selected_bindings;
	if (projection_map->empty()) {
		selected_bindings = old_child_bindings;
	} else {
		selected_bindings.reserve(projection_map->size());
		for (auto projection_index : *projection_map) {
			if (projection_index.GetIndex() >= old_child_bindings.size()) {
				throw InternalException("Projection map references a missing child column");
			}
			selected_bindings.push_back(old_child_bindings[projection_index.GetIndex()]);
		}
	}

	auto new_child_bindings = op.children[child_index]->GetColumnBindings();
	column_binding_set_t new_binding_set(new_child_bindings.begin(), new_child_bindings.end());
	vector<ColumnBinding> rewritten_bindings;
	for (auto &binding : selected_bindings) {
		column_binding_set_t active_bindings;
		ResolveProjectionBindings(binding, new_binding_set, replacements, active_bindings, rewritten_bindings,
		                          ProjectionBindingResolution::SELECTED);
	}
	if (rewritten_bindings.empty()) {
		if (new_child_bindings.size() > 1) {
			*projection_map = {ProjectionIndex(0)};
		} else {
			projection_map->clear();
		}
	} else if (rewritten_bindings == new_child_bindings) {
		projection_map->clear();
	} else {
		*projection_map = ColumnBindingLayout(new_child_bindings).CreateProjectionMap(rewritten_bindings);
	}
}

void RemoveUnusedColumns::VisitPrunableChildren(LogicalOperator &op) {
	for (idx_t child_index = 0; child_index < op.children.size(); child_index++) {
		auto old_child_bindings = op.children[child_index]->GetColumnBindings();
		VisitOperator(op.children[child_index]);
		if (op.HasProjectionMap()) {
			RemapPrunedProjectionMap(op, child_index, old_child_bindings, root.projection_map_replacements);
		}
	}
}

static idx_t ReplaceSecureViewSource(unique_ptr<Expression> &expression, const ColumnBinding &binding,
                                     const Expression &source_expression, bool &has_other_binding) {
	if (expression->GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
		auto &column = expression->Cast<BoundColumnRefExpression>();
		if (column.Binding() != binding || column.Depth() != 0) {
			has_other_binding = true;
			return 0;
		}
		expression = source_expression.Copy();
		return 1;
	}
	idx_t replacements = 0;
	ExpressionIterator::EnumerateChildren(*expression, [&](unique_ptr<Expression> &child) {
		replacements += ReplaceSecureViewSource(child, binding, source_expression, has_other_binding);
	});
	return replacements;
}

static unique_ptr<Expression> ComposeSecureViewSource(const Expression &expression, const ColumnBinding &binding,
                                                      const Expression &source_expression) {
	auto result = expression.Copy();
	bool has_other_binding = false;
	auto replacements = ReplaceSecureViewSource(result, binding, source_expression, has_other_binding);
	if (has_other_binding ||
	    (replacements != 1 && expression.GetExpressionClass() != ExpressionClass::BOUND_CONSTANT)) {
		return nullptr;
	}
	return result;
}

void RemoveUnusedColumns::RecordSecureViewReplacement(ColumnBinding old_binding, ColumnBinding new_binding,
                                                      unique_ptr<Expression> expression) {
	if (root.active_secure_views.empty()) {
		return;
	}
	auto &columns = root.secure_view_replacements[old_binding];
	for (auto &column : columns) {
		if (column.binding == new_binding &&
		    ((!column.expression && !expression) ||
		     (column.expression && expression && column.expression->Equals(*expression)))) {
			return;
		}
	}
	columns.push_back({new_binding, std::move(expression)});
}

void RemoveUnusedColumns::ApplySecureViewReplacements() {
	if (root.secure_view_replacements.empty()) {
		return;
	}
	for (auto &view_ref : root.active_secure_views) {
		auto &view = view_ref.get();
		vector<ColumnBinding> bindings;
		vector<unique_ptr<Expression>> expressions;
		bool valid = true;
		for (idx_t i = 0; valid && i < view.output_bindings.size(); i++) {
			auto binding = view.output_bindings[i];
			auto replacement = root.secure_view_replacements.find(binding);
			if (replacement == root.secure_view_replacements.end()) {
				bindings.push_back(binding);
				expressions.push_back(std::move(view.output_expressions[i]));
				continue;
			}
			for (auto &column : replacement->second) {
				auto source = column.expression
				                  ? ComposeSecureViewSource(*column.expression, binding, *view.output_expressions[i])
				                  : view.output_expressions[i]->Copy();
				if (!source) {
					valid = false;
					break;
				}
				bindings.push_back(column.binding);
				expressions.push_back(std::move(source));
			}
		}
		if (!valid) {
			bindings.clear();
			expressions.clear();
		}
		view.output_bindings = std::move(bindings);
		view.output_expressions = std::move(expressions);
	}
	root.secure_view_replacements.clear();
}

void RemoveUnusedColumns::VisitSecureView(LogicalSecureView &view) {
	D_ASSERT(mode == RemoveUnusedColumnsMode::APPLY);
	D_ASSERT(!everything_referenced);
	D_ASSERT(view.children.size() == 1);
	D_ASSERT(view.output_bindings.size() == view.output_expressions.size());

	root.active_secure_views.push_back(view);
	VisitPrunableChildren(view);
	root.active_secure_views.pop_back();
	view.ResolveOperatorTypes();

	auto new_bindings = view.children[0]->GetColumnBindings();
	auto &new_types = view.children[0]->types;
	vector<unique_ptr<Expression>> new_expressions;
	new_expressions.reserve(new_bindings.size());
	for (idx_t output_idx = 0; output_idx < new_bindings.size(); output_idx++) {
		unique_ptr<Expression> source_expression;
		for (idx_t i = 0; i < view.output_bindings.size(); i++) {
			if (view.output_bindings[i] != new_bindings[output_idx] ||
			    !view.output_expressions[i]->GetReturnType().EqualsIncludingCollation(new_types[output_idx])) {
				continue;
			}
			if (source_expression && !source_expression->Equals(*view.output_expressions[i])) {
				view.output_bindings.clear();
				view.output_expressions.clear();
				return;
			}
			source_expression = view.output_expressions[i]->Copy();
		}
		if (!source_expression) {
			view.output_bindings.clear();
			view.output_expressions.clear();
			return;
		}
		new_expressions.push_back(std::move(source_expression));
	}
	view.output_bindings = std::move(new_bindings);
	view.output_expressions = std::move(new_expressions);
}

//! Whether the function builds a list with exactly one entry per argument, and never returns NULL
static bool IsListValue(const BoundScalarFunction &function) {
	if (function.GetCatalogName() != SYSTEM_CATALOG) {
		return false;
	}
	auto &name = function.GetName();
	return name == "list_value" || name == "list_pack";
}

//! Returns the number of entries of the list an UNNEST expression expands if that number is the same for every input
//! row, or an invalid index if it is not known. A NULL list expands to zero entries.
static optional_idx GetConstantUnnestLength(const Expression &unnest_expr) {
	if (unnest_expr.GetExpressionClass() != ExpressionClass::BOUND_UNNEST) {
		return optional_idx();
	}
	auto &list = *unnest_expr.Cast<BoundUnnestExpression>().Child();
	if (list.GetReturnType().id() != LogicalTypeId::LIST) {
		return optional_idx();
	}
	if (list.GetExpressionClass() == ExpressionClass::BOUND_CONSTANT) {
		auto &value = list.Cast<BoundConstantExpression>().GetValue();
		return value.IsNull() ? 0 : ListValue::GetChildren(value).size();
	}
	if (list.GetExpressionClass() == ExpressionClass::BOUND_FUNCTION) {
		// list_value never returns NULL and has one entry per argument
		auto &function = list.Cast<BoundFunctionExpression>();
		if (IsListValue(function.Function())) {
			return function.GetChildren().size();
		}
	}
	return optional_idx();
}

void RemoveUnusedColumns::MarkRequiredUnnestExpressions(LogicalUnnest &unnest) {
	// An UNNEST emits as many rows per input row as its longest list has entries, shorter lists are padded with NULL.
	// An expression that is not referenced can therefore only be removed if a remaining expression is known to
	// expand to at least as many rows for every input row. We only know this for lists with a constant length.
	// Expressions that have to stay are marked as referenced.
	auto mark_required = [&](idx_t expr_idx) {
		column_references.emplace(ColumnBinding(unnest.unnest_index, ProjectionIndex(expr_idx)), ReferencedColumn());
	};
	bool has_required = false;
	idx_t required_length = 0;
	// the longest expression that is a candidate for removal
	optional_idx longest_candidate;
	idx_t longest_candidate_length = 0;
	for (idx_t i = 0; i < unnest.expressions.size(); i++) {
		auto &expr = *unnest.expressions[i];
		auto length = GetConstantUnnestLength(expr);
		bool referenced =
		    column_references.find(ColumnBinding(unnest.unnest_index, ProjectionIndex(i))) != column_references.end();
		if (!referenced && length.IsValid() && !expr.IsVolatile()) {
			if (!longest_candidate.IsValid() || length.GetIndex() > longest_candidate_length) {
				longest_candidate = i;
				longest_candidate_length = length.GetIndex();
			}
			continue;
		}
		// referenced, of unknown length, or volatile: this expression stays
		if (!referenced) {
			mark_required(i);
		}
		has_required = true;
		if (length.IsValid()) {
			required_length = MaxValue<idx_t>(required_length, length.GetIndex());
		}
	}
	if (!longest_candidate.IsValid()) {
		return;
	}
	// The longest candidate stays if the expressions that stay are not known to be at least as long.
	// It also stays if it would otherwise leave the UNNEST without any expression.
	if (!has_required || longest_candidate_length > required_length) {
		mark_required(longest_candidate.GetIndex());
	}
}

static bool IsDuplicateCondition(const vector<JoinCondition> &conditions, const JoinCondition &cond) {
	// two equal volatile conditions are two evaluations, so neither is a duplicate of the other
	if (cond.IsComparison() ? (cond.GetLHS().IsVolatile() || cond.GetRHS().IsVolatile())
	                        : cond.GetJoinExpression().IsVolatile()) {
		return false;
	}
	for (auto &other : conditions) {
		if (cond.IsComparison() && other.IsComparison()) {
			if (cond.GetComparisonType() == other.GetComparisonType() && cond.GetLHS().Equals(other.GetLHS()) &&
			    cond.GetRHS().Equals(other.GetRHS())) {
				return true;
			}
		} else if (!cond.IsComparison() && !other.IsComparison()) {
			if (cond.GetJoinExpression().Equals(other.GetJoinExpression())) {
				return true;
			}
		}
	}
	return false;
}

void RemoveUnusedColumns::VisitOperator(unique_ptr<LogicalOperator> &op_ref) {
	const bool analyze = mode == RemoveUnusedColumnsMode::ANALYZE;
	auto &op = *op_ref;
	vector<pair<ColumnBinding, idx_t>> join_key_replacements;
	switch (op.type) {
	case LogicalOperatorType::LOGICAL_WINDOW: {
		auto &window = op.Cast<LogicalWindow>();
		// Preserve volatile evaluation within the window expression, even when its output is unused.
		// Column references do not propagate volatility from their producers.
		if (!everything_referenced) {
			for (idx_t i = 0; i < window.expressions.size(); i++) {
				if (window.expressions[i]->IsVolatile()) {
					column_references.emplace(ColumnBinding(window.window_index, ProjectionIndex(i)),
					                          ReferencedColumn());
				}
			}
		}
		if (analyze) {
			// Windows also pass through child columns, so retain the existing references.
			for (idx_t i = 0; i < window.expressions.size(); i++) {
				auto binding = ColumnBinding(window.window_index, ProjectionIndex(i));
				if (everything_referenced || column_references.find(binding) != column_references.end()) {
					VisitExpression(&window.expressions[i]);
				}
			}
			VisitOperator(window.children[0]);
			return;
		}
		if (!everything_referenced) {
			ClearUnusedExpressions(window.expressions, window.window_index);
			ApplySecureViewReplacements();
		}
		if (window.expressions.empty()) {
			// A window with no remaining outputs preserves its child's rows and bindings.
			auto child = std::move(window.children[0]);
			op_ref = std::move(child);
			VisitOperator(op_ref);
			return;
		}
		VisitOperatorExpressions(window);
		VisitPrunableChildren(window);
		return;
	}
	case LogicalOperatorType::LOGICAL_UNNEST: {
		auto &unnest = op.Cast<LogicalUnnest>();
		if (everything_referenced) {
			break;
		}
		MarkRequiredUnnestExpressions(unnest);
		if (analyze) {
			// The UNNEST also passes through child columns, so retain the existing references.
			for (idx_t i = 0; i < unnest.expressions.size(); i++) {
				auto binding = ColumnBinding(unnest.unnest_index, ProjectionIndex(i));
				if (column_references.find(binding) != column_references.end()) {
					VisitExpression(&unnest.expressions[i]);
				}
			}
			VisitOperator(unnest.children[0]);
			return;
		}
		vector<vector<ColumnIndex>> unnest_child_columns;
		for (idx_t i = 0; i < unnest.expressions.size(); i++) {
			auto entry = column_references.find(ColumnBinding(unnest.unnest_index, ProjectionIndex(i)));
			if (entry != column_references.end()) {
				unnest_child_columns.push_back(entry->second.child_columns);
			}
		}
		ClearUnusedExpressions(unnest.expressions, unnest.unnest_index);
		D_ASSERT(unnest_child_columns.size() == unnest.expressions.size());
		ApplySecureViewReplacements();
		for (idx_t i = 0; i < unnest.expressions.size(); i++) {
			vector<ColumnIndex> element_columns;
			if (!unnest_child_columns[i].empty() &&
			    unnest.expressions[i]->GetExpressionClass() == ExpressionClass::BOUND_UNNEST &&
			    ExtractPrimaryColumnIndexes(unnest_child_columns[i], element_columns)) {
				auto &child = unnest.expressions[i]->Cast<BoundUnnestExpression>().ChildMutable();
				if (child->GetReturnType().id() == LogicalTypeId::LIST &&
				    VisitWithChildColumns(child, WrapChildColumns(0, std::move(element_columns)))) {
					continue;
				}
			}
			VisitExpression(&unnest.expressions[i]);
		}
		VisitPrunableChildren(unnest);
		return;
	}
	case LogicalOperatorType::LOGICAL_SECURE_VIEW: {
		auto &view = op.Cast<LogicalSecureView>();
		if (!analyze && !everything_referenced && view.has_source &&
		    view.output_bindings.size() == view.output_expressions.size()) {
			VisitSecureView(view);
			return;
		}
		break;
	}
	case LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY: {
		// aggregate
		auto &aggr = op.Cast<LogicalAggregate>();
		if (analyze) {
			RemoveUnusedColumns remove(*this, everything_referenced);
			for (auto &group : aggr.groups) {
				remove.VisitExpression(&group);
			}
			for (idx_t i = 0; i < aggr.expressions.size(); i++) {
				auto binding = ColumnBinding(aggr.aggregate_index, ProjectionIndex(i));
				if (everything_referenced || column_references.find(binding) != column_references.end()) {
					remove.VisitExpression(&aggr.expressions[i]);
				}
			}
			remove.VisitOperator(op.children[0]);
			return;
		}
		if (!everything_referenced) {
			// FIXME: groups that are not referenced need to stay -> but they don't need to be scanned and output!
			ClearUnusedExpressions(aggr.expressions, aggr.aggregate_index);
			ApplySecureViewReplacements();
			if (aggr.expressions.empty() && aggr.groups.empty()) {
				// removed all expressions from the aggregate: push a COUNT(*)
				auto count_star_fun = GetBuiltinAggregateFunction(context, CountStarFun::Name, {});
				FunctionBinder function_binder(context);
				aggr.expressions.push_back(
				    function_binder.BindAggregateFunction(count_star_fun, {}, nullptr, AggregateType::NON_DISTINCT));
			}
		}

		// then recurse into the children of the aggregate
		// Note: We allow all optimizations (join column replacement, column pruning) to run below ROLLUP
		// The duplicate groups optimizer will be responsible for not breaking ROLLUP by skipping when
		// multiple grouping sets are present
		RemoveUnusedColumns remove(*this, everything_referenced);
		remove.VisitOperatorExpressions(op);
		remove.VisitOperator(op.children[0]);
		return;
	}
	case LogicalOperatorType::LOGICAL_ASOF_JOIN:
	case LogicalOperatorType::LOGICAL_DELIM_JOIN:
	case LogicalOperatorType::LOGICAL_COMPARISON_JOIN: {
		if (analyze || everything_referenced) {
			break;
		}
		auto &comp_join = op.Cast<LogicalComparisonJoin>();

		if (comp_join.join_type != JoinType::INNER) {
			break;
		}
		// for inner joins with equality predicates in the form of (X=Y)
		// we can replace any references to the RHS (Y) to references to the LHS (X)
		// this reduces the amount of columns we need to extract from the join hash table
		// (except for types whose equal values can differ, e.g. +0 and -0, also inside a nested type).
		for (idx_t condition_idx = 0; condition_idx < comp_join.conditions.size(); condition_idx++) {
			auto &cond = comp_join.conditions[condition_idx];
			if (!cond.IsComparison() || cond.GetComparisonType() != ExpressionType::COMPARE_EQUAL) {
				continue;
			}
			if (cond.GetLHS().GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF) {
				continue;
			}
			if (cond.GetRHS().GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF) {
				continue;
			}
			if (!cond.GetLHS().Cast<BoundColumnRefExpression>().GetReturnType().EqualValuesAreIdentical()) {
				continue;
			}
			if (!cond.GetRHS().Cast<BoundColumnRefExpression>().GetReturnType().EqualValuesAreIdentical()) {
				continue;
			}
			// comparison join between two bound column refs
			// we can replace any reference to the RHS (build-side) with a reference to the LHS (probe-side)
			auto &lhs_col = cond.GetLHS().Cast<BoundColumnRefExpression>();
			auto &rhs_col = cond.GetRHS().Cast<BoundColumnRefExpression>();
			// if there are any columns that refer to the RHS,
			auto colrefs = column_references.find(rhs_col.Binding());
			if (colrefs == column_references.end()) {
				continue;
			}
			auto lhs_binding = lhs_col.Binding();
			for (auto &entry : colrefs->second.bindings) {
				auto &colref_slot = entry.get();
				colref_slot = colref_slot->Cast<BoundColumnRefExpression>().WithBinding(lhs_binding);
				AddBinding(colref_slot);
			}
			join_key_replacements.emplace_back(rhs_col.Binding(), condition_idx);
			if (!comp_join.left_projection_map.empty()) {
				auto index =
				    ColumnBindingLayout(comp_join.children[0]->GetColumnBindings()).GetProjectionIndex(lhs_binding);
				auto &projection_map = comp_join.left_projection_map;
				if (std::find(projection_map.begin(), projection_map.end(), index) == projection_map.end()) {
					projection_map.push_back(index);
				}
			}
			column_references.erase(rhs_col.Binding());
		}
		break;
	}
	case LogicalOperatorType::LOGICAL_ANY_JOIN:
		break;
	case LogicalOperatorType::LOGICAL_UNION: {
		auto &setop = op.Cast<LogicalSetOperation>();
		if (analyze) {
			if (!setop.setop_all || everything_referenced) {
				for (auto &child : op.children) {
					RemoveUnusedColumns remove(*this, true);
					remove.VisitOperator(child);
				}
				return;
			}

			vector<ProjectionIndex> entries;
			for (idx_t i = 0; i < setop.column_count; i++) {
				auto column_idx = ProjectionIndex(i);
				if (column_references.find(ColumnBinding(setop.table_index, column_idx)) != column_references.end()) {
					entries.push_back(column_idx);
				}
			}
			if (entries.empty()) {
				entries.emplace_back(0);
			}
			for (auto &child : op.children) {
				auto bindings = child->GetColumnBindings();
				RemoveUnusedColumns remove(*this, false);
				for (auto column_idx : entries) {
					if (column_idx.GetIndex() >= bindings.size()) {
						throw InternalException("UNION liveness column is out of range");
					}
					remove.column_references.emplace(bindings[column_idx.GetIndex()], ReferencedColumn());
				}
				remove.VisitOperator(child);
			}
			return;
		}
		if (setop.setop_all && !everything_referenced) {
			// for UNION we can remove unreferenced columns if union all is used
			// it's possible not all columns are referenced, but unreferenced columns in the union can
			// still have an affect on the result of the union
			vector<idx_t> entries;
			for (idx_t i = 0; i < setop.column_count; i++) {
				entries.push_back(i);
			}
			ClearUnusedExpressions(entries, setop.table_index);
			if (entries.size() >= setop.column_count) {
				ApplySecureViewReplacements();
				// We still need to recurse into the children to populate CTE info, etc.
				for (auto &child : op.children) {
					RemoveUnusedColumns remove(*this, true);
					remove.VisitOperator(child);
				}

				return;
			}
			if (entries.empty()) {
				// no columns referenced: this happens in the case of a COUNT(*)
				// extract the first column
				entries.push_back(0);
				auto binding = ColumnBinding(setop.table_index, ProjectionIndex(0));
				RecordSecureViewReplacement(binding, binding);
			}
			ApplySecureViewReplacements();
			for (idx_t child_idx = 0; child_idx < op.children.size(); child_idx++) {
				RemoveUnusedColumns remove(*this, true);
				auto &child = op.children[child_idx];

				if (entries.size() < setop.column_count) {
					// columns were cleared
					// push a projection under this child that references the required columns of the union
					child->ResolveOperatorTypes();
					auto bindings = child->GetColumnBindings();
					vector<unique_ptr<Expression>> expressions;
					expressions.reserve(entries.size());
					for (auto &column_idx : entries) {
						expressions.push_back(
						    make_uniq<BoundColumnRefExpression>(child->types[column_idx], bindings[column_idx]));
					}
					auto new_projection =
					    make_uniq<LogicalProjection>(binder.GenerateTableIndex(), std::move(expressions));
					if (child->has_estimated_cardinality) {
						new_projection->SetEstimatedCardinality(child->estimated_cardinality);
					}
					new_projection->children.push_back(std::move(child));
					op.children[child_idx] = std::move(new_projection);
				}

				// now visit the child
				remove.VisitOperator(op.children[child_idx]);
			}
			setop.column_count = entries.size();
			return;
		}
		for (auto &child : op.children) {
			RemoveUnusedColumns remove(*this, true);
			remove.VisitOperator(child);
		}
		return;
	}
	case LogicalOperatorType::LOGICAL_EXCEPT:
	case LogicalOperatorType::LOGICAL_INTERSECT: {
		// for INTERSECT/EXCEPT operations we can't remove anything, just recursively visit the children
		for (auto &child : op.children) {
			RemoveUnusedColumns remove(*this, true);
			remove.VisitOperator(child);
		}
		return;
	}
	case LogicalOperatorType::LOGICAL_PROJECTION: {
		auto &proj = op.Cast<LogicalProjection>();
		if (analyze) {
			RemoveUnusedColumns remove(*this, false);
			for (idx_t i = 0; i < proj.expressions.size(); i++) {
				auto binding = ColumnBinding(proj.table_index, ProjectionIndex(i));
				if (everything_referenced || column_references.find(binding) != column_references.end()) {
					remove.VisitExpression(&proj.expressions[i]);
				}
			}
			remove.VisitOperator(op.children[0]);
			return;
		}
		vector<vector<ColumnIndex>> projected_child_columns;
		if (!everything_referenced) {
			CheckPushdownExtract(op);
			auto old_expression_count = proj.expressions.size();
			ClearUnusedExpressions(proj.expressions, proj.table_index);
			RewriteExpressions(proj, old_expression_count, projected_child_columns);

			if (proj.expressions.empty()) {
				// nothing references the projected expressions
				// this happens in the case of e.g. EXISTS(SELECT * FROM ...)
				// in this case we only need to project a single constant
				proj.expressions.push_back(make_uniq<BoundConstantExpression>(Value::INTEGER(42)));
				auto binding = ColumnBinding(proj.table_index, ProjectionIndex(0));
				RecordSecureViewReplacement(binding, binding, proj.expressions[0]->Copy());
			}
			ApplySecureViewReplacements();
		}
		// then recurse into the children of this projection
		RemoveUnusedColumns remove(*this, false);
		for (idx_t i = 0; i < proj.expressions.size(); i++) {
			vector<ColumnIndex> child_columns;
			if (i < projected_child_columns.size() && !projected_child_columns[i].empty() &&
			    ExtractPrimaryColumnIndexes(projected_child_columns[i], child_columns) &&
			    remove.VisitWithChildColumns(proj.expressions[i], std::move(child_columns))) {
				continue;
			}
			remove.VisitExpression(&proj.expressions[i]);
		}
		remove.VisitOperator(op.children[0]);
		return;
	}
	case LogicalOperatorType::LOGICAL_INSERT:
	case LogicalOperatorType::LOGICAL_UPDATE:
	case LogicalOperatorType::LOGICAL_DELETE:
	case LogicalOperatorType::LOGICAL_MERGE_INTO: {
		//! When RETURNING is used, a PROJECTION is the top level operator for INSERTS, UPDATES, and DELETES
		//! We still need to project all values from these operators so the projection
		//! on top of them can select from only the table values being inserted.
		//! TODO: Push down the projections from the returning statement
		//! TODO: Be careful because you might be adding expressions when a user returns *
		RemoveUnusedColumns remove(*this, true);
		remove.VisitOperatorExpressions(op);
		remove.VisitOperator(op.children[0]);
		return;
	}
	case LogicalOperatorType::LOGICAL_GET: {
		LogicalOperatorVisitor::VisitOperatorExpressions(op);
		if (!op.children.empty()) {
			// Some LOGICAL_GET operators (e.g., table in out functions) have an input child.
			RemoveUnusedColumns remove(*this, true);
			remove.VisitOperator(op.children[0]);
		}
		if (!analyze) {
			auto &get = op.Cast<LogicalGet>();
			RemoveColumnsFromLogicalGet(get, op_ref);
		}
		return;
	}
	case LogicalOperatorType::LOGICAL_CHUNK_GET: {
		LogicalOperatorVisitor::VisitOperatorExpressions(op);
		if (!analyze) {
			auto &get = op.Cast<LogicalColumnDataGet>();
			RemoveColumnsFromLogicalColumnDataGet(get);
		}
		return;
	}
	case LogicalOperatorType::LOGICAL_RECURSIVE_CTE: {
		if (analyze) {
			LogicalOperatorVisitor::VisitOperatorExpressions(op);
			for (auto &child : op.children) {
				RemoveUnusedColumns remove(*this, true);
				remove.VisitOperator(child);
			}
			return;
		}
		auto &rec = op.Cast<LogicalRecursiveCTE>();
		if (!TryPruneRecursiveCTE(rec)) {
			everything_referenced = true;
			break;
		}
		return;
	}
	case LogicalOperatorType::LOGICAL_MATERIALIZED_CTE: {
		auto &cte_map_ref = GetCTEMap();
		auto &cte = op.Cast<LogicalCTE>();
		auto &cte_map_entry = cte_map_ref[cte.table_index];

		// Gather all scans of this CTE in the query and mark them as expected readers of this CTE
		GatherCTEScans(cte.table_index, *cte.children[1], cte_map_entry.expected_readers);
		cte_map_entry.everything_referenced = false;
		auto output_bindings = cte.GetColumnBindings();
		bool has_output_references = false;
		for (auto &binding : output_bindings) {
			if (column_references.find(binding) != column_references.end()) {
				has_output_references = true;
				break;
			}
		}

		// A materialized CTE returns the RHS/continuation columns. If this pass is allowed to prune outputs and a
		// parent registered explicit references to those columns, use them to prune the continuation. Respect
		// everything_referenced barriers, e.g. DML operators that rely on a fixed child schema.
		auto prune_rhs_outputs = !everything_referenced && has_output_references;
		RemoveUnusedColumns rhs_child_optimizer(*this, !prune_rhs_outputs);
		if (prune_rhs_outputs) {
			rhs_child_optimizer.column_references.reserve(column_references.size());
			for (auto &entry : column_references) {
				rhs_child_optimizer.column_references.emplace(entry.first, entry.second);
			}
		}
		rhs_child_optimizer.VisitOperator(cte.children[1]);

		unordered_set<ProjectionIndex> referenced_columns_in_rhs;
		for (auto &entry : cte_map_entry.column_references) {
			referenced_columns_in_rhs.insert(entry.first.column_index);
		}

		// If we have seen all readers of this CTE, and not all columns are referenced, we can prune the left-hand side
		// of the CTE. However, if we have not seen all readers, we opt to not prune, because we might miss column
		// references, resulting in incorrect query results.
		auto have_seen_all_readers = cte_map_entry.expected_readers == cte_map_entry.seen_readers;
		if (!have_seen_all_readers) {
			// We did not traverse the entire plan. Something is wrong.
			throw InternalException("CTE pruning did not traverse the entire plan. This is a bug in the optimizer.");
		}

		// A CTE whose own output exposes its readers' bindings has no projection above the RHS. Operators above
		// the CTE may then reference those readers directly, and the rewrite below only covers the RHS, so
		// pruning here could leave those references stale.
		bool readers_visible_in_output = false;
		for (auto &binding : cte.GetColumnBindings()) {
			if (cte_map_entry.expected_readers.find(binding.table_index) != cte_map_entry.expected_readers.end()) {
				readers_visible_in_output = true;
				break;
			}
		}

		// Distinct column indexes here, unlike the per-reader map, so comparing sizes is a valid width check.
		if (cte_map_entry.everything_referenced || readers_visible_in_output ||
		    referenced_columns_in_rhs.size() == cte.children[0]->GetColumnBindings().size()) {
			// Preserve the CTE input without marking unrelated sibling outputs as referenced.
			RemoveUnusedColumns remove(*this, true);
			remove.VisitOperator(cte.children[0]);
			return;
		}
		if (referenced_columns_in_rhs.empty()) {
			// If we have no columns selected just select the first column.
			referenced_columns_in_rhs.emplace(0);
		}
		if (analyze) {
			auto bindings = cte.children[0]->GetColumnBindings();
			RemoveUnusedColumns lhs_child_analyzer(*this, false);
			for (auto column_idx : referenced_columns_in_rhs) {
				if (column_idx.GetIndex() >= bindings.size()) {
					throw InternalException("CTE liveness column is out of range");
				}
				lhs_child_analyzer.column_references.emplace(bindings[column_idx.GetIndex()], ReferencedColumn());
			}
			lhs_child_analyzer.VisitOperator(cte.children[0]);
			return;
		}

		{
			RemoveUnusedColumns lhs_child_optimizer(*this, true);
			// Construct a projection on top of the left-hand side of the CTE
			// that only projects the columns that are referenced in the right-hand side of the CTE
			cte.children[0]->ResolveOperatorTypes();
			auto bindings = cte.children[0]->GetColumnBindings();
			vector<unique_ptr<Expression>> expressions;
			for (idx_t i = 0; i < bindings.size(); i++) {
				if (referenced_columns_in_rhs.find(ProjectionIndex(i)) != referenced_columns_in_rhs.end()) {
					expressions.push_back(make_uniq<BoundColumnRefExpression>(cte.children[0]->types[i], bindings[i]));
				}
			}

			cte.column_count = expressions.size();
			auto projection = make_uniq<LogicalProjection>(binder.GenerateTableIndex(), std::move(expressions));
			projection->children.push_back(std::move(cte.children[0]));
			cte.children[0] = std::move(projection);

			lhs_child_optimizer.VisitOperator(cte.children[0]);

			// After pruning the left-hand side of the CTE, we need to rewrite the CTE references to account for the
			// removed columns.
			CTERefPruner cte_ref_pruner(cte.table_index, referenced_columns_in_rhs);
			cte_ref_pruner.VisitOperator(*cte.children[1]);
			for (auto &replacement : cte_ref_pruner.binding_replacements) {
				root.projection_map_replacements[replacement.old_binding] = {replacement.new_binding};
				RecordSecureViewReplacement(replacement.old_binding, replacement.new_binding);
			}

			ApplySecureViewReplacements();

			// We also need to rewrite the column bindings in the right-hand side of the CTE to account for the removed
			// columns on the left-hand side. Conveniently, the CTERefPruner already has the information about which
			// columns were removed, so we can reuse it for the column binding replacement.
			ColumnBindingReplacer column_binding_replacer;
			column_binding_replacer.replacement_bindings = cte_ref_pruner.binding_replacements;
			column_binding_replacer.VisitOperator(*cte.children[1]);
			return;
		}
	}
	case LogicalOperatorType::LOGICAL_CTE_REF: {
		auto &cte_ref = op.Cast<LogicalCTERef>();

		auto cte_info_map = TryGetCTEMap();
		if (!cte_info_map) {
			everything_referenced = true;
			break;
		}
		auto &cte_map_ref = *cte_info_map;
		auto it = cte_map_ref.find(cte_ref.cte_index);
		if (it == cte_map_ref.end()) {
			if (allow_missing_cte_references) {
				break;
			}
			throw InternalException("Could not find CTE definition for CTE reference");
		}
		auto &cte_entry = it->second;
		auto &referenced_columns = cte_entry.column_references;

		// Mark this CTE reference as a seen reader of the CTE
		it->second.seen_readers.insert(cte_ref.table_index);
		for (auto &entry : column_references) {
			if (entry.first.table_index == cte_ref.table_index) {
				referenced_columns.insert(entry);
			}
		}

		// Keyed per reader, so its size counts reader-column pairs, not columns. Coverage is decided at the CTE.
		cte_entry.everything_referenced |= everything_referenced;
		break;
	}
	case LogicalOperatorType::LOGICAL_COPY_TO_FILE:
	case LogicalOperatorType::LOGICAL_PIVOT: {
		everything_referenced = true;
		break;
	}
	default:
		break;
	}
	LogicalOperatorVisitor::VisitOperatorExpressions(op);
	VisitPrunableChildren(op);

	// Join conditions track child rewrites, including further key substitution and column renumbering.
	for (auto &replacement : join_key_replacements) {
		auto &join = op.Cast<LogicalComparisonJoin>();
		auto &lhs = join.conditions[replacement.second].GetLHS().Cast<BoundColumnRefExpression>();
		root.projection_map_replacements[replacement.first] = {lhs.Binding()};
	}

	if (!analyze &&
	    (op.type == LogicalOperatorType::LOGICAL_ASOF_JOIN || op.type == LogicalOperatorType::LOGICAL_DELIM_JOIN ||
	     op.type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN)) {
		auto &comp_join = op.Cast<LogicalComparisonJoin>();
		// after removing duplicate columns we may have duplicate join conditions (if the join graph is cyclical)
		vector<JoinCondition> unique_conditions;
		for (auto &cond : comp_join.conditions) {
			if (!IsDuplicateCondition(unique_conditions, cond)) {
				unique_conditions.push_back(std::move(cond));
			}
		}
		comp_join.conditions = std::move(unique_conditions);
	}
}

//! returns: found_path, depth of the found path
std::pair<column_index_set::iterator, idx_t> FindShortestMatchingPath(column_index_set &all_paths,
                                                                      const ColumnIndex &full_path) {
	idx_t depth = 0;
	column_index_set::iterator entry;

	ColumnIndex copy;
	if (full_path.HasPrimaryIndex()) {
		copy = ColumnIndex(full_path.GetPrimaryIndex());
	} else {
		copy = ColumnIndex(full_path.GetFieldName());
	}

	reference<const ColumnIndex> path_iter(full_path);
	reference<ColumnIndex> copy_iter(copy);
	while (true) {
		if (path_iter.get().HasType()) {
			copy_iter.get().SetType(path_iter.get().GetType());
		}
		entry = all_paths.find(copy);
		if (entry != all_paths.end()) {
			//! Path found, we're done
			return make_pair(entry, depth);
		}
		if (!path_iter.get().HasChildren()) {
			break;
		}
		path_iter = path_iter.get().GetChildIndex(0);

		ColumnIndex new_child;
		if (path_iter.get().HasPrimaryIndex()) {
			new_child = ColumnIndex(path_iter.get().GetPrimaryIndex());
		} else {
			new_child = ColumnIndex(path_iter.get().GetFieldName());
		}

		copy_iter.get().AddChildIndex(new_child);
		copy_iter = copy_iter.get().GetChildIndex(0);
		depth++;
	}
	return make_pair(all_paths.end(), depth);
}

void RemoveUnusedColumns::WritePushdownExtractColumns(
    ReferencedColumn &col,
    const std::function<ProjectionIndex(const ColumnIndex &extract_path, optional_ptr<const LogicalType> cast_type)>
        &callback) {
	D_ASSERT(mode == RemoveUnusedColumnsMode::APPLY);
	//! For each struct extract, replace the expression with a BoundColumnRefExpression
	//! The expression references a binding created for the extracted path, 1 per unique path
	for (auto &struct_extract : col.struct_extracts) {
		//! Replace the struct extract expression at the right depth with a BoundColumnRefExpression
		auto &full_path = struct_extract.extract_path;

		auto res = FindShortestMatchingPath(col.unique_paths, full_path);
		auto entry = res.first;
		auto depth = res.second;
		if (entry == col.unique_paths.end()) {
			throw InternalException("This path wasn't found in the registered paths for this expression at all!?");
		}
		D_ASSERT(struct_extract.components.size() > depth);
		auto &component = struct_extract.components[depth];
		auto &expr = component.cast ? *component.cast : component.extract;

		auto return_type = expr->GetReturnType();

		auto &colref = col.bindings[struct_extract.bindings_idx].get()->Cast<BoundColumnRefExpression>();
		auto old_binding = colref.Binding();
		auto source = root.active_secure_views.empty() ? nullptr : expr->Copy();

		auto column_index = callback(*entry, component.cast ? &(*component.cast)->GetReturnType() : nullptr);
		auto new_binding = ColumnBinding(old_binding.table_index, column_index);
		expr = make_uniq<BoundColumnRefExpression>(colref.GetAlias(), return_type, new_binding, colref.Depth(),
		                                           colref.GetQueryLocation());
		RecordSecureViewReplacement(old_binding, new_binding, std::move(source));
	}
}

static unique_ptr<Expression> ConstructStructExtractFromPath(ClientContext &context, unique_ptr<Expression> target,
                                                             const ColumnIndex &path) {
	auto &struct_type = target->GetReturnType();
	D_ASSERT(struct_type.id() == LogicalTypeId::STRUCT);
	reference<const LogicalType> type_iter(struct_type);
	reference<const ColumnIndex> path_iter(path);
	while (true) {
		vector<unique_ptr<Expression>> arguments(2);
		arguments[0] = (std::move(target));
		if (type_iter.get().id() == LogicalTypeId::VARIANT) {
			// a VARIANT field is addressed by key, and is itself a VARIANT
			arguments[1] = make_uniq<BoundConstantExpression>(Value(path_iter.get().GetFieldName()));
			target = BindBuiltinScalarFunction(context, VariantExtractFun::Name, std::move(arguments));
		} else {
			auto child_index = path_iter.get().GetPrimaryIndex();
			auto &child_types = StructType::GetChildTypes(type_iter.get());
			D_ASSERT(child_index < child_types.size());
			auto is_unnamed = StructType::IsUnnamed(type_iter.get());

			type_iter = child_types[child_index].second;

			if (is_unnamed) {
				arguments[1] = make_uniq<BoundConstantExpression>(Value::BIGINT(NumericCast<int64_t>(child_index + 1)));
			} else {
				arguments[1] = make_uniq<BoundConstantExpression>(Value(child_types[child_index].first));
			}
			// the constant argument selects the key or the index overload of struct_extract
			target = BindBuiltinScalarFunction(context, StructExtractFun::Name, std::move(arguments));
		}
		if (!path_iter.get().HasChildren()) {
			break;
		}
		path_iter = path_iter.get().GetChildIndex(0);
	}
	return target;
}

void RemoveUnusedColumns::RewriteExpressions(LogicalProjection &proj, idx_t expression_count,
                                             vector<vector<ColumnIndex>> &projected_child_columns) {
	D_ASSERT(mode == RemoveUnusedColumnsMode::APPLY);
	vector<unique_ptr<Expression>> expressions;
	auto &context = this->context;

	column_index_map<ProjectionIndex> new_bindings;
	idx_t expression_idx = 0;
	for (idx_t i = 0; i < expression_count; i++) {
		auto binding = ColumnBinding(proj.table_index, ProjectionIndex(i));
		auto entry = column_references.find(binding);
		if (entry == column_references.end()) {
			//! Already removed by the call to ClearUnusedExpressions
			continue;
		}
		if (entry->second.child_columns.empty() ||
		    entry->second.supports_pushdown_extract != PushdownExtractSupport::ENABLED) {
			expressions.push_back(std::move(proj.expressions[expression_idx++]));
			projected_child_columns.push_back(entry->second.child_columns);
			continue;
		}
		auto &expr = *proj.expressions[expression_idx++];
		auto &colref = expr.Cast<BoundColumnRefExpression>();
		auto original_binding = colref.Binding();
		auto &column_type = expr.GetReturnType();
		idx_t start = expressions.size();
		//! Pushdown Extract is supported, emit a column for every field
		WritePushdownExtractColumns(
		    entry->second,
		    [&](const ColumnIndex &extract_path, optional_ptr<const LogicalType> cast_type) -> ProjectionIndex {
			    ColumnIndex full_path(i);
			    full_path.AddChildIndex(extract_path);
			    auto new_binding_entry = new_bindings.find(full_path);
			    if (new_binding_entry != new_bindings.end()) {
				    // already exists - emit it directly
				    return new_binding_entry->second;
			    }
			    // binding does not exist - create it
			    auto target = make_uniq<BoundColumnRefExpression>(expr.GetAlias(), column_type, original_binding);
			    auto new_extract = ConstructStructExtractFromPath(context, std::move(target), extract_path);
			    if (cast_type) {
				    auto cast = BoundCastExpression::AddCastToType(context, std::move(new_extract), *cast_type);
				    new_extract = std::move(cast);
			    }

			    auto new_binding_idx = ColumnBinding::PushExpression(expressions, std::move(new_extract));
			    new_bindings.emplace(full_path, new_binding_idx);
			    return new_binding_idx;
		    });
		for (; start < expressions.size(); start++) {
			VisitExpression(&expressions[start]);
			projected_child_columns.emplace_back();
		}
	}
	proj.expressions = std::move(expressions);
}

void RemoveUnusedColumns::CheckPushdownExtract(LogicalOperator &op) {
	D_ASSERT(mode == RemoveUnusedColumnsMode::APPLY);
	switch (op.type) {
	case LogicalOperatorType::LOGICAL_GET: {
		auto &get = op.Cast<LogicalGet>();
		//! For all referenced struct fields, check if the scan supports pushing down the extract
		auto &column_ids = get.GetColumnIds();
		for (auto proj_idx : ProjectionIndex::GetIndexes(column_ids.size())) {
			auto column_binding = ColumnBinding(get.table_index, proj_idx);
			auto entry = column_references.find(column_binding);
			if (entry == column_references.end()) {
				//! Binding is not referenced, skip
				continue;
			}
			auto &col = entry->second;
			if (col.struct_extracts.empty()) {
				//! Either not a struct, or we're not using struct field projection pushdown - skip it
				continue;
			}
			if (col.supports_pushdown_extract == PushdownExtractSupport::DISABLED) {
				//! We're already not using pushdown extract for this column, no need to check with the scan
				continue;
			}
			auto &column_id = get.GetColumnIndex(column_binding);
			if (column_id.IsPushdownExtract()) {
				//! We already pushed down an extract for this column, so a new path is relative to that
				col.supports_pushdown_extract = PushdownExtractSupport::DISABLED;
				continue;
			}
			auto logical_column_index = LogicalIndex(column_id.GetPrimaryIndex());
			if (!get.function.supports_pushdown_extract || get.function.statistics) {
				//! Either 'statistics_extended' needs to be set or 'statistics' needs to be NULL
				col.supports_pushdown_extract = PushdownExtractSupport::DISABLED;
				continue;
			}
			D_ASSERT(get.bind_data);
			if (get.function.supports_pushdown_extract(*get.bind_data, logical_column_index)) {
				col.supports_pushdown_extract = PushdownExtractSupport::ENABLED;
			} else {
				col.supports_pushdown_extract = PushdownExtractSupport::DISABLED;
			}
		}
		return;
	}
	case LogicalOperatorType::LOGICAL_PROJECTION: {
		auto &proj = op.Cast<LogicalProjection>();
		for (auto proj_idx : ProjectionIndex::GetIndexes(proj.expressions.size())) {
			auto &expr = *proj.expressions[proj_idx];
			auto record = column_references.find(ColumnBinding(proj.table_index, proj_idx));
			if (record == column_references.end()) {
				//! Not referenced, skip
				continue;
			}
			auto &col = record->second;
			auto &child_columns = col.child_columns;
			if (child_columns.empty()) {
				//! No children of this column are referenced, skip
				continue;
			}
			if (expr.GetExpressionType() != ExpressionType::BOUND_COLUMN_REF) {
				//! Not a column reference, can't pull up the extract
				continue;
			}
			if (expr.GetReturnType().id() != LogicalTypeId::STRUCT) {
				//! Extract pull up only supported for STRUCT currently
				continue;
			}
			if (col.supports_pushdown_extract == PushdownExtractSupport::DISABLED) {
				//! Already explicitly disabled, don't need to check
				continue;
			}
			col.supports_pushdown_extract = PushdownExtractSupport::ENABLED;
		}
		return;
	}
	default:
		throw InternalException("CheckPushdownExtract not supported for LogicalOperatorType::%s",
		                        EnumUtil::ToString(op.type));
	}
}

void RemoveUnusedColumns::RemoveColumnsFromLogicalColumnDataGet(LogicalColumnDataGet &get) {
	D_ASSERT(mode == RemoveUnusedColumnsMode::APPLY);
	if (everything_referenced) {
		return;
	}

	auto column_ids = get.GetColumnIds();
	ClearUnusedExpressions(column_ids, get.table_index);
	ApplySecureViewReplacements();
	get.SetColumnIds(std::move(column_ids));
}

struct RemoveUnusedColumns::ScanFilterExpression {
	ScanFilterExpression(const ExpressionFilter &filter, unique_ptr<Expression> expression)
	    : filter(filter), expression(std::move(expression)) {
	}

	reference<const ExpressionFilter> filter;
	unique_ptr<Expression> expression;
};

static bool CanExtractScanFilterInputs(const Expression &expression, array_ptr<const ProjectionIndex> columns) {
	// Materializing for extraction must preserve the installed program's declared input order and multiplicity.
	// The scan's extract capability is checked separately after these references have been registered.
	vector<bool> seen(columns.size(), false);
	idx_t next_input = 0;
	bool canonical_inputs = true;
	bool nested_input = false;
	ExpressionIterator::VisitExpression<BoundReferenceExpression>(expression, [&](const BoundReferenceExpression &ref) {
		if (ref.Index() >= columns.size()) {
			throw InternalException("Table filter reference does not match its scan inputs");
		}
		if (!seen[ref.Index()]) {
			canonical_inputs &= ref.Index() == next_input++;
			seen[ref.Index()] = true;
		}
		nested_input |=
		    ref.GetReturnType().id() == LogicalTypeId::STRUCT || ref.GetReturnType().id() == LogicalTypeId::VARIANT;
	});
	if (!nested_input || !canonical_inputs || next_input != columns.size()) {
		return false;
	}
	unordered_set<ProjectionIndex> distinct_columns;
	for (auto column : columns) {
		if (!distinct_columns.insert(column).second) {
			return false;
		}
	}
	return true;
}

void RemoveUnusedColumns::RegisterScanFilterColumns(LogicalGet &get, vector<ScanFilterExpression> &filter_expressions,
                                                    vector<unique_ptr<Expression>> &retained_columns) {
	const bool preserve_filter_order = !get.CanReorderFilters();
	get.table_filters.VisitFilters([&](const TableFilter &filter, array_ptr<const ProjectionIndex> columns) {
		auto &expr_filter = ExpressionFilter::GetExpressionFilter(filter, "RemoveUnusedColumns::VisitGet");
		if (!preserve_filter_order && get.function.pushdown_expression &&
		    !ExpressionFilter::IsPruningOnlyExpression(*expr_filter.expr) &&
		    CanExtractScanFilterInputs(*expr_filter.expr, columns)) {
			filter_expressions.emplace_back(expr_filter, expr_filter.ToExpression(get, columns));
			return;
		}
		for (const auto &filter_idx : columns) {
			auto column_type = get.GetColumnType(get.GetColumnIndex(filter_idx));
			ColumnBinding filter_binding(get.table_index, filter_idx);
			auto column_ref = make_uniq<BoundColumnRefExpression>(std::move(column_type), filter_binding);
			// Retaining the original inputs preserves the installed program and its declared argument layout.
			retained_columns.push_back(std::move(column_ref));
		}
	});
	for (auto &filter_expression : filter_expressions) {
		//! Now visit the filter to add to the 'column_references'
		VisitExpression(&filter_expression.expression);
	}
	for (auto &column : retained_columns) {
		VisitExpression(&column);
	}
}

void RemoveUnusedColumns::RemoveColumnsFromLogicalGet(LogicalGet &get, unique_ptr<LogicalOperator> &op_ref) {
	D_ASSERT(mode == RemoveUnusedColumnsMode::APPLY);
	if (everything_referenced) {
		return;
	}
	if (!get.function.projection_pushdown) {
		return;
	}

	//! The existing column ids
	auto old_column_ids = get.GetColumnIds();
	//! The newly written column ids (same size as 'original_ids')
	vector<ColumnIndex> new_column_ids;
	//! The old index that the new one is based on (same size as 'new_column_ids')
	vector<ProjectionIndex> original_ids;

	// Create "selection vector" that contains all indices of the old 'column_ids' of the LogicalGet
	//! i.e: This contains all the columns of the table
	vector<ProjectionIndex> proj_sel;
	for (auto proj_idx : ProjectionIndex::GetIndexes(old_column_ids.size())) {
		proj_sel.push_back(proj_idx);
	}
	// Create a copy so we can later check the difference between these two:
	//! 1. The set of filtered ids containing only the columns referenced by the projection expressions (proj_sel)
	//! 2. The set of filtered ids containing columns referenced by either the projection or the filter expressions
	//! (col_sel)
	auto col_sel = proj_sel;
	// Clear unused ids, exclude filter columns that are projected out immediately
	ClearUnusedExpressions(proj_sel, get.table_index, false);

	// Keep these expressions alive while column_references refers to them.
	vector<ScanFilterExpression> filter_expressions;
	vector<unique_ptr<Expression>> retained_columns;
	RegisterScanFilterColumns(get, filter_expressions, retained_columns);

	//! Check with the LogicalGet whether pushdown-extract is supported
	CheckPushdownExtract(get);

	// Clear unused ids, include filter columns that are projected out immediately
	ClearUnusedExpressions(col_sel, get.table_index);

	unordered_set<ProjectionIndex> extracted_columns;
	// Now set the column ids in the LogicalGet using the "selection vector"
	for (auto &col_sel_idx : col_sel) {
		auto &logical_column_id = old_column_ids[col_sel_idx];
		auto &column_type = get.GetColumnType(logical_column_id);
		auto entry = column_references.find(ColumnBinding(get.table_index, col_sel_idx));
		if (entry == column_references.end()) {
			throw InternalException("RemoveUnusedColumns - could not find referenced column");
		}
		if (entry->second.child_columns.empty() ||
		    entry->second.supports_pushdown_extract != PushdownExtractSupport::ENABLED) {
			original_ids.emplace_back(col_sel_idx);
			if (logical_column_id.IsPushdownExtract()) {
				//! RemoveUnusedColumns is also used by other optimizers,
				//! so we have to deal with this case and preserve the PushdownExtract we created earlier
				D_ASSERT(entry->second.child_columns.empty() ||
				         entry->second.supports_pushdown_extract == PushdownExtractSupport::DISABLED);
				new_column_ids.emplace_back(logical_column_id);
			} else {
				ColumnIndex new_index(logical_column_id.GetPrimaryIndex(), entry->second.child_columns);
				new_column_ids.emplace_back(std::move(new_index));
			}
			continue;
		}
		auto struct_column_index = logical_column_id.GetPrimaryIndex();
		// Each old logical input retains its own positions, even when physical field paths coincide.
		column_index_map<ProjectionIndex> child_map;

		//! Pushdown Extract is supported, emit a column for every field
		WritePushdownExtractColumns(
		    entry->second,
		    [&](const ColumnIndex &extract_path, optional_ptr<const LogicalType> cast_type) -> ProjectionIndex {
			    ColumnIndex new_index(struct_column_index, {extract_path});
			    new_index.SetPushdownExtractType(column_type, cast_type);

			    auto column_binding_index = new_column_ids.size();
			    auto child_entry = child_map.find(new_index);
			    if (child_entry == child_map.end()) {
				    //! Adds the binding for the child only if it doesn't exist yet
				    child_entry = child_map.emplace(new_index, column_binding_index).first;
				    new_column_ids.emplace_back(std::move(new_index));
				    original_ids.emplace_back(col_sel_idx);
			    }
			    extracted_columns.insert(col_sel_idx);
			    return child_entry->second;
		    });
	}
	if (new_column_ids.empty()) {
		// this generally means we are only interested in whether or not anything exists in the table (e.g.
		// EXISTS(SELECT * FROM tbl)) in this case, we just scan the row identifier column as it means we do not
		// need to read any of the columns
		auto any_column = get.GetAnyColumn();
		original_ids.emplace_back(any_column);
		new_column_ids.emplace_back(any_column);
	}
	ApplySecureViewReplacements();
	get.SetColumnIds(std::move(new_column_ids));

	vector<unique_ptr<Expression>> changed_filters;
	if (!extracted_columns.empty()) {
		get.table_filters.RetainFilters([&](const ExpressionFilter &filter, array_ptr<const ProjectionIndex> columns) {
			for (auto column : columns) {
				if (extracted_columns.find(column) == extracted_columns.end()) {
					continue;
				}
				for (auto &candidate : filter_expressions) {
					if (candidate.expression && &candidate.filter.get() == &filter) {
						changed_filters.push_back(std::move(candidate.expression));
						return false;
					}
				}
				throw InternalException("RemoveUnusedColumns: extracted an input of a retained filter");
			}
			return true;
		});
	}
	// remap table filters so they point towards the new set of ids
	if (get.table_filters.HasFilters()) {
		// Build a mapping from old ProjectionIndex -> new ProjectionIndex using original_ids
		unordered_map<ProjectionIndex, ProjectionIndex> old_to_new_pos;
		old_to_new_pos.reserve(original_ids.size());
		for (idx_t new_pos = 0; new_pos < original_ids.size(); new_pos++) {
			if (extracted_columns.find(original_ids[new_pos]) == extracted_columns.end()) {
				old_to_new_pos.emplace(original_ids[new_pos], ProjectionIndex(new_pos));
			}
		}
		get.table_filters.RemapColumns([&](ProjectionIndex column) {
			auto it = old_to_new_pos.find(column);
			if (it == old_to_new_pos.end()) {
				throw InternalException("RemoveUnusedColumns: retained filter input has no unique projection");
			}
			return it->second;
		});
	}

	if (get.function.filter_prune) {
		// Now set the projection cols by matching the "selection vector" that excludes filter columns
		// with the "selection vector" that includes filter columns
		idx_t col_idx = 0;
		get.projection_ids.clear();
		vector<ProjectionIndex> filtered_original_ids;
		//! Find matching indices between the proj_sel and the col_sel
		for (auto to_keep : proj_sel) {
			for (; col_idx < col_sel.size(); col_idx++) {
				if (to_keep == col_sel[col_idx]) {
					filtered_original_ids.push_back(to_keep);
					break;
				}
			}
		}
		col_idx = 0;
		for (auto col : filtered_original_ids) {
			for (; col_idx < original_ids.size(); col_idx++) {
				if (original_ids[col_idx] == col) {
					get.projection_ids.push_back(ProjectionIndex(col_idx));
				} else if (original_ids[col_idx] > col) {
					break;
				}
			}
		}
	}

	if (!changed_filters.empty()) {
		// Extraction can turn one STRUCT input into several scalar inputs. Readmit its safe AND terms
		// independently so each unary predicate retains the reader support it had before extraction.
		LogicalFilter::SplitPredicates(changed_filters);
		FilterCombiner combiner(context);
		vector<unique_ptr<Expression>> residual;
		for (auto &expression : changed_filters) {
			if (combiner.TryPushdownGenericExpression(get, *expression) != FilterPushdownResult::PUSHED_DOWN_FULLY) {
				residual.push_back(std::move(expression));
			}
		}
		if (!residual.empty()) {
			// Rejected predicates still need their filter-only inputs in the scan output.
			get.projection_ids.clear();
			auto filter = make_uniq<LogicalFilter>();
			filter->expressions = std::move(residual);
			filter->children.push_back(std::move(op_ref));
			op_ref = std::move(filter);
		}
	}
}

CTERefPruner::CTERefPruner(const TableIndex cte_index, const unordered_set<ProjectionIndex> &referenced_columns)
    : cte_index(cte_index), referenced_columns(referenced_columns) {
}

void CTERefPruner::VisitOperator(LogicalOperator &op) {
	if (op.type == LogicalOperatorType::LOGICAL_CTE_REF) {
		auto &cte_ref = op.Cast<LogicalCTERef>();
		if (cte_ref.cte_index != cte_index) {
			return;
		}
		// We have to regenerate the chunk_types of the CTE reference to only include the referenced columns/
		// Otherwise, we would run into issues during execution.
		vector<LogicalType> types;
		// We only prune, never reorder, so we can keep track of the new column indices by counting how many columns we
		// skipped.
		idx_t skipped = 0;
		for (idx_t i = 0; i < cte_ref.chunk_types.size(); i++) {
			if (referenced_columns.find(ProjectionIndex(i)) != referenced_columns.end()) {
				// This column is referenced, keep it and add any necessary binding replacements for the skipped columns
				// if necessary.
				types.push_back(cte_ref.chunk_types[i]);
				if (skipped > 0) {
					ColumnBinding source_binding(cte_ref.table_index, ProjectionIndex(i));
					ColumnBinding target_binding(cte_ref.table_index, ProjectionIndex(i - skipped));
					binding_replacements.push_back(ReplacementBinding(source_binding, target_binding));
					projection_map_replacements[source_binding] = {target_binding};
				}
			} else {
				projection_map_replacements[ColumnBinding(cte_ref.table_index, ProjectionIndex(i))].clear();
				skipped++;
			}
		}
		cte_ref.types = std::move(types);
		cte_ref.chunk_types = cte_ref.types;
	}
	for (idx_t child_index = 0; child_index < op.children.size(); child_index++) {
		auto old_child_bindings = op.children[child_index]->GetColumnBindings();
		VisitOperator(*op.children[child_index]);
		if (op.HasProjectionMap()) {
			RemapPrunedProjectionMap(op, child_index, old_child_bindings, projection_map_replacements);
		}
	}
	VisitOperatorExpressions(op);
}

void BaseColumnPruner::SetMode(BaseColumnPrunerMode mode) {
	this->mode = mode;
}

BaseColumnPrunerMode BaseColumnPruner::GetMode() const {
	return mode;
}

bool BaseColumnPruner::HandleStructExtract(unique_ptr<Expression> &expr_p, optional_ptr<unique_ptr<Expression>> &colref,
                                           reference<ColumnIndex> &path_ref,
                                           vector<ReferencedExtractComponent> &expressions) {
	auto &function = expr_p->Cast<BoundFunctionExpression>();
	auto &child = function.GetChildrenMutable()[0];
	D_ASSERT(child->GetReturnType().id() == LogicalTypeId::STRUCT);
	auto &bind_data = function.BindInfo()->Cast<StructExtractBindData>();
	// struct extract, check if left child is a bound column ref
	if (child->GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
		// column reference - check if it is a struct
		auto &ref = child->Cast<BoundColumnRefExpression>();
		if (ref.GetReturnType().id() != LogicalTypeId::STRUCT) {
			return false;
		}
		colref = &child;
		auto &path = path_ref.get();
		path.AddChildIndex(ColumnIndex(bind_data.index));
		path_ref = path.GetChildIndex(0);
		expressions.emplace_back(expr_p);
		return true;
	}
	// not a column reference - try to handle this recursively
	if (!HandleExtractRecursive(child, colref, path_ref, expressions)) {
		return false;
	}
	auto &path = path_ref.get();
	path.AddChildIndex(ColumnIndex(bind_data.index));
	path_ref = path.GetChildIndex(0);

	expressions.emplace_back(expr_p);
	return true;
}

bool BaseColumnPruner::HandleVariantExtract(unique_ptr<Expression> &expr_p,
                                            optional_ptr<unique_ptr<Expression>> &colref,
                                            reference<ColumnIndex> &path_ref,
                                            vector<ReferencedExtractComponent> &expressions) {
	auto &function = expr_p->Cast<BoundFunctionExpression>();
	auto &child = function.GetChildrenMutable()[0];
	D_ASSERT(child->GetReturnType().id() == LogicalTypeId::VARIANT);
	auto &bind_data = function.BindInfo()->Cast<VariantExtractBindData>();
	if (bind_data.component.lookup_mode != VariantChildLookupMode::BY_KEY) {
		//! We don't push down variant extract on ARRAY values
		return false;
	}
	// variant extract, check if left child is a bound column ref
	if (child->GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
		// column reference - check if it is a variant
		auto &ref = child->Cast<BoundColumnRefExpression>();
		if (ref.GetReturnType().id() != LogicalTypeId::VARIANT) {
			return false;
		}
		colref = &child;

		auto &path = path_ref.get();
		path.AddChildIndex(ColumnIndex(bind_data.component.key));
		path_ref = path.GetChildIndex(0);

		expressions.emplace_back(expr_p);
		return true;
	}
	// not a column reference - try to handle this recursively
	if (!HandleExtractRecursive(child, colref, path_ref, expressions)) {
		return false;
	}

	auto &path = path_ref.get();
	path.AddChildIndex(ColumnIndex(bind_data.component.key));
	path_ref = path.GetChildIndex(0);

	expressions.emplace_back(expr_p);
	return true;
}

bool BaseColumnPruner::HandleExtractRecursive(unique_ptr<Expression> &expr_p,
                                              optional_ptr<unique_ptr<Expression>> &colref,
                                              reference<ColumnIndex> &path_ref,
                                              vector<ReferencedExtractComponent> &expressions) {
	auto &expr = *expr_p;
	if (expr.GetExpressionClass() != ExpressionClass::BOUND_FUNCTION) {
		return false;
	}
	auto &function = expr.Cast<BoundFunctionExpression>();
	if (function.Function().GetName() != "struct_extract_at" && function.Function().GetName() != "struct_extract" &&
	    function.Function().GetName() != "array_extract" && function.Function().GetName() != "variant_extract") {
		return false;
	}
	if (!function.BindInfo()) {
		return false;
	}
	auto &child = function.GetChildrenMutable()[0];
	auto child_type = child->GetReturnType().id();
	switch (child_type) {
	case LogicalTypeId::STRUCT:
		return HandleStructExtract(expr_p, colref, path_ref, expressions);
	case LogicalTypeId::VARIANT:
		return HandleVariantExtract(expr_p, colref, path_ref, expressions);
	default:
		return false;
	}
}

//! A cast pushed into the scan of a shredded VARIANT is applied to the shredded value instead of the VARIANT. For a
//! JSON target the two differ: a VARIANT serializes to JSON, a shredded VARCHAR would be parsed as JSON.
static bool ExtractCastCanBePushedDown(const BoundColumnRefExpression &colref, const Expression &cast) {
	if (colref.GetReturnType().id() != LogicalTypeId::VARIANT) {
		return true;
	}
	return !cast.GetReturnType().IsJSONType();
}

bool BaseColumnPruner::HandleExtractExpression(unique_ptr<Expression> *expression,
                                               optional_ptr<unique_ptr<Expression>> cast_expression) {
	optional_ptr<unique_ptr<Expression>> colref;
	vector<ReferencedExtractComponent> expressions;

	ColumnIndex path(0);
	reference<ColumnIndex> path_ref(path);
	if (!HandleExtractRecursive(*expression, colref, path_ref, expressions)) {
		return false;
	}
	if (cast_expression &&
	    !ExtractCastCanBePushedDown((*colref)->Cast<BoundColumnRefExpression>(), **cast_expression)) {
		// the cast stays on top of the pushed-down extract
		cast_expression = nullptr;
	}
	if (cast_expression) {
		auto &top_level = expressions.back();
		top_level.cast = cast_expression;
		path_ref.get().SetType((*cast_expression)->GetReturnType());
	}

	AddBinding(*colref, path.GetChildIndex(0), expressions);
	return true;
}

static ColumnBinding ColRefBinding(const unique_ptr<Expression> &col) {
	return col->Cast<BoundColumnRefExpression>().Binding();
}

static void MergeChildColumnsImpl(vector<ColumnIndex> &current_child_columns, ColumnIndex &new_child_column) {
	if (current_child_columns.empty()) {
		// there's already a reference to the full column - we can't extract only a subfield
		// skip struct projection pushdown
		return;
	}
	// if we are already extract sub-fields, add it (if it is not there yet)
	for (auto &binding : current_child_columns) {
		if (binding.HasPrimaryIndex()) {
			if (!new_child_column.HasPrimaryIndex()) {
				continue;
			}
			if (binding.GetPrimaryIndex() != new_child_column.GetPrimaryIndex()) {
				continue;
			}
		} else {
			if (new_child_column.HasPrimaryIndex()) {
				continue;
			}
			if (binding.GetFieldName() != new_child_column.GetFieldName()) {
				continue;
			}
		}
		// found a match: sub-field is already projected
		// check if we have child columns
		auto &nested_child_columns = binding.GetChildIndexesMutable();
		if (!new_child_column.HasChildren()) {
			// new child is a reference to a full column - clear any existing bindings (if any)
			nested_child_columns.clear();
		} else {
			// new child has sub-references - merge recursively
			for (auto &nested_child : new_child_column.GetChildIndexesMutable()) {
				MergeChildColumnsImpl(nested_child_columns, nested_child);
			}
		}
		return;
	}
	// this child column is not projected yet - add it in
	current_child_columns.push_back(std::move(new_child_column));
}

void BaseColumnPruner::MergeChildColumns(vector<ColumnIndex> &current_child_columns, ColumnIndex &new_child_column) {
	MergeChildColumnsImpl(current_child_columns, new_child_column);
}

void BaseColumnPruner::AddBinding(unique_ptr<Expression> &col, ColumnIndex child_column) {
	auto entry = column_references.find(ColRefBinding(col));
	if (entry == column_references.end()) {
		// column not referenced yet - add a binding to it entirely
		ReferencedColumn column;
		column.bindings.push_back(col);
		column.child_columns.push_back(std::move(child_column));
		entry = column_references.emplace(make_pair(ColRefBinding(col), std::move(column))).first;
	} else {
		// column reference already exists - check add the binding
		auto &column = entry->second;
		column.bindings.push_back(col);

		MergeChildColumns(column.child_columns, child_column);
	}
	if (mode == BaseColumnPrunerMode::DISABLE_PUSHDOWN_EXTRACT) {
		//! Any child referenced after this mode is set disables PUSHDOWN_EXTRACT
		entry->second.supports_pushdown_extract = PushdownExtractSupport::DISABLED;
	}
}

void ReferencedColumn::AddPath(const ColumnIndex &path) {
	if (child_columns.empty()) {
		//! Full field already referenced, won't use struct field projection pushdown at all
		return;
	}
	path.VerifySinglePath();

	auto res = FindShortestMatchingPath(unique_paths, path);
	auto entry = res.first;
	if (entry != unique_paths.end()) {
		//! The parent path already exists, don't add the new path
		return;
	}

	//! No parent path exists, but child paths could already be added, remove them if they exist
	//! A child is only removed if the new path matches it - a path with different type information does not
	column_index_set new_path_set;
	new_path_set.emplace(path);
	auto it = unique_paths.begin();
	for (; it != unique_paths.end();) {
		auto &unique_path = *it;
		if (unique_path.IsChildPathOf(path) &&
		    FindShortestMatchingPath(new_path_set, unique_path).first != new_path_set.end()) {
			auto current = it;
			it++;
			unique_paths.erase(current);
		} else {
			it++;
		}
	}
	//! Finally add the new path to the map
	unique_paths.emplace(path);
}

void BaseColumnPruner::AddBinding(unique_ptr<Expression> &col, ColumnIndex child_column,
                                  const vector<ReferencedExtractComponent> &parent) {
	AddBinding(col, child_column);
	auto entry = column_references.find(ColRefBinding(col));
	if (entry == column_references.end()) {
		throw InternalException("ColumnBinding for the col was somehow not added by the previous step?");
	}
	auto &referenced_column = entry->second;
	//! Save a reference to the top-level struct extract, so we can potentially replace it later
	D_ASSERT(!referenced_column.bindings.empty());

	//! NOTE: this path does not contain the column index of the root,
	//! i.e 's.a' will just be a ColumnIndex with the index of 'a', without children
	referenced_column.AddPath(child_column);
	referenced_column.struct_extracts.emplace_back(parent, referenced_column.bindings.size() - 1,
	                                               std::move(child_column));
}

void BaseColumnPruner::AddBinding(unique_ptr<Expression> &col) {
	auto entry = column_references.find(ColRefBinding(col));
	if (entry == column_references.end()) {
		// column not referenced yet - add a binding to it entirely
		column_references[ColRefBinding(col)].bindings.push_back(col);
	} else {
		// column reference already exists - add the binding and clear any sub-references
		auto &column = entry->second;
		column.bindings.push_back(col);
		column.child_columns.clear();
	}
}

static bool TryGetCastChild(unique_ptr<Expression> &expr, optional_ptr<unique_ptr<Expression>> &child) {
	if (expr->GetExpressionType() != ExpressionType::OPERATOR_CAST) {
		return false;
	}
	D_ASSERT(BoundCastExpression::IsCast(*expr));
	auto &cast = expr->Cast<BoundFunctionExpression>();
	//! A pushed-down cast runs on every row of the child, including rows that are later filtered out
	if (BoundCastExpression::IsTryCast(cast) || cast.CanThrow()) {
		return false;
	}
	child = BoundCastExpression::ChildMutable(cast);
	return true;
}

static bool IsStructExtractOnStruct(const BoundFunctionExpression &function) {
	if (function.Function().GetCatalogName() != SYSTEM_CATALOG || function.GetChildren().empty() ||
	    function.GetChildren()[0]->GetReturnType().id() != LogicalTypeId::STRUCT || !function.BindInfo()) {
		return false;
	}
	auto &name = function.Function().GetName();
	return name == "struct_extract" || name == "struct_extract_at" || name == "array_extract";
}

static bool IsListExtractOnList(const BoundFunctionExpression &function) {
	if (function.Function().GetCatalogName() != SYSTEM_CATALOG || function.GetChildren().size() != 2 ||
	    function.GetChildren()[0]->GetReturnType().id() != LogicalTypeId::LIST) {
		return false;
	}
	auto &name = function.Function().GetName();
	return name == "list_extract" || name == "list_element" || name == "array_extract";
}

static bool IsListLambdaFunction(const BoundFunctionExpression &function, const char *const *names, idx_t name_count,
                                 idx_t expected_args) {
	if (function.Function().GetCatalogName() != SYSTEM_CATALOG || !function.Function().HasBindLambdaCallback() ||
	    function.GetChildren().size() != expected_args || !function.BindInfo() ||
	    function.GetChildren()[0]->GetReturnType().id() != LogicalTypeId::LIST ||
	    function.GetChildren()[1]->GetExpressionClass() != ExpressionClass::BOUND_LAMBDA) {
		return false;
	}
	auto &func_name = function.Function().GetName();
	for (idx_t i = 0; i < name_count; i++) {
		if (func_name == names[i]) {
			return true;
		}
	}
	return false;
}

static bool IsListTransform(const BoundFunctionExpression &function) {
	static constexpr const char *NAMES[] = {"list_transform", "array_transform", "list_apply", "array_apply", "apply"};
	return IsListLambdaFunction(function, NAMES, sizeof(NAMES) / sizeof(NAMES[0]), 2);
}

static bool IsListFilter(const BoundFunctionExpression &function) {
	static constexpr const char *NAMES[] = {"list_filter", "array_filter", "filter"};
	return IsListLambdaFunction(function, NAMES, sizeof(NAMES) / sizeof(NAMES[0]), 2);
}

static bool IsListReduceWithInitial(const BoundFunctionExpression &function) {
	static constexpr const char *NAMES[] = {"list_reduce", "array_reduce", "reduce"};
	if (!IsListLambdaFunction(function, NAMES, sizeof(NAMES) / sizeof(NAMES[0]), 3)) {
		return false;
	}
	return function.BindInfo()->Cast<ListLambdaBindData>().has_initial;
}

//! Unlike MergeChildColumnsImpl, an empty target here means "no fields collected yet", not "full column"
static void MergeExtractedChildColumns(vector<ColumnIndex> &target, vector<ColumnIndex> &source) {
	for (auto &child : source) {
		if (target.empty()) {
			target.push_back(std::move(child));
		} else {
			MergeChildColumnsImpl(target, child);
		}
	}
}

static bool CollectRefChildColumns(const Expression &expr, idx_t target_index, vector<ColumnIndex> needed,
                                   vector<ColumnIndex> &out_columns);

static bool CollectLambdaCapturesRefChildColumns(const BoundLambdaExpression &lambda, const Expression &lambda_body,
                                                 idx_t target_index, vector<ColumnIndex> &out_columns) {
	auto &captures = lambda.Captures();
	for (idx_t c_idx = 0; c_idx < captures.size(); c_idx++) {
		auto &capture = *captures[c_idx];
		if (capture.GetExpressionClass() == ExpressionClass::BOUND_REF &&
		    capture.Cast<BoundReferenceExpression>().Index() == target_index) {
			if (!CollectRefChildColumns(lambda_body, lambda.ParameterCount() + c_idx, {}, out_columns)) {
				return false;
			}
		} else if (!CollectRefChildColumns(capture, target_index, {}, out_columns)) {
			return false;
		}
	}
	return true;
}

static bool CollectFilterListNeeded(const ListLambdaBindData &bind_data, vector<ColumnIndex> needed,
                                    vector<ColumnIndex> &list_needed) {
	if (!bind_data.lambda_expr || needed.empty()) {
		return false;
	}
	D_ASSERT(needed.size() == 1 && needed[0].GetPrimaryIndex() == 0);
	auto element_cols = std::move(needed[0].GetChildIndexesMutable());
	const idx_t elem_idx = bind_data.has_index ? 1 : 0;
	vector<ColumnIndex> filter_cols;
	if (element_cols.empty() || !CollectRefChildColumns(*bind_data.lambda_expr, elem_idx, {}, filter_cols)) {
		return false;
	}
	MergeExtractedChildColumns(element_cols, filter_cols);
	list_needed = WrapChildColumns(0, std::move(element_cols));
	return true;
}

static bool CollectTransformListNeeded(const BoundFunctionExpression &func, const ListLambdaBindData &bind_data,
                                       vector<ColumnIndex> needed, vector<ColumnIndex> &list_needed) {
	if (!bind_data.lambda_expr) {
		return false;
	}
	vector<ColumnIndex> elem_needed;
	if (IsListTransform(func) && !needed.empty()) {
		D_ASSERT(needed.size() == 1 && needed[0].GetPrimaryIndex() == 0);
		elem_needed = std::move(needed[0].GetChildIndexesMutable());
	}
	const idx_t elem_idx = bind_data.has_index ? 1 : 0;
	vector<ColumnIndex> element_cols;
	if (!CollectRefChildColumns(*bind_data.lambda_expr, elem_idx, std::move(elem_needed), element_cols) ||
	    element_cols.empty()) {
		return false;
	}
	list_needed = WrapChildColumns(0, std::move(element_cols));
	return true;
}

static bool CollectRefChildColumns(const Expression &expr, idx_t target_index, vector<ColumnIndex> needed,
                                   vector<ColumnIndex> &out_columns) {
	if (expr.GetExpressionClass() == ExpressionClass::BOUND_REF) {
		if (expr.Cast<BoundReferenceExpression>().Index() != target_index) {
			return true;
		}
		if (needed.empty()) {
			return false;
		}
		MergeExtractedChildColumns(out_columns, needed);
		return true;
	}
	if (expr.GetExpressionClass() == ExpressionClass::BOUND_FUNCTION) {
		auto &func = expr.Cast<BoundFunctionExpression>();
		if (IsStructExtractOnStruct(func)) {
			auto field_idx = func.BindInfo()->Cast<StructExtractBindData>().index;
			return CollectRefChildColumns(*func.GetChildren()[0], target_index,
			                              WrapChildColumns(field_idx, std::move(needed)), out_columns);
		}
		if (!needed.empty() && IsListExtractOnList(func)) {
			if (!CollectRefChildColumns(*func.GetChildren()[1], target_index, {}, out_columns)) {
				return false;
			}
			return CollectRefChildColumns(*func.GetChildren()[0], target_index, WrapChildColumns(0, std::move(needed)),
			                              out_columns);
		}
		if (IsListFilter(func)) {
			auto &bind_data = func.BindInfo()->Cast<ListLambdaBindData>();
			auto &lambda = func.GetChildren()[1]->Cast<BoundLambdaExpression>();
			if (bind_data.lambda_expr) {
				if (!CollectLambdaCapturesRefChildColumns(lambda, *bind_data.lambda_expr, target_index, out_columns)) {
					return false;
				}
				vector<ColumnIndex> list_needed;
				// On failure, list_needed stays empty so the full list (not its parent struct) is required
				CollectFilterListNeeded(bind_data, std::move(needed), list_needed);
				return CollectRefChildColumns(*func.GetChildren()[0], target_index, std::move(list_needed),
				                              out_columns);
			}
		}
		if (IsListTransform(func) || IsListReduceWithInitial(func)) {
			auto &bind_data = func.BindInfo()->Cast<ListLambdaBindData>();
			auto &lambda = func.GetChildren()[1]->Cast<BoundLambdaExpression>();
			if (bind_data.lambda_expr) {
				if (!CollectLambdaCapturesRefChildColumns(lambda, *bind_data.lambda_expr, target_index, out_columns)) {
					return false;
				}
				if (func.GetChildren().size() == 3 &&
				    !CollectRefChildColumns(*func.GetChildren()[2], target_index, {}, out_columns)) {
					return false;
				}
				vector<ColumnIndex> list_needed;
				// On failure, list_needed stays empty so the full list (not its parent struct) is required
				CollectTransformListNeeded(func, bind_data, std::move(needed), list_needed);
				return CollectRefChildColumns(*func.GetChildren()[0], target_index, std::move(list_needed),
				                              out_columns);
			}
		}
	}
	bool can_prune = true;
	ExpressionIterator::EnumerateChildren(expr, [&](const Expression &child) {
		if (can_prune && !CollectRefChildColumns(child, target_index, {}, out_columns)) {
			can_prune = false;
		}
	});
	return can_prune;
}

void BaseColumnPruner::AddChildColumnBindings(unique_ptr<Expression> &col, vector<ColumnIndex> child_columns) {
	D_ASSERT(!child_columns.empty());
	auto entry = column_references.find(ColRefBinding(col));
	if (entry == column_references.end()) {
		ReferencedColumn column;
		column.bindings.push_back(col);
		column.child_columns = std::move(child_columns);
		column.supports_pushdown_extract = PushdownExtractSupport::DISABLED;
		column_references.emplace(ColRefBinding(col), std::move(column));
	} else {
		auto &column = entry->second;
		column.bindings.push_back(col);
		column.supports_pushdown_extract = PushdownExtractSupport::DISABLED;
		for (auto &child : child_columns) {
			MergeChildColumns(column.child_columns, child);
		}
	}
}

bool BaseColumnPruner::VisitWithChildColumns(unique_ptr<Expression> &expr, vector<ColumnIndex> needed_columns) {
	if (expr->GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
		if (needed_columns.empty()) {
			return false;
		}
		AddChildColumnBindings(expr, std::move(needed_columns));
		return true;
	}
	if (expr->GetExpressionClass() != ExpressionClass::BOUND_FUNCTION) {
		return false;
	}
	auto &func = expr->Cast<BoundFunctionExpression>();
	if (IsStructExtractOnStruct(func)) {
		auto field_idx = func.BindInfo()->Cast<StructExtractBindData>().index;
		return VisitWithChildColumns(func.GetChildrenMutable()[0],
		                             WrapChildColumns(field_idx, std::move(needed_columns)));
	}
	if (!needed_columns.empty() && IsListExtractOnList(func)) {
		if (!VisitWithChildColumns(func.GetChildrenMutable()[0], WrapChildColumns(0, std::move(needed_columns)))) {
			return false;
		}
		VisitExpression(&func.GetChildrenMutable()[1]);
		return true;
	}
	if (!needed_columns.empty() && IsListFilter(func)) {
		auto &bind_data = func.BindInfo()->Cast<ListLambdaBindData>();
		vector<ColumnIndex> list_needed;
		if (!CollectFilterListNeeded(bind_data, std::move(needed_columns), list_needed) ||
		    !VisitWithChildColumns(func.GetChildrenMutable()[0], std::move(list_needed))) {
			return false;
		}
		VisitExpression(&func.GetChildrenMutable()[1]);
		return true;
	}
	if (IsListTransform(func) || IsListReduceWithInitial(func)) {
		auto &bind_data = func.BindInfo()->Cast<ListLambdaBindData>();
		vector<ColumnIndex> list_needed;
		if (!CollectTransformListNeeded(func, bind_data, std::move(needed_columns), list_needed) ||
		    !VisitWithChildColumns(func.GetChildrenMutable()[0], std::move(list_needed))) {
			return false;
		}
		for (idx_t i = 1; i < func.GetChildrenMutable().size(); i++) {
			VisitExpression(&func.GetChildrenMutable()[i]);
		}
		return true;
	}
	return false;
}

void BaseColumnPruner::VisitExpression(unique_ptr<Expression> *expression) {
	//! Check if this is a struct extract wrapped in a cast
	optional_ptr<unique_ptr<Expression>> cast_child;
	if (TryGetCastChild(*expression, cast_child)) {
		if (HandleExtractExpression(cast_child.get(), expression)) {
			// already handled
			return;
		}
	}

	//! Check if this is a struct extract
	if (HandleExtractExpression(expression)) {
		// already handled
		return;
	}
	//! Check if this accesses struct fields inside a list expression (lambda or list_extract)
	if (VisitWithChildColumns(*expression, {})) {
		return;
	}
	// recurse
	LogicalOperatorVisitor::VisitExpression(expression);
}

unique_ptr<Expression> BaseColumnPruner::VisitReplace(BoundColumnRefExpression &expr,
                                                      unique_ptr<Expression> *expr_ptr) {
	// add a reference to the entire column
	AddBinding(*expr_ptr);
	return nullptr;
}

unique_ptr<Expression> BaseColumnPruner::VisitReplace(BoundReferenceExpression &expr,
                                                      unique_ptr<Expression> *expr_ptr) {
	// BoundReferenceExpression should not be used here yet, they only belong in the physical plan
	throw InternalException("BoundReferenceExpression should not be used here yet!");
}

} // namespace duckdb
