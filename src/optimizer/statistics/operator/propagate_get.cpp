#include "duckdb/function/table_function_input.hpp"
#include "duckdb/function/scalar_function_input.hpp"
#include "duckdb/common/helper.hpp"
#include "duckdb/common/reference_map.hpp"
#include "duckdb/optimizer/statistics_propagator.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_cast_expression.hpp"
#include "duckdb/planner/expression/expression_barrier.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/planner/expression/bound_conjunction_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/expression/bound_operator_expression.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/table_filter.hpp"
#include "duckdb/function/scalar/generic_common.hpp"
#include "duckdb/function/scalar/generic_functions.hpp"
#include "duckdb/main/settings/debug.hpp"
#include "duckdb/function/table_function_input.hpp"

namespace duckdb {

void StatisticsPropagator::UpdateFilterStatistics(BaseStatistics &input, const TableFilter &filter) {
	auto &expr_filter = ExpressionFilter::GetExpressionFilter(filter, "StatisticsPropagator::UpdateFilterStatistics");
	UpdateExpressionFilterStatistics(input, *expr_filter.expr);
}

void StatisticsPropagator::UpdateExpressionFilterStatistics(BaseStatistics &input, const Expression &expr) {
	switch (expr.GetExpressionClass()) {
	case ExpressionClass::BOUND_FUNCTION: {
		if (!BoundComparisonExpression::IsComparison(expr)) {
			break;
		}
		ExpressionType compare_type;
		auto constant =
		    ExpressionFilter::TryGetColumnConstantComparison(expr.Cast<BoundFunctionExpression>(), compare_type);
		if (!constant) {
			break;
		}
		auto is_compare_distinct = compare_type == ExpressionType::COMPARE_DISTINCT_FROM ||
		                           compare_type == ExpressionType::COMPARE_NOT_DISTINCT_FROM;
		if (constant->GetValue().type().InternalType() == input.GetType().InternalType()) {
			UpdateFilterStatistics(input, compare_type, constant->GetValue());
		} else if (!is_compare_distinct) {
			input.Set(StatsInfo::CANNOT_HAVE_NULL_VALUES);
		}
		break;
	}
	case ExpressionClass::BOUND_CONJUNCTION: {
		auto &conj = expr.Cast<BoundConjunctionExpression>();
		if (conj.GetExpressionType() == ExpressionType::CONJUNCTION_AND) {
			for (auto &child : conj.GetChildren()) {
				UpdateExpressionFilterStatistics(input, *child);
			}
		}
		break;
	}
	case ExpressionClass::BOUND_OPERATOR: {
		auto &op = expr.Cast<BoundOperatorExpression>();
		if (expr.GetExpressionType() == ExpressionType::OPERATOR_IS_NOT_NULL && !op.GetChildren().empty() &&
		    ExpressionFilter::IsSimpleFilterColumnRef(*op.GetChildren()[0])) {
			input.Set(StatsInfo::CANNOT_HAVE_NULL_VALUES);
		}
		break;
	}
	default:
		break;
	}
}

//! Whether all arguments are the filter column or non-NULL constants, with at least one being the column
static bool ArgumentsAreColumnOrConstant(const vector<unique_ptr<Expression>> &children, idx_t start_idx) {
	bool has_column = false;
	for (idx_t child_idx = start_idx; child_idx < children.size(); child_idx++) {
		auto &child = *children[child_idx];
		if (child.GetExpressionType() == ExpressionType::BOUND_REF) {
			has_column = true;
		} else if (child.GetExpressionType() != ExpressionType::VALUE_CONSTANT ||
		           child.Cast<BoundConstantExpression>().GetValue().IsNull()) {
			// e.g. CASE or COALESCE can be NULL independently of the column
			return false;
		}
	}
	return has_column;
}

//! Whether a filter expression is NULL exactly when the filter column is NULL
static bool IsNullOnlyForNullColumn(Expression &expr) {
	switch (expr.GetExpressionClass()) {
	case ExpressionClass::BOUND_REF:
		return true;
	case ExpressionClass::BOUND_FUNCTION: {
		auto &func = expr.Cast<BoundFunctionExpression>();
		if (ConstantOrNull::IsConstantOrNull(func, Value::BOOLEAN(true))) {
			return ArgumentsAreColumnOrConstant(func.GetChildren(), 1);
		}
		if (func.Function().GetNullHandling() != FunctionNullHandling::DEFAULT_NULL_HANDLING) {
			return false;
		}
		return ArgumentsAreColumnOrConstant(func.GetChildren(), 0);
	}
	case ExpressionClass::BOUND_OPERATOR: {
		auto &op = expr.Cast<BoundOperatorExpression>();
		if (op.GetExpressionType() == ExpressionType::OPERATOR_NOT && op.GetChildren().size() == 1) {
			return IsNullOnlyForNullColumn(*op.GetChildren()[0]);
		}
		if (op.GetExpressionType() == ExpressionType::COMPARE_IN) {
			return op.GetChildren()[0]->GetExpressionType() == ExpressionType::BOUND_REF &&
			       ArgumentsAreColumnOrConstant(op.GetChildren(), 0);
		}
		return false;
	}
	case ExpressionClass::BOUND_CONJUNCTION: {
		for (auto &child : expr.Cast<BoundConjunctionExpression>().GetChildren()) {
			if (!IsNullOnlyForNullColumn(*child)) {
				return false;
			}
		}
		return true;
	}
	default:
		return false;
	}
}

unique_ptr<BaseStatistics> StatisticsPropagator::GetColumnStatistics(ClientContext &context, LogicalGet &get,
                                                                     const ColumnIndex &column_index) {
	if (get.function.statistics_extended) {
		TableFunctionGetStatisticsInput input(get.bind_data.get(), column_index);
		return get.function.statistics_extended(context, input);
	}
	if (get.function.statistics) {
		return get.function.statistics(context, get.bind_data.get(), column_index.GetPrimaryIndex());
	}
	return nullptr;
}

static FilterPropagateResult
CheckOptionalFilterStatistics(ClientContext &context, const Expression &expression,
                              optional_ptr<const BaseStatistics> unary_stats,
                              const vector<optional_ptr<const BaseStatistics>> &input_stats) {
	// A redundant pruning hint may be removed; pruning evidence alone never proves row truth.
	if (ExpressionFilter::IsPruningOnlyExpression(expression)) {
		auto truth = unary_stats ? ExpressionFilter::CheckExpressionStatistics(context, expression, *unary_stats)
		                         : ExpressionFilter::CheckExpressionStatistics(context, expression, input_stats);
		if (truth == FilterPropagateResult::FILTER_ALWAYS_TRUE) {
			return truth;
		}
	}
	return FilterPropagateResult::NO_PRUNING_POSSIBLE;
}

static bool SameScanInputs(array_ptr<const ProjectionIndex> columns, const ExpressionFilter &bound) {
	if (columns.size() != bound.GetColumnIndexes().size()) {
		return false;
	}
	for (idx_t i = 0; i < columns.size(); i++) {
		if (columns[i] != bound.GetColumnIndexes()[i]) {
			return false;
		}
	}
	return true;
}

static unique_ptr<ExpressionFilter> TryRewriteScanFilter(ClientContext &context, LogicalGet &get,
                                                         const ExpressionFilter &filter,
                                                         array_ptr<const ProjectionIndex> columns,
                                                         unique_ptr<Expression> logical,
                                                         bool whole_table_proof = false) {
	auto bound = get.BindPushdownExpression(context, *logical);
	if (bound && filter.CanReorder() && !bound->CanReorder()) {
		// Other replacements in this batch may rely on this program remaining reorderable.
		return nullptr;
	}
	if (bound && (columns.size() == 1 || bound->GetColumnIndexes().size() == 1) && !SameScanInputs(columns, *bound)) {
		// Check the accepted replacement and untouched siblings: the rewrite can discharge its own error.
		// Unary placement follows column order; mapped replacements retain their predicate position.
		bool can_reorder = bound->CanReorder();
		get.table_filters.VisitFilters([&](const TableFilter &entry, array_ptr<const ProjectionIndex>) {
			if (!whole_table_proof || &entry != &filter) {
				can_reorder &= entry.Cast<ExpressionFilter>().CanReorder();
			}
		});
		if (!can_reorder) {
			return nullptr;
		}
	}
	return bound;
}

using scan_filter_replacements_t = reference_map_t<const ExpressionFilter, unique_ptr<ExpressionFilter>>;

static void StageScanFilterReplacement(const ExpressionFilter &filter, unique_ptr<ExpressionFilter> bound,
                                       scan_filter_replacements_t &bindings) {
	if (bound) {
		bindings.emplace(filter, std::move(bound));
	}
}

void StatisticsPropagator::UpdateScanFilterStatistics(const Expression &condition) {
	if (condition.GetExpressionType() == ExpressionType::CONJUNCTION_AND) {
		for (const auto &child : condition.Cast<BoundConjunctionExpression>().GetChildren()) {
			UpdateScanFilterStatistics(*child);
		}
		return;
	}
	UpdateFilterStatistics(condition);
}

static bool MatchesScanExpression(const Expression &logical, const Expression &scan, const LogicalGet &get,
                                  array_ptr<const ProjectionIndex> columns);

static bool MatchesScanChildren(const vector<unique_ptr<Expression>> &logical_children,
                                const vector<unique_ptr<Expression>> &scan_children, const LogicalGet &get,
                                array_ptr<const ProjectionIndex> columns) {
	if (logical_children.size() != scan_children.size()) {
		return false;
	}
	for (idx_t i = 0; i < scan_children.size(); i++) {
		if (!MatchesScanExpression(*logical_children[i], *scan_children[i], get, columns)) {
			return false;
		}
	}
	return true;
}

//! Check whether a logical expression matches a scan expression without copying or rebinding
static bool MatchesScanExpression(const Expression &logical, const Expression &scan, const LogicalGet &get,
                                  array_ptr<const ProjectionIndex> columns) {
	if (scan.GetExpressionClass() == ExpressionClass::BOUND_REF) {
		if (logical.GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF ||
		    logical.GetReturnType() != scan.GetReturnType()) {
			return false;
		}
		auto &ref = scan.Cast<BoundReferenceExpression>();
		auto &colref = logical.Cast<BoundColumnRefExpression>();
		return ref.Index() < columns.size() && colref.Depth() == 0 &&
		       colref.Binding() == ColumnBinding(get.table_index, columns[ref.Index()]);
	}
	if (logical.GetExpressionClass() != scan.GetExpressionClass() ||
	    logical.GetExpressionType() != scan.GetExpressionType() || logical.GetReturnType() != scan.GetReturnType()) {
		return false;
	}
	switch (scan.GetExpressionClass()) {
	case ExpressionClass::BOUND_CONSTANT:
	case ExpressionClass::BOUND_PARAMETER:
		return logical.Equals(scan);
	case ExpressionClass::BOUND_FUNCTION: {
		auto &lfunc = logical.Cast<BoundFunctionExpression>();
		auto &sfunc = scan.Cast<BoundFunctionExpression>();
		return lfunc.Function() == sfunc.Function() &&
		       FunctionData::Equals(lfunc.BindInfo().get(), sfunc.BindInfo().get()) &&
		       MatchesScanChildren(lfunc.GetChildren(), sfunc.GetChildren(), get, columns);
	}
	case ExpressionClass::BOUND_OPERATOR:
		return MatchesScanChildren(logical.Cast<BoundOperatorExpression>().GetChildren(),
		                           scan.Cast<BoundOperatorExpression>().GetChildren(), get, columns);
	case ExpressionClass::BOUND_CONJUNCTION:
		return MatchesScanChildren(logical.Cast<BoundConjunctionExpression>().GetChildren(),
		                           scan.Cast<BoundConjunctionExpression>().GetChildren(), get, columns);
	default:
		return false;
	}
}

FilterPropagateResult StatisticsPropagator::PropagateTableFilter(LogicalGet &get, const ExpressionFilter &filter,
                                                                 array_ptr<const ProjectionIndex> columns,
                                                                 unique_ptr<ExpressionFilter> &replacement) {
	vector<optional_ptr<const BaseStatistics>> input_stats;
	optional_ptr<BaseStatistics> unary_stats;
	if (columns.size() == 1) {
		auto entry = statistics_map.find(ColumnBinding(get.table_index, columns[0]));
		if (entry != statistics_map.end()) {
			unary_stats = entry->second.get();
		}
		if (!unary_stats) {
			input_stats.push_back(nullptr);
		}
	} else {
		input_stats.reserve(columns.size());
		for (auto column : columns) {
			auto entry = statistics_map.find(ColumnBinding(get.table_index, column));
			input_stats.push_back(entry == statistics_map.end() ? nullptr : entry->second.get());
		}
	}
	if (ExpressionFilter::IsOptionalExpression(*filter.expr)) {
		return CheckOptionalFilterStatistics(context, *filter.expr, unary_stats.get(), input_stats);
	}
	auto logical = filter.ToExpression(get, columns);
	if (logical->CanThrow()) {
		// Providers may evaluate this predicate before its siblings. Keep its internal exception guards intact.
		UpdateScanFilterStatistics(*logical);
		return FilterPropagateResult::NO_PRUNING_POSSIBLE;
	}
	// Group-pruning evidence from optional hints does not establish the truth of a row condition.
	auto prune_result = unary_stats ? ExpressionFilter::CheckRowStatistics(context, *filter.expr, *unary_stats)
	                                : ExpressionFilter::CheckRowStatistics(context, *filter.expr, input_stats);
	auto propagated = HandleFilter(logical);
	if (propagated != FilterPropagateResult::NO_PRUNING_POSSIBLE) {
		prune_result = propagated;
	} else if (logical->GetExpressionType() == ExpressionType::CONJUNCTION_AND) {
		// HandleFilter updates individual predicates; installed scan conjunctions also narrow their inputs.
		UpdateScanFilterStatistics(*logical);
	}
	if (unary_stats) {
		UpdateExpressionFilterStatistics(*unary_stats, *filter.expr);
	}
	if (ExpressionFilter::IsPruningOnlyExpression(*logical)) {
		// Simplifying required conjuncts can leave a useful hint. Retain its declared input layout.
		auto rewritten = ExpressionFilter::ToScanExpression(std::move(logical), get, columns);
		auto truth = CheckOptionalFilterStatistics(context, *rewritten, unary_stats.get(), input_stats);
		if (truth != FilterPropagateResult::FILTER_ALWAYS_TRUE && !rewritten->Equals(*filter.expr)) {
			vector<ProjectionIndex> retained_columns;
			for (auto column : columns) {
				retained_columns.push_back(column);
			}
			replacement = make_uniq<ExpressionFilter>(std::move(rewritten), std::move(retained_columns));
		}
		return truth;
	}
	if (prune_result == FilterPropagateResult::FILTER_ALWAYS_TRUE ||
	    prune_result == FilterPropagateResult::FILTER_ALWAYS_FALSE ||
	    prune_result == FilterPropagateResult::FILTER_FALSE_OR_NULL) {
		return prune_result;
	}
	if (prune_result == FilterPropagateResult::FILTER_TRUE_OR_NULL && columns.size() == 1 &&
	    get.GetExpressionColumn(*logical) == columns[0]) {
		auto rewritten = ExpressionFilter::ToScanExpression(logical->Copy(), get, columns);
		if (IsNullOnlyForNullColumn(*rewritten)) {
			replacement = make_uniq<ExpressionFilter>(
			    ExpressionFilter::CreateNullCheckExpression(
			        make_uniq<BoundReferenceExpression>(get.GetColumnType(get.GetColumnIndex(columns[0])), 0ULL),
			        ExpressionType::OPERATOR_IS_NOT_NULL),
			    vector<ProjectionIndex> {columns[0]});
		}
	}
	if (!replacement && !MatchesScanExpression(*logical, *filter.expr, get, columns) &&
	    !logical->Equals(*filter.ToExpression(get, columns))) {
		replacement = TryRewriteScanFilter(context, get, filter, columns, std::move(logical));
	}
	return prune_result;
}

// Verification statistics belong to ordered occurrences, but are deliberately excluded from this comparison.
static bool HasSameExpressionOccurrences(const Expression &left, const Expression &right) {
	if (!left.Equals(right) || !left.GetReturnType().EqualsIncludingCollation(right.GetReturnType())) {
		return false;
	}
	if (left.GetExpressionClass() == ExpressionClass::BOUND_FUNCTION &&
	    left.Cast<BoundFunctionExpression>().Function().GetDefinition() !=
	        right.Cast<BoundFunctionExpression>().Function().GetDefinition()) {
		return false;
	}
	// Conjunction equality is unordered, while verification annotations belong to individual occurrences.
	vector<reference<const Expression>> children;
	ExpressionIterator::EnumerateChildren(left, [&](const Expression &child) { children.emplace_back(child); });
	idx_t index = 0;
	bool equal = true;
	ExpressionIterator::EnumerateChildren(right, [&](const Expression &child) {
		equal = equal && index < children.size() && HasSameExpressionOccurrences(children[index], child);
		index++;
	});
	return equal && index == children.size();
}

unique_ptr<BaseStatistics> StatisticsPropagator::TryGetSafeValueStatistics(const Expression &expression,
                                                                           unique_ptr<Expression> &specialized) {
	specialized.reset();
	if (!expression.IsConsistent() || ExpressionBarrier::Contains(expression)) {
		return nullptr;
	}
	if (!expression.CanThrow()) {
		auto scratch = expression.Copy();
		return PropagateExpression(scratch);
	}
	if (expression.GetExpressionClass() != ExpressionClass::BOUND_FUNCTION || BoundCastExpression::IsCast(expression) ||
	    BoundComparisonExpression::IsComparison(expression)) {
		return nullptr;
	}
	const auto &function = expression.Cast<BoundFunctionExpression>();
	if (!function.Function().HasStatisticsCallback() || function.Function().HasBindLambdaCallback()) {
		return nullptr;
	}
	vector<BaseStatistics> inputs;
	vector<unique_ptr<Expression>> specialized_children(function.GetChildren().size());
	idx_t child_index = 0;
	for (const auto &child : function.GetChildren()) {
		auto stats = TryGetSafeValueStatistics(*child, specialized_children[child_index++]);
		if (!stats) {
			return nullptr;
		}
		inputs.push_back(std::move(*stats));
	}
	auto scratch = expression.Copy();
	optional_ptr<Expression> original = scratch.get();
	auto &copy = scratch->Cast<BoundFunctionExpression>();
	FunctionStatisticsInput input(copy, copy.BindInfoMutable(), inputs, &scratch);
	auto result = function.Function().GetStatisticsCallback()(context, input);
	// A replacement's error mode says nothing about evaluating the original operation.
	if (scratch.get() != original.get() || scratch->GetExpressionClass() != ExpressionClass::BOUND_FUNCTION ||
	    scratch->GetReturnType() != expression.GetReturnType()) {
		return nullptr;
	}
	auto &safe_function = scratch->Cast<BoundFunctionExpression>();
	if (!result || safe_function.Function().GetDefinition() != function.Function().GetDefinition() ||
	    safe_function.Function().GetErrorMode() != FunctionErrors::CANNOT_ERROR ||
	    safe_function.GetChildren().size() != function.GetChildren().size()) {
		return nullptr;
	}
	for (idx_t i = 0; i < function.GetChildren().size(); i++) {
		if (!HasSameExpressionOccurrences(*function.GetChildren()[i], *safe_function.GetChildren()[i])) {
			return nullptr;
		}
	}
	for (idx_t i = 0; i < specialized_children.size(); i++) {
		safe_function.GetChildrenMutable()[i] =
		    specialized_children[i] ? std::move(specialized_children[i]) : function.GetChildren()[i]->Copy();
	}
	if (scratch->CanThrow() || !scratch->IsConsistent() || ExpressionBarrier::Contains(*scratch) ||
	    !scratch->GetReturnType().EqualsIncludingCollation(expression.GetReturnType())) {
		return nullptr;
	}
	specialized = std::move(scratch);
	return result;
}

StatisticsPropagator::ScanFilterAnalysis
StatisticsPropagator::PropagateWholeScanPredicate(LogicalGet &get, const ExpressionFilter &filter,
                                                  array_ptr<const ProjectionIndex> columns,
                                                  unique_ptr<Expression> logical) {
	// Reuse ordinary expression propagation on whole-table inputs. In particular, a NULL check may
	// fold even when its child can throw. Narrower statistics cannot justify this rewrite.
	ScanFilterAnalysis propagated;
	propagated.can_skip_evaluation = false;
	PropagateExpression(logical);
	propagated.truth = ClassifyFilter(*logical);
	if (propagated.truth == FilterPropagateResult::FILTER_ALWAYS_TRUE ||
	    propagated.truth == FilterPropagateResult::FILTER_ALWAYS_FALSE ||
	    propagated.truth == FilterPropagateResult::FILTER_FALSE_OR_NULL) {
		propagated.can_skip_evaluation = true;
		return propagated;
	}
	// Rebind only when inverse binding can recover the original dense slots.
	auto original = filter.ToExpression(get, columns);
	unordered_set<ProjectionIndex> unique_columns;
	for (auto column : columns) {
		unique_columns.insert(column);
	}
	if (unique_columns.size() != columns.size() || logical->Equals(*original)) {
		return propagated;
	}
	// Preserve the execution callbacks of surviving nodes. Derive each literal fold against the
	// original statistics, independently of any surrounding callback's mutations.
	bool changed = false;
	auto folded = ExpressionIterator::PreorderReplace(
	    std::move(original), [&](const Expression &expression) -> unique_ptr<Expression> {
		    if (!expression.CanThrow()) {
			    return nullptr;
		    }
		    auto scalar = expression.Copy();
		    PropagateExpression(scalar);
		    if (scalar->GetExpressionClass() == ExpressionClass::BOUND_CONSTANT &&
		        scalar->GetReturnType().EqualsIncludingCollation(expression.GetReturnType())) {
			    changed = true;
			    return scalar;
		    }
		    return nullptr;
	    });
	if (changed) {
		propagated.specialization = TryRewriteScanFilter(context, get, filter, columns, std::move(folded), true);
		propagated.can_skip_evaluation = propagated.specialization && IsRemovable(*propagated.specialization->expr);
	}
	return propagated;
}

StatisticsPropagator::ScanFilterAnalysis
StatisticsPropagator::AnalyzeScanFilter(LogicalGet &get, const ExpressionFilter &filter,
                                        array_ptr<const ProjectionIndex> columns) {
	ScanFilterAnalysis result;
	if (ExpressionFilter::IsPruningOnlyExpression(*filter.expr) || !filter.expr->CanThrow()) {
		return result;
	}
	// Scratch folds are not installed removals. The caller records actual filter removal after analysis.
	struct RestoreRemovedExpressions {
		explicit RestoreRemovedExpressions(bool &removed_p) : removed(removed_p), previous(removed_p) {
		}
		~RestoreRemovedExpressions() {
			removed = previous;
		}
		bool &removed;
		const bool previous;
	} restore_removed(removed_expressions);
	result.can_skip_evaluation = false;
	if (ExpressionFilter::IsOptionalExpression(*filter.expr)) {
		return result;
	}
	auto logical = filter.ToExpression(get, columns);
	if (!logical->IsConsistent() || ExpressionBarrier::Contains(*logical)) {
		return result;
	}
	// An explicit pruning callback proves whether this predicate can match on these whole-table inputs.
	// Its proof can discharge the root operation, but never a throwing argument or another scan filter.
	if (logical->GetExpressionClass() == ExpressionClass::BOUND_FUNCTION && !logical->HasParameter() &&
	    !BoundComparisonExpression::IsComparison(*logical) &&
	    logical->GetExpressionType() != ExpressionType::COMPARE_BETWEEN &&
	    !ExpressionFilter::ContainsInternalTableFilterFunction(*logical)) {
		const auto &function = logical->Cast<BoundFunctionExpression>();
		bool safe_arguments = true;
		for (const auto &child : function.GetChildren()) {
			safe_arguments &= !child->CanThrow();
		}
		if (safe_arguments && function.Function().HasFilterPruneCallback()) {
			vector<optional_ptr<const BaseStatistics>> input_stats;
			for (auto column : columns) {
				auto entry = statistics_map.find(ColumnBinding(get.table_index, column));
				input_stats.push_back(entry == statistics_map.end() ? nullptr : entry->second.get());
			}
			auto truth = ExpressionFilter::CheckRowStatistics(context, *filter.expr, input_stats);
			if (truth == FilterPropagateResult::FILTER_ALWAYS_TRUE ||
			    truth == FilterPropagateResult::FILTER_ALWAYS_FALSE ||
			    truth == FilterPropagateResult::FILTER_FALSE_OR_NULL) {
				result.truth = truth;
				result.can_skip_evaluation = true;
				return result;
			}
		}
	}
	if (!BoundComparisonExpression::IsComparison(*logical)) {
		return PropagateWholeScanPredicate(get, filter, columns, std::move(logical));
	}
	auto &comparison = logical->Cast<BoundFunctionExpression>();
	if (comparison.Function().GetErrorMode() != FunctionErrors::CANNOT_ERROR) {
		return PropagateWholeScanPredicate(get, filter, columns, std::move(logical));
	}
	unique_ptr<Expression> specialized_left, specialized_right;
	auto left = TryGetSafeValueStatistics(BoundComparisonExpression::Left(comparison), specialized_left);
	auto right = TryGetSafeValueStatistics(BoundComparisonExpression::Right(comparison), specialized_right);
	if (!left || !right) {
		return PropagateWholeScanPredicate(get, filter, columns, std::move(logical));
	}
	result.can_skip_evaluation = true;
	result.truth = PropagateComparison(*left, *right, comparison.GetExpressionType());
	if (result.truth == FilterPropagateResult::FILTER_ALWAYS_TRUE ||
	    result.truth == FilterPropagateResult::FILTER_ALWAYS_FALSE ||
	    result.truth == FilterPropagateResult::FILTER_FALSE_OR_NULL) {
		return result;
	}
	// Inverse binding must preserve the original dense slots, including supplied duplicate declarations.
	unordered_set<ProjectionIndex> unique_columns;
	for (auto column : columns) {
		if (!unique_columns.insert(column).second) {
			return result;
		}
	}
	if (specialized_left) {
		comparison.GetChildrenMutable()[0] = std::move(specialized_left);
	}
	if (specialized_right) {
		comparison.GetChildrenMutable()[1] = std::move(specialized_right);
	}
	result.specialization = TryRewriteScanFilter(context, get, filter, columns, std::move(logical), true);
	return result;
}

bool StatisticsPropagator::PruneSafeScanFilters(LogicalGet &get, bool &can_skip_evaluation) {
	bool impossible = false;
	can_skip_evaluation = true;
	scan_filter_replacements_t specializations;
	scan_filter_replacements_t bindings;
	// Discharge checked arithmetic before sibling filters narrow the input domain.
	get.table_filters.RetainFilters([&](const ExpressionFilter &filter, array_ptr<const ProjectionIndex> columns) {
		auto analysis = AnalyzeScanFilter(get, filter, columns);
		can_skip_evaluation &= analysis.can_skip_evaluation;
		if (analysis.truth == FilterPropagateResult::FILTER_ALWAYS_TRUE) {
			removed_expressions = true;
			return false;
		}
		impossible |= analysis.truth == FilterPropagateResult::FILTER_ALWAYS_FALSE ||
		              analysis.truth == FilterPropagateResult::FILTER_FALSE_OR_NULL;
		if (analysis.specialization) {
			if (!analysis.can_skip_evaluation) {
				// Whole-table folds preserve the remaining effects of this filter.
				StageScanFilterReplacement(filter, std::move(analysis.specialization), bindings);
			} else if (!impossible) {
				specializations.emplace(filter, std::move(analysis.specialization));
			}
		}
		return true;
	});
	// Specialization also enables group pruning, which must not hide a required sibling's error.
	if (can_skip_evaluation && !impossible) {
		for (auto &entry : specializations) {
			bindings.emplace(entry.first, std::move(entry.second));
		}
	}
	get.table_filters.ReplaceFilters(bindings);
	return impossible && can_skip_evaluation;
}

bool StatisticsPropagator::AttachScanFilterVerification(LogicalGet &get) {
	bool installed_rewrite = false;
	scan_filter_replacements_t bindings;
	get.table_filters.VisitFilters([&](const TableFilter &entry, array_ptr<const ProjectionIndex> columns) {
		const auto &filter = entry.Cast<ExpressionFilter>();
		if (ExpressionFilter::IsOptionalExpression(*filter.expr)) {
			return;
		}
		auto logical = filter.ToExpression(get, columns);
		PropagateExpression(logical);
		if (HasSameExpressionOccurrences(*logical, *filter.ToExpression(get, columns))) {
			auto annotated = ExpressionFilter::ToScanExpression(std::move(logical), get, columns);
			auto verified = filter.expr->Copy();
			ExpressionFilter::CopyVerificationStats(*annotated, *verified);
			vector<ProjectionIndex> retained_columns;
			for (auto column : columns) {
				retained_columns.push_back(column);
			}
			StageScanFilterReplacement(
			    filter, make_uniq<ExpressionFilter>(std::move(verified), std::move(retained_columns)), bindings);
			return;
		}
		if (!filter.expr->CanThrow()) {
			auto replacement = TryRewriteScanFilter(context, get, filter, columns, std::move(logical));
			installed_rewrite |= replacement && (!SameScanInputs(columns, *replacement) ||
			                                     !HasSameExpressionOccurrences(*replacement->expr, *filter.expr));
			StageScanFilterReplacement(filter, std::move(replacement), bindings);
		}
	});
	get.table_filters.ReplaceFilters(bindings);
	return installed_rewrite;
}

unique_ptr<NodeStatistics> StatisticsPropagator::PropagateStatistics(LogicalGet &get,
                                                                     unique_ptr<LogicalOperator> &node_ptr) {
	node_stats = get.function.cardinality ? get.function.cardinality(context, get.bind_data.get()) : nullptr;
	const bool verify_stats = get.table_filters.HasFilters() && Settings::Get<DebugVerifyStatsSetting>(context);
	column_binding_map_t<unique_ptr<BaseStatistics>> input_statistics;
	for (idx_t i = 0; i < get.GetColumnIds().size(); i++) {
		auto &column = get.GetColumnIndex(ProjectionIndex(i));
		const ColumnBinding binding(get.table_index, ProjectionIndex(i));
		auto stats = GetColumnStatistics(context, get, column);
		if (stats && stats->GetType() == get.GetColumnType(column)) {
			statistics_map.emplace(binding, std::move(stats));
		}
		if (verify_stats) {
			auto entry = statistics_map.find(binding);
			if (entry != statistics_map.end() && entry->second) {
				input_statistics.emplace(binding, entry->second->ToUnique());
			}
		}
	}
	if (!get.table_filters.HasFilters()) {
		return std::move(node_stats);
	}
	get.table_filters.Verify(get);
	VerificationStatsGuard narrowing_guard(attach_verification_stats);
	bool can_skip_evaluation;
	bool impossible = PruneSafeScanFilters(get, can_skip_evaluation);
	scan_filter_replacements_t bindings;
	get.table_filters.RetainFilters([&](const ExpressionFilter &filter, array_ptr<const ProjectionIndex> columns) {
		if (impossible) {
			return true;
		}
		unique_ptr<ExpressionFilter> bound;
		auto result = PropagateTableFilter(get, filter, columns, bound);
		if (result == FilterPropagateResult::FILTER_ALWAYS_TRUE) {
			removed_expressions = true;
			return false;
		}
		StageScanFilterReplacement(filter, std::move(bound), bindings);
		impossible = can_skip_evaluation && (result == FilterPropagateResult::FILTER_ALWAYS_FALSE ||
		                                     result == FilterPropagateResult::FILTER_FALSE_OR_NULL);
		return true;
	});
	get.table_filters.ReplaceFilters(bindings);
	if (impossible) {
		ReplaceWithEmptyResult(node_ptr);
		return make_uniq<NodeStatistics>(0U, 0U);
	}
	if (verify_stats) {
		// Only installed verification rewrites can require another unused-column pass; scratch folds cannot.
		StatisticsPropagator verifier(optimizer, node_ptr, mode);
		verifier.statistics_map = std::move(input_statistics);
		verifier.attach_verification_stats = narrowing_guard.previous;
		removed_expressions |= verifier.AttachScanFilterVerification(get);
	}
	return std::move(node_stats);
}

} // namespace duckdb
