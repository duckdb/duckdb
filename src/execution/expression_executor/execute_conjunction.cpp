#include "duckdb/common/vector_operations/vector_operations.hpp"
#include "duckdb/common/bit_utils.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/execution/expression_executor.hpp"
#include "duckdb/logging/logger.hpp"
#include "duckdb/planner/expression/bound_conjunction_expression.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/execution/adaptive_filter.hpp"
#include "duckdb/planner/filter/table_filter_functions.hpp"

#include <random>

namespace duckdb {

struct ConjunctionState : public ExpressionState {
	ConjunctionState(const Expression &expr, ExpressionExecutorState &root, bool can_share_bloom_hashes_p)
	    : ExpressionState(expr, root), can_share_bloom_hashes(can_share_bloom_hashes_p) {
		adaptive_filter = make_uniq<AdaptiveFilter>(expr);
		adaptive_filter->SetLogger(GetContext().GetLoggerPtr());
	}
	const bool can_share_bloom_hashes;
	unique_ptr<AdaptiveFilter> adaptive_filter;
	SelectionVector true_selection;
	SelectionVector false_selection;

	SelectionVector &GetSelection(SelectionVector &selection, idx_t count) {
		if (selection.Capacity() < count) {
			selection.Initialize(NextPowerOfTwo(count));
		}
		return selection;
	}
};

unique_ptr<ExpressionState> ExpressionExecutor::InitializeState(const BoundConjunctionExpression &expr,
                                                                ExpressionExecutorState &root) {
	if (expr.GetChildren().empty()) {
		throw InternalException("Conjunction without children");
	}
	auto result = make_uniq<ConjunctionState>(expr, root, BloomFilterScalarFun::CanShareProbeHashes(expr));
	for (auto &child : expr.GetChildren()) {
		result->AddChild(*child);
	}

	result->Finalize();
	return std::move(result);
}

void ExpressionExecutor::Execute(const BoundConjunctionExpression &expr, ExpressionState *state,
                                 const SelectionVector *sel, idx_t count, Vector &result) {
	// execute the children
	state->intermediate_chunk.Reset();
	for (idx_t i = 0; i < expr.GetChildren().size(); i++) {
		auto &current_result = state->intermediate_chunk.data[i];
		Execute(*expr.GetChildren()[i], state->child_states[i].get(), sel, count, current_result);
		if (i == 0) {
			// move the result
			result.Reference(current_result);
		} else {
			Vector intermediate(LogicalType::BOOLEAN);
			// AND/OR together
			switch (expr.GetExpressionType()) {
			case ExpressionType::CONJUNCTION_AND:
				VectorOperations::And(current_result, result, intermediate);
				break;
			case ExpressionType::CONJUNCTION_OR:
				VectorOperations::Or(current_result, result, intermediate);
				break;
			default:
				throw InternalException("Unknown conjunction type!");
			}
			result.Reference(intermediate);
		}
	}
}

static void EnsureSortedSelection(SelectionVector &selection, idx_t count) {
	for (idx_t i = 1; i < count; i++) {
		if (selection.get_index(i - 1) > selection.get_index(i)) {
			selection.Sort(count);
			return;
		}
	}
}

//! Merges the first "source_count" entries of "source" into the sorted first "target_count" entries of "target"
static void MergeSortedSelection(SelectionVector &target, idx_t target_count, SelectionVector &source,
                                 idx_t source_count) {
	EnsureSortedSelection(source, source_count);
	// merge from the back so the merge can be done in-place
	idx_t target_idx = target_count;
	idx_t source_idx = source_count;
	idx_t result_idx = target_count + source_count;
	while (source_idx > 0) {
		if (target_idx > 0 && target.get_index(target_idx - 1) > source.get_index(source_idx - 1)) {
			target.set_index(--result_idx, target.get_index(--target_idx));
		} else {
			target.set_index(--result_idx, source.get_index(--source_idx));
		}
	}
}

idx_t ExpressionExecutor::Select(const BoundConjunctionExpression &expr, ExpressionState *state_p,
                                 const SelectionVector *sel, idx_t count, SelectionVector *true_sel,
                                 SelectionVector *false_sel) {
	auto &state = state_p->Cast<ConjunctionState>();

	if (expr.GetExpressionType() == ExpressionType::CONJUNCTION_AND) {
		// get runtime statistics
		auto filter_state = state.adaptive_filter->BeginFilter();
		const auto &permutation = state.adaptive_filter->GetPermutation();
		const SelectionVector *current_sel = sel;
		idx_t current_count = count;
		idx_t false_count = 0;

		optional_ptr<SelectionVector> temp_true, temp_false;
		if (false_sel) {
			temp_false = state.GetSelection(state.false_selection, count);
		}
		if (!true_sel) {
			temp_true = state.GetSelection(state.true_selection, count);
			true_sel = temp_true.get();
		}
		for (idx_t i = 0; i < expr.GetChildren().size(); i++) {
			idx_t tcount = Select(*expr.GetChildren()[permutation[i]], state.child_states[permutation[i]].get(),
			                      current_sel, current_count, true_sel, temp_false.get());
			idx_t fcount = current_count - tcount;
			if (fcount > 0 && false_sel) {
				// move failing tuples into the false_sel
				// tuples passed, move them into the actual result vector
				for (idx_t i = 0; i < fcount; i++) {
					false_sel->set_index(false_count++, temp_false->get_index(i));
				}
			}
			current_count = tcount;
			if (current_count == 0) {
				break;
			}
			if (current_count < count) {
				// tuples were filtered out: move on to using the true_sel to only evaluate passing tuples in subsequent
				// iterations
				current_sel = true_sel;
			}
		}
		// adapt runtime statistics
		state.adaptive_filter->EndFilter(filter_state);
		return current_count;
	} else {
		// get runtime statistics
		auto filter_state = state.adaptive_filter->BeginFilter();
		const auto &permutation = state.adaptive_filter->GetPermutation();

		if (state.can_share_bloom_hashes && true_sel && (sel || count == chunk->size())) {
			auto &first = state.child_states[permutation[0]]->Cast<ExecuteFunctionState>();
			auto &second = state.child_states[permutation[1]]->Cast<ExecuteFunctionState>();
			auto &keys = first.intermediate_chunk;
			keys.Reset();
			const auto &children = first.expr.Cast<BoundFunctionExpression>().GetChildren();
			for (idx_t i = 0; i < children.size(); i++) {
				Execute(*children[i], first.child_states[i].get(), sel, count, keys.data[i]);
			}
			keys.CheckCardinality(count);
			auto matches = BloomFilterScalarFun::TrySelectDisjunction(keys, first, second, sel, *true_sel, false_sel);
			if (matches.IsValid()) {
				if (sel) {
					EnsureSortedSelection(*true_sel, matches.GetIndex());
				}
				state.adaptive_filter->EndFilter(filter_state);
				return matches.GetIndex();
			}
		}

		const SelectionVector *current_sel = sel;
		idx_t current_count = count;
		idx_t result_count = 0;

		optional_ptr<SelectionVector> temp_true, temp_false;
		if (true_sel) {
			temp_true = state.GetSelection(state.true_selection, count);
		}
		if (!false_sel) {
			temp_false = state.GetSelection(state.false_selection, count);
			false_sel = temp_false.get();
		}
		for (idx_t i = 0; i < expr.GetChildren().size(); i++) {
			idx_t tcount = Select(*expr.GetChildren()[permutation[i]], state.child_states[permutation[i]].get(),
			                      current_sel, current_count, temp_true.get(), false_sel);
			if (tcount > 0) {
				if (true_sel) {
					// tuples passed, merge them into the sorted result vector
					MergeSortedSelection(*true_sel, result_count, *temp_true, tcount);
					result_count += tcount;
				}
				// now move on to check only the non-passing tuples
				current_count -= tcount;
				current_sel = false_sel;
			}
		}

		// adapt runtime statistics
		state.adaptive_filter->EndFilter(filter_state);
		return result_count;
	}
}

} // namespace duckdb
