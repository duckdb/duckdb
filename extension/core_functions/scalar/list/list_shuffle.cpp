#include "core_functions/scalar/list_functions.hpp"
#include "duckdb/common/limits.hpp"
#include "duckdb/common/random_engine.hpp"
#include "duckdb/common/vector/list_vector.hpp"
#include "duckdb/common/types/data_chunk.hpp"
#include "duckdb/execution/expression_executor.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/storage/statistics/list_stats.hpp"

namespace duckdb {

namespace {

struct ListShuffleLocalState : public FunctionLocalState {
	explicit ListShuffleLocalState(uint64_t seed) : random_engine(0) {
		random_engine.SetSeed(seed);
	}

	RandomEngine random_engine;
};

unique_ptr<FunctionLocalState> ListShuffleInitLocalState(ExpressionState &state, const BoundFunctionExpression &expr,
                                                         optional_ptr<const FunctionData> bind_data) {
	auto &random_engine = RandomEngine::Get(state.GetClientContext());
	lock_guard<mutex> guard(random_engine.lock);
	return make_uniq<ListShuffleLocalState>(random_engine.NextSeed());
}

void ListShuffleFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	D_ASSERT(args.ColumnCount() == 1);
	auto &lstate = ExecuteFunctionState::GetFunctionState(state)->Cast<ListShuffleLocalState>();
	auto &random_engine = lstate.random_engine;
	auto generator = [&]() {
		return random_engine.NextRandomInteger();
	};

	const auto &list = args.data[0];
	const auto count = args.size();
	auto lists = list.Values<list_entry_t>();

	idx_t child_count = 0;
	for (auto entry : lists) {
		if (entry.IsValid()) {
			child_count += entry.GetValue().length;
		}
	}

	// shuffle a selection vector over the child instead of the values themselves
	SelectionVector sel(child_count);
	auto writer = FlatVector::Writer<list_entry_t>(result, count);
	idx_t offset = 0;
	for (auto entry : lists) {
		if (!entry.IsValid()) {
			writer.WriteNull();
			continue;
		}
		const auto list_entry = entry.GetValue();
		if (list_entry.offset + list_entry.length > NumericLimits<sel_t>::Maximum()) {
			throw InvalidInputException("list_shuffle: the lists of a chunk hold more than %llu elements",
			                            NumericLimits<sel_t>::Maximum());
		}
		for (idx_t i = 0; i < list_entry.length; i++) {
			sel.set_index(offset + i, list_entry.offset + i);
		}
		// Fisher-Yates
		for (idx_t i = list_entry.length; i > 1; i--) {
			const auto j = RandomEngine::NextRandomInteger64Below(generator, i);
			sel.swap(offset + i - 1, offset + j);
		}
		writer.WriteValue(list_entry_t(offset, list_entry.length));
		offset += list_entry.length;
	}

	ListVector::SetListSize(result, child_count);
	if (child_count == 0) {
		return;
	}
	auto &result_child = ListVector::GetChildMutable(result);
	result_child.Slice(ListVector::GetChild(list), sel, child_count);
	result_child.Flatten();
}

unique_ptr<BaseStatistics> ListShuffleStats(ClientContext &context, FunctionStatisticsInput &input) {
	auto &list_stats = input.child_stats[0];
	if (list_stats.GetStatsType() != StatisticsType::LIST_STATS || list_stats.GetType() != input.expr.GetReturnType()) {
		return nullptr;
	}
	auto result = list_stats.ToUnique();
	// equal input lists shuffle into different lists
	result->SetDistinctCount(0);
	return result;
}

} // namespace

ScalarFunction ListShuffleFun::GetFunction() {
	ScalarFunction fun({}, LogicalType::LIST(LogicalType::TEMPLATE("T")), ListShuffleFunction, nullptr,
	                   ListShuffleStats, ListShuffleInitLocalState);
	fun.GetSignature().AddParameter("list", LogicalType::LIST(LogicalType::TEMPLATE("T")));
	fun.SetStability(FunctionStability::VOLATILE);
	fun.SetFallible();
	return fun;
}

} // namespace duckdb
