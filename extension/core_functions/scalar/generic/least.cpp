#include "duckdb/common/vector/string_vector.hpp"
#include "duckdb/common/vector/vector_iterator.hpp"
#include "duckdb/common/vector/vector_writer.hpp"
#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/function/scalar_function_input.hpp"
#include "duckdb/execution/expression_executor_state.hpp"
#include "duckdb/common/types/decimal.hpp"
#include "core_functions/scalar/generic_functions.hpp"
#include "duckdb/common/operator/comparison_operators.hpp"
#include "duckdb/common/serializer/deserializer.hpp"
#include "duckdb/common/serializer/serializer.hpp"
#include "duckdb/common/smaller_binary.hpp"
#include "duckdb/common/type_visitor.hpp"
#include "duckdb/common/vector/constant_vector.hpp"
#include "duckdb/common/vector_operations/vector_operations.hpp"
#include "duckdb/execution/expression_executor.hpp"
#include "duckdb/parser/expression/collate_expression.hpp"
#include "duckdb/parser/expression/function_expression.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/function/create_sort_key.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/expression_binder.hpp"
#include "duckdb/storage/statistics/base_statistics.hpp"
#include "duckdb/storage/statistics/numeric_stats.hpp"

namespace duckdb {

namespace {
struct LeastOp {
	using OP = LessThan;

	static OrderByNullType NullOrdering() {
		return OrderByNullType::NULLS_LAST;
	}
};

struct GreaterOp {
	using OP = GreaterThan;

	static OrderByNullType NullOrdering() {
		return OrderByNullType::NULLS_FIRST;
	}
};

template <class OP>
struct LeastOperator {
	template <class T>
	static T Operation(T left, T right) {
		return OP::Operation(left, right) ? left : right;
	}
};

struct LeastGreatestSortKeyState : public FunctionLocalState {
	explicit LeastGreatestSortKeyState(idx_t column_count, OrderByNullType null_ordering)
	    : intermediate(LogicalType::BLOB), modifiers(OrderType::ASCENDING, null_ordering) {
		vector<LogicalType> types;
		// initialize sort key chunk
		for (idx_t i = 0; i < column_count; i++) {
			types.push_back(LogicalType::BLOB);
		}
		sort_keys.Initialize(Allocator::DefaultAllocator(), types);
	}

	DataChunk sort_keys;
	Vector intermediate;
	OrderModifiers modifiers;
};

template <class OP>
unique_ptr<FunctionLocalState> LeastGreatestSortKeyInit(ExpressionState &state, const BoundFunctionExpression &expr,
                                                        optional_ptr<const FunctionData> bind_data) {
	return make_uniq<LeastGreatestSortKeyState>(expr.GetChildren().size(), OP::NullOrdering());
}

template <bool STRING>
struct StandardLeastGreatest {
	static constexpr bool IS_STRING = STRING;

	static DataChunk &Prepare(DataChunk &args, ExpressionState &) {
		return args;
	}

	static Vector &TargetVector(Vector &result, ExpressionState &) {
		return result;
	}

	static void FinalizeResult(idx_t rows, bool result_has_value[], Vector &result, ExpressionState &) {
		auto &result_mask = FlatVector::ValidityMutable(result);
		for (idx_t i = 0; i < rows; i++) {
			if (!result_has_value[i]) {
				result_mask.SetInvalid(i);
			}
		}
	}
};

struct SortKeyLeastGreatest {
	static constexpr bool IS_STRING = false;

	static DataChunk &Prepare(DataChunk &args, ExpressionState &state) {
		auto &lstate = ExecuteFunctionState::GetFunctionState(state)->Cast<LeastGreatestSortKeyState>();
		lstate.sort_keys.Reset();
		for (idx_t c_idx = 0; c_idx < args.ColumnCount(); c_idx++) {
			CreateSortKeyHelpers::CreateSortKey(args.data[c_idx], lstate.modifiers, lstate.sort_keys.data[c_idx]);
		}
		return lstate.sort_keys;
	}

	static Vector &TargetVector(Vector &result, ExpressionState &state) {
		auto &lstate = ExecuteFunctionState::GetFunctionState(state)->Cast<LeastGreatestSortKeyState>();
		return lstate.intermediate;
	}

	static void FinalizeResult(idx_t rows, bool result_has_value[], Vector &result, ExpressionState &state) {
		auto &lstate = ExecuteFunctionState::GetFunctionState(state)->Cast<LeastGreatestSortKeyState>();
		auto result_keys = FlatVector::GetData<string_t>(lstate.intermediate);
		auto &result_mask = FlatVector::ValidityMutable(result);
		for (idx_t i = 0; i < rows; i++) {
			if (!result_has_value[i]) {
				result_mask.SetInvalid(i);
			} else {
				CreateSortKeyHelpers::DecodeSortKey(result_keys[i], result, i, lstate.modifiers);
			}
		}
	}
};

template <class T, class OP, class BASE_OP = StandardLeastGreatest<false>>
void LeastGreatestFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	if (args.ColumnCount() == 1) {
		// single input: nop
		result.Reference(args.data[0]);
		return;
	}
	auto &input = BASE_OP::Prepare(args, state);
	auto &result_vector = BASE_OP::TargetVector(result, state);

	auto result_type = VectorType::CONSTANT_VECTOR;
	for (idx_t col_idx = 0; col_idx < input.ColumnCount(); col_idx++) {
		if (args.data[col_idx].GetVectorType() != VectorType::CONSTANT_VECTOR) {
			// non-constant input: result is not a constant vector
			result_type = VectorType::FLAT_VECTOR;
		}
		if (BASE_OP::IS_STRING) {
			// for string vectors we add a reference to the heap of the children
			StringVector::AddHeapReference(result_vector, input.data[col_idx]);
		}
	}

	auto result_data = FlatVector::ScatterWriter<T>(result_vector);
	bool result_has_value[STANDARD_VECTOR_SIZE] {false};
	// perform the operation column-by-column
	for (idx_t col_idx = 0; col_idx < input.ColumnCount(); col_idx++) {
		if (input.data[col_idx].GetVectorType() == VectorType::CONSTANT_VECTOR &&
		    ConstantVector::IsNull(input.data[col_idx])) {
			// ignore null vector
			continue;
		}

		auto entries = input.data[col_idx].template Values<T>();

		if (entries.CanHaveNull()) {
			// potential new null entries: have to check the null mask
			for (idx_t i = 0; i < input.size(); i++) {
				auto entry = entries[i];
				if (entry.IsValid()) {
					// not a null entry: perform the operation and add to new set
					auto ivalue = entry.GetValue();
					if (!result_has_value[i] || OP::template Operation<T>(ivalue, result_data[i])) {
						result_has_value[i] = true;
						result_data[i] = ivalue;
					}
				}
			}
		} else {
			// no new null entries: only need to perform the operation
			for (idx_t i = 0; i < input.size(); i++) {
				auto ivalue = entries.GetValueUnsafe(i);
				if (!result_has_value[i] || OP::template Operation<T>(ivalue, result_data[i])) {
					result_has_value[i] = true;
					result_data[i] = ivalue;
				}
			}
		}
	}
	BASE_OP::FinalizeResult(input.size(), result_has_value, result, state);
	result.SetVectorType(result_type);
}

template <class OP>
struct NestedComparison;

template <>
struct NestedComparison<LessThan> {
	static idx_t Select(Vector &left, Vector &right, idx_t count, SelectionVector &true_sel) {
		return VectorOperations::LessThan(left, right, nullptr, count, &true_sel, nullptr);
	}
};

template <>
struct NestedComparison<GreaterThan> {
	static idx_t Select(Vector &left, Vector &right, idx_t count, SelectionVector &true_sel) {
		return VectorOperations::GreaterThan(left, right, nullptr, count, &true_sel, nullptr);
	}
};

//! Whether the sort keys of the type order its values differently from the comparison operators
static bool SortKeyOrderDiffers(const LogicalType &type) {
	return TypeVisitor::Contains(type, [](const LogicalType &child) {
		return child.id() == LogicalTypeId::INTERVAL || child.id() == LogicalTypeId::TIME_TZ;
	});
}

//! The keys the comparison operators compare, the arguments with their collations pushed (a TIMETZ by its instant)
struct LeastGreatestNestedState : public FunctionLocalState {
	LeastGreatestNestedState(ClientContext &context, const BoundFunctionExpression &expr) : executor(context) {
		auto &children = expr.GetChildren();
		auto &common_type = expr.GetReturnType();
		vector<LogicalType> key_types;
		for (idx_t i = 0; i < children.size(); i++) {
			unique_ptr<Expression> key = make_uniq<BoundReferenceExpression>(common_type, i);
			collated = ExpressionBinder::PushCollation(context, key, common_type) || collated;
			key_types.push_back(key->GetReturnType());
			keys.push_back(std::move(key));
		}
		if (!collated) {
			return;
		}
		for (auto &key : keys) {
			executor.AddExpression(*key);
		}
		key_chunk.Initialize(Allocator::Get(context), key_types);
	}

	//! Whether a collation was pushed, as otherwise the arguments are their own keys
	bool collated = false;
	vector<unique_ptr<Expression>> keys;
	ExpressionExecutor executor;
	DataChunk key_chunk;
};

unique_ptr<FunctionLocalState> LeastGreatestNestedInit(ExpressionState &state, const BoundFunctionExpression &expr,
                                                       optional_ptr<const FunctionData> bind_data) {
	return make_uniq<LeastGreatestNestedState>(state.GetClientContext(), expr);
}

//! least / greatest over a nested type that sort keys order differently, comparing the arguments as the operators do
template <class OP>
void LeastGreatestNestedFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	if (args.ColumnCount() == 1) {
		result.Reference(args.data[0]);
		return;
	}
	auto &lstate = ExecuteFunctionState::GetFunctionState(state)->Cast<LeastGreatestNestedState>();
	reference<DataChunk> keys(args);
	if (lstate.collated) {
		lstate.key_chunk.Reset();
		lstate.executor.Execute(args, lstate.key_chunk);
		keys = lstate.key_chunk;
	}
	const idx_t count = args.size();
	const idx_t column_count = args.ColumnCount();

	// stack the arguments (and their keys, if collated) with row i of argument c at row c * count + i
	auto &allocator = Allocator::DefaultAllocator();
	vector<LogicalType> value_types {result.GetType()};
	vector<LogicalType> key_types {keys.get().data[0].GetType()};
	DataChunk stacked_values;
	stacked_values.Initialize(allocator, value_types, count * column_count);
	DataChunk stacked_keys;
	DataChunk argument_value;
	argument_value.InitializeEmpty(value_types);
	DataChunk argument_key;
	if (lstate.collated) {
		stacked_keys.Initialize(allocator, key_types, count * column_count);
		argument_key.InitializeEmpty(key_types);
	}
	for (idx_t c = 0; c < column_count; c++) {
		argument_value.ReferenceColumns(args, {c});
		stacked_values.Append(argument_value);
		if (lstate.collated) {
			argument_key.ReferenceColumns(keys.get(), {c});
			stacked_keys.Append(argument_key);
		}
	}
	auto &values = stacked_values.data[0];
	auto &stacked_key_values = lstate.collated ? stacked_keys.data[0] : values;

	// the pick of every row, the first argument that is not NULL until a later one compares better
	SelectionVector pick(count);
	bool has_pick[STANDARD_VECTOR_SIZE];
	auto first_validity = args.data[0].Validity();
	for (idx_t i = 0; i < count; i++) {
		pick.set_index(i, i);
		has_pick[i] = first_validity.IsValid(i);
	}
	SelectionVector candidates(count);
	SelectionVector current(count);
	SelectionVector better(count);
	bool all_constant = args.data[0].GetVectorType() == VectorType::CONSTANT_VECTOR;
	for (idx_t c = 1; c < column_count; c++) {
		auto &candidate = args.data[c];
		all_constant = all_constant && candidate.GetVectorType() == VectorType::CONSTANT_VECTOR;
		auto validity = candidate.Validity();
		idx_t candidate_count = 0;
		for (idx_t i = 0; i < count; i++) {
			if (!validity.IsValid(i)) {
				continue;
			}
			if (!has_pick[i]) {
				pick.set_index(i, c * count + i);
				has_pick[i] = true;
				continue;
			}
			current.set_index(candidate_count, pick.get_index(i));
			candidates.set_index(candidate_count++, i);
		}
		if (candidate_count == 0) {
			continue;
		}
		// the rows to compare, flat and dense since the nested comparators expect no dictionary over stacked rows
		Vector candidate_keys(keys.get().data[c], candidates, candidate_count);
		candidate_keys.Flatten();
		Vector current_keys(stacked_key_values, current, candidate_count);
		current_keys.Flatten();
		// better holds positions in candidates
		auto better_count = NestedComparison<OP>::Select(candidate_keys, current_keys, candidate_count, better);
		for (idx_t j = 0; j < better_count; j++) {
			auto i = candidates.get_index(better.get_index(j));
			pick.set_index(i, c * count + i);
		}
	}
	if (all_constant) {
		ConstantVector::Reference(result, count_t(count), values, pick.get_index(0), values.size());
		return;
	}
	result.Slice(values, pick, count);
	result.Flatten();
}

struct LeastGreatestCollationData : public FunctionData {
	explicit LeastGreatestCollationData(unique_ptr<Expression> collation_p) : collation(std::move(collation_p)) {
	}

	//! The collation of the argument type, applied to a reference to column 0
	unique_ptr<Expression> collation;

public:
	unique_ptr<FunctionData> Copy() const override {
		return make_uniq<LeastGreatestCollationData>(collation->Copy());
	}

	bool Equals(const FunctionData &other_p) const override {
		auto &other = other_p.Cast<LeastGreatestCollationData>();
		return collation->Equals(*other.collation);
	}
};

struct LeastGreatestCollationState : public FunctionLocalState {
	LeastGreatestCollationState(Context &context, const LogicalType &input_type, const Expression &collation,
	                            idx_t column_count)
	    : executor(context, collation), winners(STANDARD_VECTOR_SIZE),
	      modifiers(OrderType::ASCENDING, OrderByNullType::NULLS_LAST) {
		collation_input.InitializeEmpty({input_type});
		collated.Initialize(Allocator::DefaultAllocator(), {collation.GetReturnType()});
		vector<LogicalType> types(column_count, LogicalType::BLOB);
		collation_keys.Initialize(Allocator::DefaultAllocator(), types);
		value_keys.Initialize(Allocator::DefaultAllocator(), types);
	}

	ExpressionExecutor executor;
	DataChunk collation_input;
	DataChunk collated;
	//! Sort keys of the collated arguments, which decide the result
	DataChunk collation_keys;
	//! Sort keys of the arguments, from which the result is decoded
	DataChunk value_keys;
	//! The argument each row takes its result from, INVALID_INDEX if all arguments are NULL
	vector<idx_t> winners;
	//! NULL arguments are skipped before comparing, so the NULL ordering is irrelevant
	OrderModifiers modifiers;
};

unique_ptr<FunctionLocalState> LeastGreatestCollationInit(ExpressionState &state, const BoundFunctionExpression &expr,
                                                          optional_ptr<const FunctionData> bind_data) {
	auto &children = expr.GetChildren();
	auto &collation = *bind_data->Cast<LeastGreatestCollationData>().collation;
	return make_uniq<LeastGreatestCollationState>(state.GetContext(), children[0]->GetReturnType(), collation,
	                                              children.size());
}

//! Compares the collated arguments, but returns the original argument. A collation can map distinct values to the
//! same key (e.g. 'a' and 'A' under NOCASE).
template <class OP>
void LeastGreatestCollationFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	if (args.ColumnCount() == 1) {
		result.Reference(args.data[0]);
		return;
	}
	auto &lstate = ExecuteFunctionState::GetFunctionState(state)->Cast<LeastGreatestCollationState>();
	const auto count = args.size();
	lstate.collation_keys.Reset();
	lstate.value_keys.Reset();
	auto &winners = lstate.winners;
	std::fill_n(winners.begin(), count, DConstants::INVALID_INDEX);

	// NULL arguments are skipped, and on equal keys the first argument wins
	auto result_type = VectorType::CONSTANT_VECTOR;
	for (idx_t col_idx = 0; col_idx < args.ColumnCount(); col_idx++) {
		auto &input = args.data[col_idx];
		if (input.GetVectorType() != VectorType::CONSTANT_VECTOR) {
			result_type = VectorType::FLAT_VECTOR;
		}
		lstate.collation_input.Reset();
		lstate.collation_input.data[0].Reference(input);
		lstate.collation_input.CheckCardinality(count);
		lstate.collated.Reset();
		auto &collated = lstate.collated.data[0];
		lstate.executor.ExecuteExpression(lstate.collation_input, collated);
		CreateSortKeyHelpers::CreateSortKey(collated, lstate.modifiers, lstate.collation_keys.data[col_idx]);
		CreateSortKeyHelpers::CreateSortKey(input, lstate.modifiers, lstate.value_keys.data[col_idx]);

		auto validity = input.Validity();
		auto keys = FlatVector::GetData<string_t>(lstate.collation_keys.data[col_idx]);
		for (idx_t i = 0; i < count; i++) {
			if (!validity.IsValid(i)) {
				continue;
			}
			if (winners[i] == DConstants::INVALID_INDEX ||
			    OP::template Operation<string_t>(
			        keys[i], FlatVector::GetData<string_t>(lstate.collation_keys.data[winners[i]])[i])) {
				winners[i] = col_idx;
			}
		}
	}

	for (idx_t i = 0; i < count; i++) {
		if (winners[i] == DConstants::INVALID_INDEX) {
			FlatVector::SetNull(result, i, true);
			continue;
		}
		auto values = FlatVector::GetData<string_t>(lstate.value_keys.data[winners[i]]);
		CreateSortKeyHelpers::DecodeSortKey(values[i], result, i, lstate.modifiers);
	}
	result.SetVectorType(result_type);
}

template <class LEAST_GREATER_OP>
unique_ptr<BaseStatistics> PropagateLeastGreatestStats(ClientContext &context, FunctionStatisticsInput &input) {
	auto &child_stats = input.child_stats;
	auto &expr = input.expr;
	auto &return_type = expr.GetReturnType();
	if (BaseStatistics::GetStatsType(return_type) != StatisticsType::NUMERIC_STATS ||
	    return_type.InternalType() == PhysicalType::BOOL) {
		return nullptr;
	}
	if (return_type.id() == LogicalTypeId::TIME_TZ) {
		// the min/max of TIMETZ statistics follow the stored bits (time first, then offset), while least/greatest
		// pick by the instant, so the bounds of the arguments do not bound the value that is picked
		return nullptr;
	}
	constexpr bool IS_LEAST = std::is_same_v<LEAST_GREATER_OP, LeastOp>;

	auto merge = [](Value &bound, const Value &candidate, bool keep_smaller) {
		if (bound.IsNull() || (keep_smaller ? candidate < bound : candidate > bound)) {
			bound = candidate;
		}
	};

	// least/greatest always returns one of its inputs, so the result range is built from the
	// inputs' min/max values. A NULL input is skipped at runtime, so only inputs that can never
	// be NULL may tighten the "anchored" side of the range:
	//
	//             | loose side (over all inputs) | anchored side (over non-null inputs)
	//   least     | min of the mins  -> min      | min of the maxes -> max
	//   greatest  | max of the maxes -> max      | max of the mins  -> min
	//
	// If every input can be NULL, a single input may end up deciding the result, so the anchored
	// side falls back to the opposite aggregation over all inputs
	Value loose;
	Value anchored;          // over non-null inputs only
	Value anchored_fallback; // over all inputs; used only when every input is nullable
	bool has_nonnull_input = false;
	for (auto &cs : child_stats) {
		if (cs.GetStatsType() != StatisticsType::NUMERIC_STATS || !NumericStats::HasMinMax(cs)) {
			return nullptr;
		}
		const Value cmin = NumericStats::Min(cs);
		const Value cmax = NumericStats::Max(cs);
		const Value &loose_val = IS_LEAST ? cmin : cmax;
		const Value &anchored_val = IS_LEAST ? cmax : cmin;

		merge(loose, loose_val, /*keep_smaller=*/IS_LEAST);
		merge(anchored_fallback, anchored_val, /*keep_smaller=*/!IS_LEAST);
		if (!cs.CanHaveNull()) {
			has_nonnull_input = true;
			merge(anchored, anchored_val, /*keep_smaller=*/IS_LEAST);
		}
	}
	if (!has_nonnull_input) {
		anchored = std::move(anchored_fallback);
	}

	auto result = NumericStats::CreateEmpty(return_type);
	if constexpr (IS_LEAST) {
		NumericStats::SetMin(result, loose);
		NumericStats::SetMax(result, anchored);
	} else {
		NumericStats::SetMin(result, anchored);
		NumericStats::SetMax(result, loose);
	}
	result.Set(StatsInfo::CAN_HAVE_VALID_VALUES);
	if (!has_nonnull_input) {
		// the result is NULL only if all inputs are NULL
		result.Set(StatsInfo::CAN_HAVE_NULL_VALUES);
	}
	return result.ToUnique();
}

template <class LEAST_GREATER_OP>
void LeastGreatestResolveTypes(ResolveScalarFunctionTypesInput &input) {
	auto &context = input.GetClientContext();
	auto &bound_function = input.GetBoundFunction();
	LogicalType child_type = ExpressionBinder::GetExpressionReturnType(input.GetArgument(0));
	for (idx_t i = 1; i < input.GetArgumentCount(); i++) {
		auto arg_type = ExpressionBinder::GetExpressionReturnType(input.GetArgument(i));
		if (!LogicalType::TryGetMaxLogicalType(context, child_type, arg_type, child_type,
		                                       input.GetDecimalWidthLimit())) {
			throw BinderException(input.GetArgument(i).GetQueryLocation(),
			                      "Cannot combine types of %s and %s - an explicit cast is required",
			                      child_type.ToString(), arg_type.ToString());
		}
	}
	switch (child_type.id()) {
	case LogicalTypeId::UNKNOWN:
		throw ParameterNotResolvedException();
	case LogicalTypeId::INTEGER_LITERAL:
		child_type = IntegerLiteral::GetType(child_type);
		break;
	case LogicalTypeId::STRING_LITERAL:
		child_type = LogicalType::VARCHAR;
		break;
	default:
		break;
	}
	using OP = typename LEAST_GREATER_OP::OP;
	switch (child_type.InternalType()) {
#if !DUCKDB_SMALLER_BINARY(least_greatest_types)
	case PhysicalType::BOOL:
	case PhysicalType::INT8:
		bound_function.SetFunctionCallback(LeastGreatestFunction<int8_t, OP>);
		break;
	case PhysicalType::INT16:
		bound_function.SetFunctionCallback(LeastGreatestFunction<int16_t, OP>);
		break;
	case PhysicalType::INT32:
		bound_function.SetFunctionCallback(LeastGreatestFunction<int32_t, OP>);
		break;
	case PhysicalType::INT64:
		bound_function.SetFunctionCallback(LeastGreatestFunction<int64_t, OP>);
		break;
	case PhysicalType::INT128:
		bound_function.SetFunctionCallback(LeastGreatestFunction<hugeint_t, OP>);
		break;
	case PhysicalType::UINT8:
		bound_function.SetFunctionCallback(LeastGreatestFunction<uint8_t, OP>);
		break;
	case PhysicalType::UINT16:
		bound_function.SetFunctionCallback(LeastGreatestFunction<uint16_t, OP>);
		break;
	case PhysicalType::UINT32:
		bound_function.SetFunctionCallback(LeastGreatestFunction<uint32_t, OP>);
		break;
	case PhysicalType::UINT64:
		bound_function.SetFunctionCallback(LeastGreatestFunction<uint64_t, OP>);
		break;
	case PhysicalType::UINT128:
		bound_function.SetFunctionCallback(LeastGreatestFunction<uhugeint_t, OP>);
		break;
	case PhysicalType::VARCHAR:
		bound_function.SetFunctionCallback(LeastGreatestFunction<string_t, OP, StandardLeastGreatest<true>>);
		break;
#endif
	// The sort key fallback canonicalizes signed zero.
	case PhysicalType::FLOAT:
		bound_function.SetFunctionCallback(LeastGreatestFunction<float, OP>);
		break;
	case PhysicalType::DOUBLE:
		bound_function.SetFunctionCallback(LeastGreatestFunction<double, OP>);
		break;
	case PhysicalType::INTERVAL:
		// sort keys do not normalize intervals, so compare them as interval_t
		bound_function.SetFunctionCallback(LeastGreatestFunction<interval_t, OP>);
		break;
	default:
		if (SortKeyOrderDiffers(child_type)) {
			bound_function.SetFunctionCallback(LeastGreatestNestedFunction<OP>);
			bound_function.SetInitStateCallback(LeastGreatestNestedInit);
			break;
		}
		// fallback with sort keys
		bound_function.SetFunctionCallback(LeastGreatestFunction<string_t, OP, SortKeyLeastGreatest>);
		bound_function.SetInitStateCallback(LeastGreatestSortKeyInit<LEAST_GREATER_OP>);
		break;
	}
	if (child_type.id() == LogicalTypeId::TIME_TZ) {
		// TIMETZ is stored as an INT64 but is ordered by its instant (dtime_tz_t::sort_key), not by the stored bits
		bound_function.SetFunctionCallback(LeastGreatestFunction<dtime_tz_t, OP>);
		bound_function.SetInitStateCallback(nullptr);
	}
	for (auto &arg : bound_function.GetArguments()) {
		arg = child_type;
	}
	bound_function.SetReturnType(child_type);
}

template <class LEAST_GREATER_OP>
void SetLeastGreatestCollationKernel(BoundScalarFunction &function) {
	function.SetFunctionCallback(LeastGreatestCollationFunction<typename LEAST_GREATER_OP::OP>);
	function.SetInitStateCallback(LeastGreatestCollationInit);
	// the child min/max do not follow the collation order
	function.SetStatisticsCallback(nullptr);
}

void LeastGreatestCollationSerialize(Serializer &serializer, const optional_ptr<const FunctionData> bind_data,
                                     const BoundScalarFunction &) {
	serializer.WriteProperty(100, "collation", bind_data->Cast<LeastGreatestCollationData>().collation);
}

template <class LEAST_GREATER_OP>
unique_ptr<FunctionData> LeastGreatestCollationDeserialize(Deserializer &deserializer, BoundScalarFunction &function) {
	auto collation = deserializer.ReadProperty<unique_ptr<Expression>>(100, "collation");
	SetLeastGreatestCollationKernel<LEAST_GREATER_OP>(function);
	return make_uniq<LeastGreatestCollationData>(std::move(collation));
}

//! Types with a collation (e.g. collated VARCHAR) are compared through it, like comparisons and ORDER BY. INTERVAL
//! and TIMETZ, also inside nested types, are already compared by their logical value (see LeastGreatestResolveTypes)
template <class LEAST_GREATER_OP>
unique_ptr<FunctionData> LeastGreatestBind(BindScalarFunctionInput &input) {
	auto &bound_function = input.GetBoundFunction();
	auto child_type = bound_function.GetReturnType();
	unique_ptr<Expression> collation = make_uniq<BoundReferenceExpression>(child_type, 0ULL);
	// Index keys use neither collations nor comparison keys because stored keys were computed without them.
	// A deserialized plan is bound without a binder and reads its collation from the plan.
	if (SortKeyOrderDiffers(child_type) || !input.HasBinder() || input.GetBinder().IsBindingIndexKey() ||
	    !ExpressionBinder::PushCollation(input.GetClientContext(), collation, child_type)) {
		bound_function.SetSerializeCallback(nullptr);
		bound_function.SetDeserializeCallback(nullptr);
		return nullptr;
	}
	SetLeastGreatestCollationKernel<LEAST_GREATER_OP>(bound_function);
	return make_uniq<LeastGreatestCollationData>(std::move(collation));
}

unique_ptr<ParsedExpression> LeastGreatestUnbind(FunctionUnbindInput &input) {
	auto &expression = input.expression;
	auto collation = StringType::GetCollation(expression.GetReturnType());
	if (collation.empty()) {
		return nullptr;
	}
	for (auto &child : input.children) {
		child = make_uniq<CollateExpression>(collation, std::move(child));
	}
	return make_uniq<FunctionExpression>(expression.Function().GetDefinition()->GetQualifiedName(),
	                                     std::move(input.children));
}

template <class OP>
ScalarFunction GetLeastGreatestFunction() {
	ScalarFunction fun({{"arg1", LogicalType::ANY}}, LogicalType::ANY, nullptr, nullptr,
	                   PropagateLeastGreatestStats<OP>, nullptr, LogicalType::ANY, FunctionStability::CONSISTENT,
	                   FunctionNullHandling::SPECIAL_HANDLING);
	fun.SetResolveTypesCallback(LeastGreatestResolveTypes<OP>);
	fun.SetBindCallback(LeastGreatestBind<OP>);
	fun.SetSerializeCallback(LeastGreatestCollationSerialize);
	fun.SetDeserializeCallback(LeastGreatestCollationDeserialize<OP>);
	fun.SetUnbindCallback(LeastGreatestUnbind);
	return fun;
}

template <class OP>
ScalarFunctionSet GetLeastGreatestFunctions() {
	ScalarFunctionSet fun_set;
	fun_set.AddFunction(GetLeastGreatestFunction<OP>());
	return fun_set;
}

} // namespace

ScalarFunctionSet LeastFun::GetFunctions() {
	return GetLeastGreatestFunctions<LeastOp>();
}

ScalarFunctionSet GreatestFun::GetFunctions() {
	return GetLeastGreatestFunctions<GreaterOp>();
}

} // namespace duckdb
