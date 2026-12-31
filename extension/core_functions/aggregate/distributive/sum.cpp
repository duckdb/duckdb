#include "duckdb/function/aggregate_function_input.hpp"
#include "duckdb/common/vector/vector_iterator.hpp"
#include "duckdb/common/vector/vector_writer.hpp"
#include "duckdb/function/aggregate_function_helpers.hpp"
#include "duckdb/function/aggregate_state_layout.hpp"
#include "core_functions/aggregate/distributive_functions.hpp"
#include "core_functions/aggregate/sum_helpers.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/bignum.hpp"
#include "duckdb/common/bignum_limbs.hpp"
#include "duckdb/common/types/bignum.hpp"
#include "duckdb/common/types/decimal_helper.hpp"
#include "duckdb/common/types/hugeint.hpp"
#include "duckdb/common/types/decimal.hpp"
#include "duckdb/function/aggregate/distributive_function_utils.hpp"
#include "duckdb/planner/expression/bound_aggregate_expression.hpp"
#include "duckdb/common/serializer/deserializer.hpp"
#include "duckdb/common/serializer/serializer.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/aggregate_function_catalog_entry.hpp"
#include "duckdb/function/function_binder.hpp"

namespace duckdb {

optional<SumAccumulatorBounds> SumAccumulatorBounds::TryGet(const AggregateStatisticsInput &input) {
	if (!input.node_stats || !input.node_stats->has_max_cardinality) {
		return {};
	}
	auto &numeric_stats = input.child_stats[0];
	if (!NumericStats::HasMinMax(numeric_stats)) {
		return {};
	}
	hugeint_t min_value;
	hugeint_t max_value;
	switch (numeric_stats.GetType().InternalType()) {
	case PhysicalType::BOOL:
		min_value = NumericStats::Min(numeric_stats).GetValueUnsafe<bool>() ? 1 : 0;
		max_value = NumericStats::Max(numeric_stats).GetValueUnsafe<bool>() ? 1 : 0;
		break;
	case PhysicalType::INT16:
		min_value = NumericStats::Min(numeric_stats).GetValueUnsafe<int16_t>();
		max_value = NumericStats::Max(numeric_stats).GetValueUnsafe<int16_t>();
		break;
	case PhysicalType::INT32:
		min_value = NumericStats::Min(numeric_stats).GetValueUnsafe<int32_t>();
		max_value = NumericStats::Max(numeric_stats).GetValueUnsafe<int32_t>();
		break;
	case PhysicalType::INT64:
		min_value = NumericStats::Min(numeric_stats).GetValueUnsafe<int64_t>();
		max_value = NumericStats::Max(numeric_stats).GetValueUnsafe<int64_t>();
		break;
	case PhysicalType::INT128:
		min_value = NumericStats::Min(numeric_stats).GetValueUnsafe<hugeint_t>();
		max_value = NumericStats::Max(numeric_stats).GetValueUnsafe<hugeint_t>();
		break;
	default:
		return {};
	}
	if (min_value > max_value) {
		return {};
	}
	const auto max_count = Hugeint::Convert(input.node_stats->max_cardinality);
	SumAccumulatorBounds bounds;
	if (!Hugeint::TryMultiply(min_value, max_count, bounds.min) ||
	    !Hugeint::TryMultiply(max_value, max_count, bounds.max)) {
		return {};
	}
	bounds.min = MinValue(min_value, bounds.min);
	bounds.max = MaxValue(max_value, bounds.max);
	return bounds;
}

namespace {

struct SumSetOperation {
	template <class STATE>
	static void Combine(const STATE &source, STATE &target, AggregateInputData &) {
		if (!source.is_set) {
			return;
		}
		if (!target.is_set) {
			target.value = source.value;
			target.is_set = true;
		} else {
			CombineSumStateValue(target.value, source.value);
		}
	}
	template <class STATE>
	static void AddValues(STATE &state, idx_t count) {
		state.is_set = true;
	}
};

struct KahanSumSetOperation {
	template <class STATE>
	static void Combine(const STATE &source, STATE &target, AggregateInputData &) {
		target.Combine(source);
	}
	template <class STATE>
	static void AddValues(STATE &state, idx_t count) {
		state.is_set = true;
	}
};

template <class BASE>
struct ClusteredSumStateCopy : public BASE, public ClusteredStateCopy {
	template <class STATE>
	static void FlushClusteredLocal(STATE &state, STATE &local, bool saw_value) {
		if (saw_value) {
			local.is_set = true;
		}
		state = local;
	}
};

template <class ADD_OP>
struct ClusteredAddOp {
	template <class STATE, class INPUT_TYPE>
	static void Execute(STATE &local, const INPUT_TYPE &input) {
		ADD_OP::template AddNumber<STATE, INPUT_TYPE>(local, input);
	}

	template <class STATE, class INPUT_TYPE>
	static void Execute(STATE &local, const INPUT_TYPE &input, idx_t count) {
		ADD_OP::template AddConstant<STATE, INPUT_TYPE>(local, input, count);
	}
};

template <class BASE, class LOCAL_OP>
struct ClusteredSumOperation : public ClusteredSumStateCopy<BASE> {
	static constexpr bool ClusteredI64HugeintSum = std::is_same<LOCAL_OP, ClusteredAddOp<AddToHugeint>>::value;

	template <class INPUT_TYPE, class STATE>
	static void UpdateClusteredLocal(STATE &local, const INPUT_TYPE &input) {
		LOCAL_OP::template Execute<STATE>(local, input);
	}

	template <class INPUT_TYPE, class STATE>
	static void UpdateClusteredLocal(STATE &local, const INPUT_TYPE &input, idx_t count) {
		LOCAL_OP::template Execute<STATE>(local, input, count);
	}

	template <class STATE_TYPE, class INPUT_TYPE>
	static void ExecuteFlatI64HugeintSum(const INPUT_TYPE *vals, const ClusteredAggr &clustered,
	                                     const SelectionVector *isel, const sel_t *cluster_iter) {
		idx_t pos = 0;
		for (auto &run : clustered.runs()) {
			auto &state = *reinterpret_cast<STATE_TYPE *>(run.state);
			const auto *run_sel = run.sel;
			const idx_t run_count = run.count;
			if (run_count == 0) {
				continue;
			}
			state.is_set = true;
			int64_t local64 = 0;
			auto add_row = [&](idx_t idx) {
				const int64_t v = static_cast<int64_t>(vals[idx]);
				if (DUCKDB_UNLIKELY(!I64VectorSumSafe(v))) {
					state.value = Hugeint::Add(state.value, v);
				} else {
					local64 += v;
				}
			};
			if (cluster_iter) {
				for (idx_t k = 0; k < run_count; k++) {
					add_row(cluster_iter[pos + k]);
				}
			} else if (isel && run_sel) {
				for (idx_t k = 0; k < run_count; k++) {
					add_row(isel->get_index(run_sel[k]));
				}
			} else if (isel) {
				for (idx_t k = 0; k < run_count; k++) {
					add_row(isel->get_index(k));
				}
			} else if (run_sel) {
				for (idx_t k = 0; k < run_count; k++) {
					add_row(run_sel[k]);
				}
			} else {
				for (idx_t k = 0; k < run_count; k++) {
					add_row(k);
				}
			}
			pos += run_count;
			state.value = Hugeint::Add(state.value, local64);
		}
	}

	template <class STATE_TYPE>
	static void ExecuteDictI64HugeintSum(Vector &input, const ClusteredAggr &clustered, const int64_t *safe_vals) {
		UnifiedVectorFormat idata;
		input.ToUnifiedFormat(idata);
		const auto *dict_sel = idata.sel->data();
		auto &validity = idata.validity;
		for (auto &run : clustered.runs()) {
			auto &state = *reinterpret_cast<STATE_TYPE *>(run.state);
			const auto *run_sel = run.sel;
			const idx_t run_count = run.count;
			int64_t local64 = 0;
			if (run_sel) {
				for (idx_t k = 0; k < run_count; k++) {
					local64 += safe_vals[dict_sel[run_sel[k]]];
				}
			} else {
				for (idx_t k = 0; k < run_count; k++) {
					local64 += safe_vals[dict_sel[k]];
				}
			}
			if (local64 != 0) {
				state.is_set = true;
				state.value = Hugeint::Add(state.value, local64);
			} else if (!state.is_set) { // rare: we added 0 -- were all values NULL?
				if (!validity.CanHaveNull()) {
					state.is_set = true;
				} else {
					for (idx_t k = 0; k < run_count; k++) {
						const idx_t i = dict_sel[run_sel ? run_sel[k] : k];
						if (validity.RowIsValidUnsafe(i)) { // we added non-NULL
							state.is_set = true;
							break;
						}
					}
				}
			}
		}
	}
};

struct IntegerSumOperation
    : public ClusteredSumOperation<BaseSumOperation<SumSetOperation, RegularAdd>, ClusteredAddOp<RegularAdd>> {
	template <class STATE, class OP>
	static void RepeatedCombine(const STATE &source, STATE &target, AggregateInputData &input, idx_t count) {
		RepeatedSumState::Combine(source, target, input, count);
	}

	template <class T, class STATE>
	static void Finalize(STATE &state, T &target, AggregateFinalizeData &finalize_data) {
		if (!state.is_set) {
			finalize_data.ReturnNull();
		} else {
			target = Hugeint::Convert(state.value);
		}
	}
};

//! Counts TRUE values with count semantics: a plain counter state, like count, so that an empty or
//! all-NULL group holds (and exports) a non-NULL zero state that finalizes to 0 rather than NULL
struct CountIfOperation : public ClusteredStateCopy {
	template <class INPUT_TYPE, class STATE>
	static void UpdateClusteredLocal(STATE &local, const INPUT_TYPE &input) {
		local += input;
	}

	template <class INPUT_TYPE, class STATE>
	static void UpdateClusteredLocal(STATE &local, const INPUT_TYPE &input, idx_t count) {
		if (input) {
			local += UnsafeNumericCast<STATE>(count);
		}
	}

	template <class INPUT_TYPE, class STATE, class OP>
	static void Operation(STATE &state, const INPUT_TYPE &input, AggregateUnaryInput &) {
		UpdateClusteredLocal<INPUT_TYPE, STATE>(state, input);
	}

	template <class INPUT_TYPE, class STATE, class OP>
	static void ConstantOperation(STATE &state, const INPUT_TYPE &input, AggregateUnaryInput &, idx_t count) {
		UpdateClusteredLocal<INPUT_TYPE, STATE>(state, input, count);
	}

	template <class STATE, class OP>
	static void Combine(const STATE &source, STATE &target, AggregateInputData &) {
		target += source;
	}

	template <class STATE, class OP>
	static void RepeatedCombine(const STATE &source, STATE &target, AggregateInputData &, idx_t count) {
		RepeatedStateValue::Add(target, RepeatedStateValue::Multiply(source, count));
	}

	template <class T, class STATE>
	static void Finalize(STATE &state, T &target, AggregateFinalizeData &) {
		target = Hugeint::Convert(state);
	}

	static bool IgnoreNull() {
		return true;
	}
};

//! Adds to an int64 accumulator, throwing instead of wrapping when the sum does not fit
struct CheckedInt64Add {
	static void Add(int64_t &target, int64_t input) {
		if (!TryAddOperator::Operation(target, input, target)) {
			throw OutOfRangeException("Overflow in sum_no_overflow: the sum does not fit in a 64-bit accumulator");
		}
	}

	template <class STATE, class T>
	static void AddNumber(STATE &state, T input) {
		Add(state.value, int64_t(input));
	}

	template <class STATE, class T>
	static void AddConstant(STATE &state, T input, idx_t count) {
		int64_t total;
		if (!TryMultiplyOperator::Operation(int64_t(input), Cast::Operation<idx_t, int64_t>(count), total)) {
			throw OutOfRangeException("Overflow in sum_no_overflow: the sum does not fit in a 64-bit accumulator");
		}
		Add(state.value, total);
	}
};

struct CheckedSumSetOperation : public SumSetOperation {
	template <class STATE>
	static void Combine(const STATE &source, STATE &target, AggregateInputData &) {
		if (!source.is_set) {
			return;
		}
		if (!target.is_set) {
			target.value = source.value;
			target.is_set = true;
		} else {
			CheckedInt64Add::Add(target.value, source.value);
		}
	}
};

//! The int64 sum of sum_no_overflow without a statistics proof that it fits (e.g. bound by name)
struct CheckedIntegerSumOperation
    : public ClusteredSumOperation<BaseSumOperation<CheckedSumSetOperation, CheckedInt64Add>,
                                   ClusteredAddOp<CheckedInt64Add>> {
	template <class STATE, class OP>
	static void RepeatedCombine(const STATE &source, STATE &target, AggregateInputData &, idx_t count) {
		if (!source.is_set) {
			return;
		}
		target.is_set = true;
		CheckedInt64Add::AddConstant(target, source.value, count);
	}

	template <class T, class STATE>
	static void Finalize(STATE &state, T &target, AggregateFinalizeData &finalize_data) {
		if (!state.is_set) {
			finalize_data.ReturnNull();
		} else {
			target = Hugeint::Convert(state.value);
		}
	}
};

struct SumToHugeintOperation
    : public ClusteredSumOperation<BaseSumOperation<SumSetOperation, AddToHugeint>, ClusteredAddOp<AddToHugeint>> {
	template <class STATE, class OP>
	static void RepeatedCombine(const STATE &source, STATE &target, AggregateInputData &input, idx_t count) {
		RepeatedSumState::Combine(source, target, input, count);
	}
};

struct NumericSumOperation
    : public ClusteredSumOperation<BaseSumOperation<SumSetOperation, RegularAdd>, ClusteredAddOp<RegularAdd>> {
	template <class STATE, class OP>
	static void RepeatedCombine(const STATE &source, STATE &target, AggregateInputData &input, idx_t count) {
		RepeatedSumState::Combine(source, target, input, count);
	}
};

struct KahanSumOperation : public BaseSumOperation<KahanSumSetOperation, KahanAdd> {
	template <class T, class STATE>
	static void Finalize(STATE &state, T &target, AggregateFinalizeData &finalize_data) {
		if (!state.is_set) {
			finalize_data.ReturnNull();
		} else {
			target = KahanFinalize(state.value, state.err);
		}
	}
};

struct HugeintSumOperation
    : public ClusteredSumOperation<BaseSumOperation<SumSetOperation, HugeintAdd>, ClusteredAddOp<HugeintAdd>> {
	template <class STATE, class OP>
	static void RepeatedCombine(const STATE &source, STATE &target, AggregateInputData &input, idx_t count) {
		RepeatedSumState::Combine(source, target, input, count);
	}
};

//! Adds HUGEINT inputs that statistics prove to fit in 64 bits, without the checked HUGEINT addition
struct NarrowHugeintAdd {
	template <class STATE, class T>
	static void AddNumber(STATE &state, T input) {
		AddToHugeint::AddValue(state.value, input.lower, input.upper >= 0);
	}

	template <class STATE, class T>
	static void AddConstant(STATE &state, T input, idx_t count) {
		RepeatedStateValue::AddRepeated(state, input, count);
	}
};

struct NarrowHugeintSumOperation : public ClusteredSumOperation<BaseSumOperation<SumSetOperation, NarrowHugeintAdd>,
                                                                ClusteredAddOp<NarrowHugeintAdd>> {};

struct UhugeintSumOperation
    : public ClusteredSumOperation<BaseSumOperation<SumSetOperation, UhugeintAdd>, ClusteredAddOp<UhugeintAdd>> {
	template <class STATE, class OP>
	static void RepeatedCombine(const STATE &source, STATE &target, AggregateInputData &input, idx_t count) {
		RepeatedSumState::Combine(source, target, input, count);
	}
};

struct IntervalSumState {
	static constexpr const char *STATE_NAMES[] = {"months", "days", "micros"};
	using STATE_TYPE = OptionalStateType<StructStateType<hugeint_t, hugeint_t, hugeint_t>>;

	hugeint_t months;
	hugeint_t days;
	hugeint_t micros;
	bool is_set;

	void Add(hugeint_t input_months, hugeint_t input_days, hugeint_t input_micros) {
		months = Hugeint::Add(months, input_months);
		days = Hugeint::Add(days, input_days);
		micros = Hugeint::Add(micros, input_micros);
		is_set = true;
	}

	void AddRepeated(hugeint_t input_months, hugeint_t input_days, hugeint_t input_micros, idx_t count) {
		if (count == 0) {
			return;
		}
		const auto multiplier = Hugeint::Convert(count);
		Add(Hugeint::Multiply(input_months, multiplier), Hugeint::Multiply(input_days, multiplier),
		    Hugeint::Multiply(input_micros, multiplier));
	}
};

//! Keep intermediate totals wide and preserve the independent calendar components
struct IntervalSumOperation {
	template <class INPUT_TYPE, class STATE, class OP>
	static void Operation(STATE &state, const INPUT_TYPE &input, AggregateUnaryInput &) {
		state.Add(Hugeint::Convert(input.months), Hugeint::Convert(input.days), Hugeint::Convert(input.micros));
	}

	template <class INPUT_TYPE, class STATE, class OP>
	static void ConstantOperation(STATE &state, const INPUT_TYPE &input, AggregateUnaryInput &, idx_t count) {
		state.AddRepeated(Hugeint::Convert(input.months), Hugeint::Convert(input.days), Hugeint::Convert(input.micros),
		                  count);
	}

	template <class STATE, class OP>
	static void Combine(const STATE &source, STATE &target, AggregateInputData &) {
		if (source.is_set) {
			target.Add(source.months, source.days, source.micros);
		}
	}

	template <class STATE, class OP>
	static void RepeatedCombine(const STATE &source, STATE &target, AggregateInputData &, idx_t count) {
		if (source.is_set) {
			target.AddRepeated(source.months, source.days, source.micros, count);
		}
	}

	template <class T, class STATE>
	static void Finalize(STATE &state, T &target, AggregateFinalizeData &finalize_data) {
		if (!state.is_set) {
			finalize_data.ReturnNull();
		} else if (!Hugeint::TryCast(state.months, target.months) || !Hugeint::TryCast(state.days, target.days) ||
		           !Hugeint::TryCast(state.micros, target.micros)) {
			throw OutOfRangeException("Overflow in SUM of INTERVAL: the result does not fit in INTERVAL");
		}
	}

	static bool IgnoreNull() {
		return true;
	}
};

//! The sum of a DECIMAL is a DECIMAL(38) - finalizing throws if the sum does not fit in it
template <class OP>
struct DecimalSumOperation : public OP {
	template <class T, class STATE>
	static void Finalize(STATE &state, T &target, AggregateFinalizeData &finalize_data) {
		if (!state.is_set) {
			finalize_data.ReturnNull();
			return;
		}
		target = state.value;
		const auto &max_value = Hugeint::POWERS_OF_TEN[Decimal::MAX_WIDTH_INT128];
		if (target >= max_value || target <= -max_value) {
			throw OutOfRangeException("Overflow in SUM of DECIMAL: the result does not fit in DECIMAL(%d)",
			                          Decimal::MAX_WIDTH_INT128);
		}
	}
};

//! Binds the regular sum that sum_no_overflow is a specialized implementation of
pair<BoundAggregateFunction, unique_ptr<FunctionData>> BindLogicalSum(FunctionBinder &binder,
                                                                      vector<unique_ptr<Expression>> &arguments) {
	auto &context = binder.context;
	auto &entry = Catalog::GetEntry<AggregateFunctionCatalogEntry>(
	    context, QualifiedName(Identifier::SystemCatalog(), Identifier::DefaultSchema(), Identifier("sum")));
	vector<pair<Identifier, unique_ptr<Expression>>> keyword_args;
	auto selection = FunctionBinder::SelectFunction(context, entry.functions, {arguments, keyword_args}, false,
	                                                binder.FixedDecimalWidthLimit());
	if (!selection.IsSuccess()) {
		selection.GetError().Throw();
	}
	return binder.ResolveAggregateFunction(selection.GetBinding(), arguments, keyword_args);
}

void SumNoOverflowSerialize(Serializer &serializer, const optional_ptr<const FunctionData> bind_data,
                            const BoundAggregateFunction &function) {
	// record whether the implementation was installed without a statistics proof (bound by name)
	serializer.WritePropertyWithDefault<bool>(100, "fallible",
	                                          function.GetErrorMode() == FunctionErrors::CAN_THROW_RUNTIME_ERROR);
}

bool TryUseNoOverflowSum(BoundAggregateFunction &function, bool checked);

unique_ptr<FunctionData> SumNoOverflowDeserialize(Deserializer &deserializer, BoundAggregateFunction &function) {
	bool fallible = false;
	deserializer.ReadPropertyWithExplicitDefault<bool>(100, "fallible", fallible, false);
	auto &context = deserializer.Get<ClientContext &>();
	auto &return_type = deserializer.Get<const LogicalType &>();
	auto &children = deserializer.Get<const const_expression_list_t &>();
	vector<unique_ptr<Expression>> arguments;
	for (auto &child : children) {
		arguments.push_back(child.get().Copy());
	}
	// the sum is rebound within the decimal width it was bound in
	const auto decimal_width_limit = DecimalWidthLimit::FromReturnType(return_type);
	FunctionBinder binder(context, &decimal_width_limit);
	auto logical = BindLogicalSum(binder, arguments);
	if (logical.second || (!return_type.IsAggregateState() && logical.first.GetReturnType() != return_type)) {
		throw SerializationException("Cannot reconstruct the logical sum signature");
	}
	if (!TryUseNoOverflowSum(logical.first, fallible)) {
		throw SerializationException("Cannot reconstruct the no-overflow sum implementation");
	}
	function = std::move(logical.first);
	function.SetReturnType(return_type);
	return nullptr;
}

unique_ptr<FunctionData> SumNoOverflowBind(BindAggregateFunctionInput &input);

template <class INPUT_TYPE, class OP>
AggregateFunction GetSumAggregateNoOverflow(const LogicalType &input_type) {
	auto function = AggregateFunction::UnaryAggregate<SumState<int64_t>, INPUT_TYPE, hugeint_t, OP>(
	    input_type, LogicalType::HUGEINT);
	function.GetSignature().GetParameter(0).SetName("arg");
	function.SetName("sum_no_overflow");
	function.SetOrderDependent(AggregateOrderDependent::NOT_ORDER_DEPENDENT);
	function.SetBindCallback(SumNoOverflowBind);
	function.SetSerializeCallback(SumNoOverflowSerialize);
	function.SetDeserializeCallback(SumNoOverflowDeserialize);
	if constexpr (std::is_same<OP, CheckedIntegerSumOperation>::value) {
		function.SetFallible();
	}
	return function;
}

//! The checked variant throws when the sum overflows the int64 accumulator, it shares the state layout
AggregateFunction GetSumAggregateNoOverflow(PhysicalType type, bool checked = false) {
	switch (type) {
	case PhysicalType::INT32:
		return checked ? GetSumAggregateNoOverflow<int32_t, CheckedIntegerSumOperation>(LogicalType::INTEGER)
		               : GetSumAggregateNoOverflow<int32_t, IntegerSumOperation>(LogicalType::INTEGER);
	case PhysicalType::INT64:
		return checked ? GetSumAggregateNoOverflow<int64_t, CheckedIntegerSumOperation>(LogicalType::BIGINT)
		               : GetSumAggregateNoOverflow<int64_t, IntegerSumOperation>(LogicalType::BIGINT);
	default:
		throw BinderException("Unsupported internal type for sum_no_overflow");
	}
}

//! Swaps in the int64 accumulator but keeps the bound signature (e.g. DECIMAL(15,2) -> DECIMAL(38,2)), so that binding
//! sum_no_overflow by that signature (e.g. to finalize an exported state) yields the same state layout
bool TryUseNoOverflowSum(BoundAggregateFunction &function, bool checked) {
	const auto internal_type = function.GetArguments()[0].InternalType();
	if (internal_type != PhysicalType::INT32 && internal_type != PhysicalType::INT64) {
		return false;
	}
	auto arguments = function.GetArguments();
	auto return_type = function.GetReturnType();
	function.ReplaceImplementation(GetSumAggregateNoOverflow(internal_type, checked));
	function.GetArguments() = std::move(arguments);
	function.SetReturnType(std::move(return_type));
	return true;
}

AggregateFunction GetSumAggregateNoOverflowDecimal() {
	AggregateFunction aggr({}, LogicalTypeId::DECIMAL, nullptr, nullptr, nullptr, nullptr, nullptr,
	                       FunctionNullHandling::DEFAULT_NULL_HANDLING, AggregateFunction::NoClusterUpdate(),
	                       SumNoOverflowBind);
	aggr.GetSignature().AddParameter("arg", LogicalTypeId::DECIMAL);
	aggr.SetSerializeCallback(SumNoOverflowSerialize);
	aggr.SetDeserializeCallback(SumNoOverflowDeserialize);
	return aggr;
}

//! Binding sum_no_overflow by name (e.g. when re-binding an exported aggregate state) delegates to the regular sum,
//! with the no-overflow implementation swapped in as statistics propagation does
unique_ptr<FunctionData> SumNoOverflowBind(BindAggregateFunctionInput &input) {
	auto binder = input.NestedFunctionBinder();
	auto logical = BindLogicalSum(binder, input.GetArguments());
	// bound by name there is no statistics proof that the int64 accumulator cannot overflow
	TryUseNoOverflowSum(logical.first, true);
	input.GetBoundFunction() = std::move(logical.first);
	return std::move(logical.second);
}

unique_ptr<BaseStatistics> SumPropagateStats(ClientContext &context, BoundAggregateExpression &expr,
                                             AggregateStatisticsInput &input) {
	auto &numeric_stats = input.child_stats[0];
	auto internal_type = numeric_stats.GetType().InternalType();
	auto bounds = SumAccumulatorBounds::TryGet(input);
	if (internal_type == PhysicalType::INT128) {
		bool cannot_overflow = bounds.has_value();
		if (cannot_overflow && expr.GetReturnType().id() == LogicalTypeId::DECIMAL) {
			const auto decimal_limit = Hugeint::POWERS_OF_TEN[Decimal::MAX_WIDTH_DECIMAL];
			cannot_overflow = bounds->min > -decimal_limit && bounds->max < decimal_limit;
		}
		expr.FunctionMutable().SetErrorMode(cannot_overflow ? FunctionErrors::CANNOT_ERROR
		                                                    : FunctionErrors::CAN_THROW_RUNTIME_ERROR);
		if (cannot_overflow &&
		    NumericStats::Min(numeric_stats).GetValueUnsafe<hugeint_t>() >=
		        hugeint_t(NumericLimits<int64_t>::Minimum()) &&
		    NumericStats::Max(numeric_stats).GetValueUnsafe<hugeint_t>() <=
		        hugeint_t(NumericLimits<int64_t>::Maximum())) {
			// only the update callbacks change: the state, the result type and the finalize stay the same
			auto narrow =
			    AggregateFunction::UnaryAggregate<SumState<hugeint_t>, hugeint_t, hugeint_t, NarrowHugeintSumOperation>(
			        LogicalType::HUGEINT, LogicalType::HUGEINT);
			auto &function = expr.FunctionMutable();
			function.SetStateUpdateCallback(narrow.GetStateUpdateCallback());
			function.SetStateClusterUpdateCallback(narrow.GetStateClusterUpdateCallback());
		}
	}
	if (!bounds) {
		return nullptr;
	}

	// Replace with fast implementation when possible
	if (bounds->min > NumericLimits<int64_t>::Minimum() && bounds->max < NumericLimits<int64_t>::Maximum()) {
		TryUseNoOverflowSum(expr.FunctionMutable(), false);
	}

	// Propagate stats.
	auto result = NumericStats::CreateEmpty(expr.GetReturnType()).ToUnique();
	NumericStats::SetMin(*result, Value::HUGEINT(bounds->min));
	NumericStats::SetMax(*result, Value::HUGEINT(bounds->max));
	result->Set(StatsInfo::CAN_HAVE_NULL_AND_VALID_VALUES);
	return result;
}

unique_ptr<BaseStatistics> CountIfPropagateStats(ClientContext &context, BoundAggregateExpression &expr,
                                                 AggregateStatisticsInput &input) {
	auto bounds = SumAccumulatorBounds::TryGet(input);
	if (!bounds) {
		return nullptr;
	}
	// a count: empty, all-NULL and all-FALSE groups count 0, so the lower bound is always 0
	auto result = NumericStats::CreateEmpty(expr.GetReturnType()).ToUnique();
	NumericStats::SetMin(*result, Value::HUGEINT(0));
	NumericStats::SetMax(*result, Value::HUGEINT(MaxValue(bounds->max, hugeint_t(0))));
	result->Set(StatsInfo::CAN_HAVE_NULL_AND_VALID_VALUES);
	return result;
}

AggregateFunction GetSumAggregate(PhysicalType type) {
	switch (type) {
	case PhysicalType::BOOL: {
		auto function = AggregateFunction::UnaryAggregate<SumState<int64_t>, bool, hugeint_t, IntegerSumOperation>(
		    LogicalType::BOOLEAN, LogicalType::HUGEINT);
		function.GetSignature().GetParameter(0).SetName("arg");
		function.SetStatisticsCallback(SumPropagateStats);
		function.SetOrderDependent(AggregateOrderDependent::NOT_ORDER_DEPENDENT);
		return function;
	}
	case PhysicalType::INT16: {
		auto function = AggregateFunction::UnaryAggregate<SumState<int64_t>, int16_t, hugeint_t, IntegerSumOperation>(
		    LogicalType::SMALLINT, LogicalType::HUGEINT);
		function.GetSignature().GetParameter(0).SetName("arg");
		function.SetStatisticsCallback(SumPropagateStats);
		function.SetOrderDependent(AggregateOrderDependent::NOT_ORDER_DEPENDENT);
		return function;
	}

	case PhysicalType::INT32: {
		auto function =
		    AggregateFunction::UnaryAggregate<SumState<hugeint_t>, int32_t, hugeint_t, SumToHugeintOperation>(
		        LogicalType::INTEGER, LogicalType::HUGEINT);
		function.GetSignature().GetParameter(0).SetName("arg");
		function.SetStatisticsCallback(SumPropagateStats);
		function.SetOrderDependent(AggregateOrderDependent::NOT_ORDER_DEPENDENT);
		return function;
	}
	case PhysicalType::INT64: {
		auto function =
		    AggregateFunction::UnaryAggregate<SumState<hugeint_t>, int64_t, hugeint_t, SumToHugeintOperation>(
		        LogicalType::BIGINT, LogicalType::HUGEINT);
		function.GetSignature().GetParameter(0).SetName("arg");
		function.SetStatisticsCallback(SumPropagateStats);
		function.SetOrderDependent(AggregateOrderDependent::NOT_ORDER_DEPENDENT);
		return function;
	}
	case PhysicalType::INT128: {
		auto function =
		    AggregateFunction::UnaryAggregate<SumState<hugeint_t>, hugeint_t, hugeint_t, HugeintSumOperation>(
		        LogicalType::HUGEINT, LogicalType::HUGEINT);
		function.GetSignature().GetParameter(0).SetName("arg");
		function.SetStatisticsCallback(SumPropagateStats);
		function.SetOrderDependent(AggregateOrderDependent::NOT_ORDER_DEPENDENT);
		function.SetFallible(); // adding HUGEINT values to the HUGEINT accumulator throws on overflow
		return function;
	}
	case PhysicalType::UINT128: {
		auto function =
		    AggregateFunction::UnaryAggregate<SumState<uhugeint_t>, uhugeint_t, uhugeint_t, UhugeintSumOperation>(
		        LogicalType::UHUGEINT, LogicalType::UHUGEINT);
		function.GetSignature().GetParameter(0).SetName("arg");
		function.SetOrderDependent(AggregateOrderDependent::NOT_ORDER_DEPENDENT);
		function.SetFallible(); // adding UHUGEINT values to the UHUGEINT accumulator throws on overflow
		return function;
	}
	default:
		throw InternalException("Unimplemented sum aggregate");
	}
}

AggregateFunction GetWideDecimalSumAggregate();

template <class INPUT_TYPE, class OP>
AggregateFunction GetDecimalSumAggregate(const LogicalType &input_type) {
	auto function =
	    AggregateFunction::UnaryAggregate<SumState<hugeint_t>, INPUT_TYPE, hugeint_t, DecimalSumOperation<OP>>(
	        input_type, LogicalType::HUGEINT);
	function.GetSignature().GetParameter(0).SetName("arg");
	function.SetStatisticsCallback(SumPropagateStats);
	function.SetOrderDependent(AggregateOrderDependent::NOT_ORDER_DEPENDENT);
	return function;
}

AggregateFunction GetDecimalSumAggregate(PhysicalType type) {
	switch (type) {
	case PhysicalType::INT32:
		return GetDecimalSumAggregate<int32_t, SumToHugeintOperation>(LogicalType::INTEGER);
	case PhysicalType::INT64:
		return GetDecimalSumAggregate<int64_t, SumToHugeintOperation>(LogicalType::BIGINT);
	case PhysicalType::INT128: {
		auto function = GetDecimalSumAggregate<hugeint_t, HugeintSumOperation>(LogicalType::HUGEINT);
		// wide decimal sums overflow the HUGEINT accumulator and the DECIMAL(38) bound in finalize - narrower
		// widths accumulate at most 2^64 values of less than 10^18, which stays below both limits
		function.SetFallible();
		return function;
	}
	default:
		// the sum of smaller decimals is accumulated in an int64_t, which always fits in a DECIMAL(38)
		return GetSumAggregate(type);
	}
}

//! The digits a wide decimal sum adds to the width of its input, enough for the sum of 2^64 values
static constexpr uint32_t WIDE_SUM_EXTRA_DIGITS = 20;

unique_ptr<FunctionData> BindDecimalSum(BindAggregateFunctionInput &input) {
	auto &function = input.GetBoundFunction();
	auto &arguments = input.GetArguments();
	auto decimal_type = BindDecimalArgument(input.GetClientContext(), arguments[0], "sum");
	if (decimal_type.InternalType() == PhysicalType::VARCHAR) {
		// wide decimals sum their BIGNUM blobs exactly: 20 more digits hold the sum of any number of rows (below 2^64)
		const auto input_width = DecimalType::GetWidth(decimal_type);
		const auto result_width = input.GetDecimalWidthLimit().CheckedWidth(idx_t(input_width) + WIDE_SUM_EXTRA_DIGITS,
		                                                                    input_width, "The sum");
		function.ReplaceImplementation(GetWideDecimalSumAggregate());
		function.SetName("sum");
		function.GetArguments()[0] = decimal_type;
		function.SetReturnType(LogicalType::DECIMAL(result_width, DecimalType::GetScale(decimal_type)));
		function.SetOrderDependent(AggregateOrderDependent::NOT_ORDER_DEPENDENT);
		return nullptr;
	}
	function.ReplaceImplementation(GetDecimalSumAggregate(decimal_type.InternalType()));
	function.SetName("sum");
	function.GetArguments()[0] = decimal_type;
	function.SetReturnType(LogicalType::DECIMAL(Decimal::MAX_WIDTH_INT128, DecimalType::GetScale(decimal_type)));
	function.SetOrderDependent(AggregateOrderDependent::NOT_ORDER_DEPENDENT);
	return nullptr;
}

struct BignumState {
	bool is_set;
	//! Whether the sum has outgrown the hugeint_t accumulator and lives in the arena-allocated wide value
	bool is_wide;
	//! The sum while it fits a hugeint_t
	hugeint_t small;
	//! The sum once it does not
	BignumIntermediate wide;
};

struct BignumOperation {
	//! The magnitude of an input of at most 16 bytes as a hugeint_t; false when it does not fit
	static bool TryGetSmall(const BignumIntermediate &input, hugeint_t &result) {
		if (input.size > 2 * BignumLimb::BYTES) {
			return false;
		}
		const int64_t end = input.size;
		uint64_t lo = BignumLimb::LoadAbsolute(input.data, input.is_negative, end);
		uint64_t hi =
		    BignumLimb::LoadAbsolute(input.data, input.is_negative, end - static_cast<int64_t>(BignumLimb::BYTES));
		if (hi >> 63) {
			// a magnitude of 2^127 or more
			return false;
		}
		if (input.is_negative) {
			// two's complement of the magnitude
			hi = ~hi + (lo == 0);
			lo = ~lo + 1;
		}
		result = hugeint_t(static_cast<int64_t>(hi), lo);
		return true;
	}

	//! Writes a hugeint_t as a BIGNUM blob and returns its size; blob needs room for 16 + header bytes
	static idx_t EncodeSmall(hugeint_t value, char *blob) {
		const bool is_negative = value.upper < 0;
		uint64_t hi = static_cast<uint64_t>(value.upper);
		uint64_t lo = value.lower;
		if (is_negative) {
			hi = ~hi + (lo == 0);
			lo = ~lo + 1;
		}
		const idx_t byte_count = BignumLimb::ByteCount(hi, lo);
		Bignum::SetHeader(blob, byte_count, is_negative);
		BignumLimb::StoreMagnitude(reinterpret_cast<data_ptr_t>(blob + Bignum::BIGNUM_HEADER_SIZE), byte_count, hi, lo,
		                           is_negative);
		return byte_count + Bignum::BIGNUM_HEADER_SIZE;
	}

	//! Adds a hugeint_t to the wide value
	static void AddSmallToWide(BignumState &state, hugeint_t value, ArenaAllocator &allocator) {
		char blob[2 * BignumLimb::BYTES + Bignum::BIGNUM_HEADER_SIZE];
		const auto size = EncodeSmall(value, blob);
		BignumIntermediate rhs(reinterpret_cast<uint8_t *>(blob), size);
		state.wide.AddInPlace(allocator, rhs);
	}

	//! Moves the sum from the hugeint_t accumulator to the wide value
	static void Widen(BignumState &state, ArenaAllocator &allocator) {
		D_ASSERT(!state.is_wide);
		state.wide.Initialize(allocator);
		AddSmallToWide(state, state.small, allocator);
		state.is_wide = true;
	}

	template <class INPUT_TYPE, class STATE, class OP>
	static void ConstantOperation(STATE &state, const INPUT_TYPE &input, AggregateUnaryInput &unary_input,
	                              idx_t count) {
		hugeint_t value;
		hugeint_t total;
		if (!state.is_wide && TryGetSmall(BignumIntermediate(input), value) &&
		    Hugeint::TryMultiply(value, hugeint_t(static_cast<int64_t>(count)), total) &&
		    Hugeint::TryAddInPlace(state.small, total)) {
			state.is_set = true;
			return;
		}
		for (idx_t i = 0; i < count; i++) {
			Operation<INPUT_TYPE, STATE, OP>(state, input, unary_input);
		}
	}

	template <class INPUT_TYPE, class STATE, class OP>
	static void Operation(STATE &state, const INPUT_TYPE &input, AggregateUnaryInput &unary_input) {
		const BignumIntermediate rhs(input);
		state.is_set = true;
		if (!state.is_wide) {
			hugeint_t value;
			if (TryGetSmall(rhs, value) && Hugeint::TryAddInPlace(state.small, value)) {
				return;
			}
			Widen(state, unary_input.input.allocator);
		}
		state.wide.AddInPlace(unary_input.input.allocator, rhs);
	}

	template <class STATE, class OP>
	static void Combine(const STATE &source, STATE &target, AggregateInputData &input) {
		if (!source.is_set) {
			return;
		}
		if (!target.is_set) {
			// the target is still zero: a plain add, the small sum is copied, the wide one needs its own allocation
			target.is_set = true;
		}
		if (!target.is_wide) {
			if (!source.is_wide && Hugeint::TryAddInPlace(target.small, source.small)) {
				return;
			}
			Widen(target, input.allocator);
		}
		if (source.is_wide) {
			target.wide.AddInPlace(input.allocator, source.wide);
		} else {
			AddSmallToWide(target, source.small, input.allocator);
		}
	}

	template <class TARGET_TYPE, class STATE>
	static void Finalize(STATE &state, TARGET_TYPE &target, AggregateFinalizeData &finalize_data) {
		// the state is only read: it is exported while other threads may still read it
		if (!state.is_set) {
			finalize_data.ReturnNull();
		} else if (state.is_wide) {
			target = state.wide.ToBignum(finalize_data.input.allocator);
		} else {
			auto blob = reinterpret_cast<char *>(
			    finalize_data.input.allocator.Allocate(2 * BignumLimb::BYTES + Bignum::BIGNUM_HEADER_SIZE));
			const auto size = EncodeSmall(state.small, blob);
			target = bignum_t(string_t(blob, UnsafeNumericCast<uint32_t>(size)));
		}
	}

	static bool IgnoreNull() {
		return true;
	}
};

//! The BIGNUM sum states are exported as the BIGNUM blob of their sum, NULL for an empty state
AggregateStateLayout BignumSumStateLayout(AggregateLayoutInput &input) {
	return AggregateStateLayout(LogicalType::BIGNUM, AlignValue<idx_t>(sizeof(BignumState)));
}

void BignumSumExportState(Vector &state_vector, AggregateFinalizeInputData &, Vector &result, idx_t count,
                          idx_t offset) {
	auto states = state_vector.Values<BignumState *>();
	auto writer = FlatVector::Writer<string_t>(result, count, offset);
	for (idx_t i = 0; i < count; i++) {
		auto &state = *states[i].GetValue();
		if (!state.is_set) {
			writer.WriteNull();
			continue;
		}
		if (state.is_wide) {
			BignumAggregates::WriteBignum(state.wide, writer);
		} else {
			char blob[2 * BignumLimb::BYTES + Bignum::BIGNUM_HEADER_SIZE];
			const auto size = BignumOperation::EncodeSmall(state.small, blob);
			writer.WriteValue(string_t(blob, UnsafeNumericCast<uint32_t>(size)));
		}
	}
}

void BignumSumImportState(AggregateImportInputData &input) {
	auto entries = input.input_vec.Values<string_t>();
	for (idx_t i = 0; i < entries.size(); i++) {
		auto &state = *reinterpret_cast<BignumState *>(input.dest_buffer + i * input.layout.total_state_size);
		const auto entry = entries[i];
		state.is_set = entry.IsValid();
		state.is_wide = false;
		state.small = 0;
		if (!state.is_set) {
			continue;
		}
		const bignum_t value(entry.GetValue());
		if (BignumOperation::TryGetSmall(BignumIntermediate(value), state.small)) {
			continue;
		}
		state.is_wide = true;
		state.wide = BignumAggregates::ImportBignum(value.data, input.allocator);
	}
}

//! Sums wide decimals as BIGNUMs, the result must still fit the width of the result decimal
struct WideDecimalSumOperation : public BignumOperation {
	template <class TARGET_TYPE, class STATE>
	static void Finalize(STATE &state, TARGET_TYPE &target, AggregateFinalizeData &finalize_data) {
		BignumOperation::Finalize<TARGET_TYPE, STATE>(state, target, finalize_data);
		if (!state.is_set) {
			return;
		}
		// the result width holds the sum of 2^64 rows, but an imported state can carry any value
		const auto &result_type = finalize_data.result.GetType();
		if (!DecimalHelper<bignum_t>::FitsWidth(target, DecimalType::GetWidth(result_type))) {
			throw OutOfRangeException("Overflow in SUM of DECIMAL: the result does not fit in %s",
			                          result_type.ToString());
		}
	}
};

AggregateFunction GetWideDecimalSumAggregate() {
	auto function = AggregateFunction::UnaryAggregate<BignumState, bignum_t, bignum_t, WideDecimalSumOperation>(
	    LogicalTypeId::DECIMAL, LogicalTypeId::DECIMAL);
	function.SetOrderDependent(AggregateOrderDependent::NOT_ORDER_DEPENDENT);
	function.SetFallible(); // the finalize throws when the sum does not fit the width of the result
	function.SetStateExportCallbacks(BignumSumStateLayout, BignumSumExportState, BignumSumImportState);
	return function;
}

} // namespace

AggregateFunctionSet SumFun::GetFunctions() {
	AggregateFunctionSet sum;
	// decimal
	AggregateFunction decimal_sum({}, LogicalTypeId::DECIMAL, nullptr, nullptr, nullptr, nullptr, nullptr,
	                              FunctionNullHandling::DEFAULT_NULL_HANDLING, nullptr, BindDecimalSum);
	decimal_sum.GetSignature().AddParameter("arg", LogicalTypeId::DECIMAL);
	sum.AddFunction(decimal_sum);
	sum.AddFunction(GetSumAggregate(PhysicalType::BOOL));
	sum.AddFunction(GetSumAggregate(PhysicalType::INT16));
	sum.AddFunction(GetSumAggregate(PhysicalType::INT32));
	sum.AddFunction(GetSumAggregate(PhysicalType::INT64));
	sum.AddFunction(GetSumAggregate(PhysicalType::INT128));
	sum.AddFunction(GetSumAggregate(PhysicalType::UINT128));
	auto sum_double = AggregateFunction::UnaryAggregate<SumState<double>, double, double, NumericSumOperation>(
	    LogicalType::DOUBLE, LogicalType::DOUBLE);
	sum_double.GetSignature().GetParameter(0).SetName("arg");
	sum.AddFunction(sum_double);
	auto sum_interval =
	    AggregateFunction::UnaryAggregate<IntervalSumState, interval_t, interval_t, IntervalSumOperation>(
	        LogicalType::INTERVAL, LogicalType::INTERVAL);
	sum_interval.GetSignature().GetParameter(0).SetName("arg");
	sum_interval.SetOrderDependent(AggregateOrderDependent::NOT_ORDER_DEPENDENT);
	sum_interval.SetFallible();
	sum.AddFunction(sum_interval);
	auto sum_bignum = AggregateFunction::UnaryAggregate<BignumState, bignum_t, bignum_t, BignumOperation>(
	    LogicalType::BIGNUM, LogicalType::BIGNUM);
	sum_bignum.GetSignature().GetParameter(0).SetName("arg");
	sum_bignum.SetStateExportCallbacks(BignumSumStateLayout, BignumSumExportState, BignumSumImportState);
	sum.AddFunction(sum_bignum);
	return sum;
}

AggregateFunction CountIfFun::GetFunction() {
	auto function = AggregateFunction::UnaryAggregate<int64_t, bool, hugeint_t, CountIfOperation>(LogicalType::BOOLEAN,
	                                                                                              LogicalType::HUGEINT);
	function.GetSignature().GetParameter(0).SetName("arg");
	function.SetStatisticsCallback(CountIfPropagateStats);
	function.SetOrderDependent(AggregateOrderDependent::NOT_ORDER_DEPENDENT);
	// like count, the result on empty input is 0 rather than NULL
	function.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
	return function;
}

AggregateFunctionSet SumNoOverflowFun::GetFunctions() {
	AggregateFunctionSet sum_no_overflow;
	sum_no_overflow.AddFunction(GetSumAggregateNoOverflow(PhysicalType::INT32));
	sum_no_overflow.AddFunction(GetSumAggregateNoOverflow(PhysicalType::INT64));
	sum_no_overflow.AddFunction(GetSumAggregateNoOverflowDecimal());
	return sum_no_overflow;
}

AggregateFunction KahanSumFun::GetFunction() {
	auto fun = AggregateFunction::UnaryAggregate<KahanSumState, double, double, KahanSumOperation>(LogicalType::DOUBLE,
	                                                                                               LogicalType::DOUBLE);
	fun.GetSignature().GetParameter(0).SetName("arg");
	return fun;
}

} // namespace duckdb
