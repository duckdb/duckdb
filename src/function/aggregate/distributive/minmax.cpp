#include "duckdb/function/aggregate_function_input.hpp"
#include "duckdb/function/aggregate_function_helpers.hpp"
#include "duckdb/parser/expression/function_expression.hpp"
#include "duckdb/catalog/catalog_entry/aggregate_function_catalog_entry.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/function/aggregate_state_layout.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/type_visitor.hpp"
#include "duckdb/common/normalize_intervals.hpp"
#include "duckdb/common/operator/aggregate_operators.hpp"
#include "duckdb/common/operator/comparison_operators.hpp"
#include "duckdb/common/types/null_value.hpp"
#include "duckdb/common/vector_operations/vector_operations.hpp"
#include "duckdb/function/aggregate/distributive_functions.hpp"
#include "duckdb/function/aggregate/distributive_function_utils.hpp"
#include "duckdb/function/aggregate/minmax_n_helpers.hpp"
#include "duckdb/function/aggregate/sort_key_helpers.hpp"
#include "duckdb/function/function_binder.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/planner/expression.hpp"
#include "duckdb/planner/expression/bound_comparison_expression.hpp"
#include "duckdb/planner/expression/bound_aggregate_expression.hpp"
#include "duckdb/planner/expression_binder.hpp"
#include "duckdb/main/settings/sql.hpp"

namespace duckdb {

namespace {

template <class T>
struct MinMaxState {
	using value_type = T;
	//! The value is exported with the aggregate's return type (e.g. DATE or UUID instead of the physical type)
	using STATE_TYPE = OptionalStateType<StateTypedValue<T, StateReturnType>>;
	T value;
	bool is_set;
};

template <class OP>
static AggregateFunction GetUnaryAggregate(const LogicalType &type) {
	switch (type.InternalType()) {
	case PhysicalType::BOOL:
		return AggregateFunction::UnaryAggregate<MinMaxState<int8_t>, int8_t, int8_t, OP>(type, type);
	case PhysicalType::INT8:
		return AggregateFunction::UnaryAggregate<MinMaxState<int8_t>, int8_t, int8_t, OP>(type, type);
	case PhysicalType::INT16:
		return AggregateFunction::UnaryAggregate<MinMaxState<int16_t>, int16_t, int16_t, OP>(type, type);
	case PhysicalType::INT32:
		return AggregateFunction::UnaryAggregate<MinMaxState<int32_t>, int32_t, int32_t, OP>(type, type);
	case PhysicalType::INT64:
		return AggregateFunction::UnaryAggregate<MinMaxState<int64_t>, int64_t, int64_t, OP>(type, type);
	case PhysicalType::UINT8:
		return AggregateFunction::UnaryAggregate<MinMaxState<uint8_t>, uint8_t, uint8_t, OP>(type, type);
	case PhysicalType::UINT16:
		return AggregateFunction::UnaryAggregate<MinMaxState<uint16_t>, uint16_t, uint16_t, OP>(type, type);
	case PhysicalType::UINT32:
		return AggregateFunction::UnaryAggregate<MinMaxState<uint32_t>, uint32_t, uint32_t, OP>(type, type);
	case PhysicalType::UINT64:
		return AggregateFunction::UnaryAggregate<MinMaxState<uint64_t>, uint64_t, uint64_t, OP>(type, type);
	case PhysicalType::INT128:
		return AggregateFunction::UnaryAggregate<MinMaxState<hugeint_t>, hugeint_t, hugeint_t, OP>(type, type);
	case PhysicalType::UINT128:
		return AggregateFunction::UnaryAggregate<MinMaxState<uhugeint_t>, uhugeint_t, uhugeint_t, OP>(type, type);
	case PhysicalType::FLOAT:
		return AggregateFunction::UnaryAggregate<MinMaxState<float>, float, float, OP>(type, type);
	case PhysicalType::DOUBLE:
		return AggregateFunction::UnaryAggregate<MinMaxState<double>, double, double, OP>(type, type);
	case PhysicalType::INTERVAL:
		return AggregateFunction::UnaryAggregate<MinMaxState<interval_t>, interval_t, interval_t, OP>(type, type);
	default:
		throw InternalException("Unimplemented type for min/max aggregate");
	}
}

struct MinMaxBase {
	template <class INPUT_TYPE, class STATE, class OP>
	static void ConstantOperation(STATE &state, const INPUT_TYPE &input, AggregateUnaryInput &unary_input,
	                              idx_t count) {
		OP::template Operation<INPUT_TYPE, STATE, OP>(state, input, unary_input);
	}

	template <class INPUT_TYPE, class STATE, class OP>
	static void Operation(STATE &state, const INPUT_TYPE &input, AggregateUnaryInput &unary_input) {
		if (!state.is_set) {
			OP::template Assign<INPUT_TYPE, STATE>(state, input, unary_input.input);
			state.is_set = true;
		} else {
			OP::template Execute<INPUT_TYPE, STATE>(state, input, unary_input.input);
		}
	}

	static bool IgnoreNull() {
		return true;
	}
};

template <class REDUCE_OP>
struct NumericMinMaxBase : public MinMaxBase, public ClusteredStateCopy {
	template <class INPUT_TYPE, class STATE>
	static void Assign(STATE &state, INPUT_TYPE input, AggregateInputData &) {
		state.value = input;
	}

	template <class INPUT_TYPE, class STATE>
	static void UpdateClusteredLocal(STATE &local, const INPUT_TYPE &input) {
		if (!local.is_set) {
			local.value = input;
			local.is_set = true;
		} else {
			local.value = REDUCE_OP::template Operation<INPUT_TYPE>(local.value, input);
		}
	}

	template <class INPUT_TYPE, class STATE>
	static void UpdateClusteredLocal(STATE &local, const INPUT_TYPE &input, idx_t count) {
		if (count != 0) {
			UpdateClusteredLocal(local, input);
		}
	}
	template <class INPUT_TYPE, class STATE>
	static void Execute(STATE &state, INPUT_TYPE input, AggregateInputData &) {
		state.value = REDUCE_OP::template Operation<INPUT_TYPE>(state.value, input);
	}

	template <class STATE, class OP>
	static void Combine(const STATE &source, STATE &target, AggregateInputData &) {
		if (!source.is_set) {
			return;
		}
		if (!target.is_set) {
			target = source;
		} else {
			using value_type = decltype(target.value);
			target.value = REDUCE_OP::template Operation<value_type>(target.value, source.value);
		}
	}

	template <class STATE, class OP>
	static void RepeatedCombine(const STATE &source, STATE &target, AggregateInputData &input, idx_t count) {
		if (count == 0) {
			return;
		}
		Combine<STATE, OP>(source, target, input);
	}
};

using MinOperation = NumericMinMaxBase<Min>;
using MaxOperation = NumericMinMaxBase<Max>;

//! Shared state layout for both MinMaxStringState and MinMaxSortKeyState.
//! Stores a string_t value (regular string or sort key blob) with power-of-two allocation reuse.
struct BaseMinMaxStringState {
	string_t value;
	bool is_set;
	//! Must be wide enough for NextPowerOfTwo(MAX_STRING_SIZE), which does not fit in a uint32_t
	idx_t alloc_size;

	void Assign(string_t input, AggregateInputData &input_data) {
		if (input.IsInlined()) {
			value = input;
			alloc_size = 0;
		} else {
			auto len = input.GetSize();
			char *ptr;
			if (alloc_size >= len) {
				ptr = value.GetDataWriteable();
			} else {
				alloc_size = NextPowerOfTwo(len);
				ptr = char_ptr_cast(input_data.allocator.Allocate(alloc_size));
			}
			memcpy(ptr, input.GetData(), len);
			value = string_t(ptr, UnsafeNumericCast<uint32_t>(len));
		}
	}
};

struct MinMaxStringState : BaseMinMaxStringState {
	//! The value is exported with the aggregate's return type - it can be e.g. a VARCHAR, BLOB or BIT value
	using STATE_TYPE = OptionalStateType<StateString<StateReturnType>>;
};

struct StringMinMaxBase : public MinMaxBase {
	template <class INPUT_TYPE, class STATE>
	static void Assign(STATE &state, INPUT_TYPE input, AggregateInputData &input_data) {
		state.Assign(input, input_data);
	}

	template <class T, class STATE>
	static void Finalize(STATE &state, T &target, AggregateFinalizeData &finalize_data) {
		if (!state.is_set) {
			finalize_data.ReturnNull();
		} else {
			target = StringVector::AddStringOrBlob(finalize_data.result, state.value);
		}
	}

	template <class STATE, class OP>
	static void Combine(const STATE &source, STATE &target, AggregateInputData &input_data) {
		if (!source.is_set) {
			// source is NULL, nothing to do
			return;
		}
		if (!target.is_set) {
			// target is NULL, use source value directly
			Assign(target, source.value, input_data);
			target.is_set = true;
		} else {
			OP::template Execute<string_t, STATE>(target, source.value, input_data);
		}
	}

	template <class STATE, class OP>
	static void RepeatedCombine(const STATE &source, STATE &target, AggregateInputData &input, idx_t count) {
		if (count == 0) {
			return;
		}
		Combine<STATE, OP>(source, target, input);
	}
};

template <class COMPARE>
struct StringMinMaxOperation : public StringMinMaxBase {
	template <class INPUT_TYPE, class STATE>
	static void Execute(STATE &state, INPUT_TYPE input, AggregateInputData &input_data) {
		if (COMPARE::template Operation<INPUT_TYPE>(input, state.value)) {
			Assign(state, input, input_data);
		}
	}
};

using MinOperationString = StringMinMaxOperation<LessThan>;
using MaxOperationString = StringMinMaxOperation<GreaterThan>;

template <OrderType ORDER_TYPE_TEMPLATED>
struct VectorMinMaxBase {
	static constexpr OrderType ORDER_TYPE = ORDER_TYPE_TEMPLATED;

	static bool IgnoreNull() {
		return true;
	}

	template <class INPUT_TYPE, class STATE>
	static void Assign(STATE &state, INPUT_TYPE input, AggregateInputData &input_data) {
		state.Assign(input, input_data);
	}

	template <class INPUT_TYPE, class STATE, class OP>
	static void Execute(STATE &state, INPUT_TYPE input, AggregateInputData &input_data) {
		if (!state.is_set) {
			Assign(state, input, input_data);
			state.is_set = true;
			return;
		}
		if (LessThan::Operation<INPUT_TYPE>(input, state.value)) {
			Assign(state, input, input_data);
		}
	}

	template <class STATE, class OP>
	static void Combine(const STATE &source, STATE &target, AggregateInputData &input_data) {
		if (!source.is_set) {
			// source is NULL, nothing to do
			return;
		}
		OP::template Execute<string_t, STATE, OP>(target, source.value, input_data);
	}

	template <class STATE, class OP>
	static void RepeatedCombine(const STATE &source, STATE &target, AggregateInputData &input, idx_t count) {
		if (count == 0) {
			return;
		}
		Combine<STATE, OP>(source, target, input);
	}

	template <class STATE>
	static void Finalize(STATE &state, AggregateFinalizeData &finalize_data) {
		if (!state.is_set) {
			finalize_data.ReturnNull();
		} else {
			CreateSortKeyHelpers::DecodeSortKey(state.value, finalize_data.result, finalize_data.result_idx,
			                                    OrderModifiers(ORDER_TYPE, OrderByNullType::NULLS_LAST));
		}
	}

	static unique_ptr<FunctionData> Bind(BindAggregateFunctionInput &input) {
		auto &function = input.GetBoundFunction();
		auto &arguments = input.GetArguments();
		function.GetArguments()[0] = arguments[0]->GetReturnType();
		function.SetReturnType(arguments[0]->GetReturnType());
		return nullptr;
	}
};

struct MinOperationVector : VectorMinMaxBase<OrderType::ASCENDING> {};

struct MaxOperationVector : VectorMinMaxBase<OrderType::DESCENDING> {};

template <OrderType ORDER>
struct MinMaxSortKeyState : BaseMinMaxStringState {
	using STATE_TYPE = OptionalStateType<StateSortKey<StateReturnType, ORDER>>;
};

template <typename OP>
static AggregateFunction GetMinMaxFunction(const LogicalType &type) {
	using STATE = MinMaxSortKeyState<OP::ORDER_TYPE>;
	auto result = AggregateFunction(
	    {type}, LogicalType::BLOB, AggregateFunction::StateSize<STATE>, AggregateFunction::StateInitialize<STATE, OP>,
	    AggregateSortKeyHelpers::UnaryUpdate<STATE, OP, OP::ORDER_TYPE, false>,
	    AggregateFunction::StateCombine<STATE, OP>, AggregateFunction::StateVoidFinalize<STATE, OP>,
	    FunctionNullHandling::DEFAULT_NULL_HANDLING, AggregateFunction::NoClusterUpdate(), OP::Bind, nullptr);
	AggregateFunction::WireStructStateType<STATE>(result);
	return result;
}

//! Encode the normalized comparison key followed by the original value's sort key.
//! The trailer identifies the start of the original key for finalization.
static void CreateNormalizedValueKey(const Vector &input, Vector &result, OrderType order_type = OrderType::ASCENDING) {
	const auto count = input.size();
	Vector normalized(input.GetType(), MaxValue<idx_t>(count, 1));
	normalized.Append(input, count);
	NormalizeIntervals(normalized, count);
	const OrderModifiers modifiers(OrderType::ASCENDING, OrderByNullType::NULLS_LAST);
	Vector normalized_key(LogicalType::BLOB, MaxValue<idx_t>(count, 1));
	Vector original_key(LogicalType::BLOB, MaxValue<idx_t>(count, 1));
	CreateSortKeyHelpers::CreateSortKeyWithValidity(normalized, normalized_key,
	                                                OrderModifiers(order_type, OrderByNullType::NULLS_LAST), count);
	CreateSortKeyHelpers::CreateSortKeyWithValidity(input, original_key, modifiers, count);
	UnifiedVectorFormat normalized_format, original_format;
	normalized_key.ToUnifiedFormat(normalized_format);
	original_key.ToUnifiedFormat(original_format);
	auto normalized_data = UnifiedVectorFormat::GetData<string_t>(normalized_format);
	auto original_data = UnifiedVectorFormat::GetData<string_t>(original_format);
	auto output = FlatVector::GetDataMutable<string_t>(result);
	auto validity = input.Validity();
	for (idx_t i = 0; i < count; i++) {
		if (!validity.IsValid(i)) {
			continue;
		}
		auto key = normalized_data[normalized_format.sel->get_index(i)];
		auto original = original_data[original_format.sel->get_index(i)];
		auto key_size = key.GetSize();
		string combined(key.GetData(), key_size);
		combined.append(original.GetData(), original.GetSize());
		combined.append(reinterpret_cast<const char *>(&key_size), sizeof(key_size));
		output[i] = StringVector::AddStringOrBlob(result, combined);
	}
	FlatVector::SetSize(result, count);
	FlatVector::CopyValidity(result, input, count);
}

static string_t OriginalValueKey(string_t key) {
	decltype(key.GetSize()) normalized_size;
	D_ASSERT(key.GetSize() >= sizeof(normalized_size));
	memcpy(&normalized_size, key.GetData() + key.GetSize() - sizeof(normalized_size), sizeof(normalized_size));
	D_ASSERT(normalized_size <= key.GetSize() - sizeof(normalized_size));
	return string_t(key.GetData() + normalized_size,
	                UnsafeNumericCast<uint32_t>(key.GetSize() - normalized_size - sizeof(normalized_size)));
}

template <class BASE>
struct NormalizedMinMaxOperation : BASE {
	template <class STATE>
	static void Finalize(STATE &state, AggregateFinalizeData &data) {
		if (!state.is_set) {
			data.ReturnNull();
			return;
		}
		CreateSortKeyHelpers::DecodeSortKey(OriginalValueKey(state.value), data.result, data.result_idx,
		                                    OrderModifiers(OrderType::ASCENDING, OrderByNullType::NULLS_LAST));
	}
};

template <class OP>
static void NormalizedMinMaxUpdate(Vector inputs[], AggregateInputData &input_data, idx_t input_count,
                                   Vector &state_vector, idx_t count) {
	D_ASSERT(input_count == 1);
	Vector keys(LogicalType::BLOB, MaxValue<idx_t>(count, 1));
	CreateNormalizedValueKey(inputs[0], keys, OP::ORDER_TYPE);
	UnifiedVectorFormat kdata, sdata;
	keys.ToUnifiedFormat(kdata);
	state_vector.ToUnifiedFormat(sdata);
	auto key_data = UnifiedVectorFormat::GetData<string_t>(kdata);
	auto states = UnifiedVectorFormat::GetData<MinMaxSortKeyState<OP::ORDER_TYPE> *>(sdata);
	auto validity = inputs[0].Validity();
	for (idx_t i = 0; i < count; i++) {
		if (!validity.IsValid(i)) {
			continue;
		}
		auto &state = *states[sdata.sel->get_index(i)];
		OP::template Execute<string_t, MinMaxSortKeyState<OP::ORDER_TYPE>, OP>(state, key_data[kdata.sel->get_index(i)],
		                                                                       input_data);
	}
}

//! Export the original value in the same logical form as ordinary MIN/MAX states.
template <OrderType ORDER>
static void NormalizedMinMaxExport(Vector &states, AggregateFinalizeInputData &, Vector &result, idx_t count,
                                   idx_t offset) {
	using STATE = MinMaxSortKeyState<ORDER>;
	auto entries = states.Values<STATE *>();
	for (idx_t i = 0; i < count; i++) {
		auto &state = *entries[i].GetValue();
		if (!state.is_set) {
			FlatVector::SetNull(result, offset + i, true);
			continue;
		}
		CreateSortKeyHelpers::DecodeSortKey(OriginalValueKey(state.value), result, offset + i,
		                                    OrderModifiers(OrderType::ASCENDING, OrderByNullType::NULLS_LAST));
	}
}

// Rebuild the comparison key when an exported value is imported.
template <OrderType ORDER>
static void NormalizedMinMaxImport(AggregateImportInputData &input) {
	using STATE = MinMaxSortKeyState<ORDER>;
	const auto count = input.input_vec.size();
	Vector keys(LogicalType::BLOB, MaxValue<idx_t>(count, 1));
	CreateNormalizedValueKey(input.input_vec, keys, ORDER);
	auto entries = keys.Values<string_t>();
	for (idx_t i = 0; i < count; i++) {
		auto &state = *reinterpret_cast<STATE *>(input.dest_buffer + i * input.layout.total_state_size);
		memset(&state, 0, sizeof(state));
		if (!entries[i].IsValid()) {
			continue;
		}
		auto key = entries[i].GetValue();
		if (key.IsInlined()) {
			state.value = key;
		} else {
			auto ptr = input.allocator.Allocate(key.GetSize());
			memcpy(ptr, key.GetData(), key.GetSize());
			state.value = string_t(const_char_ptr_cast(ptr), key.GetSize());
		}
		state.is_set = true;
	}
}

template <class BASE>
static AggregateFunction GetNormalizedMinMax(const LogicalType &type) {
	using OP = NormalizedMinMaxOperation<BASE>;
	using STATE = MinMaxSortKeyState<OP::ORDER_TYPE>;
	auto result =
	    AggregateFunction({type}, type, AggregateFunction::StateSize<STATE>,
	                      AggregateFunction::StateInitialize<STATE, OP>, NormalizedMinMaxUpdate<OP>,
	                      AggregateFunction::StateCombine<STATE, OP>, AggregateFunction::StateVoidFinalize<STATE, OP>,
	                      FunctionNullHandling::DEFAULT_NULL_HANDLING, AggregateFunction::NoClusterUpdate());
	AggregateFunction::WireStructStateType<STATE>(result);
	result.SetExportAggregateStateCallback(NormalizedMinMaxExport<OP::ORDER_TYPE>);
	result.SetImportAggregateStateCallback(NormalizedMinMaxImport<OP::ORDER_TYPE>);
	return result;
}

template <class OP, class OP_STRING, class OP_VECTOR>
static AggregateFunction GetMinMaxOperator(const LogicalType &type) {
	auto internal_type = type.InternalType();
	switch (internal_type) {
	case PhysicalType::VARCHAR:
		return AggregateFunction::UnaryAggregate<MinMaxStringState, string_t, string_t, OP_STRING>(type, type);
	case PhysicalType::LIST:
	case PhysicalType::STRUCT:
	case PhysicalType::ARRAY:
		return GetMinMaxFunction<OP_VECTOR>(type);
	default:
		return GetUnaryAggregate<OP>(type);
	}
}

shared_ptr<const AggregateFunction> GetCollatedMinMaxFunction(ClientContext &context, const Identifier &name,
                                                              const vector<LogicalType> &types) {
	const auto function_name = name == "min" ? "arg_min" : "arg_max";
	QueryErrorContext error_context;
	auto func = Catalog::GetEntry<AggregateFunctionCatalogEntry>(
	    context, QualifiedName(Identifier(), Identifier(), Identifier(function_name)), OnEntryNotFound::RETURN_NULL,
	    error_context);
	if (!func) {
		throw NotImplementedException(
		    "Failure while binding function %s using collations - arg_min/arg_max do not exist in the "
		    "catalog - load the core_functions module to fix this issue",
		    name);
	}

	return func->functions.GetFunctionByArguments(context, types);
}

//! Whether min/max over the type are computed through arg_min/arg_max over the collated value
static bool MinMaxUsesCollation(ClientContext &context, const LogicalType &input_type, CollationType collation_type,
                                bool nested = false) {
	// The generic non-VARCHAR collation path is not ready yet (see internal #8704). BIT, TIMETZ and VARIANT use
	// explicit binary-comparable keys so min/max follows the same logical order as comparisons and ORDER BY.
	if (input_type.HasAlias()) {
		return true;
	}
	switch (input_type.id()) {
	case LogicalTypeId::BIT:
	case LogicalTypeId::TIME_TZ:
	case LogicalTypeId::VARIANT:
		return true;
	case LogicalTypeId::UNION:
		// Stored signatures without a key compared the interval fields directly.
		return collation_type != CollationType::EXPLICIT_COLLATIONS &&
		       TypeVisitor::Contains(input_type, LogicalTypeId::INTERVAL);
	case LogicalTypeId::INTERVAL:
		// nested values are compared by their sort keys, which order an INTERVAL by its stored fields
		return nested;
	case LogicalTypeId::VARCHAR:
		return !StringType::GetCollation(input_type).empty() ||
		       (collation_type != CollationType::EXPLICIT_COLLATIONS &&
		        !Settings::Get<DefaultCollationSetting>(context).empty());
	case LogicalTypeId::TUPLE:
	case LogicalTypeId::STRUCT: {
		for (auto &child_type : StructType::GetChildTypes(input_type)) {
			if (MinMaxUsesCollation(context, child_type.second, collation_type, true)) {
				return true;
			}
		}
		return false;
	}
	case LogicalTypeId::LIST:
		return MinMaxUsesCollation(context, ListType::GetChildType(input_type), collation_type, true);
	case LogicalTypeId::ARRAY:
		return MinMaxUsesCollation(context, ArrayType::GetChildType(input_type), collation_type, true);
	default:
		return false;
	}
}

template <class OP, class OP_STRING, class OP_VECTOR>
unique_ptr<FunctionData> BindMinMax(BindAggregateFunctionInput &input) {
	auto &context = input.GetClientContext();
	auto &function = input.GetBoundFunction();
	auto &arguments = input.GetArguments();
	auto input_type = arguments[0]->GetReturnType();

	const auto collation_type = input.GetCollationType();
	// Rebound states contain the original value, so rebuild the normalized comparison key on import.
	const bool normalized_interval_union =
	    input_type.id() == LogicalTypeId::UNION && TypeVisitor::Contains(input_type, LogicalTypeId::INTERVAL) &&
	    (arguments[0]->IsVolatile() || collation_type == CollationType::EXPLICIT_COLLATIONS);
	const auto collation = !normalized_interval_union && MinMaxUsesCollation(context, input_type, collation_type);
	auto collated_arg = collation ? arguments[0]->Copy() : nullptr;
	if (collation && input.PushKeyCollation(collated_arg, 1)) {
		// If aggr function is min/max and uses collations, replace bound_function with arg_min/arg_max
		// to make sure the result's correctness.
		vector<LogicalType> types {arguments[0]->GetReturnType(), collated_arg->GetReturnType()};
		function.ReplaceImplementation(*GetCollatedMinMaxFunction(context, function.GetName(), types));
		function.SetSingleValueIdentity(true);

		// Bind function like arg_min/arg_max.
		arguments.push_back(std::move(collated_arg));
		function.GetArguments()[0] = arguments[0]->GetReturnType();
		function.GetArguments()[1] = arguments[1]->GetReturnType();
		function.SetReturnType(arguments[0]->GetReturnType());
		return make_uniq<ArgMinMaxFunctionData>();
	}

	if (input_type.id() == LogicalTypeId::UNKNOWN) {
		throw ParameterNotResolvedException();
	}
	auto name = function.GetName();

	auto state_export_type = function.GetStateTypeCallback();
	auto minmax_func = normalized_interval_union ? GetNormalizedMinMax<OP_VECTOR>(input_type)
	                                             : GetMinMaxOperator<OP, OP_STRING, OP_VECTOR>(input_type);

	if (state_export_type) {
		minmax_func.SetStructStateExport(state_export_type);
	}
	minmax_func.SetName(std::move(name));
	minmax_func.SetOrderDependent(AggregateOrderDependent::NOT_ORDER_DEPENDENT);
	minmax_func.SetDistinctDependent(AggregateDistinctDependent::NOT_DISTINCT_DEPENDENT);
	minmax_func.SetSingleValueIdentity(true);
	minmax_func.SetStatisticsCallback(AggregateFunction::PropagateInputValueStats);

	auto expr = minmax_func.Bind(context, std::move(arguments));
	arguments = std::move(expr->GetChildrenMutable());

	function.ReplaceImplementation(expr->Function());
	return expr->BindInfo() ? expr->BindInfo()->Copy() : nullptr;
}

//! BindMinMax replaces a collated min/max with arg_min/arg_max over the collation key, so the bound call has one
//! more argument than the definition and must be rendered under the replacement's own name
static unique_ptr<FunctionExpression> MinMaxUnbind(AggregateFunctionUnbindInput &input) {
	auto &function = input.expression.Function();
	auto name = function.GetDefinition()->GetQualifiedName();
	if (input.children.size() == function.GetLogicalArguments().size() + 1) {
		name = function.GetQualifiedName();
	} else if (input.children.size() != function.GetLogicalArguments().size()) {
		return nullptr;
	}
	return make_uniq<FunctionExpression>(name, std::move(input.children));
}

template <class OP, class OP_STRING, class OP_VECTOR>
AggregateFunction GetMinMaxOperator(const string &name) {
	AggregateFunction fun(Identifier(name), {}, LogicalType::ANY, nullptr, nullptr, nullptr, nullptr, nullptr, nullptr,
	                      BindMinMax<OP, OP_STRING, OP_VECTOR>);
	fun.GetSignature().AddParameter("arg", LogicalTypeId::ANY);
	fun.SetUnbindCallback(MinMaxUnbind);
	return fun;
}

} // namespace

AggregateFunction MinFunction::GetFunction() {
	return GetMinMaxOperator<MinOperation, MinOperationString, MinOperationVector>("min");
}

AggregateFunction MaxFunction::GetFunction() {
	return GetMinMaxOperator<MaxOperation, MaxOperationString, MaxOperationVector>("max");
}

//---------------------------------------------------
// MinMaxN
//---------------------------------------------------
namespace {

struct NormalizedMinMaxNValue : MinMaxFallbackValue {
	static void PrepareData(const Vector &input, EXTRA_STATE &keys, UnifiedVectorFormat &format, bool) {
		CreateNormalizedValueKey(input, keys);
		keys.ToUnifiedFormat(format);
	}
	static void Assign(Vector &vector, idx_t idx, const TYPE &value, bool) {
		CreateSortKeyHelpers::DecodeSortKey(OriginalValueKey(value), vector, idx,
		                                    OrderModifiers(OrderType::ASCENDING, OrderByNullType::NULLS_LAST));
	}
};

template <class A, class COMPARATOR>
class MinMaxNState {
public:
	using VAL_TYPE = A;
	using T = typename VAL_TYPE::TYPE;

	UnaryAggregateHeap<T, COMPARATOR> heap;
	bool is_initialized = false;

	void Initialize(ArenaAllocator &allocator, idx_t nval) {
		heap.Initialize(allocator, nval);
		is_initialized = true;
	}

	static T GetValue(T val) {
		return val;
	}

	void ExportSlot(Vector &entries, idx_t entry_idx, idx_t slot, bool nulls_last) const {
		VAL_TYPE::Assign(entries, entry_idx, heap.GetSlot(slot).value, nulls_last);
	}

	struct ImportData {
		ImportData(const Vector &entries, idx_t count, bool nulls_last)
		    : extra_state(VAL_TYPE::CreateExtraState(count)) {
			VAL_TYPE::PrepareData(entries, extra_state, format, nulls_last);
		}

		typename VAL_TYPE::EXTRA_STATE extra_state;
		UnifiedVectorFormat format;
	};

	void ImportSlot(ArenaAllocator &allocator, const ImportData &entries, idx_t entry_idx, bool reject_nulls) {
		const auto idx = entries.format.sel->get_index(entry_idx);
		if (reject_nulls && !entries.format.validity.RowIsValid(idx)) {
			throw InvalidInputException("Invalid min/max state - the entries cannot be NULL");
		}
		heap.AppendSlot(allocator, VAL_TYPE::Create(entries.format, idx));
	}
};

template <class STATE>
void MinMaxNUpdate(Vector inputs[], AggregateInputData &aggr_input, idx_t input_count, Vector &state_vector,
                   idx_t count) {
	auto &val_vector = inputs[0];
	auto &n_vector = inputs[1];

	UnifiedVectorFormat val_format;
	UnifiedVectorFormat n_format;
	UnifiedVectorFormat state_format;

	auto val_extra_state = STATE::VAL_TYPE::CreateExtraState(count);

	STATE::VAL_TYPE::PrepareData(val_vector, val_extra_state, val_format, true);

	n_vector.ToUnifiedFormat(n_format);
	state_vector.ToUnifiedFormat(state_format);

	auto states = UnifiedVectorFormat::GetData<STATE *>(state_format);

	for (idx_t i = 0; i < count; i++) {
		const auto val_idx = val_format.sel->get_index(i);
		if (!val_format.validity.RowIsValid(val_idx)) {
			continue;
		}
		const auto state_idx = state_format.sel->get_index(i);
		auto &state = *states[state_idx];

		// Initialize the heap if necessary and add the input to the heap
		if (!state.is_initialized) {
			const auto nidx = n_format.sel->get_index(i);
			if (!n_format.validity.RowIsValid(nidx)) {
				throw InvalidInputException("Invalid input for MIN/MAX: n value cannot be NULL");
			}
			const auto nval = UnifiedVectorFormat::GetData<int64_t>(n_format)[nidx];
			if (nval <= 0) {
				throw InvalidInputException("Invalid input for MIN/MAX: n value must be > 0");
			}
			if (nval >= MIN_MAX_N_MAX_VALUE) {
				throw InvalidInputException("Invalid input for MIN/MAX: n value must be < %d", MIN_MAX_N_MAX_VALUE);
			}
			state.Initialize(aggr_input.allocator, UnsafeNumericCast<idx_t>(nval));
		}

		// Now add the input to the heap
		auto val_val = STATE::VAL_TYPE::Create(val_format, val_idx);
		state.heap.Insert(aggr_input.allocator, val_val);
	}
}

template <class VAL_TYPE, class COMPARATOR>
void SpecializeMinMaxNFunction(BoundAggregateFunction &function) {
	using STATE = MinMaxNState<VAL_TYPE, COMPARATOR>;
	using OP = MinMaxNOperation;

	function.GetCallbacks().SetStateSizeCallback(AggregateFunction::StateSize<STATE>);
	function.GetCallbacks().SetStateInitCallback(
	    AggregateFunction::StateInitialize<STATE, OP, AggregateDestructorType::LEGACY>);
	function.GetCallbacks().SetStateCombineCallback(AggregateFunction::StateCombine<STATE, OP>);

	function.GetCallbacks().SetStateFinalizeCallback(MinMaxNOperation::Finalize<STATE>);
	function.GetCallbacks().SetStateUpdateCallback(MinMaxNUpdate<STATE>);
	function.SetExportAggregateStateCallback(MinMaxNOperation::ExportState<STATE>);
	function.SetImportAggregateStateCallback(MinMaxNOperation::ImportState<STATE>);
}

template <class COMPARATOR>
void SpecializeMinMaxNFunction(PhysicalType arg_type, BoundAggregateFunction &function) {
	switch (arg_type) {
	case PhysicalType::VARCHAR:
		SpecializeMinMaxNFunction<MinMaxStringValue, COMPARATOR>(function);
		break;
	case PhysicalType::INT8:
		SpecializeMinMaxNFunction<MinMaxFixedValue<int8_t>, COMPARATOR>(function);
		break;
	case PhysicalType::UINT8:
		SpecializeMinMaxNFunction<MinMaxFixedValue<uint8_t>, COMPARATOR>(function);
		break;
	case PhysicalType::INT16:
		SpecializeMinMaxNFunction<MinMaxFixedValue<int16_t>, COMPARATOR>(function);
		break;
	case PhysicalType::UINT16:
		SpecializeMinMaxNFunction<MinMaxFixedValue<uint16_t>, COMPARATOR>(function);
		break;
	case PhysicalType::INT32:
		SpecializeMinMaxNFunction<MinMaxFixedValue<int32_t>, COMPARATOR>(function);
		break;
	case PhysicalType::UINT32:
		SpecializeMinMaxNFunction<MinMaxFixedValue<uint32_t>, COMPARATOR>(function);
		break;
	case PhysicalType::INT64:
		SpecializeMinMaxNFunction<MinMaxFixedValue<int64_t>, COMPARATOR>(function);
		break;
	case PhysicalType::UINT64:
		SpecializeMinMaxNFunction<MinMaxFixedValue<uint64_t>, COMPARATOR>(function);
		break;
	case PhysicalType::INT128:
		SpecializeMinMaxNFunction<MinMaxFixedValue<hugeint_t>, COMPARATOR>(function);
		break;
	case PhysicalType::UINT128:
		SpecializeMinMaxNFunction<MinMaxFixedValue<uhugeint_t>, COMPARATOR>(function);
		break;
	case PhysicalType::FLOAT:
		SpecializeMinMaxNFunction<MinMaxFixedValue<float>, COMPARATOR>(function);
		break;
	case PhysicalType::DOUBLE:
		SpecializeMinMaxNFunction<MinMaxFixedValue<double>, COMPARATOR>(function);
		break;
	case PhysicalType::INTERVAL:
		// sort keys do not normalize intervals, so compare them as interval_t
		SpecializeMinMaxNFunction<MinMaxFixedValue<interval_t>, COMPARATOR>(function);
		break;
	default:
		SpecializeMinMaxNFunction<MinMaxFallbackValue, COMPARATOR>(function);
		break;
	}
}

template <class COMPARATOR>
unique_ptr<FunctionData> MinMaxNBind(BindAggregateFunctionInput &input) {
	auto &context = input.GetClientContext();
	auto &function = input.GetBoundFunction();
	auto &arguments = input.GetArguments();
	for (const auto &arg : arguments) {
		if (arg->GetReturnType().id() == LogicalTypeId::UNKNOWN) {
			throw ParameterNotResolvedException();
		}
	}
	const auto collation_type = input.GetCollationType();
	const auto &input_type = arguments[0]->GetReturnType();
	const bool normalized_interval_union =
	    input_type.id() == LogicalTypeId::UNION && TypeVisitor::Contains(input_type, LogicalTypeId::INTERVAL) &&
	    (arguments[0]->IsVolatile() || collation_type == CollationType::EXPLICIT_COLLATIONS);
	if (!normalized_interval_union && MinMaxUsesCollation(context, input_type, collation_type)) {
		auto collated_arg = arguments[0]->Copy();
		if (input.PushKeyCollation(collated_arg, 1)) {
			vector<LogicalType> types {arguments[0]->GetReturnType(), collated_arg->GetReturnType(),
			                           arguments[1]->GetReturnType()};
			auto collated_function = GetCollatedMinMaxFunction(context, function.GetName(), types);

			vector<unique_ptr<Expression>> collated_arguments;
			collated_arguments.reserve(3);
			collated_arguments.push_back(std::move(arguments[0]));
			collated_arguments.push_back(std::move(collated_arg));
			collated_arguments.push_back(std::move(arguments[1]));
			FunctionBinder function_binder(context);
			// the key is collated already
			function_binder.arguments_collated = true;
			auto expr = function_binder.BindAggregateFunction(collated_function, std::move(collated_arguments));
			arguments = std::move(expr->GetChildrenMutable());
			function.ReplaceImplementation(expr->Function());
			return expr->BindInfo() ? expr->BindInfo()->Copy() : nullptr;
		}
	}

	const auto val_type = arguments[0]->GetReturnType().InternalType();

	// Specialize the function based on the input types
	if (normalized_interval_union) {
		SpecializeMinMaxNFunction<NormalizedMinMaxNValue, COMPARATOR>(function);
	} else {
		SpecializeMinMaxNFunction<COMPARATOR>(val_type, function);
	}
	function.GetArguments()[0] = arguments[0]->GetReturnType();
	if (arguments[1]->HasParameter()) {
		// n is constant per execution: bind again once its value is known
		throw ParameterNotResolvedException();
	}
	if (!arguments[1]->IsFoldable()) {
		MinMaxNOperation::BindPerRowN(function);
	}

	function.SetReturnType(LogicalType::LIST(arguments[0]->GetReturnType()));
	return nullptr;
}

AggregateStateLayout MinMaxNGetStateType(AggregateLayoutInput &input) {
	// EXPORT_STATE rewrites the return type, so derive the entry type from the (bind-resolved) argument instead
	return MinMaxNOperation::GetStateType(input, input.function.GetArguments()[0]);
}

template <class COMPARATOR>
AggregateFunction GetMinMaxNFunction() {
	AggregateFunction fun({}, LogicalType::LIST(LogicalType::ANY), nullptr, nullptr, nullptr, nullptr, nullptr,
	                      FunctionNullHandling::DEFAULT_NULL_HANDLING, nullptr, MinMaxNBind<COMPARATOR>, nullptr);
	fun.GetSignature().AddParameter("arg", LogicalTypeId::ANY).AddParameter("n", LogicalType::BIGINT);
	fun.SetUnbindCallback(MinMaxUnbind);
	fun.SetStructStateExport(MinMaxNGetStateType);
	fun.SetCombineSourceRetention(AggregateCombineSourceRetention::NEVER_RETAINS);
	fun.SetFallible(); // the update callback rejects NULL and out-of-range n values at runtime
	return fun;
}

} // namespace
//---------------------------------------------------
// Function Registration
//---------------------------------------------------s
AggregateFunctionSet MinFun::GetFunctions() {
	AggregateFunctionSet min("min");
	min.AddFunction(MinFunction::GetFunction());
	min.AddFunction(GetMinMaxNFunction<LessThan>());
	return min;
}

AggregateFunctionSet MaxFun::GetFunctions() {
	AggregateFunctionSet max("max");
	max.AddFunction(MaxFunction::GetFunction());
	max.AddFunction(GetMinMaxNFunction<GreaterThan>());
	return max;
}

} // namespace duckdb
