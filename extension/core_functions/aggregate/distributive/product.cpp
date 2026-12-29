#include "duckdb/function/aggregate_function_helpers.hpp"
#include "core_functions/aggregate/distributive_functions.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/operator/multiply.hpp"
#include "duckdb/common/vector_operations/vector_operations.hpp"
#include "duckdb/planner/expression/bound_aggregate_expression.hpp"
#include "duckdb/function/aggregate/distributive_function_utils.hpp"
#include "duckdb/function/aggregate_state_layout.hpp"
#include "duckdb/function/function_set.hpp"
#include "duckdb/common/types/hugeint.hpp"
#include "duckdb/common/types/decimal.hpp"
#include "duckdb/planner/expression/bound_cast_expression.hpp"

namespace duckdb {

namespace {

struct ProductState {
	using STATE_TYPE = OptionalStateType<double>;

	double val;
	bool is_set;
};

struct ProductReduce {
	template <class T>
	static T Operation(T left, T right) {
		return MultiplyOperator::template Operation<T, T, T>(left, right);
	}
};

struct ProductFunction : public EmptyValAggregate<ProductReduce, ConstantInit<1>> {
	using EmptyValAggregate<ProductReduce, ConstantInit<1>>::UpdateClusteredLocal;

	template <class INPUT_TYPE, class STATE>
	static void UpdateClusteredLocal(STATE &local, const INPUT_TYPE &input, idx_t count) {
		for (idx_t i = 0; i < count; i++) {
			EmptyValAggregate<ProductReduce, ConstantInit<1>>::template UpdateClusteredLocal<INPUT_TYPE>(local, input);
		}
	}
};

// Exact product of integer inputs, accumulated in a HUGEINT.
// Every multiplication is checked. An overflow does not throw right away: it sets a sticky flag, and Finalize throws
// if the flag is set. This matters for windows: the segment tree combines large row ranges into inner nodes that may
// overflow even when no frame that reads the tree overflows. A frame that uses an overflowed node always overflows
// itself (the other factors are non-zero integers, so they cannot make the result smaller), unless the frame holds
// a zero; then it raises the error as well, matching the non-window aggregate where a zero after an overflow does not
// clear the overflow.
struct ProductHugeintState {
	static constexpr const char *STATE_NAMES[] = {"product", "overflow"};
	using STATE_TYPE = OptionalStateType<StructStateType<hugeint_t, bool>>;

	hugeint_t val;
	bool overflow;
	bool is_set;
};

struct ProductHugeintFunction : public ClusteredStateCopy {
	template <class INPUT_TYPE>
	static hugeint_t ToHugeint(const INPUT_TYPE &input) {
		if constexpr (std::is_same<INPUT_TYPE, hugeint_t>::value) {
			return input;
		} else {
			// every other integer input type fits in a HUGEINT
			if constexpr (std::is_signed<INPUT_TYPE>::value) {
				return hugeint_t(static_cast<int64_t>(input));
			} else {
				return hugeint_t(0, static_cast<uint64_t>(input));
			}
		}
	}

	template <class STATE>
	static void Multiply(STATE &state, const hugeint_t &value) {
		if (state.overflow) {
			return;
		}
#if ((__GNUC__ >= 5) || defined(__clang__)) && defined(__SIZEOF_INT128__)
		// inline fast path: multiply the magnitudes as unsigned 128-bit values, then check the signed range
		const auto left = static_cast<__uint128_t>(static_cast<uint64_t>(state.val.upper)) << 64 | state.val.lower;
		const auto right = static_cast<__uint128_t>(static_cast<uint64_t>(value.upper)) << 64 | value.lower;
		const bool left_negative = state.val.upper < 0;
		const bool right_negative = value.upper < 0;
		const __uint128_t left_abs = left_negative ? -left : left;
		const __uint128_t right_abs = right_negative ? -right : right;
		const bool negative = left_negative != right_negative;
		__uint128_t magnitude;
		const __uint128_t max_magnitude = (static_cast<__uint128_t>(1) << 127) - (negative ? 0 : 1);
		if (__builtin_mul_overflow(left_abs, right_abs, &magnitude) || magnitude > max_magnitude) {
			state.overflow = true;
			return;
		}
		const __uint128_t bits = negative ? -magnitude : magnitude;
		state.val = hugeint_t(static_cast<int64_t>(static_cast<uint64_t>(bits >> 64)), static_cast<uint64_t>(bits));
#else
		hugeint_t result;
		if (!Hugeint::TryMultiply(state.val, value, result)) {
			state.overflow = true;
			return;
		}
		state.val = result;
#endif
	}

	template <class STATE>
	static void Initialize(STATE &state) {
		state.val = hugeint_t(1);
		state.overflow = false;
		state.is_set = false;
	}

	template <class INPUT_TYPE, class STATE>
	static void UpdateClusteredLocal(STATE &local, const INPUT_TYPE &input) {
		local.is_set = true;
		Multiply(local, ToHugeint(input));
	}

	template <class INPUT_TYPE, class STATE>
	static void UpdateClusteredLocal(STATE &local, const INPUT_TYPE &input, idx_t count) {
		for (idx_t i = 0; i < count && !local.overflow; i++) {
			UpdateClusteredLocal<INPUT_TYPE>(local, input);
		}
	}

	template <class INPUT_TYPE, class STATE, class OP>
	static void Operation(STATE &state, const INPUT_TYPE &input, AggregateUnaryInput &) {
		UpdateClusteredLocal<INPUT_TYPE>(state, input);
	}

	template <class INPUT_TYPE, class STATE, class OP>
	static void ConstantOperation(STATE &state, const INPUT_TYPE &input, AggregateUnaryInput &, idx_t count) {
		UpdateClusteredLocal<INPUT_TYPE>(state, input, count);
	}

	template <class STATE, class OP>
	static void Combine(const STATE &source, STATE &target, AggregateInputData &) {
		if (!source.is_set) {
			return;
		}
		target.is_set = true;
		if (source.overflow) {
			target.overflow = true;
			return;
		}
		Multiply(target, source.val);
	}

	template <class T, class STATE>
	static void Finalize(STATE &state, T &target, AggregateFinalizeData &finalize_data) {
		if (!state.is_set) {
			finalize_data.ReturnNull();
			return;
		}
		if (state.overflow) {
			throw OutOfRangeException("Overflow in multiplication of INT128 in product(): the result does not fit in "
			                          "a HUGEINT. Cast the input to DOUBLE to compute an approximate product.");
		}
		target = state.val;
	}

	static bool IgnoreNull() {
		return true;
	}
};

template <class INPUT_TYPE>
AggregateFunction GetProductHugeintFunction(const LogicalType &type) {
	auto fun = AggregateFunction::UnaryAggregate<ProductHugeintState, INPUT_TYPE, hugeint_t, ProductHugeintFunction>(
	    type, LogicalType::HUGEINT);
	fun.GetSignature().GetParameter(0).SetName("arg");
	return fun;
}

AggregateFunction GetProductDoubleFunction() {
	auto fun = AggregateFunction::UnaryAggregate<ProductState, double, double, ProductFunction>(
	    LogicalType(LogicalTypeId::DOUBLE), LogicalType::DOUBLE);
	fun.GetSignature().GetParameter(0).SetName("arg");
	return fun;
}

// The product of a DECIMAL with scale 0 is a DECIMAL(38, 0): finalizing throws if it does not fit in it.
// That is a smaller range than the HUGEINT accumulator holds, so the check is separate from the overflow flag.
struct ProductDecimalFunction : public ProductHugeintFunction {
	template <class T, class STATE>
	static void Finalize(STATE &state, T &target, AggregateFinalizeData &finalize_data) {
		if (!state.is_set) {
			finalize_data.ReturnNull();
			return;
		}
		const auto &max_value = Hugeint::POWERS_OF_TEN[Decimal::MAX_WIDTH_INT128];
		if (state.overflow || state.val >= max_value || state.val <= -max_value) {
			throw OutOfRangeException("Overflow in multiplication of DECIMAL(%d) in product(): the result does not "
			                          "fit in DECIMAL(%d). Cast the input to DOUBLE to compute an approximate product.",
			                          Decimal::MAX_WIDTH_INT128, Decimal::MAX_WIDTH_INT128);
		}
		target = state.val;
	}
};

template <class INPUT_TYPE>
AggregateFunction GetProductDecimalFunction(const LogicalType &type) {
	auto fun = AggregateFunction::UnaryAggregate<ProductHugeintState, INPUT_TYPE, hugeint_t, ProductDecimalFunction>(
	    type, LogicalType::HUGEINT);
	fun.GetSignature().GetParameter(0).SetName("arg");
	fun.SetFallible();
	return fun;
}

// DECIMAL(w, 0) is multiplied exactly into a DECIMAL(38, 0). Every other DECIMAL keeps the DOUBLE product it had
// before: the scale grows with every multiplication, so no fixed DECIMAL type can hold the result.
unique_ptr<FunctionData> BindDecimalProduct(BindAggregateFunctionInput &input) {
	auto &function = input.GetBoundFunction();
	auto &arguments = input.GetArguments();
	const auto &type = arguments[0]->GetReturnType();
	bool exact = type.id() == LogicalTypeId::DECIMAL && DecimalType::GetScale(type) == 0;
	if (exact) {
		switch (type.InternalType()) {
		case PhysicalType::INT16:
			function.ReplaceImplementation(GetProductDecimalFunction<int16_t>(type));
			break;
		case PhysicalType::INT32:
			function.ReplaceImplementation(GetProductDecimalFunction<int32_t>(type));
			break;
		case PhysicalType::INT64:
			function.ReplaceImplementation(GetProductDecimalFunction<int64_t>(type));
			break;
		case PhysicalType::INT128:
			function.ReplaceImplementation(GetProductDecimalFunction<hugeint_t>(type));
			break;
		default:
			// wider DECIMALs have another physical type
			exact = false;
			break;
		}
	}
	function.SetName("product");
	if (exact) {
		function.GetArguments()[0] = type;
		function.SetReturnType(LogicalType::DECIMAL(Decimal::MAX_WIDTH_INT128, 0));
		return nullptr;
	}
	function.ReplaceImplementation(GetProductDoubleFunction());
	function.SetName("product");
	arguments[0] =
	    BoundCastExpression::AddCastToType(input.GetClientContext(), std::move(arguments[0]), LogicalType::DOUBLE);
	function.GetArguments()[0] = LogicalType::DOUBLE;
	function.SetReturnType(LogicalType::DOUBLE);
	return nullptr;
}

} // namespace

AggregateFunctionSet ProductFun::GetFunctions() {
	AggregateFunctionSet product("product");
	product.AddFunction(GetProductDoubleFunction());
	AggregateFunction product_decimal({}, LogicalTypeId::DECIMAL, nullptr, nullptr, nullptr, nullptr, nullptr,
	                                  FunctionNullHandling::DEFAULT_NULL_HANDLING, nullptr, BindDecimalProduct);
	product_decimal.GetSignature().AddParameter("arg", LogicalTypeId::DECIMAL);
	product.AddFunction(product_decimal);
	product.AddFunction(GetProductHugeintFunction<int8_t>(LogicalType::TINYINT));
	product.AddFunction(GetProductHugeintFunction<int16_t>(LogicalType::SMALLINT));
	product.AddFunction(GetProductHugeintFunction<int32_t>(LogicalType::INTEGER));
	product.AddFunction(GetProductHugeintFunction<int64_t>(LogicalType::BIGINT));
	product.AddFunction(GetProductHugeintFunction<hugeint_t>(LogicalType::HUGEINT));
	product.AddFunction(GetProductHugeintFunction<uint8_t>(LogicalType::UTINYINT));
	product.AddFunction(GetProductHugeintFunction<uint16_t>(LogicalType::USMALLINT));
	product.AddFunction(GetProductHugeintFunction<uint32_t>(LogicalType::UINTEGER));
	product.AddFunction(GetProductHugeintFunction<uint64_t>(LogicalType::UBIGINT));
	return product;
}

} // namespace duckdb
