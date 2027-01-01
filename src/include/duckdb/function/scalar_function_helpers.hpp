//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/function/scalar_function_helpers.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/function/scalar_function_decl.hpp"
#include "duckdb/execution/expression_executor_state.hpp"
#include "duckdb/common/vector_operations/unary_executor.hpp"
#include "duckdb/common/vector_operations/binary_executor.hpp"
#include "duckdb/common/vector_operations/ternary_executor.hpp"
#include "duckdb/common/vector_operations/vector_operations.hpp"

namespace duckdb {

template <class OP, class = void>
struct SupportsDenseDictionary : std::false_type {};

template <class OP>
struct SupportsDenseDictionary<OP, std::void_t<decltype(OP::SUPPORTS_DENSE_DICTIONARY)>>
    : std::integral_constant<bool, OP::SUPPORTS_DENSE_DICTIONARY> {};

template <class OP>
struct ScalarFunctionHelpers {
private:
	template <class... T>
	static constexpr bool CanExecuteDense() {
		return DUCKDB_AUTOVEC && SupportsDenseDictionary<OP>::value &&
		       ((std::is_arithmetic<T>::value && sizeof(T) <= sizeof(int64_t)) && ...);
	}

	template <class TA, class TR>
	static void UnaryKernel(const Vector &input, optional_ptr<const Vector>, Vector &result, idx_t count) {
		UnaryExecutor::Execute<TA, TR, OP>(input, result, count);
	}

	template <class TA, class TB, class TR>
	static void BinaryKernel(const Vector &left, optional_ptr<const Vector> right, Vector &result, idx_t count) {
		BinaryExecutor::ExecuteStandard<TA, TB, TR, OP>(left, *right, result, count);
	}

public:
	template <class TA, class TR>
	static void UnaryFunction(DataChunk &input, ExpressionState &state, Vector &result) {
		D_ASSERT(input.ColumnCount() >= 1);
		if constexpr (CanExecuteDense<TA, TR>()) {
			if (input.ColumnCount() == 1 && input.data[0].GetVectorType() == VectorType::DICTIONARY_VECTOR &&
			    ExecuteFunctionState::TryExecuteDenseFunction(input, state, result, UnaryKernel<TA, TR>)) {
				return;
			}
		}
		UnaryExecutor::Execute<TA, TR, OP>(input.data[0], result);
	}

	template <class TA, class TB, class TR>
	static void BinaryFunction(DataChunk &input, ExpressionState &state, Vector &result) {
		D_ASSERT(input.ColumnCount() == 2);
		if constexpr (CanExecuteDense<TA, TB, TR>()) {
			if ((input.data[0].GetVectorType() == VectorType::DICTIONARY_VECTOR ||
			     input.data[1].GetVectorType() == VectorType::DICTIONARY_VECTOR) &&
			    ExecuteFunctionState::TryExecuteDenseFunction(input, state, result, BinaryKernel<TA, TB, TR>)) {
				return;
			}
		}
		BinaryExecutor::ExecuteStandard<TA, TB, TR, OP>(input.data[0], input.data[1], result);
	}

	template <class TA, class TB, class TC, class TR>
	static void TernaryFunction(DataChunk &input, ExpressionState &state, Vector &result) {
		D_ASSERT(input.ColumnCount() == 3);
		TernaryExecutor::ExecuteStandard<TA, TB, TC, TR, OP>(input.data[0], input.data[1], input.data[2], result);
	}

	static scalar_function_t GetScalarUnaryFunction(const LogicalType &type) {
		scalar_function_t function;
		switch (type.id()) {
		case LogicalTypeId::TINYINT:
			function = &ScalarFunction::UnaryFunction<int8_t, int8_t, OP>;
			break;
		case LogicalTypeId::SMALLINT:
			function = &ScalarFunction::UnaryFunction<int16_t, int16_t, OP>;
			break;
		case LogicalTypeId::INTEGER:
			function = &ScalarFunction::UnaryFunction<int32_t, int32_t, OP>;
			break;
		case LogicalTypeId::BIGINT:
			function = &ScalarFunction::UnaryFunction<int64_t, int64_t, OP>;
			break;
		case LogicalTypeId::UTINYINT:
			function = &ScalarFunction::UnaryFunction<uint8_t, uint8_t, OP>;
			break;
		case LogicalTypeId::USMALLINT:
			function = &ScalarFunction::UnaryFunction<uint16_t, uint16_t, OP>;
			break;
		case LogicalTypeId::UINTEGER:
			function = &ScalarFunction::UnaryFunction<uint32_t, uint32_t, OP>;
			break;
		case LogicalTypeId::UBIGINT:
			function = &ScalarFunction::UnaryFunction<uint64_t, uint64_t, OP>;
			break;
		case LogicalTypeId::HUGEINT:
			function = &ScalarFunction::UnaryFunction<hugeint_t, hugeint_t, OP>;
			break;
		case LogicalTypeId::UHUGEINT:
			function = &ScalarFunction::UnaryFunction<uhugeint_t, uhugeint_t, OP>;
			break;
		case LogicalTypeId::FLOAT:
			function = &ScalarFunction::UnaryFunction<float, float, OP>;
			break;
		case LogicalTypeId::DOUBLE:
			function = &ScalarFunction::UnaryFunction<double, double, OP>;
			break;
		default:
			throw InternalException("Unimplemented type for GetScalarUnaryFunction");
		}
		return function;
	}

	template <class TR>
	static scalar_function_t GetScalarUnaryFunctionFixedReturn(const LogicalType &type) {
		scalar_function_t function;
		switch (type.id()) {
		case LogicalTypeId::TINYINT:
			function = &ScalarFunction::UnaryFunction<int8_t, TR, OP>;
			break;
		case LogicalTypeId::SMALLINT:
			function = &ScalarFunction::UnaryFunction<int16_t, TR, OP>;
			break;
		case LogicalTypeId::INTEGER:
			function = &ScalarFunction::UnaryFunction<int32_t, TR, OP>;
			break;
		case LogicalTypeId::BIGINT:
			function = &ScalarFunction::UnaryFunction<int64_t, TR, OP>;
			break;
		case LogicalTypeId::UTINYINT:
			function = &ScalarFunction::UnaryFunction<uint8_t, TR, OP>;
			break;
		case LogicalTypeId::USMALLINT:
			function = &ScalarFunction::UnaryFunction<uint16_t, TR, OP>;
			break;
		case LogicalTypeId::UINTEGER:
			function = &ScalarFunction::UnaryFunction<uint32_t, TR, OP>;
			break;
		case LogicalTypeId::UBIGINT:
			function = &ScalarFunction::UnaryFunction<uint64_t, TR, OP>;
			break;
		case LogicalTypeId::HUGEINT:
			function = &ScalarFunction::UnaryFunction<hugeint_t, TR, OP>;
			break;
		case LogicalTypeId::UHUGEINT:
			function = &ScalarFunction::UnaryFunction<uhugeint_t, TR, OP>;
			break;
		case LogicalTypeId::FLOAT:
			function = &ScalarFunction::UnaryFunction<float, TR, OP>;
			break;
		case LogicalTypeId::DOUBLE:
			function = &ScalarFunction::UnaryFunction<double, TR, OP>;
			break;
		default:
			throw InternalException("Unimplemented type for GetScalarUnaryFunctionFixedReturn");
		}
		return function;
	}
};

} // namespace duckdb
