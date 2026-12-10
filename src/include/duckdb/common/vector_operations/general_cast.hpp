//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/vector_operations/general_cast.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/operator/cast_operators.hpp"
#include "duckdb/function/cast/default_casts.hpp"
#include "duckdb/common/string_util.hpp"

namespace duckdb {

struct VectorTryCastData {
	VectorTryCastData(Vector &result_p, CastParameters &parameters) : result(result_p), parameters(parameters) {
	}

	Vector &result;
	CastParameters &parameters;
	bool all_converted = true;
};

struct HandleVectorCastError {
	template <class RESULT_TYPE, class MASK_TYPE, class ERROR_FUN>
	static RESULT_TYPE OperationLazy(ERROR_FUN &&make_error, MASK_TYPE &mask, idx_t idx, VectorTryCastData &cast_data) {
		auto error_message = cast_data.parameters.error_message;
		// Only the first error is kept, so skip building the message once one is stored
		if (!error_message || error_message->empty()) {
			HandleCastError::AssignError(make_error(), cast_data.parameters);
		}
		cast_data.all_converted = false;
		mask.SetInvalid(idx);
		return NullValue<RESULT_TYPE>();
	}

	template <class RESULT_TYPE, class MASK_TYPE>
	static RESULT_TYPE Operation(const string &error_message, MASK_TYPE &mask, idx_t idx,
	                             VectorTryCastData &cast_data) {
		return OperationLazy<RESULT_TYPE>([&]() -> const string & { return error_message; }, mask, idx, cast_data);
	}
};

} // namespace duckdb
