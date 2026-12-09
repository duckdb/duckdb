//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/vector_operations/general_cast.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/operator/cast_operators.hpp"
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
	template <class RESULT_TYPE, class MASK_TYPE>
	static RESULT_TYPE Operation(const string &error_message, MASK_TYPE &mask, idx_t idx,
	                             VectorTryCastData &cast_data) {
		HandleCastError::AssignError(error_message, cast_data.parameters);
		return Operation<RESULT_TYPE>(mask, idx, cast_data);
	}

	//! Marks row idx as failed without a message: for a cast that already recorded its error (see
	//! CastParameters::NeedsErrorMessage) the message would be discarded, so callers skip building it
	template <class RESULT_TYPE, class MASK_TYPE>
	static RESULT_TYPE Operation(MASK_TYPE &mask, idx_t idx, VectorTryCastData &cast_data) {
		cast_data.all_converted = false;
		mask.SetInvalid(idx);
		return NullValue<RESULT_TYPE>();
	}
};

} // namespace duckdb
