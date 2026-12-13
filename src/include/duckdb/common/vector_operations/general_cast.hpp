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

#if defined(_MSC_VER)
#define DUCKDB_GENERAL_CAST_NOINLINE __declspec(noinline)
#elif defined(__GNUC__)
#define DUCKDB_GENERAL_CAST_NOINLINE __attribute__((noinline))
#else
#define DUCKDB_GENERAL_CAST_NOINLINE
#endif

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
		return Invalidate<RESULT_TYPE>(mask, idx, cast_data);
	}

	//! Like Operation, but builds the message only while it is still needed: thrown by CAST, or recorded as the
	//! first error of a TRY_CAST. Later TRY_CAST errors are discarded (see HandleCastError::AssignError), so
	//! build_message is not called for them. Keeps the calling operator small enough to stay inlined in the cast loop
	template <class RESULT_TYPE, class MASK_TYPE, class BUILD_MESSAGE>
	static RESULT_TYPE OperationLazy(MASK_TYPE &mask, idx_t idx, VectorTryCastData &cast_data,
	                                 BUILD_MESSAGE &&build_message) {
		if (cast_data.parameters.NeedsErrorMessage()) {
			AssignLazyError(build_message, cast_data);
		}
		return Invalidate<RESULT_TYPE>(mask, idx, cast_data);
	}

private:
	//! Out of line so the message construction does not keep the calling operator from being inlined
	template <class BUILD_MESSAGE>
	DUCKDB_GENERAL_CAST_NOINLINE static void AssignLazyError(BUILD_MESSAGE &build_message,
	                                                         VectorTryCastData &cast_data) {
		HandleCastError::AssignError(build_message(), cast_data.parameters);
	}

	//! Marks row idx as failed; only valid after the error has been thrown or recorded
	template <class RESULT_TYPE, class MASK_TYPE>
	static RESULT_TYPE Invalidate(MASK_TYPE &mask, idx_t idx, VectorTryCastData &cast_data) {
		cast_data.all_converted = false;
		mask.SetInvalid(idx);
		return NullValue<RESULT_TYPE>();
	}
};

#undef DUCKDB_GENERAL_CAST_NOINLINE

} // namespace duckdb
