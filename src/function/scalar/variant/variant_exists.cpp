#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/common/vector/vector_writer.hpp"
#include "duckdb/common/types/variant_iterator.hpp"
#include "duckdb/function/scalar/variant_path_function.hpp"
#include "duckdb/function/scalar/variant_functions.hpp"

namespace duckdb {

static void WriteExistsResult(const optional<VariantNode> &node, VectorWriter<bool> &existence_writer) {
	if (!node) {
		existence_writer.WriteValue(false);
		return;
	}
	existence_writer.WriteValue(true);
}

//! Writes whether the value of a typed row exists, without resolving the value
static void WriteTypedExistsResult(const VectorIterator<VectorVariantType> &variants,
                                   const VariantTypedPath &typed_path, idx_t row_idx,
                                   VectorWriter<bool> &existence_writer) {
	existence_writer.WriteValue(!variants.IsTypedPathMissing(typed_path, row_idx));
}

static void VariantExistsFunction(DataChunk &input, ExpressionState &state, Vector &result) {
	const auto path = VariantPathFunction::GetSinglePath(input, state);
	if (path) {
		const auto count = input.size();
		const VectorIterator<VectorVariantType> variants(input.data[0]);
		const auto typed_path = variants.ResolveTypedPath(*path, count);
		VariantPathFunction::ExecuteUnary<bool>(variants, typed_path, *path, result, count, WriteExistsResult,
		                                        WriteTypedExistsResult);
		return;
	}
	VariantPathFunction::Execute<bool>(input, state, result, WriteExistsResult);
}

ScalarFunctionSet VariantExistsFun::GetFunctions() {
	return VariantPathFunction::CreateFunctionSet("variant_exists", VariantExistsFunction, LogicalType::BOOLEAN, false);
}

} // namespace duckdb
