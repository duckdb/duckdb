//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/vector_operations/bitmap_comparison.hpp
//
// Compare a flat vector against a constant into one bitmap word per 64 rows.
//===----------------------------------------------------------------------===//
#pragma once

#include "duckdb/common/autovec.hpp"
#include "duckdb/common/operator/comparison_operators.hpp"
#include "duckdb/common/types/selection_result.hpp"

#include <cstring>
#include <type_traits>

namespace duckdb {

//! DuckDB's comparisons as branch-free expressions (bitwise, not short-circuit, so the loop stays vectorizable):
//! NaN equals NaN and is larger than everything else
template <class OP, class T>
static inline bool BitmapCompare(T a, T b) {
	if constexpr (std::is_same<OP, NotEquals>::value) {
		return !BitmapCompare<Equals>(a, b);
	} else if constexpr (std::is_same<OP, LessThan>::value) {
		return BitmapCompare<GreaterThan>(b, a);
	} else if constexpr (std::is_same<OP, GreaterThanEquals>::value) {
		return !BitmapCompare<GreaterThan>(b, a);
	} else if constexpr (std::is_same<OP, LessThanEquals>::value) {
		return !BitmapCompare<GreaterThan>(a, b);
	} else if constexpr (!std::is_floating_point<T>::value) {
		return OP::template Operation<T>(a, b);
	} else if constexpr (std::is_same<OP, Equals>::value) {
		return ((a != a) & (b != b)) | (a == b);
	} else {
		return (b == b) & ((a != a) | (a > b));
	}
}

//! Compare every row against the constant, 64 rows per word; the bits past count stay zero
template <class T, class OP>
static inline void CompareToBitmap(const T *data, T constant, idx_t count, validity_t *bitmap) {
	RunAutoVecKernel([&](auto wide) DUCKDB_AUTOVEC_INLINE {
		for (idx_t i = 0; i < count; i += 64) {
			uint8_t bytes[64];
			const idx_t n = count - i < 64 ? count - i : 64;
			for (idx_t j = 0; j < n; j++) {
				bytes[j] = uint8_t(BitmapCompare<OP>(data[i + j], constant));
			}
			if (n < 64) {
				std::memset(bytes + n, 0, 64 - n);
			}
			bitmap[i / 64] = BoolsToBits(bytes, wide);
		}
	});
}

} // namespace duckdb
