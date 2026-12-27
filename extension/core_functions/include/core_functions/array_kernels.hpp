#pragma once
#include "duckdb/common/typedefs.hpp"
#include "duckdb/common/algorithm.hpp"
#include "duckdb/common/autovec.hpp"
#include <cmath>

namespace duckdb {

//-------------------------------------------------------------------------
// Folding Operations
//-------------------------------------------------------------------------
//! Shorter arrays are summed in order, because adding up the partial sums can cost more than they save
static constexpr idx_t ARRAY_FOLD_MIN_LANES_COUNT = 96;

//! Folds the element pairs into a single sum in order
template <class OP, class TYPE>
static TYPE ArrayFoldOrdered(const TYPE *lhs_data, const TYPE *rhs_data, const idx_t count) {
	TYPE result = 0;

	auto lhs_ptr = lhs_data;
	auto rhs_ptr = rhs_data;

	for (idx_t i = 0; i < count; i++) {
		const auto x = *lhs_ptr++;
		const auto y = *rhs_ptr++;
		OP::Accumulate(result, x, y);
	}

	return result;
}

//! Folds the element pairs into a cache line of partial sums, so the compiler can vectorize the loop
template <class OP, class TYPE>
static DUCKDB_NOINLINE TYPE ArrayFoldLanes(const TYPE *lhs_data, const TYPE *rhs_data, const idx_t count) {
	constexpr idx_t LANES = 64 / sizeof(TYPE);
	TYPE lanes[LANES] = {};
	idx_t i = 0;
	for (; i + LANES <= count; i += LANES) {
		for (idx_t lane = 0; lane < LANES; lane++) {
			OP::Accumulate(lanes[lane], lhs_data[i + lane], rhs_data[i + lane]);
		}
	}
	TYPE result = 0;
	// adding the halves together first shortens the chain of dependent additions
	for (idx_t lane = 0; lane < LANES / 2; lane++) {
		result += lanes[lane] + lanes[lane + LANES / 2];
	}
	for (; i < count; i++) {
		OP::Accumulate(result, lhs_data[i], rhs_data[i]);
	}
	if (!std::isfinite(result)) {
		// a partial sum can overflow where the sum in order does not
		return ArrayFoldOrdered<OP>(lhs_data, rhs_data, count);
	}
	return result;
}

template <class OP, class TYPE>
static TYPE ArrayFoldSum(const TYPE *lhs_data, const TYPE *rhs_data, const idx_t count) {
	if (count < ARRAY_FOLD_MIN_LANES_COUNT) {
		return ArrayFoldOrdered<OP>(lhs_data, rhs_data, count);
	}
	return ArrayFoldLanes<OP>(lhs_data, rhs_data, count);
}

// multiplying and adding in one expression lets compilers fuse them
struct ProductSum {
	template <class TYPE>
	static void Accumulate(TYPE &sum, const TYPE x, const TYPE y) {
		sum += x * y;
	}
};

struct SquaredDifferenceSum {
	template <class TYPE>
	static void Accumulate(TYPE &sum, const TYPE x, const TYPE y) {
		const auto diff = x - y;
		sum += diff * diff;
	}
};

struct InnerProductOp {
	static constexpr bool ALLOW_EMPTY = true;

	template <class TYPE>
	static TYPE Operation(const TYPE *lhs_data, const TYPE *rhs_data, const idx_t count) {
		return ArrayFoldSum<ProductSum>(lhs_data, rhs_data, count);
	}
};

struct NegativeInnerProductOp {
	static constexpr bool ALLOW_EMPTY = true;

	template <class TYPE>
	static TYPE Operation(const TYPE *lhs_data, const TYPE *rhs_data, const idx_t count) {
		return -InnerProductOp::Operation(lhs_data, rhs_data, count);
	}
};

struct CosineSimilarityOp {
	static constexpr bool ALLOW_EMPTY = false;

	template <class TYPE>
	static TYPE Operation(const TYPE *lhs_data, const TYPE *rhs_data, const idx_t count) {
		const auto sums = count < ARRAY_FOLD_MIN_LANES_COUNT ? SumOrdered(lhs_data, rhs_data, count)
		                                                     : SumLanes(lhs_data, rhs_data, count);
		const auto distance = sums.distance;
		const auto norm_product = sums.norm_l * sums.norm_r;
		if (!std::isfinite(distance) || !std::isfinite(norm_product) ||
		    norm_product < std::numeric_limits<TYPE>::min()) {
			// the computation overflowed or underflowed (or there are NaN / infinite values)
			return ScaledSimilarity(lhs_data, rhs_data, count);
		}
		return Clamp(distance / std::sqrt(norm_product));
	}

private:
	template <class TYPE>
	struct Sums {
		TYPE distance;
		TYPE norm_l;
		TYPE norm_r;
	};

	template <class TYPE>
	static Sums<TYPE> SumOrdered(const TYPE *lhs_data, const TYPE *rhs_data, const idx_t count) {
		TYPE distance = 0;
		TYPE norm_l = 0;
		TYPE norm_r = 0;

		auto l_ptr = lhs_data;
		auto r_ptr = rhs_data;

		for (idx_t i = 0; i < count; i++) {
			const auto x = *l_ptr++;
			const auto y = *r_ptr++;
			distance += x * y;
			norm_l += x * x;
			norm_r += y * y;
		}
		return {distance, norm_l, norm_r};
	}

	//! Computes all three sums in one pass over partial sums, so the compiler can vectorize the loop
	template <class TYPE>
	static DUCKDB_NOINLINE Sums<TYPE> SumLanes(const TYPE *lhs_data, const TYPE *rhs_data, const idx_t count) {
		constexpr idx_t LANES = 8;
		TYPE distance_lanes[LANES] = {};
		TYPE norm_l_lanes[LANES] = {};
		TYPE norm_r_lanes[LANES] = {};
		idx_t i = 0;
		for (; i + LANES <= count; i += LANES) {
			for (idx_t lane = 0; lane < LANES; lane++) {
				const auto x = lhs_data[i + lane];
				const auto y = rhs_data[i + lane];
				distance_lanes[lane] += x * y;
				norm_l_lanes[lane] += x * x;
				norm_r_lanes[lane] += y * y;
			}
		}
		TYPE distance = 0;
		TYPE norm_l = 0;
		TYPE norm_r = 0;
		for (idx_t lane = 0; lane < LANES; lane++) {
			distance += distance_lanes[lane];
			norm_l += norm_l_lanes[lane];
			norm_r += norm_r_lanes[lane];
		}
		for (; i < count; i++) {
			const auto x = lhs_data[i];
			const auto y = rhs_data[i];
			distance += x * y;
			norm_l += x * x;
			norm_r += y * y;
		}
		return {distance, norm_l, norm_r};
	}

	template <class TYPE>
	static TYPE Clamp(TYPE similarity) {
		if (std::isnan(similarity)) {
			return similarity;
		}
		return std::max(static_cast<TYPE>(-1.0), std::min(similarity, static_cast<TYPE>(1.0)));
	}

	//! Computes the similarity with both vectors scaled by their largest absolute value, which does not change the
	//! similarity, but avoids overflow and underflow
	template <class TYPE>
	static TYPE ScaledSimilarity(const TYPE *lhs_data, const TYPE *rhs_data, const idx_t count) {
		TYPE max_l = 0;
		TYPE max_r = 0;
		for (idx_t i = 0; i < count; i++) {
			max_l = std::max(max_l, std::abs(lhs_data[i]));
			max_r = std::max(max_r, std::abs(rhs_data[i]));
		}
		if (max_l == 0 || max_r == 0 || !std::isfinite(max_l) || !std::isfinite(max_r)) {
			// the similarity is undefined for zero and infinite vectors
			return std::numeric_limits<TYPE>::quiet_NaN();
		}
		TYPE distance = 0;
		TYPE norm_l = 0;
		TYPE norm_r = 0;
		for (idx_t i = 0; i < count; i++) {
			const auto x = lhs_data[i] / max_l;
			const auto y = rhs_data[i] / max_r;
			distance += x * y;
			norm_l += x * x;
			norm_r += y * y;
		}
		return Clamp(distance / std::sqrt(norm_l * norm_r));
	}
};

struct CosineDistanceOp {
	static constexpr bool ALLOW_EMPTY = false;

	template <class TYPE>
	static TYPE Operation(const TYPE *lhs_data, const TYPE *rhs_data, const idx_t count) {
		return static_cast<TYPE>(1.0) - CosineSimilarityOp::Operation(lhs_data, rhs_data, count);
	}
};

struct DistanceSquaredOp {
	static constexpr bool ALLOW_EMPTY = true;

	template <class TYPE>
	static TYPE Operation(const TYPE *lhs_data, const TYPE *rhs_data, const idx_t count) {
		return ArrayFoldSum<SquaredDifferenceSum>(lhs_data, rhs_data, count);
	}
};

struct DistanceOp {
	static constexpr bool ALLOW_EMPTY = true;

	template <class TYPE>
	static TYPE Operation(const TYPE *lhs_data, const TYPE *rhs_data, const idx_t count) {
		return std::sqrt(DistanceSquaredOp::Operation(lhs_data, rhs_data, count));
	}
};

} // namespace duckdb
