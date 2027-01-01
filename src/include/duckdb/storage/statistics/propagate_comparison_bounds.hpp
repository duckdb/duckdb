//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/storage/statistics/propagate_comparison_bounds.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/enums/expression_type.hpp"
#include "duckdb/common/enums/filter_propagate_result.hpp"
#include "duckdb/common/operator/comparison_operators.hpp"
#include "duckdb/common/types/value.hpp"

#include <type_traits>

namespace duckdb {

//! Prunes a comparison between two ranges [lmin, lmax] and [rmin, rmax].
template <class T>
inline FilterPropagateResult PropagateComparisonBounds(const T &lmin, const T &lmax, const T &rmin, const T &rmax,
                                                       ExpressionType comparison, bool has_null) {
	const auto always_true =
	    has_null ? FilterPropagateResult::FILTER_TRUE_OR_NULL : FilterPropagateResult::FILTER_ALWAYS_TRUE;
	const auto always_false =
	    has_null ? FilterPropagateResult::FILTER_FALSE_OR_NULL : FilterPropagateResult::FILTER_ALWAYS_FALSE;
	auto compare = [](auto op, const T &left, const T &right) {
		if constexpr (std::is_same_v<T, Value>) {
			if (left.IsNull() || right.IsNull()) {
				return false;
			}
		}
		return decltype(op)::Operation(left, right);
	};
	auto ranges_do_not_overlap = [&]() {
		return compare(GreaterThan {}, lmin, rmax) || compare(GreaterThan {}, rmin, lmax);
	};
	auto ranges_are_equal_constants = [&]() {
		return compare(Equals {}, lmin, lmax) && compare(Equals {}, rmin, rmax) && compare(Equals {}, lmin, rmin);
	};
	switch (comparison) {
	case ExpressionType::COMPARE_EQUAL:
		if (ranges_do_not_overlap()) {
			return always_false;
		}
		return FilterPropagateResult::NO_PRUNING_POSSIBLE;
	case ExpressionType::COMPARE_NOTEQUAL:
		if (ranges_are_equal_constants()) {
			return always_false;
		}
		if (ranges_do_not_overlap()) {
			return always_true;
		}
		return FilterPropagateResult::NO_PRUNING_POSSIBLE;
	case ExpressionType::COMPARE_GREATERTHAN:
		if (compare(GreaterThan {}, lmin, rmax)) {
			return always_true;
		}
		if (compare(GreaterThanEquals {}, rmin, lmax)) {
			return always_false;
		}
		return FilterPropagateResult::NO_PRUNING_POSSIBLE;
	case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
		if (compare(GreaterThanEquals {}, lmin, rmax)) {
			return always_true;
		}
		if (compare(GreaterThan {}, rmin, lmax)) {
			return always_false;
		}
		return FilterPropagateResult::NO_PRUNING_POSSIBLE;
	case ExpressionType::COMPARE_LESSTHAN:
		if (compare(LessThan {}, lmax, rmin)) {
			return always_true;
		}
		if (compare(GreaterThanEquals {}, lmin, rmax)) {
			return always_false;
		}
		return FilterPropagateResult::NO_PRUNING_POSSIBLE;
	case ExpressionType::COMPARE_LESSTHANOREQUALTO:
		if (compare(LessThanEquals {}, lmax, rmin)) {
			return always_true;
		}
		if (compare(GreaterThan {}, lmin, rmax)) {
			return always_false;
		}
		return FilterPropagateResult::NO_PRUNING_POSSIBLE;
	default:
		return FilterPropagateResult::NO_PRUNING_POSSIBLE;
	}
}

} // namespace duckdb
