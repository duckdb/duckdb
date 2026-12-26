//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/function/arg_properties.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/common.hpp"

namespace duckdb {

//! Monotonicity of a function in one argument (other args held constant).
enum class Monotonicity : uint8_t {
	UNKNOWN = 0,
	CONSTANT,
	NON_DECREASING,
	STRICTLY_INCREASING,
	NON_INCREASING,
	STRICTLY_DECREASING,
};

//! Exact rounding of an argument to an integer, preserving NaN and infinities.
enum class IntegerRounding : uint8_t { UNKNOWN = 0, FLOOR, CEIL, TRUNCATE };

//! Per-argument metadata for a scalar function.
struct ArgProperties {
	Monotonicity monotonicity = Monotonicity::UNKNOWN;
	IntegerRounding integer_rounding = IntegerRounding::UNKNOWN;
	//! True if the function always returns a non-NULL value without throwing across the argument's finite domain.
	bool total_on_finite_domain = false;

	ArgProperties &RoundsToInteger(IntegerRounding rounding) {
		integer_rounding = rounding;
		return *this;
	}
	ArgProperties &TotalOnFiniteDomain() {
		total_on_finite_domain = true;
		return *this;
	}
	ArgProperties &StrictlyIncreasing() {
		monotonicity = Monotonicity::STRICTLY_INCREASING;
		return *this;
	}
	ArgProperties &NonDecreasing() {
		monotonicity = Monotonicity::NON_DECREASING;
		return *this;
	}
	ArgProperties &StrictlyDecreasing() {
		monotonicity = Monotonicity::STRICTLY_DECREASING;
		return *this;
	}
	ArgProperties &NonIncreasing() {
		monotonicity = Monotonicity::NON_INCREASING;
		return *this;
	}
	ArgProperties &Constant() {
		monotonicity = Monotonicity::CONSTANT;
		return *this;
	}
};

constexpr bool IsMonotonicIncreasing(Monotonicity m) {
	return m == Monotonicity::NON_DECREASING || m == Monotonicity::STRICTLY_INCREASING;
}
constexpr bool IsMonotonicDecreasing(Monotonicity m) {
	return m == Monotonicity::NON_INCREASING || m == Monotonicity::STRICTLY_DECREASING;
}
constexpr bool IsKnownMonotonic(Monotonicity m) {
	return m != Monotonicity::UNKNOWN;
}
constexpr bool IsStrict(Monotonicity m) {
	return m == Monotonicity::STRICTLY_INCREASING || m == Monotonicity::STRICTLY_DECREASING;
}

} // namespace duckdb
