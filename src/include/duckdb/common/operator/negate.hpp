#pragma once

#include "duckdb/common/limits.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/numeric_utils.hpp"

namespace duckdb {

struct NegateOperator {
	template <class T>
	static bool CanNegate(T input) {
		using Limits = NumericLimits<T>;
		if (!Limits::IsSigned()) {
			return input == T(0);
		}
		return Limits::Minimum() != input;
	}

	template <class TA, class TR>
	static inline TR Operation(TA input) {
		if (!CanNegate<TA>(input)) {
			throw OutOfRangeException("Overflow in negation of numeric value!");
		}
		return static_cast<TR>(-static_cast<TR>(input));
	}
};

//! Negation the type or the statistics prove in range: the integer minimum wraps instead of erroring
struct NegateNoCheckOperator {
	static constexpr bool SUPPORTS_DENSE_DICTIONARY = true;

	template <class TA, class TR>
	static inline TR Operation(TA input) {
		return static_cast<TR>(-wrapping_t<TR>(input));
	}
};

// Specialization for floating point (always negatable)
template <>
inline bool NegateOperator::CanNegate(float input) {
	return true;
}
template <>
inline bool NegateOperator::CanNegate(double input) {
	return true;
}

} // namespace duckdb
