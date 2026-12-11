//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/exact_division.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/hugeint.hpp"
#include "duckdb/common/types/hugeint.hpp"
#include "duckdb/common/uint128_arithmetic.hpp"

#include <algorithm>
#include <cmath>
#include <limits>

namespace duckdb {

namespace exact_division_detail {

constexpr uint32_t BitLength(uint64_t upper, uint64_t lower) {
	return upper ? 128 - Uint64LeadingZeros(upper) : 64 - Uint64LeadingZeros(lower);
}

//! numerator / divisor * 2^exponent rounded to the nearest double, ties to even.
//! Returns false when the divisor is wider than 73 bits.
inline bool TryDivide(uint64_t num_upper, uint64_t num_lower, uint64_t div_upper, uint64_t div_lower, int32_t exponent,
                      double &result) {
	// the quotient keeps 55 bits: the 53 of a double, a rounding bit and a bit that is set if anything was discarded
	constexpr int32_t QUOTIENT_BITS = 55;
	const auto num_bits = static_cast<int32_t>(BitLength(num_upper, num_lower));
	const auto div_bits = static_cast<int32_t>(BitLength(div_upper, div_lower));
	if (div_bits > 128 - QUOTIENT_BITS) {
		return false;
	}
	// shift the numerator left until the quotient has at least 55 bits
	const auto wanted_bits = QUOTIENT_BITS + div_bits;
	const auto shift = static_cast<uint32_t>(wanted_bits > num_bits ? wanted_bits - num_bits : 0);
	if (shift >= 64) {
		num_upper = num_lower << (shift - 64);
		num_lower = 0;
	} else if (shift > 0) {
		num_upper = (num_upper << shift) | (num_lower >> (64 - shift));
		num_lower <<= shift;
	}
	const auto division = Uint128DivMod(num_upper, num_lower, div_upper, div_lower);
	// a quotient wider than 64 bits moves its low bits out, they only matter as a sticky bit
	const auto dropped_bits = division.quotient_upper ? 64 - Uint64LeadingZeros(division.quotient_upper) : 0;
	uint64_t quotient = division.quotient_lower;
	bool inexact = division.remainder_upper != 0 || division.remainder_lower != 0;
	if (dropped_bits == 64) {
		quotient = division.quotient_upper;
		inexact = inexact || division.quotient_lower != 0;
	} else if (dropped_bits > 0) {
		quotient = (division.quotient_upper << (64 - dropped_bits)) | (division.quotient_lower >> dropped_bits);
		inexact = inexact || (division.quotient_lower & ((static_cast<uint64_t>(1) << dropped_bits) - 1)) != 0;
	}
	// the sticky bit sits below the rounding bit, so the conversion to double rounds once
	result = std::ldexp(static_cast<double>(quotient | (inexact ? 1 : 0)),
	                    exponent + static_cast<int32_t>(dropped_bits) - static_cast<int32_t>(shift));
	return true;
}

} // namespace exact_division_detail

//! The largest DECIMAL scale whose 5^scale fits 64 bits
constexpr uint32_t EXACT_DIVISION_MAX_SCALE = 27;

//! numerator / (count * 10^scale) rounded to double once. Precondition: count is not zero.
//! 10^scale is 5^scale * 2^scale, so the divisor is count * 5^scale and the exponent of the result moves by -scale.
//! The single rounding covers every divisor below 2^73, that is a DECIMAL scale of up to 27 and a count below
//! 2^73 / 5^scale (about 2.5 billion at scale 18). A larger scale or count is divided in long double, which rounds
//! the sum, the divisor and the quotient separately, and so can differ from the correctly rounded average.
inline double DivideHugeintToDouble(hugeint_t numerator, uint64_t count, uint32_t scale) {
	if (scale <= EXACT_DIVISION_MAX_SCALE) {
		uint64_t power = 1;
		for (uint32_t i = 0; i < scale; i++) {
			power *= 5;
		}
		uint64_t divisor_upper = 0;
		const uint64_t divisor_lower = Uint64MultiplyFull(count, power, divisor_upper);
		// MINIMUM negates to itself, and its bits read as unsigned are its magnitude 2^127
		const bool negative = numerator.upper < 0;
		const auto magnitude = negative ? HugeintNegate(numerator) : numerator;
		if (magnitude.upper == 0 && magnitude.lower == 0) {
			return 0;
		}
		double result;
		if (exact_division_detail::TryDivide(static_cast<uint64_t>(magnitude.upper), magnitude.lower, divisor_upper,
		                                     divisor_lower, -static_cast<int32_t>(scale), result)) {
			return negative ? -result : result;
		}
	}
	const auto divisor = std::pow(10.0L, static_cast<long double>(scale));
	const auto max_divisor = std::numeric_limits<long double>::max() / static_cast<long double>(count);
	if (std::isfinite(divisor) && divisor <= max_divisor) {
		return static_cast<double>(Hugeint::Cast<long double>(numerator) / (static_cast<long double>(count) * divisor));
	}
	auto quotient = Hugeint::Cast<long double>(numerator) / static_cast<long double>(count);
	// 10^scale overflows long double (it is a 64-bit double on MSVC): divide by powers of ten that fit, one at a time
	for (auto remaining = scale; remaining > 0;) {
		const auto step = std::min<uint32_t>(remaining, 300);
		quotient /= std::pow(10.0L, static_cast<long double>(step));
		remaining -= step;
	}
	return static_cast<double>(quotient);
}

} // namespace duckdb
