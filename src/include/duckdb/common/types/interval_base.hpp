//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/types/interval_base.hpp
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/numeric_utils.hpp"

#include <functional>

namespace duckdb {

class Serializer;
class Deserializer;

struct IntervalConstants {
	static constexpr int64_t DAYS_PER_MONTH = 30;
	static constexpr int64_t MICROS_PER_DAY = 86400000000LL;
};

struct interval_t { // NOLINT
	int32_t months;
	int32_t days;
	int64_t micros;

	inline void Normalize(int64_t &months, int64_t &days, int64_t &micros) const;

	// Normalize to interval bounds.
	inline static void Borrow(const int64_t msf, int64_t &lsf, int32_t &f, const int64_t scale);
	inline interval_t Normalize() const;

	inline bool operator==(const interval_t &right) const {
		//	Quick equality check
		const auto &left = *this;
		if (left.months == right.months && left.days == right.days && left.micros == right.micros) {
			return true;
		}

		int64_t lmonths, ldays, lmicros;
		int64_t rmonths, rdays, rmicros;
		left.Normalize(lmonths, ldays, lmicros);
		right.Normalize(rmonths, rdays, rmicros);

		return lmonths == rmonths && ldays == rdays && lmicros == rmicros;
	}
	inline bool operator!=(const interval_t &right) const {
		return !(*this == right);
	}

	//! True when the raw (months, days, micros) fields are identical, without normalizing first. Unlike operator==
	//! (which falls back to a normalized comparison, so INTERVAL 1 MONTH == INTERVAL 30 DAY), this is a strict
	//! field-wise test: two intervals that are only equal after normalization are not the same here.
	inline bool SameFields(const interval_t &right) const {
		return months == right.months && days == right.days && micros == right.micros;
	}

	inline bool operator>(const interval_t &right) const {
		const auto &left = *this;
		int64_t lmonths, ldays, lmicros;
		int64_t rmonths, rdays, rmicros;
		left.Normalize(lmonths, ldays, lmicros);
		right.Normalize(rmonths, rdays, rmicros);

		if (lmonths > rmonths) {
			return true;
		} else if (lmonths < rmonths) {
			return false;
		}
		if (ldays > rdays) {
			return true;
		} else if (ldays < rdays) {
			return false;
		}
		return lmicros > rmicros;
	}

	inline bool operator<(const interval_t &right) const {
		return right > *this;
	}

	inline bool operator<=(const interval_t &right) const {
		return !(*this > right);
	}

	inline bool operator>=(const interval_t &right) const {
		return !(*this < right);
	}

	inline bool IsFinite() const {
		return true;
	}

	// Serialization
	void Serialize(Serializer &serializer) const;
	static interval_t Deserialize(Deserializer &source);
};

void interval_t::Normalize(int64_t &months, int64_t &days, int64_t &micros) const {
	auto &input = *this;

	//  Carry left, borrowing so that the remainders are never negative.
	//  Truncating division would leave e.g. 1 month -4 days unnormalized, which then compares above 26 days.
	micros = input.micros;
	int64_t carry_days = micros / IntervalConstants::MICROS_PER_DAY;
	micros -= carry_days * IntervalConstants::MICROS_PER_DAY;
	if (micros < 0) {
		--carry_days;
		micros += IntervalConstants::MICROS_PER_DAY;
	}

	days = input.days;
	days += carry_days;
	int64_t carry_months = days / IntervalConstants::DAYS_PER_MONTH;
	days -= carry_months * IntervalConstants::DAYS_PER_MONTH;
	if (days < 0) {
		--carry_months;
		days += IntervalConstants::DAYS_PER_MONTH;
	}

	months = input.months;
	months += carry_months;
}

void interval_t::Borrow(const int64_t msf, int64_t &lsf, int32_t &f, const int64_t scale) {
	if (msf > NumericLimits<int32_t>::Maximum()) {
		f = NumericLimits<int32_t>::Maximum();
	} else if (msf < NumericLimits<int32_t>::Minimum()) {
		f = NumericLimits<int32_t>::Minimum();
	} else {
		f = UnsafeNumericCast<int32_t>(msf);
		return;
	}

	//	The borrowed amount is not always representable, so saturate instead of overflowing.
	//	Normalize leaves lsf in [0, scale), so the headroom below keeps the addition in range as well.
	const int64_t remainder = msf - f;
	const int64_t max_units = NumericLimits<int64_t>::Maximum() / scale - 1;
	if (remainder > max_units) {
		lsf = NumericLimits<int64_t>::Maximum();
	} else if (remainder < -max_units) {
		lsf = NumericLimits<int64_t>::Minimum();
	} else {
		lsf += remainder * scale;
	}
}

interval_t interval_t::Normalize() const {
	interval_t result;

	int64_t mm;
	int64_t dd;
	Normalize(mm, dd, result.micros);

	//  Borrow right on overflow
	Borrow(mm, dd, result.months, IntervalConstants::DAYS_PER_MONTH);
	Borrow(dd, result.micros, result.days, IntervalConstants::MICROS_PER_DAY);

	return result;
}

} // namespace duckdb

namespace std {
template <>
struct hash<duckdb::interval_t> {
	size_t operator()(const duckdb::interval_t &val) const {
		int64_t months, days, micros;
		val.Normalize(months, days, micros);
		using std::hash;

		return hash<int32_t> {}(duckdb::UnsafeNumericCast<int32_t>(days)) ^
		       hash<int32_t> {}(duckdb::UnsafeNumericCast<int32_t>(months)) ^ hash<int64_t> {}(micros);
	}
};
} // namespace std
