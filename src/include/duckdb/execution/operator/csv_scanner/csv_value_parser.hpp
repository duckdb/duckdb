//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/execution/operator/csv_scanner/csv_value_parser.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/limits.hpp"
#include "duckdb/common/swar.hpp"
#include "duckdb/common/types/cast_helpers.hpp"
#include "duckdb/common/types/date.hpp"
#include "duckdb/common/types/decimal.hpp"
#include "duckdb/common/types/interval.hpp"
#include "duckdb/common/types/string_type.hpp"
#include "duckdb/common/types/timestamp.hpp"

#include "fast_float/fast_float.h"

namespace duckdb {

//! Reads the usual spelling of a value eight bytes at a time, and never a byte outside of it. A function returns false
//! for every other spelling, valid or not, which is left to the regular cast
class CSVValueParser {
public:
	//! Digits, with an optional minus sign when the type is signed
	template <class T>
	static inline bool TryInteger(const char *value, idx_t size, T &result) {
		const bool negative = NumericLimits<T>::IsSigned() && SkipMinus(value, size);
		uint64_t digits;
		if (!TryDigits(value, size, digits) || digits > static_cast<uint64_t>(NumericLimits<T>::Maximum())) {
			return false;
		}
		const auto number = static_cast<int64_t>(digits);
		result = static_cast<T>(negative ? -number : number);
		return true;
	}

	//! Digits with at most one separator, few enough for their number and the power of ten to be exact
	template <class T>
	static inline bool TryFloat(const char *value, idx_t size, char separator, T &result) {
		using format = duckdb_fast_float::binary_format<T>;
		constexpr idx_t max_fraction_digits = -format::min_exponent_fast_path();
		Number number;
		if (!TryNumber(value, size, separator, number) || number.digits > format::max_mantissa_fast_path() ||
		    number.fraction_digits > max_fraction_digits) {
			return false;
		}
		// the division of two exact numbers rounds once, to the closest value
		const auto power = format::exact_power_of_ten(static_cast<int64_t>(number.fraction_digits));
		const auto magnitude = static_cast<T>(number.digits) / power;
		result = number.negative ? -magnitude : magnitude;
		return true;
	}

	//! Digits with at most one separator, and no more of them behind it than the scale
	template <class T>
	static inline bool TryDecimal(const char *value, idx_t size, char separator, uint32_t width, uint32_t scale,
	                              T &result) {
		D_ASSERT(width <= DecimalWidth<T>::max && scale <= width);
		Number number;
		if (!TryNumber(value, size, separator, number) || number.fraction_digits > scale) {
			return false;
		}
		const idx_t missing_digits = scale - number.fraction_digits;
		if (number.digits >= static_cast<uint64_t>(NumericHelper::POWERS_OF_TEN[width - missing_digits])) {
			return false;
		}
		const auto unscaled = static_cast<int64_t>(number.digits) * NumericHelper::POWERS_OF_TEN[missing_digits];
		result = static_cast<T>(number.negative ? -unscaled : unscaled);
		return true;
	}

	//! YYYY-MM-DD
	static inline bool TryDate(const char *value, idx_t size, date_t &result) {
		uint64_t year;
		// the last two digits of the year, the month and the day
		DigitPairs pairs;
		if (size != DATE_SIZE || !TryDigits(value, YEAR_SIZE, year) ||
		    !TryDigitPairs(value + YEAR_SIZE - 2, '-', pairs)) {
			return false;
		}
		return Date::TryFromDate(static_cast<int32_t>(year), pairs.second, pairs.third, result);
	}

	//! YYYY-MM-DD HH:MM:SS, also with a T in between, up to six digits of a fraction, and a Z at the end
	static inline bool TryTimestamp(const char *value, idx_t size, timestamp_t &result) {
		if (size < TIMESTAMP_SIZE || (value[DATE_SIZE] != ' ' && value[DATE_SIZE] != 'T')) {
			return false;
		}
		const idx_t end = value[size - 1] == 'Z' ? size - 1 : size;
		if (end > TIMESTAMP_SIZE && value[TIMESTAMP_SIZE] != '.') {
			return false;
		}
		date_t date;
		DigitPairs time;
		if (!TryDate(value, DATE_SIZE, date) || !TryDigitPairs(value + DATE_SIZE + 1, ':', time) ||
		    time.first >= Interval::HOURS_PER_DAY || time.second >= Interval::MINS_PER_HOUR ||
		    time.third >= Interval::SECS_PER_MINUTE) {
			return false;
		}
		int64_t micros = time.first * Interval::MICROS_PER_HOUR + time.second * Interval::MICROS_PER_MINUTE +
		                 time.third * Interval::MICROS_PER_SEC;
		if (end > TIMESTAMP_SIZE) {
			const idx_t fraction_digits = end - TIMESTAMP_SIZE - 1;
			uint64_t fraction;
			if (fraction_digits > MICROS_DIGITS || !TryDigits(value + TIMESTAMP_SIZE + 1, fraction_digits, fraction)) {
				return false;
			}
			micros += static_cast<int64_t>(fraction) * NumericHelper::POWERS_OF_TEN[MICROS_DIGITS - fraction_digits];
		}
		return Timestamp::TryFromDatetime(date, dtime_t(micros), result);
	}

	//! Writes string_t(value, size), an inlined string is copied without a call
	static inline void WriteString(const char *value, idx_t size, string_t &result) {
		const auto length = UnsafeNumericCast<uint32_t>(size);
		if (size == 0 || size > string_t::INLINE_LENGTH) {
			result = string_t(value, length);
			return;
		}
		result = string_t(length);
		const auto target = result.GetPrefixWriteable();
		// the copies cover all bytes and overlap where there are fewer
		if (size >= sizeof(uint64_t)) {
			memcpy(target, value, sizeof(uint64_t));
			memcpy(target + size - sizeof(uint32_t), value + size - sizeof(uint32_t), sizeof(uint32_t));
		} else if (size >= sizeof(uint32_t)) {
			memcpy(target, value, sizeof(uint32_t));
			memcpy(target + size - sizeof(uint32_t), value + size - sizeof(uint32_t), sizeof(uint32_t));
		} else {
			target[0] = value[0];
			target[size / 2] = value[size / 2];
			target[size - 1] = value[size - 1];
		}
	}

private:
	//! The digits of a number without its separator, and how many of them are behind it
	struct Number {
		uint64_t digits;
		idx_t fraction_digits;
		bool negative;
	};
	//! Three numbers of two digits
	struct DigitPairs {
		int32_t first;
		int32_t second;
		int32_t third;
	};

	static inline uint64_t LoadWord(const char *value) {
		return LoadLE<uint64_t>(const_data_ptr_cast(value));
	}

	//! Flags the first separator in a word, and possibly bytes above it
	static inline uint64_t FindSeparator(uint64_t word, char separator) {
		return SwarWord::MaybeZeroBytes(word ^ SwarWord::Repeat(static_cast<uint8_t>(separator)));
	}
	//! The byte of the first flag, or the size of a word if there is none
	static inline idx_t Position(uint64_t flags) {
		return CountZeros<uint64_t>::Trailing(flags) / 8;
	}

	static inline bool SkipMinus(const char *&value, idx_t &size) {
		const bool negative = size > 0 && *value == '-';
		value += negative;
		size -= negative;
		return negative;
	}

	//! The number that the first `size` bytes of a word form, false if one of them is not a digit
	static inline bool TryWord(uint64_t word, idx_t size, uint64_t &result) {
		D_ASSERT(size > 0 && size <= SwarWord::SIZE);
		const uint64_t digits = (word ^ ZEROS) << (8 * (SwarWord::SIZE - size));
		result = SwarWord::DigitsToNumber(digits);
		return SwarWord::AtMost(digits, NINES);
	}

	//! The number that digits form, `first` is the first word of the value
	static inline bool TryDigits(const char *value, idx_t size, uint64_t first, uint64_t &result) {
		// the first word takes the digits that do not fill one
		idx_t pos = (size - 1) % SwarWord::SIZE + 1;
		bool valid = TryWord(first, pos, result);
		for (; pos < size; pos += SwarWord::SIZE) {
			uint64_t digits;
			valid = TryWord(LoadWord(value + pos), SwarWord::SIZE, digits) && valid;
			result = result * WORD_WEIGHT + digits;
		}
		return valid;
	}
	static inline bool TryDigits(const char *value, idx_t size, uint64_t &result) {
		if (size == 0 || size > MAX_DIGITS) {
			return false;
		}
		const bool partial = size < SwarWord::SIZE;
		const uint64_t first = partial ? SwarWord::LoadPartial(const_data_ptr_cast(value), size) : LoadWord(value);
		return TryDigits(value, size, first, result);
	}

	//! Digits with at most one separator, behind an optional minus sign. At most 16 characters follow the sign, and if
	//! there are more than eight, a separator has a digit in front of it and one to eight digits behind it
	static inline bool TryNumber(const char *value, idx_t size, char separator, Number &result) {
		result.negative = SkipMinus(value, size);
		if (size == 0 || size > 2 * SwarWord::SIZE) {
			return false;
		}
		if (size > SwarWord::SIZE) {
			return TryLongNumber(value, size, separator, result);
		}
		// take the separator out of the word, the digits behind it close the gap
		const uint64_t word = SwarWord::LoadPartial(const_data_ptr_cast(value), size);
		const uint64_t found = FindSeparator(word, separator);
		const uint64_t before = ((found & (0 - found)) >> 7) - 1;
		const idx_t digits = size - (found != 0);
		result.fraction_digits = found ? digits - Position(found) : 0;
		return digits > 0 && TryWord((word & before) | ((word >> 8) & ~before), digits, result.digits);
	}

	//! TryNumber for one to two words, the digits before and behind the separator are two numbers
	static inline bool TryLongNumber(const char *value, idx_t size, char separator, Number &result) {
		const uint64_t first = LoadWord(value);
		const uint64_t last = LoadWord(value + size - SwarWord::SIZE);
		idx_t whole_digits = Position(FindSeparator(first, separator));
		if (whole_digits == SwarWord::SIZE) {
			whole_digits = size - SwarWord::SIZE + Position(FindSeparator(last, separator));
		}
		if (whole_digits == size) {
			result.fraction_digits = 0;
			return TryDigits(value, size, first, result.digits);
		}
		result.fraction_digits = size - whole_digits - 1;
		if (whole_digits == 0 || result.fraction_digits == 0 || result.fraction_digits > SwarWord::SIZE) {
			return false;
		}
		uint64_t fraction;
		const uint64_t fraction_word = last >> (8 * (SwarWord::SIZE - result.fraction_digits));
		if (!TryDigits(value, whole_digits, first, result.digits) ||
		    !TryWord(fraction_word, result.fraction_digits, fraction)) {
			return false;
		}
		const auto weight = static_cast<uint64_t>(NumericHelper::POWERS_OF_TEN[result.fraction_digits]);
		result.digits = result.digits * weight + fraction;
		return true;
	}

	//! Three pairs of digits with the separator between them
	static inline bool TryDigitPairs(const char *value, char separator, DigitPairs &result) {
		const uint64_t separators = SwarWord::Repeat(static_cast<uint8_t>(separator)) & PAIR_SEPARATORS;
		const uint64_t digits = LoadWord(value) ^ ((ZEROS & ~PAIR_SEPARATORS) | separators);
		// the number of a pair ends up in the byte of its first digit
		const uint64_t pairs = digits * 10 + (digits >> 8);
		result.first = static_cast<uint8_t>(pairs);
		result.second = static_cast<uint8_t>(pairs >> 24);
		result.third = static_cast<uint8_t>(pairs >> 48);
		return SwarWord::AtMost(digits, NINES & ~PAIR_SEPARATORS);
	}

private:
	static constexpr uint64_t ZEROS = SwarWord::Repeat('0');
	static constexpr uint64_t NINES = SwarWord::Repeat(9);
	//! The bytes of the two separators in a word like 23:59:59
	static constexpr uint64_t PAIR_SEPARATORS = 0x0000FF0000FF0000ULL;
	//! More digits can overflow an unsigned word
	static constexpr idx_t MAX_DIGITS = 19;
	//! What a digit gains when a word of digits follows it
	static constexpr uint64_t WORD_WEIGHT = 100000000;
	static constexpr idx_t YEAR_SIZE = 4;
	static constexpr idx_t DATE_SIZE = 10;
	static constexpr idx_t TIMESTAMP_SIZE = 19;
	static constexpr idx_t MICROS_DIGITS = 6;
};

} // namespace duckdb
