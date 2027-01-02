//===----------------------------------------------------------------------===//
//                         DuckDB
//
// icu-strtime.hpp
//
// The strftime and strptime format strings of the engine, and the text of
// its TIMESTAMPTZ and TIMETZ casts.
//
//===----------------------------------------------------------------------===//

#pragma once

#include "icu_common.hpp"

#include <string_view>

namespace duckdb_icu {

using duckdb::cxx::date_t;

//! The parts of a date and time of day. The month and day count from 1; the year is the proleptic Gregorian year, in
//! which 1 BC is 0.
struct TimeParts {
	int32_t year = 0;
	int32_t month = 1;
	int32_t day = 1;
	int32_t hour = 0;
	int32_t minute = 0;
	int32_t second = 0;
	//! The fraction of the second, in nanoseconds or microseconds
	int32_t fraction = 0;
	//! The offset from UTC in seconds, east positive
	int32_t utc_offset = 0;
};

enum class StrTimeSpecifier : uint8_t {
	ABBREVIATED_WEEKDAY_NAME,     // %a
	FULL_WEEKDAY_NAME,            // %A
	WEEKDAY_DECIMAL,              // %w
	WEEKDAY_ISO,                  // %u
	DAY_OF_MONTH_PADDED,          // %d
	DAY_OF_MONTH,                 // %-d
	ABBREVIATED_MONTH_NAME,       // %b, %h
	FULL_MONTH_NAME,              // %B
	MONTH_DECIMAL_PADDED,         // %m
	MONTH_DECIMAL,                // %-m
	YEAR_WITHOUT_CENTURY_PADDED,  // %y
	YEAR_WITHOUT_CENTURY,         // %-y
	YEAR_DECIMAL,                 // %Y
	YEAR_ISO,                     // %G
	HOUR_24_PADDED,               // %H
	HOUR_24_DECIMAL,              // %-H
	HOUR_12_PADDED,               // %I
	HOUR_12_DECIMAL,              // %-I
	AM_PM,                        // %p
	MINUTE_PADDED,                // %M
	MINUTE_DECIMAL,               // %-M
	SECOND_PADDED,                // %S
	SECOND_DECIMAL,               // %-S
	NANOSECOND_PADDED,            // %n
	MICROSECOND_PADDED,           // %f
	MILLISECOND_PADDED,           // %g
	UTC_OFFSET,                   // %z
	TZ_NAME,                      // %Z
	DAY_OF_YEAR_PADDED,           // %j
	DAY_OF_YEAR_DECIMAL,          // %-j
	WEEK_NUMBER_PADDED_SUN_FIRST, // %U
	WEEK_NUMBER_PADDED_MON_FIRST, // %W
	WEEK_NUMBER_ISO,              // %V
};

//! A parsed format string, e.g. `%A, %-d %B %Y`
class StrTimeFormat {
public:
	bool HasSpecifier(StrTimeSpecifier specifier) const;

protected:
	//! Parses a format string, with the error message of the engine
	//! @throws InvalidInputException When the format string is not valid
	static void Create(std::string_view format_text, StrTimeFormat &format);

	//! The format specifiers
	vector<StrTimeSpecifier> specifiers;
	//! The literals around the specifiers: literals[0], specifiers[0], literals[1], ..., specifiers[n - 1], literals[n]
	vector<string> literals;

private:
	//! The error of a format string that is not valid, or empty
	static string Parse(const string &format_string, StrTimeFormat &format);
	void AddSpecifier(string preceding_literal, StrTimeSpecifier specifier);
};

//! A strftime format string, writing the parts of a date and time as the engine's strftime does
class StrfTimeFormat : public StrTimeFormat {
public:
	static StrfTimeFormat Create(std::string_view format);

	//! Writes the date and time of `parts` into `out`. The fraction of `parts` is in nanoseconds when `nanoseconds` is
	//! set, and in microseconds otherwise. The date of `parts` must be valid.
	void Write(const TimeParts &parts, bool nanoseconds, std::string_view tz_name, string &out) const;
};

//! What a `StrpTimeFormat` last parsed. A thread reuses one result for every text it parses.
struct StrpTimeResult {
	//! The parts of the matched text, with the fraction in nanoseconds. Not set for a special date.
	TimeParts parts;
	//! Whether the text was a special date such as `infinity`, rather than parts
	bool is_special = false;
	date_t special;
	//! The time zone name the text gave for `%Z`, empty when none
	string tz_name;
	//! Why the text did not match, and where, if at a position
	string error_message;
	idx_t error_position = NO_POSITION;

	static constexpr idx_t NO_POSITION = idx_t(-1);

	//! The error message of the engine's strptime for a text the last parse did not match
	string GetError(std::string_view text, std::string_view format_string) const;
};

//! A strptime format string, parsing text exactly as the engine's strptime does
class StrpTimeFormat : public StrTimeFormat {
public:
	static StrpTimeFormat Create(std::string_view format);

	bool HasUtcOffset() const {
		return HasSpecifier(StrTimeSpecifier::UTC_OFFSET);
	}
	bool HasTimeZoneName() const {
		return HasSpecifier(StrTimeSpecifier::TZ_NAME);
	}
	bool HasNanoseconds() const {
		return HasSpecifier(StrTimeSpecifier::NANOSECOND_PADDED);
	}

	//! Parses `text` into `result`. Returns whether it matched; otherwise `result` holds why.
	bool Parse(std::string_view text, StrpTimeResult &result) const;
};

//! A TIMESTAMP WITH TIME ZONE as `ParseTimestampTzText` parsed it
struct TimestampText {
	//! With an offset, the instant in microseconds since the epoch. Without one, the local date and time, to place in
	//! the time zone `tz_name` or the session's.
	int64_t micros = 0;
	//! The nanoseconds beyond the microseconds, in [0, 1000)
	int32_t nanos = 0;
	//! Whether the text gave a UTC offset, which `micros` has applied, or was a special value
	bool has_offset = false;
	//! The time zone name that follows the time, empty when none. Points into the parsed text.
	std::string_view tz_name;
};

enum class TimestampTextResult : uint8_t { SUCCESS, ERROR_FORMAT, ERROR_RANGE };

//! Parses text in the grammar of the engine's VARCHAR to TIMESTAMPTZ cast, e.g. `2026-11-27 10:30+01` or
//! `2026-11-27 10:30 Europe/Amsterdam`. Without `nanoseconds`, the fraction is rounded to microseconds.
TimestampTextResult ParseTimestampTzText(std::string_view text, TimestampText &result, bool nanoseconds);

//! Parses text in the grammar of the engine's VARCHAR to TIMETZ cast, e.g. `10:30:00+01`: the time of day in
//! microseconds, and the UTC offset in seconds if the text gives one
bool ParseTimeTzText(std::string_view text, int64_t &micros, int32_t &offset, bool &has_offset);

} // namespace duckdb_icu
