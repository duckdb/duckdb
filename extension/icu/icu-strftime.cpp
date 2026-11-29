#include "icu-strftime.hpp"
#include "icu-datetime.hpp"

#include <cstdlib>

namespace duckdb_icu {

enum class StrfTimeFormat::Specifier : uint8_t {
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

StrfTimeFormat StrfTimeFormat::Create(std::string_view format_text) {
	StrfTimeFormat format;
	const string format_string(format_text);
	const auto error = Parse(format_string, format);
	if (!error.empty()) {
		throw InvalidInputException("Failed to parse format specifier %s: %s", format_string, error);
	}
	return format;
}

void StrfTimeFormat::AddSpecifier(string preceding_literal, Specifier specifier) {
	literals.push_back(std::move(preceding_literal));
	specifiers.push_back(specifier);
}

string StrfTimeFormat::Parse(const string &format_string, StrfTimeFormat &format) {
	if (format_string.empty()) {
		return "Empty format string";
	}
	idx_t pos = 0;
	string current_literal;
	for (idx_t i = 0; i < format_string.size(); i++) {
		if (format_string[i] != '%') {
			continue;
		}
		if (i + 1 == format_string.size()) {
			return "Trailing format character %";
		}
		if (i > pos) {
			current_literal += format_string.substr(pos, i - pos);
		}
		char format_char = format_string[++i];
		if (format_char == '%') {
			// %% writes a %: the next literal starts at it
			pos = i;
			continue;
		}
		Specifier specifier;
		if (format_char == '-' && i + 1 < format_string.size()) {
			format_char = format_string[++i];
			switch (format_char) {
			case 'd':
				specifier = Specifier::DAY_OF_MONTH;
				break;
			case 'm':
				specifier = Specifier::MONTH_DECIMAL;
				break;
			case 'y':
				specifier = Specifier::YEAR_WITHOUT_CENTURY;
				break;
			case 'H':
				specifier = Specifier::HOUR_24_DECIMAL;
				break;
			case 'I':
				specifier = Specifier::HOUR_12_DECIMAL;
				break;
			case 'M':
				specifier = Specifier::MINUTE_DECIMAL;
				break;
			case 'S':
				specifier = Specifier::SECOND_DECIMAL;
				break;
			case 'j':
				specifier = Specifier::DAY_OF_YEAR_DECIMAL;
				break;
			default:
				return "Unrecognized format for strftime/strptime: %-" + string(1, format_char);
			}
		} else {
			switch (format_char) {
			case 'a':
				specifier = Specifier::ABBREVIATED_WEEKDAY_NAME;
				break;
			case 'A':
				specifier = Specifier::FULL_WEEKDAY_NAME;
				break;
			case 'w':
				specifier = Specifier::WEEKDAY_DECIMAL;
				break;
			case 'u':
				specifier = Specifier::WEEKDAY_ISO;
				break;
			case 'd':
				specifier = Specifier::DAY_OF_MONTH_PADDED;
				break;
			case 'h':
			case 'b':
				specifier = Specifier::ABBREVIATED_MONTH_NAME;
				break;
			case 'B':
				specifier = Specifier::FULL_MONTH_NAME;
				break;
			case 'm':
				specifier = Specifier::MONTH_DECIMAL_PADDED;
				break;
			case 'y':
				specifier = Specifier::YEAR_WITHOUT_CENTURY_PADDED;
				break;
			case 'Y':
				specifier = Specifier::YEAR_DECIMAL;
				break;
			case 'G':
				specifier = Specifier::YEAR_ISO;
				break;
			case 'H':
				specifier = Specifier::HOUR_24_PADDED;
				break;
			case 'I':
				specifier = Specifier::HOUR_12_PADDED;
				break;
			case 'p':
				specifier = Specifier::AM_PM;
				break;
			case 'M':
				specifier = Specifier::MINUTE_PADDED;
				break;
			case 'S':
				specifier = Specifier::SECOND_PADDED;
				break;
			case 'n':
				specifier = Specifier::NANOSECOND_PADDED;
				break;
			case 'f':
				specifier = Specifier::MICROSECOND_PADDED;
				break;
			case 'g':
				specifier = Specifier::MILLISECOND_PADDED;
				break;
			case 'z':
				specifier = Specifier::UTC_OFFSET;
				break;
			case 'Z':
				specifier = Specifier::TZ_NAME;
				break;
			case 'j':
				specifier = Specifier::DAY_OF_YEAR_PADDED;
				break;
			case 'U':
				specifier = Specifier::WEEK_NUMBER_PADDED_SUN_FIRST;
				break;
			case 'W':
				specifier = Specifier::WEEK_NUMBER_PADDED_MON_FIRST;
				break;
			case 'V':
				specifier = Specifier::WEEK_NUMBER_ISO;
				break;
			case 'c':
			case 'x':
			case 'X':
			case 'T': {
				// the locale formats are the ISO formats
				string subformat;
				if (format_char == 'c') {
					subformat = "%Y-%m-%d %H:%M:%S";
				} else if (format_char == 'x') {
					subformat = "%Y-%m-%d";
				} else {
					subformat = "%H:%M:%S";
				}
				StrfTimeFormat locale_format;
				const auto error = Parse(subformat, locale_format);
				if (!error.empty()) {
					throw InternalException("Failed to bind sub-format specifier \"%s\": %s", subformat, error);
				}
				locale_format.literals[0] = std::move(current_literal) + locale_format.literals[0];
				current_literal = "";
				for (idx_t s = 0; s < locale_format.specifiers.size(); s++) {
					format.AddSpecifier(std::move(locale_format.literals[s]), locale_format.specifiers[s]);
				}
				pos = i + 1;
				continue;
			}
			default:
				return "Unrecognized format for strftime/strptime: %" + string(1, format_char);
			}
		}
		format.AddSpecifier(std::move(current_literal), specifier);
		current_literal = "";
		pos = i + 1;
	}
	if (pos < format_string.size()) {
		current_literal += format_string.substr(pos, format_string.size() - pos);
	}
	format.literals.push_back(std::move(current_literal));
	return string();
}

//===--------------------------------------------------------------------===//
// Calendar arithmetic
//===--------------------------------------------------------------------===//
//! Days since 1970-01-01, for any year: January 1 of the first DATE year lies before the DATE range
static int64_t DaysFromCivil(int64_t year, int64_t month, int64_t day) {
	const int64_t y = year - (month <= 2);
	const int64_t era = (y >= 0 ? y : y - 399) / 400;
	const int64_t yoe = y - era * 400;
	const int64_t doy = (153 * (month + (month > 2 ? -3 : 9)) + 2) / 5 + day - 1;
	const int64_t doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
	return era * 146097 + doe - 719468;
}

//! 1 for a Monday to 7 for a Sunday
static int32_t ISODayOfTheWeek(int64_t days) {
	// day 0 is 1970-01-01, a Thursday
	return int32_t(((days % 7) + 10) % 7) + 1;
}

static int64_t FloorDiv(int64_t x, int64_t y) {
	auto quotient = x / y;
	if (x - quotient * y < 0) {
		--quotient;
	}
	return quotient;
}

static int64_t ISOWeekOne(int32_t year) {
	const auto first_day = DaysFromCivil(year, 1, 1);
	// 0 if January 1 is a Monday, 1 if a Tuesday, etc.
	const auto first_weekday = ISODayOfTheWeek(first_day) - 1;
	auto week1_monday = first_day - first_weekday;
	if (first_weekday > 3) {
		week1_monday += 7;
	}
	return week1_monday;
}

static int32_t ISOYearWeek(int64_t days, int32_t year, int32_t &iso_year) {
	iso_year = year;
	auto week1_monday = ISOWeekOne(iso_year);
	auto week = FloorDiv(days - week1_monday, 7);
	if (week < 0) {
		week1_monday = ISOWeekOne(--iso_year);
		week = FloorDiv(days - week1_monday, 7);
	} else if (week >= 52 && days >= ISOWeekOne(iso_year + 1)) {
		++iso_year;
		week = 0;
	}
	return int32_t(week + 1);
}

static int32_t WeekNumberRegular(int32_t day_of_the_year, int32_t year, bool monday_first) {
	// zero-based
	day_of_the_year -= 1;
	const auto day_of_jan_first = ISODayOfTheWeek(DaysFromCivil(year, 1, 1));
	int32_t first_week_start;
	if (monday_first) {
		first_week_start = day_of_jan_first == 1 ? 0 : 8 - day_of_jan_first;
	} else {
		first_week_start = 7 - day_of_jan_first;
	}
	if (day_of_the_year < first_week_start) {
		return 0;
	}
	return ((day_of_the_year - first_week_start) / 7) + 1;
}

//===--------------------------------------------------------------------===//
// Writing
//===--------------------------------------------------------------------===//
static void WritePadded(string &out, uint32_t value, idx_t padding) {
	char buffer[16];
	idx_t pos = sizeof(buffer);
	for (idx_t i = 0; i < padding; i++) {
		buffer[--pos] = char('0' + value % 10);
		value /= 10;
	}
	out.append(buffer + pos, sizeof(buffer) - pos);
}

static void WriteUnpadded(string &out, int64_t value) {
	out += std::to_string(value);
}

//! Years within [0, 9999] are padded to 4 digits, other years are written in full with their sign
static void WriteYear(string &out, int32_t year) {
	if (year >= 0 && year <= 9999) {
		WritePadded(out, uint32_t(year), 4);
	} else {
		WriteUnpadded(out, year);
	}
}

static int32_t Hour12(int32_t hour) {
	hour = hour % 12;
	return hour == 0 ? 12 : hour;
}

void StrfTimeFormat::Write(const duckdb::cxx::TimeParts &parts, bool nanoseconds, std::string_view tz_name,
                           string &out) const {
	const auto nanos = nanoseconds ? parts.fraction : int32_t(parts.fraction * Interval::NANOS_PER_MICRO);
	const auto days = DaysFromCivil(parts.year, parts.month, parts.day);
	const auto day_of_the_year = int32_t(days - DaysFromCivil(parts.year, 1, 1) + 1);
	const auto year_abs = uint32_t(std::abs(int64_t(parts.year)));
	out.clear();
	for (idx_t i = 0; i < specifiers.size(); i++) {
		out += literals[i];
		switch (specifiers[i]) {
		case Specifier::ABBREVIATED_WEEKDAY_NAME:
			out.append(Date::DAY_NAMES[ISODayOfTheWeek(days) % 7], 3);
			break;
		case Specifier::FULL_WEEKDAY_NAME:
			out += Date::DAY_NAMES[ISODayOfTheWeek(days) % 7];
			break;
		case Specifier::WEEKDAY_DECIMAL:
			out += char('0' + ISODayOfTheWeek(days) % 7);
			break;
		case Specifier::WEEKDAY_ISO:
			out += char('0' + ISODayOfTheWeek(days));
			break;
		case Specifier::DAY_OF_MONTH_PADDED:
			WritePadded(out, uint32_t(parts.day), 2);
			break;
		case Specifier::DAY_OF_MONTH:
			WriteUnpadded(out, parts.day % 100);
			break;
		case Specifier::ABBREVIATED_MONTH_NAME:
			out.append(Date::MONTH_NAMES[parts.month - 1], 3);
			break;
		case Specifier::FULL_MONTH_NAME:
			out += Date::MONTH_NAMES[parts.month - 1];
			break;
		case Specifier::MONTH_DECIMAL_PADDED:
			WritePadded(out, uint32_t(parts.month), 2);
			break;
		case Specifier::MONTH_DECIMAL:
			WriteUnpadded(out, parts.month);
			break;
		case Specifier::YEAR_WITHOUT_CENTURY_PADDED:
			WritePadded(out, year_abs % 100, 2);
			break;
		case Specifier::YEAR_WITHOUT_CENTURY:
			WriteUnpadded(out, year_abs % 100);
			break;
		case Specifier::YEAR_DECIMAL:
			WriteYear(out, parts.year);
			break;
		case Specifier::YEAR_ISO: {
			int32_t iso_year;
			ISOYearWeek(days, parts.year, iso_year);
			WriteYear(out, iso_year);
			break;
		}
		case Specifier::HOUR_24_PADDED:
			WritePadded(out, uint32_t(parts.hour), 2);
			break;
		case Specifier::HOUR_24_DECIMAL:
			WriteUnpadded(out, parts.hour);
			break;
		case Specifier::HOUR_12_PADDED:
			WritePadded(out, uint32_t(Hour12(parts.hour)), 2);
			break;
		case Specifier::HOUR_12_DECIMAL:
			WriteUnpadded(out, Hour12(parts.hour));
			break;
		case Specifier::AM_PM:
			out += parts.hour >= 12 ? "PM" : "AM";
			break;
		case Specifier::MINUTE_PADDED:
			WritePadded(out, uint32_t(parts.minute), 2);
			break;
		case Specifier::MINUTE_DECIMAL:
			WriteUnpadded(out, parts.minute);
			break;
		case Specifier::SECOND_PADDED:
			WritePadded(out, uint32_t(parts.second), 2);
			break;
		case Specifier::SECOND_DECIMAL:
			WriteUnpadded(out, parts.second);
			break;
		case Specifier::NANOSECOND_PADDED:
			WritePadded(out, uint32_t(nanos), 9);
			break;
		case Specifier::MICROSECOND_PADDED:
			WritePadded(out, uint32_t(nanos / Interval::NANOS_PER_MICRO), 6);
			break;
		case Specifier::MILLISECOND_PADDED:
			WritePadded(out, uint32_t(nanos / Interval::NANOS_PER_MSEC), 3);
			break;
		case Specifier::UTC_OFFSET: {
			// ±HH, ±HH:MM or ±HH:MM:SS
			out += parts.utc_offset < 0 ? '-' : '+';
			const auto offset = std::abs(parts.utc_offset);
			const auto hh = offset / Interval::SECS_PER_HOUR;
			const auto mm = (offset % Interval::SECS_PER_HOUR) / Interval::SECS_PER_MINUTE;
			const auto ss = offset % Interval::SECS_PER_MINUTE;
			WritePadded(out, uint32_t(hh), 2);
			if (mm || ss) {
				out += ':';
				WritePadded(out, uint32_t(mm), 2);
			}
			if (ss) {
				out += ':';
				WritePadded(out, uint32_t(ss), 2);
			}
			break;
		}
		case Specifier::TZ_NAME:
			out += tz_name;
			break;
		case Specifier::DAY_OF_YEAR_PADDED:
			WritePadded(out, uint32_t(day_of_the_year), 3);
			break;
		case Specifier::DAY_OF_YEAR_DECIMAL:
			WriteUnpadded(out, day_of_the_year);
			break;
		case Specifier::WEEK_NUMBER_PADDED_SUN_FIRST:
			WritePadded(out, uint32_t(WeekNumberRegular(day_of_the_year, parts.year, false)), 2);
			break;
		case Specifier::WEEK_NUMBER_PADDED_MON_FIRST:
			WritePadded(out, uint32_t(WeekNumberRegular(day_of_the_year, parts.year, true)), 2);
			break;
		case Specifier::WEEK_NUMBER_ISO: {
			int32_t iso_year;
			WritePadded(out, uint32_t(ISOYearWeek(days, parts.year, iso_year)), 2);
			break;
		}
		}
	}
	out += literals.back();
}

} // namespace duckdb_icu
