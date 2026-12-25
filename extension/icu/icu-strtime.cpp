#include "icu-strtime.hpp"
#include "icu-datetime.hpp"

#include <cstdlib>
#include <cstring>

namespace duckdb_icu {

void StrTimeFormat::Create(std::string_view format_text, StrTimeFormat &format) {
	const string format_string(format_text);
	const auto error = Parse(format_string, format);
	if (!error.empty()) {
		throw InvalidInputException("Failed to parse format specifier %s: %s", format_string, error);
	}
}

bool StrTimeFormat::HasSpecifier(StrTimeSpecifier specifier) const {
	for (auto entry : specifiers) {
		if (entry == specifier) {
			return true;
		}
	}
	return false;
}

StrfTimeFormat StrfTimeFormat::Create(std::string_view format_text) {
	StrfTimeFormat format;
	StrTimeFormat::Create(format_text, format);
	return format;
}

StrpTimeFormat StrpTimeFormat::Create(std::string_view format_text) {
	StrpTimeFormat format;
	StrTimeFormat::Create(format_text, format);
	return format;
}

void StrTimeFormat::AddSpecifier(string preceding_literal, StrTimeSpecifier specifier) {
	literals.push_back(std::move(preceding_literal));
	specifiers.push_back(specifier);
}

string StrTimeFormat::Parse(const string &format_string, StrTimeFormat &format) {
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
		StrTimeSpecifier specifier;
		if (format_char == '-' && i + 1 < format_string.size()) {
			format_char = format_string[++i];
			switch (format_char) {
			case 'd':
				specifier = StrTimeSpecifier::DAY_OF_MONTH;
				break;
			case 'm':
				specifier = StrTimeSpecifier::MONTH_DECIMAL;
				break;
			case 'y':
				specifier = StrTimeSpecifier::YEAR_WITHOUT_CENTURY;
				break;
			case 'H':
				specifier = StrTimeSpecifier::HOUR_24_DECIMAL;
				break;
			case 'I':
				specifier = StrTimeSpecifier::HOUR_12_DECIMAL;
				break;
			case 'M':
				specifier = StrTimeSpecifier::MINUTE_DECIMAL;
				break;
			case 'S':
				specifier = StrTimeSpecifier::SECOND_DECIMAL;
				break;
			case 'j':
				specifier = StrTimeSpecifier::DAY_OF_YEAR_DECIMAL;
				break;
			default:
				return "Unrecognized format for strftime/strptime: %-" + string(1, format_char);
			}
		} else {
			switch (format_char) {
			case 'a':
				specifier = StrTimeSpecifier::ABBREVIATED_WEEKDAY_NAME;
				break;
			case 'A':
				specifier = StrTimeSpecifier::FULL_WEEKDAY_NAME;
				break;
			case 'w':
				specifier = StrTimeSpecifier::WEEKDAY_DECIMAL;
				break;
			case 'u':
				specifier = StrTimeSpecifier::WEEKDAY_ISO;
				break;
			case 'd':
				specifier = StrTimeSpecifier::DAY_OF_MONTH_PADDED;
				break;
			case 'h':
			case 'b':
				specifier = StrTimeSpecifier::ABBREVIATED_MONTH_NAME;
				break;
			case 'B':
				specifier = StrTimeSpecifier::FULL_MONTH_NAME;
				break;
			case 'm':
				specifier = StrTimeSpecifier::MONTH_DECIMAL_PADDED;
				break;
			case 'y':
				specifier = StrTimeSpecifier::YEAR_WITHOUT_CENTURY_PADDED;
				break;
			case 'Y':
				specifier = StrTimeSpecifier::YEAR_DECIMAL;
				break;
			case 'G':
				specifier = StrTimeSpecifier::YEAR_ISO;
				break;
			case 'H':
				specifier = StrTimeSpecifier::HOUR_24_PADDED;
				break;
			case 'I':
				specifier = StrTimeSpecifier::HOUR_12_PADDED;
				break;
			case 'p':
				specifier = StrTimeSpecifier::AM_PM;
				break;
			case 'M':
				specifier = StrTimeSpecifier::MINUTE_PADDED;
				break;
			case 'S':
				specifier = StrTimeSpecifier::SECOND_PADDED;
				break;
			case 'n':
				specifier = StrTimeSpecifier::NANOSECOND_PADDED;
				break;
			case 'f':
				specifier = StrTimeSpecifier::MICROSECOND_PADDED;
				break;
			case 'g':
				specifier = StrTimeSpecifier::MILLISECOND_PADDED;
				break;
			case 'z':
				specifier = StrTimeSpecifier::UTC_OFFSET;
				break;
			case 'Z':
				specifier = StrTimeSpecifier::TZ_NAME;
				break;
			case 'j':
				specifier = StrTimeSpecifier::DAY_OF_YEAR_PADDED;
				break;
			case 'U':
				specifier = StrTimeSpecifier::WEEK_NUMBER_PADDED_SUN_FIRST;
				break;
			case 'W':
				specifier = StrTimeSpecifier::WEEK_NUMBER_PADDED_MON_FIRST;
				break;
			case 'V':
				specifier = StrTimeSpecifier::WEEK_NUMBER_ISO;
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
				StrTimeFormat locale_format;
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

void StrfTimeFormat::Write(const TimeParts &parts, bool nanoseconds, std::string_view tz_name, string &out) const {
	const auto nanos = nanoseconds ? parts.fraction : int32_t(parts.fraction * Interval::NANOS_PER_MICRO);
	const auto days = DaysFromCivil(parts.year, parts.month, parts.day);
	const auto day_of_the_year = int32_t(days - DaysFromCivil(parts.year, 1, 1) + 1);
	const auto year_abs = uint32_t(std::abs(int64_t(parts.year)));
	out.clear();
	for (idx_t i = 0; i < specifiers.size(); i++) {
		out += literals[i];
		switch (specifiers[i]) {
		case StrTimeSpecifier::ABBREVIATED_WEEKDAY_NAME:
			out.append(Date::DAY_NAMES[ISODayOfTheWeek(days) % 7], 3);
			break;
		case StrTimeSpecifier::FULL_WEEKDAY_NAME:
			out += Date::DAY_NAMES[ISODayOfTheWeek(days) % 7];
			break;
		case StrTimeSpecifier::WEEKDAY_DECIMAL:
			out += char('0' + ISODayOfTheWeek(days) % 7);
			break;
		case StrTimeSpecifier::WEEKDAY_ISO:
			out += char('0' + ISODayOfTheWeek(days));
			break;
		case StrTimeSpecifier::DAY_OF_MONTH_PADDED:
			WritePadded(out, uint32_t(parts.day), 2);
			break;
		case StrTimeSpecifier::DAY_OF_MONTH:
			WriteUnpadded(out, parts.day % 100);
			break;
		case StrTimeSpecifier::ABBREVIATED_MONTH_NAME:
			out.append(Date::MONTH_NAMES[parts.month - 1], 3);
			break;
		case StrTimeSpecifier::FULL_MONTH_NAME:
			out += Date::MONTH_NAMES[parts.month - 1];
			break;
		case StrTimeSpecifier::MONTH_DECIMAL_PADDED:
			WritePadded(out, uint32_t(parts.month), 2);
			break;
		case StrTimeSpecifier::MONTH_DECIMAL:
			WriteUnpadded(out, parts.month);
			break;
		case StrTimeSpecifier::YEAR_WITHOUT_CENTURY_PADDED:
			WritePadded(out, year_abs % 100, 2);
			break;
		case StrTimeSpecifier::YEAR_WITHOUT_CENTURY:
			WriteUnpadded(out, year_abs % 100);
			break;
		case StrTimeSpecifier::YEAR_DECIMAL:
			WriteYear(out, parts.year);
			break;
		case StrTimeSpecifier::YEAR_ISO: {
			int32_t iso_year;
			ISOYearWeek(days, parts.year, iso_year);
			WriteYear(out, iso_year);
			break;
		}
		case StrTimeSpecifier::HOUR_24_PADDED:
			WritePadded(out, uint32_t(parts.hour), 2);
			break;
		case StrTimeSpecifier::HOUR_24_DECIMAL:
			WriteUnpadded(out, parts.hour);
			break;
		case StrTimeSpecifier::HOUR_12_PADDED:
			WritePadded(out, uint32_t(Hour12(parts.hour)), 2);
			break;
		case StrTimeSpecifier::HOUR_12_DECIMAL:
			WriteUnpadded(out, Hour12(parts.hour));
			break;
		case StrTimeSpecifier::AM_PM:
			out += parts.hour >= 12 ? "PM" : "AM";
			break;
		case StrTimeSpecifier::MINUTE_PADDED:
			WritePadded(out, uint32_t(parts.minute), 2);
			break;
		case StrTimeSpecifier::MINUTE_DECIMAL:
			WriteUnpadded(out, parts.minute);
			break;
		case StrTimeSpecifier::SECOND_PADDED:
			WritePadded(out, uint32_t(parts.second), 2);
			break;
		case StrTimeSpecifier::SECOND_DECIMAL:
			WriteUnpadded(out, parts.second);
			break;
		case StrTimeSpecifier::NANOSECOND_PADDED:
			WritePadded(out, uint32_t(nanos), 9);
			break;
		case StrTimeSpecifier::MICROSECOND_PADDED:
			WritePadded(out, uint32_t(nanos / Interval::NANOS_PER_MICRO), 6);
			break;
		case StrTimeSpecifier::MILLISECOND_PADDED:
			WritePadded(out, uint32_t(nanos / Interval::NANOS_PER_MSEC), 3);
			break;
		case StrTimeSpecifier::UTC_OFFSET: {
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
		case StrTimeSpecifier::TZ_NAME:
			out += tz_name;
			break;
		case StrTimeSpecifier::DAY_OF_YEAR_PADDED:
			WritePadded(out, uint32_t(day_of_the_year), 3);
			break;
		case StrTimeSpecifier::DAY_OF_YEAR_DECIMAL:
			WriteUnpadded(out, day_of_the_year);
			break;
		case StrTimeSpecifier::WEEK_NUMBER_PADDED_SUN_FIRST:
			WritePadded(out, uint32_t(WeekNumberRegular(day_of_the_year, parts.year, false)), 2);
			break;
		case StrTimeSpecifier::WEEK_NUMBER_PADDED_MON_FIRST:
			WritePadded(out, uint32_t(WeekNumberRegular(day_of_the_year, parts.year, true)), 2);
			break;
		case StrTimeSpecifier::WEEK_NUMBER_ISO: {
			int32_t iso_year;
			WritePadded(out, uint32_t(ISOYearWeek(days, parts.year, iso_year)), 2);
			break;
		}
		}
	}
	out += literals.back();
}

//===--------------------------------------------------------------------===//
// Parsing
//===--------------------------------------------------------------------===//
//! A special date of the engine's text: the name, and the length of its shortest abbreviation
struct DateSpecial {
	const char *str;
	idx_t abbr;
};

static constexpr DateSpecial DATE_PINF = {"infinity", 3};
static constexpr DateSpecial DATE_NINF = {"-infinity", 4};
static constexpr DateSpecial DATE_EPOCH = {"epoch", 5};

static bool TryParseDateSpecial(const char *buf, idx_t len, idx_t &pos, const DateSpecial &special) {
	auto p = pos;
	auto name = special.str;
	for (; p < len && *name; ++p) {
		if (StringUtil::CharacterToLower(buf[p]) != *name++) {
			return false;
		}
	}
	if (*name && (p - pos) != special.abbr) {
		return false;
	}
	pos = p;
	return true;
}

static bool ParseDoubleDigit(const char *buf, idx_t len, idx_t &pos, int32_t &result) {
	if (pos < len && StringUtil::CharacterIsDigit(buf[pos])) {
		result = buf[pos++] - '0';
		if (pos < len && StringUtil::CharacterIsDigit(buf[pos])) {
			result = (buf[pos++] - '0') + result * 10;
		}
		return true;
	}
	return false;
}

static bool CharacterIsTimeZone(char c) {
	return StringUtil::CharacterIsAlpha(c) || StringUtil::CharacterIsDigit(c) || c == '_' || c == '/' || c == '+' ||
	       c == '-' || c == ':';
}

//! A UTC offset, ±HH[[:]MM[:SS]], as the engine parses it strictly
static bool TryParseUTCOffset(const char *str, idx_t &pos, idx_t len, int32_t &hh, int32_t &mm, int32_t &ss) {
	hh = 0;
	mm = 0;
	ss = 0;
	idx_t curpos = pos;
	if (curpos + 3 > len) {
		return false;
	}
	const char sign_char = str[curpos];
	if (sign_char != '+' && sign_char != '-') {
		return false;
	}
	curpos++;
	if (!StringUtil::CharacterIsDigit(str[curpos]) || !StringUtil::CharacterIsDigit(str[curpos + 1])) {
		return false;
	}
	hh = (str[curpos] - '0') * 10 + (str[curpos + 1] - '0');
	curpos += 2;
	if (hh >= Interval::HOURS_PER_DAY) {
		return false;
	}
	if (sign_char == '-') {
		hh = -hh;
	}
	if (curpos >= len) {
		pos = curpos;
		return true;
	}
	const bool colons_used = str[curpos] == ':';
	if (colons_used) {
		curpos++;
	}
	if (curpos + 2 > len || !StringUtil::CharacterIsDigit(str[curpos])) {
		if (colons_used) {
			// a trailing colon is not an offset, so the position stays where it was for the caller
			return false;
		}
		pos = curpos;
		return true;
	}
	if (!StringUtil::CharacterIsDigit(str[curpos + 1])) {
		return false;
	}
	mm = (str[curpos] - '0') * 10 + (str[curpos + 1] - '0');
	curpos += 2;
	if (mm >= Interval::MINS_PER_HOUR) {
		return false;
	}
	if (sign_char == '-') {
		mm = -mm;
	}
	if (curpos >= len || !colons_used || str[curpos] != ':') {
		pos = curpos;
		return true;
	}
	curpos++;
	if (curpos + 2 > len || !StringUtil::CharacterIsDigit(str[curpos])) {
		return false;
	}
	if (!StringUtil::CharacterIsDigit(str[curpos + 1])) {
		return false;
	}
	ss = (str[curpos] - '0') * 10 + (str[curpos + 1] - '0');
	curpos += 2;
	if (ss >= Interval::SECS_PER_MINUTE) {
		return false;
	}
	if (sign_char == '-') {
		ss = -ss;
	}
	pos = curpos;
	return true;
}

static int64_t GetMondayOfCurrentWeek(int64_t days) {
	return days - (ISODayOfTheWeek(days) - 1);
}

//! The digits a numeric specifier reads at most, or -1 for a specifier that is not a number
static int32_t NumericSpecifierWidth(StrTimeSpecifier specifier) {
	switch (specifier) {
	case StrTimeSpecifier::WEEKDAY_DECIMAL:
	case StrTimeSpecifier::WEEKDAY_ISO:
		return 1;
	case StrTimeSpecifier::DAY_OF_MONTH_PADDED:
	case StrTimeSpecifier::DAY_OF_MONTH:
	case StrTimeSpecifier::MONTH_DECIMAL_PADDED:
	case StrTimeSpecifier::MONTH_DECIMAL:
	case StrTimeSpecifier::YEAR_WITHOUT_CENTURY_PADDED:
	case StrTimeSpecifier::YEAR_WITHOUT_CENTURY:
	case StrTimeSpecifier::HOUR_24_PADDED:
	case StrTimeSpecifier::HOUR_24_DECIMAL:
	case StrTimeSpecifier::HOUR_12_PADDED:
	case StrTimeSpecifier::HOUR_12_DECIMAL:
	case StrTimeSpecifier::MINUTE_PADDED:
	case StrTimeSpecifier::MINUTE_DECIMAL:
	case StrTimeSpecifier::SECOND_PADDED:
	case StrTimeSpecifier::SECOND_DECIMAL:
	case StrTimeSpecifier::WEEK_NUMBER_PADDED_SUN_FIRST:
	case StrTimeSpecifier::WEEK_NUMBER_PADDED_MON_FIRST:
	case StrTimeSpecifier::WEEK_NUMBER_ISO:
		return 2;
	case StrTimeSpecifier::MILLISECOND_PADDED:
	case StrTimeSpecifier::DAY_OF_YEAR_PADDED:
	case StrTimeSpecifier::DAY_OF_YEAR_DECIMAL:
		return 3;
	case StrTimeSpecifier::YEAR_DECIMAL:
	case StrTimeSpecifier::YEAR_ISO:
		return 4;
	case StrTimeSpecifier::MICROSECOND_PADDED:
		return 6;
	case StrTimeSpecifier::NANOSECOND_PADDED:
		return 9;
	default:
		return -1;
	}
}

//! The index of the name at `pos`, case-insensitively; of the first `length` characters of the names if not 0
static int32_t TryParseCollection(const char *data, idx_t &pos, idx_t size, const char *const names[], idx_t count,
                                  idx_t length) {
	for (idx_t c = 0; c < count; c++) {
		const idx_t name_size = length ? length : strlen(names[c]);
		if (pos + name_size > size) {
			continue;
		}
		idx_t i;
		for (i = 0; i < name_size; i++) {
			if (StringUtil::CharacterToLower(names[c][i]) != StringUtil::CharacterToLower(data[pos + i])) {
				break;
			}
		}
		if (i == name_size) {
			pos += name_size;
			return int32_t(c);
		}
	}
	return -1;
}

string StrpTimeResult::GetError(std::string_view text, std::string_view format_string) const {
	const string input(text);
	string position;
	if (error_position != NO_POSITION) {
		position = input + "\n" + string(error_position, ' ') + "^";
	}
	return "Could not parse string \"" + input + "\" according to format specifier \"" + string(format_string) +
	       "\"\n" + position + "\nError: " + error_message;
}

enum class TimeSpecifierAMOrPM : uint8_t { TIME_SPECIFIER_NONE = 0, TIME_SPECIFIER_AM = 1, TIME_SPECIFIER_PM = 2 };

bool StrpTimeFormat::Parse(std::string_view text, StrpTimeResult &result) const {
	auto data = text.data();
	auto size = text.size();
	int32_t result_data[8] = {1900, 1, 1, 0, 0, 0, 0, 0};
	auto &error_message = result.error_message;
	auto &error_position = result.error_position;
	error_position = StrpTimeResult::NO_POSITION;
	result.tz_name.clear();

	// skip leading spaces
	while (size > 0 && StringUtil::CharacterIsSpace(*data)) {
		data++;
		size--;
	}
	// check for specials, testing for a letter first for performance
	idx_t pos = 0;
	result.is_special = false;
	if (size > 4) {
		if (StringUtil::CharacterIsAlpha(*data)) {
			if (TryParseDateSpecial(data, size, pos, DATE_PINF)) {
				result.is_special = true;
				result.special = date_t {DATE_INFINITY};
			} else if (TryParseDateSpecial(data, size, pos, DATE_EPOCH)) {
				result.is_special = true;
				result.special = date_t {0};
			}
		} else if (*data == '-' && TryParseDateSpecial(data, size, pos, DATE_NINF)) {
			result.is_special = true;
			result.special = date_t {DATE_NINFINITY};
		}
	}
	if (result.is_special) {
		while (pos < size && StringUtil::CharacterIsSpace(data[pos])) {
			pos++;
		}
		if (pos != size) {
			error_message = "Special timestamp did not match: trailing characters";
			error_position = pos;
			return false;
		}
		return true;
	}

	auto ampm = TimeSpecifierAMOrPM::TIME_SPECIFIER_NONE;

	// year offset state (year with %U/%W/%j)
	auto offset_specifier = StrTimeSpecifier::WEEKDAY_DECIMAL;
	uint64_t weekno = 0;
	uint64_t weekday = 0;
	uint64_t yearday = 0;
	bool has_weekday = false;

	// ISO state (%G/%V/%u), out of range to detect multiple specifications
	uint64_t iso_year = 10000;
	uint64_t iso_week = 54;
	uint64_t iso_weekday = 8;

	for (idx_t i = 0;; i++) {
		D_ASSERT(i < literals.size());
		const auto &literal = literals[i];
		for (idx_t l = 0; l < literal.size();) {
			// runs of spaces match runs of spaces
			if (StringUtil::CharacterIsSpace(literal[l])) {
				if (pos >= size || !StringUtil::CharacterIsSpace(data[pos])) {
					error_message = "Space does not match, expected " + literals[i];
					error_position = pos;
					return false;
				}
				for (++pos; pos < size && StringUtil::CharacterIsSpace(data[pos]); ++pos) {
				}
				for (++l; l < literal.size() && StringUtil::CharacterIsSpace(literal[l]); ++l) {
				}
				continue;
			}
			if (pos >= size || data[pos] != literal[l]) {
				error_message = "Literal does not match, expected " + literal;
				error_position = pos;
				return false;
			}
			pos++;
			l++;
		}
		if (i == specifiers.size()) {
			break;
		}
		const auto specifier = specifiers[i];
		const auto numeric_width = NumericSpecifierWidth(specifier);
		if (numeric_width > 0) {
			uint64_t number = 0;
			int32_t digits = 0;
			const idx_t start_pos = pos;
			const idx_t end_pos = start_pos + idx_t(numeric_width);
			while (pos < size && pos < end_pos && StringUtil::CharacterIsDigit(data[pos])) {
				number = number * 10 + uint64_t(data[pos] - '0');
				pos++;
				++digits;
			}
			if (pos == start_pos) {
				error_message = "Expected a number";
				error_position = start_pos;
				return false;
			}
			switch (specifier) {
			case StrTimeSpecifier::DAY_OF_MONTH_PADDED:
			case StrTimeSpecifier::DAY_OF_MONTH:
				if (number < 1 || number > 31) {
					error_message = "Day out of range, expected a value between 1 and 31";
					error_position = start_pos;
					return false;
				}
				result_data[2] = int32_t(number);
				offset_specifier = specifier;
				break;
			case StrTimeSpecifier::MONTH_DECIMAL_PADDED:
			case StrTimeSpecifier::MONTH_DECIMAL:
				if (number < 1 || number > 12) {
					error_message = "Month out of range, expected a value between 1 and 12";
					error_position = start_pos;
					return false;
				}
				result_data[1] = int32_t(number);
				offset_specifier = specifier;
				break;
			case StrTimeSpecifier::YEAR_WITHOUT_CENTURY_PADDED:
			case StrTimeSpecifier::YEAR_WITHOUT_CENTURY:
				switch (offset_specifier) {
				case StrTimeSpecifier::YEAR_ISO:
				case StrTimeSpecifier::WEEK_NUMBER_ISO:
				case StrTimeSpecifier::WEEKDAY_DECIMAL:
					offset_specifier = specifier;
					break;
				default:
					break;
				}
				if (number >= 100) {
					error_message = "Year without century out of range, expected a value between 0 and 99";
					error_position = start_pos;
					return false;
				}
				// 69 is the crossover point, as in Python
				result_data[0] = int32_t(number >= 69 ? 1900 + number : 2000 + number);
				break;
			case StrTimeSpecifier::YEAR_DECIMAL:
				switch (offset_specifier) {
				case StrTimeSpecifier::YEAR_ISO:
				case StrTimeSpecifier::WEEK_NUMBER_ISO:
				case StrTimeSpecifier::WEEKDAY_DECIMAL:
					offset_specifier = specifier;
					break;
				default:
					break;
				}
				result_data[0] = int32_t(number);
				break;
			case StrTimeSpecifier::YEAR_ISO:
				switch (offset_specifier) {
				// y/m/d overrides G/V/u but does not conflict
				case StrTimeSpecifier::DAY_OF_MONTH_PADDED:
				case StrTimeSpecifier::DAY_OF_MONTH:
				case StrTimeSpecifier::MONTH_DECIMAL_PADDED:
				case StrTimeSpecifier::MONTH_DECIMAL:
				case StrTimeSpecifier::YEAR_WITHOUT_CENTURY_PADDED:
				case StrTimeSpecifier::YEAR_WITHOUT_CENTURY:
				case StrTimeSpecifier::YEAR_DECIMAL:
					break;
				case StrTimeSpecifier::WEEKDAY_DECIMAL:
					offset_specifier = specifier;
					break;
				case StrTimeSpecifier::YEAR_ISO:
				case StrTimeSpecifier::WEEK_NUMBER_ISO:
					if (iso_year <= 9999) {
						error_message = "Multiple ISO year offsets specified";
						error_position = start_pos;
						return false;
					}
					break;
				default:
					error_message = "Incompatible ISO year offset specified";
					error_position = start_pos;
					return false;
				}
				if (number > 9999) {
					error_message = "ISO Year out of range, expected a value between 0000 and 9999";
					error_position = start_pos;
					return false;
				}
				iso_year = number;
				break;
			case StrTimeSpecifier::HOUR_24_PADDED:
			case StrTimeSpecifier::HOUR_24_DECIMAL:
				if (number >= 24) {
					error_message = "Hour out of range, expected a value between 0 and 23";
					error_position = start_pos;
					return false;
				}
				result_data[3] = int32_t(number);
				break;
			case StrTimeSpecifier::HOUR_12_PADDED:
			case StrTimeSpecifier::HOUR_12_DECIMAL:
				if (number < 1 || number > 12) {
					error_message = "Hour12 out of range, expected a value between 1 and 12";
					error_position = start_pos;
					return false;
				}
				// the AM/PM specifier adjusts it at the end
				result_data[3] = int32_t(number);
				break;
			case StrTimeSpecifier::MINUTE_PADDED:
			case StrTimeSpecifier::MINUTE_DECIMAL:
				if (number >= 60) {
					error_message = "Minutes out of range, expected a value between 0 and 59";
					error_position = start_pos;
					return false;
				}
				result_data[4] = int32_t(number);
				break;
			case StrTimeSpecifier::SECOND_PADDED:
			case StrTimeSpecifier::SECOND_DECIMAL:
				if (number >= 60) {
					error_message = "Seconds out of range, expected a value between 0 and 59";
					error_position = start_pos;
					return false;
				}
				result_data[5] = int32_t(number);
				break;
			case StrTimeSpecifier::NANOSECOND_PADDED:
			case StrTimeSpecifier::MICROSECOND_PADDED:
			case StrTimeSpecifier::MILLISECOND_PADDED:
				for (; digits < numeric_width; ++digits) {
					number *= 10;
				}
				// the fraction is in nanoseconds
				for (auto width = numeric_width; width < 9; width += 3) {
					number *= 1000;
				}
				result_data[6] = int32_t(number);
				break;
			case StrTimeSpecifier::WEEK_NUMBER_PADDED_SUN_FIRST:
			case StrTimeSpecifier::WEEK_NUMBER_PADDED_MON_FIRST:
				switch (offset_specifier) {
				// m/d overrides WU/w but does not conflict
				case StrTimeSpecifier::DAY_OF_MONTH_PADDED:
				case StrTimeSpecifier::DAY_OF_MONTH:
				case StrTimeSpecifier::MONTH_DECIMAL_PADDED:
				case StrTimeSpecifier::MONTH_DECIMAL:
					break;
				case StrTimeSpecifier::YEAR_WITHOUT_CENTURY_PADDED:
				case StrTimeSpecifier::YEAR_WITHOUT_CENTURY:
				case StrTimeSpecifier::YEAR_DECIMAL:
				case StrTimeSpecifier::WEEKDAY_DECIMAL:
					offset_specifier = specifier;
					break;
				default:
					error_message = "Multiple week offsets specified";
					error_position = start_pos;
					return false;
				}
				if (number > 53) {
					error_message = "Week out of range, expected a value between 0 and 53";
					error_position = start_pos;
					return false;
				}
				weekno = number;
				break;
			case StrTimeSpecifier::WEEKDAY_DECIMAL:
				if (number > 6) {
					error_message = "Weekday out of range, expected a value between 0 and 6";
					error_position = start_pos;
					return false;
				}
				has_weekday = true;
				weekday = number;
				break;
			case StrTimeSpecifier::WEEK_NUMBER_ISO:
				switch (offset_specifier) {
				case StrTimeSpecifier::YEAR_WITHOUT_CENTURY_PADDED:
				case StrTimeSpecifier::YEAR_WITHOUT_CENTURY:
				case StrTimeSpecifier::YEAR_DECIMAL:
					error_message = "ISO week offsets are incompatible with non-ISO year specifiers. Use '%G' instead";
					error_position = start_pos;
					return false;
				case StrTimeSpecifier::DAY_OF_MONTH_PADDED:
				case StrTimeSpecifier::DAY_OF_MONTH:
				case StrTimeSpecifier::MONTH_DECIMAL_PADDED:
				case StrTimeSpecifier::MONTH_DECIMAL:
					break;
				case StrTimeSpecifier::WEEKDAY_DECIMAL:
					offset_specifier = specifier;
					break;
				case StrTimeSpecifier::WEEK_NUMBER_ISO:
				case StrTimeSpecifier::YEAR_ISO:
					if (iso_week <= 53) {
						error_message = "Multiple ISO week offsets specified";
						error_position = start_pos;
						return false;
					}
					break;
				default:
					error_message = "Incompatible ISO week offset specified";
					error_position = start_pos;
					return false;
				}
				if (number < 1 || number > 53) {
					error_message = "ISO week offset out of range, expected a value between 1 and 53";
					error_position = start_pos;
					return false;
				}
				iso_week = number;
				break;
			case StrTimeSpecifier::WEEKDAY_ISO:
				if (iso_weekday <= 7) {
					error_message = "Multiple ISO weekday offsets specified";
					error_position = start_pos;
					return false;
				}
				if (number < 1 || number > 7) {
					error_message = "ISO weekday offset out of range, expected a value between 1 and 7";
					error_position = start_pos;
					return false;
				}
				iso_weekday = number;
				break;
			case StrTimeSpecifier::DAY_OF_YEAR_PADDED:
			case StrTimeSpecifier::DAY_OF_YEAR_DECIMAL:
				switch (offset_specifier) {
				// m/d overrides j but does not conflict
				case StrTimeSpecifier::DAY_OF_MONTH_PADDED:
				case StrTimeSpecifier::DAY_OF_MONTH:
				case StrTimeSpecifier::MONTH_DECIMAL_PADDED:
				case StrTimeSpecifier::MONTH_DECIMAL:
					break;
				case StrTimeSpecifier::YEAR_WITHOUT_CENTURY_PADDED:
				case StrTimeSpecifier::YEAR_WITHOUT_CENTURY:
				case StrTimeSpecifier::YEAR_DECIMAL:
				case StrTimeSpecifier::WEEKDAY_DECIMAL:
					offset_specifier = specifier;
					break;
				default:
					error_message = "Multiple year offsets specified";
					error_position = start_pos;
					return false;
				}
				if (number < 1 || number > 366) {
					error_message = "Year day out of range, expected a value between 1 and 366";
					error_position = start_pos;
					return false;
				}
				yearday = number;
				break;
			default:
				throw NotImplementedException("Unsupported specifier for strptime");
			}
		} else {
			switch (specifier) {
			case StrTimeSpecifier::AM_PM: {
				if (pos + 2 > size) {
					error_message = "Expected AM/PM";
					error_position = pos;
					return false;
				}
				const char pa_char = StringUtil::CharacterToLower(data[pos]);
				const char m_char = StringUtil::CharacterToLower(data[pos + 1]);
				if (m_char != 'm' || (pa_char != 'p' && pa_char != 'a')) {
					error_message = "Expected AM/PM";
					error_position = pos;
					return false;
				}
				ampm = pa_char == 'p' ? TimeSpecifierAMOrPM::TIME_SPECIFIER_PM : TimeSpecifierAMOrPM::TIME_SPECIFIER_AM;
				pos += 2;
				break;
			}
			// weekday names are parsed, but not used
			case StrTimeSpecifier::ABBREVIATED_WEEKDAY_NAME:
				if (TryParseCollection(data, pos, size, Date::DAY_NAMES, 7, 3) < 0) {
					error_message = "Expected an abbreviated day name (Mon, Tue, Wed, Thu, Fri, Sat, Sun)";
					error_position = pos;
					return false;
				}
				break;
			case StrTimeSpecifier::FULL_WEEKDAY_NAME:
				if (TryParseCollection(data, pos, size, Date::DAY_NAMES, 7, 0) < 0) {
					error_message = "Expected a full day name (Monday, Tuesday, etc...)";
					error_position = pos;
					return false;
				}
				break;
			case StrTimeSpecifier::ABBREVIATED_MONTH_NAME: {
				const auto month = TryParseCollection(data, pos, size, Date::MONTH_NAMES, 12, 3);
				if (month < 0) {
					error_message = "Expected an abbreviated month name (Jan, Feb, Mar, etc..)";
					error_position = pos;
					return false;
				}
				result_data[1] = month + 1;
				break;
			}
			case StrTimeSpecifier::FULL_MONTH_NAME: {
				const auto month = TryParseCollection(data, pos, size, Date::MONTH_NAMES, 12, 0);
				if (month < 0) {
					error_message = "Expected a full month name (January, February, etc...)";
					error_position = pos;
					return false;
				}
				result_data[1] = month + 1;
				break;
			}
			case StrTimeSpecifier::UTC_OFFSET: {
				int32_t hh, mm, ss;
				if (!TryParseUTCOffset(data, pos, size, hh, mm, ss)) {
					error_message = "Expected ±HH[MM] or -HH[:MM[:SS]]";
					error_position = pos;
					return false;
				}
				result_data[7] = (hh * Interval::MINS_PER_HOUR + mm) * Interval::SECS_PER_MINUTE + ss;
				break;
			}
			case StrTimeSpecifier::TZ_NAME: {
				while (pos < size && StringUtil::CharacterIsSpace(data[pos])) {
					pos++;
				}
				const auto tz_begin = pos;
				while (pos < size && CharacterIsTimeZone(data[pos])) {
					pos++;
				}
				// the caller validates the name, which must not be empty
				if (pos == tz_begin) {
					error_message = "Empty Time Zone name";
					error_position = tz_begin;
					return false;
				}
				result.tz_name.assign(data + tz_begin, pos - tz_begin);
				break;
			}
			default:
				throw NotImplementedException("Unsupported specifier for strptime");
			}
		}
	}
	// skip trailing spaces
	while (pos < size && StringUtil::CharacterIsSpace(data[pos])) {
		pos++;
	}
	if (pos != size) {
		error_message = "Full specifier did not match: trailing characters";
		error_position = pos;
		return false;
	}
	if (ampm != TimeSpecifierAMOrPM::TIME_SPECIFIER_NONE) {
		if (result_data[3] > 12) {
			error_message =
			    "Invalid hour: " + std::to_string(result_data[3]) + " AM/PM, expected an hour within the range [0..12]";
			return false;
		}
		if (ampm == TimeSpecifierAMOrPM::TIME_SPECIFIER_AM) {
			// 12AM is 0
			if (result_data[3] == 12) {
				result_data[3] = 0;
			}
		} else if (result_data[3] != 12) {
			// 1PM is 13
			result_data[3] += 12;
		}
	}
	switch (offset_specifier) {
	case StrTimeSpecifier::YEAR_ISO:
	case StrTimeSpecifier::WEEK_NUMBER_ISO: {
		// default to 1900-01-01
		iso_year = iso_year > 9999 ? 1900 : iso_year;
		iso_week = iso_week > 53 ? 1 : iso_week;
		iso_weekday = iso_weekday > 7 ? 1 : iso_weekday;
		// Gregorian and ISO agree on the year of January 4, and ISO week 1 starts on the Monday before it
		const auto jan4 = Date::FromDate(int32_t(iso_year), 1, 4);
		const auto week1 = GetMondayOfCurrentWeek(jan4.days);
		const date_t iso_date {int32_t(week1 + int64_t((iso_week - 1) * 7 + (iso_weekday - 1)))};
		Date::Convert(iso_date, result_data[0], result_data[1], result_data[2]);
		break;
	}
	case StrTimeSpecifier::WEEK_NUMBER_PADDED_SUN_FIRST:
	case StrTimeSpecifier::WEEK_NUMBER_PADDED_MON_FIRST: {
		// make the weekday 0-based for the week type
		if (has_weekday) {
			weekday = (weekday + 7 -
			           static_cast<uint64_t>(offset_specifier == StrTimeSpecifier::WEEK_NUMBER_PADDED_MON_FIRST)) %
			          7;
		}
		// from the start of week 1, moved back 7 days if there is a week 0
		const auto jan1 = Date::FromDate(result_data[0], 1, 1);
		auto yeardate = GetMondayOfCurrentWeek(jan1.days);
		yeardate -= int64_t(offset_specifier == StrTimeSpecifier::WEEK_NUMBER_PADDED_SUN_FIRST);
		yeardate -= 7 * int64_t(yeardate >= jan1.days);
		yeardate += int64_t(weekno * 7 + weekday);
		Date::Convert(date_t {int32_t(yeardate)}, result_data[0], result_data[1], result_data[2]);
		break;
	}
	case StrTimeSpecifier::DAY_OF_YEAR_PADDED:
	case StrTimeSpecifier::DAY_OF_YEAR_DECIMAL: {
		const auto year = result_data[0];
		const auto jan1 = Date::FromDate(year, 1, 1);
		Date::Convert(date_t {int32_t(jan1.days + int64_t(yearday) - 1)}, result_data[0], result_data[1],
		              result_data[2]);
		if (result_data[0] != year) {
			// day 366 of a year that is not a leap year
			error_message = "Year day out of range for the year";
			error_position = 0;
			return false;
		}
		break;
	}
	default:
		// m/d overrides UWVwu/j
		break;
	}
	auto &parts = result.parts;
	parts.year = result_data[0];
	parts.month = result_data[1];
	parts.day = result_data[2];
	parts.hour = result_data[3];
	parts.minute = result_data[4];
	parts.second = result_data[5];
	parts.fraction = result_data[6];
	parts.utc_offset = result_data[7];
	return true;
}

//===--------------------------------------------------------------------===//
// Text of the TIMESTAMPTZ and TIMETZ casts
//===--------------------------------------------------------------------===//
enum class DateTextResult : uint8_t { SUCCESS, ERROR_FORMAT, ERROR_RANGE };

//! A date in the grammar of the engine's DATE cast, followed by anything but a digit
static DateTextResult TryParseDate(const char *buf, idx_t len, idx_t &pos, date_t &result, bool &special) {
	special = false;
	pos = 0;
	if (len == 0) {
		return DateTextResult::ERROR_FORMAT;
	}
	int32_t day = 0;
	int32_t month = -1;
	int32_t year = 0;
	bool yearneg = false;

	while (pos < len && StringUtil::CharacterIsSpace(buf[pos])) {
		pos++;
	}
	if (pos >= len) {
		return DateTextResult::ERROR_FORMAT;
	}
	if (buf[pos] == '-') {
		yearneg = true;
		pos++;
		if (pos >= len) {
			return DateTextResult::ERROR_FORMAT;
		}
	}
	if (!StringUtil::CharacterIsDigit(buf[pos])) {
		if (TryParseDateSpecial(buf, len, pos, DATE_PINF)) {
			result = date_t {yearneg ? DATE_NINFINITY : DATE_INFINITY};
		} else if (TryParseDateSpecial(buf, len, pos, DATE_EPOCH)) {
			result = date_t {0};
		} else {
			return DateTextResult::ERROR_FORMAT;
		}
		while (pos < len && StringUtil::CharacterIsSpace(buf[pos])) {
			pos++;
		}
		special = true;
		return pos == len ? DateTextResult::SUCCESS : DateTextResult::ERROR_FORMAT;
	}
	for (; pos < len && StringUtil::CharacterIsDigit(buf[pos]); pos++) {
		if (year >= 100000000) {
			return DateTextResult::ERROR_RANGE;
		}
		year = (buf[pos] - '0') + year * 10;
	}
	if (yearneg) {
		year = -year;
	}
	if (pos >= len) {
		return DateTextResult::ERROR_FORMAT;
	}
	const char sep = buf[pos++];
	if (sep != ' ' && sep != '-' && sep != '/' && sep != '\\') {
		return DateTextResult::ERROR_FORMAT;
	}
	if (!ParseDoubleDigit(buf, len, pos, month) || pos >= len) {
		return DateTextResult::ERROR_FORMAT;
	}
	const char month_sep = buf[pos++];
	if (month_sep != sep || pos >= len) {
		return DateTextResult::ERROR_FORMAT;
	}
	if (!ParseDoubleDigit(buf, len, pos, day)) {
		return DateTextResult::ERROR_FORMAT;
	}
	// an optional " (BC)"
	if (len - pos >= 5 && StringUtil::CharacterIsSpace(buf[pos]) && buf[pos + 1] == '(' &&
	    StringUtil::CharacterToLower(buf[pos + 2]) == 'b' && StringUtil::CharacterToLower(buf[pos + 3]) == 'c' &&
	    buf[pos + 4] == ')') {
		if (yearneg || year == 0) {
			return DateTextResult::ERROR_FORMAT;
		}
		year = -year + 1;
		pos += 5;
	}
	if (pos < len && StringUtil::CharacterIsDigit(buf[pos])) {
		return DateTextResult::ERROR_FORMAT;
	}
	return Date::TryFromDate(year, month, day, result) ? DateTextResult::SUCCESS : DateTextResult::ERROR_RANGE;
}

static bool OnlySpaceRemains(const char *buf, idx_t len, idx_t &pos) {
	while (pos < len && StringUtil::CharacterIsSpace(buf[pos])) {
		pos++;
	}
	return pos == len;
}

//! A time of day, or one of up to 10 digits of hours, H+:[MM[:[SS[.F*]]]], followed by anything
static bool TryParseTime(const char *buf, idx_t len, idx_t &pos, int64_t &result, int32_t *nanos) {
	int32_t min = 0;
	int32_t sec = 0;
	pos = 0;
	while (pos < len && StringUtil::CharacterIsSpace(buf[pos])) {
		pos++;
	}
	if (pos >= len || !StringUtil::CharacterIsDigit(buf[pos])) {
		return false;
	}
	int64_t hour = 0;
	for (int32_t digits = 10; pos < len && StringUtil::CharacterIsDigit(buf[pos]); ++pos) {
		if (digits-- <= 0) {
			return false;
		}
		hour = hour * 10 + (buf[pos] - '0');
	}
	if (pos >= len) {
		return false;
	}
	const char hour_sep = buf[pos++];
	if (hour_sep != ':') {
		return false;
	}
	if (pos < len && (!ParseDoubleDigit(buf, len, pos, min) || min >= 60)) {
		return false;
	}
	if (pos < len) {
		if (buf[pos++] != ':') {
			return false;
		}
		if (pos < len && (!ParseDoubleDigit(buf, len, pos, sec) || sec >= 60)) {
			return false;
		}
	}
	int32_t micros = 0;
	if (nanos) {
		*nanos = 0;
	}
	if (pos < len && buf[pos] == '.') {
		pos++;
		int32_t mult = nanos ? 100000000 : 100000;
		int32_t round_digit = -1;
		bool round_nonzero = false;
		for (; pos < len && StringUtil::CharacterIsDigit(buf[pos]); pos++, mult /= 10) {
			if (mult > 0) {
				micros += (buf[pos] - '0') * mult;
			} else if (round_digit < 0) {
				round_digit = buf[pos] - '0';
			} else if (buf[pos] != '0') {
				round_nonzero = true;
			}
		}
		// round half to even
		if (round_digit >= 5 && (round_digit > 5 || round_nonzero || micros % 2 != 0)) {
			micros++;
		}
		if (nanos) {
			*nanos = int32_t(micros % Interval::NANOS_PER_MICRO);
			micros /= int32_t(Interval::NANOS_PER_MICRO);
		}
	}
	const auto sub_hour_micros = Time::FromTime(0, min, sec, micros).micros;
	return TryMultiply(hour, Interval::MICROS_PER_HOUR, result) && TryAdd(result, sub_hour_micros, result);
}

static bool CanStartTimestampSuffix(char c) {
	return c == 'Z' || c == '+' || c == '-' || StringUtil::CharacterIsSpace(c);
}

static idx_t TimestampTimeLength(const char *str, idx_t len) {
	idx_t suffix_pos = 0;
	while (suffix_pos < len && StringUtil::CharacterIsSpace(str[suffix_pos])) {
		suffix_pos++;
	}
	while (suffix_pos < len && !CanStartTimestampSuffix(str[suffix_pos])) {
		suffix_pos++;
	}
	return suffix_pos;
}

TimestampTextResult ParseTimestampTzText(std::string_view text, TimestampText &result, bool nanoseconds) {
	const auto str = text.data();
	const auto len = text.size();
	result = TimestampText();
	idx_t pos;
	date_t date;
	// a special value is an instant
	switch (TryParseDate(str, len, pos, date, result.has_offset)) {
	case DateTextResult::ERROR_FORMAT:
		return TimestampTextResult::ERROR_FORMAT;
	case DateTextResult::ERROR_RANGE:
		return TimestampTextResult::ERROR_RANGE;
	default:
		break;
	}
	timestamp_t timestamp;
	if (pos == len) {
		// only a date or special
		if (date.days == DATE_INFINITY) {
			result.micros = TIMESTAMP_INFINITY;
			return TimestampTextResult::SUCCESS;
		}
		if (date.days == DATE_NINFINITY) {
			result.micros = TIMESTAMP_NINFINITY;
			return TimestampTextResult::SUCCESS;
		}
		if (!Timestamp::TryFromDatetime(date, dtime_t {}, timestamp)) {
			return TimestampTextResult::ERROR_RANGE;
		}
		result.micros = timestamp.micros;
		return TimestampTextResult::SUCCESS;
	}
	if (str[pos] == ' ' || str[pos] == 'T') {
		pos++;
	}
	idx_t time_pos = 0;
	const auto time_len = TimestampTimeLength(str + pos, len - pos);
	dtime_t time;
	if (!TryParseTime(str + pos, time_len, time_pos, time.micros, nanoseconds ? &result.nanos : nullptr) ||
	    time_pos != time_len) {
		return TimestampTextResult::ERROR_FORMAT;
	}
	if (time.micros > Interval::MICROS_PER_DAY) {
		return TimestampTextResult::ERROR_RANGE;
	}
	pos += time_pos;
	if (!Timestamp::TryFromDatetime(date, time, timestamp)) {
		return TimestampTextResult::ERROR_RANGE;
	}
	if (pos < len) {
		int32_t hh, mm, ss;
		if (str[pos] == 'Z') {
			pos++;
			result.has_offset = true;
		} else if (TryParseUTCOffset(str, pos, len, hh, mm, ss)) {
			const int64_t delta =
			    hh * Interval::MICROS_PER_HOUR + mm * Interval::MICROS_PER_MINUTE + ss * Interval::MICROS_PER_SEC;
			if (!TrySubtract(timestamp.micros, delta, timestamp.micros) || !IsFinite(timestamp)) {
				return TimestampTextResult::ERROR_RANGE;
			}
			result.has_offset = true;
		} else {
			// a time zone name
			if (str[pos++] != ' ') {
				return TimestampTextResult::ERROR_FORMAT;
			}
			const auto tz_begin = pos;
			while (pos < len && CharacterIsTimeZone(str[pos])) {
				pos++;
			}
			result.tz_name = text.substr(tz_begin, pos - tz_begin);
		}
		if (!OnlySpaceRemains(str, len, pos)) {
			return TimestampTextResult::ERROR_FORMAT;
		}
	}
	result.micros = timestamp.micros;
	return TimestampTextResult::SUCCESS;
}

//! The offset suffix of a TIMETZ, Z or ±HH[:MM[:SS]], within (-16:00:00, +16:00:00)
static bool TryParseOffsetSuffix(const char *buf, idx_t len, idx_t &pos, int32_t &offset, bool &has_offset) {
	has_offset = !OnlySpaceRemains(buf, len, pos);
	int32_t hh = 0;
	int32_t mm = 0;
	int32_t ss = 0;
	if (has_offset && buf[pos] == 'Z') {
		pos++;
	} else if (has_offset && !TryParseUTCOffset(buf, pos, len, hh, mm, ss)) {
		return false;
	}
	offset = (hh * Interval::MINS_PER_HOUR + mm) * Interval::SECS_PER_MINUTE + ss;
	if (offset < -dtime_tz_t::MAX_OFFSET || offset > dtime_tz_t::MAX_OFFSET) {
		return false;
	}
	return OnlySpaceRemains(buf, len, pos);
}

bool ParseTimeTzText(std::string_view text, int64_t &micros, int32_t &offset, bool &has_offset) {
	const auto buf = text.data();
	const auto len = text.size();
	has_offset = false;
	offset = 0;
	idx_t pos;
	if (!TryParseTime(buf, len, pos, micros, nullptr)) {
		// the time of day of a timestamp, with no time zone other than UTC
		TimestampText timestamp;
		if (ParseTimestampTzText(text, timestamp, false) != TimestampTextResult::SUCCESS) {
			return false;
		}
		if (!timestamp.tz_name.empty() && !StringUtil::CIEquals(string(timestamp.tz_name), "utc")) {
			return false;
		}
		const timestamp_t instant {timestamp.micros};
		if (!IsFinite(instant)) {
			return false;
		}
		// Timestamp parsing already applied an explicit offset, including a named UTC suffix.
		has_offset = timestamp.has_offset || !timestamp.tz_name.empty();
		micros = Timestamp::GetTime(instant).micros;
		return true;
	}
	// the hours may be those of an interval, but a time is at most 24:00:00
	if (micros > Interval::MICROS_PER_DAY) {
		return false;
	}
	return TryParseOffsetSuffix(buf, len, pos, offset, has_offset);
}

} // namespace duckdb_icu
