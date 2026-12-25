#include "catch.hpp"
#include "duckdb/common/operator/double_cast_operator.hpp"
#include "duckdb/common/operator/integer_cast_operator.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types/blob.hpp"
#include "duckdb/common/types/decimal_helper.hpp"
#include "duckdb/common/types/hugeint.hpp"
#include "duckdb/common/types/time.hpp"
#include "duckdb/execution/operator/csv_scanner/csv_value_parser.hpp"

#include <limits>

using namespace duckdb; // NOLINT

namespace {

//! The text in an allocation of exactly its size, so that a sanitizer reports a read in front of it or behind it
vector<char> ExactAllocation(const string &text) {
	return vector<char>(text.begin(), text.end());
}

template <class T>
bool SameBits(const T &left, const T &right) {
	return memcmp(&left, &right, sizeof(T)) == 0;
}

//! The text for the message of a failed check, a byte outside of printable ASCII as \x and two hexadecimal digits
string Printable(const string &text) {
	return Blob::ToString(string_t(text));
}

//! Whether the text has the shape from `start` on, a 0 in the shape stands for any digit
bool HasShape(const string &text, idx_t start, const string &shape) {
	if (text.size() < start + shape.size()) {
		return false;
	}
	for (idx_t i = 0; i < shape.size(); i++) {
		const char byte = text[start + i];
		if (shape[i] == '0' ? !StringUtil::CharacterIsDigit(byte) : byte != shape[i]) {
			return false;
		}
	}
	return true;
}

//! Up to 19 digits, behind a minus sign if the type is signed, that form a number up to the maximum of the type
template <class T>
bool IsUsualInteger(const string &text) {
	const idx_t start = NumericLimits<T>::IsSigned() && !text.empty() && text[0] == '-' ? 1 : 0;
	const idx_t count = text.size() - start;
	if (count == 0 || count > 19) {
		return false;
	}
	uint64_t digits = 0;
	for (idx_t pos = start; pos < text.size(); pos++) {
		if (!StringUtil::CharacterIsDigit(text[pos])) {
			return false;
		}
		digits = digits * 10 + static_cast<uint64_t>(text[pos] - '0');
	}
	return digits <= static_cast<uint64_t>(NumericLimits<T>::Maximum());
}

//! Digits with at most one separator behind an optional minus sign, in a size that the fast path of numbers takes
bool IsUsualNumber(const string &text, char separator, uint64_t &digits, idx_t &fraction_digits) {
	const idx_t start = !text.empty() && text[0] == '-' ? 1 : 0;
	const idx_t size = text.size() - start;
	idx_t whole_digits = 0;
	bool has_separator = false;
	digits = 0;
	fraction_digits = 0;
	for (idx_t pos = start; pos < text.size(); pos++) {
		if (text[pos] == separator && !has_separator) {
			has_separator = true;
		} else if (!StringUtil::CharacterIsDigit(text[pos])) {
			return false;
		} else {
			digits = digits * 10 + static_cast<uint64_t>(text[pos] - '0');
			(has_separator ? fraction_digits : whole_digits)++;
		}
	}
	if (whole_digits + fraction_digits == 0 || size > 16) {
		return false;
	}
	return size <= 8 || !has_separator || (whole_digits > 0 && fraction_digits > 0 && fraction_digits <= 8);
}

//! YYYY-MM-DD
bool IsUsualDate(const string &text) {
	return text.size() == 10 && HasShape(text, 0, "0000-00-00");
}

//! YYYY-MM-DD HH:MM:SS with a time of the day, also with a T in between, up to six fraction digits, and a Z
bool IsUsualTimestamp(const string &text) {
	if (!HasShape(text, 0, "0000-00-00") || !HasShape(text, 11, "00:00:00") || (text[10] != ' ' && text[10] != 'T')) {
		return false;
	}
	if (text.compare(11, 2, "24") >= 0 || text.compare(14, 2, "60") >= 0 || text.compare(17, 2, "60") >= 0) {
		return false;
	}
	const idx_t end = text.back() == 'Z' ? text.size() - 1 : text.size();
	if (end == 19) {
		return true;
	}
	const idx_t fraction_digits = end - 20;
	return text[19] == '.' && fraction_digits >= 1 && fraction_digits <= 6 &&
	       HasShape(text, 20, string(fraction_digits, '0'));
}

//! The text with points and commas swapped if the separator is a comma
string WithSeparator(string text, char separator) {
	for (auto &byte : text) {
		if (separator == ',' && (byte == '.' || byte == ',')) {
			byte = byte == '.' ? ',' : '.';
		}
	}
	return text;
}

//! The fast path gives the value of the cast that the scanner falls back to, and it takes the usual spelling
template <class T>
bool CheckInteger(const string &text) {
	const auto value = ExactAllocation(text);
	T result;
	T expected;
	const bool fast = CSVValueParser::TryInteger(value.data(), value.size(), result);
	const bool valid =
	    TrySimpleIntegerCast<T, NumericLimits<T>::IsSigned()>(text.c_str(), text.size(), expected, false);
	INFO(Printable(text));
	if (fast) {
		REQUIRE(valid);
		REQUIRE(result == expected);
	}
	if (IsUsualInteger<T>(text)) {
		REQUIRE(fast);
	}
	return fast;
}

template <class T>
bool CheckFloat(const string &text, char separator) {
	const auto value = ExactAllocation(text);
	T result;
	T expected;
	const bool fast = CSVValueParser::TryFloat(value.data(), value.size(), separator, result);
	const bool valid = TryDoubleCast<T>(text.c_str(), text.size(), expected, false, separator);
	INFO(Printable(text));
	if (fast) {
		REQUIRE(valid);
		REQUIRE(SameBits(result, expected));
	}
	uint64_t digits;
	idx_t fraction_digits;
	// the digits and the power of ten are exact in the type, and the platform rounds one division correctly
	const uint64_t exact_limit = uint64_t(1) << std::numeric_limits<T>::digits;
	const auto exact_power = static_cast<idx_t>(-duckdb_fast_float::binary_format<T>::min_exponent_fast_path());
	if (IsUsualNumber(text, separator, digits, fraction_digits) && digits <= exact_limit &&
	    fraction_digits <= exact_power) {
		REQUIRE(fast);
	}
	return fast;
}

template <class T>
bool CheckDecimalAs(const string &text, char separator, uint32_t width, uint32_t scale) {
	const auto value = ExactAllocation(text);
	T result;
	typename DecimalHelper<T>::OWNED expected;
	const bool fast = CSVValueParser::TryDecimal(value.data(), value.size(), separator, width, scale, result);
	const bool valid = DecimalHelper<T>::TryParse(text.c_str(), text.size(), width, scale, expected, separator);
	INFO(Printable(text) << " as DECIMAL(" << width << "," << scale << ")");
	if (fast) {
		REQUIRE(valid);
		REQUIRE(result == expected);
	}
	uint64_t digits;
	idx_t fraction_digits;
	if (valid && IsUsualNumber(text, separator, digits, fraction_digits) && fraction_digits <= scale) {
		REQUIRE(fast);
	}
	return fast;
}

//! CheckDecimalAs the integer that stores a decimal of the width
bool CheckDecimal(const string &text, char separator, uint32_t width, uint32_t scale) {
	if (width <= Decimal::MAX_WIDTH_INT16) {
		return CheckDecimalAs<int16_t>(text, separator, width, scale);
	}
	if (width <= Decimal::MAX_WIDTH_INT32) {
		return CheckDecimalAs<int32_t>(text, separator, width, scale);
	}
	return CheckDecimalAs<int64_t>(text, separator, width, scale);
}

bool CheckDate(const string &text) {
	const auto value = ExactAllocation(text);
	date_t result;
	date_t expected;
	idx_t pos;
	bool special;
	const bool fast = CSVValueParser::TryDate(value.data(), value.size(), result);
	const bool valid =
	    Date::TryConvertDate(text.c_str(), text.size(), pos, expected, special, false) == DateCastResult::SUCCESS;
	INFO(Printable(text));
	if (fast) {
		REQUIRE(valid);
		REQUIRE(result == expected);
	}
	if (valid && IsUsualDate(text)) {
		REQUIRE(fast);
	}
	return fast;
}

bool CheckTimestamp(const string &text) {
	const auto value = ExactAllocation(text);
	timestamp_t result;
	const bool fast = CSVValueParser::TryTimestamp(value.data(), value.size(), result);
	INFO(Printable(text));
	// the cast of a TIMESTAMP ignores an offset, the cast of a TIMESTAMPTZ applies it
	for (const bool use_offset : {false, true}) {
		timestamp_t expected;
		const bool valid = Timestamp::TryConvertTimestamp(text.c_str(), text.size(), expected, use_offset) ==
		                   TimestampCastResult::SUCCESS;
		if (fast) {
			REQUIRE(valid);
			REQUIRE(result == expected);
		}
		if (valid && IsUsualTimestamp(text)) {
			REQUIRE(fast);
		}
	}
	return fast;
}

//! Prefixes, up to 20 digits and suffixes, then the limits of the integer types and the numbers around them
vector<string> IntegerSpellings() {
	const vector<string> prefixes = {"", "-", "+", " ", "0", "-0", "--", "- "};
	const vector<string> numbers = {"12345678901234567890", "99999999999999999999", "00000000000000000000"};
	const vector<string> suffixes = {"", " ", ".", ".0", ".5", "e1", "_", "_1", "x", "/", ":", "-"};
	const vector<hugeint_t> limits = {
	    NumericLimits<int8_t>::Maximum(),  NumericLimits<uint8_t>::Maximum(),
	    NumericLimits<int16_t>::Maximum(), NumericLimits<uint16_t>::Maximum(),
	    NumericLimits<int32_t>::Maximum(), NumericLimits<uint32_t>::Maximum(),
	    NumericLimits<int64_t>::Maximum(), hugeint_t(0, NumericLimits<uint64_t>::Maximum())};
	vector<string> result;
	for (const auto &prefix : prefixes) {
		for (const auto &number : numbers) {
			for (idx_t size = 0; size <= number.size(); size++) {
				for (const auto &suffix : suffixes) {
					result.push_back(prefix + number.substr(0, size) + suffix);
				}
			}
		}
	}
	for (const auto &limit : limits) {
		for (int64_t delta = -2; delta <= 2; delta++) {
			const auto number = limit + hugeint_t(delta);
			result.push_back(number.ToString());
			result.push_back((-number).ToString());
		}
	}
	return result;
}

//! A separator in every place of up to 20 digits behind a prefix, then single numbers
vector<string> NumberSpellings() {
	const vector<string> prefixes = {"", "-", "+", " ", "-0", "0000"};
	const vector<string> numbers = {"12345678901234567890", "99999999999999999999", "00000000100000000000"};
	vector<string> result = {"0",   "-0",    "7",    "-7",   ".",    "-.",   "-",     "1..2",    "1.2.3",    "1.2.",
	                         "1,2", "1.5e3", "1e-5", "1.e2", "1.5x", "1 .5", "1. 5",  "1_000.5", "1000.5_0", "nan",
	                         "inf", "-inf",  "0.1",  "0.3",  "1.1",  "8.5",  "1.005", "1.015",   "99.995"};
	// around the largest numbers of a FLOAT and a DOUBLE that are all exact
	const vector<string> limits = {"16777215",          "16777216",           "16777217",          "1677721.7",
	                               "-16777.217",        "9007199254740991",   "9007199254740992",  "9007199254740993",
	                               "900719925474099.3", "-90071992547.40993", "9.007199254740993", "0.0000000001",
	                               "0.00000000001"};
	result.insert(result.end(), limits.begin(), limits.end());
	for (const auto &prefix : prefixes) {
		for (const auto &number : numbers) {
			for (idx_t whole = 0; whole <= number.size(); whole++) {
				for (idx_t fraction = 0; whole + fraction <= number.size(); fraction++) {
					result.push_back(prefix + number.substr(0, whole) + "." + number.substr(whole, fraction));
				}
			}
		}
	}
	return result;
}

//! Every month and day of a few years, also those that no calendar has, then single dates
vector<string> DateSpellings() {
	vector<string> result = {
	    "2024-1-2",        "2024-01-2",           "2024-1-02",  "24-01-02",   "12024-01-02", "-2024-01-02",
	    "-044-03-15",      "2024/01/02",          "2024-01/02", "2024 01 02", " 2024-01-02", "2024-01-02 ",
	    "2024-01-0a",      "2O24-01-02",          "2024-0:-02", "2024-01-/2", "20240102",    "2024-01-02 (BC)",
	    "0044-03-15 (BC)", "2024-01-02 03:04:05", "2024.01.02", "infinity",   "-infinity",   "epoch"};
	for (const int32_t year : {0, 1, 1600, 1900, 1969, 1970, 2000, 2023, 2024, 2369, 2370, 9999}) {
		for (int32_t month = 0; month <= 13; month++) {
			for (int32_t day = 0; day <= 32; day++) {
				result.push_back(StringUtil::Format("%04d-%02d-%02d", year, month, day));
			}
		}
	}
	return result;
}

//! Dates, separators, times and suffixes, then single timestamps
vector<string> TimestampSpellings() {
	const vector<string> dates = {"2024-02-29", "2023-02-29", "1969-12-31", "0000-01-01", "9999-12-31", "2024/02/29"};
	const vector<string> separators = {" ", "T", "t", "  ", "-", ""};
	const vector<string> times = {"00:00:00", "12:34:56", "23:59:59", "24:00:00", "24:00:01",
	                              "25:00:00", "12:60:00", "12:00:60", "1:02:03",  "12:3:04",
	                              "12:34",    "12:34:5",  "12-34-56", "12:34:5a", ""};
	const vector<string> suffixes = {"",      "Z",      "z",       ".",        ".Z",       ".1",       ".12",  ".123",
	                                 ".1234", ".12345", ".123456", ".1234565", ".1234575", ".9999999", ".12a", ".5Z",
	                                 ".5ZZ",  ".5+01",  " ",       " Z",       "+02",      "-03:30",   ",5"};
	vector<string> result = {"infinity", "-infinity", "epoch", "290000-01-01 00:00:00"};
	for (const auto &date : dates) {
		for (const auto &separator : separators) {
			for (const auto &time : times) {
				for (const auto &suffix : suffixes) {
					result.push_back(date + separator + time + suffix);
				}
			}
		}
	}
	return result;
}

//! The text with each of its bytes replaced by all 256 values
vector<string> ByteReplacements(const string &text) {
	vector<string> result;
	for (idx_t pos = 0; pos < text.size(); pos++) {
		for (idx_t byte = 0; byte < 256; byte++) {
			result.push_back(text);
			result.back()[pos] = static_cast<char>(byte);
		}
	}
	return result;
}

} // namespace

TEST_CASE("CSV value parser integers", "[csv]") {
	int64_t result = 0;
	const auto parse = [&](const string &text) {
		const auto value = ExactAllocation(text);
		return CSVValueParser::TryInteger(value.data(), value.size(), result);
	};
	REQUIRE(parse("-7"));
	REQUIRE(result == -7);
	REQUIRE(parse("1234567890123456789"));
	REQUIRE(result == 1234567890123456789);
	REQUIRE(!parse("1x"));

	// from no digit to 20, so fewer than a word of them, a word, up to two words and more
	for (const auto &text : IntegerSpellings()) {
		CheckInteger<int8_t>(text);
		CheckInteger<int16_t>(text);
		CheckInteger<int32_t>(text);
		CheckInteger<int64_t>(text);
		CheckInteger<uint8_t>(text);
		CheckInteger<uint16_t>(text);
		CheckInteger<uint32_t>(text);
		CheckInteger<uint64_t>(text);
	}
	for (const auto &text : NumberSpellings()) {
		CheckInteger<int64_t>(text);
	}
}

TEST_CASE("CSV value parser floats", "[csv]") {
	const auto parse = [](const string &text, auto &result) {
		const auto value = ExactAllocation(text);
		return CSVValueParser::TryFloat(value.data(), value.size(), '.', result);
	};
	double result = 0;
	REQUIRE(parse("-7", result));
	REQUIRE(result == -7.0);
	REQUIRE(parse("9007199254740992", result));
	REQUIRE(result == 9007199254740992.0);
	float small_result = 0;
	REQUIRE(parse("16777216", small_result));
	REQUIRE(small_result == 16777216.0f);
	REQUIRE(!parse("1.2.3", result));
	// a fraction is only taken where the platform rounds one division correctly
	if (duckdb_fast_float::binary_format<double>::min_exponent_fast_path() < 0) {
		REQUIRE(parse("-73.987654", result));
		REQUIRE(result == -73.987654);
		REQUIRE(parse(".5", result));
		REQUIRE(result == 0.5);
		REQUIRE(parse("-16777.216", small_result));
		REQUIRE(small_result == -16777.216f);
		// the two limits of a number, 16 characters and eight digits behind a separator in more than eight
		REQUIRE(CheckFloat<double>("1234567.12345678", '.'));
		REQUIRE(!CheckFloat<double>("1234567890.123456", '.'));
		REQUIRE(CheckFloat<double>("0.12345678", '.'));
		REQUIRE(!CheckFloat<double>("0.123456789", '.'));
	}

	for (const auto &text : IntegerSpellings()) {
		CheckFloat<double>(text, '.');
	}
	for (const auto &text : NumberSpellings()) {
		for (const char separator : {'.', ','}) {
			CheckFloat<double>(WithSeparator(text, separator), separator);
			CheckFloat<float>(WithSeparator(text, separator), separator);
		}
	}
}

TEST_CASE("CSV value parser decimals", "[csv]") {
	int64_t result = 0;
	const auto parse = [&](const string &text, uint32_t width, uint32_t scale) {
		const auto value = ExactAllocation(text);
		return CSVValueParser::TryDecimal(value.data(), value.size(), '.', width, scale, result);
	};
	REQUIRE(parse("-999999.999", 9, 3));
	REQUIRE(result == -999999999);
	REQUIRE(parse("-12", 9, 3));
	REQUIRE(result == -12000);
	REQUIRE(parse("1234567890123.45", 15, 2));
	REQUIRE(result == 123456789012345);
	REQUIRE(!parse("1.2.3", 9, 3));

	for (const auto &text : IntegerSpellings()) {
		CheckDecimal(text, '.', 18, 2);
	}
	// widths of every integer that stores a decimal, scales from none to all of the digits
	const vector<pair<uint32_t, uint32_t>> types = {{4, 1}, {4, 4}, {9, 3}, {15, 2}, {18, 0}, {18, 6}, {18, 18}};
	for (const auto &text : NumberSpellings()) {
		for (const auto &type : types) {
			for (const char separator : {'.', ','}) {
				CheckDecimal(WithSeparator(text, separator), separator, type.first, type.second);
			}
		}
	}
}

TEST_CASE("CSV value parser dates", "[csv]") {
	date_t result(0);
	const auto parse = [&](const string &text) {
		const auto value = ExactAllocation(text);
		return CSVValueParser::TryDate(value.data(), value.size(), result);
	};
	REQUIRE(parse("2024-02-29"));
	REQUIRE(result == Date::FromDate(2024, 2, 29));
	REQUIRE(parse("0001-01-01"));
	REQUIRE(result == Date::FromDate(1, 1, 1));
	REQUIRE(!parse("2023-02-29"));

	for (const auto &text : DateSpellings()) {
		CheckDate(text);
	}
}

TEST_CASE("CSV value parser timestamps", "[csv]") {
	timestamp_t result(0);
	const auto parse = [&](const string &text) {
		const auto value = ExactAllocation(text);
		return CSVValueParser::TryTimestamp(value.data(), value.size(), result);
	};
	REQUIRE(parse("2024-02-29 23:59:59"));
	REQUIRE(result == Timestamp::FromDatetime(Date::FromDate(2024, 2, 29), Time::FromTime(23, 59, 59)));
	REQUIRE(parse("1969-12-31T23:59:59.123Z"));
	REQUIRE(result == Timestamp::FromDatetime(Date::FromDate(1969, 12, 31), Time::FromTime(23, 59, 59, 123000)));
	REQUIRE(parse("0001-01-01 00:00:00.000001"));
	REQUIRE(result == Timestamp::FromDatetime(Date::FromDate(1, 1, 1), Time::FromTime(0, 0, 0, 1)));
	REQUIRE(!parse("2023-02-29 00:00:00"));

	// 19 characters, then a Z, a fraction of one to six digits and both
	for (const auto &text : TimestampSpellings()) {
		CheckTimestamp(text);
	}
	for (const auto &text : DateSpellings()) {
		CheckTimestamp(text);
	}
}

TEST_CASE("CSV value parser strings", "[csv]") {
	// up to the 12 bytes that are stored inline, and two sizes above them
	for (idx_t size = 0; size <= string_t::INLINE_BYTES + 2; size++) {
		string text;
		for (idx_t i = 0; i < size; i++) {
			text.push_back(static_cast<char>('a' + i));
		}
		const auto value = ExactAllocation(text);
		// the target has the bytes of an earlier value, and nothing may be written behind it
		vector<string_t> target(1);
		memset(data_ptr_cast(target.data()), 0xFF, sizeof(string_t));
		CSVValueParser::WriteString(value.data(), value.size(), target[0]);
		const string_t expected(value.data(), UnsafeNumericCast<uint32_t>(value.size()));
		INFO(text);
		if (expected.IsInlined()) {
			REQUIRE(SameBits(target[0], expected));
		} else {
			// a longer string is its size, its first bytes and the pointer to the value
			REQUIRE(target[0].GetSize() == expected.GetSize());
			REQUIRE(memcmp(target[0].GetPrefix(), expected.GetPrefix(), string_t::PREFIX_BYTES) == 0);
			REQUIRE(target[0].GetData() == expected.GetData());
		}
	}
}

TEST_CASE("CSV value parser bytes", "[csv]") {
	for (const string text : {"12", "1234567890", "1.5", "1234567.89"}) {
		for (const auto &changed : ByteReplacements(text)) {
			CheckInteger<int64_t>(changed);
			CheckFloat<double>(changed, '.');
			CheckDecimal(changed, '.', 18, 2);
		}
	}
	for (const auto &changed : ByteReplacements("2024-02-29")) {
		CheckDate(changed);
	}
	for (const auto &changed : ByteReplacements("2024-02-29 23:59:59.123Z")) {
		CheckTimestamp(changed);
	}
}
