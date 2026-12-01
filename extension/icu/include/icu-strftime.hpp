//===----------------------------------------------------------------------===//
//                         DuckDB
//
// icu-strftime.hpp
//
// The strftime format strings of the engine, written from the parts of a
// date and time.
//
//===----------------------------------------------------------------------===//

#pragma once

#include "icu_common.hpp"

#include <string_view>

namespace duckdb_icu {

//! A parsed strftime format string, e.g. `%A, %-d %B %Y`
class StrfTimeFormat {
public:
	//! Parses a format string, with the error message of the engine's strftime
	//! @throws InvalidInputException When the format string is not valid
	static StrfTimeFormat Create(std::string_view format);

	//! Writes the date and time of `parts` into `out`, as the engine's strftime does. The fraction of `parts` is in
	//! nanoseconds when `nanoseconds` is set, and in microseconds otherwise. The date of `parts` must be valid.
	void Write(const duckdb::cxx::TimeParts &parts, bool nanoseconds, std::string_view tz_name, string &out) const;

private:
	enum class Specifier : uint8_t;

	//! The error of a format string that is not valid, or empty
	static string Parse(const string &format_string, StrfTimeFormat &format);
	void AddSpecifier(string preceding_literal, Specifier specifier);

	//! The format specifiers
	vector<Specifier> specifiers;
	//! The literals around the specifiers: literals[0], specifiers[0], literals[1], ..., specifiers[n - 1], literals[n]
	vector<string> literals;
};

} // namespace duckdb_icu
