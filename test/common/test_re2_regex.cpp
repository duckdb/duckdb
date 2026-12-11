#include "catch.hpp"
#include "duckdb/common/re2_regex.hpp"

using duckdb_re2::Regex;
using duckdb_re2::RegexMatch;
using duckdb_re2::RegexOptions;

TEST_CASE("Test that duckdb_re2::Regex applies RegexOptions correctly", "[re2][regex]") {
	const std::string pattern = "abc";

	// the default (RegexOptions::NONE) must be case-sensitive
	Regex def(pattern);
	REQUIRE(!RegexMatch("ABC", def));
	REQUIRE(RegexMatch("abc", def));

	// RegexOptions::CASE_INSENSITIVE must produce a case-insensitive regex
	Regex ci(pattern, RegexOptions::CASE_INSENSITIVE);
	REQUIRE(RegexMatch("ABC", ci));
	REQUIRE(RegexMatch("abc", ci));

	// the const char * constructor must forward the options instead of dropping them
	Regex ci_literal("abc", RegexOptions::CASE_INSENSITIVE);
	REQUIRE(RegexMatch("ABC", ci_literal));
	REQUIRE(RegexMatch("abc", ci_literal));

	Regex def_literal("abc");
	REQUIRE(!RegexMatch("ABC", def_literal));
	REQUIRE(RegexMatch("abc", def_literal));
}
