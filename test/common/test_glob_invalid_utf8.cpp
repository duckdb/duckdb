#include "catch.hpp"
#include "duckdb/function/scalar/string_common.hpp"

using namespace duckdb;

static bool GlobMatch(const string &str, const string &pattern) {
	return Glob(str.c_str(), str.size(), pattern.c_str(), pattern.size());
}

TEST_CASE("Glob falls back to byte comparison on invalid UTF-8", "[glob]") {
	// a Latin-1 filename, as a directory listing can hand to the glob: 0xE9 looks like a UTF-8 lead byte
	const string latin1 = string("caf") + char(0xE9) + ".txt";
	REQUIRE(!GlobMatch(latin1, "*.csv"));
	REQUIRE(GlobMatch(latin1, "*.txt"));
	REQUIRE(GlobMatch(latin1, "caf?.txt"));
	// a lone continuation byte and a truncated sequence at the end of the string
	const string lone_continuation = string("a") + char(0x80) + "b";
	REQUIRE(GlobMatch(lone_continuation, "a?b"));
	REQUIRE(!GlobMatch(lone_continuation, "a?c"));
	const string truncated = string("abc") + char(0xF0);
	REQUIRE(GlobMatch(truncated, "abc?"));
	REQUIRE(GlobMatch(truncated, "abc*"));
	// invalid bytes in the pattern match themselves in the string
	REQUIRE(GlobMatch(latin1, latin1));
	REQUIRE(!GlobMatch("cafe.txt", latin1));
}
