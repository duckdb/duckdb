#include "catch.hpp"
#include "duckdb/common/base_file_system.hpp"

using namespace duckdb;

using Rules = BaseFileSystem::RemotePathComparisonRules;

static string Canonical(const string &path, const Rules &rules = Rules()) {
	return BaseFileSystem::CanonicalizeRemotePathForComparison(path, rules);
}

TEST_CASE("Remote path canonicalization: dot segments", "[file_system]") {
	// no dot segments: unchanged
	REQUIRE(Canonical("s3://bucket/allowed/file.csv") == "s3://bucket/allowed/file.csv");
	REQUIRE(Canonical("s3://bucket/allowed/") == "s3://bucket/allowed/");
	REQUIRE(Canonical("s3://bucket") == "s3://bucket");
	REQUIRE(Canonical("s3://bucket/") == "s3://bucket/");
	// "." segments are removed
	REQUIRE(Canonical("http://host/a/./b") == "http://host/a/b");
	REQUIRE(Canonical("http://host/./a") == "http://host/a");
	REQUIRE(Canonical("http://host/a/.") == "http://host/a/");
	// ".." pops the previous segment
	REQUIRE(Canonical("http://host/a/b/../c") == "http://host/a/c");
	REQUIRE(Canonical("http://host/a/b/..") == "http://host/a/");
	REQUIRE(Canonical("http://host/a/b/../../c") == "http://host/c");
	// ".." at the root is dropped: the authority never changes
	REQUIRE(Canonical("http://host/../a") == "http://host/a");
	REQUIRE(Canonical("http://host/..") == "http://host/");
	REQUIRE(Canonical("s3://bucket/../../..") == "s3://bucket/");
	// a name that merely contains dots is not a dot segment
	REQUIRE(Canonical("http://host/a/...") == "http://host/a/...");
	REQUIRE(Canonical("http://host/a/..b/c") == "http://host/a/..b/c");
	REQUIRE(Canonical("http://host/a/b../c") == "http://host/a/b../c");
}

TEST_CASE("Remote path canonicalization: percent-encoded dots", "[file_system]") {
	// %2E is a dot when the whole segment resolves to "." or ".." (servers decode before resolving)
	REQUIRE(Canonical("http://host/a/%2e%2e/b") == "http://host/b");
	REQUIRE(Canonical("http://host/a/%2E%2E/b") == "http://host/b");
	REQUIRE(Canonical("http://host/a/.%2e/b") == "http://host/b");
	REQUIRE(Canonical("http://host/a/%2e./b") == "http://host/b");
	REQUIRE(Canonical("http://host/a/%2e/b") == "http://host/a/b");
	// a partially encoded name is not a dot segment, and escapes are not decoded recursively
	REQUIRE(Canonical("http://host/a/x%2e%2e") == "http://host/a/x%2e%2e");
	REQUIRE(Canonical("http://host/a/%2e%2ex") == "http://host/a/%2e%2ex");
	REQUIRE(Canonical("http://host/a/%252e%252e/b") == "http://host/a/%252e%252e/b");
	REQUIRE(Canonical("http://host/a/%2e%2e%2e") == "http://host/a/%2e%2e%2e");
	// incomplete escapes are data
	REQUIRE(Canonical("http://host/a/%2") == "http://host/a/%2");
	REQUIRE(Canonical("http://host/a/%") == "http://host/a/%");
	REQUIRE(Canonical("http://host/a/%2f") == "http://host/a/%2f");
}

TEST_CASE("Remote path canonicalization: encoded separators are data", "[file_system]") {
	// %2F and %5C never separate segments: RFC 3986 2.2, an encoded reserved character is not the literal
	REQUIRE(Canonical("s3://bucket/allowed/p=a%2F..%2Fb/f.parquet") == "s3://bucket/allowed/p=a%2F..%2Fb/f.parquet");
	REQUIRE(Canonical("http://host/allowed/sub%2f..%2f..%2fprivate") == "http://host/allowed/sub%2f..%2f..%2fprivate");
	REQUIRE(Canonical("http://host/allowed/sub%5c..%5c..%5cprivate") == "http://host/allowed/sub%5c..%5c..%5cprivate");
	// empty segments are kept: "//" can be meaningful (e.g. object keys with a leading slash)
	REQUIRE(Canonical("http://host//a//b") == "http://host//a//b");
	REQUIRE(Canonical("s3://bucket//key") == "s3://bucket//key");
	// ".." pops an empty segment like any other
	REQUIRE(Canonical("http://host/a//../b") == "http://host/a/b");
}

TEST_CASE("Remote path canonicalization: query and fragment", "[file_system]") {
	// everything from the first '?' or '#' is not part of the path
	REQUIRE(Canonical("http://host/allowed/f.csv?next=/../other") == "http://host/allowed/f.csv?next=/../other");
	REQUIRE(Canonical("http://host/allowed/f.csv#/../other") == "http://host/allowed/f.csv#/../other");
	REQUIRE(Canonical("http://host/allowed/..?x=?y") == "http://host/?x=?y");
	REQUIRE(Canonical("http://host/allowed/%2e%2e#frag?x=1") == "http://host/#frag?x=1");
	// no path component at all
	REQUIRE(Canonical("http://host?x=/../y") == "http://host?x=/../y");
	REQUIRE(Canonical("http://host#/../y") == "http://host#/../y");
}

TEST_CASE("Remote path canonicalization: backslash rules", "[file_system]") {
	// generic form: a literal backslash separates segments (browsers and some servers read it as '/')
	REQUIRE(Canonical("http://host/allowed/sub\\..\\..\\private") == "http://host/private");
	REQUIRE(Canonical("http://host\\..\\a") == "http://host/a");
	REQUIRE(Canonical("http://host/a\\b") == "http://host/a/b");

	// object-store form: the key is sent verbatim, a backslash is key data
	Rules object_store;
	object_store.backslash_is_separator = false;
	object_store.fragment_ends_path = false;
	REQUIRE(Canonical("s3://bucket/allowed/sub\\..\\x", object_store) == "s3://bucket/allowed/sub\\..\\x");
	REQUIRE(Canonical("s3://bucket/allowed/a\\b/../c", object_store) == "s3://bucket/allowed/c");
	// '#' is key data for an object store, so a dot segment after it still resolves
	REQUIRE(Canonical("s3://bucket/allowed/a#b/../c", object_store) == "s3://bucket/allowed/c");
	// but '?' still starts the query
	REQUIRE(Canonical("s3://bucket/allowed/f.parquet?versionId=/../x", object_store) ==
	        "s3://bucket/allowed/f.parquet?versionId=/../x");
}

TEST_CASE("Remote path canonicalization: non-remote inputs pass through", "[file_system]") {
	REQUIRE(Canonical("/local/a/../b") == "/local/a/../b");
	REQUIRE(Canonical("relative/a/../b") == "relative/a/../b");
	REQUIRE(Canonical("://nonsense/a/../b") == "://nonsense/a/../b");
}
