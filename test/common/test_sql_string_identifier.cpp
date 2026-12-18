#include "catch.hpp"
#include "duckdb/common/identifier.hpp"
#include "duckdb/common/sql_identifier.hpp"

using namespace duckdb;
using namespace std;

TEST_CASE("SQLString, SQLIdentifier and SQLQuotedIdentifier accept an Identifier", "[api]") {
	REQUIRE(SQLString::ToString(Identifier("it's")) == "'it''s'");
	REQUIRE(string("x = ") + SQLString(Identifier("it's")) == "x = 'it''s'");
	REQUIRE(SQLString::ToString("it's") == "'it''s'");
	REQUIRE(string("x = ") + SQLString("it's") == "x = 'it''s'");
	REQUIRE(SQLIdentifier::ToString(Identifier("table")) == "\"table\"");
	REQUIRE(SQLQuotedIdentifier::ToString(Identifier("ident")) == "\"ident\"");

	// An unset identifier renders like an empty string, instead of throwing from GetIdentifierName()
	REQUIRE(SQLString::ToString(Identifier()) == "''");
	REQUIRE(string("x = ") + SQLString(Identifier()) == "x = ''");
	REQUIRE(SQLIdentifier::ToString(Identifier()) == SQLIdentifier::ToString(string()));
	REQUIRE(SQLQuotedIdentifier::ToString(Identifier()) == "\"\"");
}
