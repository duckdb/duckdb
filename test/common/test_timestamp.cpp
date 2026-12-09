#include "catch.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/types/timestamp.hpp"

using namespace duckdb; // NOLINT

TEST_CASE("TimestampNsFromEpochMillis and TimestampNsFromEpochMicros conversions", "[timestamp]") {
	REQUIRE(Timestamp::TimestampNsFromEpochMillis(0).value == 0);
	REQUIRE(Timestamp::TimestampNsFromEpochMillis(1).value == 1000000);
	REQUIRE(Timestamp::TimestampNsFromEpochMillis(-1).value == -1000000);
	REQUIRE(Timestamp::TimestampNsFromEpochMillis(1700000000123LL).value == 1700000000123000000LL);

	REQUIRE(Timestamp::TimestampNsFromEpochMicros(0).value == 0);
	REQUIRE(Timestamp::TimestampNsFromEpochMicros(1).value == 1000);
	REQUIRE(Timestamp::TimestampNsFromEpochMicros(-1).value == -1000);
	REQUIRE(Timestamp::TimestampNsFromEpochMicros(1700000000123456LL).value == 1700000000123456000LL);

	REQUIRE_THROWS_AS(Timestamp::TimestampNsFromEpochMillis(10000000000000LL), ConversionException);
	REQUIRE_THROWS_AS(Timestamp::TimestampNsFromEpochMicros(10000000000000000LL), ConversionException);
}
