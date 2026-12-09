#include "catch.hpp"
#include "duckdb/common/types/timestamp.hpp"
#include "test_exception_matcher.hpp"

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

	REQUIRE_THROWS_MATCHES(Timestamp::TimestampNsFromEpochMillis(10000000000000LL), std::exception,
	                       ExceptionMatches(ExceptionType::CONVERSION,
	                                        Catch::Contains("Could not convert Timestamp(MS) to Timestamp(NS)")));
	REQUIRE_THROWS_MATCHES(Timestamp::TimestampNsFromEpochMicros(10000000000000000LL), std::exception,
	                       ExceptionMatches(ExceptionType::CONVERSION,
	                                        Catch::Contains("Could not convert Timestamp(US) to Timestamp(NS)")));
}
