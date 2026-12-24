#include "catch.hpp"
#include "duckdb/common/limits.hpp"
#include "duckdb/common/serializer/binary_deserializer.hpp"
#include "duckdb/common/serializer/binary_serializer.hpp"
#include "duckdb/common/serializer/memory_stream.hpp"
#include "duckdb/storage/statistics/base_statistics.hpp"
#include "duckdb/storage/statistics/string_stats.hpp"

using namespace duckdb; // NOLINT

//! Build string stats data that only carries length information, as a disjoint data set for MERGE_STATS
static StringStatsData LengthStats(uint32_t min_length, uint32_t max_length, uint64_t total_length) {
	StringStatsData data;
	data.min_type = StringStatsType::EMPTY_STATS;
	data.max_type = StringStatsType::EMPTY_STATS;
	data.has_unicode = false;
	data.has_max_string_length = true;
	data.max_string_length = max_length;
	data.has_min_string_length = true;
	data.min_string_length = min_length;
	data.has_total_string_length = true;
	data.total_string_length = total_length;
	return data;
}

TEST_CASE("Total string length statistics do not wrap on overflow", "[statistics]") {
	const auto max_total = NumericLimits<uint64_t>::Maximum();

	SECTION("Merge sums totals and invalidates the total on overflow") {
		auto stats = StringStats::CreateEmpty(LogicalType::VARCHAR);
		StringStats::Merge(stats, LengthStats(2, 4, 6));
		StringStats::Merge(stats, LengthStats(1, 8, 10));
		REQUIRE(StringStats::MinStringLength(stats).GetIndex() == 1);
		REQUIRE(StringStats::MaxStringLength(stats) == 8);
		REQUIRE(StringStats::TotalStringLength(stats).GetIndex() == 16);

		// summing up to the maximum keeps the total known
		StringStats::Merge(stats, LengthStats(1, 8, max_total - 16));
		REQUIRE(StringStats::TotalStringLength(stats).GetIndex() == max_total);

		// one more byte overflows - the total becomes unknown, the bounds remain
		StringStats::Merge(stats, LengthStats(1, 8, 1));
		REQUIRE(!StringStats::TotalStringLength(stats).IsValid());
		REQUIRE(StringStats::MinStringLength(stats).GetIndex() == 1);
		REQUIRE(StringStats::MaxStringLength(stats) == 8);

		// the total stays unknown for subsequent merges
		StringStats::Merge(stats, LengthStats(1, 8, 42));
		REQUIRE(!StringStats::TotalStringLength(stats).IsValid());
	}

	SECTION("Merge keeps a total that lands exactly on the maximum") {
		auto stats = StringStats::CreateEmpty(LogicalType::VARCHAR);
		StringStats::Merge(stats, LengthStats(2, 4, max_total - 11));
		StringStats::Merge(stats, LengthStats(3, 7, 11));
		REQUIRE(StringStats::TotalStringLength(stats).GetIndex() == max_total);
	}

	SECTION("Merge with an unknown total keeps the total unknown") {
		auto stats = StringStats::CreateEmpty(LogicalType::VARCHAR);
		StringStats::Merge(stats, LengthStats(2, 4, 100));
		auto unknown_total = LengthStats(3, 7, 0);
		unknown_total.has_total_string_length = false;
		StringStats::Merge(stats, unknown_total);
		REQUIRE(!StringStats::TotalStringLength(stats).IsValid());
		REQUIRE(StringStats::MinStringLength(stats).GetIndex() == 2);
		REQUIRE(StringStats::MaxStringLength(stats) == 7);

		// merging a known total into an unknown one stays unknown
		StringStats::Merge(stats, LengthStats(1, 9, 5));
		REQUIRE(!StringStats::TotalStringLength(stats).IsValid());
	}

	SECTION("Merge invalidates the total on overflow and keeps the bounds") {
		auto stats = StringStats::CreateEmpty(LogicalType::VARCHAR);
		StringStats::Merge(stats, LengthStats(2, 4, max_total - 10));
		StringStats::Merge(stats, LengthStats(3, 7, 11));
		REQUIRE(!StringStats::TotalStringLength(stats).IsValid());
		REQUIRE(StringStats::MinStringLength(stats).GetIndex() == 2);
		REQUIRE(StringStats::MaxStringLength(stats) == 7);
	}
}

TEST_CASE("Merging distinct counts does not treat the first population as the union", "[statistics]") {
	auto left = BaseStatistics::FromConstant(Value("left"));
	auto right = BaseStatistics::FromConstant(Value("right"));

	REQUIRE(left.GetDistinctCount() == 1);
	REQUIRE(left.GetDistinctCountType() == DistinctCountType::EXACT);
	left.Merge(right);
	REQUIRE(left.GetDistinctCount() == 0);
	REQUIRE(left.GetDistinctCountUpperBound() == optional_idx(2));

	auto copy = left.Copy();
	copy.Merge(right);
	REQUIRE(copy.GetDistinctCountUpperBound() == optional_idx(3));
	REQUIRE(left.GetDistinctCountUpperBound() == optional_idx(2));

	auto empty = BaseStatistics::CreateEmpty(LogicalType::VARCHAR);
	empty.Merge(right);
	REQUIRE(empty.GetDistinctCount() == 1);
	REQUIRE(empty.GetDistinctCountType() == DistinctCountType::EXACT);
	empty.Merge(BaseStatistics::CreateUnknown(LogicalType::VARCHAR));
	REQUIRE(empty.GetDistinctCount() == 0);
	REQUIRE_FALSE(empty.GetDistinctCountUpperBound().IsValid());

	right.SetDistinctCount(NumericLimits<idx_t>::Maximum(), DistinctCountType::EXACT);
	left.Merge(right);
	REQUIRE_FALSE(left.GetDistinctCountUpperBound().IsValid());
}

TEST_CASE("Distinct count evidence respects storage compatibility", "[statistics][serialization]") {
	auto round_trip = [](const BaseStatistics &stats, StorageVersion version) {
		MemoryStream stream;
		SerializationOptions options;
		options.storage_compatibility = StorageCompatibility::FromIndex(version);
		BinarySerializer serializer(stream, options);
		serializer.Begin();
		stats.Serialize(serializer);
		serializer.End();

		stream.Rewind();
		BinaryDeserializer deserializer(stream);
		deserializer.Set<const LogicalType &>(stats.GetType());
		deserializer.Begin();
		auto result = BaseStatistics::Deserialize(deserializer);
		deserializer.End();
		return result;
	};
	auto stats = BaseStatistics::FromConstant(Value("g"));
	REQUIRE(round_trip(stats, StorageVersion::V2_1_0).GetDistinctCountType() == DistinctCountType::EXACT);
	REQUIRE(round_trip(stats, StorageVersion::V2_0_0).GetDistinctCount() == 1);
	REQUIRE(round_trip(stats, StorageVersion::V2_0_0).GetDistinctCountType() == DistinctCountType::ESTIMATE);

	stats.Merge(BaseStatistics::FromConstant(Value("h")));
	REQUIRE(round_trip(stats, StorageVersion::V2_1_0).GetDistinctCountUpperBound() == optional_idx(2));
	REQUIRE_FALSE(round_trip(stats, StorageVersion::V2_0_0).GetDistinctCountUpperBound().IsValid());
	REQUIRE(round_trip(stats, StorageVersion::V2_0_0).GetDistinctCount() == 0);
}
