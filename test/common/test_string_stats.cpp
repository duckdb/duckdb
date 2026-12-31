#include "catch.hpp"
#include "duckdb/common/limits.hpp"
#include "duckdb/common/types/value.hpp"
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

static FilterPropagateResult NegateResult(FilterPropagateResult res) {
	if (res == FilterPropagateResult::FILTER_ALWAYS_TRUE) {
		return FilterPropagateResult::FILTER_ALWAYS_FALSE;
	}
	if (res == FilterPropagateResult::FILTER_ALWAYS_FALSE) {
		return FilterPropagateResult::FILTER_ALWAYS_TRUE;
	}
	return FilterPropagateResult::NO_PRUNING_POSSIBLE;
}

static void CheckRangeZonemap(string_t min, StringStatsType min_type, string_t max, StringStatsType max_type,
                              string_t constant, FilterPropagateResult expected_gt, FilterPropagateResult expected_ge,
                              FilterPropagateResult expected_lt, FilterPropagateResult expected_le) {
	auto gt = StringStats::CheckZonemap(min, min_type, max, max_type, ExpressionType::COMPARE_GREATERTHAN, constant);
	auto ge =
	    StringStats::CheckZonemap(min, min_type, max, max_type, ExpressionType::COMPARE_GREATERTHANOREQUALTO, constant);
	auto lt = StringStats::CheckZonemap(min, min_type, max, max_type, ExpressionType::COMPARE_LESSTHAN, constant);
	auto le =
	    StringStats::CheckZonemap(min, min_type, max, max_type, ExpressionType::COMPARE_LESSTHANOREQUALTO, constant);
	REQUIRE(gt == expected_gt);
	REQUIRE(ge == expected_ge);
	REQUIRE(lt == expected_lt);
	REQUIRE(le == expected_le);
	REQUIRE(le == NegateResult(gt));
	REQUIRE(lt == NegateResult(ge));
}

TEST_CASE("StringStats::CheckZonemap range predicates", "[statistics]") {
	constexpr auto EXACT = StringStatsType::EXACT_STATS;
	constexpr auto TRUNC = StringStatsType::TRUNCATED_STATS;
	constexpr auto ALWAYS_TRUE = FilterPropagateResult::FILTER_ALWAYS_TRUE;
	constexpr auto ALWAYS_FALSE = FilterPropagateResult::FILTER_ALWAYS_FALSE;
	constexpr auto NO_PRUNE = FilterPropagateResult::NO_PRUNING_POSSIBLE;

	SECTION("Exact bounds") {
		CheckRangeZonemap("bbb", EXACT, "ddd", EXACT, "aaa", ALWAYS_TRUE, ALWAYS_TRUE, ALWAYS_FALSE, ALWAYS_FALSE);
		CheckRangeZonemap("bbb", EXACT, "ddd", EXACT, "bbb", NO_PRUNE, ALWAYS_TRUE, ALWAYS_FALSE, NO_PRUNE);
		CheckRangeZonemap("bbb", EXACT, "ddd", EXACT, "ccc", NO_PRUNE, NO_PRUNE, NO_PRUNE, NO_PRUNE);
		CheckRangeZonemap("bbb", EXACT, "ddd", EXACT, "ddd", ALWAYS_FALSE, NO_PRUNE, NO_PRUNE, ALWAYS_TRUE);
		CheckRangeZonemap("bbb", EXACT, "ddd", EXACT, "eee", ALWAYS_FALSE, ALWAYS_FALSE, ALWAYS_TRUE, ALWAYS_TRUE);
		// Single constant value
		CheckRangeZonemap("ccc", EXACT, "ccc", EXACT, "ccc", ALWAYS_FALSE, ALWAYS_TRUE, ALWAYS_FALSE, ALWAYS_TRUE);
	}

	SECTION("Truncated bounds") {
		CheckRangeZonemap("bbb", TRUNC, "ddd", TRUNC, "bb", ALWAYS_TRUE, ALWAYS_TRUE, ALWAYS_FALSE, ALWAYS_FALSE);
		CheckRangeZonemap("bbb", TRUNC, "ddd", TRUNC, string_t("bba\xFF", 4), ALWAYS_TRUE, ALWAYS_TRUE, ALWAYS_FALSE,
		                  ALWAYS_FALSE);
		CheckRangeZonemap("bbb", TRUNC, "ddd", TRUNC, "bbb", NO_PRUNE, ALWAYS_TRUE, ALWAYS_FALSE, NO_PRUNE);
		// Extensions of truncated min or max cannot be proven always-true or always-false
		CheckRangeZonemap("bbb", TRUNC, "ddd", TRUNC, string_t("bbb\0", 4), NO_PRUNE, NO_PRUNE, NO_PRUNE, NO_PRUNE);
		CheckRangeZonemap("bbb", TRUNC, "ddd", TRUNC, "bbba", NO_PRUNE, NO_PRUNE, NO_PRUNE, NO_PRUNE);
		CheckRangeZonemap("bbb", TRUNC, "ddd", TRUNC, "ddd", NO_PRUNE, NO_PRUNE, NO_PRUNE, NO_PRUNE);
		CheckRangeZonemap("bbb", TRUNC, "ddd", TRUNC, string_t("ddd\0", 4), NO_PRUNE, NO_PRUNE, NO_PRUNE, NO_PRUNE);
		CheckRangeZonemap("bbb", TRUNC, "ddd", TRUNC, "ddda", NO_PRUNE, NO_PRUNE, NO_PRUNE, NO_PRUNE);
		// Strictly above truncated max (shorter and longer than max)
		CheckRangeZonemap("bbb", TRUNC, "ddd", TRUNC, "de", ALWAYS_FALSE, ALWAYS_FALSE, ALWAYS_TRUE, ALWAYS_TRUE);
		CheckRangeZonemap("bbb", TRUNC, "ddd", TRUNC, "ddez", ALWAYS_FALSE, ALWAYS_FALSE, ALWAYS_TRUE, ALWAYS_TRUE);
	}

	SECTION("Special byte boundaries with truncated bounds") {
		CheckRangeZonemap("aa", TRUNC, string_t("ab\xFF", 3), TRUNC, "ac", ALWAYS_FALSE, ALWAYS_FALSE, ALWAYS_TRUE,
		                  ALWAYS_TRUE);
		CheckRangeZonemap("aa", TRUNC, string_t("ab\xFF", 3), TRUNC, string_t("ab\xFF", 3), NO_PRUNE, NO_PRUNE,
		                  NO_PRUNE, NO_PRUNE);
		// All-0xFF truncated max is unbounded above
		CheckRangeZonemap("aa", TRUNC, string_t("\xFF\xFF", 2), TRUNC, string_t("\xFF\xFF\xFF", 3), NO_PRUNE, NO_PRUNE,
		                  NO_PRUNE, NO_PRUNE);
		// Empty truncated bounds
		CheckRangeZonemap("", TRUNC, "", TRUNC, "", NO_PRUNE, ALWAYS_TRUE, ALWAYS_FALSE, NO_PRUNE);
		CheckRangeZonemap("", TRUNC, "", TRUNC, "a", NO_PRUNE, NO_PRUNE, NO_PRUNE, NO_PRUNE);
	}

	SECTION("Truncated min tightened by min_string_length") {
		auto stats = StringStats::CreateEmpty(LogicalType::VARCHAR);
		stats.Set(StatsInfo::CAN_HAVE_VALID_VALUES);
		StringStatsData data;
		data.min = string_t("bbbbbbbbbbbb", 12);
		data.max = string_t("bbbbbbbbbbbb", 12);
		data.min_type = TRUNC;
		data.max_type = TRUNC;
		data.has_unicode = false;
		data.has_max_string_length = true;
		data.max_string_length = 13;
		data.has_min_string_length = true;
		data.min_string_length = 13;
		data.has_total_string_length = false;
		data.total_string_length = 0;
		StringStats::Merge(stats, data);

		Value constant("bbbbbbbbbbbb");
		array_ptr<const Value> constants(&constant, 1);
		REQUIRE(StringStats::CheckZonemap(stats, ExpressionType::COMPARE_GREATERTHAN, constants) == ALWAYS_TRUE);
		REQUIRE(StringStats::CheckZonemap(stats, ExpressionType::COMPARE_GREATERTHANOREQUALTO, constants) ==
		        ALWAYS_TRUE);
		REQUIRE(StringStats::CheckZonemap(stats, ExpressionType::COMPARE_LESSTHAN, constants) == ALWAYS_FALSE);
		REQUIRE(StringStats::CheckZonemap(stats, ExpressionType::COMPARE_LESSTHANOREQUALTO, constants) == ALWAYS_FALSE);
	}
}
