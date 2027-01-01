#include "catch.hpp"
#include "duckdb/storage/statistics/base_statistics.hpp"

using namespace duckdb; // NOLINT

TEST_CASE("Comparison pruning between different numeric types", "[statistics]") {
	// 1.0 and 0.10 both store the integer 10
	auto left = BaseStatistics::FromConstant(Value::DECIMAL(int16_t(10), 4, 1));
	auto right = BaseStatistics::FromConstant(Value::DECIMAL(int16_t(10), 4, 2));
	REQUIRE(NumericStats::PropagateComparison(left, right, ExpressionType::COMPARE_EQUAL) ==
	        FilterPropagateResult::FILTER_ALWAYS_FALSE);
	REQUIRE(NumericStats::PropagateComparison(left, right, ExpressionType::COMPARE_GREATERTHAN) ==
	        FilterPropagateResult::FILTER_ALWAYS_TRUE);

	// empty statistics have min > max and prove nothing, whether or not the types are equal
	auto empty = BaseStatistics::CreateEmpty(LogicalType::INTEGER);
	for (auto &constant : {Value::INTEGER(5), Value::BIGINT(5)}) {
		auto other = BaseStatistics::FromConstant(constant);
		REQUIRE(NumericStats::PropagateComparison(empty, other, ExpressionType::COMPARE_LESSTHAN) ==
		        FilterPropagateResult::NO_PRUNING_POSSIBLE);
		REQUIRE(NumericStats::PropagateComparison(empty, other, ExpressionType::COMPARE_GREATERTHAN) ==
		        FilterPropagateResult::NO_PRUNING_POSSIBLE);
	}
}
