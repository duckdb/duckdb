#include "duckdb/function/scalar/string_common.hpp"
#include "duckdb/function/scalar_function_input.hpp"

#include "duckdb/common/string_util.hpp"
#include "duckdb/common/swar.hpp"
#include "duckdb/common/types/string_type.hpp"
#include "duckdb/common/types/value.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/storage/statistics/base_statistics.hpp"
#include "duckdb/storage/statistics/string_stats.hpp"
#include "utf8proc.hpp"

namespace duckdb {

idx_t FirstNonAscii(const char *input, idx_t n) {
	// Check 8 bytes at a time
	idx_t i = 0;
	for (; i + SwarWord::SIZE <= n; i += SwarWord::SIZE) {
		if (!SwarWord::IsAscii(Load<uint64_t>(const_data_ptr_cast(input + i)))) {
			// non-ascii character in the next 8 bytes
			break;
		}
	}

	// Less than 8 bytes remain, or a non-ascii byte was found
	for (; i < n; i++) {
		if (input[i] & 0x80) {
			return i;
		}
	}
	return n;
}

bool IsAscii(const char *input, idx_t n) {
	return FirstNonAscii(input, n) == n;
}

idx_t DecodeCodepoint(const char *input, idx_t size, int32_t &codepoint) {
	D_ASSERT(size > 0);
	auto bytes = utf8proc_iterate(const_uchar_ptr_cast(input), UnsafeNumericCast<utf8proc_ssize_t>(size), &codepoint);
	if (bytes <= 0) {
		throw InternalException("Invalid UTF-8 encountered in DecodeCodepoint");
	}
	return UnsafeNumericCast<idx_t>(bytes);
}

FilterPropagateResult PrefixFilterPrune(const FunctionStatisticsPruneInput &input) {
	auto &children = input.function.GetChildren();

	// First check whether it's possible to prune completely.
	if (children.size() != 2 || children[1]->GetExpressionType() != ExpressionType::VALUE_CONSTANT) {
		return FilterPropagateResult::NO_PRUNING_POSSIBLE;
	}

	auto column_stats = input.ChildStats(0);
	if (!column_stats || column_stats->GetStatsType() != StatisticsType::STRING_STATS) {
		return FilterPropagateResult::NO_PRUNING_POSSIBLE;
	}
	// If all rows are null, always false
	if (!column_stats->CanHaveNoNull()) {
		return FilterPropagateResult::FILTER_ALWAYS_FALSE;
	}
	// If the constant is null, always false
	auto &constant = children[1]->Cast<BoundConstantExpression>().GetValue();
	if (constant.IsNull()) {
		return FilterPropagateResult::FILTER_ALWAYS_FALSE;
	}
	// Handle empty prefix
	auto prefix = StringValue::Get(constant);
	if (prefix.empty()) {
		return column_stats->CanHaveNull() ? FilterPropagateResult::FILTER_TRUE_OR_NULL
		                                   : FilterPropagateResult::FILTER_ALWAYS_TRUE;
	}

	// Then check row group pruning with string stats min/max.
	if (StringStats::HasMaxStringLength(*column_stats) && StringStats::MaxStringLength(*column_stats) < prefix.size()) {
		return FilterPropagateResult::FILTER_ALWAYS_FALSE;
	}
	if (!StringStats::HasMinMax(*column_stats)) {
		return FilterPropagateResult::NO_PRUNING_POSSIBLE;
	}

	const auto min = StringStats::Min(*column_stats);
	const auto max = StringStats::Max(*column_stats);

	// prefix > max, always false
	if (StringStats::CompareStringStats(string_t(prefix.c_str(), NumericCast<uint32_t>(prefix.size())),
	                                    string_t(max.c_str(), NumericCast<uint32_t>(max.size())),
	                                    StringStats::GetMaxType(*column_stats)) > 0) {
		return FilterPropagateResult::FILTER_ALWAYS_FALSE;
	}

	// next(prefix) <= min, always false
	auto upper_bound = prefix;
	if (StringUtil::FindNextPrefix(upper_bound)) {
		const auto min_compare = StringStats::CompareStringStats(
		    string_t(upper_bound.c_str(), NumericCast<uint32_t>(upper_bound.size())),
		    string_t(min.c_str(), NumericCast<uint32_t>(min.size())), StringStats::GetMinType(*column_stats));
		if (min_compare < 0) {
			return FilterPropagateResult::FILTER_ALWAYS_FALSE;
		}
		if (min_compare == 0 && StringStats::GetMinType(*column_stats) == StringStatsType::EXACT_STATS) {
			return FilterPropagateResult::FILTER_ALWAYS_FALSE;
		}
	}
	// Cases where min and max both start with the prefix.
	if (min.size() >= prefix.size() && max.size() >= prefix.size() &&
	    memcmp(min.c_str(), prefix.c_str(), prefix.size()) == 0 &&
	    memcmp(max.c_str(), prefix.c_str(), prefix.size()) == 0) {
		// NULL values produce NULL rather than true, so they prevent an always-true result
		return column_stats->CanHaveNull() ? FilterPropagateResult::FILTER_TRUE_OR_NULL
		                                   : FilterPropagateResult::FILTER_ALWAYS_TRUE;
	}
	return FilterPropagateResult::NO_PRUNING_POSSIBLE;
}

} // namespace duckdb
