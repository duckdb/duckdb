#include "duckdb/storage/statistics/numeric_stats.hpp"

#include "duckdb/common/algorithm.hpp"
#include "duckdb/common/numeric_utils.hpp"
#include "duckdb/common/operator/comparison_operators.hpp"
#include "duckdb/common/operator/subtract.hpp"
#include "duckdb/common/serializer/deserializer.hpp"
#include "duckdb/common/serializer/serializer.hpp"
#include "duckdb/common/types/vector.hpp"
#include "duckdb/storage/statistics/base_statistics.hpp"
#include "duckdb/storage/statistics/stats_struct_fields.hpp"

#include <limits>

namespace duckdb {

namespace {

template <class T>
void InitializeEmptyFloatingPointStats(BaseStatistics &result) {
	NumericStats::SetMin(result, std::numeric_limits<T>::quiet_NaN());
	NumericStats::SetMax(result, NumericLimits<T>::Minimum());
}

} // namespace

BaseStatistics NumericStats::CreateUnknown(LogicalType type) {
	BaseStatistics result(std::move(type));
	result.InitializeUnknown();
	SetMin(result, Value(result.GetType()));
	SetMax(result, Value(result.GetType()));
	return result;
}

//! The type whose limits are used for the min/max of empty statistics
static LogicalType GetEmptyStatsLimitType(const LogicalType &type) {
	if (type.id() != LogicalTypeId::ENUM) {
		return type;
	}
	// the dictionary of an ENUM can be empty or have a single entry: use the limits of the index type instead, so
	// that the min is larger than the max until a value is added
	switch (type.InternalType()) {
	case PhysicalType::UINT8:
		return LogicalType::UTINYINT;
	case PhysicalType::UINT16:
		return LogicalType::USMALLINT;
	case PhysicalType::UINT32:
		return LogicalType::UINTEGER;
	default:
		throw InternalException("Invalid Internal Type for ENUMs");
	}
}

BaseStatistics NumericStats::CreateEmpty(LogicalType type) {
	BaseStatistics result(std::move(type));
	result.InitializeEmpty();
	switch (result.GetType().InternalType()) {
	case PhysicalType::FLOAT:
		InitializeEmptyFloatingPointStats<float>(result);
		break;
	case PhysicalType::DOUBLE:
		InitializeEmptyFloatingPointStats<double>(result);
		break;
	default: {
		auto limit_type = GetEmptyStatsLimitType(result.GetType());
		SetMin(result, Value::MaximumValue(limit_type));
		SetMax(result, Value::MinimumValue(limit_type));
		break;
	}
	}
	return result;
}

NumericStatsData &NumericStats::GetDataUnsafe(BaseStatistics &stats) {
	D_ASSERT(stats.GetStatsType() == StatisticsType::NUMERIC_STATS);
	return stats.stats_union.numeric_data;
}

const NumericStatsData &NumericStats::GetDataUnsafe(const BaseStatistics &stats) {
	D_ASSERT(stats.GetStatsType() == StatisticsType::NUMERIC_STATS);
	return stats.stats_union.numeric_data;
}

struct GetNumericValueUnion {
	template <class T>
	static T Operation(const NumericValueUnion &v);
};

template <>
bool GetNumericValueUnion::Operation(const NumericValueUnion &v) {
	return v.value_.boolean;
}

template <>
int8_t GetNumericValueUnion::Operation(const NumericValueUnion &v) {
	return v.value_.tinyint;
}

template <>
int16_t GetNumericValueUnion::Operation(const NumericValueUnion &v) {
	return v.value_.smallint;
}

template <>
int32_t GetNumericValueUnion::Operation(const NumericValueUnion &v) {
	return v.value_.integer;
}

template <>
int64_t GetNumericValueUnion::Operation(const NumericValueUnion &v) {
	return v.value_.bigint;
}

template <>
hugeint_t GetNumericValueUnion::Operation(const NumericValueUnion &v) {
	return v.value_.hugeint;
}

template <>
uhugeint_t GetNumericValueUnion::Operation(const NumericValueUnion &v) {
	return v.value_.uhugeint;
}

template <>
uint8_t GetNumericValueUnion::Operation(const NumericValueUnion &v) {
	return v.value_.utinyint;
}

template <>
uint16_t GetNumericValueUnion::Operation(const NumericValueUnion &v) {
	return v.value_.usmallint;
}

template <>
uint32_t GetNumericValueUnion::Operation(const NumericValueUnion &v) {
	return v.value_.uinteger;
}

template <>
uint64_t GetNumericValueUnion::Operation(const NumericValueUnion &v) {
	return v.value_.ubigint;
}

template <>
float GetNumericValueUnion::Operation(const NumericValueUnion &v) {
	return v.value_.float_;
}

template <>
double GetNumericValueUnion::Operation(const NumericValueUnion &v) {
	return v.value_.double_;
}

template <>
interval_t GetNumericValueUnion::Operation(const NumericValueUnion &v) {
	return v.value_.interval;
}

template <class T>
T NumericStats::GetMinUnsafe(const BaseStatistics &stats) {
	return GetNumericValueUnion::Operation<T>(NumericStats::GetDataUnsafe(stats).min);
}

template <class T>
T NumericStats::GetMaxUnsafe(const BaseStatistics &stats) {
	return GetNumericValueUnion::Operation<T>(NumericStats::GetDataUnsafe(stats).max);
}

template <class T>
struct NumericTypeTag {
	using type = T;
};

template <class FN>
static auto DispatchNumericType(PhysicalType type, FN &&fn) {
	switch (type) {
	case PhysicalType::BOOL:
		return fn(NumericTypeTag<bool>());
	case PhysicalType::INT8:
		return fn(NumericTypeTag<int8_t>());
	case PhysicalType::INT16:
		return fn(NumericTypeTag<int16_t>());
	case PhysicalType::INT32:
		return fn(NumericTypeTag<int32_t>());
	case PhysicalType::INT64:
		return fn(NumericTypeTag<int64_t>());
	case PhysicalType::UINT8:
		return fn(NumericTypeTag<uint8_t>());
	case PhysicalType::UINT16:
		return fn(NumericTypeTag<uint16_t>());
	case PhysicalType::UINT32:
		return fn(NumericTypeTag<uint32_t>());
	case PhysicalType::UINT64:
		return fn(NumericTypeTag<uint64_t>());
	case PhysicalType::INT128:
		return fn(NumericTypeTag<hugeint_t>());
	case PhysicalType::UINT128:
		return fn(NumericTypeTag<uhugeint_t>());
	case PhysicalType::FLOAT:
		return fn(NumericTypeTag<float>());
	case PhysicalType::DOUBLE:
		return fn(NumericTypeTag<double>());
	case PhysicalType::INTERVAL:
		return fn(NumericTypeTag<interval_t>());
	default:
		throw InternalException("Unsupported type for NumericStats");
	}
}

template <class T>
static void MergeTemplated(BaseStatistics &stats, const BaseStatistics &other, NumericStatsData &data,
                           const NumericStatsData &other_data) {
	if (data.has_min && data.has_max &&
	    GreaterThan::Operation(NumericStats::GetMinUnsafe<T>(stats), NumericStats::GetMaxUnsafe<T>(stats))) {
		data.has_min = other_data.has_min;
		if (other_data.has_min) {
			data.min.GetReferenceUnsafe<T>() = NumericStats::GetMinUnsafe<T>(other);
		}
		data.has_max = other_data.has_max;
		if (other_data.has_max) {
			data.max.GetReferenceUnsafe<T>() = NumericStats::GetMaxUnsafe<T>(other);
		}
		return;
	}
	if (other_data.has_min && data.has_min) {
		const auto other_min = NumericStats::GetMinUnsafe<T>(other);
		const auto cur_min = NumericStats::GetMinUnsafe<T>(stats);
		if (LessThan::Operation(other_min, cur_min)) {
			data.min.GetReferenceUnsafe<T>() = other_min;
		} else if constexpr (std::is_floating_point_v<T>) {
			if (other_min == T(0) && cur_min == T(0) && std::signbit(other_min)) {
				data.min.GetReferenceUnsafe<T>() = other_min;
			}
		}
	} else {
		data.has_min = false;
	}
	if (other_data.has_max && data.has_max) {
		const auto other_max = NumericStats::GetMaxUnsafe<T>(other);
		const auto cur_max = NumericStats::GetMaxUnsafe<T>(stats);
		if (GreaterThan::Operation(other_max, cur_max)) {
			data.max.GetReferenceUnsafe<T>() = other_max;
		} else if constexpr (std::is_floating_point_v<T>) {
			if (other_max == T(0) && cur_max == T(0) && !std::signbit(other_max)) {
				data.max.GetReferenceUnsafe<T>() = other_max;
			}
		}
	} else {
		data.has_max = false;
	}
}

void NumericStats::Merge(BaseStatistics &stats, const BaseStatistics &other) {
	if (other.GetType().id() == LogicalTypeId::VALIDITY) {
		return;
	}
	D_ASSERT(stats.GetType() == other.GetType());
	auto &data = NumericStats::GetDataUnsafe(stats);
	auto &other_data = NumericStats::GetDataUnsafe(other);
	if (!data.has_min && !data.has_max) {
		return;
	}
	if (!other_data.has_min && !other_data.has_max) {
		data.has_min = false;
		data.has_max = false;
		return;
	}
	DispatchNumericType(stats.GetType().InternalType(), [&]([[maybe_unused]] auto tag) {
		using T = typename decltype(tag)::type;
		MergeTemplated<T>(stats, other, data, other_data);
	});
}

template <class T>
bool ConstantExactRange(T min, T max, T constant) {
	return Equals::Operation(constant, min) && Equals::Operation(constant, max);
}

template <class T>
bool ConstantValueInRange(T min, T max, T constant) {
	return !(LessThan::Operation(constant, min) || GreaterThan::Operation(constant, max));
}

template <class T>
FilterPropagateResult CheckZonemapTemplated(const BaseStatistics &stats, ExpressionType comparison_type, T min_value,
                                            T max_value, T constant) {
	switch (comparison_type) {
	case ExpressionType::COMPARE_EQUAL:
	case ExpressionType::COMPARE_NOT_DISTINCT_FROM:
		if (ConstantExactRange(min_value, max_value, constant)) {
			return FilterPropagateResult::FILTER_ALWAYS_TRUE;
		}
		if (ConstantValueInRange(min_value, max_value, constant)) {
			return FilterPropagateResult::NO_PRUNING_POSSIBLE;
		}
		return FilterPropagateResult::FILTER_ALWAYS_FALSE;
	case ExpressionType::COMPARE_NOTEQUAL:
	case ExpressionType::COMPARE_DISTINCT_FROM:
		if (!ConstantValueInRange(min_value, max_value, constant)) {
			return FilterPropagateResult::FILTER_ALWAYS_TRUE;
		} else if (ConstantExactRange(min_value, max_value, constant)) {
			// corner case of a cluster with one numeric equal to the target constant
			return FilterPropagateResult::FILTER_ALWAYS_FALSE;
		}
		return FilterPropagateResult::NO_PRUNING_POSSIBLE;
	case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
		// GreaterThanEquals::Operation(X, C)
		// this can be true only if max(X) >= C
		// if min(X) >= C, then this is always true
		if (GreaterThanEquals::Operation(min_value, constant)) {
			return FilterPropagateResult::FILTER_ALWAYS_TRUE;
		} else if (GreaterThanEquals::Operation(max_value, constant)) {
			return FilterPropagateResult::NO_PRUNING_POSSIBLE;
		} else {
			return FilterPropagateResult::FILTER_ALWAYS_FALSE;
		}
	case ExpressionType::COMPARE_GREATERTHAN:
		// GreaterThan::Operation(X, C)
		// this can be true only if max(X) > C
		// if min(X) > C, then this is always true
		if (GreaterThan::Operation(min_value, constant)) {
			return FilterPropagateResult::FILTER_ALWAYS_TRUE;
		} else if (GreaterThan::Operation(max_value, constant)) {
			return FilterPropagateResult::NO_PRUNING_POSSIBLE;
		} else {
			return FilterPropagateResult::FILTER_ALWAYS_FALSE;
		}
	case ExpressionType::COMPARE_LESSTHANOREQUALTO:
		// LessThanEquals::Operation(X, C)
		// this can be true only if min(X) <= C
		// if max(X) <= C, then this is always true
		if (LessThanEquals::Operation(max_value, constant)) {
			return FilterPropagateResult::FILTER_ALWAYS_TRUE;
		} else if (LessThanEquals::Operation(min_value, constant)) {
			return FilterPropagateResult::NO_PRUNING_POSSIBLE;
		} else {
			return FilterPropagateResult::FILTER_ALWAYS_FALSE;
		}
	case ExpressionType::COMPARE_LESSTHAN:
		// LessThan::Operation(X, C)
		// this can be true only if min(X) < C
		// if max(X) < C, then this is always true
		if (LessThan::Operation(max_value, constant)) {
			return FilterPropagateResult::FILTER_ALWAYS_TRUE;
		} else if (LessThan::Operation(min_value, constant)) {
			return FilterPropagateResult::NO_PRUNING_POSSIBLE;
		} else {
			return FilterPropagateResult::FILTER_ALWAYS_FALSE;
		}
	default:
		InternalException::Throw("Expression type in zonemap check not implemented");
	}
}

template <class T>
FilterPropagateResult CheckZonemapTemplated(const BaseStatistics &stats, ExpressionType comparison_type,
                                            array_ptr<const Value> constants) {
	T min_value = NumericStats::GetMinUnsafe<T>(stats);
	T max_value = NumericStats::GetMaxUnsafe<T>(stats);
	for (auto &constant_value : constants) {
		D_ASSERT(constant_value.type() == stats.GetType());
		D_ASSERT(!constant_value.IsNull());
		T constant = constant_value.GetValueUnsafe<T>();
		auto prune_result = CheckZonemapTemplated(stats, comparison_type, min_value, max_value, constant);
		if (prune_result == FilterPropagateResult::NO_PRUNING_POSSIBLE) {
			return FilterPropagateResult::NO_PRUNING_POSSIBLE;
		} else if (prune_result == FilterPropagateResult::FILTER_ALWAYS_TRUE) {
			return FilterPropagateResult::FILTER_ALWAYS_TRUE;
		}
	}
	return FilterPropagateResult::FILTER_ALWAYS_FALSE;
}

FilterPropagateResult NumericStats::CheckZonemap(const BaseStatistics &stats, ExpressionType comparison_type,
                                                 array_ptr<const Value> constants) {
	if (!NumericStats::HasMinMax(stats)) {
		return FilterPropagateResult::NO_PRUNING_POSSIBLE;
	}
	D_ASSERT(stats.CanHaveNoNull());
	return DispatchNumericType(stats.GetType().InternalType(), [&]([[maybe_unused]] auto tag) {
		using T = typename decltype(tag)::type;
		return CheckZonemapTemplated<T>(stats, comparison_type, constants);
	});
}

template <class T>
static FilterPropagateResult PropagateComparisonTemplated(const BaseStatistics &lstats, const BaseStatistics &rstats,
                                                          ExpressionType comparison, bool has_null) {
	const auto lmin = NumericStats::GetMinUnsafe<T>(lstats);
	const auto lmax = NumericStats::GetMaxUnsafe<T>(lstats);
	const auto rmin = NumericStats::GetMinUnsafe<T>(rstats);
	const auto rmax = NumericStats::GetMaxUnsafe<T>(rstats);
	if (!LessThanEquals::Operation(lmin, lmax) || !LessThanEquals::Operation(rmin, rmax)) {
		return FilterPropagateResult::NO_PRUNING_POSSIBLE;
	}
	const auto always_true =
	    has_null ? FilterPropagateResult::FILTER_TRUE_OR_NULL : FilterPropagateResult::FILTER_ALWAYS_TRUE;
	const auto always_false =
	    has_null ? FilterPropagateResult::FILTER_FALSE_OR_NULL : FilterPropagateResult::FILTER_ALWAYS_FALSE;
	switch (comparison) {
	case ExpressionType::COMPARE_EQUAL:
		if (GreaterThan::Operation(lmin, rmax) || GreaterThan::Operation(rmin, lmax)) {
			return always_false;
		}
		return FilterPropagateResult::NO_PRUNING_POSSIBLE;
	case ExpressionType::COMPARE_NOTEQUAL:
		if (Equals::Operation(lmin, lmax) && Equals::Operation(rmin, rmax) && Equals::Operation(lmin, rmin)) {
			return always_false;
		}
		if (GreaterThan::Operation(lmin, rmax) || GreaterThan::Operation(rmin, lmax)) {
			return always_true;
		}
		return FilterPropagateResult::NO_PRUNING_POSSIBLE;
	case ExpressionType::COMPARE_GREATERTHAN:
		if (GreaterThan::Operation(lmin, rmax)) {
			return always_true;
		}
		if (GreaterThanEquals::Operation(rmin, lmax)) {
			return always_false;
		}
		return FilterPropagateResult::NO_PRUNING_POSSIBLE;
	case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
		if (GreaterThanEquals::Operation(lmin, rmax)) {
			return always_true;
		}
		if (GreaterThan::Operation(rmin, lmax)) {
			return always_false;
		}
		return FilterPropagateResult::NO_PRUNING_POSSIBLE;
	case ExpressionType::COMPARE_LESSTHAN:
		if (LessThan::Operation(lmax, rmin)) {
			return always_true;
		}
		if (GreaterThanEquals::Operation(lmin, rmax)) {
			return always_false;
		}
		return FilterPropagateResult::NO_PRUNING_POSSIBLE;
	case ExpressionType::COMPARE_LESSTHANOREQUALTO:
		if (LessThanEquals::Operation(lmax, rmin)) {
			return always_true;
		}
		if (GreaterThan::Operation(lmin, rmax)) {
			return always_false;
		}
		return FilterPropagateResult::NO_PRUNING_POSSIBLE;
	default:
		return FilterPropagateResult::NO_PRUNING_POSSIBLE;
	}
}

FilterPropagateResult NumericStats::PropagateComparison(const BaseStatistics &lstats, const BaseStatistics &rstats,
                                                        ExpressionType comparison, bool has_null) {
	D_ASSERT(lstats.GetType() == rstats.GetType());
	auto &ldata = NumericStats::GetDataUnsafe(lstats);
	auto &rdata = NumericStats::GetDataUnsafe(rstats);
	if (!ldata.has_min || !ldata.has_max || !rdata.has_min || !rdata.has_max) {
		return FilterPropagateResult::NO_PRUNING_POSSIBLE;
	}
	return DispatchNumericType(lstats.GetType().InternalType(), [&]([[maybe_unused]] auto tag) {
		using T = typename decltype(tag)::type;
		return PropagateComparisonTemplated<T>(lstats, rstats, comparison, has_null);
	});
}

bool NumericStats::ConstantsCoverRange(const BaseStatistics &stats, array_ptr<const Value> constants) {
	auto &type = stats.GetType();
	// values are compared as hugeint_t, which cannot hold large UINT128 values
	if (!type.IsIntegral() || type.InternalType() == PhysicalType::UINT128 || !NumericStats::HasMinMax(stats)) {
		return false;
	}
	auto min_value = NumericStats::Min(stats).GetValue<hugeint_t>();
	auto max_value = NumericStats::Max(stats).GetValue<hugeint_t>();
	// covering [min, max] requires at least max - min + 1 constants
	hugeint_t range;
	if (!TrySubtractOperator::Operation(max_value, min_value, range) ||
	    range >= NumericCast<int64_t>(constants.size())) {
		return false;
	}
	vector<hugeint_t> values;
	for (auto &constant_value : constants) {
		if (constant_value.type() != type) {
			return false;
		}
		auto constant = constant_value.GetValue<hugeint_t>();
		if (constant >= min_value && constant <= max_value) {
			values.push_back(constant);
		}
	}
	std::sort(values.begin(), values.end());
	if (values.empty() || values.front() != min_value || values.back() != max_value) {
		return false;
	}
	for (idx_t i = 1; i < values.size(); i++) {
		if (values[i - 1] != values[i] && values[i - 1] + 1 != values[i]) {
			return false;
		}
	}
	return true;
}

template <class T>
static bool BoundsAreConstant(const BaseStatistics &stats) {
	const auto min = NumericStats::GetMinUnsafe<T>(stats);
	const auto max = NumericStats::GetMaxUnsafe<T>(stats);
	if (GreaterThan::Operation(max, min)) {
		return false;
	}
	if constexpr (std::is_floating_point_v<T>) {
		if (Value::IsNan(max)) {
			// all NaN values compare equal, so the bounds cannot tell NaN values with a different sign or payload apart
			// (the min of empty statistics is NaN as well, so only the max shows that a NaN value was added)
			return false;
		}
		// -0.0 == 0.0, so a zero range is only constant if both bounds have the same sign
		return min != T(0) || std::signbit(min) == std::signbit(max);
	}
	return true;
}

bool NumericStats::IsConstant(const BaseStatistics &stats) {
	if (!NumericStats::HasMin(stats) || !NumericStats::HasMax(stats)) {
		return false;
	}
	return DispatchNumericType(stats.GetType().InternalType(), [&]([[maybe_unused]] auto tag) {
		using T = typename decltype(tag)::type;
		return BoundsAreConstant<T>(stats);
	});
}

void SetNumericValueInternal(const Value &input, const LogicalType &type, NumericValueUnion &val, bool &has_val) {
	if (input.IsNull()) {
		has_val = false;
		return;
	}
	if (input.type().InternalType() != type.InternalType()) {
		throw InternalException("SetMin or SetMax called with Value that does not match statistics' column value");
	}
	has_val = true;
	switch (type.InternalType()) {
	case PhysicalType::BOOL:
		val.value_.boolean = BooleanValue::Get(input);
		break;
	case PhysicalType::INT8:
		val.value_.tinyint = TinyIntValue::Get(input);
		break;
	case PhysicalType::INT16:
		val.value_.smallint = SmallIntValue::Get(input);
		break;
	case PhysicalType::INT32:
		val.value_.integer = IntegerValue::Get(input);
		break;
	case PhysicalType::INT64:
		val.value_.bigint = BigIntValue::Get(input);
		break;
	case PhysicalType::UINT8:
		val.value_.utinyint = UTinyIntValue::Get(input);
		break;
	case PhysicalType::UINT16:
		val.value_.usmallint = USmallIntValue::Get(input);
		break;
	case PhysicalType::UINT32:
		val.value_.uinteger = UIntegerValue::Get(input);
		break;
	case PhysicalType::UINT64:
		val.value_.ubigint = UBigIntValue::Get(input);
		break;
	case PhysicalType::INT128:
		val.value_.hugeint = HugeIntValue::Get(input);
		break;
	case PhysicalType::UINT128:
		val.value_.uhugeint = UhugeIntValue::Get(input);
		break;
	case PhysicalType::FLOAT:
		val.value_.float_ = FloatValue::Get(input);
		break;
	case PhysicalType::DOUBLE:
		val.value_.double_ = DoubleValue::Get(input);
		break;
	case PhysicalType::INTERVAL:
		val.value_.interval = IntervalValue::Get(input);
		break;
	default:
		throw InternalException("Unsupported type for NumericStatistics::SetValueInternal");
	}
}

void NumericStats::SetMin(BaseStatistics &stats, const Value &new_min) {
	auto &data = NumericStats::GetDataUnsafe(stats);
	SetNumericValueInternal(new_min, stats.GetType(), data.min, data.has_min);
}

void NumericStats::SetMax(BaseStatistics &stats, const Value &new_max) {
	auto &data = NumericStats::GetDataUnsafe(stats);
	SetNumericValueInternal(new_max, stats.GetType(), data.max, data.has_max);
}

template <class T>
static void FromConstantsTemplated(BaseStatistics &stats, const vector<Value> &constants) {
	T min {};
	T max {};
	bool has_valid = false;
	for (auto &constant : constants) {
		if (constant.IsNull()) {
			stats.SetHasNullFast();
			continue;
		}
		const auto value = constant.GetValueUnsafe<T>();
		if (!has_valid) {
			min = value;
			max = value;
			has_valid = true;
		} else {
			NumericStats::UpdateValue(value, min, max);
		}
	}
	if (has_valid) {
		stats.SetHasNoNullFast();
	}
	if (stats.CanHaveNull()) {
		// a NULL constant leaves the bounds unknown, as merging its statistics does
		NumericStats::SetMin(stats, Value());
		NumericStats::SetMax(stats, Value());
	} else if (has_valid) {
		NumericStats::SetMin(stats, min);
		NumericStats::SetMax(stats, max);
	}
}

void NumericStats::FromConstants(BaseStatistics &stats, const vector<Value> &constants) {
	switch (stats.GetType().InternalType()) {
	case PhysicalType::BOOL:
		return FromConstantsTemplated<bool>(stats, constants);
	case PhysicalType::INT8:
		return FromConstantsTemplated<int8_t>(stats, constants);
	case PhysicalType::INT16:
		return FromConstantsTemplated<int16_t>(stats, constants);
	case PhysicalType::INT32:
		return FromConstantsTemplated<int32_t>(stats, constants);
	case PhysicalType::INT64:
		return FromConstantsTemplated<int64_t>(stats, constants);
	case PhysicalType::UINT8:
		return FromConstantsTemplated<uint8_t>(stats, constants);
	case PhysicalType::UINT16:
		return FromConstantsTemplated<uint16_t>(stats, constants);
	case PhysicalType::UINT32:
		return FromConstantsTemplated<uint32_t>(stats, constants);
	case PhysicalType::UINT64:
		return FromConstantsTemplated<uint64_t>(stats, constants);
	case PhysicalType::INT128:
		return FromConstantsTemplated<hugeint_t>(stats, constants);
	case PhysicalType::UINT128:
		return FromConstantsTemplated<uhugeint_t>(stats, constants);
	case PhysicalType::FLOAT:
		return FromConstantsTemplated<float>(stats, constants);
	case PhysicalType::DOUBLE:
		return FromConstantsTemplated<double>(stats, constants);
	case PhysicalType::INTERVAL:
		return FromConstantsTemplated<interval_t>(stats, constants);
	default:
		throw InternalException("Unsupported type for NumericStats::FromConstants");
	}
}

Value NumericValueUnionToValueInternal(const LogicalType &type, const NumericValueUnion &val) {
	switch (type.InternalType()) {
	case PhysicalType::BOOL:
		return Value::BOOLEAN(val.value_.boolean);
	case PhysicalType::INT8:
		return Value::TINYINT(val.value_.tinyint);
	case PhysicalType::INT16:
		return Value::SMALLINT(val.value_.smallint);
	case PhysicalType::INT32:
		return Value::INTEGER(val.value_.integer);
	case PhysicalType::INT64:
		return Value::BIGINT(val.value_.bigint);
	case PhysicalType::UINT8:
		return Value::UTINYINT(val.value_.utinyint);
	case PhysicalType::UINT16:
		return Value::USMALLINT(val.value_.usmallint);
	case PhysicalType::UINT32:
		return Value::UINTEGER(val.value_.uinteger);
	case PhysicalType::UINT64:
		return Value::UBIGINT(val.value_.ubigint);
	case PhysicalType::INT128:
		return Value::HUGEINT(val.value_.hugeint);
	case PhysicalType::UINT128:
		return Value::UHUGEINT(val.value_.uhugeint);
	case PhysicalType::FLOAT:
		return Value::FLOAT(val.value_.float_);
	case PhysicalType::DOUBLE:
		return Value::DOUBLE(val.value_.double_);
	case PhysicalType::INTERVAL:
		return Value::INTERVAL(val.value_.interval);
	default:
		throw InternalException("Unsupported type for NumericValueUnionToValue");
	}
}

Value NumericValueUnionToValue(const LogicalType &type, const NumericValueUnion &val) {
	return NumericValueUnionToValueInternal(type, val).WithType(type);
}

bool NumericStats::HasMinMax(const BaseStatistics &stats) {
	if (!NumericStats::HasMin(stats) || !NumericStats::HasMax(stats)) {
		return false;
	}
	return DispatchNumericType(stats.GetType().InternalType(), [&]([[maybe_unused]] auto tag) {
		using T = typename decltype(tag)::type;
		return LessThanEquals::Operation(NumericStats::GetMinUnsafe<T>(stats), NumericStats::GetMaxUnsafe<T>(stats));
	});
}

bool NumericStats::HasMin(const BaseStatistics &stats) {
	if (stats.GetType().id() == LogicalTypeId::SQLNULL) {
		return false;
	}
	return NumericStats::GetDataUnsafe(stats).has_min;
}

bool NumericStats::HasMax(const BaseStatistics &stats) {
	if (stats.GetType().id() == LogicalTypeId::SQLNULL) {
		return false;
	}
	return NumericStats::GetDataUnsafe(stats).has_max;
}

Value NumericStats::Min(const BaseStatistics &stats) {
	if (!NumericStats::HasMin(stats)) {
		throw InternalException("Min() called on statistics that does not have min");
	}
	return NumericValueUnionToValue(stats.GetType(), NumericStats::GetDataUnsafe(stats).min);
}

Value NumericStats::Max(const BaseStatistics &stats) {
	if (!NumericStats::HasMax(stats)) {
		throw InternalException("Max() called on statistics that does not have max");
	}
	return NumericValueUnionToValue(stats.GetType(), NumericStats::GetDataUnsafe(stats).max);
}

Value NumericStats::MinOrNull(const BaseStatistics &stats) {
	if (!NumericStats::HasMin(stats)) {
		return Value(stats.GetType());
	}
	return NumericStats::Min(stats);
}

Value NumericStats::MaxOrNull(const BaseStatistics &stats) {
	if (!NumericStats::HasMax(stats)) {
		return Value(stats.GetType());
	}
	return NumericStats::Max(stats);
}

static void SerializeNumericStatsValue(const LogicalType &type, NumericValueUnion val, bool has_value,
                                       Serializer &serializer) {
	serializer.WriteProperty(100, "has_value", has_value);
	if (!has_value) {
		return;
	}
	switch (type.InternalType()) {
	case PhysicalType::BOOL:
		serializer.WriteProperty(101, "value", val.value_.boolean);
		break;
	case PhysicalType::INT8:
		serializer.WriteProperty(101, "value", val.value_.tinyint);
		break;
	case PhysicalType::INT16:
		serializer.WriteProperty(101, "value", val.value_.smallint);
		break;
	case PhysicalType::INT32:
		serializer.WriteProperty(101, "value", val.value_.integer);
		break;
	case PhysicalType::INT64:
		serializer.WriteProperty(101, "value", val.value_.bigint);
		break;
	case PhysicalType::UINT8:
		serializer.WriteProperty(101, "value", val.value_.utinyint);
		break;
	case PhysicalType::UINT16:
		serializer.WriteProperty(101, "value", val.value_.usmallint);
		break;
	case PhysicalType::UINT32:
		serializer.WriteProperty(101, "value", val.value_.uinteger);
		break;
	case PhysicalType::UINT64:
		serializer.WriteProperty(101, "value", val.value_.ubigint);
		break;
	case PhysicalType::INT128:
		serializer.WriteProperty(101, "value", val.value_.hugeint);
		break;
	case PhysicalType::UINT128:
		serializer.WriteProperty(101, "value", val.value_.uhugeint);
		break;
	case PhysicalType::FLOAT:
		serializer.WriteProperty(101, "value", val.value_.float_);
		break;
	case PhysicalType::DOUBLE:
		serializer.WriteProperty(101, "value", val.value_.double_);
		break;
	case PhysicalType::INTERVAL:
		serializer.WriteProperty(101, "value", val.value_.interval);
		break;
	default:
		throw InternalException("Unsupported type for serializing numeric statistics");
	}
}

static void DeserializeNumericStatsValue(const LogicalType &type, NumericValueUnion &result, bool &has_stats,
                                         Deserializer &deserializer) {
	auto has_value = deserializer.ReadProperty<bool>(100, "has_value");
	if (!has_value) {
		has_stats = false;
		return;
	}
	has_stats = true;
	switch (type.InternalType()) {
	case PhysicalType::BOOL:
		result.value_.boolean = deserializer.ReadProperty<bool>(101, "value");
		break;
	case PhysicalType::INT8:
		result.value_.tinyint = deserializer.ReadProperty<int8_t>(101, "value");
		break;
	case PhysicalType::INT16:
		result.value_.smallint = deserializer.ReadProperty<int16_t>(101, "value");
		break;
	case PhysicalType::INT32:
		result.value_.integer = deserializer.ReadProperty<int32_t>(101, "value");
		break;
	case PhysicalType::INT64:
		result.value_.bigint = deserializer.ReadProperty<int64_t>(101, "value");
		break;
	case PhysicalType::UINT8:
		result.value_.utinyint = deserializer.ReadProperty<uint8_t>(101, "value");
		break;
	case PhysicalType::UINT16:
		result.value_.usmallint = deserializer.ReadProperty<uint16_t>(101, "value");
		break;
	case PhysicalType::UINT32:
		result.value_.uinteger = deserializer.ReadProperty<uint32_t>(101, "value");
		break;
	case PhysicalType::UINT64:
		result.value_.ubigint = deserializer.ReadProperty<uint64_t>(101, "value");
		break;
	case PhysicalType::INT128:
		result.value_.hugeint = deserializer.ReadProperty<hugeint_t>(101, "value");
		break;
	case PhysicalType::UINT128:
		result.value_.uhugeint = deserializer.ReadProperty<uhugeint_t>(101, "value");
		break;
	case PhysicalType::FLOAT:
		result.value_.float_ = deserializer.ReadProperty<float>(101, "value");
		break;
	case PhysicalType::DOUBLE:
		result.value_.double_ = deserializer.ReadProperty<double>(101, "value");
		break;
	case PhysicalType::INTERVAL:
		result.value_.interval = deserializer.ReadProperty<interval_t>(101, "value");
		break;
	default:
		throw InternalException("Unsupported type for serializing numeric statistics");
	}
}

void NumericStats::Serialize(const BaseStatistics &stats, Serializer &serializer) {
	auto &numeric_stats = NumericStats::GetDataUnsafe(stats);
	// INTERVAL stats are only serialized in V2.0.0 and later.
	if (stats.GetType().id() == LogicalTypeId::INTERVAL && !serializer.ShouldSerialize(StorageVersion::V2_0_0)) {
		return;
	}
	serializer.WriteObject(200, "min", [&](Serializer &object) {
		SerializeNumericStatsValue(stats.GetType(), numeric_stats.min, numeric_stats.has_min, object);
	});
	serializer.WriteObject(201, "max", [&](Serializer &object) {
		SerializeNumericStatsValue(stats.GetType(), numeric_stats.max, numeric_stats.has_max, object);
	});
}

void NumericStats::Deserialize(Deserializer &deserializer, BaseStatistics &result) {
	auto &numeric_stats = NumericStats::GetDataUnsafe(result);
	if (!deserializer.CanDeserializeProperty(200, "min")) {
		return;
	}
	deserializer.ReadObject(200, "min", [&](Deserializer &object) {
		DeserializeNumericStatsValue(result.GetType(), numeric_stats.min, numeric_stats.has_min, object);
	});
	deserializer.ReadObject(201, "max", [&](Deserializer &object) {
		DeserializeNumericStatsValue(result.GetType(), numeric_stats.max, numeric_stats.has_max, object);
	});
}

child_list_t<Value> NumericStats::ToStruct(const BaseStatistics &stats) {
	child_list_t<Value> result;
	if (NumericStats::HasMinMax(stats)) {
		result.emplace_back("min", NumericStats::MinOrNull(stats));
		result.emplace_back("max", NumericStats::MaxOrNull(stats));
	}
	return result;
}

void NumericStats::SetFromStruct(BaseStatistics &stats, StatsStructFields &fields) {
	Value bound;
	if (fields.TryGet("min", stats.GetType(), bound)) {
		SetMin(stats, bound);
	}
	if (fields.TryGet("max", stats.GetType(), bound)) {
		SetMax(stats, bound);
	}
}

[[noreturn]] static void ThrowStatisticsMismatch(const char *message, const BaseStatistics &stats,
                                                 const Vector &vector) {
	throw InternalException("%s\nStatistics: %s\nVector: %s", message, stats.ToString(), vector.ToString());
}

template <class T>
void NumericStats::TemplatedVerify(const BaseStatistics &stats, const Vector &vector, const SelectionVector &sel,
                                   idx_t count) {
	auto entries = vector.Values<T>();
	auto min_value = NumericStats::MinOrNull(stats);
	auto max_value = NumericStats::MaxOrNull(stats);
	for (idx_t i = 0; i < count; i++) {
		auto idx = sel.get_index(i);
		auto entry = entries[idx];
		if (!entry.IsValid()) {
			continue;
		}
		if (!min_value.IsNull() &&
		    LessThan::Operation(entry.GetValue(), min_value.GetValueUnsafe<T>())) { // LCOV_EXCL_START
			ThrowStatisticsMismatch("Statistics mismatch: value is smaller than min.", stats, vector);
		} // LCOV_EXCL_STOP
		if (!max_value.IsNull() && GreaterThan::Operation(entry.GetValue(), max_value.GetValueUnsafe<T>())) {
			ThrowStatisticsMismatch("Statistics mismatch: value is bigger than max.", stats, vector);
		}
	}
}

void NumericStats::Verify(const BaseStatistics &stats, const Vector &vector, const SelectionVector &sel, idx_t count) {
	auto &type = stats.GetType();
	switch (type.InternalType()) {
	case PhysicalType::BOOL:
		break;
	case PhysicalType::INT8:
		TemplatedVerify<int8_t>(stats, vector, sel, count);
		break;
	case PhysicalType::INT16:
		TemplatedVerify<int16_t>(stats, vector, sel, count);
		break;
	case PhysicalType::INT32:
		TemplatedVerify<int32_t>(stats, vector, sel, count);
		break;
	case PhysicalType::INT64:
		TemplatedVerify<int64_t>(stats, vector, sel, count);
		break;
	case PhysicalType::UINT8:
		TemplatedVerify<uint8_t>(stats, vector, sel, count);
		break;
	case PhysicalType::UINT16:
		TemplatedVerify<uint16_t>(stats, vector, sel, count);
		break;
	case PhysicalType::UINT32:
		TemplatedVerify<uint32_t>(stats, vector, sel, count);
		break;
	case PhysicalType::UINT64:
		TemplatedVerify<uint64_t>(stats, vector, sel, count);
		break;
	case PhysicalType::INT128:
		TemplatedVerify<hugeint_t>(stats, vector, sel, count);
		break;
	case PhysicalType::UINT128:
		TemplatedVerify<uhugeint_t>(stats, vector, sel, count);
		break;
	case PhysicalType::FLOAT:
		TemplatedVerify<float>(stats, vector, sel, count);
		break;
	case PhysicalType::DOUBLE:
		TemplatedVerify<double>(stats, vector, sel, count);
		break;
	case PhysicalType::INTERVAL:
		TemplatedVerify<interval_t>(stats, vector, sel, count);
		break;
	default:
		throw InternalException("Unsupported type %s for numeric statistics verify", type.ToString());
	}
}

template uint32_t NumericStats::GetMinUnsafe(const BaseStatistics &stats);
template uint32_t NumericStats::GetMaxUnsafe(const BaseStatistics &stats);
} // namespace duckdb
