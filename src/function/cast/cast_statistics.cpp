#include "duckdb/function/cast/cast_statistics.hpp"
#include "duckdb/function/cast/bound_cast_data.hpp"

#include "duckdb/storage/statistics/base_statistics.hpp"
#include "duckdb/storage/statistics/array_stats.hpp"
#include "duckdb/storage/statistics/list_stats.hpp"
#include "duckdb/storage/statistics/numeric_range_stats.hpp"
#include "duckdb/storage/statistics/numeric_stats.hpp"
#include "duckdb/common/types/numeric_type.hpp"
#include "duckdb/storage/statistics/struct_stats.hpp"
#include "duckdb/storage/statistics/variant_stats.hpp"

namespace duckdb {

static bool IsPlainTimestamp(const LogicalTypeId id) {
	switch (id) {
	case LogicalTypeId::TIMESTAMP:
	case LogicalTypeId::TIMESTAMP_SEC:
	case LogicalTypeId::TIMESTAMP_MS:
	case LogicalTypeId::TIMESTAMP_NS:
		return true;
	default:
		return false;
	}
}

static bool IsTzTimestamp(const LogicalTypeId id) {
	return id == LogicalTypeId::TIMESTAMP_TZ || id == LogicalTypeId::TIMESTAMP_TZ_NS;
}

static bool HasInfinities(const LogicalType &type) {
	return type.id() == LogicalTypeId::DATE || IsPlainTimestamp(type.id()) || IsTzTimestamp(type.id());
}

//! Date and timestamp casts are discontinuous at -infinity, which sorts above the smallest finite value
static bool WidenByInfinities(const BaseStatistics &input, const LogicalType &target, Value &min, Value &max) {
	auto &source = input.GetType();
	if (!HasInfinities(source)) {
		return true;
	}
	if (max < min) {
		std::swap(min, max);
	}
	auto source_min = NumericStats::Min(input);
	auto source_max = NumericStats::Max(input);
	for (auto &infinity : {Value::NegativeInfinity(source), Value::Infinity(source)}) {
		if (infinity < source_min || infinity > source_max) {
			continue;
		}
		auto cast_infinity = infinity.DefaultTryCastAs(target);
		if (!cast_infinity) {
			return false;
		}
		NumericStats::UpdateValue(*cast_infinity, min, max);
	}
	return true;
}

//! The statistics of numeric values: the fixed-size types and the bignum_t tier of decimals
static bool IsNumericStats(const BaseStatistics &stats) {
	return stats.GetStatsType() == StatisticsType::NUMERIC_STATS ||
	       stats.GetStatsType() == StatisticsType::BIGNUM_STATS;
}

static bool HasNumericMinMax(const BaseStatistics &stats) {
	if (stats.GetStatsType() == StatisticsType::BIGNUM_STATS) {
		return BignumStats::HasMinMax(stats);
	}
	return NumericStats::HasMinMax(stats);
}

static Value NumericMin(const BaseStatistics &stats) {
	return stats.GetStatsType() == StatisticsType::BIGNUM_STATS ? BignumStats::Min(stats) : NumericStats::Min(stats);
}

static Value NumericMax(const BaseStatistics &stats) {
	return stats.GetStatsType() == StatisticsType::BIGNUM_STATS ? BignumStats::Max(stats) : NumericStats::Max(stats);
}

static void SetNumericMinMax(BaseStatistics &stats, const Value &min, const Value &max) {
	if (stats.GetStatsType() == StatisticsType::BIGNUM_STATS) {
		BignumStats::SetMin(stats, min);
		BignumStats::SetMax(stats, max);
	} else {
		NumericStats::SetMin(stats, min);
		NumericStats::SetMax(stats, max);
	}
}

static unique_ptr<BaseStatistics> StatisticsOperationsNumericNumericCast(const BaseStatistics &input,
                                                                         const LogicalType &target) {
	// Bail out if the stats are not numeric
	if (!IsNumericStats(input)) {
		return nullptr;
	}
	if (!input.CanHaveNoNull()) {
		auto result = BaseStatistics::CreateEmpty(target);
		result.CopyBase(input);
		return result.ToUnique();
	}
	if (!HasNumericMinMax(input)) {
		return nullptr;
	}
	auto min = NumericMin(input).DefaultTryCastAs(target);
	auto max = NumericMax(input).DefaultTryCastAs(target);
	if (!min || !max || !WidenByInfinities(input, target, *min, *max)) {
		// overflow in cast: bailout
		return nullptr;
	}
	auto result = BaseStatistics::CreateEmpty(target);
	result.CopyBase(input);
	SetNumericMinMax(result, *min, *max);
	return result.ToUnique();
}

bool CastStatistics::CanPropagate(const LogicalType &source, const LogicalType &target) {
	if (source == target) {
		return true;
	}
	if (source.id() == LogicalTypeId::ENUM || target.id() == LogicalTypeId::ENUM) {
		return false;
	}
	// we can only propagate numeric -> numeric
	if (BaseStatistics::GetStatsType(source) == StatisticsType::BIGNUM_STATS) {
		// the bignum_t tier of decimals casts to the numeric types
		return target.IsNumeric();
	}
	if (BaseStatistics::GetStatsType(target) == StatisticsType::BIGNUM_STATS) {
		return source.IsNumeric();
	}
	switch (source.InternalType()) {
	case PhysicalType::INT8:
	case PhysicalType::INT16:
	case PhysicalType::INT32:
	case PhysicalType::INT64:
	case PhysicalType::INT128:
	case PhysicalType::UINT8:
	case PhysicalType::UINT16:
	case PhysicalType::UINT32:
	case PhysicalType::UINT64:
	case PhysicalType::UINT128:
	case PhysicalType::FLOAT:
	case PhysicalType::DOUBLE:
		break;
	default:
		return false;
	}
	switch (target.InternalType()) {
	case PhysicalType::INT8:
	case PhysicalType::INT16:
	case PhysicalType::INT32:
	case PhysicalType::INT64:
	case PhysicalType::INT128:
	case PhysicalType::UINT8:
	case PhysicalType::UINT16:
	case PhysicalType::UINT32:
	case PhysicalType::UINT64:
	case PhysicalType::UINT128:
	case PhysicalType::FLOAT:
	case PhysicalType::DOUBLE:
		break;
	default:
		return false;
	}
	// for time/timestamps/dates - there are various limitations on what we can propagate
	//	Downcasting timestamps to times is not a truncation operation
	switch (target.id()) {
	case LogicalTypeId::TIME:
	case LogicalTypeId::TIME_NS: {
		switch (source.id()) {
		case LogicalTypeId::TIMESTAMP:
		case LogicalTypeId::TIMESTAMP_SEC:
		case LogicalTypeId::TIMESTAMP_MS:
		case LogicalTypeId::TIMESTAMP_NS:
		case LogicalTypeId::TIMESTAMP_TZ:
		case LogicalTypeId::TIMESTAMP_TZ_NS:
			return false;
		default:
			break;
		}
		break;
	}
	case LogicalTypeId::TIMESTAMP:
	case LogicalTypeId::TIMESTAMP_SEC:
	case LogicalTypeId::TIMESTAMP_MS:
	case LogicalTypeId::TIMESTAMP_NS: {
		if (IsTzTimestamp(source.id())) {
			return false;
		}
		break;
	}
	case LogicalTypeId::TIMESTAMP_TZ:
	case LogicalTypeId::TIMESTAMP_TZ_NS: {
		if (IsPlainTimestamp(source.id())) {
			return false;
		}
		break;
	}
	case LogicalTypeId::TIME_TZ: {
		// Casts to TIMETZ from TIME or TIMESTAMPTZ are session-TimeZone dependent
		// (the ICU extension overrides them at execution time) but Value::DefaultTryCastAs
		// uses the static, UTC-only operator, so propagated min/max would diverge from
		// runtime values. See issue #22235.
		// The time of day of every timestamp wraps at midnight, as for TIME and TIME_NS above
		switch (source.id()) {
		case LogicalTypeId::TIME:
		case LogicalTypeId::TIMESTAMP:
		case LogicalTypeId::TIMESTAMP_SEC:
		case LogicalTypeId::TIMESTAMP_MS:
		case LogicalTypeId::TIMESTAMP_NS:
		case LogicalTypeId::TIMESTAMP_TZ:
		case LogicalTypeId::TIMESTAMP_TZ_NS:
			return false;
		default:
			break;
		}
		break;
	}
	default:
		break;
	}
	// we can propagate!
	return true;
}

static unique_ptr<BaseStatistics> StatisticsPropagateVariant(const BaseStatistics &input, const LogicalType &target) {
	if (target.IsNested() || target.id() == LogicalTypeId::VARIANT) {
		// only try this for non-nested
		return nullptr;
	}
	if (input.GetStatsType() != StatisticsType::VARIANT_STATS) {
		// e.g. the unknown statistics of a prepared statement parameter
		return nullptr;
	}
	if (!VariantStats::IsShredded(input)) {
		// not shredded
		return nullptr;
	}
	auto structured_type = VariantStats::GetShreddedStructuredType(input);
	auto &shredded_stats = VariantStats::GetShreddedStats(input);
	if (!VariantShreddedStats::IsFullyShredded(shredded_stats)) {
		// this field might be partially shredded - skip stats propagation
		return nullptr;
	}
	// extract the typed stats
	auto &typed_stats = VariantStats::GetTypedStats(shredded_stats);
	unique_ptr<BaseStatistics> result;
	if (structured_type == target) {
		// type matches - return stats directly
		result = typed_stats.ToUnique();
	} else {
		// typed stats don't match - try to cast
		result = CastStatistics::TryPropagate(typed_stats, structured_type, target);
	}
	if (result && input.CanHaveNull()) {
		result->SetHasNull();
	}
	return result;
}

static unique_ptr<BaseStatistics> StatisticsPropagateArrayToList(const BaseStatistics &input, const LogicalType &source,
                                                                 const LogicalType &target) {
	D_ASSERT(source.id() == LogicalTypeId::ARRAY);
	D_ASSERT(target.id() == LogicalTypeId::LIST);

	auto &source_child_type = ArrayType::GetChildType(source);
	auto &target_child_type = ListType::GetChildType(target);
	if (source_child_type != target_child_type || input.GetStatsType() != StatisticsType::ARRAY_STATS) {
		return nullptr;
	}

	auto result = ListStats::CreateEmpty(target);
	result.CopyBase(input);
	auto array_size = ArrayType::GetSize(source);
	ListStats::SetLengthBounds(result, array_size, array_size);
	ListStats::GetChildStats(result).Copy(ArrayStats::GetChildStats(input));
	return result.ToUnique();
}

//! NUMERIC values of a known exact range cast to an exact type: the range as statistics of that type when it holds
//! every value, so that the cast of a column compares against constants in zonemaps
static unique_ptr<BaseStatistics> StatisticsPropagateNumericToExact(const BaseStatistics &input,
                                                                    const LogicalType &target) {
	if (!NumericType::IsExact(target) || !TypeIsConstantSize(target.InternalType())) {
		return nullptr;
	}
	auto range = NumericRangeStats::TryGet(input);
	if (!range) {
		return nullptr;
	}
	auto result = range->ToTyped(target);
	if (result.GetStatsType() != StatisticsType::NUMERIC_STATS || !NumericStats::HasMinMax(result)) {
		// the values do not all fit the target: the cast rounds or fails, nothing is known about the result
		return nullptr;
	}
	result.CopyValidity(input);
	return result.ToUnique();
}

//! Exact values cast to NUMERIC: canonical statistics with the exact range of the values
static unique_ptr<BaseStatistics> StatisticsPropagateExactToNumeric(const BaseStatistics &input) {
	NumericRange range;
	if (!range.TryUpdate(input)) {
		return nullptr;
	}
	auto result = range.ToCanonical();
	result.CopyValidity(input);
	return result.ToUnique();
}

static unique_ptr<BaseStatistics> StatisticsPropagateListToList(const BaseStatistics &input, const LogicalType &source,
                                                                const LogicalType &target) {
	D_ASSERT(source.id() == LogicalTypeId::LIST && target.id() == LogicalTypeId::LIST);
	if (input.GetStatsType() != StatisticsType::LIST_STATS) {
		return nullptr;
	}
	if (source == target) {
		return input.Copy().ToUnique();
	}
	// casting the elements keeps the length of the lists
	auto result = ListStats::CreateUnknown(target);
	result.CopyValidity(input);
	ListStats::SetLengthData(result, ListStats::GetLengthData(input));
	auto child_stats = CastStatistics::TryPropagate(ListStats::GetChildStats(input), ListType::GetChildType(source),
	                                                ListType::GetChildType(target));
	if (child_stats) {
		ListStats::SetChildStats(result, std::move(child_stats));
	}
	return result.ToUnique();
}

unique_ptr<BaseStatistics> CastStatistics::TryPropagate(const BaseStatistics &stats, const LogicalType &source,
                                                        const LogicalType &target) {
	if (source.id() == LogicalTypeId::NUMERIC) {
		return StatisticsPropagateNumericToExact(stats, target);
	}
	if (target.id() == LogicalTypeId::NUMERIC && NumericType::IsExact(source) &&
	    stats.GetStatsType() == StatisticsType::NUMERIC_STATS) {
		return StatisticsPropagateExactToNumeric(stats);
	}
	if (source.id() == LogicalTypeId::VARIANT) {
		return StatisticsPropagateVariant(stats, target);
	}
	if (target.id() == LogicalTypeId::VARIANT) {
		// the cast shreds every value into a single bucket - mirror the (possibly nested) source as typed stats
		return VariantStats::StatisticsPropagateToVariant(source, stats);
	}
	if (source.id() == target.id() &&
	    (source.id() == LogicalTypeId::GEOMETRY || source.id() == LogicalTypeId::GEOGRAPHY)) {
		// Changing the CRS annotation preserves the coordinates. Nested casts
		// need the statistics to carry the destination field's logical type.
		auto result = GeometryStats::CreateEmpty(target);
		result.CopyBase(stats);
		GeometryStats::GetDataUnsafe(result) = GeometryStats::GetDataUnsafe(stats);
		return result.ToUnique();
	}
	if (source.id() == LogicalTypeId::ARRAY && target.id() == LogicalTypeId::LIST) {
		return StatisticsPropagateArrayToList(stats, source, target);
	}
	if (source.id() == LogicalTypeId::LIST && target.id() == LogicalTypeId::LIST) {
		return StatisticsPropagateListToList(stats, source, target);
	}
	if (!CanPropagate(source, target)) {
		return nullptr;
	}
	return StatisticsOperationsNumericNumericCast(stats, target);
}

unique_ptr<BaseStatistics> CastStatistics::Propagate(CastStatisticsInput &input) {
	return TryPropagate(input.child_stats, input.source_type, input.target_type);
}

unique_ptr<BaseStatistics> CastStatistics::PropagateListToList(CastStatisticsInput &input) {
	auto &list_stats = input.child_stats;
	if (list_stats.GetStatsType() != StatisticsType::LIST_STATS) {
		return nullptr;
	}
	// casting the elements keeps the length of the lists
	auto result = ListStats::CreateUnknown(input.target_type);
	result.CopyValidity(list_stats);
	ListStats::SetLengthData(result, ListStats::GetLengthData(list_stats));
	auto element_stats =
	    input.PropagateChild(ListBoundCastData::ELEMENT_CAST, ListType::GetChildType(input.source_type),
	                         ListType::GetChildType(input.target_type), ListStats::GetChildStats(list_stats));
	if (element_stats) {
		ListStats::SetChildStats(result, std::move(element_stats));
	}
	return result.ToUnique();
}

unique_ptr<BaseStatistics> CastStatistics::PropagateArrayToArray(CastStatisticsInput &input) {
	auto &array_stats = input.child_stats;
	if (array_stats.GetStatsType() != StatisticsType::ARRAY_STATS ||
	    ArrayType::GetSize(input.source_type) != ArrayType::GetSize(input.target_type)) {
		// arrays of different sizes cannot be cast - every row fails
		return nullptr;
	}
	auto result = ArrayStats::CreateUnknown(input.target_type);
	result.CopyValidity(array_stats);
	auto element_stats =
	    input.PropagateChild(ArrayBoundCastData::ELEMENT_CAST, ArrayType::GetChildType(input.source_type),
	                         ArrayType::GetChildType(input.target_type), ArrayStats::GetChildStats(array_stats));
	if (element_stats) {
		ArrayStats::SetChildStats(result, std::move(element_stats));
	}
	return result.ToUnique();
}

unique_ptr<BaseStatistics> CastStatistics::PropagateStructToStruct(CastStatisticsInput &input) {
	auto &struct_stats = input.child_stats;
	if (struct_stats.GetStatsType() != StatisticsType::STRUCT_STATS) {
		return nullptr;
	}
	// the cast keeps the validity of the rows, and casts the matched fields - the other target fields are NULL
	auto result = StructStats::CreateUnknown(input.target_type);
	result.CopyValidity(struct_stats);
	auto &cast_data = input.cast.GetCastData()->Cast<StructBoundCastData>();
	for (idx_t i = 0; i < input.cast.ChildCastCount(); i++) {
		auto source_idx = cast_data.source_indexes[i];
		auto target_idx = cast_data.target_indexes[i];
		auto field_stats = input.PropagateChild(i, StructType::GetChildType(input.source_type, source_idx),
		                                        StructType::GetChildType(input.target_type, target_idx),
		                                        StructStats::GetChildStats(struct_stats, source_idx));
		if (field_stats) {
			StructStats::SetChildStats(result, target_idx, std::move(field_stats));
		}
	}
	return result.ToUnique();
}

} // namespace duckdb
