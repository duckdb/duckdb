#include "duckdb/common/numeric_utils.hpp"
#include "duckdb/function/cast/default_casts.hpp"
#include "duckdb/function/cast/vector_cast_helpers.hpp"
#include "duckdb/function/cast/cast_function_set.hpp"

namespace duckdb {

template <class SRC_TYPE, class RES_TYPE>
static bool EnumEnumCast(Vector &source, Vector &result, idx_t count, CastParameters &parameters) {
	auto &enum_dictionary = EnumType::GetValuesInsertOrder(source.GetType());
	auto dictionary_data = FlatVector::GetData<string_t>(enum_dictionary);
	auto res_enum_type = result.GetType();

	VectorTryCastData vector_cast_data(result, parameters);
	UnaryExecutor::Execute<SRC_TYPE, RES_TYPE>(source, result, count, [&](SRC_TYPE value) -> optional<RES_TYPE> {
		auto key = EnumType::GetPos(res_enum_type, dictionary_data[value]);
		if (key == -1) {
			HandleCastError::AssignError(
			    CastExceptionText<string_t>(dictionary_data[value], source.GetType(), res_enum_type),
			    vector_cast_data.parameters);
			vector_cast_data.all_converted = false;
			return nullopt;
		} else {
			return UnsafeNumericCast<RES_TYPE>(key);
		}
	});
	return vector_cast_data.all_converted;
}

template <class SRC_TYPE>
static BoundCastInfo EnumEnumCastSwitch(BindCastInput &input, const LogicalType &source, const LogicalType &target) {
	switch (target.InternalType()) {
	case PhysicalType::UINT8:
		return EnumEnumCast<SRC_TYPE, uint8_t>;
	case PhysicalType::UINT16:
		return EnumEnumCast<SRC_TYPE, uint16_t>;
	case PhysicalType::UINT32:
		return EnumEnumCast<SRC_TYPE, uint32_t>;
	default:
		throw InternalException("ENUM can only have unsigned integers (except UINT64) as physical types");
	}
}

template <class SRC>
static bool EnumToVarcharCast(Vector &source, Vector &result, idx_t count, CastParameters &parameters) {
	auto &enum_dictionary = EnumType::GetValuesInsertOrder(source.GetType());
	auto dictionary_data = FlatVector::GetData<string_t>(enum_dictionary);

	UnaryExecutor::Execute<SRC, string_t>(source, result, count,
	                                      [&](SRC enum_idx) { return dictionary_data[enum_idx]; });
	return true;
}

//! ENUM -> ANY casts cast to VARCHAR, and then from VARCHAR to the target
static constexpr idx_t ENUM_TO_VARCHAR_CAST = 0;
static constexpr idx_t VARCHAR_TO_TARGET_CAST = 1;

static bool EnumToAnyCast(Vector &source, Vector &result, idx_t count, CastParameters &parameters) {
	Vector varchar_cast(LogicalType::VARCHAR, count);
	if (!parameters.CastChild(ENUM_TO_VARCHAR_CAST, source, varchar_cast, count)) {
		return false;
	}
	return parameters.CastChild(VARCHAR_TO_TARGET_CAST, varchar_cast, result, count);
}

BoundCastInfo DefaultCasts::EnumCastSwitch(BindCastInput &input, const LogicalType &source, const LogicalType &target) {
	auto enum_physical_type = source.InternalType();

	if (target.id() == LogicalTypeId::ENUM) {
		// This means they are both ENUMs, but of different types.
		switch (enum_physical_type) {
		case PhysicalType::UINT8:
			return EnumEnumCastSwitch<uint8_t>(input, source, target);
		case PhysicalType::UINT16:
			return EnumEnumCastSwitch<uint16_t>(input, source, target);
		case PhysicalType::UINT32:
			return EnumEnumCastSwitch<uint32_t>(input, source, target);
		default:
			throw InternalException("ENUM can only have unsigned integers (except UINT64) as physical types");
		}
	}
	if (target == LogicalType::VARCHAR) {
		switch (enum_physical_type) {
		case PhysicalType::UINT8:
			return EnumToVarcharCast<uint8_t>;
		case PhysicalType::UINT16:
			return EnumToVarcharCast<uint16_t>;
		case PhysicalType::UINT32:
			return EnumToVarcharCast<uint32_t>;
		default:
			throw InternalException("ENUM can only have unsigned integers (except UINT64) as physical types");
		}
	}
	// Otherwise, fall back to ANY cast
	BoundCastInfo result(EnumToAnyCast);
	result.AddChildCast(input.GetCastFunction(source, LogicalType::VARCHAR));
	result.AddChildCast(input.GetCastFunction(LogicalType::VARCHAR, target));
	return result;
}

} // namespace duckdb
