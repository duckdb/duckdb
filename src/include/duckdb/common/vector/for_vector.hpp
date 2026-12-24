//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/vector/for_vector.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/vector/flat_vector.hpp"

namespace duckdb {

//! A FOR vector is a flat vector whose first rows are stored at an unsigned width no wider than the logical type,
//! with a known maximum. Flatten() widens the payload in place, so code that does not know FOR stays correct; widening
//! sets a cooldown that keeps the producer from narrowing that column for a while.
struct ForVector {
	static constexpr uint16_t COOLDOWN = 64;

	static bool IsFor(const Vector &vector) {
		return vector.GetVectorType() == VectorType::FOR_VECTOR;
	}
	static const ForPayload &Payload(const Vector &vector) {
		D_ASSERT(IsFor(vector));
		return vector.Buffer().Cast<StandardVectorBuffer>().for_payload;
	}
	static PhysicalType StoredType(const Vector &vector) {
		return Payload(vector).stored_type;
	}
	static idx_t StoredWidth(const Vector &vector) {
		return GetTypeIdSize(StoredType(vector));
	}
	static uint64_t MaxStored(const Vector &vector) {
		return Payload(vector).max;
	}
	//! The unsigned type of a stored width in bytes
	static PhysicalType UnsignedType(idx_t width) {
		return width == 1   ? PhysicalType::UINT8
		       : width == 2 ? PhysicalType::UINT16
		       : width == 4 ? PhysicalType::UINT32
		                    : PhysicalType::UINT64;
	}
	//! Whether a producer may write count narrow rows into the vector's own buffer; counts down the cooldown
	DUCKDB_API static bool CanProduce(Vector &vector, idx_t count);
	//! Mark the first count rows, which the producer already wrote narrow, as the payload
	DUCKDB_API static void Create(Vector &vector, PhysicalType stored_type, uint64_t max, idx_t count);
	//! Drop the FOR flag without widening: the producer is about to overwrite the payload
	static void Discard(Vector &vector) {
		if (IsFor(vector)) {
			vector.BufferMutable().SetVectorTypeOnly(VectorType::FLAT_VECTOR);
		}
	}
	//! Copy a narrow payload under another integer type; true when the target type holds every stored value
	DUCKDB_API static bool TryCast(Vector &source, Vector &result, idx_t count);
	//! The narrow payload of a FOR vector or a dictionary over one as a unified format at the stored width
	DUCKDB_API static bool TryToUnifiedFormat(const Vector &vector, UnifiedVectorFormat &format);
	//! Clamp a non-negative comparison constant into the stored domain; false when no stored value stands in for it
	DUCKDB_API static bool TryStoredConstant(const Vector &vector, uint64_t &value);
	//! Widen the payload within its buffer, make the vector flat and set the cooldown
	DUCKDB_API static void WidenInPlace(const LogicalType &type, StandardVectorBuffer &buffer);
	//! Widen a narrow payload where it lies, back to front so the wider rows overwrite only rows already read
	DUCKDB_API static void WidenInPlace(data_ptr_t data, PhysicalType stored, PhysicalType target, idx_t count);
	//! Widen only the selected rows into a target of the logical width
	DUCKDB_API static void WidenGather(const_data_ptr_t source, PhysicalType stored, data_ptr_t target,
	                                   PhysicalType target_type, const SelectionVector &sel, idx_t count,
	                                   idx_t sel_offset = 0);
	//! Call fun with a zero of the unsigned type of the stored width (WIDE for 8 bytes)
	template <class WIDE = uint64_t, class FUNC>
	static auto DispatchStored(PhysicalType stored, FUNC &&fun) {
		switch (GetTypeIdSize(stored)) {
		case 1:
			return fun(uint8_t(0));
		case 2:
			return fun(uint16_t(0));
		case 4:
			return fun(uint32_t(0));
		default:
			return fun(WIDE(0));
		}
	}
};

} // namespace duckdb
