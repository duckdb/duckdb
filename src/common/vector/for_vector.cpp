#include "duckdb/common/vector/for_vector.hpp"

#include "duckdb/common/autovec.hpp"
#include "duckdb/common/vector/dictionary_vector.hpp"
#include "duckdb/common/limits.hpp"

#include <cstring>

namespace duckdb {

bool ForVector::CanProduce(Vector &vector, idx_t count) {
	auto &buffer_ref = vector.GetBufferRef();
	if (!buffer_ref || buffer_ref->GetBufferType() != VectorBufferType::STANDARD_BUFFER ||
	    buffer_ref->GetVectorType() != VectorType::FLAT_VECTOR || buffer_ref->Capacity() < count) {
		return false;
	}
	auto &payload = buffer_ref->Cast<StandardVectorBuffer>().for_payload;
	if (payload.cooldown) {
		payload.cooldown--;
		return false;
	}
	return true;
}

void ForVector::Create(Vector &vector, PhysicalType stored_type, uint64_t max, idx_t count) {
	auto &buffer = vector.BufferMutable().Cast<StandardVectorBuffer>();
	D_ASSERT(buffer.GetVectorType() == VectorType::FLAT_VECTOR && buffer.Capacity() >= count);
	D_ASSERT(GetTypeIdSize(stored_type) <= GetTypeIdSize(vector.GetType().InternalType()));
	auto &payload = buffer.for_payload;
	payload.stored_type = stored_type;
	payload.max = max;
	payload.count = count;
	buffer.SetVectorTypeOnly(VectorType::FOR_VECTOR);
}

bool ForVector::TryCast(Vector &source, Vector &result, idx_t count) {
	auto payload = &source;
	const SelectionVector *sel = nullptr;
	if (source.GetVectorType() == VectorType::DICTIONARY_VECTOR) {
		payload = &DictionaryVector::Child(source);
		sel = &DictionaryVector::SelVector(source);
	}
	if (!IsFor(*payload) || !source.GetType().IsIntegral() || !result.GetType().IsIntegral()) {
		return false;
	}
	const auto width = StoredWidth(*payload);
	const auto target_width = GetTypeIdSize(result.GetType().InternalType());
	// the payload is reinterpreted under the target type: it must be at most as wide, and hold the maximum
	const auto target_bits = target_width * 8 - (result.GetType().IsSigned() ? 1 : 0);
	const uint64_t target_max =
	    target_bits >= 64 ? NumericLimits<uint64_t>::Maximum() : (uint64_t(1) << target_bits) - 1;
	if (target_width > sizeof(uint64_t) || width > target_width || MaxStored(*payload) > target_max ||
	    !CanProduce(result, count)) {
		return false;
	}
	result.SetVectorType(VectorType::FLAT_VECTOR);
	const auto src = FlatVector::GetDataUnsafe(*payload);
	const auto dst = FlatVector::GetDataMutableUnsafe(result);
	const auto &validity = FlatVector::Validity(*payload);
	if (!sel) {
		memcpy(dst, src, count * width);
		FlatVector::SetValidity(result, validity);
	} else { // the selected rows, still narrow
		DispatchStored(StoredType(*payload), [&](auto s) {
			auto narrow_src = reinterpret_cast<const decltype(s) *>(src);
			auto narrow_dst = reinterpret_cast<decltype(s) *>(dst);
			for (idx_t i = 0; i < count; i++) {
				narrow_dst[i] = narrow_src[sel->get_index(i)];
			}
		});
		auto &result_validity = FlatVector::ValidityMutable(result);
		result_validity.Reset(count);
		if (validity.CanHaveNull()) {
			result_validity.CopySel(validity, *sel, 0, 0, count);
		}
	}
	FlatVector::SetSize(result, count);
	if (width < target_width) { // at the target width the payload is the data itself
		Create(result, StoredType(*payload), MaxStored(*payload), count);
	}
	return true;
}

bool ForVector::TryToUnifiedFormat(const Vector &vector, UnifiedVectorFormat &format) {
	const bool dictionary = vector.GetVectorType() == VectorType::DICTIONARY_VECTOR;
	auto &payload = dictionary ? DictionaryVector::Child(vector) : vector;
	if (!IsFor(payload)) {
		return false;
	}
	format.physical_type = StoredType(payload);
	format.owned_sel = SelectionVector();
	format.sel = dictionary ? &DictionaryVector::SelVector(vector) : FlatVector::IncrementalSelectionVector();
	format.data = FlatVector::GetDataUnsafe(payload);
	const auto &validity = FlatVector::Validity(payload);
	format.validity.Initialize(validity.GetData(), validity.Capacity());
	return true;
}

//! A constant above the maximum compares like the maximum plus one
bool ForVector::TryStoredConstant(const Vector &vector, uint64_t &value) {
	const auto max = MaxStored(vector);
	if (value <= max) {
		return true;
	}
	const auto bits = StoredWidth(vector) * 8;
	const uint64_t stored_max = bits == 64 ? NumericLimits<uint64_t>::Maximum() : (uint64_t(1) << bits) - 1;
	if (max >= stored_max) {
		return false;
	}
	value = max + 1;
	return true;
}

//===--------------------------------------------------------------------===//
// Widen
//===--------------------------------------------------------------------===//
//! Call fun(stored{}, target{}) for a stored width at most the target width
template <class FUNC>
static void DispatchWiden(PhysicalType stored, PhysicalType target, FUNC &&fun) {
	ForVector::DispatchStored(stored, [&](auto s) {
		ForVector::DispatchStored(target, [&](auto t) {
			if constexpr (sizeof(s) <= sizeof(t)) {
				fun(s, t);
			} else {
				D_ASSERT(false);
			}
		});
	});
}

void ForVector::WidenInPlace(data_ptr_t data, PhysicalType stored, PhysicalType target, idx_t count) {
	if (GetTypeIdSize(stored) == GetTypeIdSize(target)) {
		return;
	}
	DispatchWiden(stored, target, [&](auto s, auto t) {
		using SRC = decltype(s);
		using DST = decltype(t);
		RunAutoVecKernel([&](auto) DUCKDB_AUTOVEC_INLINE {
			auto src = reinterpret_cast<const SRC *>(data);
			auto dst = reinterpret_cast<DST *>(data);
			// each block is staged before it is written: the wide rows overwrite narrow rows at or past the block
			for (idx_t i = count; i > 0;) {
				const idx_t n = MinValue<idx_t>(i, 64);
				i -= n;
				SRC block[64];
				memcpy(block, src + i, n * sizeof(SRC));
				for (idx_t j = 0; j < n; j++) {
					dst[i + j] = static_cast<DST>(block[j]);
				}
			}
		});
	});
}

void ForVector::WidenInPlace(const LogicalType &type, StandardVectorBuffer &buffer) {
	auto &payload = buffer.for_payload;
	if (GetTypeIdSize(payload.stored_type) < GetTypeIdSize(type.InternalType())) {
		WidenInPlace(buffer.GetDataMutable(), payload.stored_type, type.InternalType(), payload.count);
		payload.cooldown = COOLDOWN; // a reader needed the wide form: the narrow decode did not pay for this column
	}
	payload.stored_type = PhysicalType::INVALID;
	buffer.SetVectorTypeOnly(VectorType::FLAT_VECTOR);
}

void ForVector::WidenGather(const_data_ptr_t source, PhysicalType stored, data_ptr_t target, PhysicalType target_type,
                            const SelectionVector &sel, idx_t count, idx_t sel_offset) {
	DispatchWiden(stored, target_type, [&](auto s, auto t) {
		auto src = reinterpret_cast<const decltype(s) *>(source);
		auto dst = reinterpret_cast<decltype(t) *>(target);
		for (idx_t i = 0; i < count; i++) {
			dst[i] = src[sel.get_index(sel_offset + i)];
		}
	});
}

} // namespace duckdb
