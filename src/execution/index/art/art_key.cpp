#include "duckdb/execution/index/art/art_key.hpp"
#include "duckdb/common/types/geometry.hpp"

namespace duckdb {

//===--------------------------------------------------------------------===//
// ARTKey
//===--------------------------------------------------------------------===//

ARTKey::ARTKey() : len(0), data(nullptr) {
}

ARTKey::ARTKey(const data_ptr_t data, idx_t len) : len(len), data(data) {
}

ARTKey::ARTKey(ArenaAllocator &allocator, idx_t len) : len(len) {
	data = allocator.Allocate(len);
}

template <class ALLOCATE>
static ARTKey EncodeStringKey(ALLOCATE &&allocate, string_t value) {
	auto string_data = const_data_ptr_cast(value.GetData());
	auto string_len = value.GetSize();

	// We escape \00 and \01.
	idx_t escape_count = 0;
	for (idx_t i = 0; i < string_len; i++) {
		if (string_data[i] <= 1) {
			escape_count++;
		}
	}

	idx_t key_len = string_len + escape_count + 1;
	auto key_data = allocate(key_len);

	// Copy over the data and add escapes.
	idx_t pos = 0;
	for (idx_t i = 0; i < string_len; i++) {
		if (string_data[i] <= 1) {
			// Add escape.
			key_data[pos++] = '\01';
		}
		key_data[pos++] = string_data[i];
	}

	// End with a null-terminator.
	key_data[pos] = '\0';
	return ARTKey(key_data, key_len);
}

template <>
ARTKey ARTKey::CreateARTKey(ArenaAllocator &allocator, string_t value) {
	return EncodeStringKey([&](idx_t len) { return allocator.Allocate(len); }, value);
}

template <>
ARTKey ARTKey::CreateARTKey(ArenaAllocator &allocator, const char *value) {
	return ARTKey::CreateARTKey(allocator, string_t(value, UnsafeNumericCast<uint32_t>(strlen(value))));
}

template <>
void ARTKey::CreateARTKey(ArenaAllocator &allocator, ARTKey &key, string_t value) {
	key = ARTKey::CreateARTKey<string_t>(allocator, value);
}

template <>
void ARTKey::CreateARTKey(ArenaAllocator &allocator, ARTKey &key, const char *value) {
	ARTKey::CreateARTKey(allocator, key, string_t(value, UnsafeNumericCast<uint32_t>(strlen(value))));
}

template <class T, class ALLOCATE>
static ARTKey EncodeFixedSizeKey(ALLOCATE &&allocate, const Value &value) {
	auto key_data = allocate(sizeof(T));
	Radix::EncodeData<T>(key_data, value.GetValueUnsafe<T>());
	return ARTKey(key_data, sizeof(T));
}

template <class ALLOCATE>
static ARTKey EncodeValueKey(ALLOCATE &&allocate, const Value &value, StorageVersion storage_version) {
	D_ASSERT(!value.IsNull());
	const auto &type = value.type();
	if (type.id() == LogicalTypeId::GEOMETRY &&
	    (storage_version == StorageVersion::INVALID || (storage_version < StorageVersion::V1_5_0))) {
		// Convert to old-style geometry for older storage versions.
		string buffer;
		Geometry::ToSpatialGeometry(value.GetValueUnsafe<string_t>(), buffer);
		return EncodeStringKey(allocate, string_t(buffer));
	}

	switch (type.InternalType()) {
	case PhysicalType::BOOL:
		return EncodeFixedSizeKey<bool>(allocate, value);
	case PhysicalType::INT8:
		return EncodeFixedSizeKey<int8_t>(allocate, value);
	case PhysicalType::INT16:
		return EncodeFixedSizeKey<int16_t>(allocate, value);
	case PhysicalType::INT32:
		return EncodeFixedSizeKey<int32_t>(allocate, value);
	case PhysicalType::INT64:
		return EncodeFixedSizeKey<int64_t>(allocate, value);
	case PhysicalType::UINT8:
		return EncodeFixedSizeKey<uint8_t>(allocate, value);
	case PhysicalType::UINT16:
		return EncodeFixedSizeKey<uint16_t>(allocate, value);
	case PhysicalType::UINT32:
		return EncodeFixedSizeKey<uint32_t>(allocate, value);
	case PhysicalType::UINT64:
		return EncodeFixedSizeKey<uint64_t>(allocate, value);
	case PhysicalType::INT128:
		return EncodeFixedSizeKey<hugeint_t>(allocate, value);
	case PhysicalType::UINT128:
		return EncodeFixedSizeKey<uhugeint_t>(allocate, value);
	case PhysicalType::FLOAT:
		return EncodeFixedSizeKey<float>(allocate, value);
	case PhysicalType::DOUBLE:
		return EncodeFixedSizeKey<double>(allocate, value);
	case PhysicalType::VARCHAR:
		return EncodeStringKey(allocate, value.GetValueUnsafe<string_t>());
	default:
		throw InternalException("Invalid type for the ART key.");
	}
}

ARTKey ARTKey::CreateKey(ArenaAllocator &allocator, const Value &value, StorageVersion storage_version) {
	return EncodeValueKey([&](idx_t len) { return allocator.Allocate(len); }, value, storage_version);
}

bool ARTKey::operator>(const ARTKey &key) const {
	for (idx_t i = 0; i < MinValue(len, key.len); i++) {
		if (data[i] > key.data[i]) {
			return true;
		} else if (data[i] < key.data[i]) {
			return false;
		}
	}
	return len > key.len;
}

bool ARTKey::operator>=(const ARTKey &key) const {
	for (idx_t i = 0; i < MinValue(len, key.len); i++) {
		if (data[i] > key.data[i]) {
			return true;
		} else if (data[i] < key.data[i]) {
			return false;
		}
	}
	return len >= key.len;
}

bool ARTKey::operator==(const ARTKey &key) const {
	if (len != key.len) {
		return false;
	}
	for (idx_t i = 0; i < len; i++) {
		if (data[i] != key.data[i]) {
			return false;
		}
	}
	return true;
}

void ARTKey::Concat(ArenaAllocator &allocator, const ARTKey &other) {
	auto compound_data = allocator.Allocate(len + other.len);
	memcpy(compound_data, data, len);
	memcpy(compound_data + len, other.data, other.len);
	len += other.len;
	data = compound_data;
}

row_t ARTKey::GetRowId() const {
	D_ASSERT(len == sizeof(row_t));
	return Radix::DecodeData<row_t>(data);
}

idx_t ARTKey::GetMismatchPos(const ARTKey &other, const idx_t start) const {
	D_ASSERT(len <= other.len);
	D_ASSERT(start <= len);
	for (idx_t i = start; i < other.len; i++) {
		if (data[i] != other.data[i]) {
			return i;
		}
	}
	throw FatalException("Corrupted ART index - likely the same row id was inserted twice into the same ART");
}

//===--------------------------------------------------------------------===//
// OwnedARTKey
//===--------------------------------------------------------------------===//

OwnedARTKey::OwnedARTKey(Allocator &allocator, const Value &value, StorageVersion storage_version) {
	Append(allocator, value, storage_version);
}

data_ptr_t OwnedARTKey::Reserve(Allocator &allocator, idx_t append_len) {
	const auto old_len = key.len;
	const auto new_len = old_len + append_len;
	if (!heap_data.IsSet()) {
		if (new_len <= INLINE_CAPACITY) {
			key.data = inline_data;
			key.len = new_len;
			return inline_data + old_len;
		}
		const auto new_capacity = old_len == 0 ? new_len : MaxValue<idx_t>(new_len, INLINE_CAPACITY * 2);
		auto new_heap = allocator.Allocate(new_capacity);
		if (old_len > 0) {
			memcpy(new_heap.get(), inline_data, old_len);
		}
		heap_data = std::move(new_heap);
	} else if (new_len > heap_data.GetSize()) {
		const auto new_capacity = MaxValue<idx_t>(new_len, heap_data.GetSize() * 2);
		auto new_heap = allocator.Allocate(new_capacity);
		memcpy(new_heap.get(), heap_data.get(), old_len);
		heap_data = std::move(new_heap);
	}
	key.data = heap_data.get();
	key.len = new_len;
	return heap_data.get() + old_len;
}

void OwnedARTKey::Append(Allocator &allocator, const Value &value, StorageVersion storage_version) {
	EncodeValueKey([&](idx_t append_len) { return Reserve(allocator, append_len); }, value, storage_version);
}

void OwnedARTKey::Append(Allocator &allocator, const ARTKey &other) {
	if (other.Empty()) {
		return;
	}
	D_ASSERT(other.data != key.data);
	auto dst = Reserve(allocator, other.len);
	memcpy(dst, other.data, other.len);
}

} // namespace duckdb
