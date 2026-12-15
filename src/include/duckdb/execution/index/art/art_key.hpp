//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/execution/index/art/art_key.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/allocator.hpp"
#include "duckdb/common/common.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/radix.hpp"
#include "duckdb/common/types/string_type.hpp"
#include "duckdb/common/types/value.hpp"
#include "duckdb/storage/arena_allocator.hpp"
#include "duckdb/storage/storage_info.hpp"

namespace duckdb {

class ARTKey {
public:
	ARTKey();
	ARTKey(data_ptr_t data, idx_t len);
	ARTKey(ArenaAllocator &allocator, idx_t len);

	idx_t len;
	data_ptr_t data;

public:
	template <class T>
	static inline ARTKey CreateARTKey(ArenaAllocator &allocator, T value) {
		auto data = ARTKey::CreateData<T>(allocator, value);
		return ARTKey(data, sizeof(value));
	}

	template <class T>
	static inline void CreateARTKey(ArenaAllocator &allocator, ARTKey &key, T value) {
		key.data = ARTKey::CreateData<T>(allocator, value);
		key.len = sizeof(value);
	}

	template <class T>
	static inline void CreateARTKey(ArenaAllocator &allocator, ARTKey &key, Value value) {
		key.data = ARTKey::CreateData<T>(allocator, value.GetValueUnsafe<T>());
		key.len = sizeof(value);
	}

	static inline ARTKey CreateARTKeyFromBytes(ArenaAllocator &allocator, const_data_ptr_t data, idx_t len) {
		auto new_data = allocator.Allocate(len);
		memcpy(new_data, data, len);
		return ARTKey(new_data, len);
	}

	static ARTKey CreateKey(ArenaAllocator &allocator, const Value &value, StorageVersion storage_version);

public:
	data_t &operator[](idx_t i) {
		return data[i];
	}
	const data_t &operator[](idx_t i) const {
		return data[i];
	}
	bool operator>(const ARTKey &key) const;
	bool operator>=(const ARTKey &key) const;
	bool operator==(const ARTKey &key) const;

	inline bool ByteMatches(const ARTKey &other, idx_t depth) const {
		return data[depth] == other[depth];
	}
	inline bool Empty() const {
		return len == 0;
	}

	void Concat(ArenaAllocator &allocator, const ARTKey &other);
	row_t GetRowId() const;
	idx_t GetMismatchPos(const ARTKey &other, const idx_t start) const;

private:
	template <class T>
	static inline data_ptr_t CreateData(ArenaAllocator &allocator, T value) {
		auto data = allocator.Allocate(sizeof(value));
		Radix::EncodeData<T>(data, value);
		return data;
	}
};

template <>
ARTKey ARTKey::CreateARTKey(ArenaAllocator &allocator, string_t value);
template <>
ARTKey ARTKey::CreateARTKey(ArenaAllocator &allocator, const char *value);
template <>
void ARTKey::CreateARTKey(ArenaAllocator &allocator, ARTKey &key, string_t value);

//! Owns storage for a single ARTKey, keeping small keys inline and spilling larger keys to the heap.
class OwnedARTKey {
public:
	static constexpr idx_t INLINE_CAPACITY = 64;

	OwnedARTKey() = default;
	OwnedARTKey(Allocator &allocator, const Value &value, StorageVersion storage_version);
	OwnedARTKey(const OwnedARTKey &) = delete;
	OwnedARTKey &operator=(const OwnedARTKey &) = delete;
	OwnedARTKey(OwnedARTKey &&) = delete;
	OwnedARTKey &operator=(OwnedARTKey &&) = delete;

public:
	const ARTKey &GetKey() const {
		return key;
	}
	void Append(Allocator &allocator, const Value &value, StorageVersion storage_version);
	void Append(Allocator &allocator, const ARTKey &other);

private:
	data_ptr_t Reserve(Allocator &allocator, idx_t append_len);

private:
	data_t inline_data[INLINE_CAPACITY];
	AllocatedData heap_data;
	ARTKey key;
};

} // namespace duckdb
