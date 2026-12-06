//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/vector/shared_child_prefix.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/common.hpp"
#include "duckdb/common/shared_ptr.hpp"

namespace duckdb {
class BufferManager;
class SharedChildStorage;

//! The first 'Count()' entries of shared child storage, all of them written. Only SharedChildVector creates prefixes
//! (Materialize, TryExtend and GetUnchangedPrefix), after the entries are written, so every prefix is readable. Views
//! (SharedChildVector::SetView) and collections hold prefixes, never the storage itself, so nothing outside the
//! vector layer allocates, reserves or writes shared storage.
class SharedChildPrefix {
public:
	SharedChildPrefix() = default;

	explicit operator bool() const {
		return storage != nullptr;
	}
	//! The number of written entries the prefix covers
	idx_t Count() const {
		return count;
	}
	//! The entries the storage can hold
	idx_t Capacity() const;
	idx_t TypeSize() const;
	//! The bytes of the storage block
	idx_t AllocationSize() const;
	//! A process-unique identity of the storage, so accounting never confuses storage that reuses an address
	idx_t StorageId() const;
	//! Whether 'buffer_manager' backs the storage
	bool IsBackedBy(const BufferManager &buffer_manager) const;
	//! Whether both prefixes are prefixes of the same storage
	bool SharesStorage(const SharedChildPrefix &other) const;
	//! The first 'new_count' entries of this prefix
	SharedChildPrefix Prefix(idx_t new_count) const;
	//! Copy the entries into 'target' ('Count() * TypeSize()' bytes)
	void CopyTo(data_ptr_t target) const;

private:
	friend struct SharedChildVector;
	friend class SharedChildBuffer;
	SharedChildPrefix(shared_ptr<SharedChildStorage> storage, idx_t count);

	shared_ptr<SharedChildStorage> storage;
	idx_t count = 0;
};

} // namespace duckdb
