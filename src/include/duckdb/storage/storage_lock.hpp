//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/storage/storage_lock.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/constants.hpp"
#include "duckdb/common/shared_ptr.hpp"
#include "duckdb/common/thread_annotation.hpp"

namespace duckdb {
struct StorageLockInternals;

enum class StorageLockType { SHARED = 0, EXCLUSIVE = 1 };

class StorageLockKey {
public:
	StorageLockKey(shared_ptr<StorageLockInternals> internals, StorageLockType type);
	~StorageLockKey();

	StorageLockType GetType() const {
		return type;
	}

private:
	shared_ptr<StorageLockInternals> internals;
	StorageLockType type;
};

class DUCKDB_CAPABILITY("mutex") StorageLock {
public:
	StorageLock();
	~StorageLock();

	// Disable copy construction and assignment
	StorageLock(const StorageLock &) = delete;
	StorageLock &operator=(const StorageLock &) = delete;

	//! SharedMutex interface, so the lock works with the (annotated) standard lock guards
	void lock() DUCKDB_ACQUIRE() DUCKDB_NO_THREAD_SAFETY_ANALYSIS;
	bool try_lock() DUCKDB_TRY_ACQUIRE(true) DUCKDB_NO_THREAD_SAFETY_ANALYSIS;
	void unlock() DUCKDB_RELEASE() DUCKDB_NO_THREAD_SAFETY_ANALYSIS;
	void lock_shared() DUCKDB_ACQUIRE_SHARED() DUCKDB_NO_THREAD_SAFETY_ANALYSIS;
	bool try_lock_shared() DUCKDB_TRY_ACQUIRE_SHARED(true) DUCKDB_NO_THREAD_SAFETY_ANALYSIS;
	void unlock_shared() DUCKDB_RELEASE_SHARED() DUCKDB_NO_THREAD_SAFETY_ANALYSIS;

	//! Get an exclusive lock
	unique_ptr<StorageLockKey> GetExclusiveLock();
	//! Get a shared lock
	unique_ptr<StorageLockKey> GetSharedLock();
	//! Try to get an exclusive lock - if we cannot get it immediately we return `nullptr`
	unique_ptr<StorageLockKey> TryGetExclusiveLock();
	//! This is a special method that only exists for checkpointing
	//! This method takes a shared lock, and returns an exclusive lock if the parameter is the only active shared lock
	//! If this method succeeds, we have **both** a shared and exclusive lock active (which normally is not allowed)
	//! But this behavior is required for checkpointing
	unique_ptr<StorageLockKey> TryUpgradeCheckpointLock(StorageLockKey &lock);

private:
	shared_ptr<StorageLockInternals> internals;
};

} // namespace duckdb
