//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/storage/storage_lock.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/assert.hpp"
#include "duckdb/common/atomic.hpp"
#include "duckdb/common/constants.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/common/optional_ptr.hpp"
#include "duckdb/common/thread_annotation.hpp"

#include <condition_variable>

namespace duckdb {
class StorageLock;

enum class StorageLockType { SHARED = 0, EXCLUSIVE = 1 };

//! Holds a borrowed lock guard on a StorageLock; the StorageLock must outlive every key taken from it.
class StorageLockKey {
	friend class StorageLock;

public:
	StorageLockKey() noexcept = default;
	~StorageLockKey() {
		if (lock) {
			Reset();
		}
	}

	// Disable copy construction and assignment
	StorageLockKey(const StorageLockKey &) = delete;
	StorageLockKey &operator=(const StorageLockKey &) = delete;

	// Enable move construction and assignment
	StorageLockKey(StorageLockKey &&other) noexcept : lock(other.lock), type(other.type) {
		other.lock = nullptr;
	}
	StorageLockKey &operator=(StorageLockKey &&other) noexcept {
		if (this != &other) {
			if (lock) {
				Reset();
			}
			lock = other.lock;
			type = other.type;
			other.lock = nullptr;
		}
		return *this;
	}

	explicit operator bool() const noexcept {
		return lock != nullptr;
	}
	StorageLockType GetType() const {
		D_ASSERT(lock);
		return type;
	}
	void Reset();

private:
	StorageLockKey(StorageLock &lock_p, StorageLockType type_p) noexcept : lock(&lock_p), type(type_p) {
	}

	optional_ptr<StorageLock> lock;
	StorageLockType type = StorageLockType::SHARED;
};

class DUCKDB_CAPABILITY("mutex") StorageLock {
public:
	StorageLock() = default;
	~StorageLock();

	// Disable copy construction and assignment
	StorageLock(const StorageLock &) = delete;
	StorageLock &operator=(const StorageLock &) = delete;

	//! SharedMutex interface, so the lock works with the (annotated) standard lock guards
	void lock() DUCKDB_ACQUIRE();
	bool try_lock() DUCKDB_TRY_ACQUIRE(true);
	void unlock() DUCKDB_RELEASE();
	void lock_shared() DUCKDB_ACQUIRE_SHARED();
	bool try_lock_shared() DUCKDB_TRY_ACQUIRE_SHARED(true);
	void unlock_shared() DUCKDB_RELEASE_SHARED();

	//! Get an exclusive lock
	StorageLockKey GetExclusiveLock();
	//! Get a shared lock
	StorageLockKey GetSharedLock();
	//! Try to get an exclusive lock - if we cannot get it immediately we return an empty key
	StorageLockKey TryGetExclusiveLock();
	//! This is a special method that only exists for checkpointing
	//! This method takes a shared lock, and returns an exclusive lock if the parameter is the only active shared lock
	//! If this method succeeds, we have **both** a shared and exclusive lock active (which normally is not allowed)
	//! But this behavior is required for checkpointing
	StorageLockKey TryUpgradeCheckpointLock(StorageLockKey &lock);

private:
	static constexpr uint64_t WRITER_BIT = 1ULL << 0;
	static constexpr uint64_t READER_UNIT = 1ULL << 1;
	static constexpr uint64_t READER_MASK = ~WRITER_BIT;

	bool TryLockSharedFast();
	void LockSharedSlow();
	void UnlockSharedSlow();

	//! Bit 0 is set while any writer is active or waiting (writer_tickets != writers_done); bits 1..63 hold read_count
	atomic<uint64_t> state {0};
	annotated_mutex state_lock;
	std::condition_variable state_cv;
	idx_t waiters DUCKDB_GUARDED_BY(state_lock) = 0;
	bool writer_active DUCKDB_GUARDED_BY(state_lock) = false;
	//! Incremented when a writer registers (blocking acquisition) or acquires (try/upgrade)
	idx_t writer_tickets DUCKDB_GUARDED_BY(state_lock) = 0;
	//! Incremented when a writer releases
	idx_t writers_done DUCKDB_GUARDED_BY(state_lock) = 0;
};

} // namespace duckdb
