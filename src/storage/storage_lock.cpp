#include "duckdb/storage/storage_lock.hpp"
#include "duckdb/common/assert.hpp"
#include "duckdb/common/exception.hpp"

namespace duckdb {

// A phase-fair read-write lock: waiters sleep on a condition variable instead of busy-spinning.
// A registering writer drains the readers ahead of it (no new readers are admitted past it), but a reader only
// waits for writers registered before it - so neither side can starve the other.

void StorageLockKey::Reset() DUCKDB_NO_THREAD_SAFETY_ANALYSIS {
	if (!lock) {
		return;
	}
	auto released_lock = lock;
	lock = nullptr;
	if (type == StorageLockType::EXCLUSIVE) {
		released_lock->unlock();
	} else {
		D_ASSERT(type == StorageLockType::SHARED);
		released_lock->unlock_shared();
	}
}

StorageLock::~StorageLock() {
#ifdef DEBUG
	annotated_lock_guard<annotated_mutex> guard(state_lock);
	D_ASSERT(state.load(std::memory_order_relaxed) == 0);
	D_ASSERT(!writer_active);
	D_ASSERT(waiters == 0);
	D_ASSERT(writer_tickets == writers_done);
#endif
}

void StorageLock::lock() {
	annotated_unique_lock<annotated_mutex> guard(state_lock);
	writer_tickets++;
	auto prev = state.fetch_or(WRITER_BIT, std::memory_order_acquire);
	if (writer_active || (prev & READER_MASK) != 0) {
		waiters++;
		while (writer_active || (state.load(std::memory_order_acquire) & READER_MASK) != 0) {
			state_cv.wait(guard);
		}
		waiters--;
	}
	writer_active = true;
}

bool StorageLock::try_lock() {
	annotated_lock_guard<annotated_mutex> guard(state_lock);
	auto expected = state.load(std::memory_order_relaxed);
	if (writer_active || (expected & READER_MASK) != 0) {
		return false;
	}
	if (!state.compare_exchange_strong(expected, expected | WRITER_BIT, std::memory_order_acquire,
	                                   std::memory_order_relaxed)) {
		return false;
	}
	writer_tickets++;
	writer_active = true;
	return true;
}

void StorageLock::unlock() {
	bool notify = false;
	{
		annotated_lock_guard<annotated_mutex> guard(state_lock);
		D_ASSERT(writer_active);
		D_ASSERT((state.load(std::memory_order_relaxed) & WRITER_BIT) != 0);
		writer_active = false;
		writers_done++;
		if (writers_done == writer_tickets) {
			state.fetch_and(~WRITER_BIT, std::memory_order_release);
		}
		notify = waiters > 0;
	}
	if (notify) {
		state_cv.notify_all();
	}
}

bool StorageLock::TryLockSharedFast() {
	auto current = state.load(std::memory_order_relaxed);
	while ((current & WRITER_BIT) == 0) {
		if (state.compare_exchange_weak(current, current + READER_UNIT, std::memory_order_acquire,
		                                std::memory_order_relaxed)) {
			return true;
		}
	}
	return false;
}

void StorageLock::lock_shared() {
	if (!TryLockSharedFast()) {
		LockSharedSlow();
	}
}

void StorageLock::LockSharedSlow() {
	annotated_unique_lock<annotated_mutex> guard(state_lock);
	// wait for the writers registered before us (they drain and run first), but not for later ones
	auto target = writer_tickets;
	if (writer_active || writers_done < target) {
		waiters++;
		while (writer_active || writers_done < target) {
			state_cv.wait(guard);
		}
		waiters--;
	}
	state.fetch_add(READER_UNIT, std::memory_order_acquire);
}

bool StorageLock::try_lock_shared() {
	return TryLockSharedFast();
}

void StorageLock::unlock_shared() {
	auto current = state.load(std::memory_order_relaxed);
	// fast path unless we are the last reader draining for a writer (decrement under state_lock before notifying)
	while (current != (READER_UNIT | WRITER_BIT)) {
		D_ASSERT((current & READER_MASK) != 0);
		if (state.compare_exchange_weak(current, current - READER_UNIT, std::memory_order_release,
		                                std::memory_order_relaxed)) {
			return;
		}
	}
	UnlockSharedSlow();
}

void StorageLock::UnlockSharedSlow() {
	bool notify = false;
	{
		annotated_lock_guard<annotated_mutex> guard(state_lock);
		auto prev = state.fetch_sub(READER_UNIT, std::memory_order_release);
		D_ASSERT((prev & READER_MASK) != 0);
		notify = (prev - READER_UNIT) == WRITER_BIT && !writer_active && waiters > 0;
	}
	if (notify) {
		// last reader left - wake a waiting writer
		state_cv.notify_all();
	}
}

StorageLockKey StorageLock::GetExclusiveLock() DUCKDB_NO_THREAD_SAFETY_ANALYSIS {
	lock();
	return StorageLockKey(*this, StorageLockType::EXCLUSIVE);
}

StorageLockKey StorageLock::TryGetExclusiveLock() DUCKDB_NO_THREAD_SAFETY_ANALYSIS {
	if (!try_lock()) {
		return StorageLockKey();
	}
	return StorageLockKey(*this, StorageLockType::EXCLUSIVE);
}

StorageLockKey StorageLock::GetSharedLock() DUCKDB_NO_THREAD_SAFETY_ANALYSIS {
	lock_shared();
	return StorageLockKey(*this, StorageLockType::SHARED);
}

StorageLockKey StorageLock::TryUpgradeCheckpointLock(StorageLockKey &lock) {
	if (!lock || lock.GetType() != StorageLockType::SHARED) {
		throw InternalException("StorageLock::TryUpgradeCheckpointLock requires a held shared lock");
	}
	D_ASSERT(lock.lock.get() == this);
	annotated_lock_guard<annotated_mutex> guard(state_lock);
	auto expected = state.load(std::memory_order_relaxed);
	D_ASSERT((expected & READER_MASK) != 0);
	if (writer_active || (expected & READER_MASK) != READER_UNIT) {
		return StorageLockKey();
	}
	if (!state.compare_exchange_strong(expected, expected | WRITER_BIT, std::memory_order_acquire,
	                                   std::memory_order_relaxed)) {
		return StorageLockKey();
	}
	// we are the only reader: grant the exclusive lock alongside the held shared lock (reader count stays 1)
	writer_tickets++;
	writer_active = true;
	return StorageLockKey(*this, StorageLockType::EXCLUSIVE);
}

} // namespace duckdb
