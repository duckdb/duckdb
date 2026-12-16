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
	D_ASSERT(read_count == 0);
	D_ASSERT(!writer_active);
	D_ASSERT(waiters == 0);
	D_ASSERT(writer_tickets == writers_done);
#endif
}

void StorageLock::lock() {
	annotated_unique_lock<annotated_mutex> guard(state_lock);
	writer_tickets++;
	if (writer_active || read_count != 0) {
		waiters++;
		while (writer_active || read_count != 0) {
			state_cv.wait(guard);
		}
		waiters--;
	}
	writer_active = true;
}

bool StorageLock::try_lock() {
	annotated_lock_guard<annotated_mutex> guard(state_lock);
	if (writer_active || read_count != 0) {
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
		writer_active = false;
		writers_done++;
		notify = waiters > 0;
	}
	if (notify) {
		state_cv.notify_all();
	}
}

void StorageLock::lock_shared() {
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
	read_count++;
}

bool StorageLock::try_lock_shared() {
	annotated_lock_guard<annotated_mutex> guard(state_lock);
	if (writer_active || writers_done != writer_tickets) {
		return false;
	}
	read_count++;
	return true;
}

void StorageLock::unlock_shared() {
	bool notify = false;
	{
		annotated_lock_guard<annotated_mutex> guard(state_lock);
		D_ASSERT(read_count > 0);
		read_count--;
		notify = read_count == 0 && !writer_active && writer_tickets != writers_done && waiters > 0;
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
	if (writer_active || read_count != 1) {
		// other shared locks (or a writer) are active: failed to upgrade
		D_ASSERT(read_count != 0);
		return StorageLockKey();
	}
	// we are the only reader: grant the exclusive lock alongside the held shared lock (read_count stays 1)
	writer_tickets++;
	writer_active = true;
	return StorageLockKey(*this, StorageLockType::EXCLUSIVE);
}

} // namespace duckdb
