//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/storage/buffer/idle_pin_registry.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/atomic.hpp"
#include "duckdb/common/helper.hpp"
#include "duckdb/common/list.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/common/typedefs.hpp"

namespace duckdb {

//! An idle pin is a pin on buffer memory that its holder keeps while nothing uses the memory.
//! IdlePinRelease decides when holders release their idle pins.
enum class IdlePinRelease : uint8_t {
	//! When the buffer pool finds nothing else to evict.
	ON_MEMORY_PRESSURE,
	//! As soon as a pin is idle (debug).
	WHEN_IDLE,
	//! Before every reservation of buffer memory (debug).
	BEFORE_EVERY_RESERVATION
};

//! An IdlePinHolder keeps a pin on buffer memory while nothing uses it, and can release it on request.
class IdlePinHolder {
	friend class IdlePinRegistry;

public:
	virtual ~IdlePinHolder() = default;

protected:
	//! Releases the pin, if it is idle, and returns whether it did. The buffer pool calls this while it is out of
	//! memory, so it must not wait for a lock and must not reserve buffer memory.
	virtual bool TryReleaseIdlePin() = 0;

private:
	//! The position in the registry, if registered. Guarded by the registry's lock.
	list<reference<IdlePinHolder>>::iterator registry_position;
	bool registered = false;
};

//! The IdlePinRegistry of a buffer pool knows the holders of pins that can be idle, and tells them when to release.
//! A holder registers while it holds its pin. Holders can take the registry's lock while holding their own locks;
//! the registry never waits for a holder.
class IdlePinRegistry {
public:
	//! Registers a holder that took its pin.
	void Register(IdlePinHolder &holder);
	//! Unregisters a holder that released its pin, or that is about to be destroyed.
	void Unregister(IdlePinHolder &holder);
	//! Returns true, if the holder is registered.
	bool IsRegistered(IdlePinHolder &holder);
	//! Asks the registered holders, newest pin first, to release their idle pins, and unregisters those that did.
	//! Returns the number of released pins.
	idx_t ReleaseIdlePins();
	//! Returns the number of pins that all calls of ReleaseIdlePins released so far.
	idx_t GetReleasedPinCount() const {
		return released_pin_count.load(std::memory_order_relaxed);
	}

	//! The release mode is shared by all databases that use the buffer pool.
	IdlePinRelease GetRelease() const {
		return release.load(std::memory_order_relaxed);
	}
	void SetRelease(IdlePinRelease release_p) {
		release = release_p;
	}

	//! Makes the n-th call of ShouldFailPin return true, once (debug). 0 disables it.
	void SetFailPinCountdown(idx_t n) {
		fail_pin_countdown = n;
	}
	//! Returns true, if a holder that is about to take its pin must fail instead.
	bool ShouldFailPin();

private:
	mutex lock;
	//! The holders that hold their pin, in the order in which they took it.
	list<reference<IdlePinHolder>> holders;
	atomic<IdlePinRelease> release {IdlePinRelease::ON_MEMORY_PRESSURE};
	atomic<idx_t> released_pin_count {0};
	atomic<idx_t> fail_pin_countdown {0};
};

} // namespace duckdb
