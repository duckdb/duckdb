#include "duckdb/storage/buffer/idle_pin_registry.hpp"

namespace duckdb {

void IdlePinRegistry::Register(IdlePinHolder &holder) {
	lock_guard<mutex> guard(lock);
	if (holder.registered) {
		return;
	}
	holder.registry_position = holders.insert(holders.end(), holder);
	holder.registered = true;
}

void IdlePinRegistry::Unregister(IdlePinHolder &holder) {
	lock_guard<mutex> guard(lock);
	if (!holder.registered) {
		return;
	}
	holders.erase(holder.registry_position);
	holder.registered = false;
}

bool IdlePinRegistry::IsRegistered(IdlePinHolder &holder) {
	lock_guard<mutex> guard(lock);
	return holder.registered;
}

idx_t IdlePinRegistry::ReleaseIdlePins() {
	lock_guard<mutex> guard(lock);
	idx_t released = 0;
	// The oldest pins tend to be on the memory used most, e.g., the top of a tree: releasing them last puts them
	// at the back of the eviction queue.
	for (auto it = holders.end(); it != holders.begin();) {
		--it;
		auto &holder = it->get();
		if (!holder.TryReleaseIdlePin()) {
			continue;
		}
		holder.registered = false;
		it = holders.erase(it);
		released++;
	}
	released_pin_count += released;
	return released;
}

bool IdlePinRegistry::ShouldFailPin() {
	auto remaining = fail_pin_countdown.load(std::memory_order_relaxed);
	while (remaining != 0) {
		if (fail_pin_countdown.compare_exchange_weak(remaining, remaining - 1)) {
			return remaining == 1;
		}
	}
	return false;
}

} // namespace duckdb
