#include "catch.hpp"
#include "test_exception_matcher.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/storage/storage_lock.hpp"

#include <atomic>
#include <future>
#include <thread>

using namespace duckdb;

TEST_CASE("StorageLock key ownership and TryUpgradeCheckpointLock validation", "[storage]") {
	StorageLock lock;

	// Empty key cannot be upgraded
	StorageLockKey empty_key;
	REQUIRE(!empty_key);
#ifndef DUCKDB_CRASH_ON_ASSERT
	REQUIRE_THROWS_MATCHES(lock.TryUpgradeCheckpointLock(empty_key), std::exception,
	                       ExceptionMatches(ExceptionType::INTERNAL, Catch::Contains("requires a held shared lock")));
#endif

	// Exclusive key cannot be upgraded
	auto excl = lock.GetExclusiveLock();
	REQUIRE(excl);
	REQUIRE(excl.GetType() == StorageLockType::EXCLUSIVE);
#ifndef DUCKDB_CRASH_ON_ASSERT
	REQUIRE_THROWS_MATCHES(lock.TryUpgradeCheckpointLock(excl), std::exception,
	                       ExceptionMatches(ExceptionType::INTERNAL, Catch::Contains("requires a held shared lock")));
#endif

	// TryGetExclusiveLock fails while held and succeeds after move/reset
	REQUIRE(!lock.TryGetExclusiveLock());
	StorageLockKey moved_excl(std::move(excl));
	REQUIRE(!excl);
	REQUIRE(moved_excl);
	moved_excl.Reset();
	REQUIRE(!moved_excl);

	auto try_excl = lock.TryGetExclusiveLock();
	REQUIRE(try_excl);
	try_excl.Reset();

	// Upgrade fails when another reader is present, succeeds when sole reader
	auto r1 = lock.GetSharedLock();
	auto r2 = lock.GetSharedLock();
	REQUIRE(!lock.TryUpgradeCheckpointLock(r1));
	r2.Reset();

	auto upgraded = lock.TryUpgradeCheckpointLock(r1);
	REQUIRE(upgraded);
	REQUIRE(upgraded.GetType() == StorageLockType::EXCLUSIVE);

	// Move-assigning an empty key releases the previously held lock
	upgraded = StorageLockKey();
	REQUIRE(!upgraded);
	r1.Reset();

	REQUIRE(lock.TryGetExclusiveLock());
}

TEST_CASE("StorageLock checkpoint-upgrade keys wake waiters in either release order", "[storage]") {
	for (bool release_exclusive_first : {true, false}) {
		StorageLock lock;
		auto shared = lock.GetSharedLock();
		auto exclusive = lock.TryUpgradeCheckpointLock(shared);
		REQUIRE(exclusive);

		std::promise<void> reader_started;
		std::atomic<bool> writer_acquired {false};
		std::atomic<bool> reader_acquired {false};

		auto acquire_exclusive = [&]() {
			auto key = lock.GetExclusiveLock();
			writer_acquired.store(static_cast<bool>(key));
			key.Reset();
		};

		std::thread reader([&]() {
			reader_started.set_value();
			auto key = lock.GetSharedLock();
			reader_acquired.store(static_cast<bool>(key));
			key.Reset();
		});

		reader_started.get_future().wait();

		std::thread writer;
		if (release_exclusive_first) {
			exclusive.Reset();
			// Start writer after releasing exclusive so only a shared release can wake it
			writer = std::thread(acquire_exclusive);
			while (lock.try_lock_shared()) {
				lock.unlock_shared();
				std::this_thread::yield();
			}
			shared.Reset();
		} else {
			std::promise<void> writer_started;
			writer = std::thread([&]() {
				writer_started.set_value();
				acquire_exclusive();
			});
			writer_started.get_future().wait();
			shared.Reset();
			exclusive.Reset();
		}

		writer.join();
		reader.join();
		REQUIRE(writer_acquired.load());
		REQUIRE(reader_acquired.load());
	}
}
