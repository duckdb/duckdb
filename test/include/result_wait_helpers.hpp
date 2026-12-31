//===----------------------------------------------------------------------===//
//                         DuckDB
//
// result_wait_helpers.hpp
//
// Bounded waiting for the result tests: a query result test that hangs must fail its own test
// instead of hanging the suite.
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb.hpp"
#include "duckdb/main/client_context.hpp"

#include <chrono>
#include <condition_variable>
#include <mutex>
#include <thread>

namespace duckdb {

//! Bounds a polling loop. Check Passed() on every iteration
struct Deadline {
	std::chrono::steady_clock::time_point expiry = std::chrono::steady_clock::now() + std::chrono::seconds(60);

	bool Passed() const {
		return std::chrono::steady_clock::now() >= expiry;
	}
};

//! Waits until the connection's query has no execution left. False when the deadline passed first
inline bool WaitForExecution(Connection &con) {
	Deadline deadline;
	while (!con.context->ExecutionIsFinished()) {
		if (deadline.Passed()) {
			return false;
		}
		std::this_thread::sleep_for(std::chrono::microseconds(100));
	}
	return true;
}

//! Interrupts the connection when the guarded scope outlives the deadline, so a hung blocking call
//! ends with an error instead of hanging the suite
class DrainWatchdog {
public:
	explicit DrainWatchdog(Connection &con)
	    : watcher([this, &con]() {
		      Deadline deadline;
		      std::unique_lock<std::mutex> lock {watch_mutex};
		      if (!wake_up.wait_until(lock, deadline.expiry, [this]() { return done; })) {
			      lock.unlock();
			      con.Interrupt();
		      }
	      }) {
	}
	~DrainWatchdog() {
		{
			std::lock_guard<std::mutex> lock {watch_mutex};
			done = true;
		}
		wake_up.notify_one();
		watcher.join();
	}
	DrainWatchdog(const DrainWatchdog &) = delete;
	DrainWatchdog &operator=(const DrainWatchdog &) = delete;

private:
	std::mutex watch_mutex;
	std::condition_variable wake_up;
	bool done = false;
	std::thread watcher;
};

} // namespace duckdb
