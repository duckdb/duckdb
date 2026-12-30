//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/parallel/task_scheduler_pool.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/enums/task_scheduler_type.hpp"
#include "duckdb/common/common.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/common/atomic.hpp"

namespace duckdb {

class TaskScheduler;
class DatabaseInstance;
struct LightWeightSemaphoreWrapper;
struct QueueProducerToken;
struct TaskSchedulerThread;

class TaskSchedulerPool {
public:
	explicit TaskSchedulerPool(DatabaseInstance &db, TaskSchedulerType pool_type);
	~TaskSchedulerPool();

public:
	void SetThreads(idx_t n);
	idx_t NumberOfThreads();
	void StartThreads(TaskScheduler &scheduler);
	void RelaunchThreads(TaskScheduler &scheduler, bool destroy);
	void Signal(idx_t n);
#ifndef DUCKDB_NO_THREADS
	void Wait();
	bool Wait(int64_t timeout_usecs);
#endif

private:
	friend struct TaskSchedulerTestHelper;
	bool RelaunchThreadsInternal(TaskScheduler &scheduler, bool destroy);
#ifndef DUCKDB_NO_THREADS
	void LaunchThreads(TaskScheduler &scheduler, idx_t count, const vector<int32_t> &available_cpus);
	void UpdateThreadCount(idx_t external_threads);
#endif

	DatabaseInstance &db;
	//! The type of this pool
	const TaskSchedulerType pool_type;
	//! Serializes first use of the async pool with resizing.
	mutex startup_lock;
	//! Whether non-maintenance work has activated the full pool.
	atomic<bool> started;
	//! Remembers expansion requested while a settings change holds the startup lock.
	atomic<bool> start_requested {false};
	//! The active background threads of the task scheduler
	vector<unique_ptr<TaskSchedulerThread>> threads;
	//! Markers used by the various threads, if the markers are set to "false" the thread execution is stopped
	vector<unique_ptr<atomic<bool>>> markers;
	//! Requested thread count (set by the 'threads' setting)
	atomic<idx_t> requested_thread_count;
	//! Configured capacity while a resident worker runs, and the actual count after expansion.
	atomic<idx_t> current_thread_count;
#ifndef DUCKDB_NO_THREADS
	//! Semaphore to signal threads in this pool to wake up and execute a task
	unique_ptr<LightWeightSemaphoreWrapper> semaphore;
#endif
};

}; // namespace duckdb
