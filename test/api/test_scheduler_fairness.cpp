#include "catch.hpp"
#include "duckdb/main/settings/execution.hpp"
#include "test_helpers.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/parallel/task_executor.hpp"
#include "duckdb/parallel/task_scheduler.hpp"
#include "duckdb/storage/block_allocator.hpp"

#include <chrono>
#include <thread>

using namespace duckdb;

//! Yields after every step until stopped, like a long-running query under scheduler_process_partial
struct EndlessTask : BaseExecutorTask {
	EndlessTask(TaskExecutor &executor, const atomic<bool> &stop) : BaseExecutorTask(executor), stop(stop) {
	}

	TaskExecutionResult ExecuteTaskStep() override {
		return stop ? TaskExecutionResult::TASK_FINISHED : TaskExecutionResult::TASK_NOT_FINISHED;
	}

	const atomic<bool> &stop;
};

//! Finishes in a single step, like a short query
struct ShortTask : BaseExecutorTask {
	ShortTask(TaskExecutor &executor, atomic<bool> &done) : BaseExecutorTask(executor), done(done) {
	}

	void ExecuteTask() override {
		done = true;
	}

	atomic<bool> &done;
};

TEST_CASE("An older query is not starved by newer queries", "[scheduler]") {
	DuckDB db;
	Connection con(db);
	// a single worker thread, which puts unfinished tasks back in the queue after every step
	REQUIRE_NO_FAIL(con.Query("SET threads=2"));
	REQUIRE_NO_FAIL(con.Query("SET scheduler_process_partial=true"));

	// every TaskExecutor has its own producer, like the Executor of a query
	TaskExecutor old_query(*con.context);
	atomic<bool> stop {false};
	vector<unique_ptr<TaskExecutor>> new_queries;
	for (idx_t i = 0; i < 3; i++) {
		new_queries.push_back(make_uniq<TaskExecutor>(*con.context));
		new_queries.back()->ScheduleTask(make_uniq<EndlessTask>(*new_queries.back(), stop));
	}

	// the newer queries keep the worker busy, but the older query's short task must still get a turn
	atomic<bool> done {false};
	old_query.ScheduleTask(make_uniq<ShortTask>(old_query, done));
	auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
	while (!done && std::chrono::steady_clock::now() < deadline) {
		std::this_thread::sleep_for(std::chrono::milliseconds(1));
	}
	CHECK(done);

	stop = true;
	old_query.WorkOnTasks();
	for (auto &new_query : new_queries) {
		new_query->WorkOnTasks();
	}
}

#ifndef DUCKDB_NO_THREADS
TEST_CASE("Async scheduler runs work on first use and after enabling workers", "[scheduler]") {
	DBConfig config;
	Settings::Set<ThreadsSetting>(config, SetScope::GLOBAL, Value::BIGINT(1));
	Settings::Set<AsyncThreadsSetting>(config, SetScope::GLOBAL, Value::BIGINT(2));
	DuckDB db(nullptr, &config);
	Connection con(db);
	auto &scheduler = TaskScheduler::GetScheduler(*con.context);
	REQUIRE(scheduler.NumberOfAsyncThreads() == 2);

	atomic<bool> first_done {false};
	atomic<bool> second_done {false};
	TaskExecutor executor(scheduler, TaskSchedulerType::ASYNC);
	SECTION("First submission starts the configured pool") {
		vector<unique_ptr<BaseExecutorTask>> tasks;
		tasks.push_back(make_uniq<ShortTask>(executor, first_done));
		tasks.push_back(make_uniq<ShortTask>(executor, second_done));
		executor.ScheduleTasks(std::move(tasks));
	}
	SECTION("Enabling workers picks up previously submitted tasks") {
		REQUIRE_NO_FAIL(con.Query("SET async_threads=0"));
		executor.ScheduleTask(make_uniq<ShortTask>(executor, first_done));
		executor.ScheduleTask(make_uniq<ShortTask>(executor, second_done));
		CHECK(!first_done);
		CHECK(!second_done);
		REQUIRE_NO_FAIL(con.Query("SET async_threads=1"));
		REQUIRE(scheduler.NumberOfAsyncThreads() == 1);
	}

	auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
	while ((!first_done || !second_done) && std::chrono::steady_clock::now() < deadline) {
		std::this_thread::sleep_for(std::chrono::milliseconds(1));
	}
	CHECK(first_done);
	CHECK(second_done);
	executor.WorkOnTasks();
}

struct AsyncParallelTask : BaseExecutorTask {
	AsyncParallelTask(TaskExecutor &executor, atomic<idx_t> &running, atomic<idx_t> &overlapped)
	    : BaseExecutorTask(executor), running(running), overlapped(overlapped) {
	}
	void ExecuteTask() override {
		running++;
		const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
		while (running < 2 && std::chrono::steady_clock::now() < deadline) {
			std::this_thread::yield();
		}
		if (running == 2) {
			overlapped++;
		}
	}
	atomic<idx_t> &running;
	atomic<idx_t> &overlapped;
};

TEST_CASE("Async query tasks expand the resident worker pool", "[scheduler]") {
	DBConfig config;
	Settings::Set<ThreadsSetting>(config, SetScope::GLOBAL, Value::BIGINT(1));
	Settings::Set<AsyncThreadsSetting>(config, SetScope::GLOBAL, Value::BIGINT(2));
	DuckDB db(nullptr, &config);
	auto &scheduler = TaskScheduler::GetScheduler(*db.instance);
	TaskExecutor executor(scheduler, TaskSchedulerType::ASYNC);
	atomic<idx_t> running {0};
	atomic<idx_t> overlapped {0};
	for (idx_t i = 0; i < 2; i++) {
		executor.ScheduleTask(make_uniq<AsyncParallelTask>(executor, running, overlapped));
	}
	const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(6);
	while (overlapped < 2 && std::chrono::steady_clock::now() < deadline) {
		std::this_thread::sleep_for(std::chrono::milliseconds(1));
	}
	CHECK(overlapped == 2);
	executor.WorkOnTasks();
}

TEST_CASE("The resident async worker reclaims idle memory without query work", "[scheduler][block_allocator]") {
	Allocator fallback;
	DBConfig config;
	Settings::Set<ThreadsSetting>(config, SetScope::GLOBAL, Value::BIGINT(1));
	Settings::Set<AsyncThreadsSetting>(config, SetScope::GLOBAL, Value::BIGINT(4));
	config.block_allocator = make_uniq<BlockAllocator>(fallback, 256 * 1024, 0);
	DuckDB db(nullptr, &config);
	auto &allocator = BlockAllocator::Get(*db.instance);
	constexpr idx_t SIZE = 512 * 1024;
	auto pointer = allocator.AllocateData(SIZE);
	allocator.FreeData(pointer, SIZE);
	REQUIRE(allocator.GetCachedMemory() >= SIZE);
	const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
	while (allocator.GetCachedMemory() > 0 && std::chrono::steady_clock::now() < deadline) {
		std::this_thread::sleep_for(std::chrono::milliseconds(10));
	}
	CHECK(allocator.GetCachedMemory() == 0);
}
#endif

#if defined(__linux__) && defined(__GLIBC__) && !defined(DUCKDB_NO_THREADS)
#include <pthread.h>
#include <sched.h>
#include <dirent.h>

namespace {
struct CPUIdTestAffinity {
	CPUIdTestAffinity() {
		valid = pthread_getaffinity_np(pthread_self(), sizeof(original), &original) == 0;
	}
	~CPUIdTestAffinity() {
		if (valid) {
			pthread_setaffinity_np(pthread_self(), sizeof(original), &original);
		}
	}
	static int32_t Pin(idx_t cpu) {
		cpu_set_t mask;
		CPU_ZERO(&mask);
		CPU_SET(cpu, &mask);
		return pthread_setaffinity_np(pthread_self(), sizeof(mask), &mask);
	}
	cpu_set_t original;
	bool valid;
};

struct CPUIdObservation {
	atomic<bool> done {false};
	idx_t estimated = DConstants::INVALID_INDEX;
	int32_t actual = -1;
	int32_t pin_result = 0;
};

struct ObserveCPUIdTask : BaseExecutorTask {
	ObserveCPUIdTask(TaskExecutor &executor, CPUIdObservation &result, optional_idx move_to)
	    : BaseExecutorTask(executor), result(result), move_to(move_to) {
	}
	void ExecuteTask() override {
		if (move_to.IsValid()) {
			result.pin_result = CPUIdTestAffinity::Pin(move_to.GetIndex());
		}
		result.estimated = TaskScheduler::GetEstimatedCPUId();
		result.actual = sched_getcpu();
		result.done = true;
	}
	CPUIdObservation &result;
	optional_idx move_to;
};
} // namespace

namespace {
static idx_t ProcessThreadCount() {
	auto directory = opendir("/proc/self/task");
	if (!directory) {
		throw IOException("Cannot read /proc/self/task");
	}
	idx_t count = 0;
	while (auto entry = readdir(directory)) {
		if (entry->d_name[0] != '.') {
			count++;
		}
	}
	closedir(directory);
	return count;
}

struct MaintenanceTask : Task {
	TaskExecutionResult Execute(TaskExecutionMode) override {
		done = true;
		return TaskExecutionResult::TASK_FINISHED;
	}
	bool IsMaintenanceTask() const override {
		return true;
	}
	atomic<bool> done {false};
};

struct ObserveAsyncAffinityTask : BaseExecutorTask {
	ObserveAsyncAffinityTask(TaskExecutor &executor, atomic<idx_t> &observed, atomic<idx_t> &restricted)
	    : BaseExecutorTask(executor), observed(observed), restricted(restricted) {
	}
	void ExecuteTask() override {
		cpu_set_t mask;
		CPU_ZERO(&mask);
		if (pthread_getaffinity_np(pthread_self(), sizeof(mask), &mask) != 0 || CPU_COUNT(&mask) < 2) {
			restricted++;
		}
		observed++;
	}
	atomic<idx_t> &observed;
	atomic<idx_t> &restricted;
};
} // namespace

TEST_CASE("Async maintenance keeps one worker until first query work", "[scheduler]") {
	const auto before = ProcessThreadCount();
	DBConfig config;
	Settings::Set<ThreadsSetting>(config, SetScope::GLOBAL, Value::BIGINT(1));
	Settings::Set<AsyncThreadsSetting>(config, SetScope::GLOBAL, Value::BIGINT(4));
	DuckDB db(nullptr, &config);
	auto &scheduler = TaskScheduler::GetScheduler(*db.instance);
	CHECK(ProcessThreadCount() == before + 1);
	auto producer = scheduler.CreateProducer();
	auto maintenance = make_shared_ptr<MaintenanceTask>();
	scheduler.ScheduleTask(*producer, maintenance, TaskSchedulerType::ASYNC);
	const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
	while (!maintenance->done && std::chrono::steady_clock::now() < deadline) {
		std::this_thread::sleep_for(std::chrono::milliseconds(1));
	}
	CHECK(maintenance->done);
	CHECK(ProcessThreadCount() == before + 1);
	TaskExecutor executor(scheduler, TaskSchedulerType::ASYNC);
	atomic<bool> done {false};
	executor.ScheduleTask(make_uniq<ShortTask>(executor, done));
	while (!done && std::chrono::steady_clock::now() < deadline) {
		std::this_thread::sleep_for(std::chrono::milliseconds(1));
	}
	CHECK(done);
	CHECK(ProcessThreadCount() == before + 4);
	executor.WorkOnTasks();
}

TEST_CASE("First async submission from a pinned worker preserves opening affinity", "[scheduler][scheduler_cpu]") {
	CPUIdTestAffinity affinity;
	if (!affinity.valid || CPU_COUNT(&affinity.original) < 2) {
		return;
	}
	DBConfig config;
	Settings::Set<ThreadsSetting>(config, SetScope::GLOBAL, Value::BIGINT(2));
	Settings::Set<AsyncThreadsSetting>(config, SetScope::GLOBAL, Value::BIGINT(4));
	Settings::Set<PinThreadsSetting>(config, SetScope::GLOBAL, Value("on"));
	DuckDB db(nullptr, &config);
	auto &scheduler = TaskScheduler::GetScheduler(*db.instance);
	TaskExecutor async_executor(scheduler, TaskSchedulerType::ASYNC);
	TaskExecutor regular_executor(scheduler);
	atomic<idx_t> observed {0};
	atomic<idx_t> restricted {0};
	struct SubmitTask : BaseExecutorTask {
		SubmitTask(TaskExecutor &regular, TaskExecutor &async, atomic<idx_t> &observed, atomic<idx_t> &restricted)
		    : BaseExecutorTask(regular), async(async), observed(observed), restricted(restricted) {
		}
		void ExecuteTask() override {
			for (idx_t i = 0; i < 16; i++) {
				async.ScheduleTask(make_uniq<ObserveAsyncAffinityTask>(async, observed, restricted));
			}
			const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
			while (observed < 16 && std::chrono::steady_clock::now() < deadline) {
				std::this_thread::yield();
			}
		}
		TaskExecutor &async;
		atomic<idx_t> &observed;
		atomic<idx_t> &restricted;
	};
	regular_executor.ScheduleTask(make_uniq<SubmitTask>(regular_executor, async_executor, observed, restricted));
	const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
	while (observed < 16 && std::chrono::steady_clock::now() < deadline) {
		std::this_thread::sleep_for(std::chrono::milliseconds(1));
	}
	CHECK(observed == 16);
	regular_executor.WorkOnTasks();
	async_executor.WorkOnTasks();
	CHECK(restricted == 0);
}

TEST_CASE("Scheduler CPU estimates follow pinning and unpinned worker migration", "[scheduler][scheduler_cpu]") {
	CPUIdTestAffinity affinity;
	if (!affinity.valid) {
		return;
	}
	vector<idx_t> cpus;
	for (idx_t cpu = 0; cpu < CPU_SETSIZE; cpu++) {
		if (CPU_ISSET(cpu, &affinity.original)) {
			cpus.push_back(cpu);
		}
	}
	if (cpus.size() < 2) {
		return;
	}
	const auto first_cpu = cpus.back();
	const auto second_cpu = cpus[cpus.size() - 2];
	DBConfig config;
	Settings::Set<ThreadsSetting>(config, SetScope::GLOBAL, Value::BIGINT(1));
	Settings::Set<AsyncThreadsSetting>(config, SetScope::GLOBAL, Value::BIGINT(0));
	DuckDB db(nullptr, &config);
	Connection con(db);

	auto observe = [&](TaskSchedulerType pool_type, idx_t expected, optional_idx move_to = optional_idx()) {
		CPUIdObservation result;
		TaskExecutor executor(TaskScheduler::GetScheduler(*con.context), pool_type);
		executor.ScheduleTask(make_uniq<ObserveCPUIdTask>(executor, result, move_to));
		auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
		while (!result.done && std::chrono::steady_clock::now() < deadline) {
			std::this_thread::sleep_for(std::chrono::milliseconds(1));
		}
		CHECK(result.done);
		executor.WorkOnTasks();
		CHECK(result.pin_result == 0);
		CHECK(result.actual == static_cast<int32_t>(expected));
		CHECK(result.estimated == expected);
	};

	// Worker zero must report the selected OS CPU, including after a relaunch.
	REQUIRE_NO_FAIL(con.Query("SET pin_threads='on'"));
	for (auto cpu : {first_cpu, second_cpu}) {
		REQUIRE(CPUIdTestAffinity::Pin(cpu) == 0);
		REQUIRE_NO_FAIL(con.Query("SET threads=2"));
		observe(TaskSchedulerType::REGULAR, cpu);
		REQUIRE_NO_FAIL(con.Query("SET threads=1"));
	}

	// Unpinned regular and async workers must query their current CPU after migration.
	REQUIRE(CPUIdTestAffinity::Pin(first_cpu) == 0);
	REQUIRE_NO_FAIL(con.Query("SET pin_threads='off'"));
	REQUIRE_NO_FAIL(con.Query("SET threads=2"));
	observe(TaskSchedulerType::REGULAR, second_cpu, second_cpu);
	REQUIRE_NO_FAIL(con.Query("SET threads=1"));
	REQUIRE_NO_FAIL(con.Query("SET async_threads=1"));
	observe(TaskSchedulerType::ASYNC, second_cpu, second_cpu);
	REQUIRE_NO_FAIL(con.Query("SET async_threads=0"));

	// External callers with no CPU or an invalid CPU keep using the dynamic estimate.
	auto &scheduler = TaskScheduler::GetScheduler(*con.context);
	atomic<bool> running {false};
	REQUIRE(CPUIdTestAffinity::Pin(first_cpu) == 0);
	REQUIRE_NOTHROW(scheduler.ExecuteForever(&running));
	REQUIRE(CPUIdTestAffinity::Pin(second_cpu) == 0);
	CHECK(TaskScheduler::GetEstimatedCPUId() == second_cpu);
	REQUIRE_NOTHROW(scheduler.ExecuteForever(&running, TaskSchedulerType::REGULAR, CPU_SETSIZE));
	CHECK(sched_getcpu() == static_cast<int32_t>(second_cpu));
	REQUIRE(CPUIdTestAffinity::Pin(first_cpu) == 0);
	CHECK(TaskScheduler::GetEstimatedCPUId() == first_cpu);
}
#endif
