#include "catch.hpp"
#include "duckdb/main/settings/execution.hpp"
#include "test_helpers.hpp"
#include "duckdb/common/enums/set_scope.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/parallel/task_executor.hpp"
#include "duckdb/parallel/task_scheduler.hpp"
#include "duckdb/parallel/task_scheduler_pool.hpp"
#include "duckdb/common/set.hpp"
#include "duckdb/storage/block_allocator.hpp"
#include "duckdb/storage/block_allocator/query_activity.hpp"

#include <chrono>
#include <thread>

using namespace duckdb;

namespace duckdb {
struct TaskSchedulerTestHelper {
	static mutex &AsyncStartupLock(TaskScheduler &scheduler) {
		return scheduler.pools[static_cast<uint8_t>(TaskSchedulerType::ASYNC)]->startup_lock;
	}
};
} // namespace duckdb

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
template <class CONDITION>
static bool WaitForScheduler(CONDITION condition) {
	const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
	while (!condition() && std::chrono::steady_clock::now() < deadline) {
		std::this_thread::sleep_for(std::chrono::milliseconds(1));
	}
	return condition();
}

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
	idx_t async_threads = 2;
	SECTION("A resident worker expands on its first query task") {
	}
	SECTION("Enabling workers expands for already queued tasks") {
		async_threads = 0;
	}
	DBConfig config;
	Settings::Set<ThreadsSetting>(config, SetScope::GLOBAL, Value::BIGINT(1));
	Settings::Set<AsyncThreadsSetting>(config, SetScope::GLOBAL, Value::BIGINT(async_threads));
	DuckDB db(nullptr, &config);
	auto &scheduler = TaskScheduler::GetScheduler(*db.instance);
	TaskExecutor executor(scheduler, TaskSchedulerType::ASYNC);
	atomic<idx_t> running {0};
	atomic<idx_t> overlapped {0};
	for (idx_t i = 0; i < 2; i++) {
		executor.ScheduleTask(make_uniq<AsyncParallelTask>(executor, running, overlapped));
	}
	if (async_threads == 0) {
		Connection con(db);
		REQUIRE_NO_FAIL(con.Query("SET async_threads=2"));
	}
	const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(6);
	while (overlapped < 2 && std::chrono::steady_clock::now() < deadline) {
		std::this_thread::sleep_for(std::chrono::milliseconds(1));
	}
	CHECK(overlapped == 2);
	executor.WorkOnTasks();
}

TEST_CASE("An expansion request survives a concurrent settings change", "[scheduler]") {
	DBConfig config;
	Settings::Set<ThreadsSetting>(config, SetScope::GLOBAL, Value::BIGINT(1));
	Settings::Set<AsyncThreadsSetting>(config, SetScope::GLOBAL, Value::BIGINT(2));
	DuckDB db(nullptr, &config);
	Connection con(db);
	auto &scheduler = TaskScheduler::GetScheduler(*db.instance);
	TaskExecutor executor(scheduler, TaskSchedulerType::ASYNC);
	atomic<idx_t> running {0};
	atomic<idx_t> overlapped {0};
	{
		lock_guard<mutex> guard(TaskSchedulerTestHelper::AsyncStartupLock(scheduler));
		for (idx_t i = 0; i < 2; i++) {
			executor.ScheduleTask(make_uniq<AsyncParallelTask>(executor, running, overlapped));
		}
		// The resident worker must try expansion while resizing owns the lock.
		CHECK(WaitForScheduler([&] { return running == 1; }));
	}
	REQUIRE_NO_FAIL(con.Query("SET async_threads=3"));
	CHECK(WaitForScheduler([&] { return overlapped == 2; }));
	executor.WorkOnTasks();
}

TEST_CASE("Unchanged scheduler workers preserve cached allocations", "[scheduler][block_allocator]") {
	Allocator fallback;
	DBConfig config;
	Settings::Set<ThreadsSetting>(config, SetScope::GLOBAL, Value::BIGINT(1));
	Settings::Set<AsyncThreadsSetting>(config, SetScope::GLOBAL, Value::BIGINT(4));
	config.block_allocator = make_uniq<BlockAllocator>(fallback, 256 * 1024, 0);
	DuckDB db(nullptr, &config);
	Connection con(db);
	auto &allocator = BlockAllocator::Get(*db.instance);
	BlockAllocatorQueryActivity activity(allocator);
	constexpr idx_t SIZE = 512 * 1024;
	auto pointer = allocator.AllocateData(SIZE);
	allocator.FreeData(pointer, SIZE);
	REQUIRE(allocator.GetCachedMemory() >= SIZE);
	SECTION("Repeating the regular thread count") {
		REQUIRE_NO_FAIL(con.Query("SET threads=1"));
		CHECK(allocator.GetCachedMemory() >= SIZE);
	}
	SECTION("Repeating the async thread count") {
		REQUIRE_NO_FAIL(con.Query("SET async_threads=4"));
		CHECK(allocator.GetCachedMemory() >= SIZE);
	}
	SECTION("Changing capacity without starting workers") {
		REQUIRE_NO_FAIL(con.Query("SET async_threads=6"));
		CHECK(allocator.GetCachedMemory() >= SIZE);
	}
	SECTION("Starting a regular worker releases cached backing") {
		REQUIRE_NO_FAIL(con.Query("SET threads=2"));
		CHECK(allocator.GetCachedMemory() < SIZE);
	}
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
static set<string> ProcessThreads() {
	auto directory = opendir("/proc/self/task");
	if (!directory) {
		throw IOException("Cannot read /proc/self/task");
	}
	set<string> threads;
	while (auto entry = readdir(directory)) {
		if (entry->d_name[0] != '.') {
			threads.insert(entry->d_name);
		}
	}
	closedir(directory);
	return threads;
}

//! Joined threads can remain visible briefly; only count threads created after the snapshot.
static set<string> NewThreads(const set<string> &before) {
	set<string> threads;
	for (auto &id : ProcessThreads()) {
		if (before.count(id) == 0) {
			threads.insert(id);
		}
	}
	return threads;
}

static idx_t NewThreadCount(const set<string> &before) {
	return NewThreads(before).size();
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

struct SchedulerGateTask : Task {
	explicit SchedulerGateTask(bool maintenance) : maintenance(maintenance) {
	}
	TaskExecutionResult Execute(TaskExecutionMode) override {
		started = true;
		while (!release) {
			std::this_thread::yield();
		}
		return TaskExecutionResult::TASK_FINISHED;
	}
	bool IsMaintenanceTask() const override {
		return maintenance;
	}
	const bool maintenance;
	atomic<bool> started {false};
	atomic<bool> release {false};
};

struct SchedulerGate {
	SchedulerGate(TaskScheduler &scheduler, TaskSchedulerType type, bool maintenance)
	    : producer(scheduler.CreateProducer()), task(make_shared_ptr<SchedulerGateTask>(maintenance)) {
		scheduler.ScheduleTask(*producer, task, type);
	}
	~SchedulerGate() {
		task->release = true;
	}
	unique_ptr<ProducerToken> producer;
	shared_ptr<SchedulerGateTask> task;
};

struct AffinityObservationTask : Task {
	TaskExecutionResult Execute(TaskExecutionMode) override {
		CPU_ZERO(&mask);
		result = pthread_getaffinity_np(pthread_self(), sizeof(mask), &mask);
		done = true;
		return TaskExecutionResult::TASK_FINISHED;
	}
	cpu_set_t mask;
	int32_t result = -1;
	atomic<bool> done {false};
};

} // namespace

TEST_CASE("Async maintenance keeps one worker until first query work", "[scheduler]") {
	const auto before = ProcessThreads();
	DBConfig config;
	Settings::Set<ThreadsSetting>(config, SetScope::GLOBAL, Value::BIGINT(1));
	Settings::Set<AsyncThreadsSetting>(config, SetScope::GLOBAL, Value::BIGINT(4));
	DuckDB db(nullptr, &config);
	auto &scheduler = TaskScheduler::GetScheduler(*db.instance);
	CHECK(NewThreadCount(before) == 1);
	auto producer = scheduler.CreateProducer();
	auto maintenance = make_shared_ptr<MaintenanceTask>();
	scheduler.ScheduleTask(*producer, maintenance, TaskSchedulerType::ASYNC);
	CHECK(WaitForScheduler([&] { return maintenance->done.load(); }));
	CHECK(NewThreadCount(before) == 1);
	TaskExecutor executor(scheduler, TaskSchedulerType::ASYNC);
	atomic<bool> done {false};
	executor.ScheduleTask(make_uniq<ShortTask>(executor, done));
	CHECK(WaitForScheduler([&] { return done.load(); }));
	CHECK(NewThreadCount(before) == 4);
	executor.WorkOnTasks();
}

TEST_CASE("Pinned regular workers do not expand the async pool", "[scheduler][scheduler_cpu]") {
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
	SchedulerGate regular(scheduler, TaskSchedulerType::REGULAR, false);
	REQUIRE(WaitForScheduler([&] { return regular.task->started.load(); }));
	SchedulerGate async(scheduler, TaskSchedulerType::ASYNC, true);
	REQUIRE(WaitForScheduler([&] { return async.task->started.load(); }));
	const auto before = ProcessThreads();
	auto producer = scheduler.CreateProducer();
	auto task = make_shared_ptr<AffinityObservationTask>();
	scheduler.ScheduleTask(*producer, task, TaskSchedulerType::ASYNC);
	regular.task->release = true;
	REQUIRE(WaitForScheduler([&] { return task->done.load(); }));
	CHECK(task->result == 0);
	CHECK(CPU_COUNT(&task->mask) == 1);
	CHECK(NewThreadCount(before) == 0);
}

TEST_CASE("Async expansion inherits CPU limits applied after opening", "[scheduler][scheduler_cpu]") {
	CPUIdTestAffinity affinity;
	if (!affinity.valid || CPU_COUNT(&affinity.original) < 2) {
		return;
	}
	const auto before_open = ProcessThreads();
	DBConfig config;
	Settings::Set<ThreadsSetting>(config, SetScope::GLOBAL, Value::BIGINT(2));
	Settings::Set<AsyncThreadsSetting>(config, SetScope::GLOBAL, Value::BIGINT(4));
	DuckDB db(nullptr, &config);
	auto &scheduler = TaskScheduler::GetScheduler(*db.instance);
	SchedulerGate regular(scheduler, TaskSchedulerType::REGULAR, false);
	REQUIRE(WaitForScheduler([&] { return regular.task->started.load(); }));
	SchedulerGate async(scheduler, TaskSchedulerType::ASYNC, true);
	REQUIRE(WaitForScheduler([&] { return async.task->started.load(); }));
	idx_t cpu = 0;
	while (!CPU_ISSET(cpu, &affinity.original)) {
		cpu++;
	}
	cpu_set_t limited;
	CPU_ZERO(&limited);
	CPU_SET(cpu, &limited);
	for (auto &id : NewThreads(before_open)) {
		REQUIRE(sched_setaffinity(static_cast<pid_t>(std::stoll(id)), sizeof(limited), &limited) == 0);
	}
	REQUIRE(CPUIdTestAffinity::Pin(cpu) == 0);
	const auto before_expansion = ProcessThreads();
	auto producer = scheduler.CreateProducer();
	auto task = make_shared_ptr<AffinityObservationTask>();
	scheduler.ScheduleTask(*producer, task, TaskSchedulerType::ASYNC);
	async.task->release = true;
	REQUIRE(WaitForScheduler([&] { return task->done.load(); }));
	vector<unique_ptr<SchedulerGate>> gates;
	for (idx_t i = 0; i < 4; i++) {
		gates.push_back(make_uniq<SchedulerGate>(scheduler, TaskSchedulerType::ASYNC, true));
	}
	// Every async worker must finish its startup before we inspect the inherited masks.
	for (auto &gate : gates) {
		REQUIRE(WaitForScheduler([&] { return gate->task->started.load(); }));
	}
	const auto workers = NewThreads(before_expansion);
	REQUIRE(workers.size() == 3);
	for (auto &id : workers) {
		cpu_set_t mask;
		CPU_ZERO(&mask);
		REQUIRE(sched_getaffinity(static_cast<pid_t>(std::stoll(id)), sizeof(mask), &mask) == 0);
		CHECK(CPU_COUNT(&mask) == 1);
		CHECK(CPU_ISSET(cpu, &mask));
	}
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

#if defined(__APPLE__) && !defined(DUCKDB_NO_THREADS)
#include <pthread.h>
#include <sys/sysctl.h>

#if defined(__MAC_11_0) && (defined(__clang__) || (defined(__MAC_OS_X_VERSION_MIN_REQUIRED) &&                         \
                                                   __MAC_OS_X_VERSION_MIN_REQUIRED >= __MAC_11_0))
namespace {
bool TryGetAppleCPUId(size_t &cpu_out) {
#if defined(__clang__)
	if (__builtin_available(macOS 11.0, iOS 14.2, tvOS 14.2, watchOS 7.1, *)) {
		return pthread_cpu_number_np(&cpu_out) == 0;
	}
	return false;
#else
	return pthread_cpu_number_np(&cpu_out) == 0;
#endif
}
} // namespace

TEST_CASE("Scheduler CPU estimates match pthread_cpu_number_np on Apple platforms", "[scheduler][scheduler_cpu]") {
	size_t probe = 0;
	if (!TryGetAppleCPUId(probe)) {
		return;
	}
	int32_t ncpu = 0;
	size_t ncpu_size = sizeof(ncpu);
	REQUIRE(sysctlbyname("hw.ncpu", &ncpu, &ncpu_size, nullptr, 0) == 0);
	REQUIRE(ncpu > 0);

	struct Observation {
		bool api_ok = true;
		bool in_range = true;
		idx_t unmigrated = 0;
		idx_t matched = 0;
	};

	constexpr idx_t MAX_TEST_THREADS = 32;
	constexpr idx_t SAMPLES_PER_THREAD = 1000;
	constexpr idx_t MIN_MATCH_NUMERATOR = 19;
	constexpr idx_t MIN_MATCH_DENOMINATOR = 20;

	const auto thread_count = MinValue<idx_t>(static_cast<idx_t>(ncpu), MAX_TEST_THREADS);
	vector<Observation> results(thread_count);
	vector<std::thread> threads;
	threads.reserve(thread_count);
	for (idx_t thread_idx = 0; thread_idx < thread_count; thread_idx++) {
		threads.emplace_back([&, thread_idx]() {
			auto &obs = results[thread_idx];
			for (idx_t sample_idx = 0; sample_idx < SAMPLES_PER_THREAD; sample_idx++) {
				size_t before = 0;
				size_t after = 0;
				if (!TryGetAppleCPUId(before)) {
					obs.api_ok = false;
					break;
				}
				const auto estimated = TaskScheduler::GetEstimatedCPUId();
				if (!TryGetAppleCPUId(after)) {
					obs.api_ok = false;
					break;
				}
				if (estimated >= static_cast<idx_t>(ncpu)) {
					obs.in_range = false;
				}
				if (before == after) {
					obs.unmigrated++;
					if (estimated == static_cast<idx_t>(before)) {
						obs.matched++;
					}
				}
			}
		});
	}
	for (auto &thread : threads) {
		thread.join();
	}
	for (const auto &obs : results) {
		CHECK(obs.api_ok);
		CHECK(obs.in_range);
		CHECK(obs.unmigrated > 0);
		// A thread can occasionally migrate A -> B -> A between the two probes.
		CHECK(obs.matched * MIN_MATCH_DENOMINATOR >= obs.unmigrated * MIN_MATCH_NUMERATOR);
	}
}
#endif
#endif
