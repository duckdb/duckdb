#include "catch.hpp"
#include "test_helpers.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/client_context_state.hpp"
#include "duckdb/main/context.hpp"
#include "duckdb/parallel/task_executor.hpp"

#include <atomic>
#include <chrono>
#include <future>
#include <thread>

using namespace duckdb;

struct PausedExecutorTask : BaseExecutorTask {
	PausedExecutorTask(TaskExecutor &executor, std::atomic<idx_t> &remaining, std::promise<void> &started,
	                   std::shared_future<void> release)
	    : BaseExecutorTask(executor), remaining(remaining), started(started), release(std::move(release)) {
	}

	void ExecuteTask() override {
		if (remaining.fetch_sub(1) == 1) {
			started.set_value();
		}
		release.wait();
	}

	std::atomic<idx_t> &remaining;
	std::promise<void> &started;
	std::shared_future<void> release;
};

struct CountingTask : BaseExecutorTask {
	CountingTask(TaskExecutor &executor, std::atomic<int> &executed, std::atomic<int> &cancelled)
	    : BaseExecutorTask(executor), executed(executed), cancelled(cancelled) {
	}

	void ExecuteTask() override {
		++executed;
	}

	void Cancel() override {
		++cancelled;
	}

	std::atomic<int> &executed;
	std::atomic<int> &cancelled;
};

TEST_CASE("TaskExecutor drains tasks that are in flight when the workers are removed") {
	DuckDB db;
	Connection con {db};
	REQUIRE_NO_FAIL(con.Query("SET threads=5"));
	REQUIRE_NO_FAIL(con.Query("SET scheduler_process_partial=true"));

	// One task per background worker (threads=5, external=1 -> 4 workers).
	static constexpr idx_t WORKER_COUNT = 4;
	std::atomic<idx_t> remaining {WORKER_COUNT};
	std::promise<void> started;
	auto all_started = started.get_future();
	std::promise<void> resize_started;
	auto resizing = resize_started.get_future();
	TaskExecutor executor {*con.context};
	std::future<void> finished;
	std::future<unique_ptr<QueryResult>> resized;
	std::promise<void> release;
	auto resume = release.get_future().share();
	for (idx_t i = 0; i < WORKER_COUNT; i++) {
		executor.ScheduleTask(make_uniq<PausedExecutorTask>(executor, remaining, started, resume));
	}

	auto start_status = all_started.wait_for(std::chrono::seconds(30));
	if (start_status != std::future_status::ready) {
		release.set_value();
	}
	REQUIRE(start_status == std::future_status::ready);

	// The queue is empty and all four tasks are held while the worker pool is resized.
	finished = std::async(std::launch::async, [&] { executor.WorkOnTasks(); });
	resized = std::async(std::launch::async, [&] {
		resize_started.set_value();
		return con.Query("SET threads=1");
	});
	resizing.wait();
	const auto resize_while_paused = resized.wait_for(std::chrono::milliseconds(10));
	release.set_value();

	REQUIRE(resize_while_paused == std::future_status::timeout);
	REQUIRE_NO_FAIL(resized.get());
	REQUIRE(finished.wait_for(std::chrono::seconds(30)) == std::future_status::ready);
	finished.get();
}

TEST_CASE("TaskExecutor runs exactly one of ExecuteTask or Cancel for every scheduled task") {
	static constexpr int TASK_COUNT = 64;

	DuckDB db;
	Connection con {db};
	std::atomic<int> executed {0};
	std::atomic<int> cancelled {0};
	{
		TaskExecutor executor {*con.context};
		for (auto i = 0; i < TASK_COUNT; i++) {
			executor.ScheduleTask(make_uniq<CountingTask>(executor, executed, cancelled));
		}
		executor.CancelAndDrain();
	}
	REQUIRE(executed + cancelled == TASK_COUNT);
}

struct SteppingTask : BaseExecutorTask {
	SteppingTask(TaskExecutor &executor, std::atomic<int> &steps, int total)
	    : BaseExecutorTask(executor), steps(steps), total(total) {
	}

	TaskExecutionResult ExecuteTaskStep() override {
		if (++steps >= total) {
			return TaskExecutionResult::TASK_FINISHED;
		}
		return TaskExecutionResult::TASK_NOT_FINISHED;
	}

	std::atomic<int> &steps;
	int total;
};

TEST_CASE("TaskExecutor drains an incremental task to completion") {
	static constexpr int STEPS = 8;

	DuckDB db;
	Connection con {db};
	std::atomic<int> steps {0};
	TaskExecutor executor {*con.context};
	executor.ScheduleTask(make_uniq<SteppingTask>(executor, steps, STEPS));
	// WorkOnTasks drains inline with PROCESS_ALL, which must loop the steps to completion
	executor.WorkOnTasks();
	REQUIRE(steps == STEPS);
}

namespace {

struct BatchTaskCounts {
	std::atomic<idx_t> executed {0};
	std::atomic<idx_t> cancelled {0};
	std::atomic<idx_t> destroyed {0};
	std::atomic<idx_t> steps {0};
};

struct BatchTask : BaseExecutorTask {
	BatchTask(TaskExecutor &executor, shared_ptr<BatchTaskCounts> counts, idx_t step_count = 1)
	    : BaseExecutorTask(executor), counts(std::move(counts)), remaining_steps(step_count) {
	}
	~BatchTask() override {
		counts->destroyed++;
	}

	TaskExecutionResult ExecuteTaskStep() override {
		counts->steps++;
		if (--remaining_steps) {
			return TaskExecutionResult::TASK_NOT_FINISHED;
		}
		counts->executed++;
		return TaskExecutionResult::TASK_FINISHED;
	}
	void Cancel() override {
		counts->cancelled++;
	}

	shared_ptr<BatchTaskCounts> counts;
	idx_t remaining_steps;
};

struct FailingBatchTask : BatchTask {
	using BatchTask::BatchTask;

	TaskExecutionResult ExecuteTaskStep() override {
		counts->executed++;
		throw std::runtime_error("injected batch execution failure");
	}
	void Cancel() override {
		counts->cancelled++;
		throw std::runtime_error("injected batch cancellation failure");
	}
};

struct FailingCancellationTask : BatchTask {
	using BatchTask::BatchTask;

	void Cancel() override {
		counts->cancelled++;
		throw std::runtime_error("injected cancellation failure");
	}
};

struct FailingTaskStartState : ClientContextState {
	FailingTaskStartState(idx_t fail_at, bool non_std_error) : fail_at(fail_at), non_std_error(non_std_error) {
	}

	void OnTaskStart(Context &) override {
		if (++starts != fail_at) {
			return;
		}
		if (non_std_error) {
			throw idx_t(42);
		}
		throw InvalidInputException("injected task-start failure");
	}

	idx_t starts = 0;
	idx_t fail_at;
	bool non_std_error;
};

} // namespace

TEST_CASE("TaskExecutor drains empty, single and multi-task batches", "[api][task_batch]") {
	DuckDB db;
	Connection con(db);
#ifndef DUCKDB_NO_THREADS
	REQUIRE_NO_FAIL(con.Query("SET threads=4"));
	REQUIRE_NO_FAIL(con.Query("SET async_threads=2"));
#else
	REQUIRE_NO_FAIL(con.Query("SET threads=1"));
	REQUIRE_NO_FAIL(con.Query("SET async_threads=0"));
#endif
	REQUIRE_NO_FAIL(con.Query("SET scheduler_process_partial=true"));
	for (auto pool : {TaskSchedulerType::REGULAR, TaskSchedulerType::ASYNC}) {
		for (idx_t task_count : {0, 1, 64, 1025}) {
			auto counts = make_shared_ptr<BatchTaskCounts>();
			{
				TaskExecutor executor(*con.context, pool);
				vector<unique_ptr<BaseExecutorTask>> tasks;
				for (idx_t i = 0; i < task_count; i++) {
					tasks.push_back(make_uniq<BatchTask>(executor, counts, 3));
				}
				executor.ScheduleTasks(std::move(tasks));
				executor.WorkOnTasks();
				REQUIRE(counts->executed == task_count);
				REQUIRE(counts->cancelled == 0);
				REQUIRE(counts->steps == task_count * 3);
			}
		}
	}
}

TEST_CASE("TaskExecutor drains batch execution and cancellation failures", "[api][task_batch]") {
	DuckDB db;
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("SET threads=1"));
	auto counts = make_shared_ptr<BatchTaskCounts>();
	TaskExecutor executor(*con.context);
	vector<unique_ptr<BaseExecutorTask>> tasks;
	tasks.push_back(make_uniq<FailingBatchTask>(executor, counts));
	for (idx_t i = 1; i < 64; i++) {
		tasks.push_back(make_uniq<BatchTask>(executor, counts));
	}
	executor.ScheduleTasks(std::move(tasks));
	SECTION("Execution failure retires the remainder") {
		REQUIRE_THROWS(executor.WorkOnTasks());
		REQUIRE(counts->executed == 1);
		REQUIRE(counts->cancelled == 63);
	}
	SECTION("Cancellation failure still drains the batch") {
		REQUIRE_NOTHROW(executor.CancelAndDrain());
		REQUIRE(counts->executed == 0);
		REQUIRE(counts->cancelled == 64);
	}
	REQUIRE(executor.HasError());
	REQUIRE(counts->destroyed == 64);
}

TEST_CASE("TaskExecutor retires work before counting a failed task-start notification", "[api][task_batch]") {
	DuckDB db;
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("SET threads=1"));
	auto &registered_state = con.context->GetContext().GetRegisteredState();
	for (idx_t failed_start : {1, 2}) {
		for (bool non_std_error : {false, true}) {
			for (bool cancel_throws : {false, true}) {
				CAPTURE(failed_start, non_std_error, cancel_throws);
				auto counts = make_shared_ptr<BatchTaskCounts>();
				auto listener = make_shared_ptr<FailingTaskStartState>(failed_start, non_std_error);
				registered_state.Insert("failing-task-start", listener);
				TaskExecutor executor(*con.context);
				if (cancel_throws) {
					executor.ScheduleTask(make_uniq<FailingCancellationTask>(executor, counts, 3));
				} else {
					executor.ScheduleTask(make_uniq<BatchTask>(executor, counts, 3));
				}
				shared_ptr<Task> task;
				REQUIRE(executor.GetTask(task));
				if (failed_start == 2) {
					REQUIRE(task->Execute(TaskExecutionMode::PROCESS_PARTIAL) ==
					        TaskExecutionResult::TASK_NOT_FINISHED);
				}
				REQUIRE(task->Execute(TaskExecutionMode::PROCESS_PARTIAL) == TaskExecutionResult::TASK_ERROR);
				REQUIRE(listener->starts == failed_start);
				REQUIRE(counts->steps == failed_start - 1);
				REQUIRE(counts->executed == 0);
				REQUIRE(counts->cancelled == 1);
				REQUIRE(executor.HasError());
				const auto expected_error =
				    non_std_error ? "Unknown exception during task execution" : "injected task-start failure";
				REQUIRE(executor.GetError().RawMessage() == expected_error);
				REQUIRE_NOTHROW(executor.CancelAndDrain());
				// Draining must observe retirement even while another thread still holds the wrapper.
				REQUIRE(counts->destroyed == 0);
				task.reset();
				REQUIRE(counts->destroyed == 1);
				REQUIRE(counts->cancelled == 1);
				registered_state.Remove("failing-task-start");
			}
		}
	}
}

#ifndef DUCKDB_NO_THREADS
TEST_CASE("TaskExecutor accepts concurrent batch submissions", "[api][task_batch]") {
	DuckDB db;
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("SET threads=8"));
	auto counts = make_shared_ptr<BatchTaskCounts>();
	TaskExecutor executor(*con.context);
	vector<std::thread> producers;
	for (idx_t p = 0; p < 4; p++) {
		producers.emplace_back([&] {
			for (idx_t batch = 0; batch < 16; batch++) {
				vector<unique_ptr<BaseExecutorTask>> tasks;
				for (idx_t i = 0; i < 64; i++) {
					tasks.push_back(make_uniq<BatchTask>(executor, counts));
				}
				executor.ScheduleTasks(std::move(tasks));
			}
		});
	}
	for (auto &producer : producers) {
		producer.join();
	}
	executor.WorkOnTasks();
	REQUIRE(counts->executed == 4 * 16 * 64);
	REQUIRE(counts->cancelled == 0);
}
#endif
