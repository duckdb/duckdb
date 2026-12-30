#include "catch.hpp"
#include "result_wait_helpers.hpp"
#include "test_helpers.hpp"
#include "duckdb/execution/executor.hpp"
#include "duckdb/function/scalar_function.hpp"
#include "duckdb/parallel/event.hpp"
#include "duckdb/parallel/executor_task.hpp"
#include "duckdb/parser/parsed_data/create_scalar_function_info.hpp"

#include <thread>

namespace duckdb {

#ifndef DUCKDB_NO_THREADS
namespace {

struct GrowingEvent : public Event {
	explicit GrowingEvent(Executor &executor) : Event(executor) {
	}

	void Schedule() override;
	void FinishEvent() override {
		finished_early = finished_early || executed_tasks != created_tasks;
		finish_count++;
	}

	atomic<idx_t> created_tasks {0};
	atomic<idx_t> executed_tasks {0};
	atomic<idx_t> finish_count {0};
	atomic<bool> finished_early {false};
};

struct GrowingTask : public ExecutorTask {
	GrowingTask(Executor &executor, shared_ptr<Event> event_p, idx_t remaining_tasks)
	    : ExecutorTask(executor, std::move(event_p)), remaining_tasks(remaining_tasks) {
		event->Cast<GrowingEvent>().created_tasks++;
	}

	TaskExecutionResult ExecuteTask(TaskExecutionMode) override {
		if (remaining_tasks > 0) {
			vector<shared_ptr<Task>> tasks;
			tasks.push_back(make_shared_ptr<GrowingTask>(executor, event, remaining_tasks - 1));
			event->AddTasks(std::move(tasks));
		}
		event->Cast<GrowingEvent>().executed_tasks++;
		event->FinishTask();
		return TaskExecutionResult::TASK_FINISHED;
	}

	const idx_t remaining_tasks;
};

void GrowingEvent::Schedule() {
	vector<shared_ptr<Task>> tasks;
	for (idx_t chain = 0; chain < 3; chain++) {
		tasks.push_back(make_shared_ptr<GrowingTask>(executor, shared_from_this(), chain));
	}
	SetTasks(std::move(tasks));
}

void RunGrowingEvents(DataChunk &args, ExpressionState &, Vector &result) {
	auto &executor = *Executor::GetCurrent();
	Deadline deadline;
	for (idx_t round = 0; round < 500; round++) {
		vector<shared_ptr<GrowingEvent>> events;
		for (idx_t i = 0; i < 32; i++) {
			events.push_back(make_shared_ptr<GrowingEvent>(executor));
			events.back()->Schedule();
		}
		for (auto &event : events) {
			while (event->finish_count == 0) {
				if (deadline.Passed()) {
					throw InvalidInputException("an event did not finish");
				}
				std::this_thread::yield();
			}
			if (event->finished_early || event->finish_count != 1) {
				throw InvalidInputException("an event finished before its tasks");
			}
		}
	}
	result.Reference(args.data[0]);
}

struct CountingEvent : public Event {
	explicit CountingEvent(Executor &executor) : Event(executor) {
	}

	void Schedule() override {
	}
	void FinishEvent() override {
		finish_count++;
	}
	void Start(idx_t task_count) {
		finished = false;
		finish_count = 0;
		finished_tasks = 0;
		total_tasks = task_count;
	}
	void AddTask() {
		total_tasks++;
	}

	atomic<idx_t> finish_count {0};
};

void WaitForRound(const atomic<idx_t> &current_round, idx_t round) {
	for (idx_t spins = 0; current_round != round; spins++) {
		if (spins > 10000) {
			std::this_thread::yield();
		}
	}
}

} // namespace

TEST_CASE("An event finishes once, after the tasks that its tasks added", "[event_tasks]") {
	DuckDB db;
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("SET threads=8"));
	ScalarFunction function("run_growing_events", {LogicalType::BIGINT}, LogicalType::BIGINT, RunGrowingEvents);
	function.SetStability(FunctionStability::VOLATILE);
	CreateScalarFunctionInfo info(std::move(function));
	con.context->RegisterFunction(info);
	auto result = con.Query("SELECT run_growing_events(i) FROM range(1) t(i)");
	REQUIRE(CHECK_COLUMN(result, 0, {0}));
}

TEST_CASE("An event finishes once when a task is added while another one finishes", "[event_tasks]") {
	DuckDB db;
	Connection con(db);
	Executor executor(*con.context);
	auto event = make_shared_ptr<CountingEvent>(executor);

	static constexpr idx_t ROUNDS = 500000;
	atomic<idx_t> started_round {0};
	atomic<idx_t> finished_round {0};
	std::thread other_thread([&]() {
		for (idx_t round = 1; round <= ROUNDS; round++) {
			WaitForRound(started_round, round);
			event->FinishTask();
			finished_round = round;
		}
	});
	idx_t wrong_rounds = 0;
	for (idx_t round = 1; round <= ROUNDS; round++) {
		event->Start(2);
		started_round = round;
		// vary the moment at which the other thread finishes its task
		for (idx_t i = 0; i < round % 256; i++) {
			std::atomic_thread_fence(std::memory_order_seq_cst);
		}
		event->AddTask();
		event->FinishTask();
		event->FinishTask();
		WaitForRound(finished_round, round);
		wrong_rounds += event->finish_count != 1;
	}
	other_thread.join();
	REQUIRE(wrong_rounds == 0);
}
#endif

} // namespace duckdb
