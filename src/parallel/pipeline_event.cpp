#include "duckdb/parallel/pipeline_event.hpp"
#include "duckdb/execution/executor.hpp"
#include "duckdb/common/deque.hpp"
#include "duckdb/parallel/pipeline_executor.hpp"

namespace duckdb {

PipelineEvent::PipelineEvent(shared_ptr<Pipeline> pipeline_p) : BasePipelineEvent(std::move(pipeline_p)) {
}

void PipelineEvent::ScheduleScanTasks(idx_t count) {
	auto event = shared_from_this();
	vector<shared_ptr<Task>> tasks;
	for (idx_t i = 0; i < count; i++) {
		tasks.push_back(make_uniq<PipelineTask>(*pipeline, event));
	}
	SetTasks(std::move(tasks));
}

void PipelineEvent::Schedule() {
	auto event = shared_from_this();
	auto &executor = pipeline->executor;
	try {
		pipeline->Schedule(event);
		D_ASSERT(total_tasks > 0 || pipeline->IsExternalInput());
	} catch (std::exception &ex) {
		executor.PushError(ErrorData(ex));
	} catch (...) { // LCOV_EXCL_START
		executor.PushError(ErrorData("Unknown exception while calling pipeline->Schedule(event)!"));
	} // LCOV_EXCL_STOP
}

bool PipelineEvent::AutoFinishWithoutTasks() const {
	return !pipeline->IsExternalInput();
}

void PipelineEvent::FinishEvent() {
}

namespace {
//! One budget per group of scan events released by the same aggregate initialization.
class ScanTaskGroup {
public:
	ScanTaskGroup(idx_t threads, idx_t branches) : available(threads), unregistered(branches) {
	}

	struct Pending {
		weak_ptr<Event> event;
		idx_t remaining;
	};

	void Register(const shared_ptr<Event> &event, idx_t count) {
		lock_guard<mutex> guard(lock);
		first.push_back({event, 1});
		if (count > 1) {
			helpers.push_back({event, count - 1});
		}
		D_ASSERT(unregistered > 0);
		unregistered--;
	}

	shared_ptr<Event> Take(bool release) {
		lock_guard<mutex> guard(lock);
		if (release) {
			available++;
		}
		// Give each scan a first task before distributing additional tasks round-robin.
		if (!available || (first.empty() && (unregistered || helpers.empty()))) {
			return nullptr;
		}
		auto &queue = first.empty() ? helpers : first;
		auto front = queue.front();
		queue.pop_front();
		if (--front.remaining) {
			queue.push_back(front);
		}
		available--;
		return front.event.lock();
	}

private:
	mutex lock;
	idx_t available;
	idx_t unregistered;
	deque<Pending> first;
	deque<Pending> helpers;
};

class SharedScanTask : public PipelineTask {
public:
	SharedScanTask(Pipeline &pipeline_p, shared_ptr<Event> event_p, shared_ptr<ScanTaskGroup> pool_p)
	    : PipelineTask(pipeline_p, std::move(event_p)), pool(std::move(pool_p)) {
	}

	static void Dispatch(const shared_ptr<ScanTaskGroup> &pool, bool release) {
		while (auto next = pool->Take(release)) {
			release = false;
			auto &scan = next->Cast<PipelineEvent>();
			auto &executor = scan.pipeline->executor;
			auto &scheduler = TaskScheduler::GetScheduler(scan.pipeline->GetClientContext());
			scheduler.ScheduleTask(executor.GetToken(), make_shared_ptr<SharedScanTask>(*scan.pipeline, next, pool));
		}
	}

	TaskExecutionResult ExecuteTask(TaskExecutionMode mode) override {
		auto result = PipelineTask::ExecuteTask(mode);
		// A blocked or yielding task retains its local sink state and its slot.
		if (result == TaskExecutionResult::TASK_FINISHED) {
			Dispatch(pool, true);
		}
		return result;
	}

private:
	shared_ptr<ScanTaskGroup> pool;
};

class SharedScanEvent : public PipelineEvent {
public:
	SharedScanEvent(shared_ptr<Pipeline> source, shared_ptr<ScanTaskGroup> pool_p)
	    : PipelineEvent(std::move(source)), pool(std::move(pool_p)) {
	}

	void ScheduleScanTasks(idx_t count) override {
		// Account for deferred tasks before the scheduler can finish the event.
		total_tasks = count;
		pool->Register(shared_from_this(), count);
		SharedScanTask::Dispatch(pool, false);
	}

private:
	shared_ptr<ScanTaskGroup> pool;
};

} // namespace

void PipelineEvent::ShareScanSlots(const PipelineSchedule &schedule, vector<shared_ptr<Event>> &events, idx_t threads) {
	unordered_map<idx_t, vector<idx_t>> groups;
	for (idx_t i = 0; i < schedule.stages.size(); i++) {
		auto &stage = schedule.stages[i];
		if (stage.type != PipelineScheduleStageType::EXECUTE || stage.dependencies.size() != 1 ||
		    !stage.analysis_dependencies.empty()) {
			continue;
		}
		auto init = stage.dependencies[0];
		auto &pipeline = *stage.pipeline;
		auto sink = pipeline.GetSink();
		auto source = pipeline.GetSource();
		if (schedule.stages[init].type != PipelineScheduleStageType::INITIALIZE || pipeline.IsExternalInput() ||
		    pipeline.HasDataflowDependencies() || !source || source->type != PhysicalOperatorType::TABLE_SCAN ||
		    !sink || sink->type != PhysicalOperatorType::HASH_GROUP_BY || sink->RequiredPartitionInfo().AnyRequired() ||
		    schedule.stages[init].pipeline->GetSink().get() != sink.get()) {
			continue;
		}
		groups[init].push_back(i);
	}
	for (auto &group : groups) {
		if (group.second.size() < 2) {
			continue;
		}
		auto pool = make_shared_ptr<ScanTaskGroup>(threads, group.second.size());
		for (auto idx : group.second) {
			events[idx] = make_shared_ptr<SharedScanEvent>(schedule.stages[idx].pipeline, pool);
		}
	}
}

} // namespace duckdb
