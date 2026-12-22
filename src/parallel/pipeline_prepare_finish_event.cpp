#include "duckdb/parallel/pipeline_prepare_finish_event.hpp"

#include "duckdb/parallel/task_scheduler.hpp"

namespace duckdb {

PipelinePrepareFinishEvent::PipelinePrepareFinishEvent(shared_ptr<Pipeline> pipeline_p)
    : BasePipelineEvent(std::move(pipeline_p)) {
}

class PipelinePreFinishTask : public ExecutorTask {
public:
	explicit PipelinePreFinishTask(Pipeline &pipeline_p, shared_ptr<Event> event_p)
	    : ExecutorTask(pipeline_p.executor, std::move(event_p)), pipeline(pipeline_p) {
	}

	Pipeline &pipeline;

public:
	TaskExecutionResult ExecuteTask(TaskExecutionMode mode) override {
		pipeline.PrepareFinalize();
		event->FinishTask();
		return TaskExecutionResult::TASK_FINISHED;
	}

	string TaskType() const override {
		return "PipelinePreFinishTask";
	}
};

//! Combines the LocalSinkStates that the pipelines of a shared sink have parked, then prepares the finalize
class PipelineCombineParkedTask : public ExecutorTask {
public:
	PipelineCombineParkedTask(Pipeline &pipeline_p, shared_ptr<Event> event_p, atomic<idx_t> &active_tasks_p)
	    : ExecutorTask(pipeline_p.executor, std::move(event_p)), pipeline(pipeline_p), active_tasks(active_tasks_p) {
	}

	Pipeline &pipeline;
	atomic<idx_t> &active_tasks;

public:
	TaskExecutionResult ExecuteTask(TaskExecutionMode mode) override {
		while (pipeline.CombineParkedLocalSinkState()) {
		}
		if (--active_tasks == 0) {
			pipeline.PrepareFinalize();
		}
		event->FinishTask();
		return TaskExecutionResult::TASK_FINISHED;
	}

	string TaskType() const override {
		return "PipelineCombineParkedTask";
	}
};

void PipelinePrepareFinishEvent::Schedule() {
	vector<shared_ptr<Task>> tasks;
	const auto parked_states = pipeline->ParkedLocalSinkStateCount();
	if (parked_states == 0) {
		tasks.push_back(make_uniq<PipelinePreFinishTask>(*pipeline, shared_from_this()));
	} else {
		auto &scheduler = TaskScheduler::GetScheduler(pipeline->GetClientContext());
		const auto task_count = MinValue<idx_t>(parked_states, NumericCast<idx_t>(scheduler.NumberOfThreads()));
		active_tasks = task_count;
		for (idx_t i = 0; i < task_count; i++) {
			tasks.push_back(make_uniq<PipelineCombineParkedTask>(*pipeline, shared_from_this(), active_tasks));
		}
	}
	SetTasks(std::move(tasks));
}

void PipelinePrepareFinishEvent::FinishEvent() {
}

} // namespace duckdb
