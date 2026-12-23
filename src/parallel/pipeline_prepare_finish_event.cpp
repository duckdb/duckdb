#include "duckdb/parallel/pipeline_prepare_finish_event.hpp"

#include "duckdb/parallel/task_scheduler.hpp"

namespace duckdb {

PipelinePrepareFinishEvent::PipelinePrepareFinishEvent(shared_ptr<Pipeline> pipeline_p)
    : BasePipelineEvent(std::move(pipeline_p)) {
}

//! Combines the LocalSinkStates that the pipelines of a shared sink have parked (if any)
class PipelinePreFinishTask : public ExecutorTask {
public:
	explicit PipelinePreFinishTask(Pipeline &pipeline_p, shared_ptr<Event> event_p)
	    : ExecutorTask(pipeline_p.executor, std::move(event_p)), pipeline(pipeline_p) {
	}

	Pipeline &pipeline;

public:
	TaskExecutionResult ExecuteTask(TaskExecutionMode mode) override {
		while (pipeline.CombineParkedLocalSinkState()) {
		}
		event->FinishTask();
		return TaskExecutionResult::TASK_FINISHED;
	}

	string TaskType() const override {
		return "PipelinePreFinishTask";
	}
};

void PipelinePrepareFinishEvent::Schedule() {
	auto &scheduler = TaskScheduler::GetScheduler(pipeline->GetClientContext());
	const auto parked_states = pipeline->ParkedLocalSinkStateCount();
	const auto task_count =
	    MaxValue<idx_t>(MinValue<idx_t>(parked_states, NumericCast<idx_t>(scheduler.NumberOfThreads())), 1);
	vector<shared_ptr<Task>> tasks;
	for (idx_t i = 0; i < task_count; i++) {
		tasks.push_back(make_uniq<PipelinePreFinishTask>(*pipeline, shared_from_this()));
	}
	SetTasks(std::move(tasks));
}

void PipelinePrepareFinishEvent::FinishEvent() {
	pipeline->PrepareFinalize();
}

} // namespace duckdb
