#include "duckdb/parallel/pipeline_event.hpp"
#include "duckdb/execution/executor.hpp"

namespace duckdb {

bool ScanGroup::TryStart(const InterruptState &interrupt, bool wait_for_sample) {
	lock_guard<mutex> guard(lock);
	if (active < workers && (first_finished || !wait_for_sample)) {
		active++;
		return true;
	}
	waiting.push_back(interrupt);
	return false;
}

void ScanGroup::Finish() {
	vector<InterruptState> ready;
	{
		lock_guard<mutex> guard(lock);
		D_ASSERT(active);
		active--;
		first_finished = true;
		// The first completion may also release helpers that waited despite an idle slot.
		while (active < workers && !waiting.empty()) {
			ready.push_back(waiting.front());
			waiting.pop_front();
			active++;
		}
	}
	for (auto &task : ready) {
		task.Callback();
	}
}

PipelineEvent::PipelineEvent(shared_ptr<Pipeline> pipeline_p) : BasePipelineEvent(std::move(pipeline_p)) {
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

} // namespace duckdb
