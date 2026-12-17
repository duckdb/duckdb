#include "duckdb/parallel/pipeline_event.hpp"
#include "duckdb/execution/executor.hpp"

namespace duckdb {

bool ScanGroup::TryStart(const InterruptState &interrupt) {
	lock_guard<mutex> guard(lock);
	if (active < workers) {
		active++;
		return true;
	}
	waiting.push_back(interrupt);
	return false;
}

void ScanGroup::Finish() {
	InterruptState next;
	{
		lock_guard<mutex> guard(lock);
		D_ASSERT(active);
		if (waiting.empty()) {
			active--;
			return;
		}
		// Transfer the slot directly to the oldest waiter.
		next = waiting.front();
		waiting.pop_front();
	}
	next.Callback();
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
