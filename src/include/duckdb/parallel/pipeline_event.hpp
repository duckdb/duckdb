//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/parallel/pipeline_event.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/parallel/base_pipeline_event.hpp"

namespace duckdb {

//! A PipelineEvent is responsible for scheduling a pipeline
class PipelineEvent : public BasePipelineEvent {
public:
	explicit PipelineEvent(shared_ptr<Pipeline> pipeline);

public:
	//! Group sibling scans on the initial schedule before wiring event dependencies.
	static void GroupScanEvents(const PipelineSchedule &schedule, vector<shared_ptr<Event>> &events, idx_t threads);
	//! Submit the pipeline's task count once its dependencies are satisfied. Grouped events may defer tasks.
	virtual void ScheduleScanTasks(idx_t count);
	void Schedule() override;
	bool AutoFinishWithoutTasks() const override;
	void FinishEvent() override;
};

} // namespace duckdb
