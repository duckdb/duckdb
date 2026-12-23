//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/parallel/pipeline_event.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/parallel/base_pipeline_event.hpp"
#include "duckdb/common/deque.hpp"

namespace duckdb {

//! Independent scans sharing a sink may keep local state while blocked on I/O.
class ScanGroup {
public:
	ScanGroup(idx_t workers_p, idx_t scan_count_p) : workers(workers_p), scan_count(scan_count_p) {
	}

	bool TryStart(const InterruptState &interrupt, bool wait_for_sample);
	void Finish();

	const idx_t workers;
	const idx_t scan_count;

private:
	mutex lock;
	idx_t active = 0;
	bool first_finished = false;
	deque<InterruptState> waiting;
};

//! A PipelineEvent is responsible for scheduling a pipeline
class PipelineEvent : public BasePipelineEvent {
public:
	explicit PipelineEvent(shared_ptr<Pipeline> pipeline);

public:
	void Schedule() override;
	bool AutoFinishWithoutTasks() const override;
	void FinishEvent() override;

	//! Independent scan pipelines released by the same initialization event.
	shared_ptr<ScanGroup> scan_group;
};

} // namespace duckdb
