//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/multi_file/multi_file_input_state.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/atomic.hpp"
#include "duckdb/common/condition_variable.hpp"
#include "duckdb/common/shared_ptr.hpp"
#include "duckdb/common/multi_file/pending_input.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/common/serializer/async_memory_governor.hpp"
#include "duckdb/parallel/interrupt.hpp"

namespace duckdb {
class ClientContext;
struct TableFunctionInput;
class MultiFileInputState;

//! The admission of one file to have input read ahead of its scans. Holds the memory charge of that input until it is
//! destroyed, which is when the scans of the file are done and no longer hold its buffers
class MultiFileInputPermit {
public:
	MultiFileInputPermit(shared_ptr<MultiFileInputState> state, idx_t charge, bool uncharged);
	~MultiFileInputPermit();
	MultiFileInputPermit(const MultiFileInputPermit &) = delete;
	MultiFileInputPermit &operator=(const MultiFileInputPermit &) = delete;

	//! The file has handed out its last scan: no more input is read for it. Its scans still hold what was read, so
	//! the charge stays. Returns whether this was news, in which case the caller calls InputAdvanced of the state
	//! once it holds no lock: a file that waits for an admission may now be the only one that reads
	bool FinishReading();

private:
	shared_ptr<MultiFileInputState> state;
	const idx_t charge;
	//! Whether the file was admitted without room in the budget
	const bool uncharged;
	//! Whether input is still read for the file
	atomic<bool> reading {true};
};

//! What a file and the scans that were handed out for it share. The admission of the file is returned when the file
//! is closed and the last of those scans is gone, since the scans hold the input that was read ahead
struct MultiFileInputHold {
	shared_ptr<MultiFileInputPermit> permit;
};

//! Wakes the scans that wait for input a scan state returned when it was destroyed. Declared ahead of that state by
//! its owner: a thread whose pipeline is finished does not ask for another scan, and nobody else would wake them
struct MultiFileReleasedInput {
	~MultiFileReleasedInput();
	shared_ptr<MultiFileInputState> state;
};

//! Shared by the threads of a multi-file scan whose readers wait for input, see PendingInput. Admits files to read
//! input ahead of their scans within a memory budget, and wakes the scans that wait for input
class MultiFileInputState : public InputListener, public enable_shared_from_this<MultiFileInputState> {
public:
	//! Without a governor the budget is fixed
	MultiFileInputState(unique_ptr<ManagedAsyncMemoryGovernor> governor, idx_t fixed_budget);
	~MultiFileInputState() override;

	static shared_ptr<MultiFileInputState> Create(ClientContext &context);

public:
	//! Admit a file with the given charge. A file is admitted without room in the budget when no admitted file reads
	//! input anymore and at most one file was admitted that way before it: the scan makes progress whatever the
	//! budget is, and the next file is read while the last scans of the one before it finish. Any other file is
	//! admitted when its charge and the charges of the admitted files but those fit the budget. The admitted
	//! charges exceed the budget by two files at most: one that reads, and one whose last scans run.
	//! Returns null when it does not fit: the caller tries again once a permit was released or finished reading
	shared_ptr<MultiFileInputPermit> TryAdmit(idx_t charge);
	//! The charges of the permits that are alive
	idx_t AdmittedBytes() const;
	//! The number of permits that are alive
	idx_t AdmittedFiles() const;
	//! The number of permits that are alive and have not finished reading
	idx_t ReadingFiles() const;
	//! The most AdmittedBytes has been
	idx_t PeakAdmittedBytes() const;

	//! Counts whatever a waiting scan may be waiting for: input that was read, a file that was opened, a permit that
	//! was released. Wakes the scans that wait
	void InputAdvanced() override;
	//! Takes note that a file can hand out scans again. The scans that wait are woken by FlushReleased, which a
	//! thread of the scan calls once it holds no lock: waking them takes the lock of the executor
	void InputReleased() override;
	//! Wakes the scans that wait if input was returned since the last call. Returns whether it was
	bool FlushReleased();
	bool HasReleasedInput() const {
		return input_released.load();
	}
	//! Read before looking for work. A scan only waits when this has not changed since
	idx_t Epoch() const;
	//! Park the scan task until InputAdvanced is called, unless it was called since the given epoch was read. Returns
	//! false when nothing was parked: the caller looks for work again, or waits with Wait
	bool TryPark(TableFunctionInput &input, idx_t epoch);
	//! Block the calling thread until InputAdvanced is called, for a scan that cannot be parked. Nothing tells a
	//! blocked thread that its query was interrupted, so it looks every now and then, and throws if it was
	void Wait(ClientContext &context, idx_t epoch);

private:
	//! How often a thread that waits looks whether its query was interrupted
	static constexpr idx_t INTERRUPT_CHECK_MS = 100;

	friend class MultiFileInputPermit;
	void Release(idx_t charge, bool uncharged, bool reading);
	void FinishReading();

private:
	mutable mutex lock;
	unique_ptr<ManagedAsyncMemoryGovernor> governor;
	const idx_t fixed_budget;
	idx_t admitted_bytes = 0;
	idx_t admitted_files = 0;
	//! The admitted files that input is still read for
	idx_t reading_files = 0;
	idx_t peak_admitted_bytes = 0;
	//! The charges of the files that were admitted without room in the budget, which the budget does not have to
	//! cover: one that reads and one whose last scans run, at most
	idx_t uncharged_bytes = 0;
	idx_t uncharged_files = 0;

	//! Changed under the lock of the parked scans, so that a scan does not park after the change it waits for
	atomic<idx_t> epoch {0};
	//! Whether input was returned that the scans that wait were not woken for yet
	atomic<bool> input_released {false};
	StateWithBlockableTasks parked_scans;
	mutex wait_lock;
	condition_variable input_advanced;
};

} // namespace duckdb
