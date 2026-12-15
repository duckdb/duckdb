//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/parallel/scan_read_ahead.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/common.hpp"
#include "duckdb/common/atomic.hpp"
#include "duckdb/common/error_data.hpp"
#include "duckdb/common/limits.hpp"
#include "duckdb/common/map.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/common/condition_variable.hpp"
#include "duckdb/common/optional.hpp"
#include "duckdb/common/deque.hpp"
#include "duckdb/common/vector.hpp"
#include "duckdb/common/serializer/async_memory_governor.hpp"
#include "duckdb/parallel/async_result.hpp"
#include "duckdb/parallel/interrupt.hpp"
#include "duckdb/parallel/task_executor.hpp"
#include "duckdb/common/optional_idx.hpp"

#include <functional>

namespace duckdb {
class ClientContext;
struct TableFunctionInput;
class ScanReadAhead;
class ScanAffinityQueue;
class TemporaryMemoryState;
struct ScanReadAheadJob;

class ReadAheadJobCompletion {
public:
	explicit ReadAheadJobCompletion(shared_ptr<TaskExecutor> executor_p);
	~ReadAheadJobCompletion();

public:
	//! Arm the completion for one I/O task, only called before the job becomes visible to other threads
	void AddIOTask();
	//! Mark one I/O task as completed, waking the scan task when it was the last one
	void FinishIOTask();
	//! Try to park the calling scan task until the job's I/O completes, the last I/O task to finish wakes it.
	bool TryPark(const InterruptState &interrupt_state);
	//! Try to park the scan task through the table function's interrupt state, setting BLOCKED on success
	bool TryPark(TableFunctionInput &data_p);
	//! Block until the job's I/O completed, running scheduled I/O inline so progress does not depend on pool threads
	void WaitForIO();

private:
	friend class ScanReadAhead;
	//! Affinity completion owns the job until publication; the job must not own this completion and form a cycle.
	void OwnJob(ScanReadAhead &read_ahead, unique_ptr<ScanReadAheadJob> job);

private:
	friend class ReadAheadIOTask;
	//! Executor holding the scheduled I/O, waiters drain it inline
	shared_ptr<TaskExecutor> executor;
	atomic<idx_t> pending_io_tasks;
	//! Holds the scan task parked on this job's I/O
	StateWithBlockableTasks parked_scan;
	optional_ptr<ScanReadAhead> read_ahead;
	unique_ptr<ScanReadAheadJob> ready_job;
};

//! Base of the job types driven by ScanReadAhead
struct ScanReadAheadJob {
	virtual ~ScanReadAheadJob();
	//! Called once after reads finish to resolve placement; may release discovery-only references.
	virtual optional_idx ResolveAffinity() {
		return optional_idx();
	}
	virtual idx_t GetMemoryUsage() const {
		return 0;
	}

	//! Settle in-flight I/O
	void SettleIO() {
		if (io_completion) {
			io_completion->WaitForIO();
			io_completion.reset();
		}
	}

	//! Batch index of this job, drives ordered queue admission.
	//! Ordered producers must assign batch indexes densely from 0 in claim order
	idx_t batch_index = 0;
	//! Completion of the job's scheduled I/O
	shared_ptr<ReadAheadJobCompletion> io_completion;
	//! Budget charge for this job's I/O and scan metadata
	idx_t budget_charge = 0;
	//! Rows covered by this job, if the reader knows its cardinality.
	optional_idx row_count;

protected:
	//! Derived destructors must settle I/O before destroying any state referenced by pending reads.
	ScanReadAheadJob() = default;

private:
	ScanReadAheadJob(const ScanReadAheadJob &) = delete;
	ScanReadAheadJob &operator=(const ScanReadAheadJob &) = delete;
	friend class ScanReadAhead;
	idx_t producer_shard = 0;
};

//! Wraps job-specific state so in-flight I/O is settled before that state is destroyed
template <class JOB_STATE>
struct ScanReadAheadJobWrapper final : public ScanReadAheadJob, public JOB_STATE {
	~ScanReadAheadJobWrapper() override {
		SettleIO();
	}
};

//! Pool of scan states handed back by finished jobs, recycled so learned scan state carries over to later jobs
template <class STATE>
class ScanStatePool {
public:
	void Push(unique_ptr<STATE> state) {
		annotated_lock_guard<annotated_mutex> guard(lock);
		states.push_back(std::move(state));
	}
	//! Pop a recycled state, returns null when none is available
	unique_ptr<STATE> TryPop() {
		annotated_lock_guard<annotated_mutex> guard(lock);
		if (states.empty()) {
			return nullptr;
		}
		auto state = std::move(states.back());
		states.pop_back();
		return state;
	}
	//! Take every pooled state
	vector<unique_ptr<STATE>> TakeAll() {
		annotated_lock_guard<annotated_mutex> guard(lock);
		return std::move(states);
	}

private:
	annotated_mutex lock;
	vector<unique_ptr<STATE>> states DUCKDB_GUARDED_BY(lock);
};

//! Reserves the memory of the files a scan holds open with the temporary memory manager
class ReadAheadOpenFileMemory {
public:
	explicit ReadAheadOpenFileMemory(ClientContext &context);
	~ReadAheadOpenFileMemory();

	//! Charge a file that is about to be opened. Returns false if the reservation does not cover it, unless forced
	bool TryCharge(idx_t memory, bool force);
	void Release(idx_t memory);

private:
	ClientContext &context;
	mutex lock;
	//! Registered once the first file with a memory cost is charged
	unique_ptr<TemporaryMemoryState> memory_state;
	idx_t charged = 0;
};

//! Counts one file against the open file budget of all scans until destroyed, and holds the reservation of its memory
class ReadAheadOpenFile {
public:
	ReadAheadOpenFile();
	ReadAheadOpenFile(shared_ptr<ReadAheadOpenFileMemory> reservation, idx_t memory);
	~ReadAheadOpenFile();
	ReadAheadOpenFile(const ReadAheadOpenFile &) = delete;
	ReadAheadOpenFile &operator=(const ReadAheadOpenFile &) = delete;

	//! Files counted by all scans of the process
	static idx_t Count();

private:
	shared_ptr<ReadAheadOpenFileMemory> reservation;
	idx_t memory = 0;
};

//! Outcome of scan job acquisition
enum class ScanReadAheadAcquire : uint8_t {
	ACQUIRED,  //! a job with settled I/O is now held
	EXHAUSTED, //! every job has been produced and claimed, the scan is done
	PARKED     //! the scan task parked until work becomes ready, the caller must yield
};

enum class ScanReadAheadPolicy : uint8_t { ORDERED, AFFINITY };

//! Shares the I/O executor, budget and cancellation lifecycle between ordered and affinity scans.
//! Ordered consumers claim jobs before I/O completes and may park on the job's completion.
//! Affinity completions own unfinished jobs; consumers claim only ready jobs and park on scan progress.
class ScanReadAhead {
public:
	ScanReadAhead(ClientContext &context, ScanReadAheadPolicy policy, idx_t read_ahead_depth,
	              unique_ptr<ManagedAsyncMemoryGovernor> memory_governor, bool prefetch_enabled = true,
	              idx_t shard_count = 1, idx_t scan_concurrency = 0, optional_idx auto_row_limit = {},
	              bool has_limit = false);
	~ScanReadAhead();

	//! Create a driver with a fixed scheduling policy; prefetch also requires async threads and read_ahead_depth.
	//! -1 uses a temp-memory reservation to bound the backlog.
	//! Under LIMIT, automatic ordered scans use a row budget or grow their window on claims.
	//! Without prefetch, ordered scans need no driver; affinity scans retain their fixed assignment window.
	static unique_ptr<ScanReadAhead> Create(ClientContext &context, ScanReadAheadPolicy policy, bool prefetch = true,
	                                        idx_t shard_count = 1, idx_t scan_concurrency = 0,
	                                        optional_idx auto_row_limit = {}, bool has_limit = false);
	bool TracksRowLimit() const {
		return track_row_limit;
	}
	bool PrefetchEnabled() const {
		return prefetch_enabled;
	}

public:
	//! Claims the next job and prepares its I/O, returning pending tasks and already-prepared bytes together.
	//! Returns null when there are no more jobs to produce.
	//! Ordered callbacks must assign the job's batch index, densely from 0 in claim order.
	using ProduceJobCallback = std::function<unique_ptr<ScanReadAheadJob>(AsyncResult &io)>;

	//! Settle the claimed job's scheduled I/O, blocking until it completed, and release its budget charge
	void WaitForJob(ScanReadAheadJob &job);
	//! Acquire the next job, producing and claiming as needed; on ACQUIRED the job's I/O has been settled.
	//! On PARKED the caller retains a job to settle with WaitForJob after resumption.
	ScanReadAheadAcquire AcquireJob(ClientContext &context, TableFunctionInput &data_p,
	                                const ProduceJobCallback &claim_and_schedule, unique_ptr<ScanReadAheadJob> &job);
	//! Acquire ready work by locality, reserving estimated reader-state memory before producing jobs.
	//! On PARKED the caller holds no job and retries after resumption.
	ScanReadAheadAcquire AcquireReadyJob(ClientContext &context, TableFunctionInput &input,
	                                     const ProduceJobCallback &produce, unique_ptr<ScanReadAheadJob> &job,
	                                     idx_t local_shard, idx_t estimated_job_memory = 0);

	//! Record an error on the async executor, WakeAfterError() then wakes the parked scans to report it
	void PushError(ErrorData error);
	//! Wake every parked scan; resuming a scan takes the executor lock, so call it without holding scan locks
	void WakeAfterError();

	//! Schedule a file-open closure on the async pool, opening files ahead of decoding
	//! cancel_fn runs instead when the open is retired without running, and must settle whatever a scan waits on
	void ScheduleFileOpen(std::function<void()> open_fn, std::function<void()> cancel_fn);
	//! Whether another file may be opened when files_ahead files are already opening or open ahead of the scan
	//! and the files held open by all scans are within the open file budget
	bool CanScheduleOpen(idx_t files_ahead) const;
	//! Reserve the memory a file holds while it is open: returns nullptr if the memory is not granted. The front file
	//! of the scan is forced, so that the scan makes progress
	shared_ptr<ReadAheadOpenFile> TryReserveOpen(idx_t memory, bool force);
	//! Run one queued async task inline, returns false when none is queued
	bool TryRunPendingTask();
	//! Throw the first error recorded on the async executor, if there is one
	void ThrowIfError();
	//! Cancel the tasks that have not started yet and wait for the ones that are running. The scheduled closures
	//! reference the scan they were scheduled for, so they must not outlive it
	void CancelAndDrain();

private:
	static idx_t JobWindow(ScanReadAheadPolicy policy, idx_t read_ahead_depth, idx_t scan_concurrency);
	//! Settles the reservation taken by TryReserveSlot
	struct ProducerReservation {
		explicit ProducerReservation(ScanReadAhead &read_ahead, idx_t count, idx_t reserved_bytes_per_job)
		    : read_ahead(read_ahead), remaining(count), reserved_bytes_per_job(reserved_bytes_per_job) {
		}
		~ProducerReservation() {
			if (remaining) {
				read_ahead.active_jobs.fetch_sub(remaining);
				if (reserved_bytes_per_job) {
					read_ahead.pending_budget_charge -= remaining * reserved_bytes_per_job;
				}
			}
			--read_ahead.active_producers;
			// Ready jobs can be consumed before their producer exits; its exit can then finish an affinity scan.
			if (remaining || read_ahead.IsDone() || read_ahead.affinity) {
				read_ahead.SignalProgress(read_ahead.IsDone());
			}
		}
		void Commit() {
			D_ASSERT(remaining > 0);
			--remaining;
		}

		ScanReadAhead &read_ahead;
		idx_t remaining;
		const idx_t reserved_bytes_per_job;
	};

	//! Whether to fill the ordered queue before claiming another job.
	bool OrderedQueueNeedsMore() const;
	//! Try to produce one job into the queue.
	bool TryProduceJob(const ProduceJobCallback &claim_and_schedule);
	bool TryProduceBatch(const ProduceJobCallback &claim_and_schedule, idx_t local_shard, idx_t reserved_bytes_per_job);
	idx_t ReserveBatch(idx_t reserved_bytes_per_job);
	idx_t MinimumJobCharge() const;
	bool TryParkForProgress(TableFunctionInput &input, idx_t epoch);
	void ResumeScan(const InterruptState &interrupt_state);
	//! Consume the preparation result and establish the job's charge before scheduling any of its tasks.
	vector<unique_ptr<AsyncTask>> TakeJobIO(ScanReadAheadJob &job, AsyncResult io, idx_t reserved_job_memory = 0);
	void ScheduleReadyJob(unique_ptr<ScanReadAheadJob> job, AsyncResult io, ProducerReservation &reservation);
	//! Takes ownership of a completed job's reservation, publishing or retiring it exactly once.
	void CompleteJob(unique_ptr<ScanReadAheadJob> job);
	void RetireJob(idx_t budget_charge);
	friend class ReadAheadJobCompletion;
	friend class ReadAheadIOTask;
	//! Check if scan is done, i.e., no more jobs to do
	bool IsDone() const;
	//! Whether any thread holds a reserved slot it has not pushed a job for yet
	bool HasActiveProducers() const;
	//! Pop the oldest queued job
	unique_ptr<ScanReadAheadJob> ClaimJob();
	//! Return the memory governor's reservation once the scan is exhausted
	void ReleaseMemoryReservation();
	//! Mark the scan as done, i.e., no more jobs to produce
	void SetDone();
	//! Whether jobs are held back from admission, used to detect gaps in the batch indexes on exhaustion
	bool HasPendingJobs() const {
		lock_guard<mutex> guard(lock);
		return !pending_jobs.empty();
	}
	//! The number of jobs that may be in flight under the current budget
	idx_t ReservationDepth(idx_t pending_bytes, idx_t next_job_memory = 0) const;
	//! Refresh the grant if the next job needs more room, and log the current budget.
	void UpdateBudget(optional_ptr<const ProducerReservation> reservation = nullptr);
	//! Reserve an in-flight job slot for producing a job
	bool TryReserveSlot();
	//! Schedule the job's I/O and admit the job to the queue
	void PushJob(unique_ptr<ScanReadAheadJob> job, AsyncResult io);
	//! Release a read-ahead slot
	void ReleaseSlot();
	//! Wake a thread waiting for another thread to push a job, release a slot or finish producing, or all of them
	void SignalProgress(bool wake_all);
	//! SignalProgress for a caller that holds the lock
	void NotifyProgress(bool wake_all);
	//! Wake one waiting thread, or all of them
	void WakeWaiters(bool wake_all);
	//! Wait until the read-ahead made progress since the given epoch, or the timeout passed
	void WaitForProgress(ClientContext &context, idx_t epoch);
	idx_t ProgressEpoch() const;

private:
	//! Ordered jobs retain reader/decode state; charge at least this much, or their I/O size if larger.
	static constexpr idx_t MINIMUM_ORDERED_JOB_CHARGE = 16ULL * 1024 * 1024;
	//! How long a thread yields for another thread to push a job before it waits for it
	static constexpr idx_t PRODUCER_YIELD_MICROS = 1000;
	static constexpr idx_t AFFINITY_WINDOW = 256;
	static constexpr idx_t PRODUCE_BATCH = 8;
	//! Managed affinity jobs charge metadata plus I/O; cached work without a governor uses only the fixed window.
	static constexpr idx_t MINIMUM_AFFINITY_JOB_CHARGE = 4096;

private:
	ClientContext &context;
	const bool prefetch_enabled;
	//! Maximum admission window for the selected scheduling policy.
	const idx_t job_window;
	//! Async memory governor
	unique_ptr<ManagedAsyncMemoryGovernor> memory_governor;
	//! Under LIMIT, grow on claims when the row budget is unknown.
	atomic<idx_t> reservation_window;
	//! Maximum files opening or open ahead of decoding
	const idx_t open_window;
	//! Maximum files held open by all scans, a share of the file descriptor limit
	const idx_t open_file_budget;
	//! The memory reservation of the files this scan holds open
	const shared_ptr<ReadAheadOpenFileMemory> open_file_memory;
	//! Backlog budget granted by the reservation, refreshed whenever a job is pushed
	atomic<idx_t> backlog_budget {0};

	mutable mutex lock;
	deque<unique_ptr<ScanReadAheadJob>> ready_queue;
	const bool track_row_limit;
	//! Row demand remaining after the admitted prefix, protected by lock.
	optional_idx remaining_rows;
	const unique_ptr<ScanAffinityQueue> affinity;
	//! Jobs pushed out of order, held back until all earlier batch indexes are admitted to the queue
	map<idx_t, unique_ptr<ScanReadAheadJob>> pending_jobs;
	//! The batch index the queue admits next
	idx_t next_batch_index = 0;
	//! Jobs scheduled ahead of decoding
	PaddedAtomic<idx_t> active_jobs {0};
	//! Budget charge of the reserved producer slots and scheduled jobs
	atomic<idx_t> pending_budget_charge {0};
	atomic<bool> done {false};
	//! Threads that reserved a slot but have not pushed their job yet
	atomic<idx_t> active_producers {0};
	//! Incremented whenever a waiting thread could make progress
	atomic<idx_t> progress_epoch {0};
	//! Registered task and thread waiters, only these need a notification
	atomic<idx_t> waiting_threads {0};
	vector<InterruptState> parked_scans;
	//! An executing read guarantees another progress signal even if the worker pools stop.
	atomic<idx_t> running_reads {0};
	condition_variable progress;
	//! Async I/O executor (async pool)
	shared_ptr<TaskExecutor> executor;
};

} // namespace duckdb
