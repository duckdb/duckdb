//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/parallel/async_result.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/shared_ptr.hpp"
#include "duckdb/common/unique_ptr.hpp"
#include "duckdb/common/vector.hpp"
#include "duckdb/common/enums/operator_result_type.hpp"
#include "duckdb/common/enums/task_scheduler_type.hpp"

namespace duckdb {

enum class PhysicalTableScanExecutionStrategy : uint8_t;

class ClientContext;
class DataChunk;
class InterruptState;
class TaskExecutor;
class Executor;
class ExecutionContext;
class StateWithBlockableTasks;
struct OperatorSourceInput;

enum class AsyncResultsExecutionMode : uint8_t {
	SYNCHRONOUS,  //! BLOCKED should not bubble up, and they should be executed synchronously
	TASK_EXECUTOR //! BLOCKED is allowed
};

//! An async task is done, and its data can be used, when the last reference to its completion is released
class AsyncTaskCompletion {
public:
	virtual ~AsyncTaskCompletion() = default;
};

class AsyncTask {
public:
	virtual ~AsyncTask() {};
	virtual void Execute() = 0;
	//! Like Execute, but other tasks can still be reading a part of the data afterwards: they keep the completion
	virtual void ExecuteWithCompletion(const shared_ptr<AsyncTaskCompletion> &completion) {
		Execute();
	}
	//! The number of bytes this task reads, when known (used to budget I/O scheduled ahead by the read-ahead)
	virtual idx_t GetIOSize() const {
		return 0;
	}
};

class AsyncResult {
	explicit AsyncResult(AsyncResultType t);

public:
	AsyncResult() = default;
	AsyncResult(AsyncResult &&) = default;
	AsyncResult(SourceResultType t); // NOLINT
	explicit AsyncResult(vector<unique_ptr<AsyncTask>> &&task,
	                     TaskSchedulerType pool_type = TaskSchedulerType::REGULAR);
	AsyncResult &operator=(SourceResultType t);
	AsyncResult &operator=(AsyncResultType t);
	AsyncResult &operator=(AsyncResult &&) noexcept;
	//! Schedule held async_tasks into the Executor, eventually unblocking InterruptState
	//! needs to be called with non-empty async_tasks and from BLOCKED state, will empty the async_tasks and transform
	//! into INVALID
	void ScheduleTasks(InterruptState &interrupt_state, Executor &executor);
	//! Execute tasks synchronously at callsite, one after the other
	//! needs to be called with non-empty async_tasks and from BLOCKED state, will empty the async_tasks and transform
	//! into HAVE_MORE_OUTPUT
	void ExecuteTasksSynchronously();
	//! Execute tasks synchronously at callsite, side by side on the result's pool: the calling thread works on them
	//! too and returns when all of them are done. Same preconditions and result as the overload above.
	void ExecuteTasksSynchronously(ClientContext &context);
	//! For a source operator: schedules the tasks and returns BLOCKED when the pipeline can block (it can call back
	//! and the state allows blocking), otherwise runs them synchronously, side by side, and returns HAVE_MORE_OUTPUT.
	//! Needs to be called with non-empty async_tasks and from BLOCKED state; takes the state's lock.
	SourceResultType ScheduleOrExecute(ExecutionContext &context, OperatorSourceInput &input,
	                                   StateWithBlockableTasks &state);

	static AsyncResultType GetAsyncResultType(SourceResultType s);
	//! Wraps tasks into a BLOCKED result, or HAVE_MORE_OUTPUT when there are none.
	//! prepared_io_size accounts for bytes already prepared without tasks, e.g. pinned resident reads.
	static AsyncResult FromTasks(vector<unique_ptr<AsyncTask>> &&tasks,
	                             TaskSchedulerType pool_type = TaskSchedulerType::REGULAR, idx_t prepared_io_size = 0);
	//! FINISHED when the chunk is empty, HAVE_MORE_OUTPUT otherwise
	static AsyncResult FromChunk(const DataChunk &chunk);
	//! Maps a non-BLOCKED result to a SourceResultType, IMPLICIT resolves through the chunk size
	static SourceResultType GetSourceResultType(AsyncResultType type, idx_t chunk_size);

	//! Check whether there are tasks associated
	bool HasTasks() const;
	AsyncResultType GetResultType() const;
	//! Bytes prepared outside the tasks, to retain their read-ahead charge. Read before extracting the tasks.
	idx_t GetPreparedIOSize() const {
		D_ASSERT(result_type != AsyncResultType::INVALID);
		return prepared_io_size;
	}
	//! Extract associated tasks, moving them away, will empty async_tasks and transform to INVALID
	vector<unique_ptr<AsyncTask>> &&ExtractAsyncTasks();

#ifdef DUCKDB_DEBUG_ASYNC_SINK_SOURCE
	//! Randomly generate a BLOCKED test result, returns false if no test tasks were generated
	static bool TryGenerateTestResult(ClientContext &context, AsyncResult &result);
#endif

	static AsyncResultsExecutionMode
	ConvertToAsyncResultExecutionMode(const PhysicalTableScanExecutionStrategy &execution_mode);

private:
	AsyncResultType result_type {AsyncResultType::INVALID};
	vector<unique_ptr<AsyncTask>> async_tasks {};
	//! The thread pool that the async_tasks are scheduled onto when BLOCKED
	TaskSchedulerType pool_type {TaskSchedulerType::REGULAR};
	idx_t prepared_io_size = 0;
};
} // namespace duckdb
