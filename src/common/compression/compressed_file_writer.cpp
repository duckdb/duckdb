#include "duckdb/common/compression/compressed_file_writer.hpp"

#include "duckdb/common/deque.hpp"
#include "duckdb/common/error_data.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/function/file_compression_function.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/client_context_state.hpp"
#include "duckdb/parallel/task_executor.hpp"
#include "duckdb/parallel/task_scheduler.hpp"

#include <condition_variable>

namespace duckdb {

//! A frame of the stream, from when it is filled until it is written
struct CompressedFileWriterFrame {
	unsafe_unique_array<data_t> input;
	idx_t input_size = 0;
	string output;
	ErrorData error;
	//! Whether output holds the compressed frame
	bool compressed = false;
	//! Whether a thread compresses the frame (or did)
	bool claimed = false;
	bool done = false;
};

//! The input buffers that the compressed file writers of a client hold, so that writers of one query (e.g. with
//! PER_THREAD_OUTPUT) together buffer a bounded number of frames
struct CompressedFileWriterBudget : public ClientContextState {
	static constexpr const char *KEY = "compressed_file_writer_budget";

	atomic<idx_t> allocated_bytes {0};
};

//! The state the writer shares with its compression tasks
struct CompressedFileWriterState {
	mutex lock;
	std::condition_variable frame_done;
	//! The frames that were handed to the compression and are not written yet, in order
	deque<unique_ptr<CompressedFileWriterFrame>> frames;
	//! The executors no thread uses: one per compression task, and one for the thread that writes
	vector<unique_ptr<BlockCompressionExecutor>> idle_executors;
	//! The path of the file, for errors
	string path;
	//! Input buffers of written frames, to reuse
	vector<unsafe_unique_array<data_t>> free_inputs;
	idx_t active_tasks = 0;

	optional_ptr<CompressedFileWriterFrame> FindUnclaimedFrame() {
		for (auto &pending : frames) {
			if (!pending->claimed) {
				return pending.get();
			}
		}
		return nullptr;
	}

	bool HasUnclaimedFrame() {
		return FindUnclaimedFrame() != nullptr;
	}

	//! Marks a claimed frame as done when it goes out of scope, however its compression ended
	class FrameSettler {
	public:
		FrameSettler(CompressedFileWriterState &state_p, CompressedFileWriterFrame &frame_p,
		             unique_ptr<BlockCompressionExecutor> executor_p)
		    : state(state_p), frame(frame_p), executor(std::move(executor_p)) {
		}
		~FrameSettler() {
			lock_guard<mutex> guard(state.lock);
			// the executor was taken from idle_executors, so this does not allocate
			state.idle_executors.push_back(std::move(executor));
			try {
				state.free_inputs.push_back(std::move(frame.input));
			} catch (...) { // NOLINT: the buffer is freed instead
			}
			frame.done = true;
			state.frame_done.notify_all();
		}

		CompressedFileWriterState &state;
		CompressedFileWriterFrame &frame;
		unique_ptr<BlockCompressionExecutor> executor;
	};

	//! Compress the oldest frame no thread compresses, returns false if there is none
	bool CompressNextFrame() {
		unique_lock<mutex> guard(lock);
		auto frame = FindUnclaimedFrame();
		if (!frame) {
			return false;
		}
		D_ASSERT(!idle_executors.empty());
		frame->claimed = true;
		auto executor = std::move(idle_executors.back());
		idle_executors.pop_back();
		guard.unlock();

		FrameSettler settler(*this, *frame, std::move(executor));
		try {
			auto compressed = settler.executor->Compress(frame->input.get(), frame->input_size);
			frame->output.assign(compressed.GetData(), compressed.GetSize());
			settler.executor->Release();
			frame->compressed = true;
		} catch (std::exception &ex) {
			ErrorData error(ex);
			frame->error = ErrorData(error.Type(), "Failed to compress \"" + path + "\": " + error.RawMessage());
		} catch (...) {
			frame->error =
			    ErrorData(ExceptionType::UNKNOWN_TYPE,
			              "Failed to compress \"" + path + "\": the compress function threw an unknown error");
		}
		return true;
	}

	void FinishTask() {
		lock_guard<mutex> guard(lock);
		D_ASSERT(active_tasks > 0);
		active_tasks--;
	}
};

namespace {

//! Compresses frames until none is left
class CompressFramesTask : public BaseExecutorTask {
public:
	CompressFramesTask(TaskExecutor &executor, shared_ptr<CompressedFileWriterState> state_p)
	    : BaseExecutorTask(executor), state(std::move(state_p)) {
	}

	void ExecuteTask() override {
		// the task is retired, also if it throws
		struct FinishGuard {
			CompressedFileWriterState &state;
			~FinishGuard() {
				state.FinishTask();
			}
		} guard {*state};
		while (state->CompressNextFrame()) {
		}
	}

	void Cancel() override {
		state->FinishTask();
	}

	string TaskType() const override {
		return "CompressFramesTask";
	}

private:
	shared_ptr<CompressedFileWriterState> state;
};

} // namespace

CompressedFileWriter::CompressedFileWriter(ClientContext &context, const string &codec, WriteStream &target_p,
                                           const string &path)
    : target(target_p), state(make_shared_ptr<CompressedFileWriterState>()) {
	auto compress = FileCompressionFunction::GetCompress(context, codec, false);
	if (!compress) {
		throw NotImplementedException("Cannot write \"%s\": the compression \"%s\" has no compress function", path,
		                              codec);
	}
	frame_size = FileCompressionFunction::GetFrameSize(*compress);
	state->path = path;
	auto threads = TaskScheduler::GetScheduler(context).NumberOfThreads();
	max_tasks = threads > 1 ? threads : 0;
	max_pending = 2 * max_tasks + 1;
	// the writers of a client share a budget of the frames of one writer that uses all threads, beyond the two
	// buffers every writer needs
	budget_bytes = (max_pending + 2) * frame_size;
	budget = context.GetContext().GetRegisteredState().GetOrCreate<CompressedFileWriterBudget>(
	    CompressedFileWriterBudget::KEY);
	for (idx_t i = 0; i < max_tasks + 1; i++) {
		state->idle_executors.push_back(
		    make_uniq<BlockCompressionExecutor>(context, *compress, optional<int32_t>(), true));
	}
	if (max_tasks > 0) {
		// not attached to the query: writes run under operator locks that the query's progress also takes
		executor = make_uniq<TaskExecutor>(TaskScheduler::GetScheduler(context));
	}
	state->frames.push_back(make_uniq<CompressedFileWriterFrame>());
	state->frames.back()->input = AllocateInput();
	state->frames.back()->claimed = true;
}

CompressedFileWriter::~CompressedFileWriter() {
	if (executor) {
		executor->CancelAndDrain();
	}
	budget->allocated_bytes -= allocated_inputs * frame_size;
}

unsafe_unique_array<data_t> CompressedFileWriter::AllocateInput() {
	auto result = make_unsafe_uniq_array_uninitialized<data_t>(frame_size);
	allocated_inputs++;
	budget->allocated_bytes += frame_size;
	return result;
}

bool CompressedFileWriter::OverBudget() const {
	return budget->allocated_bytes.load() > budget_bytes;
}

void CompressedFileWriter::WriteData(const_data_ptr_t buffer, idx_t write_size) {
	D_ASSERT(!finished);
	while (write_size > 0) {
		// the last frame is the one being filled, the writer owns it until it is submitted
		auto &frame = *state->frames.back();
		auto copy_count = MinValue<idx_t>(write_size, frame_size - frame.input_size);
		memcpy(frame.input.get() + frame.input_size, buffer, copy_count);
		frame.input_size += copy_count;
		buffer += copy_count;
		write_size -= copy_count;
		if (frame.input_size == frame_size) {
			SubmitFrame();
			// bound the frames held in memory
			if (OverBudget()) {
				WriteCompressedFrames(0);
				ReleaseFreeInputs();
			} else {
				WriteCompressedFrames(max_pending);
			}
		}
	}
}

void CompressedFileWriter::ReleaseFreeInputs() {
	lock_guard<mutex> guard(state->lock);
	// keep one buffer for the next frame
	while (state->free_inputs.size() > 1) {
		state->free_inputs.pop_back();
		allocated_inputs--;
		budget->allocated_bytes -= frame_size;
	}
}

void CompressedFileWriter::SubmitFrame() {
	bool schedule = false;
	{
		lock_guard<mutex> guard(state->lock);
		// the submitted frame becomes claimable, a new frame is filled after it
		auto &frame = *state->frames.back();
		frame.claimed = false;
		auto next = make_uniq<CompressedFileWriterFrame>();
		if (!state->free_inputs.empty()) {
			next->input = std::move(state->free_inputs.back());
			state->free_inputs.pop_back();
		} else {
			next->input = AllocateInput();
		}
		next->claimed = true;
		state->frames.push_back(std::move(next));
		if (executor && state->active_tasks < max_tasks) {
			state->active_tasks++;
			schedule = true;
		}
	}
	wrote_frame = true;
	if (schedule) {
		executor->ScheduleTask(make_uniq<CompressFramesTask>(*executor, state));
	}
}

void CompressedFileWriter::WriteCompressedFrames(idx_t max_pending_frames) {
	while (true) {
		unique_ptr<CompressedFileWriterFrame> frame;
		{
			unique_lock<mutex> guard(state->lock);
			// the frame being filled is not pending
			auto pending_count = state->frames.size() - 1;
			if (pending_count > 0 && state->frames.front()->done) {
				frame = std::move(state->frames.front());
				state->frames.pop_front();
			} else if (pending_count <= max_pending_frames) {
				return;
			} else if (!state->HasUnclaimedFrame()) {
				// other threads compress the pending frames
				state->frame_done.wait(guard, [&]() { return state->frames.front()->done; });
				continue;
			}
		}
		if (!frame) {
			// help compressing
			state->CompressNextFrame();
			continue;
		}
		if (frame->error.HasError()) {
			frame->error.Throw();
		}
		if (!frame->compressed) {
			throw IOException("Failed to compress \"%s\"", state->path);
		}
		target.WriteData(const_data_ptr_cast(frame->output.data()), frame->output.size());
	}
}

void CompressedFileWriter::Flush() {
	if (finished) {
		return;
	}
	if (state->frames.back()->input_size > 0 || !wrote_frame) {
		SubmitFrame();
	}
	WriteCompressedFrames(0);
	if (executor) {
		executor->WorkOnTasks();
	}
}

void CompressedFileWriter::Finish() {
	Flush();
	finished = true;
}

} // namespace duckdb
