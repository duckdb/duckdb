#include "duckdb/common/compression/compressed_file_writer.hpp"

#include "duckdb/common/deque.hpp"
#include "duckdb/common/error_data.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/function/file_compression_function.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/parallel/task_executor.hpp"
#include "duckdb/parallel/task_scheduler.hpp"

#include <condition_variable>

namespace duckdb {

namespace {

//! A frame of the stream, from when it is filled until it is written
struct PendingFrame {
	unsafe_unique_array<data_t> input;
	idx_t input_size = 0;
	string output;
	ErrorData error;
	//! Whether a thread compresses the frame (or did)
	bool claimed = false;
	bool done = false;
};

} // namespace

//! The state the writer shares with its compression tasks
struct CompressedFileWriterState {
	mutex lock;
	std::condition_variable frame_done;
	//! The frames that were handed to the compression and are not written yet, in order
	deque<unique_ptr<PendingFrame>> frames;
	//! The executors no thread uses: one per compression task, and one for the thread that writes
	vector<unique_ptr<BlockCompressionExecutor>> idle_executors;
	//! The path of the file, for errors
	string path;
	//! Input buffers of written frames, to reuse
	vector<unsafe_unique_array<data_t>> free_inputs;
	idx_t active_tasks = 0;

	optional_ptr<PendingFrame> FindUnclaimedFrame() {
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

		try {
			auto compressed = executor->Compress(frame->input.get(), frame->input_size);
			frame->output.assign(compressed.GetData(), compressed.GetSize());
		} catch (std::exception &ex) {
			ErrorData error(ex);
			frame->error = ErrorData(error.Type(), "Failed to compress \"" + path + "\": " + error.RawMessage());
		}
		executor->Release();

		guard.lock();
		idle_executors.push_back(std::move(executor));
		free_inputs.push_back(std::move(frame->input));
		frame->done = true;
		frame_done.notify_all();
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
		while (state->CompressNextFrame()) {
		}
		state->FinishTask();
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
	for (idx_t i = 0; i < max_tasks + 1; i++) {
		state->idle_executors.push_back(
		    make_uniq<BlockCompressionExecutor>(context, *compress, optional<int32_t>(), true));
	}
	if (max_tasks > 0) {
		// not attached to the query: writes run under operator locks that the query's progress also takes
		executor = make_uniq<TaskExecutor>(TaskScheduler::GetScheduler(context));
	}
	state->frames.push_back(make_uniq<PendingFrame>());
	state->frames.back()->input = make_unsafe_uniq_array_uninitialized<data_t>(frame_size);
	state->frames.back()->claimed = true;
}

CompressedFileWriter::~CompressedFileWriter() {
	if (executor) {
		executor->CancelAndDrain();
	}
}

void CompressedFileWriter::WriteData(const_data_ptr_t buffer, idx_t write_size) {
	D_ASSERT(!finished);
	bytes_written += write_size;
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
			WriteCompressedFrames(2 * max_tasks + 1);
		}
	}
}

void CompressedFileWriter::SubmitFrame() {
	bool schedule = false;
	{
		lock_guard<mutex> guard(state->lock);
		// the submitted frame becomes claimable, a new frame is filled after it
		auto &frame = *state->frames.back();
		frame.claimed = false;
		auto next = make_uniq<PendingFrame>();
		if (!state->free_inputs.empty()) {
			next->input = std::move(state->free_inputs.back());
			state->free_inputs.pop_back();
		} else {
			next->input = make_unsafe_uniq_array_uninitialized<data_t>(frame_size);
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

void CompressedFileWriter::WriteCompressedFrames(idx_t max_pending) {
	while (true) {
		unique_ptr<PendingFrame> frame;
		{
			unique_lock<mutex> guard(state->lock);
			// the frame being filled is not pending
			auto pending_count = state->frames.size() - 1;
			if (pending_count > 0 && state->frames.front()->done) {
				frame = std::move(state->frames.front());
				state->frames.pop_front();
			} else if (pending_count <= max_pending) {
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
		target.WriteData(const_data_ptr_cast(frame->output.data()), frame->output.size());
	}
}

void CompressedFileWriter::Finish() {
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
	finished = true;
}

idx_t CompressedFileWriter::BytesWritten() const {
	return bytes_written;
}

} // namespace duckdb
