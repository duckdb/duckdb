//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/compression/compressed_file_writer.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/common.hpp"
#include "duckdb/common/serializer/write_stream.hpp"
#include "duckdb/common/unique_ptr.hpp"

namespace duckdb {
class ClientContext;
class TaskExecutor;
struct CompressedFileWriterBudget;
struct CompressedFileWriterState;

//! Compresses the data written to it with a codec and writes it to a target stream, as frames that are compressed on
//! their own (BGZF members for gzip, zstd frames that store their content size), so readers decompress them in
//! parallel. The frames are compressed by running the compress function of the codec in the compression schema, in
//! parallel by tasks on the scheduler, and are written to the target in order by the thread that writes.
//! Calls into the writer must be serialized.
class CompressedFileWriter : public WriteStream {
public:
	DUCKDB_API CompressedFileWriter(ClientContext &context, const string &codec, WriteStream &target,
	                                const string &path);
	DUCKDB_API ~CompressedFileWriter() override;

public:
	DUCKDB_API void WriteData(const_data_ptr_t buffer, idx_t write_size) override;
	//! Compress and write what was not written yet as complete frames, so the next write starts a new frame. An
	//! empty stream is written as one empty frame
	DUCKDB_API void Flush();
	//! Compress and write what was not written yet, once all data was written. An empty stream is written as one
	//! empty frame
	DUCKDB_API void Finish();

private:
	//! Hand the current frame to the compression
	void SubmitFrame();
	//! Write the frames that were compressed, in order, until at most max_pending_frames are left to write
	void WriteCompressedFrames(idx_t max_pending_frames);
	unsafe_unique_array<data_t> AllocateInput();
	//! Whether the writers of the client hold more input buffers than the budget allows
	bool OverBudget() const;
	//! Free the input buffers of written frames, but the one to fill next
	void ReleaseFreeInputs();

private:
	WriteStream &target;
	shared_ptr<CompressedFileWriterState> state;
	unique_ptr<TaskExecutor> executor;
	idx_t frame_size;
	idx_t max_tasks;
	//! The number of frames that wait to be written, while the client is within its budget
	idx_t max_pending;
	shared_ptr<CompressedFileWriterBudget> budget;
	idx_t budget_bytes;
	//! The number of input buffers of the writer, which count against the budget
	idx_t allocated_inputs = 0;
	bool wrote_frame = false;
	bool finished = false;
};

} // namespace duckdb
