//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/compression/compressed_file_handle.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/allocator.hpp"
#include "duckdb/common/atomic.hpp"
#include "duckdb/common/base_file_system.hpp"
#include "duckdb/common/serializer/write_stream.hpp"

namespace duckdb {
class ClientContext;
class CompressedFileWriter;
class FileDecompressionExecutor;

//! The file system of the compressed files that the VirtualFileSystem opens for a file opened with a compression:
//! a read decompresses the file in order, a write compresses it with a CompressedFileWriter. Both run the functions
//! of the codec in the compression schema
class CompressedStreamFileSystem : public BaseFileSystem {
public:
	//! Open a handle that was opened uncompressed with the compression of flags, if it names a codec. Virtual, so
	//! that the VirtualFileSystem, which calls it, does not link the codecs
	virtual unique_ptr<FileHandle> WrapFile(Context &context, unique_ptr<FileHandle> handle, const OpenFileInfo &file,
	                                        const FileOpenFlags &flags);
	//! Open a compressed file over a handle that was opened uncompressed. The codec functions run in the client
	//! context, which the handle keeps alive if it is given as owned_client_context
	unique_ptr<FileHandle> OpenCompressedFile(Context &context, ClientContext &client_context,
	                                          shared_ptr<ClientContext> owned_client_context,
	                                          unique_ptr<FileHandle> handle, const string &codec, bool write);

	int64_t Read(FileHandle &handle, void *buffer, int64_t nr_bytes) override;
	int64_t Write(FileHandle &handle, void *buffer, int64_t nr_bytes) override;
	void Reset(FileHandle &handle) override;
	int64_t GetFileSize(FileHandle &handle) override;
	bool OnDiskFile(FileHandle &handle) override;
	bool CanSeek() override;
	void AbortFileWrite(FileHandle &handle) override;
	void FileSync(FileHandle &handle) override;

	std::string GetName() const override {
		return "CompressedStreamFileSystem";
	}
};

class CompressedStreamFileHandle : public FileHandle {
public:
	//! Compressed data of local files is read in chunks of this size
	static constexpr idx_t INPUT_BUFFER_SIZE = 262144;
	//! Compressed data of remote files is read in chunks of up to this size, so they take few requests
	static constexpr idx_t REMOTE_INPUT_BUFFER_SIZE = 16777216;

	CompressedStreamFileHandle(CompressedStreamFileSystem &fs, Context &context, ClientContext &client_context,
	                           shared_ptr<ClientContext> owned_client_context, unique_ptr<FileHandle> child_handle,
	                           const string &codec, bool write);
	~CompressedStreamFileHandle() override;

	idx_t GetProgress() override;
	FileCompressionType GetFileCompressionType() override;
	void Close() override;

	int64_t ReadData(void *buffer, idx_t nr_bytes);
	void WriteData(const_data_ptr_t buffer, idx_t nr_bytes);
	//! Restart reading at the start of the file
	void ResetRead();
	//! Write the data written so far as complete frames and sync the underlying file
	void SyncData();
	void AbortCompressedWrite();
	//! Whether the file is opened for writing
	bool IsWriting() const {
		return write;
	}
	//! The size of the chunks the compressed data is read in
	idx_t InputBufferSize() const {
		return input_capacity;
	}

public:
	unique_ptr<FileHandle> child_handle;

private:
	//! Writes the compressed data to the child handle
	class ChildWriteStream : public WriteStream {
	public:
		explicit ChildWriteStream(CompressedStreamFileHandle &handle) : handle(handle) {
		}
		void WriteData(const_data_ptr_t buffer, idx_t write_size) override;

	private:
		CompressedStreamFileHandle &handle;
		string staging;
	};

	//! Read more compressed data into the input buffer, returns false at the end of the file
	bool ReadInput();

private:
	//! The client context the codec functions run in, if the handle has its own
	shared_ptr<ClientContext> owned_client_context;
	Context &context;
	FileCompressionType compression;
	bool write;

	unique_ptr<FileDecompressionExecutor> decompressor;
	AllocatedData input;
	idx_t input_capacity = 0;
	const_data_ptr_t input_start = nullptr;
	const_data_ptr_t input_end = nullptr;
	bool input_exhausted = false;
	bool finished_reading = false;
	//! The number of compressed bytes read from the child handle
	idx_t compressed_bytes_read = 0;
	//! The number of compressed bytes the decompressor consumed (for progress)
	atomic<idx_t> compressed_bytes_consumed {0};

	ChildWriteStream child_stream;
	unique_ptr<CompressedFileWriter> writer;
};

} // namespace duckdb
