#include "duckdb/common/compression/compressed_file_handle.hpp"

#include "duckdb/common/compression/compressed_file_writer.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/common/virtual_file_system.hpp"
#include "duckdb/function/file_compression_function.hpp"
#include "duckdb/logging/log_manager.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/storage/buffer_manager.hpp"

namespace duckdb {

CompressedStreamFileHandle::CompressedStreamFileHandle(CompressedStreamFileSystem &fs, Context &context_p,
                                                       ClientContext &client_context,
                                                       shared_ptr<ClientContext> owned_client_context_p,
                                                       unique_ptr<FileHandle> child_handle_p, const string &codec,
                                                       bool write_p)
    : FileHandle(fs, child_handle_p->path, child_handle_p->GetFlags()), child_handle(std::move(child_handle_p)),
      owned_client_context(std::move(owned_client_context_p)), context(context_p), compression(codec), write(write_p),
      child_stream(*this) {
	// the on-disk I/O is counted on the (compressed) child handle
	track_io = false;
	if (write) {
		try {
			writer = make_uniq<CompressedFileWriter>(client_context, codec, child_stream, path);
		} catch (...) {
			auto error = std::current_exception();
			try {
				AbortCompressedWrite();
			} catch (...) { // NOLINT
			}
			std::rethrow_exception(error);
		}
		return;
	}
	auto function = FileCompressionFunction::GetStreamDecompress(client_context, codec);
	if (!function) {
		throw NotImplementedException("Cannot read \"%s\": the compression \"%s\" has no decompress function", path,
		                              codec);
	}
	decompressor = make_uniq<FileDecompressionExecutor>(client_context, *function, path);
	input_capacity = INPUT_BUFFER_SIZE;
	if (FileSystem::IsRemoteFile(child_handle->path)) {
		input_capacity =
		    MaxValue<idx_t>(input_capacity, MinValue<idx_t>(REMOTE_INPUT_BUFFER_SIZE, child_handle->GetFileSize()));
	}
	input = BufferAllocator::Get(context).Allocate(input_capacity);
	ResetRead();
}

CompressedStreamFileHandle::~CompressedStreamFileHandle() {
	try {
		Close();
	} catch (std::exception &ex) {
		try {
			ErrorData data(ex);
			if (logger) {
				DUCKDB_LOG_ERROR(logger,
				                 "CompressedStreamFileHandle::~CompressedStreamFileHandle()\t\t" + data.Message());
			}
		} catch (...) { // NOLINT
		}
	} catch (...) { // NOLINT
	}
}

idx_t CompressedStreamFileHandle::GetProgress() {
	return compressed_bytes_consumed.load(std::memory_order_relaxed);
}

FileCompressionType CompressedStreamFileHandle::GetFileCompressionType() {
	return compression;
}

void CompressedStreamFileHandle::ResetRead() {
	D_ASSERT(!write);
	decompressor->StartStream();
	input_start = input.get();
	input_end = input.get();
	input_exhausted = false;
	finished_reading = false;
	compressed_bytes_read = 0;
	compressed_bytes_consumed.store(0, std::memory_order_relaxed);
}

bool CompressedStreamFileHandle::ReadInput() {
	// keep the input the decompressor did not consume yet
	auto remaining = NumericCast<idx_t>(input_end - input_start);
	if (remaining == input_capacity) {
		throw IOException("Failed to decompress \"%s\": the decompress function consumed no input", path);
	}
	memmove(input.get(), input_start, remaining);
	input_start = input.get();
	input_end = input.get() + remaining;
	auto read_count = child_handle->Read(context, input.get() + remaining, input_capacity - remaining);
	if (read_count <= 0) {
		input_exhausted = true;
		return false;
	}
	input_end += read_count;
	compressed_bytes_read += NumericCast<idx_t>(read_count);
	return true;
}

int64_t CompressedStreamFileHandle::ReadData(void *buffer, idx_t nr_bytes) {
	if (write || !child_handle) {
		throw InternalException("CompressedStreamFileHandle::ReadData: the file is not open for reading");
	}
	auto out = static_cast<data_ptr_t>(buffer);
	idx_t total_read = 0;
	while (total_read < nr_bytes && !finished_reading) {
		if (input_start == input_end && !input_exhausted) {
			ReadInput();
			continue;
		}
		auto input_before = input_start;
		auto produced =
		    decompressor->Decode(input_start, input_end, out + total_read, nr_bytes - total_read, input_exhausted);
		total_read += produced;
		auto unconsumed = NumericCast<idx_t>(input_end - input_start);
		compressed_bytes_consumed.store(compressed_bytes_read - unconsumed, std::memory_order_relaxed);
		if (decompressor->Finished()) {
			finished_reading = true;
			break;
		}
		if (produced == 0 && input_start == input_before) {
			if (input_exhausted) {
				throw IOException("Failed to decompress \"%s\": unexpected end of the compressed stream", path);
			}
			ReadInput();
		}
	}
	return NumericCast<int64_t>(total_read);
}

void CompressedStreamFileHandle::ChildWriteStream::WriteData(const_data_ptr_t buffer, idx_t write_size) {
	// FileHandle::Write takes a mutable buffer
	staging.assign(const_char_ptr_cast(buffer), write_size);
	handle.child_handle->Write(handle.context, &staging[0], write_size);
}

void CompressedStreamFileHandle::WriteData(const_data_ptr_t buffer, idx_t nr_bytes) {
	if (!write || !writer) {
		throw InternalException("CompressedStreamFileHandle::WriteData: the file is not open for writing");
	}
	writer->WriteData(buffer, nr_bytes);
}

void CompressedStreamFileHandle::Close() {
	if (!child_handle) {
		return;
	}
	if (writer) {
		try {
			writer->Finish();
		} catch (...) {
			auto error = std::current_exception();
			try {
				AbortCompressedWrite();
			} catch (...) { // NOLINT
			}
			std::rethrow_exception(error);
		}
		writer.reset();
	}
	auto child = std::move(child_handle);
	child->Close();
}

void CompressedStreamFileHandle::SyncData() {
	if (!child_handle) {
		throw InternalException("CompressedStreamFileHandle::SyncData: the file is not open");
	}
	if (writer) {
		try {
			writer->Flush();
		} catch (...) {
			auto error = std::current_exception();
			try {
				AbortCompressedWrite();
			} catch (...) { // NOLINT
			}
			std::rethrow_exception(error);
		}
	}
	child_handle->Sync();
}

void CompressedStreamFileHandle::AbortCompressedWrite() {
	writer.reset();
	auto child = std::move(child_handle);
	if (child) {
		child->AbortWrite();
	}
}

unique_ptr<FileHandle> CompressedStreamFileSystem::WrapFile(Context &context, unique_ptr<FileHandle> handle,
                                                            const OpenFileInfo &file, const FileOpenFlags &flags) {
	// a handle shared between clients must not hold on to the context of the client that opened it
	auto &handle_context = flags.MultiClientAccess() ? context.GetDatabase().GetContext() : context;
	// the codec functions run in a client context: the one of the caller, or one of the file's own if the caller has
	// none or the handle is shared between clients
	shared_ptr<ClientContext> owned_client_context;
	optional_ptr<ClientContext> client_context;
	string codec;
	try {
		if (!flags.MultiClientAccess()) {
			client_context = context.TryGetClientContext();
		}
		if (!client_context) {
			owned_client_context = make_shared_ptr<ClientContext>(context.GetDatabase().shared_from_this());
			client_context = owned_client_context.get();
		}
		codec = VirtualFileSystem::FindCodec(*client_context, flags.Compression(), file.path, flags.OpenForWriting());
	} catch (...) {
		auto error = std::current_exception();
		if (flags.OpenForWriting()) {
			try {
				handle->AbortWrite();
			} catch (...) { // NOLINT
			}
		}
		std::rethrow_exception(error);
	}
	if (codec.empty()) {
		return handle;
	}
	return OpenCompressedFile(handle_context, *client_context, std::move(owned_client_context), std::move(handle),
	                          codec, flags.OpenForWriting());
}

unique_ptr<FileHandle> CompressedStreamFileSystem::OpenCompressedFile(Context &context, ClientContext &client_context,
                                                                      shared_ptr<ClientContext> owned_client_context,
                                                                      unique_ptr<FileHandle> handle,
                                                                      const string &codec, bool write) {
	return make_uniq<CompressedStreamFileHandle>(*this, context, client_context, std::move(owned_client_context),
	                                             std::move(handle), codec, write);
}

int64_t CompressedStreamFileSystem::Read(FileHandle &handle, void *buffer, int64_t nr_bytes) {
	return handle.Cast<CompressedStreamFileHandle>().ReadData(buffer, NumericCast<idx_t>(nr_bytes));
}

int64_t CompressedStreamFileSystem::Write(FileHandle &handle, void *buffer, int64_t nr_bytes) {
	handle.Cast<CompressedStreamFileHandle>().WriteData(const_data_ptr_cast(buffer), NumericCast<idx_t>(nr_bytes));
	return nr_bytes;
}

void CompressedStreamFileSystem::Reset(FileHandle &handle) {
	auto &compressed_handle = handle.Cast<CompressedStreamFileHandle>();
	if (compressed_handle.IsWriting()) {
		throw NotImplementedException("Cannot reset \"%s\": a compressed file that is written cannot be reset",
		                              handle.path);
	}
	compressed_handle.child_handle->Reset();
	compressed_handle.ResetRead();
}

int64_t CompressedStreamFileSystem::GetFileSize(FileHandle &handle) {
	return NumericCast<int64_t>(handle.Cast<CompressedStreamFileHandle>().child_handle->GetFileSize());
}

bool CompressedStreamFileSystem::OnDiskFile(FileHandle &handle) {
	return handle.Cast<CompressedStreamFileHandle>().child_handle->OnDiskFile();
}

bool CompressedStreamFileSystem::CanSeek() {
	return false;
}

void CompressedStreamFileSystem::AbortFileWrite(FileHandle &handle) {
	handle.Cast<CompressedStreamFileHandle>().AbortCompressedWrite();
}

void CompressedStreamFileSystem::FileSync(FileHandle &handle) {
	handle.Cast<CompressedStreamFileHandle>().SyncData();
}

} // namespace duckdb
