#include "zstd_file_system.hpp"

#include <exception>
#include <utility>

#include "zstd.h"
#include "duckdb/common/assert.hpp"
#include "duckdb/common/enums/file_compression_type.hpp"
#include "duckdb/common/error_data.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/helper.hpp"
#include "duckdb/common/numeric_utils.hpp"
#include "duckdb/common/shared_ptr_ipp.hpp"
#include "duckdb/common/string.hpp"
#include "duckdb/logging/logger.hpp"

namespace duckdb {

namespace {

//! Uncompressed bytes per frame of a written stream, so the frames can be decompressed in parallel
static constexpr idx_t ZSTD_WRITE_FRAME_SIZE = 1ULL << 23;

//! Writes a zstd stream, reading goes through ZstdStreamDecoder
struct ZstdStreamWrapper : public StreamWrapper {
	~ZstdStreamWrapper() override;

	CompressedFile *file = nullptr;
	duckdb_zstd::ZSTD_CStream *zstd_compress_ptr = nullptr;
	//! Uncompressed bytes written to the current frame
	idx_t frame_bytes = 0;

public:
	void Initialize(Context &context, CompressedFile &file, bool write) override;
	bool Read(StreamData &stream_data) override;
	void Write(CompressedFile &file, StreamData &stream_data, data_ptr_t buffer, int64_t nr_bytes) override;

	void Close() override;
	void AbortWrite() override;

	void FlushStream();
};

ZstdStreamWrapper::~ZstdStreamWrapper() {
	if (Exception::UncaughtException()) {
		return;
	}
	try {
		Close();
	} catch (std::exception &ex) {
		if (file && file->child_handle) {
			// FIXME: Make any log context available here.
			ErrorData data(ex);
			try {
				const auto logger = file->child_handle->logger;
				if (logger) {
					DUCKDB_LOG_ERROR(logger, "ZstdStreamWrapper::~ZstdStreamWrapper()\t\t" + data.Message());
				}
			} catch (...) { // NOLINT
			}
		}
	} catch (...) { // NOLINT
	}
}

void ZstdStreamWrapper::Initialize(Context &context, CompressedFile &file, bool write) {
	D_ASSERT(!zstd_compress_ptr);
	if (!write) {
		throw InternalException("ZstdStreamWrapper only writes, reads go through the ZstdStreamDecoder");
	}
	this->file = &file;
	zstd_compress_ptr = duckdb_zstd::ZSTD_createCStream();
}

bool ZstdStreamWrapper::Read(StreamData &sd) {
	throw InternalException("ZstdStreamWrapper only writes, reads go through the ZstdStreamDecoder");
}

void ZstdStreamWrapper::Write(CompressedFile &file, StreamData &sd, data_ptr_t uncompressed_data,
                              int64_t uncompressed_size) {
	auto remaining = uncompressed_size;
	while (remaining > 0) {
		if (frame_bytes >= ZSTD_WRITE_FRAME_SIZE) {
			// end the frame, the next input starts a new one
			FlushStream();
			frame_bytes = 0;
		}
		auto frame_remaining = UnsafeNumericCast<int64_t>(ZSTD_WRITE_FRAME_SIZE - frame_bytes);
		D_ASSERT(sd.out_buff.get() + sd.out_buf_size > sd.out_buff_start);
		idx_t output_remaining = (sd.out_buff.get() + sd.out_buf_size) - sd.out_buff_start;

		duckdb_zstd::ZSTD_inBuffer in_buffer;
		duckdb_zstd::ZSTD_outBuffer out_buffer;

		in_buffer.src = uncompressed_data;
		in_buffer.size = UnsafeNumericCast<size_t>(MinValue<int64_t>(remaining, frame_remaining));
		in_buffer.pos = 0;

		out_buffer.dst = sd.out_buff_start;
		out_buffer.size = output_remaining;
		out_buffer.pos = 0;
		auto res =
		    duckdb_zstd::ZSTD_compressStream2(zstd_compress_ptr, &out_buffer, &in_buffer, duckdb_zstd::ZSTD_e_continue);
		if (duckdb_zstd::ZSTD_isError(res)) {
			throw IOException(duckdb_zstd::ZSTD_getErrorName(res));
		}
		idx_t input_consumed = in_buffer.pos;
		idx_t written_to_output = out_buffer.pos;
		sd.out_buff_start += written_to_output;
		if (sd.out_buff_start == sd.out_buff.get() + sd.out_buf_size) {
			// no more output buffer available: flush
			file.child_handle->Write(*file.context, sd.out_buff.get(), sd.out_buff_start - sd.out_buff.get());
			sd.out_buff_start = sd.out_buff.get();
		}
		uncompressed_data += input_consumed;
		frame_bytes += input_consumed;
		remaining -= UnsafeNumericCast<int64_t>(input_consumed);
	}
}

void ZstdStreamWrapper::FlushStream() {
	auto &sd = file->stream_data;
	duckdb_zstd::ZSTD_inBuffer in_buffer;
	duckdb_zstd::ZSTD_outBuffer out_buffer;

	in_buffer.src = nullptr;
	in_buffer.size = 0;
	in_buffer.pos = 0;
	while (true) {
		idx_t output_remaining = (sd.out_buff.get() + sd.out_buf_size) - sd.out_buff_start;

		out_buffer.dst = sd.out_buff_start;
		out_buffer.size = output_remaining;
		out_buffer.pos = 0;

		auto res =
		    duckdb_zstd::ZSTD_compressStream2(zstd_compress_ptr, &out_buffer, &in_buffer, duckdb_zstd::ZSTD_e_end);
		if (duckdb_zstd::ZSTD_isError(res)) {
			throw IOException(duckdb_zstd::ZSTD_getErrorName(res));
		}
		idx_t written_to_output = out_buffer.pos;
		sd.out_buff_start += written_to_output;
		if (sd.out_buff_start > sd.out_buff.get()) {
			file->child_handle->Write(*file->context, sd.out_buff.get(), sd.out_buff_start - sd.out_buff.get());
			sd.out_buff_start = sd.out_buff.get();
		}
		if (res == 0) {
			break;
		}
	}
}

void ZstdStreamWrapper::Close() {
	if (!zstd_compress_ptr) {
		return;
	}
	FlushStream();
	AbortWrite();
}

void ZstdStreamWrapper::AbortWrite() {
	if (zstd_compress_ptr) {
		duckdb_zstd::ZSTD_freeCStream(zstd_compress_ptr);
	}
	zstd_compress_ptr = nullptr;
}

//! Decodes a zstd stream of one or more frames
class ZstdStreamDecoder : public StreamDecoder {
public:
	explicit ZstdStreamDecoder(string path_p) : path(std::move(path_p)) {
		stream = duckdb_zstd::ZSTD_createDStream();
		if (!stream) {
			throw InternalException("Failed to create zstd decompression stream");
		}
	}
	~ZstdStreamDecoder() override {
		duckdb_zstd::ZSTD_freeDStream(stream);
	}

	void Decode(StreamDecodeBuffers &buffers) override {
		duckdb_zstd::ZSTD_inBuffer in_buffer;
		in_buffer.src = buffers.in;
		in_buffer.size = NumericCast<size_t>(buffers.in_end - buffers.in);
		in_buffer.pos = 0;
		duckdb_zstd::ZSTD_outBuffer out_buffer;
		out_buffer.dst = buffers.out;
		out_buffer.size = NumericCast<size_t>(buffers.out_end - buffers.out);
		out_buffer.pos = 0;
		auto res = duckdb_zstd::ZSTD_decompressStream(stream, &out_buffer, &in_buffer);
		if (duckdb_zstd::ZSTD_isError(res)) {
			throw IOException(duckdb_zstd::ZSTD_getErrorName(res));
		}
		if (in_buffer.pos > 0 || out_buffer.pos > 0) {
			// zero once a frame is fully decoded and flushed
			frame_remaining = res;
		}
		buffers.in += in_buffer.pos;
		buffers.out += out_buffer.pos;
	}

	void Finish() override {
		if (frame_remaining != 0) {
			throw IOException("Unexpected end of zstd stream: %s", path);
		}
	}

private:
	string path;
	duckdb_zstd::ZSTD_DStream *stream;
	size_t frame_remaining = 0;
};

//! Finds the frames of a zstd stream by walking the frame and block headers, without decompressing
class ZstdFrameScanner : public StreamFrameScanner {
public:
	bool Scan(const_data_ptr_t data, idx_t size, vector<idx_t> &frame_ends) override {
		idx_t position = 0;
		while (true) {
			if (state == ScanState::SKIP) {
				auto skip_count = MinValue<idx_t>(skip_remaining, size - position);
				position += skip_count;
				skip_remaining -= skip_count;
				if (skip_remaining > 0) {
					break;
				}
				if (frame_ends_after_skip) {
					frame_ends.push_back(stream_offset + position);
					state = ScanState::MAGIC;
				} else {
					state = ScanState::BLOCK_HEADER;
				}
				continue;
			}
			const idx_t needed = NeededBytes();
			while (buffer_size < needed && position < size) {
				buffer[buffer_size++] = data[position++];
			}
			if (buffer_size < needed) {
				break;
			}
			buffer_size = 0;
			if (!ProcessHeader()) {
				return false;
			}
		}
		stream_offset += size;
		return true;
	}

private:
	enum class ScanState : uint8_t { MAGIC, FRAME_HEADER_DESCRIPTOR, SKIPPABLE_SIZE, BLOCK_HEADER, SKIP };

	idx_t NeededBytes() const {
		switch (state) {
		case ScanState::MAGIC:
		case ScanState::SKIPPABLE_SIZE:
			return 4;
		case ScanState::FRAME_HEADER_DESCRIPTOR:
			return 1;
		case ScanState::BLOCK_HEADER:
			return 3;
		default:
			throw InternalException("ZstdFrameScanner: unexpected state");
		}
	}

	void Skip(idx_t count, bool frame_ends) {
		state = ScanState::SKIP;
		skip_remaining = count;
		frame_ends_after_skip = frame_ends;
	}

	//! Process the header bytes in buffer, returns false if the stream is not a sequence of zstd frames
	bool ProcessHeader() {
		switch (state) {
		case ScanState::MAGIC: {
			auto magic = Load<uint32_t>(buffer);
			if (magic == ZSTD_MAGICNUMBER) {
				state = ScanState::FRAME_HEADER_DESCRIPTOR;
			} else if ((magic & ZSTD_MAGIC_SKIPPABLE_MASK) == ZSTD_MAGIC_SKIPPABLE_START) {
				state = ScanState::SKIPPABLE_SIZE;
			} else {
				return false;
			}
			return true;
		}
		case ScanState::FRAME_HEADER_DESCRIPTOR: {
			const uint8_t descriptor = buffer[0];
			if (descriptor & 0x08) {
				// reserved bit
				return false;
			}
			const idx_t content_size_flag = descriptor >> 6;
			const bool single_segment = descriptor & 0x20;
			has_checksum = descriptor & 0x04;
			const idx_t dictionary_flag = descriptor & 0x03;
			static constexpr idx_t DICTIONARY_ID_SIZES[] = {0, 1, 2, 4};
			static constexpr idx_t CONTENT_SIZE_SIZES[] = {0, 2, 4, 8};
			idx_t header_rest = DICTIONARY_ID_SIZES[dictionary_flag] + CONTENT_SIZE_SIZES[content_size_flag];
			if (single_segment) {
				header_rest += content_size_flag == 0 ? 1 : 0;
			} else {
				// window descriptor
				header_rest += 1;
			}
			Skip(header_rest, false);
			return true;
		}
		case ScanState::SKIPPABLE_SIZE:
			Skip(Load<uint32_t>(buffer), true);
			return true;
		case ScanState::BLOCK_HEADER: {
			const idx_t block_header = buffer[0] | buffer[1] << 8 | buffer[2] << 16;
			const bool last_block = block_header & 1;
			const idx_t block_type = (block_header >> 1) & 3;
			const idx_t block_size = block_header >> 3;
			if (block_type == 3) {
				// reserved block type
				return false;
			}
			// an RLE block holds one byte, repeated block_size times
			idx_t content_size = block_type == 1 ? 1 : block_size;
			if (last_block && has_checksum) {
				content_size += 4;
			}
			Skip(content_size, last_block);
			return true;
		}
		default:
			throw InternalException("ZstdFrameScanner: unexpected state");
		}
	}

private:
	ScanState state = ScanState::MAGIC;
	data_t buffer[4];
	idx_t buffer_size = 0;
	idx_t skip_remaining = 0;
	bool frame_ends_after_skip = false;
	bool has_checksum = false;
	idx_t stream_offset = 0;
};

struct ZStdFileSystemHolder {
	ZStdFileSystem zstd_fs;
};

class ZStdFile : private ZStdFileSystemHolder, public CompressedFile {
public:
	ZStdFile(Context &context, unique_ptr<FileHandle> child_handle_p, const string &path, bool write)
	    : CompressedFile(zstd_fs, std::move(child_handle_p), path) {
		Initialize(context, write);
	}

	FileCompressionType GetFileCompressionType() override {
		return FileCompressionType::ZSTD;
	}
};

} // namespace

unique_ptr<FileHandle> ZStdFileSystem::OpenCompressedFile(Context &context, unique_ptr<FileHandle> handle, bool write) {
	try {
		auto path = handle->path;
		return make_uniq<ZStdFile>(context, std::move(handle), path, write);
	} catch (...) {
		auto error = std::current_exception();
		if (handle) {
			try {
				handle->AbortWrite();
			} catch (...) { // NOLINT
			}
		}
		std::rethrow_exception(error);
	}
}

unique_ptr<StreamWrapper> ZStdFileSystem::CreateStream() {
	return make_uniq<ZstdStreamWrapper>();
}

unique_ptr<StreamDecoder> ZStdFileSystem::CreateDecoder(const string &path) {
	return make_uniq<ZstdStreamDecoder>(path);
}

unique_ptr<StreamFrameScanner> ZStdFileSystem::CreateFrameScanner() {
	return make_uniq<ZstdFrameScanner>();
}

idx_t ZStdFileSystem::InBufferSize() {
	return duckdb_zstd::ZSTD_DStreamInSize();
}

idx_t ZStdFileSystem::OutBufferSize() {
	return duckdb_zstd::ZSTD_DStreamOutSize();
}

int64_t ZStdFileSystem::DefaultCompressionLevel() {
	return duckdb_zstd::ZSTD_defaultCLevel();
}

int64_t ZStdFileSystem::MinimumCompressionLevel() {
	return duckdb_zstd::ZSTD_minCLevel();
}

int64_t ZStdFileSystem::MaximumCompressionLevel() {
	return duckdb_zstd::ZSTD_maxCLevel();
}

} // namespace duckdb
