#include "duckdb/common/gzip_file_system.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/common/numeric_utils.hpp"

#include "duckdb/common/gzip/deflate.hpp"
#include "duckdb/common/gzip/gzip_stream.hpp"

#include "duckdb/common/limits.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/logging/logger.hpp"

namespace duckdb {

namespace {

/*

  0      2 bytes  magic header  0x1f, 0x8b (\037 \213)
  2      1 byte   compression method
                     0: store (copied)
                     1: compress
                     2: pack
                     3: lzh
                     4..7: reserved
                     8: deflate
  3      1 byte   flags
                     bit 0 set: file probably ascii text
                     bit 1 set: continuation of multi-part gzip file, part number present
                     bit 2 set: extra field present
                     bit 3 set: original file name present
                     bit 4 set: file comment present
                     bit 5 set: file is encrypted, encryption header present
                     bit 6,7:   reserved
  4      4 bytes  file modification time in Unix format
  8      1 byte   extra flags (depend on compression method)
  9      1 byte   OS type
[
         2 bytes  optional part number (second part=1)
]?
[
         2 bytes  optional extra field length (e)
        (e)bytes  optional extra field
]?
[
           bytes  optional original file name, zero terminated
]?
[
           bytes  optional file comment, zero terminated
]?
[
        12 bytes  optional encryption header
]?
           bytes  compressed data
         4 bytes  crc32
         4 bytes  uncompressed input size modulo 2^32

 */

idx_t GZipConsumeString(Context &context, FileHandle &input) {
	idx_t size = 1; // terminator
	char buffer[1];
	while (input.Read(context, buffer, 1) == 1) {
		if (buffer[0] == '\0') {
			break;
		}
		size++;
	}
	return size;
}

idx_t GZipReadExact(Context &context, FileHandle &input, data_ptr_t buffer, idx_t size) {
	idx_t total_read = 0;
	while (total_read < size) {
		auto read_count = input.Read(context, buffer + total_read, size - total_read);
		if (read_count <= 0) {
			break;
		}
		total_read += NumericCast<idx_t>(read_count);
	}
	return total_read;
}

enum class GZipReadState : uint8_t { DEFLATE, FOOTER, HEADER, EXTRA_LENGTH, EXTRA_DATA, FILE_NAME };

struct GZipStreamWrapper : public StreamWrapper {
	~GZipStreamWrapper() override;

	CompressedFile *file = nullptr;
	unique_ptr<DeflateDecompressor> inflater;
	unique_ptr<DeflateCompressor> deflater;
	bool writing = false;
	bool file_initialized = false;
	uint32_t crc = 0;
	idx_t total_size = 0;
	GZipReadState read_state = GZipReadState::DEFLATE;
	idx_t state_bytes_remaining = 0;
	idx_t gzip_header_size = 0;
	idx_t gzip_header_bytes = 0;
	uint8_t gzip_header[GZIP_HEADER_MINSIZE];
	idx_t gzip_xlen_bytes = 0;
	uint8_t gzip_xlen[2];

public:
	void Initialize(Context &context, CompressedFile &file, bool write) override;

	bool Read(StreamData &stream_data) override;
	void FinalizeRead(StreamData &stream_data) override;
	void Write(CompressedFile &file, StreamData &stream_data, data_ptr_t buffer, int64_t nr_bytes) override;

	void Close() override;
	void AbortWrite() override;

	void FlushStream();
	void WriteCompressedOutput(bool force);
	bool ReadNextMemberHeader(StreamData &stream_data);
};

GZipStreamWrapper::~GZipStreamWrapper() {
	// avoid closing if destroyed during stack unwinding
	if (Exception::UncaughtException()) {
		return;
	}
	try {
		GZipStreamWrapper::Close();
	} catch (std::exception &ex) {
		if (file && file->child_handle) {
			// FIXME: Make any log context available here.
			ErrorData data(ex);
			try {
				const auto logger = file->child_handle->logger;
				if (logger) {
					DUCKDB_LOG_ERROR(logger, "GZipStreamWrapper::~GZipStreamWrapper()\t\t" + data.Message())
				}
			} catch (...) { // NOLINT
			}
		}
	} catch (...) { // NOLINT
	}
}

void GZipStreamWrapper::Initialize(Context &context, CompressedFile &file, bool write) {
	D_ASSERT(!file_initialized);
	this->file = &file;
	this->writing = write;

	uint8_t gzip_hdr[GZIP_HEADER_MINSIZE];
	if (write) {
		crc = 0;
		total_size = 0;

		GZipStream::InitializeGZIPHeader(gzip_hdr);
		file.child_handle->Write(context, gzip_hdr, GZIP_HEADER_MINSIZE);

		deflater = make_uniq<DeflateCompressor>();
	} else {
		idx_t data_start = GZIP_HEADER_MINSIZE;
		auto read_count = GZipReadExact(context, *file.child_handle, gzip_hdr, GZIP_HEADER_MINSIZE);
		GZipFileSystem::VerifyGZIPHeader(gzip_hdr, read_count, &file);
		// Skip over the extra field if necessary
		if (gzip_hdr[3] & GZIP_FLAG_EXTRA) {
			uint8_t gzip_xlen[2];
			file.child_handle->Seek(data_start);
			if (GZipReadExact(context, *file.child_handle, gzip_xlen, 2) != 2) {
				throw IOException("Input is not a GZIP stream: %s", file.path);
			}
			auto xlen = NumericCast<idx_t>((uint8_t)gzip_xlen[0] | (uint8_t)gzip_xlen[1] << 8);
			data_start += xlen + 2;
		}
		// Skip over the file name if necessary
		if (gzip_hdr[3] & GZIP_FLAG_NAME) {
			file.child_handle->Seek(data_start);
			data_start += GZipConsumeString(context, *file.child_handle);
		}
		file.child_handle->Seek(data_start);
		file.AddConsumedBytes(data_start);
		// stream is now set to beginning of payload data
		inflater = make_uniq<DeflateDecompressor>(true);
	}
	file_initialized = true;
}

bool GZipStreamWrapper::ReadNextMemberHeader(StreamData &sd) {
	while (sd.in_buff_start < sd.in_buff_end) {
		auto available = NumericCast<idx_t>(sd.in_buff_end - sd.in_buff_start);
		switch (read_state) {
		case GZipReadState::FOOTER: {
			auto consume_count = MinValue<idx_t>(available, state_bytes_remaining);
			sd.in_buff_start += consume_count;
			state_bytes_remaining -= consume_count;
			if (state_bytes_remaining > 0) {
				return false;
			}
			read_state = GZipReadState::HEADER;
			gzip_header_size = GZIP_FOOTER_SIZE;
			gzip_header_bytes = 0;
			break;
		}
		case GZipReadState::HEADER: {
			auto consume_count = MinValue<idx_t>(available, GZIP_HEADER_MINSIZE - gzip_header_bytes);
			memcpy(gzip_header + gzip_header_bytes, sd.in_buff_start, consume_count);
			sd.in_buff_start += consume_count;
			gzip_header_bytes += consume_count;
			gzip_header_size += consume_count;
			if (gzip_header_bytes < GZIP_HEADER_MINSIZE) {
				return false;
			}
			GZipFileSystem::VerifyGZIPHeader(gzip_header, GZIP_HEADER_MINSIZE, nullptr);
			if (gzip_header[3] & GZIP_FLAG_EXTRA) {
				read_state = GZipReadState::EXTRA_LENGTH;
				gzip_xlen_bytes = 0;
			} else if (gzip_header[3] & GZIP_FLAG_NAME) {
				read_state = GZipReadState::FILE_NAME;
			} else {
				read_state = GZipReadState::DEFLATE;
				return true;
			}
			break;
		}
		case GZipReadState::EXTRA_LENGTH: {
			auto consume_count = MinValue<idx_t>(available, 2 - gzip_xlen_bytes);
			memcpy(gzip_xlen + gzip_xlen_bytes, sd.in_buff_start, consume_count);
			sd.in_buff_start += consume_count;
			gzip_xlen_bytes += consume_count;
			gzip_header_size += consume_count;
			if (gzip_xlen_bytes < 2) {
				return false;
			}
			state_bytes_remaining = NumericCast<idx_t>((uint8_t)gzip_xlen[0] | (uint8_t)gzip_xlen[1] << 8);
			if (gzip_header_size + state_bytes_remaining >= GZIP_HEADER_MAXSIZE) {
				throw DataCorruptionException("Extra field resulting in GZIP header larger than defined maximum (%d)",
				                              GZIP_HEADER_MAXSIZE);
			}
			read_state = GZipReadState::EXTRA_DATA;
			break;
		}
		case GZipReadState::EXTRA_DATA: {
			auto consume_count = MinValue<idx_t>(available, state_bytes_remaining);
			sd.in_buff_start += consume_count;
			state_bytes_remaining -= consume_count;
			gzip_header_size += consume_count;
			if (state_bytes_remaining > 0) {
				return false;
			}
			if (gzip_header[3] & GZIP_FLAG_NAME) {
				read_state = GZipReadState::FILE_NAME;
			} else {
				read_state = GZipReadState::DEFLATE;
				return true;
			}
			break;
		}
		case GZipReadState::FILE_NAME:
			while (sd.in_buff_start < sd.in_buff_end) {
				auto c = *sd.in_buff_start++;
				gzip_header_size++;
				if (gzip_header_size >= GZIP_HEADER_MAXSIZE) {
					throw DataCorruptionException("Filename resulting in GZIP header larger than defined maximum (%d)",
					                              GZIP_HEADER_MAXSIZE);
				}
				if (c == '\0') {
					read_state = GZipReadState::DEFLATE;
					return true;
				}
			}
			return false;
		case GZipReadState::DEFLATE:
			return true;
		}
	}
	return false;
}

bool GZipStreamWrapper::Read(StreamData &sd) {
	// Handling for the concatenated files
	if (sd.refresh && read_state == GZipReadState::DEFLATE) {
		read_state = GZipReadState::FOOTER;
		state_bytes_remaining = GZIP_FOOTER_SIZE;
	}
	if (read_state != GZipReadState::DEFLATE) {
		if (!ReadNextMemberHeader(sd)) {
			return false;
		}
		sd.refresh = false;
		inflater->Reset();
	}
	if (sd.in_buff_start == sd.in_buff_end) {
		return false;
	}

	// actually decompress
	auto in = const_data_ptr_cast(sd.in_buff_start);
	auto out = sd.out_buff_end;
	auto status = inflater->Inflate(in, sd.in_buff_end, out, sd.out_buff.get() + sd.out_buf_size);
	if (status == InflateStatus::DATA_ERROR) {
		throw IOException("Failed to decode gzip stream: %s", inflater->ErrorMessage());
	}
	// update pointers following inflate()
	sd.in_buff_start += in - sd.in_buff_start;
	sd.out_buff_end = out;

	// if stream ended, deallocate inflator
	if (status == InflateStatus::STREAM_END) {
		// Concatenated GZIP potentially coming up - refresh input buffer
		sd.refresh = true;
	}
	return false;
}

void GZipStreamWrapper::FinalizeRead(StreamData &) {
	if (read_state == GZipReadState::HEADER && gzip_header_bytes == 0) {
		return;
	}
	throw IOException("Unexpected end of GZIP stream: %s", file->path);
}

void GZipStreamWrapper::WriteCompressedOutput(bool force) {
	// batch small outputs into buffer-sized writes
	if (deflater->OutputSize() == 0 || (!force && deflater->OutputSize() < file->stream_data.out_buf_size)) {
		return;
	}
	file->child_handle->Write(*file->context, deflater->Output(), deflater->OutputSize());
	deflater->ClearOutput();
}

void GZipStreamWrapper::Write(CompressedFile &file, StreamData &sd, data_ptr_t uncompressed_data,
                              int64_t uncompressed_size) {
	// update the src and the total size
	crc = GZipCRC32(crc, uncompressed_data, UnsafeNumericCast<idx_t>(uncompressed_size));
	total_size += UnsafeNumericCast<idx_t>(uncompressed_size);

	// feed large writes in pieces, so that the compressed output buffer stays bounded
	static constexpr idx_t WRITE_PIECE_SIZE = 1U << 18;
	auto remaining = UnsafeNumericCast<idx_t>(uncompressed_size);
	while (remaining > 0) {
		auto piece = MinValue<idx_t>(remaining, WRITE_PIECE_SIZE);
		deflater->Write(uncompressed_data, piece);
		WriteCompressedOutput(false);
		uncompressed_data += piece;
		remaining -= piece;
	}
}

void GZipStreamWrapper::FlushStream() {
	deflater->Finish();
	WriteCompressedOutput(true);
}

void GZipStreamWrapper::Close() {
	if (!file_initialized) {
		return;
	}
	if (writing) {
		// flush anything remaining in the stream
		FlushStream();

		// write the footer
		unsigned char gzip_footer[GZipStream::GZIP_FOOTER_SIZE];
		GZipStream::InitializeGZIPFooter(gzip_footer, crc, total_size);
		file->child_handle->Write(*file->context, gzip_footer, GZipStream::GZIP_FOOTER_SIZE);
	}
	AbortWrite();
}

void GZipStreamWrapper::AbortWrite() {
	if (!file_initialized) {
		return;
	}
	deflater.reset();
	inflater.reset();
	file_initialized = false;
	file = nullptr;
}

struct GZipFileSystemHolder {
	GZipFileSystem gzip_fs;
};

class GZipFile : private GZipFileSystemHolder, public CompressedFile {
public:
	GZipFile(Context &context, unique_ptr<FileHandle> child_handle_p, const string &path, bool write)
	    : CompressedFile(gzip_fs, std::move(child_handle_p), path) {
		Initialize(context, write);
	}
	FileCompressionType GetFileCompressionType() override {
		return FileCompressionType::GZIP;
	}
};

} // namespace

void GZipFileSystem::VerifyGZIPHeader(uint8_t gzip_hdr[], idx_t read_count, optional_ptr<CompressedFile> source_file) {
	// include the filename in the error message if known
	string file_info = source_file ? ": " + source_file->path : "";

	// check for incorrectly formatted files
	if (read_count != GZIP_HEADER_MINSIZE) {
		throw IOException("Input is not a GZIP stream" + file_info);
	}
	if (gzip_hdr[0] != 0x1F || gzip_hdr[1] != 0x8B) { // magic header
		throw IOException("Input is not a GZIP stream" + file_info);
	}
	if (gzip_hdr[2] != GZIP_COMPRESSION_DEFLATE) { // compression method
		throw IOException("Unsupported GZIP compression method" + file_info);
	}
	if (gzip_hdr[3] & GZIP_FLAG_UNSUPPORTED) {
		throw IOException("Unsupported GZIP archive" + file_info);
	}
}

bool GZipFileSystem::CheckIsZip(const char *data, duckdb::idx_t size) {
	if (size < GZIP_HEADER_MINSIZE) {
		return false;
	}

	auto data_ptr = reinterpret_cast<const uint8_t *>(data);
	if (data_ptr[0] != 0x1F || data_ptr[1] != 0x8B) {
		return false;
	}

	if (data_ptr[2] != GZIP_COMPRESSION_DEFLATE) {
		return false;
	}

	return true;
}

string GZipFileSystem::UncompressGZIPString(const string &in) {
	return UncompressGZIPString(in.data(), in.size());
}

string GZipFileSystem::UncompressGZIPString(const char *data, idx_t size) {
	// decompress file
	auto body_ptr = data;

	uint8_t gzip_hdr[GZIP_HEADER_MINSIZE];

	// check for incorrectly formatted files

	// TODO this is mostly the same as gzip_file_system.cpp
	if (size < GZIP_HEADER_MINSIZE) {
		throw IOException("Input is not a GZIP stream");
	}
	memcpy(gzip_hdr, body_ptr, GZIP_HEADER_MINSIZE);
	body_ptr += GZIP_HEADER_MINSIZE;
	GZipFileSystem::VerifyGZIPHeader(gzip_hdr, GZIP_HEADER_MINSIZE, nullptr);

	if (gzip_hdr[3] & GZIP_FLAG_EXTRA) {
		throw IOException("Extra field in a GZIP stream unsupported");
	}

	if (gzip_hdr[3] & GZIP_FLAG_NAME) {
		auto end_ptr = data + size;
		while (body_ptr < end_ptr) {
			if (*body_ptr++ == '\0') {
				break;
			}
		}
	}

	// stream is now set to beginning of payload data
	DeflateDecompressor inflater(true);
	auto in = const_uchar_ptr_cast(body_ptr);
	auto in_end = const_uchar_ptr_cast(data + size);

	string decompressed;
	// decompress in chunks
	constexpr idx_t CHUNK_SIZE = 1u << 16;
	auto chunk = make_unsafe_uniq_array<uint8_t>(CHUNK_SIZE);
	while (true) {
		auto out = chunk.get();
		auto status = inflater.Inflate(in, in_end, out, chunk.get() + CHUNK_SIZE);
		if (status == InflateStatus::NEED_INPUT || status == InflateStatus::DATA_ERROR) {
			throw IOException("Failed to uncompress");
		}
		decompressed.append(char_ptr_cast(chunk.get()), NumericCast<idx_t>(out - chunk.get()));
		if (status == InflateStatus::STREAM_END) {
			break;
		}
	}

	if (decompressed.empty()) {
		throw IOException("Failed to uncompress");
	}
	return decompressed;
}

unique_ptr<FileHandle> GZipFileSystem::OpenCompressedFile(Context &context, unique_ptr<FileHandle> handle, bool write) {
	try {
		auto path = handle->path;
		return make_uniq<GZipFile>(context, std::move(handle), path, write);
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

unique_ptr<StreamWrapper> GZipFileSystem::CreateStream() {
	return make_uniq<GZipStreamWrapper>();
}

idx_t GZipFileSystem::InBufferSize() {
	return BUFFER_SIZE;
}

idx_t GZipFileSystem::OutBufferSize() {
	return BUFFER_SIZE;
}

} // namespace duckdb
