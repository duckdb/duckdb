#include "duckdb/common/gzip_file_system.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/common/numeric_utils.hpp"

#include "miniz.hpp"
#include "miniz_wrapper.hpp"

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

enum class GZipReadState : uint8_t { DEFLATE, FOOTER, HEADER, EXTRA_LENGTH, EXTRA_DATA, FILE_NAME };

//! Writes a gzip stream, reading goes through GZipStreamDecoder
struct MiniZStreamWrapper : public StreamWrapper {
	~MiniZStreamWrapper() override;

	CompressedFile *file = nullptr;
	unique_ptr<duckdb_miniz::mz_stream> mz_stream_ptr;
	duckdb_miniz::mz_ulong crc;
	idx_t total_size;

public:
	void Initialize(Context &context, CompressedFile &file, bool write) override;

	bool Read(StreamData &stream_data) override;
	void Write(CompressedFile &file, StreamData &stream_data, data_ptr_t buffer, int64_t nr_bytes) override;

	void Close() override;
	void AbortWrite() override;

	void FlushStream() const;
};

MiniZStreamWrapper::~MiniZStreamWrapper() {
	// avoid closing if destroyed during stack unwinding
	if (Exception::UncaughtException()) {
		return;
	}
	try {
		MiniZStreamWrapper::Close();
	} catch (std::exception &ex) {
		if (file && file->child_handle) {
			// FIXME: Make any log context available here.
			ErrorData data(ex);
			try {
				const auto logger = file->child_handle->logger;
				if (logger) {
					DUCKDB_LOG_ERROR(logger, "MiniZStreamWrapper::~MiniZStreamWrapper()\t\t" + data.Message())
				}
			} catch (...) { // NOLINT
			}
		}
	} catch (...) { // NOLINT
	}
}

void MiniZStreamWrapper::Initialize(Context &context, CompressedFile &file, bool write) {
	D_ASSERT(mz_stream_ptr == nullptr);
	if (!write) {
		throw InternalException("MiniZStreamWrapper only writes, reads go through the GZipStreamDecoder");
	}
	this->file = &file;
	mz_stream_ptr = make_uniq<duckdb_miniz::mz_stream>();
	memset(mz_stream_ptr.get(), 0, sizeof(duckdb_miniz::mz_stream));

	// TODO use custom alloc/free methods in miniz to throw exceptions on OOM
	uint8_t gzip_hdr[GZIP_HEADER_MINSIZE];
	crc = MZ_CRC32_INIT;
	total_size = 0;

	MiniZStream::InitializeGZIPHeader(gzip_hdr);
	file.child_handle->Write(context, gzip_hdr, GZIP_HEADER_MINSIZE);

	auto ret = mz_deflateInit2(mz_stream_ptr.get(), duckdb_miniz::MZ_DEFAULT_LEVEL, MZ_DEFLATED,
	                           -MZ_DEFAULT_WINDOW_BITS, 1, 0);
	if (ret != duckdb_miniz::MZ_OK) {
		throw InternalException("Failed to initialize miniz");
	}
}

bool MiniZStreamWrapper::Read(StreamData &sd) {
	throw InternalException("MiniZStreamWrapper only writes, reads go through the GZipStreamDecoder");
}
void MiniZStreamWrapper::Write(CompressedFile &file, StreamData &sd, data_ptr_t uncompressed_data,
                               int64_t uncompressed_size) {
	// update the src and the total size
	crc = duckdb_miniz::mz_crc32(crc, reinterpret_cast<const unsigned char *>(uncompressed_data),
	                             UnsafeNumericCast<size_t>(uncompressed_size));
	total_size += UnsafeNumericCast<idx_t>(uncompressed_size);

	auto remaining = uncompressed_size;
	while (remaining > 0) {
		auto output_remaining = UnsafeNumericCast<idx_t>((sd.out_buff.get() + sd.out_buf_size) - sd.out_buff_start);

		// miniz's avail_in is a platform-dependent unsigned int, cap ingestion bytes to avoid overflow.
		auto avail_in = MinValue<int64_t>(remaining, NumericLimits<unsigned int>::Maximum());

		mz_stream_ptr->next_in = reinterpret_cast<const unsigned char *>(uncompressed_data);
		mz_stream_ptr->avail_in = NumericCast<unsigned int>(avail_in);
		mz_stream_ptr->next_out = sd.out_buff_start;
		mz_stream_ptr->avail_out = NumericCast<unsigned int>(output_remaining);

		auto res = mz_deflate(mz_stream_ptr.get(), duckdb_miniz::MZ_NO_FLUSH);
		if (res != duckdb_miniz::MZ_OK) {
			D_ASSERT(res != duckdb_miniz::MZ_STREAM_END);
			throw InternalException("Failed to compress GZIP block");
		}
		sd.out_buff_start += output_remaining - mz_stream_ptr->avail_out;
		if (mz_stream_ptr->avail_out == 0) {
			// no more output buffer available: flush
			file.child_handle->Write(*file.context, sd.out_buff.get(),
			                         UnsafeNumericCast<idx_t>(sd.out_buff_start - sd.out_buff.get()));
			sd.out_buff_start = sd.out_buff.get();
		}
		auto written = NumericCast<idx_t>(avail_in - mz_stream_ptr->avail_in);
		uncompressed_data += written;
		remaining -= NumericCast<int64_t>(written);
	}
}

void MiniZStreamWrapper::FlushStream() const {
	auto &sd = file->stream_data;
	mz_stream_ptr->next_in = nullptr;
	mz_stream_ptr->avail_in = 0;
	while (true) {
		auto output_remaining = (sd.out_buff.get() + sd.out_buf_size) - sd.out_buff_start;
		mz_stream_ptr->next_out = sd.out_buff_start;
		mz_stream_ptr->avail_out = NumericCast<unsigned int>(output_remaining);

		auto res = mz_deflate(mz_stream_ptr.get(), duckdb_miniz::MZ_FINISH);
		sd.out_buff_start += (output_remaining - mz_stream_ptr->avail_out);
		if (sd.out_buff_start > sd.out_buff.get()) {
			file->child_handle->Write(*file->context, sd.out_buff.get(),
			                          UnsafeNumericCast<idx_t>(sd.out_buff_start - sd.out_buff.get()));
			sd.out_buff_start = sd.out_buff.get();
		}
		if (res == duckdb_miniz::MZ_STREAM_END) {
			break;
		}
		if (res != duckdb_miniz::MZ_OK) {
			throw InternalException("Failed to compress GZIP block");
		}
	}
}

void MiniZStreamWrapper::Close() {
	if (!mz_stream_ptr) {
		return;
	}
	// flush anything remaining in the stream
	FlushStream();

	// write the footer
	unsigned char gzip_footer[MiniZStream::GZIP_FOOTER_SIZE];
	MiniZStream::InitializeGZIPFooter(gzip_footer, crc, total_size);
	file->child_handle->Write(*file->context, gzip_footer, MiniZStream::GZIP_FOOTER_SIZE);
	AbortWrite();
}

void MiniZStreamWrapper::AbortWrite() {
	if (!mz_stream_ptr) {
		return;
	}
	duckdb_miniz::mz_deflateEnd(mz_stream_ptr.get());
	mz_stream_ptr = nullptr;
	file = nullptr;
}

//! Decodes a gzip stream of one or more members, parsing the member headers in the stream
class GZipStreamDecoder : public StreamDecoder {
public:
	explicit GZipStreamDecoder(string path_p) : path(std::move(path_p)) {
		memset(&stream, 0, sizeof(stream));
	}
	~GZipStreamDecoder() override {
		if (inflating) {
			duckdb_miniz::mz_inflateEnd(&stream);
		}
	}

	void Decode(StreamDecodeBuffers &buffers) override;
	void Finish() override;

private:
	//! Consume member header (or footer) bytes, returns true once the deflate data of a member starts
	bool ConsumeHeader(StreamDecodeBuffers &buffers);
	void StartInflate();

private:
	string path;
	duckdb_miniz::mz_stream stream;
	bool inflating = false;
	GZipReadState read_state = GZipReadState::HEADER;
	idx_t state_bytes_remaining = 0;
	idx_t header_size = 0;
	idx_t header_bytes = 0;
	uint8_t header[GZIP_HEADER_MINSIZE];
	idx_t xlen_bytes = 0;
	uint8_t xlen[2];
	//! Number of members whose header was read
	idx_t member_count = 0;
};

void GZipStreamDecoder::StartInflate() {
	if (inflating) {
		duckdb_miniz::mz_inflateEnd(&stream);
		inflating = false;
	}
	memset(&stream, 0, sizeof(stream));
	auto ret = duckdb_miniz::mz_inflateInit2(&stream, -MZ_DEFAULT_WINDOW_BITS);
	if (ret != duckdb_miniz::MZ_OK) {
		throw InternalException("Failed to initialize miniz");
	}
	inflating = true;
}

bool GZipStreamDecoder::ConsumeHeader(StreamDecodeBuffers &buffers) {
	while (buffers.in < buffers.in_end) {
		auto available = NumericCast<idx_t>(buffers.in_end - buffers.in);
		switch (read_state) {
		case GZipReadState::FOOTER: {
			auto consume_count = MinValue<idx_t>(available, state_bytes_remaining);
			buffers.in += consume_count;
			state_bytes_remaining -= consume_count;
			if (state_bytes_remaining > 0) {
				return false;
			}
			read_state = GZipReadState::HEADER;
			header_size = 0;
			header_bytes = 0;
			break;
		}
		case GZipReadState::HEADER: {
			auto consume_count = MinValue<idx_t>(available, GZIP_HEADER_MINSIZE - header_bytes);
			memcpy(header + header_bytes, buffers.in, consume_count);
			buffers.in += consume_count;
			header_bytes += consume_count;
			header_size += consume_count;
			if (header_bytes < GZIP_HEADER_MINSIZE) {
				return false;
			}
			GZipFileSystem::VerifyGZIPStreamHeader(header, GZIP_HEADER_MINSIZE, path);
			member_count++;
			if (header[3] & GZIP_FLAG_EXTRA) {
				read_state = GZipReadState::EXTRA_LENGTH;
				xlen_bytes = 0;
			} else if (header[3] & GZIP_FLAG_NAME) {
				read_state = GZipReadState::FILE_NAME;
			} else {
				read_state = GZipReadState::DEFLATE;
				return true;
			}
			break;
		}
		case GZipReadState::EXTRA_LENGTH: {
			auto consume_count = MinValue<idx_t>(available, 2 - xlen_bytes);
			memcpy(xlen + xlen_bytes, buffers.in, consume_count);
			buffers.in += consume_count;
			xlen_bytes += consume_count;
			header_size += consume_count;
			if (xlen_bytes < 2) {
				return false;
			}
			state_bytes_remaining = NumericCast<idx_t>(xlen[0] | xlen[1] << 8);
			if (header_size + state_bytes_remaining >= GZIP_HEADER_MAXSIZE) {
				throw DataCorruptionException("Extra field resulting in GZIP header larger than defined maximum (%d)",
				                              GZIP_HEADER_MAXSIZE);
			}
			read_state = GZipReadState::EXTRA_DATA;
			break;
		}
		case GZipReadState::EXTRA_DATA: {
			auto consume_count = MinValue<idx_t>(available, state_bytes_remaining);
			buffers.in += consume_count;
			state_bytes_remaining -= consume_count;
			header_size += consume_count;
			if (state_bytes_remaining > 0) {
				return false;
			}
			if (header[3] & GZIP_FLAG_NAME) {
				read_state = GZipReadState::FILE_NAME;
			} else {
				read_state = GZipReadState::DEFLATE;
				return true;
			}
			break;
		}
		case GZipReadState::FILE_NAME:
			while (buffers.in < buffers.in_end) {
				auto c = *buffers.in++;
				header_size++;
				if (header_size >= GZIP_HEADER_MAXSIZE) {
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

void GZipStreamDecoder::Decode(StreamDecodeBuffers &buffers) {
	while (true) {
		if (read_state != GZipReadState::DEFLATE) {
			if (!ConsumeHeader(buffers)) {
				return;
			}
			StartInflate();
		}
		if (buffers.out == buffers.out_end) {
			return;
		}
		const auto in_size =
		    MinValue<idx_t>(NumericCast<idx_t>(buffers.in_end - buffers.in), NumericLimits<uint32_t>::Maximum());
		const auto out_size =
		    MinValue<idx_t>(NumericCast<idx_t>(buffers.out_end - buffers.out), NumericLimits<uint32_t>::Maximum());
		stream.next_in = buffers.in;
		stream.avail_in = UnsafeNumericCast<uint32_t>(in_size);
		stream.next_out = buffers.out;
		stream.avail_out = UnsafeNumericCast<uint32_t>(out_size);
		auto ret = duckdb_miniz::mz_inflate(&stream, duckdb_miniz::MZ_NO_FLUSH);
		const bool progress = stream.avail_in != in_size || stream.avail_out != out_size;
		buffers.in = stream.next_in;
		buffers.out = stream.next_out;
		if (ret == duckdb_miniz::MZ_STREAM_END) {
			// the member ended: its footer follows, then possibly another member
			read_state = GZipReadState::FOOTER;
			state_bytes_remaining = GZIP_FOOTER_SIZE;
			continue;
		}
		if (ret == duckdb_miniz::MZ_BUF_ERROR && !progress) {
			// needs more input
			return;
		}
		if (ret != duckdb_miniz::MZ_OK) {
			throw IOException("Failed to decode gzip stream: %s", duckdb_miniz::mz_error(ret));
		}
		if (!progress) {
			return;
		}
	}
}

void GZipStreamDecoder::Finish() {
	if (member_count == 0) {
		throw IOException("Input is not a GZIP stream: %s", path);
	}
	if (read_state != GZipReadState::HEADER || header_bytes != 0) {
		throw IOException("Unexpected end of GZIP stream: %s", path);
	}
}

//! Finds the members of a BGZF file, a series of gzip members whose header holds the size of the member
class BGZFFrameScanner : public StreamFrameScanner {
public:
	bool Scan(const_data_ptr_t data, idx_t size, vector<idx_t> &frame_ends) override {
		idx_t position = 0;
		while (position < size) {
			if (skip_remaining > 0) {
				auto skip_count = MinValue<idx_t>(skip_remaining, size - position);
				position += skip_count;
				skip_remaining -= skip_count;
				if (skip_remaining == 0) {
					frame_ends.push_back(stream_offset + position);
				}
				continue;
			}
			header.push_back(data[position++]);
			if (header.size() == BGZF_FIXED_HEADER_SIZE) {
				if (header[0] != 0x1F || header[1] != 0x8B || header[2] != GZIP_COMPRESSION_DEFLATE ||
				    !(header[3] & GZIP_FLAG_EXTRA)) {
					return false;
				}
				header_size = BGZF_FIXED_HEADER_SIZE + NumericCast<idx_t>(header[10] | header[11] << 8);
			}
			if (header.size() < BGZF_FIXED_HEADER_SIZE || header.size() < header_size) {
				continue;
			}
			auto member_size = FindMemberSize();
			if (!member_size.IsValid() || member_size.GetIndex() < header_size + GZIP_FOOTER_SIZE) {
				return false;
			}
			skip_remaining = member_size.GetIndex() - header_size;
			header.clear();
		}
		stream_offset += size;
		return true;
	}

private:
	//! The size of the member, from the "BC" subfield of the extra field
	optional_idx FindMemberSize() const {
		idx_t offset = BGZF_FIXED_HEADER_SIZE;
		while (offset + 4 <= header_size) {
			auto subfield_size = NumericCast<idx_t>(header[offset + 2] | header[offset + 3] << 8);
			if (header[offset] == 'B' && header[offset + 1] == 'C' && subfield_size == 2 && offset + 6 <= header_size) {
				return NumericCast<idx_t>(header[offset + 4] | header[offset + 5] << 8) + 1;
			}
			offset += 4 + subfield_size;
		}
		return optional_idx();
	}

private:
	//! The gzip header up to and including the length of the extra field
	static constexpr idx_t BGZF_FIXED_HEADER_SIZE = GZIP_HEADER_MINSIZE + 2;
	idx_t stream_offset = 0;
	vector<uint8_t> header;
	idx_t header_size = 0;
	idx_t skip_remaining = 0;
};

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
	VerifyGZIPStreamHeader(gzip_hdr, read_count, source_file ? source_file->path : string());
}

void GZipFileSystem::VerifyGZIPStreamHeader(uint8_t gzip_hdr[], idx_t read_count, const string &path) {
	// include the filename in the error message if known
	string file_info = path.empty() ? "" : ": " + path;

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

	auto mz_stream_ptr = make_uniq<duckdb_miniz::mz_stream>();
	memset(mz_stream_ptr.get(), 0, sizeof(duckdb_miniz::mz_stream));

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
	auto status = duckdb_miniz::mz_inflateInit2(mz_stream_ptr.get(), -MZ_DEFAULT_WINDOW_BITS);
	if (status != duckdb_miniz::MZ_OK) {
		throw InternalException("Failed to initialize miniz");
	}

	auto bytes_remaining = size - NumericCast<idx_t>(body_ptr - data);
	mz_stream_ptr->next_in = const_uchar_ptr_cast(body_ptr);
	mz_stream_ptr->avail_in = NumericCast<unsigned int>(bytes_remaining);

	string decompressed;

	while (status == duckdb_miniz::MZ_OK) {
		unsigned char decompress_buffer[BUFSIZ];
		mz_stream_ptr->next_out = decompress_buffer;
		mz_stream_ptr->avail_out = sizeof(decompress_buffer);
		status = mz_inflate(mz_stream_ptr.get(), duckdb_miniz::MZ_NO_FLUSH);
		if (status != duckdb_miniz::MZ_STREAM_END && status != duckdb_miniz::MZ_OK) {
			duckdb_miniz::mz_inflateEnd(mz_stream_ptr.get());
			throw IOException("Failed to uncompress");
		}
		decompressed.append(char_ptr_cast(decompress_buffer), mz_stream_ptr->total_out - decompressed.size());
	}
	duckdb_miniz::mz_inflateEnd(mz_stream_ptr.get());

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
	return make_uniq<MiniZStreamWrapper>();
}

unique_ptr<StreamDecoder> GZipFileSystem::CreateDecoder(const string &path) {
	return make_uniq<GZipStreamDecoder>(path);
}

unique_ptr<StreamFrameScanner> GZipFileSystem::CreateFrameScanner() {
	return make_uniq<BGZFFrameScanner>();
}

idx_t GZipFileSystem::InBufferSize() {
	return BUFFER_SIZE;
}

idx_t GZipFileSystem::OutBufferSize() {
	return BUFFER_SIZE;
}

} // namespace duckdb
