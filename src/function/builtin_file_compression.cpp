#include "duckdb/catalog/catalog.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/gzip/deflate.hpp"
#include "duckdb/common/gzip/gzip_stream.hpp"
#include "duckdb/common/helper.hpp"
#include "duckdb/common/limits.hpp"
#include "duckdb/common/numeric_utils.hpp"
#include "duckdb/function/built_in_functions.hpp"
#include "duckdb/function/file_compression_function.hpp"
#include "duckdb/parser/parsed_data/create_scalar_function_info.hpp"
#include "duckdb/parser/parsed_data/create_schema_info.hpp"

#include "zstd.h"

namespace duckdb {

namespace {

constexpr uint8_t GZIP_COMPRESSION_DEFLATE = 0x08;
constexpr uint8_t GZIP_FLAG_ASCII = 0x1;
constexpr uint8_t GZIP_FLAG_MULTIPART = 0x2;
constexpr uint8_t GZIP_FLAG_EXTRA = 0x4;
constexpr uint8_t GZIP_FLAG_NAME = 0x8;
constexpr uint8_t GZIP_FLAG_COMMENT = 0x10;
constexpr uint8_t GZIP_FLAG_ENCRYPT = 0x20;
constexpr uint8_t GZIP_FLAG_UNSUPPORTED = GZIP_FLAG_ASCII | GZIP_FLAG_MULTIPART | GZIP_FLAG_COMMENT | GZIP_FLAG_ENCRYPT;
constexpr uint8_t GZIP_HEADER_MINSIZE = 10;
constexpr idx_t GZIP_HEADER_MAXSIZE = 1u << 15;
constexpr uint8_t GZIP_FOOTER_SIZE = 8;
//! The extra field of a BGZF member: the "BC" subfield, which holds the size of the member minus one
constexpr uint8_t BGZF_EXTRA_SIZE = 8;
constexpr idx_t BGZF_MAX_MEMBER_SIZE = 1u << 16;
//! The input of a member that bgzip writes, so that the compressed member stays below BGZF_MAX_MEMBER_SIZE
constexpr idx_t BGZF_FRAME_SIZE = 65280;

enum class GZipDecodeState : uint8_t { HEADER, EXTRA_LENGTH, EXTRA_DATA, FILE_NAME, DEFLATE, FOOTER };

//! Decodes a gzip stream of one or more members, parsing the member headers in the stream
class GZipDecoder : public FileDecoder {
public:
	GZipDecoder() : inflater(true) {
	}

	void Decode(FileDecodeBuffers &buffers) override;
	void Finish() override;

private:
	//! Consume member header (or footer) bytes, returns true once the deflate data of a member starts
	bool ConsumeHeader(FileDecodeBuffers &buffers);
	void VerifyHeader() const;

private:
	//! Streaming, as consecutive calls write to different buffers
	DeflateDecompressor inflater;
	GZipDecodeState state = GZipDecodeState::HEADER;
	idx_t state_bytes_remaining = 0;
	idx_t header_size = 0;
	idx_t header_bytes = 0;
	uint8_t header[GZIP_HEADER_MINSIZE];
	idx_t xlen_bytes = 0;
	uint8_t xlen[2];
	//! Number of members whose header was read
	idx_t member_count = 0;
};

void GZipDecoder::VerifyHeader() const {
	if (header[0] != 0x1F || header[1] != 0x8B) {
		throw IOException("Input is not a GZIP stream");
	}
	if (header[2] != GZIP_COMPRESSION_DEFLATE) {
		throw IOException("Unsupported GZIP compression method");
	}
	if (header[3] & GZIP_FLAG_UNSUPPORTED) {
		throw IOException("Unsupported GZIP archive");
	}
}

bool GZipDecoder::ConsumeHeader(FileDecodeBuffers &buffers) {
	while (buffers.in < buffers.in_end) {
		auto available = NumericCast<idx_t>(buffers.in_end - buffers.in);
		switch (state) {
		case GZipDecodeState::FOOTER: {
			auto consume_count = MinValue<idx_t>(available, state_bytes_remaining);
			buffers.in += consume_count;
			state_bytes_remaining -= consume_count;
			if (state_bytes_remaining > 0) {
				return false;
			}
			state = GZipDecodeState::HEADER;
			header_size = 0;
			header_bytes = 0;
			break;
		}
		case GZipDecodeState::HEADER: {
			auto consume_count = MinValue<idx_t>(available, GZIP_HEADER_MINSIZE - header_bytes);
			memcpy(header + header_bytes, buffers.in, consume_count);
			buffers.in += consume_count;
			header_bytes += consume_count;
			header_size += consume_count;
			if (header_bytes < GZIP_HEADER_MINSIZE) {
				return false;
			}
			VerifyHeader();
			member_count++;
			if (header[3] & GZIP_FLAG_EXTRA) {
				state = GZipDecodeState::EXTRA_LENGTH;
				xlen_bytes = 0;
			} else if (header[3] & GZIP_FLAG_NAME) {
				state = GZipDecodeState::FILE_NAME;
			} else {
				state = GZipDecodeState::DEFLATE;
				return true;
			}
			break;
		}
		case GZipDecodeState::EXTRA_LENGTH: {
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
			state = GZipDecodeState::EXTRA_DATA;
			break;
		}
		case GZipDecodeState::EXTRA_DATA: {
			auto consume_count = MinValue<idx_t>(available, state_bytes_remaining);
			buffers.in += consume_count;
			state_bytes_remaining -= consume_count;
			header_size += consume_count;
			if (state_bytes_remaining > 0) {
				return false;
			}
			if (header[3] & GZIP_FLAG_NAME) {
				state = GZipDecodeState::FILE_NAME;
			} else {
				state = GZipDecodeState::DEFLATE;
				return true;
			}
			break;
		}
		case GZipDecodeState::FILE_NAME:
			while (buffers.in < buffers.in_end) {
				auto c = *buffers.in++;
				header_size++;
				if (header_size >= GZIP_HEADER_MAXSIZE) {
					throw DataCorruptionException("Filename resulting in GZIP header larger than defined maximum (%d)",
					                              GZIP_HEADER_MAXSIZE);
				}
				if (c == '\0') {
					state = GZipDecodeState::DEFLATE;
					return true;
				}
			}
			return false;
		case GZipDecodeState::DEFLATE:
			return true;
		}
	}
	return false;
}

void GZipDecoder::Decode(FileDecodeBuffers &buffers) {
	while (true) {
		if (state != GZipDecodeState::DEFLATE) {
			if (!ConsumeHeader(buffers)) {
				return;
			}
			inflater.Reset();
		}
		if (buffers.out == buffers.out_end) {
			return;
		}
		switch (inflater.Inflate(buffers.in, buffers.in_end, buffers.out, buffers.out_end)) {
		case InflateStatus::STREAM_END:
			// the member ended: its footer follows, then possibly another member
			state = GZipDecodeState::FOOTER;
			state_bytes_remaining = GZIP_FOOTER_SIZE;
			break;
		case InflateStatus::NEED_INPUT:
		case InflateStatus::NEED_OUTPUT:
			return;
		case InflateStatus::DATA_ERROR:
			throw IOException("Failed to decode gzip stream: %s", inflater.ErrorMessage());
		}
	}
}

void GZipDecoder::Finish() {
	if (member_count == 0) {
		throw IOException("Input is not a GZIP stream");
	}
	if (state != GZipDecodeState::HEADER || header_bytes != 0) {
		throw IOException("Unexpected end of GZIP stream");
	}
}

//! Finds the members of a BGZF file: gzip members whose header holds their compressed size, and whose footer holds
//! their decompressed size
class BGZFFrameScanner : public FileFrameScanner {
public:
	bool Scan(const_data_ptr_t data, idx_t size, vector<FileCompressionFrame> &frames) override {
		idx_t position = 0;
		while (position < size) {
			if (skip_remaining > 0) {
				auto skip_count = MinValue<idx_t>(skip_remaining, size - position);
				// the member ends with the decompressed size (ISIZE), modulo 2^32
				const idx_t isize_start = skip_remaining > sizeof(uint32_t) ? skip_remaining - sizeof(uint32_t) : 0;
				for (idx_t idx = isize_start; idx < skip_count; idx++) {
					isize = (isize >> 8) | (static_cast<uint32_t>(data[position + idx]) << 24);
				}
				position += skip_count;
				skip_remaining -= skip_count;
				if (skip_remaining == 0) {
					FileCompressionFrame frame;
					frame.compressed_end = stream_offset + position;
					frame.decompressed_size = isize;
					frames.push_back(frame);
				}
				continue;
			}
			header.push_back(data[position++]);
			if (header.size() == FIXED_HEADER_SIZE) {
				if (header[0] != 0x1F || header[1] != 0x8B || header[2] != GZIP_COMPRESSION_DEFLATE ||
				    !(header[3] & GZIP_FLAG_EXTRA)) {
					return false;
				}
				header_size = FIXED_HEADER_SIZE + NumericCast<idx_t>(header[10] | header[11] << 8);
			}
			if (header.size() < FIXED_HEADER_SIZE || header.size() < header_size) {
				continue;
			}
			auto member_size = FindMemberSize();
			if (!member_size.IsValid() || member_size.GetIndex() < header_size + GZIP_FOOTER_SIZE) {
				return false;
			}
			skip_remaining = member_size.GetIndex() - header_size;
			isize = 0;
			header.clear();
		}
		stream_offset += size;
		return true;
	}

private:
	//! The size of the member, from the "BC" subfield of the extra field
	optional_idx FindMemberSize() const {
		idx_t offset = FIXED_HEADER_SIZE;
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
	static constexpr idx_t FIXED_HEADER_SIZE = GZIP_HEADER_MINSIZE + 2;
	idx_t stream_offset = 0;
	vector<uint8_t> header;
	idx_t header_size = 0;
	idx_t skip_remaining = 0;
	uint32_t isize = 0;
};

constexpr int32_t GZIP_DEFAULT_LEVEL = 6;

//! Compresses a gzip member. A member that fits in BGZF_MAX_MEMBER_SIZE records its size in a "BC" extra field, as
//! in BGZF, so that readers find the members of a file without decoding it
void GZipCompress(const_data_ptr_t input, idx_t input_size, int32_t level, string &output) {
	if (level < 1 || level > 9) {
		throw InvalidInputException("gzip_compress: the level must be between 1 and 9, not %d", level);
	}
	const auto start = output.size();
	const idx_t header_size = GZIP_HEADER_MINSIZE + BGZF_EXTRA_SIZE;
	output.resize(start + GZipStream::MaxCompressedLength(input_size) + BGZF_EXTRA_SIZE);
	auto header = reinterpret_cast<unsigned char *>(&output[start]);
	DeflateCompressor compressor(level);
	const auto compressed_size = compressor.Compress(input, input_size, header + header_size);
	GZipStream::InitializeGZIPHeader(header);
	auto member_size = header_size + compressed_size + GZIP_FOOTER_SIZE;
	if (member_size <= BGZF_MAX_MEMBER_SIZE) {
		header[3] |= GZIP_FLAG_EXTRA;
		const auto block_size = member_size - 1;
		const uint8_t extra[BGZF_EXTRA_SIZE] = {
		    6, 0, 'B', 'C', 2, 0, static_cast<uint8_t>(block_size & 0xFF), static_cast<uint8_t>(block_size >> 8)};
		memcpy(header + GZIP_HEADER_MINSIZE, extra, BGZF_EXTRA_SIZE);
	} else {
		memmove(header + GZIP_HEADER_MINSIZE, header + header_size, compressed_size);
		member_size -= BGZF_EXTRA_SIZE;
	}
	auto footer = header + member_size - GZIP_FOOTER_SIZE;
	GZipStream::InitializeGZIPFooter(footer, GZipCRC32(0, input, input_size), input_size);
	output.resize(start + member_size);
}

[[noreturn]] void GZipTruncated() {
	throw InvalidInputException("Failed to decompress GZIP block: unexpected end of compressed data");
}

//! Skip the header of the gzip member at in, parsing it as GZipDecoder does
const_data_ptr_t SkipGZipMemberHeader(const_data_ptr_t in, const_data_ptr_t in_end) {
	if (NumericCast<idx_t>(in_end - in) < GZIP_HEADER_MINSIZE) {
		GZipTruncated();
	}
	if (in[0] != 0x1F || in[1] != 0x8B) {
		throw InvalidInputException("Input is not a GZIP stream");
	}
	if (in[2] != GZIP_COMPRESSION_DEFLATE) {
		throw InvalidInputException("Unsupported GZIP compression method");
	}
	const auto flags = in[3];
	if (flags & GZIP_FLAG_UNSUPPORTED) {
		throw InvalidInputException("Unsupported GZIP archive");
	}
	in += GZIP_HEADER_MINSIZE;
	if (flags & GZIP_FLAG_EXTRA) {
		if (in_end - in < 2) {
			GZipTruncated();
		}
		const auto extra_size = NumericCast<idx_t>(in[0] | in[1] << 8);
		in += 2;
		if (NumericCast<idx_t>(in_end - in) < extra_size) {
			GZipTruncated();
		}
		in += extra_size;
	}
	if (flags & GZIP_FLAG_NAME) {
		auto name_end = static_cast<const_data_ptr_t>(memchr(in, '\0', NumericCast<size_t>(in_end - in)));
		if (!name_end) {
			GZipTruncated();
		}
		in = name_end + 1;
	}
	return in;
}

void GZipDecompressSized(const_data_ptr_t input, idx_t input_size, data_ptr_t output, idx_t output_size) {
	if (input_size == 0) {
		throw InvalidInputException("Input is not a GZIP stream");
	}
	// the output is one contiguous buffer, so the decompressor does not need to keep a history
	DeflateDecompressor inflater(false);
	auto in = input;
	const auto in_end = input + input_size;
	auto out = output;
	const auto out_end = output + output_size;
	while (in < in_end) {
		in = SkipGZipMemberHeader(in, in_end);
		inflater.Reset();
		switch (inflater.Inflate(in, in_end, out, out_end)) {
		case InflateStatus::STREAM_END:
			break;
		case InflateStatus::NEED_INPUT:
			GZipTruncated();
		case InflateStatus::NEED_OUTPUT:
			throw InvalidInputException("Failed to decompress GZIP block: output buffer is too small");
		default:
			throw InvalidInputException("Failed to decompress GZIP block: %s", inflater.ErrorMessage());
		}
		if (NumericCast<idx_t>(in_end - in) < GZIP_FOOTER_SIZE) {
			throw InvalidInputException("Failed to decompress GZIP block: incomplete GZIP member footer");
		}
		in += GZIP_FOOTER_SIZE;
	}
	if (out != out_end) {
		throw DataCorruptionException("GZIP uncompressed data size mismatch (expected %d, actual: %d)", output_size,
		                              NumericCast<idx_t>(out - output));
	}
}

//! Decodes a zstd stream of one or more frames
class ZstdDecoder : public FileDecoder {
public:
	ZstdDecoder() {
		stream = duckdb_zstd::ZSTD_createDStream();
		if (!stream) {
			throw InternalException("Failed to create zstd decompression stream");
		}
	}
	~ZstdDecoder() override {
		duckdb_zstd::ZSTD_freeDStream(stream);
	}

	void Decode(FileDecodeBuffers &buffers) override {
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
			throw IOException("Unexpected end of zstd stream");
		}
	}

private:
	duckdb_zstd::ZSTD_DStream *stream;
	size_t frame_remaining = 0;
};

//! Finds the frames of a zstd stream by walking the frame and block headers, without decompressing. The content size
//! of a frame is stored in its header if the writer knew it
class ZstdFrameScanner : public FileFrameScanner {
public:
	bool Scan(const_data_ptr_t data, idx_t size, vector<FileCompressionFrame> &frames) override {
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
					FileCompressionFrame frame;
					frame.compressed_end = stream_offset + position;
					frame.decompressed_size = content_size;
					frames.push_back(frame);
					state = ScanState::MAGIC;
				} else {
					state = ScanState::BLOCK_HEADER;
				}
				continue;
			}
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
	enum class ScanState : uint8_t { MAGIC, FRAME_HEADER_DESCRIPTOR, FRAME_HEADER, SKIPPABLE_SIZE, BLOCK_HEADER, SKIP };

	void SetState(ScanState new_state, idx_t new_needed) {
		state = new_state;
		needed = new_needed;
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
				SetState(ScanState::FRAME_HEADER_DESCRIPTOR, 1);
			} else if ((magic & ZSTD_MAGIC_SKIPPABLE_MASK) == ZSTD_MAGIC_SKIPPABLE_START) {
				SetState(ScanState::SKIPPABLE_SIZE, 4);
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
			static constexpr idx_t DICTIONARY_ID_SIZES[] = {0, 1, 2, 4};
			static constexpr idx_t CONTENT_SIZE_SIZES[] = {0, 2, 4, 8};
			content_size_bytes = CONTENT_SIZE_SIZES[content_size_flag];
			if (single_segment && content_size_flag == 0) {
				content_size_bytes = 1;
			}
			// the window descriptor and the dictionary id precede the content size
			const idx_t header_rest =
			    (single_segment ? 0 : 1) + DICTIONARY_ID_SIZES[descriptor & 0x03] + content_size_bytes;
			content_size = optional_idx();
			if (header_rest == 0) {
				SetState(ScanState::BLOCK_HEADER, 3);
			} else {
				SetState(ScanState::FRAME_HEADER, header_rest);
			}
			return true;
		}
		case ScanState::FRAME_HEADER: {
			auto content_size_field = buffer + needed - content_size_bytes;
			switch (content_size_bytes) {
			case 1:
				content_size = content_size_field[0];
				break;
			case 2:
				content_size = NumericCast<idx_t>(Load<uint16_t>(content_size_field)) + 256;
				break;
			case 4:
				content_size = Load<uint32_t>(content_size_field);
				break;
			case 8:
				content_size = Load<uint64_t>(content_size_field);
				break;
			default:
				break;
			}
			SetState(ScanState::BLOCK_HEADER, 3);
			return true;
		}
		case ScanState::SKIPPABLE_SIZE:
			// a skippable frame decompresses to nothing
			content_size = 0;
			Skip(Load<uint32_t>(buffer), true);
			needed = 4;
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
			idx_t content_bytes = block_type == 1 ? 1 : block_size;
			if (last_block && has_checksum) {
				content_bytes += 4;
			}
			Skip(content_bytes, last_block);
			needed = last_block ? 4 : 3;
			return true;
		}
		default:
			throw InternalException("ZstdFrameScanner: unexpected state");
		}
	}

private:
	ScanState state = ScanState::MAGIC;
	//! The header bytes the current state needs
	idx_t needed = 4;
	data_t buffer[16];
	idx_t buffer_size = 0;
	idx_t skip_remaining = 0;
	bool frame_ends_after_skip = false;
	bool has_checksum = false;
	idx_t content_size_bytes = 0;
	optional_idx content_size;
	idx_t stream_offset = 0;
};

void ZstdDecompressSized(const_data_ptr_t input, idx_t input_size, data_ptr_t output, idx_t output_size) {
	auto res = duckdb_zstd::ZSTD_decompress(output, output_size, input, input_size);
	if (duckdb_zstd::ZSTD_isError(res) || res != output_size) {
		throw InvalidInputException("ZSTD Decompression failure");
	}
}

void ZstdCompress(const_data_ptr_t input, idx_t input_size, int32_t level, string &output) {
	if (level < duckdb_zstd::ZSTD_minCLevel() || level > duckdb_zstd::ZSTD_maxCLevel()) {
		throw InvalidInputException("zstd_compress: the level must be between %d and %d, not %d",
		                            duckdb_zstd::ZSTD_minCLevel(), duckdb_zstd::ZSTD_maxCLevel(), level);
	}
	const auto start = output.size();
	output.resize(start + duckdb_zstd::ZSTD_compressBound(input_size));
	auto res = duckdb_zstd::ZSTD_compress(&output[start], output.size() - start, input, input_size, level);
	if (duckdb_zstd::ZSTD_isError(res)) {
		throw IOException("Failed to compress zstd stream: %s", duckdb_zstd::ZSTD_getErrorName(res));
	}
	output.resize(start + res);
}

} // namespace

bool GZipStream::IsGZip(const char *data, idx_t size) {
	auto bytes = const_data_ptr_cast(data);
	return size >= GZIP_HEADER_MINSIZE && bytes[0] == 0x1F && bytes[1] == 0x8B && bytes[2] == GZIP_COMPRESSION_DEFLATE;
}

string GZipStream::DecompressString(const char *data, idx_t size) {
	GZipDecoder decoder;
	FileDecodeBuffers buffers;
	buffers.in = const_data_ptr_cast(data);
	buffers.in_end = buffers.in + size;
	string result;
	idx_t result_size = 0;
	while (true) {
		if (result_size == result.size()) {
			result.resize(MaxValue<idx_t>(result.size() * 2, MaxValue<idx_t>(size * 2, 4096)));
		}
		auto out_start = data_ptr_cast(&result[0]) + result_size;
		buffers.out = out_start;
		buffers.out_end = data_ptr_cast(&result[0]) + result.size();
		auto in_start = buffers.in;
		decoder.Decode(buffers);
		result_size += NumericCast<idx_t>(buffers.out - out_start);
		if (buffers.out != buffers.out_end && (buffers.in == buffers.in_end || buffers.in == in_start)) {
			break;
		}
	}
	decoder.Finish();
	result.resize(result_size);
	return result;
}

string GZipStream::DecompressString(const string &data) {
	return DecompressString(data.data(), data.size());
}

void BuiltinFunctions::RegisterFileCompressionCodec(FileCompressionCodecFunctions &codec) {
	for (auto &set : codec.CreateFunctions()) {
		CreateScalarFunctionInfo info(std::move(set));
		FileCompressionFunction::SetSchema(info);
		info.internal = true;
		catalog.CreateFunction(transaction, info);
	}
}

void BuiltinFunctions::RegisterFileCompressionFunctions() {
	CreateSchemaInfo schema;
	schema.SetQualifiedName(QualifiedName({Identifier(FileCompressionFunction::SCHEMA)}, Identifier()));
	schema.internal = true;
	schema.on_conflict = OnCreateConflict::IGNORE_ON_CONFLICT;
	catalog.CreateSchema(transaction, schema);

	FileCompressionCodecFunctions gzip;
	gzip.name = "gzip";
	gzip.file_extensions = {".gz"};
	gzip.create_decoder = []() -> unique_ptr<FileDecoder> {
		return make_uniq<GZipDecoder>();
	};
	gzip.create_frame_scanner = []() -> unique_ptr<FileFrameScanner> {
		return make_uniq<BGZFFrameScanner>();
	};
	gzip.decompress_sized = GZipDecompressSized;
	gzip.compress = GZipCompress;
	gzip.default_level = GZIP_DEFAULT_LEVEL;
	gzip.frame_size = BGZF_FRAME_SIZE;
	RegisterFileCompressionCodec(gzip);

	FileCompressionCodecFunctions zstd;
	zstd.name = "zstd";
	zstd.file_extensions = {".zst"};
	zstd.create_decoder = []() -> unique_ptr<FileDecoder> {
		return make_uniq<ZstdDecoder>();
	};
	zstd.create_frame_scanner = []() -> unique_ptr<FileFrameScanner> {
		return make_uniq<ZstdFrameScanner>();
	};
	zstd.decompress_sized = ZstdDecompressSized;
	zstd.compress = ZstdCompress;
	zstd.default_level = ZSTD_CLEVEL_DEFAULT;
	RegisterFileCompressionCodec(zstd);
}

} // namespace duckdb
