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

constexpr uint8_t GZIP_COMPRESSION_DEFLATE = GZipStream::GZIP_COMPRESSION_DEFLATE;
constexpr uint8_t GZIP_FLAG_EXTRA = GZipStream::GZIP_FLAG_EXTRA;
constexpr uint8_t GZIP_HEADER_MINSIZE = GZipStream::GZIP_HEADER_MINSIZE;
constexpr uint8_t GZIP_FOOTER_SIZE = GZipStream::GZIP_FOOTER_SIZE;
//! The extra field of a BGZF member: the "BC" subfield, which holds the size of the member minus one
constexpr uint8_t BGZF_EXTRA_SIZE = 8;
//! The maximum size of a BGZF member, and of its decompressed data
constexpr idx_t BGZF_MAX_MEMBER_SIZE = 1u << 16;
//! The input of a member that bgzip writes, so that the compressed member stays below BGZF_MAX_MEMBER_SIZE
constexpr idx_t BGZF_FRAME_SIZE = 65280;

//! Decodes a gzip stream of one or more members
class GZipDecoder : public FileDecoder {
public:
	//! Streaming, as consecutive calls write to different buffers
	GZipDecoder() : decoder(true) {
	}

	void Decode(FileDecodeBuffers &buffers) override {
		decoder.Decode(buffers.in, buffers.in_end, buffers.out, buffers.out_end);
	}
	void Finish() override {
		decoder.Finish();
	}

private:
	GZipStreamDecoder decoder;
};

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

void VerifyGZipLevel(int32_t level) {
	if (level < 1 || level > 9) {
		throw InvalidInputException("gzip_compress: the level must be between 1 and 9, not %d", level);
	}
}

//! Compresses a gzip member with a plain header, which every gzip reader accepts
void GZipCompress(const_data_ptr_t input, idx_t input_size, int32_t level, string &output) {
	VerifyGZipLevel(level);
	const auto start = output.size();
	output.resize(start + GZipStream::MaxCompressedLength(input_size));
	auto header = reinterpret_cast<unsigned char *>(&output[start]);
	DeflateCompressor compressor(level);
	const auto compressed_size = compressor.Compress(input, input_size, header + GZIP_HEADER_MINSIZE);
	GZipStream::InitializeGZIPHeader(header);
	const auto member_size = GZIP_HEADER_MINSIZE + compressed_size + GZIP_FOOTER_SIZE;
	auto footer = header + member_size - GZIP_FOOTER_SIZE;
	GZipStream::InitializeGZIPFooter(footer, GZipCRC32(0, input, input_size), input_size);
	output.resize(start + member_size);
}

//! Compresses a frame of a gzip file. A member within the BGZF limits records its size in a "BC" extra field, as in
//! BGZF, so that readers find the members of a file without decoding it
void GZipCompressFrame(const_data_ptr_t input, idx_t input_size, int32_t level, string &output) {
	if (input_size > BGZF_MAX_MEMBER_SIZE) {
		GZipCompress(input, input_size, level, output);
		return;
	}
	VerifyGZipLevel(level);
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

void GZipDecompressSized(const_data_ptr_t input, idx_t input_size, data_ptr_t output, idx_t output_size) {
	GZipStream stream;
	auto remaining = stream.Decompress(const_char_ptr_cast(input), input_size, char_ptr_cast(output), output_size);
	if (remaining != 0) {
		throw DataCorruptionException("GZIP uncompressed data size mismatch (expected %d, actual: %d)", output_size,
		                              output_size - remaining);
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
	gzip.compress_frame = GZipCompressFrame;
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
