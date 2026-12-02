#include "zstd_codec.hpp"

#include "zstd.h"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/helper.hpp"
#include "duckdb/common/numeric_utils.hpp"
#include "duckdb/function/file_compression_function.hpp"
#include "duckdb/main/extension/extension_loader.hpp"
#include "duckdb/parser/parsed_data/create_scalar_function_info.hpp"

namespace duckdb {

namespace {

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

void RegisterZstdFileCompression(ExtensionLoader &loader) {
	FileCompressionCodecFunctions zstd;
	zstd.name = "zstd";
	zstd.file_extensions = {".zst"};
	zstd.create_decoder = []() -> unique_ptr<FileDecoder> {
		return make_uniq<ZstdDecoder>();
	};
	zstd.create_frame_scanner = []() -> unique_ptr<FileFrameScanner> {
		return make_uniq<ZstdFrameScanner>();
	};
	zstd.compress = ZstdCompress;
	zstd.default_level = ZSTD_CLEVEL_DEFAULT;
	for (auto &set : zstd.CreateFunctions()) {
		CreateScalarFunctionInfo info(std::move(set));
		FileCompressionFunction::SetSchema(info);
		loader.RegisterFunction(std::move(info));
	}
}

} // namespace duckdb
