#include "duckdb/common/gzip/gzip_stream.hpp"
#include "duckdb/common/gzip/deflate.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/helper.hpp"
#include "duckdb/common/numeric_utils.hpp"
#include "duckdb/common/string_util.hpp"

#include <cstring>

namespace duckdb {

namespace {

constexpr int GZIP_DEFAULT_LEVEL = 6;

} // namespace

GZipStreamDecoder::GZipStreamDecoder(bool streaming_p) : streaming(streaming_p), inflater(streaming_p) {
}

void GZipStreamDecoder::Fail(const string &message) const {
	if (streaming) {
		throw IOException(message);
	}
	throw InvalidInputException(message);
}

void GZipStreamDecoder::VerifyHeader() const {
	if (header[0] != 0x1F || header[1] != 0x8B) {
		Fail("Input is not a GZIP stream");
	}
	if (header[2] != GZipStream::GZIP_COMPRESSION_DEFLATE) {
		Fail("Unsupported GZIP compression method");
	}
	if (header[3] & GZipStream::GZIP_FLAG_UNSUPPORTED) {
		Fail("Unsupported GZIP archive");
	}
}

bool GZipStreamDecoder::ConsumeHeader(const_data_ptr_t &in, const_data_ptr_t in_end) {
	while (in < in_end) {
		auto available = NumericCast<idx_t>(in_end - in);
		switch (state) {
		case State::FOOTER: {
			auto consume_count = MinValue<idx_t>(available, state_bytes_remaining);
			in += consume_count;
			state_bytes_remaining -= consume_count;
			if (state_bytes_remaining > 0) {
				return false;
			}
			state = State::HEADER;
			header_size = 0;
			header_bytes = 0;
			break;
		}
		case State::HEADER: {
			auto consume_count = MinValue<idx_t>(available, GZipStream::GZIP_HEADER_MINSIZE - header_bytes);
			memcpy(header + header_bytes, in, consume_count);
			in += consume_count;
			header_bytes += consume_count;
			header_size += consume_count;
			if (header_bytes < GZipStream::GZIP_HEADER_MINSIZE) {
				return false;
			}
			VerifyHeader();
			member_count++;
			if (header[3] & GZipStream::GZIP_FLAG_EXTRA) {
				state = State::EXTRA_LENGTH;
				xlen_bytes = 0;
			} else if (header[3] & GZipStream::GZIP_FLAG_NAME) {
				state = State::FILE_NAME;
			} else if (header[3] & GZipStream::GZIP_FLAG_COMMENT) {
				state = State::COMMENT;
			} else if (header[3] & GZipStream::GZIP_FLAG_HCRC) {
				state = State::HEADER_CRC;
				state_bytes_remaining = 2;
			} else {
				state = State::DEFLATE;
				return true;
			}
			break;
		}
		case State::EXTRA_LENGTH: {
			auto consume_count = MinValue<idx_t>(available, 2 - xlen_bytes);
			memcpy(xlen + xlen_bytes, in, consume_count);
			in += consume_count;
			xlen_bytes += consume_count;
			header_size += consume_count;
			if (xlen_bytes < 2) {
				return false;
			}
			state_bytes_remaining = NumericCast<idx_t>(xlen[0] | xlen[1] << 8);
			if (header_size + state_bytes_remaining >= GZipStream::GZIP_HEADER_MAXSIZE) {
				throw DataCorruptionException("Extra field resulting in GZIP header larger than defined maximum (%d)",
				                              idx_t(GZipStream::GZIP_HEADER_MAXSIZE));
			}
			state = State::EXTRA_DATA;
			break;
		}
		case State::EXTRA_DATA: {
			auto consume_count = MinValue<idx_t>(available, state_bytes_remaining);
			in += consume_count;
			state_bytes_remaining -= consume_count;
			header_size += consume_count;
			if (state_bytes_remaining > 0) {
				return false;
			}
			if (header[3] & GZipStream::GZIP_FLAG_NAME) {
				state = State::FILE_NAME;
			} else if (header[3] & GZipStream::GZIP_FLAG_COMMENT) {
				state = State::COMMENT;
			} else if (header[3] & GZipStream::GZIP_FLAG_HCRC) {
				state = State::HEADER_CRC;
				state_bytes_remaining = 2;
			} else {
				state = State::DEFLATE;
				return true;
			}
			break;
		}
		case State::FILE_NAME: {
			bool finished = false;
			while (in < in_end) {
				auto c = *in++;
				header_size++;
				if (header_size >= GZipStream::GZIP_HEADER_MAXSIZE) {
					throw DataCorruptionException("Filename resulting in GZIP header larger than defined maximum (%d)",
					                              idx_t(GZipStream::GZIP_HEADER_MAXSIZE));
				}
				if (c == '\0') {
					finished = true;
					break;
				}
			}
			if (!finished) {
				return false;
			}
			if (header[3] & GZipStream::GZIP_FLAG_COMMENT) {
				state = State::COMMENT;
			} else if (header[3] & GZipStream::GZIP_FLAG_HCRC) {
				state = State::HEADER_CRC;
				state_bytes_remaining = 2;
			} else {
				state = State::DEFLATE;
				return true;
			}
			break;
		}
		case State::COMMENT: {
			bool finished = false;
			while (in < in_end) {
				auto c = *in++;
				header_size++;
				if (header_size >= GZipStream::GZIP_HEADER_MAXSIZE) {
					throw DataCorruptionException("Comment resulting in GZIP header larger than defined maximum (%d)",
					                              idx_t(GZipStream::GZIP_HEADER_MAXSIZE));
				}
				if (c == '\0') {
					finished = true;
					break;
				}
			}
			if (!finished) {
				return false;
			}
			if (header[3] & GZipStream::GZIP_FLAG_HCRC) {
				state = State::HEADER_CRC;
				state_bytes_remaining = 2;
			} else {
				state = State::DEFLATE;
				return true;
			}
			break;
		}
		case State::HEADER_CRC: {
			auto consume_count = MinValue<idx_t>(available, state_bytes_remaining);
			in += consume_count;
			state_bytes_remaining -= consume_count;
			header_size += consume_count;
			if (header_size >= GZipStream::GZIP_HEADER_MAXSIZE) {
				throw DataCorruptionException("Header CRC resulting in GZIP header larger than defined maximum (%d)",
				                              idx_t(GZipStream::GZIP_HEADER_MAXSIZE));
			}
			if (state_bytes_remaining > 0) {
				return false;
			}
			state = State::DEFLATE;
			return true;
		}
		case State::DEFLATE:
			return true;
		}
	}
	return false;
}

void GZipStreamDecoder::Decode(const_data_ptr_t &in, const_data_ptr_t in_end, data_ptr_t &out, data_ptr_t out_end) {
	while (true) {
		if (state != State::DEFLATE) {
			if (!ConsumeHeader(in, in_end)) {
				return;
			}
			inflater.Reset();
		}
		switch (inflater.Inflate(in, in_end, out, out_end)) {
		case InflateStatus::STREAM_END:
			// the member ended: its footer follows, then possibly another member
			state = State::FOOTER;
			state_bytes_remaining = GZipStream::GZIP_FOOTER_SIZE;
			break;
		case InflateStatus::NEED_INPUT:
		case InflateStatus::NEED_OUTPUT:
			return;
		case InflateStatus::DATA_ERROR:
			if (streaming) {
				Fail(StringUtil::Format("Failed to decode gzip stream: %s", inflater.ErrorMessage()));
			}
			Fail(StringUtil::Format("Failed to decompress GZIP block: %s", inflater.ErrorMessage()));
		}
	}
}

void GZipStreamDecoder::Finish() {
	if (member_count == 0) {
		Fail(streaming || header_bytes == 0 ? "Input is not a GZIP stream"
		                                    : "Failed to decompress GZIP block: unexpected end of compressed data");
	}
	if (state == State::HEADER && header_bytes == 0) {
		return;
	}
	if (streaming) {
		Fail("Unexpected end of GZIP stream");
	}
	if (state == State::FOOTER) {
		Fail("Failed to decompress GZIP block: incomplete GZIP member footer");
	}
	Fail("Failed to decompress GZIP block: unexpected end of compressed data");
}

idx_t GZipStream::MaxCompressedLength(idx_t input_size) {
	return DeflateCompressor::MaxCompressedSize(input_size) + GZIP_HEADER_MINSIZE + GZIP_FOOTER_SIZE;
}

void GZipStream::InitializeGZIPHeader(unsigned char *gzip_header) {
	memset(gzip_header, 0, GZIP_HEADER_MINSIZE);
	gzip_header[0] = 0x1F;
	gzip_header[1] = 0x8B;
	gzip_header[2] = GZIP_COMPRESSION_DEFLATE;
	gzip_header[9] = 0xFF;
}

void GZipStream::InitializeGZIPFooter(unsigned char *gzip_footer, uint32_t crc, idx_t uncompressed_size) {
	gzip_footer[0] = crc & 0xFF;
	gzip_footer[1] = (crc >> 8) & 0xFF;
	gzip_footer[2] = (crc >> 16) & 0xFF;
	gzip_footer[3] = (crc >> 24) & 0xFF;
	gzip_footer[4] = uncompressed_size & 0xFF;
	gzip_footer[5] = (uncompressed_size >> 8) & 0xFF;
	gzip_footer[6] = (uncompressed_size >> 16) & 0xFF;
	gzip_footer[7] = (uncompressed_size >> 24) & 0xFF;
}

bool GZipStream::IsGZip(const char *data, idx_t size) {
	auto bytes = const_data_ptr_cast(data);
	return size >= GZIP_HEADER_MINSIZE && bytes[0] == 0x1F && bytes[1] == 0x8B && bytes[2] == GZIP_COMPRESSION_DEFLATE;
}

string GZipStream::DecompressString(const char *data, idx_t size) {
	GZipStreamDecoder decoder(true);
	auto in = const_data_ptr_cast(data);
	const auto in_end = in + size;
	string result;
	idx_t result_size = 0;
	while (true) {
		if (result_size == result.size()) {
			result.resize(MaxValue<idx_t>(result.size() * 2, MaxValue<idx_t>(size * 2, 4096)));
		}
		auto out_start = data_ptr_cast(&result[0]) + result_size;
		auto out = out_start;
		const auto out_end = data_ptr_cast(&result[0]) + result.size();
		auto in_start = in;
		decoder.Decode(in, in_end, out, out_end);
		result_size += NumericCast<idx_t>(out - out_start);
		if (out != out_end && (in == in_end || in == in_start)) {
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

void GZipStream::Compress(const char *uncompressed_data, idx_t uncompressed_size, char *out_data, idx_t *out_size) {
	if (*out_size < MaxCompressedLength(uncompressed_size)) {
		throw InvalidInputException("Failed to compress GZIP block: output buffer is too small");
	}
	auto gzip_header = reinterpret_cast<unsigned char *>(out_data);
	InitializeGZIPHeader(gzip_header);
	auto gzip_body = gzip_header + GZIP_HEADER_MINSIZE;

	DeflateCompressor compressor(GZIP_DEFAULT_LEVEL);
	auto body_size =
	    compressor.Compress(reinterpret_cast<const uint8_t *>(uncompressed_data), uncompressed_size, gzip_body);
	auto crc = GZipCRC32(0, uncompressed_data, uncompressed_size);
	InitializeGZIPFooter(gzip_body + body_size, crc, uncompressed_size);
	*out_size = body_size + GZIP_HEADER_MINSIZE + GZIP_FOOTER_SIZE;
}

idx_t GZipStream::Decompress(const char *compressed_data, idx_t compressed_size, char *out_data, idx_t out_size) {
	if (compressed_size == 0) {
		throw InvalidInputException("Input is not a GZIP stream");
	}
	// the output is one contiguous buffer, so the decoder does not need to keep a history
	GZipStreamDecoder decoder(false);
	auto in = const_data_ptr_cast(compressed_data);
	const auto in_end = in + compressed_size;
	auto out = data_ptr_cast(out_data);
	decoder.Decode(in, in_end, out, out + out_size);
	if (in != in_end) {
		throw InvalidInputException("Failed to decompress GZIP block: output buffer is too small");
	}
	decoder.Finish();
	return out_size - NumericCast<idx_t>(out - data_ptr_cast(out_data));
}

} // namespace duckdb
