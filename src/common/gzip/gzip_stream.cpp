#include "duckdb/common/gzip/gzip_stream.hpp"
#include "duckdb/common/gzip/deflate.hpp"

#include <cstring>
#include <stdexcept>
#include <string>

namespace duckdb {

namespace {

constexpr int GZIP_DEFAULT_LEVEL = 6;

[[noreturn]] void GZipFailure(const std::string &message) {
	throw std::runtime_error(message);
}

} // namespace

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

void GZipStream::Compress(const char *uncompressed_data, idx_t uncompressed_size, char *out_data, idx_t *out_size) {
	if (*out_size < MaxCompressedLength(uncompressed_size)) {
		GZipFailure("Failed to compress GZIP block: output buffer is too small");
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
	DeflateDecompressor decompressor(false);
	// loop over the members
	while (compressed_size > 0) {
		if (compressed_size < GZIP_HEADER_MINSIZE) {
			GZipFailure("Failed to decompress GZIP block: compressed size is less than gzip header size");
		}
		auto gzip_hdr = reinterpret_cast<const unsigned char *>(compressed_data);
		if (gzip_hdr[0] != 0x1F || gzip_hdr[1] != 0x8B || gzip_hdr[2] != GZIP_COMPRESSION_DEFLATE ||
		    (gzip_hdr[3] & GZIP_FLAG_UNSUPPORTED)) {
			GZipFailure("Input is invalid/unsupported GZIP stream");
		}
		compressed_data += GZIP_HEADER_MINSIZE;
		compressed_size -= GZIP_HEADER_MINSIZE;

		decompressor.Reset();
		auto in = reinterpret_cast<const uint8_t *>(compressed_data);
		auto in_start = in;
		auto out = reinterpret_cast<uint8_t *>(out_data);
		auto out_start = out;
		auto status = decompressor.Inflate(in, in + compressed_size, out, out + out_size);
		switch (status) {
		case InflateStatus::STREAM_END:
			break;
		case InflateStatus::NEED_INPUT:
			GZipFailure("Failed to decompress GZIP block: unexpected end of compressed data");
		case InflateStatus::NEED_OUTPUT:
			GZipFailure("Failed to decompress GZIP block: output buffer is too small");
		default:
			GZipFailure(std::string("Failed to decompress GZIP block: ") + decompressor.ErrorMessage());
		}

		auto consumed = static_cast<idx_t>(in - in_start);
		auto produced = static_cast<idx_t>(out - out_start);
		if (compressed_size - consumed < GZIP_FOOTER_SIZE) {
			GZipFailure("Failed to decompress GZIP block: incomplete GZIP member footer");
		}
		compressed_data += consumed + GZIP_FOOTER_SIZE;
		compressed_size -= consumed + GZIP_FOOTER_SIZE;
		out_data += produced;
		out_size -= produced;
	}
	return out_size;
}

} // namespace duckdb
