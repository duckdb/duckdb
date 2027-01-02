#include "parquet_compression.hpp"

#include "duckdb/common/bswap.hpp"
#include "duckdb/common/error_data.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/helper.hpp"
#include "duckdb/common/numeric_utils.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types/string_type.hpp"
#include "duckdb/main/extension/extension_loader.hpp"
#include "duckdb/parser/parsed_data/create_scalar_function_info.hpp"

#include "brotli/decode.h"
#include "brotli/encode.h"
#include "lz4.hpp"
#include "snappy.h"

namespace duckdb {

using duckdb_parquet::CompressionCodec;

namespace {

void SnappyDecompressSized(const_data_ptr_t input, idx_t input_size, data_ptr_t output, idx_t output_size) {
	size_t uncompressed_size = 0;
	if (!duckdb_snappy::GetUncompressedLength(const_char_ptr_cast(input), input_size, &uncompressed_size)) {
		throw InvalidInputException("Snappy decompression failure");
	}
	if (uncompressed_size != output_size) {
		throw InvalidInputException("Snappy decompression failure: Uncompressed data size mismatch");
	}
	if (!duckdb_snappy::RawUncompress(const_char_ptr_cast(input), input_size, char_ptr_cast(output))) {
		throw InvalidInputException("Snappy decompression failure");
	}
}

void SnappyCompress(const_data_ptr_t input, idx_t input_size, int32_t, string &output) {
	const auto start = output.size();
	output.resize(start + duckdb_snappy::MaxCompressedLength(input_size));
	size_t compressed_size = 0;
	duckdb_snappy::RawCompress(const_char_ptr_cast(input), input_size, &output[start], &compressed_size);
	output.resize(start + compressed_size);
}

int32_t LZ4Size(idx_t size) {
	if (size > NumericCast<idx_t>(NumericLimits<int32_t>::Maximum())) {
		throw InvalidInputException("LZ4 blocks are at most %d bytes", NumericLimits<int32_t>::Maximum());
	}
	return NumericCast<int32_t>(size);
}

void LZ4RawDecompressSized(const_data_ptr_t input, idx_t input_size, data_ptr_t output, idx_t output_size) {
	auto res = duckdb_lz4::LZ4_decompress_safe(const_char_ptr_cast(input), char_ptr_cast(output), LZ4Size(input_size),
	                                           LZ4Size(output_size));
	if (res < 0 || NumericCast<idx_t>(res) != output_size) {
		throw InvalidInputException("LZ4 decompression failure");
	}
}

void LZ4RawCompress(const_data_ptr_t input, idx_t input_size, int32_t, string &output) {
	const auto start = output.size();
	const auto input_size_int = LZ4Size(input_size);
	output.resize(start + NumericCast<idx_t>(duckdb_lz4::LZ4_compressBound(input_size_int)));
	auto res = duckdb_lz4::LZ4_compress_default(const_char_ptr_cast(input), &output[start], input_size_int,
	                                            LZ4Size(output.size() - start));
	if (res <= 0 && input_size > 0) {
		throw IOException("LZ4 compression failure");
	}
	output.resize(start + NumericCast<idx_t>(res));
}

bool TryLZ4HadoopDecompress(const_data_ptr_t src, idx_t src_size, data_ptr_t dst, idx_t dst_size) {
	// Hadoop framing stores a big-endian uncompressed block size, followed by one or more
	// chunks, each prefixed by its big-endian compressed size.
	while (src_size > 0) {
		if (src_size < sizeof(uint32_t)) {
			return false;
		}
		auto block_size = BSwapIfLE(Load<uint32_t>(src));
		src += sizeof(uint32_t);
		src_size -= sizeof(uint32_t);
		if (block_size > dst_size || block_size > NumericCast<idx_t>(NumericLimits<int32_t>::Maximum())) {
			return false;
		}
		if (block_size == 0) {
			// Hadoop uses a zero-sized block to terminate an empty stream.
			return src_size == 0 && dst_size == 0;
		}
		idx_t remaining = block_size;
		while (remaining > 0) {
			if (src_size < sizeof(uint32_t)) {
				return false;
			}
			auto compressed_size = BSwapIfLE(Load<uint32_t>(src));
			src += sizeof(uint32_t);
			src_size -= sizeof(uint32_t);
			if (compressed_size == 0 || compressed_size > src_size ||
			    compressed_size > NumericCast<idx_t>(NumericLimits<int32_t>::Maximum())) {
				return false;
			}
			auto decompressed_size =
			    duckdb_lz4::LZ4_decompress_safe(const_char_ptr_cast(src), char_ptr_cast(dst),
			                                    NumericCast<int>(compressed_size), NumericCast<int>(remaining));
			if (decompressed_size <= 0) {
				return false;
			}
			src += compressed_size;
			src_size -= compressed_size;
			dst += decompressed_size;
			dst_size -= decompressed_size;
			remaining -= decompressed_size;
		}
	}
	return dst_size == 0;
}

void LZ4HadoopDecompressSized(const_data_ptr_t input, idx_t input_size, data_ptr_t output, idx_t output_size) {
	if (!TryLZ4HadoopDecompress(input, input_size, output, output_size)) {
		throw InvalidInputException("LZ4 decompression failure");
	}
}

void BrotliDecompressSized(const_data_ptr_t input, idx_t input_size, data_ptr_t output, idx_t output_size) {
	auto state = duckdb_brotli::BrotliDecoderCreateInstance(nullptr, nullptr, nullptr);
	if (!state) {
		throw InternalException("Failed to create brotli decoder");
	}
	size_t total_out = 0;
	auto available_in = NumericCast<size_t>(input_size);
	auto available_out = NumericCast<size_t>(output_size);
	auto res =
	    duckdb_brotli::BrotliDecoderDecompressStream(state, &available_in, &input, &available_out, &output, &total_out);
	duckdb_brotli::BrotliDecoderDestroyInstance(state);
	if (res != duckdb_brotli::BROTLI_DECODER_RESULT_SUCCESS) {
		throw InvalidInputException("Brotli Decompression failure");
	}
	if (total_out != output_size) {
		throw DataCorruptionException("Brotli uncompressed data size mismatch (expected %d, actual: %d)", output_size,
		                              total_out);
	}
}

void BrotliCompress(const_data_ptr_t input, idx_t input_size, int32_t level, string &output) {
	if (level < BROTLI_MIN_QUALITY || level > BROTLI_MAX_QUALITY) {
		throw InvalidInputException("brotli_compress: the level must be between %d and %d, not %d", BROTLI_MIN_QUALITY,
		                            BROTLI_MAX_QUALITY, level);
	}
	const auto start = output.size();
	output.resize(start + duckdb_brotli::BrotliEncoderMaxCompressedSize(input_size));
	size_t compressed_size = output.size() - start;
	if (!duckdb_brotli::BrotliEncoderCompress(level, BROTLI_DEFAULT_WINDOW, BROTLI_DEFAULT_MODE, input_size, input,
	                                          &compressed_size, data_ptr_cast(&output[start]))) {
		throw IOException("Brotli compression failure");
	}
	output.resize(start + compressed_size);
}

void RegisterCodec(ExtensionLoader &loader, const FileCompressionCodecFunctions &codec) {
	for (auto &set : codec.CreateFunctions()) {
		CreateScalarFunctionInfo info(std::move(set));
		FileCompressionFunction::SetSchema(info);
		loader.RegisterFunction(std::move(info));
	}
}

//! The codec of the compression functions that decompress pages of a Parquet codec, empty if unknown
string GetCodecName(CompressionCodec::type codec) {
	switch (codec) {
	case CompressionCodec::GZIP:
		return "gzip";
	case CompressionCodec::SNAPPY:
		return "snappy";
	case CompressionCodec::ZSTD:
		return "zstd";
	case CompressionCodec::BROTLI:
		return "brotli";
	case CompressionCodec::LZ4:
		return "lz4_hadoop";
	case CompressionCodec::LZ4_RAW:
		return "lz4_raw";
	default:
		return string();
	}
}

} // namespace

void RegisterParquetCompressionFunctions(ExtensionLoader &loader) {
	FileCompressionCodecFunctions snappy;
	snappy.name = "snappy";
	snappy.decompress_sized = SnappyDecompressSized;
	snappy.compress = SnappyCompress;
	snappy.compress_has_level = false;
	RegisterCodec(loader, snappy);

	FileCompressionCodecFunctions lz4_raw;
	lz4_raw.name = "lz4_raw";
	lz4_raw.decompress_sized = LZ4RawDecompressSized;
	lz4_raw.compress = LZ4RawCompress;
	lz4_raw.compress_has_level = false;
	RegisterCodec(loader, lz4_raw);

	FileCompressionCodecFunctions lz4_hadoop;
	lz4_hadoop.name = "lz4_hadoop";
	lz4_hadoop.decompress_sized = LZ4HadoopDecompressSized;
	RegisterCodec(loader, lz4_hadoop);

	FileCompressionCodecFunctions brotli;
	brotli.name = "brotli";
	brotli.decompress_sized = BrotliDecompressSized;
	brotli.compress = BrotliCompress;
	brotli.default_level = BROTLI_DEFAULT_QUALITY;
	RegisterCodec(loader, brotli);
}

ParquetPageDecompressor::ParquetPageDecompressor(ClientContext &context_p) : context(context_p) {
}

ParquetPageDecompressor::~ParquetPageDecompressor() {
}

BlockDecompressionExecutor &ParquetPageDecompressor::GetExecutor(const string &codec, const string &file_name) {
	auto entry = executors.find(codec);
	if (entry != executors.end()) {
		return *entry->second;
	}
	auto function = FileCompressionFunction::GetSizedDecompress(context, codec);
	if (!function) {
		throw InvalidInputException("Failed to read file \"%s\": there is no function to decompress codec \"%s\"",
		                            file_name, codec);
	}
	auto executor = make_uniq<BlockDecompressionExecutor>(context, *function);
	auto &result = *executor;
	executors.emplace(codec, std::move(executor));
	return result;
}

void ParquetPageDecompressor::Decompress(CompressionCodec::type codec, const_data_ptr_t src, idx_t src_size,
                                         data_ptr_t dst, idx_t dst_size, const string &file_name) {
	auto codec_name = GetCodecName(codec);
	if (codec_name.empty()) {
		duckdb::stringstream codec_text;
		codec_text << codec;
		throw InvalidInputException("Failed to read file \"%s\": Unsupported compression codec \"%s\". Supported "
		                            "options are uncompressed, brotli, gzip, lz4, lz4_raw, snappy or zstd",
		                            file_name, codec_text.str());
	}
	reference<BlockDecompressionExecutor> executor = GetExecutor(codec_name, file_name);
	if (codec == CompressionCodec::LZ4) {
		try {
			executor.get().Decompress(src, src_size, dst, dst_size);
			return;
		} catch (std::exception &) {
			// early parquet-cpp writers used raw LZ4 under the legacy codec identifier
			executor = GetExecutor(GetCodecName(CompressionCodec::LZ4_RAW), file_name);
		}
	}
	try {
		executor.get().Decompress(src, src_size, dst, dst_size);
	} catch (std::exception &ex) {
		ErrorData error(ex);
		ErrorData(error.Type(), StringUtil::Format("Failed to read file \"%s\": %s", file_name, error.RawMessage()))
		    .Throw();
	}
}

ParquetPageCompressor::ParquetPageCompressor(ClientContext &context, CompressionCodec::type codec,
                                             int64_t compression_level) {
	auto codec_name = GetCodecName(codec);
	if (codec_name.empty() || codec == CompressionCodec::LZ4) {
		throw InternalException("Unsupported codec for Parquet Writer");
	}
	const bool with_level = codec == CompressionCodec::ZSTD;
	auto function = FileCompressionFunction::GetCompress(context, codec_name, with_level);
	if (!function) {
		throw InvalidInputException("There is no function to compress codec \"%s\"", codec_name);
	}
	optional<int32_t> level;
	if (with_level) {
		level = NumericCast<int32_t>(compression_level);
	}
	executor = make_uniq<BlockCompressionExecutor>(context, *function, level);
}

ParquetPageCompressor::~ParquetPageCompressor() {
}

string_t ParquetPageCompressor::Compress(const_data_ptr_t data, idx_t size) {
	return executor->Compress(data, size);
}

void ParquetPageCompressor::Release() {
	executor->Release();
}

} // namespace duckdb
