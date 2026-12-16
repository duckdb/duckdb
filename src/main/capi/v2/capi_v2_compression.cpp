#include "duckdb/main/capi_v2/capi_v2_internal.hpp"

#include "duckdb/common/virtual_file_system.hpp"
#include "duckdb/function/file_compression_function.hpp"

namespace duckdb {
namespace capiv2 {

//! A decompressor of one codec, with the shared function it runs.
class CV2FileDecompressor {
public:
	CV2FileDecompressor(ClientContext &context_p, shared_ptr<const ScalarFunction> function_p, string path_p)
	    : context(context_p), function(std::move(function_p)), path(std::move(path_p)),
	      executor(make_uniq<FileDecompressionExecutor>(context, *function, path)) {
	}

	void StartStream() {
		if (failed) {
			// a failed decode can leave the state of the codec behind: start over with a new one
			executor = make_uniq<FileDecompressionExecutor>(context, *function, path);
			failed = false;
		}
		executor->StartStream();
		started = true;
	}

	idx_t Decode(const_data_ptr_t &in, const_data_ptr_t in_end, data_ptr_t out, idx_t capacity, bool is_last) {
		if (!started || failed) {
			throw InvalidInputException("Call duckdb_v2_file_decompressor_start_stream before decoding a stream%s",
			                            failed ? ": decoding the last one failed" : "");
		}
		if (executor->Finished()) {
			throw InvalidInputException("The stream is finished: call duckdb_v2_file_decompressor_start_stream to "
			                            "decode the next one");
		}
		// a call decodes a prefix of its input, which a codec takes in pieces of at most 4 GiB
		const auto max_input = static_cast<idx_t>(NumericLimits<uint32_t>::Maximum());
		const auto bounded_end = NumericCast<idx_t>(in_end - in) > max_input ? in + max_input : in_end;
		const bool bounded_last = is_last && bounded_end == in_end;
		try {
			return executor->Decode(in, bounded_end, out, capacity, bounded_last);
		} catch (...) {
			failed = true;
			throw;
		}
	}

	bool Finished() const {
		return executor->Finished();
	}

private:
	ClientContext &context;
	shared_ptr<const ScalarFunction> function;
	string path;
	unique_ptr<FileDecompressionExecutor> executor;
	bool started = false;
	bool failed = false;
};

//! A frame scanner of one codec, holding the frames of its last scan.
class CV2FileFrameScanner {
public:
	CV2FileFrameScanner(ClientContext &context, shared_ptr<const ScalarFunction> function_p)
	    : function(std::move(function_p)), executor(context, *function) {
	}

	shared_ptr<const ScalarFunction> function;
	FileFrameScanExecutor executor;
	vector<FileCompressionFrame> frames;
};

//! A compressor of one codec, holding the result of its last call.
class CV2FileCompressor {
public:
	CV2FileCompressor(ClientContext &context, shared_ptr<const ScalarFunction> function_p)
	    : function(std::move(function_p)), executor(context, *function, optional<int32_t>()) {
	}

	shared_ptr<const ScalarFunction> function;
	BlockCompressionExecutor executor;
	string output;
};

//! The codec of a file, empty if the file is not compressed. Fails for a compression nothing provides, as opening
//! the file would
static duckdb::string FindCodecOrThrow(duckdb::ClientContext &client, const duckdb::string &compression,
                                       const duckdb::string &path) {
	duckdb::FileCompressionType type(compression);
	auto codec = duckdb::FileCompressionFunction::FindCodec(client, type, path);
	if (!codec.empty() || type.IsUncompressed() || type.IsAutoDetect()) {
		return codec;
	}
	// throws for a name that nothing provides
	auto name = duckdb::FileCompressionFunction::ParseCompression(client, compression).ToString();
	duckdb::string hint;
	if (name == "zstd") {
		hint = "\nConsider explicitly \"INSTALL parquet; LOAD parquet;\" to support this compression scheme";
	}
	throw duckdb::NotImplementedException(
	    "Attempting to open a compressed file, but the compression type is not supported (compression type \"%s\")%s",
	    name, hint);
}

//! A codec takes its input in pieces of at most 4 GiB
static void CheckInputSize(idx_t size) {
	if (size > static_cast<idx_t>(duckdb::NumericLimits<uint32_t>::Maximum())) {
		throw duckdb::InvalidInputException("The input of %llu bytes is larger than the 4 GiB a call can take", size);
	}
}

static auto Convert(duckdb_v2_file_compressor_handle handle) -> CV2FileCompressor * {
	return reinterpret_cast<CV2FileCompressor *>(handle);
}
static auto Convert(CV2FileCompressor *handle) -> duckdb_v2_file_compressor_handle {
	return reinterpret_cast<duckdb_v2_file_compressor_handle>(handle);
}
static auto Convert(duckdb_v2_file_decompressor_handle handle) -> CV2FileDecompressor * {
	return reinterpret_cast<CV2FileDecompressor *>(handle);
}
static auto Convert(CV2FileDecompressor *handle) -> duckdb_v2_file_decompressor_handle {
	return reinterpret_cast<duckdb_v2_file_decompressor_handle>(handle);
}
static auto Convert(duckdb_v2_file_frame_scanner_handle handle) -> CV2FileFrameScanner * {
	return reinterpret_cast<CV2FileFrameScanner *>(handle);
}
static auto Convert(CV2FileFrameScanner *handle) -> duckdb_v2_file_frame_scanner_handle {
	return reinterpret_cast<duckdb_v2_file_frame_scanner_handle>(handle);
}

} // namespace capiv2
} // namespace duckdb

//----------------------------------------------------------------------------------------------------------------------
// Public API
//----------------------------------------------------------------------------------------------------------------------

using namespace duckdb::capiv2;

DUCKDB_V2_ERROR duckdb_v2_file_decompressor_create(duckdb_v2_context_handle context, const char *compression,
                                                   idx_t compression_length, const char *path, idx_t path_length,
                                                   duckdb_v2_file_decompressor_handle *decompressor,
                                                   duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(decompressor);
	*decompressor = nullptr;
	DUCKDB_CHECK_ARG(context);
	DUCKDB_CHECK_STR_ARG(compression, compression_length);
	DUCKDB_CHECK_STR_ARG(path, path_length);
	return WithErrorHandler(err, [&]() {
		Convert(context)->WithContext([&](duckdb::ClientContext &client) {
			duckdb::string path_str(path, path_length);
			auto codec = FindCodecOrThrow(client, duckdb::string(compression, compression_length), path_str);
			if (codec.empty()) {
				return;
			}
			auto function = duckdb::FileCompressionFunction::GetStreamDecompress(client, codec);
			if (!function) {
				throw duckdb::InvalidInputException("The compression '%s' cannot be decompressed.", codec);
			}
			*decompressor = Convert(new CV2FileDecompressor(client, std::move(function), std::move(path_str)));
		});
	});
}

DUCKDB_V2_ERROR duckdb_v2_file_decompressor_start_stream(duckdb_v2_file_decompressor_handle decompressor,
                                                         duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(decompressor);
	return WithErrorHandler(err, [&]() { Convert(decompressor)->StartStream(); });
}

DUCKDB_V2_ERROR duckdb_v2_file_decompressor_decode(duckdb_v2_file_decompressor_handle decompressor, const uint8_t *in,
                                                   idx_t in_size, uint8_t *out, idx_t out_capacity, bool is_last,
                                                   idx_t *consumed, idx_t *written, duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(consumed);
	DUCKDB_CHECK_ARG(written);
	*consumed = 0;
	*written = 0;
	DUCKDB_CHECK_ARG(decompressor);
	if ((!in && in_size) || (!out && out_capacity)) {
		return duckdb::capiv2::NullArgumentError(err, __func__, !in && in_size ? "in" : "out");
	}
	return WithErrorHandler(err, [&]() {
		auto cursor = reinterpret_cast<duckdb::const_data_ptr_t>(in);
		auto end = cursor + in_size;
		*written = Convert(decompressor)
		               ->Decode(cursor, end, reinterpret_cast<duckdb::data_ptr_t>(out), out_capacity, is_last);
		*consumed = duckdb::NumericCast<idx_t>(cursor - reinterpret_cast<duckdb::const_data_ptr_t>(in));
	});
}

DUCKDB_V2_ERROR duckdb_v2_file_decompressor_is_finished(duckdb_v2_file_decompressor_handle decompressor, bool *finished,
                                                        duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(finished);
	*finished = false;
	DUCKDB_CHECK_ARG(decompressor);
	*finished = Convert(decompressor)->Finished();
	return DUCKDB_V2_ERROR_NONE;
}

DUCKDB_V2_ERROR duckdb_v2_file_decompressor_destroy(duckdb_v2_file_decompressor_handle *decompressor) {
	if (decompressor && *decompressor) {
		delete Convert(*decompressor);
		*decompressor = nullptr;
	}
	return DUCKDB_V2_ERROR_NONE;
}

DUCKDB_V2_ERROR duckdb_v2_file_frame_scanner_create(duckdb_v2_context_handle context, const char *compression,
                                                    idx_t compression_length, const char *path, idx_t path_length,
                                                    duckdb_v2_file_frame_scanner_handle *scanner,
                                                    duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(scanner);
	*scanner = nullptr;
	DUCKDB_CHECK_ARG(context);
	DUCKDB_CHECK_STR_ARG(compression, compression_length);
	DUCKDB_CHECK_STR_ARG(path, path_length);
	return WithErrorHandler(err, [&]() {
		Convert(context)->WithContext([&](duckdb::ClientContext &client) {
			duckdb::FileCompressionType type(duckdb::string(compression, compression_length));
			auto codec = duckdb::FileCompressionFunction::FindCodec(client, type, duckdb::string(path, path_length));
			if (codec.empty()) {
				return;
			}
			auto function = duckdb::FileCompressionFunction::GetFrames(client, codec);
			if (!function) {
				return;
			}
			*scanner = Convert(new CV2FileFrameScanner(client, std::move(function)));
		});
	});
}

DUCKDB_V2_ERROR duckdb_v2_file_frame_scanner_scan(duckdb_v2_file_frame_scanner_handle scanner, const uint8_t *data,
                                                  idx_t size, bool *recognized, duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(recognized);
	*recognized = false;
	DUCKDB_CHECK_ARG(scanner);
	if (!data && size) {
		return duckdb::capiv2::NullArgumentError(err, __func__, "data");
	}
	return WithErrorHandler(err, [&]() {
		CheckInputSize(size);
		auto &state = *Convert(scanner);
		state.frames.clear();
		*recognized = state.executor.Scan(reinterpret_cast<duckdb::const_data_ptr_t>(data), size, state.frames);
	});
}

DUCKDB_V2_ERROR duckdb_v2_file_frame_scanner_get_frame_count(duckdb_v2_file_frame_scanner_handle scanner, idx_t *count,
                                                             duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(count);
	*count = 0;
	DUCKDB_CHECK_ARG(scanner);
	*count = Convert(scanner)->frames.size();
	return DUCKDB_V2_ERROR_NONE;
}

DUCKDB_V2_ERROR duckdb_v2_file_frame_scanner_get_frame(duckdb_v2_file_frame_scanner_handle scanner, idx_t index,
                                                       idx_t *compressed_end, bool *has_decompressed_size,
                                                       idx_t *decompressed_size, duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(scanner);
	DUCKDB_CHECK_ARG(compressed_end);
	DUCKDB_CHECK_ARG(has_decompressed_size);
	DUCKDB_CHECK_ARG(decompressed_size);
	return WithErrorHandler(err, [&]() {
		auto &frames = Convert(scanner)->frames;
		if (index >= frames.size()) {
			throw duckdb::InvalidInputException("Frame index %llu is out of range, the last scan found %llu frames",
			                                    index, frames.size());
		}
		auto &frame = frames[index];
		*compressed_end = frame.compressed_end;
		*has_decompressed_size = frame.decompressed_size.IsValid();
		*decompressed_size = frame.decompressed_size.IsValid() ? frame.decompressed_size.GetIndex() : 0;
	});
}

DUCKDB_V2_ERROR duckdb_v2_file_frame_scanner_destroy(duckdb_v2_file_frame_scanner_handle *scanner) {
	if (scanner && *scanner) {
		delete Convert(*scanner);
		*scanner = nullptr;
	}
	return DUCKDB_V2_ERROR_NONE;
}

DUCKDB_V2_ERROR duckdb_v2_file_compressor_create(duckdb_v2_context_handle context, const char *compression,
                                                 idx_t compression_length, const char *path, idx_t path_length,
                                                 duckdb_v2_file_compressor_handle *compressor,
                                                 duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(compressor);
	*compressor = nullptr;
	DUCKDB_CHECK_ARG(context);
	DUCKDB_CHECK_STR_ARG(compression, compression_length);
	DUCKDB_CHECK_STR_ARG(path, path_length);
	return WithErrorHandler(err, [&]() {
		Convert(context)->WithContext([&](duckdb::ClientContext &client) {
			auto codec = FindCodecOrThrow(client, duckdb::string(compression, compression_length),
			                              duckdb::string(path, path_length));
			if (codec.empty()) {
				return;
			}
			auto function = duckdb::FileCompressionFunction::GetCompress(client, codec, false);
			if (!function) {
				throw duckdb::InvalidInputException("The compression '%s' cannot compress.", codec);
			}
			*compressor = Convert(new CV2FileCompressor(client, std::move(function)));
		});
	});
}

DUCKDB_V2_ERROR duckdb_v2_file_compressor_compress(duckdb_v2_file_compressor_handle compressor, const uint8_t *data,
                                                   idx_t size, duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(compressor);
	if (!data && size) {
		return duckdb::capiv2::NullArgumentError(err, __func__, "data");
	}
	return WithErrorHandler(err, [&]() {
		CheckInputSize(size);
		auto &state = *Convert(compressor);
		auto compressed = state.executor.Compress(reinterpret_cast<duckdb::const_data_ptr_t>(data), size);
		state.output.assign(compressed.GetData(), compressed.GetSize());
		state.executor.Release();
	});
}

DUCKDB_V2_ERROR duckdb_v2_file_compressor_get_output(duckdb_v2_file_compressor_handle compressor, const uint8_t **data,
                                                     idx_t *size, duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(data);
	DUCKDB_CHECK_ARG(size);
	*data = nullptr;
	*size = 0;
	DUCKDB_CHECK_ARG(compressor);
	auto &state = *Convert(compressor);
	*data = reinterpret_cast<const uint8_t *>(state.output.data());
	*size = state.output.size();
	return DUCKDB_V2_ERROR_NONE;
}

DUCKDB_V2_ERROR duckdb_v2_file_compressor_destroy(duckdb_v2_file_compressor_handle *compressor) {
	if (compressor && *compressor) {
		delete Convert(*compressor);
		*compressor = nullptr;
	}
	return DUCKDB_V2_ERROR_NONE;
}
