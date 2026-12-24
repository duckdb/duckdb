#include "test_capi_v2.hpp"

#include <algorithm>
#include <cstring>
#include <fstream>
#include <string>
#include <vector>

// ---------------------------------------------------------------------------
// A file compression codec "xor" registered through the C API: the streaming
// unxor function in the compression schema, which the CSV reader
// runs to read files compressed with the codec.
// ---------------------------------------------------------------------------

namespace test_capi_v2 {

namespace {

constexpr uint8_t XOR_KEY = 0x2A;

struct XorState {
	idx_t streams = 0;
	idx_t decoded = 0;
};

struct {
	idx_t init_calls = 0;
	//! Whether the codec's callbacks parse a type through their context, which needs a transaction
	bool parse_type = false;
} xor_probe;

//! Parses a type through the factory of the context, as a codec that reads its context does
bool ParseTypeThroughContext(duckdb_v2_context_handle context, duckdb_v2_error_info_handle *err) {
	if (!xor_probe.parse_type) {
		return true;
	}
	duckdb_v2_factory_handle factory = nullptr;
	duckdb_v2_logical_type_handle type = nullptr;
	if (duckdb_v2_context_get_factory(context, &factory, err) != DUCKDB_V2_ERROR_NONE ||
	    duckdb_v2_factory_create_type_from_text(factory, "INTEGER", 7, &type, err) != DUCKDB_V2_ERROR_NONE) {
		return false;
	}
	duckdb_v2_logical_type_destroy(&type);
	return true;
}

void DestroyXorState(void *ptr) {
	delete static_cast<XorState *>(ptr);
}

void XorCodecInit(duckdb_v2_scalar_function_init_info_handle info, duckdb_v2_context_handle context,
                  duckdb_v2_error_info_handle *err) {
	if (!ParseTypeThroughContext(context, err)) {
		return;
	}
	xor_probe.init_calls++;
	duckdb_v2_opaque init_data = {new XorState(), DestroyXorState, nullptr};
	duckdb_v2_scalar_function_init_set_init_data(info, &init_data, err);
}

// unxor(data BLOB, is_first BOOLEAN, is_last BOOLEAN, max_output UBIGINT)
//   -> STRUCT(decompressed BLOB, consumed UBIGINT, finished BOOLEAN)
void XorDecompressExec(duckdb_v2_scalar_function_exec_info_handle info, duckdb_v2_context_handle context,
                       duckdb_v2_error_info_handle *err) {
	if (!ParseTypeThroughContext(context, err)) {
		return;
	}
	void *state_ptr = nullptr;
	duckdb_v2_vector_handle data = nullptr;
	duckdb_v2_vector_handle is_first = nullptr;
	duckdb_v2_vector_handle is_last = nullptr;
	duckdb_v2_vector_handle max_output = nullptr;
	duckdb_v2_vector_handle result = nullptr;
	duckdb_v2_vector_handle finished = nullptr;
	duckdb_v2_vector_handle decompressed = nullptr;
	duckdb_v2_vector_handle consumed = nullptr;
	duckdb_v2_arena_handle arena = nullptr;
	idx_t count = 0;
	if (duckdb_v2_scalar_function_exec_get_init_data(info, &state_ptr, err) != DUCKDB_V2_ERROR_NONE ||
	    duckdb_v2_scalar_function_exec_get_arg(info, 0, &data, err) != DUCKDB_V2_ERROR_NONE ||
	    duckdb_v2_scalar_function_exec_get_arg(info, 1, &is_first, err) != DUCKDB_V2_ERROR_NONE ||
	    duckdb_v2_scalar_function_exec_get_arg(info, 2, &is_last, err) != DUCKDB_V2_ERROR_NONE ||
	    duckdb_v2_scalar_function_exec_get_arg(info, 3, &max_output, err) != DUCKDB_V2_ERROR_NONE ||
	    duckdb_v2_scalar_function_exec_get_result(info, &result, err) != DUCKDB_V2_ERROR_NONE ||
	    duckdb_v2_scalar_function_exec_get_row_count(info, &count, err) != DUCKDB_V2_ERROR_NONE ||
	    duckdb_v2_vector_get_child(result, 0, &decompressed, err) != DUCKDB_V2_ERROR_NONE ||
	    duckdb_v2_vector_get_child(result, 1, &consumed, err) != DUCKDB_V2_ERROR_NONE ||
	    duckdb_v2_vector_get_child(result, 2, &finished, err) != DUCKDB_V2_ERROR_NONE ||
	    duckdb_v2_vector_get_arena(decompressed, &arena, err) != DUCKDB_V2_ERROR_NONE) {
		return;
	}
	auto &state = *static_cast<XorState *>(state_ptr);
	duckdb_v2_vector_view data_view {};
	duckdb_v2_vector_view is_first_view {};
	duckdb_v2_vector_view is_last_view {};
	duckdb_v2_vector_view max_output_view {};
	void *decompressed_raw = nullptr;
	void *consumed_raw = nullptr;
	void *finished_raw = nullptr;
	if (duckdb_v2_vector_get_view(data, &data_view, err) != DUCKDB_V2_ERROR_NONE ||
	    duckdb_v2_vector_get_view(is_first, &is_first_view, err) != DUCKDB_V2_ERROR_NONE ||
	    duckdb_v2_vector_get_view(is_last, &is_last_view, err) != DUCKDB_V2_ERROR_NONE ||
	    duckdb_v2_vector_get_view(max_output, &max_output_view, err) != DUCKDB_V2_ERROR_NONE ||
	    duckdb_v2_vector_get_data_mutable(decompressed, &decompressed_raw, err) != DUCKDB_V2_ERROR_NONE ||
	    duckdb_v2_vector_get_data_mutable(consumed, &consumed_raw, err) != DUCKDB_V2_ERROR_NONE ||
	    duckdb_v2_vector_get_data_mutable(finished, &finished_raw, err) != DUCKDB_V2_ERROR_NONE) {
		return;
	}
	auto inputs = static_cast<const duckdb_v2_bytes *>(data_view.data);
	auto capacities = static_cast<const uint64_t *>(max_output_view.data);
	auto outputs = static_cast<duckdb_v2_bytes *>(decompressed_raw);
	auto consumed_out = static_cast<uint64_t *>(consumed_raw);
	auto firsts = static_cast<const bool *>(is_first_view.data);
	auto lasts = static_cast<const bool *>(is_last_view.data);
	auto finished_out = static_cast<bool *>(finished_raw);
	std::string buffer;
	for (idx_t row = 0; row < count; row++) {
		if (firsts[SelAt(is_first_view.sel, row)]) {
			state.streams++;
		}
		auto input = Convert(inputs[SelAt(data_view.sel, row)]);
		auto capacity = capacities[SelAt(max_output_view.sel, row)];
		auto size = std::min<idx_t>(input.size(), capacity);
		buffer.assign(input.data(), size);
		for (auto &c : buffer) {
			c = static_cast<char>(static_cast<uint8_t>(c) ^ XOR_KEY);
		}
		DUCKDB_V2_ERROR rc;
		outputs[row] = MakeString(arena, buffer.data(), buffer.size(), rc, err);
		if (rc != DUCKDB_V2_ERROR_NONE) {
			return;
		}
		consumed_out[row] = size;
		// xor holds back no output: the stream ends with its last input
		finished_out[row] = lasts[SelAt(is_last_view.sel, row)] && size == input.size() && size < capacity;
		state.decoded += size;
	}
}

void RegisterXorCodec(EnvFixture &fx) {
	auto blob = MakeType(fx.factory, DUCKDB_V2_LOGICAL_TYPE_ID_BLOB);
	auto boolean = MakeType(fx.factory, DUCKDB_V2_LOGICAL_TYPE_ID_BOOLEAN);
	auto ubigint = MakeType(fx.factory, DUCKDB_V2_LOGICAL_TYPE_ID_UBIGINT);
	auto varchar = MakeType(fx.factory, DUCKDB_V2_LOGICAL_TYPE_ID_VARCHAR);
	const std::string result_type_text = "STRUCT(decompressed BLOB, consumed UBIGINT, finished BOOLEAN)";
	duckdb_v2_logical_type_handle result_type = nullptr;
	REQUIRE(duckdb_v2_factory_create_type_from_text(fx.factory, result_type_text.data(), result_type_text.size(),
	                                                &result_type, nullptr) == DUCKDB_V2_ERROR_NONE);

	duckdb_v2_scalar_function_handle function = nullptr;
	REQUIRE(duckdb_v2_scalar_function_create(fx.factory, &function, nullptr) == DUCKDB_V2_ERROR_NONE);
	const std::string name = "unxor";
	const std::string schema = "compression";
	REQUIRE(duckdb_v2_scalar_function_set_name(function, name.data(), name.size(), nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_scalar_function_set_schema(function, schema.data(), schema.size(), nullptr) ==
	        DUCKDB_V2_ERROR_NONE);
	duckdb_v2_function_signature_handle sig = nullptr;
	REQUIRE(duckdb_v2_scalar_function_get_signature(function, &sig, nullptr) == DUCKDB_V2_ERROR_NONE);
	const char *param_names[] = {"data", "is_first", "is_last", "max_output"};
	duckdb_v2_logical_type_handle param_types[] = {blob, boolean, boolean, ubigint};
	for (idx_t i = 0; i < 4; i++) {
		REQUIRE(duckdb_v2_function_signature_add_parameter(sig, param_names[i], strlen(param_names[i]), param_types[i],
		                                                   nullptr, DUCKDB_V2_FUNCTION_PARAMETER_KIND_STANDARD,
		                                                   nullptr) == DUCKDB_V2_ERROR_NONE);
	}
	REQUIRE(duckdb_v2_function_signature_set_return_type(sig, result_type, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_scalar_function_set_init_callback(function, XorCodecInit, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_scalar_function_set_exec_callback(function, XorDecompressExec, nullptr) == DUCKDB_V2_ERROR_NONE);

	// files ending in .xor are detected as compressed with the codec
	const std::string extension = ".xor";
	duckdb_v2_value_handle extension_value = nullptr;
	REQUIRE(duckdb_v2_value_create_varchar(fx.factory, extension.data(), extension.size(), &extension_value, nullptr) ==
	        DUCKDB_V2_ERROR_NONE);
	duckdb_v2_value_handle extensions = nullptr;
	REQUIRE(duckdb_v2_value_create_list(fx.factory, varchar, &extension_value, 1, &extensions, nullptr) ==
	        DUCKDB_V2_ERROR_NONE);
	const std::string property = "duckdb.compression.file_extensions";
	REQUIRE(duckdb_v2_scalar_function_set_generic_property(function, property.data(), property.size(), extensions,
	                                                       nullptr) == DUCKDB_V2_ERROR_NONE);

	// the reader finds the functions of the codec by this property, whatever their names
	const std::string codec = "xor";
	duckdb_v2_value_handle codec_value = nullptr;
	REQUIRE(duckdb_v2_value_create_varchar(fx.factory, codec.data(), codec.size(), &codec_value, nullptr) ==
	        DUCKDB_V2_ERROR_NONE);
	const std::string codec_property = "duckdb.compression.codec";
	REQUIRE(duckdb_v2_scalar_function_set_generic_property(function, codec_property.data(), codec_property.size(),
	                                                       codec_value, nullptr) == DUCKDB_V2_ERROR_NONE);

	REQUIRE(duckdb_v2_connection_register_scalar_function(fx.conn, function, nullptr) == DUCKDB_V2_ERROR_NONE);
	duckdb_v2_scalar_function_destroy(&function);
	duckdb_v2_value_destroy(&codec_value);
	duckdb_v2_value_destroy(&extensions);
	duckdb_v2_value_destroy(&extension_value);
	for (auto type : {&blob, &boolean, &ubigint, &varchar, &result_type}) {
		duckdb_v2_logical_type_destroy(type);
	}
}

// Run a query producing a single cell, rendered as VARCHAR
std::string CodecQueryText(duckdb_v2_connection_handle conn, const std::string &sql) {
	duckdb_v2_result_handle result = nullptr;
	REQUIRE(Query(conn, "SELECT (" + sql + ")::VARCHAR", &result) == DUCKDB_V2_ERROR_NONE);
	auto chunk = StepChunk(result);
	REQUIRE(chunk != nullptr);
	duckdb_v2_vector_handle vec = nullptr;
	duckdb_v2_data_chunk_get_vector(chunk, 0, &vec, nullptr);
	duckdb_v2_value_handle value = nullptr;
	duckdb_v2_vector_get_value(vec, 0, &value, nullptr);
	duckdb_v2_data_chunk_destroy(&chunk);
	duckdb_v2_result_destroy(&result);
	return ConsumeValue<std::string>(value);
}

void WriteXorFile(const std::string &path, const std::string &content) {
	std::string encoded = content;
	for (auto &c : encoded) {
		c = static_cast<char>(static_cast<uint8_t>(c) ^ XOR_KEY);
	}
	std::ofstream out(path, std::ios::binary);
	out.write(encoded.data(), static_cast<std::streamsize>(encoded.size()));
}

} // namespace

TEST_CASE("V2 file compression: a codec registered through the C API reads CSV files",
          "[capi_v2][scalar_function][file_compression]") {
	EnvFixture fx;
	RegisterXorCodec(fx);

	std::string csv = "a,b\n";
	for (idx_t i = 0; i < 20000; i++) {
		csv += std::to_string(i) + ",row " + std::to_string(i % 7) + "\n";
	}
	auto detected_path = duckdb::TestCreatePath("v2_codec.csv.xor");
	auto explicit_path = duckdb::TestCreatePath("v2_codec.bin");
	WriteXorFile(detected_path, csv);
	WriteXorFile(explicit_path, csv);

	xor_probe.init_calls = 0;
	REQUIRE(CodecQueryText(fx.conn, "SELECT count(*) || ',' || sum(a) || ',' || max(b) FROM read_csv('" +
	                                    detected_path + "')") == "20000,199990000,row 6");
	REQUIRE(xor_probe.init_calls > 0);

	// the codec is picked by name, and decodes the file in many small blocks
	REQUIRE(CodecQueryText(fx.conn, "SELECT count(*) || ',' || sum(a) FROM read_csv('" + explicit_path +
	                                    "', compression='xor', buffer_size=4096)") == "20000,199990000");
	REQUIRE(RunSql(fx.conn, "SET threads=4") == DUCKDB_V2_ERROR_NONE);
	REQUIRE(CodecQueryText(fx.conn, "SELECT count(*) || ',' || sum(a) FROM read_csv('" + detected_path +
	                                    "', buffer_size=4096)") == "20000,199990000");

	// the function is visible in the compression schema
	REQUIRE(CodecQueryText(fx.conn, "SELECT count(*) FROM duckdb_functions() WHERE schema_name = 'compression' AND "
	                                "function_name = 'unxor'") == "1");
}

// ---------------------------------------------------------------------------
// The compressor, frame scanner and decompressor of a built-in codec, driven
// from the bind of a table function, which has the context they need.
// ---------------------------------------------------------------------------

namespace {

struct CodecProbe {
	bool plain_has_decompressor = true;
	bool plain_has_compressor = true;
	bool plain_has_scanner = true;
	std::string compressed;
	bool frames_recognized = false;
	idx_t frame_count = 0;
	idx_t last_frame_end = 0;
	bool decode_before_start_refused = false;
	std::string decompressed;
	bool finished = false;
	bool truncated_refused = false;
	bool destroy_resets_handles = false;
};
CodecProbe codec_probe;

std::string CodecProbeText() {
	std::string text;
	for (idx_t i = 0; i < 2000; i++) {
		text += "line " + std::to_string(i % 37) + "\n";
	}
	return text;
}

bool RefusedAndCleared(DUCKDB_V2_ERROR rc, duckdb_v2_error_info_handle &err) {
	duckdb_v2_error_info_destroy(&err);
	return rc != DUCKDB_V2_ERROR_NONE;
}

//! Decompresses the stream in pieces of `piece` bytes, the output buffer smaller than the result
std::string CodecDecodeAll(duckdb_v2_file_decompressor_handle decompressor, const std::string &compressed, idx_t piece,
                           bool &finished) {
	std::string result;
	finished = false;
	if (duckdb_v2_file_decompressor_start_stream(decompressor, nullptr) != DUCKDB_V2_ERROR_NONE) {
		return result;
	}
	std::vector<uint8_t> out(1000);
	idx_t position = 0;
	while (!finished) {
		const auto size = std::min<idx_t>(piece, compressed.size() - position);
		const bool is_last = position + size == compressed.size();
		idx_t consumed = 0;
		idx_t written = 0;
		if (duckdb_v2_file_decompressor_decode(
		        decompressor, reinterpret_cast<const uint8_t *>(compressed.data()) + position, size, out.data(),
		        out.size(), is_last, &consumed, &written, nullptr) != DUCKDB_V2_ERROR_NONE ||
		    duckdb_v2_file_decompressor_is_finished(decompressor, &finished, nullptr) != DUCKDB_V2_ERROR_NONE) {
			break;
		}
		result.append(reinterpret_cast<const char *>(out.data()), written);
		position += consumed;
		if (consumed == 0 && written == 0 && position == compressed.size()) {
			break;
		}
	}
	return result;
}

void CodecProbeBind(duckdb_v2_function_bind_info_handle, duckdb_v2_table_function_bind_info_handle result,
                    duckdb_v2_context_handle context, duckdb_v2_error_info_handle *err) {
	duckdb_v2_factory_handle factory = nullptr;
	duckdb_v2_context_get_factory(context, &factory, nullptr);
	duckdb_v2_logical_type_handle bigint = nullptr;
	if (duckdb_v2_factory_create_type_from_id(factory, DUCKDB_V2_LOGICAL_TYPE_ID_BIGINT, nullptr, nullptr, nullptr, 0,
	                                          &bigint, err) != DUCKDB_V2_ERROR_NONE) {
		return;
	}
	auto rc = duckdb_v2_table_function_bind_add_result_column(result, "i", 1, bigint, err);
	duckdb_v2_logical_type_destroy(&bigint);
	if (rc != DUCKDB_V2_ERROR_NONE) {
		return;
	}
	auto &probe = codec_probe;
	const std::string automatic = "auto";
	const std::string gzip = "gzip";
	const std::string plain_path = "plain.csv";
	const std::string path = "probe.csv.gz";

	// an uncompressed file has none of the three
	duckdb_v2_file_decompressor_handle plain_decompressor = nullptr;
	duckdb_v2_file_compressor_handle plain_compressor = nullptr;
	duckdb_v2_file_frame_scanner_handle plain_scanner = nullptr;
	if (duckdb_v2_file_decompressor_create(context, automatic.data(), automatic.size(), plain_path.data(),
	                                       plain_path.size(), &plain_decompressor, err) != DUCKDB_V2_ERROR_NONE ||
	    duckdb_v2_file_compressor_create(context, automatic.data(), automatic.size(), plain_path.data(),
	                                     plain_path.size(), &plain_compressor, err) != DUCKDB_V2_ERROR_NONE ||
	    duckdb_v2_file_frame_scanner_create(context, automatic.data(), automatic.size(), plain_path.data(),
	                                        plain_path.size(), &plain_scanner, err) != DUCKDB_V2_ERROR_NONE) {
		return;
	}
	probe.plain_has_decompressor = plain_decompressor != nullptr;
	probe.plain_has_compressor = plain_compressor != nullptr;
	probe.plain_has_scanner = plain_scanner != nullptr;

	// compress, with the codec named explicitly
	duckdb_v2_file_compressor_handle compressor = nullptr;
	if (duckdb_v2_file_compressor_create(context, gzip.data(), gzip.size(), path.data(), path.size(), &compressor,
	                                     err) != DUCKDB_V2_ERROR_NONE ||
	    !compressor) {
		return;
	}
	const auto text = CodecProbeText();
	const uint8_t *output = nullptr;
	idx_t output_size = 0;
	if (duckdb_v2_file_compressor_compress(compressor, reinterpret_cast<const uint8_t *>(text.data()), text.size(),
	                                       err) != DUCKDB_V2_ERROR_NONE ||
	    duckdb_v2_file_compressor_get_output(compressor, &output, &output_size, err) != DUCKDB_V2_ERROR_NONE) {
		duckdb_v2_file_compressor_destroy(&compressor);
		return;
	}
	probe.compressed.assign(reinterpret_cast<const char *>(output), output_size);
	duckdb_v2_file_compressor_destroy(&compressor);
	const auto &compressed = probe.compressed;

	// find the frames, with the codec detected from the path
	duckdb_v2_file_frame_scanner_handle scanner = nullptr;
	if (duckdb_v2_file_frame_scanner_create(context, automatic.data(), automatic.size(), path.data(), path.size(),
	                                        &scanner, err) != DUCKDB_V2_ERROR_NONE) {
		return;
	}
	if (scanner &&
	    duckdb_v2_file_frame_scanner_scan(scanner, reinterpret_cast<const uint8_t *>(compressed.data()),
	                                      compressed.size(), &probe.frames_recognized, err) == DUCKDB_V2_ERROR_NONE &&
	    duckdb_v2_file_frame_scanner_get_frame_count(scanner, &probe.frame_count, err) == DUCKDB_V2_ERROR_NONE) {
		for (idx_t i = 0; i < probe.frame_count; i++) {
			bool has_decompressed_size = false;
			idx_t decompressed_size = 0;
			if (duckdb_v2_file_frame_scanner_get_frame(scanner, i, &probe.last_frame_end, &has_decompressed_size,
			                                           &decompressed_size, err) != DUCKDB_V2_ERROR_NONE) {
				break;
			}
		}
	}
	duckdb_v2_file_frame_scanner_destroy(&scanner);

	// decompress in pieces
	duckdb_v2_file_decompressor_handle decompressor = nullptr;
	if (duckdb_v2_file_decompressor_create(context, automatic.data(), automatic.size(), path.data(), path.size(),
	                                       &decompressor, err) != DUCKDB_V2_ERROR_NONE ||
	    !decompressor) {
		return;
	}
	std::vector<uint8_t> out(1 << 20);
	idx_t consumed = 0;
	idx_t written = 0;
	duckdb_v2_error_info_handle refusal = nullptr;
	probe.decode_before_start_refused =
	    RefusedAndCleared(duckdb_v2_file_decompressor_decode(
	                          decompressor, reinterpret_cast<const uint8_t *>(compressed.data()), compressed.size(),
	                          out.data(), out.size(), false, &consumed, &written, &refusal),
	                      refusal);
	probe.decompressed = CodecDecodeAll(decompressor, compressed, 97, probe.finished);

	// a truncated stream is refused once the input ends
	if (duckdb_v2_file_decompressor_start_stream(decompressor, err) != DUCKDB_V2_ERROR_NONE) {
		duckdb_v2_file_decompressor_destroy(&decompressor);
		return;
	}
	probe.truncated_refused =
	    RefusedAndCleared(duckdb_v2_file_decompressor_decode(
	                          decompressor, reinterpret_cast<const uint8_t *>(compressed.data()), compressed.size() / 2,
	                          out.data(), out.size(), true, &consumed, &written, &refusal),
	                      refusal);

	duckdb_v2_file_decompressor_destroy(&decompressor);
	probe.destroy_resets_handles = decompressor == nullptr &&
	                               duckdb_v2_file_decompressor_destroy(&decompressor) == DUCKDB_V2_ERROR_NONE &&
	                               duckdb_v2_file_compressor_destroy(nullptr) == DUCKDB_V2_ERROR_NONE &&
	                               duckdb_v2_file_frame_scanner_destroy(nullptr) == DUCKDB_V2_ERROR_NONE;
}

void CodecProbeExec(duckdb_v2_data_source_exec_info_handle info, duckdb_v2_context_handle,
                    duckdb_v2_error_info_handle *err) {
	duckdb_v2_data_chunk_handle chunk = nullptr;
	duckdb_v2_vector_handle vec = nullptr;
	if (duckdb_v2_data_source_exec_get_output_chunk(info, &chunk, err) != DUCKDB_V2_ERROR_NONE ||
	    duckdb_v2_data_chunk_get_vector(chunk, 0, &vec, err) != DUCKDB_V2_ERROR_NONE) {
		return;
	}
	duckdb_v2_vector_set_size(vec, 0, err);
}

} // namespace

TEST_CASE("V2 file compression: compress, scan the frames of and decompress a stream", "[capi_v2][file_compression]") {
	EnvFixture fx;
	duckdb_v2_table_function_handle function = nullptr;
	REQUIRE(TestCreateTable(fx.factory, &function, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_table_function_set_name(function, "codec_probe", 11, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_table_function_set_bind_callback(function, CodecProbeBind, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_data_source_set_exec_callback(TestSourceOf(function), CodecProbeExec, nullptr) ==
	        DUCKDB_V2_ERROR_NONE);
	REQUIRE(TestRegisterTable(fx.conn, function, nullptr) == DUCKDB_V2_ERROR_NONE);
	TestDestroyTable(&function);

	codec_probe = CodecProbe {};
	REQUIRE(RunSql(fx.conn, "SELECT * FROM codec_probe()") == DUCKDB_V2_ERROR_NONE);
	REQUIRE_FALSE(codec_probe.plain_has_decompressor);
	REQUIRE_FALSE(codec_probe.plain_has_compressor);
	REQUIRE_FALSE(codec_probe.plain_has_scanner);
	REQUIRE(!codec_probe.compressed.empty());
	REQUIRE(codec_probe.compressed.size() < CodecProbeText().size());
	REQUIRE(codec_probe.frames_recognized);
	REQUIRE(codec_probe.frame_count > 0);
	REQUIRE(codec_probe.last_frame_end == codec_probe.compressed.size());
	REQUIRE(codec_probe.decode_before_start_refused);
	REQUIRE(codec_probe.finished);
	REQUIRE(codec_probe.decompressed == CodecProbeText());
	REQUIRE(codec_probe.truncated_refused);
	REQUIRE(codec_probe.destroy_resets_handles);
}

// ---------------------------------------------------------------------------
// The handles of a C API codec whose callbacks read their context, created in
// the open callback of a file system and run outside any query.
// ---------------------------------------------------------------------------

namespace {

// xor_compress(data BLOB) -> BLOB
void XorCompressExec(duckdb_v2_scalar_function_exec_info_handle info, duckdb_v2_context_handle context,
                     duckdb_v2_error_info_handle *err) {
	if (!ParseTypeThroughContext(context, err)) {
		return;
	}
	duckdb_v2_vector_handle data = nullptr;
	duckdb_v2_vector_handle result = nullptr;
	duckdb_v2_arena_handle arena = nullptr;
	idx_t count = 0;
	duckdb_v2_vector_view data_view {};
	void *result_raw = nullptr;
	if (duckdb_v2_scalar_function_exec_get_arg(info, 0, &data, err) != DUCKDB_V2_ERROR_NONE ||
	    duckdb_v2_scalar_function_exec_get_result(info, &result, err) != DUCKDB_V2_ERROR_NONE ||
	    duckdb_v2_scalar_function_exec_get_row_count(info, &count, err) != DUCKDB_V2_ERROR_NONE ||
	    duckdb_v2_vector_get_arena(result, &arena, err) != DUCKDB_V2_ERROR_NONE ||
	    duckdb_v2_vector_get_view(data, &data_view, err) != DUCKDB_V2_ERROR_NONE ||
	    duckdb_v2_vector_get_data_mutable(result, &result_raw, err) != DUCKDB_V2_ERROR_NONE) {
		return;
	}
	auto inputs = static_cast<const duckdb_v2_bytes *>(data_view.data);
	auto outputs = static_cast<duckdb_v2_bytes *>(result_raw);
	for (idx_t row = 0; row < count; row++) {
		std::string buffer(Convert(inputs[SelAt(data_view.sel, row)]));
		for (auto &c : buffer) {
			c = static_cast<char>(static_cast<uint8_t>(c) ^ XOR_KEY);
		}
		DUCKDB_V2_ERROR rc;
		outputs[row] = MakeString(arena, buffer.data(), buffer.size(), rc, err);
		if (rc != DUCKDB_V2_ERROR_NONE) {
			return;
		}
	}
}

void RegisterXorCompress(EnvFixture &fx) {
	auto blob = MakeType(fx.factory, DUCKDB_V2_LOGICAL_TYPE_ID_BLOB);
	duckdb_v2_scalar_function_handle function = nullptr;
	REQUIRE(duckdb_v2_scalar_function_create(fx.factory, &function, nullptr) == DUCKDB_V2_ERROR_NONE);
	const std::string name = "xor_compress";
	const std::string schema = "compression";
	REQUIRE(duckdb_v2_scalar_function_set_name(function, name.data(), name.size(), nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_scalar_function_set_schema(function, schema.data(), schema.size(), nullptr) ==
	        DUCKDB_V2_ERROR_NONE);
	duckdb_v2_function_signature_handle sig = nullptr;
	REQUIRE(duckdb_v2_scalar_function_get_signature(function, &sig, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_function_signature_add_parameter(sig, "data", 4, blob, nullptr,
	                                                   DUCKDB_V2_FUNCTION_PARAMETER_KIND_STANDARD,
	                                                   nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_function_signature_set_return_type(sig, blob, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_scalar_function_set_exec_callback(function, XorCompressExec, nullptr) == DUCKDB_V2_ERROR_NONE);

	const std::string codec = "xor";
	duckdb_v2_value_handle codec_value = nullptr;
	REQUIRE(duckdb_v2_value_create_varchar(fx.factory, codec.data(), codec.size(), &codec_value, nullptr) ==
	        DUCKDB_V2_ERROR_NONE);
	const std::string codec_property = "duckdb.compression.codec";
	REQUIRE(duckdb_v2_scalar_function_set_generic_property(function, codec_property.data(), codec_property.size(),
	                                                       codec_value, nullptr) == DUCKDB_V2_ERROR_NONE);
	duckdb_v2_value_handle compress_value = nullptr;
	REQUIRE(duckdb_v2_value_create_bool(fx.factory, true, &compress_value, nullptr) == DUCKDB_V2_ERROR_NONE);
	const std::string compress_property = "duckdb.compression.compress";
	REQUIRE(duckdb_v2_scalar_function_set_generic_property(function, compress_property.data(), compress_property.size(),
	                                                       compress_value, nullptr) == DUCKDB_V2_ERROR_NONE);

	REQUIRE(duckdb_v2_connection_register_scalar_function(fx.conn, function, nullptr) == DUCKDB_V2_ERROR_NONE);
	duckdb_v2_scalar_function_destroy(&function);
	duckdb_v2_value_destroy(&compress_value);
	duckdb_v2_value_destroy(&codec_value);
	duckdb_v2_logical_type_destroy(&blob);
}

struct ContextCodecProbe {
	bool had_context = false;
	bool has_scanner = true;
	std::string compressed;
	std::string first;
	std::string second;
	std::string error;
};
ContextCodecProbe context_codec_probe;

const std::string CONTEXT_CODEC_TEXT = "data decoded through a codec that reads its context";

//! Records the error of a failed call, returning whether it succeeded
bool ContextCodecOk(DUCKDB_V2_ERROR rc, duckdb_v2_error_info_handle &err) {
	if (rc == DUCKDB_V2_ERROR_NONE) {
		return true;
	}
	const char *text = nullptr;
	idx_t text_length = 0;
	if (err && duckdb_v2_error_info_get_text(err, &text, &text_length) == DUCKDB_V2_ERROR_NONE) {
		context_codec_probe.error.assign(text, text_length);
	} else {
		context_codec_probe.error = "failed without an error";
	}
	duckdb_v2_error_info_destroy(&err);
	return false;
}

//! Decodes a whole stream in a single call, after starting it
bool ContextCodecDecode(duckdb_v2_file_decompressor_handle decompressor, const std::string &compressed,
                        std::string &result) {
	duckdb_v2_error_info_handle err = nullptr;
	if (!ContextCodecOk(duckdb_v2_file_decompressor_start_stream(decompressor, &err), err)) {
		return false;
	}
	std::vector<uint8_t> out(compressed.size() + 16);
	idx_t consumed = 0;
	idx_t written = 0;
	if (!ContextCodecOk(duckdb_v2_file_decompressor_decode(
	                        decompressor, reinterpret_cast<const uint8_t *>(compressed.data()), compressed.size(),
	                        out.data(), out.size(), true, &consumed, &written, &err),
	                    err)) {
		return false;
	}
	result.assign(reinterpret_cast<const char *>(out.data()), written);
	return true;
}

void ContextCodecRun(duckdb_v2_context_handle context) {
	auto &probe = context_codec_probe;
	const std::string codec = "xor";
	const std::string path = "probe://a.bin";
	duckdb_v2_error_info_handle err = nullptr;

	duckdb_v2_file_compressor_handle compressor = nullptr;
	if (!ContextCodecOk(duckdb_v2_file_compressor_create(context, codec.data(), codec.size(), path.data(), path.size(),
	                                                     &compressor, &err),
	                    err) ||
	    !compressor) {
		return;
	}
	const uint8_t *output = nullptr;
	idx_t output_size = 0;
	if (ContextCodecOk(duckdb_v2_file_compressor_compress(compressor,
	                                                      reinterpret_cast<const uint8_t *>(CONTEXT_CODEC_TEXT.data()),
	                                                      CONTEXT_CODEC_TEXT.size(), &err),
	                   err) &&
	    ContextCodecOk(duckdb_v2_file_compressor_get_output(compressor, &output, &output_size, &err), err)) {
		probe.compressed.assign(reinterpret_cast<const char *>(output), output_size);
	}
	duckdb_v2_file_compressor_destroy(&compressor);
	if (probe.compressed.empty()) {
		return;
	}

	// the codec has no frames function
	duckdb_v2_file_frame_scanner_handle scanner = nullptr;
	if (!ContextCodecOk(duckdb_v2_file_frame_scanner_create(context, codec.data(), codec.size(), path.data(),
	                                                        path.size(), &scanner, &err),
	                    err)) {
		return;
	}
	probe.has_scanner = scanner != nullptr;
	duckdb_v2_file_frame_scanner_destroy(&scanner);

	duckdb_v2_file_decompressor_handle decompressor = nullptr;
	if (!ContextCodecOk(duckdb_v2_file_decompressor_create(context, codec.data(), codec.size(), path.data(),
	                                                       path.size(), &decompressor, &err),
	                    err) ||
	    !decompressor) {
		return;
	}
	if (ContextCodecDecode(decompressor, probe.compressed, probe.first)) {
		ContextCodecDecode(decompressor, probe.compressed, probe.second);
	}
	duckdb_v2_file_decompressor_destroy(&decompressor);
}

void ContextCodecOpen(duckdb_v2_vfs_info_handle info, duckdb_v2_vfs_file_open_info_handle open_info, const char *,
                      idx_t, const DUCKDB_V2_FILE_FLAG *, idx_t, duckdb_v2_file_metadata_view_handle,
                      duckdb_v2_file_metadata_handle *, duckdb_v2_error_info_handle *err) {
	duckdb_v2_context_handle context = nullptr;
	if (duckdb_v2_vfs_info_try_get_context(info, &context, err) != DUCKDB_V2_ERROR_NONE) {
		return;
	}
	context_codec_probe.had_context = context != nullptr;
	if (context) {
		ContextCodecRun(context);
	}
	static int file_data = 0;
	duckdb_v2_opaque data {&file_data, nullptr, nullptr};
	duckdb_v2_vfs_file_open_set_data(open_info, &data, err);
}

void ContextCodecReadAt(duckdb_v2_vfs_info_handle, duckdb_v2_vfs_file_read_at_info_handle, void *, void *, idx_t, idx_t,
                        idx_t *bytes_read, duckdb_v2_error_info_handle *) {
	*bytes_read = 0;
}

} // namespace

TEST_CASE("V2 file compression: a codec reading its context runs outside a query", "[capi_v2][file_compression]") {
	EnvFixture fx;
	RegisterXorCodec(fx);
	RegisterXorCompress(fx);

	duckdb_v2_vfs_handle vfs = nullptr;
	REQUIRE(duckdb_v2_vfs_create_with_connection(fx.conn, &vfs, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_vfs_set_name(vfs, "probe", 5, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_vfs_add_prefix(vfs, "probe://", 8, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_vfs_set_file_open_callback(vfs, ContextCodecOpen, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_vfs_set_file_read_at_callback(vfs, ContextCodecReadAt, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_vfs_register(vfs, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_vfs_destroy(&vfs) == DUCKDB_V2_ERROR_NONE);

	duckdb_v2_file_system_handle fs = nullptr;
	REQUIRE(duckdb_v2_connection_get_file_system(fx.conn, &fs, nullptr) == DUCKDB_V2_ERROR_NONE);
	const std::string path = "probe://a.bin";
	const DUCKDB_V2_FILE_FLAG flags[] = {DUCKDB_V2_FILE_FLAG_READ};

	context_codec_probe = ContextCodecProbe {};
	xor_probe.parse_type = true;
	duckdb_v2_file_handle file = nullptr;
	auto rc = duckdb_v2_file_system_open(fs, path.data(), path.size(), flags, 1, nullptr, &file, nullptr);
	xor_probe.parse_type = false;
	REQUIRE(rc == DUCKDB_V2_ERROR_NONE);
	REQUIRE(file != nullptr);
	REQUIRE(duckdb_v2_file_destroy(&file) == DUCKDB_V2_ERROR_NONE);

	auto &probe = context_codec_probe;
	REQUIRE(probe.error == "");
	REQUIRE(probe.had_context);
	REQUIRE_FALSE(probe.has_scanner);
	REQUIRE(probe.compressed.size() == CONTEXT_CODEC_TEXT.size());
	REQUIRE(probe.compressed != CONTEXT_CODEC_TEXT);
	REQUIRE(probe.first == CONTEXT_CODEC_TEXT);
	REQUIRE(probe.second == CONTEXT_CODEC_TEXT);
}

} // namespace test_capi_v2
