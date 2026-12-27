#include "test_capi_v2.hpp"

#include <cstring>
#include <fstream>
#include <string>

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
} xor_probe;

void DestroyXorState(void *ptr) {
	delete static_cast<XorState *>(ptr);
}

void XorCodecInit(duckdb_v2_scalar_function_init_info_handle info, duckdb_v2_context_handle,
                  duckdb_v2_error_info_handle *err) {
	xor_probe.init_calls++;
	duckdb_v2_opaque init_data = {new XorState(), DestroyXorState, nullptr};
	duckdb_v2_scalar_function_init_set_init_data(info, &init_data, err);
}

// unxor(data BLOB, is_first BOOLEAN, is_last BOOLEAN, max_output UBIGINT)
//   -> STRUCT(decompressed BLOB, consumed UBIGINT, finished BOOLEAN)
void XorDecompressExec(duckdb_v2_scalar_function_exec_info_handle info, duckdb_v2_context_handle,
                       duckdb_v2_error_info_handle *err) {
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

} // namespace test_capi_v2
