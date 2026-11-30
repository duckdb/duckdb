#include "test_capi_v2.hpp"

#include <cstring>
#include <string>

// ---------------------------------------------------------------------------
// V2 cast tests: register a custom type TEMPERATURE (an alias of INTEGER) plus
// two casts between it and VARCHAR, each a pair of scalar functions (CAST and
// TRY_CAST), then reach them from SQL through CAST / TRY_CAST and through
// implicit argument conversion.
//
// Callbacks avoid Catch assertions: a REQUIRE would throw through the C
// callback boundary into the engine. On failure they populate the provided
// error slot and return; the failure then surfaces as a query error the test
// asserts on. Cross-callback observations are latched into file-scope statics.
// ---------------------------------------------------------------------------

namespace test_capi_v2 {

namespace {

// Which of the two functions of a cast ran last, latched for the test to assert on.
enum class CastKind { NONE, CAST, TRY_CAST };
CastKind last_cast_kind = CastKind::NONE;

void FailCast(duckdb_v2_error_info_handle *err, DUCKDB_V2_ERROR code, const std::string &message) {
	duckdb_v2_error_info_set_code(*err, code);
	auto text_str = std::string_view(message);
	duckdb_v2_error_info_set_text(*err, text_str.data(), text_str.size());
}

// Clears the output vector's validity bit for row `index`.
DUCKDB_V2_ERROR SetOutputNull(duckdb_v2_vector_handle output, idx_t index, duckdb_v2_error_info_handle *err) {
	uint64_t *validity = nullptr;
	auto rc = duckdb_v2_vector_flat_get_validity_mutable(output, &validity, err);
	if (rc != DUCKDB_V2_ERROR_NONE) {
		return rc;
	}
	validity[index / 64] &= ~(UINT64_C(1) << (index % 64));
	return DUCKDB_V2_ERROR_NONE;
}

// Pulls the three things every cast callback needs out of the info handle.
struct CastArgs {
	duckdb_v2_vector_handle input = nullptr;
	duckdb_v2_vector_handle output = nullptr;
	idx_t count = 0;
	duckdb_v2_vector_view view {};
};

bool ReadCastArgs(duckdb_v2_scalar_function_exec_info_handle info, CastArgs &out, duckdb_v2_error_info_handle *err) {
	if (duckdb_v2_scalar_function_exec_get_arg(info, 0, &out.input, err) != DUCKDB_V2_ERROR_NONE ||
	    duckdb_v2_scalar_function_exec_get_result(info, &out.output, err) != DUCKDB_V2_ERROR_NONE ||
	    duckdb_v2_scalar_function_exec_get_row_count(info, &out.count, err) != DUCKDB_V2_ERROR_NONE ||
	    duckdb_v2_vector_get_view(out.input, &out.view, err) != DUCKDB_V2_ERROR_NONE) {
		return false;
	}
	return true;
}

// Parses "<digits>C" into an int32. Returns false on any malformed input.
bool ParseTemperature(const char *data, idx_t len, int32_t &out) {
	if (len < 2 || data[len - 1] != 'C') {
		return false;
	}
	idx_t i = data[0] == '-' ? 1 : 0;
	if (i == len - 1) {
		return false; // no digits before the 'C'
	}
	int64_t value = 0;
	for (; i < len - 1; i++) {
		if (data[i] < '0' || data[i] > '9') {
			return false;
		}
		value = value * 10 + (data[i] - '0');
	}
	out = static_cast<int32_t>(data[0] == '-' ? -value : value);
	return true;
}

// TEMPERATURE -> VARCHAR. Infallible: every input value formats.
void TempToVarchar(duckdb_v2_scalar_function_exec_info_handle info, duckdb_v2_context_handle context,
                   duckdb_v2_error_info_handle *err) {
	if (!context) {
		FailCast(err, DUCKDB_V2_ERROR_INPUT_INVALID, "cast callback ran without a context");
		return;
	}
	CastArgs args;
	if (!ReadCastArgs(info, args, err)) {
		return;
	}
	const auto *in = static_cast<const int32_t *>(args.view.data);
	for (idx_t i = 0; i < args.count; i++) {
		auto idx = SelAt(args.view.sel, i);
		if (!RowValid(args.view, idx)) {
			if (SetOutputNull(args.output, i, err) != DUCKDB_V2_ERROR_NONE) {
				return;
			}
			continue;
		}
		auto formatted = std::to_string(in[idx]) + "C";
		if (V2VectorAssignString(args.output, i, formatted.data(), formatted.size(), err) != DUCKDB_V2_ERROR_NONE) {
			return;
		}
	}
}

// VARCHAR -> TEMPERATURE. Leaves a malformed row NULL and reports the first failure once the batch is written: the
// try function keeps the rows, and the cast function aborts on the error. Also checks that the user data was threaded
// through.
void VarcharToTempImpl(duckdb_v2_scalar_function_exec_info_handle info, duckdb_v2_error_info_handle *err) {
	void *user_data = nullptr;
	if (duckdb_v2_scalar_function_exec_get_user_data(info, &user_data, err) != DUCKDB_V2_ERROR_NONE) {
		return;
	}
	auto *secret = static_cast<std::string *>(user_data);
	if (!secret || *secret != "secret") {
		FailCast(err, DUCKDB_V2_ERROR_INPUT_INVALID, "user data did not reach the cast callback");
		return;
	}

	CastArgs args;
	if (!ReadCastArgs(info, args, err)) {
		return;
	}
	void *raw = nullptr;
	if (duckdb_v2_vector_get_data_mutable(args.output, &raw, err) != DUCKDB_V2_ERROR_NONE) {
		return;
	}
	const auto *in = static_cast<const duckdb_v2_bytes *>(args.view.data);
	auto *out = static_cast<int32_t *>(raw);
	std::string first_error;
	for (idx_t i = 0; i < args.count; i++) {
		auto idx = SelAt(args.view.sel, i);
		if (!RowValid(args.view, idx)) {
			if (SetOutputNull(args.output, i, err) != DUCKDB_V2_ERROR_NONE) {
				return;
			}
			continue;
		}
		auto text = Convert(in[idx]);
		int32_t parsed = 0;
		if (!ParseTemperature(text.data(), text.size(), parsed)) {
			if (SetOutputNull(args.output, i, err) != DUCKDB_V2_ERROR_NONE) {
				return;
			}
			if (first_error.empty()) {
				first_error = "Could not convert '" + std::string(text) + "' to TEMPERATURE";
			}
			continue;
		}
		out[i] = parsed;
	}
	if (!first_error.empty()) {
		FailCast(err, DUCKDB_V2_ERROR_TYPE_CONVERSION, first_error);
	}
}

void VarcharToTemp(duckdb_v2_scalar_function_exec_info_handle info, duckdb_v2_context_handle,
                   duckdb_v2_error_info_handle *err) {
	last_cast_kind = CastKind::CAST;
	VarcharToTempImpl(info, err);
}

void VarcharToTempTry(duckdb_v2_scalar_function_exec_info_handle info, duckdb_v2_context_handle,
                      duckdb_v2_error_info_handle *err) {
	last_cast_kind = CastKind::TRY_CAST;
	VarcharToTempImpl(info, err);
}

void NoopCast(duckdb_v2_scalar_function_exec_info_handle, duckdb_v2_context_handle, duckdb_v2_error_info_handle *) {
}

// Registers the TEMPERATURE custom type and hands back a logical type handle for it.
duckdb_v2_logical_type_handle RegisterTemperatureType(EnvFixture &fx, duckdb_v2_logical_type_handle integer) {
	duckdb_v2_custom_type_handle custom = nullptr;
	REQUIRE(duckdb_v2_custom_type_create(fx.factory, &custom, nullptr) == DUCKDB_V2_ERROR_NONE);
	std::string_view name_str = "TEMPERATURE";
	REQUIRE(duckdb_v2_custom_type_set_name(custom, name_str.data(), name_str.size(), nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_custom_type_set_base_type(custom, integer, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_connection_register_custom_type(fx.conn, custom, nullptr) == DUCKDB_V2_ERROR_NONE);
	duckdb_v2_custom_type_destroy(&custom);

	duckdb_v2_logical_type_handle temperature = nullptr;
	REQUIRE(duckdb_v2_factory_create_type_with_alias(fx.factory, integer, name_str.data(), name_str.size(),
	                                                 &temperature, nullptr) == DUCKDB_V2_ERROR_NONE);
	return temperature;
}

void DestroySecret(void *data) {
	delete static_cast<std::string *>(data);
}

// Creates a scalar function of one parameter, configured but not yet registered as half of a cast.
duckdb_v2_scalar_function_handle MakeCastFunction(duckdb_v2_connection_handle conn, const char *name,
                                                  duckdb_v2_logical_type_handle source,
                                                  duckdb_v2_logical_type_handle target,
                                                  duckdb_v2_scalar_function_exec_callback_fn callback) {
	duckdb_v2_scalar_function_handle function = nullptr;
	REQUIRE(duckdb_v2_scalar_function_create(FactoryOf(conn), &function, nullptr) == DUCKDB_V2_ERROR_NONE);
	std::string_view name_str = name;
	REQUIRE(duckdb_v2_scalar_function_set_name(function, name_str.data(), name_str.size(), nullptr) ==
	        DUCKDB_V2_ERROR_NONE);
	duckdb_v2_function_signature_handle sig = nullptr;
	REQUIRE(duckdb_v2_scalar_function_get_signature(function, &sig, nullptr) == DUCKDB_V2_ERROR_NONE);
	std::string_view value_str = "value";
	REQUIRE(duckdb_v2_function_signature_add_parameter(sig, value_str.data(), value_str.size(), source, nullptr,
	                                                   DUCKDB_V2_FUNCTION_PARAMETER_KIND_STANDARD,
	                                                   nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_function_signature_set_return_type(sig, target, nullptr) == DUCKDB_V2_ERROR_NONE);
	if (callback) {
		REQUIRE(duckdb_v2_scalar_function_set_exec_callback(function, callback, nullptr) == DUCKDB_V2_ERROR_NONE);
	}
	return function;
}

// Registers a cast from the pair of functions and destroys both handles, which the cast does not need any more.
DUCKDB_V2_ERROR RegisterAndDestroy(duckdb_v2_connection_handle conn, duckdb_v2_scalar_function_handle function,
                                   duckdb_v2_scalar_function_handle try_function, int64_t cost) {
	auto rc = duckdb_v2_connection_register_cast(conn, function, try_function, cost, nullptr);
	REQUIRE(duckdb_v2_scalar_function_destroy(&function) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(function == nullptr);
	duckdb_v2_scalar_function_destroy(&try_function);
	return rc;
}

// Registers both TEMPERATURE casts, with `cost` as the VARCHAR -> TEMPERATURE implicit cast cost.
void RegisterTemperatureCasts(duckdb_v2_connection_handle conn, duckdb_v2_logical_type_handle temperature,
                              duckdb_v2_logical_type_handle varchar, int64_t cost) {
	auto to_varchar = MakeCastFunction(conn, "temperature_to_varchar", temperature, varchar, TempToVarchar);
	auto try_to_varchar = MakeCastFunction(conn, "try_temperature_to_varchar", temperature, varchar, TempToVarchar);
	REQUIRE(RegisterAndDestroy(conn, to_varchar, try_to_varchar, -1) == DUCKDB_V2_ERROR_NONE);

	auto from_varchar = MakeCastFunction(conn, "varchar_to_temperature", varchar, temperature, VarcharToTemp);
	auto try_from_varchar =
	    MakeCastFunction(conn, "try_varchar_to_temperature", varchar, temperature, VarcharToTempTry);
	for (auto function : {from_varchar, try_from_varchar}) {
		duckdb_v2_opaque user_data = {new std::string("secret"), DestroySecret, nullptr};
		REQUIRE(duckdb_v2_scalar_function_set_user_data(function, &user_data, nullptr) == DUCKDB_V2_ERROR_NONE);
	}
	REQUIRE(RegisterAndDestroy(conn, from_varchar, try_from_varchar, cost) == DUCKDB_V2_ERROR_NONE);
}

// Run a query producing a single VARCHAR cell.
std::string CastQueryText(duckdb_v2_connection_handle conn, std::string_view sql) {
	duckdb_v2_result_handle result = nullptr;
	REQUIRE(Query(conn, sql, &result) == DUCKDB_V2_ERROR_NONE);
	auto chunk = StepChunk(result);
	REQUIRE(chunk != nullptr);
	duckdb_v2_vector_handle vec = nullptr;
	duckdb_v2_data_chunk_get_vector(chunk, 0, &vec, nullptr);
	duckdb_v2_vector_view view {};
	duckdb_v2_vector_get_view(vec, &view, nullptr);
	auto out = std::string(Convert(static_cast<const duckdb_v2_bytes *>(view.data)[SelAt(view.sel, 0)]));
	duckdb_v2_data_chunk_destroy(&chunk);
	duckdb_v2_result_destroy(&result);
	return out;
}

// Runs a query to exhaustion, returning the code the failure surfaced with (execution is lazy, so a runtime
// failure only shows up while stepping).
DUCKDB_V2_ERROR CastQueryError(duckdb_v2_connection_handle conn, std::string_view sql) {
	duckdb_v2_result_handle result = nullptr;
	auto rc = Query(conn, sql, &result);
	if (rc != DUCKDB_V2_ERROR_NONE) {
		duckdb_v2_result_destroy(&result);
		return rc;
	}
	auto status = DUCKDB_V2_RESULT_STEP_STATUS_WAITING;
	while (rc == DUCKDB_V2_ERROR_NONE) {
		duckdb_v2_data_chunk_handle chunk = nullptr;
		rc = duckdb_v2_result_step(result, &chunk, &status, nullptr);
		if (chunk) {
			duckdb_v2_data_chunk_destroy(&chunk);
		}
		if (rc != DUCKDB_V2_ERROR_NONE || status == DUCKDB_V2_RESULT_STEP_STATUS_FINISHED ||
		    status == DUCKDB_V2_RESULT_STEP_STATUS_CANCELLED) {
			break;
		}
		if (status == DUCKDB_V2_RESULT_STEP_STATUS_WAITING) {
			rc = duckdb_v2_result_wait(result, nullptr);
		}
	}
	duckdb_v2_result_destroy(&result);
	return rc;
}

// out[i] = in[i]: an identity scalar function used to observe implicit argument conversion.
void IdentityExec(duckdb_v2_scalar_function_exec_info_handle info, duckdb_v2_context_handle,
                  duckdb_v2_error_info_handle *err) {
	duckdb_v2_vector_handle in = nullptr;
	duckdb_v2_vector_handle out = nullptr;
	idx_t count = 0;
	if (duckdb_v2_scalar_function_exec_get_arg(info, 0, &in, err) != DUCKDB_V2_ERROR_NONE ||
	    duckdb_v2_scalar_function_exec_get_result(info, &out, err) != DUCKDB_V2_ERROR_NONE ||
	    duckdb_v2_scalar_function_exec_get_row_count(info, &count, err) != DUCKDB_V2_ERROR_NONE) {
		return;
	}
	duckdb_v2_vector_view view {};
	void *raw = nullptr;
	if (duckdb_v2_vector_get_view(in, &view, err) != DUCKDB_V2_ERROR_NONE ||
	    duckdb_v2_vector_get_data_mutable(out, &raw, err) != DUCKDB_V2_ERROR_NONE) {
		return;
	}
	const auto *src = static_cast<const int32_t *>(view.data);
	auto *dst = static_cast<int32_t *>(raw);
	for (idx_t i = 0; i < count; i++) {
		dst[i] = src[SelAt(view.sel, i)];
	}
}

// Registers reading(t TEMPERATURE) -> INTEGER, whose single argument is what an implicit cast has to reach.
void RegisterReading(duckdb_v2_connection_handle conn, duckdb_v2_logical_type_handle temperature,
                     duckdb_v2_logical_type_handle integer) {
	duckdb_v2_scalar_function_handle function = nullptr;
	REQUIRE(duckdb_v2_scalar_function_create(FactoryOf(conn), &function, nullptr) == DUCKDB_V2_ERROR_NONE);
	std::string_view name = "reading";
	REQUIRE(duckdb_v2_scalar_function_set_name(function, name.data(), name.size(), nullptr) == DUCKDB_V2_ERROR_NONE);
	duckdb_v2_function_signature_handle sig = nullptr;
	REQUIRE(duckdb_v2_scalar_function_get_signature(function, &sig, nullptr) == DUCKDB_V2_ERROR_NONE);
	std::string_view name_str = "t";
	REQUIRE(duckdb_v2_function_signature_add_parameter(sig, name_str.data(), name_str.size(), temperature, nullptr,
	                                                   DUCKDB_V2_FUNCTION_PARAMETER_KIND_STANDARD,
	                                                   nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_function_signature_set_return_type(sig, integer, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_scalar_function_set_exec_callback(function, IdentityExec, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_connection_register_scalar_function(conn, function, nullptr) == DUCKDB_V2_ERROR_NONE);
	duckdb_v2_scalar_function_destroy(&function);
}

} // namespace

TEST_CASE("V2 cast: round-trip between a custom type and VARCHAR", "[capi_v2][cast_function]") {
	EnvFixture fx;
	auto integer = MakeType(fx.factory, DUCKDB_V2_LOGICAL_TYPE_ID_INTEGER);
	auto varchar = MakeType(fx.factory, DUCKDB_V2_LOGICAL_TYPE_ID_VARCHAR);
	auto temperature = RegisterTemperatureType(fx, integer);
	RegisterTemperatureCasts(fx.conn, temperature, varchar, -1);
	duckdb_v2_logical_type_destroy(&temperature);
	duckdb_v2_logical_type_destroy(&varchar);
	duckdb_v2_logical_type_destroy(&integer);

	REQUIRE(CastQueryText(fx.conn, "SELECT CAST(CAST(42 AS TEMPERATURE) AS VARCHAR)") == "42C");
	REQUIRE(CastQueryText(fx.conn, "SELECT CAST(CAST(-7 AS TEMPERATURE) AS VARCHAR)") == "-7C");

	// And back the other way, through the base type so the result is readable as text. An explicit CAST runs the
	// CAST function.
	last_cast_kind = CastKind::NONE;
	REQUIRE(CastQueryText(fx.conn, "SELECT CAST(CAST('100C' AS TEMPERATURE) AS INTEGER)::VARCHAR") == "100");
	REQUIRE(last_cast_kind == CastKind::CAST);
	REQUIRE(CastQueryText(fx.conn, "SELECT CAST(CAST('-5C' AS TEMPERATURE) AS INTEGER)::VARCHAR") == "-5");

	// NULLs reach the callback, which propagates them.
	REQUIRE(CastQueryText(fx.conn, "SELECT (CAST(CAST(NULL AS TEMPERATURE) AS VARCHAR) IS NULL)::VARCHAR") == "true");

	// Several rows in one batch, so the callback sees a full vector rather than a constant.
	REQUIRE(CastQueryText(fx.conn, "SELECT string_agg(CAST(CAST(t AS TEMPERATURE) AS VARCHAR), ',' ORDER BY t) "
	                               "FROM (VALUES (1), (2)) v(t)") == "1C,2C");
}

TEST_CASE("V2 cast: the cast function aborts, the try function yields NULL", "[capi_v2][cast_function]") {
	EnvFixture fx;
	auto integer = MakeType(fx.factory, DUCKDB_V2_LOGICAL_TYPE_ID_INTEGER);
	auto varchar = MakeType(fx.factory, DUCKDB_V2_LOGICAL_TYPE_ID_VARCHAR);
	auto temperature = RegisterTemperatureType(fx, integer);
	RegisterTemperatureCasts(fx.conn, temperature, varchar, -1);
	duckdb_v2_logical_type_destroy(&temperature);
	duckdb_v2_logical_type_destroy(&varchar);
	duckdb_v2_logical_type_destroy(&integer);

	// CAST: the callback's error aborts the query, and its code round-trips.
	last_cast_kind = CastKind::NONE;
	REQUIRE(CastQueryError(fx.conn, "SELECT CAST('not-a-temp' AS TEMPERATURE)") == DUCKDB_V2_ERROR_TYPE_CONVERSION);
	REQUIRE(last_cast_kind == CastKind::CAST);

	// TRY_CAST: the try function's error is swallowed and the row it left NULL is kept.
	last_cast_kind = CastKind::NONE;
	REQUIRE(CastQueryText(fx.conn, "SELECT (TRY_CAST('not-a-temp' AS TEMPERATURE) IS NULL)::VARCHAR") == "true");
	REQUIRE(last_cast_kind == CastKind::TRY_CAST);

	// The rows that convert survive next to the ones that do not.
	REQUIRE(CastQueryText(fx.conn, "SELECT string_agg(coalesce(CAST(TRY_CAST(v AS TEMPERATURE) AS INTEGER)::VARCHAR, "
	                               "'null'), ',' ORDER BY v) FROM (VALUES ('1C'), ('x'), ('3C')) t(v)") == "1,3,null");

	// A try cast over valid input still converts.
	REQUIRE(CastQueryText(fx.conn, "SELECT CAST(TRY_CAST('12C' AS TEMPERATURE) AS INTEGER)::VARCHAR") == "12");
}

TEST_CASE("V2 cast: implicit cast cost governs argument conversion", "[capi_v2][cast_function]") {
	// A negative cost -- the default -- keeps the cast out of implicit conversion, so binding a VARCHAR
	// argument to a TEMPERATURE parameter fails. The argument has to come from a column: a string literal is
	// bound loosely and reaches any parameter type regardless of the cast's cost.
	{
		EnvFixture fx;
		auto integer = MakeType(fx.factory, DUCKDB_V2_LOGICAL_TYPE_ID_INTEGER);
		auto varchar = MakeType(fx.factory, DUCKDB_V2_LOGICAL_TYPE_ID_VARCHAR);
		auto temperature = RegisterTemperatureType(fx, integer);
		RegisterTemperatureCasts(fx.conn, temperature, varchar, -1);
		RegisterReading(fx.conn, temperature, integer);
		duckdb_v2_logical_type_destroy(&temperature);
		duckdb_v2_logical_type_destroy(&varchar);
		duckdb_v2_logical_type_destroy(&integer);

		REQUIRE(CastQueryText(fx.conn, "SELECT reading(CAST('30C' AS TEMPERATURE))::VARCHAR") == "30");
		REQUIRE(CastQueryError(fx.conn, "SELECT reading(v) FROM (VALUES ('30C')) t(v)") != DUCKDB_V2_ERROR_NONE);
	}

	// A non-negative cost makes the same cast available to the binder.
	{
		EnvFixture fx;
		auto integer = MakeType(fx.factory, DUCKDB_V2_LOGICAL_TYPE_ID_INTEGER);
		auto varchar = MakeType(fx.factory, DUCKDB_V2_LOGICAL_TYPE_ID_VARCHAR);
		auto temperature = RegisterTemperatureType(fx, integer);
		RegisterTemperatureCasts(fx.conn, temperature, varchar, 0);
		RegisterReading(fx.conn, temperature, integer);
		duckdb_v2_logical_type_destroy(&temperature);
		duckdb_v2_logical_type_destroy(&varchar);
		duckdb_v2_logical_type_destroy(&integer);

		REQUIRE(CastQueryText(fx.conn, "SELECT reading(v)::VARCHAR FROM (VALUES ('30C')) t(v)") == "30");
	}
}

TEST_CASE("V2 cast: registration refusals", "[capi_v2][cast_function]") {
	EnvFixture fx;
	auto integer = MakeType(fx.factory, DUCKDB_V2_LOGICAL_TYPE_ID_INTEGER);
	auto varchar = MakeType(fx.factory, DUCKDB_V2_LOGICAL_TYPE_ID_VARCHAR);
	auto any = MakeType(fx.factory, DUCKDB_V2_LOGICAL_TYPE_ID_ANY);

	// A function without an exec callback.
	{
		auto function = MakeCastFunction(fx.conn, "no_exec", integer, varchar, nullptr);
		auto try_function = MakeCastFunction(fx.conn, "no_exec", integer, varchar, NoopCast);
		REQUIRE(RegisterAndDestroy(fx.conn, function, try_function, -1) == DUCKDB_V2_ERROR_INPUT_INVALID);
	}

	// A function without parameters is not a cast.
	{
		duckdb_v2_scalar_function_handle function = nullptr;
		REQUIRE(duckdb_v2_scalar_function_create(fx.factory, &function, nullptr) == DUCKDB_V2_ERROR_NONE);
		std::string_view name = "no_parameters";
		REQUIRE(duckdb_v2_scalar_function_set_name(function, name.data(), name.size(), nullptr) ==
		        DUCKDB_V2_ERROR_NONE);
		duckdb_v2_function_signature_handle sig = nullptr;
		REQUIRE(duckdb_v2_scalar_function_get_signature(function, &sig, nullptr) == DUCKDB_V2_ERROR_NONE);
		REQUIRE(duckdb_v2_function_signature_set_return_type(sig, varchar, nullptr) == DUCKDB_V2_ERROR_NONE);
		REQUIRE(duckdb_v2_scalar_function_set_exec_callback(function, NoopCast, nullptr) == DUCKDB_V2_ERROR_NONE);
		auto try_function = MakeCastFunction(fx.conn, "no_parameters", integer, varchar, NoopCast);
		REQUIRE(RegisterAndDestroy(fx.conn, function, try_function, -1) == DUCKDB_V2_ERROR_INPUT_INVALID);
	}

	// ANY is a signature wildcard, not a cast endpoint -- on either side.
	{
		auto function = MakeCastFunction(fx.conn, "any_source", any, varchar, NoopCast);
		auto try_function = MakeCastFunction(fx.conn, "any_source", any, varchar, NoopCast);
		REQUIRE(RegisterAndDestroy(fx.conn, function, try_function, -1) == DUCKDB_V2_ERROR_INPUT_INVALID);
	}
	{
		auto function = MakeCastFunction(fx.conn, "any_target", varchar, any, NoopCast);
		auto try_function = MakeCastFunction(fx.conn, "any_target", varchar, any, NoopCast);
		REQUIRE(RegisterAndDestroy(fx.conn, function, try_function, -1) == DUCKDB_V2_ERROR_INPUT_INVALID);
	}

	// The cast and the try cast cannot be one handle.
	{
		auto function = MakeCastFunction(fx.conn, "shared_handle", integer, varchar, NoopCast);
		REQUIRE(duckdb_v2_connection_register_cast(fx.conn, function, function, -1, nullptr) ==
		        DUCKDB_V2_ERROR_INPUT_INVALID);
		duckdb_v2_scalar_function_destroy(&function);
	}

	// The try function has to convert between the same types.
	{
		auto function = MakeCastFunction(fx.conn, "mismatch", integer, varchar, NoopCast);
		auto try_function = MakeCastFunction(fx.conn, "mismatch", varchar, integer, NoopCast);
		REQUIRE(RegisterAndDestroy(fx.conn, function, try_function, -1) == DUCKDB_V2_ERROR_INPUT_INVALID);
	}

	// A well-formed pair registers.
	{
		auto function = MakeCastFunction(fx.conn, "ok", integer, varchar, NoopCast);
		auto try_function = MakeCastFunction(fx.conn, "ok", integer, varchar, NoopCast);
		REQUIRE(RegisterAndDestroy(fx.conn, function, try_function, -1) == DUCKDB_V2_ERROR_NONE);
	}

	duckdb_v2_logical_type_destroy(&integer);
	duckdb_v2_logical_type_destroy(&varchar);
	duckdb_v2_logical_type_destroy(&any);
}

TEST_CASE("V2 cast: null arguments", "[capi_v2][cast_function]") {
	EnvFixture fx;
	auto integer = MakeType(fx.factory, DUCKDB_V2_LOGICAL_TYPE_ID_INTEGER);
	auto varchar = MakeType(fx.factory, DUCKDB_V2_LOGICAL_TYPE_ID_VARCHAR);
	auto function = MakeCastFunction(fx.conn, "cast", integer, varchar, NoopCast);
	auto try_function = MakeCastFunction(fx.conn, "try_cast", integer, varchar, NoopCast);

	REQUIRE(duckdb_v2_connection_register_cast(nullptr, function, try_function, -1, nullptr) ==
	        DUCKDB_V2_ERROR_INPUT_INVALID);
	REQUIRE(duckdb_v2_connection_register_cast(fx.conn, nullptr, try_function, -1, nullptr) ==
	        DUCKDB_V2_ERROR_INPUT_INVALID);
	REQUIRE(duckdb_v2_connection_register_cast(fx.conn, function, nullptr, -1, nullptr) ==
	        DUCKDB_V2_ERROR_INPUT_INVALID);

	duckdb_v2_scalar_function_destroy(&function);
	duckdb_v2_scalar_function_destroy(&try_function);
	duckdb_v2_logical_type_destroy(&integer);
	duckdb_v2_logical_type_destroy(&varchar);
}

namespace {

int64_t bound_casts = 0;
int64_t initialized_threads = 0;
bool bind_saw_context = false;

void DestroyString(void *data) {
	delete static_cast<std::string *>(data);
}

void DestroyCounter(void *data) {
	delete static_cast<int64_t *>(data);
}

// The suffix the exec callback reads: the bind data of the bound cast
void SuffixBind(duckdb_v2_function_bind_info_handle, duckdb_v2_scalar_function_bind_info_handle result,
                duckdb_v2_context_handle context, duckdb_v2_error_info_handle *err) {
	bound_casts++;
	bind_saw_context = context != nullptr;
	duckdb_v2_opaque data = {new std::string(" degrees"), DestroyString, nullptr};
	duckdb_v2_scalar_function_bind_set_bind_data(result, &data, err);
}

void SuffixInit(duckdb_v2_scalar_function_init_info_handle info, duckdb_v2_context_handle,
                duckdb_v2_error_info_handle *err) {
	void *bind_data = nullptr;
	if (duckdb_v2_scalar_function_init_get_bind_data(info, &bind_data, err) != DUCKDB_V2_ERROR_NONE || !bind_data) {
		FailCast(err, DUCKDB_V2_ERROR_RUNTIME_INTERNAL, "init without bind data");
		return;
	}
	initialized_threads++;
	duckdb_v2_opaque data = {new int64_t(0), DestroyCounter, nullptr};
	duckdb_v2_scalar_function_init_set_init_data(info, &data, err);
}

void SuffixExec(duckdb_v2_scalar_function_exec_info_handle info, duckdb_v2_context_handle,
                duckdb_v2_error_info_handle *err) {
	CastArgs args;
	if (!ReadCastArgs(info, args, err)) {
		return;
	}
	void *bind_data = nullptr;
	void *init_data = nullptr;
	if (duckdb_v2_scalar_function_exec_get_bind_data(info, &bind_data, err) != DUCKDB_V2_ERROR_NONE ||
	    duckdb_v2_scalar_function_exec_get_init_data(info, &init_data, err) != DUCKDB_V2_ERROR_NONE) {
		return;
	}
	auto &suffix = *static_cast<std::string *>(bind_data);
	auto &rows = *static_cast<int64_t *>(init_data);
	const auto *in = static_cast<const int32_t *>(args.view.data);
	for (idx_t i = 0; i < args.count; i++) {
		rows++;
		auto formatted = std::to_string(in[SelAt(args.view.sel, i)]) + suffix;
		if (V2VectorAssignString(args.output, i, formatted.data(), formatted.size(), err) != DUCKDB_V2_ERROR_NONE) {
			return;
		}
	}
}

} // namespace

TEST_CASE("V2 cast: bind data, init data and stability of the scalar functions", "[capi_v2][cast_function]") {
	EnvFixture fx;
	auto integer = MakeType(fx.factory, DUCKDB_V2_LOGICAL_TYPE_ID_INTEGER);
	auto varchar = MakeType(fx.factory, DUCKDB_V2_LOGICAL_TYPE_ID_VARCHAR);
	auto temperature = RegisterTemperatureType(fx, integer);

	duckdb_v2_scalar_function_handle functions[2] = {
	    MakeCastFunction(fx.conn, "temperature_to_varchar", temperature, varchar, SuffixExec),
	    MakeCastFunction(fx.conn, "try_temperature_to_varchar", temperature, varchar, SuffixExec)};
	for (auto function : functions) {
		REQUIRE(duckdb_v2_scalar_function_set_bind_callback(function, SuffixBind, nullptr) == DUCKDB_V2_ERROR_NONE);
		REQUIRE(duckdb_v2_scalar_function_set_init_callback(function, SuffixInit, nullptr) == DUCKDB_V2_ERROR_NONE);
		REQUIRE(duckdb_v2_scalar_function_set_property(function, DUCKDB_V2_FUNCTION_PROPERTY_STABILITY,
		                                               DUCKDB_V2_FUNCTION_PROPERTY_STABILITY_CONSISTENT_WITHIN_QUERY,
		                                               nullptr) == DUCKDB_V2_ERROR_NONE);
	}
	REQUIRE(RegisterAndDestroy(fx.conn, functions[0], functions[1], -1) == DUCKDB_V2_ERROR_NONE);

	bound_casts = 0;
	initialized_threads = 0;
	REQUIRE(CastQueryText(fx.conn, "SELECT CAST(CAST(21 AS TEMPERATURE) AS VARCHAR)") == "21 degrees");
	REQUIRE(bound_casts >= 1);
	REQUIRE(bind_saw_context);
	REQUIRE(initialized_threads >= 1);

	// a cast that is consistent within a query only cannot be in an index expression
	REQUIRE(CastQueryError(fx.conn, "CREATE TABLE t (i TEMPERATURE)") == DUCKDB_V2_ERROR_NONE);
	REQUIRE(CastQueryError(fx.conn, "CREATE INDEX idx ON t ((i::VARCHAR))") != DUCKDB_V2_ERROR_NONE);

	duckdb_v2_logical_type_destroy(&temperature);
	duckdb_v2_logical_type_destroy(&varchar);
	duckdb_v2_logical_type_destroy(&integer);
}

TEST_CASE("V2 cast: the implicit cast cost of the binder", "[capi_v2][cast_function]") {
	EnvFixture fx;
	auto integer = MakeType(fx.factory, DUCKDB_V2_LOGICAL_TYPE_ID_INTEGER);
	auto bigint = MakeType(fx.factory, DUCKDB_V2_LOGICAL_TYPE_ID_BIGINT);
	auto varchar = MakeType(fx.factory, DUCKDB_V2_LOGICAL_TYPE_ID_VARCHAR);
	int64_t cost = -2;
	REQUIRE(duckdb_v2_cast_get_implicit_cast_cost(fx.factory, integer, bigint, &cost, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(cost >= 0);
	REQUIRE(duckdb_v2_cast_get_implicit_cast_cost(fx.factory, varchar, integer, &cost, nullptr) ==
	        DUCKDB_V2_ERROR_NONE);
	REQUIRE(cost == -1);
	duckdb_v2_logical_type_destroy(&varchar);
	duckdb_v2_logical_type_destroy(&bigint);
	duckdb_v2_logical_type_destroy(&integer);
}

} // namespace test_capi_v2
