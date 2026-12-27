#include "test_capi_v2.hpp"
#include <cerrno>
#include <stdexcept>
#include "test_exception_matcher.hpp"

// Include the internal header so we can construct internal objects manually for testing
#include "duckdb/main/capi_v2/capi_v2_internal.hpp"

namespace test_capi_v2 {

DUCKDB_V2_ERROR SetErrorInfo(duckdb_v2_error_info_handle *err, DUCKDB_V2_ERROR code, const char *msg) {
	if (err) {
		if (!*err) {
			*err = duckdb::capiv2::Convert(new duckdb::capiv2::CV2ErrorInfo());
		}
		auto &info = *duckdb::capiv2::Convert(*err);
		info.code = code;
		info.message = msg ? msg : "";
		// Directly-set message has no body; clear any from a prior failure.
		info.raw_message.reset();
	}
	return code;
}

TEST_CASE("V2 error: reported errors preserve their error categories", "[capi_v2][error]") {
	duckdb::capiv2::CV2ErrorInfo info;
	info.message = "missing";
	auto require_error = [&](DUCKDB_V2_ERROR code, duckdb::ExceptionType type) {
		info.code = code;
		REQUIRE_THROWS_MATCHES(info.ThrowAsException(), std::exception,
		                       duckdb::ExceptionMatches(type, Catch::Contains("missing")));
	};
	require_error(DUCKDB_V2_ERROR_IO_FILE_NOT_FOUND, duckdb::ExceptionType::FILE_NOT_FOUND);
	require_error(DUCKDB_V2_ERROR_IO_GENERAL, duckdb::ExceptionType::IO);
	require_error(DUCKDB_V2_ERROR_IO_READ_FAILURE, duckdb::ExceptionType::IO);
	require_error(DUCKDB_V2_ERROR_IO_EOF, duckdb::ExceptionType::IO);
	require_error(DUCKDB_V2_ERROR_INPUT_INVALID, duckdb::ExceptionType::INVALID_INPUT);
}

struct RenderedError {
	DUCKDB_V2_ERROR code = DUCKDB_V2_ERROR_NONE;
	duckdb::string text;
	duckdb::optional<duckdb::string> raw;
};

// What the generic catch of RenderCaughtError sees when the typed catch misses
static RenderedError RenderAsGenericException(const std::string &what) {
	RenderedError result;
	try {
		throw std::runtime_error(what);
	} catch (...) {
		duckdb::capiv2::RenderCaughtError(result.code, result.text, result.raw);
	}
	return result;
}

TEST_CASE("V2 error: a DuckDB error that reaches the generic catch keeps its category", "[capi_v2][error]") {
	auto interrupt = RenderAsGenericException(duckdb::InterruptException().what());
	REQUIRE(interrupt.code == DUCKDB_V2_ERROR_RUNTIME_INTERRUPT);
	REQUIRE(interrupt.text == "INTERRUPT Error: Interrupted!");
	REQUIRE(interrupt.raw == "Interrupted!");

	auto missing = RenderAsGenericException(duckdb::IOException({{"errno", std::to_string(ENOENT)}}, "no file").what());
	REQUIRE(missing.code == DUCKDB_V2_ERROR_IO_FILE_NOT_FOUND);

	auto unparsed = RenderAsGenericException("{not json");
	REQUIRE(unparsed.code == DUCKDB_V2_ERROR_API);
	REQUIRE(unparsed.text == "{not json");
	REQUIRE(!unparsed.raw);
}

} // namespace test_capi_v2
