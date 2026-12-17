#include "test_capi_v2.hpp"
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

} // namespace test_capi_v2
