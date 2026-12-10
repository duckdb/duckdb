#include "test_capi_v2.hpp"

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

TEST_CASE("V2 error: a reported IO error is rethrown as an IOException", "[capi_v2][error]") {
	duckdb::capiv2::CV2ErrorInfo info;
	info.message = "missing";
	// The type an IOException handler sees, or INVALID if it did not catch the error.
	auto caught_as_io = [&](DUCKDB_V2_ERROR code) {
		info.code = code;
		try {
			info.ThrowAsException();
		} catch (const duckdb::IOException &ex) {
			return duckdb::ErrorData(ex).Type();
		} catch (...) {
		}
		return duckdb::ExceptionType::INVALID;
	};
	REQUIRE(caught_as_io(DUCKDB_V2_ERROR_IO_FILE_NOT_FOUND) == duckdb::ExceptionType::FILE_NOT_FOUND);
	REQUIRE(caught_as_io(DUCKDB_V2_ERROR_IO_GENERAL) == duckdb::ExceptionType::IO);
	REQUIRE(caught_as_io(DUCKDB_V2_ERROR_IO_READ_FAILURE) == duckdb::ExceptionType::IO);
	REQUIRE(caught_as_io(DUCKDB_V2_ERROR_IO_EOF) == duckdb::ExceptionType::IO);
	REQUIRE(caught_as_io(DUCKDB_V2_ERROR_INPUT_INVALID) == duckdb::ExceptionType::INVALID);
}

} // namespace test_capi_v2
