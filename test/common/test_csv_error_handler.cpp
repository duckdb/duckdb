#include "catch.hpp"
#include "duckdb/execution/operator/csv_scanner/csv_error.hpp"
#include "test_exception_matcher.hpp"

using namespace duckdb; // NOLINT

TEST_CASE("The CSV error handler raises the earliest stored error with its own exception class", "[csv]") {
	CSVErrorHandler handler;
	// three scan ranges of ten lines each
	const LinesPerBoundary second_range(1, 5);
	const LinesPerBoundary third_range(2, 0);

	SECTION("a cast error behind which another range stored its error first") {
		handler.Error(CSVError("a row with too many columns", TOO_MANY_COLUMNS, third_range));
		handler.Error(CSVError("a value that does not convert", CAST_ERROR, second_range));
		// the lines of the ranges before the errors are not known yet
		REQUIRE_NOTHROW(handler.ErrorIfNeeded());
		handler.Insert(0, 10);
		handler.Insert(1, 10);
		REQUIRE_THROWS_MATCHES(
		    handler.ErrorIfNeeded(), std::exception,
		    ExceptionMatches(ExceptionType::CONVERSION, Catch::Contains("CSV Error on Line: 16") &&
		                                                    Catch::Contains("a value that does not convert")));
	}
	SECTION("a row with too many columns behind which another range stored its error first") {
		handler.Error(CSVError("a value that does not convert", CAST_ERROR, third_range));
		handler.Error(CSVError("a row with too many columns", TOO_MANY_COLUMNS, second_range));
		handler.Insert(0, 10);
		handler.Insert(1, 10);
		REQUIRE_THROWS_MATCHES(
		    handler.ErrorIfAny(), std::exception,
		    ExceptionMatches(ExceptionType::INVALID_INPUT, Catch::Contains("CSV Error on Line: 16") &&
		                                                       Catch::Contains("a row with too many columns")));
	}
	SECTION("an error that can be raised at once while an earlier one is stored") {
		handler.Error(CSVError("a value that does not convert", CAST_ERROR, second_range));
		handler.Insert(0, 10);
		handler.Insert(1, 10);
		REQUIRE_THROWS_MATCHES(
		    handler.Error(CSVError("a row with too many columns", TOO_MANY_COLUMNS, third_range)), std::exception,
		    ExceptionMatches(ExceptionType::CONVERSION, Catch::Contains("CSV Error on Line: 16") &&
		                                                    Catch::Contains("a value that does not convert")));
	}
}
