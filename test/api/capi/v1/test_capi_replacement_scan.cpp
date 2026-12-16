#include "capi_tester.hpp"

using namespace duckdb;

struct MyBaseNumber {
	int number;
};

void destroy_base_number(void *data) {
	auto num = (MyBaseNumber *)data;
	delete num;
}

void number_scanner(duckdb_replacement_scan_info info, const char *table_name, void *data) {
	// check if the table name is a number
	long long number;
	try {
		number = std::stoll(table_name);
	} catch (...) {
		// not a number!
		return;
	}
	auto num_data = (MyBaseNumber *)data;
	duckdb_replacement_scan_set_function_name(info, "range");
	auto val = duckdb_create_int64(number + num_data->number);
	duckdb_replacement_scan_add_parameter(info, val);
	duckdb_destroy_value(&val);
}

TEST_CASE("Test replacement scans in C API", "[capi]") {
	CAPITester tester;
	duckdb::unique_ptr<CAPIResult> result;

	// open the database in in-memory mode
	REQUIRE(tester.OpenDatabase(nullptr));

	auto base_number = new MyBaseNumber();
	base_number->number = 3;

	duckdb_add_replacement_scan(tester.database, number_scanner, (void *)base_number, destroy_base_number);

	// 0-4
	result = tester.Query("SELECT * FROM \"2\"");
	REQUIRE(result->row_count() == 5);
	REQUIRE(result->Fetch<int64_t>(0, 0) == 0);
	REQUIRE(result->Fetch<int64_t>(0, 1) == 1);
	REQUIRE(result->Fetch<int64_t>(0, 2) == 2);
	REQUIRE(result->Fetch<int64_t>(0, 3) == 3);
	REQUIRE(result->Fetch<int64_t>(0, 4) == 4);

	base_number->number = 1;
	// 0-2
	result = tester.Query("SELECT * FROM \"2\"");
	REQUIRE(result->row_count() == 3);
	REQUIRE(result->Fetch<int64_t>(0, 0) == 0);
	REQUIRE(result->Fetch<int64_t>(0, 1) == 1);
	REQUIRE(result->Fetch<int64_t>(0, 2) == 2);

	// not a number
	REQUIRE_FAIL(tester.Query("SELECT * FROM nonexistant"));
}

void error_replacement_scan(duckdb_replacement_scan_info info, const char *table_name, void *data) {
	duckdb_replacement_scan_set_error(NULL, NULL);
	duckdb_replacement_scan_set_error(info, NULL);
	duckdb_replacement_scan_set_error(info, "error in replacement scan");
}

TEST_CASE("Test error replacement scan", "[capi]") {
	CAPITester tester;
	duckdb::unique_ptr<CAPIResult> result;

	// open the database in in-memory mode
	REQUIRE(tester.OpenDatabase(nullptr));

	duckdb_add_replacement_scan(tester.database, error_replacement_scan, NULL, NULL);

	// error
	REQUIRE_FAIL(tester.Query("SELECT * FROM nonexistant"));
}

void decline_replacement_scan(duckdb_replacement_scan_info info, const char *table_name, void *data) {
}

TEST_CASE("Test duckdb_replacement_scans() lists a scan added through the C API", "[capi]") {
	CAPITester tester;
	duckdb::unique_ptr<CAPIResult> result;

	REQUIRE(tester.OpenDatabase(nullptr));

	result = tester.Query("SELECT count(*) FROM duckdb_replacement_scans()");
	REQUIRE_NO_FAIL(*result);
	auto before = result->Fetch<int64_t>(0, 0);

	duckdb_add_replacement_scan(tester.database, decline_replacement_scan, NULL, NULL);

	// one scan more, appended after the ones already there
	result = tester.Query("SELECT count(*) FROM duckdb_replacement_scans()");
	REQUIRE_NO_FAIL(*result);
	REQUIRE(result->Fetch<int64_t>(0, 0) == before + 1);

	// registered directly, outside any extension loader, so no name, not internal, no extension
	result = tester.Query("SELECT name, internal, extension_name FROM duckdb_replacement_scans() WHERE position = "
	                      "(SELECT max(position) FROM duckdb_replacement_scans())");
	REQUIRE_NO_FAIL(*result);
	REQUIRE(result->row_count() == 1);
	REQUIRE(result->IsNull(0, 0));
	REQUIRE(result->Fetch<bool>(1, 0) == false);
	REQUIRE(result->IsNull(2, 0));
}
