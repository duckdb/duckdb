#include "catch.hpp"
#include "test_helpers.hpp"

#include <cstdlib>

using namespace duckdb;
using namespace std;

TEST_CASE("Test abandoning a streaming result mid-scan with read-ahead", "[api]") {
	if (std::getenv("FORCE_ASYNC_SINK_SOURCE") != nullptr) {
		SKIP_TEST("not supported with forced async sink/source task injection");
		return;
	}
	DuckDB db(nullptr);
	Connection con(db);

	auto file = TestCreatePath("readahead_stream_abandon.parquet");
	REQUIRE_NO_FAIL(con.Query("SET max_streaming_buffer_size='1KB'"));
	REQUIRE_NO_FAIL(con.Query("COPY (SELECT range AS i FROM range(16384)) TO '" + file +
	                          "' (FORMAT parquet, ROW_GROUP_SIZE 2048)"));
	REQUIRE_NO_FAIL(con.Query("SET threads=4"));
	REQUIRE_NO_FAIL(con.Query("SET async_threads=2"));
	REQUIRE_NO_FAIL(con.Query("PRAGMA verify_parallelism"));
	REQUIRE_NO_FAIL(con.Query("SET memory_limit='128MiB'"));
	REQUIRE_NO_FAIL(con.Query("SET cache_local_files=true"));
	REQUIRE_NO_FAIL(con.Query("CALL enable_logging('ReadAheadBudget')"));

	for (int32_t read_ahead_depth : {1, -1}) {
		REQUIRE_NO_FAIL(con.Query(StringUtil::Format("SET read_ahead_depth=%d", read_ahead_depth)));
		for (bool unordered : {false, true}) {
			CAPTURE(read_ahead_depth, unordered);
			REQUIRE_NO_FAIL(
			    con.Query(unordered ? "SET preserve_insertion_order=false" : "SET preserve_insertion_order=true"));
			REQUIRE_NO_FAIL(con.Query("SET enable_external_file_cache=false; SET enable_external_file_cache=true"));
			REQUIRE_NO_FAIL(con.Query("CALL truncate_duckdb_logs()"));

			for (idx_t i = 0; i < 2; i++) {
				auto stream = OpenStream(con, "SELECT i FROM '" + file + "'");
				// fetch a single chunk, then abandon the stream mid-scan
				auto chunk = stream->Fetch();
				REQUIRE(chunk);
				stream.reset();
				// cancelling the scan must not hang, and the connection must remain usable
				auto result = con.Query("SELECT sum(i) FROM '" + file + "'");
				REQUIRE_NO_FAIL(*result);
				REQUIRE(CHECK_COLUMN(result, 0, {Value::BIGINT(134209536)}));
			}
			if (unordered) {
				auto budget = con.Query(read_ahead_depth == -1
				                            ? "SELECT max(pending_bytes) > 0 FROM duckdb_logs_parsed('ReadAheadBudget')"
				                            : "SELECT count(*) > 0 AND bool_and(pending_bytes = 0) "
				                              "FROM duckdb_logs_parsed('ReadAheadBudget')");
				REQUIRE_NO_FAIL(*budget);
				REQUIRE(CHECK_COLUMN(budget, 0, {Value::BOOLEAN(true)}));
			}
		}
	}
}
