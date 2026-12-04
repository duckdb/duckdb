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
	REQUIRE_NO_FAIL(con.Query("COPY (SELECT range AS i FROM range(500000)) TO '" + file +
	                          "' (FORMAT parquet, ROW_GROUP_SIZE 2048)"));
	REQUIRE_NO_FAIL(con.Query("SET threads=4"));
	REQUIRE_NO_FAIL(con.Query("SET async_threads=2"));
	REQUIRE_NO_FAIL(con.Query("PRAGMA verify_parallelism"));
	const auto read_ahead_depth = GENERATE(1, -1);
	REQUIRE_NO_FAIL(con.Query(StringUtil::Format("SET read_ahead_depth=%d", read_ahead_depth)));
	REQUIRE_NO_FAIL(con.Query("SET memory_limit='128MiB'"));
	REQUIRE_NO_FAIL(con.Query("SET cache_local_files=true"));
	const auto unordered = GENERATE(false, true);
	if (unordered) {
		REQUIRE_NO_FAIL(con.Query("SET preserve_insertion_order=false"));
	}
	REQUIRE_NO_FAIL(con.Query("CALL enable_logging('ReadAheadBudget')"));

	for (idx_t i = 0; i < 5; i++) {
		auto stream = OpenStream(con, "SELECT i FROM '" + file + "'");
		// fetch a single chunk, then abandon the stream mid-scan
		auto chunk = stream->Fetch();
		REQUIRE(chunk);
		stream.reset();
		// cancelling the scan must not hang, and the connection must remain usable
		auto result = con.Query("SELECT sum(i) FROM '" + file + "'");
		REQUIRE_NO_FAIL(*result);
		REQUIRE(CHECK_COLUMN(result, 0, {Value::BIGINT(124999750000)}));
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
