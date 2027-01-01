#include "catch.hpp"
#include "test_helpers.hpp"

#include "duckdb/main/query_result_stream.hpp"

using namespace duckdb;

static int64_t HashTableMemory(Connection &con) {
	auto result =
	    con.Query("SELECT COALESCE(SUM(memory_usage_bytes), 0)::BIGINT FROM duckdb_memory() WHERE tag = 'HASH_TABLE'");
	REQUIRE_NO_FAIL(*result);
	return result->Collection().GetValue(0, 0).GetValue<int64_t>();
}

TEST_CASE("A finished hash join releases its hash table while the query still runs", "[hash_join]") {
	DuckDB db(nullptr);
	Connection con(db);
	Connection monitor(db);
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE a AS SELECT range * 2 AS k, range AS v FROM range(200000)"));
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE b AS SELECT range * 3 AS k, range AS w FROM range(100000)"));

	// INNER joins free their table in GetData, the others after scanning it
	for (auto query : {"SELECT a.v, b.w FROM a INNER JOIN b ON a.k = b.k ORDER BY b.w, a.v",
	                   "SELECT a.v, b.w FROM a RIGHT JOIN b ON a.k = b.k ORDER BY b.w, a.v",
	                   "SELECT a.v, b.w FROM a FULL OUTER JOIN b ON a.k = b.k ORDER BY b.w, a.v",
	                   "SELECT b.w FROM b SEMI JOIN a ON a.k = b.k ORDER BY b.w",
	                   "SELECT b.w FROM b ANTI JOIN a ON a.k = b.k ORDER BY b.w"}) {
		INFO(query);
		// The ORDER BY consumes the whole join output before it returns its first row
		auto stream = OpenStream(con, query);
		auto chunk = stream->Fetch();
		REQUIRE(chunk);
		REQUIRE(HashTableMemory(monitor) == 0);
	}
}

TEST_CASE("Rows emitted from a scanned hash join's dictionary outlive the scan", "[hash_join]") {
	DuckDB db(nullptr);
	Connection con(db);
	// release freed blocks to the system allocator, so sanitizers see reads of freed memory
	REQUIRE_NO_FAIL(con.Query("SET enable_block_allocator = false"));
	REQUIRE_NO_FAIL(con.Query("SET threads = 1"));
	// keep the plan as written: the RIGHT join scan feeds the probe of the join with c
	REQUIRE_NO_FAIL(con.Query("SET disabled_optimizers = 'join_order,build_side_probe_side,join_filter_pushdown'"));
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE a AS SELECT range * 7 AS k FROM range(200000)"));
	// a small build with long strings, so the hash join emits its rows from a dictionary
	REQUIRE_NO_FAIL(
	    con.Query("CREATE TABLE b AS SELECT range AS k, range % 100 AS k2, repeat('x', 20000) || range::VARCHAR "
	              "AS payload FROM range(1000)"));
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE c AS SELECT range AS k2 FROM range(3)"));

	// the probe caches its few output rows and flushes them after the scan has finished
	auto result = con.Query("SELECT count(*), sum(length(s.payload)), min(ltrim(s.payload, 'x')), "
	                        "max(ltrim(s.payload, 'x')) "
	                        "FROM (SELECT b.k2, b.payload FROM a RIGHT JOIN b ON a.k = b.k) s "
	                        "JOIN c ON s.k2 = c.k2");
	REQUIRE(CHECK_COLUMN(result, 0, {30}));
	REQUIRE(CHECK_COLUMN(result, 1, {600084}));
	REQUIRE(CHECK_COLUMN(result, 2, {"0"}));
	REQUIRE(CHECK_COLUMN(result, 3, {"902"}));

	// the table with the dictionary, and its reservation, are kept until the query ends
	Connection monitor(db);
	REQUIRE_NO_FAIL(con.Query("CALL enable_logging('PhysicalOperator')"));
	auto stream = OpenStream(con, "SELECT s.payload FROM (SELECT b.k2, b.payload FROM a RIGHT JOIN b ON a.k = b.k) s "
	                              "JOIN c ON s.k2 = c.k2 ORDER BY 1");
	auto chunk = stream->Fetch();
	REQUIRE(chunk);
	REQUIRE(HashTableMemory(monitor) > 0);
	stream.reset();
	REQUIRE_NO_FAIL(con.Query("CALL disable_logging()"));
	result = con.Query("SELECT max(info['build_size']::BIGINT) FILTER (WHERE event = 'Finalize'), "
	                   "max(info['reservation']::BIGINT) FILTER (WHERE event = 'Done') "
	                   "FROM duckdb_logs_parsed('PhysicalOperator') "
	                   "WHERE class = 'PhysicalHashJoin' AND parameters['Join Type'] = 'RIGHT'");
	REQUIRE_NO_FAIL(*result);
	auto build_size = result->Collection().GetValue(0, 0);
	auto reservation = result->Collection().GetValue(1, 0);
	INFO("build size " << build_size.ToString() << ", reservation at the end " << reservation.ToString());
	REQUIRE(build_size.GetValue<int64_t>() > 16777216);
	REQUIRE(reservation.GetValue<int64_t>() >= build_size.GetValue<int64_t>());
}
