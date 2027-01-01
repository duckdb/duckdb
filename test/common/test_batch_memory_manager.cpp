#include "catch.hpp"

#include "duckdb/common/enums/query_result_state.hpp"
#include "duckdb/execution/operator/persistent/batch_memory_manager.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/storage/temporary_memory_manager.hpp"
#include "test_helpers.hpp"

using namespace duckdb; // NOLINT

static constexpr idx_t BATCH_MEMORY_PER_THREAD = 4ULL * 1024ULL * 1024ULL;

TEST_CASE("BatchMemoryManager holds one block until memory is requested", "[storage][batch_memory_manager]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto &context = *con.context;
	auto &temporary_memory_manager = TemporaryMemoryManager::Get(context);
	REQUIRE(temporary_memory_manager.GetActiveStateCount() == 0);

	BatchMemoryManager memory_manager(context, BATCH_MEMORY_PER_THREAD);
	REQUIRE(temporary_memory_manager.GetActiveStateCount() == 1);
	REQUIRE(temporary_memory_manager.GetTotalReservation() == DEFAULT_BLOCK_ALLOC_SIZE);
	REQUIRE(memory_manager.AvailableMemory() == 0);

	REQUIRE(memory_manager.MaxThreads(4) >= 1);
	REQUIRE(temporary_memory_manager.GetActiveStateCount() == 1);
	REQUIRE(memory_manager.AvailableMemory() >= BATCH_MEMORY_PER_THREAD);
	REQUIRE(temporary_memory_manager.GetTotalReservation() == memory_manager.AvailableMemory());

	memory_manager.Release();
	REQUIRE(temporary_memory_manager.GetActiveStateCount() == 0);
	REQUIRE(temporary_memory_manager.GetTotalReservation() == 0);
	REQUIRE(memory_manager.AvailableMemory() == 0);
}

// alternative verify makes OutOfMemory always report true without requesting memory
#ifndef DUCKDB_ALTERNATIVE_VERIFY
TEST_CASE("BatchMemoryManager reserves memory when a sink runs out without scheduling",
          "[storage][batch_memory_manager]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto &context = *con.context;
	auto &temporary_memory_manager = TemporaryMemoryManager::Get(context);

	BatchMemoryManager memory_manager(context, BATCH_MEMORY_PER_THREAD);
	memory_manager.IncreaseUnflushedMemory(1);
	// a batch above the minimum batch index that exceeds the (empty) reservation asks for memory
	REQUIRE(!memory_manager.OutOfMemory(1));
	REQUIRE(temporary_memory_manager.GetActiveStateCount() == 1);
	REQUIRE(memory_manager.AvailableMemory() >= BATCH_MEMORY_PER_THREAD);

	memory_manager.ReduceUnflushedMemory(1);
	memory_manager.FinalCheck();
	memory_manager.Release();
	REQUIRE(temporary_memory_manager.GetActiveStateCount() == 0);
	REQUIRE(temporary_memory_manager.GetTotalReservation() == 0);
}
#endif

TEST_CASE("A sort that runs before a batch sink leaves it memory", "[storage][batch_memory_manager]") {
	DuckDB db(nullptr);
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("SET threads=8"));
	REQUIRE_NO_FAIL(con.Query("SET memory_limit='1GB'"));
	auto &context = *con.context;

	// the sink's global state is created before the sort starts
	BatchMemoryManager memory_manager(context, 8 * BATCH_MEMORY_PER_THREAD);
	// sorts double their request until they're refused and keep what they got until their output is drained
	auto sort_state = TemporaryMemoryManager::Get(context).Register(context);
	do {
		sort_state->SetRemainingSizeAndUpdateReservation(context, sort_state->GetRemainingSize() * 2);
	} while (sort_state->GetReservation() == sort_state->GetRemainingSize());

	REQUIRE(memory_manager.MaxThreads(8) == 8);
}

TEST_CASE("Batch insert in a CTE releases its reservation before the query ends", "[storage][batch_memory_manager]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto &temporary_memory_manager = TemporaryMemoryManager::Get(*con.context);
	// with one thread the planner skips batch insert entirely and this'd pass without testing anything
	REQUIRE_NO_FAIL(con.Query("SET threads=2"));
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE src AS SELECT i, i::VARCHAR AS s FROM range(1000000) t(i)"));
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE dst (i BIGINT, s VARCHAR)"));

	// the CTE runs the batch insert to completion before the main query streams its first chunk
	auto stream = OpenStream(con, "WITH ins AS (INSERT INTO dst FROM src) SELECT * FROM range(100000)");
	auto chunk = stream->Fetch();
	REQUIRE(chunk);
	REQUIRE(temporary_memory_manager.GetActiveStateCount() == 0);
	REQUIRE(temporary_memory_manager.GetTotalReservation() == 0);
	while (stream->Fetch()) {
	}

	auto result = con.Query("SELECT count(*) FROM dst");
	REQUIRE(CHECK_COLUMN(result, 0, {1000000}));
}

struct ReservationTrace {
	idx_t first_reservation = 0;
	idx_t max_reservation = 0;
	idx_t last_reservation = 0;
};

// Steps the query on this thread and reads the reservation between tasks. With as many external threads as threads
// the scheduler starts no workers, so every task runs inside ExecuteTask(). The last read comes after every sink's
// finalize but before the query ends, so it's the reservation a later sink in the same query would see.
static ReservationTrace TraceReservation(Connection &con, const string &query) {
	auto &temporary_memory_manager = TemporaryMemoryManager::Get(*con.context);
	auto result = con.Submit(query);
	REQUIRE(!result->HasError());
	ReservationTrace trace;
	while (true) {
		auto state = result->ExecuteTask();
		if (IsTerminal(state)) {
			REQUIRE(state == QueryResultState::FINISHED);
			return trace;
		}
		if (state == QueryResultState::READY) {
			result->Materialize();
		} else if (state == QueryResultState::BLOCKED || state == QueryResultState::NO_TASKS_AVAILABLE) {
			result->WaitForTask();
		}
		trace.last_reservation = temporary_memory_manager.GetTotalReservation();
		trace.max_reservation = MaxValue(trace.max_reservation, trace.last_reservation);
		if (trace.first_reservation == 0) {
			trace.first_reservation = trace.last_reservation;
		}
	}
}

TEST_CASE("Batch sinks release their reservation before the query ends", "[storage][batch_memory_manager]") {
	DuckDB db(nullptr);
	Connection con(db);
	// two threads so we plan the batch operators, both external so the steps are deterministic
	REQUIRE_NO_FAIL(con.Query("SET threads=2"));
	REQUIRE_NO_FAIL(con.Query("SET external_threads=2"));
	// src is bigger than a row group so its insert takes the merging finalize, small isn't so it doesn't
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE src AS SELECT i, i::VARCHAR AS s FROM range(150000) t(i)"));
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE small AS SELECT i, i::VARCHAR AS s FROM range(1000) t(i)"));
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE dst (i BIGINT, s VARCHAR)"));

	auto copy = TraceReservation(con, "COPY src TO '" + TestCreatePath("batch_release.parquet") + "' (FORMAT parquet)");
	REQUIRE(copy.max_reservation > DEFAULT_BLOCK_ALLOC_SIZE);
	REQUIRE(copy.last_reservation == 0);

	auto large_insert = TraceReservation(con, "INSERT INTO dst FROM src");
	REQUIRE(large_insert.max_reservation > DEFAULT_BLOCK_ALLOC_SIZE);
	REQUIRE(large_insert.last_reservation == 0);

	auto small_insert = TraceReservation(con, "INSERT INTO dst FROM small");
	REQUIRE(small_insert.max_reservation > DEFAULT_BLOCK_ALLOC_SIZE);
	REQUIRE(small_insert.last_reservation == 0);
}

TEST_CASE("Batch sinks reserve memory for a thread before a sort starts", "[storage][batch_memory_manager]") {
	DuckDB db(nullptr);
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("SET threads=2"));
	REQUIRE_NO_FAIL(con.Query("SET external_threads=2"));
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE src AS SELECT i, i::VARCHAR AS s FROM range(150000) t(i)"));
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE dst (i BIGINT, s VARCHAR)"));

	const string sort = "FROM src ORDER BY s";
	// the copy's own pipeline starts at the CTE scan, so the sort is on another branch of the plan
	const string cte = "WITH t AS MATERIALIZED (" + sort + ") FROM t";
	for (auto &query : {sort, cte}) {
		INFO(query);
		auto copy = TraceReservation(con, "COPY (" + query + ") TO '" + TestCreatePath("batch_sorted.parquet") +
		                                      "' (FORMAT parquet)");
		REQUIRE(copy.first_reservation == 2 * BATCH_MEMORY_PER_THREAD);
	}
	auto insert = TraceReservation(con, "INSERT INTO dst " + sort);
	REQUIRE(insert.first_reservation == 2 * BATCH_MEMORY_PER_THREAD);
}

TEST_CASE("Batch copy reserves memory when its pipeline can't run in parallel", "[storage][batch_memory_manager]") {
	DuckDB db(nullptr);
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("SET threads=2"));
	REQUIRE_NO_FAIL(con.Query("SET external_threads=2"));
	// the scan's read-ahead and the async file writer reserve memory too, and that'd hide a copy that reserved none
	REQUIRE_NO_FAIL(con.Query("SET async_threads=0"));
	// batch copy needs a table scan, range() gets a plain copy
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE src AS SELECT i, i::VARCHAR AS s FROM range(150000) t(i)"));
	REQUIRE_NO_FAIL(con.Query("CREATE SEQUENCE seq"));

	// nextval() keeps the pipeline on one thread, but the copy still needs memory to prepare batches in parallel
	const string serial_query = "SELECT nextval('seq') AS ordinal, i, s FROM src";
	// the CTE pushes its chunks straight into the copy, so the copy's own pipeline is never scheduled
	const string cte_query = "WITH t AS MATERIALIZED (" + serial_query + ") SELECT * FROM t";
	for (auto &query : {serial_query, cte_query}) {
		INFO(query);
		auto copy = TraceReservation(con, "COPY (" + query + ") TO '" + TestCreatePath("batch_serial.parquet") +
		                                      "' (FORMAT parquet)");
		REQUIRE(copy.max_reservation > DEFAULT_BLOCK_ALLOC_SIZE);
		REQUIRE(copy.last_reservation == 0);
	}
}
