#include "catch.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/duck_table_entry.hpp"
#include "duckdb/common/types/data_chunk.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/parser/qualified_name.hpp"
#include "duckdb/storage/data_table.hpp"
#include "duckdb/storage/table/scan_state.hpp"
#include "duckdb/transaction/duck_transaction.hpp"
#include "test_helpers.hpp"

#include <atomic>
#include <string>
#ifndef DUCKDB_NO_THREADS
#include <thread>
#endif
#include <vector>

using namespace duckdb; // NOLINT

namespace {

idx_t ScanAllRowsThroughStorage(Connection &con, DataTable &table, const vector<StorageIndex> &column_ids) {
	auto &context = *con.context;
	auto &transaction = DuckTransaction::Get(context, table.GetAttached());
	TableScanState scan_state;
	table.InitializeScan(context, transaction, scan_state, column_ids);

	DataChunk chunk;
	chunk.Initialize(Allocator::Get(context), table.GetTypes());

	idx_t total_rows = 0;
	while (true) {
		chunk.Reset();
		table.Scan(transaction, chunk, scan_state);
		if (chunk.size() == 0) {
			break;
		}
		total_rows += chunk.size();
	}
	return total_rows;
}

} // namespace

TEST_CASE("MVCC snapshot scan over deleted/partial LIST/MAP/ARRAY tail while writer crosses segment boundary",
          "[api]") {
	DuckDB db(nullptr);
	Connection reader(db);
	Connection writer(db);

	REQUIRE_NO_FAIL(
	    writer.Query("CREATE TABLE t (ts BIGINT NOT NULL, m MAP(VARCHAR, VARCHAR) NOT NULL, a INT[2] NOT NULL)"));
	// Fill seg0 to 250 of 255 rows (default initial_column_segment_size = 2048 -> 255 uint64_t offsets).
	REQUIRE_NO_FAIL(
	    writer.Query("INSERT INTO t SELECT i, '{}'::MAP(VARCHAR, VARCHAR), '[1, 2]'::INT[2] FROM range(250) r(i)"));
	REQUIRE_NO_FAIL(writer.Query("DELETE FROM t WHERE ts != 42"));

	SECTION("reader snapshot with single surviving row while writer crosses seg0->seg1 and rolls back") {
		reader.BeginTransaction();
		// Capture reader snapshot before writer crosses the 255-row transient segment boundary.
		auto pre = reader.Query("SELECT count(*) FROM t");
		REQUIRE(CHECK_COLUMN(pre, 0, {1}));

		// Writer commits 25 rows (crossing 255 into seg1) and then inserts + rolls back another 300 rows.
		REQUIRE_NO_FAIL(writer.Query(
		    "INSERT INTO t SELECT i + 1000, '{}'::MAP(VARCHAR, VARCHAR), '[3, 4]'::INT[2] FROM range(25) r(i)"));
		writer.BeginTransaction();
		REQUIRE_NO_FAIL(writer.Query(
		    "INSERT INTO t SELECT i + 2000, '{}'::MAP(VARCHAR, VARCHAR), '[5, 6]'::INT[2] FROM range(300) r(i)"));
		writer.Rollback();

		// Exercises Select, Filter, RowIdColumnData::Filter/Select, and FilteredScan Skip on the partial tail.
		auto res_all = reader.Query("SELECT ts, a FROM t ORDER BY ts DESC");
		REQUIRE(CHECK_COLUMN(res_all, 0, {42}));

		auto res_rowid = reader.Query("SELECT rowid, ts FROM t WHERE ts >= 0");
		REQUIRE(CHECK_COLUMN(res_rowid, 0, {42}));
		REQUIRE(CHECK_COLUMN(res_rowid, 1, {42}));

		auto res_empty = reader.Query("SELECT ts, m, a FROM t WHERE ts > 500");
		REQUIRE(CHECK_COLUMN(res_empty, 0, {}));

		reader.Commit();
	}

	SECTION("reader snapshot with all rows deleted while writer crosses seg0->seg1") {
		REQUIRE_NO_FAIL(writer.Query("DELETE FROM t"));

		reader.BeginTransaction();
		auto &entry =
		    Catalog::GetEntry<TableCatalogEntry>(*reader.context, QualifiedName(INVALID_CATALOG, DEFAULT_SCHEMA, "t"));
		auto &storage = entry.Cast<DuckTableEntry>().GetStorage();
		vector<StorageIndex> col_ids = {StorageIndex(0), StorageIndex(1), StorageIndex(2)};

		// Writer appends 25 rows crossing 250 -> 255 -> 275 while reader holds the 250-deleted-row snapshot.
		REQUIRE_NO_FAIL(writer.Query(
		    "INSERT INTO t SELECT i + 1000, '{}'::MAP(VARCHAR, VARCHAR), '[3, 4]'::INT[2] FROM range(25) r(i)"));

		idx_t scanned = 1;
		REQUIRE_NOTHROW(scanned = ScanAllRowsThroughStorage(reader, storage, col_ids));
		REQUIRE(scanned == 0);

		auto res = reader.Query("SELECT * FROM t ORDER BY ts DESC");
		REQUIRE(CHECK_COLUMN(res, 0, {}));

		reader.Commit();
	}
}

#ifndef DUCKDB_NO_THREADS
TEST_CASE("Concurrent scans of deleted LIST/MAP segments while appending across segment boundaries", "[api]") {
	DuckDB db(nullptr);
	Connection setup_con(db);

	constexpr int ROUNDS = 80;
	constexpr int NUM_READERS = 4;

	for (int round = 0; round < ROUNDS; round++) {
		REQUIRE_NO_FAIL(setup_con.Query("DROP TABLE IF EXISTS t"));
		REQUIRE_NO_FAIL(setup_con.Query("CREATE TABLE t (ts BIGINT NOT NULL, m MAP(VARCHAR, VARCHAR) NOT NULL)"));
		// Fill seg0 to 250 of 255 rows (all deleted) so the next 25-row insert crosses seg0 -> seg1.
		REQUIRE_NO_FAIL(setup_con.Query("INSERT INTO t SELECT i, '{}'::MAP(VARCHAR, VARCHAR) FROM range(250) r(i)"));
		REQUIRE_NO_FAIL(setup_con.Query("DELETE FROM t"));

		DataTable *data_table = nullptr;
		{
			setup_con.BeginTransaction();
			auto &entry = Catalog::GetEntry<TableCatalogEntry>(*setup_con.context,
			                                                   QualifiedName(INVALID_CATALOG, DEFAULT_SCHEMA, "t"));
			data_table = &entry.Cast<DuckTableEntry>().GetStorage();
			setup_con.Commit();
		}

		Connection writer_con(db);
		auto prep_ins = writer_con.Prepare("INSERT INTO t SELECT i, '{}'::MAP(VARCHAR, VARCHAR) FROM range(25) r(i)");
		REQUIRE(!prep_ins->HasError());

		std::atomic<bool> stop {false};
		std::atomic<bool> failed {false};
		std::atomic<uint64_t> reads {0};
		std::atomic<int> ready_readers {0};
		std::string error_msg;

		std::vector<std::thread> readers;
		for (int r = 0; r < NUM_READERS; r++) {
			readers.emplace_back([&]() {
				Connection con(db);
				vector<StorageIndex> col_ids = {StorageIndex(0), StorageIndex(1)};
				con.BeginTransaction();
				ready_readers.fetch_add(1, std::memory_order_release);
				while (!stop.load(std::memory_order_relaxed) && !failed.load(std::memory_order_relaxed)) {
					try {
						auto count = ScanAllRowsThroughStorage(con, *data_table, col_ids);
						if (count != 0) {
							if (!failed.exchange(true)) {
								error_msg = "Expected 0 visible rows in reader snapshot, got " + std::to_string(count);
							}
							break;
						}
						reads.fetch_add(1, std::memory_order_relaxed);
					} catch (std::exception &ex) {
						if (!failed.exchange(true)) {
							error_msg = ex.what();
						}
						break;
					}
				}
				con.Commit();
			});
		}

		while (!failed.load(std::memory_order_acquire) &&
		       (ready_readers.load(std::memory_order_acquire) < NUM_READERS ||
		        reads.load(std::memory_order_relaxed) < 50)) {
			std::this_thread::yield();
		}

		if (!failed.load(std::memory_order_acquire)) {
			auto ins = prep_ins->Execute();
			if (ins->HasError()) {
				if (!failed.exchange(true)) {
					error_msg = ins->GetError();
				}
			}
		}

		stop.store(true);
		for (auto &t : readers) {
			t.join();
		}

		INFO("Round " << round << " error: " << error_msg);
		REQUIRE(!failed.load());
	}
}

TEST_CASE("Concurrent ListColumnData::Skip child_column NextInternal across transient segment growth", "[api]") {
	DuckDB db(nullptr);
	Connection setup_con(db);
	REQUIRE_NO_FAIL(setup_con.Query("SET initial_column_segment_size = 64"));

	constexpr int ROUNDS = 40;
	constexpr int NUM_READERS = 4;

	for (int round = 0; round < ROUNDS; round++) {
		REQUIRE_NO_FAIL(setup_con.Query("DROP TABLE IF EXISTS t_child"));
		REQUIRE_NO_FAIL(setup_con.Query("CREATE TABLE t_child (id BIGINT NOT NULL, l INT[] NOT NULL)"));
		// Vector 0 (2048 rows, all deleted) has 15 child INTs (1 shy of a 16-element 64B INT segment);
		// Vector 1 (1 row, visible) has an empty list so child_column->Skip(15) lands right at child_seg0.count.
		REQUIRE_NO_FAIL(setup_con.Query(
		    "INSERT INTO t_child SELECT i, CASE WHEN i < 15 THEN '[1]'::INT[] ELSE '[]'::INT[] END FROM range(2049) "
		    "r(i)"));
		REQUIRE_NO_FAIL(setup_con.Query("DELETE FROM t_child WHERE id < 2048"));

		DataTable *data_table = nullptr;
		{
			setup_con.BeginTransaction();
			auto &entry = Catalog::GetEntry<TableCatalogEntry>(
			    *setup_con.context, QualifiedName(INVALID_CATALOG, DEFAULT_SCHEMA, "t_child"));
			data_table = &entry.Cast<DuckTableEntry>().GetStorage();
			setup_con.Commit();
		}

		Connection writer_con(db);
		auto prep_ins =
		    writer_con.Prepare("INSERT INTO t_child SELECT i + 3000, '[1, 2, 3]'::INT[] FROM range(10) r(i)");
		REQUIRE(!prep_ins->HasError());

		std::atomic<bool> stop {false};
		std::atomic<bool> failed {false};
		std::atomic<uint64_t> reads {0};
		std::atomic<int> ready_readers {0};
		std::string error_msg;

		std::vector<std::thread> readers;
		for (int r = 0; r < NUM_READERS; r++) {
			readers.emplace_back([&]() {
				Connection con(db);
				vector<StorageIndex> col_ids = {StorageIndex(0), StorageIndex(1)};
				con.BeginTransaction();
				ready_readers.fetch_add(1, std::memory_order_release);
				while (!stop.load(std::memory_order_relaxed) && !failed.load(std::memory_order_relaxed)) {
					try {
						auto count = ScanAllRowsThroughStorage(con, *data_table, col_ids);
						if (count != 1) {
							if (!failed.exchange(true)) {
								error_msg = "Expected 1 visible row in reader snapshot, got " + std::to_string(count);
							}
							break;
						}
						reads.fetch_add(1, std::memory_order_relaxed);
					} catch (std::exception &ex) {
						if (!failed.exchange(true)) {
							error_msg = ex.what();
						}
						break;
					}
				}
				con.Commit();
			});
		}

		while (!failed.load(std::memory_order_acquire) &&
		       (ready_readers.load(std::memory_order_acquire) < NUM_READERS ||
		        reads.load(std::memory_order_relaxed) < 20)) {
			std::this_thread::yield();
		}

		if (!failed.load(std::memory_order_acquire)) {
			auto ins = prep_ins->Execute();
			if (ins->HasError()) {
				if (!failed.exchange(true)) {
					error_msg = ins->GetError();
				}
			}
		}

		stop.store(true);
		for (auto &t : readers) {
			t.join();
		}

		INFO("Round " << round << " error: " << error_msg);
		REQUIRE(!failed.load());
	}
}
#endif
