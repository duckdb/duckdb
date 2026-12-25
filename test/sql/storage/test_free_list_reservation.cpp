#include "catch.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/storage/block_manager.hpp"
#include "duckdb/storage/storage_manager.hpp"
#include "test_helpers.hpp"

#include <atomic>
#include <chrono>
#include <thread>

using namespace duckdb;

// blocks taken at the end of the file while a checkpoint writes its header are in that header's free list
TEST_CASE("The free list of a header has room for blocks taken while it is written", "[storage]") {
	auto path = TestCreatePath("free_list_reservation_race.db");
	DeleteDatabase(path);
	DuckDB db(nullptr);
	Connection con(db);
	// the writer takes blocks for as long as a checkpoint runs, so the checkpoints do not wait for the disk
	REQUIRE_NO_FAIL(con.Query("SET fsync_mode='NONE'"));
	// with the smallest blocks a few dozen new blocks outgrow the reservation
	REQUIRE_NO_FAIL(con.Query("ATTACH '" + path + "' AS w (BLOCK_SIZE 16384)"));
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE w.t(i INTEGER)"));
	con.BeginTransaction();
	auto &block_manager = StorageManager::Get(Catalog::GetCatalog(*con.context, "w")).GetBlockManager();
	con.Commit();

	for (idx_t i = 0; i < 50; i++) {
		REQUIRE_NO_FAIL(con.Query("INSERT INTO w.t VALUES (1)"));
		std::atomic<bool> done {false};
		duckdb::vector<block_id_t> blocks;
		std::thread writer([&]() {
			while (!done) {
				for (idx_t b = 0; b < 200; b++) {
					blocks.push_back(block_manager.GetFreeBlockId());
				}
				std::this_thread::sleep_for(std::chrono::microseconds(1));
			}
		});
		auto result = con.Query("CHECKPOINT w");
		done = true;
		writer.join();
		REQUIRE_NO_FAIL(*result);
		// give the blocks back as a rollback does, so the next checkpoint truncates the file
		for (auto &block : blocks) {
			block_manager.MarkBlockAsModified(block);
		}
		REQUIRE_NO_FAIL(con.Query("INSERT INTO w.t VALUES (1)"));
		REQUIRE_NO_FAIL(con.Query("CHECKPOINT w"));
	}
}
