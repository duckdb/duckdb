#include "catch.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/storage/block_manager.hpp"
#include "duckdb/storage/buffer/block_handle.hpp"
#include "duckdb/storage/storage_manager.hpp"
#include "test_helpers.hpp"

#include <atomic>
#include <thread>

using namespace duckdb;

namespace {

BlockManager &GetBlockManager(Connection &con) {
	con.BeginTransaction();
	auto &catalog = Catalog::GetCatalog(*con.context, "");
	auto &block_manager = StorageManager::Get(catalog).GetBlockManager();
	con.Commit();
	return block_manager;
}

} // namespace

// A dying handle's registration check and free-list transition must be atomic: destroying expired
// handles for a block id while another thread re-registers the same id must never drop the live
// handle's registration (or release the id to the free list).
TEST_CASE("Concurrent handle destruction does not drop a newer registration", "[storage]") {
	auto path = TestCreatePath("stale_handle_unregister_race.db");
	DeleteDatabase(path);
	{
		DuckDB db(path);
		Connection con(db);
		REQUIRE_NO_FAIL(con.Query("CREATE TABLE t(i INTEGER)"));
		REQUIRE_NO_FAIL(con.Query("CHECKPOINT"));
		auto &block_manager = GetBlockManager(con);

		const block_id_t test_id = 2000000;
		std::atomic<bool> done {false};
		std::atomic<bool> registration_lost {false};

		// churn thread: repeatedly creates and destroys handles for the id - each destruction
		// runs the expired-registration cleanup that must not touch a newer live handle
		std::thread churn([&]() {
			while (!done) {
				auto handle = block_manager.RegisterBlock(test_id);
				handle.reset();
			}
		});

		for (idx_t i = 0; i < 100000; i++) {
			auto live = block_manager.RegisterBlock(test_id);
			// while 'live' exists, resolving the id must always return the same handle
			auto resolved = block_manager.RegisterBlock(test_id);
			if (resolved.get() != live.get()) {
				registration_lost = true;
				break;
			}
		}
		done = true;
		churn.join();
		REQUIRE(!registration_lost.load());
	}
	DeleteDatabase(path);
}
