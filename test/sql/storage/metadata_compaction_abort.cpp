#include "catch.hpp"
#include "duckdb/main/settings.hpp"
#include "duckdb/storage/single_file_block_manager.hpp"
#include "test_helpers.hpp"

using namespace duckdb;

static duckdb::vector<data_t> ReadDatabaseFileBytes(FileSystem &fs, const string &path) {
	auto handle = fs.OpenFile(path, FileFlags::FILE_FLAGS_READ);
	auto size = NumericCast<idx_t>(handle->GetFileSize());
	duckdb::vector<data_t> result(size);
	if (size > 0) {
		handle->Read(result.data(), size, 0);
	}
	return result;
}

TEST_CASE("An aborted compacting checkpoint must leave the referenced metadata blocks intact", "[storage]") {
	for (idx_t block_alloc_size : {idx_t(DEFAULT_BLOCK_ALLOC_SIZE), Storage::MIN_BLOCK_ALLOC_SIZE}) {
		INFO("block size " + to_string(block_alloc_size));
		auto config = GetTestConfig();
		config->options.checkpoint_wal_size = idx_t(-1);
		config->SetOption(CheckpointOnShutdownSetting::SettingIndex, Value::BOOLEAN(false));
		config->SetOptionByName("default_block_size", Value::UBIGINT(block_alloc_size));

		auto &fs = TestLocalFileSystem();
		auto database_path = TestCreatePath("metadata_compaction_abort");
		DeleteDatabase(database_path);

		duckdb::vector<idx_t> metadata_block_ids;
		{
			// build a fragmented file: with compaction off, every checkpoint pins the block its chains are born in
			config->SetOption(MetadataCompactionSetting::SettingIndex, Value::BOOLEAN(false));
			DuckDB db(database_path, config.get());
			Connection con(db);
			REQUIRE_NO_FAIL(con.Query("CREATE TABLE d AS SELECT range i FROM range(500000)"));
			REQUIRE_NO_FAIL(con.Query("DELETE FROM d WHERE i % 1000 = 7"));
			REQUIRE_NO_FAIL(con.Query("CHECKPOINT"));
			for (idx_t i = 0; i < 40; i++) {
				REQUIRE_NO_FAIL(con.Query(StringUtil::Format("CREATE TABLE t%llu AS SELECT %llu::INT AS a", i, i)));
				REQUIRE_NO_FAIL(con.Query("CHECKPOINT"));
			}

			// the metadata blocks the last checkpoint's header references
			auto result = con.Query("SELECT DISTINCT block_id FROM pragma_metadata_info() ORDER BY block_id");
			REQUIRE_FALSE(result->HasError());
			for (idx_t row_idx = 0; row_idx < result->RowCount(); row_idx++) {
				metadata_block_ids.push_back(result->Collection().GetValue(0, row_idx).GetValue<idx_t>());
			}
			// the metadata must be spread over at least two mostly-free blocks, so a checkpoint compacts it
			REQUIRE(metadata_block_ids.size() >= 2);
			auto usage = con.Query("SELECT sum(total_blocks - free_blocks) * 4 <= sum(total_blocks) "
			                       "FROM pragma_metadata_info()");
			REQUIRE_FALSE(usage->HasError());
			REQUIRE(CHECK_COLUMN(usage, 0, {true}));
		}
		auto checkpointed_file = ReadDatabaseFileBytes(fs, database_path);

		{
			// abort the compacting checkpoint between the metadata flush and the header write
			config->SetOption(MetadataCompactionSetting::SettingIndex, Value::BOOLEAN(true));
			DuckDB db(database_path, config.get());
			Connection con(db);
			REQUIRE_NO_FAIL(con.Query("INSERT INTO t0 VALUES (12345)"));
			REQUIRE_NO_FAIL(con.Query("SET debug_checkpoint_abort='after_free_list_write'"));
			auto checkpoint_result = con.Query("CHECKPOINT");
			REQUIRE(checkpoint_result->HasError());
			// the abort must fire inside that window, not anywhere earlier
			REQUIRE_THAT(checkpoint_result->GetError(), Catch::Contains("Checkpoint aborted after free list write"));
		}
		auto aborted_file = ReadDatabaseFileBytes(fs, database_path);

		// every metadata block of the completed checkpoint must be byte-identical
		for (auto block_id : metadata_block_ids) {
			idx_t offset = SingleFileBlockManager::BLOCK_START + block_id * block_alloc_size;
			REQUIRE(offset + block_alloc_size <= checkpointed_file.size());
			REQUIRE(offset + block_alloc_size <= aborted_file.size());
			bool block_unchanged =
			    memcmp(checkpointed_file.data() + offset, aborted_file.data() + offset, block_alloc_size) == 0;
			REQUIRE(block_unchanged);
		}

		{
			// the file recovers: the old checkpoint loads, the WAL replays the insert, and an
			// uninterrupted checkpoint compacts the metadata into a single block
			DuckDB db(database_path, config.get());
			Connection con(db);
			auto result = con.Query("SELECT count(*), sum(i), count(*) FILTER (WHERE i % 1000 = 7) FROM d");
			REQUIRE_FALSE(result->HasError());
			REQUIRE(CHECK_COLUMN(result, 0, {Value::BIGINT(499500)}));
			REQUIRE(CHECK_COLUMN(result, 1, {Value::HUGEINT(124874996500)}));
			REQUIRE(CHECK_COLUMN(result, 2, {Value::BIGINT(0)}));
			result = con.Query("SELECT count(*) FROM t0");
			REQUIRE_FALSE(result->HasError());
			REQUIRE(CHECK_COLUMN(result, 0, {2}));

			REQUIRE_NO_FAIL(con.Query("CHECKPOINT"));
			// the metadata now occupies the minimal number of blocks: one at the default block size
			result = con.Query("SELECT count(DISTINCT block_id), "
			                   "(sum(total_blocks - free_blocks) + max(total_blocks) - 1) // max(total_blocks) "
			                   "FROM pragma_metadata_info()");
			REQUIRE_FALSE(result->HasError());
			auto compacted_blocks = result->Collection().GetValue(0, 0).GetValue<idx_t>();
			auto minimal_blocks = result->Collection().GetValue(1, 0).GetValue<idx_t>();
			REQUIRE(compacted_blocks == minimal_blocks);
			REQUIRE(compacted_blocks < metadata_block_ids.size());
			if (block_alloc_size == DEFAULT_BLOCK_ALLOC_SIZE) {
				REQUIRE(compacted_blocks == 1);
			}
		}

		DeleteDatabase(database_path);
	}
}
