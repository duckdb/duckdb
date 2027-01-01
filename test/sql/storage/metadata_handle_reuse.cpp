#include "catch.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/common/helper.hpp"
#include "duckdb/common/numeric_utils.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/settings.hpp"
#include "duckdb/storage/block_manager.hpp"
#include "duckdb/storage/metadata/metadata_manager.hpp"
#include "duckdb/storage/metadata/metadata_reader.hpp"
#include "duckdb/storage/metadata/metadata_writer.hpp"
#include "duckdb/storage/storage_manager.hpp"
#include "test_helpers.hpp"

using namespace duckdb;

TEST_CASE("MetadataManager::TryReuseHandle and MetadataReader handle reuse", "[storage]") {
	auto config = GetTestConfig();
	config->options.checkpoint_wal_size = idx_t(-1);
	config->SetOption(CheckpointOnShutdownSetting::SettingIndex, Value::BOOLEAN(false));

	auto database_path = TestCreatePath("metadata_handle_reuse.db");
	DeleteDatabase(database_path);
	{
		DuckDB db(database_path, config.get());
		Connection con(db);
		con.BeginTransaction();

		auto &catalog = Catalog::GetCatalog(*con.context, "");
		auto &metadata_manager = StorageManager::Get(catalog).GetBlockManager().GetMetadataManager();
		const auto block_size = metadata_manager.GetMetadataBlockSize();
		const auto sub_block_payload = block_size - sizeof(idx_t);

		// write a chain spanning more than one physical block (64 sub-blocks per physical block)
		duckdb::vector<MetaBlockPointer> written_pointers;
		MetadataWriter writer(metadata_manager, &written_pointers);
		auto start_ptr = writer.GetMetaBlockPointer();

		const idx_t total_size = (MetadataManager::METADATA_BLOCK_COUNT + 5) * sub_block_payload - 17;
		duckdb::vector<data_t> payload(total_size);
		for (idx_t i = 0; i < total_size; i++) {
			payload[i] = UnsafeNumericCast<data_t>((i * 31 + 7) & 0xFF);
		}
		writer.WriteData(payload.data(), payload.size());
		auto end_ptr = writer.GetMetaBlockPointer();
		writer.Flush();

		REQUIRE(written_pointers.size() == MetadataManager::METADATA_BLOCK_COUNT + 5);

		// locate a same-physical-block pair and a different-physical-block pointer
		MetaBlockPointer same_a;
		MetaBlockPointer same_b;
		MetaBlockPointer diff_block;
		idx_t same_block_transitions = 0;
		idx_t cross_block_transitions = 0;
		for (idx_t i = 1; i < written_pointers.size(); i++) {
			if (written_pointers[i].GetBlockId() == written_pointers[i - 1].GetBlockId()) {
				same_block_transitions++;
				if (!same_a.IsValid()) {
					same_a = written_pointers[i - 1];
					same_b = written_pointers[i];
				}
			} else {
				cross_block_transitions++;
				if (!diff_block.IsValid() && same_a.IsValid() &&
				    written_pointers[i].GetBlockId() != same_a.GetBlockId()) {
					diff_block = written_pointers[i];
				}
			}
		}
		REQUIRE(same_block_transitions > 0);
		REQUIRE(cross_block_transitions > 0);
		REQUIRE(same_a.IsValid());
		REQUIRE(same_b.IsValid());
		REQUIRE(diff_block.IsValid());

		// direct TryReuseHandle checks
		{
			MetadataHandle empty_handle;
			REQUIRE_FALSE(metadata_manager.TryReuseHandle(empty_handle, same_a));
			REQUIRE_FALSE(empty_handle.handle.IsValid());

			auto handle = metadata_manager.Pin(metadata_manager.FromDiskPointer(same_a));
			auto orig_block = handle.handle.GetBlockHandle();
			const_data_ptr_t orig_ptr = handle.handle.Ptr();

			// same physical block: reuses BufferHandle in-place and updates sub-block index
			REQUIRE(metadata_manager.TryReuseHandle(handle, same_b));
			REQUIRE(idx_t(handle.pointer.block_index) == UnsafeNumericCast<idx_t>(same_b.GetBlockId()));
			REQUIRE(idx_t(handle.pointer.index) == idx_t(same_b.GetBlockIndex()));
			REQUIRE(handle.handle.GetBlockHandle() == orig_block);
			REQUIRE(handle.handle.Ptr() == orig_ptr);

			// different physical block: returns false without mutating handle
			REQUIRE_FALSE(metadata_manager.TryReuseHandle(handle, diff_block));
			REQUIRE(idx_t(handle.pointer.block_index) == UnsafeNumericCast<idx_t>(same_b.GetBlockId()));
			REQUIRE(idx_t(handle.pointer.index) == idx_t(same_b.GetBlockIndex()));
			REQUIRE(handle.handle.GetBlockHandle() == orig_block);

			// same physical block with out-of-range sub-block index: throws IOException without mutating handle
			idx_t bad_block_ptr = idx_t(same_a.GetBlockId()) | (idx_t(MetadataManager::METADATA_BLOCK_COUNT) << 56ULL);
			MetaBlockPointer bad_index_ptr(bad_block_ptr, 0);
			REQUIRE_THROWS_WITH(metadata_manager.TryReuseHandle(handle, bad_index_ptr),
			                    Catch::Contains("Metadata block index"));
			REQUIRE(idx_t(handle.pointer.index) == idx_t(same_b.GetBlockIndex()));
			REQUIRE(handle.handle.GetBlockHandle() == orig_block);
		}

		// end-to-end MetadataReader verification across same-block and cross-block transitions
		{
			duckdb::vector<MetaBlockPointer> read_pointers;
			MetadataReader reader(metadata_manager, start_ptr, &read_pointers);
			duckdb::vector<data_t> read_back(total_size);
			idx_t read_pos = 0;
			const idx_t step = 333;
			while (read_pos < total_size) {
				auto to_read = MinValue<idx_t>(step, total_size - read_pos);
				reader.ReadData(read_back.data() + read_pos, to_read);
				read_pos += to_read;
			}
			REQUIRE(read_back == payload);
			REQUIRE(reader.GetMetaBlockPointer() == end_ptr);
			REQUIRE(read_pointers.size() == written_pointers.size());
			for (idx_t i = 0; i < written_pointers.size(); i++) {
				REQUIRE(read_pointers[i].block_pointer == written_pointers[i].block_pointer);
			}
		}

		// corrupt same-block next pointer with index >= METADATA_BLOCK_COUNT is rejected by MetadataReader
		{
			MetadataWriter corrupt_writer(metadata_manager);
			auto corrupt_start = corrupt_writer.GetMetaBlockPointer();
			duckdb::vector<data_t> one_block(sub_block_payload, 0xAB);
			corrupt_writer.WriteData(one_block.data(), one_block.size());
			corrupt_writer.Flush();

			auto corrupt_meta_ptr = metadata_manager.FromDiskPointer(corrupt_start);
			{
				auto pin = metadata_manager.Pin(corrupt_meta_ptr);
				auto base = pin.handle.GetDataMutable() + corrupt_meta_ptr.index * block_size;
				idx_t bad_next =
				    idx_t(corrupt_start.GetBlockId()) | (idx_t(MetadataManager::METADATA_BLOCK_COUNT) << 56ULL);
				Store<idx_t>(bad_next, base);
			}

			MetadataReader corrupt_reader(metadata_manager, corrupt_start);
			duckdb::vector<data_t> buf(sub_block_payload + 1);
			REQUIRE_THROWS_WITH(corrupt_reader.ReadData(buf.data(), buf.size()),
			                    Catch::Contains("Metadata block index"));
		}

		con.Rollback();
	}
	DeleteDatabase(database_path);
}
