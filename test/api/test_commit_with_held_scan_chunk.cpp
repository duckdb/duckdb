#include "catch.hpp"
#include "test_helpers.hpp"

#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/duck_table_entry.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/storage/compression/dict_fsst/decompression.hpp"
#include "duckdb/storage/data_table.hpp"
#include "duckdb/storage/table/column_segment.hpp"
#include "duckdb/storage/table/scan_state.hpp"
#include "duckdb/storage/table/segment_tree.hpp"
#include "duckdb/transaction/duck_transaction.hpp"

using namespace duckdb;

namespace {

//! Picks the codec for the SECTION: the plain dictionary codec is only written for storage versions before v1.3.0
void PickCodec(string &compression, string &attach_options) {
	SECTION("dictionary") {
		compression = "dictionary";
		attach_options = ", STORAGE_VERSION 'v1.1.0'";
	}
	SECTION("dict_fsst") {
		compression = "dict_fsst";
	}
}

//! Fills d.data in an open transaction with enough rows for the earlier row groups to sit in a block that is flushed
//! on COMMIT
void FillUncommittedRows(Connection &con, const string &path, const string &compression, const string &attach_options) {
	REQUIRE_NO_FAIL(con.Query("ATTACH '" + path + "' AS d (ROW_GROUP_SIZE 2048" + attach_options + ")"));
	REQUIRE_NO_FAIL(con.Query("USE d"));
	REQUIRE_NO_FAIL(con.Query("SET threads=1"));
	REQUIRE_NO_FAIL(con.Query("SET force_compression='" + compression + "'"));
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE data(v VARCHAR)"));
	REQUIRE_NO_FAIL(con.Query("BEGIN"));
	REQUIRE_NO_FAIL(con.Query("INSERT INTO data SELECT 'a long dictionary value ' || (i % 4) FROM range(20480) t(i)"));
}

//! Scans the uncommitted rows of d.data, keeping the first chunk after the scan state is gone
//! Returns the segment the chunk was scanned from
optional_ptr<SegmentNode<ColumnSegment>> ScanFirstChunk(Connection &con, DataChunk &held) {
	auto &table = Catalog::GetEntry<TableCatalogEntry>(*con.context, QualifiedName("d", DEFAULT_SCHEMA, "data"))
	                  .Cast<DuckTableEntry>();
	auto &transaction = DuckTransaction::Get(*con.context, table.ParentCatalog());
	vector<StorageIndex> column_ids;
	column_ids.emplace_back(0);
	TableScanState state;
	table.GetStorage().InitializeScan(*con.context, transaction, state, column_ids);
	table.GetStorage().Scan(transaction, held, state);
	return state.local_state.column_scans[0].current;
}

} // namespace

TEST_CASE("A held scan chunk of uncommitted rows does not break COMMIT", "[storage][compression]") {
	if (STANDARD_VECTOR_SIZE < 1024) {
		return;
	}
	string compression;
	string attach_options;
	PickCodec(compression, attach_options);
	auto path = TestCreatePath("commit_with_held_scan_chunk_" + compression + ".db");
	DeleteDatabase(path);
	DuckDB db(nullptr);
	Connection con(db);
	FillUncommittedRows(con, path, compression, attach_options);

	DataChunk held;
	held.Initialize(*con.context, {LogicalType::VARCHAR});
	ScanFirstChunk(con, held);
	REQUIRE(held.size() > 0);
	REQUIRE(held.GetValue(0, 0) == Value("a long dictionary value 0"));

	// the held chunk still pins the block, so the flush must not convert it in place
	REQUIRE_NO_FAIL(con.Query("COMMIT"));
	for (idx_t row = 0; row < held.size(); row++) {
		REQUIRE(held.GetValue(0, row) == Value("a long dictionary value " + std::to_string(row % 4)));
	}
	auto result = con.Query("SELECT count(*), count(DISTINCT v), min(v) FROM d.data");
	REQUIRE(CHECK_COLUMN(result, 0, {20480}));
	REQUIRE(CHECK_COLUMN(result, 1, {4}));
	REQUIRE(CHECK_COLUMN(result, 2, {"a long dictionary value 0"}));
	held.Destroy();
	REQUIRE_NO_FAIL(con.Query("CHECKPOINT"));
}

TEST_CASE("A dictionary built after a flush pins the block its strings live in", "[storage][compression]") {
	if (STANDARD_VECTOR_SIZE < 1024) {
		return;
	}
	string compression;
	string attach_options;
	PickCodec(compression, attach_options);
	auto path = TestCreatePath("dictionary_pin_after_flush_" + compression + ".db");
	DeleteDatabase(path);
	DuckDB db(nullptr);
	Connection con(db);
	FillUncommittedRows(con, path, compression, attach_options);

	// a short table scan finds the first segment
	optional_ptr<SegmentNode<ColumnSegment>> node;
	{
		DataChunk chunk;
		chunk.Initialize(*con.context, {LogicalType::VARCHAR});
		node = ScanFirstChunk(con, chunk);
	}
	REQUIRE(node);
	auto &segment = node->GetNode();
	const weak_ptr<BlockHandle> scanned_block = segment.GetBlockHandle();
	Vector kept(LogicalType::VARCHAR);
	{
		ColumnScanState scan(nullptr, *con.context);
		scan.current = node;
		scan.offset_in_column = node->GetRowStart();
		// pins the block with the strings
		segment.InitializeScan(scan);
		if (compression == "dict_fsst") {
			auto &state = scan.scan_state->Cast<dict_fsst::CompressedStringScanState>();
			REQUIRE(state.layout.mode == dict_fsst::DictFSSTMode::DICTIONARY);
		}
		// the flush writes a copy, so the segment points to another block than the scan state
		REQUIRE_NO_FAIL(con.Query("COMMIT"));
		REQUIRE(segment.GetBlockHandle() != scanned_block.lock());
		segment.Scan(scan, STANDARD_VECTOR_SIZE, kept, 0, ScanVectorType::SCAN_ENTIRE_VECTOR);
	}
	// the kept strings live in the block the scan state pinned, so the result must keep that block alive
	REQUIRE_FALSE(scanned_block.expired());
	for (idx_t row = 0; row < STANDARD_VECTOR_SIZE; row++) {
		REQUIRE(kept.GetValue(row) == Value("a long dictionary value " + std::to_string(row % 4)));
	}
}
