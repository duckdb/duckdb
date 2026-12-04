#include "catch.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/duck_table_entry.hpp"
#include "duckdb/common/types/data_chunk.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/storage/data_table.hpp"
#include "duckdb/storage/table/row_group_collection.hpp"
#include "duckdb/transaction/duck_transaction.hpp"
#include "test_helpers.hpp"

using namespace duckdb;

namespace {

struct ScannedRow {
	int32_t id;
	Value val;
	Value str;
	Value st;
};

vector<ScannedRow> RunScanRange(Connection &con, const string &table_name, idx_t row_start, idx_t count) {
	auto &context = *con.context;
	auto &table = Catalog::GetEntry<TableCatalogEntry>(
	                  context, QualifiedName(INVALID_CATALOG, DEFAULT_SCHEMA, Identifier(table_name)))
	                  .Cast<DuckTableEntry>();
	auto &storage = table.GetStorage();
	auto &transaction = DuckTransaction::Get(context, table.ParentCatalog());
	auto &db_context = DatabaseInstance::GetDatabase(context).GetContext();

	vector<StorageIndex> column_ids;
	for (idx_t i = 0; i < table.GetColumns().PhysicalColumnCount(); i++) {
		column_ids.emplace_back(i);
	}

	vector<ScannedRow> rows;
	storage.GetRowGroupCollection()->ScanRange(
	    db_context, TransactionData(transaction), row_start, count, column_ids, [&](DataChunk &chunk) {
		    for (idx_t r = 0; r < chunk.size(); r++) {
			    rows.push_back({chunk.GetValue(0, r).GetValue<int32_t>(), chunk.GetValue(1, r), chunk.GetValue(2, r),
			                    chunk.GetValue(3, r)});
		    }
	    });
	return rows;
}

} // namespace

TEST_CASE("Test RowGroupCollection::ScanRange merges updates across vectors with MVCC visibility", "[storage]") {
	DuckDB db(nullptr);
	Connection con1(db);
	Connection con2(db);

	REQUIRE_NO_FAIL(con1.Query("CREATE TABLE t (id INTEGER, v BIGINT, s VARCHAR, st STRUCT(a INTEGER, b VARCHAR))"));
	REQUIRE_NO_FAIL(con1.Query("INSERT INTO t SELECT i, CASE WHEN i % 5 = 0 THEN NULL ELSE i * 10 END, "
	                           "CASE WHEN i % 7 = 0 THEN NULL ELSE 'initial_long_string_value_' || i END, "
	                           "CASE WHEN i % 11 = 0 THEN NULL ELSE {'a': i, 'b': 'struct_str_' || i} END "
	                           "FROM range(5000) r(i)"));

	// Committed updates across vector boundary (2048): value -> value, NULL -> value, value -> NULL
	REQUIRE_NO_FAIL(con1.Query("UPDATE t SET v = -100, s = 'committed_long_string_2045', "
	                           "st = {'a': -2045, 'b': 'committed_struct_2045'} WHERE id = 2045"));
	REQUIRE_NO_FAIL(con1.Query("UPDATE t SET v = NULL, s = NULL, st = NULL WHERE id = 2048"));
	REQUIRE_NO_FAIL(con1.Query("UPDATE t SET v = 9999, s = 'committed_long_string_2051', "
	                           "st = {'a': 2051, 'b': 'committed_struct_2051'} WHERE id = 2051"));

	// Uncommitted updates in con1 (should be visible to con1, invisible to con2)
	REQUIRE_NO_FAIL(con1.Query("BEGIN TRANSACTION"));
	REQUIRE_NO_FAIL(con1.Query("UPDATE t SET v = 7777, s = 'uncommitted_long_string_2045', "
	                           "st = {'a': 7777, 'b': 'uncommitted_struct_2045'} WHERE id = 2045"));
	REQUIRE_NO_FAIL(con1.Query("UPDATE t SET v = 8888, s = 'uncommitted_long_string_2050', "
	                           "st = {'a': 8888, 'b': 'uncommitted_struct_2050'} WHERE id = 2050"));

	// Scan an unaligned range [2040, 2060) crossing the vector boundary at 2048 from both connections
	REQUIRE_NO_FAIL(con2.Query("BEGIN TRANSACTION"));
	auto rows_con1 = RunScanRange(con1, "t", 2040, 20);
	auto rows_con2 = RunScanRange(con2, "t", 2040, 20);
	REQUIRE(rows_con1.size() == 20);
	REQUIRE(rows_con2.size() == 20);

	// Row 2045 (index 5): con1 sees its uncommitted update, con2 sees the committed update
	REQUIRE(rows_con1[5].id == 2045);
	REQUIRE(rows_con1[5].val == Value::BIGINT(7777));
	REQUIRE(rows_con1[5].str == Value("uncommitted_long_string_2045"));
	REQUIRE(StructValue::GetChildren(rows_con1[5].st)[0] == Value::INTEGER(7777));
	REQUIRE(StructValue::GetChildren(rows_con1[5].st)[1] == Value("uncommitted_struct_2045"));

	REQUIRE(rows_con2[5].id == 2045);
	REQUIRE(rows_con2[5].val == Value::BIGINT(-100));
	REQUIRE(rows_con2[5].str == Value("committed_long_string_2045"));
	REQUIRE(StructValue::GetChildren(rows_con2[5].st)[0] == Value::INTEGER(-2045));
	REQUIRE(StructValue::GetChildren(rows_con2[5].st)[1] == Value("committed_struct_2045"));

	// Row 2048 (index 8): committed update to NULL visible to both
	REQUIRE(rows_con1[8].id == 2048);
	REQUIRE(rows_con1[8].val.IsNull());
	REQUIRE(rows_con1[8].str.IsNull());
	REQUIRE(rows_con1[8].st.IsNull());
	REQUIRE(rows_con2[8].val.IsNull());
	REQUIRE(rows_con2[8].str.IsNull());
	REQUIRE(rows_con2[8].st.IsNull());

	// Row 2050 (index 10): first updated in uncommitted con1 (con2 must keep base value, where 2050 % 5 == 0 -> NULL)
	REQUIRE(rows_con1[10].id == 2050);
	REQUIRE(rows_con1[10].val == Value::BIGINT(8888));
	REQUIRE(rows_con1[10].str == Value("uncommitted_long_string_2050"));

	REQUIRE(rows_con2[10].id == 2050);
	REQUIRE(rows_con2[10].val.IsNull());
	REQUIRE(rows_con2[10].str == Value("initial_long_string_value_2050"));

	// Row 2051 (index 11): committed update visible to both
	REQUIRE(rows_con2[11].id == 2051);
	REQUIRE(rows_con2[11].val == Value::BIGINT(9999));
	REQUIRE(rows_con2[11].str == Value("committed_long_string_2051"));
	REQUIRE(StructValue::GetChildren(rows_con2[11].st)[0] == Value::INTEGER(2051));

#ifndef DUCKDB_CRASH_ON_ASSERT
	// Reject virtual columns
	auto &context = *con2.context;
	auto &table = Catalog::GetEntry<TableCatalogEntry>(context, QualifiedName(INVALID_CATALOG, DEFAULT_SCHEMA, "t"))
	                  .Cast<DuckTableEntry>();
	auto &transaction = DuckTransaction::Get(context, table.ParentCatalog());
	auto &db_context = DatabaseInstance::GetDatabase(context).GetContext();
	vector<StorageIndex> rowid_cols = {StorageIndex(COLUMN_IDENTIFIER_ROW_ID)};
	REQUIRE_THROWS_WITH(table.GetStorage().GetRowGroupCollection()->ScanRange(db_context, TransactionData(transaction),
	                                                                          0, 1, rowid_cols, [](DataChunk &) {}),
	                    Catch::Contains("does not support virtual"));

	// Reject out-of-range start row consistently with InternalException
	vector<StorageIndex> id_col = {StorageIndex(0)};
	REQUIRE_THROWS_WITH(table.GetStorage().GetRowGroupCollection()->ScanRange(db_context, TransactionData(transaction),
	                                                                          10000, 1, id_col, [](DataChunk &) {}),
	                    Catch::Contains("out of range"));
#endif

	REQUIRE_NO_FAIL(con2.Query("ROLLBACK"));
	REQUIRE_NO_FAIL(con1.Query("ROLLBACK"));
}

TEST_CASE("Test RowGroupCollection::ScanRange with ARRAY of STRUCT with NULLs", "[storage]") {
	DuckDB db(nullptr);
	Connection con(db);

	REQUIRE_NO_FAIL(con.Query("CREATE TABLE t_arr_struct (id INTEGER, arr STRUCT(a INTEGER, b VARCHAR)[2])"));
	REQUIRE_NO_FAIL(con.Query("INSERT INTO t_arr_struct SELECT i, "
	                          "[CASE WHEN i % 3 = 0 THEN NULL ELSE {'a': i, 'b': 'first_' || i} END, "
	                          " CASE WHEN i % 4 = 0 THEN NULL ELSE {'a': i * 10, 'b': 'second_' || i} END] "
	                          "FROM range(3000) r(i)"));

	REQUIRE_NO_FAIL(con.Query("BEGIN TRANSACTION"));
	auto &context = *con.context;
	auto &table =
	    Catalog::GetEntry<TableCatalogEntry>(context, QualifiedName(INVALID_CATALOG, DEFAULT_SCHEMA, "t_arr_struct"))
	        .Cast<DuckTableEntry>();
	auto &transaction = DuckTransaction::Get(context, table.ParentCatalog());
	auto &db_context = DatabaseInstance::GetDatabase(context).GetContext();

	vector<StorageIndex> column_ids = {StorageIndex(0), StorageIndex(1)};
	idx_t checked = 0;
	table.GetStorage().GetRowGroupCollection()->ScanRange(
	    db_context, TransactionData(transaction), 2040, 20, column_ids, [&](DataChunk &chunk) {
		    for (idx_t r = 0; r < chunk.size(); r++) {
			    int32_t expected_id = 2040 + static_cast<int32_t>(checked);
			    REQUIRE(chunk.GetValue(0, r) == Value::INTEGER(expected_id));
			    auto arr_val = chunk.GetValue(1, r);
			    auto &elems = ArrayValue::GetChildren(arr_val);
			    REQUIRE(elems.size() == 2);
			    if (expected_id % 3 == 0) {
				    REQUIRE(elems[0].IsNull());
			    } else {
				    REQUIRE(StructValue::GetChildren(elems[0])[0] == Value::INTEGER(expected_id));
				    REQUIRE(StructValue::GetChildren(elems[0])[1] == Value("first_" + to_string(expected_id)));
			    }
			    if (expected_id % 4 == 0) {
				    REQUIRE(elems[1].IsNull());
			    } else {
				    REQUIRE(StructValue::GetChildren(elems[1])[0] == Value::INTEGER(expected_id * 10));
				    REQUIRE(StructValue::GetChildren(elems[1])[1] == Value("second_" + to_string(expected_id)));
			    }
			    checked++;
		    }
	    });
	REQUIRE(checked == 20);
	REQUIRE_NO_FAIL(con.Query("ROLLBACK"));
}
