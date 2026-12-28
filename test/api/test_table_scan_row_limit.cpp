#include "catch.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/common/types/data_chunk.hpp"
#include "duckdb/execution/execution_context.hpp"
#include "duckdb/function/table_function_input.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/parallel/thread_context.hpp"
#include "duckdb/storage/storage_info.hpp"
#include "test_helpers.hpp"

using namespace duckdb;

namespace {

//! Scan the table through its table function the way one executor does, with a row-limit hint on the init input
idx_t ScanWithRowLimit(Connection &con, optional_idx row_limit) {
	auto &context = *con.context;
	auto &table =
	    Catalog::GetEntry<TableCatalogEntry>(context, QualifiedName(INVALID_CATALOG, DEFAULT_SCHEMA, Identifier("t")));
	unique_ptr<FunctionData> bind_data;
	auto function = table.GetScanFunction(context, bind_data);
	vector<ColumnIndex> column_ids;
	column_ids.emplace_back(0);
	TableFunctionInitInput input(bind_data.get(), column_ids, vector<idx_t>(), nullptr);
	input.row_limit = row_limit;
	auto g_state = function.init_global(context, input);
	ThreadContext thread_context(context);
	ExecutionContext execution_context(context, thread_context, nullptr);
	auto l_state = function.init_local(execution_context, input, g_state.get());
	DataChunk chunk;
	chunk.Initialize(context, {LogicalType::BIGINT});
	idx_t count = 0;
	while (true) {
		chunk.Reset();
		TableFunctionInput data(bind_data.get(), l_state.get(), g_state.get());
		function.function(context, data, chunk);
		if (chunk.size() == 0) {
			break;
		}
		count += chunk.size();
	}
	return count;
}

} // namespace

TEST_CASE("Native table scan stops claiming assignments once the row-limit hint is covered", "[api]") {
	DuckDB db(nullptr);
	Connection con(db);
	// three full row groups
	const idx_t total_rows = 3 * DEFAULT_ROW_GROUP_SIZE;
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE t AS SELECT range AS i FROM range(" + to_string(total_rows) + ")"));
	con.BeginTransaction();
	// without a hint a single executor drains every assignment
	REQUIRE(ScanWithRowLimit(con, optional_idx()) == total_rows);
	// with the hint it still completes the one row group it holds, but claims no further ones. Stopping inside
	// the claimed row group would also pass a lower bound, yet an ordered LIMIT over a filtered scan with several
	// threads then no longer returns the first rows, so the count must be exactly one row group
	auto limited = ScanWithRowLimit(con, 10);
	CHECK(limited == DEFAULT_ROW_GROUP_SIZE);
	con.Rollback();
}
