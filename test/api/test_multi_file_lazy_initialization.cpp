#include "duckdb/function/table_function_input.hpp"
#include "catch.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/table_function_catalog_entry.hpp"
#include "duckdb/common/multi_file/table_function_multi_file.hpp"
#include "duckdb/main/extension/extension_loader.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "test_helpers.hpp"
#include "duckdb/function/table_function_input.hpp"

using namespace duckdb;

namespace {

class InitializationFileList : public LazyMultiFileList {
public:
	explicit InitializationFileList(idx_t file_count_p) : LazyMultiFileList(nullptr), file_count(file_count_p) {
	}

protected:
	bool ExpandNextPath() const override {
		if (expanded_files.size() == file_count) {
			return false;
		}
		expanded_files.emplace_back("file_" + to_string(expanded_files.size()));
		return true;
	}

private:
	const idx_t file_count;
};

struct InitializationReaderState : public GlobalTableFunctionState {
	explicit InitializationReaderState(const MultiFileList &file_list_p) : file_list(file_list_p) {
	}

	const MultiFileList &file_list;
};

unique_ptr<GlobalTableFunctionState> InitializeLazyReader(ClientContext &, TableFunctionInitInput &input) {
	auto &file_input = TableFunctionFileInitInput::Get(input);
	REQUIRE(file_input.file_list);
	REQUIRE(file_input.file_index.GetIndex() == 0);
	return make_uniq<InitializationReaderState>(*file_input.file_list);
}

} // namespace

TEST_CASE("Multi-file initialization preserves lazy file expansion", "[api][multi_file]") {
	DuckDB db(nullptr);
	Connection con(db);
	InitializationFileList files(4);
	SECTION("No files expanded") {
	}
	SECTION("Some files expanded") {
		files.GetFileCount(2);
	}
	SECTION("All files expanded") {
		files.GetTotalFileCount();
	}
	auto before = files.GetFileCount();

	TableFunction function;
	function.init_global = InitializeLazyReader;
	TableFunctionMultiFileWrapper wrapper(function, TableFunctionMultiFileSettings {});
	MultiFileBindData bind_data;
	MultiFileGlobalState scan_state(files);
	auto state = wrapper.InitializeGlobalState(*con.context, bind_data, scan_state);
	REQUIRE(state);

	TableFunctionFileReader reader(function, OpenFileInfo("file_0"), {}, {});
	reader.file_list_idx = 0;
	reader.PrepareReader(*con.context, *state);
	auto &reader_state = reader.GetFunctionState()->Cast<InitializationReaderState>();
	REQUIRE(&reader_state.file_list == &files);

	auto after = files.GetFileCount();
	REQUIRE(after.count == before.count);
	REQUIRE(after.type == before.type);

	auto count = reader_state.file_list.GetFileCount(3);
	REQUIRE(count.count >= 3);
	REQUIRE(reader_state.file_list.GetTotalFileCount() == 4);
}

TEST_CASE("CSV initialization only expands the file count it needs", "[api][multi_file]") {
	DuckDB db(nullptr);
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("SET threads=1"));
	auto path = TestCreatePath("lazy_initialization.csv");
	REQUIRE_NO_FAIL(con.Query("COPY (SELECT 42 AS i) TO '" + path + "' (FORMAT CSV, HEADER)"));

	bool store_rejects = false;
	SECTION("Parallelism uses a bounded count") {
	}
	SECTION("Rejects use a bounded count") {
		store_rejects = true;
	}

	con.BeginTransaction();
	auto plan = TestExtractPlan(con, "SELECT i FROM read_csv('" + path +
	                                     "', auto_detect=false, header=true, columns={'i':'INTEGER'}, store_rejects=" +
	                                     string(store_rejects ? "true" : "false") + ")");
	optional_ptr<LogicalOperator> op = plan.get();
	while (op->type != LogicalOperatorType::LOGICAL_GET) {
		REQUIRE(op->children.size() == 1);
		op = op->children[0].get();
	}
	auto &bind_data = op->Cast<LogicalGet>().bind_data.write().Cast<MultiFileBindData>();
	REQUIRE(bind_data.initial_reader);

	InitializationFileList files(8);
	MultiFileGlobalState scan_state(files);
	auto state = bind_data.interface->InitializeGlobalState(*con.context, bind_data, scan_state);
	REQUIRE(files.GetFileCount().count == 0);
	bind_data.initial_reader->PrepareReader(*con.context, *state);

	auto count = files.GetFileCount();
	REQUIRE(count.count == 3);
	REQUIRE(count.type == FileExpansionType::NOT_ALL_FILES_KNOWN);
	con.Rollback();
}

TEST_CASE("Multi-file projection retains mapped filter inputs until selection", "[api][multi_file][parquet]") {
	DuckDB db(nullptr);
	Connection con(db);
	const auto first = TestCreatePath("mapped_projection_first.parquet");
	const auto second = TestCreatePath("mapped_projection_second.parquet");
	REQUIRE_NO_FAIL(con.Query("COPY (SELECT 4 payload, 2 a, 3 b, 5 guard) TO '" + first + "'"));
	REQUIRE_NO_FAIL(con.Query("COPY (SELECT * FROM (VALUES ('x','10','19','2'), ('y','5','93','12')) "
	                          "t(guard,b,payload,a)) TO '" +
	                          second + "'"));

	// Enable filter-column pruning on a test copy of the wrapper. Its output contains only payload.
	con.BeginTransaction();
	auto &entry =
	    Catalog::GetEntry<TableFunctionCatalogEntry>(*con.context, QualifiedName("system", "main", "read_parquet"));
	auto projected = *entry.functions.GetFunctionByArguments(*con.context, {LogicalType::LIST(LogicalType::VARCHAR)});
	projected.SetQualifiedName(QualifiedName("projected_mapped_parquet"));
	projected.filter_prune = true;
	ExtensionLoader loader(*db.instance, "multi_file_projection");
	loader.RegisterFunction(std::move(projected));

	const auto query = "SELECT payload FROM projected_mapped_parquet(['" + first + "','" + second +
	                   "']) WHERE guard IS NOT NULL AND a < b ORDER BY payload";
	auto plan = TestExtractPlan(con, query);
	auto op = plan.get();
	while (op->type != LogicalOperatorType::LOGICAL_GET) {
		REQUIRE(op->children.size() == 1);
		op = op->children[0].get();
	}
	auto &get = op->Cast<LogicalGet>();
	REQUIRE(get.table_filters.HasMultiColumnFilters());
	REQUIRE(get.projection_ids.size() == 1);

	// Compare a and b as integers. The guard already ran on the original strings.
	auto result = con.Query(query);
	REQUIRE_NO_FAIL(*result);
	REQUIRE(result->RowCount() == 2);
	CHECK(result->Collection().GetValue(0, 0) == Value::INTEGER(4));
	CHECK(result->Collection().GetValue(0, 1) == Value::INTEGER(19));
	con.Rollback();
}

namespace {

//! Drops the rows below 10000 itself, with a filter on the file's reader or in FinalizeChunk.
template <bool FILTER_ON_READER>
struct RowDroppingReader : public MultiFileReader {
	static unique_ptr<MultiFileReader> Create(const BoundTableFunction &) {
		return make_uniq<RowDroppingReader>();
	}
	ReaderInitializeType InitializeReader(MultiFileReaderData &reader_data, const MultiFileBindData &bind_data,
	                                      const vector<MultiFileColumnDefinition> &columns,
	                                      const vector<ColumnIndex> &column_ids, optional_ptr<TableFilterSet> filters,
	                                      ClientContext &context, MultiFileGlobalState &state) override {
		auto result =
		    MultiFileReader::InitializeReader(reader_data, bind_data, columns, column_ids, filters, context, state);
		if (FILTER_ON_READER) {
			reader_data.reader->filters = make_uniq<TableFilterSet>();
			reader_data.reader->filters->PushFilter(
			    ProjectionIndex(0), ExpressionFilter::CreateComparisonFilter(
			                            ExpressionType::COMPARE_GREATERTHANOREQUALTO, Value::BIGINT(10000)));
		}
		return result;
	}
	void FinalizeChunk(ClientContext &context, const MultiFileBindData &bind_data, BaseFileReader &reader,
	                   const MultiFileReaderData &reader_data, DataChunk &input, DataChunk &output,
	                   ExpressionExecutor &executor, optional_ptr<MultiFileReaderGlobalState> state) override {
		MultiFileReader::FinalizeChunk(context, bind_data, reader, reader_data, input, output, executor, state);
		if (!FILTER_ON_READER) {
			SelectionVector sel(STANDARD_VECTOR_SIZE);
			idx_t count = 0;
			for (idx_t row = 0; row < input.size(); row++) {
				if (output.data[0].GetValue(row).GetValue<int64_t>() >= 10000) {
					sel.set_index(count++, row);
				}
			}
			output.Slice(sel, count);
		}
	}
};

} // namespace

TEST_CASE("LIMIT over a multi-file reader that drops rows itself", "[api][multi_file][parquet]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto path = TestCreatePath("dropped_rows");
	REQUIRE_NO_FAIL(con.Query("COPY (SELECT range AS i FROM range(10000)) TO '" + path + "_0.parquet'"));
	REQUIRE_NO_FAIL(con.Query("COPY (SELECT range AS i FROM range(10000, 20000)) TO '" + path + "_1.parquet'"));
	con.BeginTransaction();
	auto &entry =
	    Catalog::GetEntry<TableFunctionCatalogEntry>(*con.context, QualifiedName("system", "main", "read_parquet"));
	auto function = *entry.functions.GetFunctionByArguments(*con.context, {LogicalType::LIST(LogicalType::VARCHAR)});
	ExtensionLoader loader(*db.instance, "dropped_rows");
	function.SetQualifiedName(QualifiedName("filter_on_reader"));
	function.get_multi_file_reader = RowDroppingReader<true>::Create;
	loader.RegisterFunction(function);
	function.SetQualifiedName(QualifiedName("drop_in_finalize"));
	function.get_multi_file_reader = RowDroppingReader<false>::Create;
	loader.RegisterFunction(function);
	for (string name : {"filter_on_reader", "drop_in_finalize"}) {
		auto files = "(['" + path + "_0.parquet', '" + path + "_1.parquet'])";
		auto result = con.Query("SELECT count(i), min(i) FROM (SELECT i FROM " + name + files + " LIMIT 10)");
		REQUIRE_NO_FAIL(*result);
		CHECK(result->Collection().GetValue(0, 0) == Value::BIGINT(10));
		CHECK(result->Collection().GetValue(1, 0).ToString() == "10000");
	}
	con.Rollback();
}

TEST_CASE("Row-limit hint over a multi-file wrapper without exact file row counts", "[api][multi_file][parquet]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto path = TestCreatePath("opaque_counts");
	REQUIRE_NO_FAIL(con.Query("COPY (SELECT range AS i FROM range(2000)) TO '" + path + "_0.parquet'"));
	REQUIRE_NO_FAIL(con.Query("COPY (SELECT range AS i FROM range(2000, 4000)) TO '" + path + "_1.parquet'"));
	con.BeginTransaction();
	auto &entry = Catalog::GetEntry<TableFunctionCatalogEntry>(
	    *con.context, QualifiedName("system", "main", "read_single_parquet_file"));
	auto single_file = *entry.functions.GetFunctionByOffset(0);
	// the default settings report no exact per-file row count, so the file-level stop must disable itself
	auto function =
	    TableFunctionMultiFileWrapper::CreateFunction(std::move(single_file), Identifier("opaque_count_parquet"));
	// the generic wrapper does not wire the row-id columns that late materialization needs
	function.late_materialization = false;
	ExtensionLoader loader(*db.instance, "opaque_counts");
	loader.RegisterFunction(std::move(function));

	const auto query = "SELECT count(i), min(i), max(i) FROM (SELECT i FROM opaque_count_parquet('" + path +
	                   "_*.parquet') LIMIT 2500)";
	// the wrapper inherits row_limit_pushdown, so the hint is set on the scan
	auto plan = TestExtractPlan(con, query);
	auto op = plan.get();
	while (op->type != LogicalOperatorType::LOGICAL_GET) {
		REQUIRE(op->children.size() == 1);
		op = op->children[0].get();
	}
	REQUIRE(op->Cast<LogicalGet>().scan_row_limit == 2500);

	// the limit crosses the file boundary, so a stop on the unknowable counts would cut it short
	auto result = con.Query(query);
	REQUIRE_NO_FAIL(*result);
	CHECK(result->Collection().GetValue(0, 0) == Value::BIGINT(2500));
	CHECK(result->Collection().GetValue(1, 0) == Value::BIGINT(0));
	CHECK(result->Collection().GetValue(2, 0) == Value::BIGINT(2499));
	con.Rollback();
}
