#include "catch.hpp"
#include "duckdb/common/multi_file/multi_file_states.hpp"
#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/function/table/read_csv.hpp"
#include "duckdb/main/extension/extension_loader.hpp"
#include "duckdb/parallel/async_result.hpp"
#include "test_helpers.hpp"

using namespace duckdb;

namespace {

//! Produces one row for the first file of a scan and two rows for the second one, without opening them
class ReplacementReader : public BaseFileReader {
public:
	ReplacementReader(OpenFileInfo file_p, vector<MultiFileColumnDefinition> columns_p)
	    : BaseFileReader(std::move(file_p)) {
		columns = std::move(columns_p);
		column_name_index.Build(columns);
	}

	string GetReaderType() const override {
		return "replacement";
	}

	bool TryInitializeScan(ClientContext &, GlobalTableFunctionState &, LocalTableFunctionState &) override {
		return !claimed.exchange(true);
	}

	AsyncResult Scan(ClientContext &, GlobalTableFunctionState &, LocalTableFunctionState &,
	                 DataChunk &chunk) override {
		if (finished) {
			return SourceResultType::FINISHED;
		}
		finished = true;
		auto row_count = file_list_idx.GetIndex() + 1;
		if (chunk.ColumnCount() > 0) {
			auto writer = FlatVector::Writer<int64_t>(chunk.data[0], row_count);
			for (idx_t row = 0; row < row_count; row++) {
				writer.WriteValue(42);
			}
		}
		chunk.SetChildCardinality(row_count);
		return SourceResultType::HAVE_MORE_OUTPUT;
	}

private:
	atomic<bool> claimed {false};
	bool finished = false;
};

struct ReplacingReader : public MultiFileReader {
	static unique_ptr<MultiFileReader> Create(const BoundTableFunction &) {
		return make_uniq<ReplacingReader>();
	}

	ReaderInitializeType InitializeReader(MultiFileReaderData &reader_data, const MultiFileBindData &bind_data,
	                                      const vector<MultiFileColumnDefinition> &global_columns,
	                                      const vector<ColumnIndex> &global_column_ids,
	                                      optional_ptr<TableFilterSet> table_filters, ClientContext &context,
	                                      MultiFileGlobalState &gstate) override {
		auto replacement = make_shared_ptr<ReplacementReader>(reader_data.reader->file, bind_data.columns);
		auto reads_the_file = !global_column_ids[0].IsVirtualColumn();
		if (reads_the_file) {
			reader_data.ReplaceReader(replacement);
		}
		auto result = MultiFileReader::InitializeReader(reader_data, bind_data, global_columns, global_column_ids,
		                                                table_filters, context, gstate);
		if (!reads_the_file) {
			reader_data.ReplaceReader(replacement);
		}
		return result;
	}
};

} // namespace

TEST_CASE("A multi-file reader can replace the reader of a file", "[api][multi_file]") {
	DuckDB db(nullptr);
	Connection con(db);
	ExtensionLoader loader(*db.instance, "replacing_reader");
	auto function = ReadCSVTableFunction::GetMultiFileFunction("read_replaced");
	function.get_multi_file_reader = ReplacingReader::Create;
	loader.RegisterFunction(MultiFileReader::CreateFunctionSet(function));

	auto first = TestCreatePath("replacement_0.csv");
	auto second = TestCreatePath("replacement_1.csv");
	REQUIRE_NO_FAIL(con.Query("COPY (SELECT 1 AS i) TO '" + first + "' (FORMAT CSV, HEADER)"));
	REQUIRE_NO_FAIL(con.Query("COPY (SELECT 2 AS i) TO '" + second + "' (FORMAT CSV, HEADER)"));

	// The bind opens a single file, the scan opens the others.
	auto one_file = "FROM read_replaced('" + first + "')";
	auto two_files = "FROM read_replaced(['" + first + "', '" + second + "'])";
	auto result = con.Query("SELECT i, file_index " + one_file);
	REQUIRE(CHECK_COLUMN(result, 0, {42}));
	REQUIRE(CHECK_COLUMN(result, 1, {0}));
	result = con.Query("SELECT i, file_index " + two_files + " ORDER BY file_index");
	REQUIRE(CHECK_COLUMN(result, 0, {42, 42, 42}));
	REQUIRE(CHECK_COLUMN(result, 1, {0, 1, 1}));
	result = con.Query("SELECT file_index " + two_files + " ORDER BY file_index");
	REQUIRE(CHECK_COLUMN(result, 0, {0, 1, 1}));
	// The profiler asks every open reader for its metrics.
	REQUIRE_NO_FAIL(con.Query("EXPLAIN ANALYZE SELECT i " + one_file));
	REQUIRE_NO_FAIL(con.Query("EXPLAIN ANALYZE SELECT i " + two_files));
}
