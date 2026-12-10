#include "catch.hpp"
#include "test_helpers.hpp"
#include "duckdb/common/multi_file/base_file_reader.hpp"
#include "duckdb/common/multi_file/multi_file_column_mapper.hpp"
#include "duckdb/common/multi_file/multi_file_list.hpp"
#include "duckdb/common/multi_file/multi_file_states.hpp"
#include "duckdb/parallel/async_result.hpp"
#include "duckdb/parser/expression/constant_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/common/value_operations/value_operations.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/table_function_catalog_entry.hpp"
#include "duckdb/common/multi_file/multi_file_reader.hpp"
#include "duckdb/parser/parsed_data/create_table_function_info.hpp"

using namespace duckdb;

namespace {
class MappingTestReader : public BaseFileReader {
public:
	MappingTestReader() : BaseFileReader(OpenFileInfo("mapping-test")) {
	}
	bool TryInitializeScan(ClientContext &, GlobalTableFunctionState &, LocalTableFunctionState &) override {
		throw InternalException("Mapping test does not scan");
	}
	AsyncResult Scan(ClientContext &, GlobalTableFunctionState &, LocalTableFunctionState &, DataChunk &) override {
		throw InternalException("Mapping test does not scan");
	}
	string GetReaderType() const override {
		return "mapping test";
	}
};

//! A reader that is not a TableFunctionFileReader - it emits a few rows of ones for a file with "foreign" in its name
class ForeignTestReader : public BaseFileReader {
public:
	ForeignTestReader(const OpenFileInfo &file, const vector<MultiFileColumnDefinition> &columns_p)
	    : BaseFileReader(file) {
		columns = columns_p;
	}
	bool TryInitializeScan(ClientContext &, GlobalTableFunctionState &, LocalTableFunctionState &) override {
		lock_guard<mutex> guard(lock);
		if (initialized) {
			return false;
		}
		initialized = true;
		return true;
	}
	AsyncResult Scan(ClientContext &, GlobalTableFunctionState &, LocalTableFunctionState &,
	                 DataChunk &chunk) override {
		if (emitted) {
			return AsyncResult(SourceResultType::FINISHED);
		}
		emitted = true;
		for (idx_t c = 0; c < chunk.ColumnCount(); c++) {
			chunk.data[c].Reference(Value::INTEGER(1).DefaultCastAs(chunk.data[c].GetType()), count_t(ROW_COUNT));
		}
		chunk.CheckCardinality(ROW_COUNT);
		return AsyncResult(SourceResultType::HAVE_MORE_OUTPUT);
	}
	string GetReaderType() const override {
		return "foreign test";
	}

	static constexpr idx_t ROW_COUNT = 5;

private:
	mutex lock;
	bool initialized = false;
	bool emitted = false;
};

class ForeignTestMultiFileReader : public MultiFileReader {
public:
	using MultiFileReader::CreateReader;
	shared_ptr<BaseFileReader> CreateReader(ClientContext &context, GlobalTableFunctionState &gstate,
	                                        const OpenFileInfo &file, idx_t file_idx,
	                                        const MultiFileBindData &bind_data) override {
		if (file.path.find("foreign") != string::npos) {
			return make_shared_ptr<ForeignTestReader>(file, bind_data.columns);
		}
		return MultiFileReader::CreateReader(context, gstate, file, file_idx, bind_data);
	}
	unique_ptr<MultiFileReader> Copy() const override {
		return make_uniq<ForeignTestMultiFileReader>();
	}
	static unique_ptr<MultiFileReader> Create(const BoundTableFunction &) {
		return make_uniq<ForeignTestMultiFileReader>();
	}
};

MultiFileColumnDefinition Field(const string &name, const LogicalType &type, int32_t id) {
	MultiFileColumnDefinition result(name, type);
	result.identifier = Value::INTEGER(id);
	return result;
}
} // namespace

TEST_CASE("Field-id mapping requires a match or an explicit default", "[multifile]") {
	DuckDB db(nullptr);
	Connection con(db);
	con.BeginTransaction();
	auto reader = make_shared_ptr<MappingTestReader>();
	MultiFileReaderData reader_data(reader);
	MultiFileReader multi_file_reader;
	SimpleMultiFileList files({OpenFileInfo("mapping-test")});
	vector<MultiFileColumnDefinition> columns;
	columns.push_back(Field("required_field", LogicalType::INTEGER, 42));
	vector<ColumnIndex> indexes {ColumnIndex(0)};
	virtual_column_map_t virtual_columns;
	MultiFileColumnMapper mapper(*con.context, multi_file_reader, reader_data, columns, indexes, nullptr, files,
	                             virtual_columns);

	SECTION("Missing field without a default raises a recoverable error") {
		REQUIRE_THROWS_WITH(
		    mapper.CreateMapping(MultiFileColumnMappingMode::BY_FIELD_ID),
		    Catch::Contains("(field id 42) is missing from the file schema and has no default expression"));
	}
	SECTION("Matching field does not need a default") {
		reader->columns.push_back(Field("file_field", LogicalType::INTEGER, 42));
		REQUIRE(mapper.CreateMapping(MultiFileColumnMappingMode::BY_FIELD_ID) == ReaderInitializeType::INITIALIZED);
		REQUIRE(reader->column_ids.size() == 1);
	}
	SECTION("Explicit NULL and non-NULL defaults are accepted") {
		auto value = GENERATE(Value(LogicalType::INTEGER), Value::INTEGER(7));
		columns[0].default_expression = ConstantExpression::FromValue(value);
		REQUIRE(mapper.CreateMapping(MultiFileColumnMappingMode::BY_FIELD_ID) == ReaderInitializeType::INITIALIZED);
		REQUIRE(reader_data.expressions.size() == 1);
		REQUIRE(ValueOperations::NotDistinctFrom(reader_data.expressions[0]->Cast<BoundConstantExpression>().GetValue(),
		                                         value));
	}
	SECTION("Missing MAP key without a default raises a recoverable error") {
		auto map_type = LogicalType::MAP(LogicalType::INTEGER, LogicalType::INTEGER);
		columns[0] = Field("m", map_type, 1);
		columns[0].children.push_back(Field("key", LogicalType::INTEGER, 42));
		columns[0].children.push_back(Field("value", LogicalType::INTEGER, 43));
		auto local_map = Field("m", map_type, 1);
		MultiFileColumnDefinition key_value("key_value", ListType::GetChildType(map_type));
		key_value.children.push_back(Field("key", LogicalType::INTEGER, 99));
		key_value.children.push_back(Field("value", LogicalType::INTEGER, 43));
		local_map.children.push_back(key_value);
		reader->columns.push_back(local_map);
		REQUIRE_THROWS_WITH(
		    mapper.CreateMapping(MultiFileColumnMappingMode::BY_FIELD_ID),
		    Catch::Contains("(field id 42) is missing from the file schema and has no default expression"));
	}
	con.Rollback();
	REQUIRE_NO_FAIL(con.Query("SELECT 42"));
}

TEST_CASE("Profiling a multi-file scan with a reader of another type", "[multifile]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto &context = *con.context;
	auto real_file = TestCreatePath("multi_file_metrics_real.csv");
	auto foreign_file = TestCreatePath("multi_file_metrics_foreign.csv");
	REQUIRE_NO_FAIL(con.Query("COPY (SELECT range::INTEGER AS i FROM range(3000)) TO '" + real_file + "'"));
	REQUIRE_NO_FAIL(con.Query("COPY (SELECT 0 AS i) TO '" + foreign_file + "'"));

	// read_csv, with a multi file reader that returns a ForeignTestReader for the foreign file
	con.BeginTransaction();
	auto &read_csv = Catalog::GetEntry<TableFunctionCatalogEntry>(context, QualifiedName("system", "main", "read_csv"));
	auto functions = read_csv.functions;
	functions.SetName("foreign_csv");
	functions.ApplyToFunctions([](TableFunction &function) {
		function.name = "foreign_csv";
		function.get_multi_file_reader = ForeignTestMultiFileReader::Create;
	});
	CreateTableFunctionInfo info(std::move(functions));
	Catalog::GetSystemCatalog(context).CreateFunction(context, info);
	con.Commit();

	auto files = "['" + real_file + "', '" + foreign_file + "']";
	auto result = con.Query("SELECT count(*), sum(i) FROM foreign_csv(" + files + ")");
	REQUIRE(CHECK_COLUMN(result, 0, {3005}));
	REQUIRE(CHECK_COLUMN(result, 1, {4498505}));

	// the get_metrics of the scan sees the foreign reader while it is open
	REQUIRE_NO_FAIL(con.Query("PRAGMA enable_profiling = 'no_output'"));
	result = con.Query("SELECT count(*), sum(i) FROM foreign_csv(" + files + ")");
	REQUIRE(CHECK_COLUMN(result, 0, {3005}));
	REQUIRE_NO_FAIL(con.Query("SELECT i FROM foreign_csv(" + files + ") LIMIT 1"));
	REQUIRE_NO_FAIL(con.Query("EXPLAIN ANALYZE SELECT i FROM foreign_csv(" + files + ") WHERE i > 2990"));
}
