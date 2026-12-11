#include "catch.hpp"
#include "duckdb/common/multi_file/multi_file_states.hpp"
#include "duckdb/common/serializer/binary_deserializer.hpp"
#include "duckdb/common/serializer/binary_serializer.hpp"
#include "duckdb/common/serializer/memory_stream.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/parser/statement/logical_plan_statement.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/planner.hpp"
#include "compare_result.hpp"
#include "test_helpers.hpp"

using namespace duckdb;

namespace {

//! Plan a query without optimizing it, the stage at which the serialization verifier round-trips plans
unique_ptr<LogicalOperator> PlanQuery(Connection &con, const string &query) {
	auto &context = *con.context;
	Parser parser(context);
	parser.ParseQuery(query);
	REQUIRE(parser.statements.size() == 1);
	unique_ptr<LogicalOperator> plan;
	context.RunFunctionInTransaction([&]() {
		Planner planner(context);
		planner.CreatePlan(std::move(parser.statements[0]));
		plan = std::move(planner.plan);
	});
	return plan;
}

unique_ptr<LogicalOperator> RoundTripPlan(Connection &con, const LogicalOperator &plan) {
	auto &context = *con.context;
	MemoryStream stream(Allocator::Get(context));
	SerializationOptions options;
	options.storage_compatibility = StorageCompatibility::Latest();
	BinarySerializer::Serialize(plan, stream, options);
	stream.Rewind();
	unique_ptr<LogicalOperator> result;
	context.RunFunctionInTransaction([&]() {
		bound_parameter_map_t parameters;
		result = BinaryDeserializer::Deserialize<LogicalOperator>(stream, context, parameters);
		result->ResolveOperatorTypes();
	});
	return result;
}

MultiFileBindData &GetMultiFileBindData(LogicalOperator &plan) {
	reference<LogicalOperator> op = plan;
	while (op.get().type != LogicalOperatorType::LOGICAL_GET) {
		REQUIRE(!op.get().children.empty());
		op = *op.get().children[0];
	}
	auto &get = op.get().Cast<LogicalGet>();
	REQUIRE(get.bind_data);
	return get.bind_data.write().Cast<MultiFileBindData>();
}

void RequireOption(const OpenFileInfo &file, const string &name, const Value &expected) {
	REQUIRE(file.extended_info);
	auto entry = file.extended_info->options.find(name);
	REQUIRE(entry != file.extended_info->options.end());
	REQUIRE(entry->second == expected);
}

void VerifyPlanReadsFile(Connection &con, unique_ptr<LogicalOperator> deserialized) {
	auto result = con.Query(make_uniq<LogicalPlanStatement>(std::move(deserialized)));
	REQUIRE_NO_FAIL(*result);
	REQUIRE(CHECK_COLUMN(result, 0, {42}));
	REQUIRE(CHECK_COLUMN(result, 1, {"hello"}));
}

void VerifyRoundTrip(Connection &con, const string &query) {
	auto plan = PlanQuery(con, query);
	auto deserialized = RoundTripPlan(con, *plan);

	// the per-file open options survive into the deserialized scan
	auto &bind_data = GetMultiFileBindData(*deserialized);
	REQUIRE(bind_data.file_list);
	auto files = bind_data.file_list->GetAllFiles();
	REQUIRE(files.size() == 1);
	RequireOption(files[0], "etag", Value("my_etag"));
	RequireOption(files[0], "file_size", Value::UBIGINT(631));

	// and the deserialized plan still reads the file
	VerifyPlanReadsFile(con, std::move(deserialized));
}

} // namespace

TEST_CASE("Per-file open options survive plan serialization", "[api][multi_file][serialization]") {
	DuckDB db(nullptr);
	Connection con(db);

	SECTION("read_parquet") {
		auto path = TestCreatePath("extended_info_serialization.parquet");
		REQUIRE_NO_FAIL(con.Query("COPY (SELECT 42 a, 'hello' b) TO '" + path + "' (FORMAT PARQUET)"));
		VerifyRoundTrip(con, "SELECT * FROM read_parquet([{'filename': '" + path +
		                         "', 'etag': 'my_etag', 'file_size': 631::UBIGINT}])");
	}

	SECTION("read_csv") {
		auto path = TestCreatePath("extended_info_serialization.csv");
		REQUIRE_NO_FAIL(con.Query("COPY (SELECT 42 a, 'hello' b) TO '" + path + "' (FORMAT CSV, HEADER)"));
		VerifyRoundTrip(con, "SELECT * FROM read_csv([{'filename': '" + path +
		                         "', 'etag': 'my_etag', 'file_size': 631::UBIGINT}])");
	}

	SECTION("read_json") {
		auto path = TestCreatePath("extended_info_serialization.json");
		REQUIRE_NO_FAIL(con.Query("COPY (SELECT 42 a, 'hello' b) TO '" + path + "' (FORMAT JSON)"));
		VerifyRoundTrip(con, "SELECT * FROM read_json([{'filename': '" + path +
		                         "', 'etag': 'my_etag', 'file_size': 631::UBIGINT}])");
	}

	SECTION("read_single_json_file") {
		// the single-file JSON scan serializes through a rebind of the stored call - with the dropped
		// serialization stubs still registered, serializing this plan throws NotImplementedException
		auto path = TestCreatePath("extended_info_serialization_single.json");
		REQUIRE_NO_FAIL(con.Query("COPY (SELECT 42 a, 'hello' b) TO '" + path + "' (FORMAT JSON)"));
		auto plan = PlanQuery(con, "SELECT * FROM read_single_json_file({'filename': '" + path +
		                               "', 'etag': 'my_etag', 'file_size': 631::UBIGINT})");
		auto deserialized = RoundTripPlan(con, *plan);
		VerifyPlanReadsFile(con, std::move(deserialized));
	}
}
