#include "catch.hpp"
#include "test_helpers.hpp"
#include "duckdb/common/serializer/binary_deserializer.hpp"
#include "duckdb/common/serializer/binary_serializer.hpp"
#include "duckdb/common/serializer/memory_stream.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/planner/logical_operator.hpp"
#include "duckdb/planner/operator/logical_create.hpp"
#include "duckdb/planner/planner.hpp"

using namespace duckdb;

TEST_CASE("A deserialized CREATE plan keeps the nested schema it was bound in", "[api][nested_schema][serialization]") {
	DuckDB db(nullptr);
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("CREATE SCHEMA a"));
	REQUIRE_NO_FAIL(con.Query("CREATE SCHEMA a.b"));
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE a.b.t (i INTEGER)"));
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE a.b.log (i INTEGER)"));
	SECTION("No top-level schema has the name of the nested schema") {
	}
	SECTION("A top-level schema has the name of the nested schema") {
		REQUIRE_NO_FAIL(con.Query("CREATE SCHEMA b"));
	}

	con.BeginTransaction();
	auto &context = *con.context;
	for (const auto &sql : {"CREATE SEQUENCE a.b.seq", "CREATE MACRO a.b.plus_one(x) AS x + 1",
	                        "CREATE MACRO a.b.numbers() AS TABLE SELECT 42 AS i",
	                        "CREATE TYPE a.b.mood AS ENUM ('happy', 'sad')", "CREATE VIEW a.b.v AS SELECT 42 AS i",
	                        "CREATE TRIGGER trg AFTER INSERT ON a.b.t FOR EACH STATEMENT INSERT INTO a.b.log SELECT 1",
	                        "CREATE SEQUENCE a.seq"}) {
		CAPTURE(sql);
		Parser parser(context);
		parser.ParseQuery(sql);
		Planner planner(context);
		planner.CreatePlan(std::move(parser.statements[0]));
		auto &bound = planner.plan->Cast<LogicalCreate>();
		REQUIRE(bound.schema.get() != nullptr);

		// before v2.0.0 the schema field of the info only holds the last schema of the path
		for (const auto &version : {"v1.5.0", "latest"}) {
			CAPTURE(version);
			MemoryStream stream;
			SerializationOptions options;
			options.storage_compatibility = StorageCompatibility::FromString(version);
			BinarySerializer::Serialize(*planner.plan, stream, options);
			stream.Rewind();
			bound_parameter_map_t parameters;
			auto deserialized = BinaryDeserializer::Deserialize<LogicalOperator>(stream, context, parameters);
			REQUIRE(deserialized->Cast<LogicalCreate>().schema.get() == bound.schema.get());
		}
	}
	con.Rollback();
}
