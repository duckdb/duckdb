#include "catch.hpp"
#include "duckdb_cpp.hpp"
#include "duckdb_v2.h"
#include "test_cpp_api.hpp"

#include <string>

// ---------------------------------------------------------------------------
// Stable C++ API tests: IndexType. An index type registered under a name is
// listed by duckdb_index_types(); it has no behaviour yet.
// ---------------------------------------------------------------------------

namespace {

using namespace duckdb::cxx;

// The number of rows a query returns.
idx_t CountIndexTypeRows(Connection &conn, const std::string &sql) {
	idx_t count = 0;
	auto result = conn.Execute(sql);
	while (auto chunk = result.FetchChunk()) {
		count += chunk.GetRowCount();
	}
	return count;
}

} // namespace

TEST_CASE("Stable C++API: index type is registered and listed", "[cpp_api]") {
	auto db = Instance(":memory:");
	auto conn = db.Connect();

	{
		auto index_type = IndexType::Create(db.GetFactory());
		index_type.SetName("cpp_index");
		db.Register(index_type);
	}
	// The registered index type outlives the object it was built with.
	REQUIRE(CountIndexTypeRows(conn, "SELECT 1 FROM duckdb_index_types() "
	                                 "WHERE name = 'cpp_index' AND NOT internal AND extension_name IS NULL") == 1);

	// It has no behaviour yet.
	conn.Execute("CREATE TABLE tbl (i INTEGER)").Drain();
	REQUIRE_THROWS_MATCHES(conn.Execute("CREATE INDEX idx ON tbl USING cpp_index (i)").Drain(), Exception,
	                       HasErrorCode(DUCKDB_V2_ERROR_QUERY_NOT_IMPLEMENTED));
}

TEST_CASE("Stable C++API: index type errors", "[cpp_api]") {
	auto db = Instance(":memory:");

	// No name.
	{
		auto index_type = IndexType::Create(db.GetFactory());
		REQUIRE_THROWS_MATCHES(db.Register(index_type), Exception, HasErrorCode(DUCKDB_V2_ERROR_INPUT_INVALID));
	}
	// A built-in name.
	{
		auto index_type = IndexType::Create(db.GetFactory());
		index_type.SetName("ART");
		REQUIRE_THROWS_MATCHES(db.Register(index_type), Exception, HasErrorCode(DUCKDB_V2_ERROR_DATABASE_CATALOG));
	}
	// A name registered before.
	{
		auto index_type = IndexType::Create(db.GetFactory());
		index_type.SetName("cpp_taken");
		db.Register(index_type);
		REQUIRE_THROWS_MATCHES(db.Register(index_type), Exception, HasErrorCode(DUCKDB_V2_ERROR_DATABASE_CATALOG));
	}
	// Another database than the factory's.
	{
		auto other = Instance(":memory:");
		auto index_type = IndexType::Create(db.GetFactory());
		index_type.SetName("cpp_foreign");
		REQUIRE_THROWS_MATCHES(other.Register(index_type), Exception, HasErrorCode(DUCKDB_V2_ERROR_INPUT_INVALID));
	}
}
