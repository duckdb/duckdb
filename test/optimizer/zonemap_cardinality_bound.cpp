#include "catch.hpp"
#include "test_helpers.hpp"

#include "duckdb/common/vector_size.hpp"
#include "duckdb/main/settings.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/planner.hpp"
#include "duckdb/storage/statistics/node_statistics.hpp"

using namespace duckdb;

namespace {

const idx_t ZONEMAP_BOUND_ROW_GROUP_SIZE = STANDARD_VECTOR_SIZE;
const idx_t ZONEMAP_BOUND_ROW_GROUPS = 3;
const idx_t ZONEMAP_BOUND_TABLE_ROWS = ZONEMAP_BOUND_ROW_GROUP_SIZE * ZONEMAP_BOUND_ROW_GROUPS;

unique_ptr<DuckDB> OpenZonemapBoundDatabase(const string &path) {
	auto config = GetTestConfig();
	config->options.checkpoint_wal_size = idx_t(-1);
	config->SetOption(CheckpointOnShutdownSetting::SettingIndex, Value::BOOLEAN(false));
	config->options.main_database_options["row_group_size"] = Value::UBIGINT(ZONEMAP_BOUND_ROW_GROUP_SIZE);
	return make_uniq<DuckDB>(path, config.get());
}

void CreateZonemapBoundTable(Connection &con) {
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE t AS SELECT i::INTEGER AS id FROM range(" +
	                          to_string(ZONEMAP_BOUND_TABLE_ROWS) + ") r(i)"));
	auto groups = con.Query("SELECT count(DISTINCT row_group_id) FROM pragma_storage_info('t')");
	REQUIRE_NO_FAIL(*groups);
	auto chunk = groups->Fetch();
	REQUIRE(chunk);
	REQUIRE(chunk->GetValue(0, 0).GetValue<int64_t>() == ZONEMAP_BOUND_ROW_GROUPS);
}

int64_t ZonemapBoundScalar(Connection &con, const string &query) {
	auto result = con.Query(query);
	REQUIRE_NO_FAIL(*result);
	auto chunk = result->Fetch();
	REQUIRE(chunk);
	REQUIRE(chunk->size() == 1);
	return chunk->GetValue(0, 0).GetValue<int64_t>();
}

LogicalGet *ZonemapBoundFindGet(LogicalOperator &op) {
	if (op.type == LogicalOperatorType::LOGICAL_GET) {
		return &op.Cast<LogicalGet>();
	}
	LogicalGet *found = nullptr;
	for (auto &child : op.children) {
		auto *child_get = ZonemapBoundFindGet(*child);
		if (!child_get) {
			continue;
		}
		REQUIRE(found == nullptr);
		found = child_get;
	}
	return found;
}

NodeStatistics ZonemapBoundScan(Connection &con, const string &query) {
	Parser parser(*con.context);
	parser.ParseQuery(query);
	Planner planner(*con.context);
	planner.CreatePlan(std::move(parser.statements[0]));
	planner.Optimize();
	auto *get = ZonemapBoundFindGet(*planner.plan);
	REQUIRE(get);
	REQUIRE(get->table_filters.HasFilters());
	return get->EstimateSourceStatistics(*con.context);
}

} // namespace

TEST_CASE("Point lookup zonemap bound is one row group after deletes", "[optimizer][zonemap_cardinality]") {
	auto path = TestCreatePath("zonemap_bound_point_lookup.db");
	DeleteDatabase(path);
	{
		auto db = OpenZonemapBoundDatabase(path);
		Connection con(*db);
		CreateZonemapBoundTable(con);
		// Dirty the other row groups without putting id 0 into their zonemaps.
		REQUIRE_NO_FAIL(con.Query("DELETE FROM t WHERE id IN (3000, 5000)"));

		con.BeginTransaction();
		auto stats = ZonemapBoundScan(con, "SELECT * FROM t WHERE id = 0");
		REQUIRE(stats.has_max_cardinality);
		REQUIRE(stats.max_cardinality == ZONEMAP_BOUND_ROW_GROUP_SIZE);
		REQUIRE(stats.max_cardinality < stats.estimated_cardinality);
		REQUIRE(ZonemapBoundScalar(con, "SELECT count(*) FROM t WHERE id = 0") == 1);
		con.Rollback();
	}
	DeleteDatabase(path);
}

TEST_CASE("Zonemap bound covers rows appended in the same transaction", "[optimizer][zonemap_cardinality]") {
	auto path = TestCreatePath("zonemap_bound_local_append.db");
	DeleteDatabase(path);
	{
		auto db = OpenZonemapBoundDatabase(path);
		Connection con(*db);
		CreateZonemapBoundTable(con);
		// Two visible rows remain in the only row group the filter can match.
		REQUIRE_NO_FAIL(con.Query("DELETE FROM t WHERE id >= 2 AND id < " + to_string(ZONEMAP_BOUND_ROW_GROUP_SIZE)));

		con.BeginTransaction();
		REQUIRE_NO_FAIL(con.Query("INSERT INTO t SELECT 3 FROM range(10)"));
		auto stats = ZonemapBoundScan(con, "SELECT * FROM t WHERE id < " + to_string(ZONEMAP_BOUND_ROW_GROUP_SIZE));
		auto actual =
		    ZonemapBoundScalar(con, "SELECT count(*) FROM t WHERE id < " + to_string(ZONEMAP_BOUND_ROW_GROUP_SIZE));
		REQUIRE(actual == 12);
		REQUIRE(stats.has_max_cardinality);
		// Omitting the local row group leaves only the two persistent rows.
		REQUIRE(stats.max_cardinality >= idx_t(actual));
		REQUIRE(stats.max_cardinality < ZONEMAP_BOUND_ROW_GROUP_SIZE);
		con.Rollback();
	}
	DeleteDatabase(path);
}

TEST_CASE("Zonemap bound stays above visible rows when checkpointed deletes are not loaded",
          "[optimizer][zonemap_cardinality]") {
	auto path = TestCreatePath("zonemap_bound_unloaded_deletes.db");
	DeleteDatabase(path);
	const idx_t deleted = 100;
	{
		auto db = OpenZonemapBoundDatabase(path);
		Connection con(*db);
		CreateZonemapBoundTable(con);
		REQUIRE_NO_FAIL(con.Query("DELETE FROM t WHERE id < " + to_string(deleted)));
		REQUIRE_NO_FAIL(con.Query("CHECKPOINT"));
	}
	{
		auto db = OpenZonemapBoundDatabase(path);
		Connection con(*db);
		con.BeginTransaction();
		// Read the bound before a scan loads the persisted deletes.
		auto stats = ZonemapBoundScan(con, "SELECT * FROM t WHERE id < " + to_string(ZONEMAP_BOUND_ROW_GROUP_SIZE));
		auto actual =
		    ZonemapBoundScalar(con, "SELECT count(*) FROM t WHERE id < " + to_string(ZONEMAP_BOUND_ROW_GROUP_SIZE));
		REQUIRE(actual == int64_t(ZONEMAP_BOUND_ROW_GROUP_SIZE - deleted));
		REQUIRE(stats.has_max_cardinality);
		REQUIRE(stats.max_cardinality >= idx_t(actual));
		REQUIRE(stats.max_cardinality <= ZONEMAP_BOUND_ROW_GROUP_SIZE);
		REQUIRE(stats.max_cardinality < stats.estimated_cardinality);
		con.Rollback();
	}
	DeleteDatabase(path);
}
