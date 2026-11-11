#include "catch.hpp"
#include "test_helpers.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/duck_table_entry.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/execution/expression_executor_state.hpp"
#include "duckdb/main/appender.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/client_context_state.hpp"
#include "duckdb/parser/parsed_data/create_scalar_function_info.hpp"
#include "duckdb/storage/temporary_memory_manager.hpp"
#include "duckdb/storage/table/row_group_collection.hpp"
#include "duckdb/transaction/local_storage.hpp"

#include <thread>

namespace duckdb {

struct InterruptSortedOutput : ClientContextState {
	InterruptSortedOutput(LocalStorage &local, DataTable &table) : local(local), table(table) {
	}
	void OnTaskStart(Context &context) override {
		if (collection) {
			return;
		}
		auto storage = local.GetStorage(table);
		if (storage && storage->HasOptimisticCollections()) {
			collection = storage->GetOptimisticCollection(PhysicalIndex(0)).collection;
			groups_at_interrupt = collection->GetRowGroupCount();
			context.TryGetClientContext()->Interrupt();
		}
	}

	LocalStorage &local;
	DataTable &table;
	shared_ptr<RowGroupCollection> collection;
	idx_t groups_at_interrupt = 0;
};

TEST_CASE("Sorted output observes interruption before appending the next row group", "[appender][sorted_append]") {
	auto path = TestCreatePath("sorted_output_interrupt.db");
	DeleteDatabase(path);
	DuckDB db(nullptr);
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("SET threads=1; SET checkpoint_threshold='1TB'; ATTACH '" + path +
	                          "' AS s (ROW_GROUP_SIZE 2048); USE s; CREATE TABLE t(k BIGINT) SORTED BY(k); BEGIN"));
	shared_ptr<InterruptSortedOutput> probe;
	con.context->RunFunctionInTransaction([&]() {
		auto &entry = Catalog::GetEntry<DuckTableEntry>(*con.context, QualifiedName(Identifier("t")));
		probe =
		    make_shared_ptr<InterruptSortedOutput>(LocalStorage::Get(*con.context, entry.catalog), entry.GetStorage());
	});
	auto &registry = con.context->GetContext().GetRegisteredState();
	registry.Insert("interrupt_sorted_output", probe);
	auto result = con.Query("INSERT INTO t SELECT 8191-i FROM range(8192) r(i)");
	registry.Remove("interrupt_sorted_output");
	REQUIRE(result->HasError());
	REQUIRE(result->GetErrorType() == ExceptionType::INTERRUPT);
	REQUIRE(probe->collection);
	REQUIRE(probe->groups_at_interrupt == 1);
	REQUIRE(probe->collection->GetRowGroupCount() == probe->groups_at_interrupt);
	con.Rollback();
	auto rows = con.Query("SELECT count(*) FROM t");
	REQUIRE(CHECK_COLUMN(rows, 0, {0}));
}

TEST_CASE("Buffered sorted batch inserts leave the native batch memory budget available", "[appender][sorted_append]") {
	auto path = TestCreatePath("sorted_batch_reservation.db");
	DeleteDatabase(path);
	DuckDB db(path);
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("SET threads=4; SET memory_limit='256MiB'; SET preserve_insertion_order=true; "
	                          "SET debug_force_external=false; SET checkpoint_threshold='1TB'"));
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE src AS SELECT i FROM range(32768) r(i); "
	                          "CREATE TABLE t(k BIGINT, budget UBIGINT) SORTED BY(k)"));

	// Measure the grant to a competing operator while a single input row is being evaluated.
	ScalarFunction probe("batch_memory_grant", {LogicalType::BIGINT}, LogicalType::UBIGINT,
	                     [](DataChunk &args, ExpressionState &state, Vector &result) {
		                     auto &context = state.GetContext();
		                     auto memory = TemporaryMemoryManager::Get(context).Register(context);
		                     memory->SetRemainingSizeAndUpdateReservation(context, 224ULL << 20);
		                     result.Reference(Value::UBIGINT(memory->GetReservation()), count_t(args.size()));
	                     });
	probe.SetVolatile();
	CreateScalarFunctionInfo info(probe);
	con.context->RegisterFunction(info);
	const string select = "SELECT i,batch_memory_grant(i) FROM src WHERE i=1234";
	auto standalone = con.Query(select);
	REQUIRE_NO_FAIL(*standalone);
	auto plan = con.Query("EXPLAIN (FORMAT JSON) INSERT INTO t " + select);
	REQUIRE_NO_FAIL(*plan);
	REQUIRE(StringUtil::Contains(plan->Collection().GetValue(1, 0).ToString(), "BATCH_INSERT"));
	REQUIRE_NO_FAIL(con.Query("INSERT INTO t " + select));
	auto grant = con.Query("SELECT budget FROM t");
	REQUIRE(CHECK_COLUMN(grant, 0, {standalone->Collection().GetValue(1, 0)}));
}

TEST_CASE("Sorted Appender flush reads the current write setting", "[appender][sorted_append]") {
	auto path = TestCreatePath("sorted_appender.db");
	DeleteDatabase(path);
	DuckDB db(nullptr);
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("ATTACH '" + path + "' AS s (ROW_GROUP_SIZE 2048); USE s"));
	REQUIRE_NO_FAIL(con.Query("SET threads=2; SET memory_limit='128MB'; SET checkpoint_threshold='1TB'"));
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE t(k BIGINT) SORTED BY(k)"));
	{
		Appender appender(con, "t");
		for (int64_t i = 0; i < 8192; i++) {
			appender.AppendRow(8191 - i);
		}
		REQUIRE_NO_FAIL(con.Query("SET enable_sorted_write=false"));
		appender.Close();
	}
	auto result = con.Query("SELECT count_if(k!=8191-rowid) FROM t");
	REQUIRE(CHECK_COLUMN(result, 0, {0}));
	{
		Appender appender(con, "t");
		for (int64_t i = 0; i < 8192; i++) {
			appender.AppendRow(8191 - i);
		}
		REQUIRE_NO_FAIL(con.Query("SET enable_sorted_write=true"));
		appender.Close();
	}
	result = con.Query("SELECT count_if(k!=rowid-8192) FROM t WHERE rowid>=8192");
	REQUIRE(CHECK_COLUMN(result, 0, {0}));
	con.BeginTransaction();
	{
		Appender appender(con, "t");
		for (int64_t i = 0; i < 8192; i++) {
			appender.AppendRow(i);
		}
		appender.Close();
	}
	con.Rollback();
	result = con.Query("SELECT count(*) FROM t");
	REQUIRE(CHECK_COLUMN(result, 0, {16384}));
	result = con.Query("INSERT INTO t SELECT 8191-i FROM range(8192) t(i) RETURNING k");
	REQUIRE_NO_FAIL(*result);
	REQUIRE(result->RowCount() == 8192);
	int64_t sum = 0;
	for (auto row : *result) {
		sum += row.GetValue<int64_t>(0);
	}
	REQUIRE(sum == 33550336);
	result = con.Query("SELECT count_if(k!=rowid-16384) FROM t WHERE rowid>=16384");
	REQUIRE(CHECK_COLUMN(result, 0, {0}));
}

TEST_CASE("Concurrent sorted batches use native append transactions", "[appender][sorted_append]") {
	auto path = TestCreatePath("sorted_concurrent_append.db");
	DeleteDatabase(path);
	DuckDB db(nullptr);
	Connection setup(db);
	REQUIRE_NO_FAIL(setup.Query("ATTACH '" + path + "' AS s (ROW_GROUP_SIZE 2048); USE s"));
	REQUIRE_NO_FAIL(setup.Query("SET threads=2; SET memory_limit='128MB'; SET checkpoint_threshold='1TB'"));
	REQUIRE_NO_FAIL(setup.Query("CREATE TABLE t(k BIGINT,batch INTEGER) SORTED BY(k)"));
	vector<string> errors(2);
	vector<std::thread> workers;
	for (idx_t worker = 0; worker < 2; worker++) {
		workers.emplace_back([&, worker]() {
			Connection con(db);
			auto result = con.Query("USE s; BEGIN");
			if (result->HasError()) {
				errors[worker] = result->GetError();
				return;
			}
			for (idx_t batch = 0; batch < 4; batch++) {
				result = con.Query("INSERT INTO t SELECT 8191-i, " + to_string(worker * 4 + batch) +
				                   " FROM range(8192) t(i)");
				if (result->HasError()) {
					errors[worker] = result->GetError();
					return;
				}
			}
			result = con.Query("COMMIT");
			if (result->HasError()) {
				errors[worker] = result->GetError();
			}
		});
	}
	for (auto &worker : workers) {
		worker.join();
	}
	for (auto &error : errors) {
		INFO(error);
		REQUIRE(error.empty());
	}
	auto result = setup.Query("SELECT count(*),sum(k),count(DISTINCT batch) FROM t");
	REQUIRE(CHECK_COLUMN(result, 0, {65536}));
	REQUIRE(CHECK_COLUMN(result, 1, {268402688}));
	REQUIRE(CHECK_COLUMN(result, 2, {8}));
	result = setup.Query("SELECT count(*) FROM (SELECT k,lag(k) OVER (PARTITION BY batch ORDER BY rowid) p FROM t) "
	                     "WHERE k<p");
	REQUIRE(CHECK_COLUMN(result, 0, {0}));
}

} // namespace duckdb
