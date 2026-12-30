#include "benchmark_runner.hpp"
#include "duckdb_benchmark_macro.hpp"

using namespace duckdb;

DUCKDB_BENCHMARK(InMemoryCoreFunctionStartup, "[startup]")
void Load(DuckDBBenchmarkState *state) override {
}
void RunBenchmark(DuckDBBenchmarkState *state) override {
	DuckDB db(nullptr);
	Connection con(db);
	state->result = con.Query("SELECT list_sort([2,1])");
}
string VerifyResult(QueryResult *result) override {
	if (!result || result->HasError()) {
		return result ? result->GetError() : "No result";
	}
	if (result->RowCount() != 1 || result->ColumnCount() != 1 ||
	    result->Collection().GetValue(0, 0) != Value::LIST({Value(1), Value(2)})) {
		return "Expected the sorted list [1, 2]";
	}
	return string();
}
string BenchmarkInfo() override {
	return "Open an in-memory database and run a core function";
}
FINISH_BENCHMARK(InMemoryCoreFunctionStartup)
