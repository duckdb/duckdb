#include "benchmark_runner.hpp"
#include "duckdb_benchmark_macro.hpp"
#include "duckdb/common/radix_partitioning.hpp"
#include "duckdb/common/random_engine.hpp"
#include "duckdb/common/types/column/partitioned_column_data.hpp"
#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/main/client_context.hpp"

using namespace duckdb;

// 512 radix partitions get about 4 rows of each chunk
DUCKDB_BENCHMARK(PartitionedColumnDataAppendFewRowsPerPartition, "[micro]")
static constexpr idx_t CHUNKS = 1000;
static constexpr idx_t RADIX_BITS = 9;
static constexpr idx_t STRING_LENGTH = 32;
static constexpr idx_t HASH_COLUMN = 1;
//! Input chunks with different hashes, appended in turn
static constexpr idx_t INPUT_CHUNKS = 16;
static constexpr int64_t HASH_SEED = 42;
vector<LogicalType> types {LogicalType::VARCHAR, LogicalType::UBIGINT};
vector<unique_ptr<DataChunk>> inputs;
string payload = string(STRING_LENGTH, 'x');
idx_t row_count = 0;
void Load(DuckDBBenchmarkState *state) override {
	RandomEngine random(HASH_SEED);
	for (idx_t input_idx = 0; input_idx < INPUT_CHUNKS; input_idx++) {
		auto input = make_uniq<DataChunk>();
		input->Initialize(Allocator::DefaultAllocator(), types);
		auto strings = FlatVector::Writer<string_t>(input->data[0], STANDARD_VECTOR_SIZE);
		auto hashes = FlatVector::Writer<hash_t>(input->data[HASH_COLUMN], STANDARD_VECTOR_SIZE);
		for (idx_t row_idx = 0; row_idx < STANDARD_VECTOR_SIZE; row_idx++) {
			strings.WriteValue(string_t(payload));
			hashes.WriteValue(random.NextRandomInteger64());
		}
		inputs.push_back(std::move(input));
	}
}
void RunBenchmark(DuckDBBenchmarkState *state) override {
	auto &context = *state->conn.context;
	state->conn.BeginTransaction();
	RadixPartitionedColumnData global(context, types, RADIX_BITS, HASH_COLUMN);
	auto local = global.CreateShared();
	PartitionedColumnDataAppendState append_state;
	local->InitializeAppendState(append_state);
	for (idx_t chunk_idx = 0; chunk_idx < CHUNKS; chunk_idx++) {
		local->Append(append_state, *inputs[chunk_idx % INPUT_CHUNKS]);
	}
	local->FlushAppendState(append_state);
	global.Combine(*local);
	row_count = 0;
	for (auto &partition : global.GetPartitions()) {
		row_count += partition->Count();
	}
	state->conn.Commit();
}
string VerifyResult(QueryResult *result) override {
	if (row_count != CHUNKS * STANDARD_VECTOR_SIZE) {
		return StringUtil::Format("expected %llu rows, got %llu",
		                          static_cast<unsigned long long>(CHUNKS * STANDARD_VECTOR_SIZE),
		                          static_cast<unsigned long long>(row_count));
	}
	return string();
}
// frees the inputs after the last run
void Finalize() override {
	inputs.clear();
}
string BenchmarkInfo() override {
	return "Append full chunks of one VARCHAR(32) to 512 radix partitions";
}
FINISH_BENCHMARK(PartitionedColumnDataAppendFewRowsPerPartition)
