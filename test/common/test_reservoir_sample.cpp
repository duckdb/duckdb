#include "catch.hpp"
#include "duckdb/common/vector/vector_iterator.hpp"
#include "duckdb/common/vector/vector_writer.hpp"
#include "duckdb/common/types/data_chunk.hpp"
#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/execution/reservoir_sample.hpp"

#include <set>

using namespace duckdb; // NOLINT

TEST_CASE("A weighted reservoir sample can replace more rows of one chunk than it holds", "[sample]") {
	// large enough to leave the fast path at every vector size
	const idx_t sample_count = 1100;
	auto &allocator = Allocator::DefaultAllocator();
	ReservoirSample sample(allocator, sample_count, 42);
	DataChunk chunk;
	chunk.Initialize(allocator, {LogicalType::BIGINT});
	int64_t next_row = 0;
	auto add_chunk = [&]() {
		chunk.Reset();
		{
			auto writer = FlatVector::Writer<int64_t>(chunk.data[0], STANDARD_VECTOR_SIZE);
			for (idx_t i = 0; i < STANDARD_VECTOR_SIZE; i++) {
				writer.WriteValue(next_row++);
			}
		}
		chunk.CheckCardinality(STANDARD_VECTOR_SIZE);
		sample.AddToReservoir(chunk);
	};
	auto &weights = sample.base_reservoir_sample->reservoir_weights;
	while (weights.empty()) {
		// the sample switches to weighted sampling after at most FIXED_SAMPLE_SIZE * 60 rows
		REQUIRE(next_row <= FIXED_SAMPLE_SIZE * 60);
		add_chunk();
	}
	// keys near zero make every following row a replacement, so one chunk replaces each slot several times
	duckdb::vector<idx_t> slots;
	for (; !weights.empty(); weights.pop()) {
		slots.push_back(weights.top().second);
	}
	for (auto slot : slots) {
		weights.emplace(-std::numeric_limits<double>::min(), slot);
	}
	sample.base_reservoir_sample->SetNextEntry();
	add_chunk();

	std::set<int64_t> rows;
	for (auto result = sample.GetChunk(); result; result = sample.GetChunk()) {
		for (auto entry : result->data[0].Values<int64_t>()) {
			rows.insert(entry.GetValue());
		}
	}
	REQUIRE(rows.size() == sample_count);
}
