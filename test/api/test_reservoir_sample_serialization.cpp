#include "catch.hpp"
#include "duckdb/common/vector/vector_writer.hpp"
#include "duckdb/common/serializer/binary_deserializer.hpp"
#include "duckdb/common/serializer/binary_serializer.hpp"
#include "duckdb/common/serializer/memory_stream.hpp"
#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/execution/reservoir_sample.hpp"

using namespace duckdb;

TEST_CASE("A deserialized sample with a non-numeric first column can be copied", "[api]") {
	const idx_t row_count = 3000;
	ReservoirSample sample(Allocator::DefaultAllocator(), FIXED_SAMPLE_SIZE, 42);
	for (idx_t offset = 0; offset < row_count; offset += STANDARD_VECTOR_SIZE) {
		auto count = MinValue<idx_t>(STANDARD_VECTOR_SIZE, row_count - offset);
		DataChunk input;
		input.Initialize(Allocator::DefaultAllocator(), {LogicalType::VARCHAR, LogicalType::INTEGER});
		{
			auto strings = FlatVector::Writer<string_t>(input.data[0], count);
			auto integers = FlatVector::Writer<int32_t>(input.data[1], count);
			for (idx_t i = 0; i < count; i++) {
				strings.WriteValue(string_t("row"));
				integers.WriteValue(NumericCast<int32_t>(offset + i));
			}
		}
		input.SetChildCardinality(count);
		sample.AddToReservoir(input);
	}

	// a deserialized sample is a stats sample: copies of it hold NULL for the VARCHAR column
	MemoryStream stream;
	BinarySerializer::Serialize<BlockingSample>(*sample.Copy(), stream);
	stream.Rewind();
	auto stored = BinaryDeserializer::Deserialize<BlockingSample>(stream);

	auto copy = stored->Cast<ReservoirSample>().Copy();
	auto &copied_sample = copy->Cast<ReservoirSample>();
	REQUIRE(copied_sample.NumSamplesCollected() == MinValue<idx_t>(row_count, FIXED_SAMPLE_SIZE));
	REQUIRE(copied_sample.Chunk().data[0].GetValue(0).IsNull());

	copied_sample.EvictOverBudgetSamples();
	REQUIRE(copied_sample.NumSamplesCollected() == MinValue<idx_t>(FIXED_SAMPLE_SIZE, row_count / 100));
}
