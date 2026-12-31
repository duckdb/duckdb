#include "catch.hpp"
#include "duckdb/common/serializer/binary_deserializer.hpp"
#include "duckdb/common/serializer/binary_serializer.hpp"
#include "duckdb/common/serializer/memory_stream.hpp"
#include "duckdb/common/types/hash.hpp"
#include "duckdb/common/types/hyperloglog.hpp"
#include "duckdb/common/vector/vector_writer.hpp"
#include "duckdb/storage/statistics/distinct_statistics.hpp"

#include <cmath>

using namespace duckdb;

TEST_CASE("Test that hyperloglog works", "[hyperloglog]") {
	HyperLogLog log;
	// add a million elements of the same value
	int x = 4;
	for (size_t i = 0; i < 1000000; i++) {
		log.InsertElement(Hash(x));
	}
	REQUIRE(log.Count() == 1);

	// now add a million different values
	HyperLogLog log2;
	for (size_t i = 0; i < 1000000; i++) {
		x = i;
		log2.InsertElement(Hash(x));
	}
	// the count is approximate, but should be pretty close to a million
	size_t count = log2.Count();
	REQUIRE(count > 950000LL);
	REQUIRE(count < 1050000LL);

	// now we can merge the HLLs
	log.Merge(log2);
	// the count should be pretty much the same
	count = log.Count();
	REQUIRE(count > 950000LL);
	REQUIRE(count < 1050000LL);

	// now test composability of the merge
	// add everything to one big_hll one
	// add chunks to small_hll ones and then merge them
	// the result should be the same
	HyperLogLog big_hll;
	HyperLogLog small_hll[16];
	for (size_t i = 0; i < 1000000; i++) {
		x = ((2 * i) + 3) % (i + 3 / 2);
		big_hll.InsertElement(Hash(x));
		small_hll[i % 16].InsertElement(Hash(x));
	}
	// now merge them into one big_hll HyperLogLog
	for (idx_t i = 1; i < 16; i++) {
		small_hll[0].Merge(small_hll[i]);
	}
	// the result should be identical to the big_hll one
	REQUIRE(small_hll[0].Count() == big_hll.Count());
}

TEST_CASE("Test different hyperloglog version serialization", "[hyperloglog]") {
	Allocator allocator;
	MemoryStream stream(allocator);
	SerializationOptions options;
	options.storage_compatibility.storage_version = StorageVersion::V1_0_0;

	// Add 100M values to a NEW HyperLogLog
	HyperLogLog original_log;
	for (size_t i = 0; i < 100000000; i++) {
		original_log.InsertElement(Hash(i));

		switch (i + 1) {
		case 1:
		case 10:
		case 100:
		case 1000:
		case 10000:
		case 100000:
		case 1000000:
		case 10000000:
		case 100000000:
			break; // We roundtrip the serialization every order of magnitude
		default:
			continue;
		}

		// Grab the count
		const auto original_count = original_log.Count();

		// Serialize it as an OLD HyperLogLog
		stream.Rewind();
		BinarySerializer::Serialize(original_log, stream, options);

		// Deserialize it, creating a NEW HyperLogLog from the OLD one
		stream.Rewind();
		auto deserialized_log = BinaryDeserializer::Deserialize<HyperLogLog>(stream);

		// Verify that the deserialized count is equal
		const auto deserialized_count = deserialized_log->Count();
		REQUIRE(original_count == deserialized_count);
	}
}

TEST_CASE("Test HyperLogLog::Merge change tracking and HLLSigma/HLLTau edge cases", "[hyperloglog]") {
	REQUIRE(HyperLogLogBase::HLLSigma(0.0) == 0.0);
	REQUIRE(std::isinf(HyperLogLogBase::HLLSigma(1.0)));
	REQUIRE(HyperLogLogBase::HLLTau(0.0) == 0.0);
	REQUIRE(HyperLogLogBase::HLLTau(1.0) == 0.0);
	REQUIRE(HyperLogLogBase::HLLTau(0.5) > 0.0);

	HyperLogLog target;
	HyperLogLog source;
	REQUIRE(!target.Merge(source));

	target.InsertElement(Hash<int64_t>(42));
	source.InsertElement(Hash<int64_t>(42));
	REQUIRE(!target.Merge(source));

	for (int64_t i = 0; i < 1000; i++) {
		source.InsertElement(Hash<int64_t>(i));
	}
	REQUIRE(target.Merge(source));
	REQUIRE(target.Count() == source.Count());
	REQUIRE(!target.Merge(source));
}

TEST_CASE("Test DistinctStatistics cached HLL count invalidation", "[hyperloglog]") {
	DistinctStatistics stats;
	Vector hashes(LogicalType::HASH);
	REQUIRE(stats.GetCount() == 0);

	// Update via UpdateInternal (count < STANDARD_VECTOR_SIZE or full Update)
	Vector one_val(LogicalType::BIGINT);
	{
		auto writer = FlatVector::Writer<int64_t>(one_val, 1);
		writer.WriteValue(0);
	}
	stats.Update(one_val, 1, hashes);
	REQUIRE(stats.GetCount() == 1);
	REQUIRE(stats.GetCount() == 1);

	// Subsequent Update (UpdateInternal) invalidates the already-cached HLL count
	const idx_t small_batch_size = MinValue<idx_t>(STANDARD_VECTOR_SIZE, 16);
	Vector small_batch(LogicalType::BIGINT);
	for (idx_t offset = 0; offset < 64; offset += small_batch_size) {
		{
			auto writer = FlatVector::Writer<int64_t>(small_batch, small_batch_size);
			for (idx_t i = 0; i < small_batch_size; i++) {
				writer.WriteValue(static_cast<int64_t>(50000 + offset + i));
			}
		}
		stats.Update(small_batch, small_batch_size, hashes);
	}
	const auto after_update = stats.GetCount();
	REQUIRE(after_update > 1);
	{
		DistinctStatistics fresh(stats.GetLog().Copy(), stats.sample_count, stats.total_count);
		REQUIRE(after_update == fresh.GetCount());
	}

	// UpdateSample exercises the TryUpdateSampleValues fast path when count == STANDARD_VECTOR_SIZE
	DistinctStatistics sample_stats;
	sample_stats.Update(one_val, 1, hashes);
	REQUIRE(sample_stats.GetCount() == 1);
	Vector full_vec(LogicalType::BIGINT);
	{
		auto writer = FlatVector::Writer<int64_t>(full_vec, STANDARD_VECTOR_SIZE);
		for (idx_t i = 0; i < STANDARD_VECTOR_SIZE; i++) {
			writer.WriteValue(42);
		}
	}
	sample_stats.UpdateSample(full_vec, STANDARD_VECTOR_SIZE, hashes);
	const auto after_sample = sample_stats.GetCount();
	REQUIRE(after_sample > 1);
	REQUIRE(after_sample == sample_stats.GetCount());
	{
		DistinctStatistics fresh(sample_stats.GetLog().Copy(), sample_stats.sample_count, sample_stats.total_count);
		REQUIRE(after_sample == fresh.GetCount());
	}

	// Copy preserves cached count and matches fresh computation
	auto copied = stats.Copy();
	REQUIRE(copied->GetCount() == after_update);

	// Merge with a dominated sketch (no register changes) still reflects updated sample/total counts
	DistinctStatistics dominated;
	dominated.Update(one_val, 1, hashes);
	copied->Merge(dominated);
	{
		DistinctStatistics fresh(copied->GetLog().Copy(), copied->sample_count, copied->total_count);
		REQUIRE(copied->GetCount() == fresh.GetCount());
	}

	// Merge with new values that mutate HLL registers invalidates the cached count
	DistinctStatistics extra;
	const idx_t batch_size = MinValue<idx_t>(STANDARD_VECTOR_SIZE, 64);
	Vector batch(LogicalType::BIGINT);
	for (idx_t offset = 0; offset < 4096; offset += batch_size) {
		{
			auto writer = FlatVector::Writer<int64_t>(batch, batch_size);
			for (idx_t i = 0; i < batch_size; i++) {
				writer.WriteValue(static_cast<int64_t>(100000 + offset + i));
			}
		}
		extra.Update(batch, batch_size, hashes);
	}
	copied->Merge(extra);
	{
		DistinctStatistics fresh(copied->GetLog().Copy(), copied->sample_count, copied->total_count);
		REQUIRE(copied->GetCount() == fresh.GetCount());
		REQUIRE(copied->GetCount() > after_update);
	}

	// Serialization round-trip recomputes cleanly from deserialized HLL
	Allocator allocator;
	MemoryStream stream(allocator);
	BinarySerializer::Serialize(*copied, stream);
	stream.Rewind();
	auto deserialized = BinaryDeserializer::Deserialize<DistinctStatistics>(stream);
	REQUIRE(deserialized->GetCount() == copied->GetCount());
}
