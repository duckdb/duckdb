#include "catch.hpp"
#include "duckdb.hpp"
#include "test_exception_matcher.hpp"
#include "duckdb/common/exception/binder_exception.hpp"
#include "duckdb/common/serializer/binary_deserializer.hpp"
#include "duckdb/common/serializer/binary_serializer.hpp"
#include "duckdb/common/serializer/memory_stream.hpp"
#include "writer/parquet_cdc_chunker.hpp"
#include "writer/parquet_cdc_config.hpp"

#include <cstring>
#include <vector>

using namespace duckdb;

//! These tests pin exact cut positions so a chunker change that moves boundaries - the whole thing the option
//! exists for - fails here instead of silently drifting files. The stream is built from raw bytes, not from
//! native values, so the expectations hold on any endianness.

namespace {

struct SplitMix64 {
	uint64_t state = 0;

	uint64_t Next() {
		state += 0x9E3779B97F4A7C15ULL;
		uint64_t z = state;
		z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9ULL;
		z = (z ^ (z >> 27)) * 0x94D049BB133111EBULL;
		return z ^ (z >> 31);
	}
};

constexpr idx_t NUM_VALUES = 40000;
constexpr idx_t VAL_LEN = 32;

static std::vector<uint8_t> MakeValue(SplitMix64 &rng) {
	std::vector<uint8_t> value(VAL_LEN);
	for (idx_t b = 0; b < VAL_LEN; b += 8) {
		uint64_t mixed = rng.Next();
		for (idx_t j = 0; j < 8; j++) {
			value[b + j] = static_cast<uint8_t>((mixed >> (8 * j)) & 0xFF);
		}
	}
	return value;
}

struct TestChunkerOptions {
	idx_t min_chunk_size = 65536;
	idx_t max_chunk_size = 262144;
	int32_t norm_level = 0;
};

static ParquetContentDefinedChunker MakeChunker(TestChunkerOptions options = {}) {
	return ParquetContentDefinedChunker(
	    ParquetCdcConfig::CalculateMask(options.min_chunk_size, options.max_chunk_size, options.norm_level),
	    options.min_chunk_size, options.max_chunk_size);
}

//! The indices of the values that open a new chunk, feeding the whole stream in one run. When with_levels is
//! set, every seventh value is a null: the definition level is hashed and no value bytes are, like the writer
//! does for an OPTIONAL column.
static std::vector<idx_t> FeedCuts(const std::vector<std::vector<uint8_t>> &values, bool with_levels) {
	auto chunker = MakeChunker();
	std::vector<idx_t> cuts;
	for (idx_t i = 0; i < values.size(); i++) {
		const bool is_null = with_levels && (i % 7) == 3;
		if (with_levels) {
			chunker.RollLevel(is_null ? uint16_t(0) : uint16_t(1));
		}
		if (!is_null) {
			chunker.RollBytes(values[i].data(), values[i].size());
		}
		if (chunker.NeedNewChunk()) {
			cuts.push_back(i);
		}
	}
	return cuts;
}

} // namespace

TEST_CASE("Parquet CDC config pins Arrow's default mask", "[parquet_cdc]") {
	// a default-constructed config is disabled and carries Arrow's default sizes
	const ParquetCdcConfig defaults;
	REQUIRE(!defaults.enabled);
	REQUIRE(defaults.min_chunk_size == 256ULL * 1024ULL);
	REQUIRE(defaults.max_chunk_size == 1024ULL * 1024ULL);
	REQUIRE(defaults.norm_level == 0);
	REQUIRE(ParquetCdcConfig::CalculateMask(defaults.min_chunk_size, defaults.max_chunk_size, defaults.norm_level) ==
	        (~uint64_t(0) << 49));
}

TEST_CASE("Parquet CDC chunker cut positions are frozen", "[parquet_cdc]") {
	SplitMix64 rng;
	rng.state = 0x123456789ABCDEF0ULL;
	std::vector<std::vector<uint8_t>> values;
	for (idx_t i = 0; i < NUM_VALUES; i++) {
		values.push_back(MakeValue(rng));
	}

	// frozen on the stream above with { min_chunk_size: 65536, max_chunk_size: 262144 }
	const std::vector<idx_t> expected {{4699, 8735, 12390, 16655, 19989, 23462, 26960, 30632, 34413, 38616}};
	// the same stream as OPTIONAL: hashing the definition levels moves every boundary
	const std::vector<idx_t> expected_with_nulls {{3541, 7558, 11829, 15944, 21300, 25330, 31016, 35511, 38820}};

	auto cuts = FeedCuts(values, false);
	REQUIRE(cuts == expected);
	auto cuts_nulls = FeedCuts(values, true);
	REQUIRE(cuts_nulls == expected_with_nulls);
	REQUIRE(cuts_nulls != cuts);
}

TEST_CASE("Parquet CDC chunker state carries across segments", "[parquet_cdc]") {
	SplitMix64 rng;
	rng.state = 0x123456789ABCDEF0ULL;
	std::vector<std::vector<uint8_t>> values;
	for (idx_t i = 0; i < NUM_VALUES; i++) {
		values.push_back(MakeValue(rng));
	}

	// one run, the reference
	const auto reference = FeedCuts(values, false);

	// two segments with no Reset between them, as successive row groups of one column reach the chunker
	auto chunker = MakeChunker();
	std::vector<idx_t> carried;
	for (idx_t segment = 0; segment < 2; segment++) {
		const idx_t begin = segment * (NUM_VALUES / 2);
		const idx_t end = begin + NUM_VALUES / 2;
		for (idx_t i = begin; i < end; i++) {
			chunker.RollBytes(values[i].data(), values[i].size());
			if (chunker.NeedNewChunk()) {
				carried.push_back(i);
			}
		}
	}
	REQUIRE(carried == reference);
}

TEST_CASE("Parquet CDC chunker maximum is a hard cut", "[parquet_cdc]") {
	TestChunkerOptions options {2048, 4096, 0};
	auto chunker = MakeChunker(options);

	// identical values: whatever the hash does, no chunk may span more than max_chunk_size of value bytes
	const std::vector<uint8_t> same(VAL_LEN, 'x');
	std::vector<idx_t> cuts;
	for (idx_t i = 0; i < 8192; i++) {
		chunker.RollBytes(same.data(), same.size());
		if (chunker.NeedNewChunk()) {
			cuts.push_back(i);
		}
	}
	REQUIRE(!cuts.empty());
	REQUIRE(cuts[0] >= options.min_chunk_size / VAL_LEN);
	idx_t previous = 0;
	for (auto cut : cuts) {
		// a value straddling the limit is hashed whole, so a gap can reach one value past the maximum
		REQUIRE(cut - previous <= options.max_chunk_size / VAL_LEN + 1);
		previous = cut;
	}
}

TEST_CASE("Parquet CDC config rejects unusable sizes", "[parquet_cdc]") {
	REQUIRE_THROWS_MATCHES(ParquetCdcConfig::CalculateMask(1024, 1024, 0), std::exception,
	                       ExceptionMatches(ExceptionType::BINDER, Catch::Contains("must be greater than")));
	REQUIRE_THROWS_MATCHES(ParquetCdcConfig::CalculateMask(2048, 1024, 0), std::exception,
	                       ExceptionMatches(ExceptionType::BINDER, Catch::Contains("must be greater than")));
	// (min + max) / 2 - min below one gear-table run of bytes leaves no usable bits
	REQUIRE_THROWS_MATCHES(ParquetCdcConfig::CalculateMask(8, 16, 0), std::exception,
	                       ExceptionMatches(ExceptionType::BINDER, Catch::Contains("between 1 and 63")));
	// raising norm_level below one bit is the same failure
	REQUIRE_THROWS_MATCHES(ParquetCdcConfig::CalculateMask(65536, 262144, 14), std::exception,
	                       ExceptionMatches(ExceptionType::BINDER, Catch::Contains("between 1 and 63")));
}

namespace {

//! Verifies the config's own serialization contract. The bind-data property that carries it (125) is
//! exercised end-to-end by the prepared COPY statements of the parquet CDC sql tests, which run under
//! test/configs/verify_serializer.json in CI
struct ConfigCarrier {
	ParquetCdcConfig config;

	void Serialize(Serializer &serializer) const {
		serializer.WritePropertyWithDefault<ParquetCdcConfig>(100, "config", config, ParquetCdcConfig());
	}

	static unique_ptr<ConfigCarrier> Deserialize(Deserializer &deserializer) {
		auto result = make_uniq<ConfigCarrier>();
		deserializer.ReadPropertyWithExplicitDefault<ParquetCdcConfig>(100, "config", result->config,
		                                                               ParquetCdcConfig());
		return result;
	}
};

} // namespace

TEST_CASE("Parquet CDC config parses COPY option values", "[parquet_cdc]") {
	// the writer's absolute page cap, PrimitiveColumnWriter::MAX_UNCOMPRESSED_PAGE_SIZE
	const idx_t page_limit = 104857600ULL;

	auto on = ParquetCdcConfig::Parse(Value::BOOLEAN(true), page_limit);
	REQUIRE(on.enabled);
	REQUIRE(on.min_chunk_size == ParquetCdcConfig().min_chunk_size);
	REQUIRE(on.max_chunk_size == ParquetCdcConfig().max_chunk_size);
	REQUIRE(on.norm_level == ParquetCdcConfig().norm_level);

	auto off = ParquetCdcConfig::Parse(Value::BOOLEAN(false), page_limit);
	REQUIRE(!off.enabled);
	REQUIRE(off == ParquetCdcConfig());

	REQUIRE_THROWS_MATCHES(ParquetCdcConfig::Parse(Value(), page_limit), std::exception,
	                       ExceptionMatches(ExceptionType::BINDER, Catch::Contains("cannot be NULL")));

	// the struct form arrives from SQL, where the option is folded into a STRUCT value
	DuckDB db;
	Connection connection(db);
	const auto parse = [&](const string &sql) {
		return connection.Query("SELECT " + sql)->Fetch()->GetValue(0, 0);
	};

	auto sized = ParquetCdcConfig::Parse(parse("{'min_chunk_size': 65536, 'max_chunk_size': '256KiB'}"), page_limit);
	REQUIRE(sized.enabled);
	REQUIRE(sized.min_chunk_size == 65536);
	REQUIRE(sized.max_chunk_size == 262144);
	REQUIRE(sized.norm_level == ParquetCdcConfig().norm_level);

	auto norm = ParquetCdcConfig::Parse(parse("{'norm_level': 3}"), page_limit);
	REQUIRE(norm.enabled);
	REQUIRE(norm.min_chunk_size == ParquetCdcConfig().min_chunk_size);
	REQUIRE(norm.max_chunk_size == ParquetCdcConfig().max_chunk_size);
	REQUIRE(norm.norm_level == 3);

	REQUIRE_THROWS_MATCHES(
	    ParquetCdcConfig::Parse(parse("{'min_chunk_size': 1024, 'max_chunk_size': 1024}"), page_limit), std::exception,
	    ExceptionMatches(ExceptionType::BINDER, Catch::Contains("must be greater")));
	REQUIRE_THROWS_MATCHES(
	    ParquetCdcConfig::Parse(parse("{'min_chunk_size': '64KB', 'max_chunk_size': '63KB'}"), page_limit),
	    std::exception, ExceptionMatches(ExceptionType::BINDER, Catch::Contains("must be greater")));
	REQUIRE_THROWS_MATCHES(ParquetCdcConfig::Parse(parse("{'nope': 1}"), page_limit), std::exception,
	                       ExceptionMatches(ExceptionType::BINDER, Catch::Contains("unknown field")));
	REQUIRE_THROWS_MATCHES(ParquetCdcConfig::Parse(parse("{'min_chunk_size': 100000000000}"), page_limit),
	                       std::exception, ExceptionMatches(ExceptionType::BINDER, Catch::Contains("cannot exceed")));
	// a scalar that is neither boolean nor a struct
	REQUIRE_THROWS(ParquetCdcConfig::Parse(Value("banana"), page_limit));
}

TEST_CASE("Parquet CDC config round-trips through the bind data serialization", "[parquet_cdc]") {
	Allocator allocator;
	MemoryStream stream(allocator);
	SerializationOptions options;

	ConfigCarrier in;
	in.config = ParquetCdcConfig::Parse(Value::BOOLEAN(true), 104857600ULL);
	in.config.min_chunk_size = 65536;
	in.config.max_chunk_size = 262144;
	in.config.norm_level = 2;

	BinarySerializer::Serialize(in, stream, options);
	stream.Rewind();
	auto out_ptr = BinaryDeserializer::Deserialize<ConfigCarrier>(stream);
	REQUIRE(out_ptr->config == in.config);

	// a disabled config serializes as its default and comes back the same
	ConfigCarrier off;
	stream.Rewind();
	BinarySerializer::Serialize(off, stream, options);
	stream.Rewind();
	auto out_off = BinaryDeserializer::Deserialize<ConfigCarrier>(stream);
	REQUIRE(out_off->config == ParquetCdcConfig());
}
