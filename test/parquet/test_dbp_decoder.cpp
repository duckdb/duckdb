#include "catch.hpp"
#include "parquet_dbp_decoder.hpp"

using namespace duckdb;

namespace {

void WriteVarint(vector<uint8_t> &bytes, uint64_t value) {
	while (value >= 128) {
		bytes.push_back(static_cast<uint8_t>(value) | 128);
		value >>= 7;
	}
	bytes.push_back(static_cast<uint8_t>(value));
}

void WriteZigzag(vector<uint8_t> &bytes, int64_t value) {
	WriteVarint(bytes, (static_cast<uint64_t>(value) << 1) ^ (value < 0 ? UINT64_MAX : 0));
}

uint64_t Residual(idx_t index, uint8_t width) {
	const uint64_t values[] = {0, UINT64_MAX, 1, uint64_t(1) << 63};
	const auto mask = width == 64 ? UINT64_MAX : (uint64_t(1) << width) - 1;
	return values[index % 4] & mask;
}

// Pack a fixed residual pattern independently of DuckDB's encoder and bitpacking primitives.
vector<uint8_t> EncodeDeltasWithWidths(idx_t count, idx_t miniblock_size, const uint8_t miniblock_widths[4],
                                       int64_t first, int64_t delta) {
	vector<uint8_t> bytes;
	WriteVarint(bytes, miniblock_size * 4);
	WriteVarint(bytes, 4);
	WriteVarint(bytes, count);
	WriteZigzag(bytes, first);
	for (idx_t offset = 1; offset < count;) {
		WriteZigzag(bytes, delta);
		for (idx_t i = 0; i < 4; i++) {
			bytes.push_back(offset + i * miniblock_size < count ? miniblock_widths[i] : 0);
		}
		for (idx_t miniblock = 0; miniblock < 4 && offset < count; miniblock++) {
			const auto width = miniblock_widths[miniblock];
			const auto start = bytes.size();
			bytes.resize(start + miniblock_size * width / 8, 0);
			for (idx_t i = 0; i < miniblock_size; i++) {
				const auto residual = offset + i < count ? Residual(offset + i - 1, width) : 0;
				for (idx_t bit = 0; bit < width; bit++) {
					const auto position = i * width + bit;
					bytes[start + position / 8] |= ((residual >> bit) & 1) << (position % 8);
				}
			}
			offset += miniblock_size;
		}
	}
	return bytes;
}

vector<uint8_t> EncodeDeltas(idx_t count, idx_t miniblock_size, uint8_t width, int64_t first, int64_t delta) {
	const uint8_t widths[4] = {width, width, width, width};
	return EncodeDeltasWithWidths(count, miniblock_size, widths, first, delta);
}

template <class T>
void CheckIntegerBatchesWithWidths(idx_t count, idx_t miniblock_size, const uint8_t miniblock_widths[4], int64_t first,
                                   int64_t delta) {
	auto bytes = EncodeDeltasWithWidths(count, miniblock_size, miniblock_widths, first, delta);
	vector<T> expected;
	auto value = static_cast<uint64_t>(first);
	expected.push_back(static_cast<T>(value));
	for (idx_t i = 1; i < count; i++) {
		const auto width = miniblock_widths[((i - 1) / miniblock_size) % 4];
		value += static_cast<uint64_t>(delta) + Residual(i - 1, width);
		expected.push_back(static_cast<T>(value));
	}
	const idx_t requests[] = {1, 3, 4, 5, 31, 32, 33, 127, 128, 129, 2048};
	// The first GetBatch returns the header value and can reconstruct grouped deltas in the same call.
	for (idx_t first_read : {idx_t(5), idx_t(129), count}) {
		if (first_read > count) {
			continue;
		}
		DbpDecoder decoder(bytes.data(), bytes.size());
		auto output = make_unsafe_uniq_array<T>(count);
		decoder.GetBatch<T>(data_ptr_cast(output.get()), first_read);
		decoder.GetBatch<T>(data_ptr_cast(output.get() + first_read), count - first_read);
		for (idx_t i = 0; i < count; i++) {
			REQUIRE(output[i] == expected[i]);
		}
		decoder.Finalize();
		REQUIRE(decoder.BytesConsumed() == bytes.size());
	}
	for (bool skip : {false, true}) {
		DbpDecoder decoder(bytes.data(), bytes.size());
		auto output = make_unsafe_uniq_array<T>(count);
		REQUIRE(decoder.TotalValues() == count);
		idx_t offset = 0;
		idx_t request = 0;
		while (offset < count) {
			decoder.GetBatch<T>(data_ptr_cast(output.get()), 0);
			decoder.Skip<T>(0);
			const auto size = MinValue(requests[request % 11], count - offset);
			if (skip && request % 3 == 0) {
				decoder.Skip<T>(size);
			} else {
				decoder.GetBatch<T>(data_ptr_cast(output.get()), size);
				for (idx_t i = 0; i < size; i++) {
					REQUIRE(output[i] == expected[offset + i]);
				}
			}
			offset += size;
			request++;
		}
		REQUIRE_THROWS(decoder.Skip<T>(1));
		decoder.Finalize();
		REQUIRE(decoder.BytesConsumed() == bytes.size());
	}
}

template <class T>
void CheckIntegerBatches(idx_t count, idx_t miniblock_size, uint8_t width, int64_t first, int64_t delta) {
	const uint8_t widths[4] = {width, width, width, width};
	CheckIntegerBatchesWithWidths<T>(count, miniblock_size, widths, first, delta);
}

template <class T>
void CheckRoundedBatches(int64_t first) {
	auto bytes = EncodeDeltas(37, 32, 0, first, 1);
	DbpDecoder decoder(bytes.data(), bytes.size());
	auto output = make_unsafe_uniq_array<T>(37);
	decoder.GetBatch<T>(data_ptr_cast(output.get()), 17);
	decoder.Skip<T>(3);
	decoder.GetBatch<T>(data_ptr_cast(output.get() + 17), 17);
	for (idx_t i = 0; i < 34; i++) {
		REQUIRE(output[i] == static_cast<T>(first));
	}
}

} // namespace

TEST_CASE("Parquet delta reconstruction preserves integer wraparound across batches and skips",
          "[parquet][dbp_decoder]") {
	for (idx_t miniblock_size : {32, 128, 512}) {
		for (uint8_t width : {0, 1, 2, 31, 32, 33, 63, 64}) {
			for (idx_t count : {1, 4, 5, 32, 33, 128, 129, 259, 2053}) {
				CAPTURE(miniblock_size, width, count);
				CheckIntegerBatches<int32_t>(count, miniblock_size, width, INT32_MAX - 1, 1);
				CheckIntegerBatches<uint32_t>(count, miniblock_size, width, UINT32_MAX - 1, 1);
				CheckIntegerBatches<int64_t>(count, miniblock_size, width, INT64_MAX - 1, 1);
				CheckIntegerBatches<uint64_t>(count, miniblock_size, width, -2, 1);
				CheckIntegerBatches<int32_t>(count, miniblock_size, width, INT32_MIN + 1, -2);
				CheckIntegerBatches<int64_t>(count, miniblock_size, width, INT64_MIN + 1, -2);
			}
		}
	}
}

TEST_CASE("Parquet delta reconstruction handles mixed zero and non-zero miniblock widths", "[parquet][dbp_decoder]") {
	const uint8_t patterns[][4] = {{0, 0, 0, 0}, {0, 4, 0, 17}, {4, 0, 32, 0}, {0, 63, 64, 0}};
	for (idx_t miniblock_size : {32, 128}) {
		for (const auto &widths : patterns) {
			for (idx_t count : {1, 33, 129, 259, 600}) {
				CAPTURE(miniblock_size, count);
				CheckIntegerBatchesWithWidths<int32_t>(count, miniblock_size, widths, 42, 0);
				CheckIntegerBatchesWithWidths<uint32_t>(count, miniblock_size, widths, UINT32_MAX - 5, 3);
				CheckIntegerBatchesWithWidths<int64_t>(count, miniblock_size, widths, 42, 0);
				CheckIntegerBatchesWithWidths<uint64_t>(count, miniblock_size, widths, -10, 7);
			}
		}
	}
}

TEST_CASE("Parquet delta reconstruction preserves scalar conversions", "[parquet][dbp_decoder]") {
	CheckRoundedBatches<float>(int64_t(1) << 24);
	CheckRoundedBatches<double>(int64_t(1) << 53);

	auto bytes = EncodeDeltas(9, 32, 0, 2, -1);
	DbpDecoder decoder(bytes.data(), bytes.size());
	auto output = make_unsafe_uniq_array<bool>(9);
	decoder.GetBatch<bool>(data_ptr_cast(output.get()), 9);
	for (idx_t i = 0; i < 9; i++) {
		REQUIRE(output[i] == (i == 0 || i % 2 == 1));
	}
}
