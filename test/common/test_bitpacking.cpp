#include "catch.hpp"
#include "duckdb/common/bitpacking.hpp"
#include "duckdb/common/vector.hpp"

namespace duckdb {

namespace {

template <class T, class WORD>
void CheckBitpackingLayout(idx_t groups) {
	const auto count = groups * BitpackingPrimitives::BITPACKING_ALGORITHM_GROUP_SIZE;
	constexpr idx_t WORD_BITS = sizeof(WORD) * 8;
	vector<T> values(count);
	vector<T> decoded(count);
	for (bitpacking_width_t width = 0; width <= sizeof(T) * 8; width++) {
		for (idx_t i = 0; i < count; i++) {
			values[i] = T((i + 1) * UINT64_C(0x9e3779b97f4a7c15));
		}
		CAPTURE(groups);
		CAPTURE(width);
		vector<WORD> words(count * sizeof(T) / sizeof(WORD), 0);
		for (idx_t i = 0; i < count; i++) {
			for (idx_t bit = 0; bit < width; bit++) {
				const auto pos = i * width + bit;
				words[pos / WORD_BITS] |= WORD(((values[i] >> bit) & 1U) << (pos % WORD_BITS));
			}
		}
		const auto size = BitpackingPrimitives::GetRequiredSize(count, width);
		vector<uint8_t> packed(size + 2, 0xa5);
		auto data = packed.data() + 1;
		BitpackingPrimitives::PackBuffer(data, values.data(), count, width);
		REQUIRE(packed[0] == 0xa5);
		REQUIRE(packed.back() == 0xa5);
		REQUIRE(std::memcmp(words.data(), data, size) == 0);

		const T frame = NumericLimits<T>::Maximum() - 7;
		const T mask = width ? T(NumericLimits<T>::Maximum() >> (sizeof(T) * 8 - width)) : T(0);
		BitpackingPrimitives::UnPackBufferWithFrame<T>(data_ptr_cast(decoded.data()), data, count, width, frame);
		for (idx_t i = 0; i < count; i++) {
			values[i] = T((values[i] & mask) + frame);
		}
		REQUIRE(decoded == values);
	}
}

} // namespace

TEST_CASE("Bitpacking preserves native packed words at every width", "[bitpacking]") {
	for (idx_t groups : {1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 63, 64, 65}) {
		CheckBitpackingLayout<uint8_t, uint8_t>(groups);
		CheckBitpackingLayout<uint16_t, uint16_t>(groups);
		CheckBitpackingLayout<uint32_t, uint32_t>(groups);
		CheckBitpackingLayout<uint64_t, uint32_t>(groups);
	}
}

} // namespace duckdb
