#include "catch.hpp"
#include "duckdb/common/types/selection_vector.hpp"
#include "duckdb/common/types/validity_mask.hpp"

#include <random>

using namespace duckdb; // NOLINT

namespace {

ValidityMask MakeMask(idx_t rows, std::mt19937_64 &rng, uint64_t nulls_per_8 = 4) {
	ValidityMask mask(rows);
	mask.Initialize(rows);
	for (idx_t row = 0; row < rows; row++) {
		if (rng() % 8 < nulls_per_8) {
			mask.SetInvalid(row);
		}
	}
	return mask;
}

void CheckSliceInPlace(const ValidityMask &source, const ValidityMask &initial_target, idx_t target_offset,
                       idx_t source_offset, idx_t count) {
	const auto target_rows = initial_target.Capacity();
	ValidityMask target(initial_target, target_rows);
	target.SliceInPlace(source, target_offset, source_offset, count);
	if (initial_target.CannotHaveNull() && (count == 0 || source.CannotHaveNull())) {
		REQUIRE(target.CannotHaveNull());
	}
	for (idx_t row = 0; row < target_rows; row++) {
		const bool expected = (row >= target_offset && row < target_offset + count)
		                          ? source.RowIsValid(source_offset + (row - target_offset))
		                          : initial_target.RowIsValid(row);
		REQUIRE(target.RowIsValid(row) == expected);
	}
}

} // namespace

TEST_CASE("SliceInPlace matches a per-row copy at any offsets", "[validity]") {
	constexpr idx_t MASK_ROWS = 4 * ValidityMask::BITS_PER_VALUE + 9;
	std::mt19937_64 rng(42);
	const ValidityMask sources[] = {ValidityMask(MASK_ROWS), MakeMask(MASK_ROWS, rng, 0), MakeMask(MASK_ROWS, rng, 4),
	                                MakeMask(MASK_ROWS, rng, 8)};
	const ValidityMask targets[] = {ValidityMask(MASK_ROWS), MakeMask(MASK_ROWS, rng, 3)};
	const idx_t offsets[] = {0, 1, 5, 63, 64, 65};
	const idx_t counts[] = {0, 1, 10, 63, 64, 65, 129};
	for (const auto &source : sources) {
		for (const auto &target : targets) {
			for (const auto source_offset : offsets) {
				for (const auto target_offset : offsets) {
					for (const auto count : counts) {
						CheckSliceInPlace(source, target, target_offset, source_offset, count);
					}
				}
			}
		}
	}
}

TEST_CASE("SliceInPlace from a mask onto itself at the same offset", "[validity]") {
	constexpr idx_t MASK_ROWS = 2 * ValidityMask::BITS_PER_VALUE + 9;
	std::mt19937_64 rng(42);
	const auto initial = MakeMask(MASK_ROWS, rng);
	const idx_t offsets[] = {0, 1, 64, 65};
	for (const auto offset : offsets) {
		ValidityMask mask(initial, MASK_ROWS);
		mask.SliceInPlace(mask, offset, offset, MASK_ROWS - offset);
		for (idx_t row = 0; row < MASK_ROWS; row++) {
			REQUIRE(mask.RowIsValid(row) == initial.RowIsValid(row));
		}
	}
}

TEST_CASE("SliceInPlace up to the end of the source and target buffers", "[validity]") {
	std::mt19937_64 rng(42);
	const idx_t capacities[] = {1, 63, 64, 128, 129};
	const idx_t offsets[] = {0, 1, 63, 64, 65};
	for (const auto source_rows : capacities) {
		const auto source = MakeMask(source_rows, rng);
		for (const auto source_offset : offsets) {
			if (source_offset > source_rows) {
				continue;
			}
			const auto count = source_rows - source_offset;
			for (const auto target_offset : offsets) {
				const auto target = MakeMask(target_offset + count, rng);
				CheckSliceInPlace(source, target, target_offset, source_offset, count);
			}
		}
	}
}

TEST_CASE("ValidityArray packs boolean lanes in order and clears tail padding", "[validity]") {
	for (idx_t count : {0, 1, 31, 32, 33, 63, 64, 65, 96, 129}) {
		auto storage = make_unsafe_uniq_array<bool>(count + 1);
		auto values = storage.get() + 1;
		for (idx_t i = 0; i < count; ++i) {
			values[i] = i % 3 == 0;
		}
		ValidityArray array;
		array.Initialize(values, count);
		ValidityMask packed;
		array.Pack(packed, count);
		REQUIRE(packed.Capacity() == count);
		for (idx_t i = 0; i < count; ++i) {
			REQUIRE(packed.RowIsValid(i) == values[i]);
		}
		const auto tail = count % ValidityMask::BITS_PER_VALUE;
		if (tail) {
			REQUIRE((packed.GetValidityEntry(count / ValidityMask::BITS_PER_VALUE) >> tail) == 0);
		}
	}

	ValidityArray all_valid;
	ValidityMask packed(64);
	packed.SetInvalid(0);
	all_valid.Pack(packed, 19);
	REQUIRE(packed.Capacity() == 19);
	REQUIRE(packed.CannotHaveNull());
}

TEST_CASE("Unaligned identity CopySel preserves a lazy destination and surrounding rows", "[validity]") {
	ValidityMask source(192), target(192);
	source.SetInvalid(0);
	SelectionVector identity;
	target.CopySel(source, identity, 5, 17, 133);
	REQUIRE(target.CannotHaveNull());

	source.SetInvalid(137);
	target.CopySel(source, identity, 5, 17, 133);
	REQUIRE_FALSE(target.RowIsValid(149));
	REQUIRE(target.CountValid(192) == 191);

	target.SetInvalid(16);
	target.SetInvalid(150);
	target.CopySel(source, identity, 5, 17, 133);
	for (idx_t i = 0; i < target.Capacity(); ++i) {
		REQUIRE(target.RowIsValid(i) == (i != 16 && i != 149 && i != 150));
	}
}

TEST_CASE("Unaligned identity CopySel retains row order for shared bitmap storage", "[validity]") {
	constexpr idx_t size = 192;
	std::mt19937_64 rng(54);
	for (bool borrowed : {false, true}) {
		auto source = MakeMask(size, rng);
		ValidityMask target = borrowed ? ValidityMask(source.GetData(), size) : source;
		ValidityMask expected(source, size);
		for (idx_t i = 0; i < 129; ++i) {
			expected.Set(17 + i, expected.RowIsValid(5 + i));
		}
		SelectionVector identity;
		target.CopySel(source, identity, 5, 17, 129);
		for (idx_t i = 0; i < size; ++i) {
			REQUIRE(target.RowIsValid(i) == expected.RowIsValid(i));
		}
	}
}

TEST_CASE("Unaligned identity CopySel can read a borrowed view of a cached bitmap", "[validity]") {
	constexpr idx_t size = 130;
	if (ValidityMask::ValidityMaskSize(size) > ValidityMask::STANDARD_MASK_SIZE) {
		return;
	}
	ValidityMask target(size);
	target.SetInvalid(1);
	ValidityMask source(target.GetData(), size);
	target.ResetForCache(size);
	SelectionVector identity;
	target.CopySel(source, identity, 1, 66, 64);
	REQUIRE_FALSE(target.RowIsValid(66));
	REQUIRE(target.CountValid(size) == size - 1);
}

TEST_CASE("Test ValidityMask::CheckAllValid on a range", "[validity]") {
	constexpr idx_t ROWS = 200;
	const vector<idx_t> positions {0, 1, 31, 63, 64, 65, 127, 128, 129, 191, 192, 199};
	const ValidityMask no_nulls(ROWS);
	for (auto null_row : positions) {
		ValidityMask mask(ROWS);
		mask.SetInvalid(null_row);
		bool all_correct = true;
		for (idx_t from = 0; from <= ROWS; from++) {
			for (idx_t to = 0; to <= ROWS; to++) {
				const bool contains_null = from <= null_row && null_row < to;
				all_correct = all_correct && mask.CheckAllValid(to, from) == !contains_null;
				all_correct = all_correct && no_nulls.CheckAllValid(to, from);
			}
		}
		REQUIRE(all_correct);
	}
}
