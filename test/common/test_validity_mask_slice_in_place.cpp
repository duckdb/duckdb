#include "catch.hpp"
#include "duckdb/common/types/validity_mask.hpp"

#include <random>

using namespace duckdb; // NOLINT

namespace {

constexpr idx_t MASK_ROWS = 5 * ValidityMask::BITS_PER_VALUE + 9;

ValidityMask MakeMask(idx_t rows, bool allocated, std::mt19937_64 &rng, uint64_t nulls_per_8) {
	ValidityMask mask(rows);
	if (!allocated) {
		return mask;
	}
	mask.Initialize(rows);
	for (idx_t row = 0; row < rows; row++) {
		if (rng() % 8 < nulls_per_8) {
			mask.SetInvalid(row);
		}
	}
	return mask;
}

void CheckSliceInPlace(bool source_allocated, bool target_allocated, uint64_t nulls_per_8, idx_t source_rows,
                       idx_t source_offset, idx_t target_rows, idx_t target_offset, idx_t count, std::mt19937_64 &rng) {
	auto source = MakeMask(source_rows, source_allocated, rng, nulls_per_8);
	auto target = MakeMask(target_rows, target_allocated, rng, 3);
	duckdb::vector<bool> expected(target_rows);
	for (idx_t row = 0; row < target_rows; row++) {
		expected[row] = target.RowIsValid(row);
	}
	for (idx_t i = 0; i < count; i++) {
		expected[target_offset + i] = source.RowIsValid(source_offset + i);
	}
	target.SliceInPlace(source, target_offset, source_offset, count);
	for (idx_t row = 0; row < target_rows; row++) {
		REQUIRE(target.RowIsValid(row) == expected[row]);
	}
}

} // namespace

TEST_CASE("SliceInPlace matches a per-row copy at any offsets", "[validity]") {
	std::mt19937_64 rng(42);
	const idx_t offsets[] = {0, 1, 5, 63, 64, 65, 70};
	const idx_t counts[] = {0, 1, 10, 63, 64, 65, 129, 200};
	for (const bool source_allocated : {false, true}) {
		for (const bool target_allocated : {false, true}) {
			for (const uint64_t nulls_per_8 : {uint64_t(0), uint64_t(4), uint64_t(8)}) {
				for (const auto source_offset : offsets) {
					for (const auto target_offset : offsets) {
						for (const auto count : counts) {
							INFO("source_allocated=" << source_allocated << " target_allocated=" << target_allocated
							                         << " nulls_per_8=" << nulls_per_8
							                         << " source_offset=" << source_offset
							                         << " target_offset=" << target_offset << " count=" << count);
							CheckSliceInPlace(source_allocated, target_allocated, nulls_per_8, MASK_ROWS, source_offset,
							                  MASK_ROWS, target_offset, count, rng);
						}
					}
				}
			}
		}
	}
}

TEST_CASE("SliceInPlace up to the end of the source and target buffers", "[validity]") {
	std::mt19937_64 rng(42);
	const idx_t capacities[] = {64, 128, 129, 191, 192};
	const idx_t offsets[] = {0, 1, 5, 63, 64, 65};
	for (const bool source_allocated : {false, true}) {
		for (const bool target_allocated : {false, true}) {
			for (const auto source_rows : capacities) {
				for (const auto source_offset : offsets) {
					if (source_offset >= source_rows) {
						continue;
					}
					const auto count = source_rows - source_offset;
					for (const auto target_offset : offsets) {
						INFO("source_allocated=" << source_allocated << " target_allocated=" << target_allocated
						                         << " source_rows=" << source_rows << " source_offset=" << source_offset
						                         << " target_offset=" << target_offset);
						CheckSliceInPlace(source_allocated, target_allocated, 4, source_rows, source_offset,
						                  target_offset + count, target_offset, count, rng);
					}
				}
			}
		}
	}
}

TEST_CASE("SliceInPlace from an all-valid source at an unaligned source offset", "[validity]") {
	ValidityMask target(128);
	target.SetInvalid(0);
	target.SetInvalid(5);
	ValidityMask source(128);
	REQUIRE(source.CannotHaveNull());
	target.SliceInPlace(source, 0, 1, 10);
	for (idx_t row = 0; row < 10; row++) {
		REQUIRE(target.RowIsValid(row));
	}

	ValidityMask empty_target(128);
	empty_target.SetInvalid(3);
	ValidityMask nullable_source(128);
	nullable_source.SetInvalid(127);
	empty_target.SliceInPlace(nullable_source, 0, 127, 0);
	REQUIRE(!empty_target.RowIsValid(3));
	REQUIRE(empty_target.RowIsValid(0));
}

TEST_CASE("SliceInPlace with zero rows does not allocate the target", "[validity]") {
	ValidityMask source(128);
	source.SetInvalid(1);
	for (const idx_t offset : {idx_t(0), idx_t(1), idx_t(64), idx_t(65)}) {
		ValidityMask target(128);
		target.SliceInPlace(source, offset, offset, 0);
		REQUIRE(target.CannotHaveNull());
	}
}
