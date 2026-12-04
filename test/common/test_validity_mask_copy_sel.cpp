////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#include "catch.hpp"
#include "duckdb/common/types/selection_vector.hpp"
#include "duckdb/common/types/validity_mask.hpp"

#include <random>

namespace duckdb {

namespace {

constexpr idx_t COPY_ROWS = 5 * ValidityMask::BITS_PER_VALUE + 9;

ValidityMask MakeMask(bool allocated, std::mt19937_64 &rng, uint64_t null_per_8) {
	ValidityMask mask(COPY_ROWS);
	if (!allocated) {
		return mask;
	}
	mask.Initialize(COPY_ROWS);
	for (idx_t row = 0; row < COPY_ROWS; row++) {
		if (rng() % 8 < null_per_8) {
			mask.SetInvalid(row);
		}
	}
	return mask;
}

void Check(bool source_allocated, bool target_allocated, uint64_t null_per_8, idx_t source_offset, idx_t target_offset,
           idx_t count, int order, std::mt19937_64 &rng) {
	auto source = MakeMask(source_allocated, rng, null_per_8);
	auto target = MakeMask(target_allocated, rng, 3);
	auto expected = MakeMask(false, rng, 0);
	if (target.IsMaskSet()) {
		expected.Initialize(COPY_ROWS);
		for (idx_t row = 0; row < COPY_ROWS; row++) {
			expected.Set(row, target.RowIsValid(row));
		}
	}
	SelectionVector sel(COPY_ROWS);
	for (idx_t i = 0; i < COPY_ROWS; i++) {
		const auto source_idx = order == 0 ? rng() % COPY_ROWS : order == 1 ? COPY_ROWS - 1 - i : (i / 3) * 3;
		sel.set_index(i, source_idx);
	}
	for (idx_t i = 0; i < count; i++) {
		expected.Set(target_offset + i, source.RowIsValid(sel.get_index(source_offset + i)));
	}
	target.CopySel(source, sel, source_offset, target_offset, count);
	REQUIRE(target.IsMaskSet() == expected.IsMaskSet());
	for (idx_t row = 0; row < COPY_ROWS; row++) {
		REQUIRE(target.RowIsValid(row) == expected.RowIsValid(row));
	}
}

} // namespace

TEST_CASE("CopySel through a selection copies the validity of every selected row", "[validity]") {
	std::mt19937_64 rng(42);
	for (const bool source_allocated : {false, true}) {
		for (const bool target_allocated : {false, true}) {
			for (const uint64_t null_per_8 : {uint64_t(0), uint64_t(1), uint64_t(4), uint64_t(8)}) {
				for (const idx_t source_offset : {idx_t(0), idx_t(5), idx_t(64)}) {
					for (const idx_t target_offset : {idx_t(0), idx_t(1), idx_t(63), idx_t(64), idx_t(70)}) {
						for (const idx_t count : {idx_t(0), idx_t(1), idx_t(63), idx_t(64), idx_t(65), idx_t(200)}) {
							for (const int order : {0, 1, 2}) {
								Check(source_allocated, target_allocated, null_per_8, source_offset, target_offset,
								      count, order, rng);
							}
						}
					}
				}
			}
		}
	}
}

} // namespace duckdb
