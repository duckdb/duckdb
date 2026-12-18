#include "duckdb/common/types/selection_vector.hpp"
#include "duckdb/common/types/validity_mask.hpp"

#include "duckdb/common/printer.hpp"
#include "duckdb/common/to_string.hpp"
#include "duckdb/common/algorithm.hpp"
#include "duckdb/common/autovec.hpp"
#include "duckdb/common/bit_utils.hpp"

namespace duckdb {

SelectionData::SelectionData(idx_t count) {
	owned_data = Allocator::DefaultAllocator().Allocate(MaxValue<idx_t>(count, 1) * sizeof(sel_t));
#ifdef DEBUG
	auto data_ptr = reinterpret_cast<sel_t *>(owned_data.get());
	for (idx_t i = 0; i < count; i++) {
		data_ptr[i] = std::numeric_limits<sel_t>::max();
	}
#endif
}

namespace {
struct BooleanSelectionTable {
	sel_t positions[256][8] {};
	uint8_t counts[256] {};

	constexpr BooleanSelectionTable() {
		for (idx_t mask = 0; mask < 256; mask++) {
			for (idx_t bit = 0; bit < 8; bit++) {
				if (mask & (1U << bit)) {
					positions[mask][counts[mask]++] = static_cast<sel_t>(bit);
				}
			}
		}
	}
};

constexpr BooleanSelectionTable BOOLEAN_SELECTION_TABLE;

struct SelectedBooleanValues {
	const bool *matches;
	const sel_t *selection;

	bool operator[](idx_t index) const {
		return matches[selection[index]];
	}
	SelectedBooleanValues operator+(idx_t offset) const {
		return {matches, selection + offset};
	}
};

//! Pack up to 64 booleans into a word; the bits past count are clear
inline uint64_t PackBooleans(const bool *matches, idx_t count) {
	return AutoVec::PackBooleanWord(matches, count);
}

//! Gathered booleans pack a byte at a time straight from their loads: staging them first would be a second pass
inline uint64_t PackBooleans(SelectedBooleanValues matches, idx_t count) {
	uint64_t word = 0;
	idx_t i = 0;
	for (; i + 8 <= count; i += 8) {
		uint64_t chunk = 0;
		for (idx_t j = 0; j < 8; j++) {
			chunk |= uint64_t(matches[i + j]) << (j * 8);
		}
		word |= uint64_t(uint8_t((chunk * 0x0102040810204080ULL) >> 56)) << i;
	}
	for (; i < count; i++) {
		word |= uint64_t(matches[i]) << i;
	}
	return word;
}

inline void WriteBooleanSelection(sel_t *result, sel_t base, uint8_t mask) {
	// Stage the positions so the compiler can vectorize the writes.
	sel_t positions[8];
	for (idx_t j = 0; j < 8; j++) {
		positions[j] = base + BOOLEAN_SELECTION_TABLE.positions[mask][j];
	}
	memcpy(result, positions, sizeof(positions));
}

//! Write the positions of the set bits of a word over its first count rows: by ctz when sparse, else a byte at
//! a time through the table. Full bytes write eight slots within the count rows; the ragged tail goes bit by bit.
template <bool FULL_WORD>
inline idx_t EmitWord(uint64_t word, idx_t count, sel_t base, sel_t *result, bool sparse) {
	idx_t result_count = 0;
	if (sparse) {
		while (word) {
			result[result_count++] = base + UnsafeNumericCast<sel_t>(CountZeros<uint64_t>::Trailing(word));
			word &= word - 1;
		}
		return result_count;
	}
	const idx_t bytes = FULL_WORD ? 8 : count / 8; // a constant trip count unrolls
	for (idx_t b = 0; b < bytes; b++) {
		const auto mask = static_cast<uint8_t>(word >> (b * 8));
		WriteBooleanSelection(result + result_count, base + UnsafeNumericCast<sel_t>(b * 8), mask);
		result_count += BOOLEAN_SELECTION_TABLE.counts[mask];
	}
	for (idx_t i = bytes * 8; !FULL_WORD && i < count; i++) {
		result[result_count] = base + UnsafeNumericCast<sel_t>(i);
		result_count += (word >> i) & 1;
	}
	return result_count;
}

//! Write the positions of the selected set bits of a bitmap over count rows, deciding the emit once per call
inline idx_t EmitBitmap(const uint64_t *bitmap, idx_t count, idx_t selected, sel_t base, sel_t *result) {
	const bool sparse = selected * 8 < count;
	idx_t result_count = 0;
	idx_t i = 0;
	for (; i + 64 <= count; i += 64) {
		result_count +=
		    EmitWord<true>(bitmap[i / 64], 64, base + UnsafeNumericCast<sel_t>(i), result + result_count, sparse);
	}
	if (i < count) {
		result_count += EmitWord<false>(bitmap[i / 64], count - i, base + UnsafeNumericCast<sel_t>(i),
		                                result + result_count, sparse);
	}
	return result_count;
}

//! Select from booleans a batch at a time: pack the batch into a bitmap, then emit it like any other bitmap
template <class T>
inline idx_t SelectFromBooleanWords(T matches, idx_t count, sel_t *true_result, sel_t *false_result, idx_t offset) {
	constexpr idx_t BATCH = 2048;
	idx_t true_count = 0;
	for (idx_t start = 0; start < count; start += BATCH) {
		const auto n = MinValue<idx_t>(BATCH, count - start);
		uint64_t bitmap[BATCH / 64];
		idx_t selected = 0;
		for (idx_t i = 0; i < n; i += 64) {
			bitmap[i / 64] = PackBooleans(matches + start + i, MinValue<idx_t>(64, n - i));
			selected += CountOnes<uint64_t>::Count(bitmap[i / 64]);
		}
		const auto base = UnsafeNumericCast<sel_t>(offset + start);
		if (true_result) {
			EmitBitmap(bitmap, n, selected, base, true_result + true_count);
		}
		if (false_result) {
			for (idx_t i = 0; i < n; i += 64) {
				const auto valid = n - i < 64 ? (uint64_t(1) << (n - i)) - 1 : ~uint64_t(0);
				bitmap[i / 64] = ~bitmap[i / 64] & valid;
			}
			EmitBitmap(bitmap, n, n - selected, base, false_result + (start - true_count));
		}
		true_count += selected;
	}
	return true_count;
}
} // namespace

void SelectionVector::AppendFromMask(idx_t &result_count, idx_t offset, uint64_t mask, idx_t count) {
	D_ASSERT(count <= ValidityMask::BITS_PER_VALUE);
	D_ASSERT(result_count <= Capacity());
	const auto valid_bits = ValidityMask::EntryWithValidBits(count);
	mask &= valid_bits;
	if (!mask) {
		return;
	}
	if (mask == valid_bits) {
		for (idx_t i = 0; i < count; ++i) {
			set_index(result_count++, offset + i);
		}
		return;
	}
	if (count == ValidityMask::BITS_PER_VALUE && Capacity() - result_count >= count) {
		for (idx_t i = 0; i < ValidityMask::BITS_PER_VALUE; i += 8) {
			const auto byte = static_cast<uint8_t>(mask);
			WriteBooleanSelection(data() + result_count, UnsafeNumericCast<sel_t>(offset + i), byte);
			result_count += BOOLEAN_SELECTION_TABLE.counts[byte];
			mask >>= 8;
		}
		return;
	}
	while (mask) {
		set_index(result_count++, offset + CountZeros<uint64_t>::Trailing(mask));
		mask &= mask - 1;
	}
}

idx_t SelectionVector::SelectFromBoolean(const bool *matches, optional_ptr<const SelectionVector> match_sel,
                                         idx_t count, optional<array_ptr<sel_t>> true_sel,
                                         optional<array_ptr<sel_t>> false_sel, idx_t offset) {
	if (true_sel && DUCKDB_UNLIKELY(count > true_sel->size())) {
		ThrowArrayPtrSubArrayOutOfBounds(0, count, true_sel->size());
	}
	if (false_sel && DUCKDB_UNLIKELY(count > false_sel->size())) {
		ThrowArrayPtrSubArrayOutOfBounds(0, count, false_sel->size());
	}
	const auto indexed = match_sel && match_sel->IsSet();
	if (indexed && DUCKDB_UNLIKELY(count > match_sel->Capacity())) {
		ThrowArrayPtrSubArrayOutOfBounds(0, count, match_sel->Capacity());
	}
	if (count == 0) {
		return 0;
	}
	if (DUCKDB_UNLIKELY(!true_sel && !false_sel)) {
		throw InternalException("SelectFromBoolean requires at least one output selection");
	}
	auto true_result = true_sel ? true_sel->data() : nullptr;
	auto false_result = false_sel ? false_sel->data() : nullptr;
	if (indexed) {
		return SelectFromBooleanWords(SelectedBooleanValues {matches, match_sel->data()}, count, true_result,
		                              false_result, offset);
	}
	return SelectFromBooleanWords(matches, count, true_result, false_result, offset);
}

idx_t SelectionVector::SelectFromBitmap(const uint64_t *bitmap, idx_t count, idx_t selected, array_ptr<sel_t> result) {
	if (DUCKDB_UNLIKELY(count > result.size())) {
		ThrowArrayPtrSubArrayOutOfBounds(0, count, result.size());
	}
	auto out = result.data();
	return EmitBitmap(bitmap, count, selected, 0, out);
}

// LCOV_EXCL_START
string SelectionVector::ToString(idx_t count) const {
	string result = "Selection Vector (" + to_string(count) + ") [";
	for (idx_t i = 0; i < count; i++) {
		if (i != 0) {
			result += ", ";
		}
		result += to_string(get_index(i));
	}
	result += "]";
	return result;
}

void SelectionVector::Sort(idx_t count) {
	std::sort(sel_vector, sel_vector + count);
}

void SelectionVector::ShiftLeft(const idx_t offset, const idx_t count) {
	D_ASSERT(sel_vector);
	D_ASSERT(offset + count <= capacity);
	if (offset == 0) {
		return;
	}
	for (idx_t i = 0; i < count; i++) {
		sel_vector[i] = sel_vector[i + offset];
	}
}

void SelectionVector::Print(idx_t count) const {
	Printer::Print(ToString(count));
}
// LCOV_EXCL_STOP

// Slice allocates a fresh result. The two input selections may share their backing storage.
static void ComposeSelection(const SelectionVector &source, const SelectionVector &sel, sel_t *__restrict result,
                             idx_t count) {
	for (idx_t i = 0; i < count; i++) {
		result[i] = UnsafeNumericCast<sel_t>(source.get_index(sel.get_index(i)));
	}
}

buffer_ptr<SelectionData> SelectionVector::Slice(const SelectionVector &sel, idx_t count) const {
	auto data = make_buffer<SelectionData>(count);
	auto result_ptr = reinterpret_cast<sel_t *>(data->owned_data.get());
	ComposeSelection(*this, sel, result_ptr, count);
	return data;
}

idx_t SelectionVector::SliceInPlace(const SelectionVector &source, idx_t count) {
	for (idx_t i = 0; i < count; ++i) {
		set_index(i, get_index(source.get_index(i)));
	}

	return count;
}

void SelectionVector::Verify(idx_t count, idx_t vector_size) const {
#ifdef DEBUG
	D_ASSERT(vector_size >= 1);
	for (idx_t i = 0; i < count; i++) {
		auto index = get_index(i);
		if (index >= vector_size) {
			throw InternalException(
			    "Provided SelectionVector is invalid, index %d points to %d, which is out of range. "
			    "the valid range (0-%d)",
			    i, index, vector_size - 1);
		}
	}
#endif
}

idx_t SelectionVector::GetAllocationSize() const {
	if (!selection_data) {
		return 0;
	}
	return selection_data->owned_data.GetSize();
}

} // namespace duckdb
