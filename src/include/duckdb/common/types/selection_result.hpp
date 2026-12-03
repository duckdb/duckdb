//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/types/selection_result.hpp
//
//
//===----------------------------------------------------------------------===//
#pragma once

#include "duckdb/common/bit_utils.hpp"
#include "duckdb/common/types/selection_vector.hpp"
#include "duckdb/common/types/validity_mask.hpp"
#include "duckdb/common/vector_size.hpp"

#include <cstring>

namespace duckdb {

//! The rows a filter selected: an index selection, or a bitmap over the first span rows of a vector.
//! Filters combine bitmaps word-wise; Flattened() emits the indices, the only form that leaves the filter.
class SelectionResult {
public:
	static constexpr idx_t MAX_SPAN = STANDARD_VECTOR_SIZE;
	static constexpr idx_t WORDS = (MAX_SPAN + 63) / 64;

public:
	bool IsBitmap() const {
		return is_bitmap;
	}
	//! Whether rows are deselected at all; an unset result is the identity
	bool IsSet() const {
		return is_bitmap || indices.IsSet();
	}
	//! Start from an index selection, or from the identity when it is unset
	void Initialize(const SelectionVector &sel) {
		is_bitmap = false;
		indices.Initialize(sel);
	}
	void Reset() {
		is_bitmap = false;
		indices = SelectionVector();
	}
	//! Whether a bitmap can be applied without converting indices: the identity, or already a bitmap
	bool AcceptsBitmap() const {
		return !indices.IsSet();
	}
	//! AND a bitmap over the first span rows into the count selected rows, returning the surviving count
	idx_t Apply(const validity_t *other, idx_t count, idx_t span_p) {
		D_ASSERT(AcceptsBitmap() && span_p <= MAX_SPAN && count <= span_p);
		const idx_t words = ValidityMask::EntryCount(span_p);
		if (!is_bitmap) {
			is_bitmap = true;
			span = span_p;
			memcpy(bitmap, other, words * sizeof(validity_t));
			if (count < span) {
				// the identity covered only the first count rows
				const idx_t first_clear = count / 64;
				bitmap[first_clear] &= (validity_t(1) << (count % 64)) - 1;
				memset(bitmap + first_clear + 1, 0, (words - first_clear - 1) * sizeof(validity_t));
			}
			return Count(bitmap, span);
		}
		D_ASSERT(span == span_p);
		return Combine<false>(other, span, bitmap);
	}
	//! AND (or OR) the other bitmap over the first count rows into this one, returning the surviving count
	template <bool IS_OR>
	static idx_t Combine(const validity_t *other, idx_t count, validity_t *__restrict bitmap) {
		for (idx_t w = 0; w < ValidityMask::EntryCount(count); w++) {
			bitmap[w] = IS_OR ? (bitmap[w] | other[w]) : (bitmap[w] & other[w]);
		}
		return Count(bitmap, count);
	}
	//! The set bits over the first count rows
	static idx_t Count(const validity_t *bitmap, idx_t count) {
		idx_t total = 0;
		for (idx_t w = 0; w < ValidityMask::EntryCount(count); w++) {
			total += CountOnes<validity_t>::Count(bitmap[w]);
		}
		return total;
	}
	//! Emit the index selection; a bitmap is written once into an owned buffer
	SelectionVector &Flattened(idx_t count) {
		if (!is_bitmap) {
			return indices;
		}
		if (!owned) {
			owned = make_buffer<SelectionData>(MAX_SPAN);
		}
		array_ptr<sel_t> out(reinterpret_cast<sel_t *>(owned->owned_data.get()), MAX_SPAN);
		const auto emitted = SelectionVector::SelectFromBitmap(bitmap, span, count, out);
		(void)emitted;
		D_ASSERT(emitted == count);
		indices.Initialize(owned);
		is_bitmap = false;
		return indices;
	}

private:
	SelectionVector indices;
	//! Buffer the bitmap is emitted into; never an input selection
	buffer_ptr<SelectionData> owned;
	validity_t bitmap[WORDS];
	idx_t span = 0;
	bool is_bitmap = false;
};

} // namespace duckdb
