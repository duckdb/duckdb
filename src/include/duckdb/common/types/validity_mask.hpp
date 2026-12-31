//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/types/validity_mask.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/common.hpp"
#include "duckdb/common/to_string.hpp"
#include "duckdb/common/types.hpp"
#include "duckdb/common/vector_size.hpp"

namespace duckdb {
struct SelectionVector;
struct ValidityMask;

template <typename V>
struct TemplatedValidityData {
	static constexpr const idx_t BITS_PER_VALUE = sizeof(V) * 8;
	static constexpr const V MAX_ENTRY = V(~V(0));

public:
	inline explicit TemplatedValidityData(idx_t count)
	    : entry_count(EntryCount(count)), owned_data(make_unsafe_uniq_array_uninitialized<V>(entry_count)) {
		memset(owned_data.get(), 0xff, GetSize());
	}
	inline TemplatedValidityData(const V *validity_mask, idx_t count)
	    : entry_count(EntryCount(count)), owned_data(make_unsafe_uniq_array_uninitialized<V>(entry_count)) {
		D_ASSERT(validity_mask);
		memcpy(owned_data.get(), validity_mask, GetSize());
	}

	V *GetData() {
		return owned_data.get();
	}
	idx_t GetSize() const {
		return entry_count * sizeof(V);
	}

private:
	idx_t entry_count;
	unsafe_unique_array<V> owned_data;

public:
	static inline idx_t EntryCount(idx_t count) {
		return (count + (BITS_PER_VALUE - 1)) / BITS_PER_VALUE;
	}
};

using validity_t = uint64_t;

struct ValidityData : TemplatedValidityData<validity_t> {
public:
	DUCKDB_API explicit ValidityData(idx_t count);
	DUCKDB_API ValidityData(const ValidityMask &original, idx_t count);
};

//! Type used for validity masks
template <typename V>
struct TemplatedValidityMask {
	using ValidityBuffer = TemplatedValidityData<V>;

public:
	static constexpr const idx_t BITS_PER_VALUE = ValidityBuffer::BITS_PER_VALUE;
	static constexpr const idx_t STANDARD_ENTRY_COUNT = (STANDARD_VECTOR_SIZE + (BITS_PER_VALUE - 1)) / BITS_PER_VALUE;
	static constexpr const idx_t STANDARD_MASK_SIZE = STANDARD_ENTRY_COUNT * sizeof(V);

public:
	inline TemplatedValidityMask() : validity_mask(nullptr), capacity(STANDARD_VECTOR_SIZE) {
	}
	inline explicit TemplatedValidityMask(idx_t target_count) : validity_mask(nullptr), capacity(target_count) {
	}
	inline explicit TemplatedValidityMask(V *ptr, idx_t capacity) : validity_mask(ptr), capacity(capacity) {
	}
	TemplatedValidityMask(const TemplatedValidityMask &other) {
		Initialize(other);
	}
	TemplatedValidityMask &operator=(const TemplatedValidityMask &other) {
		if (this != &other) {
			Initialize(other);
		}
		return *this;
	}
	TemplatedValidityMask(TemplatedValidityMask &&) noexcept = default;
	TemplatedValidityMask &operator=(TemplatedValidityMask &&) noexcept = default;

	inline TemplatedValidityMask(const TemplatedValidityMask &original, idx_t count) {
		Copy(original, count);
	}

	static inline idx_t ValidityMaskSize(idx_t count = STANDARD_VECTOR_SIZE) {
		return ValidityBuffer::EntryCount(count) * sizeof(V);
	}
	inline bool CannotHaveNull() const {
		return !validity_mask;
	}
	inline bool CanHaveNull() const {
		return validity_mask;
	}
	//! Deprecated - use CannotHaveNull() instead
	[[deprecated("Use CannotHaveNull() instead")]] inline bool AllValid() const {
		return CannotHaveNull();
	}
	inline bool CheckAllValid(idx_t count) const {
		if (CannotHaveNull() || count == 0) {
			return true;
		}
		const auto full_entries = count / BITS_PER_VALUE;
		for (idx_t entry_idx = 0; entry_idx < full_entries; entry_idx++) {
			if (!AllValid(validity_mask[entry_idx])) {
				return false;
			}
		}
		const auto ragged = count % BITS_PER_VALUE;
		if (ragged != 0) {
			const auto ragged_mask = EntryWithValidBits(ragged);
			return (validity_mask[full_entries] & ragged_mask) == ragged_mask;
		}
		return true;
	}
	inline bool CheckAllInvalid(idx_t count) const {
		if (count == 0) {
			return true;
		}
		if (CannotHaveNull()) {
			return false;
		}
		const auto full_entries = count / BITS_PER_VALUE;
		for (idx_t entry_idx = 0; entry_idx < full_entries; entry_idx++) {
			if (!NoneValid(validity_mask[entry_idx])) {
				return false;
			}
		}
		const auto ragged = count % BITS_PER_VALUE;
		if (ragged != 0) {
			const auto ragged_mask = EntryWithValidBits(ragged);
			return (validity_mask[full_entries] & ragged_mask) == 0;
		}
		return true;
	}

	//! Whether all rows in [from, to) are valid
	inline bool CheckAllValid(idx_t to, idx_t from) const {
		if (CannotHaveNull() || from >= to) {
			return true;
		}
		D_ASSERT(to <= capacity);
		const auto first_entry = from / BITS_PER_VALUE;
		const auto last_entry = (to - 1) / BITS_PER_VALUE;
		for (idx_t entry_idx = first_entry; entry_idx <= last_entry; entry_idx++) {
			auto entry = GetValidityEntryUnsafe(entry_idx);
			if (entry_idx == first_entry) {
				// ignore the rows before the range
				entry |= EntryWithValidBits(from % BITS_PER_VALUE);
			}
			if (entry_idx == last_entry && to % BITS_PER_VALUE != 0) {
				// ignore the rows after the range
				entry |= static_cast<V>(~EntryWithValidBits(to % BITS_PER_VALUE));
			}
			if (!AllValid(entry)) {
				return false;
			}
		}
		return true;
	}
	//! Drops a mask that marks its whole capacity valid, so that readers take their no-NULL paths
	inline void ResetIfAllValid() {
		if (validity_mask && CheckAllValid(capacity)) {
			Reset(capacity);
		}
	}

	idx_t CountValid(const idx_t count) const {
		if (CannotHaveNull() || count == 0) {
			return count;
		}

		idx_t valid = 0;
		const auto entry_count = EntryCount(count);
		for (idx_t entry_idx = 0; entry_idx < entry_count;) {
			auto entry = GetValidityEntry(entry_idx++);
			// Handle ragged end (if not exactly multiple of BITS_PER_VALUE)
			if (entry_idx == entry_count && count % BITS_PER_VALUE != 0) {
				const auto shift = BITS_PER_VALUE - (count % BITS_PER_VALUE);
				const auto mask = ValidityBuffer::MAX_ENTRY >> shift;
				entry &= mask;
			} else if (AllValid(entry)) {
				// Handle all set
				valid += BITS_PER_VALUE;
				continue;
			}

			// Count partial entry (Kernighan's algorithm)
			while (entry) {
				entry &= (entry - 1);
				++valid;
			}
		}

		return valid;
	}

	inline V *GetData() const {
		return validity_mask;
	}
	inline void Reset(idx_t target_count_p = STANDARD_VECTOR_SIZE) {
		validity_mask = nullptr;
		validity_data.reset();
		capacity = target_count_p;
	}

	static inline idx_t EntryCount(idx_t count) {
		return ValidityBuffer::EntryCount(count);
	}
	inline V GetValidityEntry(idx_t entry_idx) const {
		if (!validity_mask) {
			return ValidityBuffer::MAX_ENTRY;
		}
		return GetValidityEntryUnsafe(entry_idx);
	}
	inline V &GetValidityEntryUnsafe(idx_t entry_idx) const {
		return validity_mask[entry_idx];
	}
	static inline bool AllValid(V entry) {
		// Check if all the tuples that are covered by this entry (usually 64) are valid
		return entry == ValidityBuffer::MAX_ENTRY;
	}
	static inline bool NoneValid(V entry) {
		return entry == 0;
	}
	static inline bool RowIsValid(const V &entry, const idx_t &idx_in_entry) {
		return entry & (V(1) << V(idx_in_entry));
	}
	static inline void GetEntryIndex(idx_t row_idx, idx_t &entry_idx, idx_t &idx_in_entry) {
		entry_idx = row_idx / BITS_PER_VALUE;
		idx_in_entry = row_idx % BITS_PER_VALUE;
	}
	//! Get an entry that has first-n bits set as valid and rest set as invalid
	static inline V EntryWithValidBits(idx_t n) {
		if (n == 0) {
			return V(0);
		}
		return ValidityBuffer::MAX_ENTRY >> (BITS_PER_VALUE - n);
	}
	static inline idx_t SizeInBytes(idx_t n) {
		return (n + BITS_PER_VALUE - 1) / BITS_PER_VALUE;
	}

	//! RowIsValidUnsafe should only be used if CannotHaveNull() is false: it achieves the same as RowIsValid but skips
	//! a not-null check
	inline bool RowIsValidUnsafe(idx_t row_idx) const {
		D_ASSERT(validity_mask);
		idx_t entry_idx, idx_in_entry;
		GetEntryIndex(row_idx, entry_idx, idx_in_entry);
		auto entry = GetValidityEntryUnsafe(entry_idx);
		return RowIsValid(entry, idx_in_entry);
	}

	//! Returns true if a row is valid (i.e. not null), false otherwise
	inline bool RowIsValid(idx_t row_idx) const {
#ifdef DEBUG
		if (row_idx >= capacity) {
			throw InternalException("ValidityMask::RowIsValid - row_idx %d is out-of-range for mask with capacity %llu",
			                        row_idx, capacity);
		}
#endif
		if (!validity_mask) {
			return true;
		}
		return RowIsValidUnsafe(row_idx);
	}

	//! Same as SetValid, but skips a null check on validity_mask
	inline void SetValidUnsafe(idx_t row_idx) {
		D_ASSERT(validity_mask);
		idx_t entry_idx, idx_in_entry;
		GetEntryIndex(row_idx, entry_idx, idx_in_entry);
		validity_mask[entry_idx] |= (V(1) << V(idx_in_entry));
	}

	//! Marks the entry at the specified row index as valid (i.e. not-null)
	inline void SetValid(idx_t row_idx) {
#ifdef DEBUG
		if (row_idx >= capacity) {
			throw InternalException("ValidityMask::SetValid - row_idx %d is out-of-range for mask with capacity %llu",
			                        row_idx, capacity);
		}
#endif
		if (!validity_mask) {
			// if CannotHaveNull() we don't need to do anything
			// the row is already valid
			return;
		}
		SetValidUnsafe(row_idx);
	}

	//! Marks the bit at the specified entry as invalid (i.e. null)
	inline void SetInvalidUnsafe(idx_t entry_idx, idx_t idx_in_entry) {
		D_ASSERT(validity_mask);
		validity_mask[entry_idx] &= ~(V(1) << V(idx_in_entry));
	}

	//! Marks the bit at the specified row index as invalid (i.e. null)
	inline void SetInvalidUnsafe(idx_t row_idx) {
		idx_t entry_idx, idx_in_entry;
		GetEntryIndex(row_idx, entry_idx, idx_in_entry);
		SetInvalidUnsafe(entry_idx, idx_in_entry);
	}

	//! Marks the entry at the specified row index as invalid (i.e. null)
	inline void SetInvalid(idx_t row_idx) {
#ifdef DEBUG
		if (row_idx >= capacity) {
			throw InternalException("ValidityMask::SetInvalid - row_idx %d is out-of-range for mask with capacity %llu",
			                        row_idx, capacity);
		}
#endif
		if (!validity_mask) {
			Initialize(capacity);
		}
		SetInvalidUnsafe(row_idx);
	}

	//! Mark the entry at the specified index as either valid or invalid (non-null or null)
	inline void Set(idx_t row_idx, bool valid) {
		if (valid) {
			SetValid(row_idx);
		} else {
			SetInvalid(row_idx);
		}
	}

	//! Ensure the validity mask is writable, allocating space if it is not initialized
	inline void EnsureWritable() {
		if (!validity_mask) {
			Initialize();
		}
	}

	//! Marks a range of entries in the validity mask as invalid (null)
	//! This is useful for initialising large masks in parallel.
	inline void SetRangeInvalid(const idx_t count, const idx_t begin_entry, const idx_t end_entry) {
		EnsureWritable();
		if (count == 0) {
			return;
		}
		const auto last_entry_index = ValidityBuffer::EntryCount(count) - 1;
		for (idx_t i = begin_entry; i < MinValue(last_entry_index, end_entry); i++) {
			validity_mask[i] = 0;
		}
		if (end_entry <= last_entry_index) {
			return;
		}
		const auto last_entry_bits = count % BITS_PER_VALUE;
		validity_mask[last_entry_index] =
		    (last_entry_bits == 0) ? 0 : static_cast<V>(ValidityBuffer::MAX_ENTRY << (last_entry_bits));
	}

	//! Marks exactly "count" bits in the validity mask as invalid (null)
	inline void SetAllInvalid(idx_t count) {
		SetRangeInvalid(count, 0, EntryCount(count));
	}

	//! Marks exactly "count" bits in the validity mask as valid (not null)
	inline void SetAllValid(idx_t count) {
		EnsureWritable();
		if (count == 0) {
			return;
		}
		auto last_entry_index = ValidityBuffer::EntryCount(count) - 1;
		for (idx_t i = 0; i < last_entry_index; i++) {
			validity_mask[i] = ValidityBuffer::MAX_ENTRY;
		}
		auto last_entry_bits = count % BITS_PER_VALUE;
		validity_mask[last_entry_index] |= (last_entry_bits == 0)
		                                       ? ValidityBuffer::MAX_ENTRY
		                                       : ~static_cast<V>(ValidityBuffer::MAX_ENTRY << (last_entry_bits));
	}

	inline bool IsMaskSet() const {
		if (validity_mask) {
			return true;
		}
		return false;
	}

	idx_t GetDataSize() const {
		return validity_mask ? ValidityMaskSize(capacity) : 0;
	}
	idx_t GetAllocationSize() const {
		if (validity_data) {
			return validity_data->GetSize();
		}
		return GetDataSize();
	}

public:
	inline void Initialize(validity_t *validity, idx_t new_capacity) {
		validity_data.reset();
		validity_mask = validity;
		capacity = new_capacity;
	}
	inline void Initialize(const TemplatedValidityMask &other) {
		validity_mask = other.validity_mask;
		if (validity_mask) {
			validity_data = other.validity_data;
		} else {
			// An all-valid view does not need to hold on to the source's spare bitmap.
			validity_data.reset();
		}
		capacity = other.capacity;
	}
	inline void Initialize(idx_t count) {
		capacity = count;
		const auto bytes = ValidityMaskSize(count);
		// A retained slice shares the bitmap. Acquire the last other owner's release before overwriting it.
		if (!validity_mask && validity_data && bytes <= validity_data->GetSize() &&
		    validity_data.use_count(std::memory_order_acquire) == 1) {
			memset(validity_data->GetData(), 0xff, bytes);
		} else {
			validity_data = make_buffer<ValidityBuffer>(count);
		}
		validity_mask = validity_data->GetData();
	}
	inline void Initialize() {
		Initialize(capacity);
	}
	inline void Copy(const TemplatedValidityMask &other, idx_t count) {
		capacity = count;
		if (other.CannotHaveNull()) {
			validity_data = nullptr;
			validity_mask = nullptr;
		} else {
			validity_data = make_buffer<ValidityBuffer>(other.validity_mask, count);
			validity_mask = validity_data->GetData();
		}
	}

protected:
	V *validity_mask;
	buffer_ptr<ValidityBuffer> validity_data;
	idx_t capacity;
};

struct ValidityMask : public TemplatedValidityMask<validity_t> {
public:
	inline ValidityMask() : TemplatedValidityMask(nullptr, STANDARD_VECTOR_SIZE) {
	}
	inline explicit ValidityMask(idx_t capacity) : TemplatedValidityMask(capacity) {
	}
	inline explicit ValidityMask(validity_t *ptr, idx_t capacity) : TemplatedValidityMask(ptr, capacity) {
	}
	inline ValidityMask(const ValidityMask &original, idx_t count) : TemplatedValidityMask(original, count) {
	}

public:
	//! Reset the logical mask while retaining at most one vector-sized allocation for the next batch.
	void ResetForCache(idx_t target_count) {
		validity_mask = nullptr;
		capacity = target_count;
		if (validity_data && validity_data->GetSize() > STANDARD_MASK_SIZE) {
			validity_data.reset();
		}
	}
	DUCKDB_API void Resize(idx_t new_size);
	DUCKDB_API idx_t Capacity() const;
	//! Copy a contiguous range. The caller must ensure the destination cannot overwrite unread source bits.
	DUCKDB_API void SliceInPlace(const ValidityMask &other, idx_t target_offset, idx_t source_offset, idx_t count);
	DUCKDB_API void Slice(const ValidityMask &other, idx_t source_offset, idx_t count);
	DUCKDB_API void CopySel(const ValidityMask &other, const SelectionVector &sel, idx_t source_offset,
	                        idx_t target_offset, idx_t count);
	DUCKDB_API void CopyRange(const ValidityMask &other, idx_t count);
	DUCKDB_API void Combine(const ValidityMask &other, idx_t count);
	DUCKDB_API void Combine(const Vector &other, idx_t count);
	DUCKDB_API string ToString(idx_t count) const;
	DUCKDB_API string ToString() const;

	DUCKDB_API static bool IsAligned(idx_t count);

	void Write(WriteStream &writer, idx_t count);
	void Read(ReadStream &reader, idx_t count);

private:
	bool CanCopyWordsFrom(const ValidityMask &other) const;
};

//===--------------------------------------------------------------------===//
// ValidityArray
//===--------------------------------------------------------------------===//
struct ValidityArray {
	inline ValidityArray() {
	}

	inline bool CannotHaveNull() const {
		return !validity_mask;
	}
	inline bool CanHaveNull() const {
		return validity_mask;
	}
	//! Deprecated - use CannotHaveNull() instead
	[[deprecated("Use CannotHaveNull() instead")]] inline bool AllValid() const {
		return CannotHaveNull();
	}

	inline void Initialize(idx_t count, bool initial = true) {
		capacity = count;
		validity_data = make_unsafe_uniq_array<bool>(count);
		validity_mask = validity_data.get();
		memset(validity_mask, initial, sizeof(bool) * count);
	}
	//! Points the array at storage of `count` entries owned by the caller (e.g. a buffer-allocated block, so that an
	//! O(rows) array counts against the memory limit); the storage must outlive the array
	inline void Initialize(bool *validity, idx_t count) {
		validity_data.reset();
		validity_mask = validity;
		capacity = count;
	}
	inline void InitializeEmpty(idx_t count) {
		capacity = count;
	}

	idx_t Capacity() const {
		return capacity;
	}

	//! RowIsValidUnsafe should only be used if CannotHaveNull() is false: it achieves the same as RowIsValid but skips
	//! a not-null check
	inline bool RowIsValidUnsafe(idx_t row_idx) const {
		D_ASSERT(validity_mask);
		return validity_mask[row_idx];
	}

	//! Returns true if a row is valid (i.e. not null), false otherwise
	inline bool RowIsValid(idx_t row_idx) const {
#ifdef DEBUG
		if (row_idx >= capacity) {
			throw InternalException("ValidityData::RowIsValid - row_idx %d is out-of-range for mask with capacity %llu",
			                        row_idx, capacity);
		}
#endif
		if (!validity_mask) {
			return true;
		}
		return RowIsValidUnsafe(row_idx);
	}

	//! Same as SetValid, but skips a null check on validity_mask
	inline void SetValidUnsafe(idx_t row_idx) {
		D_ASSERT(validity_mask);
		validity_mask[row_idx] = true;
	}

	//! Marks the entry at the specified row index as valid (i.e. not-null)
	inline void SetValid(idx_t row_idx) {
#ifdef DEBUG
		if (row_idx >= capacity) {
			throw InternalException("ValidityData::SetValid - row_idx %d is out-of-range for mask with capacity %llu",
			                        row_idx, capacity);
		}
#endif
		if (!validity_mask) {
			// if CannotHaveNull() we don't need to do anything
			// the row is already valid
			return;
		}

		SetValidUnsafe(row_idx);
	}

	DUCKDB_API void Pack(ValidityMask &mask, idx_t count) const;

private:
	bool *validity_mask = nullptr;
	unsafe_unique_array<bool> validity_data;
	idx_t capacity = 0;
};

} // namespace duckdb
