#include "decoder/dictionary_decoder.hpp"

#include <algorithm>
#include <stdexcept>
#include <utility>

#include "column_reader.hpp"
#include "parquet_reader.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"
#include "duckdb/planner/table_filter_state.hpp"
#include "duckdb/storage/table/column_segment.hpp"
#include "duckdb/common/assert.hpp"
#include "duckdb/common/helper.hpp"
#include "duckdb/common/numeric_utils.hpp"
#include "duckdb/common/shared_ptr_ipp.hpp"
#include "duckdb/common/swar.hpp"
#include "duckdb/common/types/validity_mask.hpp"
#include "duckdb/common/types/value.hpp"
#include "duckdb/common/types/vector.hpp"
#include "duckdb/common/vector.hpp"
#include "duckdb/common/vector/dictionary_vector.hpp"
#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/common/vector/unified_vector_format.hpp"
#include "duckdb/common/vector_operations/vector_operations.hpp"
#include "duckdb/common/vector_size.hpp"
#include "resizable_buffer.hpp"

namespace duckdb {

DictionaryDecoder::DictionaryDecoder(ColumnReader &reader)
    : reader(reader), offset_buffer(reader.encoding_buffers[0]), valid_sel(STANDARD_VECTOR_SIZE),
      dictionary_selection_vector(STANDARD_VECTOR_SIZE), dictionary_size(0) {
}

void DictionaryDecoder::InitializeDictionary(idx_t new_dictionary_size, optional_ptr<const TableFilter> filter,
                                             optional_ptr<TableFilterState> filter_state, bool has_defines) {
	dictionary_size = new_dictionary_size;
	filter_cache.reset();
	filter_rejects_null = false;
	can_have_nulls = has_defines;

	// we use the last entry as a NULL, dictionary vectors don't have a separate validity mask
	const auto duckdb_dictionary_size = dictionary_size + can_have_nulls;
	dictionary = DictionaryVector::CreateReusableDictionary(reader.Type(), duckdb_dictionary_size);
	auto &dictionary_data = dictionary->data;
	auto &dict_validity = FlatVector::ValidityMutable(dictionary_data);
	dict_validity.Reset(duckdb_dictionary_size);
	if (can_have_nulls) {
		dict_validity.SetInvalid(dictionary_size);
	}

	// now read the non-NULL values from Parquet
	if (dictionary_size > 0) {
		reader.Plain(reader.block, nullptr, dictionary_size, 0, dictionary_data);
	}

	if (filter && CanFilter(*filter_state)) {
		CreateFilterCache(*filter_state);
	}
}

void DictionaryDecoder::InitializePage() {
	// where is it otherwise??
	auto &block = reader.block;
	auto dict_width = block->Read<uint8_t>();
	block_offset = block->GetOffset();
	idx_t dict_len;
	auto loc = block->ConsumeRemaining(dict_len);
	dict_decoder = make_uniq<RleBpDecoder>(loc, dict_len, dict_width);
}

void DictionaryDecoder::Rebase() {
	ColumnReader::RebaseDecoder(dict_decoder, *reader.block, block_offset);
}

void DictionaryDecoder::ConvertDictToSelVec(uint32_t *offsets, const SelectionVector &rows, idx_t count) {
	D_ASSERT(count <= STANDARD_VECTOR_SIZE);
	for (idx_t idx = 0; idx < count; idx++) {
		auto row_idx = rows.get_index(idx);
		auto offset = offsets[idx];
		if (offset >= dictionary_size) {
			throw std::runtime_error("Parquet file is likely corrupted, dictionary offset out of range");
		}
		dictionary_selection_vector.set_index(row_idx, offset);
	}
}

template <bool MAX_DEFINE_ONE>
idx_t DictionaryDecoder::GetValidValuesFast(uint8_t *defines, idx_t read_count, idx_t result_offset) {
	constexpr idx_t GROUP_SIZE = SwarWord::SIZE;
	constexpr uint32_t VALID_COUNT_SHIFT = 16;
	constexpr idx_t ROW_OFFSET_MASK = 0xFFFF;

	// fast path relies on read_count fitting in 16-bit packed offsets and valid_sel capacity
	D_ASSERT(read_count <= STANDARD_VECTOR_SIZE);
	if constexpr (MAX_DEFINE_ONE) {
		D_ASSERT(reader.MaxDefine() == 1);
	} else {
		D_ASSERT(reader.MaxDefine() >= 2 && reader.MaxDefine() <= NumericLimits<uint8_t>::Maximum());
	}
	[[maybe_unused]] uint64_t max_define_mask = 0;
	if constexpr (!MAX_DEFINE_ONE) {
		max_define_mask = SwarWord::Repeat(UnsafeNumericCast<uint8_t>(reader.MaxDefine()));
	}

	idx_t valid_count = 0;
	idx_t row_idx = 0;
	uint32_t full_groups[STANDARD_VECTOR_SIZE / GROUP_SIZE + 1];
	uint32_t mixed_groups[STANDARD_VECTOR_SIZE / GROUP_SIZE + 1];
	idx_t full_group_count = 0;
	idx_t mixed_group_count = 0;
	for (; row_idx + GROUP_SIZE <= read_count; row_idx += GROUP_SIZE) {
		const uint64_t define_word = Load<uint64_t>(defines + result_offset + row_idx);
		uint32_t group_valid_count;
		if constexpr (MAX_DEFINE_ONE) {
			group_valid_count = UnsafeNumericCast<uint32_t>(SwarWord::SumBytes(define_word));
		} else {
			const uint64_t mask = SwarWord::ZeroBytes(define_word ^ max_define_mask);
			group_valid_count = UnsafeNumericCast<uint32_t>(SwarWord::CountFlagged(mask));
		}
		const uint32_t packed_group =
		    (UnsafeNumericCast<uint32_t>(valid_count) << VALID_COUNT_SHIFT) | UnsafeNumericCast<uint32_t>(row_idx);
		full_groups[full_group_count] = packed_group;
		full_group_count += (group_valid_count == GROUP_SIZE);
		mixed_groups[mixed_group_count] = packed_group;
		mixed_group_count += (group_valid_count != GROUP_SIZE);
		valid_count += group_valid_count;
	}
	if (valid_count == read_count) {
		return valid_count;
	}
	// mixed_groups must run before full_groups so trailing overwrites at valid_idx are clobbered
	for (idx_t group_idx = 0; group_idx < mixed_group_count; group_idx++) {
		const idx_t base_row = mixed_groups[group_idx] & ROW_OFFSET_MASK;
		idx_t valid_idx = mixed_groups[group_idx] >> VALID_COUNT_SHIFT;
		for (idx_t elem_idx = 0; elem_idx < GROUP_SIZE; elem_idx++) {
			dictionary_selection_vector.set_index(base_row + elem_idx, dictionary_size);
		}
		if constexpr (MAX_DEFINE_ONE) {
			for (idx_t elem_idx = 0; elem_idx < GROUP_SIZE; elem_idx++) {
				valid_sel.set_index(valid_idx, base_row + elem_idx);
				valid_idx += defines[result_offset + base_row + elem_idx];
			}
		} else {
			constexpr uint64_t FLAG_BIT_SHIFT = 7;
			constexpr uint64_t BITS_PER_BYTE = 8;
			const uint64_t define_word = LoadLE<uint64_t>(defines + result_offset + base_row);
			uint64_t valid_flags = SwarWord::ZeroBytes(define_word ^ max_define_mask) >> FLAG_BIT_SHIFT;
			for (idx_t elem_idx = 0; elem_idx < GROUP_SIZE; elem_idx++) {
				valid_sel.set_index(valid_idx, base_row + elem_idx);
				valid_idx += (valid_flags & 1);
				valid_flags >>= BITS_PER_BYTE;
			}
		}
	}
	for (idx_t group_idx = 0; group_idx < full_group_count; group_idx++) {
		const idx_t base_row = full_groups[group_idx] & ROW_OFFSET_MASK;
		const idx_t valid_idx = full_groups[group_idx] >> VALID_COUNT_SHIFT;
		for (idx_t elem_idx = 0; elem_idx < GROUP_SIZE; elem_idx++) {
			valid_sel.set_index(valid_idx + elem_idx, base_row + elem_idx);
		}
	}
	return valid_count;
}

idx_t DictionaryDecoder::GetValidValues(uint8_t *defines, idx_t read_count, idx_t result_offset) {
	if (!defines) {
		return read_count;
	}
	D_ASSERT(can_have_nulls);
	constexpr idx_t MAX_FAST_VECTOR_SIZE = 8192;
	constexpr idx_t GROUP_SIZE = SwarWord::SIZE;
	const auto max_define = reader.MaxDefine();
	idx_t valid_count = 0;
	idx_t row_idx = 0;
	// cap fast path at 8192 to bound stack buffer usage (~8 KB) and avoid hitting thread stack limits
	if constexpr (STANDARD_VECTOR_SIZE <= MAX_FAST_VECTOR_SIZE) {
		if (read_count >= GROUP_SIZE && max_define >= 1 && max_define <= NumericLimits<uint8_t>::Maximum()) {
			valid_count = max_define == 1 ? GetValidValuesFast<true>(defines, read_count, result_offset)
			                              : GetValidValuesFast<false>(defines, read_count, result_offset);
			row_idx = read_count & ~(GROUP_SIZE - 1);
		}
	}
	for (; row_idx < read_count; row_idx++) {
		valid_sel.set_index(valid_count, row_idx);
		dictionary_selection_vector.set_index(row_idx, dictionary_size);
		valid_count += defines[result_offset + row_idx] == max_define;
	}
	return valid_count;
}

idx_t DictionaryDecoder::Read(uint8_t *defines, idx_t read_count, Vector &result, idx_t result_offset) {
	if (!dictionary) {
		throw std::runtime_error("Parquet file is likely corrupted, missing dictionary");
	}
	idx_t valid_count = GetValidValues(defines, read_count, result_offset);
	if (valid_count == read_count) {
		// all values are valid - we can directly decompress the offsets into the selection vector
		dict_decoder->GetBatch<uint32_t>(data_ptr_cast(dictionary_selection_vector.data()),
		                                 NumericCast<uint32_t>(valid_count));
		// we do still need to verify the offsets though
		uint32_t max_index = 0;
		for (idx_t idx = 0; idx < valid_count; idx++) {
			max_index = MaxValue(max_index, dictionary_selection_vector[idx]);
		}
		if (max_index >= dictionary_size) {
			throw std::runtime_error("Parquet file is likely corrupted, dictionary offset out of range");
		}
	} else if (valid_count > 0) {
		// for the valid entries - decode the offsets
		offset_buffer.Resize(reader.GetAllocator(), sizeof(uint32_t) * valid_count);
		dict_decoder->GetBatch<uint32_t>(offset_buffer.GetCurrentLoc(), NumericCast<uint32_t>(valid_count));
		ConvertDictToSelVec(reinterpret_cast<uint32_t *>(offset_buffer.GetCurrentLoc()), valid_sel, valid_count);
	}
#ifdef DEBUG
	dictionary_selection_vector.Verify(read_count, dictionary_size + can_have_nulls);
#endif
	if (result_offset == 0) {
		result.Dictionary(dictionary, dictionary_selection_vector, read_count);
		D_ASSERT(result.GetVectorType() == VectorType::DICTIONARY_VECTOR);
	} else {
		D_ASSERT(result.GetVectorType() == VectorType::FLAT_VECTOR);
		VectorOperations::Copy(dictionary->data, result, dictionary_selection_vector, read_count, 0, result_offset);
	}
	return valid_count;
}

void DictionaryDecoder::Skip(uint8_t *defines, idx_t skip_count) {
	if (!dictionary) {
		throw std::runtime_error("Parquet file is likely corrupted, missing dictionary");
	}
	idx_t valid_count = reader.GetValidCount(defines, skip_count);
	// skip past the valid offsets
	dict_decoder->Skip(NumericCast<uint32_t>(valid_count));
}

bool DictionaryDecoder::CanFilter(const TableFilterState &filter_state) {
	return dictionary_size > 0 && filter_state.can_cache;
}

void DictionaryDecoder::CreateFilterCache(TableFilterState &state) {
	filter_cache = state.CreateCache(dictionary->data, dictionary_size + can_have_nulls);
	filter_rejects_null = false;
	if (filter_cache->CanSkipAll()) {
		// Skipped pages materialize NULL placeholders on the ordinary-read path.
		Vector null_value(Value(reader.Type()), count_t(1));
		auto null_cache = state.CreateCache(null_value, 1);
		filter_rejects_null = null_cache->CanSkipAll();
	}
}

void DictionaryDecoder::ResetFilter(const TableFilterState &state) {
	if (filter_cache && !filter_cache->IsValidFor(state)) {
		filter_cache.reset();
		filter_rejects_null = false;
	}
}

bool DictionaryDecoder::HasFilter(TableFilterState &state) {
	ResetFilter(state);
	if (!dictionary || dictionary_size == 0 || !state.can_cache) {
		return false;
	}
	if (!filter_cache) {
		CreateFilterCache(state);
	}
	return true;
}

void DictionaryDecoder::Filter(uint8_t *defines, const idx_t read_count, Vector &result, SelectionVector &sel,
                               idx_t &approved_tuple_count) {
	if (!dictionary) {
		throw std::runtime_error("Parquet file is likely corrupted, missing dictionary");
	}
	D_ASSERT(filter_cache);
	Read(defines, read_count, result, 0);
	filter_cache->Filter(dictionary_selection_vector, sel, approved_tuple_count);
}

} // namespace duckdb
