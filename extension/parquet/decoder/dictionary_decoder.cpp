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
#include "duckdb/common/likely.hpp"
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
	D_ASSERT(count > 0 && count <= STANDARD_VECTOR_SIZE);
	D_ASSERT(rows.IsSet());
	D_ASSERT(count <= rows.Capacity());
	const auto row_data = rows.data();
	auto result_data = dictionary_selection_vector.data();
	const auto dict_size = dictionary_size;
	for (idx_t idx = 0; idx < count; idx++) {
		const auto row_idx = row_data[idx];
		const auto offset = offsets[idx];
		if (offset >= dict_size) {
			throw std::runtime_error("Parquet file is likely corrupted, dictionary offset out of range");
		}
		D_ASSERT(row_idx < dictionary_selection_vector.Capacity());
		result_data[row_idx] = offset;
	}
}

template <bool MAX_DEFINE_ONE>
idx_t DictionaryDecoder::GetValidValuesFastPath(uint8_t *defines, idx_t read_count, idx_t result_offset) {
	constexpr idx_t GROUP_SIZE = SwarWord::SIZE;
	D_ASSERT(read_count <= STANDARD_VECTOR_SIZE);
	if constexpr (MAX_DEFINE_ONE) {
		D_ASSERT(reader.MaxDefine() == 1);
	} else {
		D_ASSERT(reader.MaxDefine() >= 2 && reader.MaxDefine() <= NumericLimits<uint8_t>::Maximum());
	}

	const uint8_t max_define = MAX_DEFINE_ONE ? 1 : UnsafeNumericCast<uint8_t>(reader.MaxDefine());
	const uint64_t valid_defines = MAX_DEFINE_ONE ? SwarWord::LSB : SwarWord::Repeat(max_define);
	auto *const valid_sel_data = valid_sel.data();
	auto *const dict_sel_data = dictionary_selection_vector.data();
	const auto null_dict_idx = UnsafeNumericCast<sel_t>(dictionary_size);
	const auto *const defines_ptr = defines + result_offset;

	idx_t valid_count = 0;
	idx_t row_idx = 0;
	for (; row_idx + GROUP_SIZE <= read_count; row_idx += GROUP_SIZE) {
		const uint64_t define_word = LoadLE<uint64_t>(defines_ptr + row_idx);
		if (DUCKDB_LIKELY(define_word == valid_defines)) {
			for (idx_t elem_idx = 0; elem_idx < GROUP_SIZE; elem_idx++) {
				valid_sel_data[valid_count + elem_idx] = UnsafeNumericCast<sel_t>(row_idx + elem_idx);
			}
			valid_count += GROUP_SIZE;
		} else {
			const idx_t base_valid = valid_count;
			idx_t group_valid_count;
			[[maybe_unused]] uint64_t mask = 0;
			if constexpr (MAX_DEFINE_ONE) {
				group_valid_count = SwarWord::SumBytes(define_word);
			} else {
				mask = SwarWord::ZeroBytes(define_word ^ valid_defines);
				group_valid_count = SwarWord::CountFlagged(mask);
			}
			valid_count += group_valid_count;

			for (idx_t elem_idx = 0; elem_idx < GROUP_SIZE; elem_idx++) {
				dict_sel_data[row_idx + elem_idx] = null_dict_idx;
			}
			constexpr uint64_t FLAG_BIT_SHIFT = 7;
			constexpr uint64_t BITS_PER_BYTE = 8;
			uint64_t valid_flags = MAX_DEFINE_ONE ? define_word : (mask >> FLAG_BIT_SHIFT);
			idx_t valid_idx = base_valid;
			for (idx_t elem_idx = 0; elem_idx < GROUP_SIZE; elem_idx++) {
				valid_sel_data[valid_idx] = UnsafeNumericCast<sel_t>(row_idx + elem_idx);
				valid_idx += (valid_flags & 1);
				valid_flags >>= BITS_PER_BYTE;
			}
		}
	}
	for (; row_idx < read_count; row_idx++) {
		dict_sel_data[row_idx] = null_dict_idx;
		valid_sel.AppendIf(valid_count, row_idx, defines_ptr[row_idx] == max_define);
	}
	return valid_count;
}

idx_t DictionaryDecoder::GetValidValues(uint8_t *defines, idx_t read_count, idx_t result_offset) {
	if (!defines) {
		return read_count;
	}
	D_ASSERT(can_have_nulls);
	return reader.MaxDefine() == 1 ? GetValidValuesFastPath<true>(defines, read_count, result_offset)
	                               : GetValidValuesFastPath<false>(defines, read_count, result_offset);
}

idx_t DictionaryDecoder::ReadIndices(uint8_t *defines, idx_t read_count, idx_t result_offset) {
	if (!dictionary) {
		throw std::runtime_error("Parquet file is likely corrupted, missing dictionary");
	}
	idx_t valid_count = GetValidValues(defines, read_count, result_offset);
	if (valid_count == read_count) {
		// all values are valid - we can directly decompress the offsets into the selection vector
		dict_decoder->GetBatch<uint32_t>(data_ptr_cast(dictionary_selection_vector.data()),
		                                 NumericCast<uint32_t>(valid_count));
		// we do still need to verify the offsets though
		const auto *offsets = dictionary_selection_vector.data();
		uint32_t max_index = 0;
		for (idx_t idx = 0; idx < valid_count; idx++) {
			max_index = MaxValue(max_index, offsets[idx]);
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
	return valid_count;
}

idx_t DictionaryDecoder::Read(uint8_t *defines, idx_t read_count, Vector &result, idx_t result_offset) {
	auto valid_count = ReadIndices(defines, read_count, result_offset);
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
	ReadIndices(defines, read_count, 0);
	D_ASSERT(filter_cache);
	filter_cache->FilterDictionary(dictionary, dictionary_selection_vector, read_count, result, sel,
	                               approved_tuple_count);
}

} // namespace duckdb
