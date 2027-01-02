#include "decoder/delta_length_byte_array_decoder.hpp"
#include "duckdb/common/vector/vector_writer.hpp"

#include <cstring>
#include <memory>
#include <stdexcept>

#include "decoder/delta_byte_array_decoder.hpp"
#include "column_reader.hpp"
#include "parquet_reader.hpp"
#include "reader/string_column_reader.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/helper.hpp"
#include "duckdb/common/numeric_utils.hpp"
#include "duckdb/common/types.hpp"
#include "duckdb/common/types/string_type.hpp"
#include "duckdb/common/vector/flat_vector.hpp"
#include "resizable_buffer.hpp"

namespace duckdb {
class Vector;

DeltaLengthByteArrayDecoder::DeltaLengthByteArrayDecoder(ColumnReader &reader)
    : reader(reader), length_buffer(reader.encoding_buffers[0]), length_idx(0) {
}

void DeltaLengthByteArrayDecoder::InitializePage() {
	auto &type = reader.Type();
	if (type.InternalType() != PhysicalType::VARCHAR) {
		throw std::runtime_error("Delta Length Byte Array encoding is only supported for string/blob data");
	}
	// only VARCHAR and BLOB columns are read by a StringColumnReader; a wide DECIMAL shares the physical type
	decode_to_plain = type.id() != LogicalTypeId::VARCHAR && type.id() != LogicalTypeId::BLOB;

	// read the binary packed lengths
	auto &block = *reader.block;
	auto &buffer_manager = reader.reader.buffer_manager;
	// Resize (inside ReadDbpData) must run unpinned so an evicted buffer is reallocated instead of reloaded
	ResizeableBuffer::SizedBacking backing {reader.GetAllocator(), buffer_manager};
	DeltaByteArrayDecoder::ReadDbpData(backing, block, length_buffer, byte_array_count);
	ResizeableBuffer::PinGuard pin_guard(length_buffer, buffer_manager);

	// Verify that the sum of DBP string lengths match up with the available string data
	idx_t total_string_length = 0;
	const auto length_data = reinterpret_cast<uint32_t *>(length_buffer.GetCurrentLoc());
	for (idx_t i = 0; i < byte_array_count; i++) {
		total_string_length += length_data[i];
	}
	block.Available(total_string_length);

	length_idx = 0;
	if (decode_to_plain) {
		DecodeToPlain(block, total_string_length);
	}
}

//! Rewrite the page into the plain BYTE_ARRAY layout ([4-byte length][data] repeated) and consume it from the block
void DeltaLengthByteArrayDecoder::DecodeToPlain(ResizeableBuffer &block, idx_t total_string_length) {
	auto &allocator = reader.reader.allocator;
	const auto length_data = reinterpret_cast<uint32_t *>(length_buffer.GetCurrentLoc());
	plain_data = make_shared_ptr<ResizeableBuffer>();
	plain_data->Resize(allocator, total_string_length + byte_array_count * sizeof(uint32_t));
	auto output = plain_data->GetCurrentLoc();
	for (idx_t i = 0; i < byte_array_count; i++) {
		const auto len = length_data[i];
		Store<uint32_t>(len, output);
		output += sizeof(uint32_t);
		memcpy(output, block.GetCurrentLoc(), len);
		output += len;
		block.UnsafeInc(len);
	}
}

bool IsContinuationByte(uint8_t b) {
	return (b & 0xC0) == 0x80;
}

void DeltaLengthByteArrayDecoder::Read(shared_ptr<ResizeableBuffer> &block_ref, uint8_t *defines, idx_t read_count,
                                       Vector &result, idx_t result_offset) {
	if (decode_to_plain) {
		reader.Plain(plain_data, defines, read_count, result_offset, result);
		return;
	}
	if (defines) {
		ReadInternal<true, false>(block_ref, defines, read_count, result, result_offset, nullptr, 0);
	} else {
		ReadInternal<false, false>(block_ref, defines, read_count, result, result_offset, nullptr, 0);
	}
}

void DeltaLengthByteArrayDecoder::Select(shared_ptr<ResizeableBuffer> &block, uint8_t *defines, idx_t read_count,
                                         Vector &result, const SelectionVector &sel, idx_t approved_tuple_count) {
	if (decode_to_plain) {
		reader.PlainSelect(plain_data, defines, read_count, result, sel, approved_tuple_count);
		return;
	}
	if (defines) {
		ReadInternal<true, true>(block, defines, read_count, result, 0, &sel, approved_tuple_count);
	} else {
		ReadInternal<false, true>(block, defines, read_count, result, 0, &sel, approved_tuple_count);
	}
}

// Advance over rejected values while initializing their slots in the full-width result vector.
static idx_t WriteRejectedStrings(const uint32_t *lengths, idx_t count, VectorWriter<string_t> &result) {
	idx_t bytes = 0;
	for (idx_t i = 0; i < count; i++) {
		bytes += lengths[i];
	}
	for (idx_t i = 0; i < count; i++) {
		result.WriteStringRef(string_t(uint32_t(0)));
	}
	return bytes;
}

template <bool HAS_DEFINES, bool SELECTED>
void DeltaLengthByteArrayDecoder::ReadInternal(shared_ptr<ResizeableBuffer> &block_ref, uint8_t *const defines,
                                               const idx_t read_count, Vector &result, const idx_t result_offset,
                                               optional_ptr<const SelectionVector> sel, idx_t approved_tuple_count) {
	D_ASSERT(SELECTED == bool(sel));
	D_ASSERT(!SELECTED || (result_offset == 0 && approved_tuple_count <= read_count));
	auto &block = *block_ref;
	ResizeableBuffer::PinGuard pin_guard(length_buffer, reader.reader.buffer_manager);
	const auto length_data = reinterpret_cast<uint32_t *>(length_buffer.GetCurrentLoc());

	if (!HAS_DEFINES) {
		// Fast path: take this out of the loop below
		if (length_idx + read_count > byte_array_count) {
			throw IOException(
			    "DELTA_LENGTH_BYTE_ARRAY - length mismatch between values and byte array lengths (attempted "
			    "read of %d from %d entries) - corrupt file?",
			    length_idx + read_count, byte_array_count);
		}
	}

	auto &string_column_reader = reader.Cast<StringColumnReader>();
	StringColumnReader::ResultGuard result_guard(string_column_reader, result);

	// JSON and non-strict modes require individual validation: bytes are rewritten and the fast path discards its
	// return value so it can't sanitize
	const bool needs_full_individual_validation = SELECTED || reader.Type().IsJSONType() ||
	                                              string_column_reader.reader.parquet_options.utf8_validation_option !=
	                                                  StringColumnReader::Utf8ValidationOption::STRICT_UTF8;

	const auto start_ptr = block.GetCurrentLoc();
	auto current_ptr = start_ptr;
	auto result_data = FlatVector::Writer<string_t>(result, read_count, result_offset);
	idx_t selection_idx = 0;

	for (idx_t row_idx = 0; row_idx < read_count;) {
		bool selected = true;
		if constexpr (SELECTED) {
			const auto next_selected =
			    selection_idx < approved_tuple_count ? sel->get_index(selection_idx) : read_count;
			D_ASSERT(row_idx <= next_selected && next_selected <= read_count);
			if constexpr (!HAS_DEFINES) {
				if (row_idx < next_selected) {
					auto gap = next_selected - row_idx;
					current_ptr += WriteRejectedStrings(length_data + length_idx, gap, result_data);
					length_idx += gap;
					row_idx = next_selected;
					continue;
				}
			}
			selected = row_idx == next_selected;
			selection_idx += selected;
		}
		const auto result_idx = result_offset + row_idx++;
		if (HAS_DEFINES) {
			if (defines[result_idx] != reader.MaxDefine()) {
				result_data.WriteNull();
				continue;
			}
			if (length_idx >= byte_array_count) {
				throw IOException(
				    "DELTA_LENGTH_BYTE_ARRAY - length mismatch between values and byte array lengths (attempted "
				    "read of %d from %d entries) - corrupt file?",
				    length_idx, byte_array_count);
			}
		}
		const auto str_len = length_data[length_idx++];

		if (SELECTED && !selected) {
			// Keep the full vector initialized: its selection is applied by the caller.
			result_data.WriteStringRef(string_t(uint32_t(0)));
		} else if (needs_full_individual_validation) {
			auto verified = string_column_reader.VerifyString(char_ptr_cast(current_ptr), str_len);
			// The page is retained below; any sanitized value already belongs to this result's string heap.
			result_data.WriteStringRef(verified);
		} else {
			// Batch validation below catches incomplete trailing characters. Within a valid batch, a character
			// can only cross a string boundary if the next nonempty string starts with a continuation byte.
			if (str_len > 0 && IsContinuationByte(current_ptr[0])) {
				string_column_reader.VerifyString(char_ptr_cast(current_ptr), str_len);
			}
			result_data.WriteStringRef(string_t(char_ptr_cast(current_ptr), str_len));
		}
		current_ptr += str_len;
	}

	D_ASSERT(!SELECTED || selection_idx == approved_tuple_count);
	block.UnsafeInc(NumericCast<idx_t>(current_ptr - start_ptr));
	if (!needs_full_individual_validation) {
		string_column_reader.VerifyString(char_ptr_cast(start_ptr),
		                                  NumericCast<uint32_t>(block.GetCurrentLoc() - start_ptr));
	}
	StringColumnReader::ReferenceBlock(result, block_ref, reader.reader.buffer_manager);
}

void DeltaLengthByteArrayDecoder::Skip(uint8_t *defines, idx_t skip_count) {
	if (decode_to_plain) {
		reader.PlainSkip(*plain_data, defines, skip_count);
		return;
	}
	if (defines) {
		SkipInternal<true>(defines, skip_count);
	} else {
		SkipInternal<false>(defines, skip_count);
	}
}

template <bool HAS_DEFINES>
void DeltaLengthByteArrayDecoder::SkipInternal(uint8_t *defines, idx_t skip_count) {
	auto &block = *reader.block;
	ResizeableBuffer::PinGuard pin_guard(length_buffer, reader.reader.buffer_manager);
	const auto length_data = reinterpret_cast<uint32_t *>(length_buffer.GetCurrentLoc());

	if (!HAS_DEFINES) {
		// Fast path: take this out of the loop below
		if (length_idx + skip_count > byte_array_count) {
			throw IOException(
			    "DELTA_LENGTH_BYTE_ARRAY - length mismatch between values and byte array lengths (attempted "
			    "read of %d from %d entries) - corrupt file?",
			    length_idx + skip_count, byte_array_count);
		}
	}

	idx_t skip_bytes = 0;
	for (idx_t row_idx = 0; row_idx < skip_count; row_idx++) {
		if (HAS_DEFINES) {
			if (defines[row_idx] != reader.MaxDefine()) {
				continue;
			}
			if (length_idx >= byte_array_count) {
				throw IOException(
				    "DELTA_LENGTH_BYTE_ARRAY - length mismatch between values and byte array lengths (attempted "
				    "read of %d from %d entries) - corrupt file?",
				    length_idx, byte_array_count);
			}
		}
		skip_bytes += length_data[length_idx++];
	}
	block.Inc(skip_bytes);
}

} // namespace duckdb
