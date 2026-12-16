#include "decoder/alp_decoder.hpp"

#include "column_reader.hpp"
#include "decode_utils.hpp"
#include "parquet_reader.hpp"
#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/common/vector/vector_writer.hpp"
#include "duckdb/storage/compression/alp/algorithm/alp.hpp"

namespace duckdb {

template <class T>
static T ReadAlpLE(ByteBuffer &buffer) {
	buffer.Available(sizeof(T));
	auto value = LoadLE<T>(buffer.GetCurrentLoc());
	buffer.UnsafeInc(sizeof(T));
	return value;
}

AlpDecoder::AlpDecoder(ColumnReader &reader) : reader(reader) {
}

void AlpDecoder::CorruptPage(const char *reason) const {
	throw DataCorruptionException("Failed to read file \"%s\": invalid Parquet ALP data in column \"%s\": %s",
	                              reader.Reader().GetFileName(), reader.Schema().name, reason);
}

void AlpDecoder::InitializePage(idx_t page_value_count) {
	const auto type = reader.Schema().parquet_type;
	if (type != duckdb_parquet::Type::FLOAT && type != duckdb_parquet::Type::DOUBLE) {
		throw InvalidInputException(
		    "Failed to read file \"%s\": Parquet ALP column \"%s\" must have physical type FLOAT or DOUBLE",
		    reader.Reader().GetFileName(), reader.Schema().name);
	}

	const auto expected_type = type == duckdb_parquet::Type::FLOAT ? PhysicalType::FLOAT : PhysicalType::DOUBLE;
	const auto &logical_type = reader.Type();
	const auto is_null_type = logical_type.id() == LogicalTypeId::SQLNULL;
	if (!is_null_type && logical_type.InternalType() != expected_type) {
		throw InvalidInputException("Failed to read file \"%s\": Parquet ALP column \"%s\" has incompatible type %s",
		                            reader.Reader().GetFileName(), reader.Schema().name, logical_type.ToString());
	}

	auto &block = *reader.block;
	if (block.GetRemaining() < 3 * sizeof(uint8_t) + sizeof(int32_t)) {
		CorruptPage("truncated page header");
	}
	const auto mode = block.Read<uint8_t>();
	const auto integer_encoding = block.Read<uint8_t>();
	if (mode != 0 || integer_encoding != 0) {
		throw InvalidInputException(
		    "Failed to read file \"%s\": Parquet ALP column \"%s\" has unsupported mode (%u) or integer encoding (%u)",
		    reader.Reader().GetFileName(), reader.Schema().name, mode, integer_encoding);
	}
	const auto log_vector_size = block.Read<uint8_t>();
	if (log_vector_size < 3 || log_vector_size > 15) {
		CorruptPage("invalid vector size");
	}
	const auto count = ReadAlpLE<int32_t>(block);
	if (count < 0 || idx_t(count) > page_value_count || (is_null_type && count != 0)) {
		CorruptPage("invalid page value count");
	}

	num_values = idx_t(count);
	vector_size = idx_t(1) << log_vector_size;
	const auto vector_count = num_values / vector_size + (num_values % vector_size != 0);
	offsets_start = block.GetOffset();
	offsets_size = vector_count * sizeof(uint32_t);
	payload_size = block.GetRemaining();
	if (offsets_size > payload_size) {
		CorruptPage("truncated vector offset table");
	}
	if (vector_count == 0 ? payload_size != 0 : LoadLE<uint32_t>(block.GetCurrentLoc()) != offsets_size) {
		CorruptPage("invalid vector offset table");
	}

	value_offset = 0;
	decoded_start = 0;
	decoded_end = 0;
}

template <class T>
void AlpDecoder::DecodeVector(idx_t vector_start) {
	using unsigned_t = typename std::conditional<sizeof(T) == 4, uint32_t, uint64_t>::type;
	using signed_t = typename std::make_signed<unsigned_t>::type;

	const auto vector_index = vector_start / vector_size;
	const auto offset_index = vector_index * sizeof(uint32_t);
	const auto offsets = reader.block->GetPtrAt(offsets_start);
	const idx_t start = LoadLE<uint32_t>(offsets + offset_index);
	const auto next_offset_index = offset_index + sizeof(uint32_t);
	const idx_t end = next_offset_index < offsets_size ? LoadLE<uint32_t>(offsets + next_offset_index) : payload_size;
	if (start < offsets_size || start >= end || end > payload_size) {
		CorruptPage("invalid vector offsets");
	}
	if (end - start < 3 * sizeof(uint8_t) + sizeof(uint16_t) + sizeof(unsigned_t)) {
		CorruptPage("truncated vector header");
	}
	ByteBuffer input(offsets + start, end - start);
	const auto count = MinValue(vector_size, num_values - vector_start);
	const auto exponent = input.Read<uint8_t>();
	const auto factor = input.Read<uint8_t>();
	const auto exception_count = ReadAlpLE<uint16_t>(input);
	const auto frame = ReadAlpLE<unsigned_t>(input);
	const auto bit_width = input.Read<uint8_t>();
	if (exponent > AlpTypedConstants<T>::MAX_EXPONENT || factor > exponent || exception_count > count ||
	    bit_width > sizeof(unsigned_t) * 8) {
		CorruptPage("invalid vector header");
	}

	const idx_t packed_size = (count * bit_width + 7) / 8;
	const auto position_bytes = exception_count * sizeof(uint16_t);
	const auto exception_bytes = exception_count * sizeof(T);
	if (input.GetRemaining() != packed_size + position_bytes + exception_bytes) {
		CorruptPage("invalid vector length");
	}
	ByteBuffer packed(input.GetCurrentLoc(), packed_size);
	input.Inc(packed_size);
	const auto positions = input.GetCurrentLoc();
	input.Inc(position_bytes);

	auto &decoded = reader.encoding_buffers[0];
	decoded.Resize(reader.GetAllocator(), count * sizeof(T));
	const auto output = decoded.GetCurrentLoc();
	const alp::AlpEncodingIndices indices(exponent, factor);
	if (bit_width == 0) {
		const auto value =
		    alp::AlpCompression<T, true>::DecodeValue(Load<signed_t>(const_data_ptr_cast(&frame)), indices);
		for (idx_t i = 0; i < count; i++) {
			Store(value, output + i * sizeof(T));
		}
	} else {
		unsigned_t deltas[AlpConstants::ALP_VECTOR_SIZE];
		bitpacking_width_t bit_offset = 0;
		for (idx_t start_index = 0; start_index < count; start_index += AlpConstants::ALP_VECTOR_SIZE) {
			const auto batch = MinValue<idx_t>(AlpConstants::ALP_VECTOR_SIZE, count - start_index);
			ParquetDecodeUtils::BitUnpack(packed, bit_offset, deltas, batch, bit_width);
			for (idx_t i = 0; i < batch; i++) {
				const unsigned_t encoded = deltas[i] + frame;
				const auto integer = Load<signed_t>(const_data_ptr_cast(&encoded));
				Store(alp::AlpCompression<T, true>::DecodeValue(integer, indices),
				      output + (start_index + i) * sizeof(T));
			}
		}
	}

	for (idx_t i = 0; i < exception_count; i++) {
		const auto position = LoadLE<uint16_t>(positions + i * sizeof(uint16_t));
		if (position >= count) {
			CorruptPage("invalid exception position");
		}
		//! Copy IEEE 754 bits directly, including signed zero and NaN payloads.
		Store(ReadAlpLE<unsigned_t>(input), output + position * sizeof(T));
	}

	decoded_start = vector_start;
	decoded_end = vector_start + count;
}

void AlpDecoder::CheckValueCount(idx_t value_count, idx_t row_count) const {
	const auto remaining = num_values - value_offset;
	if (value_count > remaining || (row_count == reader.page_rows_available && value_count != remaining)) {
		CorruptPage("value count does not match the definition levels");
	}
}

template <class T>
void AlpDecoder::ReadValues(const uint8_t *defines, idx_t read_count, Vector &result, idx_t result_offset) {
	auto writer = FlatVector::Writer<T>(result, read_count, result_offset);
	const auto max_define = reader.MaxDefine();
	for (idx_t row = result_offset; row < result_offset + read_count; row++) {
		if (defines && defines[row] != max_define) {
			writer.WriteNull();
			continue;
		}
		if (value_offset >= decoded_end) {
			DecodeVector<T>(value_offset - value_offset % vector_size);
		}
		const auto data = reader.encoding_buffers[0].GetCurrentLoc();
		writer.WriteValue(Load<T>(data + (value_offset - decoded_start) * sizeof(T)));
		value_offset++;
	}
}

void AlpDecoder::Read(const uint8_t *defines, idx_t read_count, Vector &result, idx_t result_offset) {
	CheckValueCount(reader.GetValidCount(defines, read_count, result_offset), read_count);
	if (reader.Type().id() == LogicalTypeId::SQLNULL) {
		reader.Plain(*reader.block, nullptr, read_count, result_offset, result);
		return;
	}
	if (reader.Schema().parquet_type == duckdb_parquet::Type::FLOAT) {
		ReadValues<float>(defines, read_count, result, result_offset);
	} else {
		ReadValues<double>(defines, read_count, result, result_offset);
	}
}

void AlpDecoder::Skip(const uint8_t *defines, idx_t skip_count) {
	const auto value_count = reader.GetValidCount(defines, skip_count);
	CheckValueCount(value_count, skip_count);
	value_offset += value_count;
}

} // namespace duckdb
