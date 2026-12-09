#include "reader/string_column_reader.hpp"

#include <stddef.h>
#include <utility>

#include "utf8proc_wrapper.hpp"
#include "parquet_reader.hpp"
#include "duckdb/common/types/blob.hpp"
#include "duckdb/common/helper.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/swar.hpp"
#include "duckdb/common/types/vector_buffer.hpp"
#include "duckdb/common/unique_ptr.hpp"
#include "duckdb/common/vector/string_vector.hpp"
#include "parquet_column_schema.hpp"
#include "parquet_types.h"
#include "parquet_timestamp.hpp"

namespace duckdb {
class Vector;
struct SelectionVector;

//===--------------------------------------------------------------------===//
// String Column Reader
//===--------------------------------------------------------------------===//
StringColumnReader::StringColumnReader(const ParquetReader &reader, const ParquetColumnSchema &schema)
    : ColumnReader(reader, schema), string_column_type(GetStringColumnType(Type())) {
	fixed_width_string_length = 0;
	if (schema.parquet_type == Type::FIXED_LEN_BYTE_ARRAY) {
		fixed_width_string_length = schema.type_length;
	}
	if (schema.parquet_type == Type::INT96) {
		// INT96 is read as a raw 12-byte blob for int96_as='struct' (which converts it to STRUCT(date, time))
		fixed_width_string_length = sizeof(Int96);
	}
}

bool StringColumnReader::IsValid(const char *str_data, uint32_t str_len, const bool is_varchar) {
	if (!is_varchar) {
		return true;
	}
	// Verify that the string is valid UTF8.
	// technically Parquet should guarantee this, but reality is often disappointing
	UnicodeInvalidReason reason;
	size_t pos;
	auto utf_type = Utf8Proc::Analyze(str_data, str_len, &reason, &pos);
	return utf_type != UnicodeType::INVALID;
}

bool StringColumnReader::IsValid(const string &str, bool is_varchar) {
	return IsValid(str.c_str(), str.size(), is_varchar);
}

string_t StringColumnReader::VerifyString(const char *str_data, uint32_t str_len, const bool is_varchar) {
	if (!is_varchar) {
		return string_t(str_data, str_len);
	}
	if (Utf8Proc::Analyze(str_data, str_len) != UnicodeType::INVALID) {
		return string_t(str_data, str_len);
	}

	switch (reader.parquet_options.utf8_validation_option) {
	case StringColumnReader::Utf8ValidationOption::STRICT_UTF8:
		throw InvalidInputException(
		    "Invalid string encoding found in Parquet file \"%s\": value \"%s\" is not valid UTF8!",
		    reader.GetFileName(), Blob::ToString(string_t(str_data, str_len)));

	case StringColumnReader::Utf8ValidationOption::REPLACE_UTF8: {
		if (!current_plain_result) {
			throw InternalException("VerifyString: REPLACE mode requires current_plain_result to be set");
		}
		auto target = StringVector::EmptyString(*current_plain_result, str_len);
		auto output = target.GetDataWriteable();
		memcpy(output, str_data, str_len);
		Utf8Proc::MakeValid(output, str_len);
		target.Finalize();
		return target;
	}

	case StringColumnReader::Utf8ValidationOption::IGNORE_UTF8: {
		if (!current_plain_result) {
			throw InternalException("VerifyString: IGNORE mode requires current_plain_result to be set");
		}
		auto new_str = Utf8Proc::RemoveInvalid(str_data, str_len);
		auto target = StringVector::EmptyString(*current_plain_result, new_str.size());
		auto output = target.GetDataWriteable();
		memcpy(output, new_str.data(), new_str.size()); // NOLINT(bugprone-not-null-terminated-result)
		target.Finalize();
		return target;
	}

	default:
		throw InternalException("Unimplemented Utf8ValidationOption");
	}
}

string_t StringColumnReader::VerifyString(const char *str_data, uint32_t str_len) {
	switch (string_column_type) {
	case StringColumnType::VARCHAR:
		return VerifyString(str_data, str_len, true);
	case StringColumnType::JSON: {
		const auto error = StringUtil::ValidateJSON(str_data, str_len);
		if (!error.empty()) {
			throw InvalidInputException("Invalid JSON found in Parquet file: %s", error);
		}
		return string_t(str_data, str_len);
	}
	case StringColumnType::OTHER:
		return string_t(str_data, str_len);
	default:
		throw InternalException("Unimplemented StringColumnType");
	}
}

class ParquetStringVectorBuffer : public AuxiliaryDataHolder {
public:
	explicit ParquetStringVectorBuffer(shared_ptr<ResizeableBuffer> buffer_p, BufferHandle handle_p)
	    : buffer(std::move(buffer_p)), handle(std::move(handle_p)) {
	}

private:
	shared_ptr<ResizeableBuffer> buffer;
	BufferHandle handle;
};

void StringColumnReader::ReferenceBlock(Vector &result, shared_ptr<ResizeableBuffer> &block,
                                        BufferManager &buffer_manager) {
	auto &block_handle = block->GetBlockHandle();
	BufferHandle buffer_handle;
	if (block_handle) {
		buffer_handle = buffer_manager.Pin(block_handle);
	}
	StringVector::AddAuxiliaryData(result, make_uniq<ParquetStringVectorBuffer>(block, std::move(buffer_handle)));
}

static bool PlainRemainderIsASCII(const_data_ptr_t data, idx_t remaining) {
	while (remaining >= SwarBlock::SIZE) {
		if (SwarBlock::HasHighBits(data)) {
			return false;
		}
		data += SwarBlock::SIZE;
		remaining -= SwarBlock::SIZE;
	}
	while (remaining >= SwarWord::SIZE) {
		if (!SwarWord::IsAscii(Load<uint64_t>(data))) {
			return false;
		}
		data += SwarWord::SIZE;
		remaining -= SwarWord::SIZE;
	}
	while (remaining--) {
		if (*data++ & 0x80) {
			return false;
		}
	}
	return true;
}

void StringColumnReader::ResetPage() {
	ascii_state = ASCIIState::FIRST_READ;
}

bool StringColumnReader::PlainDataIsASCII(const ByteBuffer &plain_data) {
	// Only a genuine PLAIN page is consumed monotonically. Other decoders can pass regenerated buffers to Plain.
	// Dictionary initialization precedes ResetPage and must not reuse the previous page's ASCII state.
	if (GetEncoding() != ColumnEncoding::PLAIN || string_column_type != StringColumnType::VARCHAR) {
		return false;
	}
	if (ascii_state == ASCIIState::FIRST_READ) {
		// Delay the page scan until a second eligible batch, so small LIMITs do not pay for it.
		ascii_state = ASCIIState::CHECK_REMAINDER;
	} else if (ascii_state == ASCIIState::CHECK_REMAINDER) {
		// ASCII length prefixes and payload imply that each remaining string is independently valid UTF8.
		ascii_state = PlainRemainderIsASCII(plain_data.GetCurrentLoc(), plain_data.GetRemaining())
		                  ? ASCIIState::ASCII
		                  : ASCIIState::NOT_ASCII;
	}
	return ascii_state == ASCIIState::ASCII;
}

template <bool VALIDATE>
struct StringColumnReader::PlainConversion {
	template <bool CHECKED>
	static string_t PlainRead(ByteBuffer &plain_data, ColumnReader &reader) {
		auto &scr = static_cast<StringColumnReader &>(reader);
		uint32_t str_len =
		    scr.fixed_width_string_length == 0 ? plain_data.Read<uint32_t>() : scr.fixed_width_string_length;
		plain_data.Available(str_len);
		auto plain_str = char_ptr_cast(plain_data.GetCurrentLoc());
		auto ret_str = VALIDATE ? scr.VerifyString(plain_str, str_len) : string_t(plain_str, str_len);
		plain_data.Inc(str_len);
		return ret_str;
	}
	template <bool CHECKED>
	static void PlainSkip(ByteBuffer &plain_data, ColumnReader &reader) {
		auto &scr = static_cast<StringColumnReader &>(reader);
		uint32_t str_len =
		    scr.fixed_width_string_length == 0 ? plain_data.Read<uint32_t>() : scr.fixed_width_string_length;
		plain_data.Inc(str_len);
	}
	static bool PlainAvailable(const ByteBuffer &plain_data, const idx_t count) {
		return false;
	}
	static idx_t PlainConstantSize() {
		return 0;
	}
};

void StringColumnReader::Plain(shared_ptr<ResizeableBuffer> &plain_data, uint8_t *defines, idx_t num_values,
                               idx_t result_offset, Vector &result) {
	ReferenceBlock(result, plain_data, GetBufferManager());
	ResultGuard result_guard(*this, result);
	// Large dictionaries are decoded in a single call. Check this buffer once without changing the data page state.
	const bool large_ascii_batch = num_values > STANDARD_VECTOR_SIZE &&
	                               string_column_type == StringColumnType::VARCHAR &&
	                               PlainRemainderIsASCII(plain_data->GetCurrentLoc(), plain_data->GetRemaining());
	if (large_ascii_batch || PlainDataIsASCII(*plain_data)) {
		PlainTemplated<string_t, PlainConversion<false>>(*plain_data, defines, num_values, result_offset, result);
	} else {
		PlainTemplated<string_t, PlainConversion<true>>(*plain_data, defines, num_values, result_offset, result);
	}
}

void StringColumnReader::PlainSelect(shared_ptr<ResizeableBuffer> &plain_data, uint8_t *defines, idx_t num_values,
                                     Vector &result, const SelectionVector &sel, idx_t count) {
	ReferenceBlock(result, plain_data, GetBufferManager());
	ResultGuard result_guard(*this, result);
	// For sparse selections, checking individual strings is cheaper than scanning the page remainder.
	static constexpr idx_t ASCII_SCAN_RATIO = 8;
	if (count > num_values / ASCII_SCAN_RATIO && PlainDataIsASCII(*plain_data)) {
		PlainSelectTemplated<string_t, PlainConversion<false>>(*plain_data, defines, num_values, result, sel, count);
	} else {
		PlainSelectTemplated<string_t, PlainConversion<true>>(*plain_data, defines, num_values, result, sel, count);
	}
}

void StringColumnReader::PlainSkip(ByteBuffer &plain_data, uint8_t *defines, idx_t num_values) {
	PlainSkipTemplated<PlainConversion<true>>(plain_data, defines, num_values);
}

} // namespace duckdb
