//===----------------------------------------------------------------------===//
//                         DuckDB
//
// parquet_column_encoding.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/enum_util.hpp"
#include "duckdb/common/identifier.hpp"
#include "duckdb/common/string.hpp"
#include "duckdb/common/types.hpp"
#include "duckdb/common/types/value.hpp"
#include "duckdb/common/unique_ptr.hpp"
#include "duckdb/common/vector.hpp"

namespace duckdb {

struct ParquetColumnEncoding;
enum class ParquetVersion : uint8_t;
class Deserializer;
class Serializer;

//! The encoding of the data pages of a column, as requested through the COLUMN_ENCODING option of the Parquet writer
enum class ParquetWriteEncoding : uint8_t {
	//! Not requested: the writer chooses
	AUTO = 0,
	PLAIN = 1,
	//! Written as PLAIN_DICTIONARY (PARQUET_VERSION V1) or RLE_DICTIONARY (PARQUET_VERSION V2)
	DICTIONARY = 2,
	DELTA_BINARY_PACKED = 3,
	DELTA_LENGTH_BYTE_ARRAY = 4,
	BYTE_STREAM_SPLIT = 5
};

template <>
const char *EnumUtil::ToChars<ParquetWriteEncoding>(ParquetWriteEncoding value);

template <>
ParquetWriteEncoding EnumUtil::FromString<ParquetWriteEncoding>(const char *value);

struct ChildColumnEncodings {
	ChildColumnEncodings();
	ChildColumnEncodings Copy() const;
	bool operator==(const ChildColumnEncodings &other) const;
	unique_ptr<identifier_map_t<ParquetColumnEncoding>> encodings;

	void Serialize(Serializer &serializer) const;
	static ChildColumnEncodings Deserialize(Deserializer &source);
};

struct ParquetColumnEncoding {
public:
	ParquetColumnEncoding();
	explicit ParquetColumnEncoding(ParquetWriteEncoding encoding);
	ParquetColumnEncoding Copy() const;
	bool operator==(const ParquetColumnEncoding &other) const;

	//! The requested encoding, only set for columns that are not nested
	ParquetWriteEncoding encoding;
	//! The requested encodings of the children of a nested column
	ChildColumnEncodings children;

	void Serialize(Serializer &serializer) const;
	static ParquetColumnEncoding Deserialize(Deserializer &source);

public:
	//! Parses and validates the value of the COLUMN_ENCODING option: a STRUCT of column names to encoding names
	static void GetColumnEncodings(const Value &encodings_value, ChildColumnEncodings &encodings,
	                               const vector<Identifier> &names, const vector<LogicalType> &sql_types,
	                               ParquetVersion parquet_version, bool write_timestamp_as_int96);
	//! The encodings the writer can use for a (non-nested) column of the given type
	static vector<ParquetWriteEncoding> SupportedEncodings(const LogicalType &type, bool write_timestamp_as_int96);
};

} // namespace duckdb
