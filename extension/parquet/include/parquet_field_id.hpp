#pragma once

#include <stdint.h>
#include <string>
#include <unordered_set>

#include "duckdb/common/serializer/buffered_file_writer.hpp"
#include "duckdb/common/case_insensitive_map.hpp"
#include "duckdb/common/enum_util.hpp"
#include "duckdb/common/string.hpp"
#include "duckdb/common/typedefs.hpp"
#include "duckdb/common/types.hpp"
#include "duckdb/common/types/value.hpp"
#include "duckdb/common/unique_ptr.hpp"
#include "duckdb/common/vector.hpp"

namespace duckdb {

struct FieldID;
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

//! The per-column properties of the children of a nested column (or of the top-level columns), by name
struct ChildFieldIDs {
	ChildFieldIDs();
	ChildFieldIDs Copy() const;
	unique_ptr<identifier_map_t<FieldID>> ids;

	//! Returns the properties of the named child, adding an empty node if there is none yet
	FieldID &GetOrAdd(const Identifier &name);

	void Serialize(Serializer &serializer) const;
	static ChildFieldIDs Deserialize(Deserializer &source);
};

//! The properties the writer attaches to one column: the field id (FIELD_IDS) and the requested encoding
//! (COLUMN_ENCODING), each set by its own option, plus the properties of the children of a nested column
struct FieldID {
public:
	static constexpr const auto DUCKDB_FIELD_ID = "__duckdb_field_id";
	FieldID();
	explicit FieldID(int32_t field_id);
	FieldID Copy() const;
	bool set;
	int32_t field_id = 0;
	ChildFieldIDs child_field_ids;
	//! The encoding requested for a column that is not nested, AUTO if none was requested
	ParquetWriteEncoding encoding = ParquetWriteEncoding::AUTO;

	void Serialize(Serializer &serializer) const;
	static FieldID Deserialize(Deserializer &source);

public:
	static void GenerateFieldIDs(ChildFieldIDs &field_ids, idx_t &field_id, const vector<Identifier> &names,
	                             const vector<LogicalType> &sql_types);
	static void GetFieldIDs(Context &context, const Value &field_ids_value, ChildFieldIDs &field_ids,
	                        unordered_set<uint32_t> &unique_field_ids,
	                        const case_insensitive_map_t<LogicalType> &name_to_type_map);
	//! Parses and validates the value of the COLUMN_ENCODING option: a STRUCT of column names to encoding names
	static void GetColumnEncodings(const Value &encodings_value, ChildFieldIDs &field_ids,
	                               const vector<Identifier> &names, const vector<LogicalType> &sql_types,
	                               ParquetVersion parquet_version, bool write_timestamp_as_int96);
	//! The encodings the writer can use for a (non-nested) column of the given type
	static vector<ParquetWriteEncoding> SupportedEncodings(const LogicalType &type, bool write_timestamp_as_int96);
};

} // namespace duckdb
