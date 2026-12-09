#include "parquet_column_encoding.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/common/exception/binder_exception.hpp"
#include "duckdb/common/string_util.hpp"
#include "parquet_writer.hpp"

#include <algorithm>

namespace duckdb {

using duckdb_parquet::Type;

ChildColumnEncodings::ChildColumnEncodings() : encodings(make_uniq<identifier_map_t<ParquetColumnEncoding>>()) {
}

ChildColumnEncodings ChildColumnEncodings::Copy() const {
	ChildColumnEncodings result;
	for (const auto &encoding : *encodings) {
		result.encodings->emplace(encoding.first, encoding.second.Copy());
	}
	return result;
}

bool ChildColumnEncodings::operator==(const ChildColumnEncodings &other) const {
	if (encodings->size() != other.encodings->size()) {
		return false;
	}
	for (const auto &encoding : *encodings) {
		auto other_it = other.encodings->find(encoding.first);
		if (other_it == other.encodings->end() || !(encoding.second == other_it->second)) {
			return false;
		}
	}
	return true;
}

ParquetColumnEncoding::ParquetColumnEncoding() : encoding(ParquetWriteEncoding::AUTO) {
}

ParquetColumnEncoding::ParquetColumnEncoding(ParquetWriteEncoding encoding_p) : encoding(encoding_p) {
}

ParquetColumnEncoding ParquetColumnEncoding::Copy() const {
	ParquetColumnEncoding result(encoding);
	result.children = children.Copy();
	return result;
}

bool ParquetColumnEncoding::operator==(const ParquetColumnEncoding &other) const {
	return encoding == other.encoding && children == other.children;
}

template <>
const char *EnumUtil::ToChars<ParquetWriteEncoding>(ParquetWriteEncoding value) {
	switch (value) {
	case ParquetWriteEncoding::AUTO:
		return "AUTO";
	case ParquetWriteEncoding::PLAIN:
		return "PLAIN";
	case ParquetWriteEncoding::DICTIONARY:
		return "RLE_DICTIONARY";
	case ParquetWriteEncoding::DELTA_BINARY_PACKED:
		return "DELTA_BINARY_PACKED";
	case ParquetWriteEncoding::DELTA_LENGTH_BYTE_ARRAY:
		return "DELTA_LENGTH_BYTE_ARRAY";
	case ParquetWriteEncoding::BYTE_STREAM_SPLIT:
		return "BYTE_STREAM_SPLIT";
	default:
		throw NotImplementedException(StringUtil::Format("Enum value: '%s' not implemented", value));
	}
}

template <>
ParquetWriteEncoding EnumUtil::FromString<ParquetWriteEncoding>(const char *value) {
	if (StringUtil::Equals(value, "AUTO")) {
		return ParquetWriteEncoding::AUTO;
	}
	if (StringUtil::Equals(value, "PLAIN")) {
		return ParquetWriteEncoding::PLAIN;
	}
	if (StringUtil::Equals(value, "RLE_DICTIONARY")) {
		return ParquetWriteEncoding::DICTIONARY;
	}
	if (StringUtil::Equals(value, "DELTA_BINARY_PACKED")) {
		return ParquetWriteEncoding::DELTA_BINARY_PACKED;
	}
	if (StringUtil::Equals(value, "DELTA_LENGTH_BYTE_ARRAY")) {
		return ParquetWriteEncoding::DELTA_LENGTH_BYTE_ARRAY;
	}
	if (StringUtil::Equals(value, "BYTE_STREAM_SPLIT")) {
		return ParquetWriteEncoding::BYTE_STREAM_SPLIT;
	}
	throw NotImplementedException(StringUtil::Format("Enum value: '%s' not implemented", value));
}

static string EncodingsToString(const vector<ParquetWriteEncoding> &encodings) {
	string result;
	for (auto &encoding : encodings) {
		if (!result.empty()) {
			result += ", ";
		}
		result += EnumUtil::ToChars(encoding);
	}
	return result;
}

vector<ParquetWriteEncoding> ParquetColumnEncoding::SupportedEncodings(const LogicalType &type,
                                                                       bool write_timestamp_as_int96) {
	switch (type.id()) {
	case LogicalTypeId::BOOLEAN:
		return {ParquetWriteEncoding::PLAIN};
	case LogicalTypeId::ENUM:
		// the dictionary of an ENUM is its dictionary page
		return {ParquetWriteEncoding::DICTIONARY};
	case LogicalTypeId::DECIMAL:
		if (type.InternalType() == PhysicalType::INT128 || type.InternalType() == PhysicalType::VARCHAR) {
			return {ParquetWriteEncoding::PLAIN};
		}
		break;
	default:
		break;
	}
	vector<ParquetWriteEncoding> result {ParquetWriteEncoding::PLAIN, ParquetWriteEncoding::DICTIONARY};
	switch (ParquetWriter::DuckDBTypeToParquetType(type, write_timestamp_as_int96)) {
	case Type::INT32:
	case Type::INT64:
		result.push_back(ParquetWriteEncoding::DELTA_BINARY_PACKED);
		result.push_back(ParquetWriteEncoding::BYTE_STREAM_SPLIT);
		break;
	case Type::FLOAT:
	case Type::DOUBLE:
	case Type::FIXED_LEN_BYTE_ARRAY:
		result.push_back(ParquetWriteEncoding::BYTE_STREAM_SPLIT);
		break;
	case Type::BYTE_ARRAY:
		result.push_back(ParquetWriteEncoding::DELTA_LENGTH_BYTE_ARRAY);
		break;
	default:
		break;
	}
	return result;
}

static ParquetWriteEncoding ParseEncoding(const Value &value, const string &column_path) {
	if (!value.IsNull() && value.type().id() == LogicalTypeId::VARCHAR) {
		const auto name = StringUtil::Upper(StringValue::Get(value));
		if (name == "PLAIN") {
			return ParquetWriteEncoding::PLAIN;
		}
		if (name == "RLE_DICTIONARY" || name == "PLAIN_DICTIONARY") {
			return ParquetWriteEncoding::DICTIONARY;
		}
		if (name == "DELTA_BINARY_PACKED") {
			return ParquetWriteEncoding::DELTA_BINARY_PACKED;
		}
		if (name == "DELTA_LENGTH_BYTE_ARRAY") {
			return ParquetWriteEncoding::DELTA_LENGTH_BYTE_ARRAY;
		}
		if (name == "BYTE_STREAM_SPLIT") {
			return ParquetWriteEncoding::BYTE_STREAM_SPLIT;
		}
	}
	throw BinderException(
	    "Unsupported encoding %s specified in COLUMN_ENCODING for column \"%s\". Supported encodings: "
	    "PLAIN, RLE_DICTIONARY, DELTA_BINARY_PACKED, DELTA_LENGTH_BYTE_ARRAY, BYTE_STREAM_SPLIT",
	    value.ToSQLString(), column_path);
}

static bool EncodingRequiresV2(ParquetWriteEncoding encoding) {
	switch (encoding) {
	case ParquetWriteEncoding::DELTA_BINARY_PACKED:
	case ParquetWriteEncoding::DELTA_LENGTH_BYTE_ARRAY:
	case ParquetWriteEncoding::BYTE_STREAM_SPLIT:
		return true;
	default:
		return false;
	}
}

//! The children of a nested column, named like the nested FIELD_IDS: the fields of a STRUCT, "element" for a LIST or
//! ARRAY, "key" and "value" for a MAP
static bool TryGetNestedChildren(const LogicalType &type, child_list_t<LogicalType> &children) {
	switch (type.id()) {
	case LogicalTypeId::STRUCT:
	case LogicalTypeId::LIST:
	case LogicalTypeId::ARRAY:
	case LogicalTypeId::MAP:
		children = LogicalType::GetNamedChildTypes(type);
		return true;
	case LogicalTypeId::TUPLE:
	case LogicalTypeId::UNION:
		children = TupleType::NamedChildren(type);
		return true;
	default:
		return false;
	}
}

static string ChildNames(const child_list_t<LogicalType> &children) {
	string result;
	for (auto &child : children) {
		if (!result.empty()) {
			result += ", ";
		}
		result += child.first.GetIdentifierName();
	}
	return result;
}

static void GetColumnEncodingsRecursive(const Value &encodings_value, ChildColumnEncodings &encodings,
                                        const child_list_t<LogicalType> &columns, const string &parent_path,
                                        ParquetVersion parquet_version, bool write_timestamp_as_int96) {
	const auto &struct_type = encodings_value.type();
	const auto &struct_children = StructValue::GetChildren(encodings_value);
	D_ASSERT(StructType::GetChildTypes(struct_type).size() == struct_children.size());
	for (idx_t i = 0; i < struct_children.size(); i++) {
		const auto &col_name = StructType::GetChildName(struct_type, i);
		const auto column_path =
		    parent_path.empty() ? col_name.GetIdentifierName() : parent_path + "." + col_name.GetIdentifierName();

		optional_ptr<const LogicalType> col_type;
		for (auto &column : columns) {
			if (column.first == col_name) {
				col_type = &column.second;
				break;
			}
		}
		if (!col_type) {
			throw BinderException("Column name \"%s\" specified in COLUMN_ENCODING not found. Consider using "
			                      "WRITE_PARTITION_COLUMNS if this column is a partition column. Available column "
			                      "names: [%s]",
			                      column_path, ChildNames(columns));
		}
		// duplicate names are caught by the STRUCT
		D_ASSERT(encodings.encodings->find(col_name) == encodings.encodings->end());

		const auto &child_value = struct_children[i];
		ParquetColumnEncoding column_encoding;
		child_list_t<LogicalType> nested_children;
		if (col_type->id() == LogicalTypeId::VARIANT) {
			throw BinderException("Column \"%s\" with type VARIANT cannot have a COLUMN_ENCODING specification",
			                      column_path);
		} else if (TryGetNestedChildren(*col_type, nested_children)) {
			if (child_value.IsNull() || child_value.type().id() != LogicalTypeId::STRUCT) {
				throw BinderException("Column \"%s\" with type \"%s\" is nested: its COLUMN_ENCODING specification "
				                      "should be a STRUCT of its child names to encodings, the available child names "
				                      "are: [%s]",
				                      column_path, LogicalTypeIdToString(col_type->id()), ChildNames(nested_children));
			}
			GetColumnEncodingsRecursive(child_value, column_encoding.children, nested_children, column_path,
			                            parquet_version, write_timestamp_as_int96);
		} else {
			if (!child_value.IsNull() && child_value.type().id() == LogicalTypeId::STRUCT) {
				throw BinderException(
				    "Column \"%s\" with type \"%s\" cannot have a nested COLUMN_ENCODING specification", column_path,
				    LogicalTypeIdToString(col_type->id()));
			}
			const auto encoding = ParseEncoding(child_value, column_path);
			const auto supported = ParquetColumnEncoding::SupportedEncodings(*col_type, write_timestamp_as_int96);
			if (std::find(supported.begin(), supported.end(), encoding) == supported.end()) {
				throw BinderException(
				    "Encoding %s specified in COLUMN_ENCODING cannot be used for column \"%s\" with type "
				    "\"%s\". Supported encodings for this column: %s",
				    EnumUtil::ToChars(encoding), column_path, col_type->ToString(), EncodingsToString(supported));
			}
			if (parquet_version == ParquetVersion::V1 && EncodingRequiresV2(encoding)) {
				throw BinderException(
				    "Encoding %s specified in COLUMN_ENCODING for column \"%s\" requires PARQUET_VERSION V2",
				    EnumUtil::ToChars(encoding), column_path);
			}
			column_encoding.encoding = encoding;
		}
		encodings.encodings->emplace(col_name, std::move(column_encoding));
	}
}

void ParquetColumnEncoding::GetColumnEncodings(const Value &encodings_value, ChildColumnEncodings &encodings,
                                               const vector<Identifier> &names, const vector<LogicalType> &sql_types,
                                               ParquetVersion parquet_version, bool write_timestamp_as_int96) {
	if (encodings_value.IsNull() || encodings_value.type().id() != LogicalTypeId::STRUCT) {
		throw BinderException("Expected COLUMN_ENCODING to be a STRUCT of column names to encodings, e.g., {col1: "
		                      "'DELTA_BINARY_PACKED', col2: 'RLE_DICTIONARY', col3: {nested_col: 'PLAIN'}}");
	}
	D_ASSERT(names.size() == sql_types.size());
	child_list_t<LogicalType> columns;
	for (idx_t col_idx = 0; col_idx < names.size(); col_idx++) {
		columns.emplace_back(names[col_idx], sql_types[col_idx]);
	}
	GetColumnEncodingsRecursive(encodings_value, encodings, columns, string(), parquet_version,
	                            write_timestamp_as_int96);
}

} // namespace duckdb
