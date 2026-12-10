#include "parquet_field_id.hpp"

#include <algorithm>
#include <unordered_map>
#include <utility>
#include <vector>

#include "duckdb/common/exception/binder_exception.hpp"
#include "duckdb/common/assert.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/helper.hpp"
#include "duckdb/common/numeric_utils.hpp"
#include "duckdb/common/optional_ptr.hpp"
#include "duckdb/common/pair.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/to_string.hpp"
#include "parquet_writer.hpp"

namespace duckdb {

using duckdb_parquet::Type;

constexpr const char *FieldID::DUCKDB_FIELD_ID;

ChildFieldIDs::ChildFieldIDs() : ids(make_uniq<identifier_map_t<FieldID>>()) {
}

ChildFieldIDs ChildFieldIDs::Copy() const {
	ChildFieldIDs result;
	for (const auto &id : *ids) {
		result.ids->emplace(id.first, id.second.Copy());
	}
	return result;
}

FieldID &ChildFieldIDs::GetOrAdd(const Identifier &name) {
	return ids->emplace(name, FieldID()).first->second;
}

FieldID::FieldID() : set(false) {
}

FieldID::FieldID(int32_t field_id_p) : set(true), field_id(field_id_p) {
}

FieldID FieldID::Copy() const {
	auto result = set ? FieldID(field_id) : FieldID();
	result.child_field_ids = child_field_ids.Copy();
	result.encoding = encoding;
	return result;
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

//===--------------------------------------------------------------------===//
// FIELD_IDS
//===--------------------------------------------------------------------===//
static case_insensitive_map_t<LogicalType> GetChildNameToTypeMap(const LogicalType &type) {
	case_insensitive_map_t<LogicalType> name_to_type_map;
	for (auto &[name, child_type] : LogicalType::GetNamedChildTypes(type)) {
		if (name == FieldID::DUCKDB_FIELD_ID) {
			throw BinderException("Cannot have column named \"%s\" with FIELD_IDS", FieldID::DUCKDB_FIELD_ID);
		}
		name_to_type_map.emplace(name.GetIdentifierName(), child_type);
	}
	return name_to_type_map;
}

void FieldID::GenerateFieldIDs(ChildFieldIDs &field_ids, idx_t &field_id, const vector<Identifier> &names,
                               const vector<LogicalType> &sql_types) {
	D_ASSERT(names.size() == sql_types.size());
	for (idx_t col_idx = 0; col_idx < names.size(); col_idx++) {
		const auto &col_name = names[col_idx];
		// the requested encoding of the column, if any, is left as it is
		auto &column = field_ids.GetOrAdd(col_name);
		D_ASSERT(!column.set);
		column.set = true;
		column.field_id = UnsafeNumericCast<int32_t>(field_id++);

		const auto &col_type = sql_types[col_idx];
		if (col_type.id() != LogicalTypeId::LIST && col_type.id() != LogicalTypeId::MAP &&
		    !StructType::IsStruct(col_type.id())) {
			continue;
		}

		vector<Identifier> child_names;
		vector<LogicalType> child_types;
		for (auto &[name, child_type] : LogicalType::GetNamedChildTypes(col_type)) {
			child_names.push_back(name);
			child_types.push_back(child_type);
		}
		GenerateFieldIDs(column.child_field_ids, field_id, child_names, child_types);
	}
}

void FieldID::GetFieldIDs(Context &context, const Value &field_ids_value, ChildFieldIDs &field_ids,
                          unordered_set<uint32_t> &unique_field_ids,
                          const case_insensitive_map_t<LogicalType> &name_to_type_map) {
	const auto &struct_type = field_ids_value.type();
	if (struct_type.id() != LogicalTypeId::STRUCT) {
		throw BinderException(
		    "Expected FIELD_IDS to be a STRUCT, e.g., {col1: 42, col2: {%s: 43, nested_col: 44}, col3: 44}",
		    FieldID::DUCKDB_FIELD_ID);
	}
	const auto &struct_children = StructValue::GetChildren(field_ids_value);
	D_ASSERT(StructType::GetChildTypes(struct_type).size() == struct_children.size());
	for (idx_t i = 0; i < struct_children.size(); i++) {
		const auto &col_name = StringUtil::Lower(StructType::GetChildName(struct_type, i).GetIdentifierName());
		if (col_name == FieldID::DUCKDB_FIELD_ID) {
			continue;
		}

		auto it = name_to_type_map.find(col_name);
		if (it == name_to_type_map.end()) {
			string names;
			for (const auto &name : name_to_type_map) {
				if (!names.empty()) {
					names += ", ";
				}
				names += name.first;
			}
			throw BinderException(
			    "Column name \"%s\" specified in FIELD_IDS not found. Consider using WRITE_PARTITION_COLUMNS if this "
			    "column is a partition column. Available column names: [%s]",
			    col_name, names);
		}

		const auto &child_value = struct_children[i];
		const auto &child_type = child_value.type();
		optional_ptr<const Value> field_id_value;
		optional_ptr<const Value> child_field_ids_value;

		if (child_type.id() == LogicalTypeId::STRUCT) {
			const auto &nested_children = StructValue::GetChildren(child_value);
			D_ASSERT(StructType::GetChildTypes(child_type).size() == nested_children.size());
			for (idx_t nested_i = 0; nested_i < nested_children.size(); nested_i++) {
				const auto &field_id_or_nested_col = StructType::GetChildName(child_type, nested_i);
				if (field_id_or_nested_col == FieldID::DUCKDB_FIELD_ID) {
					field_id_value = &nested_children[nested_i];
				} else {
					child_field_ids_value = &child_value;
				}
			}
		} else {
			field_id_value = &child_value;
		}

		// the node may already carry the requested encoding of the column; duplicate names are caught by the STRUCT
		auto &column = field_ids.GetOrAdd(Identifier(col_name));
		D_ASSERT(!column.set);
		if (field_id_value) {
			Value field_id_integer_value = field_id_value->CastAs(context, LogicalType::INTEGER);
			if (field_id_integer_value.IsNull() || IntegerValue::Get(field_id_integer_value) < 0) {
				throw BinderException("Invalid field_id %s found in FIELD_IDS: field ids must be non-negative integers",
				                      field_id_value->ToString());
			}
			const uint32_t field_id_int = UnsafeNumericCast<uint32_t>(IntegerValue::Get(field_id_integer_value));
			if (!unique_field_ids.insert(field_id_int).second) {
				throw BinderException("Duplicate field_id %s found in FIELD_IDS", field_id_integer_value.ToString());
			}
			column.set = true;
			column.field_id = UnsafeNumericCast<int32_t>(field_id_int);
		}

		if (child_field_ids_value) {
			const auto &col_type = it->second;
			if (col_type.id() != LogicalTypeId::LIST && col_type.id() != LogicalTypeId::MAP &&
			    !StructType::IsStruct(col_type.id())) {
				throw BinderException("Column \"%s\" with type \"%s\" cannot have a nested FIELD_IDS specification",
				                      col_name, LogicalTypeIdToString(col_type.id()));
			}

			GetFieldIDs(context, *child_field_ids_value, column.child_field_ids, unique_field_ids,
			            GetChildNameToTypeMap(col_type));
		}
	}
}

//===--------------------------------------------------------------------===//
// COLUMN_ENCODING
//===--------------------------------------------------------------------===//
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

vector<ParquetWriteEncoding> FieldID::SupportedEncodings(const LogicalType &type, bool write_timestamp_as_int96) {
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

static void GetColumnEncodingsRecursive(const Value &encodings_value, ChildFieldIDs &field_ids,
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
		idx_t matches = 0;
		for (auto &column : columns) {
			if (column.first == col_name) {
				col_type = &column.second;
				matches++;
			}
		}
		if (!col_type) {
			throw BinderException("Column name \"%s\" specified in COLUMN_ENCODING not found. Consider using "
			                      "WRITE_PARTITION_COLUMNS if this column is a partition column. Available column "
			                      "names: [%s]",
			                      column_path, ChildNames(columns));
		}
		if (matches > 1) {
			// a UNION member named like the tag column, "element1", cannot be told apart from it
			throw BinderException("Column name \"%s\" specified in COLUMN_ENCODING is ambiguous, it matches more than "
			                      "one column. Available column names: [%s]",
			                      column_path, ChildNames(columns));
		}

		const auto &child_value = struct_children[i];
		child_list_t<LogicalType> nested_children;
		if (col_type->id() == LogicalTypeId::VARIANT) {
			throw BinderException("Column \"%s\" with type VARIANT cannot have a COLUMN_ENCODING specification",
			                      column_path);
		}
		// the node may already carry the field id of the column; duplicate names are caught by the STRUCT
		auto &column = field_ids.GetOrAdd(col_name);
		D_ASSERT(column.encoding == ParquetWriteEncoding::AUTO);
		if (TryGetNestedChildren(*col_type, nested_children)) {
			if (child_value.IsNull() || child_value.type().id() != LogicalTypeId::STRUCT) {
				throw BinderException("Column \"%s\" with type \"%s\" is nested: its COLUMN_ENCODING specification "
				                      "should be a STRUCT of its child names to encodings, the available child names "
				                      "are: [%s]",
				                      column_path, LogicalTypeIdToString(col_type->id()), ChildNames(nested_children));
			}
			GetColumnEncodingsRecursive(child_value, column.child_field_ids, nested_children, column_path,
			                            parquet_version, write_timestamp_as_int96);
			continue;
		}
		if (!child_value.IsNull() && child_value.type().id() == LogicalTypeId::STRUCT) {
			throw BinderException("Column \"%s\" with type \"%s\" cannot have a nested COLUMN_ENCODING specification",
			                      column_path, LogicalTypeIdToString(col_type->id()));
		}
		const auto encoding = ParseEncoding(child_value, column_path);
		const auto supported = FieldID::SupportedEncodings(*col_type, write_timestamp_as_int96);
		if (std::find(supported.begin(), supported.end(), encoding) == supported.end()) {
			throw BinderException("Encoding %s specified in COLUMN_ENCODING cannot be used for column \"%s\" with type "
			                      "\"%s\". Supported encodings for this column: %s",
			                      EnumUtil::ToChars(encoding), column_path, col_type->ToString(),
			                      EncodingsToString(supported));
		}
		if (parquet_version == ParquetVersion::V1 && EncodingRequiresV2(encoding)) {
			throw BinderException(
			    "Encoding %s specified in COLUMN_ENCODING for column \"%s\" requires PARQUET_VERSION V2",
			    EnumUtil::ToChars(encoding), column_path);
		}
		column.encoding = encoding;
	}
}

void FieldID::GetColumnEncodings(const Value &encodings_value, ChildFieldIDs &field_ids,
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
	GetColumnEncodingsRecursive(encodings_value, field_ids, columns, string(), parquet_version,
	                            write_timestamp_as_int96);
}

} // namespace duckdb
