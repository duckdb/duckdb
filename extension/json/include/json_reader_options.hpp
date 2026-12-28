//===----------------------------------------------------------------------===//
//                         DuckDB
//
// json_reader_options.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "json_common.hpp"
#include "duckdb/common/case_insensitive_map.hpp"
#include "duckdb/common/optional.hpp"
#include "duckdb/common/optional_idx.hpp"
#include "duckdb/common/shared_ptr.hpp"
#include "duckdb/common/enums/file_compression_type.hpp"
#include "json_enums.hpp"
#include "duckdb/common/types/timestamp.hpp"
#include "duckdb/common/types/type_map.hpp"
#include "duckdb/function/scalar/strftime_format.hpp"

namespace duckdb {

//! Per-field date/timestamp format index resolved by schema auto-detection
struct DateFormatNode {
	explicit DateFormatNode(bool case_insensitive_keys_p = false) : case_insensitive_keys(case_insensitive_keys_p) {
	}

	optional_ptr<const DateFormatNode> GetChild(const string &key) const {
		if (case_insensitive_keys) {
			auto it = ci_children.find(key);
			return it != ci_children.end() ? it->second.get() : nullptr;
		}
		auto it = children.find(key);
		return it != children.end() ? it->second.get() : nullptr;
	}

	optional_ptr<const DateFormatNode> GetListChild() const {
		return child.get();
	}

	void SetChild(const string &key, unique_ptr<DateFormatNode> child_node) {
		if (case_insensitive_keys) {
			ci_children.emplace(key, std::move(child_node));
		} else {
			children.emplace(key, std::move(child_node));
		}
	}

	optional_idx date_format_idx;
	optional_idx timestamp_format_idx;
	bool case_insensitive_keys = false;
	unique_ptr<DateFormatNode> child;
	unordered_map<string, unique_ptr<DateFormatNode>> children;
	case_insensitive_map_t<unique_ptr<DateFormatNode>> ci_children;
};

struct DateFormatMap {
	friend class MutableDateFormatMap;

public:
	static constexpr idx_t ISO_FORMAT_INDEX = DConstants::INVALID_INDEX - 1;

	explicit DateFormatMap(type_id_map_t<vector<StrpTimeFormat>> candidate_formats_p,
	                       bool allow_iso_timestamp_p = false)
	    : candidate_formats(std::move(candidate_formats_p)), allow_iso_timestamp(allow_iso_timestamp_p) {
	}

	bool HasFormats(LogicalTypeId type) const {
		return HasFormats(candidate_formats, type);
	}

	bool AllowIsoTimestamp() const {
		return allow_iso_timestamp;
	}

	const StrpTimeFormat &GetFormat(LogicalTypeId type) const {
		D_ASSERT(candidate_formats.find(type) != candidate_formats.end());
		return candidate_formats.find(type)->second.back();
	}

	const vector<StrpTimeFormat> &GetFormats(LogicalTypeId type) const {
		D_ASSERT(candidate_formats.find(type) != candidate_formats.end());
		return candidate_formats.find(type)->second;
	}

	void SetDetectedFormats(shared_ptr<const DateFormatNode> detected_formats_p) {
		detected_formats = std::move(detected_formats_p);
	}

	optional_ptr<const DateFormatNode> GetDetectedFormats() const {
		return detected_formats.get();
	}

public:
	static void AddFormat(type_id_map_t<vector<StrpTimeFormat>> &candidate_formats, LogicalTypeId type,
	                      const string &format_string) {
		auto &formats = candidate_formats[type];
		formats.emplace_back();
		formats.back().format_specifier = format_string;
		const auto error = StrpTimeFormat::ParseFormatSpecifier(formats.back().format_specifier, formats.back());
		if (!error.empty()) {
			formats.pop_back();
			throw InvalidInputException(error);
		}
	}

	static bool HasFormats(const type_id_map_t<vector<StrpTimeFormat>> &candidate_formats, LogicalTypeId type) {
		return candidate_formats.find(type) != candidate_formats.end();
	}

	static bool IsSpecialTimestampValue(const string_t &value) {
		auto data = value.GetData();
		auto size = value.GetSize();
		while (size > 0 && StringUtil::CharacterIsSpace(*data)) {
			data++;
			size--;
		}
		while (size > 0 && StringUtil::CharacterIsSpace(data[size - 1])) {
			size--;
		}
		return StringUtil::CIEquals(data, size, "infinity", 8) || StringUtil::CIEquals(data, size, "-infinity", 9) ||
		       StringUtil::CIEquals(data, size, "+infinity", 9) || StringUtil::CIEquals(data, size, "epoch", 5);
	}

	static bool IsIsoTimestampString(const string_t &value, bool &is_special) {
		is_special = false;
		const auto str = value.GetData();
		const auto len = value.GetSize();
		if (len == 0) {
			return false;
		}
		if (IsSpecialTimestampValue(value)) {
			is_special = true;
			return true;
		}
		// Accept optional leading spaces and 3- or 4-digit year YYYY-M[M]-D[D] followed by 'T' or whitespace
		// so bare dates stay DATE and regional DD-MM-YYYY / YY-MM-DD strings stay on their StrpTimeFormat templates.
		idx_t pos = 0;
		while (pos < len && StringUtil::CharacterIsSpace(str[pos])) {
			pos++;
		}
		idx_t year_digits = 0;
		while (pos < len && year_digits < 4 && StringUtil::CharacterIsDigit(str[pos])) {
			pos++;
			year_digits++;
		}
		if (year_digits < 3 || pos >= len || str[pos] != '-') {
			return false;
		}
		pos++;
		idx_t month_digits = 0;
		while (pos < len && month_digits < 2 && StringUtil::CharacterIsDigit(str[pos])) {
			pos++;
			month_digits++;
		}
		if (month_digits == 0 || pos >= len || str[pos] != '-') {
			return false;
		}
		pos++;
		idx_t day_digits = 0;
		while (pos < len && day_digits < 2 && StringUtil::CharacterIsDigit(str[pos])) {
			pos++;
			day_digits++;
		}
		if (day_digits == 0 || pos >= len) {
			return false;
		}
		return str[pos] == 'T' || StringUtil::CharacterIsSpace(str[pos]);
	}

	static string IsoTimestampFormatError(const string_t &value) {
		return StringUtil::Format("invalid timestamp field format: \"%s\", expected format without timezone offset is "
		                          "(YYYY-MM-DD HH:MM[:SS[.US]])",
		                          value.GetString());
	}

	static bool TryParseIsoTimestamp(const string_t &value, timestamp_t &result, string &error_message) {
		bool is_special = false;
		if (!IsIsoTimestampString(value, is_special)) {
			error_message = IsoTimestampFormatError(value);
			return false;
		}
		int32_t nanos = 0;
		// TryConvertTimestampTZ reuses `has_offset` as Date::TryConvertDate's `special` flag, so
		// `strict = true` must be skipped for specials while still rejecting trailing Z/±HH:MM offsets.
		const auto res =
		    Timestamp::TryConvertTimestamp(value.GetData(), value.GetSize(), result, false, &nanos, !is_special);
		if (res == TimestampCastResult::SUCCESS) {
			return true;
		}
		if (res == TimestampCastResult::ERROR_RANGE) {
			error_message = Timestamp::RangeError(value);
		} else {
			error_message = IsoTimestampFormatError(value);
		}
		return false;
	}

private:
	type_id_map_t<vector<StrpTimeFormat>> candidate_formats;
	bool allow_iso_timestamp = false;
	shared_ptr<const DateFormatNode> detected_formats;
};

class MutableDateFormatMap {
public:
	explicit MutableDateFormatMap(DateFormatMap &date_format_map) : date_format_map(date_format_map) {
	}

	bool HasFormats(LogicalTypeId type) {
		lock_guard<mutex> lock(format_lock);
		return date_format_map.HasFormats(type);
	}

	idx_t NumberOfFormats(LogicalTypeId type) {
		lock_guard<mutex> lock(format_lock);
		return date_format_map.candidate_formats.at(type).size();
	}

	bool AllowIsoTimestamp() {
		lock_guard<mutex> lock(format_lock);
		return date_format_map.AllowIsoTimestamp();
	}

	bool GetFormatAtIndex(LogicalTypeId type, idx_t index, StrpTimeFormat &format) {
		lock_guard<mutex> lock(format_lock);
		auto &formats = date_format_map.candidate_formats.at(type);
		if (index >= formats.size()) {
			return false;
		}
		format = formats[index];
		return true;
	}

private:
	mutex format_lock;
	DateFormatMap &date_format_map;
};

struct JSONReaderOptions {
	//! Scan type
	JSONScanType type = JSONScanType::READ_JSON;
	//! The format of the JSON
	JSONFormat format = JSONFormat::AUTO_DETECT;
	//! Whether record types in the JSON
	JSONRecordType record_type = JSONRecordType::AUTO_DETECT;
	//! Whether file is compressed or not, and if so which compression type
	FileCompressionType compression = FileCompressionType::AUTO_DETECT;
	//! Whether or not we should ignore malformed JSON (default to NULL)
	bool ignore_errors = false;
	//! Maximum JSON object size (defaults to 16MB minimum)
	idx_t maximum_object_size = 16777216;
	//! Whether we auto-detect a schema
	bool auto_detect = false;
	//! Whether "format" was explicitly specified
	bool format_specified = false;
	//! Whether "auto_detect" was explicitly specified
	bool auto_detect_specified = false;
	//! Sample size for detecting schema
	idx_t sample_size = idx_t(STANDARD_VECTOR_SIZE) * 10;
	//! Max depth we go to detect nested JSON schema (defaults to unlimited)
	idx_t max_depth = NumericLimits<idx_t>::Maximum();
	//! We divide the number of appearances of each JSON field by the auto-detection sample size
	//! If the average over the fields of an object is less than this threshold,
	//! we default to the MAP type with value type of merged field types
	double field_appearance_threshold = 0.1;
	//! Whether we auto-detect and convert JSON strings to integers
	bool convert_strings_to_integers = false;
	//! Whether object keys that differ only in ASCII case are the same key, when detecting the schema and when
	//! matching keys to the columns
	bool case_insensitive_keys = false;
	//! Whether GeoJSON geometry fragments are inferred as the GEOMETRY type, and Features are unnested into
	//! geometry + property columns. Unset means "decide from the file name" (.geojson / .geojsonl)
	optional<bool> geojson;
	//! If a struct contains more fields than this threshold with at least 80% similar types,
	//! we infer it as MAP type
	idx_t map_inference_threshold = 200;
	//! User-provided list of names (in order)
	vector<Identifier> name_list;
	//! User-provided list of types (in order)
	vector<LogicalType> sql_type_list;
	//! Forced date/timestamp formats
	string date_format;
	string timestamp_format;
};

} // namespace duckdb
