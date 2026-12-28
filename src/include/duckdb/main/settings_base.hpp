//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/main/settings_base.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/main/setting_info.hpp"
#include "duckdb/common/enum_util.hpp"

namespace duckdb {

class Context;

template <class T>
struct IsSettingList : std::false_type {};

template <class T>
struct IsSettingList<vector<T>> : std::true_type {};

template <class T>
struct IsSettingMap : std::false_type {};

template <class K, class V>
struct IsSettingMap<unordered_map<K, V>> : std::true_type {};

struct Settings {
	template <class OP, class SOURCE>
	static typename OP::RETURN_TYPE Get(const SOURCE &source) {
		Value result;
		if (TryGetSettingInternal(source, OP::SettingIndex, result) && !result.IsNull()) {
			return FromValue<typename OP::RETURN_TYPE>(result);
		}
		return GetDefault<OP>(source, 0);
	}

	template <class SOURCE>
	static void Set(SOURCE &source, idx_t setting_index, SetScope scope, Value target_value) {
		SetSettingInternal(source, setting_index, scope, std::move(target_value));
	}

	template <class OP, class SOURCE>
	static void Set(SOURCE &source, SetScope scope, Value target_value) {
		Set(source, OP::SettingIndex, scope, std::move(target_value));
	}

	//! The default value of a setting as a Value of its input type
	template <class OP>
	static Value GetDefaultValue() {
		return DefaultToValue<typename OP::RETURN_TYPE>(OP::DefaultValue);
	}

private:
	//! The default of a setting with a default function
	template <class OP, class SOURCE>
	static auto GetDefault(const SOURCE &source, int)
	    -> decltype(OP::GetDefaultValue(std::declval<const DBConfig &>()), typename OP::RETURN_TYPE()) {
		return FromValue<typename OP::RETURN_TYPE>(OP::GetDefaultValue(GetConfigInternal(source)));
	}
	//! The default of a setting with a constant default
	template <class OP, class SOURCE>
	static typename OP::RETURN_TYPE GetDefault(const SOURCE &, int64_t) {
		return FromDefault<typename OP::RETURN_TYPE>(OP::DefaultValue);
	}

	//! Converts the value of a setting to its return type
	template <class T>
	static typename std::enable_if<std::is_enum<T>::value, T>::type FromValue(const Value &value) {
		return EnumUtil::FromString<T>(StringValue::Get(value));
	}
	template <class T>
	static typename std::enable_if<std::is_same<T, string>::value, T>::type FromValue(const Value &value) {
		return StringValue::Get(value);
	}
	template <class T>
	static typename std::enable_if<std::is_same<T, bool>::value, T>::type FromValue(const Value &value) {
		return BooleanValue::Get(value);
	}
	template <class T>
	static typename std::enable_if<std::is_same<T, idx_t>::value, T>::type FromValue(const Value &value) {
		return UBigIntValue::Get(value);
	}
	template <class T>
	static typename std::enable_if<std::is_same<T, int64_t>::value, T>::type FromValue(const Value &value) {
		return BigIntValue::Get(value);
	}
	template <class T>
	static typename std::enable_if<std::is_same<T, double>::value, T>::type FromValue(const Value &value) {
		return DoubleValue::Get(value);
	}
	template <class T>
	static typename std::enable_if<IsSettingList<T>::value, T>::type FromValue(const Value &value) {
		T result;
		for (auto &child : ListValue::GetChildren(value)) {
			result.push_back(FromValue<typename T::value_type>(child));
		}
		return result;
	}

	template <class T>
	static typename std::enable_if<IsSettingMap<T>::value, T>::type FromValue(const Value &value) {
		T result;
		for (auto &entry : MapValue::GetChildren(value)) {
			auto &key_value = StructValue::GetChildren(entry);
			result.emplace(FromValue<typename T::key_type>(key_value[0]),
			               FromValue<typename T::mapped_type>(key_value[1]));
		}
		return result;
	}

	//! Parses the default value of a setting
	template <class T>
	static typename std::enable_if<std::is_enum<T>::value, T>::type FromDefault(const char *default_value) {
		return EnumUtil::FromString<T>(default_value);
	}
	template <class T>
	static typename std::enable_if<std::is_same<T, string>::value, T>::type FromDefault(const char *default_value) {
		return default_value;
	}
	template <class T>
	static typename std::enable_if<std::is_same<T, bool>::value, T>::type FromDefault(const char *default_value) {
		return StringUtil::Equals(default_value, "true");
	}
	template <class T>
	static typename std::enable_if<std::is_same<T, idx_t>::value, T>::type FromDefault(const char *default_value) {
		return StringUtil::ToUnsigned(default_value);
	}
	template <class T>
	static typename std::enable_if<std::is_same<T, int64_t>::value, T>::type FromDefault(const char *default_value) {
		return StringUtil::ToSigned(default_value);
	}
	template <class T>
	static typename std::enable_if<std::is_same<T, double>::value, T>::type FromDefault(const char *default_value) {
		return StringUtil::ToDouble(default_value);
	}
	template <class T>
	static typename std::enable_if<IsSettingList<T>::value, T>::type FromDefault(const char *default_value) {
		T result;
		for (auto &entry : SplitListDefault(default_value)) {
			result.push_back(FromDefault<typename T::value_type>(entry.c_str()));
		}
		return result;
	}
	template <class T>
	static typename std::enable_if<IsSettingMap<T>::value, T>::type FromDefault(const char *default_value) {
		// only the empty map is supported as a default
		if (!StringUtil::Equals(default_value, "{}")) {
			throw InternalException("Default value \"%s\" of a map setting must be {}", default_value);
		}
		return T();
	}

	//! Splits a list literal (e.g. "['a', 'b']") into its entries
	static vector<string> SplitListDefault(const char *default_value);

	//! String and enum settings are VARCHAR: their default is used as written
	template <class T>
	static typename std::enable_if<std::is_enum<T>::value || std::is_same<T, string>::value, Value>::type
	DefaultToValue(const char *default_value) {
		return Value(default_value);
	}
	template <class T>
	static typename std::enable_if<!std::is_enum<T>::value && !std::is_same<T, string>::value, Value>::type
	DefaultToValue(const char *default_value) {
		return ToSettingValue(FromDefault<T>(default_value));
	}

	static Value ToSettingValue(const string &value) {
		return Value(value);
	}
	static Value ToSettingValue(bool value) {
		return Value::BOOLEAN(value);
	}
	static Value ToSettingValue(uint64_t value) {
		return Value::UBIGINT(value);
	}
	static Value ToSettingValue(int64_t value) {
		return Value::BIGINT(value);
	}
	static Value ToSettingValue(double value) {
		return Value::DOUBLE(value);
	}
	template <class T>
	static Value ToSettingValue(const vector<T> &values) {
		vector<Value> children;
		for (auto &value : values) {
			children.push_back(ToSettingValue(value));
		}
		return Value::LIST(SettingLogicalType(static_cast<const T *>(nullptr)), std::move(children));
	}
	template <class K, class V>
	static Value ToSettingValue(const unordered_map<K, V> &values) {
		vector<Value> keys;
		vector<Value> map_values;
		for (auto &entry : values) {
			keys.push_back(ToSettingValue(entry.first));
			map_values.push_back(ToSettingValue(entry.second));
		}
		return Value::MAP(SettingLogicalType(static_cast<const K *>(nullptr)),
		                  SettingLogicalType(static_cast<const V *>(nullptr)), std::move(keys), std::move(map_values));
	}

	//! The logical type of a setting value, selected by the (unused) pointer type
	static LogicalType SettingLogicalType(const string *) {
		return LogicalType::VARCHAR;
	}
	static LogicalType SettingLogicalType(const bool *) {
		return LogicalType::BOOLEAN;
	}
	static LogicalType SettingLogicalType(const uint64_t *) {
		return LogicalType::UBIGINT;
	}
	static LogicalType SettingLogicalType(const int64_t *) {
		return LogicalType::BIGINT;
	}
	static LogicalType SettingLogicalType(const double *) {
		return LogicalType::DOUBLE;
	}

	static bool TryGetSettingInternal(const DatabaseInstance &db, idx_t setting_index, Value &result);
	static bool TryGetSettingInternal(const DBConfig &config, idx_t setting_index, Value &result);
	static bool TryGetSettingInternal(const ClientContext &context, idx_t setting_index, Value &result);
	static bool TryGetSettingInternal(const Context &context, idx_t setting_index, Value &result);
	static const DBConfig &GetConfigInternal(const DatabaseInstance &db);
	static const DBConfig &GetConfigInternal(const DBConfig &config);
	static const DBConfig &GetConfigInternal(const ClientContext &context);
	static const DBConfig &GetConfigInternal(const Context &context);

	static void SetSettingInternal(DatabaseInstance &db, idx_t setting_index, SetScope scope, Value target_value);
	static void SetSettingInternal(DBConfig &config, idx_t setting_index, SetScope scope, Value target_value);
	static void SetSettingInternal(ClientContext &context, idx_t setting_index, SetScope scope, Value target_value);
};

} // namespace duckdb
