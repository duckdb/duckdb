#include "duckdb/function/table_function_input.hpp"
#include "duckdb/function/table/system_functions.hpp"
#include "duckdb/function/table/simple_table_function.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/common/enum_util.hpp"
#include "duckdb/function/table_function_input.hpp"

namespace duckdb {

struct DuckDBSettingValue {
	Identifier name;
	Value value;
	string description;
	string input_type;
	string scope;
	vector<Value> aliases;

	inline bool operator<(const DuckDBSettingValue &rhs) const {
		return name < rhs.name;
	};
};

struct DuckDBSettingsBindData : public SimpleBindData {
	bool debug = false;
	bool deprecated = false;
	//! Ignore the debug and deprecated filters
	bool include_all = false;

	bool Includes(bool is_debug, bool is_deprecated) const {
		return include_all || (debug == is_debug && deprecated == is_deprecated);
	}

	unique_ptr<FunctionData> Copy() const override {
		return make_uniq<DuckDBSettingsBindData>(*this);
	}
};

static unique_ptr<SimpleBindData> DuckDBSettingsBind(ClientContext &context, TableFunctionBindInput &input,
                                                     child_list_t<LogicalType> &columns) {
	columns = {{"name", LogicalType::VARCHAR},         {"value", LogicalType::VARCHAR},
	           {"description", LogicalType::VARCHAR},  {"input_type", LogicalType::VARCHAR},
	           {"scope", LogicalType::VARCHAR},        {"aliases", LogicalType::LIST(LogicalType::VARCHAR)},
	           {"typed_value", LogicalType::VARIANT()}};

	auto result = make_uniq<DuckDBSettingsBindData>();
	for (auto name : {"debug", "deprecated", "include_all"}) {
		auto it = input.named_parameters.find(name);
		if (it != input.named_parameters.end() && it->second.IsNull()) {
			throw InvalidInputException("Cannot use NULL as argument for %s", name);
		}
	}
	if (auto it = input.named_parameters.find("debug"); it != input.named_parameters.end()) {
		result->debug = it->second.GetValue<bool>();
	}

	if (auto it = input.named_parameters.find("deprecated"); it != input.named_parameters.end()) {
		result->deprecated = it->second.GetValue<bool>();
	}

	if (auto it = input.named_parameters.find("include_all"); it != input.named_parameters.end()) {
		result->include_all = it->second.GetValue<bool>();
	}
	auto &params = input.named_parameters;
	if (result->include_all && (params.find("debug") != params.end() || params.find("deprecated") != params.end())) {
		throw InvalidInputException("Cannot combine include_all := true with the debug or deprecated filters");
	}

	return std::move(result);
}

static void DuckDBSettingsProduce(ClientContext &context, const SimpleBindData &bind_data_p, RowAppender &rows) {
	auto &bind_data = bind_data_p.Cast<DuckDBSettingsBindData>();
	vector<DuckDBSettingValue> settings;

	identifier_map_t<vector<Value>> alias_map;
	for (idx_t i = 0; i < DBConfig::GetAliasCount(); i++) {
		auto alias = DBConfig::GetAliasByIndex(i);
		alias_map[alias->setting_name].emplace_back(alias->alias);
	}

	auto &config = DBConfig::GetConfig(context);
	auto options_count = DBConfig::GetOptionCount();
	for (idx_t i = 0; i < options_count; i++) {
		auto option = DBConfig::GetOptionByIndex(i);
		D_ASSERT(option);
		if (!bind_data.Includes(option->is_debug, option->is_deprecated)) {
			continue;
		}
		DuckDBSettingValue value;
		auto scope = option->set_global ? SettingScope::GLOBAL : SettingScope::LOCAL;
		value.name = option->name;
		if (option->get_setting) {
			value.value = option->get_setting(context);
		} else {
			auto lookup_result = context.TryGetCurrentSetting(value.name, value.value);
			if (lookup_result) {
				scope = lookup_result.GetScope();
			} else {
				value.value = Value(option->GetDefaultValue(DBConfig::GetConfig(context)).ToString());
			}
		}
		if (option->scope == SettingScopeTarget::LOCAL_ONLY) {
			// a local-only setting never has a global value
			scope = SettingScope::LOCAL;
		}
		value.description = option->description;
		value.input_type = option->parameter_type;
		value.scope = EnumUtil::ToString(scope);
		auto entry = alias_map.find(option->name);
		if (entry != alias_map.end()) {
			value.aliases = std::move(entry->second);
		}
		for (auto &alias : value.aliases) {
			DuckDBSettingValue alias_value = value;
			alias_value.name = alias.GetValue<Identifier>();
			alias_value.aliases.clear();
			settings.push_back(std::move(alias_value));
		}
		settings.push_back(std::move(value));
	}
	for (auto &ext_param : config.GetExtensionSettings()) {
		if (!bind_data.Includes(ext_param.second.is_debug, ext_param.second.is_deprecated)) {
			continue;
		}
		Value setting_val;
		auto scope = SettingScope::GLOBAL;
		auto lookup_result = context.TryGetCurrentSetting(ext_param.first, setting_val);
		if (lookup_result) {
			scope = lookup_result.GetScope();
		}
		DuckDBSettingValue value;
		value.name = ext_param.first;
		value.value = std::move(setting_val);
		value.description = ext_param.second.description;
		value.input_type = ext_param.second.type.ToString();
		value.scope = EnumUtil::ToString(scope);

		settings.push_back(std::move(value));
	}
	std::sort(settings.begin(), settings.end());

	for (auto &entry : settings) {
		rows.Append(Value(entry.name), entry.value.CastAs(context, LogicalType::VARCHAR), Value(entry.description),
		            Value(entry.input_type), Value(entry.scope),
		            Value::LIST(LogicalType::VARCHAR, std::move(entry.aliases)),
		            entry.value.CastAs(context, LogicalType::VARIANT()));
	}
}

void DuckDBSettingsFun::RegisterFunction(BuiltinFunctions &set) {
	auto settings_fun =
	    SimpleTableFunction::Create("duckdb_settings", {}, {}, DuckDBSettingsBind, DuckDBSettingsProduce);
	settings_fun.GetSignature().WithTypedKwargs("options", [](TypedKwargs &options) {
		options.Add("debug", LogicalType::BOOLEAN)
		    .Add("deprecated", LogicalType::BOOLEAN)
		    .Add("include_all", LogicalType::BOOLEAN);
	});
	set.AddFunction(settings_fun);
}

} // namespace duckdb
