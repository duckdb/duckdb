#include "duckdb/common/types/string.hpp"
#include "duckdb/main/client_config.hpp"

#include "duckdb/common/file_system.hpp"
#include "duckdb/common/types/string.hpp"

namespace duckdb {

static Identifier StringToIdentifier(const String &name) {
	return Identifier(string(name.data(), name.size()));
}

void ClientConfig::SetUserVariable(const String &name, Value value) {
	user_variables[StringToIdentifier(name)] = std::move(value);
}

bool ClientConfig::GetUserVariable(const Identifier &name, Value &result) {
	auto entry = user_variables.find(name);
	if (entry == user_variables.end()) {
		return false;
	}
	result = entry->second;
	return true;
}

bool ClientConfig::GetUserVariable(const string &name, Value &result) {
	return GetUserVariable(Identifier(name), result);
}

void ClientConfig::ResetUserVariable(const String &name) {
	user_variables.erase(StringToIdentifier(name));
}

} // namespace duckdb
