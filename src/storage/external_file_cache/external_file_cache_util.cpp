//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/storage/external_file_cache_util.cpp
//
//
//===----------------------------------------------------------------------===//

#include "duckdb/storage/external_file_cache/external_file_cache_util.hpp"

#include "duckdb/common/enums/cache_validation_mode.hpp"
#include "duckdb/common/encryption_state.hpp"
#include "duckdb/common/open_file_info.hpp"
#include "duckdb/common/serializer/binary_serializer.hpp"
#include "duckdb/common/serializer/memory_stream.hpp"
#include "duckdb/common/types/uuid.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/main/context.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/main/secret/secret_manager.hpp"
#include "duckdb/main/settings/file_system.hpp"

namespace duckdb {

static optional<string> TryGetCacheKey(const OpenFileInfo &info, Context &context, bool include_credentials) {
	string name;
	if (!info.extended_info || !info.extended_info->TryGetSecretName(name)) {
		return info.path;
	}
	auto entry = context.GetDatabase().GetSecretManager().GetSecretByName(context.GetSystemCatalogTransaction(), name);
	if (!entry) {
		throw InvalidConfigurationException("Secret '%s' named by '%s' not found", name, info.path);
	}
	if (!entry->secret->IsSerializable()) {
		return nullopt;
	}
	// These filesystem secret types use KeyValueSecret and may rotate authentication during a read.
	const auto &type = entry->secret->GetType();
	if (!include_credentials && (type == "s3" || type == "r2" || type == "gcs" || type == "http")) {
		const auto &key_value = entry->secret->Cast<KeyValueSecret>();
		auto routing = make_uniq<KeyValueSecret>(key_value);
		for (const auto &key : {"key_id", "secret", "session_token", "token", "bearer_token", "refresh_info"}) {
			routing->secret_map.erase(Identifier(key));
		}
		if (key_value.secret_map.count("refresh_info") && key_value.redact_keys.count("extra_http_headers")) {
			routing->secret_map.erase("extra_http_headers");
		}
		entry->secret = std::move(routing);
	}
	MemoryStream serialized;
	BinarySerializer::Serialize(*entry->secret, serialized);
	string identity(CryptoHash::GetHexDigestSize(CryptoHashFunction::SHA256), '\0');
	context.GetDatabase().GetMbedTLSUtil(false)->HashHex(CryptoHashFunction::SHA256, serialized.GetData(),
	                                                     serialized.GetPosition(), &identity[0]);
	return string(1, '\0') + identity + info.path;
}

static string GetKey(const OpenFileInfo &info, Context &context, bool include_credentials) {
	auto key = TryGetCacheKey(info, context, include_credentials);
	if (key.has_value()) {
		return *key;
	}
	// An opaque secret cannot establish a reusable backend identity.
	return string(1, '\0') + UUID::ToString(UUID::GenerateRandomUUID()) + info.path;
}

string ExternalFileCacheUtil::GetCacheKey(const OpenFileInfo &info, Context &context) {
	return GetKey(info, context, true);
}

string ExternalFileCacheUtil::GetBackendKey(const OpenFileInfo &info, Context &context) {
	return GetKey(info, context, false);
}

bool ExternalFileCacheUtil::IsBackendKeyCurrent(const OpenFileInfo &info, Context &context, const string &cache_key) {
	auto key = TryGetCacheKey(info, context, false);
	return !key.has_value() || *key == cache_key;
}

CacheValidationMode ExternalFileCacheUtil::GetCacheValidationMode(const OpenFileInfo &info,
                                                                  optional_ptr<Context> context, DatabaseInstance &db) {
	// First check if explicitly set in OpenFileInfo options (per-file override).
	bool validate_cache;
	if (info.extended_info != nullptr &&
	    info.extended_info->TryGetOption("validate_external_file_cache", validate_cache)) {
		return validate_cache ? CacheValidationMode::VALIDATE_ALL : CacheValidationMode::NO_VALIDATION;
	}

	// If context are available, check client-local settings first, then fall back to database config.
	if (context) {
		return Settings::Get<ValidateExternalFileCacheSetting>(*context);
	}

	// No context, fall back to database config.
	return Settings::Get<ValidateExternalFileCacheSetting>(db);
}

} // namespace duckdb
