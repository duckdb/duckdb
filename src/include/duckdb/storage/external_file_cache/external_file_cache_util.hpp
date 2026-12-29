//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/storage/external_file_cache/external_file_cache_util.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/enums/cache_validation_mode.hpp"
#include "duckdb/common/optional_ptr.hpp"
#include "duckdb/common/string.hpp"

namespace duckdb {

struct OpenFileInfo;
class DatabaseInstance;
class Context;

struct ExternalFileCacheKeys {
	string cache_key;
	string backend_key;
};

struct ExternalFileCacheUtil {
	//! Derive both identities from one resolved secret snapshot.
	DUCKDB_API static ExternalFileCacheKeys GetCacheKeys(const OpenFileInfo &info, Context &context);
	//! Cache identity includes the resolved named secret, whose settings can select a different backend.
	DUCKDB_API static string GetCacheKey(const OpenFileInfo &info, Context &context);
	DUCKDB_API static bool IsCacheKeyCurrent(const OpenFileInfo &info, Context &context, const string &cache_key);
	//! Backend identity permits object-store authentication refresh during metadata handoff.
	DUCKDB_API static string GetBackendKey(const OpenFileInfo &info, Context &context);
	DUCKDB_API static bool IsBackendKeyCurrent(const OpenFileInfo &info, Context &context, const string &cache_key);
	//! Get the cache validation mode in order of file open info, execution context (for client-local settings), or
	//! database config.
	DUCKDB_API static CacheValidationMode GetCacheValidationMode(const OpenFileInfo &info,
	                                                             optional_ptr<Context> context, DatabaseInstance &db);
};

} // namespace duckdb
