//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/logging/logging.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/atomic.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/common/optional_idx.hpp"
#include "duckdb/common/types.hpp"
#include "duckdb/common/unordered_map.hpp"
#include "duckdb/common/unordered_set.hpp"
#include "duckdb/common/typedefs.hpp"

namespace duckdb {

// Note: `LOG_` prefix is to avoid problems with DEBUG and ERROR macros, these are ToString-ed without the prefix
enum class LogLevel : uint8_t {
	LOG_TRACE = 10,
	LOG_DEBUG = 20,
	LOG_INFO = 30,
	LOG_WARNING = 40,
	LOG_ERROR = 50,
	LOG_FATAL = 60
};

enum class LogContextScope : uint8_t { DATABASE = 10, CONNECTION = 20, THREAD = 30 };

enum class LogMode : uint8_t { LEVEL_ONLY = 0, DISABLE_SELECTED = 1, ENABLE_SELECTED = 2 };

struct LogConfig {
	constexpr static const char *IN_MEMORY_STORAGE_NAME = "memory";
	constexpr static const char *STDOUT_STORAGE_NAME = "stdout";
	constexpr static const char *FILE_STORAGE_NAME = "file";

	constexpr static LogLevel DEFAULT_LOG_LEVEL = LogLevel::LOG_INFO;
	constexpr static const char *DEFAULT_LOG_STORAGE = IN_MEMORY_STORAGE_NAME;
	//! The name of the log sink that enable_logging configures
	constexpr static const char *DEFAULT_LOG_SINK_NAME = "default";

	LogConfig();

	DUCKDB_API bool IsConsistent() const;
	//! Whether a log entry of this type and level passes this config
	DUCKDB_API bool Accepts(const char *log_type, LogLevel log_level) const;
	//! Whether a log entry of this type passes the level of its log type, see log_type_levels
	DUCKDB_API bool AcceptsLevelOf(const char *log_type, LogLevel log_level) const;
	//! Whether this lowercased name is one of the log sinks DuckDB provides
	DUCKDB_API static bool IsBuiltInLogSink(const string &sink_name);

	bool enabled;
	LogMode mode;
	LogLevel level;
	//! Whether the level was given, otherwise the log types of a sink decide it
	bool level_is_set;
	string storage;

	unordered_set<string> enabled_log_types;
	unordered_set<string> disabled_log_types;

	//! The filter of the loggers, when the sinks take log types at different levels: the log types with a level of
	//! their own, the other log types pass at other_log_types_level. The level is the lowest of these levels
	unordered_map<string, LogLevel> log_type_levels;
	LogLevel other_log_types_level;

protected:
	LogConfig(bool enabled, LogLevel level, LogMode mode, optional_ptr<unordered_set<string>> enabled_log_types,
	          optional_ptr<unordered_set<string>> disable_loggers);
};

struct LoggingContext {
	explicit LoggingContext(LogContextScope scope_p) : scope(scope_p) {
	}

	LogContextScope scope;

	optional_idx thread_id;
	optional_idx connection_id;
	optional_idx transaction_id;
	optional_idx query_id;
};

struct RegisteredLoggingContext {
	idx_t context_id;
	LoggingContext context;
};

//! An immutable LogConfig, together with the config version it was published at
struct LogConfigSnapshot {
	shared_ptr<const LogConfig> config;
	idx_t version = 0;
};

} // namespace duckdb
