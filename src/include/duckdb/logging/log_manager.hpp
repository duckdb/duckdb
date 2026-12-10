//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/logging/log_manager.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/logging/logger.hpp"
#include "duckdb/logging/log_sink.hpp"
#include "duckdb/common/types/timestamp.hpp"
#include "duckdb/common/case_insensitive_map.hpp"

namespace duckdb {
class LogType;

//! A log sink with its type and the log entries it receives. The sink has its options, see LogSink::GetConfig
struct LogSinkEntry {
	//! 'memory', 'stdout', 'file', or the name the sink is registered under
	string type;
	shared_ptr<LogSink> sink;
	//! Whether the sink receives log entries, and which ones by level and log type. Its storage is the type
	LogConfig filter;
};

//! The level and the log types to give a log sink, the ones that are not set stay as they are unless reset is set
struct LogSinkFilterUpdate {
	//! Whether the filter starts over from the default level with every log type, as enable_logging does
	bool reset = false;
	bool set_level = false;
	LogLevel level = LogConfig::DEFAULT_LOG_LEVEL;
	//! Without a level, the log types set the level to the lowest level of their entries. No log types are every type
	bool set_log_types = false;
	vector<string> log_types;
};

//! The sinks of the LogManager, see LogManager::GetConfigAndSinks
struct LogConfigAndSinks {
	//! The 'default' log sink, which enable_logging configures
	LogSinkEntry default_log_sink;
	//! The other log sinks by name, see LogManager::EnableLogSink. A disabled sink stays until the database closes
	case_insensitive_map_t<LogSinkEntry> named_log_sinks;
};

struct RegisteredLogSinkType {
	string name;
	//! Extension (or alias) that registered the sink type through its loader, else empty
	string extension_name;
	//! True for the sink types DuckDB provides (memory, stdout, file)
	bool internal;
};

struct RegisteredLogType {
	string name;
	LogLevel level;
	bool is_structured;
	//! Extension (or alias) that registered the type through its loader, else empty
	string extension_name;
};

// Holds global logging state
// - Handles configuration changes
// - Creates Loggers with cached configuration
// - Holds the 'default' log sink, which enable_logging configures, and the named log sinks next to it. Each sink has
//   its own filter, the loggers use the combination of the filters of the enabled sinks
class LogManager {
	friend class ThreadSafeLogger;
	friend class ThreadLocalLogger;
	friend class MutableLogger;

public:
	// Note: two step initialization because Logger needs shared pointer to log manager TODO: can we clean up?
	explicit LogManager(DatabaseInstance &db, LogConfig config = LogConfig());
	~LogManager();
	void Initialize();

	DUCKDB_API static LogManager &Get(ClientContext &context);
	unique_ptr<Logger> CreateLogger(const LoggingContext &context, bool thread_safe = true,
	                                bool mutable_settings = false);
	//! Creates a logger from the snapshot without locking, unless the config changed since the snapshot was taken
	unique_ptr<Logger> CreateLogger(const LoggingContext &context, const LogConfigSnapshot &snapshot);
	//! Refreshes the snapshot if the config changed since it was taken, and creates a logger from it
	unique_ptr<Logger> CreateLogger(const LoggingContext &context, LogConfigSnapshot &snapshot);

	RegisteredLoggingContext RegisterLoggingContext(const LoggingContext &context);

	//! True for the names of the log sinks DuckDB provides (memory, stdout, file), in any casing
	DUCKDB_API static bool IsBuiltInLogSinkName(const string &name);
	//! Registers a log sink under its lowercased name (SET logging_sink = name). Returns false when the name is
	//! taken, by a built-in sink or an earlier registration. ExtensionLoader::RegisterLogSink passes its extension's
	//! name as extension_name, attributing the sink to that extension.
	DUCKDB_API bool RegisterLogSink(const string &name, shared_ptr<LogSink> &sink,
	                                const string &extension_name = string());
	//! Every log sink type SET logging_sink accepts (the built-in ones and the registered ones), sorted by name
	DUCKDB_API vector<RegisteredLogSinkType> GetLogSinkTypes();

	//! The global logger can be used when
	DUCKDB_API Logger &GlobalLogger();
	DUCKDB_API shared_ptr<Logger> GlobalLoggerReference();

	//! Flush everything
	DUCKDB_API void Flush();

	//! Get a shared_ptr to the default log sink (For example, to scan it)
	DUCKDB_API shared_ptr<LogSink> GetDefaultLogSink();
	//! Get the log sink with this name, enabled or not, or the default log sink if the name is empty
	DUCKDB_API shared_ptr<LogSink> GetLogSink(const string &name);
	//! Like GetLogSink, but throws if the sink cannot be scanned for this table
	DUCKDB_API shared_ptr<LogSink> GetScannableLogSink(const string &name, LoggingTargetTable table);
	//! Get the registered log sink with this name, or nullptr if there is none
	DUCKDB_API shared_ptr<LogSink> GetRegisteredLogSink(const string &name);
	//! Whether a log sink with this name exists and is enabled, the default log sink is named 'default'
	DUCKDB_API bool IsLogSinkEnabled(const string &name);
	//! Whether a log sink is enabled, the default log sink or a named one
	DUCKDB_API bool IsLoggingEnabled();
	DUCKDB_API bool CanScan(LoggingTargetTable table);

	//! Replaces the type and the filter of the default log sink
	DUCKDB_API void SetConfig(DatabaseInstance &db, const LogConfig &config);
	//! The sinks with their filter, to put back with RestoreConfig when a change fails
	DUCKDB_API LogConfigAndSinks GetConfigAndSinks();
	//! Puts back the sinks as GetConfigAndSinks returned them
	DUCKDB_API void RestoreConfig(LogConfigAndSinks previous);
	//! Turns the default log sink on or off, the named log sinks are turned on and off by EnableLogSink/DisableLogSink
	DUCKDB_API void SetEnableLogging(bool enable);
	//! The mode, level and log types of the default log sink
	DUCKDB_API void SetLogMode(LogMode mode);
	//! The level stays when the log types of the default log sink change
	DUCKDB_API void SetLogLevel(LogLevel level);
	//! The level of the default log sink goes back to the default level, as in 2.0.0, or to the lowest level of the
	//! log types it selects. Its mode and log types stay
	DUCKDB_API void ResetLogLevel();
	DUCKDB_API void SetEnabledLogTypes(optional_ptr<unordered_set<string>> enabled_log_types);
	DUCKDB_API void SetDisabledLogTypes(optional_ptr<unordered_set<string>> disabled_log_types);
	//! Replaces the default log sink by a sink of this type, unless it already is of this type. The default log sink
	//! keeps its filter, its level as well
	DUCKDB_API void SetDefaultLogSink(DatabaseInstance &db, const string &sink_type);
	//! Throws if SetDefaultLogSink would fail for this type, without changing anything
	DUCKDB_API void VerifyDefaultLogSinkType(DatabaseInstance &db, const string &sink_type);
	//! Warns when the sink with this name becomes a sink of this type that prints log entries to the console that an
	//! enabled CLI sink already prints. Without a type, the sink keeps its type. The filter update is the one given to
	//! EnableLogSink, without one the sink keeps its filter. Call it without holding the lock, before enabling the sink
	DUCKDB_API void WarnIfPrintedTwice(DatabaseInstance &db, const string &sink_name, const string &sink_type,
	                                   optional_ptr<const LogSinkFilterUpdate> filter_update = nullptr);
	//! Whether the sink with this name accepts a warning of the default log type once it gets this type and this filter
	//! update, as EnableLogSink applies them. Without a type, the sink keeps its type
	DUCKDB_API bool AcceptsWarnings(const string &sink_name, const string &sink_type,
	                                const LogSinkFilterUpdate &filter_update);
	//! Throws if EnableLogSink would fail for these arguments, without changing anything. Call it without holding the
	//! lock, e.g. to warn about the change only when it can be made
	DUCKDB_API void VerifyEnableLogSink(DatabaseInstance &db, const string &sink_name, const string &sink_type,
	                                    const case_insensitive_map_t<Value> &sink_config);
	//! Enables the log sink with this name, of this type. Without a type, an existing sink keeps its type and a new
	//! sink is named after its type. The config and the filter update the ones of an existing sink, a sink that gets
	//! another type is a new sink. The default log sink is named 'default'
	DUCKDB_API void EnableLogSink(DatabaseInstance &db, const string &sink_name, const string &sink_type = string(),
	                              const case_insensitive_map_t<Value> &sink_config = case_insensitive_map_t<Value>(),
	                              const LogSinkFilterUpdate &filter_update = LogSinkFilterUpdate());
	//! Stops sending log entries to the log sink with this name, which keeps its config, filter and log entries
	DUCKDB_API void DisableLogSink(DatabaseInstance &db, const string &sink_name);

	DUCKDB_API void UpdateDefaultLogSinkConfig(DatabaseInstance &db, case_insensitive_map_t<Value> &config_value);

	//! Enables the default log sink for these log types only, at the lowest level of their entries
	DUCKDB_API void SetEnableStructuredLoggers(vector<string> &enabled_logger_types);

	//! Truncates the log sink with this name, or the default log sink if the name is empty
	DUCKDB_API void TruncateLogSink(const string &name);

	//! Deprecated: the names from before log storages were renamed to log sinks, for the default log sink
	DUCKDB_API bool RegisterLogStorage(const string &name, shared_ptr<LogSink> &storage);
	DUCKDB_API shared_ptr<LogSink> GetLogStorage();
	DUCKDB_API void SetLogStorage(DatabaseInstance &db, const string &storage_name);
	DUCKDB_API void UpdateLogStorageConfig(DatabaseInstance &db, case_insensitive_map_t<Value> &config_value);
	DUCKDB_API void TruncateLogStorage();

	//! The config of the default log sink, its storage is the type of the sink
	DUCKDB_API LogConfig GetConfig();

	//! The contexts that the file sinks of this database wrote to the contexts file with this identity, see
	//! GetLogFilePathIdentity, as a set that the sink that opens the file adds the contexts it writes to. None if the
	//! file is not the version a sink last closed, see FileMetadata::version_tag: it may no longer have them
	DUCKDB_API shared_ptr<unordered_set<idx_t>> GetWrittenLoggingContexts(const string &file_identity,
	                                                                      const string &version_tag);
	//! Records the version of the contexts file with this identity when a sink closes it
	DUCKDB_API void SetWrittenLoggingContextsVersion(const string &file_identity, const string &version_tag);
	//! The contexts file with this identity has no contexts, e.g. once it is truncated
	DUCKDB_API void ForgetWrittenLoggingContexts(const string &file_identity);

	//! Registers a log type (CALL enable_logging(name)). ExtensionLoader::RegisterLogType sets the type's
	//! extension_name before calling this, attributing the type to that extension.
	DUCKDB_API void RegisterLogType(unique_ptr<LogType> type);
	//! Name, level, structured flag and registering extension of every registered log type, sorted by name
	DUCKDB_API vector<RegisteredLogType> GetLogTypes();
	DUCKDB_API optional_ptr<const LogType> LookupLogType(const string &type);
	DUCKDB_API void RegisterDefaultLogTypes();

	//! While one is alive, the log entries of this thread are dropped. Each lock of the LogManager or of a log sink
	//! holds one: an entry written under that lock, e.g. by a file system a sink probes, would wait for the lock
	class SuppressLogEntries {
	public:
		SuppressLogEntries();
		~SuppressLogEntries();
	};

protected:
	RegisteredLoggingContext RegisterLoggingContextInternal(const LoggingContext &context);

	// This is to be called by the Loggers only, it does not verify log_level and log_type
	void WriteLogEntry(timestamp_t, const char *log_type, LogLevel log_level, const char *log_message,
	                   const RegisteredLoggingContext &context);
	// This allows efficiently pushing a cached set of log entries into the log manager
	void FlushCachedLogEntries(DataChunk &chunk, const RegisteredLoggingContext &context);

	//! Replaces the default log sink by a sink of this type, which gets this filter
	void SetDefaultLogSinkInternal(DatabaseInstance &db, const string &sink_type, LogConfig filter)
	    DUCKDB_REQUIRES(lock);
	//! Throws unless the sink with this name can be enabled as a sink of this type with this config. Without a type,
	//! sets the type the sink gets. Returns whether the sink writes to files
	bool VerifyEnableLogSinkInternal(DatabaseInstance &db, const string &sink_name, string &sink_type,
	                                 const case_insensitive_map_t<Value> &sink_config) DUCKDB_REQUIRES(lock);
	//! Throws unless CreateLogSinkInternal can create a sink of this type for the sink with this name
	void VerifyCanCreateLogSinkInternal(DatabaseInstance &db, const string &sink_name, const string &sink_type)
	    DUCKDB_REQUIRES(lock);
	//! Throws unless SetConfig can give the default log sink this type, and enable it if asked to
	void VerifySetConfigInternal(DatabaseInstance &db, const string &sink_type, bool enable) DUCKDB_REQUIRES(lock);
	//! Throws unless the default log sink can switch to this type, as the logging_storage setting does, and be enabled
	//! with it if asked to
	void VerifySetDefaultLogSinkInternal(DatabaseInstance &db, const string &sink_type, bool enable)
	    DUCKDB_REQUIRES(lock);
	//! A new built-in sink of this type, or the sink registered under this name. Throws if there is none
	shared_ptr<LogSink> CreateLogSinkInternal(DatabaseInstance &db, const string &sink_type) DUCKDB_REQUIRES(lock);
	//! The sink with this name, the default log sink for 'default', or nullptr if there is none
	optional_ptr<LogSinkEntry> GetLogSinkEntryInternal(const string &sink_name) DUCKDB_REQUIRES(lock);
	//! The default log sink and the named log sinks, with their names
	vector<pair<string, reference<LogSinkEntry>>> GetLogSinkEntriesInternal() DUCKDB_REQUIRES(lock);
	//! The name of the entry holding this sink, or an empty string if there is none
	string GetLogSinkEntryNameInternal(const LogSink &sink) DUCKDB_REQUIRES(lock);
	//! The files the sink of this entry writes to once this config is applied, see LogSink::GetFiles
	vector<LogSinkFile> GetLogFilesInternal(const LogSinkEntry &entry, const case_insensitive_map_t<Value> &sink_config)
	    DUCKDB_REQUIRES(lock);
	//! Finds an enabled file sink of these entries, other than the one with this name and the one that holds this sink
	//! if given, that writes to one of these files
	bool FindLogFileWriterInternal(const string &sink_name, optional_ptr<const LogSink> sink,
	                               const vector<LogSinkFile> &files,
	                               const vector<pair<string, reference<LogSinkEntry>>> &entries, string &writer_name,
	                               string &writer_path) DUCKDB_REQUIRES(lock);
	//! Throws if an enabled file sink other than the one with this name already writes to one of these files of this
	//! sink, or if the sink cannot open one for writing. The entry that holds the sink does not count: a registered
	//! sink moves from it to the default log sink
	void VerifyLogFilesInternal(const string &sink_name, const LogSink &sink, const vector<LogSinkFile> &files)
	    DUCKDB_REQUIRES(lock);
	//! Throws if the sink cannot open one of these files that it does not keep open
	void VerifyLogFilesWritableInternal(const string &sink_name, const LogSink &sink, const vector<LogSinkFile> &files)
	    DUCKDB_REQUIRES(lock);
	//! Throws unless UpdateDefaultLogSinkConfig can apply this config. Returns whether the sink writes to files
	bool VerifyDefaultLogSinkConfigInternal(const case_insensitive_map_t<Value> &config_value) DUCKDB_REQUIRES(lock);
	//! Throws if the sink of this entry cannot be enabled as it is, because another sink took over its files
	void VerifyCanEnableInternal(const string &sink_name, const LogSinkEntry &entry) DUCKDB_REQUIRES(lock);
	//! Flushes the sink of this entry, and closes its files
	void ReleaseLogSinkInternal(LogSinkEntry &entry) DUCKDB_REQUIRES(lock);
	//! Throws if a built-in sink of this type has no option of the config. A registered sink checks its own config
	void VerifyLogSinkConfigInternal(const string &sink_name, const string &sink_type,
	                                 const case_insensitive_map_t<Value> &sink_config) DUCKDB_REQUIRES(lock);
	//! Applies the config to the sink
	void UpdateLogSinkConfigInternal(DatabaseInstance &db, const string &sink_name, LogSinkEntry &entry,
	                                 const case_insensitive_map_t<Value> &sink_config) DUCKDB_REQUIRES(lock);
	//! The filter that EnableLogSink gives the sink of this entry, or a new sink, once it is of this type. A reset or a
	//! new sink starts from a filter of its own
	LogConfig GetEnabledLogSinkFilterInternal(optional_ptr<LogSinkEntry> entry, const string &sink_type,
	                                          const LogSinkFilterUpdate &filter_update) DUCKDB_REQUIRES(lock);
	//! Applies the level and the log types to the filter of a sink. Without a level, an empty list of log types gives
	//! the level that the log types decided back to the default level of the sink
	void UpdateLogSinkFilterInternal(LogConfig &filter, const LogSinkFilterUpdate &filter_update,
	                                 LogLevel default_level) DUCKDB_REQUIRES(lock);
	//! The level a sink of this type logs at when it is given neither a level nor log types, see
	//! LogSink::GetDefaultLogLevel
	LogLevel GetDefaultLogLevelInternal(const string &sink_type) DUCKDB_REQUIRES(lock);
	//! Whether a log entry of a registered log type can pass both filters (overlap), and whether every one that passes
	//! the other filter passes this one as well (covers)
	void CompareLogSinkFiltersInternal(const LogConfig &filter, const LogConfig &other, bool &overlap, bool &covers)
	    DUCKDB_REQUIRES(lock);
	shared_ptr<LogSink> GetLogSinkInternal(const string &name) DUCKDB_REQUIRES(lock);
	//! The error for a name that is not the name of a sink
	InvalidInputException LogSinkDoesNotExistInternal(const string &name) DUCKDB_REQUIRES(lock);

	optional_ptr<const LogType> LookupLogTypeInternal(const string &type) DUCKDB_REQUIRES(lock);

	//! The only way to change the config of the loggers: combines the filters of the enabled sinks, and publishes the
	//! result to the global logger and to newly created loggers. Call it after any change to the sinks
	void UpdateLoggerConfigInternal() DUCKDB_REQUIRES(lock);
	unique_ptr<Logger> CreateLoggerInternal(const LoggingContext &context,
	                                        const shared_ptr<const LogConfig> &logger_config);

protected:
	annotated_mutex lock;
	//! The combined filter of the enabled sinks, shared by the created loggers; replaced only by
	//! UpdateLoggerConfigInternal
	shared_ptr<const LogConfig> config DUCKDB_GUARDED_BY(lock);
	//! Incremented whenever config is replaced, invalidating the snapshots of it
	PaddedAtomic<idx_t> config_version {0};

	shared_ptr<Logger> global_logger;
	//! The log sink named 'default', which enable_logging configures
	LogSinkEntry default_log_sink DUCKDB_GUARDED_BY(lock);
	//! The log sinks next to the default log sink by name, a registered sink has one name only
	case_insensitive_map_t<LogSinkEntry> named_log_sinks DUCKDB_GUARDED_BY(lock);
	DatabaseInstance &db_instance;

	PaddedAtomic<idx_t> next_registered_logging_context_index {0};

	//! One registered log sink: the sink and the extension (or alias) that registered it, else empty
	struct LogSinkRegistration {
		shared_ptr<LogSink> sink;
		string extension_name;
	};

	// Any additional LogSinks registered (by extensions for example)
	case_insensitive_map_t<LogSinkRegistration> registered_log_sinks DUCKDB_GUARDED_BY(lock);
	case_insensitive_map_t<unique_ptr<LogType>> registered_log_types DUCKDB_GUARDED_BY(lock);

	//! Guards written_logging_contexts only. The file sinks take it while they hold their own lock, so no other lock is
	//! taken while it is held
	annotated_mutex written_logging_contexts_lock;
	struct WrittenLoggingContexts {
		//! Held by the sink that has the file open, only one sink of the database can
		shared_ptr<unordered_set<idx_t>> context_ids;
		//! The version of the file when a sink last closed it
		string version_tag;
	};
	//! The contexts written to each contexts file by the file sinks of this database, by file identity. The context ids
	//! start over with each database, the contexts of other databases in a file are not these
	map<string, WrittenLoggingContexts> written_logging_contexts DUCKDB_GUARDED_BY(written_logging_contexts_lock);
};

} // namespace duckdb
