#include "duckdb/logging/log_type.hpp"
#include "duckdb/logging/log_manager.hpp"
#include "duckdb/common/algorithm.hpp"
#include "duckdb/logging/log_sink.hpp"
#include "duckdb/logging/file_system_logger.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/client_data.hpp"
#include "duckdb/main/settings.hpp"
#include "duckdb/common/local_file_system.hpp"
#include "duckdb/common/path.hpp"

namespace duckdb {

struct DeprecatedLogSinkName {
	const char *old_name;
	const char *new_name;
};

static const DeprecatedLogSinkName DEPRECATED_LOG_SINK_NAMES[] = {{"shell_log_storage", "shell_log_sink"}};

//! The sink the CLI registers to print the log entries to the console
static constexpr const char *SHELL_LOG_SINK_NAME = "shell_log_sink";

//! Maps a deprecated sink name to its new name
static string GetCurrentLogSinkName(const string &sink_name) {
	for (auto &entry : DEPRECATED_LOG_SINK_NAMES) {
		if (StringUtil::CIEquals(sink_name, entry.old_name)) {
			return entry.new_name;
		}
	}
	return sink_name;
}

//! Maps a deprecated sink name to its new name and warns. Call it without holding the LogManager lock
static string ResolveDeprecatedLogSinkName(DatabaseInstance &db, const string &sink_name) {
	auto current_name = GetCurrentLogSinkName(sink_name);
	if (current_name != sink_name) {
		DUCKDB_LOG_WARNING(db, "The log sink '%s' has been renamed to '%s', the old name is deprecated", sink_name,
		                   current_name);
	}
	return current_name;
}

unique_ptr<Logger> LogManager::CreateLogger(const LoggingContext &context, bool thread_safe, bool mutable_settings) {
	annotated_unique_lock<annotated_mutex> lck(lock);
	SuppressLogEntries suppress;
	if (mutable_settings) {
		return make_uniq<MutableLogger>(*config, RegisterLoggingContextInternal(context), *this);
	}
	if (!thread_safe) {
		// TODO: implement ThreadLocalLogger and return it here
	}
	return CreateLoggerInternal(context, config);
}

unique_ptr<Logger> LogManager::CreateLogger(const LoggingContext &context, const LogConfigSnapshot &snapshot) {
	if (snapshot.config && snapshot.version == config_version.load()) {
		return CreateLoggerInternal(context, snapshot.config);
	}
	annotated_unique_lock<annotated_mutex> lck(lock);
	SuppressLogEntries suppress;
	return CreateLoggerInternal(context, config);
}

unique_ptr<Logger> LogManager::CreateLogger(const LoggingContext &context, LogConfigSnapshot &snapshot) {
	if (!snapshot.config || snapshot.version != config_version.load()) {
		annotated_unique_lock<annotated_mutex> lck(lock);
		SuppressLogEntries suppress;
		snapshot.config = config;
		snapshot.version = config_version.load();
	}
	return CreateLoggerInternal(context, snapshot.config);
}

unique_ptr<Logger> LogManager::CreateLoggerInternal(const LoggingContext &context,
                                                    const shared_ptr<const LogConfig> &logger_config) {
	if (!logger_config->enabled) {
		return make_uniq<NopLogger>(*this);
	}
	return make_uniq<ThreadSafeLogger>(logger_config, RegisterLoggingContextInternal(context), *this);
}

RegisteredLoggingContext LogManager::RegisterLoggingContext(const LoggingContext &context) {
	return RegisterLoggingContextInternal(context);
}

bool LogManager::IsBuiltInLogSinkName(const string &name) {
	auto lower_name = StringUtil::Lower(name);
	return lower_name == LogConfig::IN_MEMORY_STORAGE_NAME || lower_name == LogConfig::STDOUT_STORAGE_NAME ||
	       lower_name == LogConfig::FILE_STORAGE_NAME;
}

bool LogManager::RegisterLogSink(const string &name, shared_ptr<LogSink> &sink, const string &extension_name) {
	// SET logging_sink lowercases its value, so the registered name is lowercase too
	auto lower_name = StringUtil::Lower(name);
	annotated_unique_lock<annotated_mutex> lck(lock);
	SuppressLogEntries suppress;
	// the built-in sinks are created by the LogManager, they cannot be replaced
	// nor can the name of an enabled or disabled log sink, which would then be reserved for the registered sink
	if (IsBuiltInLogSinkName(lower_name) || lower_name == LogConfig::DEFAULT_LOG_SINK_NAME ||
	    registered_log_sinks.find(lower_name) != registered_log_sinks.end() ||
	    named_log_sinks.find(lower_name) != named_log_sinks.end()) {
		return false;
	}
	if (sink) {
		// a registered instance of a built-in sink would otherwise be named after its class
		sink->SetConfigName(lower_name);
	}
	registered_log_sinks.insert({lower_name, LogSinkRegistration {std::move(sink), extension_name}});
	return true;
}

vector<RegisteredLogSinkType> LogManager::GetLogSinkTypes() {
	annotated_unique_lock<annotated_mutex> lck(lock);
	SuppressLogEntries suppress;
	vector<RegisteredLogSinkType> result;
	// the built-in sinks exist without being registered
	result.push_back(RegisteredLogSinkType {LogConfig::IN_MEMORY_STORAGE_NAME, string(), true});
	result.push_back(RegisteredLogSinkType {LogConfig::STDOUT_STORAGE_NAME, string(), true});
	result.push_back(RegisteredLogSinkType {LogConfig::FILE_STORAGE_NAME, string(), true});
	for (auto &entry : registered_log_sinks) {
		result.push_back(RegisteredLogSinkType {entry.first, entry.second.extension_name, false});
	}
	std::sort(result.begin(), result.end(),
	          [](const RegisteredLogSinkType &a, const RegisteredLogSinkType &b) { return a.name < b.name; });
	return result;
}

Logger &LogManager::GlobalLogger() {
	return *global_logger;
}

shared_ptr<Logger> LogManager::GlobalLoggerReference() {
	return global_logger;
}

void LogManager::Flush() {
	annotated_unique_lock<annotated_mutex> lck(lock);
	SuppressLogEntries suppress;
	// a disabled sink was flushed when it was disabled, and receives no log entries
	if (default_log_sink.filter.enabled) {
		default_log_sink.sink->FlushAll();
	}
	for (auto &entry : named_log_sinks) {
		if (entry.second.filter.enabled) {
			entry.second.sink->FlushAll();
		}
	}
}

shared_ptr<LogSink> LogManager::GetDefaultLogSink() {
	annotated_unique_lock<annotated_mutex> lck(lock);
	SuppressLogEntries suppress;
	return default_log_sink.sink;
}

shared_ptr<LogSink> LogManager::GetLogSink(const string &name) {
	annotated_unique_lock<annotated_mutex> lck(lock);
	SuppressLogEntries suppress;
	return GetLogSinkInternal(name);
}

optional_ptr<LogSinkEntry> LogManager::GetLogSinkEntryInternal(const string &sink_name) {
	if (StringUtil::CIEquals(sink_name, LogConfig::DEFAULT_LOG_SINK_NAME)) {
		return default_log_sink;
	}
	auto entry = named_log_sinks.find(sink_name);
	if (entry == named_log_sinks.end()) {
		return nullptr;
	}
	return entry->second;
}

vector<pair<string, reference<LogSinkEntry>>> LogManager::GetLogSinkEntriesInternal() {
	vector<pair<string, reference<LogSinkEntry>>> result;
	result.emplace_back(LogConfig::DEFAULT_LOG_SINK_NAME, default_log_sink);
	for (auto &entry : named_log_sinks) {
		result.emplace_back(entry.first, entry.second);
	}
	return result;
}

string LogManager::GetLogSinkEntryNameInternal(const LogSink &sink) {
	if (default_log_sink.sink.get() == &sink) {
		return LogConfig::DEFAULT_LOG_SINK_NAME;
	}
	for (auto &entry : named_log_sinks) {
		if (entry.second.sink.get() == &sink) {
			return entry.first;
		}
	}
	return string();
}

shared_ptr<LogSink> LogManager::GetLogSinkInternal(const string &name) {
	if (name.empty()) {
		return default_log_sink.sink;
	}
	auto entry = GetLogSinkEntryInternal(name);
	if (entry) {
		return entry->sink;
	}
	throw LogSinkDoesNotExistInternal(name);
}

InvalidInputException LogManager::LogSinkDoesNotExistInternal(const string &name) {
	// the name of a type does not refer to the default log sink of that type
	auto name_to_lower = StringUtil::Lower(name);
	if (default_log_sink.type == name_to_lower) {
		return InvalidInputException("Log sink '%s' does not exist. The default log sink is a '%s' log sink, its name "
		                             "is 'default'",
		                             name, name_to_lower);
	}
	return InvalidInputException("Log sink '%s' does not exist", name);
}

shared_ptr<LogSink> LogManager::GetScannableLogSink(const string &name, LoggingTargetTable table) {
	annotated_unique_lock<annotated_mutex> lck(lock);
	SuppressLogEntries suppress;
	auto sink = GetLogSinkInternal(name);
	if (!sink->CanScan(table)) {
		auto sink_name = name.empty() ? string(LogConfig::DEFAULT_LOG_SINK_NAME) : StringUtil::Lower(name);
		throw InvalidConfigurationException(
		    "Log sink '%s' is a '%s' log sink, which cannot be read. To read log entries, store them in a log sink of "
		    "their own, e.g. CALL enable_log_sink('my_logs', type := 'memory'), then read them with FROM "
		    "duckdb_logs('my_logs')",
		    sink_name, GetLogSinkEntryInternal(sink_name)->type);
	}
	return sink;
}

shared_ptr<LogSink> LogManager::GetRegisteredLogSink(const string &name) {
	annotated_unique_lock<annotated_mutex> lck(lock);
	SuppressLogEntries suppress;
	auto entry = registered_log_sinks.find(name);
	if (entry == registered_log_sinks.end()) {
		return nullptr;
	}
	return entry->second.sink;
}

bool LogManager::IsLogSinkEnabled(const string &name) {
	annotated_unique_lock<annotated_mutex> lck(lock);
	SuppressLogEntries suppress;
	auto entry = GetLogSinkEntryInternal(name);
	return entry && entry->filter.enabled;
}

bool LogManager::IsLoggingEnabled() {
	annotated_unique_lock<annotated_mutex> lck(lock);
	SuppressLogEntries suppress;
	return config->enabled;
}

bool LogManager::CanScan(LoggingTargetTable table) {
	annotated_unique_lock<annotated_mutex> lck(lock);
	SuppressLogEntries suppress;
	return default_log_sink.sink->CanScan(table);
}

//! Whether a filter takes this log type, at its level
static bool AcceptsLogType(const LogConfig &filter, const string &log_type) {
	if (filter.mode == LogMode::ENABLE_SELECTED) {
		return filter.enabled_log_types.find(log_type) != filter.enabled_log_types.end();
	}
	if (filter.mode == LogMode::DISABLE_SELECTED) {
		return filter.disabled_log_types.find(log_type) == filter.disabled_log_types.end();
	}
	return true;
}

//! The filter of the loggers: it passes exactly the log entries that an enabled sink accepts, and each sink filters
//! them again
static LogConfig CombineLogSinkFilters(const LogSinkEntry &default_log_sink,
                                       const case_insensitive_map_t<LogSinkEntry> &named_log_sinks) {
	vector<reference<const LogConfig>> filters;
	if (default_log_sink.filter.enabled) {
		filters.push_back(default_log_sink.filter);
	}
	for (auto &entry : named_log_sinks) {
		if (entry.second.filter.enabled) {
			filters.push_back(entry.second.filter);
		}
	}
	if (filters.size() == 1) {
		auto result = filters[0].get();
		result.storage = default_log_sink.type;
		return result;
	}
	LogConfig result;
	result.storage = default_log_sink.type;
	if (filters.empty()) {
		return result;
	}
	result.enabled = true;
	// the log types that no filter names pass the filters that take every log type but the ones they leave out
	bool takes_other_log_types = false;
	auto other_log_types_level = LogLevel::LOG_FATAL;
	unordered_set<string> named_log_types;
	for (auto &filter_ref : filters) {
		auto &filter = filter_ref.get();
		if (filter.mode == LogMode::ENABLE_SELECTED) {
			named_log_types.insert(filter.enabled_log_types.begin(), filter.enabled_log_types.end());
			continue;
		}
		takes_other_log_types = true;
		other_log_types_level = MinValue(other_log_types_level, filter.level);
		if (filter.mode == LogMode::DISABLE_SELECTED) {
			named_log_types.insert(filter.disabled_log_types.begin(), filter.disabled_log_types.end());
		}
	}
	// a log type that a filter names passes at the lowest level of the filters that take it
	unordered_map<string, LogLevel> log_type_levels;
	for (auto &log_type : named_log_types) {
		bool taken = false;
		auto log_type_level = LogLevel::LOG_FATAL;
		for (auto &filter : filters) {
			if (AcceptsLogType(filter.get(), log_type)) {
				taken = true;
				log_type_level = MinValue(log_type_level, filter.get().level);
			}
		}
		if (!taken) {
			result.disabled_log_types.insert(log_type);
		} else if (!takes_other_log_types || log_type_level != other_log_types_level) {
			log_type_levels[log_type] = log_type_level;
		}
	}
	if (!takes_other_log_types) {
		// only the named log types pass, the lowest of their levels is the level of the others
		result.mode = LogMode::ENABLE_SELECTED;
		other_log_types_level = LogLevel::LOG_FATAL;
		for (auto &entry : log_type_levels) {
			result.enabled_log_types.insert(entry.first);
			other_log_types_level = MinValue(other_log_types_level, entry.second);
		}
		for (auto it = log_type_levels.begin(); it != log_type_levels.end();) {
			if (it->second == other_log_types_level) {
				it = log_type_levels.erase(it);
			} else {
				it++;
			}
		}
	} else {
		result.mode = result.disabled_log_types.empty() ? LogMode::LEVEL_ONLY : LogMode::DISABLE_SELECTED;
	}
	// the loggers reject the log entries below the lowest level at once
	result.level = other_log_types_level;
	for (auto &entry : log_type_levels) {
		result.level = MinValue(result.level, entry.second);
	}
	result.other_log_types_level = other_log_types_level;
	result.log_type_levels = std::move(log_type_levels);
	return result;
}

LogManager::LogManager(DatabaseInstance &db, LogConfig config_p) : db_instance(db) {
	config_p.storage = LogConfig::IN_MEMORY_STORAGE_NAME;
	default_log_sink =
	    LogSinkEntry {LogConfig::IN_MEMORY_STORAGE_NAME, make_shared_ptr<InMemoryLogSink>(db), std::move(config_p)};
	config = make_shared_ptr<const LogConfig>(CombineLogSinkFilters(default_log_sink, named_log_sinks));
}

LogManager::~LogManager() {
}

void LogManager::Initialize() {
	LoggingContext context(LogContextScope::DATABASE);
	global_logger = CreateLogger(context, true, true);

	RegisterDefaultLogTypes();
}

LogManager &LogManager::Get(ClientContext &context) {
	return context.db->GetLogManager();
}

RegisteredLoggingContext LogManager::RegisterLoggingContextInternal(const LoggingContext &context) {
	auto context_id = next_registered_logging_context_index++;
	if (context_id >= NumericLimits<idx_t>::Maximum() - 1) {
		throw InternalException("Ran out of available log context ids.");
	}
	return {context_id, context};
}

//! The number of LogManager::SuppressLogEntries alive on this thread
static idx_t &SuppressedLogEntries() {
	static thread_local idx_t suppressed_log_entries = 0;
	return suppressed_log_entries;
}

LogManager::SuppressLogEntries::SuppressLogEntries() {
	SuppressedLogEntries()++;
}

LogManager::SuppressLogEntries::~SuppressLogEntries() {
	SuppressedLogEntries()--;
}

void LogManager::WriteLogEntry(timestamp_t timestamp, const char *log_type, LogLevel log_level, const char *log_message,
                               const RegisteredLoggingContext &context) {
	if (SuppressedLogEntries() > 0) {
		return;
	}
	// a warning that a sink accepts is an error instead
	const bool warning_is_error =
	    log_level == LogLevel::LOG_WARNING && Settings::Get<WarningsAsErrorsSetting>(db_instance);
	{
		annotated_unique_lock<annotated_mutex> lck(lock);
		SuppressLogEntries suppress;
		if (!warning_is_error) {
			if (default_log_sink.filter.Accepts(log_type, log_level)) {
				default_log_sink.sink->WriteLogEntry(timestamp, log_level, log_type, log_message, context);
			}
			for (auto &entry : named_log_sinks) {
				if (entry.second.filter.Accepts(log_type, log_level)) {
					entry.second.sink->WriteLogEntry(timestamp, log_level, log_type, log_message, context);
				}
			}
			return;
		}
		bool accepted = default_log_sink.filter.Accepts(log_type, log_level);
		for (auto &entry : named_log_sinks) {
			accepted |= entry.second.filter.Accepts(log_type, log_level);
		}
		if (!accepted) {
			return;
		}
	}
	throw InvalidInputException(log_message);
}

void LogManager::FlushCachedLogEntries(DataChunk &chunk, const RegisteredLoggingContext &context) {
	throw NotImplementedException("FlushCachedLogEntries");
}

//! Throws if the default log sink of this type cannot log without a path in its config
static void VerifyDefaultLogSinkHasPath(const string &sink_type, LogSink &sink) {
	if (sink.NeedsPath(case_insensitive_map_t<Value>())) {
		throw InvalidConfigurationException(
		    "The '%s' log sink requires a path, use CALL enable_logging(type := '%s', config := {path: '...'}) instead",
		    sink_type, sink_type);
	}
}

//! Throws if two tables of a normalized sink would go to one file, e.g. through a link
static void VerifyDistinctLogFiles(const string &sink_name, const vector<LogSinkFile> &files) {
	unordered_set<string> own_identities;
	unordered_set<string> own_file_ids;
	for (auto &file : files) {
		if (!own_identities.insert(file.identity).second ||
		    (!file.file_id.empty() && !own_file_ids.insert(file.file_id).second)) {
			throw InvalidInputException("Log sink '%s' would write two of its tables to '%s', choose another path",
			                            sink_name, file.path);
		}
	}
}

void LogManager::SetConfig(DatabaseInstance &db, const LogConfig &config_p) {
	auto sink_type = StringUtil::Lower(GetCurrentLogSinkName(config_p.storage));
	// the change is verified before warning about a deprecated name
	{
		annotated_unique_lock<annotated_mutex> lck(lock);
		SuppressLogEntries suppress;
		VerifySetConfigInternal(db, sink_type, config_p.enabled);
	}
	ResolveDeprecatedLogSinkName(db, config_p.storage);

	annotated_unique_lock<annotated_mutex> lck(lock);
	SuppressLogEntries suppress;
	VerifySetConfigInternal(db, sink_type, config_p.enabled);
	if (default_log_sink.type == sink_type && default_log_sink.filter.enabled && !config_p.enabled) {
		ReleaseLogSinkInternal(default_log_sink);
	}
	SetDefaultLogSinkInternal(db, sink_type, config_p);
	UpdateLoggerConfigInternal();
}

void LogManager::VerifySetConfigInternal(DatabaseInstance &db, const string &sink_type, bool enable) {
	if (default_log_sink.type != sink_type) {
		// as in 2.0.0, a disabled sink of the new type may get its path after this, e.g. through UpdateLogStorageConfig
		VerifyCanCreateLogSinkInternal(db, LogConfig::DEFAULT_LOG_SINK_NAME, sink_type);
		if (enable) {
			// a registered sink keeps the files it has
			auto sink = CreateLogSinkInternal(db, sink_type);
			VerifyDefaultLogSinkHasPath(sink_type, *sink);
			VerifyLogFilesInternal(LogConfig::DEFAULT_LOG_SINK_NAME, *sink,
			                       sink->GetFiles(case_insensitive_map_t<Value>()));
		}
	} else if (enable) {
		VerifyDefaultLogSinkHasPath(sink_type, *default_log_sink.sink);
		VerifyCanEnableInternal(LogConfig::DEFAULT_LOG_SINK_NAME, default_log_sink);
	}
}

LogConfigAndSinks LogManager::GetConfigAndSinks() {
	annotated_unique_lock<annotated_mutex> lck(lock);
	SuppressLogEntries suppress;
	return LogConfigAndSinks {default_log_sink, named_log_sinks};
}

void LogManager::RestoreConfig(LogConfigAndSinks previous) {
	annotated_unique_lock<annotated_mutex> lck(lock);
	SuppressLogEntries suppress;
	vector<pair<string, reference<LogSinkEntry>>> previous_entries;
	previous_entries.emplace_back(LogConfig::DEFAULT_LOG_SINK_NAME, previous.default_log_sink);
	for (auto &entry : previous.named_log_sinks) {
		previous_entries.emplace_back(entry.first, entry.second);
	}
	// the files of the sinks may have changed since, two enabled sinks cannot write to one file
	for (auto &entry : previous_entries) {
		if (!entry.second.get().filter.enabled) {
			continue;
		}
		string writer_name, writer_path;
		auto files = GetLogFilesInternal(entry.second.get(), case_insensitive_map_t<Value>());
		// one sink under two names conflicts with itself as well
		if (FindLogFileWriterInternal(entry.first, nullptr, files, previous_entries, writer_name, writer_path)) {
			throw InvalidInputException("Cannot restore the log sinks: log sinks '%s' and '%s' both write to '%s'",
			                            entry.first, writer_name, writer_path);
		}
	}
	// the snapshot shares the sinks, whose config may have changed since: an enabled sink is verified as when enabled
	for (auto &entry : previous_entries) {
		auto &restored = entry.second.get();
		if (!restored.filter.enabled) {
			continue;
		}
		if (entry.first == LogConfig::DEFAULT_LOG_SINK_NAME) {
			VerifyDefaultLogSinkHasPath(restored.type, *restored.sink);
		}
		auto files = GetLogFilesInternal(restored, case_insensitive_map_t<Value>());
		VerifyDistinctLogFiles(entry.first, files);
		VerifyLogFilesWritableInternal(entry.first, *restored.sink, files);
	}
	// a sink that no longer receives log entries is flushed, and closes its files
	for (auto &entry : GetLogSinkEntriesInternal()) {
		auto &current = entry.second.get();
		if (!current.filter.enabled) {
			continue;
		}
		bool stays_enabled = false;
		for (auto &previous_entry : previous_entries) {
			auto &restored = previous_entry.second.get();
			stays_enabled |= restored.sink == current.sink && restored.filter.enabled;
		}
		if (!stays_enabled) {
			ReleaseLogSinkInternal(current);
		}
	}
	default_log_sink = std::move(previous.default_log_sink);
	named_log_sinks = std::move(previous.named_log_sinks);
	UpdateLoggerConfigInternal();
}

void LogManager::SetEnableLogging(bool enable) {
	annotated_unique_lock<annotated_mutex> lck(lock);
	SuppressLogEntries suppress;
	if (enable == default_log_sink.filter.enabled) {
		return;
	}
	if (enable) {
		VerifyDefaultLogSinkHasPath(default_log_sink.type, *default_log_sink.sink);
		VerifyCanEnableInternal(LogConfig::DEFAULT_LOG_SINK_NAME, default_log_sink);
	} else {
		ReleaseLogSinkInternal(default_log_sink);
	}
	default_log_sink.filter.enabled = enable;
	UpdateLoggerConfigInternal();
}

void LogManager::SetLogMode(LogMode mode) {
	annotated_unique_lock<annotated_mutex> lck(lock);
	SuppressLogEntries suppress;
	default_log_sink.filter.mode = mode;
	UpdateLoggerConfigInternal();
}

void LogManager::SetLogLevel(LogLevel level) {
	annotated_unique_lock<annotated_mutex> lck(lock);
	SuppressLogEntries suppress;
	default_log_sink.filter.level = level;
	default_log_sink.filter.level_is_set = true;
	UpdateLoggerConfigInternal();
}

void LogManager::ResetLogLevel() {
	annotated_unique_lock<annotated_mutex> lck(lock);
	SuppressLogEntries suppress;
	auto &filter = default_log_sink.filter;
	filter.level_is_set = false;
	// the default level, as in 2.0.0, unless the selected log types decide it. Mode and log types stay as they are
	filter.level = LogConfig::DEFAULT_LOG_LEVEL;
	if (filter.mode == LogMode::ENABLE_SELECTED) {
		bool has_registered_log_type = false;
		auto min_log_level = LogLevel::LOG_FATAL;
		for (auto &log_type : filter.enabled_log_types) {
			// a log type that is not registered has no level
			auto lookup = LookupLogTypeInternal(log_type);
			if (lookup) {
				has_registered_log_type = true;
				min_log_level = MinValue(min_log_level, lookup->level);
			}
		}
		if (has_registered_log_type) {
			filter.level = min_log_level;
		}
	}
	UpdateLoggerConfigInternal();
}

void LogManager::SetEnabledLogTypes(optional_ptr<unordered_set<string>> enabled_log_types) {
	annotated_unique_lock<annotated_mutex> lck(lock);
	SuppressLogEntries suppress;
	if (enabled_log_types) {
		default_log_sink.filter.enabled_log_types = *enabled_log_types;
	} else {
		default_log_sink.filter.enabled_log_types = {};
	}
	UpdateLoggerConfigInternal();
}

void LogManager::SetDisabledLogTypes(optional_ptr<unordered_set<string>> disabled_log_types) {
	annotated_unique_lock<annotated_mutex> lck(lock);
	SuppressLogEntries suppress;
	if (disabled_log_types) {
		default_log_sink.filter.disabled_log_types = *disabled_log_types;
	} else {
		default_log_sink.filter.disabled_log_types = {};
	}
	UpdateLoggerConfigInternal();
}

//! Whether the sinks of this type print the log entries to the console
static bool IsConsoleLogSink(const string &sink_type) {
	return sink_type == LogConfig::STDOUT_STORAGE_NAME || sink_type == SHELL_LOG_SINK_NAME;
}

//! How the warnings name a log sink
static string DescribeLogSink(const string &sink_name, const string &sink_type) {
	if (sink_name == LogConfig::DEFAULT_LOG_SINK_NAME) {
		return StringUtil::Format("the default log sink, which is '%s',", sink_type);
	}
	return StringUtil::Format("the '%s' log sink", sink_name);
}

void LogManager::WarnIfPrintedTwice(DatabaseInstance &db, const string &requested_sink_name,
                                    const string &requested_sink_type,
                                    optional_ptr<const LogSinkFilterUpdate> filter_update) {
	string sink_name, sink_type, other_name, other_type;
	bool prints_all = false;
	{
		annotated_unique_lock<annotated_mutex> lck(lock);
		SuppressLogEntries suppress;
		sink_name = StringUtil::Lower(GetCurrentLogSinkName(requested_sink_name));
		sink_type = StringUtil::Lower(GetCurrentLogSinkName(requested_sink_type));
		auto entry = GetLogSinkEntryInternal(sink_name);
		if (sink_type.empty()) {
			sink_type = entry ? entry->type : sink_name;
		}
		if (!IsConsoleLogSink(sink_type)) {
			return;
		}
		// the filter of the sink before and after the change, as EnableLogSink sets it
		const bool same_sink = entry && entry->type == sink_type;
		LogConfig previous_filter;
		if (same_sink) {
			previous_filter = entry->filter;
		}
		LogConfig filter;
		if (filter_update) {
			filter = GetEnabledLogSinkFilterInternal(entry, sink_type, *filter_update);
		} else if (entry) {
			// the logging_storage setting changes the type of the default log sink, which keeps its filter
			filter = entry->filter;
		}
		// the sink the change applies to: a registered sink that another entry holds moves to this name
		shared_ptr<LogSink> sink;
		if (same_sink) {
			sink = entry->sink;
		} else {
			auto registered = registered_log_sinks.find(sink_type);
			if (registered != registered_log_sinks.end()) {
				sink = registered->second.sink;
			}
		}
		// warn once, when the sink starts printing log entries that another enabled sink prints to the console as well
		bool found = false;
		for (auto &other : GetLogSinkEntriesInternal()) {
			auto &other_entry = other.second.get();
			if (other.first == sink_name || (sink && other_entry.sink == sink) || !IsConsoleLogSink(other_entry.type) ||
			    !other_entry.filter.enabled) {
				continue;
			}
			bool overlapped, covered, overlaps, covers;
			CompareLogSinkFiltersInternal(previous_filter, other_entry.filter, overlapped, covered);
			CompareLogSinkFiltersInternal(filter, other_entry.filter, overlaps, covers);
			if (!overlaps || overlapped) {
				continue;
			}
			found = true;
			other_name = other.first;
			other_type = other_entry.type;
			prints_all = covers;
			break;
		}
		if (!found) {
			return;
		}
	}
	const bool other_is_default = other_name == LogConfig::DEFAULT_LOG_SINK_NAME;
	string hint;
	if (prints_all) {
		// the sink prints every log entry that the other sink prints
		hint = other_is_default ? string("run CALL disable_logging()")
		                        : StringUtil::Format("run CALL disable_log_sink('%s')", other_name);
	} else {
		auto sink = sink_name == LogConfig::DEFAULT_LOG_SINK_NAME ? string("the default log sink")
		                                                          : StringUtil::Format("the '%s' log sink", sink_name);
		hint = StringUtil::Format("give %s log types that %s does not print", sink,
		                          other_is_default ? string("the default log sink") : "'" + other_name + "'");
	}
	auto sink = DescribeLogSink(sink_name, sink_type);
	sink[0] = StringUtil::CharacterToUpper(sink[0]);
	DUCKDB_LOG_WARNING(db, "%s and %s both print %s log entries to the console.\nTo print them once, %s.", sink,
	                   DescribeLogSink(other_name, other_type), prints_all ? "the" : "some of the", hint);
}

bool LogManager::AcceptsWarnings(const string &requested_sink_name, const string &requested_sink_type,
                                 const LogSinkFilterUpdate &filter_update) {
	annotated_unique_lock<annotated_mutex> lck(lock);
	SuppressLogEntries suppress;
	auto sink_name = StringUtil::Lower(GetCurrentLogSinkName(requested_sink_name));
	auto sink_type = StringUtil::Lower(GetCurrentLogSinkName(requested_sink_type));
	auto entry = GetLogSinkEntryInternal(sink_name);
	if (sink_type.empty()) {
		sink_type = entry ? entry->type : sink_name;
	}
	auto filter = GetEnabledLogSinkFilterInternal(entry, sink_type, filter_update);
	return filter.Accepts(DefaultLogType::NAME, LogLevel::LOG_WARNING);
}

void LogManager::SetDefaultLogSink(DatabaseInstance &db, const string &requested_sink_type) {
	auto sink_type = StringUtil::Lower(GetCurrentLogSinkName(requested_sink_type));
	// the switch is verified before warning about it
	{
		annotated_unique_lock<annotated_mutex> lck(lock);
		SuppressLogEntries suppress;
		VerifySetDefaultLogSinkInternal(db, sink_type, default_log_sink.filter.enabled);
	}
	ResolveDeprecatedLogSinkName(db, requested_sink_type);
	WarnIfPrintedTwice(db, LogConfig::DEFAULT_LOG_SINK_NAME, sink_type);

	annotated_unique_lock<annotated_mutex> lck(lock);
	SuppressLogEntries suppress;
	VerifySetDefaultLogSinkInternal(db, sink_type, default_log_sink.filter.enabled);
	// as in 2.0.0, the new sink keeps the filter, its level as well
	SetDefaultLogSinkInternal(db, sink_type, default_log_sink.filter);
	UpdateLoggerConfigInternal();
}

void LogManager::VerifySetDefaultLogSinkInternal(DatabaseInstance &db, const string &sink_type, bool enable) {
	if (default_log_sink.type == sink_type) {
		return;
	}
	// a setting cannot supply the path that the file sink requires, so reject the switch here (active sink preserved)
	// instead of installing a path-less sink that throws on every later flush
	if (sink_type == LogConfig::FILE_STORAGE_NAME) {
		throw InvalidConfigurationException(
		    "The 'file' log sink requires a path, use CALL enable_logging(type := 'file', config := {path: '...'}) "
		    "instead");
	}
	VerifyCanCreateLogSinkInternal(db, LogConfig::DEFAULT_LOG_SINK_NAME, sink_type);
	if (enable) {
		// a registered sink keeps the config it has, e.g. the path of a registered file sink, or the lack of one. As in
		// 2.0.0, a disabled default log sink may get its path after this
		auto sink = CreateLogSinkInternal(db, sink_type);
		VerifyDefaultLogSinkHasPath(sink_type, *sink);
		VerifyLogFilesInternal(LogConfig::DEFAULT_LOG_SINK_NAME, *sink,
		                       sink->GetFiles(case_insensitive_map_t<Value>()));
	}
}

void LogManager::SetDefaultLogSinkInternal(DatabaseInstance &db, const string &sink_type, LogConfig filter) {
	auto sink_type_to_lower = StringUtil::Lower(sink_type);

	// keep the lowercased type, so that it is recognized when set again
	filter.storage = sink_type_to_lower;
	if (default_log_sink.type == sink_type_to_lower) {
		default_log_sink.filter = std::move(filter);
		return;
	}

	auto new_sink = CreateLogSinkInternal(db, sink_type_to_lower);
	// a registered sink exists once: when a named sink holds it, it moves to the default log sink
	auto entry_name = GetLogSinkEntryNameInternal(*new_sink);
	if (!entry_name.empty()) {
		auto holder = named_log_sinks.find(entry_name);
		// a disabled sink does not hold on to its files
		if (holder != named_log_sinks.end() && holder->second.filter.enabled && !filter.enabled) {
			ReleaseLogSinkInternal(holder->second);
		}
		named_log_sinks.erase(entry_name);
	}

	// Flush the old sink and close its files, we are going to replace it: a caller may keep it, it no longer holds
	// on to its files. A disabled one was released when it was disabled, flushing it again would open its files again,
	// which may be the files of another sink by now
	if (default_log_sink.filter.enabled) {
		ReleaseLogSinkInternal(default_log_sink);
	}
	default_log_sink = LogSinkEntry {sink_type_to_lower, std::move(new_sink), std::move(filter)};
}

shared_ptr<LogSink> LogManager::CreateLogSinkInternal(DatabaseInstance &db, const string &sink_type) {
	auto sink_type_to_lower = StringUtil::Lower(sink_type);
	if (sink_type_to_lower == LogConfig::IN_MEMORY_STORAGE_NAME) {
		return make_shared_ptr<InMemoryLogSink>(db);
	}
	if (sink_type_to_lower == LogConfig::STDOUT_STORAGE_NAME) {
		return make_shared_ptr<StdOutLogSink>(db);
	}
	if (sink_type_to_lower == LogConfig::FILE_STORAGE_NAME) {
		if (VirtualFileSystem::Get(db).SubSystemIsDisabled("LocalFileSystem")) {
			throw InvalidConfigurationException("Can not enable file logging with the LocalFileSystem disabled");
		}
		return make_shared_ptr<FileLogSink>(db);
	}
	auto entry = registered_log_sinks.find(sink_type_to_lower);
	if (entry == registered_log_sinks.end()) {
		throw InvalidInputException("Log sink '%s' is not yet registered", sink_type);
	}
	return entry->second.sink;
}

//! The path in a sink config, or an empty string if it has none
static string GetSinkConfigPath(const case_insensitive_map_t<Value> &sink_config) {
	auto path_entry = sink_config.find("path");
	if (path_entry == sink_config.end() || path_entry->second.IsNull()) {
		return string();
	}
	return path_entry->second.ToString();
}

vector<LogSinkFile> LogManager::GetLogFilesInternal(const LogSinkEntry &entry,
                                                    const case_insensitive_map_t<Value> &sink_config) {
	return entry.sink->GetFiles(sink_config);
}

bool LogManager::FindLogFileWriterInternal(const string &sink_name, optional_ptr<const LogSink> sink,
                                           const vector<LogSinkFile> &files,
                                           const vector<pair<string, reference<LogSinkEntry>>> &entries,
                                           string &writer_name, string &writer_path) {
	if (files.empty()) {
		return false;
	}
	// the paths are compared as the files they are, e.g. 'x.csv' and './x.csv' are the same file, and so are two hard
	// links to one file
	unordered_set<string> identities;
	unordered_set<string> file_ids;
	for (auto &file : files) {
		identities.insert(file.identity);
		if (!file.file_id.empty()) {
			file_ids.insert(file.file_id);
		}
	}
	for (auto &other : entries) {
		auto &other_entry = other.second.get();
		// a disabled sink does not hold on to its files
		if (StringUtil::CIEquals(other.first, sink_name) || !other_entry.filter.enabled ||
		    (sink && other_entry.sink.get() == sink.get())) {
			continue;
		}
		for (auto &other_file : GetLogFilesInternal(other_entry, case_insensitive_map_t<Value>())) {
			if (identities.find(other_file.identity) != identities.end() ||
			    (!other_file.file_id.empty() && file_ids.find(other_file.file_id) != file_ids.end())) {
				writer_name = other.first;
				writer_path = other_file.path;
				return true;
			}
		}
	}
	return false;
}

//! Throws if the file sink cannot open this local file for writing, e.g. because its directory cannot be created. The
//! file is opened as the sink opens it, and what this creates is removed again: the file and its missing directories
static void VerifyLogFileWritable(DatabaseInstance &db, const string &sink_name, const string &path) {
	// opening a remote file has effects of its own, e.g. an upload
	if (FileSystem::IsRemoteFile(path) || !Path::FromString(path).IsLocal()) {
		return;
	}
	auto &fs = db.GetFileSystem();
	vector<string> created_directories;
	// only a file that did not exist is removed again, even if the file system ignores the exclusive flag
	bool file_existed = false;
	bool created_file = false;
	auto remove_created = [&]() {
		// only what this created, a directory only once it is empty
		try {
			if (created_file) {
				fs.RemoveFile(path);
			}
			for (auto it = created_directories.rbegin(); it != created_directories.rend(); ++it) {
				fs.RemoveDirectoryExtended(*it, {RemoveDirectoryMode::SINGLE});
			}
		} catch (std::exception &) {
			// the sink creates the same file and directories once it writes
		}
	};
	try {
		file_existed = fs.FileExists(path);
		// the missing directories, created one at a time as the sink creates them
		auto pos = path.find_last_of("/\\");
		if (pos != string::npos) {
			auto parsed = Path::FromString(path.substr(0, pos));
			vector<string> missing_directories;
			while (!parsed.GetPathSegments().empty() && !fs.DirectoryExists(parsed.ToString())) {
				missing_directories.push_back(parsed.ToString());
				parsed = parsed.Parent();
			}
			if (parsed.GetPathSegments().empty() && !fs.DirectoryExists(parsed.ToString())) {
				missing_directories.push_back(parsed.ToString());
			}
			for (auto it = missing_directories.rbegin(); it != missing_directories.rend(); ++it) {
				if (fs.CreateDirectoryExtended(*it, {CreateDirectoryMode::SINGLE})) {
					created_directories.push_back(*it);
				}
			}
		}
		unique_ptr<FileHandle> handle;
		if (!file_existed) {
			// an exclusive create does not follow a link, so it creates a file only where there is nothing
			handle = fs.OpenFile(path, FileFlags::FILE_FLAGS_DISABLE_LOGGING | FileFlags::FILE_FLAGS_WRITE |
			                               FileFlags::FILE_FLAGS_FILE_CREATE | FileFlags::FILE_FLAGS_EXCLUSIVE_CREATE |
			                               FileFlags::FILE_FLAGS_NULL_IF_EXISTS | FileLockType::WRITE_LOCK);
		}
		if (handle) {
			created_file = true;
			handle->Close();
		} else if (fs.DirectoryExists(path)) {
			throw IOException("\"%s\" is a directory", path);
		} else if (file_existed || fs.FileExists(path)) {
			// a regular file, also behind a link
			handle = fs.OpenFile(path, FileFlags::FILE_FLAGS_DISABLE_LOGGING | FileFlags::FILE_FLAGS_WRITE |
			                               FileFlags::FILE_FLAGS_APPEND | FileLockType::WRITE_LOCK);
			handle->Close();
		} else if (!fs.IsPipe(path)) {
			// a dangling link, whose target the sink creates in a directory that must exist, or e.g. a socket. The
			// target is created as the sink creates it and removed again, the link stays. A pipe is left alone
			auto target = fs.CanonicalizePath(path);
			handle =
			    fs.OpenFile(target, FileFlags::FILE_FLAGS_DISABLE_LOGGING | FileFlags::FILE_FLAGS_WRITE |
			                            FileFlags::FILE_FLAGS_FILE_CREATE | FileFlags::FILE_FLAGS_EXCLUSIVE_CREATE |
			                            FileFlags::FILE_FLAGS_NULL_IF_EXISTS | FileLockType::WRITE_LOCK);
			if (!handle) {
				throw IOException("\"%s\" is not a file", path);
			}
			handle->Close();
			handle.reset();
			fs.RemoveFile(target);
		}
		handle.reset();
	} catch (std::exception &ex) {
		remove_created();
		ErrorData error(ex);
		// e.g. a Permission Error stays one
		if (error.Type() != ExceptionType::IO) {
			throw;
		}
		throw IOException("Log sink '%s' cannot write to '%s': %s", sink_name, path, error.RawMessage());
	}
	remove_created();
}

//! Throws unless the database may access this file and its directory, as the file sink checks when it opens the file
static void VerifyLogFileAccess(DatabaseInstance &db, const string &path) {
	auto &fs = db.GetFileSystem();
	auto pos = path.find_last_of("/\\");
	if (pos != string::npos) {
		// the directories the writer checks: up to the first one that exists, also one without segments such as '.'
		auto directory = Path::FromString(path.substr(0, pos));
		while (!directory.GetPathSegments().empty() && !fs.DirectoryExists(directory.ToString())) {
			directory = directory.Parent();
		}
		if (directory.GetPathSegments().empty()) {
			fs.DirectoryExists(directory.ToString());
		}
	}
	fs.VerifyCanAccessFile(path);
}

void LogManager::VerifyLogFilesInternal(const string &sink_name, const LogSink &sink,
                                        const vector<LogSinkFile> &files) {
	VerifyDistinctLogFiles(sink_name, files);
	string writer_name, writer_path;
	if (FindLogFileWriterInternal(sink_name, sink, files, GetLogSinkEntriesInternal(), writer_name, writer_path)) {
		throw InvalidInputException("Log sink '%s' already writes to '%s', choose another path", writer_name,
		                            writer_path);
	}
	VerifyLogFilesWritableInternal(sink_name, sink, files);
}

void LogManager::VerifyLogFilesWritableInternal(const string &sink_name, const LogSink &sink,
                                                const vector<LogSinkFile> &files) {
	// a file an enabled sink has open is not opened here: closing it would release the lock that sink holds on it
	unordered_set<string> open_identities;
	unordered_set<string> open_file_ids;
	unordered_set<string> own_identities;
	unordered_set<string> own_file_ids;
	for (auto &entry : GetLogSinkEntriesInternal()) {
		auto &other = entry.second.get();
		if (!other.filter.enabled) {
			continue;
		}
		bool own = other.sink.get() == &sink;
		for (auto &file : GetLogFilesInternal(other, case_insensitive_map_t<Value>())) {
			if (file.open) {
				(own ? own_identities : open_identities).insert(file.identity);
				if (!file.file_id.empty()) {
					(own ? own_file_ids : open_file_ids).insert(file.file_id);
				}
			}
		}
	}
	auto contains = [](const unordered_set<string> &identities, const unordered_set<string> &file_ids,
	                   const LogSinkFile &file) {
		return identities.find(file.identity) != identities.end() ||
		       (!file.file_id.empty() && file_ids.find(file.file_id) != file_ids.end());
	};
	for (auto &file : files) {
		// a file the sink keeps open needs no check
		if (file.open) {
			continue;
		}
		if (contains(open_identities, open_file_ids, file) || contains(own_identities, own_file_ids, file)) {
			// the sink opens a file an enabled sink has open, here only the access to it is checked
			VerifyLogFileAccess(db_instance, file.path);
			continue;
		}
		VerifyLogFileWritable(db_instance, sink_name, file.path);
	}
}

void LogManager::VerifyCanEnableInternal(const string &sink_name, const LogSinkEntry &entry) {
	if (entry.filter.enabled) {
		return;
	}
	VerifyLogFilesInternal(sink_name, *entry.sink, GetLogFilesInternal(entry, case_insensitive_map_t<Value>()));
}

void LogManager::ReleaseLogSinkInternal(LogSinkEntry &entry) {
	entry.sink->FlushAll();
	entry.sink->CloseFiles();
}

//! The options of the built-in sinks of this type. They also take only_flush_on_full_buffer, which is for testing
static vector<string> GetBuiltInLogSinkOptions(const string &sink_type) {
	if (sink_type == LogConfig::IN_MEMORY_STORAGE_NAME) {
		return {"buffer_size"};
	}
	if (sink_type == LogConfig::STDOUT_STORAGE_NAME) {
		return {"buffer_size", "delim"};
	}
	return {"path", "normalize", "buffer_size", "delim"};
}

void LogManager::VerifyLogSinkConfigInternal(const string &sink_name, const string &sink_type,
                                             const case_insensitive_map_t<Value> &sink_config) {
	if (!LogConfig::IsBuiltInLogSink(sink_type)) {
		return;
	}
	auto options = GetBuiltInLogSinkOptions(sink_type);
	for (auto &entry : sink_config) {
		auto option = StringUtil::Lower(entry.first);
		if (option != "only_flush_on_full_buffer" &&
		    std::find(options.begin(), options.end(), option) == options.end()) {
			auto known_options = options.size() == 1 ? "Its only option is " + options[0]
			                                         : "Its options are " + StringUtil::Join(options, ", ");
			throw InvalidInputException("Log sink '%s' is a '%s' log sink, which has no option '%s'. %s", sink_name,
			                            sink_type, entry.first, known_options);
		}
		// the values are verified as well, so that applying them to the sink cannot fail halfway
		CastLogSinkOption(sink_name, entry.first, entry.second);
	}
}

void LogManager::UpdateLogSinkConfigInternal(DatabaseInstance &db, const string &sink_name, LogSinkEntry &entry,
                                             const case_insensitive_map_t<Value> &sink_config) {
	if (sink_config.empty()) {
		return;
	}
	VerifyLogSinkConfigInternal(sink_name, entry.type, sink_config);
	auto config_copy = sink_config;
	entry.sink->UpdateConfig(db, config_copy);
}

void LogManager::CompareLogSinkFiltersInternal(const LogConfig &filter, const LogConfig &other, bool &overlap,
                                               bool &covers) {
	static constexpr LogLevel LOG_LEVELS[] = {LogLevel::LOG_TRACE,   LogLevel::LOG_DEBUG, LogLevel::LOG_INFO,
	                                          LogLevel::LOG_WARNING, LogLevel::LOG_ERROR, LogLevel::LOG_FATAL};
	overlap = false;
	covers = true;
	for (auto &entry : registered_log_types) {
		auto &log_type = *entry.second;
		for (auto log_level : LOG_LEVELS) {
			// the log entries of a log type have its level, the ones of the default log type have any level
			if (log_type.name != DefaultLogType::NAME && log_level != log_type.level) {
				continue;
			}
			if (!other.Accepts(log_type.name.c_str(), log_level)) {
				continue;
			}
			if (filter.Accepts(log_type.name.c_str(), log_level)) {
				overlap = true;
			} else {
				covers = false;
			}
		}
	}
}

LogLevel LogManager::GetDefaultLogLevelInternal(const string &sink_type) {
	auto entry = registered_log_sinks.find(sink_type);
	if (entry == registered_log_sinks.end()) {
		return LogConfig::DEFAULT_LOG_LEVEL;
	}
	return entry->second.sink->GetDefaultLogLevel();
}

LogConfig LogManager::GetEnabledLogSinkFilterInternal(optional_ptr<LogSinkEntry> entry, const string &sink_type,
                                                      const LogSinkFilterUpdate &filter_update) {
	auto default_level = GetDefaultLogLevelInternal(sink_type);
	LogConfig filter;
	if (entry && entry->type == sink_type && !filter_update.reset) {
		filter = entry->filter;
	} else {
		// as in 2.0.0, enable_logging starts over from the default level. A new sink starts from its own level
		filter.level = filter_update.reset ? LogConfig::DEFAULT_LOG_LEVEL : default_level;
	}
	filter.storage = sink_type;
	UpdateLogSinkFilterInternal(filter, filter_update, default_level);
	filter.enabled = true;
	return filter;
}

void LogManager::UpdateLogSinkFilterInternal(LogConfig &filter, const LogSinkFilterUpdate &filter_update,
                                             LogLevel default_level) {
	if (filter_update.set_log_types) {
		filter.enabled_log_types.clear();
		if (filter_update.log_types.empty()) {
			// the level that the log types decided goes back to the level of the sink, a level of its own stays
			if (!filter.level_is_set && filter.mode == LogMode::ENABLE_SELECTED) {
				filter.level = default_level;
			}
			filter.mode = LogMode::LEVEL_ONLY;
		} else {
			auto min_log_level = LogLevel::LOG_FATAL;
			for (auto &log_type : filter_update.log_types) {
				auto lookup = LookupLogTypeInternal(log_type);
				if (!lookup) {
					throw InvalidInputException("Unknown log type: '%s'", log_type);
				}
				filter.enabled_log_types.insert(lookup->name);
				min_log_level = MinValue(min_log_level, lookup->level);
			}
			filter.mode = LogMode::ENABLE_SELECTED;
			// the log types are logged at their own level, unless a level is given
			if (!filter.level_is_set) {
				filter.level = min_log_level;
			}
		}
	}
	if (filter_update.set_level) {
		filter.level = filter_update.level;
		filter.level_is_set = true;
	}
}

//! Throws unless a sink of this type can be named like this. The name of a type of sink is reserved for that type
template <class REGISTERED_LOG_SINKS>
static void VerifyLogSinkName(const string &sink_name, const string &sink_type,
                              const REGISTERED_LOG_SINKS &registered_log_sinks) {
	bool is_type =
	    LogConfig::IsBuiltInLogSink(sink_type) || registered_log_sinks.find(sink_type) != registered_log_sinks.end();
	if (!is_type) {
		if (sink_name == sink_type) {
			throw InvalidInputException("Log sink '%s' is not yet registered. To enable a log sink under a name of "
			                            "your own, give its type, e.g. CALL enable_log_sink('%s', type='memory')",
			                            sink_name, sink_name);
		}
		throw InvalidInputException("Unknown log sink type '%s', use 'memory', 'stdout', 'file' or the name of a "
		                            "registered log sink",
		                            sink_type);
	}
	if (sink_name != sink_type && (LogConfig::IsBuiltInLogSink(sink_name) ||
	                               registered_log_sinks.find(sink_name) != registered_log_sinks.end())) {
		throw InvalidInputException("The log sink name '%s' is reserved for the '%s' log sink, choose another name",
		                            sink_name, sink_name);
	}
}

bool LogManager::VerifyEnableLogSinkInternal(DatabaseInstance &db, const string &sink_name, string &sink_type,
                                             const case_insensitive_map_t<Value> &sink_config) {
	const bool is_default = sink_name == LogConfig::DEFAULT_LOG_SINK_NAME;
	auto entry = GetLogSinkEntryInternal(sink_name);
	if (sink_type.empty()) {
		// an existing sink keeps its type, a new sink without a type is named after its type
		sink_type = entry ? entry->type : sink_name;
	}
	if (!is_default) {
		VerifyLogSinkName(sink_name, sink_type, registered_log_sinks);
	}
	// a sink that gets another type is a new sink, which replaces an enabled named sink only once it is disabled
	const bool is_new = !entry || entry->type != sink_type;
	if (entry && is_new && !is_default && entry->filter.enabled) {
		throw InvalidInputException("Log sink '%s' is a '%s' log sink, disable it before enabling a '%s' log sink "
		                            "with this name",
		                            sink_name, entry->type, sink_type);
	}
	VerifyLogSinkConfigInternal(sink_name, sink_type, sink_config);
	if (is_new) {
		VerifyCanCreateLogSinkInternal(db, sink_name, sink_type);
	}
	// the sink checks the config as well, e.g. a csv path against normalize
	auto sink = is_new ? CreateLogSinkInternal(db, sink_type) : entry->sink;
	sink->VerifyConfig(sink_config);
	// any sink that writes to files, e.g. a file sink registered under a name of its own
	if (sink->NeedsPath(sink_config)) {
		if (is_default) {
			throw InvalidInputException("Cannot enable the '%s' log sink without a valid path. Provide one in config, "
			                            "e.g. CALL enable_logging(type := '%s', config := {path: 'mylog.csv'});",
			                            sink_type, sink_type);
		}
		auto type_parameter = sink_name == sink_type ? string() : StringUtil::Format(", type='%s'", sink_type);
		throw InvalidInputException(
		    "The '%s' log sink requires a path, e.g. CALL enable_log_sink('%s'%s, config={path: 'log.csv'})", sink_type,
		    sink_name, type_parameter);
	}
	auto files = sink->GetFiles(sink_config);
	VerifyLogFilesInternal(sink_name, *sink, files);
	return !files.empty();
}

//! Resolves the file system of a path that the local file system does not handle. That can autoload an extension,
//! which logs that it was loaded, so call it without holding the lock
static void ResolveLogFileSystem(DatabaseInstance &db, const case_insensitive_map_t<Value> &sink_config) {
	auto path = GetSinkConfigPath(sink_config);
	if (!path.empty() && (FileSystem::IsRemoteFile(path) || !Path::FromString(path).IsLocal())) {
		VirtualFileSystem::Get(db).FindFileSystem(db.GetContext(), path);
	}
}

void LogManager::VerifyCanCreateLogSinkInternal(DatabaseInstance &db, const string &sink_name,
                                                const string &sink_type) {
	if (sink_type == LogConfig::FILE_STORAGE_NAME) {
		if (VirtualFileSystem::Get(db).SubSystemIsDisabled("LocalFileSystem")) {
			throw InvalidConfigurationException("Can not enable file logging with the LocalFileSystem disabled");
		}
		return;
	}
	if (LogConfig::IsBuiltInLogSink(sink_type)) {
		return;
	}
	auto entry = registered_log_sinks.find(sink_type);
	if (entry == registered_log_sinks.end()) {
		throw InvalidInputException("Log sink '%s' is not yet registered", sink_type);
	}
	// a registered sink exists once, so it has one name only. The default log sink takes it from another name
	auto entry_name = GetLogSinkEntryNameInternal(*entry->second.sink);
	if (sink_name != LogConfig::DEFAULT_LOG_SINK_NAME && !entry_name.empty() && entry_name != sink_name) {
		throw InvalidInputException("Log sink '%s' is already in use as '%s', a registered log sink can only have "
		                            "one name",
		                            sink_type, entry_name);
	}
}

void LogManager::VerifyEnableLogSink(DatabaseInstance &db, const string &requested_sink_name,
                                     const string &requested_sink_type,
                                     const case_insensitive_map_t<Value> &sink_config) {
	auto sink_name = StringUtil::Lower(GetCurrentLogSinkName(requested_sink_name));
	auto sink_type = StringUtil::Lower(GetCurrentLogSinkName(requested_sink_type));
	bool writes_files;
	{
		annotated_unique_lock<annotated_mutex> lck(lock);
		SuppressLogEntries suppress;
		writes_files = VerifyEnableLogSinkInternal(db, sink_name, sink_type, sink_config);
	}
	// only a valid change of a sink that writes to files resolves the file system of its path
	if (writes_files) {
		ResolveLogFileSystem(db, sink_config);
	}
}

void LogManager::VerifyDefaultLogSinkType(DatabaseInstance &db, const string &requested_sink_type) {
	auto sink_type = StringUtil::Lower(GetCurrentLogSinkName(requested_sink_type));
	annotated_unique_lock<annotated_mutex> lck(lock);
	SuppressLogEntries suppress;
	VerifySetDefaultLogSinkInternal(db, sink_type, default_log_sink.filter.enabled);
}

void LogManager::EnableLogSink(DatabaseInstance &db, const string &requested_sink_name,
                               const string &requested_sink_type, const case_insensitive_map_t<Value> &sink_config,
                               const LogSinkFilterUpdate &filter_update) {
	// the change is verified before warning about a deprecated name
	VerifyEnableLogSink(db, requested_sink_name, requested_sink_type, sink_config);
	auto sink_name = StringUtil::Lower(ResolveDeprecatedLogSinkName(db, requested_sink_name));
	auto sink_type = StringUtil::Lower(ResolveDeprecatedLogSinkName(db, requested_sink_type));
	const bool is_default = sink_name == LogConfig::DEFAULT_LOG_SINK_NAME;

	annotated_unique_lock<annotated_mutex> lck(lock);
	SuppressLogEntries suppress;
	VerifyEnableLogSinkInternal(db, sink_name, sink_type, sink_config);
	auto entry = GetLogSinkEntryInternal(sink_name);
	const bool is_new = !entry || entry->type != sink_type;

	// a failed change puts the sinks back as they were
	auto previous_default_log_sink = default_log_sink;
	auto previous_named_log_sinks = named_log_sinks;
	try {
		// a new sink logs every log type at its default level, unless told otherwise
		auto filter = GetEnabledLogSinkFilterInternal(entry, sink_type, filter_update);
		if (!is_new) {
			UpdateLogSinkConfigInternal(db, sink_name, *entry, sink_config);
			entry->filter = std::move(filter);
		} else {
			if (is_default) {
				SetDefaultLogSinkInternal(db, sink_type, std::move(filter));
				UpdateLogSinkConfigInternal(db, sink_name, default_log_sink, sink_config);
			} else {
				auto sink = CreateLogSinkInternal(db, sink_type);
				// a registered sink exists once, so it has one name only
				auto entry_name = GetLogSinkEntryNameInternal(*sink);
				if (!entry_name.empty() && entry_name != sink_name) {
					throw InvalidInputException("Log sink '%s' is already in use as '%s', a registered log sink can "
					                            "only have one name",
					                            sink_type, entry_name);
				}
				LogSinkEntry new_entry {sink_type, std::move(sink), std::move(filter)};
				// a sink that is replaced is disabled, so it was flushed already
				UpdateLogSinkConfigInternal(db, sink_name, new_entry, sink_config);
				named_log_sinks[sink_name] = std::move(new_entry);
			}
		}
	} catch (...) {
		default_log_sink = std::move(previous_default_log_sink);
		named_log_sinks = std::move(previous_named_log_sinks);
		throw;
	}
	UpdateLoggerConfigInternal();
}

void LogManager::DisableLogSink(DatabaseInstance &db, const string &requested_sink_name) {
	auto sink_name = StringUtil::Lower(GetCurrentLogSinkName(requested_sink_name));
	// the sink is verified to exist before warning about a deprecated name
	{
		annotated_unique_lock<annotated_mutex> lck(lock);
		SuppressLogEntries suppress;
		if (!GetLogSinkEntryInternal(sink_name)) {
			throw LogSinkDoesNotExistInternal(requested_sink_name);
		}
	}
	ResolveDeprecatedLogSinkName(db, requested_sink_name);

	annotated_unique_lock<annotated_mutex> lck(lock);
	SuppressLogEntries suppress;
	auto entry = GetLogSinkEntryInternal(sink_name);
	if (!entry) {
		throw LogSinkDoesNotExistInternal(requested_sink_name);
	}
	if (!entry->filter.enabled) {
		return;
	}
	ReleaseLogSinkInternal(*entry);
	entry->filter.enabled = false;
	UpdateLoggerConfigInternal();
}

bool LogManager::VerifyDefaultLogSinkConfigInternal(const case_insensitive_map_t<Value> &config_value) {
	// the values are verified before the paths are read from them
	VerifyLogSinkConfigInternal(LogConfig::DEFAULT_LOG_SINK_NAME, default_log_sink.type, config_value);
	default_log_sink.sink->VerifyConfig(config_value);
	auto files = GetLogFilesInternal(default_log_sink, config_value);
	if (default_log_sink.filter.enabled) {
		VerifyLogFilesInternal(LogConfig::DEFAULT_LOG_SINK_NAME, *default_log_sink.sink, files);
	}
	return !files.empty();
}

void LogManager::UpdateDefaultLogSinkConfig(DatabaseInstance &db, case_insensitive_map_t<Value> &config_value) {
	bool writes_files;
	{
		annotated_unique_lock<annotated_mutex> lck(lock);
		SuppressLogEntries suppress;
		writes_files = VerifyDefaultLogSinkConfigInternal(config_value);
	}
	// only a valid change of a sink that writes to files resolves the file system of its path
	if (writes_files) {
		ResolveLogFileSystem(db, config_value);
	}
	annotated_unique_lock<annotated_mutex> lck(lock);
	SuppressLogEntries suppress;
	VerifyDefaultLogSinkConfigInternal(config_value);
	UpdateLogSinkConfigInternal(db, LogConfig::DEFAULT_LOG_SINK_NAME, default_log_sink, config_value);
}

void LogManager::SetEnableStructuredLoggers(vector<string> &enabled_logger_types) {
	annotated_unique_lock<annotated_mutex> lck(lock);
	SuppressLogEntries suppress;
	if (!default_log_sink.filter.enabled) {
		VerifyDefaultLogSinkHasPath(default_log_sink.type, *default_log_sink.sink);
	}
	VerifyCanEnableInternal(LogConfig::DEFAULT_LOG_SINK_NAME, default_log_sink);
	auto filter = default_log_sink.filter;
	// as in 2.0.0, the log types decide the level
	filter.level_is_set = false;
	if (enabled_logger_types.empty()) {
		// as in 2.0.0, no log type is selected, where log_types := [] in SQL selects them all
		filter.enabled_log_types.clear();
		filter.mode = LogMode::ENABLE_SELECTED;
		filter.level = LogLevel::LOG_FATAL;
	} else {
		LogSinkFilterUpdate filter_update;
		filter_update.set_log_types = true;
		filter_update.log_types = enabled_logger_types;
		UpdateLogSinkFilterInternal(filter, filter_update, GetDefaultLogLevelInternal(default_log_sink.type));
	}
	filter.enabled = true;
	default_log_sink.filter = std::move(filter);
	UpdateLoggerConfigInternal();
}

void LogManager::TruncateLogSink(const string &name) {
	annotated_unique_lock<annotated_mutex> lck(lock);
	SuppressLogEntries suppress;
	auto sink = GetLogSinkInternal(name);
	// the files of a disabled sink may be the files of another sink by now
	auto sink_name = name.empty() ? string(LogConfig::DEFAULT_LOG_SINK_NAME) : StringUtil::Lower(name);
	auto entry = GetLogSinkEntryInternal(sink_name);
	string writer_name, writer_path;
	if (entry && !entry->filter.enabled &&
	    FindLogFileWriterInternal(sink_name, *entry->sink, GetLogFilesInternal(*entry, case_insensitive_map_t<Value>()),
	                              GetLogSinkEntriesInternal(), writer_name, writer_path)) {
		throw InvalidInputException("Cannot truncate log sink '%s': log sink '%s' writes to its file '%s' now",
		                            sink_name, writer_name, writer_path);
	}
	sink->Truncate();
}

bool LogManager::RegisterLogStorage(const string &name, shared_ptr<LogSink> &storage) {
	return RegisterLogSink(name, storage);
}

shared_ptr<LogSink> LogManager::GetLogStorage() {
	return GetDefaultLogSink();
}

void LogManager::SetLogStorage(DatabaseInstance &db, const string &storage_name) {
	SetDefaultLogSink(db, storage_name);
}

void LogManager::UpdateLogStorageConfig(DatabaseInstance &db, case_insensitive_map_t<Value> &config_value) {
	UpdateDefaultLogSinkConfig(db, config_value);
}

void LogManager::TruncateLogStorage() {
	TruncateLogSink(string());
}

LogConfig LogManager::GetConfig() {
	annotated_unique_lock<annotated_mutex> lck(lock);
	SuppressLogEntries suppress;
	return default_log_sink.filter;
}

optional_ptr<const LogType> LogManager::LookupLogType(const string &type) {
	annotated_unique_lock<annotated_mutex> lck(lock);
	SuppressLogEntries suppress;
	return LookupLogTypeInternal(type);
}

DUCKDB_API void RegisterDefaultLogTypes() {
}

optional_ptr<const LogType> LogManager::LookupLogTypeInternal(const string &type) {
	auto lookup = registered_log_types.find(type);
	if (lookup != registered_log_types.end()) {
		return *lookup->second;
	}
	return nullptr;
}

void LogManager::UpdateLoggerConfigInternal() {
	config = make_shared_ptr<const LogConfig>(CombineLogSinkFilters(default_log_sink, named_log_sinks));
	config_version++;
	global_logger->UpdateConfig(*config);
}

shared_ptr<unordered_set<idx_t>> LogManager::GetWrittenLoggingContexts(const string &file_identity,
                                                                       const string &version_tag) {
	annotated_unique_lock<annotated_mutex> lck(written_logging_contexts_lock);
	auto &written = written_logging_contexts[file_identity];
	// the file changed since a sink of this database closed it, from outside or by another database. An empty tag is no
	// file, or a file system that reports no version: the file may not have the contexts
	if (!written.context_ids || written.version_tag != version_tag || version_tag.empty()) {
		written.context_ids = make_shared_ptr<unordered_set<idx_t>>();
		written.version_tag = version_tag;
	}
	return written.context_ids;
}

void LogManager::SetWrittenLoggingContextsVersion(const string &file_identity, const string &version_tag) {
	annotated_unique_lock<annotated_mutex> lck(written_logging_contexts_lock);
	if (version_tag.empty()) {
		// a file of no version cannot be recognized when it is opened again
		written_logging_contexts.erase(file_identity);
		return;
	}
	written_logging_contexts[file_identity].version_tag = version_tag;
}

void LogManager::ForgetWrittenLoggingContexts(const string &file_identity) {
	annotated_unique_lock<annotated_mutex> lck(written_logging_contexts_lock);
	written_logging_contexts.erase(file_identity);
}

void LogManager::RegisterLogType(unique_ptr<LogType> type) {
	annotated_unique_lock<annotated_mutex> lck(lock);
	SuppressLogEntries suppress;

	auto lookup = registered_log_types.find(type->name);
	if (lookup != registered_log_types.end()) {
		throw InvalidInputException("Registered log type '%s' already exists", type->name);
	}

	registered_log_types[type->name] = std::move(type);
}

vector<RegisteredLogType> LogManager::GetLogTypes() {
	annotated_unique_lock<annotated_mutex> lck(lock);
	SuppressLogEntries suppress;
	vector<RegisteredLogType> result;
	for (auto &entry : registered_log_types) {
		auto &type = *entry.second;
		result.push_back(RegisteredLogType {type.name, type.level, type.is_structured, type.extension_name});
	}
	std::sort(result.begin(), result.end(),
	          [](const RegisteredLogType &a, const RegisteredLogType &b) { return a.name < b.name; });
	return result;
}

void LogManager::RegisterDefaultLogTypes() {
	RegisterLogType(make_uniq<DefaultLogType>());
	RegisterLogType(make_uniq<FileSystemLogType>());
	RegisterLogType(make_uniq<HTTPLogType>());
	RegisterLogType(make_uniq<QueryLogType>());
	RegisterLogType(make_uniq<PhysicalOperatorLogType>());
	RegisterLogType(make_uniq<MetricsLogType>());
	RegisterLogType(make_uniq<CheckpointLogType>());
	RegisterLogType(make_uniq<TransactionLogType>());
	RegisterLogType(make_uniq<AdaptiveFilterLogType>());
	RegisterLogType(make_uniq<ParquetPrefetchLogType>());
	RegisterLogType(make_uniq<AsyncTaskScheduleLogType>());
	RegisterLogType(make_uniq<ReadAheadBudgetLogType>());
	RegisterLogType(make_uniq<ExternalFileCacheLogType>());
	RegisterLogType(make_uniq<ExternalResourceLogType>());
	RegisterLogType(make_uniq<ProgressVerificationLogType>());
}

} // namespace duckdb
