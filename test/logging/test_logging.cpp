#include "catch.hpp"
#include "test_helpers.hpp"
#include "duckdb.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/logging/logger.hpp"
#include "duckdb/main/extension/extension_loader.hpp"
#include "duckdb/main/extension_manager.hpp"
#include "duckdb/function/table_function.hpp"
#include "duckdb/logging/log_sink.hpp"
#include "duckdb/logging/log_manager.hpp"
#include "duckdb/logging/log_storage.hpp"
#include "duckdb/logging/log_type.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/common/base_file_system.hpp"
#include "duckdb/common/csv_writer.hpp"
#include "duckdb/common/local_file_system.hpp"
#include "duckdb/common/virtual_file_system.hpp"

#include <fstream>
#include <iterator>

#ifndef _WIN32
#include <cerrno>
#include <fcntl.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <unistd.h>
#include <sys/socket.h>
#include <sys/un.h>
#endif
#include "duckdb/common/atomic.hpp"

#include <thread>

using namespace duckdb;

template <class SOURCE, typename FUN>
void LogSimpleCustomType(SOURCE &src, FUN f) {
	f("custom_type", src, "log-a-lot: 'simple with type'");
}

template <class SOURCE, typename FUN>
void LogFormatStringCustomType(SOURCE &src, FUN f) {
	f("custom_type", src, "log-a-lot: '%s'", "format with type");
}

#define TEST_ALL_LOG_MACROS(LOG_LEVEL, SOURCE, LOG_TYPE)                                                               \
	DUCKDB_LOG_INTERNAL(SOURCE, "default", LOG_LEVEL, "log-a-lot: 'simple'")                                           \
	DUCKDB_LOG_INTERNAL(SOURCE, "default", LOG_LEVEL, "log-a-lot: '%s'", "format")                                     \
	DUCKDB_LOG_INTERNAL(SOURCE, "default", LOG_LEVEL, string("log-a-lot: 'string type'"))                              \
	DUCKDB_LOG_INTERNAL(SOURCE, "custom_type", LOG_LEVEL, "log-a-lot: 'simple with type'")                             \
	DUCKDB_LOG_INTERNAL(SOURCE, "custom_type", LOG_LEVEL, "log-a-lot: '%s'", "format with type")                       \
	DUCKDB_LOG_INTERNAL(SOURCE, "custom_type", LOG_LEVEL, string("log-a-lot: 'string type with type'"))

// Tests all Logger function entrypoints at the specified log level with the specified enabled/disabled loggers
void test_logging(const string &minimum_level, const string &enabled_log_types, const string &disabled_log_types) {
	DuckDB db(nullptr);
	Connection con(db);

	duckdb::vector<Value> default_types = {"default", "default"};
	duckdb::vector<string> log_levels = {"TRACE", "DEBUG", "INFO", "WARNING", "ERROR", "FATAL"};
	auto minimum_level_index = std::find(log_levels.begin(), log_levels.end(), minimum_level) - log_levels.begin();

	REQUIRE_NO_FAIL(con.Query("set enable_logging=true;"));
	REQUIRE_NO_FAIL(con.Query("set logging_level='" + minimum_level + "';"));
	if (!enabled_log_types.empty()) {
		REQUIRE_NO_FAIL(con.Query("set enabled_log_types='" + enabled_log_types + "';"));
		REQUIRE_NO_FAIL(con.Query("set logging_mode='enable_selected';"));
	}
	if (!disabled_log_types.empty()) {
		REQUIRE_NO_FAIL(con.Query("set disabled_log_types='" + disabled_log_types + "';"));
		REQUIRE_NO_FAIL(con.Query("set logging_mode='disable_selected';"));
	}

	bool level_only = (enabled_log_types.empty() && disabled_log_types.empty());
	bool enabled_mode = !enabled_log_types.empty();
	bool disabled_mode = !disabled_log_types.empty();

	// Log all to global logger
	TEST_ALL_LOG_MACROS(LogLevel::LOG_TRACE, *db.instance, DatabaseInstance);
	TEST_ALL_LOG_MACROS(LogLevel::LOG_DEBUG, *db.instance, DatabaseInstance);
	TEST_ALL_LOG_MACROS(LogLevel::LOG_INFO, *db.instance, DatabaseInstance);
	TEST_ALL_LOG_MACROS(LogLevel::LOG_WARNING, *db.instance, DatabaseInstance);
	TEST_ALL_LOG_MACROS(LogLevel::LOG_ERROR, *db.instance, DatabaseInstance);
	TEST_ALL_LOG_MACROS(LogLevel::LOG_FATAL, *db.instance, DatabaseInstance);

	// Log all to client context logger
	TEST_ALL_LOG_MACROS(LogLevel::LOG_TRACE, *con.context, ClientContext);
	TEST_ALL_LOG_MACROS(LogLevel::LOG_DEBUG, *con.context, ClientContext);
	TEST_ALL_LOG_MACROS(LogLevel::LOG_INFO, *con.context, ClientContext);
	TEST_ALL_LOG_MACROS(LogLevel::LOG_WARNING, *con.context, ClientContext);
	TEST_ALL_LOG_MACROS(LogLevel::LOG_ERROR, *con.context, ClientContext);
	TEST_ALL_LOG_MACROS(LogLevel::LOG_FATAL, *con.context, ClientContext);

	// Generate expected log messages
	duckdb::vector<Value> expected_types;
	duckdb::vector<Value> expected_messages;
	duckdb::vector<Value> expected_log_levels;
	idx_t num_runs = 2;
	idx_t num_log_levels = 6;

	for (idx_t i = 0; i < num_runs; i++) {
		for (idx_t j = minimum_level_index; j < num_log_levels; j++) {
			if (level_only ||
			    (enabled_mode && enabled_log_types.find(default_types[i].ToString()) != enabled_log_types.npos) ||
			    (disabled_mode && disabled_log_types.find(default_types[i].ToString()) == enabled_log_types.npos)) {
				expected_messages.push_back("log-a-lot: 'simple'");
				expected_messages.push_back("log-a-lot: 'format'");
				expected_messages.push_back("log-a-lot: 'string type'");
				expected_types.push_back(default_types[i]);
				expected_types.push_back(default_types[i]);
				expected_types.push_back(default_types[i]);
				expected_log_levels.push_back(Value(log_levels[j]));
				expected_log_levels.push_back(Value(log_levels[j]));
				expected_log_levels.push_back(Value(log_levels[j]));
			}

			if (level_only || (enabled_mode && enabled_log_types.find("custom_type") != enabled_log_types.npos) ||
			    (disabled_mode && disabled_log_types.find("custom_type") == enabled_log_types.npos)) {
				expected_messages.push_back("log-a-lot: 'simple with type'");
				expected_messages.push_back("log-a-lot: 'format with type'");
				expected_messages.push_back("log-a-lot: 'string type with type'");
				expected_types.push_back("custom_type");
				expected_types.push_back("custom_type");
				expected_types.push_back("custom_type");
				expected_log_levels.push_back(Value(log_levels[j]));
				expected_log_levels.push_back(Value(log_levels[j]));
				expected_log_levels.push_back(Value(log_levels[j]));
			}
		}
	}

	auto res = con.Query("SELECT type, log_level, message, from duckdb_logs where starts_with(message, 'log-a-lot:')");
	REQUIRE(CHECK_COLUMN(res, 0, expected_types));
	REQUIRE(CHECK_COLUMN(res, 1, expected_log_levels));
	REQUIRE(CHECK_COLUMN(res, 2, expected_messages));
}

// This tests
// - all log levels
// - all combinations of log levels and having either enabled_log_types or disabled_log_types
TEST_CASE("Test logging", "[logging][.]") {
	duckdb::vector<string> log_levels = {"TRACE", "DEBUG", "INFO", "WARNING", "ERROR", "FATAL"};
	for (const auto &level : log_levels) {
		// Test in regular mode without explicitly enabled or disabled loggers
		test_logging(level, "", "");

		// Test various combinations of enabled and disabled loggers
		test_logging(level, "custom_type,default", "");
		test_logging(level, "custom_type", "");
		test_logging(level, "", "default");
		test_logging(level, "", "custom_type,default");
	}
}

namespace {

class MutableLoggerTest : public MutableLogger {
public:
	using MutableLogger::MutableLogger;

	void SetLockedConfig(const LogConfig &new_config) {
		// Model a config update between the reader's atomic checks and lock acquisition.
		lock_guard<mutex> guard(lock);
		config = new_config;
	}
};

} // namespace

TEST_CASE("Mutable logger rechecks configuration under the lock", "[logging]") {
	DuckDB db(nullptr);
	LoggingContext context(LogContextScope::DATABASE);
	LogConfig config;
	config.enabled = true;
	config.mode = LogMode::ENABLE_SELECTED;
	config.level = LogLevel::LOG_INFO;
	config.enabled_log_types.insert(DefaultLogType::NAME);
	MutableLoggerTest logger(config, context, db.instance->GetLogManager());

	SECTION("Logging mode switches to level only") {
		config.mode = LogMode::LEVEL_ONLY;
		config.enabled_log_types.clear();
		logger.SetLockedConfig(config);
		REQUIRE(logger.ShouldLog(FileSystemLogType::NAME, LogLevel::LOG_INFO));
	}
	SECTION("Logging becomes disabled") {
		config.enabled = false;
		logger.SetLockedConfig(config);
		REQUIRE_FALSE(logger.ShouldLog(DefaultLogType::NAME, LogLevel::LOG_INFO));
	}
	SECTION("Minimum log level increases") {
		config.level = LogLevel::LOG_WARNING;
		logger.SetLockedConfig(config);
		REQUIRE_FALSE(logger.ShouldLog(DefaultLogType::NAME, LogLevel::LOG_INFO));
	}
	SECTION("Logging mode switches to the exclusion list") {
		config.mode = LogMode::DISABLE_SELECTED;
		config.enabled_log_types.clear();
		config.disabled_log_types.insert(DefaultLogType::NAME);
		logger.SetLockedConfig(config);
		REQUIRE_FALSE(logger.ShouldLog(DefaultLogType::NAME, LogLevel::LOG_INFO));
		REQUIRE(logger.ShouldLog(FileSystemLogType::NAME, LogLevel::LOG_INFO));
	}
}

struct TestLoggingData : public LocalTableFunctionState {
	explicit TestLoggingData(ExecutionContext &context_p) : context(context_p) {};
	ExecutionContext &context;
};

static duckdb::unique_ptr<LocalTableFunctionState>
TestLoggingInitLocal(ExecutionContext &context, TableFunctionInitInput &input, GlobalTableFunctionState *global_state) {
	return make_uniq<TestLoggingData>(context);
}

static duckdb::unique_ptr<FunctionData> TestLoggingBind(ClientContext &context, TableFunctionBindInput &input,
                                                        duckdb::vector<LogicalType> &return_types,
                                                        duckdb::vector<Identifier> &names) {
	names.emplace_back("value");
	return_types.emplace_back(LogicalType::INTEGER);

	return make_uniq<TableFunctionData>();
}

static void TestLoggingFunction(ClientContext &context, TableFunctionInput &data_p, DataChunk &output) {
	auto &local_state = data_p.local_state->Cast<TestLoggingData>();
	DUCKDB_LOG_INTERNAL(local_state.context, "duckdb.", LogLevel::LOG_INFO, "thread_logger");
}

// This test the thread context logger
TEST_CASE("Test thread context logger", "[logging][.]") {
	DuckDB db(nullptr);
	Connection con(db);

	duckdb::TableFunction tf("test_thread_logger", {}, TestLoggingFunction, TestLoggingBind, nullptr,
	                         TestLoggingInitLocal);
	ExtensionInfo extension_info {};
	ExtensionActiveLoad load_info {*db.instance, extension_info, "log_test_extension", ""};
	ExtensionLoader loader {load_info};
	loader.RegisterFunction(tf);

	REQUIRE_NO_FAIL(con.Query("set enable_logging=true;"));

	// Run our dummy table function to call the thread local logger
	REQUIRE_NO_FAIL(con.Query("FROM test_thread_logger()"));

	auto res = con.Query("SELECT scope, message, from duckdb_logs where starts_with(message, 'thread_logger')");
	REQUIRE(CHECK_COLUMN(res, 0, {"THREAD"}));
	REQUIRE(CHECK_COLUMN(res, 1, {"thread_logger"}));
}

TEST_CASE("Test copying the connection logger while statements replace it", "[logging]") {
	DuckDB db(nullptr);
	Connection con(db);

	atomic<bool> finished {false};
	atomic<idx_t> copies {0};
	std::thread reader([&]() {
		while (!finished) {
			auto logger = con.context->GetContext().GetLoggerPtr();
			logger->ShouldLog("QueryLog", LogLevel::LOG_INFO);
			copies++;
		}
	});

	bool success = true;
	for (idx_t i = 0; i < 5000 || copies < 5000; i++) {
		success = success && !con.Query("SELECT 42")->HasError();
	}
	finished = true;
	reader.join();
	REQUIRE(success);
}

// Testing pluggable log sink
class MyLogSink : public LogSink {
public:
	void WriteLogEntry(timestamp_t timestamp, LogLevel level, const string &log_type, const string &log_message,
	                   const RegisteredLoggingContext &context) override {
		log_store.insert(log_message);
	};
	void WriteLogEntries(DataChunk &chunk, const RegisteredLoggingContext &context) override {};
	void Flush(LoggingTargetTable table) override {};
	void FlushAll() override {};
	bool IsEnabled(LoggingTargetTable table) override {
		return table == LoggingTargetTable::ALL_LOGS;
	}
	const string GetSinkName() override {
		return "MyLogSink";
	}

	unordered_set<string> log_store;
};

TEST_CASE("Test pluggable log sink", "[logging][.]") {
	DuckDB db(nullptr);
	Connection con(db);

	auto my_log_sink = make_shared_ptr<MyLogSink>();

	duckdb::shared_ptr<LogSink> base_ptr = my_log_sink;
	db.instance->GetLogManager().RegisterLogSink("my_log_sink", base_ptr);

	REQUIRE_NO_FAIL(con.Query("call enable_logging(type := 'my_log_sink');"));

	REQUIRE_NO_FAIL(con.Query("select write_log('HELLO, BRO');"));

	REQUIRE(my_log_sink->log_store.find("HELLO, BRO") != my_log_sink->log_store.end());
}

// Counts how often each message was written
class CountingLogSink : public MyLogSink {
public:
	void WriteLogEntry(timestamp_t timestamp, LogLevel level, const string &log_type, const string &log_message,
	                   const RegisteredLoggingContext &context) override {
		MyLogSink::WriteLogEntry(timestamp, level, log_type, log_message, context);
		message_counts[log_message]++;
	}

	unordered_map<string, idx_t> message_counts;
};

TEST_CASE("Test multiple log sinks", "[logging]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto &log_manager = db.instance->GetLogManager();

	auto sink_a = make_shared_ptr<MyLogSink>();
	auto sink_b = make_shared_ptr<MyLogSink>();
	duckdb::shared_ptr<LogSink> sink_a_ptr = sink_a;
	duckdb::shared_ptr<LogSink> sink_b_ptr = sink_b;
	REQUIRE(log_manager.RegisterLogSink("sink_a", sink_a_ptr));
	REQUIRE(log_manager.RegisterLogSink("sink_b", sink_b_ptr));
	REQUIRE(log_manager.GetRegisteredLogSink("sink_a").get() == sink_a.get());
	REQUIRE(!log_manager.GetRegisteredLogSink("sink_c"));

	// enabling a sink does not turn the default log sink on
	log_manager.EnableLogSink(*db.instance, "sink_a");
	REQUIRE(!log_manager.GetConfig().enabled);
	REQUIRE(log_manager.IsLogSinkEnabled("sink_a"));
	// enable_log_sink uses the sink that is registered under this name
	REQUIRE_NO_FAIL(con.Query("call enable_log_sink('sink_b');"));

	REQUIRE_NO_FAIL(con.Query("select write_log('BEFORE DISABLE');"));
	REQUIRE(sink_a->log_store.count("BEFORE DISABLE") == 1);
	REQUIRE(sink_b->log_store.count("BEFORE DISABLE") == 1);

	log_manager.DisableLogSink(*db.instance, "sink_a");
	REQUIRE(!log_manager.IsLogSinkEnabled("sink_a"));
	REQUIRE_NO_FAIL(con.Query("select write_log('AFTER DISABLE');"));
	REQUIRE(sink_a->log_store.count("AFTER DISABLE") == 0);
	REQUIRE(sink_b->log_store.count("AFTER DISABLE") == 1);

	REQUIRE_NO_FAIL(con.Query("call disable_log_sink('sink_b');"));
	REQUIRE_NO_FAIL(con.Query("select write_log('BOTH DISABLED');"));
	REQUIRE(sink_b->log_store.count("BOTH DISABLED") == 0);

	// a disabled sink stays registered and listed, disabling it again changes nothing
	REQUIRE(log_manager.GetRegisteredLogSink("sink_a").get() == sink_a.get());
	REQUIRE_NOTHROW(log_manager.DisableLogSink(*db.instance, "sink_a"));
	auto result = con.Query("select name, active from duckdb_log_sinks() where name like 'sink_%' order by name");
	REQUIRE(CHECK_COLUMN(result, 0, {"sink_a", "sink_b"}));
	REQUIRE(CHECK_COLUMN(result, 1, {Value::BOOLEAN(false), Value::BOOLEAN(false)}));
	REQUIRE_THROWS_WITH(log_manager.DisableLogSink(*db.instance, "sink_c"),
	                    Catch::Matchers::Contains("Log sink 'sink_c' does not exist"));

	// enabling it again resumes it
	log_manager.EnableLogSink(*db.instance, "sink_a");
	REQUIRE_NO_FAIL(con.Query("select write_log('ENABLED AGAIN');"));
	REQUIRE(sink_a->log_store.count("ENABLED AGAIN") == 1);
	REQUIRE(sink_b->log_store.count("ENABLED AGAIN") == 0);
	REQUIRE_THROWS_WITH(log_manager.EnableLogSink(*db.instance, "sink_c"),
	                    Catch::Matchers::Contains("is not yet registered"));
	// the name of a registered sink is reserved for it
	REQUIRE_THROWS_WITH(log_manager.EnableLogSink(*db.instance, "sink_a", "memory"),
	                    Catch::Matchers::Contains("The log sink name 'sink_a' is reserved"));
	// 'default' cannot be registered
	duckdb::shared_ptr<LogSink> default_ptr = make_shared_ptr<MyLogSink>();
	REQUIRE(!log_manager.RegisterLogSink("Default", default_ptr));
}

TEST_CASE("Test a registered log sink is enabled under one name", "[logging]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto &log_manager = db.instance->GetLogManager();

	auto counting_sink = make_shared_ptr<CountingLogSink>();
	duckdb::shared_ptr<LogSink> counting_ptr = counting_sink;
	REQUIRE(log_manager.RegisterLogSink("counting_sink", counting_ptr));

	// a registered sink can be enabled under a name of your own
	REQUIRE_NO_FAIL(con.Query("call enable_log_sink('collector', type='counting_sink');"));
	auto result =
	    con.Query("select name, type, cardinality(config)::INTEGER from duckdb_log_sinks() where name = 'collector'");
	REQUIRE(CHECK_COLUMN(result, 0, {"collector"}));
	REQUIRE(CHECK_COLUMN(result, 1, {"counting_sink"}));
	REQUIRE(CHECK_COLUMN(result, 2, {0}));
	REQUIRE_NO_FAIL(con.Query("select write_log('ONCE');"));
	REQUIRE(counting_sink->message_counts["ONCE"] == 1);

	// it exists once, so it cannot be enabled under a second name, nor its own
	REQUIRE_FAIL(con.Query("call enable_log_sink('collector2', type='counting_sink');"));
	REQUIRE_THROWS_WITH(log_manager.EnableLogSink(*db.instance, "counting_sink"),
	                    Catch::Matchers::Contains("Log sink 'counting_sink' is already in use as 'collector'"));
	REQUIRE_NO_FAIL(con.Query("select write_log('STILL ONCE');"));
	REQUIRE(counting_sink->message_counts["STILL ONCE"] == 1);

	// it moves to the default log sink, and no longer has its name
	REQUIRE_NO_FAIL(con.Query("call enable_logging(type := 'counting_sink');"));
	REQUIRE(!log_manager.IsLogSinkEnabled("collector"));
	REQUIRE_NO_FAIL(con.Query("select write_log('ONCE AS DEFAULT');"));
	REQUIRE(counting_sink->message_counts["ONCE AS DEFAULT"] == 1);
	REQUIRE_THROWS_WITH(log_manager.EnableLogSink(*db.instance, "counting_sink"),
	                    Catch::Matchers::Contains("Log sink 'counting_sink' is already in use as 'default'"));
	REQUIRE_FAIL(con.Query("call disable_log_sink('counting_sink');"));

	// once the default log sink changes, it can be enabled by name again
	REQUIRE_NO_FAIL(con.Query("call enable_logging(type := 'memory');"));
	REQUIRE_NO_FAIL(con.Query("call enable_log_sink('counting_sink');"));
	REQUIRE_NO_FAIL(con.Query("select write_log('ONCE BY NAME');"));
	REQUIRE(counting_sink->message_counts["ONCE BY NAME"] == 1);
}

TEST_CASE("Test log sink registration names", "[logging]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto &log_manager = db.instance->GetLogManager();

	// the built-in names cannot be taken
	duckdb::shared_ptr<LogSink> sink = make_shared_ptr<MyLogSink>();
	REQUIRE(!log_manager.RegisterLogSink("stdout", sink));
	REQUIRE(!log_manager.RegisterLogSink("Memory", sink));

	// a sink registers under its lowercased name, which is what enable_logging and the listing use
	REQUIRE(log_manager.RegisterLogSink("MyCustomStorage", sink));
	REQUIRE(!log_manager.RegisterLogSink("mycustomstorage", sink));
	auto result = con.Query("SELECT name FROM duckdb_log_sink_types() WHERE extension_name IS NULL ORDER BY name");
	REQUIRE(CHECK_COLUMN(result, 0, {"file", "memory", "mycustomstorage", "stdout"}));
	REQUIRE_NO_FAIL(con.Query("CALL enable_logging(type := 'MyCustomStorage')"));
}

// Whether both the global logger and a newly created logger pass a log entry of this type and level
static bool LoggersPass(LogManager &log_manager, const char *log_type, LogLevel log_level) {
	auto logger = log_manager.CreateLogger(LoggingContext(LogContextScope::CONNECTION));
	auto global_passes = log_manager.GlobalLogger().ShouldLog(log_type, log_level);
	REQUIRE(global_passes == logger->ShouldLog(log_type, log_level));
	return global_passes;
}

TEST_CASE("Test the loggers pass the log entries that some log sink accepts", "[logging]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto &log_manager = db.instance->GetLogManager();

	// the default log sink takes the warnings, another sink the file system entries at their trace level
	REQUIRE_NO_FAIL(con.Query("CALL enable_logging(level := 'warning')"));
	REQUIRE_NO_FAIL(con.Query("CALL enable_log_sink('files', type := 'memory', log_types := ['FileSystem'])"));
	REQUIRE(LoggersPass(log_manager, FileSystemLogType::NAME, LogLevel::LOG_TRACE));
	REQUIRE(LoggersPass(log_manager, QueryLogType::NAME, LogLevel::LOG_WARNING));
	REQUIRE(!LoggersPass(log_manager, QueryLogType::NAME, LogLevel::LOG_INFO));
	REQUIRE(!LoggersPass(log_manager, HTTPLogType::NAME, LogLevel::LOG_DEBUG));
	REQUIRE(!LoggersPass(log_manager, DefaultLogType::NAME, LogLevel::LOG_TRACE));

	// only selected log types, at levels of their own
	REQUIRE_NO_FAIL(con.Query("CALL enable_logging(log_types := ['QueryLog'])"));
	REQUIRE(LoggersPass(log_manager, FileSystemLogType::NAME, LogLevel::LOG_TRACE));
	REQUIRE(LoggersPass(log_manager, QueryLogType::NAME, LogLevel::LOG_INFO));
	REQUIRE(!LoggersPass(log_manager, QueryLogType::NAME, LogLevel::LOG_TRACE));
	REQUIRE(!LoggersPass(log_manager, DefaultLogType::NAME, LogLevel::LOG_ERROR));

	// a sink that leaves out a log type, next to one that takes it at a higher level
	REQUIRE_NO_FAIL(con.Query("CALL disable_log_sink('files')"));
	REQUIRE_NO_FAIL(con.Query("CALL enable_logging(level := 'info')"));
	REQUIRE_NO_FAIL(con.Query("SET disabled_log_types = 'QueryLog'"));
	REQUIRE_NO_FAIL(con.Query("SET logging_mode = 'disable_selected'"));
	REQUIRE_NO_FAIL(con.Query("CALL enable_log_sink('query_errors', type := 'memory', log_types := ['QueryLog'], "
	                          "level := 'error')"));
	REQUIRE(LoggersPass(log_manager, DefaultLogType::NAME, LogLevel::LOG_INFO));
	REQUIRE(!LoggersPass(log_manager, DefaultLogType::NAME, LogLevel::LOG_DEBUG));
	REQUIRE(LoggersPass(log_manager, QueryLogType::NAME, LogLevel::LOG_ERROR));
	REQUIRE(!LoggersPass(log_manager, QueryLogType::NAME, LogLevel::LOG_WARNING));

	// a single sink is its own filter
	REQUIRE_NO_FAIL(con.Query("CALL disable_log_sink('query_errors')"));
	REQUIRE(!LoggersPass(log_manager, QueryLogType::NAME, LogLevel::LOG_ERROR));
	REQUIRE(LoggersPass(log_manager, DefaultLogType::NAME, LogLevel::LOG_INFO));
}

TEST_CASE("Test a log sink cannot be registered under the name of a log sink", "[logging]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto &log_manager = db.instance->GetLogManager();

	REQUIRE_NO_FAIL(con.Query("CALL enable_log_sink('audit', type := 'memory')"));
	duckdb::shared_ptr<LogSink> sink = make_shared_ptr<MyLogSink>();
	REQUIRE(!log_manager.RegisterLogSink("Audit", sink));
	// the name still belongs to the memory sink
	REQUIRE_NO_FAIL(con.Query("CALL disable_log_sink('audit')"));
	REQUIRE_NO_FAIL(con.Query("CALL enable_log_sink('audit')"));
	REQUIRE_NO_FAIL(con.Query("CALL enable_log_sink('audit', type := 'memory')"));
}

TEST_CASE("Test two file sinks cannot write to one file by a relative and an absolute path", "[logging]") {
	DuckDB db(nullptr);
	Connection con(db);

	auto &fs = FileSystem::GetFileSystem(*db.instance);
	auto relative_path = TestCreatePath("relative_and_absolute_logs.csv");
	auto absolute_path = relative_path;
	if (!fs.IsPathAbsolute(absolute_path)) {
		absolute_path = fs.JoinPath(FileSystem::GetWorkingDirectory(), relative_path);
	}
	REQUIRE(absolute_path != relative_path);
	REQUIRE_NO_FAIL(
	    con.Query("CALL enable_log_sink('relative', type := 'file', config := {path: '" + relative_path + "'})"));
	auto result =
	    con.Query("CALL enable_log_sink('absolute', type := 'file', config := {path: '" + absolute_path + "'})");
	REQUIRE(result->HasError());
	REQUIRE(StringUtil::Contains(result->GetError(), "Log sink 'relative' already writes to"));
}

TEST_CASE("Test a file sink applies a config whole or not at all", "[logging]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto &log_manager = db.instance->GetLogManager();

	auto a_path = TestCreatePath("whole_config_a.csv");
	auto b_path = TestCreatePath("whole_config_b.csv");
	REQUIRE_NO_FAIL(con.Query("CALL enable_log_sink('a', type := 'file', config := {path: '" + a_path + "'})"));
	auto sink = log_manager.GetLogSink("a");

	// the sink itself refuses the config before it changes anything, also without the LogManager
	case_insensitive_map_t<Value> bad_value {{"path", Value(b_path)}, {"buffer_size", Value::INTEGER(-1)}};
	REQUIRE_THROWS(sink->UpdateConfig(*db.instance, bad_value));
	case_insensitive_map_t<Value> unknown_option {{"path", Value(b_path)}, {"bogus", Value::INTEGER(1)}};
	REQUIRE_THROWS(sink->UpdateConfig(*db.instance, unknown_option));
	case_insensitive_map_t<Value> null_value {{"path", Value(b_path)}, {"normalize", Value(LogicalType::BOOLEAN)}};
	REQUIRE_THROWS(sink->UpdateConfig(*db.instance, null_value));
	auto config = sink->GetConfig();
	REQUIRE(config["path"].ToString() == a_path);
	REQUIRE(config["buffer_size"].GetValue<uint64_t>() == STANDARD_VECTOR_SIZE);

	// a config it can apply changes the sink
	case_insensitive_map_t<Value> good {{"path", Value(b_path)}, {"buffer_size", Value::INTEGER(10)}};
	sink->UpdateConfig(*db.instance, good);
	config = sink->GetConfig();
	REQUIRE(config["path"].ToString() == b_path);
	REQUIRE(config["buffer_size"].GetValue<uint64_t>() == 10);
}

TEST_CASE("Test SetConfig and RestoreConfig verify the files of the log sinks", "[logging]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto &log_manager = db.instance->GetLogManager();

	auto path = TestCreatePath("set_and_restore_config.csv");
	REQUIRE_NO_FAIL(con.Query("CALL enable_logging(type := 'file', config := {path: '" + path + "'})"));
	auto enabled_config = log_manager.GetConfig();

	// SetConfig disables the default log sink, which closes its file, and another sink takes it over
	auto disabled_config = enabled_config;
	disabled_config.enabled = false;
	log_manager.SetConfig(*db.instance, disabled_config);
	REQUIRE(!log_manager.IsLogSinkEnabled("default"));
	auto snapshot = log_manager.GetConfigAndSinks();
	REQUIRE_NO_FAIL(con.Query("CALL enable_log_sink('other', type := 'file', config := {path: '" + path + "'})"));

	// so SetConfig cannot enable the default log sink again
	REQUIRE_THROWS_WITH(log_manager.SetConfig(*db.instance, enabled_config),
	                    Catch::Matchers::Contains("Log sink 'other' already writes to"));
	REQUIRE(!log_manager.IsLogSinkEnabled("default"));

	// restoring the snapshot drops 'other', which is flushed first
	REQUIRE_NO_FAIL(con.Query("SELECT write_log('written by other')"));
	log_manager.RestoreConfig(snapshot);
	REQUIRE(!log_manager.IsLogSinkEnabled("other"));
	auto result = con.Query("SELECT count(*) FROM read_csv('" + path + "') WHERE message = 'written by other'");
	REQUIRE(CHECK_COLUMN(result, 0, {1}));

	// a snapshot with two enabled sinks that write to one file by now is not restored
	REQUIRE_NO_FAIL(con.Query("CALL enable_log_sink('first', type := 'file', config := {path: '" + path + "'})"));
	REQUIRE_NO_FAIL(con.Query("CALL enable_log_sink('second', type := 'memory')"));
	auto both_enabled = log_manager.GetConfigAndSinks();
	both_enabled.named_log_sinks["second"] = both_enabled.named_log_sinks["first"];
	REQUIRE_THROWS_WITH(log_manager.RestoreConfig(both_enabled),
	                    Catch::Matchers::Contains("Cannot restore the log sinks"));
	REQUIRE(log_manager.IsLogSinkEnabled("first"));
}

// A buffering sink as the 2.0.0 API allows it: it applies an option of its own and passes the others on
class EndpointLogSink : public BufferingLogSink {
public:
	explicit EndpointLogSink(DatabaseInstance &db) : BufferingLogSink(db, STANDARD_VECTOR_SIZE, true) {
	}

	string endpoint;

protected:
	void FlushChunk(LoggingTargetTable table, DataChunk &chunk) override {
	}
	void UpdateConfigInternal(DatabaseInstance &db, case_insensitive_map_t<Value> &config) override {
		auto remaining = config;
		auto entry = remaining.find("endpoint");
		if (entry != remaining.end()) {
			endpoint = entry->second.ToString();
			remaining.erase(entry);
		}
		BufferingLogSink::UpdateConfigInternal(db, remaining);
	}
};

TEST_CASE("Test a buffering log sink takes options of its own", "[logging]") {
	DuckDB db(nullptr);
	Connection con(db);

	auto sink = make_shared_ptr<EndpointLogSink>(*db.instance);
	duckdb::shared_ptr<LogSink> sink_ptr = sink;
	REQUIRE(db.instance->GetLogManager().RegisterLogSink("endpoint_sink", sink_ptr));
	REQUIRE_NO_FAIL(
	    con.Query("CALL enable_logging(type := 'endpoint_sink', config := {endpoint: 'first', buffer_size: 10})"));
	REQUIRE(sink->endpoint == "first");
	REQUIRE(sink->GetConfig()["buffer_size"].GetValue<uint64_t>() == 10);
	REQUIRE_NO_FAIL(con.Query("CALL enable_logging(config := {endpoint: 'second'})"));
	REQUIRE(sink->endpoint == "second");
	// the options of the buffering sink are still verified
	REQUIRE_FAIL(con.Query("CALL enable_logging(config := {buffer_size: -1})"));
	REQUIRE(sink->GetConfig()["buffer_size"].GetValue<uint64_t>() == 10);
}

TEST_CASE("Test UpdateDefaultLogSinkConfig verifies the values before it reads them", "[logging]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto &log_manager = db.instance->GetLogManager();

	auto path = TestCreatePath("update_default_config");
	REQUIRE_NO_FAIL(con.Query("CALL enable_logging(type := 'file', config := {path: '" + path + "'})"));
	case_insensitive_map_t<Value> null_normalize {{"normalize", Value(LogicalType::BOOLEAN)}};
	REQUIRE_THROWS_WITH(log_manager.UpdateDefaultLogSinkConfig(*db.instance, null_normalize),
	                    Catch::Matchers::Contains("option 'normalize' cannot be NULL"));
	// a value that converts is applied as it converts
	case_insensitive_map_t<Value> string_normalize {{"normalize", Value("false")}};
	log_manager.UpdateDefaultLogSinkConfig(*db.instance, string_normalize);
	REQUIRE(log_manager.GetDefaultLogSink()->GetConfig()["normalize"] == Value::BOOLEAN(false));
	REQUIRE_NO_FAIL(con.Query("SELECT 42"));
}

#ifndef _WIN32
TEST_CASE("Test two file sinks cannot write to one file through a symlink", "[logging]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto &fs = FileSystem::GetFileSystem(*db.instance);

	// a/link -> ../b/sub, so a/link/.. is b, not a
	auto dir = TestCreatePath("symlinked_logs");
	fs.CreateDirectoriesRecursive(fs.JoinPath(dir, "a"));
	fs.CreateDirectoriesRecursive(fs.JoinPath(fs.JoinPath(dir, "b"), "sub"));
	auto link = fs.JoinPath(fs.JoinPath(dir, "a"), "link");
	unlink(link.c_str());
	REQUIRE(symlink("../b/sub", link.c_str()) == 0);

	REQUIRE_NO_FAIL(con.Query("CALL enable_log_sink('normalized', type := 'file', config := {path: '" + dir + "/b'})"));
	auto result = con.Query("CALL enable_log_sink('flat', type := 'file', config := {path: '" + dir +
	                        "/a/link/../duckdb_log_entries.csv'})");
	REQUIRE(result->HasError());
	REQUIRE(StringUtil::Contains(result->GetError(), "Log sink 'normalized' already writes to"));
}
#endif

static bool ContainsMessage(const unordered_set<string> &messages, const string &needle) {
	for (auto &message : messages) {
		if (StringUtil::Contains(message, needle)) {
			return true;
		}
	}
	return false;
}

TEST_CASE("Test deprecated logging_storage setting and shell_log_storage sink name", "[logging]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto &log_manager = db.instance->GetLogManager();

	// The first sink records the deprecation warnings, the second is registered under the name the shell uses
	auto warning_sink = make_shared_ptr<MyLogSink>();
	auto shell_sink = make_shared_ptr<MyLogSink>();
	duckdb::shared_ptr<LogSink> warning_ptr = warning_sink;
	duckdb::shared_ptr<LogSink> shell_ptr = shell_sink;
	REQUIRE(log_manager.RegisterLogSink("warning_sink", warning_ptr));
	REQUIRE(log_manager.RegisterLogSink("shell_log_sink", shell_ptr));

	REQUIRE_NO_FAIL(con.Query("call enable_logging(type := 'warning_sink');"));
	REQUIRE(!ContainsMessage(warning_sink->log_store, "is deprecated"));

	// the deprecated setting reads and writes the type of the default log sink, and warns
	auto result = con.Query("select current_setting('logging_storage')");
	REQUIRE(CHECK_COLUMN(result, 0, {"warning_sink"}));
	REQUIRE_NO_FAIL(con.Query("set logging_storage='warning_sink';"));
	REQUIRE(ContainsMessage(warning_sink->log_store,
	                        "the logging_storage setting is deprecated: use CALL enable_logging(type := '...')"));

	// the old name of the shell sink resolves to the new one, and warns
	REQUIRE(!ContainsMessage(warning_sink->log_store, "has been renamed"));
	REQUIRE_NO_FAIL(con.Query("set logging_storage='shell_log_storage';"));
	REQUIRE(ContainsMessage(warning_sink->log_store, "'shell_log_storage' has been renamed to 'shell_log_sink'"));
	REQUIRE(log_manager.GetConfig().storage == "shell_log_sink");
	// the deprecated setting shows the name the shell sink had when it was not deprecated
	result = con.Query("select current_setting('logging_storage')");
	REQUIRE(CHECK_COLUMN(result, 0, {"shell_log_storage"}));
	REQUIRE_NO_FAIL(con.Query("select write_log('HELLO, RENAMED SINK');"));
	REQUIRE(shell_sink->log_store.find("HELLO, RENAMED SINK") != shell_sink->log_store.end());

	// same through enable_logging
	REQUIRE_NO_FAIL(con.Query("call enable_logging(type := 'warning_sink');"));
	warning_sink->log_store.clear();
	REQUIRE_NO_FAIL(con.Query("call enable_logging(sink = 'shell_log_storage');"));
	REQUIRE(ContainsMessage(warning_sink->log_store, "'shell_log_storage' has been renamed to 'shell_log_sink'"));
	REQUIRE(log_manager.GetConfig().storage == "shell_log_sink");
}

// A log sink written against the names from before log storages were renamed to log sinks
class OldStyleLogStorage : public LogStorage {
public:
	void WriteLogEntry(timestamp_t timestamp, LogLevel level, const string &log_type, const string &log_message,
	                   const RegisteredLoggingContext &context) override {
		log_store.insert(log_message);
	};
	void WriteLogEntries(DataChunk &chunk, const RegisteredLoggingContext &context) override {};
	void Flush(LoggingTargetTable table) override {};
	void FlushAll() override {};
	bool IsEnabled(LoggingTargetTable table) override {
		return table == LoggingTargetTable::ALL_LOGS;
	}
	const string GetStorageName() override {
		return "OldStyleLogStorage";
	}

	unordered_set<string> log_store;
};

TEST_CASE("Test the deprecated log storage names", "[logging]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto &log_manager = db.instance->GetLogManager();

	auto storage = make_shared_ptr<OldStyleLogStorage>();
	duckdb::shared_ptr<LogStorage> storage_ptr = storage;
	REQUIRE(log_manager.RegisterLogStorage("old_style_storage", storage_ptr));
	log_manager.SetLogStorage(*db.instance, "old_style_storage");
	log_manager.SetEnableLogging(true);
	REQUIRE(log_manager.GetLogStorage().get() == storage.get());
	REQUIRE(storage->GetSinkName() == "OldStyleLogStorage");

	REQUIRE_NO_FAIL(con.Query("select write_log('HELLO, OLD STORAGE');"));
	REQUIRE(storage->log_store.count("HELLO, OLD STORAGE") == 1);

	// the default log sink is a memory log storage again
	log_manager.SetLogStorage(*db.instance, "memory");
	REQUIRE_NO_FAIL(con.Query("select write_log('IN MEMORY');"));
	REQUIRE(log_manager.GetLogStorage()->CanScan(LoggingTargetTable::LOG_ENTRIES));
	REQUIRE_NOTHROW(log_manager.TruncateLogStorage());
	auto result = con.Query("select count(*) from duckdb_logs where message = 'IN MEMORY'");
	REQUIRE(CHECK_COLUMN(result, 0, {0}));
}

struct CorrectLogType : public LogType {
	static constexpr const char *NAME = "CorrectLogType";
	static constexpr LogLevel LEVEL = LogLevel::LOG_INFO;

	// Correctly using the unstructured type constructor for VARCHAR
	CorrectLogType() : LogType(NAME, LEVEL) {
	}

	template <typename... ARGS>
	static string ConstructLogMessage(const string &str, ARGS... params) {
		return StringUtil::Format(str, params...);
	}
};

constexpr LogLevel CorrectLogType::LEVEL;

TEST_CASE("Add LogType with VARCHAR type", "[logging][.]") {
	DuckDB db(nullptr);
	Connection con(db);

	LogManager &log_manager = db.instance->GetLogManager();

	REQUIRE_NOTHROW(log_manager.RegisterLogType(make_uniq<CorrectLogType>()));
}

TEST_CASE("Test a level set through the C++ API stays when the log types change", "[logging]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto &log_manager = db.instance->GetLogManager();

	log_manager.SetLogLevel(LogLevel::LOG_ERROR);
	LogSinkFilterUpdate filter_update;
	filter_update.set_log_types = true;
	filter_update.log_types = {"QueryLog"};
	log_manager.EnableLogSink(*db.instance, "default", string(), case_insensitive_map_t<Value>(), filter_update);
	REQUIRE(log_manager.GetConfig().level == LogLevel::LOG_ERROR);

	// a reset level follows the log types again
	log_manager.ResetLogLevel();
	REQUIRE(log_manager.GetConfig().level == LogLevel::LOG_INFO);
}

// A memory sink as the 2.0.0 API allows it: it applies an option of its own, which the memory sink does not know
class EndpointMemoryLogSink : public InMemoryLogSink {
public:
	explicit EndpointMemoryLogSink(DatabaseInstance &db) : InMemoryLogSink(db) {
	}

	string endpoint;
	string normalize;

protected:
	void UpdateConfigInternal(DatabaseInstance &db, case_insensitive_map_t<Value> &config) override {
		auto remaining = config;
		for (auto option : {"endpoint", "normalize"}) {
			auto entry = remaining.find(option);
			if (entry != remaining.end()) {
				(string(option) == "endpoint" ? endpoint : normalize) = entry->second.ToString();
				remaining.erase(entry);
			}
		}
		InMemoryLogSink::UpdateConfigInternal(db, remaining);
	}
};

TEST_CASE("Test a subclass of a built-in log sink takes options of its own", "[logging]") {
	DuckDB db(nullptr);
	Connection con(db);

	auto sink = make_shared_ptr<EndpointMemoryLogSink>(*db.instance);
	duckdb::shared_ptr<LogSink> sink_ptr = sink;
	REQUIRE(db.instance->GetLogManager().RegisterLogSink("endpoint_memory", sink_ptr));
	// its normalize option is not the one of the file sink, it has another type
	REQUIRE_NO_FAIL(con.Query("CALL enable_log_sink('endpoint_memory', config := {endpoint: 'first', normalize: "
	                          "'by host', buffer_size: 10})"));
	REQUIRE(sink->endpoint == "first");
	REQUIRE(sink->normalize == "by host");
	REQUIRE(sink->GetConfig()["buffer_size"].GetValue<uint64_t>() == 10);
	// the options of the memory sink are still verified, an option nobody takes is still refused
	REQUIRE_FAIL(con.Query("CALL enable_log_sink('endpoint_memory', config := {buffer_size: -1})"));
	REQUIRE_FAIL(con.Query("CALL enable_log_sink('endpoint_memory', config := {unknown: 1})"));
	REQUIRE(sink->GetConfig()["buffer_size"].GetValue<uint64_t>() == 10);
	// as in 2.0.0, the subclass applies its own option before the memory sink refuses the unknown one
	REQUIRE_FAIL(con.Query("CALL enable_log_sink('endpoint_memory', config := {endpoint: 'second', unknown: 1})"));
	REQUIRE(sink->endpoint == "second");
}

TEST_CASE("Test a registered instance of a built-in log sink is named by its name in config errors", "[logging]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto memory = make_shared_ptr<InMemoryLogSink>(*db.instance);
	// the LogManager takes the pointer it registers
	duckdb::shared_ptr<LogSink> sink = memory;
	REQUIRE(db.instance->GetLogManager().RegisterLogSink("MyMem", sink));

	// the name is its type, lowercased
	auto result = con.Query("CALL enable_logging(type := 'mymem', config := {typo: 1})");
	REQUIRE(result->HasError());
	REQUIRE(StringUtil::Contains(result->GetError(), "'mymem'"));
	REQUIRE(!StringUtil::Contains(result->GetError(), "InMemoryLog"));

	// a sink registered again under another name keeps its first one
	duckdb::shared_ptr<LogSink> again = memory;
	REQUIRE(db.instance->GetLogManager().RegisterLogSink("othermem", again));
	result = con.Query("CALL enable_logging(type := 'othermem', config := {typo: 1})");
	REQUIRE(result->HasError());
	REQUIRE(StringUtil::Contains(result->GetError(), "'mymem'"));
}

TEST_CASE("Test the built-in log sinks keep their names from before log storages were renamed", "[logging]") {
	DuckDB db(nullptr);
	auto &log_manager = db.instance->GetLogManager();

	REQUIRE(log_manager.GetLogStorage()->GetStorageName() == "InMemoryLogStorage");
	log_manager.SetLogStorage(*db.instance, "stdout");
	REQUIRE(log_manager.GetLogStorage()->GetStorageName() == "StdOutLogStorage");
	REQUIRE(FileLogSink(*db.instance).GetStorageName() == "FileLogStorage");
}

TEST_CASE("Test a file sink refuses an unknown option before it changes", "[logging]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto &log_manager = db.instance->GetLogManager();

	auto path = TestCreatePath("unknown_option.csv");
	REQUIRE_NO_FAIL(con.Query("CALL enable_logging(type := 'file', config := {path: '" + path + "'})"));
	auto sink = log_manager.GetDefaultLogSink();
	case_insensitive_map_t<Value> config {{"path", Value(TestCreatePath("other_path.csv"))}, {"unknown", Value(1)}};
	REQUIRE_THROWS_WITH(sink->UpdateConfig(*db.instance, config), Catch::Matchers::Contains("unknown"));
	REQUIRE(sink->GetConfig()["path"] == Value(path));
}

// A remote file system that keeps nothing, and counts the files that are open
class OpenFileCountingFileSystem : public BaseFileSystem {
public:
	struct Handle : FileHandle {
		Handle(OpenFileCountingFileSystem &fs, const string &path, FileOpenFlags flags)
		    : FileHandle(fs, path, flags), counting_fs(fs) {
			counting_fs.open_files++;
		}
		~Handle() override {
			counting_fs.open_files--;
		}
		void Close() override {
		}
		OpenFileCountingFileSystem &counting_fs;
		idx_t size = 0;
	};

	string GetName() const override {
		return "OpenFileCountingFileSystem";
	}
	bool CanHandleFile(const string &path) override {
		return StringUtil::StartsWith(path, "s3://log-sink-handles");
	}
	bool IsManuallySet() override {
		return true;
	}
	string PathSeparator(const string &) override {
		return "/";
	}
	unique_ptr<FileHandle> OpenFile(Context &, const string &path, FileOpenFlags flags) override {
		if (!fail_open_suffix.empty() && StringUtil::EndsWith(path, fail_open_suffix)) {
			throw IOException("Cannot open file \"%s\"", path);
		}
		return make_uniq<Handle>(*this, path, flags);
	}
	int64_t Write(FileHandle &handle, void *, int64_t nr_bytes) override {
		handle.Cast<Handle>().size += NumericCast<idx_t>(nr_bytes);
		return nr_bytes;
	}
	int64_t GetFileSize(FileHandle &handle) override {
		return NumericCast<int64_t>(handle.Cast<Handle>().size);
	}
	void FileSync(FileHandle &) override {
	}
	bool FileExists(Context &, const string &) override {
		return false;
	}
	optional<FileMetadata> GetStatsIfExists(Context &, const OpenFileInfo &) override {
		return nullopt;
	}
	bool IsPipe(Context &, const string &) override {
		return false;
	}
	bool DirectoryExists(Context &, const string &) override {
		return true;
	}
	bool CreateDirectoryExtended(Context &, const string &, const CreateDirectoryOptions &) override {
		return false;
	}
	bool ListFiles(Context &, const string &, const std::function<void(const string &, bool)> &) override {
		return true;
	}

	atomic<idx_t> open_files {0};
	//! Opening a file whose path ends with this fails
	string fail_open_suffix;
};

TEST_CASE("Test a replaced default log sink lets go of its files", "[logging]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto &log_manager = db.instance->GetLogManager();
	auto counting_fs = make_uniq<OpenFileCountingFileSystem>();
	auto &counting = *counting_fs;
	VirtualFileSystem::Get(*con.context).RegisterSubSystem(std::move(counting_fs));

	REQUIRE_NO_FAIL(
	    con.Query("CALL enable_logging(type := 'file', config := {path: 's3://log-sink-handles/replaced.csv'})"));
	REQUIRE_NO_FAIL(con.Query("SELECT write_log('by the default log sink')"));
	log_manager.Flush();
	REQUIRE(counting.open_files == 1);
	// a caller keeps the sink that is replaced, its file is closed all the same
	auto replaced = log_manager.GetDefaultLogSink();
	log_manager.SetDefaultLogSink(*db.instance, "memory");
	REQUIRE(counting.open_files == 0);
}

TEST_CASE("Test reading a disabled file sink leaves its files closed", "[logging]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto &log_manager = db.instance->GetLogManager();
	auto counting_fs = make_uniq<OpenFileCountingFileSystem>();
	auto &counting = *counting_fs;
	VirtualFileSystem::Get(*con.context).RegisterSubSystem(std::move(counting_fs));

	REQUIRE_NO_FAIL(
	    con.Query("CALL enable_logging(type := 'file', config := {path: 's3://log-sink-handles/disabled.csv'})"));
	REQUIRE_NO_FAIL(con.Query("SELECT write_log('before')"));
	log_manager.Flush();
	REQUIRE(counting.open_files == 1);
	REQUIRE_NO_FAIL(con.Query("CALL disable_logging()"));
	REQUIRE(counting.open_files == 0);
	// this file system reports no file: the read creates none, and finds no log entries
	auto result = con.Query("SELECT count(*) FROM duckdb_logs(denormalized_table := true)");
	REQUIRE(CHECK_COLUMN(result, 0, {0}));
	REQUIRE(counting.open_files == 0);
}

TEST_CASE("Test a read that fails to open a file of a file sink leaves its files closed", "[logging]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto counting_fs = make_uniq<OpenFileCountingFileSystem>();
	auto &counting = *counting_fs;
	VirtualFileSystem::Get(*con.context).RegisterSubSystem(std::move(counting_fs));

	// the entries and their contexts stay buffered, the files are not opened
	REQUIRE_NO_FAIL(con.Query("CALL enable_log_sink('normalized', type := 'file', config := {path: "
	                          "'s3://log-sink-handles/failing', buffer_size: 100, only_flush_on_full_buffer: true})"));
	REQUIRE_NO_FAIL(con.Query("SELECT write_log('before', scope := 'database')"));
	REQUIRE(counting.open_files == 0);
	// the read opens the entries file, then fails to open the contexts file
	counting.fail_open_suffix = "duckdb_log_contexts.csv";
	REQUIRE_FAIL(con.Query("SELECT count(*) FROM duckdb_logs('normalized')"));
	REQUIRE(counting.open_files == 0);
}

TEST_CASE("Test a read of a disabled file sink creates no file", "[logging]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto &log_manager = db.instance->GetLogManager();
	auto counting_fs = make_uniq<OpenFileCountingFileSystem>();
	auto &counting = *counting_fs;
	VirtualFileSystem::Get(*con.context).RegisterSubSystem(std::move(counting_fs));

	REQUIRE_NO_FAIL(con.Query(
	    "CALL enable_log_sink('normalized', type := 'file', config := {path: 's3://log-sink-handles/read_one'})"));
	REQUIRE_NO_FAIL(con.Query("SELECT write_log('before', scope := 'database')"));
	log_manager.Flush();
	REQUIRE_NO_FAIL(con.Query("CALL disable_log_sink('normalized')"));
	// this file system reports no file, which another sink may own by now: the read opens none, and finds no rows
	counting.fail_open_suffix = ".csv";
	auto result = con.Query("SELECT count(*) FROM duckdb_log_contexts('normalized')");
	REQUIRE(CHECK_COLUMN(result, 0, {0}));
	result = con.Query("SELECT count(*) FROM duckdb_logs('normalized')");
	REQUIRE(CHECK_COLUMN(result, 0, {0}));
	REQUIRE(counting.open_files == 0);
}

TEST_CASE("Test a file sink registered under a name of its own is handled as a file sink", "[logging]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto &log_manager = db.instance->GetLogManager();
	auto counting_fs = make_uniq<OpenFileCountingFileSystem>();
	auto &counting = *counting_fs;
	VirtualFileSystem::Get(*con.context).RegisterSubSystem(std::move(counting_fs));

	duckdb::shared_ptr<LogSink> sink = make_shared_ptr<FileLogSink>(*db.instance);
	REQUIRE(log_manager.RegisterLogSink("audit_backend", sink));
	REQUIRE_NO_FAIL(
	    con.Query("CALL enable_log_sink('audit_backend', config := {path: 's3://log-sink-handles/audit'})"));
	REQUIRE_NO_FAIL(con.Query("SELECT write_log('audited')"));
	log_manager.Flush();
	REQUIRE(counting.open_files == 2);

	// another sink cannot write to its files
	auto result = con.Query("CALL enable_log_sink('flat', type := 'file', config := {path: "
	                        "'s3://log-sink-handles/audit/duckdb_log_entries.csv'})");
	REQUIRE(result->HasError());
	REQUIRE(StringUtil::Contains(result->GetError(), "Log sink 'audit_backend' already writes to"));

	// and it closes them once it is disabled
	REQUIRE_NO_FAIL(con.Query("CALL disable_log_sink('audit_backend')"));
	REQUIRE(counting.open_files == 0);
}

TEST_CASE("Test a registered file sink lets go of its files when it moves to a disabled default log sink",
          "[logging]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto &log_manager = db.instance->GetLogManager();
	auto counting_fs = make_uniq<OpenFileCountingFileSystem>();
	auto &counting = *counting_fs;
	VirtualFileSystem::Get(*con.context).RegisterSubSystem(std::move(counting_fs));

	auto sink = make_shared_ptr<FileLogSink>(*db.instance);
	// the LogManager takes the pointer it registers
	duckdb::shared_ptr<LogSink> registered = sink;
	REQUIRE(log_manager.RegisterLogSink("audit_backend", registered));
	REQUIRE_NO_FAIL(
	    con.Query("CALL enable_log_sink('audit_backend', config := {path: 's3://log-sink-handles/moved.csv'})"));
	REQUIRE_NO_FAIL(con.Query("SELECT write_log('before', scope := 'database')"));
	log_manager.Flush();
	REQUIRE(counting.open_files == 1);

	// the default log sink is disabled, the sink no longer receives log entries
	log_manager.SetDefaultLogSink(*db.instance, "audit_backend");
	REQUIRE(log_manager.GetDefaultLogSink().get() == sink.get());
	REQUIRE(counting.open_files == 0);
	// so another sink can take its file, and the default log sink is not enabled while it does
	REQUIRE_NO_FAIL(con.Query(
	    "CALL enable_log_sink('second', type := 'file', config := {path: 's3://log-sink-handles/moved.csv'})"));
	REQUIRE_THROWS_WITH(log_manager.SetEnableLogging(true),
	                    Catch::Matchers::Contains("Log sink 'second' already writes to"));
}

TEST_CASE("Test SetConfig does not enable a file sink without a path", "[logging]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto &log_manager = db.instance->GetLogManager();

	auto config = log_manager.GetConfig();
	config.storage = "file";
	config.enabled = true;
	REQUIRE_THROWS_WITH(log_manager.SetConfig(*db.instance, config),
	                    Catch::Matchers::Contains("The 'file' log sink requires a path"));
	REQUIRE(!log_manager.IsLogSinkEnabled("default"));
	REQUIRE_NO_FAIL(con.Query("SELECT 1"));

	// as in 2.0.0, a disabled one gets its path after
	config.enabled = false;
	log_manager.SetConfig(*db.instance, config);
	REQUIRE(log_manager.GetConfig().storage == "file");
	config.enabled = true;
	REQUIRE_THROWS_WITH(log_manager.SetConfig(*db.instance, config),
	                    Catch::Matchers::Contains("The 'file' log sink requires a path"));
	case_insensitive_map_t<Value> options {{"path", Value(TestCreatePath("set_config_path.csv"))}};
	log_manager.UpdateLogStorageConfig(*db.instance, options);
	log_manager.SetConfig(*db.instance, config);
	REQUIRE(log_manager.IsLogSinkEnabled("default"));
	REQUIRE_NO_FAIL(con.Query("SELECT 1"));
}

TEST_CASE("Test a registered file sink needs a path and keeps its files when the default log sink takes it",
          "[logging]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto &log_manager = db.instance->GetLogManager();
	auto sink = make_shared_ptr<FileLogSink>(*db.instance);
	// the LogManager takes the pointer it registers
	duckdb::shared_ptr<LogSink> registered = sink;
	REQUIRE(log_manager.RegisterLogSink("audit_backend", registered));

	// without a path it is not enabled, under its name or as the default log sink
	auto result = con.Query("CALL enable_log_sink('audit_backend')");
	REQUIRE(result->HasError());
	REQUIRE(StringUtil::Contains(result->GetError(), "The 'audit_backend' log sink requires a path"));
	result = con.Query("CALL enable_logging(type := 'audit_backend')");
	REQUIRE(result->HasError());
	REQUIRE(
	    StringUtil::Contains(result->GetError(), "Cannot enable the 'audit_backend' log sink without a valid path"));
	REQUIRE_NO_FAIL(con.Query("CALL enable_logging(type := 'memory')"));
	REQUIRE_THROWS_WITH(log_manager.SetDefaultLogSink(*db.instance, "audit_backend"),
	                    Catch::Matchers::Contains("The 'audit_backend' log sink requires a path"));
	REQUIRE_NO_FAIL(con.Query("SELECT 1"));
	REQUIRE(log_manager.GetDefaultLogSink().get() != sink.get());

	// as in 2.0.0, a disabled default log sink takes it, and gets its path before it is enabled
	auto path = TestCreatePath("registered_file_sink_shared.csv");
	REQUIRE_NO_FAIL(con.Query("CALL disable_logging()"));
	log_manager.SetLogStorage(*db.instance, "audit_backend");
	REQUIRE(log_manager.GetDefaultLogSink().get() == sink.get());
	REQUIRE_THROWS_WITH(log_manager.SetEnableLogging(true),
	                    Catch::Matchers::Contains("The 'audit_backend' log sink requires a path"));
	case_insensitive_map_t<Value> options {{"path", Value(path)}};
	log_manager.UpdateLogStorageConfig(*db.instance, options);
	log_manager.SetEnableLogging(true);
	REQUIRE(log_manager.IsLogSinkEnabled("default"));

	// with a path, the default log sink does not take it while another sink writes to its file
	REQUIRE_NO_FAIL(con.Query("CALL enable_logging(type := 'memory')"));
	REQUIRE_NO_FAIL(con.Query("CALL enable_log_sink('audit_backend', config := {path: '" + path + "'})"));
	REQUIRE_NO_FAIL(con.Query("CALL disable_log_sink('audit_backend')"));
	REQUIRE_NO_FAIL(con.Query("CALL enable_log_sink('other', type := 'file', config := {path: '" + path + "'})"));
	REQUIRE_THROWS_WITH(log_manager.SetDefaultLogSink(*db.instance, "audit_backend"),
	                    Catch::Matchers::Contains("Log sink 'other' already writes to"));
	REQUIRE_THROWS_WITH(log_manager.SetLogStorage(*db.instance, "audit_backend"),
	                    Catch::Matchers::Contains("Log sink 'other' already writes to"));
	auto config = log_manager.GetConfig();
	config.storage = "audit_backend";
	REQUIRE_THROWS_WITH(log_manager.SetConfig(*db.instance, config),
	                    Catch::Matchers::Contains("Log sink 'other' already writes to"));
	REQUIRE(log_manager.GetDefaultLogSink().get() != sink.get());
	REQUIRE(log_manager.IsLogSinkEnabled("other"));

	// an enabled sink moves from its name to the default log sink with its files
	REQUIRE_NO_FAIL(con.Query("CALL disable_log_sink('other')"));
	REQUIRE_NO_FAIL(con.Query("CALL enable_log_sink('audit_backend')"));
	REQUIRE_NO_FAIL(con.Query("CALL enable_logging(type := 'audit_backend')"));
	REQUIRE(log_manager.GetDefaultLogSink().get() == sink.get());
	log_manager.SetDefaultLogSink(*db.instance, "memory");
	REQUIRE_NO_FAIL(con.Query("CALL enable_log_sink('audit_backend')"));
	log_manager.SetDefaultLogSink(*db.instance, "audit_backend");
	REQUIRE(log_manager.GetDefaultLogSink().get() == sink.get());
}

TEST_CASE("Test checking the path of a file sink leaves no files or directories behind", "[logging]") {
	DuckDB db(nullptr);
	auto &fs = FileSystem::GetFileSystem(*db.instance);
	auto dir = TestCreatePath("checked_only");
	if (fs.DirectoryExists(dir)) {
		fs.RemoveDirectory(dir);
	}
	auto path = fs.JoinPath(fs.JoinPath(dir, "deeper"), "checked.csv");
	case_insensitive_map_t<Value> config {{"path", Value(path)}};
	db.instance->GetLogManager().VerifyEnableLogSink(*db.instance, "checked", "file", config);
	REQUIRE(!fs.DirectoryExists(dir));
}

#ifndef _WIN32
TEST_CASE("Test a file sink writes through a dangling symlink and keeps it", "[logging]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto &fs = FileSystem::GetFileSystem(*db.instance);

	auto dir = TestCreatePath("dangling_link_logs");
	fs.CreateDirectoriesRecursive(dir);
	auto target = fs.JoinPath(dir, "target.csv");
	auto link = fs.JoinPath(dir, "link.csv");
	unlink(link.c_str());
	unlink(target.c_str());
	REQUIRE(symlink("target.csv", link.c_str()) == 0);

	REQUIRE_NO_FAIL(con.Query("CALL enable_log_sink('linked', type := 'file', config := {path: '" + link + "'})"));
	REQUIRE_NO_FAIL(con.Query("SELECT write_log('through the link')"));
	REQUIRE_NO_FAIL(con.Query("CALL disable_log_sink('linked')"));
	// as in 2.0.0, the link stays and the log entries are in its target
	struct stat link_stat;
	REQUIRE(lstat(link.c_str(), &link_stat) == 0);
	REQUIRE(S_ISLNK(link_stat.st_mode));
	auto result = con.Query("SELECT count(*) FROM read_csv('" + target + "') WHERE message = 'through the link'");
	REQUIRE(CHECK_COLUMN(result, 0, {1}));

	// checking the path creates the target of the link and removes it again, the link stays
	auto unused = fs.JoinPath(dir, "unused.csv");
	auto unused_target = fs.JoinPath(dir, "unused_target.csv");
	unlink(unused.c_str());
	unlink(unused_target.c_str());
	REQUIRE(symlink("unused_target.csv", unused.c_str()) == 0);
	db.instance->GetLogManager().VerifyEnableLogSink(*db.instance, "unused", "file", {{"path", Value(unused)}});
	REQUIRE(!fs.FileExists(unused_target));
	REQUIRE(lstat(unused.c_str(), &link_stat) == 0);
	REQUIRE(S_ISLNK(link_stat.st_mode));

	// a link into a directory that does not exist cannot be written through
	auto broken = fs.JoinPath(dir, "broken.csv");
	unlink(broken.c_str());
	REQUIRE(symlink("missing/target.csv", broken.c_str()) == 0);
	result = con.Query("CALL enable_log_sink('broken', type := 'file', config := {path: '" + broken + "'})");
	REQUIRE(StringUtil::Contains(result->GetError(), "Log sink 'broken' cannot write to"));
	REQUIRE_NO_FAIL(con.Query("SELECT 1"));
}

TEST_CASE("Test a file sink cannot write to a socket", "[logging]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto &fs = FileSystem::GetFileSystem(*db.instance);

	// the path of a socket is short, the test directory may be too long for one
	char dir_template[] = "/tmp/duckdb_log_socket_XXXXXX";
	REQUIRE(mkdtemp(dir_template) != nullptr);
	string dir = dir_template;
	auto path = fs.JoinPath(dir, "s.csv");
	struct sockaddr_un address;
	memset(&address, 0, sizeof(address));
	address.sun_family = AF_UNIX;
	REQUIRE(path.size() < sizeof(address.sun_path));
	strncpy(address.sun_path, path.c_str(), sizeof(address.sun_path) - 1);
	auto socket_fd = socket(AF_UNIX, SOCK_STREAM, 0);
	REQUIRE(socket_fd >= 0);
	REQUIRE(bind(socket_fd, reinterpret_cast<struct sockaddr *>(&address), sizeof(address)) == 0);

	auto result = con.Query("CALL enable_log_sink('socket', type := 'file', config := {path: '" + path + "'})");
	REQUIRE(StringUtil::Contains(result->GetError(), "Log sink 'socket' cannot write to"));
	REQUIRE_NO_FAIL(con.Query("SELECT 1"));
	close(socket_fd);
	unlink(path.c_str());
	rmdir(dir.c_str());
}

TEST_CASE("Test two file sinks cannot write to one file through hard links", "[logging]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto &fs = FileSystem::GetFileSystem(*db.instance);

	auto dir = TestCreatePath("hard_linked_logs");
	fs.CreateDirectoriesRecursive(dir);
	auto first = fs.JoinPath(dir, "first.csv");
	auto second = fs.JoinPath(dir, "second.csv");
	unlink(second.c_str());
	REQUIRE_NO_FAIL(con.Query("CALL enable_log_sink('first', type := 'file', config := {path: '" + first + "'})"));
	REQUIRE_NO_FAIL(con.Query("SELECT write_log('by first')"));
	db.instance->GetLogManager().Flush();
	REQUIRE(link(first.c_str(), second.c_str()) == 0);

	auto result = con.Query("CALL enable_log_sink('second', type := 'file', config := {path: '" + second + "'})");
	REQUIRE(StringUtil::Contains(result->GetError(), "Log sink 'first' already writes to"));
	// once the first is disabled, the second takes the file
	REQUIRE_NO_FAIL(con.Query("CALL disable_log_sink('first')"));
	REQUIRE_NO_FAIL(con.Query("CALL enable_log_sink('second', type := 'file', config := {path: '" + second + "'})"));
	REQUIRE_NO_FAIL(con.Query("CALL disable_log_sink('second')"));
}

TEST_CASE("Test a normalized file sink cannot write its tables to one file through a link", "[logging]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto &fs = FileSystem::GetFileSystem(*db.instance);

	auto dir = TestCreatePath("linked_tables");
	fs.CreateDirectoriesRecursive(dir);
	auto entries = fs.JoinPath(dir, "duckdb_log_entries.csv");
	auto contexts = fs.JoinPath(dir, "duckdb_log_contexts.csv");
	unlink(contexts.c_str());
	fs.OpenFile(entries, FileFlags::FILE_FLAGS_WRITE | FileFlags::FILE_FLAGS_FILE_CREATE)->Close();
	REQUIRE(symlink("duckdb_log_entries.csv", contexts.c_str()) == 0);

	auto result = con.Query("CALL enable_log_sink('linked', type := 'file', config := {path: '" + dir + "'})");
	REQUIRE(StringUtil::Contains(result->GetError(), "Log sink 'linked' would write two of its tables to"));
	// a hard link as well
	unlink(contexts.c_str());
	REQUIRE(link(entries.c_str(), contexts.c_str()) == 0);
	result = con.Query("CALL enable_log_sink('linked', type := 'file', config := {path: '" + dir + "'})");
	REQUIRE(StringUtil::Contains(result->GetError(), "Log sink 'linked' would write two of its tables to"));
}
#endif

TEST_CASE("Test a file sink writes its contexts again when its contexts file changed while it was paused",
          "[logging]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto &fs = FileSystem::GetFileSystem(*db.instance);

	auto dir = TestCreatePath("changed_contexts");
	REQUIRE_NO_FAIL(con.Query("CALL enable_log_sink('paused', type := 'file', config := {path: '" + dir + "'})"));
	REQUIRE_NO_FAIL(con.Query("SELECT write_log('before', scope := 'database')"));
	REQUIRE_NO_FAIL(con.Query("CALL disable_log_sink('paused')"));
	fs.RemoveFile(fs.JoinPath(dir, "duckdb_log_contexts.csv"));

	REQUIRE_NO_FAIL(con.Query("CALL enable_log_sink('paused')"));
	REQUIRE_NO_FAIL(con.Query("SELECT write_log('after', scope := 'database')"));
	// an enabled file sink holds its files open, on Windows they can only be read once it is disabled
	REQUIRE_NO_FAIL(con.Query("CALL disable_log_sink('paused')"));
	auto result =
	    con.Query("SELECT count(*) FROM duckdb_logs('paused', denormalized_table := true) WHERE message = 'after'");
	REQUIRE(CHECK_COLUMN(result, 0, {1}));
}

TEST_CASE("Test a file sink reads each log entry once when it wrote its contexts again", "[logging]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto &fs = FileSystem::GetFileSystem(*db.instance);

	auto dir = TestCreatePath("rewritten_contexts");
	REQUIRE_NO_FAIL(con.Query("CALL enable_log_sink('paused', type := 'file', config := {path: '" + dir + "'})"));
	REQUIRE_NO_FAIL(con.Query("SELECT write_log('before', scope := 'database')"));
	REQUIRE_NO_FAIL(con.Query("CALL disable_log_sink('paused')"));
	// a copy of the contexts file replaces it: the contexts stay, but the sink cannot tell
	auto contexts_path = fs.JoinPath(dir, "duckdb_log_contexts.csv");
	auto copy_path = fs.JoinPath(dir, "duckdb_log_contexts_copy.csv");
	{
		auto source = fs.OpenFile(contexts_path, FileFlags::FILE_FLAGS_READ);
		auto size = source->GetFileSize();
		auto buffer = make_unsafe_uniq_array<char>(size);
		source->Read(buffer.get(), size, 0);
		auto target = fs.OpenFile(copy_path, FileFlags::FILE_FLAGS_WRITE | FileFlags::FILE_FLAGS_FILE_CREATE_NEW);
		target->Write(buffer.get(), size);
		target->Sync();
	}
	fs.MoveFile(copy_path, contexts_path);

	REQUIRE_NO_FAIL(con.Query("CALL enable_log_sink('paused')"));
	REQUIRE_NO_FAIL(con.Query("SELECT write_log('after', scope := 'database')"));
	REQUIRE_NO_FAIL(con.Query("CALL disable_log_sink('paused')"));
	auto result =
	    con.Query("SELECT count(*) FROM duckdb_logs('paused', denormalized_table := true) WHERE message = 'before'");
	REQUIRE(CHECK_COLUMN(result, 0, {1}));
	result = con.Query("SELECT count(*) = count(DISTINCT context_id) FROM duckdb_log_contexts('paused')");
	REQUIRE(CHECK_COLUMN(result, 0, {true}));
}

#ifndef _WIN32
TEST_CASE("Test a file sink compares the files it has open as they were opened", "[logging]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto &fs = FileSystem::GetFileSystem(*db.instance);

	// alias -> a, then alias -> b while the sink writes to a
	auto dir = TestCreatePath("retargeted_logs");
	auto a = fs.JoinPath(dir, "a");
	auto b = fs.JoinPath(dir, "b");
	fs.CreateDirectoriesRecursive(a);
	fs.CreateDirectoriesRecursive(b);
	auto alias = fs.JoinPath(dir, "alias");
	unlink(alias.c_str());
	REQUIRE(symlink("a", alias.c_str()) == 0);
	REQUIRE_NO_FAIL(con.Query("CALL enable_log_sink('audit', type := 'file', config := {path: '" + alias + "'})"));
	REQUIRE_NO_FAIL(con.Query("SELECT write_log('to a')"));
	unlink(alias.c_str());
	REQUIRE(symlink("b", alias.c_str()) == 0);

	// the sink still writes to a, which another sink cannot take
	auto result =
	    con.Query("CALL enable_log_sink('flat', type := 'file', config := {path: '" + a + "/duckdb_log_entries.csv'})");
	REQUIRE(result->HasError());
	REQUIRE(StringUtil::Contains(result->GetError(), "Log sink 'audit' already writes to"));

	// b is another file, the sink moves to it
	REQUIRE_NO_FAIL(con.Query("CALL enable_log_sink('audit', config := {path: '" + b + "'})"));
	REQUIRE_NO_FAIL(con.Query("SELECT write_log('to b')"));
	result = con.Query("SELECT message FROM duckdb_logs('audit') WHERE message IN ('to a', 'to b')");
	REQUIRE(CHECK_COLUMN(result, 0, {"to b"}));
	result = con.Query("SELECT count(*) FROM read_csv('" + a + "/duckdb_log_entries.csv') WHERE message = 'to a'");
	REQUIRE(CHECK_COLUMN(result, 0, {1}));
}

TEST_CASE("Test a file sink that opens its files again for a delimiter checks the files its path names", "[logging]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto &fs = FileSystem::GetFileSystem(*db.instance);

	// alias -> a, then alias -> b while the sink writes to a
	auto dir = TestCreatePath("retargeted_delim_logs");
	auto a = fs.JoinPath(dir, "a");
	auto b = fs.JoinPath(dir, "b");
	fs.CreateDirectoriesRecursive(a);
	fs.CreateDirectoriesRecursive(b);
	auto alias = fs.JoinPath(dir, "alias");
	unlink(alias.c_str());
	REQUIRE(symlink("a", alias.c_str()) == 0);
	REQUIRE_NO_FAIL(con.Query("CALL enable_log_sink('audit', type := 'file', config := {path: '" + alias + "'})"));
	REQUIRE_NO_FAIL(con.Query("SELECT write_log('to a')"));
	unlink(alias.c_str());
	REQUIRE(symlink("b", alias.c_str()) == 0);
	REQUIRE_NO_FAIL(con.Query("CALL enable_log_sink('flat', type := 'file', config := {path: '" + b +
	                          "/duckdb_log_entries.csv'})"));

	// the delimiter opens the files again, which are the files in b by then
	auto result = con.Query("CALL enable_log_sink('audit', config := {delim: ','})");
	REQUIRE(result->HasError());
	REQUIRE(StringUtil::Contains(result->GetError(), "Log sink 'flat' already writes to"));
}
#endif

TEST_CASE("Test RestoreConfig verifies that an enabled file sink can write its files", "[logging]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto &log_manager = db.instance->GetLogManager();
	auto &fs = FileSystem::GetFileSystem(*db.instance);
	REQUIRE_NO_FAIL(con.Query("CALL enable_logging(type := 'file', config := {path: '" +
	                          TestCreatePath("restore_good.csv") + "'})"));
	auto saved = log_manager.GetConfigAndSinks();
	log_manager.SetEnableLogging(false);

	// the snapshot shares the sink, which takes a path under a regular file while it is disabled
	auto not_a_directory = TestCreatePath("restore_not_a_directory");
	REQUIRE_NO_FAIL(con.Query("COPY (SELECT 1 AS i) TO '" + not_a_directory + "' (FORMAT csv)"));
	case_insensitive_map_t<Value> options {{"path", Value(fs.JoinPath(not_a_directory, "logs.csv"))}};
	log_manager.UpdateLogStorageConfig(*db.instance, options);
	REQUIRE_THROWS_WITH(log_manager.SetEnableLogging(true), Catch::Matchers::Contains("cannot write to"));
	REQUIRE_THROWS_WITH(log_manager.RestoreConfig(saved), Catch::Matchers::Contains("cannot write to"));
	REQUIRE(!log_manager.IsLogSinkEnabled("default"));
	REQUIRE_NO_FAIL(con.Query("SELECT 1"));
}

TEST_CASE("Test SetEnableStructuredLoggers without log types selects none as in 2.0.0", "[logging]") {
	DuckDB db(nullptr);
	auto &log_manager = db.instance->GetLogManager();
	vector<string> no_log_types;
	log_manager.SetEnableStructuredLoggers(no_log_types);
	REQUIRE(log_manager.IsLogSinkEnabled("default"));
	REQUIRE(!log_manager.GlobalLogger().ShouldLog("QueryLog", LogLevel::LOG_INFO));
	REQUIRE(!log_manager.GlobalLogger().ShouldLog("QueryLog", LogLevel::LOG_FATAL));

	vector<string> query_log {"QueryLog"};
	log_manager.SetEnableStructuredLoggers(query_log);
	REQUIRE(log_manager.GlobalLogger().ShouldLog("QueryLog", LogLevel::LOG_INFO));
	REQUIRE(!log_manager.GlobalLogger().ShouldLog("FileSystem", LogLevel::LOG_FATAL));
}

//! Serves the paths under non_exclusive_fs as if every csv file existed, and ignores FILE_FLAGS_EXCLUSIVE_CREATE
class NonExclusiveFileSystem : public BaseFileSystem {
public:
	struct Handle : FileHandle {
		Handle(NonExclusiveFileSystem &fs, const string &path, FileOpenFlags flags) : FileHandle(fs, path, flags) {
		}
		void Close() override {
		}
	};

	string GetName() const override {
		return "NonExclusiveFileSystem";
	}
	bool CanHandleFile(const string &path) override {
		return StringUtil::Contains(path, "non_exclusive_fs");
	}
	bool IsManuallySet() override {
		return true;
	}
	bool FileExists(Context &, const string &path) override {
		return StringUtil::EndsWith(path, ".csv");
	}
	bool DirectoryExists(Context &, const string &path) override {
		return !StringUtil::EndsWith(path, ".csv");
	}
	unique_ptr<FileHandle> OpenFile(Context &, const string &path, FileOpenFlags flags) override {
		if (fail_open) {
			throw IOException("Cannot open file \"%s\": Permission denied", path);
		}
		return make_uniq<Handle>(*this, path, flags);
	}
	void RemoveFile(Context &, const string &path) override {
		removed.push_back(path);
	}

	vector<string> removed;
	bool fail_open = false;
};

TEST_CASE("Test checking a file sink keeps an existing file on a file system that ignores the exclusive flag",
          "[logging]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto non_exclusive_fs = make_uniq<NonExclusiveFileSystem>();
	auto &non_exclusive = *non_exclusive_fs;
	VirtualFileSystem::Get(*con.context).RegisterSubSystem(std::move(non_exclusive_fs));

	db.instance->GetLogManager().VerifyEnableLogSink(*db.instance, "checked", "file",
	                                                 {{"path", Value("non_exclusive_fs/logs.csv")}});
	REQUIRE(non_exclusive.removed.empty());

	// an existing file the sink cannot open is refused
	non_exclusive.fail_open = true;
	REQUIRE_THROWS_WITH(db.instance->GetLogManager().VerifyEnableLogSink(
	                        *db.instance, "checked", "file", {{"path", Value("non_exclusive_fs/logs.csv")}}),
	                    Catch::Matchers::Contains("Log sink 'checked' cannot write to"));
}

// a child forked from a process with threads hangs under the thread sanitizer
#if !defined(_WIN32) && !defined(DUCKDB_THREAD_SANITIZER)
//! Whether another process can take the write lock on this file
static bool OtherProcessCanLockFile(const string &path) {
	auto pid = fork();
	if (pid == 0) {
		auto fd = open(path.c_str(), O_RDWR);
		struct flock lock_info;
		memset(&lock_info, 0, sizeof(lock_info));
		lock_info.l_type = F_WRLCK;
		lock_info.l_whence = SEEK_SET;
		_exit(fd >= 0 && fcntl(fd, F_SETLK, &lock_info) == 0 ? 0 : 1);
	}
	REQUIRE(pid > 0);
	int status = 0;
	pid_t waited;
	do {
		waited = waitpid(pid, &status, 0);
	} while (waited < 0 && errno == EINTR);
	REQUIRE(waited == pid);
	return WIFEXITED(status) && WEXITSTATUS(status) == 0;
}

TEST_CASE("Test checking a file sink keeps the lock of the sink that writes the file", "[logging]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto &log_manager = db.instance->GetLogManager();
	auto path = TestCreatePath("locked_audit.csv");
	REQUIRE_NO_FAIL(con.Query("CALL enable_logging(type := 'file', config := {path: '" + path + "'})"));
	REQUIRE_NO_FAIL(con.Query("SELECT write_log('before the check')"));
	log_manager.Flush();
	REQUIRE(!OtherProcessCanLockFile(path));

	// a registered sink on the same file may replace the default log sink, which is checked without opening the file
	auto sink = make_shared_ptr<FileLogSink>(*db.instance);
	case_insensitive_map_t<Value> sink_config {{"path", Value(path)}};
	sink->UpdateConfig(*db.instance, sink_config);
	duckdb::shared_ptr<LogSink> registered = sink;
	REQUIRE(log_manager.RegisterLogSink("audit_backend", registered));
	log_manager.VerifyEnableLogSink(*db.instance, "default", "audit_backend", {});
	REQUIRE(!OtherProcessCanLockFile(path));
	REQUIRE(log_manager.IsLogSinkEnabled("default"));

	// a change that opens the files again checks only the access to the files the sink has open
	log_manager.VerifyEnableLogSink(*db.instance, "default", "file", {{"delim", Value(";")}});
	REQUIRE(!OtherProcessCanLockFile(path));

	// the registered sink would open the file itself, which the database may no longer access
	REQUIRE_NO_FAIL(con.Query("SET enable_external_access = false"));
	REQUIRE_THROWS_WITH(log_manager.VerifyEnableLogSink(*db.instance, "default", "audit_backend", {}),
	                    Catch::Matchers::Contains("Permission"));
	REQUIRE(!OtherProcessCanLockFile(path));
	REQUIRE_NO_FAIL(con.Query("SELECT 1"));
}
#endif

#ifndef _WIN32
TEST_CASE("Test a file sink that reopens its file checks the directories the writer checks", "[logging]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto &fs = FileSystem::GetFileSystem(*db.instance);
	auto dir = TestCreatePath("reopen_walk");
	auto moved = TestCreatePath("reopen_walk_moved");
	fs.CreateDirectoriesRecursive(dir);
	REQUIRE_NO_FAIL(con.Query("CALL enable_log_sink('walk', type := 'file', log_types := [''], config := {path: '" +
	                          fs.JoinPath(dir, "a.csv") + "'})"));
	REQUIRE_NO_FAIL(con.Query("SELECT write_log('before')"));
	db.instance->GetLogManager().Flush();

	// the directory moves away while the sink has its file open, and only the directory is allowed
	REQUIRE(rename(dir.c_str(), moved.c_str()) == 0);
	REQUIRE_NO_FAIL(con.Query("SET allowed_directories = ['" + dir + "/']"));
	REQUIRE_NO_FAIL(con.Query("SET enable_external_access = false"));

	// the writer would recreate the directory, which needs its parent: the change is refused and the sink keeps writing
	auto result = con.Query("CALL enable_log_sink('walk', config := {delim: ';'})");
	REQUIRE(result->HasError());
	REQUIRE(StringUtil::Contains(result->GetError(), "Permission Error"));
	REQUIRE_NO_FAIL(con.Query("SELECT write_log('after')"));
	REQUIRE_NO_FAIL(con.Query("CALL disable_log_sink('walk')"));
}
#endif

//! A file sink with a newline of its own, as a CSVLogSink subclass may set
class CRLFFileLogSink : public FileLogSink {
public:
	explicit CRLFFileLogSink(DatabaseInstance &db) : FileLogSink(db) {
		GetCSVWriterOptions().newline = "\r\n";
	}
};

TEST_CASE("Test a delimiter change keeps the other CSV writer options of a file sink", "[logging]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto path = TestCreatePath("crlf_logs.csv");
	auto sink = make_shared_ptr<CRLFFileLogSink>(*db.instance);
	case_insensitive_map_t<Value> config {{"path", Value(path)}};
	sink->UpdateConfig(*db.instance, config);
	duckdb::shared_ptr<LogSink> registered = sink;
	REQUIRE(db.instance->GetLogManager().RegisterLogSink("crlf", registered));
	REQUIRE_NO_FAIL(con.Query("CALL enable_log_sink('crlf', log_types := [''])"));
	REQUIRE_NO_FAIL(con.Query("SELECT write_log('one')"));
	REQUIRE_NO_FAIL(con.Query("CALL enable_log_sink('crlf', config := {delim: ','})"));
	REQUIRE_NO_FAIL(con.Query("SELECT write_log('two')"));
	REQUIRE_NO_FAIL(con.Query("CALL disable_log_sink('crlf')"));

	std::ifstream file(path, std::ios::binary);
	string contents((std::istreambuf_iterator<char>(file)), std::istreambuf_iterator<char>());
	idx_t newlines = 0;
	for (idx_t i = 0; i < contents.size(); i++) {
		if (contents[i] == '\n') {
			newlines++;
			REQUIRE(i > 0);
			REQUIRE(contents[i - 1] == '\r');
		}
	}
	REQUIRE(newlines >= 2);
}

//! A file system for the paths with fallback_stats in them, whose GetStatsIfExists is the default one, which opens the
//! file and so logs it
class FallbackStatsFileSystem : public LocalFileSystem {
public:
	string GetName() const override {
		return "FallbackStatsFileSystem";
	}
	bool CanHandleFile(const string &path) override {
		return StringUtil::Contains(path, "fallback_stats");
	}
	bool IsManuallySet() override {
		return true;
	}
	optional<FileMetadata> GetStatsIfExists(Context &context, const OpenFileInfo &file) override {
		return BaseFileSystem::GetStatsIfExists(context, file);
	}
};

TEST_CASE("Test a file sink probes its files without logging them", "[logging]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto &fs = FileSystem::GetFileSystem(*db.instance);
	auto path = TestCreatePath("fallback_stats_logs.csv");
	auto dir = TestCreatePath("fallback_stats_dir");
	// the files exist, so the probes open them
	REQUIRE_NO_FAIL(
	    con.Query("CALL enable_log_sink('flat', type := 'file', log_types := [''], config := {path: '" + path + "'})"));
	REQUIRE_NO_FAIL(con.Query(
	    "CALL enable_log_sink('normalized', type := 'file', log_types := [''], config := {path: '" + dir + "'})"));
	REQUIRE_NO_FAIL(con.Query("SELECT write_log('before')"));
	REQUIRE_NO_FAIL(con.Query("CALL disable_log_sink('flat')"));
	REQUIRE_NO_FAIL(con.Query("CALL disable_log_sink('normalized')"));
	REQUIRE(fs.FileExists(fs.JoinPath(dir, "duckdb_log_contexts.csv")));
	VirtualFileSystem::Get(*con.context).RegisterSubSystem(make_uniq<FallbackStatsFileSystem>());

	// enabling a sink probes its file while the LogManager is locked, and flushing one probes its contexts file
	REQUIRE_NO_FAIL(con.Query("CALL enable_logging('FileSystem')"));
	REQUIRE_NO_FAIL(con.Query("CALL enable_log_sink('flat')"));
	REQUIRE_NO_FAIL(con.Query("CALL enable_log_sink('normalized')"));
	REQUIRE_NO_FAIL(con.Query("SELECT write_log('after')"));
	db.instance->GetLogManager().Flush();
	REQUIRE_NO_FAIL(con.Query("CALL disable_log_sink('flat')"));
	REQUIRE_NO_FAIL(con.Query("CALL disable_log_sink('normalized')"));
	auto result = con.Query("SELECT count(*) FROM duckdb_logs('normalized') WHERE message = 'after'");
	REQUIRE(CHECK_COLUMN(result, 0, {1}));
}

//! In-memory files under memlog://, whose Stats() writes a log entry
class LoggingStatsFileSystem : public BaseFileSystem {
public:
	explicit LoggingStatsFileSystem(DatabaseInstance &db) : db(db) {
	}
	struct Handle : FileHandle {
		Handle(BaseFileSystem &fs, const string &path, FileOpenFlags flags) : FileHandle(fs, path, flags) {
		}
		void Close() override {
		}
		int64_t size = 0;
	};
	string GetName() const override {
		return "LoggingStatsFileSystem";
	}
	bool CanHandleFile(const string &path) override {
		return StringUtil::StartsWith(path, "memlog://");
	}
	bool IsManuallySet() override {
		return true;
	}
	unique_ptr<FileHandle> OpenFile(Context &, const string &path, FileOpenFlags flags) override {
		return make_uniq<Handle>(*this, path, flags);
	}
	int64_t Write(FileHandle &handle, void *, int64_t nr_bytes) override {
		handle.Cast<Handle>().size += nr_bytes;
		return nr_bytes;
	}
	int64_t GetFileSize(FileHandle &handle) override {
		return handle.Cast<Handle>().size;
	}
	FileMetadata Stats(FileHandle &handle) override {
		DUCKDB_LOG_INFO(db, "stats");
		return FileMetadata();
	}
	void FileSync(FileHandle &) override {
	}
	bool FileExists(Context &, const string &) override {
		DUCKDB_LOG_DEBUG(db, "exists");
		return false;
	}
	bool DirectoryExists(Context &, const string &) override {
		return true;
	}
	DatabaseInstance &db;
};

TEST_CASE("Test a file sink reads and truncates its files without logging their probes", "[logging]") {
	{
		// reading checks the files while the sink is locked
		DuckDB db(nullptr);
		Connection con(db);
		VirtualFileSystem::Get(*db.instance).RegisterSubSystem(make_uniq<LoggingStatsFileSystem>(*db.instance));
		REQUIRE_NO_FAIL(con.Query("CALL enable_log_sink('f', type := 'file', config := {path: 'memlog://logs'})"));
		REQUIRE_NO_FAIL(con.Query("SELECT write_log('entry')"));
		REQUIRE_NO_FAIL(con.Query("CALL enable_log_sink('f', level := 'debug')"));
		REQUIRE_NO_FAIL(con.Query("SELECT count(*) FROM duckdb_logs('f')"));
	}
	{
		// truncating checks the files of a closed sink while the LogManager is locked
		DuckDB db(nullptr);
		Connection con(db);
		VirtualFileSystem::Get(*db.instance).RegisterSubSystem(make_uniq<LoggingStatsFileSystem>(*db.instance));
		REQUIRE_NO_FAIL(con.Query("CALL enable_log_sink('f', type := 'file', config := {path: 'memlog://logs'})"));
		REQUIRE_NO_FAIL(con.Query("SELECT write_log('entry')"));
		REQUIRE_NO_FAIL(con.Query("CALL disable_log_sink('f')"));
		REQUIRE_NO_FAIL(con.Query("CALL enable_log_sink('m', type := 'memory', level := 'debug')"));
		REQUIRE_NO_FAIL(con.Query("CALL truncate_duckdb_logs('f')"));
	}
}

TEST_CASE("Test a file sink closes its files without logging their stats", "[logging]") {
	DuckDB db(nullptr);
	Connection con(db);
	VirtualFileSystem::Get(*db.instance).RegisterSubSystem(make_uniq<LoggingStatsFileSystem>(*db.instance));
	// closing a normalized sink records the version of its contexts file while the LogManager is locked
	REQUIRE_NO_FAIL(con.Query("CALL enable_log_sink('probe', type := 'file', config := {path: 'memlog://logs'})"));
	REQUIRE_NO_FAIL(con.Query("SELECT write_log('entry')"));
	REQUIRE_NO_FAIL(con.Query("CALL disable_log_sink('probe')"));
	REQUIRE_NO_FAIL(con.Query("CALL enable_logging(type := 'file', config := {path: 'memlog://default_logs'})"));
	REQUIRE_NO_FAIL(con.Query("SELECT write_log('entry')"));
	REQUIRE_NO_FAIL(con.Query("CALL disable_logging()"));
}
