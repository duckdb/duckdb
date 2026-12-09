//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/logging/log_sink.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/atomic.hpp"
#include "duckdb/logging/logging.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/common/optional_idx.hpp"
#include "duckdb/common/types.hpp"
#include "duckdb/common/unordered_set.hpp"
#include "duckdb/common/set.hpp"
#include "duckdb/common/serializer/write_stream.hpp"
#include "duckdb/common/serializer/buffered_file_writer.hpp"

#include "duckdb/common/types/column/column_data_scan_states.hpp"
#include "duckdb/parallel/thread_context.hpp"

namespace duckdb {
struct TableFunctionBindInput;
struct RegisteredLoggingContext;
class ColumnDataCollection;
struct ColumnDataScanState;
class MemoryStream;
struct LogSinkConfig;
class CSVWriter;
struct CSVWriterState;
class BufferedFileWriter;
struct CSVWriterOptions;
struct CSVReaderOptions;

//! Logging sink can store entries normalized or denormalized. This enum describes what a single table/file/etc
//! contains
enum class LoggingTargetTable : uint8_t {
	ALL_LOGS,     // Denormalized: log entries consisting of both the full log entry and the context
	LOG_ENTRIES,  // Normalized: contains only the log entries and a context_id
	LOG_CONTEXTS, // Normalized: contains only the log contexts
};

class LogSinkScanState {
public:
	explicit LogSinkScanState(LoggingTargetTable table_p) : table(table_p) {
	}
	virtual ~LogSinkScanState() = default;

	template <class TARGET>
	TARGET &Cast() {
		DynamicCastCheck<TARGET>(this);
		return reinterpret_cast<TARGET &>(*this);
	}
	template <class TARGET>
	const TARGET &Cast() const {
		DynamicCastCheck<TARGET>(this);
		return reinterpret_cast<const TARGET &>(*this);
	}

	LoggingTargetTable table;
};

//! The value of an option of the built-in sinks cast to the type of the option. Throws if it is NULL, empty, not of
//! that type, or a buffer_size that is too large
DUCKDB_API Value CastLogSinkOption(const string &sink_name, const string &option, const Value &value);

//! The file a path names, as the OS resolves it, to tell whether two paths name the same file. '~' is the home
//! directory of the database. Paths of other file systems than the local one are compared as written
DUCKDB_API string GetLogFilePathIdentity(DatabaseInstance &db, const string &path);

//! A file that a file sink writes to: its path, and the file it is, see GetLogFilePathIdentity
struct LogSinkFile {
	string path;
	string identity;
	//! The device and file id of the file once it exists, e.g. the same for its hard links, or empty if unknown
	string file_id;
	//! Whether the sink has this file open and keeps it open with the config
	bool open = false;
};

// Interface for Log Sink
class LogSink {
public:
	DUCKDB_API explicit LogSink() {
	}
	DUCKDB_API virtual ~LogSink() = default;

	//! The name of the sink in error messages
	virtual const string GetSinkName() {
		return GetStorageName();
	}
	//! Deprecated: the name of GetSinkName from before log storages were renamed to log sinks, override GetSinkName
	virtual const string GetStorageName() {
		return "LogSink";
	}

	static vector<LogicalType> GetSchema(LoggingTargetTable table);
	static vector<Identifier> GetColumnNames(LoggingTargetTable table);

	template <class TARGET>
	TARGET &Cast() {
		DynamicCastCheck<TARGET>(this);
		return reinterpret_cast<TARGET &>(*this);
	}

	//! WRITING
	DUCKDB_API virtual void WriteLogEntry(timestamp_t timestamp, LogLevel level, const string &log_type,
	                                      const string &log_message, const RegisteredLoggingContext &context) = 0;
	DUCKDB_API virtual void WriteLogEntries(DataChunk &chunk, const RegisteredLoggingContext &context) = 0;
	DUCKDB_API virtual void FlushAll() = 0;
	DUCKDB_API virtual void Flush(LoggingTargetTable table) = 0;
	DUCKDB_API virtual void Truncate();
	DUCKDB_API virtual bool IsEnabled(LoggingTargetTable table) = 0;

	//! READING (OPTIONAL)
	DUCKDB_API virtual bool CanScan(LoggingTargetTable table) {
		return false;
	}
	// Reading interface 1: basic single-threaded scan
	DUCKDB_API virtual unique_ptr<LogSinkScanState> CreateScanState(LoggingTargetTable table) const;
	DUCKDB_API virtual bool Scan(LogSinkScanState &state, DataChunk &result) const;
	DUCKDB_API virtual void InitializeScan(LogSinkScanState &state) const;
	//! The number of rows a scan of the table produces, if known (used for progress reporting)
	DUCKDB_API virtual optional_idx GetScanRowCount(LoggingTargetTable table) const;

	// Reading interface 2: using bind_replace
	DUCKDB_API virtual unique_ptr<TableRef> BindReplace(ClientContext &context, TableFunctionBindInput &input,
	                                                    LoggingTargetTable table);

	//! CONFIGURATION
	//! Applies the options of the config, or throws. A built-in sink applies a config whole or not at all, a subclass
	//! may already have applied its own options when the base class refuses one
	DUCKDB_API virtual void UpdateConfig(DatabaseInstance &db, case_insensitive_map_t<Value> &config);
	//! Throws if UpdateConfig would refuse the config, without changing the sink. A sink that refuses options
	//! overrides it, the default takes any config. A registered BufferingLogSink, or a subclass of one, does not refuse
	//! an unknown option here, since a subclass may apply it in UpdateConfigInternal: UpdateConfig refuses it, after
	//! the warnings of the change
	DUCKDB_API virtual void VerifyConfig(const case_insensitive_map_t<Value> &config);
	//! The options the sink applies, by name, e.g. the path of a file sink
	DUCKDB_API virtual case_insensitive_map_t<Value> GetConfig();
	//! The level the sink logs at when it is given neither a level nor log types
	DUCKDB_API virtual LogLevel GetDefaultLogLevel() {
		return LogConfig::DEFAULT_LOG_LEVEL;
	}

	//! FILES (OPTIONAL)
	//! The files the sink writes to once this config is applied, so that two sinks do not write to one file. A sink
	//! that writes to files overrides it, the default has none
	DUCKDB_API virtual vector<LogSinkFile> GetFiles(const case_insensitive_map_t<Value> &config);
	//! Whether the sink still has no path to write to once this config is applied, it cannot be enabled then. A sink
	//! that writes to files overrides it, the default needs none
	DUCKDB_API virtual bool NeedsPath(const case_insensitive_map_t<Value> &config);
	//! Closes the files of the sink when it stops receiving log entries, it opens them again for the next ones
	DUCKDB_API virtual void CloseFiles();

	//! Names the sink in its config errors, unless it has a name already. LogManager::RegisterLogSink gives it the
	//! lowercased name it is registered under
	DUCKDB_API void SetConfigName(const string &name);

protected:
	//! The name of the sink in its config errors: the one given to SetConfigName, or GetSinkName
	DUCKDB_API string GetConfigName();

private:
	string config_name;
};

//! The buffering Log sink implements a buffering mechanism around the Base LogSink class. It implements some
//! general features that most log sinks will need.
class BufferingLogSink : public LogSink {
public:
	explicit BufferingLogSink(DatabaseInstance &db_p, idx_t buffer_size, bool normalize);
	~BufferingLogSink() override;

	/// (Partially) Implements  LogSink API

	//! Write out the entry to the buffers
	void WriteLogEntry(timestamp_t timestamp, LogLevel level, const string &log_type, const string &log_message,
	                   const RegisteredLoggingContext &context) final;
	//! Write out the chunk to the buffers
	void WriteLogEntries(DataChunk &chunk, const RegisteredLoggingContext &context) final;
	//! Flushes buffers for all tables
	void FlushAll() final;
	//! Flushes buffer for a specific table
	void Flush(LoggingTargetTable table) final;
	//! Truncates log sink: both buffers and persistent storage (if applicable)
	void Truncate() override;
	//! Apply a new log sink configuration
	void UpdateConfig(DatabaseInstance &db, case_insensitive_map_t<Value> &config) override;
	//! Verify a log sink configuration
	void VerifyConfig(const case_insensitive_map_t<Value> &config) override;
	//! The options of the sink
	case_insensitive_map_t<Value> GetConfig() override;
	//! Returns whether the table is enabled for this sink
	bool IsEnabled(LoggingTargetTable table) override;

protected:
	/// Interface to child classes

	//! Invoked whenever buffers are full to flush to storage
	virtual void FlushChunk(LoggingTargetTable table, DataChunk &chunk) = 0;
	//! This method is called in a chained way down the class hierarchy. This allows each class to interpret its own
	//! part of the config. Unhandled config values that are left over will result in an error
	virtual void UpdateConfigInternal(DatabaseInstance &db, case_insensitive_map_t<Value> &config);
	//! Called down the class hierarchy like UpdateConfigInternal, each class casts the options it handles to their
	//! types and verifies them. Throws if the sink cannot apply them, before anything changes
	virtual void VerifyConfigInternal(case_insensitive_map_t<Value> &config);
	//! Called down the class hierarchy like UpdateConfigInternal, each class adds the options it handles
	virtual void GetConfigInternal(case_insensitive_map_t<Value> &config);
	//! ResetAllBuffers will clear all buffered data. To be overridden by child classes to ensure their buffers are
	//! flushed too
	virtual void ResetAllBuffers();
	//! Replaces the empty buffers by buffers of this size. They are allocated first, so a size that cannot be
	//! allocated throws without changing the sink. To be overridden by child classes with buffers of that size
	virtual void ResizeBuffers(idx_t buffer_size);
	//! The contexts that the storage of the sink has already, so that they are not written again, as a set that the
	//! sink adds the contexts it writes to. Asked for after the sink forgot which contexts it wrote
	virtual shared_ptr<unordered_set<idx_t>> GetWrittenLoggingContextsInternal();

	/// Helper methods

	//! Flushes all tables
	void FlushAllInternal();
	//! Flushes one of the tables
	void FlushInternal(LoggingTargetTable table);
	//! Whether a specific table is available in the log sink
	bool IsEnabledInternal(LoggingTargetTable table);

	idx_t GetBufferLimit() const;

	//! lock to be used by this class and child classes to ensure thread safety TODO: maybe remove and delegate
	//! thread-safety to LogManager?
	mutable mutex lock;
	//! Switches between using false = use LoggingTargetTable::ALL_LOGS, true = use LoggingTargetTable::LOG_ENTRIES +
	//! LoggingTargetTable::CONTEXTS
	bool normalize_contexts = true;

private:
	//! Resets the log buffers
	void ResetLogBuffers();
	//! Creates empty log buffers of the buffer limit as their size
	void InitializeLogBuffers();
	//! Empty log buffers of this size, for the tables of the sink
	map<LoggingTargetTable, unique_ptr<DataChunk>> CreateLogBuffers(idx_t buffer_size);
	//! Write out a logging context
	void WriteLoggingContext(const RegisteredLoggingContext &context);

protected:
	//! Whether log entries or contexts of the table wait in the buffer
	bool HasBufferedEntriesInternal(LoggingTargetTable table);
	//! Forgets which contexts were written, e.g. for a new file: the next log entry asks which ones it has
	void ForgetLoggingContextsInternal();
	//! Asks the storage which contexts it has, if the sink forgot them. Before the next log entry, and before a file
	//! sink opens its contexts file, which may change it
	void RestoreLoggingContextsInternal();
	//! Whether the sink forgot the contexts it wrote, and asks the storage before it writes the next one
	bool LoggingContextsForgottenInternal() const;
	//! Throws unless the sink handles each of the options, before any of them is applied
	void VerifyHandledOptions(const case_insensitive_map_t<Value> &config, bool (*handles_option)(const string &));
	//! Whether BufferingLogSink::UpdateConfigInternal handles the option
	static bool HandlesOption(const string &option);

private:
	//! The contexts that were written, see GetWrittenLoggingContextsInternal
	shared_ptr<unordered_set<idx_t>> registered_contexts;
	//! Whether the contexts were forgotten, and the storage is asked which ones it has before the next log entry
	bool contexts_forgotten = false;
	//! Configuration for buffering
	idx_t buffer_limit = 0;
	//! Debug option for testing buffering behaviour
	bool only_flush_on_full_buffer = false;
	//! The buffers used for each table
	map<LoggingTargetTable, unique_ptr<DataChunk>> buffers;
	//! This flag is set whenever a new context_is written to the entry buffer. It means that the next flush of
	//! LoggingTargetTable::LOG_ENTRIES also requires a flush of LoggingTargetTable::LOG_CONTEXTS
	bool flush_contexts_on_next_entry_flush = false;
};

//! The CSVLogSink implements an additional layer on the BufferingLogSink which will handle converting the log
//! entries and contexts to CSV lines. It provides functionality to write log data in CSV format with automatic type
//! casting and configuration of CSV writers. This class serves as a base for both file-based and stdout-based CSV
//! logging.
class CSVLogSink : public BufferingLogSink {
public:
	explicit CSVLogSink(DatabaseInstance &db, bool normalize, idx_t buffer_size);
	~CSVLogSink() override;

protected:
	/// Implement the BufferingLogSink interface

	//! Flushes the Chunk to the CSV writers
	void FlushChunk(LoggingTargetTable table, DataChunk &chunk) final;
	//! Resets all buffers and state
	void ResetAllBuffers() override;
	//! Resizes the cast buffers as well
	void ResizeBuffers(idx_t buffer_size) override;
	//! Implements CSVLogSink specific config handling
	void UpdateConfigInternal(DatabaseInstance &db, case_insensitive_map_t<Value> &config) override;
	void VerifyConfigInternal(case_insensitive_map_t<Value> &config) override;
	void GetConfigInternal(case_insensitive_map_t<Value> &config) override;
	//! Whether CSVLogSink::UpdateConfigInternal handles the option
	static bool HandlesOption(const string &option);

	/// Interface to child classes

	//! Hooks for child class to run code pre-flush
	virtual void BeforeFlush(LoggingTargetTable table, DataChunk &chunk) {};
	virtual void AfterFlush(LoggingTargetTable table, DataChunk &chunk) {};

	/// Helper functions

	//! To be called by child classed to register the CSV writers used to write to.
	void RegisterWriter(LoggingTargetTable table, unique_ptr<CSVWriter> writer);
	//! Returns the writer for a table
	CSVWriter &GetWriter(LoggingTargetTable table);
	//! Configure a CSV writer by initializing its settings with the `writer_options` and `reader_options` settings
	void SetWriterConfigs(CSVWriter &Writer, vector<Identifier> column_names);
	//! Sets the delimiter of the files, and quotes the values that contain it
	void SetDelimiter(const string &delimiter);
	//! Allows child classes to manipulate options
	CSVWriterOptions &GetCSVWriterOptions();
	//! Allows child classes to manipulate options
	CSVReaderOptions &GetCSVReaderOptions();

private:
	//! Perform the cast (does not reset input chunk!)
	void ExecuteCast(LoggingTargetTable table, DataChunk &chunk);
	//! Reset the Cast chunks
	void ResetCastChunk();
	//! Empty cast chunks of this size
	static map<LoggingTargetTable, unique_ptr<DataChunk>> CreateCastChunks(idx_t buffer_size);

	//! The cast buffers used to cast from the original types to the VARCHAR types ready to write to CSV format
	map<LoggingTargetTable, unique_ptr<DataChunk>> cast_buffers;
	//! The writers to be registered by child classes
	map<LoggingTargetTable, unique_ptr<CSVWriter>> writers;

	//! CSV Options to initialize the CSVWriters with. TODO: cleanup, this is now a little bit of a mixed bag of
	//! settings
	unique_ptr<CSVWriterOptions> writer_options;
	unique_ptr<CSVReaderOptions> reader_options;
};

//! Implements a stdout-based log sink using log lines written in CSV format to allow for easy parsing of the log
//! messages Note that this only supports denormalized logging since there is only 1 practical output stream.
class StdOutLogSink : public CSVLogSink {
public:
	explicit StdOutLogSink(DatabaseInstance &db);
	~StdOutLogSink() override;

	const string GetSinkName() override {
		return "StdOutLogSink";
	}
	const string GetStorageName() override {
		return "StdOutLogStorage";
	}

private:
	class StdOutWriteStream : public WriteStream {
		void WriteData(const_data_ptr_t buffer, idx_t write_size) override;
	};

	StdOutWriteStream stdout_stream;
};

//! FileLogSink implements a file-based logging system in CSV format.
//! It implements CSVLogSink to provide persistent log sink in CSV files. The FileLogSink can operate in
//! normalized (separate files for entries and contexts) or denormalized mode (single file)
class FileLogSink : public CSVLogSink {
public:
	explicit FileLogSink(DatabaseInstance &db);
	~FileLogSink() override;

	const string GetSinkName() override {
		return "FileLogSink";
	}
	const string GetStorageName() override {
		return "FileLogStorage";
	}

	/// Implement LogSink interface

	//! Truncates the csv files
	void Truncate() override;
	//! Bind replace function to scan the different tables
	unique_ptr<TableRef> BindReplace(ClientContext &context, TableFunctionBindInput &input,
	                                 LoggingTargetTable table) override;

	//! The files the sink writes to once this config is applied, none without a path. A file that stays open is the
	//! file it was opened as, its path may name another file by now
	vector<LogSinkFile> GetFiles(const case_insensitive_map_t<Value> &config) override;
	//! Whether neither the sink nor the config has a path
	bool NeedsPath(const case_insensitive_map_t<Value> &config) override;
	//! Flushes and closes the files, they are opened again for the next log entries
	void CloseFiles() override;

protected:
	/// Implement CSVLogSink interface

	//! Handles the config related to the FileLogSink
	void UpdateConfigInternal(DatabaseInstance &db, case_insensitive_map_t<Value> &config) override;
	void VerifyConfigInternal(case_insensitive_map_t<Value> &config) override;
	void GetConfigInternal(case_insensitive_map_t<Value> &config) override;
	//! The contexts that the file sinks of the database wrote to the contexts file, see
	//! LogManager::GetWrittenLoggingContexts
	shared_ptr<unordered_set<idx_t>> GetWrittenLoggingContextsInternal() override;
	//! Lazily initializes the CSV files before first flush
	void BeforeFlush(LoggingTargetTable table, DataChunk &chunk) override;
	//! Calls `Sync` on the FileWriters to ensure a LogSink Flush is flushed to disk immediately
	void AfterFlush(LoggingTargetTable table, DataChunk &chunk) override;

private:
	//! Initialize the csv file for `table`
	void InitializeFile(DatabaseInstance &db, LoggingTargetTable table);
	//! Initialize the filewriter to be passed to the CSVWriter
	static unique_ptr<BufferedFileWriter> InitializeFileWriter(DatabaseInstance &db, const string &path);
	//! Ensures the table is initialized, used in lazy initialization. If already initialized this will NOP
	void Initialize(LoggingTargetTable table);
	//! Internal helper function to handle the BindReplace generation
	unique_ptr<TableRef> BindReplaceInternal(ClientContext &context, TableFunctionBindInput &input, const string &path,
	                                         const string &select_clause, const string &csv_columns);
	//! Applies the path and the normalize options of the config to this path and normalize setting
	static void ApplyPathOptions(const case_insensitive_map_t<Value> &config, string &path, bool &normalize);
	//! The file of each table for this path, the files of the normalized tables are in it as a directory
	static map<LoggingTargetTable, string> GetTablePaths(DatabaseInstance &db, const string &base_path, bool normalize);

	//! DB reference to get the DB filesystem
	DatabaseInstance &db;

	//! Writer for a table
	struct TableWriter {
		//! Passed as WriteStreams to the CSVWriter in the base class
		unique_ptr<BufferedFileWriter> file_writer;
		//! Path to initialize the file_writer from
		string path;
		//! The file the file_writer has open, see GetLogFilePathIdentity
		string file_identity;
		//! Whether the file_writer has been (lazily) initialized
		bool initialized = false;
	};

	//! The table info per table
	map<LoggingTargetTable, TableWriter> tables;

	//! Base path to generate the file paths from
	string base_path;

private:
	void SetPaths(const string &base_path);
	//! Closes the file of a table, it is opened again before its next flush
	static void CloseFile(TableWriter &table_writer);
	//! Closes the files of the tables, they are opened again before their next flush. The contexts file keeps the
	//! contexts that were written to it, for the next sink of the database that opens it
	void CloseFilesInternal();
	//! The files of the tables: the file a table has open if as_opened, otherwise the file its path names now
	set<string> GetTableFiles(bool as_opened);
	//! The options that make the sink open its files again, see UpdateConfigInternal
	static bool ReopensFiles(const case_insensitive_map_t<Value> &config);
	//! The path and normalize setting of the sink once the config is applied
	void GetConfigPathInternal(const case_insensitive_map_t<Value> &config, string &path, bool &normalize);
	//! Whether FileLogSink::UpdateConfigInternal handles the option
	static bool HandlesOption(const string &option);
};

//! State for scanning the in memory buffers
class InMemoryLogSinkScanState : public LogSinkScanState {
public:
	explicit InMemoryLogSinkScanState(LoggingTargetTable table);
	~InMemoryLogSinkScanState() override;

	ColumnDataScanState scan_state;
};

//! The InMemoryLogSink implements a log sink that is backed by ColumnDataCollection's. It only support normalized
//! mode and support a basic single-threaded scan. TODO: improve?
class InMemoryLogSink : public BufferingLogSink {
public:
	explicit InMemoryLogSink(DatabaseInstance &db);
	~InMemoryLogSink() override;

	const string GetSinkName() override {
		return "InMemoryLogSink";
	}
	const string GetStorageName() override {
		return "InMemoryLogStorage";
	}

	//! Implement LogSink Single-threaded scan interface
	bool CanScan(LoggingTargetTable table) override;
	unique_ptr<LogSinkScanState> CreateScanState(LoggingTargetTable table) const override;
	bool Scan(LogSinkScanState &state, DataChunk &result) const override;
	void InitializeScan(LogSinkScanState &state) const override;
	optional_idx GetScanRowCount(LoggingTargetTable table) const override;

protected:
	/// Implement BufferingLogSink interface

	//! Flushes a chunk to the corresponding ColumnDataCollection
	void FlushChunk(LoggingTargetTable table, DataChunk &chunk) override;
	//! Resets the all ColumnDataCollection's
	void ResetAllBuffers() override;

private:
	//! Helper function to get the buffer
	ColumnDataCollection &GetBuffer(LoggingTargetTable table) const;

	map<LoggingTargetTable, unique_ptr<ColumnDataCollection>> log_sink_buffers;
};

//! Deprecated: the names from before log storages were renamed to log sinks
using LogStorageScanState = LogSinkScanState;
using LogStorage = LogSink;
using BufferingLogStorage = BufferingLogSink;
using CSVLogStorage = CSVLogSink;
using StdOutLogStorage = StdOutLogSink;
using FileLogStorage = FileLogSink;
using InMemoryLogStorageScanState = InMemoryLogSinkScanState;
using InMemoryLogStorage = InMemoryLogSink;

} // namespace duckdb
