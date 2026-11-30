#include "duckdb/logging/log_sink.hpp"
#include "duckdb/function/table_function.hpp"

#include "duckdb/common/csv_writer.hpp"
#include "duckdb/common/local_file_system.hpp"
#include "duckdb/function/table/read_csv.hpp"
#include "duckdb/common/serializer/memory_stream.hpp"
#include "duckdb/main/database_file_system.hpp"
#include "duckdb/logging/logging.hpp"
#include "duckdb/logging/log_manager.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/parser/tableref.hpp"
#include "duckdb/parser/tableref/subqueryref.hpp"
#include "duckdb/function/cast/vector_cast_helpers.hpp"
#include "duckdb/common/operator/string_cast.hpp"
#include "duckdb/execution/operator/csv_scanner/sniffer/csv_sniffer.hpp"
#include "duckdb/common/printer.hpp"
#include "duckdb/common/path.hpp"
#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/common/vector/vector_iterator.hpp"

#include <complex>

namespace duckdb {

vector<LogicalType> LogSink::GetSchema(LoggingTargetTable table) {
	switch (table) {
	case LoggingTargetTable::ALL_LOGS: {
		auto all_logs = GetSchema(LoggingTargetTable::LOG_CONTEXTS);
		auto log_entries = GetSchema(LoggingTargetTable::LOG_ENTRIES);
		all_logs.insert(all_logs.end(), log_entries.begin() + 1, log_entries.end());
		return all_logs;
	}
	case LoggingTargetTable::LOG_ENTRIES:
		return {
		    LogicalType::UBIGINT,      // context_id
		    LogicalType::TIMESTAMP_TZ, // timestamp
		    LogicalType::VARCHAR,      // log_type
		    LogicalType::VARCHAR,      // level
		    LogicalType::VARCHAR,      // message
		};
	case LoggingTargetTable::LOG_CONTEXTS:
		return {
		    LogicalType::UBIGINT, // context_id
		    LogicalType::VARCHAR, // scope
		    LogicalType::UBIGINT, // connection_id
		    LogicalType::UBIGINT, // transaction_id
		    LogicalType::UBIGINT, // query_id
		    LogicalType::UBIGINT, // thread
		};
	default:
		throw NotImplementedException("Unknown logging target table");
	}
}

vector<Identifier> LogSink::GetColumnNames(LoggingTargetTable table) {
	switch (table) {
	case LoggingTargetTable::ALL_LOGS: {
		auto all_logs = GetColumnNames(LoggingTargetTable::LOG_CONTEXTS);
		auto log_entries = GetColumnNames(LoggingTargetTable::LOG_ENTRIES);
		all_logs.insert(all_logs.end(), log_entries.begin() + 1, log_entries.end());
		return all_logs;
	}
	case LoggingTargetTable::LOG_ENTRIES:
		return {"context_id", "timestamp", "type", "log_level", "message"};
	case LoggingTargetTable::LOG_CONTEXTS:
		return {
		    "context_id", "scope", "connection_id", "transaction_id", "query_id", "thread_id",
		};
	default:
		throw NotImplementedException("Unknown logging target table");
	}
}

unique_ptr<LogSinkScanState> LogSink::CreateScanState(LoggingTargetTable table) const {
	throw NotImplementedException("Not implemented for this LogSink: CreateScanEntriesState");
}
bool LogSink::Scan(LogSinkScanState &state, DataChunk &result) const {
	throw NotImplementedException("Not implemented for this LogSink: ScanEntries");
}
void LogSink::InitializeScan(LogSinkScanState &state) const {
	throw NotImplementedException("Not implemented for this LogSink: InitializeScanEntries");
}
optional_idx LogSink::GetScanRowCount(LoggingTargetTable table) const {
	return optional_idx();
}
void LogSink::Truncate() {
	throw NotImplementedException("Not implemented for this LogSink: TruncateLogSink");
}

void LogSink::UpdateConfig(DatabaseInstance &db, case_insensitive_map_t<Value> &config) {
	if (!config.empty()) {
		throw InvalidInputException("Log sink '%s' has no config options", GetSinkName());
	}
}

//! The largest buffer_size whose buffers a vector can hold, a log buffer has VARCHAR columns
static constexpr idx_t MAX_LOG_BUFFER_SIZE = DConstants::MAX_VECTOR_SIZE / sizeof(string_t);

Value CastLogSinkOption(const string &sink_name, const string &option, const Value &value) {
	if (value.IsNull()) {
		throw InvalidInputException("Log sink '%s': option '%s' cannot be NULL", sink_name, option);
	}
	auto option_name = StringUtil::Lower(option);
	LogicalType option_type = LogicalType::VARCHAR;
	if (option_name == "buffer_size") {
		option_type = LogicalType::UBIGINT;
	} else if (option_name == "normalize" || option_name == "only_flush_on_full_buffer") {
		option_type = LogicalType::BOOLEAN;
	}
	auto cast_value = value.DefaultTryCastAs(option_type);
	if (!cast_value) {
		throw InvalidInputException("Log sink '%s': option '%s' must be a %s, not '%s'", sink_name, option,
		                            option_type.ToString(), value.ToString());
	}
	auto result = std::move(*cast_value);
	if (option_type == LogicalType::VARCHAR && result.ToString().empty()) {
		throw InvalidInputException("Log sink '%s': option '%s' cannot be empty", sink_name, option);
	}
	if (option_name == "buffer_size" && result.GetValue<uint64_t>() > MAX_LOG_BUFFER_SIZE) {
		throw InvalidInputException("Log sink '%s': option 'buffer_size' cannot be larger than %llu", sink_name,
		                            MAX_LOG_BUFFER_SIZE);
	}
	return result;
}

case_insensitive_map_t<Value> CastLogSinkConfig(const string &sink_name, const case_insensitive_map_t<Value> &config) {
	case_insensitive_map_t<Value> result;
	for (auto &entry : config) {
		auto option = StringUtil::Lower(entry.first);
		if (option == "buffer_size" || option == "only_flush_on_full_buffer" || option == "normalize" ||
		    option == "path" || option == "delim") {
			result[entry.first] = CastLogSinkOption(sink_name, entry.first, entry.second);
		} else {
			result[entry.first] = entry.second;
		}
	}
	return result;
}

void LogSink::VerifyConfig(const case_insensitive_map_t<Value> &config) {
}

//! Allocates the data of the vectors of the chunk, which are otherwise allocated when they are first written to
static void AllocateChunk(DataChunk &chunk) {
	for (auto &vector : chunk.data) {
		FlatVector::GetDataMutable(vector);
	}
}

case_insensitive_map_t<Value> LogSink::GetConfig() {
	return case_insensitive_map_t<Value>();
}

unique_ptr<TableRef> LogSink::BindReplace(ClientContext &context, TableFunctionBindInput &input,
                                          LoggingTargetTable table) {
	return nullptr;
}

CSVLogSink::~CSVLogSink() {
}

CSVLogSink::CSVLogSink(DatabaseInstance &db, bool normalize, idx_t buffer_size)
    : BufferingLogSink(db, buffer_size, normalize) {
	reader_options = make_uniq<CSVReaderOptions>();
	writer_options = make_uniq<CSVWriterOptions>(*reader_options);

	reader_options->dialect_options.state_machine_options.escape = '\"';
	reader_options->dialect_options.state_machine_options.quote = '\"';
	reader_options->dialect_options.state_machine_options.delimiter = CSVOption<string>("\t");

	ResetCastChunk();
}

void BufferingLogSink::VerifyConfig(const case_insensitive_map_t<Value> &config) {
	lock_guard<mutex> lck(lock);
	auto cast_config = config;
	VerifyConfigInternal(cast_config);
}

void BufferingLogSink::UpdateConfig(DatabaseInstance &db, case_insensitive_map_t<Value> &config) {
	lock_guard<mutex> lck(lock);
	// the values are applied as they were verified
	auto cast_config = config;
	VerifyConfigInternal(cast_config);
	if (cast_config.empty()) {
		return;
	}
	// the buffered log entries are written before anything changes, so that a failing write changes nothing
	bool has_entries = false;
	for (auto &buffer : buffers) {
		has_entries |= IsEnabledInternal(buffer.first) && buffer.second->size() > 0;
	}
	if (has_entries) {
		FlushAllInternal();
	}
	UpdateConfigInternal(db, cast_config);
}

case_insensitive_map_t<Value> BufferingLogSink::GetConfig() {
	lock_guard<mutex> lck(lock);
	case_insensitive_map_t<Value> config;
	GetConfigInternal(config);
	// a debug option, only shown when it is used
	auto only_flush = config.find("only_flush_on_full_buffer");
	if (only_flush != config.end() && !only_flush->second.GetValue<bool>()) {
		config.erase(only_flush);
	}
	return config;
}

//! Casts the options of the config that the class handles, see CastLogSinkOption. A subclass may handle other
//! options, of other types, so these are kept as they are
static void CastHandledOptions(const string &sink_name, case_insensitive_map_t<Value> &config,
                               std::initializer_list<const char *> options) {
	for (auto &entry : config) {
		for (auto option : options) {
			if (StringUtil::CIEquals(entry.first, option)) {
				entry.second = CastLogSinkOption(sink_name, entry.first, entry.second);
			}
		}
	}
}

void BufferingLogSink::VerifyConfigInternal(case_insensitive_map_t<Value> &config) {
	// buffer_size and only_flush_on_full_buffer only need a value of their type
	CastHandledOptions(GetSinkName(), config, {"buffer_size", "only_flush_on_full_buffer"});
}

bool BufferingLogSink::HandlesOption(const string &option) {
	return StringUtil::CIEquals(option, "buffer_size") || StringUtil::CIEquals(option, "only_flush_on_full_buffer");
}

bool CSVLogSink::HandlesOption(const string &option) {
	return StringUtil::CIEquals(option, "delim") || BufferingLogSink::HandlesOption(option);
}

bool FileLogSink::HandlesOption(const string &option) {
	return StringUtil::CIEquals(option, "path") || StringUtil::CIEquals(option, "normalize") ||
	       CSVLogSink::HandlesOption(option);
}

void BufferingLogSink::VerifyHandledOptions(const case_insensitive_map_t<Value> &config,
                                            bool (*handles_option)(const string &)) {
	for (auto &entry : config) {
		if (handles_option(entry.first)) {
			continue;
		}
		if (StringUtil::CIEquals(entry.first, "normalize")) {
			// the sinks that can normalize the logs handle this option themselves
			throw InvalidInputException("Log sink '%s' has no option 'normalize'", GetSinkName());
		}
		throw InvalidInputException("Unrecognized log sink config option for sink: '%s': '%s'", GetSinkName(),
		                            entry.first);
	}
}

void CSVLogSink::VerifyConfigInternal(case_insensitive_map_t<Value> &config) {
	CastHandledOptions(GetSinkName(), config, {"delim"});
	BufferingLogSink::VerifyConfigInternal(config);
}

void FileLogSink::VerifyConfigInternal(case_insensitive_map_t<Value> &config) {
	CastHandledOptions(GetSinkName(), config, {"path", "normalize"});
	auto new_path = base_path;
	auto new_normalize = normalize_contexts;
	ApplyPathOptions(config, new_path, new_normalize);
	if (StringUtil::EndsWith(new_path, ".csv") && new_normalize) {
		throw InvalidConfigurationException(
		    "Can not set path to '%s' while normalize is true. Normalize will make DuckDB write multiple log files to "
		    "more efficiently store log entries. Please specify a directory path instead of a csv file path, or set "
		    "normalize to false.",
		    new_path);
	}
	CSVLogSink::VerifyConfigInternal(config);
}

void BufferingLogSink::GetConfigInternal(case_insensitive_map_t<Value> &config) {
	config["buffer_size"] = Value::UBIGINT(buffer_limit);
	config["only_flush_on_full_buffer"] = Value::BOOLEAN(only_flush_on_full_buffer);
}

void CSVLogSink::GetConfigInternal(case_insensitive_map_t<Value> &config) {
	BufferingLogSink::GetConfigInternal(config);
	config["delim"] = Value(reader_options->dialect_options.state_machine_options.delimiter.GetValue());
}

void FileLogSink::GetConfigInternal(case_insensitive_map_t<Value> &config) {
	CSVLogSink::GetConfigInternal(config);
	// a new file sink has no path yet
	if (!base_path.empty()) {
		config["path"] = Value(base_path);
	}
	config["normalize"] = Value::BOOLEAN(normalize_contexts);
}

bool BufferingLogSink::IsEnabled(LoggingTargetTable table) {
	lock_guard<mutex> lck(lock);
	return IsEnabledInternal(table);
}

bool BufferingLogSink::IsEnabledInternal(LoggingTargetTable table) {
	if (normalize_contexts) {
		return table == LoggingTargetTable::LOG_CONTEXTS || table == LoggingTargetTable::LOG_ENTRIES;
	}

	return table == LoggingTargetTable::ALL_LOGS;
}

idx_t BufferingLogSink::GetBufferLimit() const {
	return buffer_limit;
}

void CSVLogSink::ExecuteCast(LoggingTargetTable table, DataChunk &chunk) {
	// Reset the cast buffer before use
	cast_buffers[table]->Reset();

	auto &cast_buffer = *cast_buffers[table];
	idx_t count = chunk.size();

	// Do default casts
	for (idx_t i = 0; i < chunk.data.size(); i++) {
		VectorOperations::DefaultCast(chunk.data[i], cast_buffer.data[i], count, false);
	}
}

void CSVLogSink::ResetAllBuffers() {
	BufferingLogSink::ResetAllBuffers();
	ResetCastChunk();
}

void CSVLogSink::ResizeBuffers(idx_t buffer_size) {
	// allocated before anything changes, like the log buffers
	auto new_cast_buffers = CreateCastChunks(buffer_size);
	for (auto &buffer : new_cast_buffers) {
		AllocateChunk(*buffer.second);
	}
	BufferingLogSink::ResizeBuffers(buffer_size);
	cast_buffers = std::move(new_cast_buffers);
}

void CSVLogSink::UpdateConfigInternal(DatabaseInstance &db, case_insensitive_map_t<Value> &config) {
	VerifyHandledOptions(config, CSVLogSink::HandlesOption);
	auto config_copy = config;

	string new_delimiter;
	bool changed_writer_settings = false;

	vector<string> to_remove;
	for (const auto &it : config_copy) {
		auto key = StringUtil::Lower(it.first);
		if (key == "delim") {
			changed_writer_settings = true;
			new_delimiter = it.second.ToString();
			to_remove.push_back(it.first);
		}
	}

	for (const auto &it : to_remove) {
		config_copy.erase(it);
	}

	// the options of the base class are applied first: buffers of a new size that cannot be allocated fail the change
	// before anything else changed
	BufferingLogSink::UpdateConfigInternal(db, config_copy);

	if (changed_writer_settings) {
		reader_options->dialect_options.state_machine_options.delimiter = CSVOption<string>(new_delimiter);
		for (auto &writer : writers) {
			SetWriterConfigs(*writer.second, GetColumnNames(writer.first));
		}
	}
}

void CSVLogSink::RegisterWriter(LoggingTargetTable table, unique_ptr<CSVWriter> writer) {
	writers[table] = std::move(writer);
}

CSVWriter &CSVLogSink::GetWriter(LoggingTargetTable table) {
	return *writers[table];
}

map<LoggingTargetTable, unique_ptr<DataChunk>> CSVLogSink::CreateCastChunks(idx_t buffer_size) {
	map<LoggingTargetTable, unique_ptr<DataChunk>> result;
	for (auto table :
	     {LoggingTargetTable::LOG_ENTRIES, LoggingTargetTable::LOG_CONTEXTS, LoggingTargetTable::ALL_LOGS}) {
		vector<LogicalType> types;
		types.resize(GetSchema(table).size(), LogicalType::VARCHAR);
		auto chunk = make_uniq<DataChunk>();
		chunk->Initialize(Allocator::DefaultAllocator(), types, MaxValue<idx_t>(buffer_size, 1));
		result[table] = std::move(chunk);
	}
	return result;
}

void CSVLogSink::ResetCastChunk() {
	cast_buffers = CreateCastChunks(GetBufferLimit());
}

void CSVLogSink::SetWriterConfigs(CSVWriter &writer, vector<Identifier> column_names) {
	writer.options = *reader_options;
	writer.writer_options = *writer_options;

	// Update the config with the column names since that is different per schema
	writer.options.name_list = std::move(column_names);
	writer.options.force_quote = vector<bool>(writer.options.name_list.size(), false);
}

CSVReaderOptions &CSVLogSink::GetCSVReaderOptions() {
	return *reader_options;
}

CSVWriterOptions &CSVLogSink::GetCSVWriterOptions() {
	return *writer_options;
}

void CSVLogSink::FlushChunk(LoggingTargetTable table, DataChunk &chunk) {
	BeforeFlush(table, chunk);

	// Execute the cast
	ExecuteCast(table, chunk);

	// Write the chunk to the CSVWriter
	writers[table]->WriteChunk(*cast_buffers[table]);
	writers[table]->Flush();

	// Call child class to implement any post flushing behaviour (e.g. calling sync)
	AfterFlush(table, chunk);

	// Reset the cast buffer
	cast_buffers[table]->Reset();
}

void BufferingLogSink::UpdateConfigInternal(DatabaseInstance &db, case_insensitive_map_t<Value> &config) {
	VerifyHandledOptions(config, BufferingLogSink::HandlesOption);
	for (const auto &it : config) {
		if (StringUtil::CIEquals(it.first, "buffer_size")) {
			// the log entries are kept: the buffered ones are flushed before the buffers get their new size
			bool has_entries = false;
			for (auto &buffer : buffers) {
				has_entries |= IsEnabledInternal(buffer.first) && buffer.second->size() > 0;
			}
			if (has_entries) {
				FlushAllInternal();
			}
			// the buffers are allocated now, so that a size that cannot be allocated fails this change, not a write
			ResizeBuffers(it.second.GetValue<uint64_t>());
		} else {
			// This is a debug option used during testing. It disables the manual
			only_flush_on_full_buffer = it.second.GetValue<bool>();
		}
	}
}

void StdOutLogSink::StdOutWriteStream::WriteData(const_data_ptr_t buffer, idx_t write_size) {
	string data(const_char_ptr_cast(buffer), NumericCast<size_t>(write_size));
	Printer::RawPrint(OutputStream::STREAM_STDOUT, data);
	Printer::Flush(OutputStream::STREAM_STDOUT);
}

StdOutLogSink::StdOutLogSink(DatabaseInstance &db) : CSVLogSink(db, false, 1) {
	// StdOutLogSink is denormalized only
	auto target_table = LoggingTargetTable::ALL_LOGS;

	// Set sink specific defaults
	GetCSVWriterOptions().newline_writing_mode = CSVNewLineMode::WRITE_AFTER;
	GetCSVReaderOptions().dialect_options.state_machine_options.delimiter = CSVOption<string>("\t");

	// Create and configure writer
	auto writer = make_uniq<CSVWriter>(stdout_stream, GetColumnNames(target_table), false);
	SetWriterConfigs(*writer, GetColumnNames(target_table));

	RegisterWriter(target_table, std::move(writer));
}

StdOutLogSink::~StdOutLogSink() {
}

FileLogSink::FileLogSink(DatabaseInstance &db_p) : CSVLogSink(db_p, true, STANDARD_VECTOR_SIZE), db(db_p) {
	tables[LoggingTargetTable::ALL_LOGS] = TableWriter();
	tables[LoggingTargetTable::LOG_CONTEXTS] = TableWriter();
	tables[LoggingTargetTable::LOG_ENTRIES] = TableWriter();

	// Set sink specific defaults
	GetCSVWriterOptions().newline_writing_mode = CSVNewLineMode::WRITE_BEFORE;
	GetCSVReaderOptions().dialect_options.state_machine_options.delimiter = CSVOption<string>(",");
}

FileLogSink::~FileLogSink() {
}

void FileLogSink::InitializeFile(DatabaseInstance &db, LoggingTargetTable table) {
	auto &table_writer = tables[table];

	// reset the files writer, we may be re-initializing it here and otherwise we hold 2 handles to the same file
	table_writer.file_writer.reset();

	// (re)initialize the file writer
	table_writer.file_writer = InitializeFileWriter(db, table_writer.path);
	table_writer.file_identity = GetLogFilePathIdentity(db, table_writer.path);
	auto file_writer = table_writer.file_writer.get();

	// Create CSV writer that writes to file
	auto column_names = GetColumnNames(table);

	// Configure writer
	auto csv_writer = make_uniq<CSVWriter>(*file_writer, column_names, false);
	SetWriterConfigs(*csv_writer, column_names);
	bool should_write_header = file_writer->handle->GetFileSize() == 0;

	// We write the header only if the file was empty: when appending to the file we don't
	csv_writer->options.dialect_options.header = {should_write_header, true};

	// Initialize the writer, this writes out the header if required
	csv_writer->Initialize();

	// Needed to ensure we correctly start with a newline
	csv_writer->SetWrittenAnything(true);

	RegisterWriter(table, std::move(csv_writer));

	// Ensures that the file is fully initialized when this function returns
	file_writer->Sync();

	table_writer.initialized = true;
}

unique_ptr<BufferedFileWriter> FileLogSink::InitializeFileWriter(DatabaseInstance &db, const string &path) {
	auto &fs = db.GetFileSystem();

	// Create parent directories if non existent
	auto pos = path.find_last_of("/\\");
	if (pos != path.npos) {
		fs.CreateDirectoriesRecursive(path.substr(0, pos));
	}

	FileOpenFlags flags;
	if (!fs.FileExists(path)) {
		flags = FileFlags::FILE_FLAGS_DISABLE_LOGGING | FileFlags::FILE_FLAGS_WRITE |
		        FileFlags::FILE_FLAGS_FILE_CREATE_NEW | FileCompressionType::UNCOMPRESSED;
	} else {
		flags = FileFlags::FILE_FLAGS_DISABLE_LOGGING | FileFlags::FILE_FLAGS_WRITE | FileFlags::FILE_FLAGS_APPEND;
	}

	return make_uniq<BufferedFileWriter>(fs, db.GetContext(), path, flags);
}

void FileLogSink::Truncate() {
	lock_guard<mutex> lck(lock);

	// Reset buffers
	ResetAllBuffers();

	auto &fs = db.GetFileSystem();
	for (auto &it : tables) {
		auto &table_writer = it.second;
		// a closed file is truncated as well, and closed again
		bool reopened = false;
		if (!table_writer.file_writer) {
			if (table_writer.path.empty() || !IsEnabledInternal(it.first) || !fs.FileExists(table_writer.path)) {
				continue;
			}
			InitializeFile(db, it.first);
			reopened = true;
		}
		// Truncate the file writer
		table_writer.file_writer->Truncate(0);
		auto &writer = GetWriter(it.first);
		// Reset writer and header option, then re-initialize
		writer.Reset(nullptr);
		writer.options.dialect_options.header = CSVOption<bool>(true);
		writer.Initialize(true);
		if (reopened) {
			table_writer.file_writer->Sync();
			CloseFile(table_writer);
		}
	}
}

void FileLogSink::CloseFile(TableWriter &table_writer) {
	table_writer.file_writer.reset();
	table_writer.file_identity.clear();
	table_writer.initialized = false;
}

void FileLogSink::CloseFiles() {
	lock_guard<mutex> lck(lock);
	bool initialized = false;
	for (auto &it : tables) {
		initialized |= it.second.initialized;
	}
	if (initialized) {
		FlushAllInternal();
	}
	for (auto &it : tables) {
		CloseFile(it.second);
	}
	// the files may change until they are opened again, e.g. another sink truncates them
	ForgetLoggingContextsInternal();
}

void FileLogSink::BeforeFlush(LoggingTargetTable table, DataChunk &) {
	// Lazily initialize the files
	Initialize(table);
}

void FileLogSink::AfterFlush(LoggingTargetTable table, DataChunk &chunk) {
	auto &table_writer = tables[table];
	table_writer.file_writer->Sync();
	if (table == LoggingTargetTable::LOG_CONTEXTS && chunk.size() > 0) {
		// another sink of the database that takes over the file does not write these contexts again
		vector<idx_t> context_ids;
		for (auto entry : chunk.data[0].Values<idx_t>()) {
			if (entry.IsValid()) {
				context_ids.push_back(entry.GetValue());
			}
		}
		db.GetLogManager().AddWrittenLoggingContexts(table_writer.file_identity, context_ids);
	}
}

//! The ids of the contexts in a contexts file: the first column of each line, the header has none
static unordered_set<idx_t> ReadLoggingContextIds(DatabaseInstance &db, const string &path) {
	unordered_set<idx_t> result;
	auto &fs = db.GetFileSystem();
	if (!fs.FileExists(path)) {
		return result;
	}
	auto handle = fs.OpenFile(path, FileFlags::FILE_FLAGS_READ | FileFlags::FILE_FLAGS_DISABLE_LOGGING);
	static constexpr idx_t READ_SIZE = 1 << 16;
	// a longer number is not an id
	static constexpr idx_t MAX_DIGITS = 19;
	auto buffer = make_unsafe_uniq_array<char>(READ_SIZE);
	bool at_line_start = true;
	idx_t digits = 0;
	idx_t id = 0;
	while (true) {
		auto read = handle->Read(buffer.get(), READ_SIZE);
		if (read <= 0) {
			break;
		}
		for (idx_t i = 0; i < idx_t(read); i++) {
			auto c = buffer[i];
			if (at_line_start && c >= '0' && c <= '9') {
				if (digits < MAX_DIGITS) {
					id = id * 10 + idx_t(c - '0');
				}
				digits++;
				continue;
			}
			if (at_line_start && digits > 0 && digits <= MAX_DIGITS) {
				result.insert(id);
			}
			at_line_start = c == '\n';
			digits = 0;
			id = 0;
		}
	}
	if (at_line_start && digits > 0 && digits <= MAX_DIGITS) {
		result.insert(id);
	}
	return result;
}

unordered_set<idx_t> FileLogSink::GetWrittenLoggingContextsInternal() {
	unordered_set<idx_t> result;
	auto &path = tables[LoggingTargetTable::LOG_CONTEXTS].path;
	if (!normalize_contexts || path.empty()) {
		return result;
	}
	// the context ids start over with each database, so only the contexts that the sinks of this database wrote to the
	// file count. The file may no longer have them, e.g. when another sink truncated it
	auto written = db.GetLogManager().GetWrittenLoggingContexts(GetLogFilePathIdentity(db, path));
	if (written.empty()) {
		return result;
	}
	unordered_set<idx_t> in_file;
	try {
		in_file = ReadLoggingContextIds(db, path);
	} catch (std::exception &) {
		// the contexts are written again
		return result;
	}
	for (auto id : in_file) {
		if (written.find(id) != written.end()) {
			result.insert(id);
		}
	}
	return result;
}

void FileLogSink::Initialize(LoggingTargetTable table) {
	auto &table_writer = tables[table];
	if (!table_writer.initialized) {
		if (table_writer.path.empty()) {
			throw InvalidConfigurationException("Failed to initialize file log sink table, path wasn't set");
		}

		InitializeFile(db, table);
	}
}

map<LoggingTargetTable, string> FileLogSink::GetTablePaths(DatabaseInstance &db, const string &base_path,
                                                           bool normalize) {
	map<LoggingTargetTable, string> result;
	auto &fs = FileSystem::GetFileSystem(db);
	if (normalize) {
		result[LoggingTargetTable::LOG_CONTEXTS] = fs.JoinPath(base_path, "duckdb_log_contexts.csv");
		result[LoggingTargetTable::LOG_ENTRIES] = fs.JoinPath(base_path, "duckdb_log_entries.csv");
	} else if (StringUtil::EndsWith(base_path, ".csv")) {
		// the denormalized logs go into a single file: the csv path itself, or a file in the directory
		result[LoggingTargetTable::ALL_LOGS] = base_path;
	} else {
		result[LoggingTargetTable::ALL_LOGS] = fs.JoinPath(base_path, "duckdb_logs.csv");
	}
	return result;
}

void FileLogSink::SetPaths(const string &base_path) {
	for (auto &it : tables) {
		it.second.path.clear();
	}
	for (auto &it : GetTablePaths(db, base_path, normalize_contexts)) {
		tables[it.first].path = it.second;
	}
}

string GetLogFilePathIdentity(DatabaseInstance &db, const string &path) {
	if (FileSystem::IsRemoteFile(path) || !Path::FromString(path).IsLocal()) {
		// compared as written: resolving them would call into another file system, which may need to be autoloaded
		return path;
	}
	// the file system of the database resolves the longest prefix that exists as the OS does, e.g. the symlinks before
	// the '..' that follow them, and '~' is its home directory, as when the file is opened
	return FileSystem::GetFileSystem(db).CanonicalizePath(path);
}

set<string> FileLogSink::GetTableFiles(bool as_opened) {
	set<string> result;
	for (auto &table : tables) {
		auto &table_writer = table.second;
		if (table_writer.path.empty()) {
			continue;
		}
		if (as_opened && table_writer.file_writer) {
			result.insert(table_writer.file_identity);
		} else {
			result.insert(GetLogFilePathIdentity(db, table_writer.path));
		}
	}
	return result;
}

void FileLogSink::ApplyPathOptions(const case_insensitive_map_t<Value> &config, string &path, bool &normalize) {
	bool normalize_set_explicitly = false;
	for (const auto &it : config) {
		auto key = StringUtil::Lower(it.first);
		if (key == "path") {
			auto path_value = it.second.ToString();
			//! We implicitly set normalize to false when a path ending in .csv is specified
			if (!normalize_set_explicitly && StringUtil::EndsWith(path_value, ".csv")) {
				normalize = false;
			}
			path = path_value;
		} else if (key == "normalize") {
			normalize_set_explicitly = true;
			normalize = it.second.GetValue<bool>();
		}
	}
}

vector<LogSinkFile> FileLogSink::GetFiles(const case_insensitive_map_t<Value> &config) {
	lock_guard<mutex> lck(lock);
	auto path = base_path;
	auto normalize = normalize_contexts;
	ApplyPathOptions(config, path, normalize);
	vector<LogSinkFile> result;
	if (path.empty()) {
		return result;
	}
	const bool current_files = path == base_path && normalize == normalize_contexts;
	for (auto &it : GetTablePaths(db, path, normalize)) {
		auto &table_writer = tables[it.first];
		// an open file stays the file it was opened as, the path may name another file by now
		if (current_files && table_writer.file_writer) {
			result.push_back(LogSinkFile {it.second, table_writer.file_identity});
		} else {
			result.push_back(LogSinkFile {it.second, GetLogFilePathIdentity(db, it.second)});
		}
	}
	return result;
}

vector<LogSinkFile> FileLogSink::GetNewSinkFiles(DatabaseInstance &db, const case_insensitive_map_t<Value> &config) {
	// a new file sink has no path, and normalizes the log entries
	string path;
	bool normalize = true;
	ApplyPathOptions(config, path, normalize);
	vector<LogSinkFile> result;
	if (path.empty()) {
		return result;
	}
	for (auto &it : GetTablePaths(db, path, normalize)) {
		result.push_back(LogSinkFile {it.second, GetLogFilePathIdentity(db, it.second)});
	}
	return result;
}

void FileLogSink::UpdateConfigInternal(DatabaseInstance &db, case_insensitive_map_t<Value> &config) {
	VerifyHandledOptions(config, FileLogSink::HandlesOption);
	auto config_copy = config;

	// a config without a path keeps the current one
	string new_path = base_path;
	bool normalize_contexts_new_value = normalize_contexts;
	ApplyPathOptions(config_copy, new_path, normalize_contexts_new_value);
	bool require_reinitializing_files = false;

	vector<string> to_remove;
	for (const auto &it : config_copy) {
		auto key = StringUtil::Lower(it.first);
		if (key == "path" || key == "normalize") {
			to_remove.push_back(it.first);
		} else if (key == "delim") {
			require_reinitializing_files = true;
		}
	}

	// VerifyConfigInternal verified the path and normalize options
	for (const auto &it : to_remove) {
		config_copy.erase(it);
	}

	// If any writer is initialized, we flush first:
	// - when switching between normalized and denormalized, this is necessary since we are changing the buffer schema
	// - when simply changing the path, it avoids writing log entries written before this change to end up in the new
	// file
	bool initialized = false;
	for (auto &it : tables) {
		initialized |= it.second.initialized;
	}
	if (initialized) {
		FlushAllInternal();
	}

	// the options of the base classes are applied first: buffers of a new size that cannot be allocated fail the
	// change before the files change
	CSVLogSink::UpdateConfigInternal(db, config_copy);

	bool normalize_changed = normalize_contexts != normalize_contexts_new_value;
	require_reinitializing_files |= normalize_changed;
	normalize_contexts = normalize_contexts_new_value;

	// Reset the buffers to ensure they have the correct schema
	if (require_reinitializing_files) {
		ResetAllBuffers();

		// Mark tables as uninitialized
		for (auto &table : tables) {
			table.second.initialized = false;
		}
	}

	// Apply any path change, the paths of the tables also depend on normalize
	if (new_path != base_path || (normalize_changed && !new_path.empty())) {
		// a path that names the same files, e.g. 'logs' and './logs', keeps them
		auto previous_files = GetTableFiles(true);
		base_path = new_path;
		SetPaths(new_path);
		if (normalize_changed || GetTableFiles(false) != previous_files) {
			// the open files are the ones of the previous path
			for (auto &table : tables) {
				CloseFile(table.second);
			}
			// the new files need the contexts as well, the ones written so far went to the previous files. The buffers
			// were flushed before the change, so no context waits in them
			ForgetLoggingContextsInternal();
		}
	}
}

unique_ptr<TableRef> FileLogSink::BindReplaceInternal(ClientContext &context, TableFunctionBindInput &input,
                                                      const string &path, const string &select_clause,
                                                      const string &csv_columns) {
	string sub_query_string =
	    StringUtil::Format("%s FROM read_csv_auto(%s, columns={%s})", select_clause, SQLString(path), csv_columns);

	Parser parser(context);
	parser.ParseQuery(sub_query_string);
	auto select_stmt = unique_ptr_cast<SQLStatement, SelectStatement>(std::move(parser.statements[0]));

	return duckdb::make_uniq<SubqueryRef>(std::move(select_stmt));
}

unique_ptr<TableRef> FileLogSink::BindReplace(ClientContext &context, TableFunctionBindInput &input,
                                              LoggingTargetTable table) {
	lock_guard<mutex> lck(lock);

	// denormalized logs are in a single file, the log entries and the log contexts are read from it as well
	auto source_table = normalize_contexts ? table : LoggingTargetTable::ALL_LOGS;

	// We only allow scanning enabled tables
	if (!IsEnabledInternal(source_table)) {
		return nullptr;
	}

	string select = "SELECT *";
	string path = tables[source_table].path;

	// We start by flushing the table to ensure we scan the latest version. A closed file is read as it is: there is
	// nothing to flush, and opening it would lock it against the read on some systems
	if (tables[source_table].initialized || HasBufferedEntriesInternal(source_table) ||
	    !db.GetFileSystem().FileExists(path)) {
		FlushInternal(source_table);
	}

	string columns;
	if (source_table == LoggingTargetTable::ALL_LOGS) {
		columns = "'context_id': 'UBIGINT', 'scope': 'VARCHAR', 'connection_id': 'UBIGINT', 'transaction_id': "
		          "'UBIGINT', 'query_id': 'UBIGINT', 'thread_id': 'UBIGINT', 'timestamp': 'TIMESTAMP WITH TIME ZONE', "
		          "'type': "
		          "'VARCHAR', 'log_level': 'VARCHAR' , 'message': 'VARCHAR'";
		if (table == LoggingTargetTable::LOG_ENTRIES) {
			select = "SELECT context_id, timestamp, type, log_level, message";
		} else if (table == LoggingTargetTable::LOG_CONTEXTS) {
			select = "SELECT DISTINCT context_id, scope, connection_id, transaction_id, query_id, thread_id";
		} else {
			select = "SELECT context_id, scope, connection_id, transaction_id, query_id, thread_id, timestamp, type, "
			         "log_level, message ";
		}
	} else if (table == LoggingTargetTable::LOG_ENTRIES) {
		columns = "'context_id': 'UBIGINT', 'timestamp': 'TIMESTAMP WITH TIME ZONE', 'type': 'VARCHAR', 'log_level': "
		          "'VARCHAR' , "
		          "'message': 'VARCHAR'";
	} else if (table == LoggingTargetTable::LOG_CONTEXTS) {
		columns = "'context_id': 'UBIGINT', 'scope': 'VARCHAR', 'connection_id': 'UBIGINT', 'transaction_id': "
		          "'UBIGINT', 'query_id': 'UBIGINT', 'thread_id': 'UBIGINT'";
	} else {
		throw InternalException("Invalid logging target table");
	}

	return BindReplaceInternal(context, input, path, select, columns);
}

BufferingLogSink::BufferingLogSink(DatabaseInstance &db_p, idx_t buffer_size, bool normalize)
    : normalize_contexts(normalize), buffer_limit(buffer_size) {
	ResetLogBuffers();
}

void BufferingLogSink::ResetLogBuffers() {
	InitializeLogBuffers();
	ForgetLoggingContextsInternal();
}

bool BufferingLogSink::HasBufferedEntriesInternal(LoggingTargetTable table) {
	auto entry = buffers.find(table);
	return entry != buffers.end() && entry->second->size() > 0;
}

void BufferingLogSink::ForgetLoggingContextsInternal() {
	registered_contexts.clear();
	contexts_forgotten = true;
}

unordered_set<idx_t> BufferingLogSink::GetWrittenLoggingContextsInternal() {
	return unordered_set<idx_t>();
}

map<LoggingTargetTable, unique_ptr<DataChunk>> BufferingLogSink::CreateLogBuffers(idx_t buffer_size) {
	map<LoggingTargetTable, unique_ptr<DataChunk>> result;
	vector<LoggingTargetTable> tables;
	if (normalize_contexts) {
		tables = {LoggingTargetTable::LOG_ENTRIES, LoggingTargetTable::LOG_CONTEXTS};
	} else {
		tables = {LoggingTargetTable::ALL_LOGS};
	}
	for (auto table : tables) {
		auto chunk = make_uniq<DataChunk>();
		chunk->Initialize(Allocator::DefaultAllocator(), GetSchema(table), MaxValue<idx_t>(buffer_size, 1));
		result[table] = std::move(chunk);
	}
	return result;
}

void BufferingLogSink::InitializeLogBuffers() {
	// initialize the new buffers before replacing the old ones - initializing allocates, and a buffer that is
	// replaced but not initialized has no columns, so every later write to it indexes out of bounds
	for (auto &buffer : CreateLogBuffers(buffer_limit)) {
		buffers[buffer.first] = std::move(buffer.second);
	}
}

void BufferingLogSink::ResetAllBuffers() {
	ResetLogBuffers();
}

void BufferingLogSink::ResizeBuffers(idx_t buffer_size) {
	// the new buffers are allocated before they replace the current ones, so a size that cannot be allocated changes
	// nothing
	auto new_buffers = CreateLogBuffers(buffer_size);
	for (auto &buffer : new_buffers) {
		AllocateChunk(*buffer.second);
	}
	for (auto &buffer : new_buffers) {
		buffers[buffer.first] = std::move(buffer.second);
	}
	buffer_limit = buffer_size;
}

InMemoryLogSinkScanState::InMemoryLogSinkScanState(LoggingTargetTable table) : LogSinkScanState(table) {
}
InMemoryLogSinkScanState::~InMemoryLogSinkScanState() {
}

InMemoryLogSink::InMemoryLogSink(DatabaseInstance &db_p) : BufferingLogSink(db_p, STANDARD_VECTOR_SIZE, true) {
	log_sink_buffers[LoggingTargetTable::LOG_ENTRIES] =
	    make_uniq<ColumnDataCollection>(Allocator::DefaultAllocator(), GetSchema(LoggingTargetTable::LOG_ENTRIES));
	log_sink_buffers[LoggingTargetTable::LOG_CONTEXTS] =
	    make_uniq<ColumnDataCollection>(Allocator::DefaultAllocator(), GetSchema(LoggingTargetTable::LOG_CONTEXTS));
}

void InMemoryLogSink::ResetAllBuffers() {
	BufferingLogSink::ResetAllBuffers();

	for (const auto &buffer : log_sink_buffers) {
		buffer.second->Reset();
	}
}

ColumnDataCollection &InMemoryLogSink::GetBuffer(LoggingTargetTable table) const {
	auto res = log_sink_buffers.find(table);
	if (res == log_sink_buffers.end()) {
		throw InternalException("Failed to find table");
	}
	return *res->second;
}

InMemoryLogSink::~InMemoryLogSink() {
}

BufferingLogSink::~BufferingLogSink() {
}

static void WriteLoggingContextsToChunk(DataChunk &chunk, const RegisteredLoggingContext &context, idx_t &col) {
	auto size = chunk.size();

	auto context_id_data = FlatVector::GetDataMutable<idx_t>(chunk.data[col++]);
	context_id_data[size] = context.context_id;

	auto context_scope_data = FlatVector::GetDataMutable<string_t>(chunk.data[col]);
	context_scope_data[size] = StringVector::AddString(chunk.data[col++], EnumUtil::ToString(context.context.scope));

	if (context.context.connection_id.IsValid()) {
		auto client_context_data = FlatVector::GetDataMutable<idx_t>(chunk.data[col++]);
		client_context_data[size] = context.context.connection_id.GetIndex();
	} else {
		FlatVector::ValidityMutable(chunk.data[col++]).SetInvalid(size);
	}
	if (context.context.transaction_id.IsValid()) {
		auto client_context_data = FlatVector::GetDataMutable<idx_t>(chunk.data[col++]);
		client_context_data[size] = context.context.transaction_id.GetIndex();
	} else {
		FlatVector::ValidityMutable(chunk.data[col++]).SetInvalid(size);
	}
	if (context.context.query_id.IsValid()) {
		auto client_context_data = FlatVector::GetDataMutable<idx_t>(chunk.data[col++]);
		client_context_data[size] = context.context.query_id.GetIndex();
	} else {
		FlatVector::ValidityMutable(chunk.data[col++]).SetInvalid(size);
	}

	if (context.context.thread_id.IsValid()) {
		auto thread_data = FlatVector::GetDataMutable<idx_t>(chunk.data[col++]);
		thread_data[size] = context.context.thread_id.GetIndex();
	} else {
		FlatVector::ValidityMutable(chunk.data[col++]).SetInvalid(size);
	}

	chunk.SetChildCardinality(size + 1);
}

void BufferingLogSink::WriteLogEntry(timestamp_t timestamp, LogLevel level, const string &log_type,
                                     const string &log_message, const RegisteredLoggingContext &context) {
	unique_lock<mutex> lck(lock);

	auto &log_entries_buffer =
	    normalize_contexts ? buffers[LoggingTargetTable::LOG_ENTRIES] : buffers[LoggingTargetTable::ALL_LOGS];

	auto size = log_entries_buffer->size();
	if (size >= buffer_limit && buffer_limit != 0) {
		throw InternalException("Log buffer limit exceeded: code should have flushed before");
	}

	if (contexts_forgotten) {
		// the storage may have some of the contexts already, e.g. a file the sink wrote to before
		registered_contexts = GetWrittenLoggingContextsInternal();
		contexts_forgotten = false;
	}
	if (registered_contexts.find(context.context_id) == registered_contexts.end()) {
		WriteLoggingContext(context);
		// New context_id: we should flush both contexts and entries next time LOG_ENTRIES gets flushed
		flush_contexts_on_next_entry_flush = true;
	}

	idx_t col = 0;

	if (normalize_contexts) {
		auto context_id_data = FlatVector::GetDataMutable<idx_t>(log_entries_buffer->data[col++]);
		context_id_data[size] = context.context_id;
	} else {
		WriteLoggingContextsToChunk(*log_entries_buffer, context, col);
	}

	auto timestamp_data = FlatVector::GetDataMutable<timestamp_t>(log_entries_buffer->data[col++]);
	timestamp_data[size] = timestamp;

	auto type_data = FlatVector::GetDataMutable<string_t>(log_entries_buffer->data[col]);
	type_data[size] = StringVector::AddString(log_entries_buffer->data[col++], log_type);

	auto level_data = FlatVector::GetDataMutable<string_t>(log_entries_buffer->data[col]);
	level_data[size] = StringVector::AddString(log_entries_buffer->data[col++],
	                                           EnumUtil::ToString(level)); // TODO: do cast on write out

	auto message_data = FlatVector::GetDataMutable<string_t>(log_entries_buffer->data[col]);
	message_data[size] = StringVector::AddString(log_entries_buffer->data[col++], log_message);

	log_entries_buffer->SetChildCardinality(size + 1);

	if (size + 1 >= buffer_limit) {
		if (normalize_contexts) {
			// Flush all entries
			FlushInternal(LoggingTargetTable::LOG_ENTRIES);
			// Flush contexts if required
			if (flush_contexts_on_next_entry_flush) {
				FlushInternal(LoggingTargetTable::LOG_CONTEXTS);
				flush_contexts_on_next_entry_flush = false;
			}
		} else {
			FlushInternal(LoggingTargetTable::ALL_LOGS);
		}
	}
}

void BufferingLogSink::WriteLogEntries(DataChunk &chunk, const RegisteredLoggingContext &context) {
	throw NotImplementedException("BufferingLogSink::WriteLogEntries(DataChunk &chunk) not implemented");
}

void BufferingLogSink::FlushAll() {
	unique_lock<mutex> lck(lock);
	if (!only_flush_on_full_buffer) {
		FlushAllInternal();
	}
}

void BufferingLogSink::Flush(LoggingTargetTable table) {
	unique_lock<mutex> lck(lock);
	if (!only_flush_on_full_buffer) {
		FlushInternal(table);
	}
}

void BufferingLogSink::Truncate() {
	unique_lock<mutex> lck(lock);
	ResetAllBuffers();
}

void InMemoryLogSink::FlushChunk(LoggingTargetTable table, DataChunk &chunk) {
	D_ASSERT(table == LoggingTargetTable::LOG_ENTRIES || table == LoggingTargetTable::LOG_CONTEXTS);
	log_sink_buffers[table]->Append(chunk);
}

void BufferingLogSink::FlushAllInternal() {
	if (normalize_contexts) {
		FlushInternal(LoggingTargetTable::LOG_ENTRIES);
		FlushInternal(LoggingTargetTable::LOG_CONTEXTS);
	} else {
		FlushInternal(LoggingTargetTable::ALL_LOGS);
	}
}

void BufferingLogSink::FlushInternal(LoggingTargetTable table) {
	if (!IsEnabledInternal(table)) {
		throw InvalidConfigurationException("Cannot flush disabled logging target");
	}
	FlushChunk(table, *buffers[table]);
	buffers[table]->Reset();
}

void BufferingLogSink::WriteLoggingContext(const RegisteredLoggingContext &context) {
	registered_contexts.insert(context.context_id);

	// If we don't normalize the contexts they are written out on every log entry
	if (!normalize_contexts) {
		return;
	}

	idx_t col = 0;

	auto &log_contexts_buffer = buffers[LoggingTargetTable::LOG_CONTEXTS];

	if (log_contexts_buffer->size() + 1 > buffer_limit) {
		FlushInternal(LoggingTargetTable::LOG_CONTEXTS);
	}

	WriteLoggingContextsToChunk(*log_contexts_buffer, context, col);
}

bool InMemoryLogSink::CanScan(LoggingTargetTable table) {
	unique_lock<mutex> lck(lock);
	return IsEnabledInternal(table);
}

unique_ptr<LogSinkScanState> InMemoryLogSink::CreateScanState(LoggingTargetTable table) const {
	return make_uniq<InMemoryLogSinkScanState>(table);
}

bool InMemoryLogSink::Scan(LogSinkScanState &state, DataChunk &result) const {
	unique_lock<mutex> lck(lock);
	auto &in_mem_scan_state = state.Cast<InMemoryLogSinkScanState>();
	return GetBuffer(in_mem_scan_state.table).Scan(in_mem_scan_state.scan_state, result);
}

optional_idx InMemoryLogSink::GetScanRowCount(LoggingTargetTable table) const {
	unique_lock<mutex> lck(lock);
	return GetBuffer(table).Count();
}

void InMemoryLogSink::InitializeScan(LogSinkScanState &state) const {
	unique_lock<mutex> lck(lock);
	auto &in_mem_scan_state = state.Cast<InMemoryLogSinkScanState>();
	GetBuffer(in_mem_scan_state.table)
	    .InitializeScan(in_mem_scan_state.scan_state, ColumnDataScanProperties::DISALLOW_ZERO_COPY);
}

} // namespace duckdb
