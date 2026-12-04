#include "duckdb/common/compression/compressed_file_reader.hpp"
#include "duckdb/common/multi_file/multi_file_list.hpp"
#include "duckdb/common/multi_file/table_function_multi_file.hpp"
#include "duckdb/execution/operator/csv_scanner/csv_error.hpp"
#include "duckdb/execution/operator/csv_scanner/csv_schema_discovery.hpp"
#include "duckdb/execution/operator/csv_scanner/global_csv_state.hpp"
#include "duckdb/execution/operator/csv_scanner/sniffer/csv_sniffer.hpp"
#include "duckdb/execution/operator/persistent/csv_rejects_table.hpp"
#include "duckdb/function/file_compression_function.hpp"
#include "duckdb/function/table/read_csv.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/parallel/interrupt.hpp"

namespace duckdb {

//! Bind data of read_single_csv_file - the regular CSV read data plus the single file that is read
struct ReadSingleCSVFileData : public ReadCSVData {
	OpenFileInfo file;
	//! The names/types this file is read with
	vector<Identifier> csv_names;
	vector<LogicalType> csv_types;

	//! The schema is read from the file during binding
	bool SupportStatementCache() const override {
		return false;
	}

	//! The file and the read options identify the scan within a query
	bool IsIdentifiedByCall() const override {
		return true;
	}
};

static idx_t GetCSVFileCount(ClientContext &context, const TableFunctionInitInput &input) {
	auto &file_input = TableFunctionFileInitInput::Get(input);
	if (!file_input.file_list) {
		return 1;
	}
	// Parallelism only needs to know whether there are more than twice as many files as threads.
	return file_input.file_list->GetFileCount(context.db->NumberOfThreads() * 2 + 1).count;
}

//! Whether a file of the scan is read front to back, going by its path like the file system does when it opens the
//! file: the other files of a scan are not open yet. Only gzip and zstd are recognized
static bool IsReadSequentially(const CSVReaderOptions &options, const string &path) {
	if (options.compression != FileCompressionType::AUTO_DETECT || StringUtil::Lower(options.encoding) != "utf-8") {
		// every file of the scan is
		return true;
	}
	auto lower_path = StringUtil::Lower(path);
	if (StringUtil::EndsWith(lower_path, ".tmp")) {
		lower_path = lower_path.substr(0, lower_path.length() - 4);
	}
	return IsFileCompressed(lower_path, FileCompressionType::GZIP) ||
	       IsFileCompressed(lower_path, FileCompressionType::ZSTD);
}

//! Whether this file holds more than one thread should read of what the scan reads front to back: more than one and a
//! half times the share of a thread. The other files of the scan are split and do not keep a thread to themselves.
//! Only known when the file list carries the size of every file, as local files do. These are the sizes on disk when
//! the files were listed
static bool ExceedsShareOfThread(const TableFunctionInitInput &input, const CSVReaderOptions &options,
                                 const OpenFileInfo &this_file, idx_t thread_count) {
	auto &file_input = TableFunctionFileInitInput::Get(input);
	if (!file_input.file_list) {
		return false;
	}
	// The caller has counted the files, so the list is expanded. It is copied in one go: this runs once per file,
	// on every thread of the scan at once, and looking the files up one by one takes the lock of the list each time
	const auto files = file_input.file_list->GetAllFiles();
	bool found = false;
	double this_size = 0;
	double total_size = 0;
	for (auto &file : files) {
		const bool is_this_file = !found && file.path == this_file.path;
		if (!is_this_file && !IsReadSequentially(options, file.path)) {
			// split, whatever its size is
			continue;
		}
		idx_t file_size;
		if (!file.extended_info || !file.extended_info->TryGetOption("file_size", file_size)) {
			return false;
		}
		if (is_this_file) {
			found = true;
			this_size = static_cast<double>(file_size);
		}
		total_size += static_cast<double>(file_size);
	}
	return found && this_size * static_cast<double>(thread_count) > 1.5 * total_size;
}

//! Whether this file is handed to one thread as a whole, rather than split over the threads of the scan
static bool ReadCSVFileSingleThreaded(ClientContext &context, const TableFunctionInitInput &input,
                                      const CSVReaderOptions &options, const OpenFileInfo &file,
                                      const CSVFileHandle &file_handle) {
	if (!options.parallel) {
		return true;
	}
	const idx_t file_count = GetCSVFileCount(context, input);
	if (file_count <= 1) {
		return false;
	}
	const idx_t thread_count = context.db->NumberOfThreads();
	if (file_count > thread_count * 2) {
		// plenty of files to keep every thread busy
		return true;
	}
	if (file_handle.HasKnownBufferRanges() || file_handle.IsPipe()) {
		return false;
	}
	if (file_count < thread_count) {
		// Fewer files than threads: reading them one per thread would leave threads idle, and with them the
		// operators that follow the scan
		return false;
	}
	// A compressed or re-encoded file is read front to back: one thread decompresses it however many parse it, and
	// the next part can only be claimed once it was read, which happens under the lock of the multi-file scan.
	// Splitting such a file keeps the other files of the scan waiting behind it, so they are read one per thread.
	// That costs the file its parallel parsing, and the operators that follow the scan theirs. A file that holds
	// much more of these files than one thread should read is therefore still split: the other threads would run
	// out of files long before it is read
	return !ExceedsShareOfThread(input, options, file, thread_count);
}

struct ReadSingleCSVFileGlobalState : public GlobalTableFunctionState {
public:
	ReadSingleCSVFileGlobalState(ClientContext &context, ReadSingleCSVFileData &csv_data, bool single_threaded,
	                             const TableFunctionInitInput &input)
	    : state(context, csv_data, csv_data.csv_names, single_threaded, input.op) {
	}

public:
	idx_t MaxThreads() const override {
		return max_threads;
	}

public:
	//! The file that is read - declared before the state below, which holds buffers of this file and must therefore
	//! be destroyed first
	shared_ptr<CSVFileScan> file_scan;
	CSVGlobalState state;
	//! Handing out the next part of the file is done single-threadedly
	mutable mutex lock;
	//! Whether we are done handing out parts of the file
	bool finished_launching = false;
	idx_t max_threads = 1;
};

struct ReadSingleCSVFileLocalState : public LocalTableFunctionState {
	CSVLocalState state;
	//! Whether our caller claims the batches we read - see table_function_claim_batch_t
	bool claimed_externally = false;
};

//! The columns "force_not_null" was given, looked up the way column names are compared
static identifier_set_t GetForceNotNullNames(const CSVReaderOptions &options) {
	identifier_set_t result;
	for (auto &force_name : options.force_not_null_names) {
		result.insert(Identifier(force_name));
	}
	return result;
}

//! "force_not_null" names columns of the scan, so it is verified against the schema of the scan rather than
//! against the columns of any single file of it
static void VerifyForceNotNull(const CSVReaderOptions &options, const vector<Identifier> &schema) {
	if (options.force_not_null_names.empty()) {
		return;
	}
	identifier_set_t column_names;
	for (auto &name : schema) {
		column_names.insert(name);
	}
	for (auto &force_name : GetForceNotNullNames(options)) {
		if (column_names.find(force_name) == column_names.end()) {
			throw BinderException("\"force_not_null\" expected to find %s, but it was not found in the table",
			                      force_name.GetIdentifierName());
		}
	}
}

//! The equivalent of MultiFileReaderInterface::FinalizeBindData - mark the columns of this file that
//! "force_not_null" names. A file of a multi-file scan only has some of the columns of the scan
static void ApplyForceNotNull(CSVReaderOptions &options, const vector<Identifier> &names) {
	if (options.force_not_null_names.empty()) {
		return;
	}
	const auto force_not_null = GetForceNotNullNames(options);
	options.force_not_null.clear();
	for (auto &name : names) {
		options.force_not_null.push_back(force_not_null.find(name) != force_not_null.end());
	}
}

//! Sniff this file - the dialect that is detected is stored in the options of the bind data. When a schema is given
//! the sniffed schema is reconciled with it, and files whose schema does not match it are reported
static void SniffCSVFile(ClientContext &context, ReadSingleCSVFileData &result, const CSVSchema &file_schema,
                         const MultiFileOptions &file_options, vector<LogicalType> &return_types,
                         vector<Identifier> &names) {
	auto &options = result.options;
	result.buffer_manager = CSVBufferManager::Open(context, options, result.file, false);
	auto &state_machine_cache = CSVStateMachineCache::Get(context);
	if (file_schema.Empty()) {
		// the columns of this file are fixed - only its dialect is sniffed
		CSVSniffer sniffer(options, file_options, result.buffer_manager, state_machine_cache);
		sniffer.SniffCSV();
		return;
	}
	if (result.buffer_manager->file_handle->FileSize() == 0) {
		// an empty file has no dialect for us to reconcile with the schema of the scan
		return;
	}
	CSVSniffer sniffer(options, file_options, result.buffer_manager, state_machine_cache, false);
	auto sniff_result = sniffer.AdaptiveSniff(file_schema);
	names = std::move(sniff_result.names);
	return_types = std::move(sniff_result.return_types);
}

static unique_ptr<FunctionData> ReadSingleCSVFileBind(ClientContext &context, TableFunctionBindInput &input,
                                                      vector<LogicalType> &return_types, vector<Identifier> &names) {
	auto &file_input = TableFunctionFileBindInput::Get(input);
	auto result = make_uniq<ReadSingleCSVFileData>();
	auto &options = result->options;
	for (auto &kv : input.named_parameters) {
		options.ParseOption(context, kv.first, kv.second);
	}
	if (input.inputs[0].IsNull()) {
		throw BinderException("read_single_csv_file requires a non-NULL file name");
	}
	result->file = TableFunctionFileBindInput::GetFile(input);
	if (result->file.path.empty()) {
		throw BinderException("read_single_csv_file requires a non-empty file name");
	}

	// the options of the scan this file is part of steer the sniffer - the file list is this single file
	MultiFileOptions file_options;
	if (file_input.multi_file_options) {
		file_options = *file_input.multi_file_options;
	}
	SimpleMultiFileList file_list(vector<OpenFileInfo> {result->file});

	//! Whether the options that name columns are verified against the columns of this file, which is the schema of
	//! the scan only when this file is the whole scan
	bool verify_against_file = false;
	optional_ptr<const ReadSingleCSVFileData> schema_source;
	if (file_input.HasExpectedSchema()) {
		if (file_input.expected_bind_data) {
			// the schema of the scan was determined on (other) files of this scan - start from the options it was
			// determined with, so that this file is read with the same dialect
			schema_source = file_input.expected_bind_data->Cast<ReadSingleCSVFileData>();
			options = schema_source->options;
			options.force_not_null.clear();
			names = *file_input.expected_names;
			return_types = *file_input.expected_types;
		} else {
			// the columns are known but the dialect of this file is not - this is the case for COPY, which takes
			// its columns from the target table
			options.name_list = *file_input.expected_names;
			options.sql_type_list = *file_input.expected_types;
			options.columns_set = true;
			options.sql_types_per_column.clear();
			for (idx_t i = 0; i < options.name_list.size(); i++) {
				options.sql_types_per_column[options.name_list[i]] = i;
			}
			names = options.name_list;
			return_types = options.sql_type_list;
		}
	}
	options.file_path = result->file.path;
	// when several files are read, options like "names" describe the scan and not this file - the sniffer is then
	// lenient about a file whose columns do not line up with them exactly
	options.multi_file_reader = file_input.multi_file_scan;
	options.Verify(file_options);

	// when the schema of the scan is known upfront the options are verified against it before this file is
	// sniffed, so that an option that does not match it is reported before any error in the file itself
	if (file_input.HasExpectedSchema()) {
		VerifyForceNotNull(options, *file_input.expected_names);
	} else if (!file_input.multi_file_scan) {
		// this file is the whole scan, so its own columns are the schema the options are verified against
		verify_against_file = true;
	}
	if (schema_source) {
		// the schema of this file must be reconcilable with the schema of the scan
		result->csv_schema = schema_source->csv_schema;
		if (options.auto_detect) {
			SniffCSVFile(context, *result, result->csv_schema, file_options, return_types, names);
		}
	} else if (file_input.HasExpectedSchema()) {
		if (options.auto_detect) {
			SniffCSVFile(context, *result, CSVSchema(), file_options, return_types, names);
		}
	} else if (options.auto_detect || file_options.union_by_name) {
		// a column without any value is kept as SQLNULL here, so the other files can still determine its type
		result->csv_schema = CSVSchemaDiscovery::SchemaDiscovery(context, result->buffer_manager, options, file_options,
		                                                         return_types, names, file_list, false);
	} else {
		if (!options.columns_set) {
			throw BinderException("read_csv requires columns to be specified through the 'columns' option. Use "
			                      "read_csv_auto or set read_csv(..., AUTO_DETECT=TRUE) to automatically guess "
			                      "columns.");
		}
		names = options.name_list;
		return_types = options.sql_type_list;
	}
	if (return_types.size() != names.size()) {
		throw BinderException("read_csv: mismatch between the number of column names (%d) and column types (%d)",
		                      names.size(), return_types.size());
	}
	options.dialect_options.num_cols = names.size();

	if (verify_against_file) {
		VerifyForceNotNull(options, names);
	}
	ApplyForceNotNull(options, names);
	if (!file_options.union_by_name) {
		for (auto &type : return_types) {
			if (type.id() == LogicalTypeId::SQLNULL) {
				// if we cannot tell the type of a column we default to the highest type, a VARCHAR
				type = LogicalType::VARCHAR;
			}
		}
	}
	result->Finalize();
	result->csv_names = names;
	result->csv_types = return_types;
	return std::move(result);
}

//! Combine the schemas of several CSV files the way the multi-file sniffer does - the resulting CSV schema is
//! handed to the bind of every file, whose dialect is then sniffed and reconciled with it
static unique_ptr<FunctionData> ReadSingleCSVFileCombineSchema(ClientContext &context,
                                                               TableFunctionCombineSchemaInput &input,
                                                               vector<LogicalType> &return_types,
                                                               vector<Identifier> &names) {
	if (input.union_by_name) {
		// the columns of the files were unified by name - the options that name columns apply to the result of that
		auto &options = input.bind_data[0].get().Cast<ReadSingleCSVFileData>().options;
		VerifyForceNotNull(options, names);
		if (!options.sql_types_per_column.empty()) {
			const auto exception = CSVError::ColumnTypesError(options.sql_types_per_column, names);
			if (!exception.error_message.empty()) {
				throw BinderException(exception.error_message);
			}
			for (idx_t i = 0; i < names.size(); i++) {
				auto entry = options.sql_types_per_column.find(names[i]);
				if (entry != options.sql_types_per_column.end()) {
					return_types[i] = options.sql_type_list[entry->second];
				}
			}
		}
		for (auto &type : return_types) {
			if (type.id() == LogicalTypeId::SQLNULL) {
				// if we cannot tell the type of a column we default to the highest type, a VARCHAR
				type = LogicalType::VARCHAR;
			}
		}
		// the files have different columns - every file is read the way it was bound
		return nullptr;
	}
	optional_ptr<const ReadSingleCSVFileData> first_file;
	CSVSchema best_schema;
	for (auto &bind_data : input.bind_data) {
		auto &csv_data = bind_data.get().Cast<ReadSingleCSVFileData>();
		if (csv_data.csv_schema.Empty()) {
			// the schema of this file was not sniffed - fall back to combining the types
			return nullptr;
		}
		auto schema = csv_data.csv_schema;
		if (first_file && schema.IsEmptyFile()) {
			// a file without any data contributes no columns to the schema of the scan
			schema = CSVSchema(true);
		}
		if (!first_file) {
			first_file = csv_data;
		}
		if (best_schema.Empty() || best_schema.GetRowsRead() == 0) {
			// a schema is better than no schema, and any schema beats one without data rows
			best_schema = schema;
		} else if (schema.GetRowsRead() != 0) {
			best_schema.MergeSchemas(schema, first_file->options.null_padding);
		}
	}
	if (!first_file) {
		return nullptr;
	}
	if (best_schema.Empty()) {
		throw InvalidInputException("No columns found in CSV files. Provide the columns option or ensure at least one "
		                            "file contains a header or data row.");
	}
	best_schema.ReplaceNullWithVarchar();
	names = StringsToIdentifiers(best_schema.GetNames());
	return_types = best_schema.GetTypes();
	VerifyForceNotNull(first_file->options, names);

	auto result = make_uniq<ReadSingleCSVFileData>();
	// the options that were sniffed on the first file are the starting point for every file of the scan. The
	// columns are not set on them - they are carried by the CSV schema, which each file is reconciled with
	result->options = first_file->options;
	result->options.dialect_options.num_cols = names.size();
	// the buffer manager of the first file is kept, like the multi-file sniffer does - it tells the scan whether
	// the files can be read ahead, and the first file does not need to be opened again
	result->buffer_manager = first_file->buffer_manager;
	result->csv_schema = best_schema;
	result->csv_names = names;
	result->csv_types = return_types;
	result->Finalize();
	return std::move(result);
}

static unique_ptr<GlobalTableFunctionState> ReadSingleCSVFileInitGlobal(ClientContext &context,
                                                                        TableFunctionInitInput &input) {
	auto &file_input = TableFunctionFileInitInput::Get(input);
	auto &csv_data = input.bind_data->CastNoConst<ReadSingleCSVFileData>();

	// create the temporary rejects table
	if (csv_data.options.store_rejects.GetValue()) {
		CSVRejectsTable::GetOrCreate(context, csv_data.options.rejects_scan_name.GetValue(),
		                             csv_data.options.rejects_table_name.GetValue())
		    ->InitializeTable(context, csv_data);
	}

	// this file was sniffed during binding, so its dialect and columns are known
	auto options = csv_data.options;
	options.auto_detect = false;

	// the file is opened before its state is created - whether it can be split depends on how it is read
	auto buffer_manager = csv_data.buffer_manager;
	unique_ptr<CSVFileHandle> file_handle;
	if (!buffer_manager) {
		file_handle = ReadCSV::OpenCSV(csv_data.file, options, context);
	}
	const bool single_threaded = ReadCSVFileSingleThreaded(
	    context, input, options, csv_data.file, buffer_manager ? *buffer_manager->file_handle : *file_handle);
	if (!buffer_manager) {
		buffer_manager =
		    CSVBufferManager::Open(context, options, csv_data.file, single_threaded, std::move(file_handle));
	} else {
		// Opened to sniff the file, before it was known how it is scanned - a thread that reads the whole file
		// releases the buffers behind it. Or kept in the bind data and scanned by an earlier execution
		buffer_manager->StartScan(single_threaded);
	}

	auto result = make_uniq<ReadSingleCSVFileGlobalState>(context, csv_data, single_threaded, input);

	MultiFileOptions file_options;
	CSVSchema no_schema;
	result->file_scan =
	    make_shared_ptr<CSVFileScan>(context, csv_data.file, std::move(options), file_options, csv_data.csv_names,
	                                 csv_data.csv_types, no_schema, single_threaded, std::move(buffer_manager), false);

	// perform projection pushdown - the scanner emits the columns in the order they are requested
	auto &file_scan = *result->file_scan;
	for (auto &column_index : input.column_indexes) {
		const auto col_id = column_index.GetPrimaryIndex();
		if (IsVirtualColumn(col_id)) {
			continue;
		}
		file_scan.column_ids.push_back(MultiFileLocalColumnId(col_id));
	}
	// the index of this file in the scan it is part of - it identifies the file in the rejects tables
	file_scan.file_list_idx = file_input.file_index.IsValid() ? file_input.file_index.GetIndex() : 0;
	if (file_input.cast_map) {
		// our caller needs some columns as a different type than this file has them - the scanner converts to those
		// types while parsing, so that "ignore_errors" applies to the conversions that fail
		for (auto &entry : *file_input.cast_map) {
			file_scan.cast_map[entry.first] = entry.second;
		}
	}
	file_scan.InitializeFileNamesTypes();
	file_scan.SetStart();

	if (!result->state.SingleThreadedRead()) {
		const idx_t bytes_per_thread = CSVIterator::BytesPerThread(csv_data.options);
		result->max_threads = file_scan.file_size / bytes_per_thread + 1;
	}
	return std::move(result);
}

static unique_ptr<LocalTableFunctionState> ReadSingleCSVFileInitLocal(ExecutionContext &context,
                                                                      TableFunctionInitInput &input,
                                                                      GlobalTableFunctionState *global_state) {
	return make_uniq<ReadSingleCSVFileLocalState>();
}

//! Assign the next part of the file to this thread
static bool ClaimNextPart(ReadSingleCSVFileGlobalState &gstate, ReadSingleCSVFileLocalState &lstate) {
	lock_guard<mutex> guard(gstate.lock);
	gstate.state.FinishScan(std::move(lstate.state.csv_reader));
	lstate.state.claim_state = CSVLocalState::ClaimState::IDLE;
	if (gstate.finished_launching) {
		return false;
	}
	if (gstate.state.Next(gstate.file_scan, lstate.state)) {
		return true;
	}
	// we have handed out the entire file - this is also where the errors of the file are reported
	gstate.finished_launching = true;
	gstate.state.FinishLaunchingTasks(*gstate.file_scan);
	return false;
}

static bool ReadSingleCSVFileClaimBatch(ClientContext &context, TableFunctionInput &input) {
	auto &gstate = input.global_state->Cast<ReadSingleCSVFileGlobalState>();
	auto &lstate = input.local_state->Cast<ReadSingleCSVFileLocalState>();
	// our caller hands out the parts of the file, so we must not claim the next one ourselves
	lstate.claimed_externally = true;
	return ClaimNextPart(gstate, lstate);
}

//! The CSV scanner can be read ahead when the buffers of the file can be addressed individually
static bool ReadSingleCSVFileSupportsReadAhead(optional_ptr<const FunctionData> bind_data) {
	if (!bind_data) {
		return false;
	}
	auto &csv_data = bind_data->Cast<ReadSingleCSVFileData>();
	return csv_data.buffer_manager && csv_data.buffer_manager->file_handle &&
	       (csv_data.buffer_manager->file_handle->HasKnownBufferRanges() ||
	        csv_data.buffer_manager->HasPredictableBufferRanges());
}

//! A compressed file holds its decompressed buffers and its decoder while it is open: a plain one is read again instead
static idx_t ReadSingleCSVFileOpenFileMemory(ClientContext &context, const FunctionData &bind_data,
                                             const OpenFileInfo &file) {
	auto &options = bind_data.Cast<ReadSingleCSVFileData>().options;
	// as in CSVFileHandle::OpenFile, which reads such a file through a CompressedFileReader
	if (StringUtil::Lower(options.encoding) != "utf-8" ||
	    FileCompressionFunction::FindCodec(context, options.compression, file.path).empty()) {
		return 0;
	}
	return CompressedFileReader::OpenFileMemory(options.buffer_size_option.GetValue());
}

//! Load the buffers of the claimed part of the file that are not in memory yet
static AsyncResult ReadSingleCSVFileScheduleIO(ClientContext &context, TableFunctionInput &input) {
	auto &lstate = input.local_state->Cast<ReadSingleCSVFileLocalState>();
	if (lstate.state.claim_state != CSVLocalState::ClaimState::PENDING) {
		return SourceResultType::HAVE_MORE_OUTPUT;
	}
	return AsyncResult::FromTasks(CSVCollectClaimIOTasks(lstate.state), TaskSchedulerType::ASYNC);
}

//! Release the part of the file this thread was reading
static void ReadSingleCSVFileFinishBatch(ClientContext &context, TableFunctionInput &input) {
	auto &gstate = input.global_state->Cast<ReadSingleCSVFileGlobalState>();
	auto &lstate = input.local_state->Cast<ReadSingleCSVFileLocalState>();
	lock_guard<mutex> guard(gstate.lock);
	gstate.state.FinishScan(std::move(lstate.state.csv_reader));
}

//! Load a buffer the scan needs - if the load waits for other threads, the calling task is parked if it can be.
//! Returns false if it was parked: the scan loads the buffer again once it is woken
static bool LoadBuffer(CSVBufferManager &buffer_manager, idx_t buffer_idx, TableFunctionInput &input) {
	if (input.results_execution_mode != AsyncResultsExecutionMode::TASK_EXECUTOR || !input.interrupt_state ||
	    !input.interrupt_state->CanCallback()) {
		buffer_manager.GetBuffer(buffer_idx);
		return true;
	}
	if (buffer_manager.TryLoadBuffer(buffer_idx, *input.interrupt_state)) {
		return true;
	}
	input.async_result = AsyncResultType::BLOCKED;
	return false;
}

static void ReadSingleCSVFileFunction(ClientContext &context, TableFunctionInput &input, DataChunk &output) {
	auto &gstate = input.global_state->Cast<ReadSingleCSVFileGlobalState>();
	auto &lstate = input.local_state->Cast<ReadSingleCSVFileLocalState>();

	while (true) {
		if (lstate.state.claim_state == CSVLocalState::ClaimState::IDLE) {
			if (lstate.claimed_externally) {
				// the next part of the file is claimed by our caller
				return;
			}
			if (!ClaimNextPart(gstate, lstate)) {
				// there is nothing left for us to read in this file
				return;
			}
		}
		if (lstate.state.claim_state == CSVLocalState::ClaimState::PENDING) {
			// the scanner starts by pinning the buffer of the start of the part
			if (!LoadBuffer(*lstate.state.file_scan->buffer_manager, lstate.state.iterator.GetBufferIdx(), input)) {
				return;
			}
			lstate.state.Materialize();
		}
		auto &csv_reader = *lstate.state.csv_reader;
		if (csv_reader.IsSuspended() || !csv_reader.FinishedIterator()) {
			csv_reader.Flush(output);
			// through the scanner's own reference to the buffer manager, which the file scan drops once it finishes
			gstate.file_scan->CountBytesScanned(*csv_reader.buffer_manager);
			if (csv_reader.IsSuspended()) {
				// the scanner needs a buffer that is not in memory - load it and resume
				if (!LoadBuffer(*csv_reader.buffer_manager, csv_reader.PendingBufferIdx(), input)) {
					return;
				}
				continue;
			}
			if (output.size() != 0) {
				return;
			}
		}
		// this part of the file is done - grab the next one
		lock_guard<mutex> guard(gstate.lock);
		gstate.state.FinishScan(std::move(lstate.state.csv_reader));
		lstate.state.claim_state = CSVLocalState::ClaimState::IDLE;
	}
}

static double ReadSingleCSVFileProgress(ClientContext &context, const FunctionData *bind_data,
                                        const GlobalTableFunctionState *global_state) {
	if (!global_state) {
		return 0;
	}
	auto &gstate = global_state->Cast<ReadSingleCSVFileGlobalState>();
	// the buffers of the file are released when the last part of it is handed out - hold the lock so we do not read
	// them while that happens
	lock_guard<mutex> guard(gstate.lock);
	if (!gstate.file_scan) {
		return 0;
	}
	return gstate.file_scan->GetProgressInFile(context);
}

//! The bytes scanned are drained, so each is reported once - the profiler sums what every thread reports
static void ReadSingleCSVFileGetMetrics(TableFunctionGetMetricsInput &input) {
	if (!input.global_state) {
		return;
	}
	auto &gstate = input.global_state->Cast<ReadSingleCSVFileGlobalState>();
	if (gstate.file_scan) {
		input.operator_metrics.bytes_scanned += gstate.file_scan->bytes_scanned_unreported.exchange(0);
	}
}

static unique_ptr<NodeStatistics> ReadSingleCSVFileCardinality(ClientContext &context, const FunctionData *bind_data) {
	auto &csv_data = bind_data->Cast<ReadSingleCSVFileData>();
	// determined through the scientific method as the average amount of rows in a CSV file
	idx_t per_file_cardinality = 42;
	if (csv_data.buffer_manager && csv_data.buffer_manager->file_handle) {
		auto &file_handle = *csv_data.buffer_manager->file_handle;
		auto estimated_row_width = csv_data.csv_types.size() * 5;
		auto file_size = file_handle.FileSize();
		if (file_handle.IsPipe()) {
			// a pipe has no size, the bytes the sniffer read are a lower bound for it
			file_size = MaxValue<idx_t>(file_size, file_handle.UncompressedBytesRead());
		}
		per_file_cardinality = file_size / estimated_row_width;
	}
	return make_uniq<NodeStatistics>(per_file_cardinality);
}

TableFunction ReadCSVTableFunction::GetSingleFileFunction() {
	TableFunction read_csv("read_single_csv_file", FunctionSignature().AddPositionalOnly("file", LogicalType::ANY),
	                       ReadSingleCSVFileFunction, ReadSingleCSVFileBind, ReadSingleCSVFileInitGlobal,
	                       ReadSingleCSVFileInitLocal);
	read_csv.table_scan_progress = ReadSingleCSVFileProgress;
	read_csv.cardinality = ReadSingleCSVFileCardinality;
	read_csv.get_metrics = ReadSingleCSVFileGetMetrics;
	read_csv.projection_pushdown = true;
	ReadCSVAddNamedParameters(read_csv);
	return read_csv;
}

TableFunction ReadCSVTableFunction::GetMultiFileFunction(Identifier name) {
	// the multi-file CSV reader is the single-file CSV reader wrapped into a multi-file function
	TableFunctionMultiFileSettings settings;
	settings.glob_input = FileGlobInput(FileGlobOptions::FALLBACK_GLOB, "csv");
	settings.reader_type = "CSV";
	// like read_csv, the schema is determined by combining the schemas of up to "files_to_sniff" files
	settings.maximum_sample_files = 10;
	settings.sample_files_parameter = "files_to_sniff";
	// the schemas of the sampled files are reconciled with one another - every file must have every column
	settings.sampled_schema_is_union = false;
	settings.combine_schema = ReadSingleCSVFileCombineSchema;
	settings.claim_batch = ReadSingleCSVFileClaimBatch;
	settings.finish_batch = ReadSingleCSVFileFinishBatch;
	settings.supports_read_ahead = ReadSingleCSVFileSupportsReadAhead;
	settings.open_file_memory = ReadSingleCSVFileOpenFileMemory;
	settings.schedule_io = ReadSingleCSVFileScheduleIO;
	// the scanner converts to the types the scan asks for while parsing, rather than casting its output
	settings.supports_cast_map = true;
	settings.reports_bytes_scanned = true;
	return TableFunctionMultiFileWrapper::CreateFunction(GetSingleFileFunction(), std::move(name), std::move(settings));
}

} // namespace duckdb
