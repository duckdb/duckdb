//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/execution/operator/csv_scanner/string_value_scanner.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/execution/operator/csv_scanner/csv_buffer_manager.hpp"
#include "duckdb/execution/operator/csv_scanner/csv_state_machine.hpp"
#include "duckdb/execution/operator/csv_scanner/scanner_boundary.hpp"
#include "duckdb/execution/operator/csv_scanner/base_scanner.hpp"
#include "duckdb/execution/operator/csv_scanner/csv_validator.hpp"
namespace duckdb {

struct CSVBufferUsage {
	CSVBufferUsage(CSVBufferManager &buffer_manager_p, idx_t buffer_idx_p)
	    : buffer_manager(buffer_manager_p), buffer_idx(buffer_idx_p),
	      scan_generation(buffer_manager_p.ScanGeneration()) {

	      };
	~CSVBufferUsage() {
		buffer_manager.ResetBuffer(buffer_idx, scan_generation);
	}
	CSVBufferManager &buffer_manager;
	idx_t buffer_idx;
	//! The scan of the file this usage belongs to
	idx_t scan_generation;
};

//! Keeps track of start and end of line positions in regard to the CSV file
class FullLinePosition {
public:
	FullLinePosition() {};
	LinePosition begin;
	LinePosition end;
	static void SanitizeError(string &value);
	//! The number of bytes of the line break this line starts at, which ended the row before it: 0, 1 or 2 (\r\n)
	template <class T>
	idx_t LeadingLineBreakSize(T &buffer_handles) const {
		auto entry = buffer_handles.find(begin.buffer_idx);
		if (entry == buffer_handles.end() || begin.buffer_pos >= entry->second->actual_size) {
			return 0;
		}
		const auto first_char = entry->second->Ptr()[begin.buffer_pos];
		if (first_char == '\n') {
			return 1;
		}
		if (first_char != '\r') {
			return 0;
		}
		char second_char = '\0';
		if (begin.buffer_pos + 1 < entry->second->actual_size) {
			second_char = entry->second->Ptr()[begin.buffer_pos + 1];
		} else {
			auto next_entry = buffer_handles.find(begin.buffer_idx + 1);
			if (next_entry != buffer_handles.end() && next_entry->second->actual_size > 0) {
				second_char = next_entry->second->Ptr()[0];
			}
		}
		return second_char == '\n' ? 2 : 1;
	}

	//! Reconstructs the current line to be used in error messages. The line is shown and its position reported
	//! from behind the line break it starts at, whose size is returned in line_break_size
	template <class T>
	string ReconstructCurrentLine(idx_t &line_break_size, T &buffer_handles, bool reconstruct_line) const {
		if (!reconstruct_line) {
			return {};
		}
		if (begin == end) {
			// There is no line to reconstruct: the error was found before the row ended. Its position is still
			// reported, and a row starts at the line break that ended the row before it
			line_break_size = LeadingLineBreakSize(buffer_handles);
			return {};
		}
		string result;
		if (end.buffer_idx == begin.buffer_idx || begin.buffer_pos == begin.buffer_size) {
			idx_t buffer_idx = end.buffer_idx;
			if (buffer_handles.find(buffer_idx) == buffer_handles.end()) {
				return {};
			}
			idx_t start_pos = 0;
			if (begin.buffer_pos != begin.buffer_size) {
				line_break_size = LeadingLineBreakSize(buffer_handles);
				start_pos = begin.buffer_pos + line_break_size;
			} else {
				auto buffer_start = buffer_handles[buffer_idx]->Ptr();
				if (end.buffer_pos > 0 && (buffer_start[0] == '\n' || buffer_start[0] == '\r')) {
					line_break_size = end.buffer_pos > 1 && buffer_start[0] == '\r' && buffer_start[1] == '\n' ? 2 : 1;
				}
				start_pos = line_break_size;
			}
			auto buffer = buffer_handles[buffer_idx]->Ptr();
			for (idx_t i = start_pos; i < end.buffer_pos; i++) {
				result += buffer[i];
			}
		} else {
			if (buffer_handles.find(begin.buffer_idx) == buffer_handles.end() ||
			    buffer_handles.find(end.buffer_idx) == buffer_handles.end()) {
				return {};
			}
			if (begin.buffer_pos >= begin.buffer_size) {
				throw InternalException("CSV reader: buffer pos out of range for buffer");
			}
			auto first_buffer = buffer_handles[begin.buffer_idx]->Ptr();
			auto first_buffer_size = buffer_handles[begin.buffer_idx]->actual_size;
			auto second_buffer = buffer_handles[end.buffer_idx]->Ptr();
			line_break_size = LeadingLineBreakSize(buffer_handles);
			const idx_t line_start = begin.buffer_pos + line_break_size;
			for (idx_t i = line_start; i < first_buffer_size; i++) {
				result += first_buffer[i];
			}
			// a line break of two bytes can end in the second buffer
			for (idx_t i = line_start > first_buffer_size ? line_start - first_buffer_size : 0; i < end.buffer_pos;
			     i++) {
				result += second_buffer[i];
			}
		}
		// sanitize borked line
		SanitizeError(result);
		return result;
	}
};

class StringValueResult;

class CurrentError {
public:
	CurrentError(CSVErrorType type, idx_t col_idx_p, idx_t chunk_idx_p, const LinePosition &error_position_p,
	             idx_t current_line_size_p)
	    : type(type), col_idx(col_idx_p), chunk_idx(chunk_idx_p), current_line_size(current_line_size_p),
	      error_position(error_position_p) {};
	//! Error Type (e.g., Cast, Wrong # of columns, ...)
	CSVErrorType type;
	//! Column index related to the CSV File columns
	idx_t col_idx;
	//! Column index related to the produced chunk (i.e., with projection applied)
	idx_t chunk_idx;
	//! Current CSV Line size in Bytes
	idx_t current_line_size;
	//! Error Message produced
	string error_message;
	//! Exact Position where the error happened
	LinePosition error_position;

	friend bool operator==(const CurrentError &error, CSVErrorType other) {
		return error.type == other;
	}
};

class LineError {
public:
	explicit LineError(const idx_t scan_id_p, const bool ignore_errors_p)
	    : is_error_in_line(false), ignore_errors(ignore_errors_p), scan_id(scan_id_p) {};
	//! We clear up our CurrentError Vector
	void Reset() {
		current_errors.clear();
		is_error_in_line = false;
	}
	void Insert(const CSVErrorType &type, const idx_t &col_idx, const idx_t &chunk_idx,
	            const LinePosition &error_position, const idx_t current_line_size = 0) {
		is_error_in_line = true;
		if (!ignore_errors) {
			// We store it for later
			current_errors.push_back({type, col_idx, chunk_idx, error_position, current_line_size});
			current_errors.back().current_line_size = current_line_size;
		}
	}
	//! Set that we currently have an error, but don't really store them
	void SetError() {
		is_error_in_line = true;
	}
	//! Dirty hack for adding cast message
	void ModifyErrorMessageOfLastError(string error_message) {
		D_ASSERT(!current_errors.empty() && current_errors.back().type == CSVErrorType::CAST_ERROR);
		current_errors.back().error_message = std::move(error_message);
	}

	bool HasErrorType(CSVErrorType type) const {
		for (auto &error : current_errors) {
			if (type == error.type) {
				return true;
			}
		}
		return false;
	}

	bool HasErrorType(CSVErrorType type, idx_t col_idx) const {
		for (auto &error : current_errors) {
			if (type == error.type && col_idx == error.col_idx) {
				return true;
			}
		}
		return false;
	}

	bool HandleErrors(StringValueResult &result);

	bool HasError() const {
		return !current_errors.empty();
	}

	idx_t Size() const {
		return current_errors.size();
	}

private:
	vector<CurrentError> current_errors;
	bool is_error_in_line;
	bool ignore_errors;
	idx_t scan_id;
};

struct ParseTypeInfo {
	ParseTypeInfo()
	    : validate_utf8(false), type_id(LogicalTypeId::INVALID), internal_type(PhysicalType::INVALID), scale(0),
	      width(0) {};
	ParseTypeInfo(const LogicalType &type, const bool validate_utf_8_p) : validate_utf8(validate_utf_8_p) {
		type_id = type.id();
		internal_type = type.InternalType();
		if (type.id() == LogicalTypeId::DECIMAL) {
			// We only care about these if we have a decimal value
			type.GetDecimalProperties(width, scale);
		}
	}

	bool validate_utf8;
	LogicalTypeId type_id;
	PhysicalType internal_type;
	uint32_t scale;
	uint32_t width;
};

class StringValueResult : public ScannerResult {
public:
	//! Scanned block by block, see BaseScanner::ProcessBlocks
	static constexpr bool BLOCK_SCAN = true;

	StringValueResult(CSVStates &states, CSVStateMachine &state_machine,
	                  const shared_ptr<CSVBufferHandle> &buffer_handle, Allocator &buffer_allocator,
	                  idx_t result_size_p, idx_t buffer_position, CSVErrorHandler &error_handler, CSVIterator &iterator,
	                  shared_ptr<CSVFileScan> csv_file_scan, idx_t &lines_read, bool sniffing, const string &path,
	                  idx_t scan_id, bool &used_unstrictness);

	~StringValueResult();

	//! Information on the vector
	unsafe_vector<void *> vector_ptr;
	unsafe_vector<ValidityMask *> validity_mask;

	//! Variables to iterate over the CSV buffers

	const char *buffer_ptr;
	idx_t buffer_size;
	idx_t position_before_comment;

	//! CSV Options that impact the parsing
	const uint32_t number_of_columns;
	const bool null_padding;
	const bool ignore_errors;

	const idx_t extra_delimiter_bytes = 0;

	unsafe_unique_array<const char *> null_str_ptr;
	unsafe_unique_array<idx_t> null_str_size;
	idx_t null_str_count;

	//! Internal Data Chunk used for flushing
	DataChunk parse_chunk;
	int64_t number_of_rows = 0;
	idx_t cur_col_id = 0;
	bool figure_out_new_line = false;
	//! Information to properly handle errors
	CSVErrorHandler &error_handler;
	CSVIterator &iterator;
	//! Line position of the current line
	FullLinePosition current_line_position;
	//! Used for CSV line reconstruction on flushed errors, one entry per row of the result
	vector<FullLinePosition> line_positions_per_row;
	//! The lines that were read before each row of the chunk. The line of an error that is only found when the
	//! chunk is cast cannot be derived from the row count: comments and empty lines are lines without a row
	vector<idx_t> lines_read_per_row;
	bool added_last_line = false;
	bool quoted_new_line = false;

	//! If we are trying a row or not when figuring out the next row to start from.
	bool try_row = false;

	unsafe_unique_array<ParseTypeInfo> parse_types;
	//! Whether a column of the parse chunk is validated as UTF-8
	bool validates_utf8 = false;
	vector<string> names;

	shared_ptr<CSVFileScan> csv_file_scan;
	idx_t &lines_read;
	bool &used_unstrictness;
	//! Information regarding projected columns
	unsafe_unique_array<bool> projected_columns;
	bool projecting_columns = false;
	idx_t chunk_col_id = 0;

	bool icu_loaded = false;

	//! We must ensure that we keep the buffers alive until processing the query result
	unordered_map<idx_t, shared_ptr<CSVBufferHandle>> buffer_handles;
	//! Set when a row was completed in another buffer than the one the chunk started in. The rows of a chunk then
	//! keep two buffers alive, like those of a scan with a boundary: its rows are in the buffer of its boundary, and
	//! the last one may end in the next buffer. Without this, a scan without a boundary pins every buffer it reads
	//! until it has parsed a full chunk
	bool chunk_closed = false;
	//! The buffer the last row of the chunk ended in - no row of the chunk refers to a later buffer
	idx_t last_row_buffer_idx = 0;
	//! The rows that were removed since the parse chunk was last emptied, while the chunk had no rows
	idx_t rows_removed_from_empty_chunk = 0;
	//! Called when a row was added - returns whether that row completes the chunk
	bool RowCompletesChunk() {
		last_row_buffer_idx = iterator.pos.buffer_idx;
		// the rows of a chunk are in one buffer but for the row or two at the end of a buffer: this is asked first
		if (DUCKDB_UNLIKELY(buffer_handles.size() > 1) && !sniffing && number_of_rows > 0) {
			chunk_closed = true;
		}
		return ChunkIsFull();
	}
	//! Called when the scan moves to another buffer: releases the buffers that neither a row of the chunk nor the
	//! unfinished row refers to. These are the buffers of comments, empty lines and dropped rows behind the last row
	//! of the chunk. The unfinished row starts where the previous line ended, and may span any number of buffers
	void ReleaseUnreferencedBuffers() {
		if (sniffing) {
			return;
		}
		const idx_t unfinished_row_buffer_idx = current_line_position.end.buffer_idx;
		for (auto entry = buffer_handles.begin(); entry != buffer_handles.end();) {
			const bool holds_rows = number_of_rows > 0 && entry->first <= last_row_buffer_idx;
			if (!holds_rows && entry->first < unfinished_row_buffer_idx) {
				entry = buffer_handles.erase(entry);
			} else {
				++entry;
			}
		}
	}
	//! Whether the chunk is complete: it has all its rows, or it was closed after a row. Only a completed row
	//! closes a chunk, the values of an unfinished row would be lost
	bool ChunkIsFull() const {
		return static_cast<idx_t>(number_of_rows) >= result_size || chunk_closed;
	}

	//! Requested size of buffers (i.e., either 32Mb or set by buffer_size parameter)
	idx_t requested_size;

	//! Errors happening in the current line (if any)
	LineError current_errors;
	StrpTimeFormat date_format, timestamp_format;
	bool sniffing;

	char decimal_separator;

	//! We store borked rows so we can generate multiple errors during flushing
	unordered_set<idx_t> borked_rows;

	String path;

	//! Variable used when trying to figure out where a new segment starts, we must always start from a Valid
	//! (i.e., non-comment) line.
	bool first_line_is_comment = false;

	bool ignore_empty_values = true;

	//! Specialized code for quoted values, makes sure to remove quotes and escapes
	static inline void AddQuotedValue(StringValueResult &result, const idx_t buffer_pos);
	//! Specialized code for possibly escaped values, makes sure to remove escapes
	static inline void AddPossiblyEscapedValue(StringValueResult &result, const idx_t buffer_pos, const char *value_ptr,
	                                           const idx_t length, const bool empty);
	//! Adds a Value to the result
	static inline void AddValue(StringValueResult &result, const idx_t buffer_pos);
	//! Adds a Row to the result
	static inline bool AddRow(StringValueResult &result, const idx_t buffer_pos);
	//! Whether the current column is not projected, so its value needs no reading
	static inline bool CanSkipValue(const StringValueResult &result) {
		return result.projecting_columns && result.cur_col_id < result.number_of_columns &&
		       !result.projected_columns[result.cur_col_id];
	}
	static inline void SkipValue(StringValueResult &result, const idx_t buffer_pos);
	static inline bool AddRowWithoutValue(StringValueResult &result, const idx_t buffer_pos);
	static inline bool TracksAscii(const StringValueResult &result) {
		return result.validates_utf8;
	}
	//! Behavior when hitting an invalid state
	static inline void InvalidState(StringValueResult &result);
	//! Handles QuotedNewline State
	static inline void QuotedNewLine(StringValueResult &result);
	void NullPaddingQuotedNewlineCheck() const;
	//! Handles EmptyLine states
	static inline bool EmptyLine(StringValueResult &result, const idx_t buffer_pos);
	//! Moves the start of the current line behind an empty line
	void StartLineAfterEmptyLine();
	inline bool AddRowInternal();
	//! Finishes the row that ends at line_end: handles its errors, pads missing columns and stores its position
	bool AddRowInternal(LinePosition line_end);
	//! The bookkeeping of a value that is not projected
	inline void SkipValueInternal();
	//! Moves last_position past the newline that ends the row at buffer_pos
	inline void SetLastPositionAfterNewline(idx_t buffer_pos);
	//! Keeps the position of the current row for the error messages of Flush
	inline void StoreLinePosition();
	inline void StoreLinePosition(const FullLinePosition &line_position);
	//! Keeps the number of lines read before the current row. Every row that is added to the chunk has one: the
	//! rows that are added without a line position are an empty line and a row that is completed where its scan ends
	inline void StoreLinesRead();
	//! Marks the columns of a borked row that were never written as NULL
	void InvalidateUnwrittenColumns(idx_t first_unwritten_col);
	bool HandleTooManyColumnsError(const char *value_ptr, const idx_t size);
	inline void AddValueToVector(const char *value_ptr, idx_t size, bool allocate = false);
	static inline void SetComment(StringValueResult &result, idx_t buffer_pos);
	static inline bool UnsetComment(StringValueResult &result, idx_t buffer_pos);

	inline idx_t HandleMultiDelimiter(const idx_t buffer_pos) const;

	DataChunk &ToChunk();
	//! Resets the state of the result
	void Reset();
	//! Empties the parse chunk and its string heaps - no row may refer to them anymore
	void ResetParseChunk();

	//! BOM skipping (https://en.wikipedia.org/wiki/Byte_order_mark)
	void SkipBOM() const;
	//! If we should Print Error Lines
	//! We only really care about error lines if we are going to error or store them in a rejects table
	bool PrintErrorLine() const;
	//! Removes last added line, usually because we figured out later on that it's an ill-formed line
	//! or that it does not fit our schema
	void RemoveLastLine();
};

struct ValidRowInfo {
	ValidRowInfo(bool is_valid_p, idx_t start_pos_p, idx_t end_buffer_idx_p, idx_t end_pos_p, bool last_state_quote_p)
	    : is_valid(is_valid_p), start_pos(start_pos_p), end_buffer_idx(end_buffer_idx_p), end_pos(end_pos_p),
	      last_state_quote(last_state_quote_p) {};
	ValidRowInfo() : is_valid(false), start_pos(0), end_buffer_idx(0), end_pos(0) {};

	bool is_valid;
	idx_t start_pos;
	idx_t end_buffer_idx;
	idx_t end_pos;
	bool last_state_quote = false;
};
//! Our dialect scanner basically goes over the CSV and actually parses the values to a DuckDB vector of string_t
class StringValueScanner : public BaseScanner {
public:
	StringValueScanner(idx_t scanner_idx, const shared_ptr<CSVBufferManager> &buffer_manager,
	                   const shared_ptr<CSVStateMachine> &state_machine,
	                   const shared_ptr<CSVErrorHandler> &error_handler, const shared_ptr<CSVFileScan> &csv_file_scan,
	                   bool sniffing = false, const CSVIterator &boundary = {},
	                   idx_t result_size = STANDARD_VECTOR_SIZE, bool can_suspend = false);

	StringValueScanner(const shared_ptr<CSVBufferManager> &buffer_manager,
	                   const shared_ptr<CSVStateMachine> &state_machine,
	                   const shared_ptr<CSVErrorHandler> &error_handler, idx_t result_size = STANDARD_VECTOR_SIZE,
	                   const CSVIterator &boundary = {});

	StringValueResult &ParseChunk() override;

	//! Flushes the result to the insert_chunk
	void Flush(DataChunk &insert_chunk);

	//! Function that creates and returns a non-boundary CSV Scanner, can be used for internal csv reading.
	static unique_ptr<StringValueScanner> GetCSVScanner(ClientContext &context, CSVReaderOptions &options,
	                                                    const MultiFileOptions &file_options);

	bool FinishedIterator() const;

	//! Creates a new string with all escaped values removed
	static string_t RemoveEscape(const char *str_ptr, idx_t end, char escape, char quote, bool strict_mode,
	                             Vector &vector);

	//! If we can directly cast the type when consuming the CSV file, or we have to do it later
	static bool CanDirectlyCast(const LogicalType &type, bool icu_loaded);

	//! Gets validation line information
	ValidatorLine GetValidationLine();

	//! Whether the scanner is suspended waiting for a buffer
	bool IsSuspended() const {
		return suspended;
	}
	//! The buffer a suspended scanner is waiting for
	idx_t PendingBufferIdx() const {
		return pending_buffer_idx;
	}

	const idx_t scanner_idx;
	//! We use the max of idx_t to signify this is a line finder scanner.
	static constexpr idx_t LINE_FINDER_ID = NumericLimits<idx_t>::Maximum();

	//! Variable that manages buffer tracking
	shared_ptr<CSVBufferUsage> buffer_tracker;

private:
	//! Result of trying to move to the next buffer
	enum class MoveBufferResult : uint8_t {
		MOVED,        //! Advanced to the next buffer, stitching any value that straddled the edge
		NOT_MOVED,    //! The buffer still has bytes left, or the file has ended
		NOT_IN_MEMORY //! The next buffer is not in memory, the scanner suspended on its load
	};

	void Initialize() override;

	void FinalizeChunkProcess() override;

	//! Continues a chunk that suspended on a buffer load
	void ResumeParse();

	//! Function used to process values that go over the first buffer, extra allocation might be necessary
	void ProcessOverBufferValue();

	void ProcessExtraRow();
	//! Function used to move from one buffer to the other, if necessary
	MoveBufferResult TryMoveToNextBuffer();
	//! Move to the next buffer and processes the value straddling the buffer edge
	void FinishMoveToNextBuffer(shared_ptr<CSVBufferHandle> next_buffer);
	//! Tail of the boundary chunk finalization, runs after the move past the boundary end
	void FinishBoundaryScan(bool moved);
	//! Processes buffers until the chunk is full or the file ends
	void ProcessRemainingBuffers();

	//! -------- Functions used to figure out where lines start ---------!//
	//! Main function, sets the correct start
	void SetStart();
	//! From a given initial state, it skips until we reach the until_state
	bool SkipUntilState(CSVState initial_state, CSVState until_state, CSVIterator &current_iterator,
	                    bool &quoted) const;
	//! If the current row we found is valid
	bool IsRowValid(CSVIterator &current_iterator) const;
	ValidRowInfo TryRow(CSVState state, idx_t start_pos, idx_t end_pos) const;
	bool FirstValueEndsOnQuote(CSVIterator iterator) const;

	StringValueResult result;
	vector<LogicalType> types;
	//! True Position where this scanner started scanning(i.e., after figuring out where the first line starts)
	idx_t start_pos;
	//! Pointer to the previous buffer handle, necessary for over-buffer values
	shared_ptr<CSVBufferHandle> previous_buffer_handle;
	//! Strict state machine is basically a state machine with rfc 4180 set to true, used to figure out a new line.
	shared_ptr<CSVStateMachine> state_machine_strict;
	//! Whether this scanner is allowed to pause for I/O. sniffing/line-finding/skipping can't pause.
	const bool can_suspend;
	//! Set when the scanner suspends on a buffer not in memory
	bool suspended = false;
	//! The buffer a suspension waits on, a scanner suspends at most once per buffer
	idx_t pending_buffer_idx = 0;
};

} // namespace duckdb
