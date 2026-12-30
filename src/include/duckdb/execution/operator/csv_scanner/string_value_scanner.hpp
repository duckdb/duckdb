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
	    : buffer_manager(buffer_manager_p), buffer_idx(buffer_idx_p) {

	                                        };
	~CSVBufferUsage() {
		buffer_manager.ResetBuffer(buffer_idx);
	}
	CSVBufferManager &buffer_manager;
	idx_t buffer_idx;
};

//! Keeps track of start and end of line positions in regard to the CSV file
class FullLinePosition {
public:
	FullLinePosition() {};
	LinePosition begin;
	LinePosition end;
	static void SanitizeError(string &value);
	//! Reconstructs the current line to be used in error messages
	template <class T>
	string ReconstructCurrentLine(bool &first_char_nl, T &buffer_handles, bool reconstruct_line) const {
		if (!reconstruct_line || begin == end) {
			return {};
		}
		string result;
		if (end.buffer_idx == begin.buffer_idx || begin.buffer_pos == begin.buffer_size) {
			idx_t buffer_idx = end.buffer_idx;
			if (buffer_handles.find(buffer_idx) == buffer_handles.end()) {
				return {};
			}
			idx_t start_pos = begin.buffer_pos == begin.buffer_size ? 0 : begin.buffer_pos;
			auto buffer = buffer_handles[buffer_idx]->Ptr();
			first_char_nl = buffer[start_pos] == '\n' || buffer[start_pos] == '\r';
			for (idx_t i = start_pos + first_char_nl; i < end.buffer_pos; i++) {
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
			first_char_nl = first_buffer[begin.buffer_pos] == '\n' || first_buffer[begin.buffer_pos] == '\r';
			for (idx_t i = begin.buffer_pos + first_char_nl; i < first_buffer_size; i++) {
				result += first_buffer[i];
			}
			for (idx_t i = 0; i < end.buffer_pos; i++) {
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
	//! Skip and count the lines with errors from now on
	void IgnoreErrors() {
		ignore_errors = true;
	}
	idx_t SkippedLines() const {
		return skipped_lines;
	}
	//! Dirty hack for adding cast message
	void ModifyErrorMessageOfLastError(string error_message) {
		if (ignore_errors) {
			// The error is not stored
			return;
		}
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
	idx_t skipped_lines = 0;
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
	//! Fields beyond the last column are ignored rather than an error
	const bool tolerate_extra_columns;
	//! A quote that is never closed reads as a value rather than an error
	const bool allow_unterminated_quotes;
	//! Whether a line break ends the record even inside quotes, reading a field left open as NULL
	const bool line_record_rows;
	//! Whether fields follow the embedded quote toggle rule
	const bool embedded_quote_fields;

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
	//! The number of the line of each row of the result, counted from the start of the boundary
	vector<idx_t> line_numbers_per_row;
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

	//! A lone quote toggles within the first two UTF-16 units of its line, the opencsv embedded quote window
	static constexpr idx_t TOGGLE_QUOTE_WINDOW = 2;
	//! The current field's UTF-16 offset from the line start, clamped just past the toggle window
	idx_t units_before_field = 0;
	//! Whether the current field was quoted before DemoteUnenclosedQuotedValue rerouted it
	bool was_quoted = false;
	//! The size of the record terminator that ended the file behind the value the embedded quote toggle reads
	idx_t final_terminator_size = 0;
	//! Scratch buffer for normalized field text before its conversion into the column's type, reused by every field
	vector<char> value_scratch;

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
	//! Called by the block scan only, which reads the standard rules, see BlockScanEligible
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
	//! Whether the carriage return the iterator is on opens a \r\n pair, assumed when it ends its buffer
	bool CarriageReturnPair() const;
	inline bool AddRowInternal();
	//! Finishes the row that ends at line_end: handles its errors, pads missing columns and stores its position
	bool AddRowInternal(LinePosition line_end);
	//! The bookkeeping of a value that is not projected
	inline void SkipValueInternal();
	//! Whether the record ended while a quote was still open, under line records
	inline bool RecordEndsInsideQuotes() const {
		if (!state_machine.state_machine_options.LineRecords()) {
			return false;
		}
		const auto toggle = state_machine.state_machine_options.ToggleQuotes();
		const auto inside = [toggle](CSVState state) {
			return state == CSVState::QUOTED || state == CSVState::ESCAPE || state == CSVState::QUOTED_NEW_LINE ||
			       state == CSVState::QUOTED_CARRIAGE_RETURN ||
			       (toggle && (state == CSVState::FIELD_QUOTE || state == CSVState::QUOTED_NO_FIELD ||
			                   state == CSVState::ESCAPE_NO_FIELD));
		};
		const auto current_inside = inside(states.states[1]);
		const auto previous_inside = inside(states.states[0]);
		const auto record_end =
		    states.states[1] == CSVState::RECORD_SEPARATOR || states.states[1] == CSVState::CARRIAGE_RETURN;
		return current_inside || (previous_inside && record_end);
	}
	//! Whether the file ended inside an open quote, also one the embedded quote toggle opened with its last byte
	inline bool FileEndsInsideQuotes() const {
		return EndsInsideQuotes(states);
	}
	//! Whether a read of the file that ends in end_states ends inside an open quote
	inline bool EndsInsideQuotes(const CSVStates &end_states) const {
		// an escape that is the last byte of the file was read inside quotes as well
		return end_states.IsQuotedCurrent() || end_states.IsState(CSVState::ESCAPE) ||
		       end_states.IsState(CSVState::ESCAPE_NO_FIELD) ||
		       (embedded_quote_fields && end_states.IsState(CSVState::FIELD_QUOTE));
	}
	//! Reads the field a record end inside an open quote left in progress as NULL
	void AddUnterminatedQuoteNull();
	//! Whether the file ended inside a quoted value that reads as a value, the embedded quote toggle has its own pass
	inline bool FileEndsInOpenValue() const {
		return allow_unterminated_quotes && quoted && !embedded_quote_fields && FileEndsInsideQuotes();
	}
	//! Whether the file ended inside the quotes of a field that the embedded quote toggle reads as a value
	inline bool FileEndsInOpenToggleValue() const {
		return allow_unterminated_quotes && embedded_quote_fields && FileEndsInsideQuotes();
	}
	//! Adds the quoted value the end of the file left open, which has no closing quote to remove
	void AddOpenQuotedValue(idx_t buffer_pos);
	//! Whether a plain field is the escape and a character that spell a NULL string, which reads as NULL in any type
	bool IsEscapedNullString(const char *value_ptr, idx_t size) const;
	//! Routes a quoted field through the embedded quote text pass when that pass could change it
	inline void DemoteUnenclosedQuotedValue(const char *value_ptr, idx_t size) {
		if (!quoted || size == 0 || !state_machine.state_machine_options.ToggleQuotes()) {
			return;
		}
		const auto quote_character = state_machine.state_machine_options.quote.GetValue();
		const auto escape_character = state_machine.state_machine_options.escape.GetValue();
		// inert escapes before the opening quote are not part of the value
		idx_t start = 0;
		if (state_machine.state_machine_options.EscapeQuotesOnly()) {
			while (start < size && value_ptr[start] == escape_character) {
				start++;
			}
		}
		const bool enclosed =
		    size - start >= 2 && value_ptr[start] == quote_character && value_ptr[size - 1] == quote_character;
		// an enclosed field with a plain inside and a dropped opening quote reads as the plain quoted value
		if (enclosed && (start == 0 || units_before_field + start <= TOGGLE_QUOTE_WINDOW)) {
			bool plain_inside = true;
			for (idx_t i = start + 1; i + 1 < size; i++) {
				if (value_ptr[i] == quote_character || value_ptr[i] == escape_character) {
					plain_inside = false;
					break;
				}
			}
			if (plain_inside) {
				return;
			}
		}
		was_quoted = true;
		quoted = false;
		// the raw bytes run through the embedded quote text pass on the escaped path
		escaped = true;
	}
	//! Counts the UTF-16 units of the bytes onto units, clamped at cap, as the embedded quote position rule counts
	static inline idx_t ClampedUtf16Units(const char *str, idx_t size, idx_t units, idx_t cap) {
		for (idx_t i = 0; i < size && units < cap; i++) {
			// a character is one UTF-16 unit, or two when UTF-8 encodes it in four bytes
			if ((static_cast<uint8_t>(str[i]) & 0xC0) != 0x80) {
				units += static_cast<uint8_t>(str[i]) >= 0xF0 ? 2 : 1;
			}
		}
		return units < cap ? units : cap;
	}
	//! Advances the line offset past the field just consumed and its separator
	inline void UpdateUnitsBeforeField(const char *value_ptr, idx_t size) {
		if (!state_machine.state_machine_options.ToggleQuotes()) {
			return;
		}
		const auto &delimiter = state_machine.state_machine_options.delimiter.GetValue();
		const idx_t units =
		    ClampedUtf16Units(delimiter.data(), delimiter.size(), units_before_field, TOGGLE_QUOTE_WINDOW + 1);
		units_before_field = ClampedUtf16Units(value_ptr, size, units, TOGGLE_QUOTE_WINDOW + 1);
	}
	//! Moves last_position past the newline that ends the row at buffer_pos
	inline void SetLastPositionAfterNewline(idx_t buffer_pos);
	//! Keeps the position of the current row for the error messages of Flush
	inline void StoreLinePosition();
	//! Reads the missing value of a "force_not_null" column as an empty string, an error for other types than text
	bool AddForcedNotNull(const idx_t col_idx, const idx_t chunk_idx, const LinePosition &error_position);
	//! Records an error for each missing column that is not text and that "force_not_null" fills
	inline void CheckForceNotNullPadding();
	//! Marks the columns of a borked row that were never written as NULL
	void InvalidateUnwrittenColumns(idx_t first_unwritten_col);
	bool HandleTooManyColumnsError(const char *value_ptr, const idx_t size);
	inline void AddValueToVector(const char *value_ptr, idx_t size, bool allocate = false,
	                             bool escape_and_character = false);
	static inline void SetComment(StringValueResult &result, idx_t buffer_pos);
	static inline bool UnsetComment(StringValueResult &result, idx_t buffer_pos);

	inline idx_t HandleMultiDelimiter(const idx_t buffer_pos) const;

	DataChunk &ToChunk();
	//! Resets the state of the result
	void Reset();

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

	//! Creates a new string with all escaped values removed, an escape that does not work in the value stays data
	static string_t RemoveEscape(const char *str_ptr, idx_t end, char escape, char quote, bool escape_works,
	                             bool escape_inert_at_field_start, bool doubled_quotes, Vector &vector);

	//! Reads one field's raw bytes with the embedded quote text rules of opencsv, with its clamped UTF-16 line offset
	//! The returned value borrows the scratch buffer until the next call, so it must be copied or converted first
	static string_t ResolveEmbeddedQuotes(const char *str_ptr, idx_t size, char escape, char quote,
	                                      const string &separator, CSVEscapeMode escape_mode, bool doubled_quotes,
	                                      idx_t units_before, vector<char> &scratch);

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
	//! Adds the bytes of the last Process call to the progress of the file
	void ReportBytesRead();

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
	//! Builds the state machine of the boundary search, reading with the strict rules unless the user set them
	void InitializeStrictStateMachine();
	//! The state the bytes before the range leave the search in, stepping the start behind a line feed they read
	CSVState StartStateBehind(const CSVBufferEnd &before_start);
	//! How the bytes before the start read on, false when that is not known
	bool BytesBeforeStart(CSVBufferEnd &before_start) const;
	//! From a given initial state, it skips until we reach the until_state, through a broken row when the initial
	//! state is exact, end_states receives the states behind the last byte it read
	bool SkipUntilState(CSVState initial_state, CSVState until_state, CSVIterator &current_iterator, bool &quoted,
	                    bool exact = false, optional_ptr<CSVStates> end_states = nullptr) const;
	//! If the current row we found is valid
	bool IsRowValid(CSVIterator &current_iterator) const;
	//! If most rows from a row start up to an end position are valid
	bool MostRowsValid(CSVIterator first_row, const idx_t end_pos) const;
	ValidRowInfo TryRow(CSVState state, idx_t start_pos, idx_t end_pos, bool exact = false,
	                    optional_ptr<CSVStates> end_states = nullptr) const;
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
