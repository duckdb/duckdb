//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/execution/operator/csv_scanner/sniffer/csv_sniffer.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/execution/operator/csv_scanner/csv_state_machine.hpp"
#include "duckdb/common/vector.hpp"
#include "duckdb/execution/operator/csv_scanner/column_count_scanner.hpp"
#include "duckdb/execution/operator/csv_scanner/csv_schema.hpp"
#include "duckdb/execution/operator/csv_scanner/header_value.hpp"
#include "duckdb/execution/operator/csv_scanner/sniffer/sniff_result.hpp"

namespace duckdb {
struct DateTimestampSniffing {
	bool initialized = false;
	bool had_match = false;
	vector<string> format;
	idx_t initial_size;
};

struct QuoteEscapeCombination {
	QuoteEscapeCombination(char quote, char escape) : quote(quote), escape(escape) {
	}
	char quote;
	char escape;
};

//! Current stats of candidate analysis
struct CandidateStats {
	//! Number of rows read
	idx_t rows_read = 0;
	//! Best Number of consistent rows (i.e., presenting all columns)
	idx_t best_consistent_rows = 0;
	//! If padding was necessary (i.e., rows are missing some columns, how many)
	idx_t prev_padding_count = 0;
	//! Min number of ignored rows
	idx_t min_ignored_rows = 0;
};

//! All the options that will be used to sniff the dialect of the CSV file
struct DialectCandidates {
	//! The constructor populates all of our the options that will be used in our sniffer search space
	explicit DialectCandidates(const CSVStateMachineOptions &options);

	//! Static functions to get defaults of the search space
	static vector<string> GetDefaultDelimiter();
	//! Default Quote/Escape combinations in priority order
	static vector<QuoteEscapeCombination> GetDefaultQuoteEscapeCombination();

	static vector<char> GetDefaultComment();

	string Print();

	//! Candidates for the delimiter
	vector<string> delim_candidates;
	//! Candidates for the comment
	vector<char> comment_candidates;
	//! Candidates for combinations of quotes and escapes
	vector<QuoteEscapeCombination> quote_escape_candidates;
};

//! What a row holds, compared with the given columns
enum class SetColumnsRow {
	NAMES,  //! The given names
	VALUES, //! Values of the given types, which are not all text
	TEXT,   //! Values or other names, the given types are all text
	UNKNOWN //! None of these, or this cannot be told
};

//! Struct used to know if we have a date or timestamp type already identified in this CSV File
struct HasType {
	bool date = false;
	bool timestamp = false;
};

//! Sniffer that detects Header, Dialect and Types of CSV Files
class CSVSniffer {
public:
	explicit CSVSniffer(CSVReaderOptions &options_p, const MultiFileOptions &file_options,
	                    shared_ptr<CSVBufferManager> buffer_manager_p, CSVStateMachineCache &state_machine_cache,
	                    bool default_null_to_varchar = true);

	//! Main method that sniffs the CSV file, returns the types, names and options as a result
	//! CSV Sniffing consists of five steps:
	//! 1. Dialect Detection: Generate the CSV Options (delimiter, quote, escape, etc.)
	//! 2. Type Detection: Figures out the types of the columns (For one chunk)
	//! 3. Type Refinement: Refines the types of the columns for the remaining chunks
	//! 4. Header Detection: Figures out if  the CSV file has a header and produces the names of the columns
	//! 5. Type Replacement: Replaces the types of the columns if the user specified them
	SnifferResult SniffCSV(bool force_match = false);

	//! I call it adaptive, since that's a sexier term.
	//! In practice this function sniffs up to STANDARD_VECTOR_SIZE rows to verify if a header exists and determine the
	//! data types. It does this considering a priorly set CSV schema. If there is a mismatch of the schema it runs the
	//! full on blazing all guns sniffer, if that still fails it tells the user to union_by_name.
	//! It returns the projection order.
	SnifferResult AdaptiveSniff(const CSVSchema &file_schema);

	//! Function that sniffs up to STANDARD_VECTOR_SIZE rows to detect a header and data types
	AdaptiveSnifferResult MinimalSniff();

	static NewLineIdentifier DetectNewLineDelimiter(CSVBufferManager &buffer_manager);

	//! If a string_t value can be cast to a type. Type sniffing keeps strict_boolean on so that values like `y` or
	//! `on` don't make a column BOOLEAN, but user-provided BOOLEAN columns accept all values the non-strict cast does.
	//! Without strict, every type accepts the values that the scan casts.
	static bool CanYouCastIt(ClientContext &context, const string_t value, const LogicalType &type,
	                         const DialectOptions &dialect_options, const bool is_null, const char decimal_separator,
	                         const char thousands_separator, const bool strict_boolean = true,
	                         const bool strict = true);
	static bool CanYouCastBignum(const char *value_ptr, idx_t value_size, const bool strict = true);
	//! If a line that starts with a guessed comment has the given number of columns when it is read without the
	//! comment, or a quoted text that goes on in the next lines
	static bool IsRowWithoutComment(const CSVStateMachine &uncommented, string line, CSVBufferManager &buffer_manager,
	                                const LinePosition &line_end, idx_t num_cols, bool rows_end_with_delimiter,
	                                CSVStateMachineCache &state_machine_cache);
	//! If the text that a guessed comment takes can be a part of a value of this type
	static bool CanHoldText(const LogicalType &type);

	idx_t LinesSniffed() const;

	bool EmptyOrOnlyHeader() const;

private:
	//! If all our candidates failed due to lines being bigger than the max line size.
	bool all_fail_max_line_size = true;
	CSVError line_error;
	//! CSV State Machine Cache
	CSVStateMachineCache &state_machine_cache;
	//! Highest number of columns found
	idx_t max_columns_found = 0;
	idx_t max_columns_found_error = 0;
	bool best_candidate_is_strict = false;
	//! Current Candidates being considered
	vector<unique_ptr<ColumnCountScanner>> candidates;
	//! Reference to original CSV Options, it will be modified as a result of the sniffer.
	CSVReaderOptions &options;
	//! The multi-file reader options
	const MultiFileOptions &file_options;
	//! Buffer being used on sniffer
	shared_ptr<CSVBufferManager> buffer_manager;
	//! Information regarding columns that were set by user/query
	SetColumns set_columns;
	shared_ptr<CSVErrorHandler> error_handler;
	shared_ptr<CSVErrorHandler> detection_error_handler;
	//! Number of lines sniffed in this sniffer
	idx_t lines_sniffed;
	//! Whether the first lines of the file end with the line break of these options, or can end with it when it is
	//! inherited
	bool StartReadsWith(CSVStateMachineOptions machine_options, bool inherited) const;
	//! Replaces the line break of the options, which comes from another file, when it does not fit this file
	bool AdaptNewLine(DialectOptions &dialect) const;
	//! Sets the result options
	void SetResultOptions() const;
	//! If the first rows of this file have the given columns with the dialect of the first file
	bool DialectFitsSetColumns();
	//! If the given names stand behind the line that the scan would skip as the header of this file
	bool names_behind_header = false;
	//! If the scan takes the rows of the sample with this dialect, has_rows if there are rows behind the header
	bool ScanTakesRows(const DialectOptions &dialect, const bool has_rows = true) const;
	//! If the given columns told comments from rows in the first or in another sampled file
	bool TellsComments(const DialectOptions &first_file) const;
	//! The error for a first row that can be the header or data
	InvalidInputException HeaderUndecided(const string &row) const;
	//! If the rows of the sample have the given columns with this dialect, with errors ignored one line is enough
	bool ReadsSetColumns(const DialectOptions &dialect) const;
	//! If the scan would skip a row of this file as the header, which the dialect of the first file reads
	bool SkipsRowAsHeader(const DialectOptions &first_file) const;
	//! If the lines that were found in front of the first file, or its header, take a row of this one
	bool FoundLinesTakeRow(const DialectOptions &first_file) const;
	//! If quotes that are not those of the first file hold delimiters or line breaks of this one
	bool QuotesChangeRows(const DialectOptions &first_file) const;
	//! Takes this dialect of the first file with the line break of this one if the scan reads the rows with it
	bool TakesRowsWith(const DialectOptions &dialect);
	//! If the scan takes rows with more values than the one given column, another dialect would only find whole lines
	bool ScanTakesMoreValues();
	//! The same for the first file with quotes, which are set then
	bool TakesMoreValuesWithQuotes(const CSVStateMachine &quoted_machine, const idx_t found_lines);
	//! If only the header of this file has quotes, so that its rows are the same without them
	bool OnlyHeaderHasQuotes(const shared_ptr<CSVStateMachine> &quoted_machine) const;
	//! Takes the quotes of the first file, or double quotes, if they leave no fewer rows with the given columns
	void SetQuotesOfLaterFile(const CSVStateMachineOptions &first_file);
	//! If the comment that was guessed for the first file takes rows or text of this file
	bool FirstCommentTakesRows();
	//! If that comment goes, and the given names stand behind the line that the scan then skips as the header
	bool NamesBehindComment();
	//! Runs the full sniffer for a file that the dialect of the first file does not fit, returns if a dialect fits
	bool SniffLaterFile(const DialectOptions &first_file);

	//! ------------------------------------------------------//
	//! ----------------- Dialect Detection ----------------- //
	//! ------------------------------------------------------//
	//! First phase of auto detection: detect CSV dialect (i.e. delimiter, quote rules, etc)
	void DetectDialect();
	//! Functions called in the main DetectDialect(); function
	//! 1. Generates the search space candidates for the state machines
	void GenerateStateMachineSearchSpace(vector<unique_ptr<ColumnCountScanner>> &column_count_scanners,
	                                     const DialectCandidates &dialect_candidates);

	//! 2. Analyzes if a dialect candidate is a good candidate to be considered, if so, it adds it to the candidates
	void AnalyzeDialectCandidate(unique_ptr<ColumnCountScanner>, CandidateStats &stats,
	                             vector<unique_ptr<ColumnCountScanner>> &successful_candidates);
	//! If the quotes of a candidate do not change which lines "skip" leaves out
	bool SkipsLinesWithoutQuotes(const ColumnCountScanner &candidate) const;
	//! 3. Refine Candidates over remaining chunks, returns if one of them fits every chunk
	bool RefineCandidates();

	//! Checks if candidate still produces good values for the next chunk
	bool RefineCandidateNextChunk(ColumnCountScanner &candidate, const bool same_columns) const;

	//! If a guessed comment stands where it can be a part of a value in a given text column
	bool GuessedCommentTakesText(const ColumnCountResult &result, const bool first_chunk) const;

	//! If a guessed comment takes a line of the sample that has the given columns without it, or text of another line
	bool GuessedCommentTakesRows(const ColumnCountScanner &candidate, const CSVIterator &start,
	                             const bool skips_header) const;

	//! Compares the row behind the given number of lines with the given columns
	SetColumnsRow CompareWithSetColumns(const CSVStateMachine &state_machine, const idx_t lines_in_front,
	                                    const bool strict = true) const;

	//! ------------------------------------------------------//
	//! ------------------- Type Detection ------------------ //
	//! ------------------------------------------------------//
	//! Second phase of auto-detection: detect types, format template candidates
	//! ordered by descending specificity (~ from high to low)
	void DetectTypes();
	//! Change the date format for the type to the string
	//! Try to cast a string value to the specified sql type
	static void SetDateFormat(CSVStateMachine &candidate, const string &format_specifier,
	                          const LogicalTypeId &sql_type);

	//! Function that initialized the necessary variables used for date and timestamp detection
	void InitializeDateAndTimeStampDetection(CSVStateMachine &candidate, const string &separator,
	                                         const LogicalType &sql_type);
	//! Sets user defined date and time formats (if any)
	void SetUserDefinedDateTimeFormat(CSVStateMachine &candidate) const;
	//! Functions that performs detection for date and timestamp formats
	void DetectDateAndTimeStampFormats(CSVStateMachine &candidate, const LogicalType &sql_type, const string &separator,
	                                   const string_t &dummy_val);
	//! Sniffs the types from a data chunk
	void SniffTypes(DataChunk &data_chunk, CSVStateMachine &state_machine,
	                unordered_map<idx_t, vector<LogicalType>> &info_sql_types_candidates, idx_t start_idx_detection);

	//! Variables for Type Detection
	//! Format Candidates for Date and Timestamp Types
	const map<LogicalTypeId, vector<const char *>> format_template_candidates = {
	    {LogicalTypeId::DATE, {"%m-%d-%Y", "%m-%d-%y", "%d-%m-%Y", "%d-%m-%y", "%Y-%m-%d", "%y-%m-%d"}},
	    {LogicalTypeId::TIMESTAMP,
	     {"%Y-%m-%d %H:%M:%S.%f", "%m-%d-%Y %I:%M:%S %p", "%m-%d-%y %I:%M:%S %p", "%d-%m-%Y %H:%M:%S",
	      "%d-%m-%y %H:%M:%S", "%Y-%m-%d %H:%M:%S", "%y-%m-%d %H:%M:%S"}},
	};
	unordered_map<idx_t, vector<LogicalType>> best_sql_types_candidates_per_column_idx;
	map<LogicalTypeId, vector<string>> best_format_candidates;
	unique_ptr<StringValueScanner> best_candidate;
	vector<HeaderValue> best_header_row;
	//! Variable used for sniffing date and timestamp
	map<LogicalTypeId, DateTimestampSniffing> format_candidates;
	map<LogicalTypeId, DateTimestampSniffing> original_format_candidates;

	//! ------------------------------------------------------//
	//! ------------------ Type Refinement ------------------ //
	//! ------------------------------------------------------//
	void RefineTypes();
	bool TryCastVector(Vector &parse_chunk_col, idx_t size, const LogicalType &sql_type) const;
	vector<LogicalType> detected_types;
	//! If when finding a SQLNULL type in type detection we default it to varchar
	const bool default_null_to_varchar;
	//! ------------------------------------------------------//
	//! ------------------ Header Detection ----------------- //
	//! ------------------------------------------------------//
	void DetectHeader();
	static bool DetectHeaderWithSetColumn(ClientContext &context, vector<HeaderValue> &best_header_row,
	                                      const SetColumns &set_columns, CSVReaderOptions &options,
	                                      const DialectOptions &dialect_options, const bool strict);
	static vector<Identifier>
	DetectHeaderInternal(ClientContext &context, vector<HeaderValue> &best_header_row, CSVStateMachine &state_machine,
	                     const SetColumns &set_columns,
	                     unordered_map<idx_t, vector<LogicalType>> &best_sql_types_candidates_per_column_idx,
	                     CSVReaderOptions &options, const MultiFileOptions &file_options,
	                     CSVErrorHandler &error_handler);
	vector<Identifier> names;
	//! If the file only has a header
	bool single_row_file = false;

	//! ------------------------------------------------------//
	//! ------------------ Type Replacement ----------------- //
	//! ------------------------------------------------------//
	void ReplaceTypes();
	vector<bool> manually_set;
};

} // namespace duckdb
