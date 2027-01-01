#include "duckdb/execution/operator/csv_scanner/sniffer/csv_sniffer.hpp"
#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/common/types/value.hpp"

namespace duckdb {

CSVSniffer::CSVSniffer(CSVReaderOptions &options_p, const MultiFileOptions &file_options,
                       shared_ptr<CSVBufferManager> buffer_manager_p, CSVStateMachineCache &state_machine_cache_p,
                       bool default_null_to_varchar_p)
    : state_machine_cache(state_machine_cache_p), options(options_p), file_options(file_options),
      buffer_manager(std::move(buffer_manager_p)), lines_sniffed(0),
      default_null_to_varchar(default_null_to_varchar_p) {
	// Initialize Format Candidates
	for (const auto &format_template : format_template_candidates) {
		auto &logical_type = format_template.first;
		best_format_candidates[logical_type].clear();
	}
	// Initialize max columns found to either 0, or however many were set
	max_columns_found = set_columns.Size();
	error_handler = make_shared_ptr<CSVErrorHandler>(options.ignore_errors.GetValue());
	detection_error_handler = make_shared_ptr<CSVErrorHandler>(true);
	if (options.columns_set) {
		set_columns = SetColumns(&options.sql_type_list, &options.name_list);
	}
}

template <class T>
void MatchAndReplace(CSVOption<T> &original, CSVOption<T> &sniffed, const string &name, string &error) {
	if (original.IsSetByUser()) {
		// We verify that the user input matches the sniffed value
		if (original != sniffed) {
			error += "CSV Sniffer: Sniffer detected value different than the user input for the " + name;
			error += " options \n Set: " + original.FormatValue() + ", Sniffed: " + sniffed.FormatValue() + "\n";
		}
	} else {
		// We replace the value of original with the sniffed value
		original.Set(sniffed.GetValue(), false);
	}
}

void MatchAndReplaceUserSetVariables(DialectOptions &original, DialectOptions &sniffed, string &error, bool found_date,
                                     bool found_timestamp) {
	MatchAndReplace(original.header, sniffed.header, "Header", error);
	if (sniffed.state_machine_options.new_line.GetValue() != NewLineIdentifier::NOT_SET) {
		// Is sniffed line is not set (e.g., single-line file) , we don't try to replace and match.
		MatchAndReplace(original.state_machine_options.new_line, sniffed.state_machine_options.new_line, "New Line",
		                error);
	}
	MatchAndReplace(original.skip_rows, sniffed.skip_rows, "Skip Rows", error);
	MatchAndReplace(original.state_machine_options.delimiter, sniffed.state_machine_options.delimiter, "Delimiter",
	                error);
	MatchAndReplace(original.state_machine_options.quote, sniffed.state_machine_options.quote, "Quote", error);
	MatchAndReplace(original.state_machine_options.escape, sniffed.state_machine_options.escape, "Escape", error);
	MatchAndReplace(original.state_machine_options.comment, sniffed.state_machine_options.comment, "Comment", error);
	if (found_date) {
		MatchAndReplace(original.date_format[LogicalTypeId::DATE], sniffed.date_format[LogicalTypeId::DATE],
		                "Date Format", error);
	}
	if (found_timestamp) {
		MatchAndReplace(original.date_format[LogicalTypeId::TIMESTAMP], sniffed.date_format[LogicalTypeId::TIMESTAMP],
		                "Timestamp Format", error);
	}
}
// Set the CSV Options in the reference
void CSVSniffer::SetResultOptions() const {
	bool found_date = false;
	bool found_timestamp = false;
	for (auto &type : detected_types) {
		if (type == LogicalType::DATE) {
			found_date = true;
		} else if (type == LogicalType::TIMESTAMP) {
			found_timestamp = true;
		}
	}
	MatchAndReplaceUserSetVariables(options.dialect_options, best_candidate->GetStateMachine().dialect_options,
	                                options.sniffer_user_mismatch_error, found_date, found_timestamp);
	options.dialect_options.num_cols = best_candidate->GetStateMachine().dialect_options.num_cols;
	options.dialect_options.rows_until_header = best_candidate->GetStateMachine().dialect_options.rows_until_header;
	options.dialect_options.has_comments = best_candidate->GetStateMachine().dialect_options.has_comments;
	options.dialect_options.header_undecided = best_candidate->GetStateMachine().dialect_options.header_undecided;
}

bool CSVSniffer::StartReadsWith(CSVStateMachineOptions machine_options, const bool inherited) const {
	// Text behind a closing quote says nothing about the line break
	machine_options.allow_unescaped_quotes = true;
	const CSVStateMachine state_machine(options, machine_options, state_machine_cache);
	CSVStates states;
	states.Initialize();
	const bool toggle_quotes = machine_options.ToggleQuotes();
	const bool pair = machine_options.new_line == NewLineIdentifier::CARRY_ON;
	const char line_break = machine_options.new_line == NewLineIdentifier::SINGLE_R ? '\r' : '\n';
	char previous = '\0';
	bool decides = false;
	bool found = false;
	bool found_other = false;
	bool certain = false;
	const idx_t max_line_size = MaxValue(options.maximum_line_size.GetValue(), CSVReaderOptions::max_line_size_default);
	const idx_t look_size = 2 * max_line_size;
	idx_t line_size = 0;
	idx_t seen = 0;
	for (idx_t buffer_idx = 0;; buffer_idx++) {
		const auto buffer = buffer_manager->GetBuffer(buffer_idx);
		if (!buffer) {
			break;
		}
		idx_t pos = 0;
		if (buffer_idx == 0) {
			StringUtil::SkipBOM(buffer->Ptr(), buffer->actual_size, pos);
		}
		for (; pos < buffer->actual_size; pos++, seen++) {
			// A line break can have a second character
			if (seen > look_size || (seen == look_size && !StringUtil::CharacterIsNewline(previous))) {
				// With the wrong line break an open quote goes on over the lines
				return line_size <= max_line_size && (found || inherited);
			}
			const char c = buffer->Ptr()[pos];
			state_machine.Transition(states, c);
			if (states.IsInvalid()) {
				return false;
			}
			line_size = states.IsCurrentNewRow() ? 0 : line_size + 1;
			if (certain) {
				// The character behind the line break is valid as well
				return true;
			}
			if (states.IsState(CSVState::RECORD_SEPARATOR)) {
				const bool fits = c == line_break && (previous == '\r') == pair;
				found |= fits;
				found_other |= !fits;
				certain = decides && fits;
			} else if (!StringUtil::CharacterIsNewline(c)) {
				if (inherited && pair && decides && previous == '\r') {
					// In front of a quote the lone carriage return of another file is no invalid state
					return false;
				}
				// A comment ends with any line break, and an open quote can hold the one of another file
				decides = !states.IsComment() && !states.EndsInsideQuotes(toggle_quotes);
			}
			previous = c;
		}
	}
	// The row of a quote that is still open at the end of the file ends with another line break
	return found || (inherited && !found_other && !states.EndsInsideQuotes(toggle_quotes));
}

bool CSVSniffer::AdaptNewLine(DialectOptions &dialect) const {
	auto &machine_options = dialect.state_machine_options;
	const auto inherited = machine_options.new_line.GetValue();
	if (machine_options.new_line.IsSetByUser() || machine_options.new_line_terminators.IsSetByUser()) {
		return false;
	}
	auto quoted_options = machine_options;
	auto plain_options = machine_options;
	if (!machine_options.quote.IsSetByUser()) {
		if (machine_options.quote == '\0') {
			// A first file without quotes does not tell that this file has none
			quoted_options.quote.Set('\"', false);
			quoted_options.escape.Set('\"', false);
		}
		// A quote that does not end is none
		plain_options.quote.Set('\0', false);
		plain_options.escape.Set('\0', false);
	}
	for (auto look_options : {quoted_options, plain_options}) {
		for (const auto new_line :
		     {inherited, NewLineIdentifier::CARRY_ON, NewLineIdentifier::SINGLE_N, NewLineIdentifier::SINGLE_R}) {
			look_options.new_line.Set(new_line, false);
			if (StartReadsWith(look_options, new_line == inherited)) {
				machine_options.new_line.Set(new_line, false);
				return new_line != inherited;
			}
		}
	}
	return false;
}

bool CSVSniffer::DialectFitsSetColumns() {
	if (options.ignore_errors.GetValue()) {
		// The scan ignores the lines that do not fit, with other line ends these are all lines
		return !AdaptNewLine(options.dialect_options) && ReadsSetColumns(options.dialect_options);
	}
	const bool null_padding = options.null_padding.GetValue();
	auto machine_options = options.dialect_options.state_machine_options;
	// A first file without quotes does not tell that this file has none
	const bool quote_unknown = !machine_options.quote.IsSetByUser() && machine_options.quote == '\0';
	if (quote_unknown) {
		machine_options.quote.Set('\"', false);
	}
	auto state_machine = make_shared_ptr<CSVStateMachine>(options, machine_options, state_machine_cache);
	auto &skip_rows = options.dialect_options.skip_rows;
	// Lines to skip that were found in the first file can be rows of this one, so they are read as well
	const idx_t found_lines = skip_rows.IsSetByUser() ? 0 : skip_rows.GetValue();
	const auto start = BaseScanner::SkipCSVRows(buffer_manager, state_machine, skip_rows.GetValue() - found_lines);
	ColumnCountScanner count_scanner(buffer_manager, state_machine, detection_error_handler,
	                                 CSVReaderOptions::sniff_size, start);
	auto &rows = count_scanner.ParseChunk();
	if (rows.error) {
		return false;
	}
	const bool comment_guessed = !machine_options.comment.IsSetByUser();
	const bool single_column = set_columns.Size() == 1;
	bool expect_header = options.dialect_options.header.GetValue();
	bool single_header = false;
	bool found_row = false;
	bool more_values = false;
	bool fewer_values = false;
	idx_t line = 0;
	for (idx_t i = 0; i < rows.result_position; i++) {
		auto &row = rows[i];
		if (comment_guessed && (row.is_comment || row.is_mid_comment)) {
			// The comment was guessed for the first file, here it can start a value
			return false;
		}
		if (row.is_comment) {
			continue;
		}
		const bool has_columns =
		    !set_columns.IsCandidateUnacceptable(row.number_of_columns, false, false, row.last_value_always_empty);
		const idx_t row_line = line + row.empty_lines;
		line++;
		if (row_line < found_lines) {
			if (has_columns && CompareWithSetColumns(*state_machine, skip_rows.GetValue()) != SetColumnsRow::NAMES) {
				// The scan would skip a row
				return false;
			}
			continue;
		}
		if (expect_header) {
			// The scan skips the header without a check, but an empty line or a single value is none
			single_header = row.number_of_columns == 1 && !single_column;
			if (!has_columns && row_line == found_lines && i + 1 < rows.result_position) {
				const idx_t next_line = skip_rows.GetValue() + 1 + rows[i + 1].empty_lines - row.empty_lines;
				names_behind_header = CompareWithSetColumns(*state_machine, next_line) == SetColumnsRow::NAMES;
			}
			if (names_behind_header || row_line > found_lines || (single_header && !null_padding)) {
				return false;
			}
			expect_header = false;
			continue;
		}
		// The scan takes an empty value behind the last column in any row
		const bool fits =
		    !set_columns.IsCandidateUnacceptable(row.number_of_columns, false, false, row.last_value_empty);
		const bool has_more_values = !fits && row.number_of_columns > set_columns.Size();
		const bool has_fewer_values = !fits && !has_more_values;
		// The scan pads short rows, but then a single value above other rows is a title
		if (null_padding ? single_header && row.number_of_columns > 1 : has_fewer_values) {
			return false;
		}
		more_values |= has_more_values;
		fewer_values |= has_fewer_values;
		found_row = true;
	}
	if (quote_unknown && count_scanner.ever_quoted) {
		// Rows that only fit with padding, or with other line ends, tell nothing about the quotes
		auto dialect = options.dialect_options;
		return found_row && !fewer_values && !AdaptNewLine(dialect) && !FoundLinesTakeRow(dialect) &&
		       (more_values ? TakesMoreValuesWithQuotes(*state_machine, found_lines)
		                    : OnlyHeaderHasQuotes(state_machine));
	}
	if (more_values && !null_padding) {
		auto dialect = options.dialect_options;
		AdaptNewLine(dialect);
		return !FoundLinesTakeRow(dialect) && TakesRowsWith(dialect);
	}
	// Other line ends than those of the first file leave no row to read
	return found_row || !AdaptNewLine(options.dialect_options);
}

bool CSVSniffer::TakesMoreValuesWithQuotes(const CSVStateMachine &quoted_machine, const idx_t found_lines) {
	auto &dialect = options.dialect_options;
	const auto row = CompareWithSetColumns(quoted_machine, dialect.skip_rows.GetValue());
	const bool finds_header = row == SetColumnsRow::NAMES || (found_lines == 0 && row == SetColumnsRow::TEXT);
	const bool can_skip_row = found_lines > 0 || (dialect.header.GetValue() && !dialect.header.IsSetByUser());
	if (can_skip_row && !finds_header && !ScanTakesRows(dialect)) {
		// Without the quotes the scan gives an error, with them it would skip a row
		return false;
	}
	const auto first_options = dialect.state_machine_options;
	SetQuotesOfLaterFile(first_options);
	if (ScanTakesRows(dialect)) {
		return true;
	}
	dialect.state_machine_options = first_options;
	return false;
}

bool CSVSniffer::FoundLinesTakeRow(const DialectOptions &first_file) const {
	if (first_file.skip_rows.IsSetByUser() || first_file.skip_rows.GetValue() == 0) {
		return false;
	}
	auto machine_options = first_file.state_machine_options;
	if (!machine_options.quote.IsSetByUser() && machine_options.quote == '\0') {
		machine_options.quote.Set('\"', false);
	}
	auto machine = make_shared_ptr<CSVStateMachine>(options, machine_options, state_machine_cache);
	const idx_t found_lines = first_file.skip_rows.GetValue();
	const idx_t lines_in_front = found_lines + first_file.header.GetValue();
	ColumnCountScanner scanner(buffer_manager, machine, detection_error_handler, lines_in_front, {});
	auto &rows = scanner.ParseChunk();
	vector<idx_t> lines;
	bool has_columns = false;
	idx_t line = 0;
	for (idx_t i = 0; i < rows.result_position; i++) {
		if (rows[i].is_comment) {
			continue;
		}
		const idx_t row_line = line + rows[i].empty_lines;
		line++;
		if (row_line >= lines_in_front) {
			break;
		}
		lines.push_back(row_line);
		has_columns |= set_columns.Size() > 1 && row_line < found_lines &&
		               !set_columns.IsCandidateUnacceptable(rows[i].number_of_columns, false, false,
		                                                    rows[i].last_value_always_empty);
	}
	if (lines.empty() || CompareWithSetColumns(*machine, lines.back()) == SetColumnsRow::NAMES) {
		// There is no row in front of the given names
		return false;
	}
	if (has_columns) {
		return true;
	}
	for (const auto row_line : lines) {
		const auto row = CompareWithSetColumns(*machine, row_line);
		if (row == SetColumnsRow::NAMES || row == SetColumnsRow::VALUES) {
			// A row, or the given names with a line behind them
			return true;
		}
	}
	return false;
}

bool CSVSniffer::QuotesChangeRows(const DialectOptions &first_file) const {
	auto &first_options = first_file.state_machine_options;
	const auto scan_rows = [&](const CSVStateMachineOptions &machine_options) {
		auto machine = make_shared_ptr<CSVStateMachine>(options, machine_options, state_machine_cache);
		const auto start = BaseScanner::SkipCSVRows(buffer_manager, machine, first_file.skip_rows.GetValue());
		auto scanner = make_uniq<ColumnCountScanner>(buffer_manager, machine, detection_error_handler,
		                                             CSVReaderOptions::sniff_size, start);
		scanner->ParseChunk();
		return scanner;
	};
	const auto buffer = buffer_manager->GetBuffer(0);
	for (const char quote : {'\"', '\''}) {
		if (first_options.quote.IsSetByUser() || first_options.quote == quote ||
		    (buffer->is_last_buffer && !memchr(buffer->Ptr(), quote, buffer->actual_size))) {
			continue;
		}
		auto quoted_options = first_options;
		quoted_options.quote.Set(quote, false);
		quoted_options.escape.Set(quote, false);
		const auto first_scan = scan_rows(first_options);
		const auto quoted_scan = scan_rows(quoted_options);
		auto &first_rows = first_scan->GetResult();
		auto &rows = quoted_scan->GetResult();
		const auto first_end = first_scan->GetIteratorPosition();
		const auto end = quoted_scan->GetIteratorPosition();
		bool changes = rows.result_position != first_rows.result_position || end.buffer_idx != first_end.buffer_idx ||
		               end.buffer_pos != first_end.buffer_pos;
		for (idx_t i = 0; i < rows.result_position && !changes; i++) {
			changes = rows[i].number_of_columns != first_rows[i].number_of_columns;
		}
		if (changes && !rows.error && quoted_scan->ever_quoted) {
			return true;
		}
	}
	return false;
}

bool CSVSniffer::TakesRowsWith(const DialectOptions &dialect) {
	if (QuotesChangeRows(dialect) || !ScanTakesRows(dialect)) {
		return false;
	}
	options.dialect_options = dialect;
	return true;
}

bool CSVSniffer::ScanTakesMoreValues() {
	if (set_columns.Size() != 1 || names_behind_header || options.ignore_errors.GetValue()) {
		return false;
	}
	auto dialect = options.dialect_options;
	const bool other_new_line = AdaptNewLine(dialect);
	auto machine = make_shared_ptr<CSVStateMachine>(options, dialect.state_machine_options, state_machine_cache);
	const idx_t lines_in_front = dialect.skip_rows.GetValue() + dialect.header.GetValue();
	if (dialect.header.GetValue() && CompareWithSetColumns(*machine, lines_in_front) == SetColumnsRow::NAMES) {
		// The scan would read the names as a row
		return false;
	}
	const auto start = BaseScanner::SkipCSVRows(buffer_manager, machine, dialect.skip_rows.GetValue());
	ColumnCountScanner scanner(buffer_manager, machine, detection_error_handler, CSVReaderOptions::sniff_size, start);
	auto &rows = scanner.ParseChunk();
	bool expect_header = dialect.header.GetValue();
	bool empty_header = false;
	bool more_values = false;
	for (idx_t i = 0; i < rows.result_position; i++) {
		if (rows[i].is_comment) {
			continue;
		}
		empty_header |= expect_header && rows[i].empty_lines > 0;
		more_values |= (!expect_header || empty_header) &&
		               set_columns.IsCandidateUnacceptable(rows[i].number_of_columns, false, false,
		                                                   rows[i].last_value_always_empty);
		expect_header = false;
	}
	// Whole lines fit a text column, with the line break of the first file only that file tells the delimiter
	const bool is_text = (*set_columns.types)[0].id() == LogicalTypeId::VARCHAR;
	if (!more_values || rows.error || (is_text && other_new_line && empty_header)) {
		return false;
	}
	return ((is_text && !other_new_line) || !FoundLinesTakeRow(dialect)) && TakesRowsWith(dialect);
}

bool CSVSniffer::OnlyHeaderHasQuotes(const shared_ptr<CSVStateMachine> &quoted_machine) const {
	auto &dialect = options.dialect_options;
	if (!dialect.header.GetValue()) {
		return false;
	}
	auto plain_machine = make_shared_ptr<CSVStateMachine>(options, dialect.state_machine_options, state_machine_cache);
	const idx_t lines_in_front = dialect.skip_rows.GetValue() + 1;
	const auto plain_pos = BaseScanner::SkipCSVRows(buffer_manager, plain_machine, lines_in_front).pos;
	const auto start = BaseScanner::SkipCSVRows(buffer_manager, quoted_machine, lines_in_front);
	if (start.done || start.pos.buffer_idx != plain_pos.buffer_idx || start.pos.buffer_pos != plain_pos.buffer_pos) {
		// The quotes hold a line break, or the scan finds no row behind lines with other line ends
		return false;
	}
	ColumnCountScanner scanner(buffer_manager, quoted_machine, detection_error_handler, CSVReaderOptions::sniff_size,
	                           start);
	scanner.ParseChunk();
	return !scanner.ever_quoted;
}

void CSVSniffer::SetQuotesOfLaterFile(const CSVStateMachineOptions &first_file) {
	auto &later_file = options.dialect_options.state_machine_options;
	auto quoted_options = later_file;
	// Behind the sample an open quote gives an error, with ignore_errors it would take rows
	bool has_quotes = first_file.quote != '\0' && !options.ignore_errors.GetValue();
	quoted_options.quote.Set(has_quotes ? first_file.quote.GetValue() : '\"', false);
	quoted_options.escape.Set(has_quotes ? first_file.escape.GetValue() : '\"', false);
	const auto buffer = buffer_manager->GetBuffer(0);
	if (later_file.quote.IsSetByUser() || later_file.escape.IsSetByUser() || later_file.quote != '\0' ||
	    (buffer->is_last_buffer && !memchr(buffer->Ptr(), quoted_options.quote.GetValue(), buffer->actual_size))) {
		return;
	}
	bool more_values = false;
	const auto count_rows = [&](const CSVStateMachineOptions &machine_options, const bool is_quoted) {
		auto machine = make_shared_ptr<CSVStateMachine>(options, machine_options, state_machine_cache);
		const auto start =
		    BaseScanner::SkipCSVRows(buffer_manager, machine, options.dialect_options.skip_rows.GetValue());
		ColumnCountScanner scan(buffer_manager, machine, detection_error_handler, CSVReaderOptions::sniff_size, start);
		idx_t count = 1;
		for (idx_t chunk = 0; chunk < options.sample_size_chunks && !scan.FinishedFile(); chunk++) {
			auto &rows = scan.ParseChunk();
			if (rows.error) {
				return idx_t(0);
			}
			for (idx_t i = 0; i < rows.result_position; i++) {
				const bool fits = !set_columns.IsCandidateUnacceptable(rows[i].number_of_columns, false, false,
				                                                       rows[i].last_value_always_empty);
				const bool has_more_values = !fits && rows[i].number_of_columns > set_columns.Size();
				// Rows with more values count if they stay next to the quotes
				more_values |= is_quoted && has_more_values;
				count += fits || (has_more_values && more_values);
			}
		}
		has_quotes |= scan.ever_quoted;
		return count;
	};
	const idx_t quoted_rows = count_rows(quoted_options, true);
	if (has_quotes && quoted_rows >= count_rows(later_file, false)) {
		later_file = quoted_options;
	}
}

bool CSVSniffer::FirstCommentTakesRows() {
	auto machine_options = options.dialect_options.state_machine_options;
	const auto buffer = buffer_manager->GetBuffer(0);
	const char comment = machine_options.comment.GetValue();
	if (options.ignore_errors.GetValue() || machine_options.comment.IsSetByUser() || comment == '\0' ||
	    (buffer->is_last_buffer && !memchr(buffer->Ptr(), comment, buffer->actual_size))) {
		return false;
	}
	auto comment_machine = make_shared_ptr<CSVStateMachine>(options, machine_options, state_machine_cache);
	comment_machine->dialect_options.skip_rows = options.dialect_options.skip_rows;
	machine_options.comment.Set('\0', false);
	auto plain_machine = make_shared_ptr<CSVStateMachine>(options, machine_options, state_machine_cache);
	auto &skip_rows = options.dialect_options.skip_rows;
	const auto start =
	    BaseScanner::SkipCSVRows(buffer_manager, plain_machine, skip_rows.IsSetByUser() ? skip_rows.GetValue() : 0);
	const ColumnCountScanner scanner(buffer_manager, comment_machine, detection_error_handler, 1, start);
	return GuessedCommentTakesRows(scanner, start, options.dialect_options.header.GetValue());
}

bool CSVSniffer::NamesBehindComment() {
	auto machine_options = options.dialect_options.state_machine_options;
	machine_options.comment.Set('\0', false);
	const CSVStateMachine plain_machine(options, machine_options, state_machine_cache);
	const idx_t names_line = options.dialect_options.skip_rows.GetValue() + 1;
	return options.dialect_options.header.GetValue() && !options.ignore_errors.GetValue() &&
	       CompareWithSetColumns(plain_machine, names_line) == SetColumnsRow::NAMES && FirstCommentTakesRows();
}

bool CSVSniffer::ReadsSetColumns(const DialectOptions &dialect) const {
	const bool ignore_errors = options.ignore_errors.GetValue();
	const bool null_padding = options.null_padding.GetValue();
	auto machine = make_shared_ptr<CSVStateMachine>(options, dialect.state_machine_options, state_machine_cache);
	const idx_t header_lines = !ignore_errors && dialect.header.GetValue();
	const auto start = BaseScanner::SkipCSVRows(buffer_manager, machine, dialect.skip_rows.GetValue() + header_lines);
	ColumnCountScanner scan(buffer_manager, machine, detection_error_handler, 1, start);
	bool found_row = false;
	bool found_error = false;
	bool is_rest = false;
	bool more_values = false;
	bool fewer_values = false;
	for (idx_t line = 0; !scan.FinishedFile() && !(ignore_errors && found_row); line++) {
		if (line / CSVReaderOptions::sniff_size >= options.sample_size_chunks) {
			break;
		}
		auto &row = scan.ParseChunk();
		if (row.error) {
			if (!ignore_errors || !scan.states.IsInvalid()) {
				// A line that is too long tells nothing
				return ignore_errors;
			}
			// The scan ignores this line and goes on behind it
			row.error = false;
			found_error = true;
			is_rest = true;
			continue;
		}
		if (row.result_position == 0) {
			break;
		}
		if (!is_rest && !row[0].is_comment) {
			found_row = null_padding || !set_columns.IsCandidateUnacceptable(row[0].number_of_columns, false, false,
			                                                                 row[0].last_value_always_empty);
			if (!found_row && !ignore_errors) {
				return false;
			}
			// A row with more values is taken or ignored by the scan, one of another dialect has fewer
			const bool has_more_values = row[0].number_of_columns > set_columns.Size();
			more_values |= !found_row && has_more_values;
			fewer_values |= !found_row && !has_more_values;
		}
		is_rest = false;
	}
	if (found_row || (ignore_errors && scan.ever_quoted && !found_error)) {
		// Quotes around a single value show that the scan ignores no row of another dialect
		return true;
	}
	if (!more_values || fewer_values || FoundLinesTakeRow(dialect) || QuotesChangeRows(dialect)) {
		return false;
	}
	auto quoted_dialect = dialect;
	auto &quoted_options = quoted_dialect.state_machine_options;
	if (!quoted_options.quote.IsSetByUser() && quoted_options.quote == '\0') {
		// The quotes of this file are not known yet
		quoted_options.quote.Set('\"', false);
	}
	return ScanTakesRows(quoted_dialect, false);
}

bool CSVSniffer::TellsComments(const DialectOptions &first_file) const {
	auto &comment = first_file.state_machine_options.comment;
	const bool has_comments =
	    (comment != '\0' && !comment.IsSetByUser()) || first_file.has_comments || options.sampled_comments;
	return has_comments && set_columns.Size() > 1 && !options.ignore_errors.GetValue();
}

InvalidInputException CSVSniffer::HeaderUndecided(const string &row) const {
	return InvalidInputException("Error when sniffing file \"%s\".\n%s can be the header or data.\nPossible fixes:\n"
	                             "* Set header (header = true) if your CSV has a header, or (header = false) if it "
	                             "doesn't",
	                             options.file_path, row);
}

bool CSVSniffer::SkipsRowAsHeader(const DialectOptions &first_file) const {
	auto &later_file = options.dialect_options;
	auto &later_options = later_file.state_machine_options;
	auto &first_options = first_file.state_machine_options;
	auto &comment = first_options.comment;
	const idx_t given_skip = first_file.skip_rows.IsSetByUser() ? first_file.skip_rows.GetValue() : 0;
	const bool below_comment = later_file.rows_until_header > given_skip;
	if (!later_file.header.GetValue() ||
	    (later_file.skip_rows.GetValue() <= first_file.skip_rows.GetValue() && (!below_comment || comment != '\0'))) {
		return false;
	}
	const CSVStateMachine machine(options, later_options, state_machine_cache);
	const auto row = CompareWithSetColumns(machine, later_file.skip_rows.GetValue());
	const bool tells_comments = TellsComments(first_file);
	if (row != SetColumnsRow::TEXT) {
		// Next to comments, a row that can be both is the header if the user says so
		const bool is_given = later_file.header_undecided && later_file.header.IsSetByUser() && tells_comments;
		return row != SetColumnsRow::NAMES && !is_given;
	}
	const bool has_comments = tells_comments || (later_file.has_comments && file_options.maximum_sample_files > 1);
	// With errors ignored one line is enough, and a last line fits with any line end
	const bool can_fit = options.ignore_errors.GetValue() ? later_options.new_line == first_options.new_line
	                                                      : set_columns.Size() == 1 || !has_comments;
	if (!can_fit || !ReadsSetColumns(first_file)) {
		// The dialect of the first file would read other names as a row, or it does not fit
		const string set_comment =
		    comment.IsSetByUser() ? "" : "\n* Set comment (e.g., comment='#') to read it as the header";
		throw InvalidInputException(
		    "Error when sniffing file \"%s\".\nIt starts with other lines than the first file, and its first row of "
		    "text can be the header or data.\nPossible fixes:%s\n* Read the file on its own",
		    options.file_path, set_comment);
	}
	return true;
}

AdaptiveSnifferResult CSVSniffer::MinimalSniff() {
	// Return Types detected
	vector<LogicalType> return_types;
	// Column Names detected
	buffer_manager->sniffing = true;
	constexpr idx_t result_size = STANDARD_VECTOR_SIZE;

	auto state_machine =
	    make_shared_ptr<CSVStateMachine>(options, options.dialect_options.state_machine_options, state_machine_cache);
	ColumnCountScanner count_scanner(buffer_manager, state_machine, error_handler, result_size);
	auto &sniffed_column_counts = count_scanner.ParseChunk();
	if (sniffed_column_counts.result_position == 0) {
		// The file is an empty file, we just return
		return {{}, {}, false};
	}

	state_machine->dialect_options.num_cols = sniffed_column_counts[0].number_of_columns;
	options.dialect_options.num_cols = sniffed_column_counts[0].number_of_columns;

	// First figure out the number of columns on this configuration
	auto scanner = count_scanner.UpgradeToStringValueScanner();
	scanner->error_handler->SetIgnoreErrors(true);
	// Parse chunk and read csv with info candidate
	auto &data_chunk = scanner->ParseChunk().ToChunk();
	idx_t start_row = 0;
	const bool should_skip_header =
	    !options.dialect_options.header.IsSetByUser() || options.dialect_options.header.GetValue();
	if (sniffed_column_counts.result_position > 1 && should_skip_header) {
		// Skip the potential header when detecting types
		start_row = 1;
	}

	// Gather Types
	for (idx_t i = 0; i < state_machine->dialect_options.num_cols; i++) {
		best_sql_types_candidates_per_column_idx[i] = state_machine->options.auto_type_candidates;
	}
	SniffTypes(data_chunk, *state_machine, best_sql_types_candidates_per_column_idx, start_row);

	// Possibly Gather Header
	vector<HeaderValue> potential_header;
	if (data_chunk.size() > 0) {
		for (idx_t col_idx = 0; col_idx < data_chunk.ColumnCount(); col_idx++) {
			auto &cur_vector = data_chunk.data[col_idx];
			const auto vector_data = FlatVector::GetData<string_t>(cur_vector);
			auto &validity = FlatVector::ValidityMutable(cur_vector);
			HeaderValue val;
			if (validity.RowIsValid(0)) {
				val = HeaderValue(vector_data[0]);
			}
			potential_header.emplace_back(val);
		}
	}

	auto names = DetectHeaderInternal(buffer_manager->context, potential_header, *state_machine, set_columns,
	                                  best_sql_types_candidates_per_column_idx, options, file_options, *error_handler);

	for (idx_t column_idx = 0; column_idx < best_sql_types_candidates_per_column_idx.size(); column_idx++) {
		LogicalType d_type = best_sql_types_candidates_per_column_idx[column_idx].back();
		if (best_sql_types_candidates_per_column_idx[column_idx].size() == options.auto_type_candidates.size()) {
			d_type = LogicalType::VARCHAR;
		}
		detected_types.push_back(d_type);
	}
	return {detected_types, names, sniffed_column_counts.result_position > 1};
}

bool CSVSniffer::ScanTakesRows(const DialectOptions &dialect, const bool has_rows) const {
	auto machine = make_shared_ptr<CSVStateMachine>(options, dialect.state_machine_options, state_machine_cache);
	machine->dialect_options.num_cols = set_columns.Size();
	const idx_t lines_in_front = dialect.skip_rows.GetValue() + dialect.header.GetValue();
	const auto start = BaseScanner::SkipCSVRows(buffer_manager, machine, lines_in_front);
	if (start.done) {
		return !has_rows;
	}
	const bool ignore_errors = options.ignore_errors.GetValue();
	StringValueScanner scanner(0U, buffer_manager, machine, make_shared_ptr<CSVErrorHandler>(ignore_errors), nullptr,
	                           true, start, CSVReaderOptions::sniff_size);
	bool converts = true;
	try {
		auto &rows = scanner.ParseChunk().ToChunk();
		for (idx_t row = 0; row < rows.size(); row++) {
			converts = true;
			for (idx_t col = 0; col < set_columns.Size() && converts; col++) {
				const auto &value = FlatVector::GetData<string_t>(rows.data[col])[row];
				converts = !FlatVector::Validity(rows.data[col]).RowIsValid(row) ||
				           CanYouCastIt(buffer_manager->context, value, (*set_columns.types)[col], dialect, false,
				                        options.decimal_separator[0], options.thousands_separator, false, false);
			}
			if (converts == ignore_errors) {
				// With ignored errors one row that converts is enough
				break;
			}
		}
	} catch (const InvalidInputException &) {
		// A row has other columns, or the scan cannot read it
		return false;
	}
	return converts;
}

bool CSVSniffer::SniffLaterFile(const DialectOptions &first_file) {
	options.needs_own_dialect = true;
	AdaptNewLine(options.dialect_options);
	for (auto &format : options.dialect_options.date_format) {
		if (!format.second.IsSetByUser() && !format.second.GetValue().Empty()) {
			// The dates of all files have the format that was found for the first one
			format.second.Set(format.second.GetValue());
		}
	}
	const auto line_ends = options.dialect_options.state_machine_options.new_line;
	bool found_dialect = true;
	ErrorData sniffing_error;
	try {
		SniffCSV();
	} catch (const InvalidInputException &ex) {
		sniffing_error = ErrorData(ex);
		if (names_behind_header) {
			// The scan would read the names as a row
			throw;
		}
		found_dialect = false;
	}
	const bool undecided = options.dialect_options.header_undecided;
	if (found_dialect && !first_file.header.IsSetByUser() && (undecided || first_file.header_undecided) &&
	    (TellsComments(first_file) || !ScanTakesRows(first_file, false))) {
		throw HeaderUndecided(undecided ? "Its first row" : "The first row of the first file");
	}
	options.dialect_options.date_format = first_file.date_format;
	auto &header = options.dialect_options.header;
	const idx_t header_line = options.dialect_options.skip_rows.GetValue();
	if (found_dialect && !header.IsSetByUser() && header.GetValue() != first_file.header.GetValue() &&
	    header_line >= first_file.skip_rows.GetValue()) {
		// Only one of the two files seems to have a header, the given names tell if this one does
		const CSVStateMachine machine(options, options.dialect_options.state_machine_options, state_machine_cache);
		// With a single column, an empty line in the place of the header is no value
		const bool is_empty = header_line == first_file.skip_rows.GetValue() && best_header_row.size() == 1 &&
		                      best_header_row[0].IsNull();
		header.Set(is_empty || CompareWithSetColumns(machine, header_line) == SetColumnsRow::NAMES, false);
	}
	const bool skips_row = found_dialect && SkipsRowAsHeader(first_file);
	if (skips_row && options.ignore_errors.GetValue()) {
		// The scan would not tell about the row
		header = false;
	} else if (!found_dialect || skips_row) {
		// The dialect of the first file stays, the scan reports the rows that do not have the given columns
		found_dialect = false;
		options.dialect_options = first_file;
		options.dialect_options.state_machine_options.new_line = line_ends;
		if (buffer_manager->file_handle->compression_type != FileCompressionType::UNCOMPRESSED) {
			buffer_manager->ResetBufferManager();
		}
		buffer_manager->sniffing = false;
		if (sniffing_error.HasError() && NamesBehindComment()) {
			// The scan would skip the comment line as the header, and read the names as a row
			sniffing_error.Throw();
		}
	}
	return found_dialect;
}

SnifferResult CSVSniffer::AdaptiveSniff(const CSVSchema &file_schema) {
	if (set_columns.IsSet()) {
		const auto first_file = options.dialect_options;
		const bool own_dialect = !DialectFitsSetColumns() && !ScanTakesMoreValues() && SniffLaterFile(first_file);
		if (!own_dialect && FirstCommentTakesRows()) {
			options.dialect_options.state_machine_options.comment.Set('\0', false);
		}
		SetQuotesOfLaterFile(first_file.state_machine_options);
		return SnifferResult(*set_columns.types, *set_columns.names);
	}
	auto min_sniff_res = MinimalSniff();
	bool run_full = error_handler->AnyErrors() || detection_error_handler->AnyErrors();
	// Check if we are happy with the result or if we need to do more sniffing
	if (!error_handler->AnyErrors() && !detection_error_handler->AnyErrors()) {
		// If we got no errors, we also run full if schemas do not match.
		string error;
		run_full = !file_schema.SchemasMatch(error, min_sniff_res, options.file_path, true);
	}
	if (run_full) {
		// We run full sniffer
		auto full_sniffer = SniffCSV();
		if (!file_options.AnySet()) {
			string error;
			if (!file_schema.SchemasMatch(error, full_sniffer, options.file_path, false) &&
			    !options.ignore_errors.GetValue()) {
				throw InvalidInputException(error);
			}
		}
		return full_sniffer;
	}
	return min_sniff_res.ToSnifferResult();
}

SnifferResult CSVSniffer::SniffCSV(const bool force_match) {
	buffer_manager->sniffing = true;
	// 1. Dialect Detection
	DetectDialect();
	if (buffer_manager->file_handle->compression_type != FileCompressionType::UNCOMPRESSED &&
	    buffer_manager->IsBlockUnloaded(0)) {
		buffer_manager->ResetBufferManager();
	}
	// 2. Type Detection
	DetectTypes();
	// 3. Type Refinement
	RefineTypes();
	// 4. Header Detection
	DetectHeader();
	// 5. Type Replacement
	ReplaceTypes();

	// We reset the buffer for compressed files
	// This is done because we can't easily seek on compressed files, if a buffer goes out of scope we must read from
	// the start
	if (buffer_manager->file_handle->compression_type != FileCompressionType::UNCOMPRESSED) {
		buffer_manager->ResetBufferManager();
	}
	buffer_manager->sniffing = false;
	if (best_candidate->error_handler->AnyErrors() && !options.ignore_errors.GetValue()) {
		best_candidate->error_handler->ErrorIfTypeExists(MAXIMUM_LINE_SIZE);
	}
	D_ASSERT(best_sql_types_candidates_per_column_idx.size() == names.size());
	// We are done, Set the CSV Options in the reference. Construct and return the result.
	SetResultOptions();
	options.auto_detect = true;
	// Check if everything matches
	auto &error = options.sniffer_user_mismatch_error;
	if (set_columns.IsSet()) {
		bool match = true;
		// Columns and their types were set, let's validate they match
		if (options.dialect_options.header.GetValue()) {
			// If the header exists it should match
			string header_error = "The Column names set by the user do not match the ones found by the sniffer. \n";
			auto &set_names = *set_columns.names;
			if (set_names.size() == names.size()) {
				for (idx_t i = 0; i < set_columns.Size(); i++) {
					if (set_names[i] != names[i]) {
						header_error += "Column at position: " + to_string(i) + ", Set name: " + set_names[i] +
						                ", Sniffed Name: " + names[i] + "\n";
						match = false;
					}
				}
			}

			if (!match) {
				error += header_error;
			}
		}
		match = true;
		string type_error = "The Column types set by the user do not match the ones found by the sniffer. \n";
		auto &set_types = *set_columns.types;
		if (detected_types.size() == set_columns.Size()) {
			for (idx_t i = 0; i < set_columns.Size(); i++) {
				if (set_types[i] != detected_types[i]) {
					type_error += "Column at position: " + to_string(i) + " Set type: " + set_types[i].ToString() +
					              " Sniffed type: " + detected_types[i].ToString() + "\n";
					detected_types[i] = set_types[i];
					manually_set[i] = true;
					match = false;
				}
			}
		}

		if (!match) {
			error += type_error;
		}

		if (!error.empty() && force_match) {
			throw InvalidInputException(error);
		}
		options.was_type_manually_set = manually_set;
	}
	if (!error.empty() && force_match) {
		throw InvalidInputException(error);
	}
	options.was_type_manually_set = manually_set;
	if (set_columns.IsSet()) {
		return SnifferResult(*set_columns.types, *set_columns.names);
	}
	return SnifferResult(detected_types, names);
}

} // namespace duckdb
