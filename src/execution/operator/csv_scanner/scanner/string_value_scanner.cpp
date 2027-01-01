#include "duckdb/execution/operator/csv_scanner/string_value_scanner.hpp"
#include "duckdb/common/types/decimal_helper.hpp"
#include "duckdb/common/types/date.hpp"
#include "duckdb/common/types/timestamp.hpp"
#include "duckdb/common/types/decimal.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/database.hpp"

#include "duckdb/common/exception/conversion_exception.hpp"
#include "duckdb/common/operator/decimal_cast_operators.hpp"
#include "duckdb/common/operator/double_cast_operator.hpp"
#include "duckdb/common/operator/integer_cast_operator.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types/bignum.hpp"
#include "duckdb/common/types/time.hpp"
#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/execution/operator/csv_scanner/csv_casting.hpp"
#include "duckdb/execution/operator/csv_scanner/csv_file_scanner.hpp"
#include "duckdb/execution/operator/csv_scanner/skip_scanner.hpp"
#include "duckdb/execution/operator/csv_scanner/sniffer/csv_sniffer.hpp"
#include "duckdb/function/cast/cast_function_set.hpp"
#include "duckdb/main/client_data.hpp"
#include "utf8proc_wrapper.hpp"

#include <algorithm>

namespace duckdb {

constexpr idx_t StringValueScanner::LINE_FINDER_ID;

//! Whether a carriage return at buffer_pos ends the row on its own, a buffer end after it hides its line feed
static bool LoneCarriageReturn(const char *buffer, const idx_t buffer_size, const idx_t buffer_pos) {
	return buffer_pos + 1 < buffer_size && buffer[buffer_pos] == '\r' && buffer[buffer_pos + 1] != '\n';
}

//! The size of the record terminator that ends a value, zero for a line break that is escaped or ends no record
static idx_t FinalTerminatorSize(const char *value_ptr, const idx_t size, const CSVStateMachine &state_machine) {
	const auto &options = state_machine.state_machine_options;
	const char quote = options.quote.GetValue();
	const char escape = options.escape.GetValue();
	// a line break character that is the quote or the escape has that meaning inside quotes
	const auto line_break = [&](const idx_t pos, const char byte) {
		return value_ptr[pos] == byte && byte != quote && byte != escape;
	};
	// a byte behind an odd run of escapes is escaped, but under quotes_only no escape acts on a line break
	const bool has_escape = escape != '\0' && escape != quote && !options.EscapeQuotesOnly();
	const auto escaped = [&](const idx_t pos) {
		idx_t escapes = 0;
		while (has_escape && escapes < pos && value_ptr[pos - 1 - escapes] == escape) {
			escapes++;
		}
		return escapes % 2 == 1;
	};
	if (size > 1 && line_break(size - 1, '\n') && line_break(size - 2, '\r') && options.PairEndsRecord() &&
	    !escaped(size - 2)) {
		return 2;
	}
	bool ends_record = false;
	if (size > 0 && line_break(size - 1, '\n')) {
		ends_record = options.LineFeedEndsRecord();
	} else if (size > 0 && line_break(size - 1, '\r')) {
		ends_record = options.CarriageReturnEndsRecord();
	}
	return ends_record && !escaped(size - 1) ? 1 : 0;
}

//! The size of a quoted value the end of the file left open, without the record terminator that ended the file
static idx_t OpenQuotedValueSize(const char *value_ptr, const idx_t size, const CSVStateMachine &state_machine) {
	return size - FinalTerminatorSize(value_ptr, size, state_machine);
}

StringValueResult::StringValueResult(CSVStates &states, CSVStateMachine &state_machine,
                                     const shared_ptr<CSVBufferHandle> &buffer_handle, Allocator &buffer_allocator,
                                     idx_t result_size_p, idx_t buffer_position, CSVErrorHandler &error_handler_p,
                                     CSVIterator &iterator_p, shared_ptr<CSVFileScan> csv_file_scan_p,
                                     idx_t &lines_read_p, bool sniffing_p, const string &path_p, idx_t scan_id,
                                     bool &used_unstrictness)
    : ScannerResult(states, state_machine, result_size_p),
      number_of_columns(NumericCast<uint32_t>(state_machine.dialect_options.num_cols)),
      null_padding(state_machine.options.null_padding.GetValue()),
      ignore_errors(state_machine.options.ignore_errors.GetValue()),
      tolerate_extra_columns(state_machine.options.IgnoreExtraColumns()),
      allow_unterminated_quotes(state_machine.state_machine_options.UnterminatedAsValue()),
      line_record_rows(state_machine.state_machine_options.LineRecords()),
      embedded_quote_fields(state_machine.state_machine_options.ToggleQuotes()),
      extra_delimiter_bytes(state_machine.dialect_options.state_machine_options.delimiter.GetValue().empty()
                                ? 0
                                : state_machine.dialect_options.state_machine_options.delimiter.GetValue().size() - 1),
      error_handler(error_handler_p), iterator(iterator_p), csv_file_scan(std::move(csv_file_scan_p)),
      lines_read(lines_read_p), used_unstrictness(used_unstrictness),
      current_errors(scan_id, state_machine.options.IgnoreErrors()), sniffing(sniffing_p), path(path_p) {
	// Vector information
	D_ASSERT(number_of_columns > 0);
	if (!buffer_handle) {
		// It Was Over Before It Even Began: the iterator is done, or the part lies past the end of the file, which
		// Initialize detects (parts can be handed out before the file was read)
		return;
	}
	buffer_handles[buffer_handle->buffer_idx] = buffer_handle;
	// Buffer Information
	buffer_ptr = buffer_handle->Ptr();
	buffer_size = buffer_handle->actual_size;
	last_position = {buffer_handle->buffer_idx, buffer_position, buffer_size};
	requested_size = buffer_handle->requested_size;
	// Current Result information
	current_line_position.begin = {iterator.pos.buffer_idx, iterator.pos.buffer_pos, buffer_handle->actual_size};
	current_line_position.end = current_line_position.begin;
	// Fill out Parse Types
	vector<LogicalType> logical_types;
	parse_types = make_unsafe_uniq_array<ParseTypeInfo>(number_of_columns);
	LogicalType varchar_type = LogicalType::VARCHAR;
	if (!csv_file_scan) {
		for (idx_t i = 0; i < number_of_columns; i++) {
			parse_types[i] = ParseTypeInfo(varchar_type, true);
			logical_types.emplace_back(LogicalType::VARCHAR);
			string name = "Column_" + to_string(i);
			names.emplace_back(name);
		}
	} else {
		if (csv_file_scan->file_types.size() > number_of_columns) {
			throw InvalidInputException(
			    "Mismatch between the number of columns (%d) in the CSV file and what is expected in the scanner (%d).",
			    number_of_columns, csv_file_scan->file_types.size());
		}
		icu_loaded = csv_file_scan->buffer_manager->context.db->ExtensionIsLoaded("icu");
		for (idx_t i = 0; i < csv_file_scan->file_types.size(); i++) {
			auto type = csv_file_scan->file_types[i];
			if (type.IsJSONType()) {
				type = LogicalType::VARCHAR;
			}
			if (StringValueScanner::CanDirectlyCast(type, icu_loaded)) {
				parse_types[i] = ParseTypeInfo(type, true);
				logical_types.emplace_back(type);
			} else {
				parse_types[i] = ParseTypeInfo(varchar_type, type.id() == LogicalTypeId::VARCHAR || type.IsNested());
				logical_types.emplace_back(LogicalType::VARCHAR);
			}
		}
		names = csv_file_scan->GetNames();
		if (!csv_file_scan->projected_columns.empty()) {
			projecting_columns = false;
			projected_columns = make_unsafe_uniq_array<bool>(number_of_columns);
			for (idx_t col_idx = 0; col_idx < number_of_columns; col_idx++) {
				if (csv_file_scan->projected_columns.find(col_idx) == csv_file_scan->projected_columns.end()) {
					// Column is not projected
					projecting_columns = true;
					projected_columns[col_idx] = false;
				} else {
					projected_columns[col_idx] = true;
				}
			}
		}
		if (!projecting_columns) {
			for (idx_t j = logical_types.size(); j < number_of_columns; j++) {
				// This can happen if we have sneaky null columns at the end that we wish to ignore
				parse_types[j] = ParseTypeInfo(varchar_type, true);
				logical_types.emplace_back(LogicalType::VARCHAR);
			}
		}
	}

	// only values stored as strings reach the check, the directly cast types never do; a scan that reads its first
	// column only to count rows validates a few bytes per row, less than the tracking would cost
	const bool counts_rows_only = csv_file_scan && csv_file_scan->reads_first_column_to_count_rows;
	for (idx_t i = 0; i < logical_types.size() && !counts_rows_only; i++) {
		validates_utf8 =
		    validates_utf8 || (parse_types[i].validate_utf8 && parse_types[i].type_id == LogicalTypeId::VARCHAR);
	}
	// Initialize Parse Chunk
	parse_chunk.Initialize(buffer_allocator, logical_types, result_size);
	// one slot more, the cast error search of Flush can stop one past the last row
	line_positions_per_row.resize(result_size + 1);
	line_numbers_per_row.resize(result_size + 1);
	for (auto &col : parse_chunk.data) {
		vector_ptr.push_back(FlatVector::GetDataMutable(col));
		validity_mask.push_back(&FlatVector::ValidityMutable(col));
	}

	// Setup the NullStr information
	null_str_count = state_machine.options.null_str.size();
	null_str_ptr = make_unsafe_uniq_array_uninitialized<const char *>(null_str_count);
	null_str_size = make_unsafe_uniq_array_uninitialized<idx_t>(null_str_count);
	for (idx_t i = 0; i < null_str_count; i++) {
		null_str_ptr[i] = state_machine.options.null_str[i].c_str();
		null_str_size[i] = state_machine.options.null_str[i].size();
	}
	date_format = state_machine.options.dialect_options.date_format.at(LogicalTypeId::DATE).GetValue();
	timestamp_format = state_machine.options.dialect_options.date_format.at(LogicalTypeId::TIMESTAMP).GetValue();
	decimal_separator = state_machine.options.decimal_separator[0];

	auto uncommented = state_machine.state_machine_options;
	if (csv_file_scan && !sniffing && scan_id != StringValueScanner::LINE_FINDER_ID && !ignore_errors &&
	    state_machine.options.columns_set && uncommented.comment != '\0' && !uncommented.comment.IsSetByUser()) {
		uncommented.comment.Set('\0', false);
		if (uncommented.quote == '\0' && !uncommented.quote.IsSetByUser()) {
			// The lines that start with the comment can be the only ones with quotes
			uncommented.quote.Set('\"', false);
			uncommented.escape.Set('\"', false);
		}
		uncommented_machine = make_uniq<CSVStateMachine>(
		    csv_file_scan->options, uncommented, CSVStateMachineCache::Get(csv_file_scan->buffer_manager->context));
	}
	if (iterator.first_one) {
		lines_read +=
		    state_machine.dialect_options.skip_rows.GetValue() + state_machine.dialect_options.header.GetValue();
		if (lines_read == 0) {
			SkipBOM();
		}
	}
	ignore_empty_values = state_machine.dialect_options.state_machine_options.delimiter.GetValue()[0] != ' ' &&
	                      state_machine.dialect_options.state_machine_options.quote != ' ' &&
	                      state_machine.dialect_options.state_machine_options.escape != ' ' &&
	                      state_machine.dialect_options.state_machine_options.comment != ' ';
}

StringValueResult::~StringValueResult() {
	// We have to insert the lines read by this scanner
	error_handler.Insert(iterator.GetBoundaryIdx(), lines_read);
	if (!iterator.done) {
		// Some operators, like Limit, might cause a future error to incorrectly report the wrong error line
		// Better to print nothing to print something wrong
		error_handler.DontPrintErrorLine();
	}
}

inline bool IsValueNull(const char *null_str_ptr, const char *value_ptr, const idx_t size) {
	for (idx_t i = 0; i < size; i++) {
		if (null_str_ptr[i] != value_ptr[i]) {
			return false;
		}
	}
	return true;
}

bool StringValueResult::HandleTooManyColumnsError(const char *value_ptr, const idx_t size) {
	if (cur_col_id >= number_of_columns) {
		if (!tolerate_extra_columns) {
			bool error = true;
			if (cur_col_id == number_of_columns && ((quoted && state_machine.options.allow_quoted_nulls) || !quoted)) {
				// we make an exception if the first over-value is null
				bool is_value_null = false;
				for (idx_t i = 0; i < null_str_count; i++) {
					is_value_null =
					    is_value_null || (size == null_str_size[i] && IsValueNull(null_str_ptr[i], value_ptr, size));
				}
				error = !is_value_null;
			}
			if (error) {
				// We error pointing to the current value error.
				current_errors.Insert(TOO_MANY_COLUMNS, cur_col_id, chunk_col_id, last_position);
				cur_col_id++;
			}
			// We had an error
			return true;
		}
		used_unstrictness = true;
	}
	return false;
}

void StringValueResult::SetComment(StringValueResult &result, idx_t buffer_pos) {
	if (!result.comment) {
		result.position_before_comment = buffer_pos;
		result.comment = true;
	}
}

void StringValueResult::CheckGuessedComment(const idx_t line_end) {
	FullLinePosition line;
	line.begin = current_line_position.end;
	line.end = {iterator.pos.buffer_idx, line_end, buffer_size};
	bool first_nl = false;
	auto text = line.ReconstructCurrentLine(first_nl, buffer_handles, true);
	text.erase(0, text.find_first_not_of("\r\n"));
	CSVStates text_states;
	text_states.Initialize();
	idx_t column = 0;
	idx_t value_start = 0;
	idx_t text_pos = 0;
	for (; text_pos < text.size() && !text_states.IsComment(); text_pos++) {
		state_machine.Transition(text_states, text[text_pos]);
		if (text_states.NewValue()) {
			column++;
			value_start = text_pos + 1;
		}
	}
	if (!text_states.IsComment() || line.end.buffer_idx > line.begin.buffer_idx + 1) {
		// A part of the line is not at hand
		return;
	}
	const auto &types = csv_file_scan->GetTypes();
	bool takes_data = column < types.size() && CSVSniffer::CanHoldText(types[column]) &&
	                  (text_states.WasStandard() || text_states.WasState(CSVState::DELIMITER));
	if (text.find_first_not_of(' ', value_start) + 1 == text_pos && (column == 0 || value_start + 1 < text_pos)) {
		// The scan leaves out the whole line
		const bool rows_end_with_delimiter = state_machine.options.dialect_options.rows_end_with_delimiter;
		const auto &buffer = *buffer_handles.at(line.end.buffer_idx);
		takes_data = column > 0 || CSVSniffer::IsRowWithoutComment(
		                               *uncommented_machine, text, buffer.Ptr() + line_end,
		                               buffer.actual_size - line_end, types.size(), rows_end_with_delimiter,
		                               CSVStateMachineCache::Get(csv_file_scan->buffer_manager->context));
	}
	if (takes_data) {
		error_handler.Error(CSVError::GuessedCommentError(
		    state_machine.options, LinesPerBoundary(iterator.GetBoundaryIdx(), lines_read), text,
		    line.begin.GetGlobalPosition(requested_size, first_nl), path));
	}
}

bool StringValueResult::UnsetComment(StringValueResult &result, idx_t buffer_pos) {
	if (result.uncommented_machine) {
		result.CheckGuessedComment(buffer_pos);
	}
	bool done = false;
	if (result.last_position.buffer_pos < result.position_before_comment) {
		bool all_empty = true;
		for (idx_t i = result.last_position.buffer_pos; i < result.position_before_comment; i++) {
			if (result.buffer_ptr[i] != ' ') {
				all_empty = false;
				break;
			}
		}
		if (!all_empty) {
			done = AddRow(result, result.position_before_comment);
		}
	} else {
		if (result.cur_col_id != 0) {
			done = AddRow(result, result.position_before_comment);
		}
	}
	if (result.number_of_rows == 0) {
		result.first_line_is_comment = true;
	}
	result.comment = false;
	// The next line starts behind the line break that ended the comment
	result.SetLastPositionAfterNewline(buffer_pos);
	LinePosition current_line_start = {result.iterator.pos.buffer_idx, result.iterator.pos.buffer_pos,
	                                   result.buffer_size};
	result.current_line_position.begin = result.current_line_position.end;
	result.current_line_position.end = current_line_start;
	result.cur_col_id = 0;
	result.chunk_col_id = 0;
	return done;
}

void FullLinePosition::SanitizeError(string &value) {
	std::vector<char> char_array(value.begin(), value.end());
	char_array.push_back('\0'); // Null-terminate the character array
	Utf8Proc::MakeValid(&char_array[0], char_array.size());
	value = {char_array.begin(), char_array.end() - 1};
}

//! Parses a decimal of the tier into the target slot of the vector, with the separator of the CSV
template <class T>
static bool ParseDecimal(const char *value_ptr, idx_t size, const ParseTypeInfo &parse_type, char decimal_separator,
                         Vector &vector, T &target) {
	typename DecimalHelper<T>::OWNED parsed;
	if (!DecimalHelper<T>::TryParse(value_ptr, size, parse_type.width, parse_type.scale, parsed, decimal_separator)) {
		return false;
	}
	target = DecimalHelper<T>::Store(vector, parsed);
	return true;
}

void StringValueResult::AddValueToVector(const char *value_ptr, idx_t size, bool allocate, bool escape_and_character) {
	if (HandleTooManyColumnsError(value_ptr, size)) {
		return;
	}
	const bool policy_quoted = quoted || was_quoted;
	if (cur_col_id >= number_of_columns) {
		if (tolerate_extra_columns) {
			used_unstrictness = true;
			return;
		}
		bool error = true;
		if (cur_col_id == number_of_columns &&
		    ((policy_quoted && state_machine.options.allow_quoted_nulls) || !policy_quoted)) {
			// we make an exception if the first over-value is null
			bool is_value_null = false;
			for (idx_t i = 0; i < null_str_count; i++) {
				is_value_null =
				    is_value_null || (size == null_str_size[i] && IsValueNull(null_str_ptr[i], value_ptr, size));
			}
			error = !is_value_null;
		}
		if (error) {
			// We error pointing to the current value error.
			current_errors.Insert(TOO_MANY_COLUMNS, cur_col_id, chunk_col_id, last_position);
			cur_col_id++;
		}
		return;
	}

	if (CanSkipValue(*this)) {
		cur_col_id++;
		return;
	}

	if (((policy_quoted && state_machine.options.allow_quoted_nulls) || !policy_quoted)) {
		// an escaped null string like \N applies when the escape works outside quoted values
		const bool check_unquoted_escaped_null =
		    state_machine.state_machine_options.escape_mode.GetValue() == CSVEscapeMode::ANYWHERE && escaped &&
		    !policy_quoted && size == 1;
		for (idx_t i = 0; i < null_str_count; i++) {
			bool is_null = false;
			if (state_machine.state_machine_options.UnquotedEscapes() && null_str_size[i] == 2 &&
			    null_str_ptr[i][0] == state_machine.state_machine_options.escape.GetValue()) {
				// with the escape active the NULL string only matches as the escaped character
				// under quotes_only that is a plain field of just the escape and the character
				const bool escaped_character =
				    check_unquoted_escaped_null || (escape_and_character && !policy_quoted && size == 1);
				is_null = escaped_character && null_str_ptr[i][1] == value_ptr[0];
			} else if (size == null_str_size[i] && !check_unquoted_escaped_null) {
				is_null = IsValueNull(null_str_ptr[i], value_ptr, size);
			}
			if (is_null) {
				if (!AddForcedNotNull(cur_col_id, chunk_col_id, last_position)) {
					if (chunk_col_id == number_of_columns) {
						// We check for a weird case, where we ignore an extra value, if it is a null value
						return;
					}
					validity_mask[chunk_col_id]->SetInvalid(static_cast<idx_t>(number_of_rows));
				}
				cur_col_id++;
				chunk_col_id++;
				return;
			}
		}
	}
	bool success = true;
	string strip_thousands;
	// Whether current type is logically numeric (BIGNUM is physically stored as VARCHAR instead of numerical value).
	if ((LogicalType::IsNumeric(parse_types[chunk_col_id].type_id) ||
	     parse_types[chunk_col_id].type_id == LogicalTypeId::BIGNUM) &&
	    state_machine.options.thousands_separator != '\0') {
		// If we have a thousands separator we should try to use that
		strip_thousands = BaseScanner::RemoveSeparator(value_ptr, size, state_machine.options.thousands_separator);
		value_ptr = strip_thousands.c_str();
		size = strip_thousands.size();
	}
	switch (parse_types[chunk_col_id].type_id) {
	case LogicalTypeId::BOOLEAN:
		success =
		    TryCastStringBool(value_ptr, size, static_cast<bool *>(vector_ptr[chunk_col_id])[number_of_rows], false);
		break;
	case LogicalTypeId::TINYINT:
		success = TrySimpleIntegerCast(value_ptr, size, static_cast<int8_t *>(vector_ptr[chunk_col_id])[number_of_rows],
		                               false);
		break;
	case LogicalTypeId::SMALLINT:
		success = TrySimpleIntegerCast(value_ptr, size,
		                               static_cast<int16_t *>(vector_ptr[chunk_col_id])[number_of_rows], false);
		break;
	case LogicalTypeId::INTEGER:
		success = TrySimpleIntegerCast(value_ptr, size,
		                               static_cast<int32_t *>(vector_ptr[chunk_col_id])[number_of_rows], false);
		break;
	case LogicalTypeId::BIGINT:
		success = TrySimpleIntegerCast(value_ptr, size,
		                               static_cast<int64_t *>(vector_ptr[chunk_col_id])[number_of_rows], false);
		break;
	case LogicalTypeId::HUGEINT: {
		auto &result_value = static_cast<hugeint_t *>(vector_ptr[chunk_col_id])[number_of_rows];
		success = TryCast::Operation<string_t, hugeint_t>(string_t(value_ptr, NumericCast<uint32_t>(size)),
		                                                  result_value, false);
		break;
	}
	case LogicalTypeId::UTINYINT:
		success = TrySimpleIntegerCast<uint8_t, false>(
		    value_ptr, size, static_cast<uint8_t *>(vector_ptr[chunk_col_id])[number_of_rows], false);
		break;
	case LogicalTypeId::USMALLINT:
		success = TrySimpleIntegerCast<uint16_t, false>(
		    value_ptr, size, static_cast<uint16_t *>(vector_ptr[chunk_col_id])[number_of_rows], false);
		break;
	case LogicalTypeId::UINTEGER:
		success = TrySimpleIntegerCast<uint32_t, false>(
		    value_ptr, size, static_cast<uint32_t *>(vector_ptr[chunk_col_id])[number_of_rows], false);
		break;
	case LogicalTypeId::UBIGINT:
		success = TrySimpleIntegerCast<uint64_t, false>(
		    value_ptr, size, static_cast<uint64_t *>(vector_ptr[chunk_col_id])[number_of_rows], false);
		break;
	case LogicalTypeId::UHUGEINT: {
		auto &result_value = static_cast<uhugeint_t *>(vector_ptr[chunk_col_id])[number_of_rows];
		success = TryCast::Operation<string_t, uhugeint_t>(string_t(value_ptr, NumericCast<uint32_t>(size)),
		                                                   result_value, false);
		break;
	}
	case LogicalTypeId::BIGNUM: {
		try {
			while (size > 0 && StringUtil::CharacterIsSpace(*value_ptr)) {
				value_ptr++;
				size--;
			}
			while (size > 0 && StringUtil::CharacterIsSpace(value_ptr[size - 1])) {
				size--;
			}
			auto bignum = Bignum::VarcharToBignum(string_t(value_ptr, NumericCast<uint32_t>(size)));
			static_cast<string_t *>(vector_ptr[chunk_col_id])[number_of_rows] =
			    StringVector::AddStringOrBlob(parse_chunk.data[chunk_col_id], bignum.data(), bignum.size());
		} catch (const ConversionException &) {
			success = false;
		}
		break;
	}
	case LogicalTypeId::DOUBLE:
		success =
		    TryDoubleCast<double>(value_ptr, size, static_cast<double *>(vector_ptr[chunk_col_id])[number_of_rows],
		                          false, state_machine.options.decimal_separator[0]);
		break;
	case LogicalTypeId::FLOAT:
		success = TryDoubleCast<float>(value_ptr, size, static_cast<float *>(vector_ptr[chunk_col_id])[number_of_rows],
		                               false, state_machine.options.decimal_separator[0]);
		break;
	case LogicalTypeId::DATE: {
		if (!date_format.Empty()) {
			success = date_format.TryParseDate(value_ptr, size,
			                                   static_cast<date_t *>(vector_ptr[chunk_col_id])[number_of_rows]);
		} else {
			idx_t pos;
			bool special;
			success = Date::TryConvertDate(value_ptr, size, pos,
			                               static_cast<date_t *>(vector_ptr[chunk_col_id])[number_of_rows], special,
			                               false) == DateCastResult::SUCCESS;
		}
		break;
	}
	case LogicalTypeId::TIME: {
		idx_t pos;
		success = Time::TryConvertTime(value_ptr, size, pos,
		                               static_cast<dtime_t *>(vector_ptr[chunk_col_id])[number_of_rows], false);
		break;
	}
	case LogicalTypeId::TIMESTAMP:
	case LogicalTypeId::TIMESTAMP_TZ: {
		if (!timestamp_format.Empty()) {
			success = timestamp_format.TryParseTimestamp(
			    value_ptr, size, static_cast<timestamp_t *>(vector_ptr[chunk_col_id])[number_of_rows]);
		} else {
			const bool use_offset = (parse_types[chunk_col_id].type_id == LogicalTypeId::TIMESTAMP_TZ);
			success = Timestamp::TryConvertTimestamp(
			              value_ptr, size, static_cast<timestamp_t *>(vector_ptr[chunk_col_id])[number_of_rows],
			              use_offset) == TimestampCastResult::SUCCESS;
		}
		break;
	}
	case LogicalTypeId::DECIMAL: {
		auto &parse_type = parse_types[chunk_col_id];
		auto &vector = parse_chunk.data[chunk_col_id];
		auto target = vector_ptr[chunk_col_id];
		if (decimal_separator != ',' && decimal_separator != '.') {
			throw InvalidInputException("Decimals can only have ',' and '.' as decimal separators");
		}
		switch (parse_type.internal_type) {
		case PhysicalType::INT16:
			success = ParseDecimal(value_ptr, size, parse_type, decimal_separator, vector,
			                       static_cast<int16_t *>(target)[number_of_rows]);
			break;
		case PhysicalType::INT32:
			success = ParseDecimal(value_ptr, size, parse_type, decimal_separator, vector,
			                       static_cast<int32_t *>(target)[number_of_rows]);
			break;
		case PhysicalType::INT64:
			success = ParseDecimal(value_ptr, size, parse_type, decimal_separator, vector,
			                       static_cast<int64_t *>(target)[number_of_rows]);
			break;
		case PhysicalType::INT128:
			success = ParseDecimal(value_ptr, size, parse_type, decimal_separator, vector,
			                       static_cast<hugeint_t *>(target)[number_of_rows]);
			break;
		case PhysicalType::VARCHAR:
			success = ParseDecimal(value_ptr, size, parse_type, decimal_separator, vector,
			                       static_cast<bignum_t *>(target)[number_of_rows]);
			break;
		default:
			throw InternalException("Invalid Physical Type for Decimal Value. Physical Type: " +
			                        TypeIdToString(parse_type.internal_type));
		}
		break;
	}
	default: {
		// By default, we add a string
		// We only evaluate if a string is utf8 valid, if it's actually a varchar
		if (parse_types[chunk_col_id].validate_utf8 && !ascii_value &&
		    !Utf8Proc::IsValid(value_ptr, UnsafeNumericCast<uint32_t>(size))) {
			// Invalid unicode: the error is reported when the full row has been scanned, in HandleErrors
			current_errors.Insert(INVALID_ENCODING, cur_col_id, chunk_col_id, last_position);
			static_cast<string_t *>(vector_ptr[chunk_col_id])[number_of_rows] = StringVector::AddStringOrBlob(
			    parse_chunk.data[chunk_col_id], string_t(value_ptr, UnsafeNumericCast<uint32_t>(0)));
			break;
		}
		if (allocate) {
			// If it's a value produced over multiple buffers, we must allocate
			static_cast<string_t *>(vector_ptr[chunk_col_id])[number_of_rows] = StringVector::AddStringOrBlob(
			    parse_chunk.data[chunk_col_id], string_t(value_ptr, UnsafeNumericCast<uint32_t>(size)));
		} else {
			static_cast<string_t *>(vector_ptr[chunk_col_id])[number_of_rows] =
			    string_t(value_ptr, UnsafeNumericCast<uint32_t>(size));
		}
		break;
	}
	}
	if (!success) {
		current_errors.Insert(CAST_ERROR, cur_col_id, chunk_col_id, last_position);
		if (!state_machine.options.IgnoreErrors()) {
			// We have to write the cast error message.
			std::ostringstream error;
			// Casting Error Message
			error << "Could not convert string \"" << std::string(value_ptr, size) << "\" to \'"
			      << LogicalTypeIdToString(parse_types[chunk_col_id].type_id) << "\'";
			auto error_string = error.str();
			FullLinePosition::SanitizeError(error_string);

			current_errors.ModifyErrorMessageOfLastError(error_string);
		}
	}
	cur_col_id++;
	chunk_col_id++;
}

DataChunk &StringValueResult::ToChunk() {
	if (number_of_rows < 0) {
		throw InternalException("CSVScanner: ToChunk() function. Has a negative number of rows, this indicates an "
		                        "issue with the error handler.");
	}
	const idx_t n = static_cast<idx_t>(number_of_rows);
	if (parse_chunk.size() != n) {
		parse_chunk.SetChildCardinality(n);
	}
	return parse_chunk;
}

void StringValueResult::Reset() {
	if (number_of_rows == 0) {
		return;
	}
	number_of_rows = 0;
	cur_col_id = 0;
	chunk_col_id = 0;
	for (auto &v : validity_mask) {
		v->SetAllValid(result_size);
	}
	// We keep a reference to the buffer from our current iteration if it already exists
	shared_ptr<CSVBufferHandle> cur_buffer;
	auto handle_iter = buffer_handles.find(iterator.GetBufferIdx());
	if (handle_iter != buffer_handles.end()) {
		cur_buffer = handle_iter->second;
	}
	buffer_handles.clear();
	idx_t actual_size = 0;
	if (cur_buffer) {
		buffer_handles[cur_buffer->buffer_idx] = cur_buffer;
		actual_size = cur_buffer->actual_size;
	}
	current_errors.Reset();
	borked_rows.clear();
	current_line_position.begin = {iterator.pos.buffer_idx, iterator.pos.buffer_pos, actual_size};
	current_line_position.end = current_line_position.begin;
}

void StringValueResult::AddQuotedValue(StringValueResult &result, const idx_t buffer_pos) {
	if (!result.unquoted) {
		result.current_errors.Insert(UNTERMINATED_QUOTES, result.cur_col_id, result.chunk_col_id, result.last_position);
	}
	if (buffer_pos <= result.quoted_position + 1) {
		AddPossiblyEscapedValue(result, buffer_pos, result.buffer_ptr + result.quoted_position + 1, 0,
		                        buffer_pos < result.last_position.buffer_pos + 2);
		result.quoted = false;
		return;
	}
	// remove potential empty values
	idx_t length = buffer_pos - result.quoted_position - 1;
	while (length > 0 && result.ignore_empty_values &&
	       result.buffer_ptr[result.quoted_position + 1 + length - 1] == ' ') {
		length--;
	}
	if (length == 0) {
		// All content was stripped as empty/space values
		AddPossiblyEscapedValue(result, buffer_pos, result.buffer_ptr + result.quoted_position + 1, 0, true);
		result.quoted = false;
		return;
	}
	length--;
	AddPossiblyEscapedValue(result, buffer_pos, result.buffer_ptr + result.quoted_position + 1, length,
	                        buffer_pos < result.last_position.buffer_pos + 2);
	result.quoted = false;
}

bool StringValueResult::IsEscapedNullString(const char *value_ptr, const idx_t size) const {
	const auto &options = state_machine.state_machine_options;
	if (size != 2 || quoted || was_quoted || !options.UnquotedEscapes() || value_ptr[0] != options.escape.GetValue()) {
		return false;
	}
	for (idx_t i = 0; i < null_str_count; i++) {
		if (null_str_size[i] == 2 && null_str_ptr[i][0] == value_ptr[0] && null_str_ptr[i][1] == value_ptr[1]) {
			return true;
		}
	}
	return false;
}

void StringValueResult::AddUnterminatedQuoteNull() {
	quoted = false;
	escaped = false;
	was_quoted = false;
	if (cur_col_id >= number_of_columns) {
		if (tolerate_extra_columns) {
			used_unstrictness = true;
		} else {
			// the field left open holds content beyond the declared columns
			current_errors.Insert(TOO_MANY_COLUMNS, cur_col_id, chunk_col_id, last_position);
			cur_col_id++;
		}
		return;
	}
	if (projecting_columns && !projected_columns[cur_col_id]) {
		cur_col_id++;
		return;
	}
	if (!AddForcedNotNull(cur_col_id, chunk_col_id, last_position)) {
		validity_mask[chunk_col_id]->SetInvalid(static_cast<idx_t>(number_of_rows));
	}
	cur_col_id++;
	chunk_col_id++;
}

bool StringValueResult::AddForcedNotNull(const idx_t col_idx, const idx_t chunk_idx,
                                         const LinePosition &error_position) {
	const auto &options = state_machine.options;
	if (col_idx >= options.force_not_null.size() || !options.force_not_null[col_idx]) {
		return false;
	}
	const auto type_id = parse_types[chunk_idx].type_id;
	if (type_id == LogicalTypeId::VARCHAR) {
		static_cast<string_t *>(vector_ptr[chunk_idx])[number_of_rows] = string_t();
		return true;
	}
	// a forced empty string does not convert into another type
	current_errors.Insert(CAST_ERROR, col_idx, chunk_idx, error_position);
	if (!options.IgnoreErrors()) {
		current_errors.ModifyErrorMessageOfLastError("Could not convert string \"\" to '" +
		                                             LogicalTypeIdToString(type_id) + "'");
	}
	return true;
}

void StringValueResult::AddOpenQuotedValue(const idx_t buffer_pos) {
	const char *value_ptr = buffer_ptr + quoted_position + 1;
	const idx_t length = OpenQuotedValueSize(value_ptr, buffer_pos - quoted_position - 1, state_machine);
	AddPossiblyEscapedValue(*this, buffer_pos, value_ptr, length, length == 0);
	quoted = false;
	last_position.buffer_pos = buffer_pos + 1;
}

void StringValueResult::AddPossiblyEscapedValue(StringValueResult &result, const idx_t buffer_pos,
                                                const char *value_ptr, const idx_t length, const bool empty) {
	if (result.escaped) {
		if (result.projecting_columns && result.cur_col_id < result.number_of_columns) {
			if (!result.projected_columns[result.cur_col_id]) {
				result.cur_col_id++;
				result.escaped = false;
				result.was_quoted = false;
				return;
			}
		}
		if (result.cur_col_id >= result.number_of_columns && result.tolerate_extra_columns) {
			result.used_unstrictness = true;
			result.escaped = false;
			result.was_quoted = false;
			return;
		}
		if (!result.HandleTooManyColumnsError(value_ptr, length)) {
			const auto &sm_opts = result.state_machine.dialect_options.state_machine_options;
			if (sm_opts.ToggleQuotes()) {
				// normalize the raw bytes first and convert the result into the column's type as any plain value
				auto value = StringValueScanner::ResolveEmbeddedQuotes(
				    value_ptr, length, sm_opts.escape.GetValue(), sm_opts.quote.GetValue(),
				    sm_opts.delimiter.GetValue(), sm_opts.escape_mode.GetValue(), sm_opts.DoubledQuotes(),
				    result.units_before_field, result.value_scratch);
				// the record terminator that ended the file was read as the last bytes of the value
				const idx_t value_size =
				    value.GetSize() - MinValue<idx_t>(result.final_terminator_size, value.GetSize());
				result.final_terminator_size = 0;
				result.AddValueToVector(value.GetData(), value_size, true,
				                        sm_opts.EscapeAndCharacter(value_ptr, length));
			} else if (result.IsEscapedNullString(value_ptr, length)) {
				result.AddValueToVector(value_ptr + 1, 1, false, sm_opts.EscapeAndCharacter(value_ptr, length));
			} else if (result.parse_chunk.data[result.chunk_col_id].GetType() != LogicalType::VARCHAR) {
				// If it's an escaped value we have to remove all the escapes, and that needs a varchar vector
				result.current_errors.Insert(CAST_ERROR, result.cur_col_id, result.chunk_col_id, result.last_position);
				if (!result.state_machine.options.IgnoreErrors()) {
					// We have to write the cast error message.
					std::ostringstream error;
					// Casting Error Message
					error << "Could not convert string \"" << std::string(value_ptr, length) << "\" to \'"
					      << LogicalTypeIdToString(result.parse_types[result.chunk_col_id].type_id) << "\'";
					auto error_string = error.str();
					FullLinePosition::SanitizeError(error_string);
					result.current_errors.ModifyErrorMessageOfLastError(error_string);
				}
				result.cur_col_id++;
				result.chunk_col_id++;
			} else {
				auto value = StringValueScanner::RemoveEscape(
				    value_ptr, length, sm_opts.escape.GetValue(), sm_opts.quote.GetValue(),
				    sm_opts.EscapeWorksIn(result.quoted), !result.quoted && sm_opts.EscapeQuotesOnly(),
				    sm_opts.DoubledQuotes(), result.parse_chunk.data[result.chunk_col_id]);
				result.AddValueToVector(value.GetData(), value.GetSize(), false,
				                        sm_opts.EscapeAndCharacter(value_ptr, length));
			}
		}
	} else {
		if (empty) {
			// empty value
			auto value = string_t();
			result.AddValueToVector(value.GetData(), value.GetSize());
		} else {
			result.AddValueToVector(value_ptr, length);
		}
	}
	result.escaped = false;
	result.was_quoted = false;
}

inline idx_t StringValueResult::HandleMultiDelimiter(const idx_t buffer_pos) const {
	idx_t size = buffer_pos - last_position.buffer_pos - extra_delimiter_bytes;
	if (buffer_pos < last_position.buffer_pos + extra_delimiter_bytes) {
		// If this is a scenario where the value is null, that is fine (e.g., delim = '||' and line is: A||)
		if (buffer_pos == last_position.buffer_pos) {
			size = 0;
		} else {
			// Otherwise something went wrong.
			throw InternalException(
			    "Value size is lower than the number of extra delimiter bytes in the HandleMultiDelimiter(). "
			    "buffer_pos = %d, last_position.buffer_pos = %d, extra_delimiter_bytes = %d",
			    buffer_pos, last_position.buffer_pos, extra_delimiter_bytes);
		}
	}
	return size;
}

void StringValueResult::AddValue(StringValueResult &result, const idx_t buffer_pos) {
	if (result.last_position.buffer_pos > buffer_pos) {
		return;
	}
	if (result.embedded_quote_fields) {
		result.DemoteUnenclosedQuotedValue(result.buffer_ptr + result.last_position.buffer_pos,
		                                   result.HandleMultiDelimiter(buffer_pos));
	}
	if (result.quoted) {
		AddQuotedValue(result, buffer_pos - result.extra_delimiter_bytes);
	} else if (result.escaped) {
		AddPossiblyEscapedValue(result, buffer_pos, result.buffer_ptr + result.last_position.buffer_pos,
		                        result.HandleMultiDelimiter(buffer_pos), false);
	} else {
		result.AddValueToVector(result.buffer_ptr + result.last_position.buffer_pos,
		                        result.HandleMultiDelimiter(buffer_pos));
	}
	if (result.embedded_quote_fields) {
		result.UpdateUnitsBeforeField(result.buffer_ptr + result.last_position.buffer_pos,
		                              result.HandleMultiDelimiter(buffer_pos));
	}
	result.last_position.buffer_pos = buffer_pos + 1;
}

void StringValueResult::SkipValueInternal() {
	D_ASSERT(CanSkipValue(*this));
	if (quoted && !unquoted) {
		current_errors.Insert(UNTERMINATED_QUOTES, cur_col_id, chunk_col_id, last_position);
	}
	cur_col_id++;
	quoted = false;
	escaped = false;
	was_quoted = false;
}

void StringValueResult::SkipValue(StringValueResult &result, const idx_t buffer_pos) {
	if (result.last_position.buffer_pos > buffer_pos) {
		return;
	}
	result.SkipValueInternal();
	result.last_position.buffer_pos = buffer_pos + 1;
}

bool LineError::HandleErrors(StringValueResult &result) {
	bool skip_sniffing = false;
	for (auto &cur_error : current_errors) {
		if (cur_error.type == CSVErrorType::INVALID_ENCODING) {
			skip_sniffing = true;
		}
	}
	// when errors are not ignored, an invalid encoding found while sniffing must be reported, not skipped
	skip_sniffing = result.sniffing && skip_sniffing && result.state_machine.options.ignore_errors.GetValue();

	if ((ignore_errors || skip_sniffing) && is_error_in_line && !result.figure_out_new_line) {
		result.RemoveLastLine();
		Reset();
		return true;
	}
	// Reconstruct CSV Line
	for (auto &cur_error : current_errors) {
		LinesPerBoundary lines_per_batch(result.iterator.GetBoundaryIdx(), result.lines_read);
		bool first_nl = false;
		auto borked_line = result.current_line_position.ReconstructCurrentLine(first_nl, result.buffer_handles,
		                                                                       result.PrintErrorLine());
		CSVError csv_error;
		auto col_idx = cur_error.col_idx;
		auto &line_pos = cur_error.error_position;

		switch (cur_error.type) {
		case TOO_MANY_COLUMNS:
		case TOO_FEW_COLUMNS:
			if (result.current_line_position.begin == line_pos) {
				csv_error = CSVError::IncorrectColumnAmountError(
				    result.state_machine.options, col_idx, lines_per_batch, borked_line,
				    result.current_line_position.begin.GetGlobalPosition(result.requested_size, first_nl),
				    line_pos.GetGlobalPosition(result.requested_size, first_nl), result.path);
			} else {
				csv_error = CSVError::IncorrectColumnAmountError(
				    result.state_machine.options, col_idx, lines_per_batch, borked_line,
				    result.current_line_position.begin.GetGlobalPosition(result.requested_size, first_nl),
				    line_pos.GetGlobalPosition(result.requested_size), result.path);
			}
			break;
		case INVALID_ENCODING: {
			if (result.current_line_position.begin == line_pos) {
				csv_error = CSVError::InvalidUTF8(
				    result.state_machine.options, col_idx, lines_per_batch, borked_line,
				    result.current_line_position.begin.GetGlobalPosition(result.requested_size, first_nl),
				    line_pos.GetGlobalPosition(result.requested_size, first_nl), result.path);
			} else {
				csv_error = CSVError::InvalidUTF8(
				    result.state_machine.options, col_idx, lines_per_batch, borked_line,
				    result.current_line_position.begin.GetGlobalPosition(result.requested_size, first_nl),
				    line_pos.GetGlobalPosition(result.requested_size), result.path);
			}
			if (result.sniffing && !result.state_machine.options.ignore_errors.GetValue()) {
				// the sniffer must abort on an invalid encoding, even when the error handler would hold the error
				result.error_handler.Error(csv_error, true);
			}
			// the value is invalid: make it NULL so that casting the column does not report a second error for it
			if (cur_error.chunk_idx < result.validity_mask.size()) {
				result.validity_mask[cur_error.chunk_idx]->SetInvalid(static_cast<idx_t>(result.number_of_rows));
			}
			break;
		}
		case UNTERMINATED_QUOTES:
			if (result.current_line_position.begin == line_pos) {
				csv_error = CSVError::UnterminatedQuotesError(
				    result.state_machine.options, col_idx, lines_per_batch, borked_line,
				    result.current_line_position.begin.GetGlobalPosition(result.requested_size, first_nl),
				    line_pos.GetGlobalPosition(result.requested_size, first_nl), result.path);
			} else {
				csv_error = CSVError::UnterminatedQuotesError(
				    result.state_machine.options, col_idx, lines_per_batch, borked_line,
				    result.current_line_position.begin.GetGlobalPosition(result.requested_size, first_nl),
				    line_pos.GetGlobalPosition(result.requested_size), result.path);
			}
			break;
		case CAST_ERROR: {
			string column_name;
			LogicalTypeId type_id = LogicalTypeId::INVALID;
			if (cur_error.col_idx < result.names.size()) {
				column_name = result.names[cur_error.col_idx];
			}
			if (cur_error.col_idx < result.number_of_columns) {
				type_id = result.parse_types[cur_error.chunk_idx].type_id;
			}
			if (result.current_line_position.begin == line_pos) {
				csv_error = CSVError::CastError(
				    result.state_machine.options, column_name, cur_error.error_message, cur_error.col_idx, borked_line,
				    lines_per_batch,
				    result.current_line_position.begin.GetGlobalPosition(result.requested_size, first_nl),
				    line_pos.GetGlobalPosition(result.requested_size, first_nl), type_id, result.path);
			} else {
				csv_error = CSVError::CastError(
				    result.state_machine.options, column_name, cur_error.error_message, cur_error.col_idx, borked_line,
				    lines_per_batch,
				    result.current_line_position.begin.GetGlobalPosition(result.requested_size, first_nl),
				    line_pos.GetGlobalPosition(result.requested_size), type_id, result.path);
			}
		} break;
		case MAXIMUM_LINE_SIZE:
			csv_error = CSVError::LineSizeError(
			    result.state_machine.options, lines_per_batch, borked_line,
			    result.current_line_position.begin.GetGlobalPosition(result.requested_size, first_nl), result.path);
			break;
		case INVALID_STATE:
			if (result.current_line_position.begin == line_pos) {
				csv_error = CSVError::InvalidState(
				    result.state_machine.options, col_idx, lines_per_batch, borked_line,
				    result.current_line_position.begin.GetGlobalPosition(result.requested_size, first_nl),
				    line_pos.GetGlobalPosition(result.requested_size, first_nl), result.path);
			} else {
				csv_error = CSVError::InvalidState(
				    result.state_machine.options, col_idx, lines_per_batch, borked_line,
				    result.current_line_position.begin.GetGlobalPosition(result.requested_size, first_nl),
				    line_pos.GetGlobalPosition(result.requested_size), result.path);
			}
			break;
		default:
			throw InvalidInputException("CSV Error not allowed when inserting row");
		}
		result.error_handler.Error(csv_error, result.try_row);
	}
	if (is_error_in_line && scan_id != StringValueScanner::LINE_FINDER_ID) {
		if (result.sniffing) {
			// If we are sniffing we just remove the line
			result.RemoveLastLine();
		} else {
			// Otherwise, we add it to the borked rows to remove it later and just cleanup the column variables.
			result.borked_rows.insert(static_cast<idx_t>(result.number_of_rows));
			result.cur_col_id = 0;
			result.chunk_col_id = 0;
		}
		Reset();
		return true;
	}
	return false;
}

void StringValueResult::QuotedNewLine(StringValueResult &result) {
	result.quoted_new_line = true;
}

void StringValueResult::NullPaddingQuotedNewlineCheck() const {
	// We do some checks for null_padding correctness
	if (line_record_rows) {
		// every listed break ends a line record, so no value spans the records parallel scans split on
		return;
	}
	if (state_machine.options.null_padding.GetValue() && iterator.IsBoundarySet() && quoted_new_line) {
		// If we have null_padding set, we found a quoted new line, we are scanning the file in parallel; We error.
		LinesPerBoundary lines_per_batch(iterator.GetBoundaryIdx(), lines_read);
		auto csv_error = CSVError::NullPaddingFail(state_machine.options, lines_per_batch, path);
		error_handler.Error(csv_error, true);
	}
}

void StringValueResult::InvalidateUnwrittenColumns(idx_t first_unwritten_col) {
	// A borked row is sliced out of the chunk later on, but the slice still spans it - the columns we never got around
	// to writing must not be left as uninitialized string_t values with their valid bit set
	if (borked_rows.find(static_cast<idx_t>(number_of_rows)) == borked_rows.end()) {
		return;
	}
	for (idx_t col_idx = first_unwritten_col; col_idx < validity_mask.size(); col_idx++) {
		validity_mask[col_idx]->SetInvalid(static_cast<idx_t>(number_of_rows));
	}
}

void StringValueResult::CheckForceNotNullPadding() {
	const auto &force_not_null = state_machine.options.force_not_null;
	idx_t chunk_idx = chunk_col_id;
	for (idx_t col_idx = cur_col_id; col_idx < number_of_columns && col_idx < force_not_null.size(); col_idx++) {
		if (projecting_columns && !projected_columns[col_idx]) {
			continue;
		}
		AddForcedNotNull(col_idx, chunk_idx, last_position);
		chunk_idx++;
	}
}

void StringValueResult::StoreLinePosition() {
	// a removed row leaves number_of_rows at -1, nothing reads a position for it
	if (number_of_rows >= 0) {
		line_positions_per_row[static_cast<idx_t>(number_of_rows)] = current_line_position;
		line_numbers_per_row[static_cast<idx_t>(number_of_rows)] = lines_read;
	}
}

bool StringValueResult::AddRowInternal() {
	units_before_field = 0;
	LinePosition current_line_start = {iterator.pos.buffer_idx, iterator.pos.buffer_pos, buffer_size};
	return AddRowInternal(current_line_start);
}

bool StringValueResult::AddRowInternal(LinePosition line_end) {
	idx_t current_line_size = line_end - current_line_position.end;
	current_line_position.begin = current_line_position.end;
	current_line_position.end = line_end;
	if (current_line_size > state_machine.options.maximum_line_size.GetValue()) {
		current_errors.Insert(MAXIMUM_LINE_SIZE, 1, chunk_col_id, last_position, current_line_size);
	}
	if (!state_machine.options.null_padding.GetValue()) {
		for (idx_t col_idx = cur_col_id; col_idx < number_of_columns; col_idx++) {
			current_errors.Insert(TOO_FEW_COLUMNS, col_idx - 1, chunk_col_id, last_position);
		}
	} else {
		CheckForceNotNullPadding();
	}

	const auto chunk_col_id_before = chunk_col_id;
	if (current_errors.HandleErrors(*this)) {
		InvalidateUnwrittenColumns(chunk_col_id_before);

		D_ASSERT(buffer_handles.find(current_line_position.begin.buffer_idx) != buffer_handles.end());
		D_ASSERT(buffer_handles.find(current_line_position.end.buffer_idx) != buffer_handles.end());
		StoreLinePosition();
		number_of_rows++;
		if (static_cast<idx_t>(number_of_rows) >= result_size) {
			// We have a full chunk
			return true;
		}
		return false;
	}
	NullPaddingQuotedNewlineCheck();
	quoted_new_line = false;
	// We need to check if we are getting the correct number of columns here.
	// If columns are correct, we add it, and that's it.
	if (cur_col_id < number_of_columns) {
		// We have too few columns:
		if (null_padding) {
			while (cur_col_id < number_of_columns) {
				bool empty = false;
				if (cur_col_id < state_machine.options.force_not_null.size()) {
					empty = state_machine.options.force_not_null[cur_col_id];
				}
				if (projecting_columns) {
					if (!projected_columns[cur_col_id]) {
						cur_col_id++;
						continue;
					}
				}
				if (empty && parse_types[chunk_col_id].type_id == LogicalTypeId::VARCHAR) {
					static_cast<string_t *>(vector_ptr[chunk_col_id])[number_of_rows] = string_t();
				} else {
					validity_mask[chunk_col_id]->SetInvalid(static_cast<idx_t>(number_of_rows));
				}
				cur_col_id++;
				chunk_col_id++;
			}
		} else {
			// If we are not null-padding this is an error
			if (!state_machine.options.IgnoreErrors()) {
				bool first_nl = false;
				auto borked_line =
				    current_line_position.ReconstructCurrentLine(first_nl, buffer_handles, PrintErrorLine());
				LinesPerBoundary lines_per_batch(iterator.GetBoundaryIdx(), lines_read);
				if (current_line_position.begin == last_position) {
					auto csv_error = CSVError::IncorrectColumnAmountError(
					    state_machine.options, cur_col_id - 1, lines_per_batch, borked_line,
					    current_line_position.begin.GetGlobalPosition(requested_size, first_nl),
					    last_position.GetGlobalPosition(requested_size, first_nl), path);
					error_handler.Error(csv_error, try_row);
				} else {
					auto csv_error = CSVError::IncorrectColumnAmountError(
					    state_machine.options, cur_col_id - 1, lines_per_batch, borked_line,
					    current_line_position.begin.GetGlobalPosition(requested_size, first_nl),
					    last_position.GetGlobalPosition(requested_size), path);
					error_handler.Error(csv_error, try_row);
				}
			}
			// If we are here we ignore_errors, so we delete this line
			RemoveLastLine();
		}
	}
	D_ASSERT(buffer_handles.find(current_line_position.begin.buffer_idx) != buffer_handles.end());
	D_ASSERT(buffer_handles.find(current_line_position.end.buffer_idx) != buffer_handles.end());
	StoreLinePosition();
	cur_col_id = 0;
	chunk_col_id = 0;
	number_of_rows++;
	if (static_cast<idx_t>(number_of_rows) >= result_size) {
		// We have a full chunk
		return true;
	}
	return false;
}

void StringValueResult::SetLastPositionAfterNewline(const idx_t buffer_pos) {
	if (states.IsCarriageReturn() && !LoneCarriageReturn(buffer_ptr, buffer_size, buffer_pos)) {
		last_position.buffer_pos = buffer_pos + 2;
	} else {
		last_position.buffer_pos = buffer_pos + 1;
	}
}

bool StringValueResult::AddRow(StringValueResult &result, const idx_t buffer_pos) {
	idx_t value_end = buffer_pos;
	if (result.line_record_rows && result.states.WasState(CSVState::ESCAPED_RETURN) &&
	    result.states.IsState(CSVState::RECORD_SEPARATOR) && value_end > result.last_position.buffer_pos) {
		// the line feed completed the pair of a pending return, which ends the value before the return
		value_end--;
	}
	if (result.last_position.buffer_pos <= buffer_pos) {
		// We add the value
		if (result.line_record_rows && result.RecordEndsInsideQuotes()) {
			// the line break ended the record inside an open quote
			result.AddUnterminatedQuoteNull();
		} else if (result.quoted) {
			if (result.embedded_quote_fields) {
				result.DemoteUnenclosedQuotedValue(result.buffer_ptr + result.last_position.buffer_pos,
				                                   value_end - result.last_position.buffer_pos);
			}
			if (result.quoted) {
				AddQuotedValue(result, value_end);
			} else {
				AddPossiblyEscapedValue(result, value_end, result.buffer_ptr + result.last_position.buffer_pos,
				                        value_end - result.last_position.buffer_pos, false);
			}
		} else {
			const char *value_ptr = result.buffer_ptr + result.last_position.buffer_pos;
			idx_t size = value_end - result.last_position.buffer_pos;
			if (result.escaped) {
				AddPossiblyEscapedValue(result, value_end, value_ptr, size, size == 0);
			} else {
				result.AddValueToVector(value_ptr, size);
			}
		}
		result.SetLastPositionAfterNewline(buffer_pos);
	}

	// We add the value
	return result.AddRowInternal();
}

bool StringValueResult::AddRowWithoutValue(StringValueResult &result, const idx_t buffer_pos) {
	if (result.last_position.buffer_pos <= buffer_pos) {
		result.SkipValueInternal();
		result.SetLastPositionAfterNewline(buffer_pos);
	}
	return result.AddRowInternal();
}

void StringValueResult::InvalidState(StringValueResult &result) {
	if (result.quoted || result.FileEndsInsideQuotes()) {
		// record one unterminated-quotes error per column
		if (!result.current_errors.HasErrorType(UNTERMINATED_QUOTES, result.cur_col_id)) {
			result.current_errors.Insert(UNTERMINATED_QUOTES, result.cur_col_id, result.chunk_col_id,
			                             result.last_position);
		}
	} else {
		LinesPerBoundary lines_per_batch(result.iterator.GetBoundaryIdx(), result.lines_read);
		bool first_nl = false;
		auto borked_line = result.current_line_position.ReconstructCurrentLine(first_nl, result.buffer_handles,
		                                                                       result.PrintErrorLine());
		CSVError csv_error;
		auto error = CSVError::InvalidState(
		    result.state_machine.options, result.cur_col_id, lines_per_batch, borked_line,
		    result.current_line_position.begin.GetGlobalPosition(result.requested_size, first_nl),
		    result.last_position.GetGlobalPosition(result.requested_size, first_nl), result.path);
		result.error_handler.Error(error, true);
	}
}

bool StringValueResult::CarriageReturnPair() const {
	if (!states.IsCarriageReturn()) {
		return false;
	}
	// the buffer of the result lags behind the iterator while a value that spans two buffers is read
	auto &buffer = *buffer_handles.at(iterator.pos.buffer_idx);
	return !LoneCarriageReturn(buffer.Ptr(), buffer.actual_size, iterator.pos.buffer_pos);
}

void StringValueResult::StartLineAfterEmptyLine() {
	// The empty lines before a row are not part of its size: the next line starts at the last byte of this line break
	idx_t line_break_pos = iterator.pos.buffer_pos;
	if (CarriageReturnPair()) {
		line_break_pos++;
	}
	current_line_position.begin = current_line_position.end;
	current_line_position.end = {iterator.pos.buffer_idx, line_break_pos, buffer_size};
}

bool StringValueResult::EmptyLine(StringValueResult &result, const idx_t buffer_pos) {
	// We care about empty lines if this is a single column csv file
	const LinePosition line_start = result.last_position;
	result.last_position = {result.iterator.pos.buffer_idx, result.iterator.pos.buffer_pos + 1, result.buffer_size};
	if (result.CarriageReturnPair()) {
		result.last_position.buffer_pos++;
	}
	result.StartLineAfterEmptyLine();
	if (result.number_of_columns == 1) {
		bool empty_is_null = false;
		for (idx_t i = 0; i < result.null_str_count && !empty_is_null; i++) {
			empty_is_null = result.null_str_size[i] == 0;
		}
		if (empty_is_null) {
			if (!result.AddForcedNotNull(0, 0, line_start)) {
				result.validity_mask[0]->SetInvalid(static_cast<idx_t>(result.number_of_rows));
			} else if (result.parse_types[0].type_id != LogicalTypeId::VARCHAR) {
				if (result.current_errors.HandleErrors(result)) {
					result.InvalidateUnwrittenColumns(0);
				} else {
					result.validity_mask[0]->SetInvalid(static_cast<idx_t>(result.number_of_rows));
				}
			}
			result.StoreLinePosition();
			result.number_of_rows++;
		}
		if (static_cast<idx_t>(result.number_of_rows) >= result.result_size) {
			// We have a full chunk
			return true;
		}
	}
	return false;
}

StringValueScanner::StringValueScanner(idx_t scanner_idx_p, const shared_ptr<CSVBufferManager> &buffer_manager,
                                       const shared_ptr<CSVStateMachine> &state_machine,
                                       const shared_ptr<CSVErrorHandler> &error_handler,
                                       const shared_ptr<CSVFileScan> &csv_file_scan, bool sniffing,
                                       const CSVIterator &boundary, idx_t result_size, bool can_suspend_p)
    : BaseScanner(buffer_manager, state_machine, error_handler, sniffing, csv_file_scan, boundary),
      scanner_idx(scanner_idx_p),
      result(states, *state_machine, cur_buffer_handle, BufferAllocator::Get(buffer_manager->context), result_size,
             iterator.pos.buffer_pos, *error_handler, iterator, csv_file_scan, lines_read, sniffing,
             buffer_manager->GetFilePath(), scanner_idx_p, used_unstrictness),
      start_pos(0), can_suspend(can_suspend_p) {
	if (scanner_idx == 0 && csv_file_scan) {
		lines_read += csv_file_scan->skipped_rows;
	}
	iterator.buffer_size = state_machine->options.buffer_size_option.GetValue();
	result.try_row = scanner_idx == LINE_FINDER_ID;
}

StringValueScanner::StringValueScanner(const shared_ptr<CSVBufferManager> &buffer_manager,
                                       const shared_ptr<CSVStateMachine> &state_machine,
                                       const shared_ptr<CSVErrorHandler> &error_handler, idx_t result_size,
                                       const CSVIterator &boundary)
    : BaseScanner(buffer_manager, state_machine, error_handler, false, nullptr, boundary), scanner_idx(0),
      result(states, *state_machine, cur_buffer_handle, Allocator::DefaultAllocator(), result_size,
             iterator.pos.buffer_pos, *error_handler, iterator, csv_file_scan, lines_read, sniffing,
             buffer_manager->GetFilePath(), 0, used_unstrictness),
      start_pos(0), can_suspend(false) {
	if (scanner_idx == 0 && csv_file_scan) {
		lines_read += csv_file_scan->skipped_rows;
	}
	iterator.buffer_size = state_machine->options.buffer_size_option.GetValue();
}

unique_ptr<StringValueScanner> StringValueScanner::GetCSVScanner(ClientContext &context, CSVReaderOptions &options,
                                                                 const MultiFileOptions &file_options) {
	auto state_machine = make_shared_ptr<CSVStateMachine>(options, options.dialect_options.state_machine_options,
	                                                      CSVStateMachineCache::Get(context));

	state_machine->dialect_options.num_cols = options.dialect_options.num_cols;
	state_machine->dialect_options.header = options.dialect_options.header;
	auto buffer_manager = CSVBufferManager::Open(context, options, options.file_path, false);
	idx_t rows_to_skip = state_machine->options.GetSkipRows() + state_machine->options.GetHeader();
	rows_to_skip = std::max(rows_to_skip, state_machine->dialect_options.rows_until_header +
	                                          state_machine->dialect_options.header.GetValue());
	auto it = BaseScanner::SkipCSVRows(buffer_manager, state_machine, rows_to_skip);
	auto scanner = make_uniq<StringValueScanner>(buffer_manager, state_machine, make_shared_ptr<CSVErrorHandler>(),
	                                             STANDARD_VECTOR_SIZE, it);
	scanner->csv_file_scan = make_shared_ptr<CSVFileScan>(context, options.file_path, options, file_options);
	scanner->csv_file_scan->InitializeProjection();
	return scanner;
}

bool StringValueScanner::FinishedIterator() const {
	return iterator.done;
}

StringValueResult &StringValueScanner::ParseChunk() {
	if (suspended) {
		// Resuming a chunk that suspended on a buffer load, we keep the parsed rows until here
		ResumeParse();
		return result;
	}
	result.Reset();
	ParseChunkInternal(result);
	return result;
}

void StringValueScanner::ResumeParse() {
	suspended = false;
	if (iterator.IsBoundarySet()) {
		// This got blocked at TryMoveToNextBuffer(); so we gotta finish the boundary scan
		FinishBoundaryScan(TryMoveToNextBuffer() == MoveBufferResult::MOVED);
	} else {
		ProcessRemainingBuffers();
	}
}

void StringValueScanner::Flush(DataChunk &insert_chunk) {
	do {
		auto &process_result = ParseChunk();
		if (IsSuspended()) {
			// Suspended on a buffer load
			return;
		}
		// First Get Parsed Chunk
		auto &parse_chunk = process_result.ToChunk();
		insert_chunk.Reset();
		// We have to check if we got to error
		error_handler->ErrorIfNeeded();
		if (parse_chunk.size() == 0) {
			return;
		}
		// convert the columns in the parsed chunk to the types of the table
		insert_chunk.SetChildCardinality(parse_chunk.size());

		// We keep track of the borked lines, in case we are ignoring errors
		D_ASSERT(csv_file_scan);

		auto &names = csv_file_scan->GetNames();
		// Now Do the cast-aroo
		for (idx_t i = 0; i < csv_file_scan->column_ids.size(); i++) {
			idx_t result_idx = i;
			// the column of the file that this column of the parsed chunk holds
			idx_t file_col_idx = i;
			if (!csv_file_scan->projection_ids.empty()) {
				result_idx = csv_file_scan->projection_ids[i].second;
				file_col_idx = csv_file_scan->projection_ids[i].first;
			}
			if (i >= parse_chunk.ColumnCount()) {
				throw InvalidInputException("Mismatch between the schema of different files");
			}
			auto &parse_vector = parse_chunk.data[i];
			auto &result_vector = insert_chunk.data[result_idx];
			auto &type = result_vector.GetType();
			auto &parse_type = parse_vector.GetType();
			if (!type.IsJSONType() && (type == LogicalType::VARCHAR ||
			                           (type != LogicalType::VARCHAR && parse_type != LogicalType::VARCHAR))) {
				// reinterpret rather than reference
				result_vector.Reinterpret(parse_vector);
			} else {
				string error_message;
				if (VectorOperations::TryCast(buffer_manager->context, parse_vector, result_vector, parse_chunk.size(),
				                              &error_message, false, true)) {
					continue;
				}
				// An error happened, to propagate it we need to figure out the exact lines where the casting failed.
				auto inserted_validity = result_vector.Validity();
				auto parse_validity = parse_vector.Validity();
				const auto parse_values = FlatVector::GetData<string_t>(parse_vector);
				for (idx_t line_error = 0; line_error < parse_chunk.size(); line_error++) {
					if (inserted_validity.IsValid(line_error) || !parse_validity.IsValid(line_error)) {
						continue;
					}
					result.borked_rows.insert(line_error);
					if (state_machine->options.IgnoreErrors()) {
						continue;
					}
					LinesPerBoundary lines_per_batch(iterator.GetBoundaryIdx(),
					                                 result.line_numbers_per_row[line_error]);
					bool first_nl = false;
					auto &line_position = result.line_positions_per_row[line_error];
					auto borked_line =
					    line_position.ReconstructCurrentLine(first_nl, result.buffer_handles, result.PrintErrorLine());
					// The value can hold invalid UTF-8, the message with its bytes is sanitized
					string error_msg = "Could not convert string \"" + parse_values[line_error].GetString() +
					                   "\" to \'" + type.ToString() + "\'";
					FullLinePosition::SanitizeError(error_msg);
					idx_t row_byte_pos = 0;
					if (!(line_position.begin == line_position.end)) {
						row_byte_pos = line_position.begin.GetGlobalPosition(result.requested_size, first_nl);
					}
					auto csv_error = CSVError::CastError(state_machine->options, names[file_col_idx], error_msg,
					                                     file_col_idx, borked_line, lines_per_batch, row_byte_pos,
					                                     optional_idx::Invalid(), type.id(), result.path);
					error_handler->Error(csv_error);
				}
				// Either we are ignoring errors, or the error waits for the line counts of the earlier boundaries
				D_ASSERT(state_machine->options.ignore_errors.GetValue() || error_handler->AnyErrors());
			}
		}
		if (!result.borked_rows.empty()) {
			// We must remove the borked lines from our chunk
			SelectionVector successful_rows(parse_chunk.size());
			idx_t sel_idx = 0;
			for (idx_t row_idx = 0; row_idx < parse_chunk.size(); row_idx++) {
				if (result.borked_rows.find(row_idx) == result.borked_rows.end()) {
					successful_rows.set_index(sel_idx++, row_idx);
				}
			}
			// Now we slice the result
			insert_chunk.Slice(successful_rows, sel_idx);
			result.borked_rows.clear();
		}
		insert_chunk.SetChildCardinality(insert_chunk.size());
		// when every row of the chunk is rejected, the scan goes on
	} while (insert_chunk.size() == 0 && !FinishedIterator());
}

void StringValueScanner::Initialize() {
	states.Initialize();

	const bool past_end = !cur_buffer_handle || (!iterator.first_one && cur_buffer_handle->is_last_buffer &&
	                                             iterator.pos.buffer_pos >= cur_buffer_handle->actual_size);
	if (past_end) {
		// a part of the file that was handed out before the file was read, which lies past its end
		iterator.done = true;
		start_pos = iterator.GetGlobalCurrentPos();
		const idx_t buffer_size = cur_buffer_handle ? cur_buffer_handle->actual_size : 0;
		result.last_position = {iterator.pos.buffer_idx, iterator.pos.buffer_pos, buffer_size};
		result.current_line_position.begin = result.last_position;
		result.current_line_position.end = result.current_line_position.begin;
		return;
	}

	if (result.result_size != 1 && !(sniffing && state_machine->options.null_padding.GetValue() &&
	                                 !state_machine->options.dialect_options.skip_rows.IsSetByUser())) {
		SetStart();
	} else {
		start_pos = iterator.GetGlobalCurrentPos();
	}

	result.last_position = {iterator.pos.buffer_idx, iterator.pos.buffer_pos, cur_buffer_handle->actual_size};
	result.current_line_position.begin = result.last_position;
	result.current_line_position.end = result.current_line_position.begin;
}

void StringValueScanner::ProcessExtraRow() {
	result.NullPaddingQuotedNewlineCheck();
	idx_t to_pos = cur_buffer_handle->actual_size;
	while (iterator.pos.buffer_pos < to_pos) {
		state_machine->Transition(states, buffer_handle_ptr[iterator.pos.buffer_pos]);
		switch (states.states[1]) {
		case CSVState::INVALID:
			result.InvalidState(result);
			iterator.pos.buffer_pos++;
			return;
		case CSVState::RECORD_SEPARATOR:
			if (states.states[0] == CSVState::RECORD_SEPARATOR || states.states[0] == CSVState::NOT_SET) {
				result.EmptyLine(result, iterator.pos.buffer_pos);
				iterator.pos.buffer_pos++;
				lines_read++;
				return;
			} else if (states.states[0] != CSVState::CARRIAGE_RETURN) {
				if (result.IsCommentSet(result)) {
					result.UnsetComment(result, iterator.pos.buffer_pos);
				} else {
					result.AddRow(result, iterator.pos.buffer_pos);
				}
				iterator.pos.buffer_pos++;
				lines_read++;
				return;
			}
			// the line feed closes the pair of the carriage return that ended the row
			iterator.pos.buffer_pos++;
			if (state_machine->transition_array[static_cast<uint8_t>('\n')][static_cast<uint8_t>(CSVState::STANDARD)] ==
			        CSVState::RECORD_SEPARATOR ||
			    result.line_record_rows) {
				// the row behind it is the next scanner's when a line feed of its own ends a row, and under line
				// records the next scanner starts on this pair
				return;
			}
			break;
		case CSVState::CARRIAGE_RETURN:
			if (states.states[0] != CSVState::RECORD_SEPARATOR && states.states[0] != CSVState::NOT_SET &&
			    states.states[0] != CSVState::CARRIAGE_RETURN) {
				if (result.IsCommentSet(result)) {
					result.UnsetComment(result, iterator.pos.buffer_pos);
				} else {
					result.AddRow(result, iterator.pos.buffer_pos);
				}
				iterator.pos.buffer_pos++;
				lines_read++;
				return;
			} else {
				result.EmptyLine(result, iterator.pos.buffer_pos);
				iterator.pos.buffer_pos++;
				lines_read++;
				return;
			}
			break;
		case CSVState::DELIMITER:
			result.AddValue(result, iterator.pos.buffer_pos);
			iterator.pos.buffer_pos++;
			break;
		case CSVState::QUOTED:
		case CSVState::QUOTED_NO_FIELD:
			if (states.states[0] == CSVState::FIELD_START) {
				// the inert escapes before the opening quote are not part of the quoted value
				result.escaped = false;
			}
			if (states.states[0] == CSVState::UNQUOTED || states.states[0] == CSVState::UNQUOTED_IN_FIELD) {
				result.SetEscaped(result);
			}
			result.SetQuoted(result, iterator.pos.buffer_pos);
			iterator.pos.buffer_pos++;
			while (states.states[1] == CSVState::QUOTED && iterator.pos.buffer_pos < to_pos - 1 &&
			       state_machine->transition_array
			           .skip_quoted[static_cast<uint8_t>(buffer_handle_ptr[iterator.pos.buffer_pos])]) {
				iterator.pos.buffer_pos++;
			}
			break;
		case CSVState::ESCAPE:
		case CSVState::UNQUOTED_ESCAPE:
		case CSVState::ESCAPED_RETURN:
		case CSVState::FIELD_START:
		case CSVState::FIELD_QUOTE:
		case CSVState::ESCAPE_NO_FIELD:
			result.SetEscaped(result);
			iterator.pos.buffer_pos++;
			break;
		case CSVState::STANDARD:
			iterator.pos.buffer_pos++;
			while (state_machine->transition_array
			           .skip_standard[static_cast<uint8_t>(buffer_handle_ptr[iterator.pos.buffer_pos])] &&
			       iterator.pos.buffer_pos < to_pos - 1) {
				iterator.pos.buffer_pos++;
			}
			break;
		case CSVState::UNQUOTED:
		case CSVState::UNQUOTED_IN_FIELD: {
			result.SetUnquoted(result);
			iterator.pos.buffer_pos++;
			break;
		}
		case CSVState::COMMENT:
			result.SetComment(result, iterator.pos.buffer_pos);
			iterator.pos.buffer_pos++;
			while (state_machine->transition_array
			           .skip_comment[static_cast<uint8_t>(buffer_handle_ptr[iterator.pos.buffer_pos])] &&
			       iterator.pos.buffer_pos < to_pos - 1) {
				iterator.pos.buffer_pos++;
			}
			break;
		case CSVState::QUOTED_NEW_LINE:
			result.quoted_new_line = true;
			result.NullPaddingQuotedNewlineCheck();
			iterator.pos.buffer_pos++;
			break;
		default:
			iterator.pos.buffer_pos++;
			break;
		}
	}
}

string_t StringValueScanner::RemoveEscape(const char *str_ptr, idx_t end, char escape, char quote, bool escape_works,
                                          bool escape_inert_at_field_start, bool doubled_quotes, Vector &vector) {
	idx_t start = 0;
	if (escape_inert_at_field_start) {
		// every escape before the field's first content is inert and drops without escaping anything
		while (start < end && str_ptr[start] == escape) {
			start++;
		}
	}
	auto removed_escapes = StringVector::EmptyString(vector, end - start);
	auto removed_escapes_ptr = removed_escapes.GetDataWriteable();
	idx_t str_pos = 0;
	bool just_escaped = false;
	for (idx_t cur_pos = start; cur_pos < end; cur_pos++) {
		const char c = str_ptr[cur_pos];
		if (escape_works && c == escape && !just_escaped) {
			just_escaped = true;
		} else if (c == quote) {
			if (doubled_quotes && !just_escaped && cur_pos + 1 < end && str_ptr[cur_pos + 1] == quote) {
				// a doubled quote is one quote
				cur_pos++;
			}
			removed_escapes_ptr[str_pos++] = c;
			just_escaped = false;
		} else {
			just_escaped = false;
			removed_escapes_ptr[str_pos++] = c;
		}
	}
	removed_escapes.SetSizeAndFinalize(UnsafeNumericCast<uint32_t>(str_pos), end - start);
	return removed_escapes;
}

static bool IsUnicodeWhitespace(int32_t code_point) {
	// Java's isWhitespace, the space separators except the non breaking ones plus the line and paragraph separators
	return (code_point >= 0x09 && code_point <= 0x0D) || code_point == 0x20 ||
	       (code_point >= 0x1C && code_point <= 0x1F) || code_point == 0x1680 ||
	       (code_point >= 0x2000 && code_point <= 0x200A && code_point != 0x2007) || code_point == 0x2028 ||
	       code_point == 0x2029 || code_point == 0x205F || code_point == 0x3000;
}

string_t StringValueScanner::ResolveEmbeddedQuotes(const char *str_ptr, idx_t size, char escape, char quote,
                                                   const string &separator, CSVEscapeMode escape_mode,
                                                   bool doubled_quotes, idx_t units_before, vector<char> &scratch) {
	// the separator is one character to the embedded quote rule, which UTF-8 may spell in several bytes
	auto prev_is_separator = [&](idx_t pos) {
		return pos >= separator.size() &&
		       memcmp(str_ptr + pos - separator.size(), separator.data(), separator.size()) == 0;
	};
	auto next_is_separator = [&](idx_t pos) {
		return pos + 1 + separator.size() <= size && memcmp(str_ptr + pos + 1, separator.data(), separator.size()) == 0;
	};
	if (size > string_t::MAX_STRING_SIZE) {
		throw OutOfRangeException("Cannot create a string of size: '%d', the maximum supported string size is: '%d'",
		                          size, string_t::MAX_STRING_SIZE);
	}
	// the normalized text is at most as long as the raw bytes and is copied or converted before the next field
	if (scratch.size() < size) {
		scratch.resize(size);
	}
	auto result_ptr = scratch.data();
	idx_t result_pos = 0;
	idx_t units = units_before;
	auto add_units = [&units](idx_t count) {
		units = units <= StringValueResult::TOGGLE_QUOTE_WINDOW ? units + count : units;
	};
	bool in_quotes = false;
	bool in_field = false;
	bool all_whitespace = true;
	bool just_escaped = false;
	for (idx_t pos = 0; pos < size;) {
		const char c = str_ptr[pos];
		const bool has_next = pos + 1 < size;
		if (c == escape && escape != '\0' && !just_escaped) {
			if (escape_mode == CSVEscapeMode::QUOTES_ONLY) {
				if ((in_quotes || in_field) && has_next && (str_ptr[pos + 1] == quote || str_ptr[pos + 1] == escape)) {
					// an escaped quote or escape character, while any other escape is consumed without effect
					result_ptr[result_pos++] = str_ptr[pos + 1];
					all_whitespace = false;
					add_units(2);
					pos += 2;
					continue;
				}
				add_units(1);
				pos++;
				continue;
			}
			if (escape_mode == CSVEscapeMode::ANYWHERE || in_quotes) {
				// the escape consumes itself and keeps the next character as plain content
				just_escaped = true;
				add_units(1);
				pos++;
				continue;
			}
			// outside quotes the quoted rule reads the escape as plain content
		}
		if (c == quote && !just_escaped) {
			if (doubled_quotes && (in_quotes || in_field) && has_next && str_ptr[pos + 1] == quote) {
				// a doubled quote is one quote
				result_ptr[result_pos++] = quote;
				all_whitespace = false;
				in_field = !in_field;
				add_units(2);
				pos += 2;
				continue;
			}
			// a lone quote toggles the quote state and is a kept literal away from the line start and separators
			if (units > 2 && pos > 0 && !prev_is_separator(pos) && has_next && !next_is_separator(pos)) {
				if (all_whitespace && result_pos > 0) {
					// a kept literal discards a field of only whitespace before it
					result_pos = 0;
				} else {
					result_ptr[result_pos++] = quote;
					all_whitespace = false;
				}
			}
			in_quotes = !in_quotes;
			in_field = !in_field;
			add_units(1);
			pos++;
			continue;
		}
		// a plain character sets the field flag and counts one UTF-16 unit, or two beyond the basic plane
		just_escaped = false;
		int decoded_len = 1;
		int32_t code_point = -1;
		if (!Utf8Proc::TryUTF8ToCodepoint(str_ptr + pos, decoded_len, size - pos, code_point)) {
			// an invalid byte stands alone, as the field may hold any bytes
			decoded_len = 1;
			code_point = -1;
		}
		const auto char_len = UnsafeNumericCast<idx_t>(decoded_len);
		all_whitespace = all_whitespace && IsUnicodeWhitespace(code_point);
		for (idx_t i = 0; i < char_len; i++) {
			result_ptr[result_pos++] = str_ptr[pos + i];
		}
		in_field = true;
		add_units(code_point >= 0x10000 ? 2 : 1);
		pos += char_len;
	}
	return string_t(scratch.data(), UnsafeNumericCast<uint32_t>(result_pos));
}

void StringValueScanner::ProcessOverBufferValue() {
	// a carriage return that ended the previous buffer stays the current state, its line feed may start this one
	const bool carriage_return_pending = states.IsCarriageReturn();
	// Process first string
	if (result.last_position.buffer_pos < previous_buffer_handle->actual_size) {
		states.Initialize();
	}

	string over_buffer_string;
	auto previous_buffer = previous_buffer_handle->Ptr();
	idx_t j = 0;
	result.quoted = false;
	// a quote inside a field marks its value as escaped without an escape character as well
	const bool has_escape = result.state_machine.dialect_options.state_machine_options.escape != '\0';
	const bool doubled_quotes = result.state_machine.dialect_options.state_machine_options.DoubledQuotes();
	for (idx_t i = result.last_position.buffer_pos; i < previous_buffer_handle->actual_size; i++) {
		state_machine->Transition(states, previous_buffer[i]);
		if (states.EmptyLine() || states.IsCurrentNewRow()) {
			continue;
		}
		if (states.NewRow() || states.NewValue()) {
			break;
		} else if (!result.comment) {
			over_buffer_string += previous_buffer[i];
		}
		if (states.states[1] == CSVState::QUOTED && states.states[0] == CSVState::FIELD_START) {
			// the inert escapes before the opening quote are not part of the quoted value
			result.escaped = false;
		}
		if (states.IsQuoted()) {
			result.SetQuoted(result, j);
		}
		if (states.IsUnquoted()) {
			result.SetUnquoted(result);
		}
		if (states.IsEscaped() && (has_escape || states.IsState(CSVState::FIELD_QUOTE))) {
			result.escaped = true;
		}
		if (doubled_quotes && states.states[1] == CSVState::QUOTED &&
		    (states.states[0] == CSVState::UNQUOTED || states.states[0] == CSVState::UNQUOTED_IN_FIELD ||
		     states.states[0] == CSVState::MAYBE_QUOTED)) {
			// a doubled quote reopening the quoted section collapses without an escape character too
			result.escaped = true;
		}
		if (states.IsComment()) {
			result.SetComment(result, j);
		}
		if (states.IsInvalid()) {
			result.InvalidState(result);
		}
		j++;
	}
	if (over_buffer_string.empty() && carriage_return_pending) {
		if (!iterator.IsBoundarySet()) {
			// Skip the line feed of a \r\n that the buffer end split, a line feed of its own ends a line
			if (buffer_handle_ptr[iterator.pos.buffer_pos] == '\n' && previous_buffer_handle->actual_size > 0 &&
			    previous_buffer[previous_buffer_handle->actual_size - 1] == '\r') {
				state_machine->Transition(states, buffer_handle_ptr[iterator.pos.buffer_pos++]);
				result.last_position = {iterator.pos.buffer_idx, iterator.pos.buffer_pos, result.buffer_size};
				return;
			}
		} else {
			const auto &transitions = state_machine->transition_array;
			const bool line_feed_ends_row =
			    transitions[static_cast<uint8_t>('\n')][static_cast<uint8_t>(CSVState::STANDARD)] ==
			    CSVState::RECORD_SEPARATOR;
			const bool carriage_return_ends_row =
			    transitions[static_cast<uint8_t>('\r')][static_cast<uint8_t>(CSVState::CARRIAGE_RETURN)] ==
			    CSVState::CARRIAGE_RETURN;
			if (buffer_handle_ptr[iterator.pos.buffer_pos] == '\n') {
				// the line feed closes the pair the buffer end split
				const CSVStates before_line_feed = states;
				state_machine->Transition(states, buffer_handle_ptr[iterator.pos.buffer_pos++]);
				const bool at_end = iterator.pos.buffer_pos >= cur_buffer_handle->actual_size;
				if (line_feed_ends_row || at_end || result.line_record_rows) {
					// the rows behind it are the next scanner's, which under line records starts on this pair
					result.last_position = {iterator.pos.buffer_idx, iterator.pos.buffer_pos, result.buffer_size};
					return;
				}
				const bool empty_line_follows =
				    buffer_handle_ptr[iterator.pos.buffer_pos] == '\r' &&
				    (carriage_return_ends_row || (iterator.pos.buffer_pos + 1 < cur_buffer_handle->actual_size &&
				                                  buffer_handle_ptr[iterator.pos.buffer_pos + 1] == '\n'));
				if (empty_line_follows) {
					// an empty line behind the pair is read here, the next scanner starts behind the first row end
					state_machine->Transition(states, buffer_handle_ptr[iterator.pos.buffer_pos]);
					result.EmptyLine(result, iterator.pos.buffer_pos);
					lines_read++;
					iterator.pos.buffer_pos++;
					if (iterator.pos.buffer_pos < cur_buffer_handle->actual_size &&
					    buffer_handle_ptr[iterator.pos.buffer_pos] == '\n') {
						state_machine->Transition(states, buffer_handle_ptr[iterator.pos.buffer_pos++]);
					}
					result.last_position = {iterator.pos.buffer_idx, iterator.pos.buffer_pos, result.buffer_size};
					return;
				}
				// anything else behind the pair is read as before, from the line feed on
				states = before_line_feed;
				iterator.pos.buffer_pos--;
			} else if (buffer_handle_ptr[iterator.pos.buffer_pos] == '\r' && carriage_return_ends_row) {
				// a carriage return right behind the one that ended the previous buffer is an empty line
				state_machine->Transition(states, buffer_handle_ptr[iterator.pos.buffer_pos]);
				result.EmptyLine(result, iterator.pos.buffer_pos);
				lines_read++;
				iterator.pos.buffer_pos++;
				if (iterator.pos.buffer_pos < cur_buffer_handle->actual_size &&
				    buffer_handle_ptr[iterator.pos.buffer_pos] == '\n') {
					state_machine->Transition(states, buffer_handle_ptr[iterator.pos.buffer_pos++]);
				}
				result.last_position = {iterator.pos.buffer_idx, iterator.pos.buffer_pos, result.buffer_size};
				return;
			}
			idx_t pre_carry_pos = iterator.pos.buffer_pos;
			while (iterator.pos.buffer_pos < cur_buffer_handle->actual_size &&
			       (buffer_handle_ptr[iterator.pos.buffer_pos] == '\n' ||
			        buffer_handle_ptr[iterator.pos.buffer_pos] == '\r')) {
				if (buffer_handle_ptr[iterator.pos.buffer_pos] == '\r') {
					if (result.last_position.buffer_pos <= previous_buffer_handle->actual_size) {
						// we add the value
						result.AddValue(result, previous_buffer_handle->actual_size);
						if (result.IsCommentSet(result)) {
							result.UnsetComment(result, iterator.pos.buffer_pos);
						} else {
							result.AddRow(result, previous_buffer_handle->actual_size);
						}
						state_machine->Transition(states, buffer_handle_ptr[iterator.pos.buffer_pos++]);
						while (iterator.pos.buffer_pos < cur_buffer_handle->actual_size &&
						       (buffer_handle_ptr[iterator.pos.buffer_pos] == '\r' ||
						        buffer_handle_ptr[iterator.pos.buffer_pos] == '\n')) {
							state_machine->Transition(states, buffer_handle_ptr[iterator.pos.buffer_pos++]);
						}
						return;
					}
				} else {
					if (iterator.pos.buffer_pos + 1 == cur_buffer_handle->actual_size) {
						return;
					}
				}
				state_machine->Transition(states, buffer_handle_ptr[iterator.pos.buffer_pos]);
				iterator.pos.buffer_pos++;
			} // Avoid double-counting when \r\r\n line endings split across buffer boundary: first \r triggers AddRow
			  // in previous buffer, remaining \r\n is here. Check first consumed char is \r (not \n) to avoid
			  // false-positives.
			if (over_buffer_string.empty() && iterator.pos.buffer_pos > pre_carry_pos &&
			    result.last_position.buffer_pos > previous_buffer_handle->actual_size &&
			    buffer_handle_ptr[pre_carry_pos] == '\r') {
				return;
			}
		}
	}
	// second buffer
	for (; iterator.pos.buffer_pos < cur_buffer_handle->actual_size; iterator.pos.buffer_pos++) {
		state_machine->Transition(states, buffer_handle_ptr[iterator.pos.buffer_pos]);
		if (states.EmptyLine()) {
			// an empty line at the start of the buffer ends the value read over the buffers
			break;
		}
		if (states.NewRow() || states.NewValue()) {
			break;
		} else if (!result.comment && !states.IsComment()) {
			over_buffer_string += buffer_handle_ptr[iterator.pos.buffer_pos];
		}
		if (states.states[1] == CSVState::QUOTED && states.states[0] == CSVState::FIELD_START) {
			// the inert escapes before the opening quote are not part of the quoted value
			result.escaped = false;
		}
		if (states.IsQuoted()) {
			result.SetQuoted(result, j);
		}
		if (states.IsComment()) {
			result.SetComment(result, j);
		}
		if (states.IsEscaped() && (has_escape || states.IsState(CSVState::FIELD_QUOTE))) {
			result.escaped = true;
		}
		if (doubled_quotes && states.states[1] == CSVState::QUOTED &&
		    (states.states[0] == CSVState::UNQUOTED || states.states[0] == CSVState::UNQUOTED_IN_FIELD ||
		     states.states[0] == CSVState::MAYBE_QUOTED)) {
			// a doubled quote reopening the quoted section collapses without an escape character too
			result.escaped = true;
		}
		if (states.IsInvalid()) {
			result.InvalidState(result);
		}
		j++;
	}
	if (result.line_record_rows && states.WasState(CSVState::ESCAPED_RETURN) &&
	    states.IsState(CSVState::RECORD_SEPARATOR) && !over_buffer_string.empty() &&
	    over_buffer_string.back() == '\r') {
		// the line feed completed the pair of a pending return, which ends the value before the return
		over_buffer_string.pop_back();
	}
	const bool file_ended =
	    cur_buffer_handle->is_last_buffer && iterator.pos.buffer_pos >= cur_buffer_handle->actual_size;
	if (file_ended && result.FileEndsInsideQuotes() && !result.allow_unterminated_quotes &&
	    !result.RecordEndsInsideQuotes()) {
		// the file ended inside a quoted value, recorded before the value itself is added, while line records
		// read the field left open as NULL instead
		result.current_errors.Insert(UNTERMINATED_QUOTES, result.cur_col_id, result.chunk_col_id, result.last_position);
	}
	// a record separator read right after a state reset is an empty line only when it does not end an open row or
	// comment
	const bool leading_empty_line = states.EmptyLine();
	const bool empty_line = leading_empty_line && result.cur_col_id == 0 && !result.comment;
	bool skip_value = false;
	if (result.projecting_columns && !leading_empty_line) {
		if (result.cur_col_id < result.number_of_columns && !result.projected_columns[result.cur_col_id]) {
			// only count a skipped column if we would have added a value, the text of a comment is not a value
			if (!states.IsNotSet() && (!result.comment || !over_buffer_string.empty())) {
				result.cur_col_id++;
			}
			skip_value = true;
		}
	}
	if (!skip_value && !result.comment && result.line_record_rows && result.RecordEndsInsideQuotes()) {
		// the line break ended the record inside an open quote
		result.AddUnterminatedQuoteNull();
	} else if (!skip_value) {
		string_t value;
		const auto &delimiter = result.state_machine.dialect_options.state_machine_options.delimiter.GetValue();
		const idx_t extra_delimiter_bytes = states.IsDelimiter() && !delimiter.empty() ? delimiter.size() - 1 : 0;
		bool removed_extra_delimiter_bytes = false;
		if (result.embedded_quote_fields && !result.comment && over_buffer_string.size() >= extra_delimiter_bytes) {
			result.DemoteUnenclosedQuotedValue(over_buffer_string.c_str(),
			                                   over_buffer_string.size() - extra_delimiter_bytes);
		}
		bool cast_errored = false;
		if (result.quoted && !result.comment) {
			if (over_buffer_string.size() < result.quoted_position + extra_delimiter_bytes) {
				throw InternalException(
				    "Value size is lower than the number of extra delimiter bytes in the ProcessOverBufferValue()");
			}
			// the closing quote and the spaces behind it are in front of the extra delimiter bytes
			const idx_t value_end = over_buffer_string.size() - extra_delimiter_bytes;
			removed_extra_delimiter_bytes = true;
			idx_t length;
			if (file_ended && result.FileEndsInOpenValue()) {
				// the value left open has no closing quote to remove
				length = OpenQuotedValueSize(over_buffer_string.c_str() + result.quoted_position,
				                             value_end - result.quoted_position, result.state_machine);
			} else {
				length = value_end - 1 - result.quoted_position;
				while (length > 0 && result.ignore_empty_values &&
				       over_buffer_string.c_str()[result.quoted_position + length] == ' ') {
					length--;
				}
			}
			value = string_t(over_buffer_string.c_str() + result.quoted_position, UnsafeNumericCast<uint32_t>(length));
			if (result.escaped) {
				if (result.cur_col_id >= result.number_of_columns && result.tolerate_extra_columns) {
					result.used_unstrictness = true;
				} else if (!result.HandleTooManyColumnsError(over_buffer_string.c_str(), over_buffer_string.size())) {
					const auto str_ptr = over_buffer_string.c_str() + result.quoted_position;
					if (result.parse_chunk.data[result.chunk_col_id].GetType() != LogicalType::VARCHAR) {
						// We cant have escapes on non varchar columns
						result.current_errors.Insert(CAST_ERROR, result.cur_col_id, result.chunk_col_id,
						                             result.last_position);
						if (!result.state_machine.options.IgnoreErrors()) {
							// We have to write the cast error message.
							std::ostringstream error;
							// Casting Error Message
							error << "Could not convert string \"" << std::string(str_ptr, length) << "\" to \'"
							      << LogicalTypeIdToString(result.parse_types[result.chunk_col_id].type_id) << "\'";
							auto error_string = error.str();
							FullLinePosition::SanitizeError(error_string);
							result.current_errors.ModifyErrorMessageOfLastError(error_string);
						}
						result.cur_col_id++;
						result.chunk_col_id++;
						cast_errored = true;
					} else {
						value = RemoveEscape(
						    str_ptr, length, state_machine->dialect_options.state_machine_options.escape.GetValue(),
						    state_machine->dialect_options.state_machine_options.quote.GetValue(),
						    state_machine->dialect_options.state_machine_options.EscapeWorksIn(result.quoted), false,
						    result.state_machine.dialect_options.state_machine_options.DoubledQuotes(),
						    result.parse_chunk.data[result.chunk_col_id]);
					}
				}
			}
		} else {
			value = string_t(over_buffer_string.c_str(), UnsafeNumericCast<uint32_t>(over_buffer_string.size()));
			if (result.escaped) {
				if (result.cur_col_id >= result.number_of_columns && result.tolerate_extra_columns) {
					result.used_unstrictness = true;
				} else if (!result.HandleTooManyColumnsError(over_buffer_string.c_str(), over_buffer_string.size())) {
					const auto &sm_options = result.state_machine.dialect_options.state_machine_options;
					if (sm_options.ToggleQuotes()) {
						// normalize the raw bytes without the trailing delimiter prefix, through the scratch heap
						value = ResolveEmbeddedQuotes(
						    over_buffer_string.c_str(), over_buffer_string.size() - extra_delimiter_bytes,
						    sm_options.escape.GetValue(), sm_options.quote.GetValue(), sm_options.delimiter.GetValue(),
						    sm_options.escape_mode.GetValue(), sm_options.DoubledQuotes(), result.units_before_field,
						    result.value_scratch);
						removed_extra_delimiter_bytes = true;
						if (file_ended && result.FileEndsInOpenToggleValue()) {
							// the record terminator that ended the file was read as the last bytes of the value
							const idx_t terminator_size = FinalTerminatorSize(
							    over_buffer_string.c_str(), over_buffer_string.size(), result.state_machine);
							value = string_t(value.GetData(),
							                 UnsafeNumericCast<uint32_t>(
							                     value.GetSize() - MinValue<idx_t>(terminator_size, value.GetSize())));
						}
					} else if (result.IsEscapedNullString(over_buffer_string.c_str(),
					                                      over_buffer_string.size() - extra_delimiter_bytes)) {
						value = string_t(over_buffer_string.c_str() + 1,
						                 UnsafeNumericCast<uint32_t>(over_buffer_string.size() - 1));
					} else if (result.parse_chunk.data[result.chunk_col_id].GetType() != LogicalType::VARCHAR) {
						// We cant have escapes on non varchar columns
						result.current_errors.Insert(CAST_ERROR, result.cur_col_id, result.chunk_col_id,
						                             result.last_position);
						if (!result.state_machine.options.IgnoreErrors()) {
							// We have to write the cast error message.
							std::ostringstream error;
							// Casting Error Message
							error << "Could not convert string \""
							      << over_buffer_string.substr(0, over_buffer_string.size() - extra_delimiter_bytes)
							      << "\" to \'"
							      << LogicalTypeIdToString(result.parse_types[result.chunk_col_id].type_id) << "\'";
							auto error_string = error.str();
							FullLinePosition::SanitizeError(error_string);
							result.current_errors.ModifyErrorMessageOfLastError(error_string);
						}
						result.cur_col_id++;
						result.chunk_col_id++;
						cast_errored = true;
					} else {
						value = RemoveEscape(over_buffer_string.c_str(), over_buffer_string.size(),
						                     sm_options.escape.GetValue(), sm_options.quote.GetValue(),
						                     sm_options.EscapeWorksIn(result.quoted),
						                     !result.quoted && sm_options.EscapeQuotesOnly(),
						                     sm_options.DoubledQuotes(), result.parse_chunk.data[result.chunk_col_id]);
					}
				}
			}
		}
		if (leading_empty_line) {
			if (empty_line) {
				result.EmptyLine(result, iterator.pos.buffer_pos);
				lines_read++;
			}
		} else if (!cast_errored && !states.IsNotSet() && (!result.comment || !value.Empty())) {
			idx_t value_size = value.GetSize();
			if (!removed_extra_delimiter_bytes) {
				if (extra_delimiter_bytes > value_size) {
					throw InternalException(
					    "Value size is lower than the number of extra delimiter bytes in the ProcessOverBufferValue()");
				}
				value_size -= extra_delimiter_bytes;
			}
			const auto &sm_options = result.state_machine.dialect_options.state_machine_options;
			result.AddValueToVector(value.GetData(), value_size, true,
			                        sm_options.EscapeAndCharacter(over_buffer_string.c_str(),
			                                                      over_buffer_string.size() - extra_delimiter_bytes));
		}
	} else if (empty_line) {
		result.EmptyLine(result, iterator.pos.buffer_pos);
		lines_read++;
	}

	const auto &delimiter_tail = result.state_machine.dialect_options.state_machine_options.delimiter.GetValue();
	const idx_t tail_extra_bytes = states.IsDelimiter() && !delimiter_tail.empty() ? delimiter_tail.size() - 1 : 0;
	// an empty line has no field to count
	if (result.embedded_quote_fields && !empty_line) {
		result.UpdateUnitsBeforeField(over_buffer_string.c_str(), over_buffer_string.size() >= tail_extra_bytes
		                                                              ? over_buffer_string.size() - tail_extra_bytes
		                                                              : 0);
	}
	if (states.NewRow() && !states.IsNotSet()) {
		if (result.IsCommentSet(result)) {
			result.UnsetComment(result, iterator.pos.buffer_pos);
		} else if (!empty_line) {
			result.AddRowInternal();
		}
		lines_read++;
	}

	if (iterator.pos.buffer_pos >= cur_buffer_handle->actual_size && cur_buffer_handle->is_last_buffer) {
		result.added_last_line = true;
	}
	if (states.IsCarriageReturn() &&
	    !LoneCarriageReturn(buffer_handle_ptr, cur_buffer_handle->actual_size, iterator.pos.buffer_pos)) {
		result.last_position = {iterator.pos.buffer_idx, ++iterator.pos.buffer_pos + 1, result.buffer_size};
	} else {
		result.last_position = {iterator.pos.buffer_idx, ++iterator.pos.buffer_pos, result.buffer_size};
	}
	// Be sure to reset the quoted and escaped variables
	result.quoted = false;
	result.escaped = false;
	result.was_quoted = false;
}

StringValueScanner::MoveBufferResult StringValueScanner::TryMoveToNextBuffer() {
	if (iterator.pos.buffer_pos < cur_buffer_handle->actual_size) {
		return MoveBufferResult::NOT_MOVED;
	}
	// a value spans at most two buffers, so the buffer before the previous one is never needed again:
	// release it before pinning the next one, keeping the peak at two pinned buffers per scanner
	previous_buffer_handle.reset();
	const idx_t next_buffer_idx = iterator.pos.buffer_idx + 1;
	shared_ptr<CSVBufferHandle> next_buffer;
	if (buffer_manager->GetBufferResidency(next_buffer_idx, next_buffer) == CSVBufferResidency::NEEDS_LOAD) {
		if (can_suspend && pending_buffer_idx != next_buffer_idx) {
			pending_buffer_idx = next_buffer_idx;
			return MoveBufferResult::NOT_IN_MEMORY;
		}
		next_buffer = buffer_manager->GetBuffer(next_buffer_idx);
	}
	if (next_buffer) {
		FinishMoveToNextBuffer(std::move(next_buffer));
		return MoveBufferResult::MOVED;
	}
	previous_buffer_handle = std::move(cur_buffer_handle);
	cur_buffer_handle.reset();
	buffer_handle_ptr = nullptr;
	// We do not care if it's a quoted new line on the last row of our file.
	result.quoted_new_line = false;
	// This means we reached the end of the file, we must add a last line if there is any to be added
	if (states.EmptyLine() || states.NewRow() || result.added_last_line || states.IsCurrentNewRow() ||
	    states.IsNotSet()) {
		if (result.cur_col_id > 0 && !states.IsCurrentNewRow() && !result.IsStateCurrent(CSVState::INVALID)) {
			// the last value was already added: finish the row that ends at the end of the file, padding or
			// erroring its missing columns and handling the errors recorded for it, as a newline would.
			// a newline state means the row was already finished: trailing empty lines leave a value that
			// does not start a row and must not be finished
			const LinePosition line_end = {iterator.pos.buffer_idx, previous_buffer_handle->actual_size,
			                               result.buffer_size};
			result.AddRowInternal(line_end);
			lines_read++;
		}
		result.cur_col_id = 0;
		result.chunk_col_id = 0;
	} else if (states.NewValue()) {
		// we add the value
		result.AddValue(result, previous_buffer_handle->actual_size);
		// And an extra empty value to represent what comes after the delimiter
		if (result.IsCommentSet(result)) {
			result.UnsetComment(result, iterator.pos.buffer_pos);
		} else {
			result.AddRow(result, previous_buffer_handle->actual_size);
		}
		lines_read++;
	} else if (result.FileEndsInsideQuotes() && !result.allow_unterminated_quotes && !result.RecordEndsInsideQuotes()) {
		// Unterminated quote, while line records read the field left open as NULL instead
		LinePosition current_line_start = {iterator.pos.buffer_idx, iterator.pos.buffer_pos, result.buffer_size};
		result.current_line_position.begin = result.current_line_position.end;
		result.current_line_position.end = current_line_start;
		result.InvalidState(result);
		if (!iterator.IsBoundarySet()) {
			// without a boundary there is no FinishBoundaryScan to handle the error of this row
			const auto chunk_col_id_before = result.chunk_col_id;
			if (result.current_errors.HandleErrors(result)) {
				result.InvalidateUnwrittenColumns(chunk_col_id_before);
				result.StoreLinePosition();
				result.number_of_rows++;
			}
		}
	} else {
		if (result.IsCommentSet(result)) {
			result.UnsetComment(result, iterator.pos.buffer_pos);
		} else {
			if (result.quoted && states.IsDelimiterBytes() && !result.allow_unterminated_quotes) {
				result.current_errors.Insert(UNTERMINATED_QUOTES, result.cur_col_id, result.chunk_col_id,
				                             result.last_position);
			}
			if (result.FileEndsInOpenValue()) {
				// AddRow then only ends the row
				result.AddOpenQuotedValue(previous_buffer_handle->actual_size);
			} else if (result.FileEndsInOpenToggleValue() &&
			           result.last_position.buffer_pos < previous_buffer_handle->actual_size) {
				// the toggle reads its whole field, the record terminator that ended the file is not part of the value
				const idx_t field_start = result.last_position.buffer_pos;
				result.final_terminator_size =
				    FinalTerminatorSize(result.buffer_ptr + field_start,
				                        previous_buffer_handle->actual_size - field_start, result.state_machine);
			}
			result.AddRow(result, previous_buffer_handle->actual_size);
		}
		lines_read++;
	}
	return MoveBufferResult::NOT_MOVED;
}

void StringValueScanner::FinishMoveToNextBuffer(shared_ptr<CSVBufferHandle> next_buffer) {
	previous_buffer_handle = std::move(cur_buffer_handle);
	cur_buffer_handle = std::move(next_buffer);
	iterator.pos.buffer_idx++;
	result.buffer_handles[cur_buffer_handle->buffer_idx] = cur_buffer_handle;

	iterator.pos.buffer_pos = 0;
	buffer_handle_ptr = cur_buffer_handle->Ptr();
	// Handle over-buffer value
	ProcessOverBufferValue();
	result.buffer_ptr = buffer_handle_ptr;
	result.buffer_size = cur_buffer_handle->actual_size;
}

void StringValueResult::SkipBOM() const {
	StringUtil::SkipBOM(buffer_ptr, buffer_size, iterator.pos.buffer_pos);
}

void StringValueResult::RemoveLastLine() {
	// potentially de-nullify values
	for (idx_t i = 0; i < chunk_col_id; i++) {
		validity_mask[i]->SetValid(static_cast<idx_t>(number_of_rows));
	}
	// reset column trackers
	cur_col_id = 0;
	chunk_col_id = 0;
	// decrement row counter
	number_of_rows--;
}
bool StringValueResult::PrintErrorLine() const {
	// To print a lint, result size must be different, than one (i.e., this is a SetStart() trying to figure out new
	// lines) And must either not be ignoring errors OR must be storing them in a rejects table.
	return result_size != 1 &&
	       (state_machine.options.store_rejects.GetValue() || !state_machine.options.ignore_errors.GetValue());
}

bool StringValueScanner::FirstValueEndsOnQuote(CSVIterator iterator) const {
	CSVStates current_state;
	current_state.Initialize(CSVState::STANDARD);
	const idx_t to_pos = iterator.GetEndPos();
	const auto quote = state_machine->dialect_options.state_machine_options.quote.GetValue();
	const auto start_pos = iterator.pos.buffer_pos;
	while (iterator.pos.buffer_pos < to_pos) {
		state_machine->Transition(current_state, buffer_handle_ptr[iterator.pos.buffer_pos++]);
		if (current_state.IsState(CSVState::DELIMITER) || current_state.IsState(CSVState::CARRIAGE_RETURN) ||
		    current_state.IsState(CSVState::RECORD_SEPARATOR)) {
			// a value that also starts with a quote is a regular quoted value
			const auto value_end = iterator.pos.buffer_pos - 2;
			return value_end > start_pos && buffer_handle_ptr[value_end] == quote &&
			       buffer_handle_ptr[start_pos] != quote;
		}
	}
	return false;
}

bool StringValueScanner::SkipUntilState(CSVState initial_state, CSVState until_state, CSVIterator &current_iterator,
                                        bool &quoted, bool exact, optional_ptr<CSVStates> end_states) const {
	CSVStates local_states;
	auto &current_state = end_states ? *end_states : local_states;
	current_state.Initialize(initial_state);
	bool first_column = true;
	// a carriage return before the start is not a row end of this search
	bool first_byte = true;
	const auto carriage_return = static_cast<uint8_t>(CSVState::CARRIAGE_RETURN);
	const bool lone_carriage_returns =
	    state_machine_strict->transition_array[static_cast<uint8_t>('\r')][carriage_return] ==
	    CSVState::CARRIAGE_RETURN;
	const idx_t to_pos = current_iterator.GetEndPos();
	skipper.SetBuffer(*cur_buffer_handle);
	while (current_iterator.pos.buffer_pos < to_pos) {
		state_machine_strict->Transition(current_state, buffer_handle_ptr[current_iterator.pos.buffer_pos++]);
		if (lone_carriage_returns && !first_byte && current_state.WasState(CSVState::CARRIAGE_RETURN) &&
		    !current_state.IsState(CSVState::RECORD_SEPARATOR) && !current_state.IsInvalid()) {
			// a carriage return of its own ended the row, the byte after it starts the next line
			current_iterator.pos.buffer_pos--;
			return true;
		}
		first_byte = false;
		if (current_state.IsState(CSVState::STANDARD) || current_state.IsState(CSVState::STANDARD_NEWLINE)) {
			skipper.SkipToStop(state_machine_strict->transition_array.skip_standard, to_pos,
			                   current_iterator.pos.buffer_pos);
		}
		if (current_state.IsState(CSVState::QUOTED)) {
			skipper.SkipToStop(state_machine_strict->transition_array.skip_quoted, to_pos,
			                   current_iterator.pos.buffer_pos);
		}
		if ((current_state.IsState(CSVState::DELIMITER) || current_state.IsState(CSVState::CARRIAGE_RETURN) ||
		     current_state.IsState(CSVState::RECORD_SEPARATOR)) &&
		    first_column) {
			if (buffer_handle_ptr[current_iterator.pos.buffer_pos - 1] ==
			    state_machine_strict->dialect_options.state_machine_options.quote.GetValue()) {
				quoted = true;
			}
		}
		if (current_state.WasState(CSVState::DELIMITER)) {
			first_column = false;
		}
		if (current_state.IsState(until_state)) {
			return true;
		}
		if (current_state.IsState(CSVState::INVALID) && !exact) {
			// from an exact state the row itself is broken, the scanner before reads on to its end as well
			return false;
		}
	}
	// a carriage return as the last byte of the range ends the row where a lone carriage return is one
	return lone_carriage_returns && !first_byte && current_state.IsState(CSVState::CARRIAGE_RETURN);
}

bool StringValueScanner::CanDirectlyCast(const LogicalType &type, bool icu_loaded) {
	switch (type.id()) {
	case LogicalTypeId::TINYINT:
	case LogicalTypeId::SMALLINT:
	case LogicalTypeId::INTEGER:
	case LogicalTypeId::BIGINT:
	case LogicalTypeId::HUGEINT:
	case LogicalTypeId::UTINYINT:
	case LogicalTypeId::USMALLINT:
	case LogicalTypeId::UINTEGER:
	case LogicalTypeId::UBIGINT:
	case LogicalTypeId::UHUGEINT:
	case LogicalTypeId::BIGNUM:
	case LogicalTypeId::DOUBLE:
	case LogicalTypeId::FLOAT:
	case LogicalTypeId::DATE:
	case LogicalTypeId::TIMESTAMP:
	case LogicalTypeId::TIME:
	case LogicalType::BOOLEAN:
	case LogicalTypeId::DECIMAL:
		return true;
	case LogicalType::TIMESTAMP_TZ:
		// We only try to do direct cast of timestamp tz if the ICU extension is not loaded, otherwise, it needs to go
		// through string -> timestamp_tz casting
		return !icu_loaded;
	case LogicalType::VARCHAR:
		return !type.IsJSONType();
	default:
		return false;
	}
}

bool StringValueScanner::IsRowValid(CSVIterator &current_iterator) const {
	if (iterator.pos.buffer_pos == cur_buffer_handle->actual_size) {
		return false;
	}
	constexpr idx_t result_size = 1;
	auto scan_finder = make_uniq<StringValueScanner>(LINE_FINDER_ID, buffer_manager, state_machine_strict,
	                                                 make_shared_ptr<CSVErrorHandler>(), csv_file_scan, false,
	                                                 current_iterator, result_size);
	try {
		auto &tuples = scan_finder->ParseChunk();
		current_iterator.pos = scan_finder->GetIteratorPosition();
		bool has_error = false;
		if (tuples.current_errors.HasError()) {
			if (tuples.current_errors.Size() != 1 || !tuples.current_errors.HasErrorType(MAXIMUM_LINE_SIZE)) {
				// We ignore maximum line size errors
				has_error = true;
			}
		}
		return (tuples.number_of_rows == 1 || tuples.first_line_is_comment) && !has_error && tuples.borked_rows.empty();
	} catch (const Exception &e) {
		return false;
	}
	return true;
}

ValidRowInfo StringValueScanner::TryRow(CSVState state, idx_t start_pos, idx_t end_pos, bool exact) const {
	auto current_iterator = iterator;
	current_iterator.SetStart(start_pos);
	current_iterator.SetEnd(end_pos);
	bool quoted = false;
	CSVStates end_states;
	if (SkipUntilState(state, CSVState::RECORD_SEPARATOR, current_iterator, quoted, exact, end_states)) {
		auto iterator_start = current_iterator;
		idx_t current_pos = current_iterator.pos.buffer_pos;
		current_iterator.SetEnd(iterator.GetEndPos());
		if (IsRowValid(current_iterator)) {
			if (!quoted) {
				quoted = FirstValueEndsOnQuote(iterator_start);
			}
			return {true, current_pos, current_iterator.pos.buffer_idx, current_iterator.pos.buffer_pos, quoted};
		}
	} else {
		const auto &options = state_machine_strict->state_machine_options;
		const bool open_quote_is_error = !options.UnterminatedAsValue() && !options.LineRecords();
		if (result.EndsInsideQuotes(end_states) && open_quote_is_error && !state_machine->options.IgnoreErrors()) {
			// An unfinished quoted try does not establish a row boundary
			return {false, start_pos, current_iterator.pos.buffer_idx, current_iterator.pos.buffer_pos, quoted};
		}
	}
	return {false, current_iterator.pos.buffer_pos, current_iterator.pos.buffer_idx, current_iterator.pos.buffer_pos,
	        quoted};
}

bool StringValueScanner::BytesBeforeStart(CSVBufferEnd &before_start) const {
	const idx_t buffer_idx = iterator.pos.buffer_idx;
	const idx_t buffer_pos = iterator.pos.buffer_pos;
	if (buffer_pos == 0) {
		return buffer_idx > 0 && buffer_manager->GetBufferEnd(buffer_idx - 1, before_start) && before_start.known;
	}
	if (buffer_manager->GetRangeStart(buffer_idx, buffer_pos, before_start)) {
		before_start.last_byte = buffer_handle_ptr[buffer_pos - 1];
		return true;
	}
	before_start = CSVBufferManager::ScanBufferEnd(buffer_handle_ptr, buffer_pos,
	                                               buffer_manager->ScanStartIn(buffer_idx), *state_machine);
	if (!before_start.exact && buffer_idx > 0) {
		if (!before_start.known && buffer_manager->GetRangeStart(buffer_idx, buffer_pos, before_start, true)) {
			// escapes that settle nothing, the buffer is read on from an exact end before it
			before_start.last_byte = buffer_handle_ptr[buffer_pos - 1];
			return true;
		}
		// the line of the bytes starts in the buffer before, they are read on from its end
		CSVBufferEnd previous;
		if (buffer_manager->GetBufferEnd(buffer_idx - 1, previous) && previous.exact) {
			before_start =
			    CSVBufferManager::ReadBufferEnd(buffer_handle_ptr, 0, buffer_pos, previous.state, *state_machine);
		}
	}
	return before_start.known;
}

void StringValueScanner::InitializeStrictStateMachine() {
	if (state_machine_strict) {
		return;
	}
	auto &state_machine_cache = CSVStateMachineCache::Get(buffer_manager->context);
	auto state_options = state_machine->state_machine_options;
	// the boundary search uses the strict reading rules unless set otherwise
	if (!state_options.escape_mode.IsSetByUser()) {
		state_options.escape_mode = CSVEscapeMode::QUOTED;
	}
	if (!state_options.new_line_terminators.IsSetByUser()) {
		state_options.new_line_terminators = 0;
	}
	if (!state_options.allow_unescaped_quotes.IsSetByUser()) {
		state_options.allow_unescaped_quotes = false;
	}
	state_machine_strict =
	    make_shared_ptr<CSVStateMachine>(state_machine_cache.Get(state_options), state_machine->options);
}

CSVState StringValueScanner::StartStateBehind(const CSVBufferEnd &before_start) {
	// the escapes and the carriage return right before the start decide how its first byte reads, at a buffer
	// start they ended the previous buffer
	const auto &transitions = state_machine_strict->transition_array;
	const auto standard = static_cast<uint8_t>(CSVState::STANDARD);
	const bool leading_line_feed = buffer_handle_ptr[iterator.pos.buffer_pos] == '\n';
	const bool after_carriage_return = leading_line_feed && before_start.last_byte == '\r';
	const bool ends_row = transitions[static_cast<uint8_t>('\n')][standard] == CSVState::RECORD_SEPARATOR;
	if (before_start.exact && !after_carriage_return) {
		// the search starts in the exact state, a row start as the row end state
		switch (before_start.state) {
		case CSVState::RECORD_SEPARATOR:
		case CSVState::NOT_SET:
		case CSVState::STANDARD_NEWLINE:
			return CSVState::RECORD_SEPARATOR;
		default:
			return before_start.state;
		}
	}
	// the state those bytes leave an unquoted value in
	CSVState before;
	switch (before_start.state) {
	case CSVState::STANDARD:
	case CSVState::STANDARD_NEWLINE:
	case CSVState::RECORD_SEPARATOR:
	case CSVState::CARRIAGE_RETURN:
	case CSVState::NOT_SET:
	case CSVState::INVALID:
		before = after_carriage_return ? transitions[static_cast<uint8_t>('\r')][standard] : CSVState::STANDARD;
		break;
	default:
		// the rules of the exact state read the line feed, data behind an escape or inside quotes
		before = before_start.state;
		break;
	}
	switch (before) {
	case CSVState::CARRIAGE_RETURN:
		if (!ends_row) {
			if (state_machine->dialect_options.state_machine_options.LineRecords()) {
				// under line records the pair ends a record wherever it lies, so its line feed is the boundary
				// itself, also when the carriage return sits in the scanner before
				return CSVState::QUOTED_CARRIAGE_RETURN;
			}
			// the scanner before this one reads on past the pair, the search starts behind its line feed
			iterator.pos.buffer_pos++;
			return CSVState::RECORD_SEPARATOR;
		}
		return CSVState::CARRIAGE_RETURN;
	case CSVState::STANDARD:
		if (leading_line_feed && ends_row) {
			// the line feed ends the row of the scanner before this one or an empty line
			return CSVState::STANDARD;
		}
		return CSVState::STANDARD_NEWLINE;
	case CSVState::INVALID:
		return CSVState::STANDARD_NEWLINE;
	default:
		return before;
	}
}

void StringValueScanner::SetStart() {
	start_pos = iterator.GetGlobalCurrentPos();
	if (iterator.first_one) {
		return;
	}
	if (iterator.GetEndPos() > cur_buffer_handle->actual_size) {
		iterator.SetEnd(cur_buffer_handle->actual_size);
	}
	InitializeStrictStateMachine();
	auto unquoted_start = CSVState::STANDARD_NEWLINE;
	bool exact_start = false;
	CSVBufferEnd before_start;
	if (iterator.pos.buffer_pos < cur_buffer_handle->actual_size && BytesBeforeStart(before_start)) {
		exact_start = before_start.exact;
		unquoted_start = StartStateBehind(before_start);
	}
	// At this point we have 3 options:
	// 1. We are at the start of a valid line
	ValidRowInfo best_row = TryRow(unquoted_start, iterator.pos.buffer_pos, iterator.GetEndPos(), exact_start);
	// 2. We are in the middle of a quoted value, a search from an exact state needs no guess
	if (state_machine->dialect_options.state_machine_options.quote.GetValue() != '\0' && !exact_start) {
		idx_t end_pos = iterator.GetEndPos();
		if (best_row.is_valid && best_row.end_buffer_idx == iterator.pos.buffer_idx) {
			// If we got a valid row from the standard state, we limit our search up to that.
			end_pos = best_row.end_pos;
		}
		auto quoted_row = TryRow(CSVState::QUOTED, iterator.pos.buffer_pos, end_pos);
		if (quoted_row.is_valid && (!best_row.is_valid || best_row.last_state_quote)) {
			best_row = quoted_row;
		}
		if (!best_row.is_valid && !quoted_row.is_valid && best_row.start_pos < quoted_row.start_pos) {
			best_row = quoted_row;
		}
		if (quoted_row.is_valid && quoted_row.start_pos < best_row.start_pos) {
			best_row = quoted_row;
		}
	}
	// 3. We are in an escaped value
	if (!best_row.is_valid && !exact_start &&
	    state_machine->dialect_options.state_machine_options.quote.GetValue() != '\0') {
		auto escape_row = TryRow(CSVState::ESCAPE, iterator.pos.buffer_pos, iterator.GetEndPos());
		if (escape_row.is_valid) {
			best_row = escape_row;
		} else {
			if (best_row.start_pos < escape_row.start_pos) {
				best_row = escape_row;
			}
		}
	}
	if (!best_row.is_valid) {
		bool is_this_the_end =
		    best_row.start_pos >= cur_buffer_handle->actual_size && cur_buffer_handle->is_last_buffer;
		if (is_this_the_end) {
			iterator.pos.buffer_pos = best_row.start_pos;
			iterator.done = true;
		} else {
			bool mock;
			if (!SkipUntilState(unquoted_start, CSVState::RECORD_SEPARATOR, iterator, mock, exact_start)) {
				iterator.CheckIfDone();
			}
		}
	} else {
		iterator.pos.buffer_pos = best_row.start_pos;
		bool is_this_the_end =
		    best_row.start_pos >= cur_buffer_handle->actual_size && cur_buffer_handle->is_last_buffer;
		if (is_this_the_end) {
			iterator.done = true;
		}
	}

	// 4. We have an error, if we have an error, we let life go on, the scanner will either ignore it
	// or throw.
	result.last_position = {iterator.pos.buffer_idx, iterator.pos.buffer_pos, result.buffer_size};
	start_pos = iterator.GetGlobalCurrentPos();
}

void StringValueScanner::ReportBytesRead() {
	// the row that a line finder reads is counted by the scanner that starts there
	if (!sniffing && !result.try_row && csv_file_scan) {
		csv_file_scan->bytes_read += bytes_read;
	}
	bytes_read = 0;
}

void StringValueScanner::FinalizeChunkProcess() {
	ReportBytesRead();
	if (static_cast<idx_t>(result.number_of_rows) >= result.result_size || iterator.done) {
		// We are done
		return;
	}
	// If we are not done we have two options.
	// 1) If a boundary is set.
	if (iterator.IsBoundarySet()) {
		if (!result.current_errors.HasErrorType(UNTERMINATED_QUOTES) &&
		    !result.current_errors.HasErrorType(INVALID_STATE)) {
			iterator.done = true;
		}
		// We read until the next line or until we have nothing else to read.
		// Move to next buffer
		if (!cur_buffer_handle) {
			return;
		}
		const auto move_result = TryMoveToNextBuffer();
		if (move_result == MoveBufferResult::NOT_IN_MEMORY) {
			suspended = true;
			return;
		}
		FinishBoundaryScan(move_result == MoveBufferResult::MOVED);
	} else {
		// 2) If a boundary is not set
		// We read until the chunk is complete, or we have nothing else to read.
		ProcessRemainingBuffers();
	}
}

void StringValueScanner::FinishBoundaryScan(const bool moved) {
	if (cur_buffer_handle) {
		if (moved && result.cur_col_id > 0) {
			ProcessExtraRow();
		} else if (!moved) {
			ProcessExtraRow();
		}
		if (cur_buffer_handle->is_last_buffer && iterator.pos.buffer_pos >= cur_buffer_handle->actual_size) {
			// the last buffer has no next buffer to wait for
			TryMoveToNextBuffer();
		}
	}
	const bool found_error =
	    result.current_errors.HasErrorType(UNTERMINATED_QUOTES) || result.current_errors.HasErrorType(INVALID_STATE);
	if (states.IsQuotedCurrent() && !found_error) {
		if (result.allow_unterminated_quotes || result.RecordEndsInsideQuotes()) {
			// line records read the field left open at the end of the file as NULL instead
			used_unstrictness = true;
		} else if (cur_buffer_handle) {
			// a row still open in a quoted state after its buffer has unterminated quotes; once the file has ended,
			// the end-of-file handling in TryMoveToNextBuffer has already finished that row
			result.current_errors.Insert(UNTERMINATED_QUOTES, result.cur_col_id, result.chunk_col_id,
			                             result.last_position);
		}
	}
	// the errors all belong to the row being finished, so this appends at most one row
	const auto chunk_col_id_before = result.chunk_col_id;
	if (result.current_errors.HandleErrors(result)) {
		result.InvalidateUnwrittenColumns(chunk_col_id_before);
		result.StoreLinePosition();
		result.number_of_rows++;
	}
	if (!iterator.done) {
		if (iterator.pos.buffer_pos >= iterator.GetEndPos() || iterator.pos.buffer_idx > iterator.GetBufferIdx() ||
		    FinishedFile()) {
			iterator.done = true;
		}
	}
}

void StringValueScanner::ProcessRemainingBuffers() {
	while (!FinishedFile() && static_cast<idx_t>(result.number_of_rows) < result.result_size) {
		if (TryMoveToNextBuffer() == MoveBufferResult::NOT_IN_MEMORY) {
			suspended = true;
			return;
		}
		if (static_cast<idx_t>(result.number_of_rows) >= result.result_size) {
			return;
		}
		if (cur_buffer_handle) {
			Process(result);
			ReportBytesRead();
		}
	}
	iterator.done = FinishedFile();
	if (result.null_padding && result.number_of_rows < STANDARD_VECTOR_SIZE && result.chunk_col_id > 0) {
		while (result.chunk_col_id < result.parse_chunk.ColumnCount()) {
			result.validity_mask[result.chunk_col_id++]->SetInvalid(static_cast<idx_t>(result.number_of_rows));
			result.cur_col_id++;
		}
		result.StoreLinePosition();
		result.number_of_rows++;
	}
}

ValidatorLine StringValueScanner::GetValidationLine() {
	return {start_pos, result.iterator.GetGlobalCurrentPos()};
}

} // namespace duckdb
