#include "duckdb/execution/operator/csv_scanner/csv_state_machine.hpp"
#include "duckdb/execution/operator/csv_scanner/csv_state_machine_cache.hpp"
#include "duckdb/execution/operator/csv_scanner/sniffer/csv_sniffer.hpp"

namespace duckdb {

void InitializeTransitionArray(StateMachine &transition_array, const CSVState cur_state, const CSVState state) {
	for (uint32_t i = 0; i < StateMachine::NUM_TRANSITIONS; i++) {
		transition_array[i][static_cast<uint8_t>(cur_state)] = state;
	}
}

//! The block scanner assumes these transitions, a state machine whose table differs anywhere stays on the byte loop
static bool BlockScanEligible(const StateMachine &transition_array, const CSVStateMachineOptions &options) {
	if (options.whitespace_delimiter.GetValue()) {
		return false;
	}
	const auto &delimiter = options.delimiter.GetValue();
	const auto new_line = options.new_line.GetValue();
	const auto quote = static_cast<uint8_t>(options.quote.GetValue());
	const auto escape = static_cast<uint8_t>(options.escape.GetValue());
	const auto comment = static_cast<uint8_t>(options.comment.GetValue());
	// the block scan reads the standard rules, so its skipped value hooks do no rule bookkeeping
	if (options.EscapeQuotesOnly() || options.LineRecords() ||
	    options.embedded_quotes.GetValue() != CSVEmbeddedQuotes::NONE) {
		return false;
	}
	if (delimiter.empty() || delimiter.size() > 4 || (escape != '\0' && escape != quote)) {
		return false;
	}
	if (comment != '\0' &&
	    (comment == static_cast<uint8_t>(delimiter[0]) || comment == quote || comment == '\n' || comment == '\r')) {
		return false;
	}
	if (new_line != NewLineIdentifier::SINGLE_N && new_line != NewLineIdentifier::CARRY_ON &&
	    new_line != NewLineIdentifier::SINGLE_R) {
		return false;
	}
	const auto delimiter_byte = static_cast<uint8_t>(delimiter[0]);
	// a multi byte delimiter walks through the delimiter byte states, the block scan checks the whole delimiter at once
	const CSVState delimiter_byte_states[] = {CSVState::DELIMITER_FIRST_BYTE, CSVState::DELIMITER_SECOND_BYTE,
	                                          CSVState::DELIMITER_THIRD_BYTE, CSVState::DELIMITER};
	const auto first_byte_state = delimiter.size() == 1 ? CSVState::DELIMITER : CSVState::DELIMITER_FIRST_BYTE;
	for (idx_t i = 1; i < delimiter.size(); i++) {
		const auto from = static_cast<uint8_t>(delimiter_byte_states[i - 1]);
		const auto to = i + 1 == delimiter.size() ? CSVState::DELIMITER : delimiter_byte_states[i];
		if (transition_array[static_cast<uint8_t>(delimiter[i])][from] != to) {
			return false;
		}
	}
	if (transition_array[delimiter_byte][static_cast<uint8_t>(CSVState::UNQUOTED)] != first_byte_state) {
		return false;
	}
	const CSVState from_states[] = {CSVState::STANDARD, CSVState::DELIMITER, CSVState::RECORD_SEPARATOR,
	                                CSVState::EMPTY_SPACE, CSVState::NOT_SET};
	for (const auto from : from_states) {
		const auto from_idx = static_cast<uint8_t>(from);
		if (transition_array[delimiter_byte][from_idx] != first_byte_state) {
			return false;
		}
		if (new_line == NewLineIdentifier::SINGLE_N && transition_array['\n'][from_idx] != CSVState::RECORD_SEPARATOR) {
			return false;
		}
		if (new_line == NewLineIdentifier::CARRY_ON && transition_array['\r'][from_idx] != CSVState::CARRIAGE_RETURN) {
			return false;
		}
		if (new_line == NewLineIdentifier::SINGLE_R && transition_array['\r'][from_idx] != CSVState::RECORD_SEPARATOR) {
			return false;
		}
		if (comment != '\0' && transition_array[comment][from_idx] != CSVState::COMMENT) {
			return false;
		}
		const bool after_separator = from != CSVState::STANDARD && from != CSVState::EMPTY_SPACE;
		for (uint32_t byte = 0; byte < StateMachine::NUM_TRANSITIONS; byte++) {
			if (byte == delimiter_byte || byte == '\n' || byte == '\r' || (quote != '\0' && byte == quote) ||
			    (comment != '\0' && byte == comment)) {
				continue;
			}
			const auto expected = byte == ' ' && after_separator ? CSVState::EMPTY_SPACE : CSVState::STANDARD;
			if (transition_array[byte][from_idx] != expected) {
				return false;
			}
		}
	}
	if (new_line == NewLineIdentifier::CARRY_ON &&
	    transition_array['\n'][static_cast<uint8_t>(CSVState::CARRIAGE_RETURN)] != CSVState::RECORD_SEPARATOR) {
		return false;
	}
	if (comment != '\0') {
		const auto in_comment = static_cast<uint8_t>(CSVState::COMMENT);
		if (transition_array['\n'][in_comment] != CSVState::RECORD_SEPARATOR) {
			return false;
		}
		if (transition_array['\r'][in_comment] !=
		    (new_line == NewLineIdentifier::CARRY_ON ? CSVState::CARRIAGE_RETURN : CSVState::RECORD_SEPARATOR)) {
			return false;
		}
		for (uint32_t byte = 0; byte < StateMachine::NUM_TRANSITIONS; byte++) {
			if (byte != '\n' && byte != '\r' && transition_array[byte][in_comment] != CSVState::COMMENT) {
				return false;
			}
		}
	}
	if (quote == '\0') {
		return true;
	}
	// the quoted value transitions the block scanner assumes
	const auto standard = static_cast<uint8_t>(CSVState::STANDARD);
	const auto quoted = static_cast<uint8_t>(CSVState::QUOTED);
	const auto quoted_new_line = static_cast<uint8_t>(CSVState::QUOTED_NEW_LINE);
	const auto unquoted = static_cast<uint8_t>(CSVState::UNQUOTED);
	if (transition_array[quote][standard] != CSVState::STANDARD) {
		return false;
	}
	const CSVState opening_states[] = {CSVState::DELIMITER, CSVState::RECORD_SEPARATOR, CSVState::EMPTY_SPACE,
	                                   CSVState::NOT_SET};
	for (const auto from : opening_states) {
		if (transition_array[quote][static_cast<uint8_t>(from)] != CSVState::QUOTED) {
			return false;
		}
	}
	if (transition_array[quote][quoted] != CSVState::UNQUOTED ||
	    transition_array[quote][quoted_new_line] != CSVState::UNQUOTED) {
		return false;
	}
	if (transition_array['\n'][quoted] != CSVState::QUOTED_NEW_LINE ||
	    transition_array['\r'][quoted] != CSVState::QUOTED_NEW_LINE) {
		return false;
	}
	if (transition_array['\n'][quoted_new_line] != CSVState::QUOTED ||
	    transition_array['\r'][quoted_new_line] != CSVState::QUOTED) {
		return false;
	}
	for (uint32_t byte = 0; byte < StateMachine::NUM_TRANSITIONS; byte++) {
		if (byte == quote || byte == '\n' || byte == '\r') {
			continue;
		}
		if (transition_array[byte][quoted] != CSVState::QUOTED ||
		    transition_array[byte][quoted_new_line] != CSVState::QUOTED) {
			return false;
		}
	}
	if (new_line == NewLineIdentifier::SINGLE_N && transition_array['\n'][unquoted] != CSVState::RECORD_SEPARATOR) {
		return false;
	}
	if (new_line == NewLineIdentifier::CARRY_ON && transition_array['\r'][unquoted] != CSVState::CARRIAGE_RETURN) {
		return false;
	}
	if (new_line == NewLineIdentifier::SINGLE_R && transition_array['\r'][unquoted] != CSVState::RECORD_SEPARATOR) {
		return false;
	}
	return escape != quote || transition_array[quote][unquoted] == CSVState::QUOTED;
}

void CSVStateMachineCache::Insert(const CSVStateMachineOptions &state_machine_options) {
	// which line breaks end a record, from the terminator set when given and from the single new_line otherwise
	const bool accepts_n = state_machine_options.LineFeedEndsRecord();
	const bool accepts_r = state_machine_options.CarriageReturnEndsRecord();
	const bool accepts_rn = state_machine_options.PairEndsRecord();
	// the carriage return opens the pair state whenever \r\n ends a record, so its line feed never opens an empty line
	const bool pair_cr = accepts_rn;
	const bool allow_unescaped_quotes = state_machine_options.allow_unescaped_quotes.GetValue();
	D_ASSERT(state_machine_cache.find(state_machine_options) == state_machine_cache.end());
	// Initialize transition array with default values to the Standard option
	auto &transition_array = state_machine_cache[state_machine_options];

	for (uint32_t i = 0; i < StateMachine::NUM_STATES; i++) {
		const auto cur_state = static_cast<CSVState>(i);
		switch (cur_state) {
		case CSVState::MAYBE_QUOTED:
		case CSVState::QUOTED:
		case CSVState::QUOTED_NEW_LINE:
		case CSVState::QUOTED_CARRIAGE_RETURN:
		case CSVState::ESCAPE:
			InitializeTransitionArray(transition_array, cur_state, CSVState::QUOTED);
			break;
		case CSVState::UNQUOTED:
			if (!allow_unescaped_quotes) {
				// content after a closing quote is invalid, following rfc 4180
				InitializeTransitionArray(transition_array, cur_state, CSVState::INVALID);
			} else {
				InitializeTransitionArray(transition_array, cur_state, CSVState::UNQUOTED);
			}
			break;
		case CSVState::COMMENT:
			InitializeTransitionArray(transition_array, cur_state, CSVState::COMMENT);
			break;
		case CSVState::CARRIAGE_RETURN:
			if (accepts_r) {
				InitializeTransitionArray(transition_array, cur_state, CSVState::STANDARD);
			} else {
				// a carriage return that is not a record terminator must open the \r\n pair
				InitializeTransitionArray(transition_array, cur_state, CSVState::INVALID);
			}
			break;
		default:
			InitializeTransitionArray(transition_array, cur_state, CSVState::STANDARD);
			break;
		}
	}

	const auto delimiter_value = state_machine_options.delimiter.GetValue();
	uint8_t delimiter_first_byte;
	if (!delimiter_value.empty()) {
		delimiter_first_byte = static_cast<uint8_t>(delimiter_value[0]);
	} else {
		delimiter_first_byte = static_cast<uint8_t>('\0');
	}
	const auto quote = static_cast<uint8_t>(state_machine_options.quote.GetValue());
	const auto escape = static_cast<uint8_t>(state_machine_options.escape.GetValue());
	const auto comment = static_cast<uint8_t>(state_machine_options.comment.GetValue());

	const bool multi_byte_delimiter = delimiter_value.size() > 1;

	const bool whitespace_delimiter = state_machine_options.whitespace_delimiter.GetValue();
	const bool escape_quotes_only = state_machine_options.EscapeQuotesOnly();
	const bool enable_unquoted_escape = state_machine_options.UnquotedEscapes() &&
	                                    state_machine_options.quote != state_machine_options.escape &&
	                                    state_machine_options.escape != '\0';
	// Now set values depending on configuration
	// 1) Standard/Invalid State
	const vector<uint8_t> std_inv {static_cast<uint8_t>(CSVState::STANDARD), static_cast<uint8_t>(CSVState::INVALID),
	                               static_cast<uint8_t>(CSVState::STANDARD_NEWLINE)};
	for (const auto &state : std_inv) {
		if (multi_byte_delimiter) {
			transition_array[delimiter_first_byte][state] = CSVState::DELIMITER_FIRST_BYTE;
		} else {
			transition_array[delimiter_first_byte][state] = CSVState::DELIMITER;
		}
		if (whitespace_delimiter) {
			transition_array[static_cast<uint8_t>('\t')][state] = CSVState::DELIMITER;
		}
		if (pair_cr) {
			transition_array[static_cast<uint8_t>('\r')][state] = CSVState::CARRIAGE_RETURN;
		} else if (accepts_r) {
			transition_array[static_cast<uint8_t>('\r')][state] = CSVState::RECORD_SEPARATOR;
		} else {
			transition_array[static_cast<uint8_t>('\r')][state] = CSVState::INVALID;
		}
		if (state == static_cast<uint8_t>(CSVState::STANDARD_NEWLINE)) {
			// the line feed closes a carriage return pair without opening a new record
			if (pair_cr) {
				transition_array[static_cast<uint8_t>('\n')][state] = CSVState::STANDARD;
			} else if (accepts_n) {
				transition_array[static_cast<uint8_t>('\n')][state] = CSVState::RECORD_SEPARATOR;
			} else {
				transition_array[static_cast<uint8_t>('\n')][state] = CSVState::INVALID;
			}
		} else if (accepts_n) {
			transition_array[static_cast<uint8_t>('\n')][state] = CSVState::RECORD_SEPARATOR;
		} else {
			transition_array[static_cast<uint8_t>('\n')][state] = CSVState::INVALID;
		}

		if (comment != '\0') {
			transition_array[comment][state] = CSVState::COMMENT;
		}
		if (enable_unquoted_escape) {
			transition_array[escape][state] = CSVState::UNQUOTED_ESCAPE;
		}
	}
	// 2) Field Separator State
	if (quote != '\0') {
		transition_array[quote][static_cast<uint8_t>(CSVState::DELIMITER)] = CSVState::QUOTED;
	}
	if (delimiter_first_byte != ' ') {
		transition_array[' '][static_cast<uint8_t>(CSVState::DELIMITER)] = CSVState::EMPTY_SPACE;
	}

	const vector<uint8_t> delimiter_states {
	    static_cast<uint8_t>(CSVState::DELIMITER), static_cast<uint8_t>(CSVState::DELIMITER_FIRST_BYTE),
	    static_cast<uint8_t>(CSVState::DELIMITER_SECOND_BYTE), static_cast<uint8_t>(CSVState::DELIMITER_THIRD_BYTE)};

	// These are the same transitions for all delimiter states
	for (auto &state : delimiter_states) {
		if (multi_byte_delimiter) {
			transition_array[delimiter_first_byte][state] = CSVState::DELIMITER_FIRST_BYTE;
		} else {
			transition_array[delimiter_first_byte][state] = CSVState::DELIMITER;
		}
		transition_array[static_cast<uint8_t>('\n')][state] = CSVState::RECORD_SEPARATOR;
		if (pair_cr) {
			transition_array[static_cast<uint8_t>('\r')][state] = CSVState::CARRIAGE_RETURN;
		} else {
			transition_array[static_cast<uint8_t>('\r')][state] = CSVState::RECORD_SEPARATOR;
		}
		if (comment != '\0') {
			transition_array[comment][static_cast<uint8_t>(CSVState::DELIMITER)] = CSVState::COMMENT;
		}
	}
	if (enable_unquoted_escape) {
		transition_array[escape][static_cast<uint8_t>(CSVState::DELIMITER)] = CSVState::UNQUOTED_ESCAPE;
	}

	// 3) Record Separator State
	if (multi_byte_delimiter) {
		transition_array[delimiter_first_byte][static_cast<uint8_t>(CSVState::RECORD_SEPARATOR)] =
		    CSVState::DELIMITER_FIRST_BYTE;
	} else {
		transition_array[delimiter_first_byte][static_cast<uint8_t>(CSVState::RECORD_SEPARATOR)] = CSVState::DELIMITER;
	}
	transition_array[static_cast<uint8_t>('\n')][static_cast<uint8_t>(CSVState::RECORD_SEPARATOR)] =
	    accepts_n ? CSVState::RECORD_SEPARATOR : CSVState::INVALID;
	if (pair_cr) {
		transition_array[static_cast<uint8_t>('\r')][static_cast<uint8_t>(CSVState::RECORD_SEPARATOR)] =
		    CSVState::CARRIAGE_RETURN;
	} else {
		transition_array[static_cast<uint8_t>('\r')][static_cast<uint8_t>(CSVState::RECORD_SEPARATOR)] =
		    accepts_r ? CSVState::RECORD_SEPARATOR : CSVState::INVALID;
	}
	if (quote != '\0') {
		transition_array[quote][static_cast<uint8_t>(CSVState::RECORD_SEPARATOR)] = CSVState::QUOTED;
	}
	if (delimiter_first_byte != ' ') {
		transition_array[' '][static_cast<uint8_t>(CSVState::RECORD_SEPARATOR)] = CSVState::EMPTY_SPACE;
	}
	if (comment != '\0') {
		transition_array[comment][static_cast<uint8_t>(CSVState::RECORD_SEPARATOR)] = CSVState::COMMENT;
	}
	if (enable_unquoted_escape) {
		transition_array[escape][static_cast<uint8_t>(CSVState::RECORD_SEPARATOR)] = CSVState::UNQUOTED_ESCAPE;
	}
	// 4) Carriage Return State
	transition_array[static_cast<uint8_t>('\n')][static_cast<uint8_t>(CSVState::CARRIAGE_RETURN)] =
	    CSVState::RECORD_SEPARATOR;
	transition_array[static_cast<uint8_t>('\r')][static_cast<uint8_t>(CSVState::CARRIAGE_RETURN)] =
	    accepts_r ? CSVState::CARRIAGE_RETURN : CSVState::INVALID;
	if (accepts_r) {
		// a carriage return of its own ends the record, so a delimiter right after it opens an empty value
		if (multi_byte_delimiter) {
			transition_array[delimiter_first_byte][static_cast<uint8_t>(CSVState::CARRIAGE_RETURN)] =
			    CSVState::DELIMITER_FIRST_BYTE;
		} else {
			transition_array[delimiter_first_byte][static_cast<uint8_t>(CSVState::CARRIAGE_RETURN)] =
			    CSVState::DELIMITER;
		}
	}

	if (quote != '\0') {
		transition_array[quote][static_cast<uint8_t>(CSVState::CARRIAGE_RETURN)] = CSVState::QUOTED;
	}
	if (delimiter_first_byte != ' ') {
		transition_array[' '][static_cast<uint8_t>(CSVState::CARRIAGE_RETURN)] = CSVState::EMPTY_SPACE;
	}
	if (comment != '\0') {
		transition_array[comment][static_cast<uint8_t>(CSVState::CARRIAGE_RETURN)] = CSVState::COMMENT;
	}
	if (enable_unquoted_escape) {
		transition_array[escape][static_cast<uint8_t>(CSVState::CARRIAGE_RETURN)] = CSVState::UNQUOTED_ESCAPE;
	}

	// 5) Quoted State
	transition_array[quote][static_cast<uint8_t>(CSVState::QUOTED)] = CSVState::UNQUOTED;
	transition_array['\n'][static_cast<uint8_t>(CSVState::QUOTED)] = CSVState::QUOTED_NEW_LINE;
	transition_array['\r'][static_cast<uint8_t>(CSVState::QUOTED)] = CSVState::QUOTED_NEW_LINE;

	if (state_machine_options.quote != state_machine_options.escape &&
	    state_machine_options.escape.GetValue() != '\0') {
		transition_array[escape][static_cast<uint8_t>(CSVState::QUOTED)] = CSVState::ESCAPE;
	}
	// 6) Unquoted State
	transition_array[static_cast<uint8_t>('\n')][static_cast<uint8_t>(CSVState::UNQUOTED)] =
	    accepts_n ? CSVState::RECORD_SEPARATOR : CSVState::INVALID;
	if (pair_cr) {
		transition_array[static_cast<uint8_t>('\r')][static_cast<uint8_t>(CSVState::UNQUOTED)] =
		    CSVState::CARRIAGE_RETURN;
	} else {
		transition_array[static_cast<uint8_t>('\r')][static_cast<uint8_t>(CSVState::UNQUOTED)] =
		    accepts_r ? CSVState::RECORD_SEPARATOR : CSVState::INVALID;
	}
	if (multi_byte_delimiter) {
		transition_array[delimiter_first_byte][static_cast<uint8_t>(CSVState::UNQUOTED)] =
		    CSVState::DELIMITER_FIRST_BYTE;
	} else {
		transition_array[delimiter_first_byte][static_cast<uint8_t>(CSVState::UNQUOTED)] = CSVState::DELIMITER;
	}
	if (state_machine_options.quote == state_machine_options.escape) {
		transition_array[quote][static_cast<uint8_t>(CSVState::UNQUOTED)] = CSVState::QUOTED;
	}
	if (allow_unescaped_quotes || state_machine_options.DoubledQuotes()) {
		if (escape == '\0' && !state_machine_options.DoubledQuotes()) {
			// without an escape the reopened quote might also close an unquoted value
			transition_array[quote][static_cast<uint8_t>(CSVState::UNQUOTED)] = CSVState::MAYBE_QUOTED;
		} else {
			// a doubled quote reopens the quoted section, also without an escape character
			transition_array[quote][static_cast<uint8_t>(CSVState::UNQUOTED)] = CSVState::QUOTED;
		}
	}
	if (comment != '\0') {
		transition_array[comment][static_cast<uint8_t>(CSVState::UNQUOTED)] = CSVState::COMMENT;
	}
	if (delimiter_first_byte != ' ' && quote != ' ' && escape != ' ' && comment != ' ') {
		// If space is not a special character, we can safely ignore it in an unquoted state
		transition_array[' '][static_cast<uint8_t>(CSVState::UNQUOTED)] = CSVState::UNQUOTED;
	}

	// 8) Not Set
	if (multi_byte_delimiter) {
		transition_array[delimiter_first_byte][static_cast<uint8_t>(CSVState::NOT_SET)] =
		    CSVState::DELIMITER_FIRST_BYTE;
	} else {
		transition_array[delimiter_first_byte][static_cast<uint8_t>(CSVState::NOT_SET)] = CSVState::DELIMITER;
	}
	transition_array[static_cast<uint8_t>('\n')][static_cast<uint8_t>(CSVState::NOT_SET)] = CSVState::RECORD_SEPARATOR;
	if (pair_cr) {
		transition_array[static_cast<uint8_t>('\r')][static_cast<uint8_t>(CSVState::NOT_SET)] =
		    CSVState::CARRIAGE_RETURN;
	} else {
		transition_array[static_cast<uint8_t>('\r')][static_cast<uint8_t>(CSVState::NOT_SET)] =
		    CSVState::RECORD_SEPARATOR;
	}
	if (quote != '\0') {
		transition_array[quote][static_cast<uint8_t>(CSVState::NOT_SET)] = CSVState::QUOTED;
	}
	if (delimiter_first_byte != ' ') {
		transition_array[' '][static_cast<uint8_t>(CSVState::NOT_SET)] = CSVState::EMPTY_SPACE;
	}
	if (comment != '\0') {
		transition_array[comment][static_cast<uint8_t>(CSVState::NOT_SET)] = CSVState::COMMENT;
	}
	if (enable_unquoted_escape) {
		transition_array[escape][static_cast<uint8_t>(CSVState::NOT_SET)] = CSVState::UNQUOTED_ESCAPE;
	}

	// 9) Quoted NewLine
	transition_array[quote][static_cast<uint8_t>(CSVState::QUOTED_NEW_LINE)] = CSVState::UNQUOTED;
	if (state_machine_options.quote != state_machine_options.escape &&
	    state_machine_options.escape.GetValue() != '\0') {
		transition_array[escape][static_cast<uint8_t>(CSVState::QUOTED_NEW_LINE)] = CSVState::ESCAPE;
	}

	// 9.1) Quoted Carriage Return, a pending '\r' of a listed '\r\n' pair inside quotes under line records
	{
		const auto quoted_cr = static_cast<uint8_t>(CSVState::QUOTED_CARRIAGE_RETURN);
		transition_array[quote][quoted_cr] = CSVState::UNQUOTED;
		if (state_machine_options.quote != state_machine_options.escape &&
		    state_machine_options.escape.GetValue() != '\0') {
			transition_array[escape][quoted_cr] = CSVState::ESCAPE;
		}
		// the line feed completes the pair and ends the record, another carriage return stays pending
		transition_array[static_cast<uint8_t>('\n')][quoted_cr] = CSVState::RECORD_SEPARATOR;
		transition_array[static_cast<uint8_t>('\r')][quoted_cr] = CSVState::QUOTED_CARRIAGE_RETURN;
	}

	// 10) Empty Value State (Not first value)
	if (multi_byte_delimiter) {
		transition_array[delimiter_first_byte][static_cast<uint8_t>(CSVState::EMPTY_SPACE)] =
		    CSVState::DELIMITER_FIRST_BYTE;
	} else {
		transition_array[delimiter_first_byte][static_cast<uint8_t>(CSVState::EMPTY_SPACE)] = CSVState::DELIMITER;
	}
	transition_array[static_cast<uint8_t>('\n')][static_cast<uint8_t>(CSVState::EMPTY_SPACE)] =
	    CSVState::RECORD_SEPARATOR;
	if (pair_cr) {
		transition_array[static_cast<uint8_t>('\r')][static_cast<uint8_t>(CSVState::EMPTY_SPACE)] =
		    CSVState::CARRIAGE_RETURN;
	} else {
		transition_array[static_cast<uint8_t>('\r')][static_cast<uint8_t>(CSVState::EMPTY_SPACE)] =
		    CSVState::RECORD_SEPARATOR;
	}
	if (quote != '\0') {
		transition_array[quote][static_cast<uint8_t>(CSVState::EMPTY_SPACE)] = CSVState::QUOTED;
	}
	if (comment != '\0') {
		transition_array[comment][static_cast<uint8_t>(CSVState::EMPTY_SPACE)] = CSVState::COMMENT;
	}
	if (enable_unquoted_escape) {
		transition_array[escape][static_cast<uint8_t>(CSVState::EMPTY_SPACE)] = CSVState::UNQUOTED_ESCAPE;
	}

	// 11) Comment State
	transition_array[static_cast<uint8_t>('\n')][static_cast<uint8_t>(CSVState::COMMENT)] = CSVState::RECORD_SEPARATOR;
	if (pair_cr) {
		transition_array[static_cast<uint8_t>('\r')][static_cast<uint8_t>(CSVState::COMMENT)] =
		    CSVState::CARRIAGE_RETURN;
	} else {
		transition_array[static_cast<uint8_t>('\r')][static_cast<uint8_t>(CSVState::COMMENT)] =
		    CSVState::RECORD_SEPARATOR;
	}

	// A delimiter byte starts a split from 'state'
	auto split_on_delimiter = [&](CSVState state) {
		const auto from = static_cast<uint8_t>(state);
		if (multi_byte_delimiter) {
			transition_array[delimiter_first_byte][from] = CSVState::DELIMITER_FIRST_BYTE;
		} else {
			transition_array[delimiter_first_byte][from] = CSVState::DELIMITER;
		}
	};
	// A line break listed in new_line ends the record from inside quotes or behind an escape; the pending '\r' of a
	// listed '\r\n' pair waits for its line feed and an excluded break keeps the state's own reading, so both stay data
	auto end_record_in_quotes = [&](CSVState state, CSVState pending = CSVState::QUOTED_CARRIAGE_RETURN) {
		const auto from = static_cast<uint8_t>(state);
		if (accepts_n) {
			transition_array[static_cast<uint8_t>('\n')][from] = CSVState::RECORD_SEPARATOR;
		}
		if (accepts_r) {
			transition_array[static_cast<uint8_t>('\r')][from] =
			    pair_cr ? CSVState::CARRIAGE_RETURN : CSVState::RECORD_SEPARATOR;
		} else if (pair_cr) {
			transition_array[static_cast<uint8_t>('\r')][from] = pending;
		}
	};
	// A line break outside quotes ends the record from 'state' and an excluded break is invalid, as in a plain field
	auto end_record_or_invalid = [&](CSVState state) {
		const auto from = static_cast<uint8_t>(state);
		transition_array[static_cast<uint8_t>('\n')][from] = accepts_n ? CSVState::RECORD_SEPARATOR : CSVState::INVALID;
		if (pair_cr) {
			transition_array[static_cast<uint8_t>('\r')][from] = CSVState::CARRIAGE_RETURN;
		} else {
			transition_array[static_cast<uint8_t>('\r')][from] =
			    accepts_r ? CSVState::RECORD_SEPARATOR : CSVState::INVALID;
		}
	};

	// 12) Unquoted Escape State
	if (enable_unquoted_escape) {
		if (escape_quotes_only) {
			// the escape only escapes the quote and escape characters, so other bytes keep their Standard meaning
			split_on_delimiter(CSVState::UNQUOTED_ESCAPE);
			end_record_or_invalid(CSVState::UNQUOTED_ESCAPE);
			if (comment != '\0') {
				transition_array[comment][static_cast<uint8_t>(CSVState::UNQUOTED_ESCAPE)] = CSVState::COMMENT;
			}
		} else if (accepts_rn) {
			// Any character can be escaped, so default to STANDARD
			transition_array[static_cast<uint8_t>('\r')][static_cast<uint8_t>(CSVState::UNQUOTED_ESCAPE)] =
			    CSVState::ESCAPED_RETURN;
		}
	}

	// 12.1) Field Start State, where escape_quotes_only makes escapes before the field's content inert
	if (enable_unquoted_escape && escape_quotes_only) {
		const auto field_start = static_cast<uint8_t>(CSVState::FIELD_START);
		const vector<uint8_t> fresh_states {
		    static_cast<uint8_t>(CSVState::DELIMITER), static_cast<uint8_t>(CSVState::RECORD_SEPARATOR),
		    static_cast<uint8_t>(CSVState::CARRIAGE_RETURN), static_cast<uint8_t>(CSVState::NOT_SET),
		    static_cast<uint8_t>(CSVState::STANDARD_NEWLINE)};
		for (const auto state : fresh_states) {
			transition_array[escape][state] = CSVState::FIELD_START;
		}
		transition_array[escape][field_start] = CSVState::FIELD_START;
		if (quote != '\0') {
			transition_array[quote][field_start] = CSVState::QUOTED;
		}
		split_on_delimiter(CSVState::FIELD_START);
		end_record_or_invalid(CSVState::FIELD_START);
		if (comment != '\0') {
			transition_array[comment][field_start] = CSVState::COMMENT;
		}
	}

	// 12.2) Line records, where every listed line break is a record boundary even inside quotes
	if (state_machine_options.LineRecords()) {
		for (const auto state : {CSVState::QUOTED, CSVState::QUOTED_NEW_LINE, CSVState::ESCAPE}) {
			end_record_in_quotes(state);
		}
		// the unquoted escape pends in the escaped return state, which section 13 builds for line records
		end_record_in_quotes(CSVState::UNQUOTED_ESCAPE, CSVState::ESCAPED_RETURN);
	}

	// 12.3) Field Quote State, where doubled_quotes reads a doubled quote in an unquoted field as one literal
	// quote; the embedded quote toggle enters through the same state and reads doubled quotes the same way
	const bool quote_in_field =
	    state_machine_options.embedded_quotes.GetValue() != CSVEmbeddedQuotes::NONE && quote != '\0' && quote != escape;
	if (quote_in_field) {
		const auto field_quote = static_cast<uint8_t>(CSVState::FIELD_QUOTE);
		// a space is field content, as in opencsv, so a quote after it is a quote in a field
		if (delimiter_first_byte != ' ') {
			const vector<uint8_t> space_states {
			    static_cast<uint8_t>(CSVState::DELIMITER),        static_cast<uint8_t>(CSVState::RECORD_SEPARATOR),
			    static_cast<uint8_t>(CSVState::CARRIAGE_RETURN),  static_cast<uint8_t>(CSVState::NOT_SET),
			    static_cast<uint8_t>(CSVState::STANDARD_NEWLINE), static_cast<uint8_t>(CSVState::FIELD_START)};
			for (const auto state : space_states) {
				transition_array[' '][state] = CSVState::STANDARD;
			}
		}
		transition_array[quote][static_cast<uint8_t>(CSVState::STANDARD)] = CSVState::FIELD_QUOTE;
		InitializeTransitionArray(transition_array, CSVState::FIELD_QUOTE, CSVState::STANDARD);
		transition_array[quote][field_quote] = CSVState::STANDARD;
		if (enable_unquoted_escape) {
			transition_array[escape][field_quote] = CSVState::UNQUOTED_ESCAPE;
		}
		split_on_delimiter(CSVState::FIELD_QUOTE);
		end_record_or_invalid(CSVState::FIELD_QUOTE);
		if (comment != '\0') {
			transition_array[comment][field_quote] = CSVState::COMMENT;
		}
	}

	// 12.4) Embedded quotes, where every quote event flips the quote state and the field flag
	if (state_machine_options.ToggleQuotes() && quote != '\0' && quote != escape) {
		const auto field_quote = static_cast<uint8_t>(CSVState::FIELD_QUOTE);
		const auto unquoted = static_cast<uint8_t>(CSVState::UNQUOTED);
		const auto unquoted_in_field = static_cast<uint8_t>(CSVState::UNQUOTED_IN_FIELD);
		const auto standard_no_field = static_cast<uint8_t>(CSVState::STANDARD_NO_FIELD);
		const auto quoted_no_field = static_cast<uint8_t>(CSVState::QUOTED_NO_FIELD);
		// a quote after field content, which a data byte makes a toggle into quotes and a quote a literal pair
		const bool doubled = state_machine_options.DoubledQuotes();
		InitializeTransitionArray(transition_array, CSVState::FIELD_QUOTE, CSVState::QUOTED);
		// a second quote is one literal quote under doubled_quotes, and a close of the toggled section otherwise
		transition_array[quote][field_quote] = doubled ? CSVState::STANDARD_NO_FIELD : CSVState::UNQUOTED_IN_FIELD;
		if (escape != '\0') {
			// the toggle has entered quotes, where the escape works under every escape rule
			transition_array[escape][field_quote] = CSVState::ESCAPE_NO_FIELD;
		}
		// a line break the toggled quote reads across stays data, like in a quoted value
		transition_array[static_cast<uint8_t>('\n')][field_quote] = CSVState::QUOTED_NEW_LINE;
		transition_array[static_cast<uint8_t>('\r')][field_quote] = CSVState::QUOTED_NEW_LINE;
		if (state_machine_options.LineRecords()) {
			end_record_in_quotes(CSVState::FIELD_QUOTE);
		}
		// with the field flag off the escape is inert only where it escapes just quotes
		const auto flag_off_escape = escape_quotes_only ? CSVState::FIELD_START : CSVState::UNQUOTED_ESCAPE;
		// after a close with the field flag off a quote is a pair staying inside quotes
		InitializeTransitionArray(transition_array, CSVState::UNQUOTED, CSVState::STANDARD);
		transition_array[quote][unquoted] = doubled ? CSVState::QUOTED_NO_FIELD : CSVState::QUOTED;
		if (enable_unquoted_escape) {
			transition_array[escape][unquoted] = flag_off_escape;
		}
		split_on_delimiter(CSVState::UNQUOTED);
		end_record_or_invalid(CSVState::UNQUOTED);
		if (comment != '\0') {
			transition_array[comment][unquoted] = CSVState::COMMENT;
		}
		// after a close with the field flag on an escape escapes and a quote is a pair staying inside quotes
		InitializeTransitionArray(transition_array, CSVState::UNQUOTED_IN_FIELD, CSVState::STANDARD);
		transition_array[quote][unquoted_in_field] = doubled ? CSVState::QUOTED : CSVState::QUOTED_NO_FIELD;
		if (enable_unquoted_escape) {
			transition_array[escape][unquoted_in_field] = CSVState::UNQUOTED_ESCAPE;
		}
		split_on_delimiter(CSVState::UNQUOTED_IN_FIELD);
		end_record_or_invalid(CSVState::UNQUOTED_IN_FIELD);
		if (comment != '\0') {
			transition_array[comment][unquoted_in_field] = CSVState::COMMENT;
		}
		// outside quotes with the field flag off, after a literal pair in a plain field
		InitializeTransitionArray(transition_array, CSVState::STANDARD_NO_FIELD, CSVState::STANDARD);
		transition_array[quote][standard_no_field] = CSVState::QUOTED;
		if (enable_unquoted_escape) {
			transition_array[escape][standard_no_field] = flag_off_escape;
		}
		split_on_delimiter(CSVState::STANDARD_NO_FIELD);
		end_record_or_invalid(CSVState::STANDARD_NO_FIELD);
		if (comment != '\0') {
			transition_array[comment][standard_no_field] = CSVState::COMMENT;
		}
		// inside quotes with the field flag off, so its close lands with the flag on
		InitializeTransitionArray(transition_array, CSVState::QUOTED_NO_FIELD, CSVState::QUOTED);
		transition_array[quote][quoted_no_field] = CSVState::UNQUOTED_IN_FIELD;
		if (escape != '\0') {
			transition_array[escape][quoted_no_field] = CSVState::ESCAPE_NO_FIELD;
		}
		// only the quote and escape characters are escaped, while any other byte is plain content after an inert escape
		InitializeTransitionArray(transition_array, CSVState::ESCAPE_NO_FIELD, CSVState::QUOTED);
		const auto escape_no_field = static_cast<uint8_t>(CSVState::ESCAPE_NO_FIELD);
		transition_array[quote][escape_no_field] = CSVState::QUOTED_NO_FIELD;
		if (escape != '\0') {
			transition_array[escape][escape_no_field] = CSVState::QUOTED_NO_FIELD;
		}
		if (state_machine_options.LineRecords()) {
			end_record_in_quotes(CSVState::QUOTED_NO_FIELD);
			end_record_in_quotes(CSVState::ESCAPE_NO_FIELD);
		}
	}

	// 13) Escaped Return State
	if (enable_unquoted_escape) {
		// The new state is STANDARD for \r + \n and \r + ordinary character.
		// Other special characters need to be handled.
		split_on_delimiter(CSVState::ESCAPED_RETURN);
		if (quote_in_field) {
			// the return is field content, so a quote behind it is a quote in a field
			transition_array[quote][static_cast<uint8_t>(CSVState::ESCAPED_RETURN)] = CSVState::FIELD_QUOTE;
		}
		if (state_machine_options.LineRecords()) {
			// under line records the escaped return pends like an in-quote one: its line feed ends the record and
			// anything else reads the return as data
			end_record_in_quotes(CSVState::ESCAPED_RETURN, CSVState::ESCAPED_RETURN);
			if (pair_cr) {
				transition_array[static_cast<uint8_t>('\n')][static_cast<uint8_t>(CSVState::ESCAPED_RETURN)] =
				    CSVState::RECORD_SEPARATOR;
			}
		} else if (pair_cr) {
			transition_array[static_cast<uint8_t>('\r')][static_cast<uint8_t>(CSVState::ESCAPED_RETURN)] =
			    CSVState::CARRIAGE_RETURN;
		} else {
			transition_array[static_cast<uint8_t>('\r')][static_cast<uint8_t>(CSVState::ESCAPED_RETURN)] =
			    accepts_r ? CSVState::RECORD_SEPARATOR : CSVState::INVALID;
		}
		if (comment != '\0') {
			transition_array[comment][static_cast<uint8_t>(CSVState::ESCAPED_RETURN)] = CSVState::COMMENT;
		}
		transition_array[escape][static_cast<uint8_t>(CSVState::ESCAPED_RETURN)] = CSVState::UNQUOTED_ESCAPE;
	}

	// 14) Maybe quoted
	transition_array[quote][static_cast<uint8_t>(CSVState::MAYBE_QUOTED)] = CSVState::MAYBE_QUOTED;

	end_record_or_invalid(CSVState::MAYBE_QUOTED);
	if (multi_byte_delimiter) {
		transition_array[delimiter_first_byte][static_cast<uint8_t>(CSVState::MAYBE_QUOTED)] =
		    CSVState::DELIMITER_FIRST_BYTE;
	} else {
		transition_array[delimiter_first_byte][static_cast<uint8_t>(CSVState::MAYBE_QUOTED)] = CSVState::DELIMITER;
	}

	// 15) Delimiter Byte States, where a lone delimiter byte is field content and the next byte reads as in Standard
	if (multi_byte_delimiter) {
		const auto standard = static_cast<uint8_t>(CSVState::STANDARD);
		for (const auto state :
		     {CSVState::DELIMITER_FIRST_BYTE, CSVState::DELIMITER_SECOND_BYTE, CSVState::DELIMITER_THIRD_BYTE}) {
			for (uint32_t i = 0; i < StateMachine::NUM_TRANSITIONS; i++) {
				transition_array[i][static_cast<uint8_t>(state)] = transition_array[i][standard];
			}
		}
	}
	// the next byte of the delimiter goes on in it
	if (delimiter_value.size() == 2) {
		transition_array[static_cast<uint8_t>(delimiter_value[1])]
		                [static_cast<uint8_t>(CSVState::DELIMITER_FIRST_BYTE)] = CSVState::DELIMITER;
	} else if (delimiter_value.size() == 3) {
		if (delimiter_first_byte == delimiter_value[1]) {
			transition_array[static_cast<uint8_t>(delimiter_value[1])]
			                [static_cast<uint8_t>(CSVState::DELIMITER_SECOND_BYTE)] = CSVState::DELIMITER_SECOND_BYTE;
		}
		transition_array[static_cast<uint8_t>(delimiter_value[1])]
		                [static_cast<uint8_t>(CSVState::DELIMITER_FIRST_BYTE)] = CSVState::DELIMITER_SECOND_BYTE;
		transition_array[static_cast<uint8_t>(delimiter_value[2])]
		                [static_cast<uint8_t>(CSVState::DELIMITER_SECOND_BYTE)] = CSVState::DELIMITER;
	} else if (delimiter_value.size() == 4) {
		if (delimiter_first_byte == delimiter_value[2]) {
			transition_array[static_cast<uint8_t>(delimiter_value[1])]
			                [static_cast<uint8_t>(CSVState::DELIMITER_THIRD_BYTE)] = CSVState::DELIMITER_SECOND_BYTE;
		}
		if (delimiter_first_byte == delimiter_value[1] && delimiter_value[1] == delimiter_value[2]) {
			transition_array[static_cast<uint8_t>(delimiter_value[1])]
			                [static_cast<uint8_t>(CSVState::DELIMITER_THIRD_BYTE)] = CSVState::DELIMITER_THIRD_BYTE;
		}
		transition_array[static_cast<uint8_t>(delimiter_value[1])]
		                [static_cast<uint8_t>(CSVState::DELIMITER_FIRST_BYTE)] = CSVState::DELIMITER_SECOND_BYTE;
		transition_array[static_cast<uint8_t>(delimiter_value[2])]
		                [static_cast<uint8_t>(CSVState::DELIMITER_SECOND_BYTE)] = CSVState::DELIMITER_THIRD_BYTE;
		transition_array[static_cast<uint8_t>(delimiter_value[3])]
		                [static_cast<uint8_t>(CSVState::DELIMITER_THIRD_BYTE)] = CSVState::DELIMITER;
	}

	// A tab separates fields wherever a space does
	if (whitespace_delimiter) {
		for (uint32_t state = 0; state < StateMachine::NUM_STATES; state++) {
			transition_array[static_cast<uint8_t>('\t')][state] =
			    transition_array[static_cast<uint8_t>(' ')][state];
		}
	}

	// Initialize characters we can skip during processing, for Standard and Quoted states
	for (idx_t i = 0; i < StateMachine::NUM_TRANSITIONS; i++) {
		transition_array.skip_standard[i] = true;
		transition_array.skip_quoted[i] = true;
		transition_array.skip_comment[i] = true;
	}
	// For standard states we only care for delimiters \r and \n
	transition_array.skip_standard[delimiter_first_byte] = false;
	if (whitespace_delimiter) {
		transition_array.skip_standard[static_cast<uint8_t>('\t')] = false;
	}
	transition_array.skip_standard[static_cast<uint8_t>('\n')] = false;
	transition_array.skip_standard[static_cast<uint8_t>('\r')] = false;
	transition_array.skip_standard[comment] = false;
	if (enable_unquoted_escape) {
		transition_array.skip_standard[escape] = false;
	}
	if (quote_in_field) {
		// a quote in the middle of a field changes the state
		transition_array.skip_standard[quote] = false;
	}

	// For quoted we only care about quote, escape and for delimiters \r and \n
	transition_array.skip_quoted[quote] = false;
	transition_array.skip_quoted[escape] = false;
	transition_array.skip_quoted[static_cast<uint8_t>('\n')] = false;
	transition_array.skip_quoted[static_cast<uint8_t>('\r')] = false;

	transition_array.skip_comment[static_cast<uint8_t>('\r')] = false;
	transition_array.skip_comment[static_cast<uint8_t>('\n')] = false;

	auto &stop_patterns = transition_array.stop_patterns;
	if (whitespace_delimiter) {
		stop_patterns.push_back(SwarBlock::BytePattern::Either(' ', '\t'));
	} else {
		stop_patterns.push_back(SwarBlock::BytePattern::Byte(delimiter_first_byte));
	}
	if (quote != '\0') {
		stop_patterns.push_back(SwarBlock::BytePattern::Byte(quote));
	}
	stop_patterns.push_back(SwarBlock::BytePattern::Either('\n', '\r'));
	if (comment != '\0') {
		stop_patterns.push_back(SwarBlock::BytePattern::Byte(comment));
	}
	if (escape != '\0' && escape != quote) {
		stop_patterns.push_back(SwarBlock::BytePattern::Byte(escape));
	}
	transition_array.block_scan = BlockScanEligible(transition_array, state_machine_options);
}

CSVStateMachineCache::CSVStateMachineCache() {
	auto default_quote_escape = DialectCandidates::GetDefaultQuoteEscapeCombination();
	auto default_delimiter = DialectCandidates::GetDefaultDelimiter();
	auto default_comment = DialectCandidates::GetDefaultComment();

	for (auto quote_escape : default_quote_escape) {
		for (const auto &delimiter : default_delimiter) {
			for (const auto &comment : default_comment) {
				for (const bool lenient : {false, true}) {
					// the lenient reading escapes outside quotes and accepts unescaped quotes and any line break
					const auto escape_mode = lenient ? CSVEscapeMode::ANYWHERE : CSVEscapeMode::QUOTED;
					const auto unterminated = lenient ? CSVUnterminatedQuote::VALUE : CSVUnterminatedQuote::THROW;
					Insert({delimiter, quote_escape.quote, quote_escape.escape, comment, NewLineIdentifier::SINGLE_N,
					        escape_mode, CSVEmbeddedQuotes::NONE, unterminated, static_cast<idx_t>(lenient ? 7 : 0),
					        lenient});
					Insert({delimiter, quote_escape.quote, quote_escape.escape, comment, NewLineIdentifier::SINGLE_R,
					        escape_mode, CSVEmbeddedQuotes::NONE, unterminated, static_cast<idx_t>(lenient ? 7 : 0),
					        lenient});
					Insert({delimiter, quote_escape.quote, quote_escape.escape, comment, NewLineIdentifier::CARRY_ON,
					        escape_mode, CSVEmbeddedQuotes::NONE, unterminated, static_cast<idx_t>(lenient ? 7 : 0),
					        lenient});
				}
			}
		}
	}
}

const StateMachine &CSVStateMachineCache::Get(const CSVStateMachineOptions &state_machine_options) {
	// Custom State Machine, we need to create it and cache it first
	const lock_guard<mutex> parallel_lock(main_mutex);
	if (state_machine_cache.find(state_machine_options) == state_machine_cache.end()) {
		Insert(state_machine_options);
	}
	const auto &transition_array = state_machine_cache[state_machine_options];
	return transition_array;
}

CSVStateMachineCache &CSVStateMachineCache::Get(ClientContext &context) {
	auto &cache = ObjectCache::GetObjectCache(context);
	return *cache.GetOrCreate<CSVStateMachineCache>(CSVStateMachineCache::ObjectType());
}

} // namespace duckdb
