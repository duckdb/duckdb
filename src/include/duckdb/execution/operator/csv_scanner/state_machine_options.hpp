//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/execution/operator/csv_scanner/state_machine_options.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/execution/operator/csv_scanner/csv_option.hpp"

namespace duckdb {
//! Struct that holds the configuration of a CSV State Machine
//! Basically which char, quote and escape were used to generate it.
struct CSVStateMachineOptions {
	CSVStateMachineOptions() {};
	CSVStateMachineOptions(string delimiter_p, char quote_p, char escape_p, char comment_p,
	                       NewLineIdentifier new_line_p, CSVOption<CSVEscapeMode> escape_mode_p = CSVEscapeMode::QUOTED,
	                       CSVOption<CSVEmbeddedQuotes> embedded_quotes_p = CSVEmbeddedQuotes::NONE,
	                       CSVOption<CSVUnterminatedQuote> unterminated_quote_p = CSVUnterminatedQuote::THROW,
	                       CSVOption<idx_t> new_line_terminators_p = 0,
	                       CSVOption<bool> allow_unescaped_quotes_p = false,
	                       CSVOption<bool> whitespace_delimiter_p = false)
	    : delimiter(std::move(delimiter_p)), quote(quote_p), escape(escape_p), comment(comment_p), new_line(new_line_p),
	      escape_mode(escape_mode_p), embedded_quotes(embedded_quotes_p), unterminated_quote(unterminated_quote_p),
	      new_line_terminators(new_line_terminators_p), allow_unescaped_quotes(allow_unescaped_quotes_p),
	      whitespace_delimiter(whitespace_delimiter_p) {};

	//! Delimiter to separate columns within each line
	CSVOption<string> delimiter {","};
	//! Quote used for columns that contain reserved characters, e.g '
	CSVOption<char> quote = '\"';
	//! Escape character to escape quote character
	CSVOption<char> escape = '\"';
	//! Comment character to skip a line
	CSVOption<char> comment = '\0';
	//! New Line separator
	CSVOption<NewLineIdentifier> new_line = NewLineIdentifier::NOT_SET;
	//! Where the escape works, inside quoted values alone, anywhere, or anywhere escaping only quotes
	CSVOption<CSVEscapeMode> escape_mode = CSVEscapeMode::QUOTED;
	//! What a quote inside an unquoted field means
	CSVOption<CSVEmbeddedQuotes> embedded_quotes = CSVEmbeddedQuotes::NONE;
	//! What a quote that never closes means
	CSVOption<CSVUnterminatedQuote> unterminated_quote = CSVUnterminatedQuote::THROW;
	//! The record terminators the reading accepts, as bits for \n, \r and \r\n, with zero meaning new_line alone
	CSVOption<idx_t> new_line_terminators = 0;
	//! Content after a closing quote is tolerated rather than an error
	CSVOption<bool> allow_unescaped_quotes = false;
	//! Any run of spaces and tabs is one separator
	CSVOption<bool> whitespace_delimiter = false;

	//! Whether the escape works outside quoted values
	bool UnquotedEscapes() const {
		return escape_mode.GetValue() != CSVEscapeMode::QUOTED;
	}
	//! Whether the escape works in a value, which in a plain field takes an escape that works outside quotes
	bool EscapeWorksIn(const bool quoted) const {
		return escape.GetValue() != '\0' && (quoted || UnquotedEscapes());
	}
	//! Whether the escape only escapes the quote and escape characters
	bool EscapeQuotesOnly() const {
		return escape_mode.GetValue() == CSVEscapeMode::QUOTES_ONLY;
	}
	//! Whether the bytes of a field are the escape and one character under quotes_only, the form of a NULL string
	bool EscapeAndCharacter(const char *field, const idx_t size) const {
		return EscapeQuotesOnly() && size == 2 && field[0] == escape.GetValue();
	}
	//! Whether a doubled quote inside a field is one literal quote
	bool DoubledQuotes() const {
		return embedded_quotes.GetValue() == CSVEmbeddedQuotes::DOUBLED ||
		       embedded_quotes.GetValue() == CSVEmbeddedQuotes::DOUBLED_TOGGLE;
	}
	//! Whether a quote inside a field toggles the quote state
	bool ToggleQuotes() const {
		return embedded_quotes.GetValue() == CSVEmbeddedQuotes::TOGGLE ||
		       embedded_quotes.GetValue() == CSVEmbeddedQuotes::DOUBLED_TOGGLE;
	}
	//! Whether every line break ends the record, reading a field left open as NULL
	bool LineRecords() const {
		return unterminated_quote.GetValue() == CSVUnterminatedQuote::NULL_AT_LINE_END;
	}
	//! Whether a quote that never closes reads as a value
	bool UnterminatedAsValue() const {
		return unterminated_quote.GetValue() == CSVUnterminatedQuote::VALUE;
	}
	//! Whether a line feed ends a record, from the terminator set when given and from the single new_line otherwise
	bool LineFeedEndsRecord() const {
		const auto terminators = new_line_terminators.GetValue();
		if (terminators != 0) {
			return (terminators & 1) != 0;
		}
		return new_line.GetValue() == NewLineIdentifier::SINGLE_N || new_line.GetValue() == NewLineIdentifier::NOT_SET;
	}
	//! Whether a carriage return of its own ends a record
	bool CarriageReturnEndsRecord() const {
		const auto terminators = new_line_terminators.GetValue();
		if (terminators != 0) {
			return (terminators & 2) != 0;
		}
		return new_line.GetValue() == NewLineIdentifier::SINGLE_R || new_line.GetValue() == NewLineIdentifier::NOT_SET;
	}
	//! Whether a carriage return and line feed pair ends a record
	bool PairEndsRecord() const {
		const auto terminators = new_line_terminators.GetValue();
		return terminators != 0 ? (terminators & 4) != 0 : new_line.GetValue() == NewLineIdentifier::CARRY_ON;
	}
	//! The error of a quote and escape pair that the rules refuse, empty for a pair they accept
	string QuoteEscapeError(const char quote_p, const char escape_p) const {
		// 'anywhere' with the escape equal to the quote stays legal and works inside quotes only, the unstrict
		// reading of doubled-quote files, while 'quotes_only' has no reading without an escape of its own
		if (EscapeQuotesOnly() && (escape_p == '\0' || escape_p == quote_p)) {
			return "ESCAPE_MODE 'quotes_only' requires an ESCAPE character other than the QUOTE character";
		}
		if (embedded_quotes.GetValue() != CSVEmbeddedQuotes::NONE && (quote_p == '\0' || quote_p == escape_p)) {
			return "EMBEDDED_QUOTES requires a QUOTE character other than the ESCAPE character";
		}
		return string();
	}

	bool operator==(const CSVStateMachineOptions &other) const {
		return delimiter == other.delimiter && quote == other.quote && escape == other.escape &&
		       new_line == other.new_line && comment == other.comment && escape_mode == other.escape_mode &&
		       embedded_quotes == other.embedded_quotes && unterminated_quote == other.unterminated_quote &&
		       new_line_terminators == other.new_line_terminators &&
		       allow_unescaped_quotes == other.allow_unescaped_quotes &&
		       whitespace_delimiter == other.whitespace_delimiter;
	}
};
} // namespace duckdb
