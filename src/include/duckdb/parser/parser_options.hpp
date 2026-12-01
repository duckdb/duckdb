//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/parser/parser_options.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/common.hpp"
#include "duckdb/common/enums/allow_parser_override.hpp"
#include "duckdb/common/enums/identifier_case_mode.hpp"
#include "duckdb/common/enums/regex_match_operator_semantics.hpp"
#include "duckdb/common/optional_ptr.hpp"

namespace duckdb {
class ClientContext;
class Context;
class ExtensionCallbackManager;
class ParserExtension;
struct CompiledGrammar;

struct ParserOptions {
private:
	ParserOptions() {
	}
	friend class ClientContext;

public:
	//! Explicit configuration for parsing without a client context.
	DUCKDB_API static ParserOptions Builtin();

public:
	IdentifierCaseMode identifier_case_mode = IdentifierCaseMode::PRESERVE_CASE;
	bool integer_division = false;
	RegexMatchOperatorSemantics regex_match_operator_semantics = RegexMatchOperatorSemantics::PARTIAL;
	idx_t max_expression_depth = 1000;
	optional_ptr<const ExtensionCallbackManager> extensions;
	AllowParserOverride parser_override_setting = AllowParserOverride::DEFAULT_OVERRIDE;
	shared_ptr<CompiledGrammar> compiled_grammar;
	//! Only check that the statements match the grammar: each yields a PassthroughStatement holding its text, and
	//! nothing is transformed. For a client that sends the text on to an engine that knows the grammar's rules.
	bool match_only = false;
	//! Whether the caller settles the repairs that a syntax error can carry for confirmation against the catalog
	//! (see SyntaxRepair). Without it the parser only gives hints that it can stand behind on its own.
	bool confirm_syntax_repairs = false;
	//! The services the statement is parsed for (not set when parsing without a context)
	optional_ptr<Context> context;
};

} // namespace duckdb
