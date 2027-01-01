#include "duckdb/parser/peg/passthrough_dialect.hpp"

#include "duckdb/parser/peg/parsed_grammar.hpp"
#include "duckdb/parser/peg/transformer/peg_transformer.hpp"
#include "duckdb/parser/statement/passthrough_statement.hpp"

namespace duckdb {

namespace {

//! Yields the statement without looking at its tokens - the text is filled in from the parse result's extent
class PassthroughTransformProcess final : public TransformProcess {
public:
	explicit PassthroughTransformProcess(PEGTransformer &transformer_p) : transformer(transformer_p) {
	}

	TransformStep Resume(arena_ptr<TransformResultValue> child_result) override {
		D_ASSERT(!child_result);
		unique_ptr<SQLStatement> statement = make_uniq<PassthroughStatement>();
		return TransformStep::Complete(transformer.MakeResult<unique_ptr<SQLStatement>>(std::move(statement)));
	}

private:
	PEGTransformer &transformer;
};

arena_ptr<TransformProcess> StartPassthroughTransform(PEGTransformer &transformer, ParseResult &) {
	return transformer.MakeProcess<PassthroughTransformProcess>(transformer);
}

//! Zero-width: succeeds only when the statement's tokens are exhausted, consuming and yielding nothing
class EndOfPassthroughInputMatcher final : public AtomicMatcher {
public:
	EndOfPassthroughInputMatcher() : AtomicMatcher(MatcherType::CUSTOM) {
	}

	MatcherResult MatchAtomic(MatchState &state) const override {
		auto current = state.token_iterator.Current();
		if (!current || current->type == TokenType::TERMINATOR || current->type == TokenType::END_OF_INPUT ||
		    current->type == TokenType::END_OF_INPUT_AUTOCOMPLETE) {
			return MatcherResult::Success();
		}
		return MatcherResult::Failure();
	}

	void InitializeFirstSet(MatcherFirstSet &first_set, const GrammarLiteralTable &) const override {
		// consumes no token: FIRST is empty and the matcher is nullable
		first_set.one = MatcherTokenSet();
		first_set.second = MatcherTokenSet();
		first_set.nullable = true;
	}

	SuggestionType AddSuggestionInternal(MatchState &state) const override {
		// there is nothing left to suggest
		return SuggestionType::OPTIONAL;
	}

	string ToString() const override {
		return "EndOfInput";
	}
};

} // namespace

void PassthroughDialect::ApplyGrammarChanges(GrammarChangesInput &input) {
	auto &grammar = input.parsed_grammar;
	// the body is a placeholder: the terminal override below is what matches a token
	grammar.AddRule("PassthroughToken <- Identifier");
	grammar.AddTerminalRuleOverride("PassthroughToken", [](const PEGKeywordHelper &) -> unique_ptr<Matcher> {
		return make_uniq<PassthroughTokenMatcher>();
	});
	grammar.AddRule("PassthroughStatement <- PassthroughToken+", StartPassthroughTransform);
	// DISCONNECT is only interpreted when it is the whole statement: followed by anything else
	// ("disconnect the printer") it is passthrough input like any other word
	grammar.AddRule("EndOfPassthroughInput <- Identifier");
	grammar.AddTerminalRuleOverride("EndOfPassthroughInput", [](const PEGKeywordHelper &) -> unique_ptr<Matcher> {
		return make_uniq<EndOfPassthroughInputMatcher>();
	});
	auto disconnect_rule = grammar.GetRule("DisconnectStatement");
	if (!disconnect_rule) {
		throw InternalException("The passthrough dialect requires a DisconnectStatement rule");
	}
	grammar.ReplaceRule("DisconnectStatement <- 'DISCONNECT' EndOfPassthroughInput",
	                    disconnect_rule->transform_process);
	// keep Statement's dispatch transform - it forwards to whichever alternative matched
	auto statement_rule = grammar.GetRule("Statement");
	if (!statement_rule) {
		throw InternalException("The passthrough dialect requires a Statement rule");
	}
	grammar.ReplaceRule("Statement <- DisconnectStatement / PassthroughStatement", statement_rule->transform_process);
}

} // namespace duckdb
