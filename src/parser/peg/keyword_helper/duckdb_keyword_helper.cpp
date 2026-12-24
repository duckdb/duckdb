#include "duckdb/parser/peg/keyword_helper/duckdb_keyword_helper.hpp"
#include "duckdb/common/no_destructor.hpp"
#include "duckdb/parser/peg/parsed_grammar.hpp"

namespace duckdb {

DuckDBKeywordHelper::DuckDBKeywordHelper()
    : literal_table(ParsedGrammar::CreateDefault(), KeywordMaps().ToLiteralMap()) {
}

const DefaultKeywordMaps &DuckDBKeywordHelper::KeywordMaps() {
	static const NoDestructor<DefaultKeywordMaps> keyword_maps(InitializeKeywordMaps());
	return *keyword_maps;
}

const DuckDBKeywordHelper &DuckDBKeywordHelper::Instance() {
	static const NoDestructor<DuckDBKeywordHelper> instance;
	return *instance;
}

keyword_categories_t DuckDBKeywordHelper::GetIdentifierMask(SuggestionState type) const {
	return DefaultKeywordMaps::GetIdentifierMask(type);
}

KeywordCategory DuckDBKeywordHelper::GetKeywordCategory(const string &text) {
	static const NoDestructor<GrammarLiteralTable> keywords(ParsedGrammar(), KeywordMaps().ToLiteralMap());
	return DefaultKeywordMaps::GetKeywordCategory(keywords->Lookup(text));
}

vector<ParserKeyword> DuckDBKeywordHelper::KeywordList() const {
	return KeywordMaps().ToList();
}

} // namespace duckdb
