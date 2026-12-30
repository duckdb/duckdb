#pragma once

#include "duckdb/common/no_destructor.hpp"
#include "duckdb/parser/peg/keyword_helper.hpp"
#include "duckdb/parser/peg/keyword_helper/default_keyword_maps.hpp"

namespace duckdb {

class DuckDBKeywordHelper : public PEGKeywordHelper {
	friend class NoDestructor<DuckDBKeywordHelper>;

private:
	DuckDBKeywordHelper();

public:
	static const DuckDBKeywordHelper &Instance();
	//! Only needs the keyword lists, so it does not build the grammar's literal table
	static KeywordCategory GetKeywordCategory(const string &text);

public:
	keyword_categories_t GetIdentifierMask(SuggestionState type) const override;
	vector<ParserKeyword> KeywordList() const override;
	const GrammarLiteralTable &GetLiteralTable() const override {
		return literal_table;
	}

private:
	static DefaultKeywordMaps InitializeKeywordMaps();
	static const DefaultKeywordMaps &KeywordMaps();

private:
	GrammarLiteralTable literal_table;
};

} // namespace duckdb
