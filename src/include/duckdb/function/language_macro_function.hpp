//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/function/language_macro_function.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/function/macro_function.hpp"
#include "duckdb/parser/parsed_data/create_function_info.hpp"

namespace duckdb {

//! A macro member written in an extension-defined language: instead of a parsed SQL expression it
//! carries the language name and the verbatim source text. Core stores it opaquely, calls resolve
//! lazily through the scalar function implementing the language.
class LanguageMacroFunction : public MacroFunction {
public:
	static constexpr const MacroType TYPE = MacroType::LANGUAGE_MACRO;

public:
	LanguageMacroFunction(string language, string source);
	LanguageMacroFunction();

	//! The language the member is written in, names the scalar function implementing it
	string language;
	//! The verbatim source text, the durable form of the definition
	string source;
	//! The documentation the language's validator published for the member, stored with it so that it survives a
	//! reload and a copy, which do not run the validator
	vector<FunctionDescription> descriptions;

public:
	unique_ptr<MacroFunction> Copy() const override;

	string ToSQL() const override;

	void Serialize(Serializer &serializer) const override;
	static unique_ptr<MacroFunction> Deserialize(Deserializer &deserializer);
};

} // namespace duckdb
