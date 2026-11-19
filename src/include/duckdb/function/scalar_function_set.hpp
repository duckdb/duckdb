//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/function/scalar_function_set.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/function/function_set_base.hpp"
#include "duckdb/function/scalar_function_decl.hpp"

namespace duckdb {

class ScalarFunctionSet : public FunctionSet<ScalarFunction> {
public:
	DUCKDB_API explicit ScalarFunctionSet();
	DUCKDB_API explicit ScalarFunctionSet(Identifier name);
	DUCKDB_API explicit ScalarFunctionSet(ScalarFunction fun);

	DUCKDB_API shared_ptr<const ScalarFunction> GetFunctionByArguments(ClientContext &context,
	                                                                   const vector<LogicalType> &arguments);

	//! Mark every overload in the set as fallible (can throw runtime errors)
	void SetFallible() {
		ApplyToFunctions([](ScalarFunction &fun) { fun.SetFallible(); });
	}
	//! Set the stability of every overload in the set
	void SetStability(FunctionStability stability) {
		ApplyToFunctions([&](ScalarFunction &fun) { fun.SetStability(stability); });
	}

	//! Apply the same per-arg property to every overload in the set.
	void SetArgProperties(idx_t arg_idx, ArgProperties props) {
		ApplyToFunctions([&](ScalarFunction &fun) { fun.SetArgProperties(arg_idx, props); });
	}
	void SetArgProperties(const vector<ArgProperties> &props) {
		ApplyToFunctions([&](ScalarFunction &fun) { fun.SetArgProperties(props); });
	}
	void SetUnaryArgProperties(ArgProperties props) {
		ApplyToFunctions([&](ScalarFunction &fun) { fun.SetUnaryArgProperties(props); });
	}
	void SetStatisticsCallback(function_statistics_t callback) {
		ApplyToFunctions([&](ScalarFunction &fun) { fun.SetStatisticsCallback(callback); });
	}

	//! Declare the set a function language: members of CREATE FUNCTION ... LANGUAGE <name> resolve through it. An
	//! extension registers the declared set first: later sets of that name it registers without the declaration join
	//! the language, while declaring a language after registering overloads of it in its own schema fails
	void DeclareLanguage() {
		is_language = true;
	}
	bool IsLanguage() const {
		return is_language;
	}
	//! The CREATE-time validation of the language's members (if any)
	void SetCreateValidateCallback(scalar_function_create_validate_t callback) {
		create_validate = callback;
	}
	scalar_function_create_validate_t GetCreateValidateCallback() const {
		return create_validate;
	}
	//! Merge the language declaration of a set whose overloads are merged with this one: the result is a language if
	//! either set is, and the other set's validator wins if it has one and takes precedence, or this set has none
	void MergeLanguageDeclaration(const ScalarFunctionSet &other, bool other_takes_precedence = true) {
		is_language = is_language || other.is_language;
		if (other.create_validate && (other_takes_precedence || !create_validate)) {
			create_validate = other.create_validate;
		}
	}

private:
	bool is_language = false;
	scalar_function_create_validate_t create_validate = nullptr;
};

} // namespace duckdb
