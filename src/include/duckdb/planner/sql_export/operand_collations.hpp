//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/planner/sql_export/operand_collations.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/unordered_map.hpp"
#include "duckdb/planner/bound_expression_sql_exporter.hpp"
#include "duckdb/planner/collation_binding.hpp"

namespace duckdb {

//! A bound expression is evaluated on the values of its operands. The collation functions it was bound with are part
//! of the expression, and nothing in it collates beyond them, whatever collations the types of its operands still
//! name. Bound again, an expression that pushes collations takes the one its operands state, or the default collation
//! where they state none, and one that propagates them refuses operands that state different ones.
//!
//! An expression whose operands, as they are written, bind without a key function being pushed is left as it is.
//! The operands of any other are stated under one collation that pushes none, down to the VARCHAR leaves of a nested
//! constant. That collation is the one a column declares where the reference to the column is one of the operands
//! and its collation pushes none into the expression, and binary otherwise. Planning the generated statement types
//! the reference to a column from the column again, and a function that is bound once more after that (plan
//! deserialization) refuses a sibling that names another collation.
//!
//! A collation is only asked about where the text depends on the answer. One the session cannot resolve (its
//! extension is not loaded) is taken to push a key function, and so is one the binder refuses: the operands are then
//! stated as binary, which needs no knowledge of it. The export loads no extension, and it adds no collation to an
//! operand that the session cannot resolve.
//!
//! An operand that names no collation takes the default collation. It is stated only on request: the text of a
//! group over such an operand binds under the default collation as well, and a comparison with its output has to
//! bind as the group does.
class OperandCollations {
public:
	OperandCollations(ClientContext &context, const BoundExpressionSQLBindingResolver &resolve_binding,
	                  bool state_default);

	//! Whether Restate can change the expression: it pushes collations into operands that state one or that take a
	//! default collation, or it propagates the collations of operands that state different ones
	bool CanRestate(const Expression &expr) const;
	//! States the operands of the expression under a collation that pushes no key function into them. The operands
	//! of its operands are left to their own export.
	void Restate(Expression &expr);

private:
	//! Whether the session has the functions of the collation, or of the default collation if it is empty. The binder
	//! resolves the names as GetVarcharCollationFunctions in collation_binding.cpp does, and loads the extension of
	//! one that is missing. A default collation set when the database was opened has not been resolved yet.
	bool IsResolvable(const string &collation) const;
	//! Whether the binder pushes a key function into an operand that states the collation, or none if it is empty.
	//! A collation the session cannot resolve is taken to push one, and so is one the binder refuses: the names of
	//! a default collation set when the database was opened can resolve and not combine.
	bool PushesKeyFunctions(const string &collation, CollationType pushed);

	ClientContext &context;
	const BoundExpressionSQLBindingResolver &resolve_binding;
	const bool state_default;
	//! What PushesKeyFunctions answered. The answer takes binding the key functions, and the expressions of one
	//! statement ask about few collations.
	unordered_map<string, bool> pushes_all;
	unordered_map<string, bool> pushes_combinable;
};

} // namespace duckdb
