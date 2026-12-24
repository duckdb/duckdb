//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/optimizer/row_number_rewriter.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once
#include "duckdb/common/unique_ptr.hpp"
#include "duckdb/planner/logical_operator.hpp"
#include "duckdb/optimizer/column_binding_replacer.hpp"

namespace duckdb {

class Optimizer;

class RowNumberRewriter {
public:
	unique_ptr<LogicalOperator> Optimize(unique_ptr<LogicalOperator> op);

private:
	unique_ptr<LogicalOperator> RewritePlan(unique_ptr<LogicalOperator> op, BindingReplacementGraph &replacements);
	//! Whether the window is a delim key, which only has to be unique, over a filtered scan that can give its rowid
	bool CanUseRowId(LogicalOperator &op);
	unique_ptr<LogicalOperator> RewriteToRowId(unique_ptr<LogicalOperator> op, BindingReplacementGraph &replacements);
	bool CanOptimize(LogicalOperator &op);
	unique_ptr<LogicalOperator> RewriteGet(unique_ptr<LogicalOperator> op, BindingReplacementGraph &replacements);
};

} // namespace duckdb
