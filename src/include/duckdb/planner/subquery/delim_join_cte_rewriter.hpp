//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/planner/subquery/delim_join_cte_rewriter.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/optimizer/column_binding_replacer.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/logical_operator.hpp"

namespace duckdb {

class LogicalMaterializedCTE;

//! Rewrites fully decorrelated DelimJoins into materialized CTEs.
class DelimJoinCTERewriter {
public:
	static void Rewrite(Binder &binder, unique_ptr<LogicalOperator> &plan);

private:
	struct RewriteResult;
	explicit DelimJoinCTERewriter(Binder &binder);

	void Rewrite(unique_ptr<LogicalOperator> &plan);
	RewriteResult RewriteDelimJoinsToCTEs(unique_ptr<LogicalOperator> &plan, LogicalOperator &rewrite_root,
	                                      bool null_rejecting_filter_above = false,
	                                      bool preserve_evidence_side = false);
	RewriteResult MaterializeDelimJoinAsCTE(unique_ptr<LogicalOperator> &plan, LogicalOperator &rewrite_root,
	                                        bool null_rejecting_filter_above, bool preserve_evidence_side,
	                                        bool preserve_nested_evidence_side,
	                                        optional_ptr<LogicalMaterializedCTE> input_domain);

private:
	Binder &binder;
	bool cte_deliminator_enabled;
	unordered_map<TableIndex, vector<ColumnBinding>> generated_dedup_source_bindings;
	set<TableIndex> marker_indexes;
	set<TableIndex> preserve_marker_indexes;
	set<TableIndex> preserve_nested_marker_indexes;
};

} // namespace duckdb
