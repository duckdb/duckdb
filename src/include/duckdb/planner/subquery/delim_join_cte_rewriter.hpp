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
	//! How the filter directly above a MARK delim join uses its marker
	enum class MarkerFilterAbove { NONE, SELECTS, NEGATES };
	explicit DelimJoinCTERewriter(Binder &binder);

	void Rewrite(unique_ptr<LogicalOperator> &plan);
	RewriteResult RewriteDelimJoinsToCTEs(unique_ptr<LogicalOperator> &plan, LogicalOperator &rewrite_root,
	                                      bool null_rejecting_filter_above = false,
	                                      MarkerFilterAbove marker_filter = MarkerFilterAbove::NONE);
	RewriteResult MaterializeDelimJoinAsCTE(unique_ptr<LogicalOperator> &plan, LogicalOperator &rewrite_root,
	                                        bool null_rejecting_filter_above, MarkerFilterAbove marker_filter,
	                                        bool preserve_nested_evidence_side,
	                                        optional_ptr<LogicalMaterializedCTE> input_domain);

private:
	Binder &binder;
	bool cte_deliminator_enabled;
	vector<TableIndex> generated_dedup_cte_indexes;
	set<TableIndex> marker_indexes;
	set<TableIndex> preserve_marker_indexes;
	set<TableIndex> preserve_nested_marker_indexes;
};

} // namespace duckdb
