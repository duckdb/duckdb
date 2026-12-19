//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/optimizer/join_order/join_order_source_stats.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/pair.hpp"
#include "duckdb/common/reference_map.hpp"
#include "duckdb/common/unordered_map.hpp"
#include "duckdb/optimizer/relation_statistics/relation_statistics.hpp"

namespace duckdb {

class ClientContext;
class LogicalGet;
class LogicalOperator;
struct JoinRelationSet;

struct JoinColumnSource {
	ColumnBinding binding;
	//! The provider's integer row count, before estimated scan/filter selectivity.
	idx_t source_cardinality;
	CardinalityValue scan_cardinality;
	DistinctCount domain;
};

struct JoinColumnSources {
	explicit JoinColumnSources(JoinColumnSource direct) : direct(direct) {
	}

	JoinColumnSource direct;
	vector<JoinColumnSource> equivalents;
	column_binding_map_t<double> filter_factors;
};

using join_column_sources_t = column_binding_map_t<JoinColumnSources>;

//! Joint distinct counts for complete grouped keys shared by two region inputs.
struct SharedGroupDomain {
	vector<idx_t> columns;
	vector<idx_t> predicates;
	CardinalityValue distinct_count;
};
using shared_group_domains_t = reference_map_t<JoinRelationSet, SharedGroupDomain>;

//! Immutable source evidence captured before any join-order subtree is optimized.
class JoinOrderSourceStats {
public:
	JoinOrderSourceStats(ClientContext &context, LogicalOperator &root);

public:
	//! Capture additional read-only roots, such as externally supplied CTE definitions.
	void AddPlan(ClientContext &context, LogicalOperator &root);
	optional_ptr<const RelationStats> FindScanStats(const LogicalGet &get) const;
	//! Resolve the visible columns of one relation, respecting statistics boundaries.
	join_column_sources_t Resolve(LogicalOperator &root) const;

private:
	join_column_sources_t ResolveInternal(LogicalOperator &root,
	                                      optional_ptr<vector<pair<ColumnBinding, ColumnBinding>>> join_pairs) const;

private:
	struct ScanStats {
		idx_t cardinality;
		RelationStats stats;
		column_binding_map_t<column_binding_map_t<double>> filter_factors;
	};

	unordered_map<TableIndex, ScanStats> scans;
	unordered_map<TableIndex, join_column_sources_t> projections;
};

} // namespace duckdb
