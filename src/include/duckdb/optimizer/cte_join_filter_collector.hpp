//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/optimizer/cte_join_filter_collector.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/enums/expression_type.hpp"
#include "duckdb/common/optional_ptr.hpp"
#include "duckdb/common/unordered_map.hpp"
#include "duckdb/common/unordered_set.hpp"
#include "duckdb/planner/column_binding.hpp"
#include "duckdb/planner/expression.hpp"

namespace duckdb {

class LogicalOperator;
class LogicalComparisonJoin;
class LogicalCTERef;

//! A deterministic expression over a single output column of a materialized CTE
struct CTEJoinFilterKey {
	//! Expression containing exactly one column reference
	unique_ptr<Expression> expression;
	//! The CTE output column the expression references
	ProjectionIndex column;

	CTEJoinFilterKey Copy() const;
	hash_t Hash() const;
	bool operator==(const CTEJoinFilterKey &other) const;
	//! Copy of the expression with its column reference rebound
	unique_ptr<Expression> BindExpression(const LogicalType &type, ColumnBinding binding) const;
};

struct CTEJoinFilter {
	//! Materialized CTE providing the key domain, unless source_parent is set
	TableIndex source;
	//! Operator whose child subtree can be copied to provide the key domain instead
	optional_ptr<LogicalOperator> source_parent;
	idx_t source_child = 0;
	TableIndex target;
	TableIndex target_scan;
	//! Key columns are CTE output columns, or output positions of the source subtree
	vector<CTEJoinFilterKey> source_keys;
	vector<CTEJoinFilterKey> target_keys;
	vector<ExpressionType> comparisons;

	hash_t Hash() const;
	bool operator==(const CTEJoinFilter &other) const;
};

class CTEJoinFilterCollector {
public:
	static vector<CTEJoinFilter> Collect(LogicalOperator &op, const unordered_map<TableIndex, TableIndex> &targets);

	//! A filter key tracked while traversing the plan, bound to the keys' current position
	struct CTEJoinKey {
		//! Expression containing exactly one column reference
		unique_ptr<Expression> expression;
		//! Binding of that column reference at the current operator
		ColumnBinding binding;
	};

	//! The key domain of a join side: a materialized CTE ref, or a copyable child subtree
	struct CTEJoinSource {
		optional_ptr<const LogicalCTERef> ref;
		optional_ptr<LogicalOperator> parent;
		idx_t child_index = 0;
	};

private:
	//! Hash and compare indices by their immutable candidate, preserving vector ownership and order.
	struct FilterIdentity {
		const vector<CTEJoinFilter> &filters;

		hash_t operator()(idx_t index) const {
			return filters[index].Hash();
		}
		bool operator()(idx_t left, idx_t right) const {
			return filters[left] == filters[right];
		}
	};

	explicit CTEJoinFilterCollector(const unordered_map<TableIndex, TableIndex> &targets);
	CTEJoinFilterCollector(const CTEJoinFilterCollector &) = delete;
	CTEJoinFilterCollector(CTEJoinFilterCollector &&) = delete;
	bool IsTarget(const LogicalCTERef &ref) const;
	//! Collect candidates bottom-up and report whether the subtree contains an eligible target.
	bool VisitOperator(LogicalOperator &op);
	void CollectJoinFilters(LogicalComparisonJoin &join, bool left_has_target, bool right_has_target);
	void PushFilter(LogicalOperator &op, const CTEJoinSource &source, const vector<CTEJoinKey> &source_keys,
	                vector<CTEJoinKey> target_keys, const vector<ExpressionType> &comparisons);
	void AddFilter(const CTEJoinSource &source, const LogicalCTERef &target, const vector<CTEJoinKey> &source_keys,
	               vector<CTEJoinKey> target_keys, const vector<ExpressionType> &comparisons);

private:
	const unordered_map<TableIndex, TableIndex> &join_targets;
	vector<CTEJoinFilter> join_filters;
	unordered_set<idx_t, FilterIdentity, FilterIdentity> filter_index;
};

} // namespace duckdb
