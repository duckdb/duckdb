//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/optimizer/cte_join_filter_pusher.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/insertion_order_preserving_map.hpp"
#include "duckdb/planner/bound_parameter_map.hpp"
#include "duckdb/planner/column_binding.hpp"

namespace duckdb {

class LogicalOperator;
class LogicalCTERef;
class Optimizer;

class CTEJoinFilterPusher {
public:
	explicit CTEJoinFilterPusher(Optimizer &optimizer);
	void Optimize(LogicalOperator &op);

private:
	struct MaterializedCTEInfo {
		MaterializedCTEInfo(LogicalOperator &cte, idx_t definition_index)
		    : materialized_cte(cte), definition_index(definition_index) {
		}

		bool IsVisibleTo(const MaterializedCTEInfo &target) const {
			return consumer_begin <= target.definition_index && target.definition_index < consumer_end;
		}

		LogicalOperator &materialized_cte;
		vector<reference<LogicalCTERef>> references;
		//! Preorder position in the CTE inventory.
		idx_t definition_index;
		//! Definitions in the consumer subtree can reference this CTE; definitions in its producer cannot.
		idx_t consumer_begin = 0;
		idx_t consumer_end = 0;
	};

	void FindCandidates(LogicalOperator &op);
	bool HasValidDependency(const MaterializedCTEInfo &info);

private:
	Optimizer &optimizer;
	InsertionOrderPreservingMap<unique_ptr<MaterializedCTEInfo>, TableIndex, unordered_map<TableIndex, idx_t>>
	    cte_info_map;
	//! Parameter data, in case the plan is part of a prepared statement and a subtree must be copied
	optional_ptr<bound_parameter_map_t> parameter_data;
};

} // namespace duckdb
