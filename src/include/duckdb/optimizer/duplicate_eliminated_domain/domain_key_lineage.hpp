//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/optimizer/duplicate_eliminated_domain/domain_key_lineage.hpp
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/optional.hpp"
#include "duckdb/common/optional_idx.hpp"
#include "duckdb/common/pair.hpp"
#include "duckdb/planner/column_binding_map.hpp"

namespace duckdb {

//! Key ancestry of published CTE definitions, preserving tuple correlation.
class DomainKeyLineage {
public:
	void SetSource(ColumnBinding binding, ColumnBinding source);
	optional<ColumnBinding> Source(ColumnBinding binding) const;
	void RemoveSource(ColumnBinding binding);

	void Publish(TableIndex producer, optional<TableIndex> parent, bool filtered,
	             const vector<optional<ColumnBinding>> &sources);
	bool Contains(TableIndex producer, const vector<ColumnBinding> &originals,
	              const vector<ColumnBinding> &demands) const;

private:
	optional_idx LiftKey(idx_t key, idx_t depth) const;
	optional_idx CommonKey(idx_t left, idx_t right) const;

private:
	struct ProducerLineage {
	public:
		//! Depth and the earliest ancestor with the same source population.
		idx_t depth = 1;
		idx_t unfiltered_depth = 1;
	};
	struct KeyLineage {
	public:
		KeyLineage(ColumnBinding binding_p, idx_t depth_p) : binding(binding_p), depth(depth_p) {
		}

	public:
		//! Published key and powers-of-two ancestors.
		ColumnBinding binding;
		idx_t depth;
		vector<idx_t> ancestors;
	};

	//! Current operator bindings; invalidated with their published layouts.
	column_binding_map_t<ColumnBinding> key_sources;

	//! Immutable ancestry remains available after a CTE leaves lexical scope.
	unordered_map<TableIndex, ProducerLineage> producer_lineage;
	column_binding_map_t<idx_t> producer_keys;
	vector<KeyLineage> key_lineage;
};

} // namespace duckdb
