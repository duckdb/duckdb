//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/optimizer/partition_filter_statistics.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/array_ptr.hpp"
#include "duckdb/common/optional.hpp"
#include "duckdb/common/types.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"
#include "duckdb/storage/storage_index.hpp"

namespace duckdb {

class LogicalGet;
struct PartitionRowGroup;

//! Binds a predicate's used inputs to its provider's partition statistics.
//! The predicate must outlive this binding.
class PartitionFilterStatistics {
public:
	enum class MinMaxPolicy { ALLOW_BOUNDS, REQUIRE_EXACT };

	PartitionFilterStatistics(const Expression &expression, const LogicalGet &get,
	                          array_ptr<const ProjectionIndex> columns);
	FilterPropagateResult CheckRows(ClientContext &context, PartitionRowGroup &partition, MinMaxPolicy policy) const;
	//! Whether a scan skips the partition for the predicate, optional pruning hints included
	FilterPropagateResult CheckPruning(ClientContext &context, PartitionRowGroup &partition, MinMaxPolicy policy) const;

private:
	struct Input {
		optional<StorageIndex> storage_column;
		LogicalType type;
	};

	unique_ptr<BaseStatistics> GetStatistics(PartitionRowGroup &partition, const Input &input,
	                                         MinMaxPolicy policy) const;
	vector<optional_ptr<const BaseStatistics>> GetInputStatistics(PartitionRowGroup &partition, MinMaxPolicy policy,
	                                                              vector<unique_ptr<BaseStatistics>> &owned) const;

	const Expression &expression;
	vector<Input> inputs;
};

} // namespace duckdb
