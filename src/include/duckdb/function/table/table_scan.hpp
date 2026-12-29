//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/function/table/table_scan.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/function/table_function_decl.hpp"
#include "duckdb/common/atomic.hpp"
#include "duckdb/common/unordered_set.hpp"
#include "duckdb/function/built_in_functions.hpp"

#include "duckdb/storage/table/row_group_order_options.hpp"

namespace duckdb {
class BoundIndex;
struct CreateIndexInfo;
class DuckTableEntry;
struct IndexLookup;
class LogicalFilter;
class TableCatalogEntry;

struct TableScanBindData : public TableFunctionData {
	explicit TableScanBindData(TableCatalogEntry &table) : table(table), is_index_scan(false), is_create_index(false) {
	}

	//! The table to scan.
	TableCatalogEntry &table;
	//! The old purpose of this field has been deprecated.
	//! We now use it to express an index scan in the ANALYZE call.
	//! I.e., we const-cast the bind data and set this to true, if we opt for an index scan.
	bool is_index_scan;
	//! Whether or not the table scan is for index creation.
	bool is_create_index;
	//! An empty copy of the index to build in place (only for indexes with delta support).
	//! Set during physical planning, after the logical plan is (de)serialized: not serialized or compared.
	shared_ptr<const BoundIndex> index_template;
	//! The index to build in place when its type has no delta support: its changes are buffered and replayed.
	//! Set like index_template.
	shared_ptr<const CreateIndexInfo> index_build_info;
	//! An exact lookup proposed during physical planning, checked against the visible indexes at execution.
	shared_ptr<const IndexLookup> index_lookup;
	//! In what order to scan the row groups
	unique_ptr<RowGroupOrderOptions> order_options;
	//! Subset of partition indices to scan, if null, scan all
	unique_ptr<unordered_set<idx_t>> partitions_to_scan;

public:
	bool Equals(const FunctionData &other_p) const override {
		auto &other = other_p.Cast<TableScanBindData>();
		return &other.table == &table;
	}
	unique_ptr<FunctionData> Copy() const override {
		auto bind_data = make_uniq<TableScanBindData>(table);
		bind_data->is_index_scan = is_index_scan;
		bind_data->is_create_index = is_create_index;
		bind_data->index_template = index_template;
		bind_data->index_build_info = index_build_info;
		bind_data->index_lookup = index_lookup;
		bind_data->column_ids = column_ids;
		bind_data->order_options = order_options ? make_uniq<RowGroupOrderOptions>(*order_options) : nullptr;
		bind_data->partitions_to_scan =
		    partitions_to_scan ? make_uniq<unordered_set<idx_t>>(*partitions_to_scan) : nullptr;
		return std::move(bind_data);
	}
};

//! The table scan function represents a sequential or index scan over one of DuckDB's base tables.
struct TableScanFunction {
	static void RegisterFunction(BuiltinFunctions &set);
	static TableFunction GetFunction();
	//! Offer an exact lookup to a native scan below a filter over a computed projection.
	static void TryAddIndexLookup(LogicalFilter &filter);
};

} // namespace duckdb
