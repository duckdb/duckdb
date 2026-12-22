//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/execution/index/index_type.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/constants.hpp"
#include "duckdb/common/typedefs.hpp"
#include "duckdb/common/vector.hpp"
#include "duckdb/common/unique_ptr.hpp"
#include "duckdb/common/shared_ptr.hpp"
#include "duckdb/common/optional_ptr.hpp"
#include "duckdb/common/optional_idx.hpp"
#include "duckdb/common/string.hpp"
#include "duckdb/common/types/value.hpp"
#include "duckdb/common/case_insensitive_map.hpp"

namespace duckdb {

class BoundIndex;
class PhysicalOperator;
class PhysicalPlanGenerator;
class DataChunk;
struct CreateIndexInfo;
class LogicalCreateIndex;
enum class IndexConstraintType : uint8_t;
class Expression;
class TableIOManager;
class AttachedDatabase;
struct IndexStorageInfo;
class ClientContext;
class Vector;
struct IndexScanState;

struct IndexTypeInfo {
	DUCKDB_API virtual ~IndexTypeInfo() = default;

	template <class TARGET>
	TARGET &Cast() {
		DynamicCastCheck<TARGET>(this);
		return reinterpret_cast<TARGET &>(*this);
	}
	template <class TARGET>
	const TARGET &Cast() const {
		DynamicCastCheck<TARGET>(this);
		return reinterpret_cast<const TARGET &>(*this);
	}
};

struct CreateIndexInput {
	ClientContext &context;
	TableIOManager &table_io_manager;
	AttachedDatabase &db;
	IndexConstraintType constraint_type;
	const Identifier &name;
	const vector<column_t> &column_ids;
	const vector<unique_ptr<Expression>> &unbound_expressions;
	const IndexStorageInfo &storage_info;
	const case_insensitive_map_t<Value> &options;
	//! Extra information of the index type, if any
	shared_ptr<IndexTypeInfo> index_info;

	CreateIndexInput(ClientContext &context, TableIOManager &table_io_manager, AttachedDatabase &db,
	                 IndexConstraintType constraint_type, const Identifier &name, const vector<column_t> &column_ids,
	                 const vector<unique_ptr<Expression>> &unbound_expressions, const IndexStorageInfo &storage_info,
	                 const case_insensitive_map_t<Value> &options, shared_ptr<IndexTypeInfo> index_info_p = nullptr)
	    : context(context), table_io_manager(table_io_manager), db(db), constraint_type(constraint_type), name(name),
	      column_ids(column_ids), unbound_expressions(unbound_expressions), storage_info(storage_info),
	      options(options), index_info(std::move(index_info_p)) {};
};

struct IndexBuildBindData {
	DUCKDB_API virtual ~IndexBuildBindData() = default;

	template <class TARGET>
	TARGET &Cast() {
		DynamicCastCheck<TARGET>(this);
		return reinterpret_cast<TARGET &>(*this);
	}
	template <class TARGET>
	const TARGET &Cast() const {
		DynamicCastCheck<TARGET>(this);
		return reinterpret_cast<const TARGET &>(*this);
	}
};

struct IndexBuildGlobalState {
	DUCKDB_API virtual ~IndexBuildGlobalState() = default;

	template <class TARGET>
	TARGET &Cast() {
		DynamicCastCheck<TARGET>(this);
		return reinterpret_cast<TARGET &>(*this);
	}
	template <class TARGET>
	const TARGET &Cast() const {
		DynamicCastCheck<TARGET>(this);
		return reinterpret_cast<const TARGET &>(*this);
	}
};

struct IndexBuildLocalState {
	DUCKDB_API virtual ~IndexBuildLocalState() = default;

	template <class TARGET>
	TARGET &Cast() {
		DynamicCastCheck<TARGET>(this);
		return reinterpret_cast<TARGET &>(*this);
	}
	template <class TARGET>
	const TARGET &Cast() const {
		DynamicCastCheck<TARGET>(this);
		return reinterpret_cast<const TARGET &>(*this);
	}
};

class DuckTableEntry;

struct IndexBuildInitLocalStateInput {
	optional_ptr<IndexBuildBindData> bind_data;
	ClientContext &context;
	DuckTableEntry &table;
	CreateIndexInfo &info;
	const vector<unique_ptr<Expression>> &expressions;
	const vector<column_t> storage_ids;
	//! Extra information of the index type, if any
	optional_ptr<IndexTypeInfo> index_info;
};

struct IndexBuildInitGlobalStateInput {
	optional_ptr<IndexBuildBindData> bind_data;
	ClientContext &context;
	DuckTableEntry &table;
	CreateIndexInfo &info;
	const vector<unique_ptr<Expression>> &expressions;
	const vector<column_t> storage_ids;
	//! Extra information of the index type, if any
	optional_ptr<IndexTypeInfo> index_info;
};

struct IndexBuildBindInput {
	ClientContext &context;
	DuckTableEntry &table;
	CreateIndexInfo &info;
	const vector<unique_ptr<Expression>> &expressions;
	//! Extra information of the index type, if any
	optional_ptr<IndexTypeInfo> index_info;
};

struct IndexBuildSortInput {
	optional_ptr<IndexBuildBindData> bind_data;
	//! Extra information of the index type, if any
	optional_ptr<IndexTypeInfo> index_info;
};

struct IndexBuildCombineInput {
	optional_ptr<IndexBuildBindData> bind_data;
	IndexBuildGlobalState &global_state;
	IndexBuildLocalState &local_state;
	DuckTableEntry &table;
	CreateIndexInfo &info;
	//! Extra information of the index type, if any
	optional_ptr<IndexTypeInfo> index_info;
};

struct IndexBuildSinkInput {
	optional_ptr<IndexBuildBindData> bind_data;
	IndexBuildGlobalState &global_state;
	IndexBuildLocalState &local_state;
	DuckTableEntry &table;
	CreateIndexInfo &info;
	//! Extra information of the index type, if any
	optional_ptr<IndexTypeInfo> index_info;
};

struct IndexBuildFinalizeInput {
	IndexBuildGlobalState &global_state;
	//! Extra information of the index type, if any
	optional_ptr<IndexTypeInfo> index_info;
};

typedef unique_ptr<IndexBuildBindData> (*index_build_bind_t)(IndexBuildBindInput &input);
typedef bool (*index_build_sort_t)(IndexBuildSortInput &input);
typedef unique_ptr<IndexBuildGlobalState> (*index_build_global_init_t)(IndexBuildInitGlobalStateInput &input);
typedef unique_ptr<IndexBuildLocalState> (*index_build_local_init_t)(IndexBuildInitLocalStateInput &input);
typedef void (*index_build_sink_t)(IndexBuildSinkInput &input, DataChunk &key_chunk, DataChunk &row_chunk);
typedef void (*index_build_combine_t)(IndexBuildCombineInput &input);
typedef unique_ptr<BoundIndex> (*index_build_finalize_t)(IndexBuildFinalizeInput &input);

struct PlanIndexInput {
	ClientContext &context;
	LogicalCreateIndex &op;
	PhysicalPlanGenerator &planner;
	PhysicalOperator &table_scan;
	shared_ptr<IndexTypeInfo> index_info;

	PlanIndexInput(ClientContext &context_p, LogicalCreateIndex &op_p, PhysicalPlanGenerator &planner,
	               PhysicalOperator &table_scan_p, shared_ptr<IndexTypeInfo> index_info_p = nullptr)
	    : context(context_p), op(op_p), planner(planner), table_scan(table_scan_p),
	      index_info(std::move(index_info_p)) {
	}
};

typedef unique_ptr<BoundIndex> (*index_create_function_t)(CreateIndexInput &input);
typedef PhysicalOperator &(*index_build_plan_t)(PlanIndexInput &input);

//! Declares that an index type can use a filter "function(..., key, ...)" whose other arguments are constants.
//! BETWEEN arrives as its two comparisons and IN as list_contains(list, key).
struct IndexFilterStrategy {
	//! The schema of the scalar function in the system catalog
	string function_schema = DEFAULT_SCHEMA;
	//! The name of the scalar function, as the bound function carries it (operators are functions: "=", "<", ...).
	//! The name of a comparison only matches the built-in comparison, never another function of that name.
	string function_name;
	//! The position of the index key among the arguments of the function
	idx_t key_argument = 0;
	//! The types the arguments of the function must be bound with, ANY for an argument of any type.
	//! Empty if the strategy matches every overload of the function.
	vector<LogicalType> argument_types;
	//! Chosen by the index type and handed back in the scan keys; DuckDB does not interpret it
	idx_t strategy_id = 0;
};

//! A filter of the table scan that matches a filter strategy of the index type.
//! The scan keys of a scan hold together (AND); a NULL key never satisfies one.
struct IndexScanKey {
	//! The key expression of the index the filter applies to
	idx_t key_index;
	idx_t strategy_id;
	//! The arguments of the function other than the key, in order
	vector<Value> arguments;
	//! Whether the filter is a hint the table scan may skip; an index scan may still use it
	bool optional = false;
};

struct IndexScanInitInput {
	ClientContext &context;
	//! The index or one of its deltas
	const BoundIndex &index;
	//! Extra information of the index type, if any
	optional_ptr<IndexTypeInfo> index_info;
	const vector<IndexScanKey> &scan_keys;
	//! The number of rows in the table
	idx_t table_rows;
	//! Set by scan init, or by scan plan, to have the scan abandoned once it has produced more distinct row ids
	//! than this. Unset means no limit. The limit of an index covers its deltas as well; a delta cannot set one.
	optional_idx row_limit;
};

struct IndexScanInput {
	ClientContext &context;
	//! The index or one of its deltas
	const BoundIndex &index;
	//! Extra information of the index type, if any
	optional_ptr<IndexTypeInfo> index_info;
	IndexScanState &state;
};

//! Returns the state of a scan that may use any of the scan keys, or nullptr to decline: the index cannot use them
//! or does not expect the scan to pay off
typedef unique_ptr<IndexScanState> (*index_scan_init_t)(IndexScanInitInput &input);
//! Tells at planning time what scan init decides for the scan keys, without starting a scan: whether the index is
//! scanned, and the row limit its scan sets
typedef bool (*index_scan_plan_t)(IndexScanInitInput &input);
//! Writes up to STANDARD_VECTOR_SIZE row ids into the flat vector and returns their count; 0 ends the scan
typedef idx_t (*index_scan_t)(IndexScanInput &input, Vector &row_ids);

//! A index "type"
class IndexType {
public:
	// The name of the index type
	string name;

	// Callbacks
	index_build_bind_t build_bind = nullptr;
	index_build_sort_t build_sort = nullptr;
	index_build_global_init_t build_global_init = nullptr;
	index_build_local_init_t build_local_init = nullptr;
	index_build_sink_t build_sink = nullptr;
	index_build_combine_t build_combine = nullptr;
	index_build_finalize_t build_finalize = nullptr;

	//! Extra information for the index type
	shared_ptr<IndexTypeInfo> index_info = nullptr;

	index_build_plan_t create_plan = nullptr;          // escape hatch for creating the physical plan
	index_create_function_t create_instance = nullptr; // function to create an instance of the index

	//! The filters the index type can scan for. An index is only scanned for filters matching one of them.
	vector<IndexFilterStrategy> filter_strategies;
	//! Scan callbacks: both or none. The row ids may be a superset of the matching rows and may repeat.
	//! Scans of one index may run concurrently with each other, never with a change to the index.
	index_scan_init_t scan_init = nullptr;
	index_scan_t scan = nullptr;
	//! Optional: answers the planner without a scan. An index type without it only answers at scan time.
	index_scan_plan_t scan_plan = nullptr;

	//! Extension that registered the index type through its loader, else empty
	string extension_name;
	//! True for the index types DuckDB provides (ART)
	bool internal = false;

public:
	//! Declares a filter strategy for every overload of a function in the main schema
	DUCKDB_API void AddFilterStrategy(const string &function_name, idx_t key_argument, idx_t strategy_id);
	//! Declares a filter strategy; a function can be declared once per key position and argument types.
	//! A filter is matched against the strategies in the order they were declared.
	DUCKDB_API void AddFilterStrategy(IndexFilterStrategy strategy);
};

} // namespace duckdb
