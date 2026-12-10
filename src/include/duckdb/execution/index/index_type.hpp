//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/execution/index/index_type.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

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

//! What an index scan is matched against
enum class IndexScanMatchKind : uint8_t {
	//! Predicates the table scan applies to its rows
	FILTER
};

//! A predicate of the table scan, offered to an index
struct IndexScanPredicate {
	//! The predicate over the index keys: a BoundReferenceExpression with index i stands for key expression i.
	//! A row whose referenced keys are NULL never satisfies it.
	unique_ptr<Expression> expression;
	//! Whether the predicate is a hint the table scan may skip; an index scan may still use it
	bool optional = false;
};

//! The scan an index type matched; shared by the scans of the index and of its deltas
struct IndexScanBindData {
	DUCKDB_API virtual ~IndexScanBindData() = default;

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

struct IndexScanMatchInput {
	ClientContext &context;
	const BoundIndex &index;
	//! Extra information of the index type, if any
	optional_ptr<IndexTypeInfo> index_info;
	IndexScanMatchKind kind;
	const vector<IndexScanPredicate> &predicates;
	//! The number of rows in the table
	idx_t table_rows;
	//! The index scan is abandoned if it produces more row ids than this
	idx_t row_limit;
};

struct IndexScanMatchOutput {
	//! Indexes into the offered predicates of the ones the scan uses
	vector<idx_t> claimed_predicates;
	//! The number of row ids the scan is expected to produce, if known
	optional_idx estimated_rows;
	//! Whether the scan produces only rows satisfying the claimed predicates; they are evaluated again regardless
	bool exact = false;
};

struct IndexScanInitInput {
	ClientContext &context;
	//! The index or one of its deltas
	const BoundIndex &index;
	//! Extra information of the index type, if any
	optional_ptr<IndexTypeInfo> index_info;
	IndexScanBindData &bind_data;
	//! The scan can stop once it has produced more row ids than this
	idx_t row_limit;
};

struct IndexScanInput {
	ClientContext &context;
	//! The index or one of its deltas
	const BoundIndex &index;
	//! Extra information of the index type, if any
	optional_ptr<IndexTypeInfo> index_info;
	IndexScanBindData &bind_data;
	IndexScanState &state;
};

//! Returns the scan the index can do for the predicates, or nullptr to decline
typedef unique_ptr<IndexScanBindData> (*index_scan_match_t)(IndexScanMatchInput &input, IndexScanMatchOutput &output);
typedef unique_ptr<IndexScanState> (*index_scan_init_t)(IndexScanInitInput &input);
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

	//! Scan callbacks: all three or none. The row ids may be a superset of the matching rows and may repeat.
	//! Scans of one index may run concurrently with each other, never with a change to the index.
	index_scan_match_t scan_match = nullptr;
	index_scan_init_t scan_init = nullptr;
	index_scan_t scan = nullptr;

	//! Extension that registered the index type through its loader, else empty
	string extension_name;
	//! True for the index types DuckDB provides (ART)
	bool internal = false;
};

} // namespace duckdb
