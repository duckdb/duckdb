//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/execution/operator/join/asof_probe_table.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/mutex.hpp"
#include "duckdb/common/types/column/column_data_collection.hpp"
#include "duckdb/common/types/data_chunk.hpp"
#include "duckdb/common/types/string_heap.hpp"
#include "duckdb/execution/expression_executor.hpp"
#include "duckdb/execution/physical_operator_states.hpp"
#include "duckdb/execution/progress_data.hpp"
#include "duckdb/function/create_sort_key.hpp"

namespace duckdb {

class AsOfProbeTable;
class PhysicalAsOfJoin;

//! The lookup form of a chunk of join keys
struct AsOfProbeKeys {
public:
	explicit AsOfProbeKeys(const AsOfProbeTable &table);

public:
	//! Encode the join keys (the equalities, then the ASOF value)
	void Encode(DataChunk &keys);

public:
	const AsOfProbeTable &table;
	idx_t count = 0;
	//! Rows that can match anything
	ValidityMask valid;
	//! Fixed-width keys, per row a NULL mask then one word per key
	unsafe_vector<uint64_t> fixed_keys;
	//! Byte keys, either a plain VARCHAR key or the sort key of all keys
	unsafe_vector<string_t> byte_keys;
	//! Fixed-width values, in sort order
	unsafe_vector<uint64_t> fixed_values;
	//! Byte values, as sort keys
	unsafe_vector<string_t> byte_values;

private:
	DataChunk key_columns;
	Vector key_bytes;
	DataChunk value_column;
	Vector value_bytes;
};

//! A right side small enough to keep whole, so each left row looks up its match instead of being sorted
class AsOfProbeTable {
	friend struct AsOfProbeKeys;
	friend class AsOfProbeLocalState;
	friend class AsOfProbeGlobalSourceState;
	friend class AsOfProbeLocalSourceState;

public:
	AsOfProbeTable(ClientContext &client, const PhysicalAsOfJoin &op, idx_t threshold);

public:
	//! Can this join probe a small right side?
	static bool CanProbe(const PhysicalAsOfJoin &op);

	//! Keep the right rows while there are few enough of them
	void SinkRight(DataChunk &chunk);
	//! Do all the right rows fit, so the left side can probe them?
	bool CanBuild(ClientContext &client) const;
	//! Index the right rows, so the left side probes them
	void Build(ClientContext &client);
	//! Is the left side probing this table?
	bool IsActive() const {
		return active;
	}

private:
	//! Find the right row of each left row, or null_row
	void Probe(const AsOfProbeKeys &keys, unsafe_vector<idx_t> &matches) const;
	template <bool FIXED_VALUE>
	void ProbeValues(const AsOfProbeKeys &keys, unsafe_vector<idx_t> &matches) const;
	idx_t FindSlot(const AsOfProbeKeys &keys, idx_t row) const;
	idx_t FindGroup(const AsOfProbeKeys &keys, idx_t row) const;
	idx_t AddGroup(const AsOfProbeKeys &keys, idx_t row);

private:
	const PhysicalAsOfJoin &op;
	const idx_t threshold;
	bool active = false;

	//! The key and value layouts
	idx_t key_count;
	bool fixed_keys;
	bool varchar_key;
	vector<OrderModifiers> key_modifiers;
	bool fixed_value;
	bool value_descending;
	OrderModifiers value_modifiers;
	bool strict;

	//! The right rows while they are few enough
	atomic<idx_t> right_count;
	mutex capture_lock;
	unique_ptr<ColumnDataCollection> right_capture;

	//! The right rows, then one row of NULLs at null_row
	DataChunk right_rows;
	idx_t null_row = 0;
	//! Open addressing from a key to its group
	idx_t slot_mask = 0;
	unsafe_vector<idx_t> slot_groups;
	unsafe_vector<uint64_t> slot_fixed_keys;
	unsafe_vector<string_t> slot_byte_keys;
	idx_t group_count = 0;
	//! The rows of each group, sorted by value
	unsafe_vector<idx_t> group_begin;
	unsafe_vector<idx_t> group_end;
	unsafe_vector<uint64_t> sorted_fixed_values;
	unsafe_vector<string_t> sorted_byte_values;
	unsafe_vector<uint32_t> sorted_rows;
	//! Owns the byte keys and values, allocated through the buffer manager
	StringHeap heap;

	//! The joined rows, as the left payload and then the right row
	vector<LogicalType> buffer_types;
	unique_ptr<ColumnDataCollection> buffer;
	//! The right rows that matched, for RIGHT and FULL joins
	vector<bool> right_matched;
	//! Guards the buffer and right_matched while threads combine
	mutex lock;
};

//! Joins left chunks against an active probe table
class AsOfProbeLocalState {
public:
	AsOfProbeLocalState(ClientContext &client, AsOfProbeTable &table);

public:
	void Sink(DataChunk &chunk);
	void Combine();

private:
	AsOfProbeTable &table;
	ExpressionExecutor executor;
	DataChunk keys;
	AsOfProbeKeys encoded;
	unsafe_vector<idx_t> matches;
	SelectionVector sel;
	DataChunk out;
	unique_ptr<ColumnDataCollection> buffer;
	ColumnDataAppendState append_state;
	vector<bool> right_matched;
};

class AsOfProbeGlobalSourceState : public GlobalSourceState {
	friend class AsOfProbeLocalSourceState;

public:
	explicit AsOfProbeGlobalSourceState(AsOfProbeTable &table);

public:
	idx_t MaxThreads() override;
	ProgressData GetProgress() const;

private:
	AsOfProbeTable &table;
	ColumnDataParallelScanState scan_state;
	atomic<idx_t> scanned_chunks;
	//! The next right row to check for a missing match
	atomic<idx_t> next_right;
};

class AsOfProbeLocalSourceState : public LocalSourceState {
public:
	explicit AsOfProbeLocalSourceState(AsOfProbeGlobalSourceState &gsource);

public:
	//! Emit the joined rows, then the right rows without a match
	SourceResultType GetData(AsOfProbeGlobalSourceState &gsource, DataChunk &chunk);

private:
	ColumnDataLocalScanState local_scan;
	DataChunk scan_chunk;
	bool joined_done = false;
};

} // namespace duckdb
