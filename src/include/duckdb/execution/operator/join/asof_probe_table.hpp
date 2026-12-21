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
#include "duckdb/main/client_context_state.hpp"
#include "duckdb/storage/temporary_memory_manager.hpp"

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
	//! The memory the probe takes to keep the encoded keys and values
	idx_t KeptSize() const;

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

//! The memory the ASOF probes of a query hold together, at most the share every operator is guaranteed
class AsOfProbeMemory : public ClientContextState {
public:
	static shared_ptr<AsOfProbeMemory> Get(ClientContext &client);

	//! Change what one probe holds from held to size, unless the probes would then hold more than the share
	bool Resize(ClientContext &client, idx_t &held, idx_t size);

private:
	mutex lock;
	idx_t total = 0;
	unique_ptr<TemporaryMemoryState> state;
};

//! Encodes the right chunks one thread sinks, while the probe keeps them
class AsOfProbeRightState {
public:
	AsOfProbeRightState(ClientContext &client, AsOfProbeTable &table);
	~AsOfProbeRightState();

public:
	ClientContext &client;
	ExpressionExecutor executor;
	DataChunk keys;
	AsOfProbeKeys encoded;
	//! The memory this thread holds for its largest chunk of keys, from the query's probes' share
	shared_ptr<AsOfProbeMemory> memory;
	idx_t encoding = 0;
};

//! A right side small enough to keep whole, so each left row looks up its match instead of being sorted
class AsOfProbeTable {
	friend struct AsOfProbeKeys;
	friend class AsOfProbeRightState;
	friend class AsOfProbeLocalState;
	friend class AsOfProbeGlobalSourceState;
	friend class AsOfProbeLocalSourceState;

public:
	AsOfProbeTable(ClientContext &client, const PhysicalAsOfJoin &op, idx_t threshold);
	~AsOfProbeTable();

public:
	//! Can this join probe a small right side?
	static bool CanProbe(const PhysicalAsOfJoin &op);

	//! Keep a right chunk while the right side is small enough. If it is not, return false and give the rows kept so
	//! far, without this chunk, back in released, or leave released empty if they were given back already.
	bool SinkRight(AsOfProbeRightState &state, DataChunk &chunk, unique_ptr<ColumnDataCollection> &released);
	//! Return the probe's memory, once the rows it gave back are in the sort
	void ReleaseMemory();
	//! Did the probe keep the whole right side?
	bool CanBuild() const {
		return right_capture != nullptr;
	}
	//! Index the right rows, so the left side probes them
	void Build();
	//! Is the left side probing this table?
	bool IsActive() const {
		return active;
	}
	//! Free the joined rows and the table, once the source has emitted them
	void Release();
	//! The memory a copy of the chunk takes, with strings and nested values counted wherever they are stored
	static idx_t CopySize(DataChunk &chunk);

private:
	//! Find the right row of each left row, or null_row
	void Probe(const AsOfProbeKeys &keys, unsafe_vector<idx_t> &matches) const;
	template <bool FIXED_VALUE>
	void ProbeValues(const AsOfProbeKeys &keys, unsafe_vector<idx_t> &matches) const;
	//! Are row_count rows more than the probe keeps, whatever their size?
	bool ExceedsRows(idx_t row_count) const;
	//! Can the probe keep and build row_count rows, reserving chunk_bytes more than the rows kept so far?
	bool CanKeep(idx_t row_count, idx_t chunk_bytes);
	//! Stop keeping right chunks, and give the rows kept so far back in released, because of too many rows or
	//! too much memory
	void GiveUp(unique_ptr<ColumnDataCollection> &released, const char *reason);
	//! The memory the built table holds
	idx_t BuiltSize();
	//! The memory Build takes to index row_count rows
	idx_t IndexSize(idx_t row_count) const;
	//! The number of slots for keyed_rows rows
	static idx_t SlotCapacity(idx_t keyed_rows);
	idx_t FindSlot(const unsafe_vector<uint64_t> &fixed, const unsafe_vector<string_t> &bytes, idx_t row) const;
	idx_t FindGroup(const unsafe_vector<uint64_t> &fixed, const unsafe_vector<string_t> &bytes, idx_t row) const;
	idx_t AddGroup(idx_t key);

private:
	ClientContext &client;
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

	//! The right rows while they are few enough, and the encoded keys and values of those that can match
	atomic<bool> capturing;
	mutex capture_lock;
	//! The memory the query's probes hold, and this probe's part of it
	shared_ptr<AsOfProbeMemory> memory;
	idx_t reserved = 0;
	atomic<idx_t> right_count;
	unique_ptr<ColumnDataCollection> right_capture;
	unsafe_vector<uint64_t> right_fixed_keys;
	unsafe_vector<string_t> right_byte_keys;
	unsafe_vector<uint64_t> right_fixed_values;
	unsafe_vector<string_t> right_byte_values;
	unsafe_vector<uint32_t> right_key_rows;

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
	//! Buffer the rows of chunk that rows selects, with their right rows
	void Append(DataChunk &chunk, const SelectionVector &rows, idx_t count, ColumnDataCollection &target,
	            ColumnDataAppendState &state);

private:
	AsOfProbeTable &table;
	ExpressionExecutor executor;
	DataChunk keys;
	AsOfProbeKeys encoded;
	unsafe_vector<idx_t> matches;
	SelectionVector sel;
	SelectionVector unmatched_sel;
	DataChunk out;
	unique_ptr<ColumnDataCollection> buffer;
	ColumnDataAppendState append_state;
	//! The left rows that match no right row, kept apart so their chunks emit NULL right columns at once
	unique_ptr<ColumnDataCollection> unmatched;
	ColumnDataAppendState unmatched_append_state;
	vector<bool> right_matched;
};

class AsOfProbeGlobalSourceState : public GlobalSourceState {
	friend class AsOfProbeLocalSourceState;

public:
	explicit AsOfProbeGlobalSourceState(AsOfProbeTable &table);

public:
	idx_t MaxThreads() override;
	ProgressData GetProgress() const;

	//! A source thread starts
	void StartScan();
	//! A source thread has emitted all it could, so the table is freed once no other thread is still emitting
	void FinishScan();

private:
	AsOfProbeTable &table;
	const idx_t chunk_count;
	const idx_t right_count;
	ColumnDataParallelScanState scan_state;
	atomic<idx_t> scanned_chunks;
	//! The next right row to check for a missing match
	atomic<idx_t> next_right;
	mutex lock;
	idx_t active_scans = 0;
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
	bool finished = false;
};

} // namespace duckdb
