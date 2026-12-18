//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/execution/aggregate_hashtable.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/execution/aggregate/aggregate_data.hpp"
#include "duckdb/common/reference_map.hpp"
#include "duckdb/common/row_operations/row_matcher.hpp"
#include "duckdb/common/types/row/partitioned_tuple_data.hpp"
#include "duckdb/execution/base_aggregate_hashtable.hpp"
#include "duckdb/execution/aggregate/aggregate_ht_adaptivity_state.hpp"
#include "duckdb/execution/ht_entry.hpp"
#include "duckdb/storage/arena_allocator.hpp"
#include "duckdb/common/row_operations/row_operations.hpp"
#include "duckdb/common/clustered_aggregate.hpp"
#include "duckdb/common/atomic.hpp"
#include "duckdb/execution/expression_executor.hpp"

namespace duckdb {

class BlockHandle;
class GroupedAggregateHashTable;

struct AggregateHTCombineState;

//! Position for scanning materialized aggregate groups.
struct AggregateHTScanState {
public:
	AggregateHTScanState() {
	}

public:
	//! Current partition and scan position.
	idx_t partition_idx = 0;
	TupleDataScanState scan_states;
};

//! Probe buffers shared by mutable appends and read-only lookups.
struct AggregateHTProbeState {
public:
	AggregateHTProbeState();

public:
	//! Hashes, candidate rows and group comparisons.
	Vector hashes;
	Vector ht_offsets;
	Vector hash_salts;
	Vector addresses;
	SelectionVector group_compare_vector;
	SelectionVector no_match_vector;
	DataChunk group_chunk;

	//! Executes the hash table's hash expression over the groups
	unique_ptr<ExpressionExecutor> hash_executor;

	//! Table whose layout and hash expression initialized these buffers.
	optional_ptr<const GroupedAggregateHashTable> owner;
	bool initialized = false;
};

//! Task-local state for read-only group lookups.
struct AggregateHTLookupState : public AggregateHTProbeState {
public:
	AggregateHTLookupState();

public:
	//! Missing groups and buffers for matching and gathering existing rows.
	SelectionVector missing_vector;
	TupleDataChunkState chunk_state;
	RowMatcher row_matcher;
	vector<TupleDataGatherFunction> gather_functions;
};

//! A linear probing hash table for grouped aggregate states.
class GroupedAggregateHashTable : public BaseAggregateHashTable {
public:
	using before_update_callback_t =
	    std::function<void(const Vector &group_addresses, const SelectionVector &new_groups, idx_t new_group_count)>;

public:
	GroupedAggregateHashTable(ClientContext &context, Allocator &allocator, vector<LogicalType> group_types,
	                          vector<LogicalType> payload_types, const vector<BoundAggregateExpression *> &aggregates,
	                          idx_t initial_capacity = InitialCapacity(), idx_t radix_bits = 0,
	                          TupleDataValidityType group_validity = TupleDataValidityType::CAN_HAVE_NULL_VALUES);
	GroupedAggregateHashTable(ClientContext &context, Allocator &allocator, vector<LogicalType> group_types,
	                          vector<LogicalType> payload_types, vector<AggregateObject> aggregates,
	                          idx_t initial_capacity = InitialCapacity(), idx_t radix_bits = 0,
	                          TupleDataValidityType group_validity = TupleDataValidityType::CAN_HAVE_NULL_VALUES,
	                          idx_t trailing_region_width = 0);
	GroupedAggregateHashTable(ClientContext &context, Allocator &allocator, vector<LogicalType> group_types,
	                          TupleDataValidityType group_validity = TupleDataValidityType::CAN_HAVE_NULL_VALUES);
	~GroupedAggregateHashTable() override;

private:
	//! Disabled the copy constructor
	GroupedAggregateHashTable(const GroupedAggregateHashTable &) = delete;

public:
	//! Native aggregate row layout.
	shared_ptr<TupleDataLayout> GetLayoutPtr();
	const TupleDataLayout &GetLayout() const;

	//! Group count and pointer table capacity.
	idx_t Count() const;
	static idx_t InitialCapacity();
	static idx_t GetCapacityForCount(idx_t count);
	idx_t Capacity() const;
	idx_t ResizeThreshold() const;
	static idx_t ResizeThreshold(idx_t capacity);
	//! Whether adding "count" new groups doubles the pointer table
	bool ResizeRequired(idx_t count) const;
	//! Capacity of the pointer table after the next resize
	idx_t GetResizeCapacity() const;

	//! Add the given data to the HT, computing the aggregates grouped by the
	//! data in the group chunk. When resize = true, aggregates will not be
	//! computed but instead just assigned.
	idx_t AddChunk(DataChunk &groups, DataChunk &payload, const unsafe_vector<idx_t> &filter);
	idx_t AddChunk(DataChunk &groups, Vector &group_hashes, DataChunk &payload, const unsafe_vector<idx_t> &filter);
	idx_t AddChunk(DataChunk &groups, DataChunk &payload, AggregateType filter);
	//! Adds a chunk and invokes a callback with stable row-start addresses before updating the aggregate states.
	idx_t AddChunk(DataChunk &groups, DataChunk &payload, AggregateType filter,
	               const before_update_callback_t &before_update);
	//! Adds a chunk and returns the stable row-start addresses and input indexes of newly created groups.
	idx_t AddChunkAndGetNewGroups(DataChunk &groups, DataChunk &payload, AggregateType filter,
	                              Vector &new_group_addresses, SelectionVector &new_groups_out);
	optional_idx TryAddCompressedGroups(DataChunk &groups, DataChunk &payload, const unsafe_vector<idx_t> &filter);
	optional_idx TryAddDictionaryGroups(DataChunk &groups, DataChunk &payload, const unsafe_vector<idx_t> &filter);
	optional_idx TryAddConstantGroups(DataChunk &groups, DataChunk &payload, const unsafe_vector<idx_t> &filter);

	//! Fetch the aggregates for specific groups from the HT and place them in the result
	void FetchAggregates(DataChunk &groups, DataChunk &result);

	void InitializeScan(AggregateHTScanState &scan_state);
	//! Scans group columns without reading or finalizing aggregate states.
	bool ScanGroups(AggregateHTScanState &scan_state, DataChunk &distinct_rows);
	bool Scan(AggregateHTScanState &scan_state, DataChunk &distinct_rows, DataChunk &payload_rows);

	//! Finds or creates groups in the hashtable using the specified group keys. The addresses vector will be filled
	//! with pointers to the groups in the hash table, and the new_groups selection vector will point to the newly
	//! created groups. The return value is the amount of newly created groups.
	idx_t FindOrCreateGroups(DataChunk &groups, Vector &group_hashes, Vector &addresses_out,
	                         SelectionVector &new_groups_out);
	idx_t FindOrCreateGroups(DataChunk &groups, Vector &addresses_out, SelectionVector &new_groups_out);
	void FindOrCreateGroups(DataChunk &groups, Vector &addresses_out);
	//! Finds existing groups without changing the hash table. Returns the number of matches and writes input-row
	//! indexes to found_groups_out. Matching row addresses are stored at their input-row indexes in state.addresses.
	idx_t LookupGroups(DataChunk &groups, AggregateHTLookupState &state, SelectionVector &found_groups_out) const;
	//! Keep allocation-free hits in input order. An invalid count means an aggregate lacks an update check.
	optional_idx SelectUpdatableGroups(const AggregateHTLookupState &lookup, SelectionVector &found, idx_t count,
	                                   const unsafe_vector<idx_t> &filter) const;
	//! Apply the selected updates while the table and matches from the preflight are still valid.
	void UpdateExistingGroups(AggregateHTLookupState &lookup, const SelectionVector &found, idx_t count,
	                          DataChunk &payload, const unsafe_vector<idx_t> &filter);
	//! Gathers matched group values from state.addresses in the order specified by found_groups.
	void GatherGroups(AggregateHTLookupState &state, const SelectionVector &found_groups, idx_t found_count,
	                  DataChunk &result) const;
	//! Gathers group values from arbitrary row-start addresses.
	void GatherGroups(AggregateHTLookupState &state, Vector &addresses, const SelectionVector &groups,
	                  idx_t group_count, DataChunk &result) const;

	//! Physical storage and its materialized size.
	const PartitionedTupleData &GetPartitionedData() const;
	//! Retained tuple blocks, allocator metadata, aggregate arena, and pointer table.
	idx_t GetSizeInBytes() const;
	idx_t GetTupleAllocationSize() const;
	idx_t GetMaterializedCount() const;
	idx_t GetMaterializedSize() const;

	//! Transfer the materialized states and their arena lifetimes to owned contributions.
	vector<AggregateDataPartition> AcquireData(optional_idx next_radix_bits = optional_idx());
	//! Retain an arena before importing states that can reference it.
	void RetainAllocator(shared_ptr<ArenaAllocator> allocator);
	shared_ptr<ArenaAllocator> GetAggregateAllocator();
	//! Release the producer arena without invalidating detached states. Requires no materialized rows.
	void ReleaseAggregateAllocator();

	//! Combine states into this table, updating the optional chunk progress counter.
	void Combine(GroupedAggregateHashTable &other);
	void Combine(AggregateData &data, optional_ptr<atomic<idx_t>> combined_chunks = nullptr);
	void Combine(TupleDataCollection &other_data, optional_ptr<atomic<idx_t>> combined_chunks = nullptr);

	//! Start a new lookup cycle or a new execution while reusing allocations where possible.
	void Abandon();
	void ResetForNewIteration(idx_t radix_bits, idx_t combined_group_count = 0);
	//! Resize an empty HT, or grow an HT with no abandoned groups.
	void Resize(idx_t size);
	//! Resets the pointer table of the HT to all 0's.
	void ClearPointerTable();

	//! Partition width for new materialized rows.
	idx_t GetRadixBits() const;

	//! Read-only adaptivity observations; mutations follow the HT's lifecycle.
	const AggregateHTAdaptivityState &GetAdaptivityState() const {
		return adaptivity;
	}
	//! Skip lookups until resuming at an empty pointer table.
	void SkipLookups();
	void ResumeLookups();
	//! Enable a fresh sketch before inserting groups, or disable the current sketch.
	void EnableHLL(bool enable);

private:
	//! Zeroes the layout's trailing region of freshly created rows so owners find defined bytes
	void ZeroTrailingRegion(Vector &row_locations, idx_t count) const;
	//! Hash the groups into hashes, with the executor of the given probe state
	void HashGroups(DataChunk &groups, AggregateHTProbeState &probe_state, Vector &hashes) const;

	//! Destroy the HT
	void Destroy();
	void CombineInternal(TupleDataCollection &data, optional_ptr<AggregateData> owner,
	                     optional_ptr<atomic<idx_t>> combined_chunks);
	void InitializeAggregateAllocator();
	void DestroyAggregateData(PartitionedTupleData &data, PartitionedTupleDataAppendState &append_state);

	//! Initializes the PartitionedTupleData
	void InitializePartitionedData();
	//! Initializes the PartitionedTupleData that only has 1 partition
	void InitializeUnpartitionedData();
	//! Apply bitmask to get the entry in the HT
	inline idx_t ApplyBitMask(hash_t hash) const;
	//! Reinserts tuples (triggered by Resize)
	void ReinsertTuples(PartitionedTupleData &data);

	void UpdateAggregates(DataChunk &payload, const unsafe_vector<idx_t> &filter, idx_t count,
	                      bool ht_offsets_valid = true);
	bool UpdateAggregatesClustered(DataChunk &payload, const unsafe_vector<idx_t> &filter, idx_t count,
	                               bool ht_offsets_valid);

	//! Append new groups and commit ownership of their aggregate states.
	void AppendGroups(PartitionedTupleData &data, PartitionedTupleDataAppendState &append_state,
	                  const SelectionVector &selection, idx_t count, optional_ptr<TupleDataChunkState> source_rows);
	//! Does the actual group matching / creation
	idx_t FindOrCreateGroupsInternal(DataChunk &groups, Vector &group_hashes, Vector &addresses,
	                                 SelectionVector &new_groups,
	                                 optional_ptr<TupleDataChunkState> source_rows = nullptr);
	void InitializeLookupState(AggregateHTLookupState &lookup_state) const;

	//! Verify every entry after rebuilding the pointer table.
	void Verify();
	//! Verify the entries of the rows of a chunk after FindOrCreateGroups
	void VerifyEntries(const Vector &group_hashes, const Vector &addresses, idx_t count);

private:
	struct AggregateDictionaryState {
	public:
		AggregateDictionaryState();

	public:
		//! The current dictionary vector id (if any)
		string dictionary_id;
		DataChunk unique_values;
		Vector hashes;
		Vector new_dictionary_pointers;
		SelectionVector unique_entries;
		unique_ptr<Vector> dictionary_addresses;
		unsafe_unique_array<bool> found_entry;
		idx_t capacity = 0;

		//! Cumulative count of dict slots added to found_entry under the current id; the
		//! unique-entries walk is skipped once it reaches dict_size.
		idx_t resolved_count = 0;

		//! For the clustered-aggregate fast path: track whether every state pointer added to this
		//! dictionary shares the same high (64 - SLOT_GID_BITS) bits. The clustered path stores only
		//! the low SLOT_GID_BITS of each pointer, so if any two pointers differ in their high bits
		//! we cannot reuse the truncated form to disambiguate them and must fall back to scatter.
		//! address_high_bits starts at the sentinel ~0 ("no address seen yet"); a real high-bits
		//! value always has its low SLOT_GID_BITS cleared so ~0 cannot collide with a valid value.
		uint64_t address_high_bits = ~uint64_t(0);
		bool address_high_bits_uniform = true;
	};

	struct TupleSizeCache {
		optional_idx count;
		idx_t size = 0;
	};

	struct AggregateHTAppendState : public AggregateHTProbeState {
	public:
		explicit AggregateHTAppendState(ArenaAllocator &allocator);

	public:
		//! Append buffers for the two physical row collections.
		unique_ptr<PartitionedTupleDataAppendState> partitioned_append_state;
		unique_ptr<PartitionedTupleDataAppendState> unpartitioned_append_state;

		//! Rows owned before an incomplete append to a table with destructors.
		optional_ptr<PartitionedTupleData> incomplete_append;
		vector<idx_t> prior_partition_counts;

		//! Newly created groups and dictionary lookup state.
		SelectionVector new_groups;
		AggregateDictionaryState dict_state;

		//! Aggregate operations using the active arena.
		unique_ptr<RowOperationsState> row_state;
	};

public:
	//! The hash table load factor, when a resize is triggered
	constexpr static double LOAD_FACTOR = 1.5;

private:
	//! Query context and group matching.
	ClientContext &context;
	//! Efficiently matches groups
	RowMatcher row_matcher;
	//! "hash(#0, #1, ...)" over the groups
	unique_ptr<Expression> hash_expression;

	//! If we have this many or more radix bits, we use the unpartitioned data collection too
	static constexpr idx_t UNPARTITIONED_RADIX_BITS_THRESHOLD = 3;

	//! Physical partition width and row collections.
	idx_t radix_bits;
	unique_ptr<PartitionedTupleData> partitioned_data;
	unique_ptr<PartitionedTupleData> unpartitioned_data;

	//! Cache tuple allocations while the materialized groups and their storage stay unchanged.
	mutable TupleSizeCache tuple_size_cache;

	//! Predicates for matching groups (always ExpressionType::COMPARE_EQUAL)
	vector<ExpressionType> predicates;

	//! Group count, pointer table capacity and allocation.
	idx_t count;
	idx_t capacity;
	HugeAllocation hash_map;
	ht_entry_t *entries;

	//! Offset of the hash column in the rows
	idx_t hash_offset;
	//! Bitmask for getting relevant bits from the hashes to determine the position
	hash_t bitmask;

	//! Adaptive lookup and growth policy.
	AggregateHTAdaptivityState adaptivity;

	//! The active arena allocator used by the aggregates for their internal state
	shared_ptr<ArenaAllocator> aggregate_allocator;

	//! Owning arena allocators that this HT has data from
	vector<shared_ptr<ArenaAllocator>> stored_allocators;
	reference_set_t<ArenaAllocator> stored_allocator_set;

	//! Append state
	AggregateHTAppendState state;

	//! Lazily allocated working buffers for combining contributions.
	unique_ptr<AggregateHTCombineState> combine_state;

	//! Clustered aggregate updates.
	ClusteredAggrState clustered_state;
};

} // namespace duckdb
