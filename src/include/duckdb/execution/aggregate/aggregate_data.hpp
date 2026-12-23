//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/execution/aggregate/aggregate_data.hpp
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/storage/arena_allocator.hpp"
#include "duckdb/common/types/row/tuple_data_collection.hpp"

namespace duckdb {

class ErrorData;

//! Owns native aggregate states, their tuple storage and referenced arenas.
class AggregateData {
public:
	using Allocators = vector<shared_ptr<ArenaAllocator>>;

public:
	explicit AggregateData(shared_ptr<Allocators> allocators);
	AggregateData(const AggregateData &) = delete;
	~AggregateData();

public:
	AggregateData &operator=(const AggregateData &) = delete;

	//! Access the owned rows and their referenced arenas.
	TupleDataCollection &Rows();
	const TupleDataCollection &Rows() const;
	const Allocators &GetAllocators() const;

	//! Attach prepared storage without allocating.
	void TakeRows(unique_ptr<TupleDataCollection> rows);
	//! Release storage after ownership of all its states has transferred.
	void ReleaseRows();
	//! Split the rows into children. Destructor-bearing states stay owned here until the split commits.
	vector<unique_ptr<AggregateData>> Repartition(ClientContext &context, idx_t radix_bits, idx_t partition_index,
	                                              idx_t new_radix_bits);

	//! Retire the chunk whose states were just consumed.
	void RetireChunk();
	//! Destroy remaining states and release storage, leaving this owner empty even on failure.
	void Clear();
	static void Clear(vector<unique_ptr<AggregateData>> &data, ErrorData &error);

private:
	//! Arena lifetimes shared by the rows and their repartitioned children.
	shared_ptr<Allocators> allocators;

	//! Row storage and the prefix whose aggregate states have already been consumed.
	unique_ptr<TupleDataCollection> rows;
	idx_t retired_chunks = 0;
};

//! A native contribution at its actual physical width and partition index.
struct AggregateDataPartition {
	idx_t radix_bits;
	idx_t partition_index;
	unique_ptr<AggregateData> data;
};

} // namespace duckdb
