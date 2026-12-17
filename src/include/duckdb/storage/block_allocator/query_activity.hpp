//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/storage/block_allocator/query_activity.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

namespace duckdb {

class BlockAllocator;

class BlockAllocatorQueryActivity {
public:
	explicit BlockAllocatorQueryActivity(BlockAllocator &allocator);
	~BlockAllocatorQueryActivity();
	BlockAllocatorQueryActivity(const BlockAllocatorQueryActivity &) = delete;
	BlockAllocatorQueryActivity &operator=(const BlockAllocatorQueryActivity &) = delete;

private:
	BlockAllocator &allocator;
};

} // namespace duckdb
