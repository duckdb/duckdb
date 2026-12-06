//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/storage/metadata/metadata_writer.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/storage/metadata/metadata_manager.hpp"
#include "duckdb/common/serializer/write_stream.hpp"

namespace duckdb {

class MetadataWriter : public WriteStream {
public:
	explicit MetadataWriter(MetadataManager &manager, optional_ptr<vector<MetaBlockPointer>> written_pointers = nullptr,
	                        MetadataPool pool = MetadataPool::DEFAULT, bool own_blocks = false);
	MetadataWriter(const MetadataWriter &) = delete;
	MetadataWriter &operator=(const MetadataWriter &) = delete;
	~MetadataWriter() override;

public:
	void WriteData(const_data_ptr_t buffer, idx_t write_size) override;
	void Flush();

	BlockPointer GetBlockPointer();
	MetaBlockPointer GetMetaBlockPointer();
	MetadataManager &GetManager() {
		return manager;
	}
	void SetWrittenPointers(optional_ptr<vector<MetaBlockPointer>> written_pointers);
	//! Releases the pin on the current block until the next write
	void Unpin();
	//! Sets the pool that sub-blocks allocated from now on come from
	void SetPool(MetadataPool pool_p) {
		pool = pool_p;
	}
	//! Sets whether sub-blocks allocated from now on come from whole blocks the writer owns
	void SetOwnBlocks(bool own_blocks);
	//! Ends the current sub-block, so that what is written next starts in a new one
	void EndChain();
	//! The number of bytes written so far
	idx_t GetTotalWritten() const {
		return total_written;
	}

protected:
	virtual MetadataHandle NextHandle();

private:
	data_ptr_t BasePtr();
	data_ptr_t Ptr();

	void NextBlock();
	void ReleaseOwnedBlock();

private:
	MetadataManager &manager;
	MetadataHandle block;
	MetadataPointer current_pointer;
	optional_ptr<vector<MetaBlockPointer>> written_pointers;
	idx_t capacity;
	idx_t offset;
	//! The pool new sub-blocks come from
	MetadataPool pool;
	//! Whether the writer fills whole blocks by itself, so that what it writes is contiguous
	bool own_blocks;
	//! The block the writer fills by itself
	block_id_t owned_block;
	idx_t total_written;
};

} // namespace duckdb
