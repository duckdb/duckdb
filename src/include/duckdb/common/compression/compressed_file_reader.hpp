//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/compression/compressed_file_reader.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/atomic.hpp"
#include "duckdb/common/common.hpp"
#include "duckdb/common/condition_variable.hpp"
#include "duckdb/common/deque.hpp"
#include "duckdb/common/enums/file_compression_type.hpp"
#include "duckdb/common/error_data.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/common/optional_idx.hpp"
#include "duckdb/common/serializer/async_memory_governor.hpp"
#include "duckdb/common/unordered_map.hpp"
#include "duckdb/function/file_compression_function.hpp"

namespace duckdb {
class AsyncTask;
class Context;
class ClientContext;
class Allocator;
struct FileHandle;

//! What is known about a block of a compressed file without decoding it
struct CompressedBlockExtent {
	//! False once the file is known to end before the block
	bool exists = true;
	//! The decompressed size of the block: every block but the last is full, a block whose size is not known yet is
	//! assumed full
	idx_t size = 0;
	bool is_last = false;
};

//! Reads a compressed file as blocks of decompressed data: block k holds the decompressed bytes
//! [k * block_size, (k + 1) * block_size). Readers claim blocks and decode them on their own threads.
//! A block is decoded on its own when the frames before it store their decompressed sizes (BGZF members, zstd frames
//! with a content size), so the blocks of such files are decoded in parallel. The other blocks are decoded in order,
//! each continuing the decoder of the block before it.
//! The compressed data is read in chunks by I/O tasks the reader schedules on the async I/O pool (ScheduleIO), and by
//! Decode itself for data that was not read yet - so progress never depends on the I/O tasks.
class CompressedFileReader : public enable_shared_from_this<CompressedFileReader> {
	friend class CompressedFileReadTask;

public:
	//! Read a file compressed with the codec of the given name, by running its functions in the compression schema
	DUCKDB_API CompressedFileReader(ClientContext &context, unique_ptr<FileHandle> file_handle, const string &codec,
	                                idx_t block_size);
	DUCKDB_API ~CompressedFileReader();

public:
	DUCKDB_API idx_t BlockSize() const;
	DUCKDB_API const string &GetPath() const;
	DUCKDB_API const FileCompressionType &GetCompressionType() const;
	//! The size of the compressed file
	DUCKDB_API idx_t CompressedSize() const;
	DUCKDB_API bool OnDiskFile() const;

	//! What is known about a block without reading or decoding anything
	DUCKDB_API CompressedBlockExtent GetBlockExtent(idx_t block_idx);
	//! Tasks that read the compressed data the block is decoded from, to run on the async I/O pool. Returns no tasks
	//! if that data was read already
	DUCKDB_API vector<unique_ptr<AsyncTask>> ScheduleIO(idx_t block_idx);
	//! Decode a block into buffer, which holds BlockSize() bytes. Returns the size of the block, 0 if the file ends
	//! before it. Reads the compressed data that was not read yet. Every block is decoded once (until Reset)
	DUCKDB_API idx_t Decode(idx_t block_idx, data_ptr_t buffer);
	//! Help another thread decode a block: decodes parts of the block if it is decoded on its own and parts are
	//! left. Returns before the block is decoded, the thread that called Decode returns once it is
	DUCKDB_API void HelpDecode(idx_t block_idx);
	//! The compressed bytes the decoded blocks were decoded from
	DUCKDB_API idx_t GetProgress() const;
	//! Allow the blocks to be decoded again, e.g. to scan the file again
	DUCKDB_API void Reset();

private:
	struct CompressedChunk {
		idx_t offset = 0;
		idx_t size = 0;
		bool ready = false;
		AllocatedData data;

		idx_t End() const {
			return offset + size;
		}
	};
	struct FrameEntry {
		idx_t compressed_start;
		idx_t compressed_end;
		idx_t decompressed_start;
	};
	struct FramePiece;
	struct IndependentDecode;
	//! How a block is decoded
	enum class BlockKind : uint8_t { UNKNOWN, PAST_END, INDEPENDENT, IN_ORDER };

private:
	BlockKind ClassifyBlock(idx_t block_idx) const;
	//! Read (or wait for reads) until the block can be classified, with the lock held
	BlockKind ClassifyBlockWithReads(unique_lock<mutex> &guard, idx_t block_idx);
	//! Read the next chunk with the lock held - it is released during the read. Returns false if no read was
	//! possible (the file was read up to the read-ahead limit, or a read is in flight that has to finish first)
	bool ReadNextChunk(unique_lock<mutex> &guard, bool ignore_read_ahead_limit);
	//! Read (or wait for reads) until the compressed data up to end was read, with the lock held
	void ReadUntil(unique_lock<mutex> &guard, idx_t end);
	//! Read for the I/O task of a block, which stops at the read-ahead limit rather than waiting
	void ReadForBlock(idx_t block_idx);
	//! Feed the chunks that became ready to the frame scanner, without the lock while scanning
	void ScanChunks(unique_lock<mutex> &guard);
	void AddFrames(const vector<FileCompressionFrame> &frames);
	//! The rest of the stream, from the given frame on, is decoded in order
	void StartInOrderDecoding(idx_t compressed_start, idx_t decompressed_start);
	//! The compressed range a block that is decoded on its own is decoded from
	void IndependentInput(idx_t block_idx, idx_t &compressed_start, idx_t &compressed_end,
	                      idx_t &decompressed_start) const;
	//! The compressed offset from which the compressed data is still needed
	idx_t NeededOffset() const;
	void ReleaseChunks();
	vector<shared_ptr<CompressedChunk>> GetChunks(idx_t start, idx_t end) const;
	void ThrowIfError() const;

	idx_t DecodeIndependent(unique_lock<mutex> &guard, idx_t block_idx, data_ptr_t buffer);
	//! Decode the pieces of the block no thread took yet, with the lock held - it is released while decoding
	void DecodePieces(unique_lock<mutex> &guard, IndependentDecode &decode);
	void DecodePiece(const IndependentDecode &decode, const FramePiece &piece, FileDecompressionExecutor &decoder);
	//! A decoder for a piece, reusing one whose stream was completed (with the lock held)
	unique_ptr<FileDecompressionExecutor> GetPieceDecoder();
	idx_t DecodeInOrder(unique_lock<mutex> &guard, idx_t block_idx, data_ptr_t buffer);
	void FinishBlock(idx_t block_idx, idx_t compressed_end);

private:
	ClientContext &context;
	unique_ptr<FileHandle> file_handle;
	FileCompressionType compression_type;
	//! The streaming decompress function of the codec, and its frames function (if any)
	shared_ptr<const ScalarFunction> decompress_function;
	shared_ptr<const ScalarFunction> frames_function;
	Allocator &allocator;
	const idx_t block_size;
	const idx_t file_size;
	const idx_t chunk_size;
	const idx_t max_read_ahead;
	//! Bounds the compressed data that is read ahead of what the blocks being decoded need by the memory limit
	ManagedAsyncMemoryGovernor memory_governor;

	mutable mutex lock;
	//! Signalled when a read finished, a block was decoded, or an error occurred
	condition_variable cv;
	bool has_error = false;
	ErrorData error;

	//! Compressed chunks in file order, released from the front once no block needs them anymore
	deque<shared_ptr<CompressedChunk>> chunks;
	idx_t next_read_offset = 0;
	idx_t reads_in_flight = 0;

	unique_ptr<FileFrameScanExecutor> scanner;
	//! Whether a thread is running the scanner
	bool scanning = false;
	//! The compressed offset up to which the chunks were scanned
	idx_t scanned_end = 0;
	//! Frames whose decompressed offsets are known, in file order
	vector<FrameEntry> frames;
	//! Where the next frame starts, compressed and decompressed
	idx_t next_frame_compressed_start = 0;
	idx_t next_frame_decompressed_start = 0;
	//! The decompressed size of the file, known once all of it was scanned and every frame stored its size
	optional_idx index_decompressed_size;

	//! Where decoding in order starts, if the offsets of the frames from there on are not known
	optional_idx in_order_compressed_start;
	optional_idx in_order_decompressed_start;
	//! The decoder of the blocks that are decoded in order, the next block it decodes, and the compressed offset it
	//! reached
	unique_ptr<FileDecompressionExecutor> in_order_decoder;
	idx_t in_order_next_block = 0;
	idx_t in_order_compressed_position = 0;
	//! Whether a thread is decoding the next block in order
	bool in_order_busy = false;
	//! The decompressed size of the file, once decoding in order reached its end
	optional_idx in_order_decompressed_size;

	//! The blocks decoded on their own that are being decoded, which other threads can help decode
	unordered_map<idx_t, shared_ptr<IndependentDecode>> active_decodes;
	//! Decoders of pieces that completed their stream, to decode other pieces with
	vector<unique_ptr<FileDecompressionExecutor>> piece_decoders;
	//! The blocks that were decoded, to release the compressed data no block needs anymore
	vector<bool> decoded_blocks;
	idx_t first_undecoded_block = 0;
	atomic<idx_t> progress {0};
};

} // namespace duckdb
