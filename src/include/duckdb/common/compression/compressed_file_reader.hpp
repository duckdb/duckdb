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
#include "duckdb/common/deque.hpp"
#include "duckdb/common/enums/file_compression_type.hpp"
#include "duckdb/common/error_data.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/common/optional_idx.hpp"
#include "duckdb/common/serializer/async_memory_governor.hpp"
#include "duckdb/common/unordered_map.hpp"
#include "duckdb/function/file_compression_function.hpp"
#include "duckdb/parallel/interrupt.hpp"
#include "duckdb/storage/buffer/buffer_handle.hpp"

namespace duckdb {
class AsyncTask;
class Context;
class ClientContext;
struct FileHandle;
class BlockHandle;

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
//! TryDecode itself for data that was not read yet - so progress never depends on the I/O tasks. The chunks are
//! buffers the buffer manager can destroy to free memory: a chunk that is needed again is then read again.
//! A decode that has to wait for other threads (for its turn, for parts of the block other threads decode, or for
//! their reads) parks the calling task, which is woken once they made progress.
class CompressedFileReader : public enable_shared_from_this<CompressedFileReader> {
	friend class CompressedFileReadTask;

public:
	//! Read a file compressed with the codec of the given name, by running its functions in the compression schema
	DUCKDB_API CompressedFileReader(ClientContext &context, unique_ptr<FileHandle> file_handle, const string &codec,
	                                idx_t block_size);
	DUCKDB_API ~CompressedFileReader();

public:
	DUCKDB_API idx_t BlockSize() const;
	//! The memory a reader with the block size holds while open, besides the compressed data it reads ahead: a
	//! decoded block and the state of its decoders
	DUCKDB_API static idx_t OpenFileMemory(idx_t block_size);
	DUCKDB_API const string &GetPath() const;
	DUCKDB_API const FileCompressionType &GetCompressionType() const;
	//! The size of the compressed file
	DUCKDB_API idx_t CompressedSize() const;
	DUCKDB_API bool OnDiskFile() const;

	//! What is known about a block without reading or decoding anything
	DUCKDB_API CompressedBlockExtent GetBlockExtent(idx_t block_idx);
	//! Whether the block is known to be decoded on its own, from frames that store their sizes, rather than by
	//! continuing the decoder of the block before it
	DUCKDB_API bool DecodesIndependently(idx_t block_idx);
	//! Tasks that read the compressed data the block is decoded from, to run on the async I/O pool. Returns no tasks
	//! if that data was read already
	DUCKDB_API vector<unique_ptr<AsyncTask>> ScheduleIO(idx_t block_idx);
	//! Decode a block into buffer, which holds BlockSize() bytes, and set size to the size of the block (0 if the file
	//! ends before it). Reads the compressed data that was not read yet. Several threads can decode a block at once,
	//! with the same buffer: they share the work where the format allows it. Every block is decoded once (until
	//! Reset), later calls return its size.
	//! If the decode has to wait for other threads, it parks the caller through interrupt_state and returns false;
	//! the caller calls it again once it is woken. Without an interrupt state it waits instead
	DUCKDB_API bool TryDecode(idx_t block_idx, data_ptr_t buffer, optional_ptr<const InterruptState> interrupt_state,
	                          idx_t &size);
	//! Fail the reader: every decode, including those that wait for other threads, throws the error. A caller that
	//! claimed blocks it will not decode calls this, as decodes in order would wait for them forever
	DUCKDB_API void Fail(ErrorData error);
	//! The compressed bytes the decoded blocks were decoded from
	DUCKDB_API idx_t GetProgress() const;
	//! Allow the blocks to be decoded again, e.g. to scan the file again
	DUCKDB_API void Reset();

private:
	struct CompressedChunk {
		idx_t offset = 0;
		idx_t size = 0;
		bool ready = false;
		//! The compressed bytes, which the buffer manager can destroy while they are not pinned
		shared_ptr<BlockHandle> block;
		//! Serializes reading the bytes again once they were destroyed
		mutex load_lock;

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
	//! How far the decode of the block that is decoded in order got, when it waits for reads in the middle of it
	struct InOrderBlockProgress {
		bool started = false;
		//! The decompressed bytes before the block that are still to be skipped
		idx_t skip = 0;
		//! The bytes of the block that were produced
		idx_t produced = 0;
	};
	//! What a step of decoding a block needs next
	enum class DecodeStep : uint8_t { RETRY, WAIT };
	//! Holds the lock of the reader. The callers woken while it is held are called back once it is released: a woken
	//! task can still be on its way to being descheduled, and may need the lock to get there
	class ReaderGuard {
	public:
		explicit ReaderGuard(CompressedFileReader &reader);
		~ReaderGuard();
		void lock();
		void unlock();
		bool owns_lock() const;

	private:
		CompressedFileReader &reader;
		unique_lock<mutex> guard;
	};

private:
	BlockKind ClassifyBlock(idx_t block_idx) const;
	//! Wait until other threads made progress, with the lock held: parks the caller and returns true if it has an
	//! interrupt state, blocks otherwise
	bool Wait(ReaderGuard &guard, optional_ptr<const InterruptState> interrupt_state);
	//! Wake the callers that wait for progress, with the lock held - they are called back once it is released. Every
	//! wake-up goes through here: a waiter that registers under the lock then cannot miss one
	void WakeWaiters();
	//! Store the first error and wake every waiter, with the lock held
	void SetError(ErrorData new_error);
	optional_idx DecodedSize(idx_t block_idx) const;
	//! Read the next chunk with the lock held - it is released during the read. Returns false if no read was
	//! possible (the file was read up to the read-ahead limit, or a read is in flight that has to finish first)
	bool ReadNextChunk(ReaderGuard &guard, bool ignore_read_ahead_limit);
	//! Read until the compressed data up to end was read, with the lock held. Returns false if that needs reads of
	//! other threads to finish
	bool ReadUntil(ReaderGuard &guard, idx_t end);
	//! Read for the I/O task of a block, which stops at the read-ahead limit rather than waiting
	void ReadForBlock(idx_t block_idx);
	//! Feed the chunks that became ready to the frame scanner, without the lock while scanning
	void ScanChunks(ReaderGuard &guard);
	void AddFrames(const vector<FileCompressionFrame> &frames);
	//! The rest of the stream, from the given frame on, is decoded in order
	void StartInOrderDecoding(idx_t compressed_start, idx_t decompressed_start);
	//! The compressed range a block that is decoded on its own is decoded from
	void IndependentInput(idx_t block_idx, idx_t &compressed_start, idx_t &compressed_end,
	                      idx_t &decompressed_start) const;
	//! The decompressed offset at which a frame ends
	idx_t FrameEnd(vector<FrameEntry>::const_iterator frame, idx_t known_end) const;
	//! The compressed offset from which the compressed data is still needed
	idx_t NeededOffset() const;
	void ReleaseChunks();
	//! Release the decoders once every block of the file was decoded, with the lock held
	void ReleaseIfDone();
	vector<shared_ptr<CompressedChunk>> GetChunks(idx_t start, idx_t end) const;
	//! Read the bytes of a chunk from the file into a new buffer, which is returned pinned
	BufferHandle LoadChunk(CompressedChunk &chunk);
	//! Pin the bytes of a ready chunk while they are read, reading them again if they were destroyed. Called without
	//! the lock
	BufferHandle PinChunk(CompressedChunk &chunk);
	void ThrowIfError() const;

	DecodeStep DecodeIndependent(ReaderGuard &guard, idx_t block_idx, data_ptr_t buffer);
	//! Decode the pieces of the block no thread took yet, with the lock held - it is released while decoding
	void DecodePieces(ReaderGuard &guard, IndependentDecode &decode);
	void DecodePiece(const IndependentDecode &decode, const FramePiece &piece, FileDecompressionExecutor &decoder);
	//! Decode the part of a frame the block holds, returns false if the block ends inside the frame. A frame that ends
	//! in the block must decompress to the size it states, which places the frames after it
	bool DecodeFrame(const IndependentDecode &decode, const FramePiece &piece, const FrameEntry &frame, idx_t frame_end,
	                 FileDecompressionExecutor &decoder);
	//! A decoder for a piece, reusing one whose stream was completed (with the lock held)
	unique_ptr<FileDecompressionExecutor> GetPieceDecoder();
	DecodeStep DecodeInOrder(ReaderGuard &guard, idx_t block_idx, data_ptr_t buffer);
	void FinishBlock(idx_t block_idx, idx_t compressed_end, idx_t size);

private:
	ClientContext &context;
	unique_ptr<FileHandle> file_handle;
	FileCompressionType compression_type;
	//! The streaming decompress function of the codec, and its frames function (if any)
	shared_ptr<const ScalarFunction> decompress_function;
	shared_ptr<const ScalarFunction> frames_function;
	const idx_t block_size;
	const idx_t file_size;
	const idx_t chunk_size;
	const idx_t max_read_ahead;
	//! Bounds the compressed data that is read ahead of what the blocks being decoded need by the memory limit: the
	//! buffer manager could destroy it, but data read ahead only to be destroyed would be read twice
	ManagedAsyncMemoryGovernor memory_governor;

	mutable mutex lock;
	//! The callers waiting for other threads, woken when a read, a scan, a piece or a block finished, or on an error
	StateWithBlockableTasks waiters;
	//! The woken callers, called back when the lock is released. Guarded by lock
	vector<InterruptState> woken;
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
	//! Where decoding the next block in order got: a decode that waits for reads in the middle of a block is continued
	//! by the next call
	InOrderBlockProgress in_order_block;
	//! The decompressed size of the file, once decoding in order reached its end
	optional_idx in_order_decompressed_size;

	//! The blocks decoded on their own that are being decoded, which other threads can help decode
	unordered_map<idx_t, shared_ptr<IndependentDecode>> active_decodes;
	//! Decoders of pieces that completed their stream, to decode other pieces with
	vector<unique_ptr<FileDecompressionExecutor>> piece_decoders;
	//! The sizes of the blocks that were decoded, to release the compressed data no block needs anymore
	vector<optional_idx> decoded_sizes;
	idx_t first_undecoded_block = 0;
	atomic<idx_t> progress {0};
};

} // namespace duckdb
