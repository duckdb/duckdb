#include "duckdb/common/compression/compressed_file_reader.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/context.hpp"
#include "duckdb/parallel/async_result.hpp"
#include "duckdb/storage/buffer_manager.hpp"

#include <algorithm>

namespace duckdb {

//! Compressed bytes per read of a local file
static constexpr idx_t LOCAL_CHUNK_SIZE = 1ULL << 18;
//! Compressed bytes per read of a remote file, so it takes few requests
static constexpr idx_t REMOTE_CHUNK_SIZE = 1ULL << 23;
static constexpr idx_t MAX_READS_IN_FLIGHT = 4;
//! Compressed bytes the I/O tasks read ahead of the first block that was not decoded yet
static constexpr idx_t MIN_READ_AHEAD = 1ULL << 26;
//! The state of a decoder, whose window can be several MiB
static constexpr idx_t DECODER_MEMORY = 1ULL << 22;
//! Decompressed bytes of the frames of a block that one thread decodes at a time
static constexpr idx_t PIECE_SIZE = 1ULL << 20;

//! Reads the compressed data a block is decoded from, on the async I/O pool
class CompressedFileReadTask : public AsyncTask {
public:
	CompressedFileReadTask(weak_ptr<CompressedFileReader> reader_p, idx_t block_idx_p, idx_t io_size_p)
	    : reader(std::move(reader_p)), block_idx(block_idx_p), io_size(io_size_p) {
	}

	void Execute() override {
		// the reader owns the file handle, so it stays alive while the task holds it
		auto target = reader.lock();
		if (target) {
			target->ReadForBlock(block_idx);
		}
	}
	idx_t GetIOSize() const override {
		return io_size;
	}

private:
	weak_ptr<CompressedFileReader> reader;
	idx_t block_idx;
	idx_t io_size;
};

CompressedFileReader::CompressedFileReader(ClientContext &context_p, unique_ptr<FileHandle> file_handle_p,
                                           const string &codec, idx_t block_size_p)
    : context(context_p), file_handle(std::move(file_handle_p)), compression_type(codec),
      decompress_function(FileCompressionFunction::GetStreamDecompress(context_p, codec)),
      frames_function(FileCompressionFunction::GetFrames(context_p, codec)), block_size(block_size_p),
      file_size(file_handle->GetFileSize()),
      chunk_size(FileSystem::IsRemoteFile(file_handle->path) ? REMOTE_CHUNK_SIZE : LOCAL_CHUNK_SIZE),
      max_read_ahead(MaxValue<idx_t>(MIN_READ_AHEAD, 4 * block_size_p)), memory_governor(context) {
	D_ASSERT(block_size > 0);
	if (!decompress_function) {
		throw InvalidInputException("There is no streaming decompress function for compression \"%s\"", codec);
	}
	if (frames_function) {
		scanner = make_uniq<FileFrameScanExecutor>(context, *frames_function);
	}
	if (!scanner || file_size == 0) {
		// a stream without frames to find is decoded in order - so is an empty one, its decoder tells if it is valid
		StartInOrderDecoding(0, 0);
	}
}

CompressedFileReader::~CompressedFileReader() {
}

idx_t CompressedFileReader::OpenFileMemory(idx_t block_size) {
	return block_size + DECODER_MEMORY;
}

idx_t CompressedFileReader::BlockSize() const {
	return block_size;
}

const string &CompressedFileReader::GetPath() const {
	return file_handle->path;
}

const FileCompressionType &CompressedFileReader::GetCompressionType() const {
	return compression_type;
}

idx_t CompressedFileReader::CompressedSize() const {
	return file_size;
}

bool CompressedFileReader::OnDiskFile() const {
	return file_handle->OnDiskFile();
}

idx_t CompressedFileReader::GetProgress() const {
	return progress.load(std::memory_order_relaxed);
}

void CompressedFileReader::ThrowIfError() const {
	if (has_error) {
		error.Throw();
	}
}

CompressedBlockExtent CompressedFileReader::GetBlockExtent(idx_t block_idx) {
	lock_guard<mutex> guard(lock);
	CompressedBlockExtent extent;
	extent.size = block_size;
	auto decompressed_size = index_decompressed_size.IsValid() ? index_decompressed_size : in_order_decompressed_size;
	if (!decompressed_size.IsValid()) {
		return extent;
	}
	auto block_start = block_idx * block_size;
	if (block_start >= decompressed_size.GetIndex()) {
		extent.exists = false;
		return extent;
	}
	extent.size = MinValue<idx_t>(block_size, decompressed_size.GetIndex() - block_start);
	extent.is_last = block_start + block_size >= decompressed_size.GetIndex();
	return extent;
}

CompressedFileReader::BlockKind CompressedFileReader::ClassifyBlock(idx_t block_idx) const {
	const auto block_start = block_idx * block_size;
	if (index_decompressed_size.IsValid()) {
		return block_start < index_decompressed_size.GetIndex() ? BlockKind::INDEPENDENT : BlockKind::PAST_END;
	}
	if (in_order_decompressed_start.IsValid()) {
		if (block_start + block_size <= in_order_decompressed_start.GetIndex()) {
			return BlockKind::INDEPENDENT;
		}
		if (in_order_decompressed_size.IsValid() && block_start >= in_order_decompressed_size.GetIndex()) {
			return BlockKind::PAST_END;
		}
		return BlockKind::IN_ORDER;
	}
	// frames that state no size are decoded with the block they end at, more of them can still be found at the offset
	// the scanned frames end at
	if (block_start + block_size < next_frame_decompressed_start) {
		return BlockKind::INDEPENDENT;
	}
	return BlockKind::UNKNOWN;
}

bool CompressedFileReader::Wait(ReaderGuard &guard, optional_ptr<const InterruptState> interrupt_state) {
	// the waiters are registered, and taken to be woken, with the lock held - so no wake-up is lost
	if (interrupt_state && interrupt_state->CanCallback()) {
		annotated_lock_guard<annotated_mutex> waiters_guard(waiters.lock);
		if (waiters.BlockTask(*interrupt_state)) {
			return true;
		}
	}
	auto signal = make_shared_ptr<InterruptDoneSignalState>();
	{
		annotated_lock_guard<annotated_mutex> waiters_guard(waiters.lock);
		waiters.BlockTask(InterruptState(weak_ptr<InterruptDoneSignalState>(signal)));
	}
	guard.unlock();
	signal->Await();
	guard.lock();
	return false;
}

CompressedFileReader::ReaderGuard::ReaderGuard(CompressedFileReader &reader_p)
    : reader(reader_p), guard(reader_p.lock) {
}

CompressedFileReader::ReaderGuard::~ReaderGuard() {
	if (guard.owns_lock()) {
		unlock();
	}
}

void CompressedFileReader::ReaderGuard::lock() {
	guard.lock();
}

void CompressedFileReader::ReaderGuard::unlock() {
	auto woken = std::move(reader.woken);
	reader.woken.clear();
	guard.unlock();
	for (auto &entry : woken) {
		entry.Callback();
	}
}

bool CompressedFileReader::ReaderGuard::owns_lock() const {
	return guard.owns_lock();
}

void CompressedFileReader::WakeWaiters() {
	annotated_lock_guard<annotated_mutex> waiters_guard(waiters.lock);
	for (auto &entry : waiters.TakeBlockedTasks()) {
		woken.push_back(std::move(entry));
	}
}

void CompressedFileReader::Fail(ErrorData new_error) {
	ReaderGuard guard(*this);
	SetError(std::move(new_error));
}

void CompressedFileReader::SetError(ErrorData new_error) {
	if (!has_error) {
		has_error = true;
		error = std::move(new_error);
	}
	WakeWaiters();
}

optional_idx CompressedFileReader::DecodedSize(idx_t block_idx) const {
	return block_idx < decoded_sizes.size() ? decoded_sizes[block_idx] : optional_idx();
}

bool CompressedFileReader::ReadNextChunk(ReaderGuard &guard, bool ignore_read_ahead_limit) {
	if (next_read_offset >= file_size || reads_in_flight >= MAX_READS_IN_FLIGHT) {
		return false;
	}
	if (!ignore_read_ahead_limit) {
		const auto needed = NeededOffset();
		if (next_read_offset >= needed) {
			const auto ahead = next_read_offset + MinValue<idx_t>(chunk_size, file_size - next_read_offset) - needed;
			memory_governor.UpdateReservation(ahead);
			if (ahead > MinValue<idx_t>(max_read_ahead, memory_governor.BackpressureBudget())) {
				return false;
			}
		}
	}
	auto chunk = make_shared_ptr<CompressedChunk>();
	chunk->offset = next_read_offset;
	chunk->size = MinValue<idx_t>(chunk_size, file_size - next_read_offset);
	next_read_offset += chunk->size;
	chunks.push_back(chunk);
	reads_in_flight++;
	guard.unlock();
	ErrorData read_error;
	bool failed = false;
	try {
		// nobody pins the chunk before it is ready, the buffer is unpinned once it was read
		LoadChunk(*chunk);
	} catch (std::exception &ex) {
		read_error = ErrorData(ex);
		failed = true;
	}
	guard.lock();
	reads_in_flight--;
	if (failed) {
		SetError(std::move(read_error));
		error.Throw();
	}
	chunk->ready = true;
	ScanChunks(guard);
	WakeWaiters();
	return true;
}

bool CompressedFileReader::ReadUntil(ReaderGuard &guard, idx_t end) {
	end = MinValue<idx_t>(end, file_size);
	while (next_read_offset < end) {
		ThrowIfError();
		if (!ReadNextChunk(guard, true)) {
			return false;
		}
	}
	for (auto &chunk : chunks) {
		if (chunk->offset >= end) {
			break;
		}
		if (!chunk->ready) {
			return false;
		}
	}
	return true;
}

void CompressedFileReader::ReadForBlock(idx_t block_idx) {
	ReaderGuard guard(*this);
	while (!has_error) {
		auto kind = ClassifyBlock(block_idx);
		idx_t target;
		switch (kind) {
		case BlockKind::PAST_END:
			return;
		case BlockKind::INDEPENDENT: {
			idx_t compressed_start, decompressed_start;
			IndependentInput(block_idx, compressed_start, target, decompressed_start);
			break;
		}
		case BlockKind::IN_ORDER:
			// decompressed data is rarely smaller than its compressed form: a block of compressed data per block
			target = in_order_compressed_position + (block_idx + 1 - in_order_next_block) * block_size;
			break;
		default:
			// read on until it is known where the block is decoded from: decompressed data is rarely smaller than its
			// compressed form, and a frame with more than a block of compressed data is decoded in order
			target = next_frame_compressed_start + (block_idx + 1) * block_size - next_frame_decompressed_start;
			break;
		}
		target = MinValue<idx_t>(target, file_size);
		if (next_read_offset >= target) {
			return;
		}
		if (!ReadNextChunk(guard, false)) {
			// the read-ahead limit was reached or reads are in flight: the decode reads the rest
			return;
		}
	}
}

bool CompressedFileReader::DecodesIndependently(idx_t block_idx) {
	lock_guard<mutex> guard(lock);
	return ClassifyBlock(block_idx) == BlockKind::INDEPENDENT;
}

vector<unique_ptr<AsyncTask>> CompressedFileReader::ScheduleIO(idx_t block_idx) {
	vector<unique_ptr<AsyncTask>> tasks;
	idx_t io_size = 0;
	{
		lock_guard<mutex> guard(lock);
		auto kind = ClassifyBlock(block_idx);
		if (kind == BlockKind::PAST_END) {
			return tasks;
		}
		if (kind == BlockKind::INDEPENDENT) {
			idx_t compressed_start, compressed_end, decompressed_start;
			IndependentInput(block_idx, compressed_start, compressed_end, decompressed_start);
			if (next_read_offset >= MinValue<idx_t>(compressed_end, file_size)) {
				// read already, or in flight
				return tasks;
			}
			io_size = compressed_end - compressed_start;
		} else {
			io_size = MinValue<idx_t>(block_size, file_size);
		}
	}
	tasks.push_back(make_uniq<CompressedFileReadTask>(shared_from_this(), block_idx, io_size));
	return tasks;
}

void CompressedFileReader::ScanChunks(ReaderGuard &guard) {
	if (!scanner || scanning) {
		// a thread that is scanning already scans the chunks that become ready meanwhile
		return;
	}
	scanning = true;
	vector<FileCompressionFrame> found_frames;
	while (scanner) {
		// the chunks are sorted by offset: find the one holding the scan position
		auto entry = std::upper_bound(
		    chunks.begin(), chunks.end(), scanned_end,
		    [](idx_t offset, const shared_ptr<CompressedChunk> &chunk) { return offset < chunk->offset; });
		if (entry == chunks.begin()) {
			break;
		}
		auto chunk = *std::prev(entry);
		if (scanned_end >= chunk->End() || !chunk->ready) {
			break;
		}
		auto chunk_offset = scanned_end - chunk->offset;
		// only the scanning thread changes the scanner, so it is run without the lock
		guard.unlock();
		bool recognized = false;
		ErrorData scan_error;
		try {
			auto pinned = PinChunk(*chunk);
			recognized = scanner->Scan(pinned.Ptr() + chunk_offset, chunk->size - chunk_offset, found_frames);
		} catch (std::exception &ex) {
			scan_error = ErrorData(ex);
		}
		guard.lock();
		if (scan_error.HasError()) {
			scanning = false;
			SetError(std::move(scan_error));
			error.Throw();
		}
		scanned_end = chunk->End();
		AddFrames(found_frames);
		found_frames.clear();
		WakeWaiters();
		if (scanner && scanned_end - next_frame_compressed_start > block_size) {
			// a frame with more compressed data than a block decompresses to more than a block, which is decoded in
			// order: start that before the rest of the frame was read
			StartInOrderDecoding(next_frame_compressed_start, next_frame_decompressed_start);
		}
		if (!recognized && scanner) {
			// the rest of the stream does not consist of frames the scanner knows
			StartInOrderDecoding(next_frame_compressed_start, next_frame_decompressed_start);
		}
	}
	if (scanner && scanned_end >= file_size) {
		scanner.reset();
		if (next_frame_compressed_start < file_size) {
			// a truncated frame or data after the last frame: the decoder reports it
			StartInOrderDecoding(next_frame_compressed_start, next_frame_decompressed_start);
		} else if (next_frame_decompressed_start == 0) {
			// the frames state that the file is empty: the decoder checks that they are
			StartInOrderDecoding(0, 0);
		} else {
			index_decompressed_size = next_frame_decompressed_start;
		}
	}
	scanning = false;
}

void CompressedFileReader::AddFrames(const vector<FileCompressionFrame> &found_frames) {
	for (auto &frame : found_frames) {
		if (!frame.decompressed_size.IsValid() || frame.decompressed_size.GetIndex() > block_size) {
			// the offsets of this frame and the frames after it are not known before decoding them, or a block lies
			// inside the frame, which would be decoded from the frame start
			StartInOrderDecoding(next_frame_compressed_start, next_frame_decompressed_start);
			return;
		}
		FrameEntry entry;
		entry.compressed_start = next_frame_compressed_start;
		entry.compressed_end = frame.compressed_end;
		entry.decompressed_start = next_frame_decompressed_start;
		frames.push_back(entry);
		next_frame_compressed_start = frame.compressed_end;
		next_frame_decompressed_start += frame.decompressed_size.GetIndex();
	}
}

void CompressedFileReader::StartInOrderDecoding(idx_t compressed_start, idx_t decompressed_start) {
	scanner.reset();
	in_order_compressed_start = compressed_start;
	in_order_decompressed_start = decompressed_start;
	in_order_next_block = decompressed_start / block_size;
	in_order_compressed_position = compressed_start;
}

idx_t CompressedFileReader::FrameEnd(vector<FrameEntry>::const_iterator frame, idx_t known_end) const {
	auto next = std::next(frame);
	return next == frames.end() ? known_end : next->decompressed_start;
}

void CompressedFileReader::IndependentInput(idx_t block_idx, idx_t &compressed_start, idx_t &compressed_end,
                                            idx_t &decompressed_start) const {
	D_ASSERT(!frames.empty());
	const auto block_start = block_idx * block_size;
	const auto known_end =
	    index_decompressed_size.IsValid() ? index_decompressed_size.GetIndex() : next_frame_decompressed_start;
	const auto block_end = MinValue<idx_t>(block_start + block_size, known_end);
	auto find_frame = [&](idx_t decompressed_offset) {
		auto entry =
		    std::upper_bound(frames.begin(), frames.end(), decompressed_offset,
		                     [](idx_t offset, const FrameEntry &frame) { return offset < frame.decompressed_start; });
		D_ASSERT(entry != frames.begin());
		return std::prev(entry);
	};
	// frames that state no size are decoded with the block they end at, so the first block starts at the first frame
	auto first_frame = block_start == 0 ? frames.begin() : find_frame(block_start);
	auto last_frame = find_frame(block_end - 1);
	while (std::next(last_frame) != frames.end() && FrameEnd(std::next(last_frame), known_end) == block_end) {
		++last_frame;
	}
	compressed_start = first_frame->compressed_start;
	compressed_end = last_frame->compressed_end;
	decompressed_start = first_frame->decompressed_start;
}

idx_t CompressedFileReader::NeededOffset() const {
	idx_t needed = scanner ? scanned_end : file_size;
	switch (ClassifyBlock(first_undecoded_block)) {
	case BlockKind::INDEPENDENT: {
		idx_t compressed_start, compressed_end, decompressed_start;
		IndependentInput(first_undecoded_block, compressed_start, compressed_end, decompressed_start);
		needed = MinValue<idx_t>(needed, compressed_start);
		break;
	}
	case BlockKind::UNKNOWN: {
		// the block starts in the frame holding its first byte, or in a frame that was not found yet
		const auto block_start = first_undecoded_block * block_size;
		if (block_start < next_frame_decompressed_start) {
			idx_t compressed_start, compressed_end, decompressed_start;
			IndependentInput(first_undecoded_block, compressed_start, compressed_end, decompressed_start);
			needed = MinValue<idx_t>(needed, compressed_start);
		} else {
			needed = MinValue<idx_t>(needed, next_frame_compressed_start);
		}
		break;
	}
	default:
		break;
	}
	if (in_order_compressed_start.IsValid()) {
		// the blocks decoded in order start at the frame holding the first of them
		auto in_order_start = in_order_compressed_position;
		if (!in_order_decoder) {
			auto first_block_start = in_order_next_block * block_size;
			if (first_block_start < in_order_decompressed_start.GetIndex() && !frames.empty()) {
				idx_t compressed_start, compressed_end, decompressed_start;
				IndependentInput(in_order_next_block, compressed_start, compressed_end, decompressed_start);
				in_order_start = compressed_start;
			}
		}
		needed = MinValue<idx_t>(needed, in_order_start);
	}
	return needed;
}

void CompressedFileReader::ReleaseChunks() {
	auto needed = NeededOffset();
	while (!chunks.empty() && chunks.front()->ready && chunks.front()->End() <= needed) {
		chunks.pop_front();
	}
}

vector<shared_ptr<CompressedFileReader::CompressedChunk>> CompressedFileReader::GetChunks(idx_t start,
                                                                                          idx_t end) const {
	vector<shared_ptr<CompressedChunk>> result;
	for (auto &chunk : chunks) {
		if (chunk->offset >= end) {
			break;
		}
		if (chunk->End() > start) {
			D_ASSERT(chunk->ready);
			result.push_back(chunk);
		}
	}
	return result;
}

BufferHandle CompressedFileReader::LoadChunk(CompressedChunk &chunk) {
	auto &buffer_manager = BufferManager::GetBufferManager(context);
	// the bytes can always be read again from the file, so the buffer manager can destroy them instead of spilling
	auto handle = buffer_manager.Allocate(context, MemoryTag::CSV_READER,
	                                      MaxValue<idx_t>(chunk.size, buffer_manager.GetBlockSize()), true);
	file_handle->Read(context, handle.GetDataMutable(), chunk.size, chunk.offset);
	chunk.block = handle.GetBlockHandle();
	return handle;
}

BufferHandle CompressedFileReader::PinChunk(CompressedChunk &chunk) {
	D_ASSERT(chunk.ready);
	lock_guard<mutex> guard(chunk.load_lock);
	auto handle = BufferManager::GetBufferManager(context).Pin(context, chunk.block);
	if (handle.IsValid()) {
		return handle;
	}
	// the buffer manager destroyed the bytes to free memory
	return LoadChunk(chunk);
}

void CompressedFileReader::FinishBlock(idx_t block_idx, idx_t compressed_end, idx_t size) {
	if (decoded_sizes.size() <= block_idx) {
		decoded_sizes.resize(block_idx + 1);
	}
	decoded_sizes[block_idx] = size;
	while (first_undecoded_block < decoded_sizes.size() && decoded_sizes[first_undecoded_block].IsValid()) {
		first_undecoded_block++;
	}
	if (compressed_end > progress.load(std::memory_order_relaxed)) {
		progress.store(compressed_end, std::memory_order_relaxed);
	}
	ReleaseChunks();
	ReleaseIfDone();
	WakeWaiters();
}

void CompressedFileReader::ReleaseIfDone() {
	auto decompressed_size = index_decompressed_size.IsValid() ? index_decompressed_size : in_order_decompressed_size;
	if (!decompressed_size.IsValid() || in_order_busy || !active_decodes.empty()) {
		return;
	}
	const auto block_count = (decompressed_size.GetIndex() + block_size - 1) / block_size;
	if (first_undecoded_block < block_count) {
		return;
	}
	// every block was decoded: the decoders and the read-ahead reservation are not needed anymore
	in_order_decoder.reset();
	piece_decoders.clear();
	memory_governor.Release();
}

bool CompressedFileReader::TryDecode(idx_t block_idx, data_ptr_t buffer,
                                     optional_ptr<const InterruptState> interrupt_state, idx_t &size) {
	ReaderGuard guard(*this);
	while (true) {
		ThrowIfError();
		auto decoded_size = DecodedSize(block_idx);
		if (decoded_size.IsValid()) {
			size = decoded_size.GetIndex();
			return true;
		}
		DecodeStep step;
		switch (ClassifyBlock(block_idx)) {
		case BlockKind::PAST_END:
			size = 0;
			return true;
		case BlockKind::INDEPENDENT:
			step = DecodeIndependent(guard, block_idx, buffer);
			break;
		case BlockKind::IN_ORDER:
			step = DecodeInOrder(guard, block_idx, buffer);
			break;
		default:
			// read on until it is known how the block is decoded - the chunks read so far may tell once scanned
			if (!scanning && ReadNextChunk(guard, true)) {
				continue;
			}
			if (!scanning && reads_in_flight == 0) {
				throw InternalException("CompressedFileReader: the file was read but block %llu cannot be classified",
				                        block_idx);
			}
			step = DecodeStep::WAIT;
			break;
		}
		if (step == DecodeStep::WAIT) {
			// an error ends every wait, and its wake-up may have come before this caller waits
			ThrowIfError();
			if (Wait(guard, interrupt_state)) {
				return false;
			}
		}
	}
}

//! Decodes input chunks into a buffer, skipping the first decompressed bytes
class BlockDecodeState {
public:
	BlockDecodeState(FileDecompressionExecutor &decoder, data_ptr_t buffer, idx_t skip, idx_t capacity)
	    : decoder(decoder), buffer(buffer), skip(skip), capacity(capacity) {
	}

	//! Decode from the input, returns false once the decoder makes no progress (it needs more input, or the stream
	//! is complete). With is_last the stream ends with the input
	bool Decode(const_data_ptr_t &in, const_data_ptr_t in_end, bool is_last) {
		auto out = buffer + produced;
		auto out_capacity = capacity - produced;
		if (skip > 0) {
			// skipped bytes are decoded into the buffer and overwritten, or into scratch space if the buffer is small
			out = buffer;
			out_capacity = MinValue<idx_t>(skip, capacity);
			if (out_capacity < skip && out_capacity < FileDecompressionExecutor::MAX_OUTPUT_SLICE) {
				if (!scratch) {
					scratch = make_unsafe_uniq_array_uninitialized<data_t>(FileDecompressionExecutor::MAX_OUTPUT_SLICE);
				}
				out = scratch.get();
				out_capacity = MinValue<idx_t>(skip, FileDecompressionExecutor::MAX_OUTPUT_SLICE);
			}
		}
		const auto previous_in = in;
		const auto output = decoder.Decode(in, in_end, out, out_capacity, is_last);
		const bool progress = in != previous_in || output > 0;
		if (skip > 0) {
			skip -= output;
		} else {
			produced += output;
		}
		return progress && !decoder.Finished();
	}
	bool Full() const {
		return skip == 0 && produced == capacity;
	}

	FileDecompressionExecutor &decoder;
	data_ptr_t buffer;
	idx_t skip;
	idx_t capacity;
	idx_t produced = 0;
	//! Space for skipped bytes that do not fit the buffer
	unsafe_unique_array<data_t> scratch;
};

//! A run of frames of a block that is decoded on its own, the unit in which the threads that need the block split
//! its decoding
struct CompressedFileReader::FramePiece {
	idx_t compressed_start;
	idx_t compressed_end;
	idx_t decompressed_start;
	idx_t decompressed_end;
	//! The frames of the piece, each decoded as a stream of its own
	vector<FrameEntry> frames;
	vector<shared_ptr<CompressedChunk>> input;
};

//! The decoding of a block that is decoded on its own, shared by the threads that need the block
struct CompressedFileReader::IndependentDecode {
	data_ptr_t buffer;
	idx_t block_start;
	idx_t block_end;
	idx_t compressed_end;
	vector<FramePiece> pieces;
	idx_t next_piece = 0;
	idx_t finished_pieces = 0;
	bool failed = false;
	ErrorData error;
};

CompressedFileReader::DecodeStep CompressedFileReader::DecodeIndependent(ReaderGuard &guard, idx_t block_idx,
                                                                         data_ptr_t buffer) {
	auto entry = active_decodes.find(block_idx);
	if (entry == active_decodes.end()) {
		idx_t compressed_start, compressed_end, decompressed_start;
		IndependentInput(block_idx, compressed_start, compressed_end, decompressed_start);
		if (!ReadUntil(guard, compressed_end)) {
			return DecodeStep::WAIT;
		}
		if (DecodedSize(block_idx).IsValid()) {
			// another thread decoded the block while this one read
			return DecodeStep::RETRY;
		}
		entry = active_decodes.find(block_idx);
	}
	if (entry == active_decodes.end()) {
		idx_t compressed_start, compressed_end, decompressed_start;
		IndependentInput(block_idx, compressed_start, compressed_end, decompressed_start);
		const auto known_end =
		    index_decompressed_size.IsValid() ? index_decompressed_size.GetIndex() : next_frame_decompressed_start;
		auto decode = make_shared_ptr<IndependentDecode>();
		decode->buffer = buffer;
		decode->block_start = block_idx * block_size;
		decode->block_end = MinValue<idx_t>(decode->block_start + block_size, known_end);
		decode->compressed_end = compressed_end;
		// split the frames into pieces of at least PIECE_SIZE decompressed bytes. The frames that state no size are
		// decoded with the block they end at, so that every frame is checked
		auto frame = frames.begin();
		if (decode->block_start > 0) {
			frame = std::prev(std::upper_bound(
			    frames.begin(), frames.end(), decode->block_start,
			    [](idx_t offset, const FrameEntry &entry) { return offset < entry.decompressed_start; }));
		}
		auto in_block = [&](vector<FrameEntry>::const_iterator entry) {
			return entry != frames.end() &&
			       (entry->decompressed_start < decode->block_end || FrameEnd(entry, known_end) == decode->block_end);
		};
		while (in_block(frame)) {
			FramePiece piece;
			piece.compressed_start = frame->compressed_start;
			piece.decompressed_start = frame->decompressed_start;
			do {
				piece.compressed_end = frame->compressed_end;
				piece.frames.push_back(*frame);
				++frame;
				piece.decompressed_end = frame == frames.end() ? known_end : frame->decompressed_start;
			} while (in_block(frame) && piece.decompressed_end - piece.decompressed_start < PIECE_SIZE);
			piece.input = GetChunks(piece.compressed_start, piece.compressed_end);
			decode->pieces.push_back(std::move(piece));
		}
		entry = active_decodes.emplace(block_idx, std::move(decode)).first;
	}
	// every thread that needs the block decodes the pieces nobody took yet
	auto decode = entry->second;
	DecodePieces(guard, *decode);
	if (decode->finished_pieces < decode->pieces.size()) {
		// other threads decode the rest
		return DecodeStep::WAIT;
	}
	auto active = active_decodes.find(block_idx);
	if (active != active_decodes.end() && active->second == decode) {
		// the first thread that sees the pieces finished completes the block
		active_decodes.erase(active);
		if (decode->failed) {
			SetError(std::move(decode->error));
		} else {
			FinishBlock(block_idx, decode->compressed_end, decode->block_end - decode->block_start);
		}
	}
	return DecodeStep::RETRY;
}

void CompressedFileReader::DecodePieces(ReaderGuard &guard, IndependentDecode &decode) {
	while (decode.next_piece < decode.pieces.size() && !decode.failed) {
		auto &piece = decode.pieces[decode.next_piece++];
		unique_ptr<FileDecompressionExecutor> decoder;
		ErrorData piece_error;
		bool failed = false;
		try {
			// a claimed piece is finished even if its decoder cannot be created, so that no thread waits for it
			decoder = GetPieceDecoder();
			guard.unlock();
			DecodePiece(decode, piece, *decoder);
		} catch (std::exception &ex) {
			piece_error = ErrorData(ex);
			failed = true;
		}
		if (!guard.owns_lock()) {
			guard.lock();
		}
		piece.input.clear();
		if (!failed) {
			// the next piece starts a new stream, so the decoder can be reused even if this one was cut off
			piece_decoders.push_back(std::move(decoder));
		}
		if (failed && !decode.failed) {
			decode.failed = true;
			decode.error = std::move(piece_error);
		}
		decode.finished_pieces++;
		if (decode.finished_pieces == decode.pieces.size() || failed) {
			WakeWaiters();
		}
	}
	if (decode.failed) {
		// the pieces nobody started are not decoded
		decode.finished_pieces += decode.pieces.size() - decode.next_piece;
		decode.next_piece = decode.pieces.size();
		WakeWaiters();
	}
}

unique_ptr<FileDecompressionExecutor> CompressedFileReader::GetPieceDecoder() {
	if (piece_decoders.empty()) {
		return make_uniq<FileDecompressionExecutor>(context, *decompress_function, GetPath());
	}
	auto decoder = std::move(piece_decoders.back());
	piece_decoders.pop_back();
	return decoder;
}

void CompressedFileReader::DecodePiece(const IndependentDecode &decode, const FramePiece &piece,
                                       FileDecompressionExecutor &decoder) {
	for (idx_t i = 0; i < piece.frames.size(); i++) {
		const auto frame_end =
		    i + 1 < piece.frames.size() ? piece.frames[i + 1].decompressed_start : piece.decompressed_end;
		if (!DecodeFrame(decode, piece, piece.frames[i], frame_end, decoder)) {
			break;
		}
	}
}

bool CompressedFileReader::DecodeFrame(const IndependentDecode &decode, const FramePiece &piece,
                                       const FrameEntry &frame, idx_t frame_end, FileDecompressionExecutor &decoder) {
	const auto out_start = MaxValue<idx_t>(frame.decompressed_start, decode.block_start);
	const auto out_end = MinValue<idx_t>(frame_end, decode.block_end);
	const bool ends_in_block = frame_end <= decode.block_end;
	decoder.StartStream();
	BlockDecodeState state(decoder, decode.buffer + (out_start - decode.block_start),
	                       out_start - frame.decompressed_start, out_end - out_start);
	// decodes the next part of the frame, returns false once the decoder makes no progress
	data_t extra[64];
	auto decode_step = [&](const_data_ptr_t &in, const_data_ptr_t in_end, bool is_last) {
		if (!state.Full()) {
			return state.Decode(in, in_end, is_last);
		}
		// the block holds the end of the frame: the frame must not decompress to more than it states
		const auto previous_in = in;
		if (decoder.Decode(in, in_end, extra, sizeof(extra), is_last) > 0) {
			throw IOException("Failed to decompress \"%s\": its frames decompress to a different size than they state",
			                  GetPath());
		}
		return in != previous_in && !decoder.Finished();
	};
	for (auto &chunk : piece.input) {
		if (chunk->End() <= frame.compressed_start) {
			continue;
		}
		if (chunk->offset >= frame.compressed_end || decoder.Finished() || (state.Full() && !ends_in_block)) {
			break;
		}
		// the frame is a stream of its own, which ends with its last byte
		const bool is_last = chunk->End() >= frame.compressed_end;
		auto pinned = PinChunk(*chunk);
		const_data_ptr_t in = pinned.Ptr() + (MaxValue<idx_t>(chunk->offset, frame.compressed_start) - chunk->offset);
		const_data_ptr_t in_end = pinned.Ptr() + (MinValue<idx_t>(chunk->End(), frame.compressed_end) - chunk->offset);
		while (!(state.Full() && !ends_in_block) && decode_step(in, in_end, is_last)) {
		}
		if (!decoder.Finished() && !(state.Full() && !ends_in_block) && in != in_end) {
			throw IOException("Failed to decompress \"%s\": the decoder made no progress", GetPath());
		}
	}
	// the decoder can still have output it held back
	const_data_ptr_t no_input = nullptr;
	while (!decoder.Finished() && !(state.Full() && !ends_in_block) && decode_step(no_input, no_input, true)) {
	}
	if (state.Full() && !ends_in_block) {
		// the block ends inside the frame: the block that holds its end checks its size
		return false;
	}
	if (!decoder.Finished() || !state.Full()) {
		throw IOException("Failed to decompress \"%s\": its frames decompress to a different size than they state",
		                  GetPath());
	}
	return true;
}

CompressedFileReader::DecodeStep CompressedFileReader::DecodeInOrder(ReaderGuard &guard, idx_t block_idx,
                                                                     data_ptr_t buffer) {
	// blocks are decoded in order, continuing the decoder of the block before
	const auto block_start = block_idx * block_size;
	if (in_order_decompressed_size.IsValid() && block_start >= in_order_decompressed_size.GetIndex()) {
		// past the end: the block is empty
		FinishBlock(block_idx, in_order_compressed_position, 0);
		return DecodeStep::RETRY;
	}
	if (in_order_next_block > block_idx) {
		throw InternalException("CompressedFileReader: block %llu is decoded twice", block_idx);
	}
	if (in_order_next_block < block_idx || in_order_busy) {
		// wait for the turn of the block
		return DecodeStep::WAIT;
	}
	if (!in_order_block.started) {
		in_order_block = InOrderBlockProgress();
		if (!in_order_decoder) {
			// the first block decoded in order: start at the frame that holds its start
			if (block_start < in_order_decompressed_start.GetIndex()) {
				idx_t compressed_start, compressed_end, decompressed_start;
				IndependentInput(block_idx, compressed_start, compressed_end, decompressed_start);
				in_order_compressed_position = compressed_start;
				in_order_block.skip = block_start - decompressed_start;
			} else {
				in_order_compressed_position = in_order_compressed_start.GetIndex();
				in_order_block.skip = block_start - in_order_decompressed_start.GetIndex();
			}
			try {
				in_order_decoder = make_uniq<FileDecompressionExecutor>(context, *decompress_function, GetPath());
			} catch (std::exception &ex) {
				// the blocks after this one wait for it: the error wakes them
				SetError(ErrorData(ex));
				return DecodeStep::RETRY;
			}
			in_order_decoder->StartStream();
		}
		in_order_block.started = true;
	}
	in_order_busy = true;
	auto position = in_order_compressed_position;
	bool reached_end = false;
	bool needs_reads = false;
	ErrorData decode_error;
	bool failed = false;
	BlockDecodeState state(*in_order_decoder, buffer, in_order_block.skip, block_size);
	state.produced = in_order_block.produced;
	try {
		while (!state.Full()) {
			if (in_order_decoder->Finished()) {
				// the stream ended with the file
				reached_end = true;
				break;
			}
			if (position >= file_size) {
				// the input ran out: drain the decoder, which checks that the stream ended
				guard.unlock();
				const_data_ptr_t no_input = nullptr;
				while (!state.Full() && state.Decode(no_input, no_input, true)) {
				}
				guard.lock();
				reached_end = in_order_decoder->Finished();
				if (!state.Full() && !reached_end) {
					throw IOException("Failed to decompress \"%s\": the decoder made no progress", GetPath());
				}
				break;
			}
			if (!ReadUntil(guard, position + 1)) {
				// the input is being read by another thread: continue once it was read
				needs_reads = true;
				break;
			}
			auto input = GetChunks(position, position + 1);
			D_ASSERT(input.size() == 1);
			const auto &chunk = input[0];
			guard.unlock();
			auto pinned = PinChunk(*chunk);
			const auto data = pinned.Ptr();
			const_data_ptr_t in = data + (position - chunk->offset);
			const_data_ptr_t in_end = data + chunk->size;
			const bool is_last = chunk->End() >= file_size;
			while (!state.Full() && state.Decode(in, in_end, is_last)) {
			}
			position = chunk->offset + NumericCast<idx_t>(in - data);
			if (!state.Full() && !in_order_decoder->Finished() && in != in_end) {
				throw IOException("Failed to decompress \"%s\": the decoder made no progress", GetPath());
			}
			guard.lock();
		}
	} catch (std::exception &ex) {
		decode_error = ErrorData(ex);
		failed = true;
	}
	if (!guard.owns_lock()) {
		guard.lock();
	}
	in_order_busy = false;
	if (failed) {
		SetError(std::move(decode_error));
		return DecodeStep::RETRY;
	}
	in_order_compressed_position = position;
	in_order_block.skip = state.skip;
	in_order_block.produced = state.produced;
	if (needs_reads) {
		// another thread may continue the block before this one is woken
		WakeWaiters();
		return DecodeStep::WAIT;
	}
	in_order_block = InOrderBlockProgress();
	in_order_next_block = block_idx + 1;
	if (reached_end) {
		in_order_decompressed_size = block_start + state.produced;
	}
	FinishBlock(block_idx, position, state.produced);
	return DecodeStep::RETRY;
}

void CompressedFileReader::Reset() {
	ReaderGuard guard(*this);
	while (reads_in_flight > 0 || scanning || in_order_busy || !active_decodes.empty()) {
		Wait(guard, nullptr);
	}
	chunks.clear();
	next_read_offset = 0;
	decoded_sizes.clear();
	in_order_block = InOrderBlockProgress();
	first_undecoded_block = 0;
	progress.store(0, std::memory_order_relaxed);
	if (in_order_compressed_start.IsValid()) {
		in_order_decoder.reset();
		in_order_next_block = in_order_decompressed_start.GetIndex() / block_size;
		in_order_compressed_position = in_order_compressed_start.GetIndex();
	}
}

} // namespace duckdb
