//===----------------------------------------------------------------------===//
//                         DuckDB
//
// thrift_tools.hpp
//
//
//===----------------------------------------------------------------------===/

#pragma once

#include "thrift/protocol/TCompactProtocol.h"
#include "thrift/transport/TBufferTransports.h"

#include "duckdb.hpp"
#include "duckdb/storage/external_file_cache/caching_file_system.hpp"
#include "duckdb/storage/external_file_cache/file_buffer_handle_group.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/common/allocator.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/storage/block_allocator.hpp"

namespace duckdb {

// A ReadHead for prefetching data in a specific range
struct ReadHead {
	ReadHead(idx_t location, uint64_t size) : location(location), size(size) {};
	// The caller keeps borrowed bytes alive while the head exists.
	ReadHead(idx_t location, uint64_t size, const_data_ptr_t data) : location(location), size(size), buffer_ptr(data) {
		D_ASSERT(data);
	}
	// Hint info
	idx_t location;
	uint64_t size;

	// Sub-ranges whose smaller cached blocks are re-fetched with the gaps around them (see CachingFileHandle::Read)
	vector<FileRange> absorb_ranges;

	idx_t GetEnd() const {
		return size + location;
	}

	// Inspect readiness during preparation or after the head's I/O has settled.
	bool HasBacking() const {
		return IsMaterialized() || !handle_group.GetHandles().empty();
	}

	bool IsMaterialized() const {
		return buffer_ptr != nullptr;
	}

	const_data_ptr_t GetData() const {
		D_ASSERT(IsMaterialized());
		return buffer_ptr;
	}

	void Fetch(CachingFileHandle &file_handle) {
		lock_guard<mutex> guard(fetch_lock);
		if (IsMaterialized()) {
			return;
		}
		if (!HasBacking()) {
			if (GetEnd() > file_handle.GetFileSize()) {
				throw std::runtime_error("Prefetch registered requested for bytes outside file");
			}
			handle_group = file_handle.Read(size, location, absorb_ranges);
		}
		Materialize(file_handle.GetBufferAllocator());
	}

	// Pin resident bytes without fetching or allocating a coalescing buffer. Fetch materializes them on demand.
	bool TryPinResident(CachingFileHandle &file_handle) {
		unique_lock<mutex> guard(fetch_lock, std::defer_lock);
		if (!guard.try_lock()) {
			return false;
		}
		if (HasBacking()) {
			return true;
		}
		auto resident = file_handle.TryReadResident(size, location);
		if (!resident) {
			return false;
		}
		handle_group = std::move(*resident);
		if (handle_group.GetHandles().size() == 1) {
			buffer_ptr = handle_group.Ptr();
		}
		return true;
	}

	// After preparation settles, count retained bytes by allocation shard without materializing pinned heads.
	void AccumulateScanAffinity(BlockAllocator &allocator, vector<idx_t> &weights) const {
		auto add = [&](const_data_ptr_t allocation, idx_t allocation_size, idx_t bytes) {
			auto shard = allocator.GetAllocationShard(allocation, allocation_size);
			if (shard.IsValid() && shard.GetIndex() < weights.size()) {
				weights[shard.GetIndex()] += bytes;
			}
		};
		if (local_buffer.get()) {
			add(local_buffer.get(), local_buffer.GetSize(), size);
		} else {
			for (auto &entry : handle_group.GetHandles()) {
				auto &buffer = entry.handle.GetFileBuffer();
				if (buffer.OwnsInternalBuffer()) {
					add(buffer.InternalBuffer(), buffer.AllocSize(), entry.length);
				}
			}
		}
		// Unfetched heads and borrowed bytes have no owned allocation to inspect.
	}

private:
	void Materialize(Allocator &allocator) {
		if (handle_group.GetHandles().size() == 1) {
			buffer_ptr = handle_group.Ptr();
		} else {
			local_buffer = allocator.Allocate(size);
			handle_group.CopyTo(local_buffer.get(), size);
			handle_group = FileBufferHandleGroup();
			buffer_ptr = local_buffer.get();
		}
	}

	FileBufferHandleGroup handle_group;
	AllocatedData local_buffer;
	const_data_ptr_t buffer_ptr = nullptr;
	mutex fetch_lock;
};

struct ReadHeadComparator {
	static constexpr uint64_t DEFAULT_ACCEPTED_COLUMN_GAP = 1 << 14; // 16 KiB

	ReadHeadComparator() = default;
	explicit ReadHeadComparator(uint64_t accepted_column_gap_p) : accepted_column_gap(accepted_column_gap_p) {
	}

	uint64_t accepted_column_gap = DEFAULT_ACCEPTED_COLUMN_GAP;

	bool operator()(const ReadHead *a, const ReadHead *b) const {
		auto a_start = a->location;
		auto a_end = a->location + a->size;
		auto b_start = b->location;

		if (a_end <= NumericLimits<idx_t>::Maximum() - accepted_column_gap) {
			a_end += accepted_column_gap;
		}

		return a_start < b_start && a_end < b_start;
	}
};

// Two-step read ahead buffer
// 1: register all ranges that will be read, merging ranges that are consecutive
// 2: prefetch all registered ranges
struct ReadAheadBuffer {
	explicit ReadAheadBuffer(CachingFileHandle &file_handle_p,
	                         uint64_t accepted_column_gap = ReadHeadComparator::DEFAULT_ACCEPTED_COLUMN_GAP)
	    : merge_set(ReadHeadComparator(accepted_column_gap)), file_handle(file_handle_p),
	      file_size(file_handle.GetFileSize()) {
	}

	// The list of read heads.
	vector<shared_ptr<ReadHead>> read_heads;
	// Set for merging consecutive ranges
	std::set<ReadHead *, ReadHeadComparator> merge_set;

	CachingFileHandle &file_handle;
	const idx_t file_size;

	idx_t total_size = 0;

	void SetAcceptedColumnGap(uint64_t accepted_column_gap) {
		D_ASSERT(merge_set.empty());
		merge_set = std::set<ReadHead *, ReadHeadComparator>(ReadHeadComparator(accepted_column_gap));
	}

	// Add a read head to the prefetching list
	void AddReadHead(idx_t pos, uint64_t len, bool merge_buffers = true, bool absorb_cached_blocks = false) {
		// Attempt to merge with existing
		if (merge_buffers) {
			ReadHead new_read_head {pos, len};
			auto lookup_set = merge_set.find(&new_read_head);
			if (lookup_set != merge_set.end()) {
				auto existing_head = *lookup_set;
				auto new_start = MinValue<idx_t>(existing_head->location, new_read_head.location);
				auto new_length = MaxValue<idx_t>(existing_head->GetEnd(), new_read_head.GetEnd()) - new_start;
				existing_head->location = new_start;
				existing_head->size = new_length;
				if (absorb_cached_blocks) {
					existing_head->absorb_ranges.emplace_back(pos, len);
				}
				return;
			}
		}

		read_heads.insert(read_heads.begin(), make_shared_ptr<ReadHead>(pos, len));
		total_size += len;
		auto &read_head = *read_heads.front();
		if (absorb_cached_blocks) {
			read_head.absorb_ranges.emplace_back(pos, len);
		}

		if (merge_buffers) {
			merge_set.insert(&read_head);
		}

		if (read_head.GetEnd() > file_size) {
			throw std::runtime_error("Prefetch registered for bytes outside file: " + file_handle.GetPath() +
			                         ", attempted range: [" + std::to_string(pos) + ", " +
			                         std::to_string(read_head.GetEnd()) + "), file size: " + std::to_string(file_size));
		}
	}

	// Add a read head whose bytes are already in memory; the caller keeps them alive while the head exists
	void AddFilledReadHead(idx_t pos, uint64_t len, const_data_ptr_t data) {
		read_heads.insert(read_heads.begin(), make_shared_ptr<ReadHead>(pos, len, data));
	}

	// Returns the relevant read head
	ReadHead *GetReadHead(idx_t pos, idx_t len = 1) {
		optional_ptr<ReadHead> unfetched_head;
		for (auto &read_head : read_heads) {
			if (pos >= read_head->location && pos < read_head->GetEnd() && len <= read_head->GetEnd() - pos) {
				// Filter and payload ranges can overlap: reuse fetched bytes before fetching another range.
				if (read_head->HasBacking()) {
					return read_head.get();
				}
				if (!unfetched_head) {
					unfetched_head = read_head.get();
				}
			}
		}
		return unfetched_head.get();
	}

	// Prefetch all read heads
	void Prefetch() {
		for (auto &read_head : read_heads) {
			if (!read_head->IsMaterialized()) {
				read_head->Fetch(file_handle);
			}
		}
	}
};

class ThriftFileTransport : public duckdb_apache::thrift::transport::TVirtualTransport<ThriftFileTransport> {
public:
	static constexpr idx_t DEMAND_BUFFER_SIZE = 1000000;

	ThriftFileTransport(Context &context_p, CachingFileHandle &file_handle_p, bool cache_reads_p,
	                    uint64_t accepted_column_gap = ReadHeadComparator::DEFAULT_ACCEPTED_COLUMN_GAP)
	    : context(context_p), file_handle(file_handle_p), location(0),
	      ra_buffer(ReadAheadBuffer(file_handle, accepted_column_gap)), cache_reads(cache_reads_p) {
	}

	void SetAcceptedColumnGap(uint64_t accepted_column_gap) {
		ra_buffer.SetAcceptedColumnGap(accepted_column_gap);
	}

	// The accepted column gap currently used to coalesce adjacent ranges.
	uint64_t GetAcceptedColumnGap() const {
		return ra_buffer.merge_set.key_comp().accepted_column_gap;
	}

	uint32_t read(uint8_t *buf, uint32_t len) {
		if (len == 0) {
			return 0;
		}
		auto prefetch_buffer = ra_buffer.GetReadHead(location, len);
		if (prefetch_buffer != nullptr && location - prefetch_buffer->location + len <= prefetch_buffer->size) {
			D_ASSERT(location - prefetch_buffer->location + len <= prefetch_buffer->size);

			if (!prefetch_buffer->IsMaterialized()) {
				prefetch_buffer->Fetch(file_handle);
			}
			memcpy(buf, prefetch_buffer->GetData() + location - prefetch_buffer->location, len);
		} else if (cache_reads && location < GetSize() && len <= GetSize() - location) {
			ReadDemand(buf, len);
		} else {
			// No prefetch, do a regular (non-caching) read
			file_handle.GetFileHandle()->Read(context, buf, len, location);
		}

		location += len;
		return len;
	}

	// Serve reads of [pos, pos + len) from bytes that are already in memory
	void AddFilledReadHead(idx_t pos, uint64_t len, const_data_ptr_t data) {
		ra_buffer.AddFilledReadHead(pos, len, data);
	}

	// Attach an immutable, fetched head without registering it for merging.
	void AddFetchedReadHead(shared_ptr<ReadHead> read_head) {
		D_ASSERT(read_head->IsMaterialized());
		ra_buffer.read_heads.insert(ra_buffer.read_heads.begin(), std::move(read_head));
	}

	// Prefetch a single buffer
	void Prefetch(idx_t pos, uint64_t len) {
		RegisterPrefetch(pos, len, false);
		FinalizeRegistration();
		PrefetchRegistered();
	}

	// Register a buffer for prefixing; absorb_cached_blocks re-fetches the smaller cached blocks within [pos, pos +
	// len) with the gaps around them, also when the range ends up merged into a larger read
	void RegisterPrefetch(idx_t pos, uint64_t len, bool can_merge = true, bool absorb_cached_blocks = false) {
		ra_buffer.AddReadHead(pos, len, can_merge, absorb_cached_blocks);
	}

	// Prevents any further merges, should be called before PrefetchRegistered
	void FinalizeRegistration() {
		ra_buffer.merge_set.clear();
	}

	// Prefetch all previously registered ranges
	void PrefetchRegistered() {
		ra_buffer.Prefetch();
	}

	void RegisterDemandRange(idx_t pos, idx_t len) {
		if (len == 0 || pos >= GetSize()) {
			return;
		}
		DemandWindow window;
		window.range_start = pos;
		window.range_end = pos + MinValue<idx_t>(len, GetSize() - pos);
		demand_windows.push_back(std::move(window));
	}

	void ClearPrefetch() {
		ra_buffer.read_heads.clear();
		ra_buffer.merge_set.clear();
		demand_windows.clear();
		shared_demand_window.buffer.Reset();
		shared_demand_window.buffer_start = shared_demand_window.buffer_end = 0;
	}

	void Skip(idx_t skip_count) {
		location += skip_count;
	}

	bool HasReadBuffer() const {
		return !ra_buffer.read_heads.empty() || !ra_buffer.merge_set.empty() || cache_reads;
	}

	void SetLocation(idx_t location_p) {
		location = location_p;
	}

	idx_t GetLocation() const {
		return location;
	}

	optional_ptr<ReadHead> GetReadHead(idx_t pos, idx_t len = 1) {
		return ra_buffer.GetReadHead(pos, len);
	}

	vector<shared_ptr<ReadHead>> &GetReadHeads() {
		return ra_buffer.read_heads;
	}

	CachingFileHandle &GetCachingFileHandle() const {
		return file_handle;
	}

	idx_t GetSize() const {
		return ra_buffer.file_size;
	}

private:
	struct DemandWindow {
		idx_t range_start = 0;
		idx_t range_end = 0;
		idx_t buffer_start = 0;
		idx_t buffer_end = 0;
		AllocatedData buffer;
	};

	void ReadFromFile(data_ptr_t buf, idx_t len, idx_t read_location) {
		if (file_handle.ReadsAreCached()) {
			auto handles = file_handle.Read(len, read_location);
			handles.CopyTo(buf, len);
		} else {
			file_handle.ReadAndRecord(context, buf, len, read_location);
		}
	}

	void ReadDemand(data_ptr_t buf, idx_t len) {
		DemandWindow *window = nullptr;
		for (auto &candidate : demand_windows) {
			if (location >= candidate.range_start && location < candidate.range_end) {
				window = &candidate;
				break;
			}
		}
		if (!window || len > window->range_end - location) {
			shared_demand_window.range_start = 0;
			shared_demand_window.range_end = GetSize();
			window = &shared_demand_window;
		}

		auto read_location = location;
		// Consume any buffered prefix before deciding how to read the remainder.
		if (read_location >= window->buffer_start && read_location < window->buffer_end) {
			auto buffered = MinValue<idx_t>(len, window->buffer_end - read_location);
			memcpy(buf, window->buffer.get() + read_location - window->buffer_start, buffered);
			buf += buffered;
			len -= buffered;
			read_location += buffered;
		}
		if (len == 0) {
			return;
		}

		// Large reads go straight into the caller's buffer without an intermediate allocation.
		if (len > DEMAND_BUFFER_SIZE) {
			ReadFromFile(buf, len, read_location);
			return;
		}

		auto read_size = MinValue<idx_t>(DEMAND_BUFFER_SIZE, window->range_end - read_location);
		if (!window->buffer.IsSet() || window->buffer.GetSize() < read_size) {
			auto alloc_size = MinValue<idx_t>(DEMAND_BUFFER_SIZE, window->range_end - window->range_start);
			alloc_size = MaxValue<idx_t>(alloc_size, read_size);
			window->buffer = file_handle.GetBufferAllocator().Allocate(alloc_size);
		}
		ReadFromFile(window->buffer.get(), read_size, read_location);
		window->buffer_start = read_location;
		window->buffer_end = read_location + read_size;
		memcpy(buf, window->buffer.get(), len);
	}

private:
	Context &context;

	CachingFileHandle &file_handle;
	idx_t location;

	// Multi-buffer prefetch
	ReadAheadBuffer ra_buffer;

	bool cache_reads;
	//! Per-column-chunk demand read-ahead windows and fallback shared window.
	vector<DemandWindow> demand_windows;
	DemandWindow shared_demand_window;
};

} // namespace duckdb
