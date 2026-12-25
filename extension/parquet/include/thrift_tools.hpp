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
#include "duckdb/common/map.hpp"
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

	struct IndexedReadHead {
		ReadHead *head;
		idx_t order;
	};

	// The list of read heads.
	vector<shared_ptr<ReadHead>> read_heads;
	// Set for merging consecutive ranges
	std::set<ReadHead *, ReadHeadComparator> merge_set;
	// Non-overlapping read heads indexed by start location for O(log R) lookups
	map<idx_t, IndexedReadHead> sorted_heads;
	// Read heads that overlap an entry in sorted_heads
	vector<IndexedReadHead> overlapping_heads;

	CachingFileHandle &file_handle;
	const idx_t file_size;

	idx_t total_size = 0;

	void SetAcceptedColumnGap(uint64_t accepted_column_gap) {
		D_ASSERT(merge_set.empty());
		merge_set = std::set<ReadHead *, ReadHeadComparator>(ReadHeadComparator(accepted_column_gap));
	}

	void IndexReadHead(ReadHead *head, idx_t order) {
		if (head->size == 0) {
			return;
		}
		const auto start = head->location;
		const auto end = head->GetEnd();
		auto it = sorted_heads.lower_bound(start);
		bool overlaps = false;
		if (it != sorted_heads.end() && it->first < end) {
			overlaps = true;
		}
		if (!overlaps && it != sorted_heads.begin()) {
			auto prev_it = std::prev(it);
			if (prev_it->second.head->GetEnd() > start) {
				overlaps = true;
			}
		}
		if (overlaps) {
			overlapping_heads.push_back({head, order});
		} else {
			sorted_heads.emplace_hint(it, start, IndexedReadHead {head, order});
		}
	}

	// Add a read head to the prefetching list
	void AddReadHead(idx_t pos, uint64_t len, bool merge_buffers = true, bool absorb_cached_blocks = false) {
		// Attempt to merge with existing
		if (merge_buffers) {
			ReadHead new_read_head {pos, len};
			auto lookup_set = merge_set.find(&new_read_head);
			if (lookup_set != merge_set.end()) {
				auto existing_head = *lookup_set;
				auto old_location = existing_head->location;
				auto old_size = existing_head->size;
				auto new_start = MinValue<idx_t>(existing_head->location, new_read_head.location);
				auto new_end = MaxValue<idx_t>(existing_head->GetEnd(), new_read_head.GetEnd());
				auto new_length = new_end - new_start;
				if (old_size > 0) {
					auto it = sorted_heads.find(old_location);
					if (it != sorted_heads.end() && it->second.head == existing_head) {
						auto next_it = std::next(it);
						if (new_start == old_location && (next_it == sorted_heads.end() || next_it->first >= new_end)) {
							existing_head->size = new_length;
						} else {
							auto order = it->second.order;
							sorted_heads.erase(it);
							existing_head->location = new_start;
							existing_head->size = new_length;
							IndexReadHead(existing_head, order);
						}
					} else {
						existing_head->location = new_start;
						existing_head->size = new_length;
					}
				} else {
					idx_t order = 0;
					for (idx_t i = 0; i < read_heads.size(); i++) {
						if (read_heads[i].get() == existing_head) {
							order = i;
							break;
						}
					}
					existing_head->location = new_start;
					existing_head->size = new_length;
					IndexReadHead(existing_head, order);
				}
				if (absorb_cached_blocks) {
					existing_head->absorb_ranges.emplace_back(pos, len);
				}
				return;
			}
		}

		const idx_t order = read_heads.size();
		read_heads.push_back(make_shared_ptr<ReadHead>(pos, len));
		total_size += len;
		auto &read_head = *read_heads.back();
		if (absorb_cached_blocks) {
			read_head.absorb_ranges.emplace_back(pos, len);
		}

		if (merge_buffers) {
			merge_set.insert(&read_head);
		}
		IndexReadHead(&read_head, order);

		if (read_head.GetEnd() > file_size) {
			throw std::runtime_error("Prefetch registered for bytes outside file: " + file_handle.GetPath() +
			                         ", attempted range: [" + std::to_string(pos) + ", " +
			                         std::to_string(read_head.GetEnd()) + "), file size: " + std::to_string(file_size));
		}
	}

	// Add a read head whose bytes are already in memory; the caller keeps them alive while the head exists
	void AddFilledReadHead(idx_t pos, uint64_t len, const_data_ptr_t data) {
		const idx_t order = read_heads.size();
		read_heads.push_back(make_shared_ptr<ReadHead>(pos, len, data));
		IndexReadHead(read_heads.back().get(), order);
	}

	// Attach an immutable, fetched head without registering it for merging.
	void AddFetchedReadHead(shared_ptr<ReadHead> read_head) {
		const idx_t order = read_heads.size();
		read_heads.push_back(std::move(read_head));
		IndexReadHead(read_heads.back().get(), order);
	}

	void Clear() {
		read_heads.clear();
		merge_set.clear();
		sorted_heads.clear();
		overlapping_heads.clear();
	}

	// Returns the relevant read head
	ReadHead *GetReadHead(idx_t pos, idx_t len = 1) {
		optional_ptr<ReadHead> fetched_head;
		idx_t fetched_order = 0;
		optional_ptr<ReadHead> unfetched_head;
		idx_t unfetched_order = 0;

		auto consider = [&](const IndexedReadHead &entry) {
			auto *read_head = entry.head;
			if (pos >= read_head->location && pos < read_head->GetEnd() && len <= read_head->GetEnd() - pos) {
				// Filter and payload ranges can overlap: reuse fetched bytes before fetching another range,
				// preferring the most recently added matching read head on ties.
				if (read_head->HasBacking()) {
					if (!fetched_head || entry.order > fetched_order) {
						fetched_head = read_head;
						fetched_order = entry.order;
					}
				} else if (!fetched_head && (!unfetched_head || entry.order > unfetched_order)) {
					unfetched_head = read_head;
					unfetched_order = entry.order;
				}
			}
		};

		auto it = sorted_heads.upper_bound(pos);
		if (it != sorted_heads.begin()) {
			consider(std::prev(it)->second);
		}
		if (overlapping_heads.empty()) {
			return fetched_head ? fetched_head.get() : unfetched_head.get();
		}
		for (const auto &entry : overlapping_heads) {
			consider(entry);
		}
		return fetched_head ? fetched_head.get() : unfetched_head.get();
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
	static constexpr uint64_t PREFETCH_FALLBACK_BUFFERSIZE = 1000000;

	ThriftFileTransport(Context &context_p, CachingFileHandle &file_handle_p, bool prefetch_mode_p,
	                    uint64_t accepted_column_gap = ReadHeadComparator::DEFAULT_ACCEPTED_COLUMN_GAP)
	    : context(context_p), file_handle(file_handle_p), location(0),
	      ra_buffer(ReadAheadBuffer(file_handle, accepted_column_gap)), prefetch_mode(prefetch_mode_p) {
	}

	void SetAcceptedColumnGap(uint64_t accepted_column_gap) {
		ra_buffer.SetAcceptedColumnGap(accepted_column_gap);
	}

	// The accepted column gap currently used to coalesce adjacent ranges.
	uint64_t GetAcceptedColumnGap() const {
		return ra_buffer.merge_set.key_comp().accepted_column_gap;
	}

	uint32_t read(uint8_t *buf, uint32_t len) {
		auto prefetch_buffer = ra_buffer.GetReadHead(location, len);
		if (prefetch_buffer != nullptr && location - prefetch_buffer->location + len <= prefetch_buffer->size) {
			D_ASSERT(location - prefetch_buffer->location + len <= prefetch_buffer->size);

			if (!prefetch_buffer->IsMaterialized()) {
				prefetch_buffer->Fetch(file_handle);
			}
			memcpy(buf, prefetch_buffer->GetData() + location - prefetch_buffer->location, len);
		} else if (prefetch_mode && len < PREFETCH_FALLBACK_BUFFERSIZE && len > 0) {
			// Speculative prefetch must fit both the transport snapshot and the current file.
			const auto file_size = MinValue(GetSize(), file_handle.GetFileSize());
			if (location >= file_size) {
				file_handle.GetFileHandle()->Read(context, buf, len, location);
				location += len;
				return len;
			}
			Prefetch(location, MinValue<uint64_t>(PREFETCH_FALLBACK_BUFFERSIZE, file_size - location));
			auto prefetch_buffer_fallback = ra_buffer.GetReadHead(location, len);
			if (!prefetch_buffer_fallback ||
			    location - prefetch_buffer_fallback->location + len > prefetch_buffer_fallback->size) {
				file_handle.GetFileHandle()->Read(context, buf, len, location);
				location += len;
				return len;
			}
			memcpy(buf, prefetch_buffer_fallback->GetData() + location - prefetch_buffer_fallback->location, len);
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
		ra_buffer.AddFetchedReadHead(std::move(read_head));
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

	void ClearPrefetch() {
		ra_buffer.Clear();
	}

	void Skip(idx_t skip_count) {
		location += skip_count;
	}

	bool HasPrefetch() const {
		return !ra_buffer.read_heads.empty() || !ra_buffer.merge_set.empty();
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
	Context &context;

	CachingFileHandle &file_handle;
	idx_t location;

	// Multi-buffer prefetch
	ReadAheadBuffer ra_buffer;

	// Whether the prefetch mode is enabled. In this mode the DirectIO flag of the handle will be set and the parquet
	// reader will manage the read buffering.
	bool prefetch_mode;
};

} // namespace duckdb
