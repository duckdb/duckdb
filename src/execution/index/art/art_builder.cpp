#include "duckdb/execution/index/art/art_builder.hpp"

#include "duckdb/common/array.hpp"
#include "duckdb/execution/index/art/art_key.hpp"
#include "duckdb/execution/index/art/art_operator.hpp"
#include "duckdb/execution/index/art/leaf.hpp"
#include "duckdb/execution/index/art/node256.hpp"
#include "duckdb/execution/index/art/prefix_handle.hpp"

namespace duckdb {

ARTConflictType ARTBuilder::Build() {
	array<idx_t, Node256::CAPACITY + 1> child_starts;
	array<uint8_t, Node256::CAPACITY> bytes;
	unsafe_vector<uint8_t> child_bytes;
	unsafe_vector<NodePtr> child_ptrs;

	while (!s.empty()) {
		auto entry = s.back();
		s.pop_back();

		// Construct an internal node once all of its children have been built.
		if (entry.IsFinalize()) {
			D_ASSERT(child_bytes.size() >= entry.child_count);
			D_ASSERT(child_ptrs.size() >= entry.child_count);

			auto bytes_offset = child_bytes.size() - entry.child_count;
			auto ptrs_offset = child_ptrs.size() - entry.child_count;

			NodePtr node_ptr;
			array_ptr<const uint8_t> node_bytes(child_bytes.data() + bytes_offset, entry.child_count);
			array_ptr<const NodePtr> node_children(child_ptrs.data() + ptrs_offset, entry.child_count);
			NodePtr::New(art, node_ptr, node_bytes, node_children);

			child_bytes.resize(bytes_offset);
			child_ptrs.resize(ptrs_offset);

			auto prefix_length = entry.depth - entry.prefix_depth;
			if (prefix_length != 0) {
				auto chain = PrefixHandle::New(art, keys[entry.start], entry.prefix_depth, prefix_length);
				chain.tail.Child(art) = node_ptr;
				node_ptr = chain.root_ptr;
			}

			child_ptrs.push_back(node_ptr);
			continue;
		}

		D_ASSERT(entry.start < keys.size());
		D_ASSERT(entry.end < keys.size());
		D_ASSERT(entry.start <= entry.end);

		auto &start = keys[entry.start];
		auto &end = keys[entry.end];
		D_ASSERT(start.len != 0);
		D_ASSERT(entry.depth <= start.len);

		// Increment the depth until we reach a leaf or find a mismatching byte.
		auto prefix_depth = entry.depth;
		if (entry.start == entry.end) {
			entry.depth = start.len;
		} else {
			while (start.len != entry.depth && start.ByteMatches(end, entry.depth)) {
				entry.depth++;
			}
		}

		// True, if we reached a leaf: all bytes of start_key and end_key match.
		if (start.len == entry.depth) {
			// Get the number of row IDs in the leaf.
			auto row_id_count = entry.end - entry.start + 1;
			if (art.IsUnique() && row_id_count != 1) {
				for (auto &child_ptr : child_ptrs) {
					NodePtr::FreeTree(art, child_ptr);
				}
				return ARTConflictType::CONSTRAINT;
			}

			NodePtr node_ptr;
			if (row_id_count == 1) {
				Leaf::New(node_ptr, row_ids[entry.start].GetRowId());
			} else {
				// Loop and insert the row IDs.
				// We cannot iterate into the nested leaf with the builder
				// because row IDs are not sorted.
				for (idx_t i = entry.start; i < entry.start + row_id_count; i++) {
					ARTOperator::Insert(arena, art, node_ptr, row_ids[i], 0, row_ids[i], GateStatus::GATE_SET,
					                    DeleteIndexInfo(), IndexAppendMode::DEFAULT);
				}
				node_ptr.SetGateStatus(GateStatus::GATE_SET);
			}

			auto prefix_length = start.len - prefix_depth;
			if (prefix_length != 0) {
				auto chain = PrefixHandle::New(art, start, prefix_depth, prefix_length);
				chain.tail.Child(art) = node_ptr;
				node_ptr = chain.root_ptr;
			}

			child_ptrs.push_back(node_ptr);
			continue;
		}

		// Partition the sorted key range by the mismatching byte.
		child_starts[0] = entry.start;
		auto last_byte = start.data[entry.depth];
		bytes[0] = last_byte;
		idx_t child_count = 1;
		for (idx_t i = entry.start + 1; i <= entry.end; i++) {
			auto byte = keys[i].data[entry.depth];
			if (byte != last_byte) {
				if (byte < last_byte) {
					throw InternalException("ARTBuilder::Build received unsorted keys");
				}
				D_ASSERT(child_count < Node256::CAPACITY);
				child_starts[child_count] = i;
				bytes[child_count] = byte;
				last_byte = byte;
				child_count++;
			}
		}
		D_ASSERT(child_count >= 2);

		// Push Finalize before the children so it runs after them in post-order.
		child_bytes.insert(child_bytes.end(), bytes.data(), bytes.data() + child_count);
		s.push_back(NodeEntry::Finalize(entry.start, prefix_depth, entry.depth, child_count));
		child_starts[child_count] = entry.end + 1;
		for (idx_t i = child_count; i > 0; i--) {
			s.push_back(NodeEntry::Build(child_starts[i - 1], child_starts[i] - 1, entry.depth + 1));
		}
	}

	D_ASSERT(child_bytes.empty());
	D_ASSERT(child_ptrs.size() == 1 && child_ptrs[0].HasMetadata());
	*root_ptr = child_ptrs[0];
	return ARTConflictType::NO_CONFLICT;
}

} // namespace duckdb
