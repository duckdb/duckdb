#include "duckdb/execution/index/art/node256_leaf.hpp"

#include "duckdb/common/bit_utils.hpp"
#include "duckdb/execution/index/art/base_leaf.hpp"
#include "duckdb/execution/index/art/node48.hpp"

namespace duckdb {

NodeHandle Node256Leaf::New(ART &art, NodePtr &node_ptr) {
	node_ptr = NodePtr::GetAllocator(art, NODE_256_LEAF).New();
	node_ptr.SetMetadata(static_cast<uint8_t>(NODE_256_LEAF));

	NodeHandle handle(art, node_ptr);
	auto &n = handle.Get<Node256Leaf>();

	n.count = 0;
	ValidityMask mask(&n.mask[0], Node256::CAPACITY);
	mask.SetAllInvalid(CAPACITY);

	return handle;
}

void Node256Leaf::InsertByte(ART &art, NodePtr &node_ptr, const uint8_t byte) {
	NodeHandle handle(art, node_ptr);
	auto &n = handle.Get<Node256Leaf>();

	n.count++;
	ValidityMask mask(&n.mask[0], Node256::CAPACITY);
	mask.SetValid(byte);
}

void Node256Leaf::InsertBytes(ART &art, NodePtr &node_ptr, const array_ptr<const uint8_t> bytes) {
	if (bytes.empty()) {
		return;
	}
	NodeHandle handle(art, node_ptr);
	handle.Get<Node256Leaf>().InsertBytes(bytes);
}

void Node256Leaf::DeleteByte(ART &art, NodePtr &node_ptr, const uint8_t byte) {
	{
		NodeHandle handle(art, node_ptr);
		auto &n = handle.Get<Node256Leaf>();

		n.count--;
		ValidityMask mask(&n.mask[0], Node256::CAPACITY);
		mask.SetInvalid(byte);

		if (n.count > Node48::SHRINK_THRESHOLD) {
			return;
		}
	}
	// Shrink node to Node15.
	auto node256_leaf_ptr = node_ptr;
	Node15Leaf::ShrinkNode256Leaf(art, node_ptr, node256_leaf_ptr);
}

bool Node256Leaf::HasByte(const uint8_t byte) const {
	idx_t entry_idx = 0;
	idx_t idx_in_entry = 0;
	ValidityMask::GetEntryIndex(byte, entry_idx, idx_in_entry);
	return ValidityMask::RowIsValid(mask[entry_idx], idx_in_entry);
}

idx_t Node256Leaf::GetBytes(array_ptr<uint8_t> bytes) const {
	D_ASSERT(bytes.size() >= count);
	constexpr idx_t ENTRY_COUNT = CAPACITY / ValidityMask::BITS_PER_VALUE;
	idx_t ptr_idx = 0;
	for (idx_t entry_idx = 0; entry_idx < ENTRY_COUNT; entry_idx++) {
		auto bits = mask[entry_idx];
		const auto base = entry_idx * ValidityMask::BITS_PER_VALUE;
		if (bits == ValidityMask::ValidityBuffer::MAX_ENTRY) {
			for (idx_t j = 0; j < ValidityMask::BITS_PER_VALUE; j++) {
				bytes[ptr_idx++] = UnsafeNumericCast<uint8_t>(base + j);
			}
			continue;
		}
		while (bits != 0) {
			const auto bit = CountZeros<validity_t>::Trailing(bits);
			bytes[ptr_idx++] = UnsafeNumericCast<uint8_t>(base + bit);
			bits &= bits - 1;
		}
	}
	D_ASSERT(ptr_idx == count);
	return ptr_idx;
}

void Node256Leaf::InsertBytes(const array_ptr<const uint8_t> bytes) {
	D_ASSERT(count + bytes.size() <= CAPACITY);
	ValidityMask validity_mask(&mask[0], CAPACITY);
	for (idx_t i = 0; i < bytes.size(); i++) {
		const auto byte = bytes[i];
		D_ASSERT(!validity_mask.RowIsValidUnsafe(byte));
		validity_mask.SetValidUnsafe(byte);
	}
	count = UnsafeNumericCast<uint16_t>(count + bytes.size());
}

void Node256Leaf::Merge(const Node256Leaf &other) {
	D_ASSERT(count + other.count <= CAPACITY);
	constexpr idx_t ENTRY_COUNT = CAPACITY / ValidityMask::BITS_PER_VALUE;
	for (idx_t i = 0; i < ENTRY_COUNT; i++) {
		D_ASSERT((mask[i] & other.mask[i]) == 0);
		mask[i] |= other.mask[i];
	}
	count = UnsafeNumericCast<uint16_t>(count + other.count);
}

void Node256Leaf::GrowNode15Leaf(ART &art, NodePtr &node256_leaf_ptr, NodePtr &node15_leaf_ptr,
                                 const array_ptr<const uint8_t> bytes) {
	{
		NodeHandle n15_handle(art, node15_leaf_ptr);
		auto &n15 = n15_handle.Get<Node15Leaf>();

		auto n256_handle = New(art, node256_leaf_ptr);
		auto &n256 = n256_handle.Get<Node256Leaf>();
		node256_leaf_ptr.SetGateStatus(node15_leaf_ptr.GetGateStatus());

		n256.InsertBytes(array_ptr<const uint8_t>(n15.key, n15.count));
		n256.InsertBytes(bytes);
	}
	NodePtr::FreeNode(art, node15_leaf_ptr);
}

} // namespace duckdb
