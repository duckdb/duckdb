#include "duckdb/execution/index/art/base_leaf.hpp"

#include "duckdb/execution/index/art/art_key.hpp"
#include "duckdb/execution/index/art/base_node.hpp"
#include "duckdb/execution/index/art/leaf.hpp"
#include "duckdb/execution/index/art/prefix_handle.hpp"
#include "duckdb/execution/index/art/node256_leaf.hpp"

namespace duckdb {

//===--------------------------------------------------------------------===//
// BaseLeaf
//===--------------------------------------------------------------------===//

template <uint8_t CAPACITY, NType NODE_TYPE>
void BaseLeaf<CAPACITY, NODE_TYPE>::InsertByteInternal(BaseLeaf &n, const uint8_t byte) {
	// Still space. Insert the child.
	D_ASSERT(n.count < CAPACITY);
	uint8_t child_pos = 0;
	while (child_pos < n.count && n.key[child_pos] < byte) {
		child_pos++;
	}
	D_ASSERT(child_pos == n.count || n.key[child_pos] != byte);

	// Move children backwards to make space.
	for (uint8_t i = n.count; i > child_pos; i--) {
		n.key[i] = n.key[i - 1];
	}

	n.key[child_pos] = byte;
	n.count++;
}

template <uint8_t CAPACITY, NType NODE_TYPE>
void BaseLeaf<CAPACITY, NODE_TYPE>::InsertBytesInternal(BaseLeaf &n, const array_ptr<const uint8_t> bytes) {
	D_ASSERT(n.count + bytes.size() <= CAPACITY);
	for (idx_t i = 0; i < bytes.size(); i++) {
		InsertByteInternal(n, bytes[i]);
	}
}

template <uint8_t CAPACITY, NType NODE_TYPE>
NodeHandle BaseLeaf<CAPACITY, NODE_TYPE>::DeleteByteInternal(ART &art, NodePtr &node_ptr, const uint8_t byte) {
	NodeHandle handle(art, node_ptr);
	auto &n = handle.Get<BaseLeaf<CAPACITY, NODE_TYPE>>();
	uint8_t child_pos = 0;

	for (; child_pos < n.count; child_pos++) {
		if (n.key[child_pos] == byte) {
			break;
		}
	}
	n.count--;

	// Possibly move children backwards.
	for (uint8_t i = child_pos; i < n.count; i++) {
		n.key[i] = n.key[i + 1];
	}
	return handle;
}

//===--------------------------------------------------------------------===//
// Node7Leaf
//===--------------------------------------------------------------------===//

void Node7Leaf::InsertByte(ART &art, NodePtr &node_ptr, const uint8_t byte) {
	{
		NodeHandle handle(art, node_ptr);
		auto &n7 = handle.Get<Node7Leaf>();

		if (n7.count != CAPACITY) {
			InsertByteInternal(n7, byte);
			return;
		}
	}
	// The node is full. Grow to Node15.
	auto node7_leaf_ptr = node_ptr;
	Node15Leaf::GrowNode7Leaf(art, node_ptr, node7_leaf_ptr);
	Node15Leaf::InsertByte(art, node_ptr, byte);
}

void Node7Leaf::InsertBytes(ART &art, NodePtr &node_ptr, const array_ptr<const uint8_t> bytes) {
	if (bytes.empty()) {
		return;
	}
	NodePtr old_ptr;
	{
		NodeHandle n7_handle(art, node_ptr);
		auto &n7 = n7_handle.Get<Node7Leaf>();
		const auto total = n7.count + bytes.size();
		if (total <= CAPACITY) {
			InsertBytesInternal(n7, bytes);
			return;
		}
		old_ptr = node_ptr;
		if (total <= Node15Leaf::CAPACITY) {
			auto n15_handle = Node15Leaf::New(art, node_ptr);
			node_ptr.SetGateStatus(old_ptr.GetGateStatus());
			auto &n15 = n15_handle.Get<Node15Leaf>();
			n15.count = n7.count;
			for (uint8_t i = 0; i < n7.count; i++) {
				n15.key[i] = n7.key[i];
			}
			Node15Leaf::InsertBytesInternal(n15, bytes);
		} else {
			auto n256_handle = Node256Leaf::New(art, node_ptr);
			node_ptr.SetGateStatus(old_ptr.GetGateStatus());
			auto &n256 = n256_handle.Get<Node256Leaf>();
			n256.InsertBytes(array_ptr<const uint8_t>(n7.key, n7.count));
			n256.InsertBytes(bytes);
		}
	}
	NodePtr::FreeNode(art, old_ptr);
}

void Node7Leaf::DeleteByte(ART &art, NodePtrHandle node_ptr_handle, NodePtr &parent_ptr, const uint8_t byte,
                           const ARTKey &row_id) {
	idx_t remainder;
	{
		auto n7_handle = DeleteByteInternal(art, node_ptr_handle.Get(), byte);
		auto &n7 = n7_handle.Get<Node7Leaf>();

		if (n7.count != 1) {
			return;
		}

		// Compress one-way nodes.
		D_ASSERT(node_ptr_handle.Get().GetGateStatus() == GateStatus::GATE_NOT_SET);

		// Get the remaining row ID.
		remainder = UnsafeNumericCast<idx_t>(row_id.GetRowId()) & AND_LAST_BYTE;
		remainder |= UnsafeNumericCast<idx_t>(n7.key[0]);
	}
	// Free the prefix (nodes) and inline the remainder.
	if (parent_ptr.GetType() == NType::PREFIX) {
		// The freed prefix chain stores the node's NodePtr: release its pin first.
		node_ptr_handle.Release();
		NodePtr::FreeTree(art, parent_ptr);
		Leaf::New(parent_ptr, UnsafeNumericCast<row_t>(remainder));
		return;
	}
	// Free the Node7Leaf and inline the remainder.
	NodePtr::FreeNode(art, node_ptr_handle.Get());
	Leaf::New(node_ptr_handle.Get(), UnsafeNumericCast<row_t>(remainder));
}

void Node7Leaf::ShrinkNode15Leaf(ART &art, NodePtr &node7_leaf_ptr, NodePtr &node15_leaf_ptr) {
	{
		auto n7_handle = New(art, node7_leaf_ptr);
		auto &n7 = n7_handle.Get<Node7Leaf>();

		NodeHandle n15_handle(art, node15_leaf_ptr);
		auto &n15 = n15_handle.Get<Node15Leaf>();

		node7_leaf_ptr.SetGateStatus(node15_leaf_ptr.GetGateStatus());

		n7.count = n15.count;
		for (uint8_t i = 0; i < n15.count; i++) {
			n7.key[i] = n15.key[i];
		}
	}
	NodePtr::FreeNode(art, node15_leaf_ptr);
}

//===--------------------------------------------------------------------===//
// Node15Leaf
//===--------------------------------------------------------------------===//

void Node15Leaf::InsertByte(ART &art, NodePtr &node_ptr, const uint8_t byte) {
	{
		NodeHandle n15_handle(art, node_ptr);
		auto &n15 = n15_handle.Get<Node15Leaf>();
		if (n15.count != CAPACITY) {
			InsertByteInternal(n15, byte);
			return;
		}
	}
	auto node15_leaf_ptr = node_ptr;
	Node256Leaf::GrowNode15Leaf(art, node_ptr, node15_leaf_ptr);
	Node256Leaf::InsertByte(art, node_ptr, byte);
}

void Node15Leaf::InsertBytes(ART &art, NodePtr &node_ptr, const array_ptr<const uint8_t> bytes) {
	if (bytes.empty()) {
		return;
	}
	NodePtr old_ptr;
	{
		NodeHandle n15_handle(art, node_ptr);
		auto &n15 = n15_handle.Get<Node15Leaf>();
		if (n15.count + bytes.size() <= CAPACITY) {
			InsertBytesInternal(n15, bytes);
			return;
		}
		old_ptr = node_ptr;
		auto n256_handle = Node256Leaf::New(art, node_ptr);
		node_ptr.SetGateStatus(old_ptr.GetGateStatus());
		auto &n256 = n256_handle.Get<Node256Leaf>();
		n256.InsertBytes(array_ptr<const uint8_t>(n15.key, n15.count));
		n256.InsertBytes(bytes);
	}
	NodePtr::FreeNode(art, old_ptr);
}

void Node15Leaf::DeleteByte(ART &art, NodePtr &node_ptr, const uint8_t byte) {
	{
		auto n15_handle = DeleteByteInternal(art, node_ptr, byte);
		auto &n15 = n15_handle.Get<Node15Leaf>();
		if (n15.count >= Node7Leaf::CAPACITY) {
			return;
		}
	}
	auto node15_leaf_ptr = node_ptr;
	Node7Leaf::ShrinkNode15Leaf(art, node_ptr, node15_leaf_ptr);
}

void Node15Leaf::GrowNode7Leaf(ART &art, NodePtr &node15_leaf_ptr, NodePtr &node7_leaf_ptr) {
	{
		NodeHandle n7_handle(art, node7_leaf_ptr);
		auto &n7 = n7_handle.Get<Node7Leaf>();

		auto n15_handle = New(art, node15_leaf_ptr);
		auto &n15 = n15_handle.Get<Node15Leaf>();
		node15_leaf_ptr.SetGateStatus(node7_leaf_ptr.GetGateStatus());

		n15.count = n7.count;
		for (uint8_t i = 0; i < n7.count; i++) {
			n15.key[i] = n7.key[i];
		}
	}
	NodePtr::FreeNode(art, node7_leaf_ptr);
}

void Node15Leaf::ShrinkNode256Leaf(ART &art, NodePtr &node15_leaf_ptr, NodePtr &node256_leaf_ptr) {
	{
		auto n15_handle = New(art, node15_leaf_ptr);
		auto &n15 = n15_handle.Get<Node15Leaf>();

		NodeHandle n256_handle(art, node256_leaf_ptr);
		auto &n256 = n256_handle.Get<Node256Leaf>();

		node15_leaf_ptr.SetGateStatus(node256_leaf_ptr.GetGateStatus());

		D_ASSERT(n256.count <= Node15Leaf::CAPACITY);
		n15.count = UnsafeNumericCast<uint8_t>(n256.GetBytes(array_ptr<uint8_t>(n15.key, Node15Leaf::CAPACITY)));
	}
	NodePtr::FreeNode(art, node256_leaf_ptr);
}

} // namespace duckdb
