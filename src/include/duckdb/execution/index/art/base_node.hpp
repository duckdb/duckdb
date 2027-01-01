//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/execution/index/art/base_node.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/execution/index/fixed_size_allocator.hpp"
#include "duckdb/execution/index/art/art.hpp"
#include "duckdb/execution/index/art/node.hpp"

namespace duckdb {

template <uint8_t CAPACITY, NType NODE_TYPE>
class BaseNode {
	friend class Node4;
	friend class Node16;
	friend class Node48;

public:
	static constexpr NType TYPE = NODE_TYPE;

	BaseNode() = delete;
	BaseNode(const BaseNode &) = delete;
	BaseNode &operator=(const BaseNode &) = delete;

private:
	uint8_t count;
	uint8_t key[CAPACITY];
	NodePtr children[CAPACITY];

public:
	//! Get a new BaseNode handle and initialize the base node.
	static NodeHandle New(ART &art, NodePtr &node_ptr) {
		node_ptr = NodePtr::GetAllocator(art, TYPE).New();
		node_ptr.SetMetadata(static_cast<uint8_t>(TYPE));

		NodeHandle handle(art, node_ptr);
		auto &n = handle.Get<BaseNode>();

		// Reset the node (count).
		n.count = 0;
		// Zero-initialize the node.
		for (uint8_t i = 0; i < CAPACITY; i++) {
			n.key[i] = 0;
			n.children[i].Clear();
		}

		return handle;
	}

	//! Get the child node at byte, if it exists.
	static OptionalNodePtr GetChildNode(const BaseNode &n, const uint8_t byte) {
		for (uint8_t i = 0; i < n.count; i++) {
			if (n.key[i] == byte) {
				if (!n.children[i].HasMetadata()) {
					throw InternalException("empty child i = %d for byte %d in BaseNode::GetChildNode", i, byte);
				}
				return n.children[i];
			}
		}
		return OptionalNodePtr();
	}

	//! Get the first child node >= byte, if it exists, and update byte.
	static OptionalNodePtr GetNextChildNode(const BaseNode &n, uint8_t &byte) {
		for (uint8_t i = 0; i < n.count; i++) {
			if (n.key[i] >= byte) {
				if (!n.children[i].HasMetadata()) {
					throw InternalException("empty child i = %d for byte %d in BaseNode::GetNextChildNode", i,
					                        n.key[i]);
				}
				byte = n.key[i];
				return n.children[i];
			}
		}
		return OptionalNodePtr();
	}

	//! Get the child at byte.
	static unsafe_optional_ptr<NodePtr> GetChild(BaseNode &n, const uint8_t byte, const bool unsafe = false) {
		for (uint8_t i = 0; i < n.count; i++) {
			if (n.key[i] == byte) {
				if (!unsafe && !n.children[i].HasMetadata()) {
					throw InternalException("empty child i = %d for byte %d in BaseNode::GetChild", i, byte);
				}
				return &n.children[i];
			}
		}
		return nullptr;
	}

	uint8_t GetCount() const {
		return count;
	}

	uint8_t GetKey(const uint8_t idx) const {
		D_ASSERT(idx < count);
		return key[idx];
	}

	//! Copies the bytes and their respective children in ascending byte order, and returns their count.
	idx_t ExtractChildren(array_ptr<uint8_t> bytes, array_ptr<NodePtr> children_out) const {
		D_ASSERT(bytes.size() >= count && children_out.size() >= count);
		for (uint8_t i = 0; i < count; i++) {
			bytes[i] = key[i];
			children_out[i] = children[i];
		}
		return count;
	}

	//! Inserts sorted, non-existing children in place when capacity is sufficient.
	static void InsertChildren(BaseNode &n, const array_ptr<const uint8_t> bytes,
	                           const array_ptr<const NodePtr> new_children) {
		D_ASSERT(bytes.size() == new_children.size());
		D_ASSERT(n.count + bytes.size() <= CAPACITY);
#ifdef D_ASSERT_IS_ENABLED
		for (idx_t i = 1; i < bytes.size(); i++) {
			D_ASSERT(bytes[i - 1] < bytes[i]);
		}
		for (idx_t i = 0; i < new_children.size(); i++) {
			D_ASSERT(new_children[i].HasMetadata());
		}
#endif

		// Reverse two-pointer merge of sorted existing keys and sorted incoming bytes.
		idx_t left_idx = n.count;
		idx_t right_idx = bytes.size();
		idx_t out_idx = left_idx + right_idx;
		n.count = UnsafeNumericCast<uint8_t>(out_idx);

		while (left_idx > 0 && right_idx > 0) {
			D_ASSERT(n.key[left_idx - 1] != bytes[right_idx - 1]);
			if (n.key[left_idx - 1] > bytes[right_idx - 1]) {
				left_idx--;
				out_idx--;
				n.key[out_idx] = n.key[left_idx];
				n.children[out_idx] = n.children[left_idx];
			} else {
				right_idx--;
				out_idx--;
				n.key[out_idx] = bytes[right_idx];
				n.children[out_idx] = new_children[right_idx];
			}
		}
		while (right_idx > 0) {
			right_idx--;
			out_idx--;
			n.key[out_idx] = bytes[right_idx];
			n.children[out_idx] = new_children[right_idx];
		}
	}

public:
	template <class F>
	static void Iterator(BaseNode<CAPACITY, TYPE> &n, F &&lambda) {
		for (uint8_t i = 0; i < n.count; i++) {
			lambda(n.children[i]);
		}
	}

	template <class F>
	static void Iterator(const BaseNode<CAPACITY, TYPE> &n, F &&lambda) {
		for (uint8_t i = 0; i < n.count; i++) {
			lambda(n.children[i]);
		}
	}

private:
	static void InsertChildInternal(BaseNode &n, const uint8_t byte, const NodePtr child_ptr);
	static NodeHandle DeleteChildInternal(ART &art, NodePtr &node_ptr, const uint8_t byte);
};

//! Node4 holds up to four children sorted by their key byte.
class Node4 : public BaseNode<4, NType::NODE_4> {
	friend class Node16;

public:
	static constexpr NType NODE_4 = NType::NODE_4;
	static constexpr uint8_t CAPACITY = 4;

public:
	//! Insert a child at byte.
	static void InsertChild(ART &art, NodePtr &node_ptr, const uint8_t byte, const NodePtr child_ptr);
	//! Delete the child at byte.
	static void DeleteChild(ART &art, NodePtrHandle node_ptr_handle, NodePtr &parent_ptr, const uint8_t byte,
	                        const GateStatus status);

private:
	static void ShrinkNode16(ART &art, NodePtr &node4_ptr, NodePtr &node16_ptr);
};

class Node16 : public BaseNode<16, NType::NODE_16> {
	friend class Node4;
	friend class Node48;

public:
	static constexpr NType NODE_16 = NType::NODE_16;
	static constexpr uint8_t CAPACITY = 16;

public:
	//! Insert a child at byte.
	static void InsertChild(ART &art, NodePtr &node_ptr, const uint8_t byte, const NodePtr child_ptr);
	//! Delete the child at byte.
	static void DeleteChild(ART &art, NodePtr &node_ptr, const uint8_t byte);

private:
	static void GrowNode4(ART &art, NodePtr &node16_ptr, NodePtr &node4_ptr);
	//! We shrink at < Node48::SHRINK_THRESHOLD.
	static void ShrinkNode48(ART &art, NodePtr &node16_ptr, NodePtr &node48_ptr);
};

} // namespace duckdb
