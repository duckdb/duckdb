#include "duckdb/execution/index/art/art_merger.hpp"
#include "duckdb/common/enum_util.hpp"

#include "duckdb/common/array.hpp"
#include "duckdb/common/swap.hpp"
#include "duckdb/execution/index/art/base_leaf.hpp"
#include "duckdb/execution/index/art/node256_leaf.hpp"
#include "duckdb/execution/index/art/const_prefix_handle.hpp"
#include "duckdb/execution/index/art/prefix_handle.hpp"
#include "duckdb/execution/index/art/base_node.hpp"
#include "duckdb/execution/index/art/node256.hpp"
#include "duckdb/execution/index/art/node48.hpp"
#include "duckdb/execution/index/art/leaf.hpp"
#include "duckdb/execution/index/art/art_key.hpp"
#include "duckdb/execution/index/art/art_operator.hpp"

namespace duckdb {

void ARTMerger::Init(NodePtr &left_ptr, const NodePtr right_ptr) {
	root_ptr = left_ptr;
	Emplace(left_ptr, NodePtr(), 0, right_ptr, GateStatus::GATE_NOT_SET, 0);
}

ARTConflictType ARTMerger::Merge() {
	while (!s.empty()) {
		// Copy the entry so we can pop it.
		auto entry = s.top();
		s.pop();

		// Pin the location of the left NodePtr for this step.
		auto left_ptr_handle = PinLeft(entry);
		auto &left_ptr = left_ptr_handle.Get();

		const auto left_type = left_ptr.GetType();
		const auto right_type = entry.right_ptr.GetType();

		// Early-out due to a constraint violation.
		// If right is LEAF_INLINED, then left is also LEAF_INLINED.
		const auto duplicate_key =
		    right_type == NType::LEAF_INLINED || entry.right_ptr.GetGateStatus() == GateStatus::GATE_SET;
		if (art.IsUnique() && duplicate_key) {
			return ARTConflictType::CONSTRAINT;
		}

		if (left_type == NType::LEAF_INLINED) {
			// Both left and right are inlined leaves.
			D_ASSERT(right_type == NType::LEAF_INLINED);
			Leaf::MergeInlined(arena, art, left_ptr, entry.right_ptr, entry.status, entry.depth);
			continue;
		}

		if (right_type == NType::LEAF_INLINED) {
			// Left is any node except LEAF_INLINED, right is LEAF_INLINED.
			auto result = MergeNodeAndInlined(left_ptr, entry);
			if (result != ARTConflictType::NO_CONFLICT) {
				return result;
			}
			continue;
		}

		if (entry.right_ptr.IsNestedLeaf()) {
			// Both left and right are nested leaves.
			D_ASSERT(left_ptr.IsNestedLeaf());
			MergeLeaves(left_ptr, entry);
			continue;
		}

		if (left_ptr.IsInternalNode() && entry.right_ptr.IsInternalNode()) {
			// Both left and right are internal nodes.
			MergeNodes(left_ptr, entry);
			continue;
		}

		D_ASSERT(right_type == NType::PREFIX);
		if (left_type == NType::PREFIX) {
			// Both left and right are prefixes.
			MergePrefixes(left_ptr, entry);
			continue;
		}
		// Left is a node, right is a PREFIX.
		MergeNodeAndPrefix(left_ptr, entry.right_ptr, entry.status, entry.depth);
	}

	// We exhausted the stack.
	return ARTConflictType::NO_CONFLICT;
}

void ARTMerger::Emplace(NodePtr &left_ptr, const NodePtr left_parent_ptr, const uint8_t left_byte, NodePtr right_ptr,
                        const GateStatus parent_status, const idx_t depth) {
	const auto left_type = left_ptr.GetType();
	const auto right_type = right_ptr.GetType();

	if (left_type == NType::LEAF_INLINED) {
		swap(left_ptr, right_ptr);
	} else if (left_type == NType::PREFIX && right_type != NType::LEAF_INLINED) {
		swap(left_ptr, right_ptr);
	}

	// left ONLY has GATE_SET, if it is the gate node.
	// When outside the gate, we propagate the parent_status (GATE_NOT_SET) and the depth.
	// When inside the gate, we already reset the depth, and we propagate the parent_status (GATE_SET).
	if (left_ptr.GetGateStatus() == GateStatus::GATE_NOT_SET) {
		s.emplace(left_parent_ptr, left_byte, right_ptr, parent_status, depth);
		return;
	}

	// Enter a gate.
	// Reset the depth.
	D_ASSERT(parent_status == GateStatus::GATE_NOT_SET);
	s.emplace(left_parent_ptr, left_byte, right_ptr, GateStatus::GATE_SET, 0);
}

NodePtrHandle ARTMerger::PinLeft(const NodeEntry &entry) {
	if (!entry.left_parent_ptr.HasMetadata()) {
		return NodePtrHandle::Unpinned(*root_ptr);
	}
	NodeHandle parent_handle(art, entry.left_parent_ptr);
	if (entry.left_parent_ptr.GetType() == NType::PREFIX) {
		return NodePtrHandle::PrefixChild(art, std::move(parent_handle));
	}
	D_ASSERT(entry.left_parent_ptr.IsInternalNode());
	auto child_ptr_handle = NodePtrHandle::Child(std::move(parent_handle), entry.left_byte);
	if (!child_ptr_handle) {
		throw InternalException("ARTMerger: no child at byte %d of the parent of a stack entry", entry.left_byte);
	}
	return std::move(*child_ptr_handle);
}

ARTConflictType ARTMerger::MergeNodeAndInlined(NodePtr &left_ptr, NodeEntry &entry) {
	D_ASSERT(entry.right_ptr.GetType() == NType::LEAF_INLINED);
	D_ASSERT(entry.status == GateStatus::GATE_SET);

	// We fall back to the ART insertion code.
	auto row_id_key = ARTKey::CreateARTKey<row_t>(arena, entry.right_ptr.GetRowId());
	return ARTOperator::Insert(arena, art, left_ptr, row_id_key, entry.depth, row_id_key, GateStatus::GATE_SET,
	                           DeleteIndexInfo(), IndexAppendMode::DEFAULT);
}

void ARTMerger::MergeLeaves(NodePtr &left_ptr, NodeEntry &entry) {
	D_ASSERT(left_ptr.IsNestedLeaf());
	D_ASSERT(entry.right_ptr.IsNestedLeaf());
	D_ASSERT(left_ptr.GetGateStatus() == GateStatus::GATE_NOT_SET);
	D_ASSERT(entry.right_ptr.GetGateStatus() == GateStatus::GATE_NOT_SET);

	// Merge the smaller leaf into the bigger leaf.
	if (left_ptr.GetType() < entry.right_ptr.GetType()) {
		swap(left_ptr, entry.right_ptr);
	}

	// Get the bytes of the right node.
	// Then, copy them into left.
	array<uint8_t, Node256Leaf::CAPACITY> bytes;
	auto byte_count = entry.right_ptr.GetBytes(art, array_ptr<uint8_t>(bytes.data(), bytes.size()));

	// FIXME: Obtain a reference to left once and
	// FIXME: handle the different node type combinations.
	for (idx_t i = 0; i < byte_count; i++) {
		NodePtr::InsertChild(art, left_ptr, bytes[i]);
	}
	NodePtr::FreeNode(art, entry.right_ptr);
}

namespace {

struct ChildBatch {
	array<uint8_t, Node48::CAPACITY> bytes;
	array<NodePtr, Node48::CAPACITY> children;
	idx_t count = 0;

	void Push(const uint8_t byte, const NodePtr child) {
		bytes[count] = byte;
		children[count] = child;
		count++;
	}

	array_ptr<const uint8_t> Bytes() const {
		return array_ptr<const uint8_t>(bytes.data(), count);
	}

	array_ptr<const NodePtr> Children() const {
		return array_ptr<const NodePtr>(children.data(), count);
	}
};

template <class NODE>
void ClassifyBaseNodeChildren(const NODE &left_node, const ChildBatch &right, ChildBatch &to_insert,
                              array<uint8_t, Node48::CAPACITY> &remaining, idx_t &remaining_count) {
	const auto left_count = left_node.GetCount();
	uint8_t left_idx = 0;
	for (idx_t i = 0; i < right.count; i++) {
		const auto byte = right.bytes[i];
		while (left_idx < left_count && left_node.GetKey(left_idx) < byte) {
			left_idx++;
		}
		if (left_idx < left_count && left_node.GetKey(left_idx) == byte) {
			remaining[remaining_count++] = UnsafeNumericCast<uint8_t>(i);
			left_idx++;
		} else {
			to_insert.Push(byte, right.children[i]);
		}
	}
}

template <class NODE>
void ClassifyIndexedChildren(const NODE &left_node, const ChildBatch &right, ChildBatch &to_insert,
                             array<uint8_t, Node48::CAPACITY> &remaining, idx_t &remaining_count) {
	for (idx_t i = 0; i < right.count; i++) {
		const auto byte = right.bytes[i];
		if (!NODE::GetChildNode(left_node, byte)) {
			to_insert.Push(byte, right.children[i]);
		} else {
			remaining[remaining_count++] = UnsafeNumericCast<uint8_t>(i);
		}
	}
}

} // namespace

idx_t ARTMerger::ExtractChildren(const NodePtr node_ptr, array_ptr<uint8_t> bytes, array_ptr<NodePtr> children) {
	const auto type = node_ptr.GetType();
	ConstNodeHandle handle(art, node_ptr);
	switch (type) {
	case NType::NODE_4:
		return handle.Get<Node4>().ExtractChildren(bytes, children);
	case NType::NODE_16:
		return handle.Get<Node16>().ExtractChildren(bytes, children);
	case NType::NODE_48:
		return handle.Get<Node48>().ExtractChildren(bytes, children);
	default:
		throw InternalException("invalid node type for ARTMerger::ExtractChildren: %s", EnumUtil::ToString(type));
	}
}

void ARTMerger::MergeNodes(NodePtr &left_ptr, NodeEntry &entry) {
	D_ASSERT(left_ptr.IsInternalNode());
	D_ASSERT(entry.right_ptr.IsInternalNode());

	// Merge the smaller node into the bigger node.
	if (left_ptr.GetType() < entry.right_ptr.GetType()) {
		swap(left_ptr, entry.right_ptr);
	}

	// Merging two Node256 nodes never grows left, so merge directly under a single pin each.
	if (entry.right_ptr.GetType() == NType::NODE_256) {
		D_ASSERT(left_ptr.GetType() == NType::NODE_256);
		{
			NodeHandle left_handle(art, left_ptr);
			ConstNodeHandle right_handle(art, entry.right_ptr);
			left_handle.Get<Node256>().Merge(
			    right_handle.Get<Node256>(), [&](NodePtr &left_child, const uint8_t byte, const NodePtr right_child) {
				    Emplace(left_child, left_ptr, byte, right_child, entry.status, entry.depth + 1);
			    });
		}
		NodePtr::FreeNode(art, entry.right_ptr);
		return;
	}

	// Right is at most Node48, so its children fit in fixed stack arrays in ascending byte order.
	ChildBatch right;
	right.count = ExtractChildren(entry.right_ptr, array_ptr<uint8_t>(right.bytes.data(), right.bytes.size()),
	                              array_ptr<NodePtr>(right.children.data(), right.children.size()));
	NodePtr::FreeNode(art, entry.right_ptr);

	ChildBatch to_insert;
	array<uint8_t, Node48::CAPACITY> remaining;
	idx_t remaining_count = 0;

	// Pin left once to classify right's children, batch-insert non-colliding ones, and emplace collisions.
	NodeHandle left_handle(art, left_ptr);
	switch (left_ptr.GetType()) {
	case NType::NODE_4:
		ClassifyBaseNodeChildren(left_handle.Get<Node4>(), right, to_insert, remaining, remaining_count);
		break;
	case NType::NODE_16:
		ClassifyBaseNodeChildren(left_handle.Get<Node16>(), right, to_insert, remaining, remaining_count);
		break;
	case NType::NODE_48:
		ClassifyIndexedChildren(left_handle.Get<Node48>(), right, to_insert, remaining, remaining_count);
		break;
	case NType::NODE_256:
		ClassifyIndexedChildren(left_handle.Get<Node256>(), right, to_insert, remaining, remaining_count);
		break;
	default:
		throw InternalException("invalid node type for ARTMerger::MergeNodes: %s",
		                        EnumUtil::ToString(left_ptr.GetType()));
	}

	if (to_insert.count > 0) {
		NodePtr::InsertChildren(art, left_ptr, left_handle, to_insert.Bytes(), to_insert.Children());
	}

	// Emplace all remaining children under the live pin on the final left node.
	for (idx_t i = 0; i < remaining_count; i++) {
		const auto idx = remaining[i];
		const auto byte = right.bytes[idx];
		auto child_ptr = NodePtr::GetChildMutable(left_handle, byte);
		D_ASSERT(child_ptr);
		Emplace(*child_ptr, left_ptr, byte, right.children[idx], entry.status, entry.depth + 1);
	}
}

void ARTMerger::MergeNodeAndPrefix(NodePtr &node_ptr, NodePtr &prefix_ptr, const GateStatus parent_status,
                                   const idx_t parent_depth, const uint8_t pos) {
	D_ASSERT(node_ptr.IsInternalNode());
	D_ASSERT(prefix_ptr.GetType() == NType::PREFIX);

	const auto byte = ConstPrefixHandle(art, prefix_ptr).GetByte(pos);
	// Reduce the prefix to the bytes after pos.
	PrefixHandle::Reduce(art, prefix_ptr, pos);

	{
		// Get the child at the prefix byte, or nullptr, if there is no child.
		NodeHandle node_handle(art, node_ptr);
		auto child_ptr = NodePtr::GetChildMutable(node_handle, byte);
		if (child_ptr) {
			// Iterate on the child and the remaining prefix.
			// The node does not grow, so the entry can store it as its parent.
			Emplace(*child_ptr, node_ptr, byte, prefix_ptr, parent_status, parent_depth + 1);
			return;
		}
	}

	// There is no child at this prefix byte,
	// so we can insert the remaining prefix and are done.
	NodePtr::InsertChild(art, node_ptr, byte, prefix_ptr);
	prefix_ptr.Clear();
}

void ARTMerger::MergeNodeAndPrefix(NodePtr &node_ptr, NodePtr &prefix_ptr, const GateStatus parent_status,
                                   const idx_t parent_depth) {
	D_ASSERT(node_ptr.IsInternalNode());
	D_ASSERT(prefix_ptr.GetType() == NType::PREFIX);

	MergeNodeAndPrefix(node_ptr, prefix_ptr, parent_status, parent_depth, 0);
}

void ARTMerger::MergePrefixes(NodePtr &left_ptr, NodeEntry &entry) {
	D_ASSERT(left_ptr.GetType() == NType::PREFIX);
	D_ASSERT(entry.right_ptr.GetType() == NType::PREFIX);

	// We traverse prefixes until we
	// Case 1: find a position where they differ.
	// Case 2: find that they are the same.
	// Case 3: find that one prefix contains the other.

	// Until we reach one of these cases, we keep reducing
	// the right prefix (and freeing the fully reduced nodes).
	// We can do so because up to any of these three cases,
	// the prefixes are the same. That means, we only need to keep
	// one of them around.

	uint8_t l_count;
	uint8_t r_count;
	uint8_t max_count;
	optional_idx pos;
	uint8_t l_byte = 0;
	uint8_t r_byte = 0;
	NodePtr r_child_ptr;
	{
		// Release the pins before Split, Reduce, or FreeNode change the prefixes.
		ConstPrefixHandle l_prefix(art, left_ptr);
		ConstPrefixHandle r_prefix(art, entry.right_ptr);
		l_count = l_prefix.GetCount(art);
		r_count = r_prefix.GetCount(art);
		r_child_ptr = r_prefix.Child(art);

		// Find a byte at pos where the prefixes differ.
		// If they match up to max_count, then pos stays invalid.
		max_count = MinValue(l_count, r_count);
		for (idx_t i = 0; i < max_count; i++) {
			if (l_prefix.GetByte(i) != r_prefix.GetByte(i)) {
				pos = i;
				l_byte = l_prefix.GetByte(i);
				r_byte = r_prefix.GetByte(i);
				break;
			}
		}
	}

	if (pos.IsValid()) {
		// The prefixes differ at pos.
		// We split the left prefix, and reduce the right prefix.
		// Then, we insert both remainders into a new Node4.
		// Then, we are done.
		const auto split_pos = UnsafeNumericCast<uint8_t>(pos.GetIndex());

		// Split and reduce.
		NodePtr branching_node4_ptr;
		Node4::New(art, branching_node4_ptr);
		auto l_child_ptr = PrefixHandle::Split(art, left_ptr, branching_node4_ptr, split_pos);
		PrefixHandle::Reduce(art, entry.right_ptr, split_pos);

		Node4::InsertChild(art, branching_node4_ptr, l_byte, l_child_ptr);
		Node4::InsertChild(art, branching_node4_ptr, r_byte, entry.right_ptr);
		entry.right_ptr.Clear();
		return;
	}

	if (l_count == r_count) {
		// The prefixes match.
		// Free the right prefix, but keep the reference to its child alive.
		// Then, iterate on the left and right (reduced) child.
		NodePtr::FreeNode(art, entry.right_ptr);
		entry.right_ptr = r_child_ptr;

		auto depth = entry.depth + l_count;
		auto l_child_ptr_handle = NodePtrHandle::PrefixChild(art, NodeHandle(art, left_ptr));
		Emplace(l_child_ptr_handle.Get(), left_ptr, 0, entry.right_ptr, entry.status, depth);
		return;
	}

	// Ensure that left_ptr is the exhausted prefix.
	if (r_count == max_count) {
		swap(left_ptr, entry.right_ptr);
	}

	auto l_child_ptr_handle = NodePtrHandle::PrefixChild(art, NodeHandle(art, left_ptr));
	if (l_child_ptr_handle.Get().GetType() == NType::PREFIX) {
		// The exhausted prefix continues with another prefix node: strip the matched bytes from right_ptr
		// and continue merging the two prefix chains.
		D_ASSERT(l_child_ptr_handle.Get().GetGateStatus() == GateStatus::GATE_NOT_SET);
		D_ASSERT(max_count > 0);
		PrefixHandle::Reduce(art, entry.right_ptr, UnsafeNumericCast<idx_t>(max_count - 1));
		Emplace(l_child_ptr_handle.Get(), left_ptr, 0, entry.right_ptr, entry.status, entry.depth + max_count);
		return;
	}

	// max_count indexes the byte after the exhausted prefix in a child node.
	MergeNodeAndPrefix(l_child_ptr_handle.Get(), entry.right_ptr, entry.status, entry.depth + max_count, max_count);
}

} // namespace duckdb
