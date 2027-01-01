#include "duckdb/execution/index/art/prefix_handle.hpp"

#include "duckdb/execution/index/art/art.hpp"
#include "duckdb/execution/index/art/art_key.hpp"
#include "duckdb/execution/index/art/const_prefix_handle.hpp"
#include "duckdb/execution/index/art/leaf.hpp"
#include "duckdb/execution/index/art/node.hpp"

namespace duckdb {

PrefixHandle PrefixHandle::NewInternal(ART &art, NodePtr &node_ptr, const_data_ptr_t data, const uint8_t count,
                                       const idx_t offset) {
	node_ptr = NodePtr::GetAllocator(art, PREFIX).New();
	node_ptr.SetMetadata(static_cast<uint8_t>(PREFIX));

	PrefixHandle prefix(NodeHandle(art, node_ptr));
	prefix.SetCount(art, count);
	if (data) {
		D_ASSERT(count);
		memcpy(prefix.Data(), data + offset, count);
	}
	prefix.Child(art).Clear();
	return prefix;
}

PrefixChain PrefixHandle::New(ART &art, const ARTKey &key, const idx_t depth, const idx_t count) {
	D_ASSERT(count > 0);

	NodePtr root_ptr;
	auto root_count = UnsafeNumericCast<uint8_t>(MinValue<idx_t>(art.PrefixCount(), count));
	auto prefix_handle = NewInternal(art, root_ptr, key.data, root_count, depth);
	auto tail_handle = std::move(prefix_handle);

	idx_t offset = root_count;
	while (offset < count) {
		auto this_count = UnsafeNumericCast<uint8_t>(MinValue<idx_t>(art.PrefixCount(), count - offset));
		auto next_handle = NewInternal(art, tail_handle.Child(art), key.data, this_count, depth + offset);
		tail_handle = std::move(next_handle);

		offset += this_count;
	}
	return {root_ptr, std::move(tail_handle)};
}

PrefixHandle PrefixHandle::AppendByte(ART &art, PrefixHandle prefix, const uint8_t byte) {
	const auto count = prefix.GetCount(art);
	if (count != art.PrefixCount()) {
		prefix.SetByte(count, byte);
		prefix.SetCount(art, UnsafeNumericCast<uint8_t>(count + 1));
		return prefix;
	}

	return NewInternal(art, prefix.Child(art), &byte, 1, 0);
}

void PrefixHandle::Append(ART &art, PrefixHandle prefix, NodePtr other_ptr) {
	D_ASSERT(other_ptr.HasMetadata());

	const auto max_count = art.PrefixCount();
	auto absorb = [&](PrefixHandle &target, NodePtr &next_ptr) {
		auto count = target.GetCount(art);
		D_ASSERT(count > 0 && count <= max_count);
		while (count < max_count && next_ptr.GetType() == PREFIX &&
		       next_ptr.GetGateStatus() == GateStatus::GATE_NOT_SET) {
			NodePtr after_ptr;
			{
				ConstPrefixHandle next_prefix(art, next_ptr);
				const auto next_count = next_prefix.GetCount(art);
				D_ASSERT(next_count > 0);
				if (count + next_count > max_count) {
					break;
				}
				memcpy(target.Data() + count, next_prefix.Data(), next_count);
				count = UnsafeNumericCast<uint8_t>(count + next_count);
				target.SetCount(art, count);
				after_ptr = next_prefix.Child(art);
			}
			NodePtr::FreeNode(art, next_ptr);
			next_ptr = after_ptr;
		}
		target.Child(art) = next_ptr;
	};

	absorb(prefix, other_ptr);

	const auto prefix_count = prefix.GetCount(art);
	if (prefix_count == max_count || other_ptr.GetType() != PREFIX ||
	    other_ptr.GetGateStatus() == GateStatus::GATE_SET) {
		return;
	}

	// Fill prefix to max_count from other_ptr so adjacent non-tail prefixes sum to > max_count.
	PrefixHandle other_prefix(NodeHandle(art, other_ptr));
	const auto free_space = UnsafeNumericCast<uint8_t>(max_count - prefix_count);
	const auto other_count = other_prefix.GetCount(art);
	D_ASSERT(other_count > free_space);

	memcpy(prefix.Data() + prefix_count, other_prefix.Data(), free_space);
	prefix.SetCount(art, max_count);

	const auto remaining = UnsafeNumericCast<uint8_t>(other_count - free_space);
	memmove(other_prefix.Data(), other_prefix.Data() + free_space, remaining);
	other_prefix.SetCount(art, remaining);

	// Release prefix's pin before compacting other_prefix with its subsequent prefix nodes.
	prefix = std::move(other_prefix);
	auto child_ptr = prefix.Child(art);
	absorb(prefix, child_ptr);
}

void PrefixHandle::Concat(ART &art, NodePtrHandle &parent_handle, NodePtrHandle node4_ptr_handle,
                          const NodePtr child_ptr, const uint8_t byte, const GateStatus node4_status,
                          const GateStatus status) {
	D_ASSERT(!parent_handle.GetConst().IsAnyLeaf());
	D_ASSERT(child_ptr.HasMetadata());

	const auto node4_was_gate = node4_status == GateStatus::GATE_SET;
	if (node4_was_gate) {
		D_ASSERT(parent_handle.GetConst().GetGateStatus() == GateStatus::GATE_NOT_SET);
		D_ASSERT(child_ptr.GetGateStatus() == GateStatus::GATE_NOT_SET);
	}

	// Inside gates, inlined row IDs are not prefixed, so the byte is dropped.
	if (child_ptr.GetType() == NType::LEAF_INLINED && (node4_was_gate || status == GateStatus::GATE_SET)) {
		if (!node4_was_gate && parent_handle.GetConst().GetType() == PREFIX) {
			// (PREFIX (gate) -> Node4 -> INLINED_LEAF) ==> (INLINED_LEAF)
			// (INNER_NODE -> PREFIX -> Node4 -> INLINED_LEAF) ==> (INNER_NODE -> INLINED_LEAF)
			// The freed chain stores the Node4's NodePtr, so release its pin first.
			node4_ptr_handle.Release();
			auto &parent_ptr = parent_handle.Get();
			while (parent_ptr.GetType() == PREFIX) {
				NodePtr next_ptr;
				{
					// Release the handle before freeing its node, which may destroy the buffer.
					ConstPrefixHandle prefix(art, parent_ptr);
					next_ptr = prefix.Child(art);
				}
				NodePtr::FreeNode(art, parent_ptr);
				parent_ptr = next_ptr;
			}
			parent_ptr = child_ptr;
			return;
		}
		// (INNER_NODE -> Node4 -> INLINED_LEAF) ==> (INNER_NODE -> INLINED_LEAF)
		// (parent -> Node4 (gate) -> INLINED_LEAF) ==> (parent -> INLINED_LEAF)
		node4_ptr_handle.Get() = child_ptr;
		return;
	}

	// X is a child that Append attaches without merging: an inlined leaf, an inner node, a leaf node, or a gate.
	// PREFIX[c] is a child prefix chain, whose boundary Append compacts up to the first gate.
	// Bytes that do not fit into a prefix remain in the subsequent prefix chain.
	if (!node4_was_gate && parent_handle.GetConst().GetType() == PREFIX) {
		// (PREFIX[a] -> Node4 -> X) ==> (PREFIX[a, byte] -> X)
		// (PREFIX[a] -> Node4 -> PREFIX[c] -> X) ==> (PREFIX[a, byte, c] -> X)
		// (PREFIX[full] -> Node4 -> X) ==> (PREFIX[full] -> PREFIX[byte] -> X)
		// (PREFIX[full] -> Node4 -> PREFIX[c] -> X) ==> (PREFIX[full] -> PREFIX[byte, c] -> X)
		// The Node4's NodePtr is stored in the tail of the parent's prefix chain, which its handle pins.
		PrefixHandle tail(std::move(node4_ptr_handle).TakePin());
		Append(art, AppendByte(art, std::move(tail), byte), child_ptr);
		return;
	}
	// (INNER_NODE -> Node4 -> X) ==> (INNER_NODE -> PREFIX[byte] -> X)
	// (INNER_NODE -> Node4 -> PREFIX[c] -> X) ==> (INNER_NODE -> PREFIX[byte, c] -> X)
	// (Node4 -> X) ==> (PREFIX[byte] -> X), at the root
	// (Node4 -> PREFIX[c] -> X) ==> (PREFIX[byte, c] -> X), at the root
	// (parent -> Node4 (gate) -> X) ==> (parent -> PREFIX[byte] (gate) -> X)
	// (parent -> Node4 (gate) -> PREFIX[c] -> X) ==> (parent -> PREFIX[byte, c] (gate) -> X)
	Append(art, NewInternal(art, node4_ptr_handle.Get(), &byte, 1, 0), child_ptr);
	if (node4_was_gate) {
		node4_ptr_handle.Get().SetGateStatus(GateStatus::GATE_SET);
	}
}

NodePtr PrefixHandle::Split(ART &art, NodePtr &prefix_ptr, NodePtr &branching_node4_ptr, const uint8_t pos) {
	D_ASSERT(prefix_ptr.HasMetadata());
	D_ASSERT(prefix_ptr.GetType() == PREFIX);
	D_ASSERT(branching_node4_ptr.HasMetadata());

	if (pos == 0) {
		// No bytes left before the split: branching_node4_ptr inherits the prefix's gate,
		// and the remaining suffix stays in place via Reduce.
		branching_node4_ptr.SetGateStatus(prefix_ptr.GetGateStatus());
		NodePtr child_ptr = prefix_ptr;
		prefix_ptr = branching_node4_ptr;
		Reduce(art, child_ptr, 0);
		return child_ptr;
	}

	PrefixHandle prefix(NodeHandle(art, prefix_ptr));
	const auto count = prefix.GetCount(art);
	D_ASSERT(pos < count);

	NodePtr child_ptr;
	if (pos + 1 < count) {
		// Create a suffix prefix for the remaining bytes and attach the existing child chain.
		const auto suffix_count = UnsafeNumericCast<uint8_t>(count - pos - 1);
		auto suffix = NewInternal(art, child_ptr, prefix.Data(), suffix_count, pos + 1);
		Append(art, std::move(suffix), prefix.Child(art));
	} else {
		child_ptr = prefix.Child(art);
	}

	// Keep the bytes before the split; any gate stays on this prefix.
	prefix.SetCount(art, pos);
	prefix.Child(art) = branching_node4_ptr;
	return child_ptr;
}

void PrefixHandle::Reduce(ART &art, NodePtr &node_ptr, const idx_t pos) {
	D_ASSERT(node_ptr.HasMetadata());
	D_ASSERT(pos < art.PrefixCount());

	// We always reduce by at least one byte,
	// thus, if the prefix was a gate, it no longer is.
	node_ptr.SetGateStatus(GateStatus::GATE_NOT_SET);

	NodePtr child_ptr;
	{
		PrefixHandle prefix(NodeHandle(art, node_ptr));
		const idx_t count = prefix.GetCount(art);
		D_ASSERT(pos < count);
		if (pos + 1 != count) {
			const auto remaining = UnsafeNumericCast<uint8_t>(count - pos - 1);
			memmove(prefix.Data(), prefix.Data() + pos + 1, remaining);
			prefix.SetCount(art, remaining);

			// Compact the boundary with any subsequent prefix nodes.
			auto next_ptr = prefix.Child(art);
			Append(art, std::move(prefix), next_ptr);
			return;
		}
		child_ptr = prefix.Child(art);
	}

	// All bytes of this prefix are removed.
	// Release the handle before freeing the node, which may destroy the allocator buffer.
	NodePtr::FreeNode(art, node_ptr);
	node_ptr = child_ptr;
}

NodeHandle PrefixHandle::NewDeprecated(FixedSizeAllocator &allocator, NodePtr &node_ptr) {
	node_ptr = allocator.New();
	node_ptr.SetMetadata(static_cast<uint8_t>(PREFIX));

	NodeHandle handle(allocator, node_ptr, PREFIX);
	auto data = handle.GetPtr();
	data[DEPRECATED_COUNT] = 0;
	return handle;
}

OptionalNodePtr PrefixHandle::TransformToDeprecated(ART &art, NodePtr &node_ptr, TransformToDeprecatedState &state) {
	// Early-out, if we do not need any transformations.
	if (!state.HasAllocator()) {
		NodePtr current_ptr = node_ptr;
		auto &allocator = NodePtr::GetAllocator(art, PREFIX);
		while (current_ptr.GetType() == PREFIX && current_ptr.GetGateStatus() == GateStatus::GATE_NOT_SET) {
			if (!allocator.LoadedFromStorage(current_ptr)) {
				return OptionalNodePtr();
			}
			NodeHandle handle(art, current_ptr);
			auto &child_ptr = ChildRef(art, handle);
			current_ptr = child_ptr;
			// Handle gated endpoints while the parent of the prefix chain is still pinned.
			if (current_ptr.HasMetadata() && current_ptr.GetGateStatus() == GateStatus::GATE_SET) {
				Leaf::TransformToDeprecated(art, child_ptr);
				return OptionalNodePtr();
			}
		}
		return current_ptr;
	}

	// We need to create a new prefix (chain) in the deprecated format.
	auto &deprecated_allocator = state.GetAllocator();
	NodePtr rebuilt_prefix_ptr;
	auto tail_handle = NewDeprecated(deprecated_allocator, rebuilt_prefix_ptr);

	auto &allocator = NodePtr::GetAllocator(art, PREFIX);
	NodePtr source_prefix_ptr = node_ptr;
	while (source_prefix_ptr.GetType() == PREFIX && source_prefix_ptr.GetGateStatus() == GateStatus::GATE_NOT_SET) {
		if (!allocator.LoadedFromStorage(source_prefix_ptr)) {
			return OptionalNodePtr();
		}
		{
			// Decrease the readers on source_handle after moving all data over.
			NodeHandle source_handle(art, source_prefix_ptr);
			auto source_data = source_handle.GetPtr();
			auto &source_child_ptr = ChildRef(art, source_handle);

			for (idx_t i = 0; i < source_data[art.PrefixCount()]; i++) {
				tail_handle =
				    TransformToDeprecatedAppend(std::move(tail_handle), art, deprecated_allocator, source_data[i]);
			}
			auto &tail_child_ptr = ChildRefWithCount(tail_handle, DEPRECATED_COUNT);
			tail_child_ptr = source_child_ptr;
		}

		// Freeing the node here can trigger a buffer removal (last segment on the buffer).
		// In that case, there cannot be any readers left on the buffer.
		NodePtr::FreeNode(art, source_prefix_ptr);
		auto &tail_child_ptr = ChildRefWithCount(tail_handle, DEPRECATED_COUNT);
		source_prefix_ptr = tail_child_ptr;
	}

	node_ptr = rebuilt_prefix_ptr;
	auto &tail_child_ptr = ChildRefWithCount(tail_handle, DEPRECATED_COUNT);
	// Handle gated endpoints while the new prefix is still pinned.
	NodePtr endpoint_ptr = tail_child_ptr;
	if (endpoint_ptr.HasMetadata() && endpoint_ptr.GetGateStatus() == GateStatus::GATE_SET) {
		Leaf::TransformToDeprecated(art, tail_child_ptr);
		return OptionalNodePtr();
	}
	return endpoint_ptr;
}

NodeHandle PrefixHandle::TransformToDeprecatedAppend(NodeHandle tail_handle, ART &art, FixedSizeAllocator &allocator,
                                                     const uint8_t byte) {
	auto tail_data = tail_handle.GetPtr();
	if (tail_data[DEPRECATED_COUNT] != DEPRECATED_COUNT) {
		tail_data[tail_data[DEPRECATED_COUNT]] = byte;
		tail_data[DEPRECATED_COUNT]++;
		return tail_handle;
	}

	auto &tail_child_ptr = ChildRefWithCount(tail_data, DEPRECATED_COUNT);
	auto new_tail_handle = NewDeprecated(allocator, tail_child_ptr);
	return TransformToDeprecatedAppend(std::move(new_tail_handle), art, allocator, byte);
}

} // namespace duckdb
