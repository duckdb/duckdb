//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/execution/index/art/node_handle.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/assert.hpp"
#include "duckdb/common/helper.hpp"
#include "duckdb/common/optional.hpp"
#include "duckdb/common/optional_ptr.hpp"
#include "duckdb/execution/index/fixed_size_allocator.hpp"
#include "duckdb/execution/index/fixed_size_buffer.hpp"

namespace duckdb {

class ART;
class NodePtr;
enum class NType : uint8_t;

//! NodeHandle is a mutable wrapper to access and modify a node.
//! A segment handle is used for memory management and marks memory as modified lazily on mutable access.
//! For read-only access, use ConstNodeHandle instead.
class NodeHandle {
	friend class NodePtr;
	friend class NodePtrHandle;

public:
	NodeHandle(ART &art, const NodePtr node_ptr);
	NodeHandle(FixedSizeAllocator &allocator, const NodePtr node_ptr, NType type);

	NodeHandle(const NodeHandle &) = delete;
	NodeHandle &operator=(const NodeHandle &) = delete;
	NodeHandle(NodeHandle &&other) noexcept;
	NodeHandle &operator=(NodeHandle &&other) noexcept;

public:
	template <class T>
	T &Get() {
		D_ASSERT(T::TYPE == type);
		MarkModified();
		return handle.GetRef<T>();
	}

	data_ptr_t GetPtr() {
		MarkModified();
		return handle.GetPtr();
	}

	const_data_ptr_t GetConstPtr() const {
		return handle.GetPtr<const data_t>();
	}

	NType GetType() const {
		return type;
	}

private:
	void MarkModified() {
		if (!modified) {
			handle.MarkModified();
			modified = true;
		}
	}

private:
	SegmentHandle handle;
	NType type;
	bool modified = false;
};

//! ConstNodeHandle is a read-only wrapper to access a node.
//! A segment handle is used for memory management, but it is not marked as modified.
//! For mutable access, use NodeHandle instead.
class ConstNodeHandle {
public:
	ConstNodeHandle(const ART &art, const NodePtr node_ptr);

	ConstNodeHandle(const ConstNodeHandle &) = delete;
	ConstNodeHandle &operator=(const ConstNodeHandle &) = delete;
	ConstNodeHandle(ConstNodeHandle &&) = delete;
	ConstNodeHandle &operator=(ConstNodeHandle &&) = delete;

public:
	template <class T>
	const T &Get() const {
		D_ASSERT(T::TYPE == type);
		return handle.GetRef<T>();
	}

	const_data_ptr_t GetPtr() const {
		return handle.GetPtr<const data_t>();
	}

	NType GetType() const {
		return type;
	}

private:
	SegmentHandle handle;
	NType type;
};

//! NodePtrHandle refers to a NodePtr and owns the pin on the node storing it.
//! NodeHandle pins the node that a NodePtr points to; NodePtrHandle pins the node that contains the NodePtr.
//! The containing buffer is marked as modified lazily on mutable access via Get(), keeping read-only traversal clean.
//! Use it to pass a NodePtr to a callee that may free the node storing it, as in Delete: the callee releases
//! the pin before that free. ARTMerger uses it to pin the node that contains the left NodePtr of a merge step.
//! Only ARTOperator and ARTMerger can create an unpinned NodePtrHandle, for a NodePtr that no node stores,
//! e.g., the ART root.
class NodePtrHandle {
	friend class ARTOperator;
	friend class ARTMerger;

public:
	NodePtrHandle(const NodePtrHandle &) = delete;
	NodePtrHandle &operator=(const NodePtrHandle &) = delete;
	NodePtrHandle(NodePtrHandle &&other) noexcept;
	NodePtrHandle &operator=(NodePtrHandle &&other) noexcept;

public:
	//! Refers to the child NodePtr of the pinned prefix.
	static NodePtrHandle PrefixChild(const ART &art, NodeHandle &&prefix_handle);
	//! Refers to the NodePtr of the child at byte in the pinned inner node, if it exists.
	static optional<NodePtrHandle> Child(NodeHandle &&node_handle, const uint8_t byte);

	//! Replaces this handle in place with the child at byte in the pinned inner node, if it exists.
	bool Descend(NodeHandle &&node_handle, const uint8_t byte);
	//! Replaces this handle in place with the child of the pinned prefix.
	void DescendPrefix(const ART &art, NodeHandle &&prefix_handle);

	//! Read-only access to the NodePtr; does not mark the containing buffer as modified.
	const NodePtr &GetConst() const;
	//! Mutable access to the NodePtr; marks the containing buffer as modified if pinned.
	//! The reference is valid until the handle is released, moved from, or destroyed.
	NodePtr &Get();
	//! Releases the pin. Afterwards, the handle no longer refers to a NodePtr.
	void Release();
	//! Moves the pin out of a pinned handle and releases the handle.
	NodeHandle TakePin() &&;

private:
	//! Refers to a NodePtr that no node stores. The caller keeps its storage valid.
	static NodePtrHandle Unpinned(NodePtr &node_ptr);

	NodePtrHandle(NodePtr &node_ptr_p, optional<NodeHandle> handle_p);

private:
	optional_ptr<NodePtr> node_ptr;
	optional<NodeHandle> handle;
};

} // namespace duckdb
