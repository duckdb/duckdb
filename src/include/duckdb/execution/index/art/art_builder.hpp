//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/execution/index/art/art_builder.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/execution/index/art/art.hpp"
#include "duckdb/common/vector.hpp"

namespace duckdb {

class ARTBuilder {
public:
	ARTBuilder() = delete;
	ARTBuilder(ArenaAllocator &arena, ART &art, const unsafe_vector<ARTKey> &keys, const unsafe_vector<ARTKey> &row_ids)
	    : arena(arena), art(art), keys(keys), row_ids(row_ids) {
	}

public:
	//! Initialize the ART builder with the root pointer that Build writes into.
	void Init(NodePtr &node_ptr, const idx_t end) {
		root_ptr = node_ptr;
		s.clear();
		s.push_back(NodeEntry::Build(0, end, 0));
	}
	//! Build the ART starting at the first entry in the stack.
	ARTConflictType Build();

private:
	struct NodeEntry {
		static NodeEntry Build(const idx_t start, const idx_t end, const idx_t depth) {
			return NodeEntry(start, end, depth, 0, 0);
		}
		static NodeEntry Finalize(const idx_t start, const idx_t prefix_depth, const idx_t depth,
		                          const idx_t child_count) {
			return NodeEntry(start, 0, depth, prefix_depth, child_count);
		}

		bool IsFinalize() const {
			return child_count != 0;
		}

		idx_t start;
		idx_t end;
		idx_t depth;
		idx_t prefix_depth;
		idx_t child_count;

	private:
		NodeEntry(const idx_t start, const idx_t end, const idx_t depth, const idx_t prefix_depth,
		          const idx_t child_count)
		    : start(start), end(end), depth(depth), prefix_depth(prefix_depth), child_count(child_count) {
		}
	};

private:
	//! The arena holds any temporary memory allocated during the Build phase.
	ArenaAllocator &arena;
	//! The ART holding the node memory.
	ART &art;
	//! The keys to build the ART from.
	const unsafe_vector<ARTKey> &keys;
	//! The row IDs matching the keys.
	const unsafe_vector<ARTKey> &row_ids;
	//! The root of the ART.
	optional_ptr<NodePtr> root_ptr;
	//! Post-order build stack.
	unsafe_vector<NodeEntry> s;
};

} // namespace duckdb
