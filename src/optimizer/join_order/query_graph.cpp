#include "duckdb/optimizer/join_order/query_graph.hpp"

#include "duckdb/common/printer.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/assert.hpp"

namespace duckdb {

using QueryEdge = QueryGraphEdges::QueryEdge;

NeighborInfo::NeighborInfo(optional_ptr<JoinRelationSet> neighbor, optional_ptr<JoinOrderOperator> join_operator,
                           bool generated_cross_product)
    : neighbor(neighbor), join_operator(join_operator), generated_cross_product(generated_cross_product) {
}

// LCOV_EXCL_START
string QueryGraphEdges::ToString() const {
	struct EdgeTraversal {
		reference<const QueryEdge> edge;
		unordered_map<RelationIndex, optional_ptr<QueryEdge>>::const_iterator next_child;
	};
	vector<EdgeTraversal> pending {{root, root.children.begin()}};
	string result;
	while (!pending.empty()) {
		auto &frame = pending.back();
		if (frame.next_child == frame.edge.get().children.end()) {
			pending.pop_back();
			continue;
		}
		auto &edge = *frame.next_child->second;
		++frame.next_child;
		if (!edge.neighbors.empty()) {
			D_ASSERT(edge.relations);
			auto source = edge.relations->ToString();
			for (auto &neighbor : edge.neighbors) {
				result += StringUtil::Format("%s -> %s\n", source.c_str(), neighbor->neighbor->ToString().c_str());
			}
		}
		pending.push_back({edge, edge.children.begin()});
	}
	return result;
}

void QueryGraphEdges::Print() {
	Printer::Print(ToString());
}
// LCOV_EXCL_STOP

optional_ptr<QueryEdge> QueryGraphEdges::GetQueryEdge(JoinRelationSet &left) {
	D_ASSERT(left.count > 0);
	// find the EdgeInfo corresponding to the left set
	optional_ptr<QueryEdge> info(&root);
	for (idx_t i = 0; i < left.count; i++) {
		auto entry = info.get()->children.find(left.relations[i]);
		if (entry == info.get()->children.end()) {
			// node not found, create it
			owned_edges.push_back(make_uniq<QueryEdge>());
			auto insert_it = info.get()->children.emplace(left.relations[i], owned_edges.back().get());
			entry = insert_it.first;
		}
		// move to the next node
		info = entry->second;
	}
	return info;
}

void QueryGraphEdges::CreateEdge(JoinRelationSet &left, JoinRelationSet &right, optional_ptr<JoinPredicate> predicate,
                                 optional_ptr<JoinOrderOperator> join_operator, bool generated_cross_product) {
	D_ASSERT(left.count > 0 && right.count > 0);
	// find the EdgeInfo corresponding to the left set
	auto info = GetQueryEdge(left);
	info->relations = left;
	// now insert the edge to the right relation, if it does not exist
	for (idx_t i = 0; i < info->neighbors.size(); i++) {
		if (info->neighbors[i]->neighbor == right && info->neighbors[i]->join_operator == join_operator &&
		    info->neighbors[i]->generated_cross_product == generated_cross_product) {
			if (predicate) {
				// neighbor already exists, just add the predicate if we have one
				info->neighbors[i]->predicates.push_back(*predicate);
			}
			return;
		}
	}
	// neighbor does not exist, create it
	auto n = make_uniq<NeighborInfo>(&right, join_operator, generated_cross_product);
	if (info && predicate) {
		n->predicates.push_back(*predicate);
	}
	info->neighbors.push_back(std::move(n));
}

void QueryGraphEdges::EnumerateEdges(const std::function<bool(JoinRelationSet &, NeighborInfo &)> &callback) const {
	vector<reference<const QueryEdge>> pending {root};
	while (!pending.empty()) {
		auto &edge = pending.back().get();
		pending.pop_back();
		for (auto &neighbor : edge.neighbors) {
			D_ASSERT(edge.relations);
			if (callback(*edge.relations.get_mutable(), *neighbor)) {
				return;
			}
		}
		for (auto &child : edge.children) {
			pending.push_back(*child.second);
		}
	}
}

void QueryGraphEdges::EnumerateNeighbors(JoinRelationSet &node,
                                         const std::function<bool(NeighborInfo &)> &callback) const {
	struct NeighborTraversal {
		reference<const QueryEdge> edge;
		idx_t next_relation;
	};
	vector<NeighborTraversal> pending;
	NeighborTraversal frame {root, 0};
	while (true) {
		if (frame.next_relation == node.count) {
			if (pending.empty()) {
				break;
			}
			frame = pending.back();
			pending.pop_back();
			continue;
		}
		auto index = frame.next_relation++;
		auto iter = frame.edge.get().children.find(node.relations[index]);
		if (iter == frame.edge.get().children.end()) {
			continue;
		}
		auto &edge = *iter->second;
		bool descend = true;
		for (auto &neighbor : edge.neighbors) {
			if (callback(*neighbor)) {
				// Preserve the recursive traversal's pruning of this prefix, not its siblings.
				descend = false;
				break;
			}
		}
		if (descend && !edge.children.empty()) {
			pending.push_back(frame);
			frame = {edge, index + 1};
		}
	}
}

//! Returns true if a JoinRelationSet is banned by the list of exclusion_set, false otherwise
static bool JoinRelationSetIsExcluded(optional_ptr<JoinRelationSet> node, unordered_set<RelationIndex> &exclusion_set) {
	return exclusion_set.find(node->relations[0]) != exclusion_set.end();
}

const vector<RelationIndex> QueryGraphEdges::GetNeighbors(JoinRelationSet &node,
                                                          unordered_set<RelationIndex> &exclusion_set) const {
	unordered_set<RelationIndex> result;
	EnumerateNeighbors(node, [&](NeighborInfo &info) -> bool {
		if (!JoinRelationSetIsExcluded(info.neighbor, exclusion_set)) {
			// add the smallest node of the neighbor to the set
			result.insert(info.neighbor->relations[0]);
		}
		return false;
	});
	vector<RelationIndex> neighbors;
	neighbors.insert(neighbors.end(), result.begin(), result.end());
	return neighbors;
}

const vector<reference<NeighborInfo>> QueryGraphEdges::GetConnections(JoinRelationSet &node,
                                                                      JoinRelationSet &other) const {
	vector<reference<NeighborInfo>> connections;
	EnumerateNeighbors(node, [&](NeighborInfo &info) -> bool {
		if (JoinRelationSet::IsSubset(other, *info.neighbor)) {
			connections.push_back(info);
		}
		return false;
	});
	return connections;
}

} // namespace duckdb
