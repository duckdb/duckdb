//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/planner/expression_binder/type_probe_cache.hpp
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/planner/table_binding.hpp"

namespace duckdb {

class TypeProbeCache {
public:
	struct RelationLookup {
		BindingAlias name;
		TableIndex cte;
		bool can_reference;

		bool Matches(optional_ptr<CTEBinding> binding) const {
			return cte == (binding ? binding->GetIndex() : TableIndex()) &&
			       can_reference == (binding && binding->CanBeReferenced());
		}
	};

	struct Result {
		LogicalType type;
		idx_t additional_stack_depth;
		idx_t additional_binder_depth;
		vector<RelationLookup> relations;
	};

	//! A probe records relation resolutions for itself and any enclosing probe.
	class Recording {
	public:
		Recording(TypeProbeCache &cache, idx_t stack_depth, idx_t binder_depth)
		    : cache(cache), previous(cache.active_probe), start(cache.relations.size()), generation(cache.generation),
		      stack_depth(stack_depth), binder_depth(binder_depth), max_stack_depth(stack_depth),
		      max_binder_depth(binder_depth) {
			cache.active_probe = this;
		}
		~Recording() {
			cache.active_probe = previous;
			if (previous) {
				previous->ObserveStackDepth(max_stack_depth);
				previous->ObserveBinderDepth(max_binder_depth);
			} else {
				cache.relations.clear();
			}
		}

		void ObserveStackDepth(idx_t depth) {
			max_stack_depth = MaxValue(max_stack_depth, depth);
		}

		void ObserveBinderDepth(idx_t depth) {
			max_binder_depth = MaxValue(max_binder_depth, depth);
		}

		void Store(string key, const LogicalType &type) {
			if (cache.generation != generation) {
				return;
			}
			Result result {type, max_stack_depth - stack_depth, max_binder_depth - binder_depth, {}};
			for (idx_t i = start; i < cache.relations.size(); i++) {
				const auto &lookup = cache.relations[i];
				auto existing =
				    std::find_if(result.relations.begin(), result.relations.end(), [&](const RelationLookup &other) {
					    return lookup.name == other.name && lookup.cte == other.cte &&
					           lookup.can_reference == other.can_reference;
				    });
				if (existing == result.relations.end()) {
					result.relations.push_back(lookup);
				}
			}
			cache.results.insert_or_assign(std::move(key), std::move(result));
		}

	private:
		TypeProbeCache &cache;
		optional_ptr<Recording> previous;
		idx_t start;
		idx_t generation;
		idx_t stack_depth;
		idx_t binder_depth;
		idx_t max_stack_depth;
		idx_t max_binder_depth;
	};

	void ObserveStackDepth(idx_t depth) {
		if (active_probe) {
			active_probe->ObserveStackDepth(depth);
		}
	}

	void ObserveBinderDepth(idx_t depth) {
		if (active_probe) {
			active_probe->ObserveBinderDepth(depth);
		}
	}

	void RecordRelation(const BindingAlias &name, optional_ptr<CTEBinding> binding) {
		if (active_probe) {
			relations.push_back(
			    {name, binding ? binding->GetIndex() : TableIndex(), binding && binding->CanBeReferenced()});
		}
	}

	void Invalidate() {
		generation++;
		results.clear();
	}

	unordered_map<string, Result> results;

private:
	vector<RelationLookup> relations;
	idx_t generation = 0;
	optional_ptr<Recording> active_probe;
};

} // namespace duckdb
