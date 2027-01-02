//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/planner/subquery/column_binding_layout.hpp
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/exception.hpp"
#include "duckdb/common/optional_idx.hpp"
#include "duckdb/common/reference_map.hpp"
#include "duckdb/common/shared_ptr.hpp"
#include "duckdb/common/string.hpp"
#include "duckdb/common/vector.hpp"
#include "duckdb/planner/column_binding_map.hpp"

namespace duckdb {

class Expression;
class LogicalOperator;

struct ColumnBindingLayout {
	enum class DuplicatePosition { FIRST, LAST };

	explicit ColumnBindingLayout(vector<ColumnBinding> bindings_p, string error_context_p = "output layout",
	                             DuplicatePosition duplicate_position = DuplicatePosition::LAST)
	    : bindings(std::move(bindings_p)), error_context(std::move(error_context_p)) {
		positions.reserve(bindings.size());
		for (idx_t i = 0; i < bindings.size(); i++) {
			if (duplicate_position == DuplicatePosition::FIRST) {
				positions.emplace(bindings[i], i);
			} else {
				positions[bindings[i]] = i;
			}
		}
	}

	optional_idx TryGetPosition(const ColumnBinding &binding) const {
		auto entry = positions.find(binding);
		return entry == positions.end() ? optional_idx() : optional_idx(entry->second);
	}

	//! Only an uncorrelated column reference; casts and positional references have separate admission rules.
	optional_idx GetDirectColumnPosition(const Expression &expression) const;

	idx_t GetPosition(const ColumnBinding &binding) const {
		auto entry = positions.find(binding);
		if (entry == positions.end()) {
			throw InternalException("Could not find binding %s in %s", binding.ToString(), error_context);
		}
		return entry->second;
	}

	ProjectionIndex GetProjectionIndex(const ColumnBinding &binding) const {
		return ProjectionIndex(GetPosition(binding));
	}

	vector<ProjectionIndex> CreateProjectionMap(const vector<ColumnBinding> &projected_bindings) const {
		vector<ProjectionIndex> result;
		result.reserve(projected_bindings.size());
		for (auto &binding : projected_bindings) {
			result.push_back(GetProjectionIndex(binding));
		}
		return result;
	}

	bool HasSameLayout(const vector<ColumnBinding> &other) const {
		return bindings == other;
	}

	bool HasSameBindings(const vector<ColumnBinding> &other) const {
		if (bindings.size() != other.size()) {
			return false;
		}
		column_binding_set_t seen;
		for (auto &binding : other) {
			if (!seen.insert(binding).second || positions.find(binding) == positions.end()) {
				return false;
			}
		}
		return true;
	}

	vector<ColumnBinding> ProjectBindings(const vector<ProjectionIndex> &projection_map) const {
		if (projection_map.empty()) {
			return bindings;
		}
		vector<ColumnBinding> result;
		result.reserve(projection_map.size());
		for (auto &projection_index : projection_map) {
			if (!projection_index.IsValid() || projection_index.GetIndex() >= bindings.size()) {
				throw InternalException("Invalid projection index in %s", error_context);
			}
			result.push_back(bindings[projection_index.GetIndex()]);
		}
		return result;
	}

	vector<ColumnBinding> bindings;
	column_binding_map_t<idx_t> positions;
	string error_context;
};

//! Binding layouts are independent of property propagation policy and CTE resolution.
class ColumnBindingLayoutCache {
public:
	explicit ColumnBindingLayoutCache(ColumnBindingLayout::DuplicatePosition duplicate_position)
	    : duplicate_position(duplicate_position) {
	}

public:
	//! Composed join outputs are transient: retaining every joined prefix can require quadratic space.
	shared_ptr<const ColumnBindingLayout> Get(LogicalOperator &op);
	//! Cache output widths without materializing the bindings of joined prefixes.
	idx_t GetColumnCount(LogicalOperator &op);
	//! Call for a changed operator and affected ancestors before reusing their layouts.
	void Invalidate(LogicalOperator &op);

private:
	class CacheEntry {
	public:
		explicit CacheEntry(idx_t column_count);
		explicit CacheEntry(shared_ptr<const ColumnBindingLayout> layout);

	public:
		idx_t GetColumnCount() const;
		const shared_ptr<const ColumnBindingLayout> &GetLayout() const;

	private:
		//! A retained layout supplies its own count; otherwise only the count is stored.
		shared_ptr<const ColumnBindingLayout> layout;
		optional_idx column_count;
	};

private:
	const ColumnBindingLayout::DuplicatePosition duplicate_position;
	reference_map_t<LogicalOperator, CacheEntry> entries;
};

} // namespace duckdb
