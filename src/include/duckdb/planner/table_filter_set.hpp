//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/planner/table_filter_set.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/planner/table_filter.hpp"
#include "duckdb/common/enums/filter_result.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/common/reference_map.hpp"
#include "duckdb/common/types.hpp"
#include "duckdb/common/map.hpp"
#include "duckdb/common/array_ptr.hpp"
#include <functional>

namespace duckdb {

class ExpressionFilter;
class LogicalGet;

class TableFilterSet {
public:
	TableFilterSet() = default;
	TableFilterSet(TableFilterSet &&other) noexcept;
	TableFilterSet &operator=(TableFilterSet &&other) noexcept;

	//! Iteration views are invalidated by changes to the owning set.
	template <class FILTER>
	class FilterRange {
	public:
		class Iterator {
		public:
			explicit Iterator(vector<unique_ptr<TableFilter>>::const_iterator iterator) : iterator(iterator) {
			}
			optional_ptr<FILTER> operator*() const {
				return **iterator;
			}
			Iterator &operator++() {
				++iterator;
				return *this;
			}
			bool operator!=(const Iterator &other) const {
				return iterator != other.iterator;
			}

		private:
			vector<unique_ptr<TableFilter>>::const_iterator iterator;
		};

		Iterator begin() const { // NOLINT: match stl API
			return Iterator(filters.begin() + offset);
		}
		Iterator end() const { // NOLINT: match stl API
			return Iterator(filters.end());
		}
		idx_t size() const { // NOLINT: match stl API
			return filters.size() - offset;
		}
		bool empty() const { // NOLINT: match stl API
			return size() == 0;
		}
		optional_ptr<FILTER> operator[](idx_t index) const {
			D_ASSERT(index < size());
			return *filters[offset + index];
		}

	private:
		friend class TableFilterSet;
		FilterRange(const vector<unique_ptr<TableFilter>> &filters, idx_t offset) : filters(filters), offset(offset) {
		}
		const vector<unique_ptr<TableFilter>> &filters;
		idx_t offset;
	};

public:
	//! Install a predicate with its ordered scan inputs.
	void PushFilter(unique_ptr<TableFilter> filter);
	void PushFilter(ProjectionIndex col_idx, unique_ptr<TableFilter> filter);
	void PushMultiColumnFilter(unique_ptr<TableFilter> filter);
	//! Normalize a completed batch of already-admitted scan filters, preserving their expression forms.
	//! On contradiction, return UNSATISFIABLE without modifying the offending column's filter.
	FilterResult Finalize();
	//! Whether the set contains any predicate, including optional hints.
	bool HasFilters() const;
	//! Number of entries processed by the single-column filter kernel.
	idx_t ColumnFilterCount() const;
	bool HasMultiColumnFilters() const;
	bool HasFilter(ProjectionIndex col_idx) const;
	TableFilter &GetFilterByColumnIndexMutable(ProjectionIndex col_idx);
	optional_ptr<TableFilter> TryGetFilterByColumnIndexMutable(ProjectionIndex col_idx);
	const TableFilter &GetFilterByColumnIndex(ProjectionIndex col_idx) const;
	optional_ptr<const TableFilter> TryGetFilterByColumnIndex(ProjectionIndex col_idx) const;
	void SetFilterByColumnIndex(ProjectionIndex col_idx, unique_ptr<TableFilter> filter);
	void RemoveFilterByColumnIndex(ProjectionIndex col_idx);
	void ClearFilters();
	FilterRange<TableFilter> GetFilters() {
		return FilterRange<TableFilter>(filters, 0);
	}
	FilterRange<const TableFilter> GetFilters() const {
		return FilterRange<const TableFilter>(filters, 0);
	}
	FilterRange<TableFilter> GetMultiColumnFilters() {
		return FilterRange<TableFilter>(filters, column_filter_count);
	}
	FilterRange<const TableFilter> GetMultiColumnFilters() const {
		return FilterRange<const TableFilter>(filters, column_filter_count);
	}
	//! Dependencies map dense expression references to scan columns. Views are valid only during the callback.
	void VisitFilters(const std::function<void(const TableFilter &, array_ptr<const ProjectionIndex>)> &callback) const;
	//! Visits each dependency, including repeated columns shared by different filters.
	void VisitColumns(const std::function<void(ProjectionIndex)> &callback) const;
	void RemapColumns(const std::function<ProjectionIndex(ProjectionIndex)> &remap);
	//! Check the stored predicates against their owning scan before consuming typed input statistics or vectors.
	void Verify(const LogicalGet &get) const;
	//! Return false to erase an entry, or true to retain it with an optional replacement expression.
	//! Replacements use the entry's existing input mapping. The owner validates their shape, not reader support.
	//! Callers are responsible for reader support and preserving evaluation semantics.
	//! The callback must not modify this set; an erased entry cannot also have a replacement.
	void TransformFilters(const std::function<bool(const ExpressionFilter &, array_ptr<const ProjectionIndex>,
	                                               unique_ptr<Expression> &)> &transform);

	bool Equals(TableFilterSet &other);
	static bool Equals(TableFilterSet *left, TableFilterSet *right);

	unique_ptr<TableFilterSet> Copy() const;
	//! Copy static predicates for execution against the same scan inputs.
	unique_ptr<TableFilterSet> CopyForExecution() const;

	void Serialize(Serializer &serializer) const;
	static TableFilterSet Deserialize(Deserializer &deserializer);

public:
	class TableFilterIteratorEntry {
	public:
		explicit TableFilterIteratorEntry(vector<unique_ptr<TableFilter>>::iterator);

		ProjectionIndex GetIndex() const;
		TableFilter &Filter();
		const TableFilter &Filter() const;
		//! Consume during a traversal, then clear or destroy the set before using it again.
		unique_ptr<TableFilter> TakeFilter();
		bool operator!=(const TableFilterIteratorEntry &other) const {
			return iterator != other.iterator;
		}
		void Next() {
			++iterator;
			taken_index = ProjectionIndex();
		}

	private:
		vector<unique_ptr<TableFilter>>::iterator iterator;

		ProjectionIndex taken_index;
	};

	class ConstTableFilterIteratorEntry {
	public:
		explicit ConstTableFilterIteratorEntry(vector<unique_ptr<TableFilter>>::const_iterator);

		ProjectionIndex GetIndex() const;
		const TableFilter &Filter() const;
		bool operator!=(const ConstTableFilterIteratorEntry &other) const {
			return iterator != other.iterator;
		}
		void Next() {
			++iterator;
		}

	private:
		vector<unique_ptr<TableFilter>>::const_iterator iterator;
	};

	template <class T>
	class TableFilterIterator {
	public:
		explicit TableFilterIterator(T entry_p) : entry(std::move(entry_p)) {
		}

	public:
		TableFilterIterator &operator++() {
			entry.Next();
			return *this;
		}
		bool operator!=(const TableFilterIterator &other) const {
			return entry != other.entry;
		}
		T &operator*() {
			return entry;
		}
		const T &operator*() const {
			return entry;
		}

	private:
		T entry;
	};

	//! Iterates only single-column entries. VisitFilters visits every entry.
	template <class ENTRY>
	class ColumnFilterRange {
	public:
		ColumnFilterRange(ENTRY first, ENTRY last) : first(std::move(first)), last(std::move(last)) {
		}
		TableFilterIterator<ENTRY> begin() const { // NOLINT: match stl API
			return TableFilterIterator<ENTRY>(first);
		}
		TableFilterIterator<ENTRY> end() const { // NOLINT: match stl API
			return TableFilterIterator<ENTRY>(last);
		}

	private:
		ENTRY first;
		ENTRY last;
	};

	ColumnFilterRange<TableFilterIteratorEntry> ColumnFilters() {
		return {TableFilterIteratorEntry(filters.begin()),
		        TableFilterIteratorEntry(filters.begin() + column_filter_count)};
	}
	ColumnFilterRange<ConstTableFilterIteratorEntry> ColumnFilters() const {
		return {ConstTableFilterIteratorEntry(filters.begin()),
		        ConstTableFilterIteratorEntry(filters.begin() + column_filter_count)};
	}

private:
	unique_ptr<TableFilterSet> CopyInternal(bool preserve_verification_stats) const;
	idx_t FindColumnFilter(ProjectionIndex column) const;
	void SetColumnFilter(idx_t index, unique_ptr<TableFilter> filter);
	map<ProjectionIndex, unique_ptr<TableFilter>> GetTableFiltersForSerialization() const;
	vector<optional_ptr<const TableFilter>> GetMappedFiltersForSerialization() const;

	//! One owner for all predicates. Bindings stay with their predicate through rewrites and moves.
	vector<unique_ptr<TableFilter>> filters;
	//! Preserve column order for unary consumers, followed by wider predicates in insertion order.
	idx_t column_filter_count = 0;
};

class DynamicTableFilterSet {
public:
	void ClearFilters(const PhysicalOperator &op);
	void PushFilter(const PhysicalOperator &op, ProjectionIndex column_index, unique_ptr<TableFilter> filter);

	vector<shared_ptr<DynamicTableFilterSet>> AddDisjunction(ProjectionIndex column, idx_t alternative_count);
	vector<reference<DynamicTableFilterSet>> GetDisjunctionFilters() const;

	bool HasFilters() const;
	unique_ptr<TableFilterSet> GetFinalTableFilters(const PhysicalTableScan &scan,
	                                                optional_ptr<TableFilterSet> existing_filters) const;

private:
	unique_ptr<Expression> CopyColumnFilter(ProjectionIndex column) const;

	struct FilterDisjunction {
		ProjectionIndex column;
		vector<shared_ptr<DynamicTableFilterSet>> alternatives;
	};

	mutable mutex lock;
	reference_map_t<const PhysicalOperator, unique_ptr<TableFilterSet>> filters;
	vector<FilterDisjunction> disjunctions;
};

} // namespace duckdb
