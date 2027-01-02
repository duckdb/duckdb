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
#include "duckdb/common/numeric_utils.hpp"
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

	//! Iterators become invalid when the set changes.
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
			return Iterator(filters.begin() +
			                UnsafeNumericCast<vector<unique_ptr<TableFilter>>::difference_type>(offset));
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
	//! Add a filter whose column indexes are already set. Insertion does not establish reader support.
	//! Arbitrary row predicates use LogicalGet::BindPushdownExpression.
	void PushFilter(unique_ptr<TableFilter> filter);
	void PushFilter(ProjectionIndex col_idx, unique_ptr<TableFilter> filter);
	//! Simplify each column's filter; return UNSATISFIABLE if a contradiction is found.
	//! A contradictory filter is left unchanged.
	FilterResult Finalize();
	//! Includes optional filters.
	bool HasFilters() const;
	//! Whether every predicate allows the scan filters to run in a different order.
	bool CanReorder() const;
	//! Number of single-column filters.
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
	//! Column indexes map expression references to scan columns and are valid only during the callback.
	void VisitFilters(const std::function<void(const TableFilter &, array_ptr<const ProjectionIndex>)> &callback) const;
	//! Visit each filter's columns, including duplicates.
	void VisitColumns(const std::function<void(ProjectionIndex)> &callback) const;
	void RemapColumns(const std::function<ProjectionIndex(ProjectionIndex)> &remap);
	//! Check column indexes and types against the scan.
	void Verify(const LogicalGet &get) const;
	//! Return true to retain an entry, false to erase it. Retained entries keep their ownership and bindings.
	//! Visits unary entries in column order, then mapped entries in insertion order.
	//! The callback must not modify this set; input indexes are valid only during the callback.
	void RetainFilters(const std::function<bool(const ExpressionFilter &, array_ptr<const ProjectionIndex>)> &retain);

	//! Install accepted whole-filter bindings after validating the complete batch. Untouched entries retain ownership.
	//! Replacements carry a nonempty input mapping, including one input for unary results.
	//! Keys refer to live entries in this set; do not mutate those entries before committing the batch.
	void ReplaceFilters(reference_map_t<const ExpressionFilter, unique_ptr<ExpressionFilter>> &replacements);

	bool Equals(TableFilterSet &other);
	static bool Equals(TableFilterSet *left, TableFilterSet *right);

	unique_ptr<TableFilterSet> Copy() const;
	//! Copy filters for a new execution of the same scan.
	unique_ptr<TableFilterSet> CopyForExecution() const;

	//! Required multi-column predicates need a v2.1.0 or newer target. Set SerializationOptions::storage_compatibility
	//! to StorageCompatibility::Latest() when serializing an optimized plan for the current engine.
	void Serialize(Serializer &serializer) const;
	static TableFilterSet Deserialize(Deserializer &deserializer);

public:
	class TableFilterIteratorEntry {
	public:
		explicit TableFilterIteratorEntry(vector<unique_ptr<TableFilter>>::iterator);

		ProjectionIndex GetIndex() const;
		TableFilter &Filter();
		const TableFilter &Filter() const;
		//! Moves the filter out. Clear or destroy the set after the traversal.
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
		        TableFilterIteratorEntry(
		            filters.begin() +
		            UnsafeNumericCast<vector<unique_ptr<TableFilter>>::difference_type>(column_filter_count))};
	}
	ColumnFilterRange<ConstTableFilterIteratorEntry> ColumnFilters() const {
		return {ConstTableFilterIteratorEntry(filters.begin()),
		        ConstTableFilterIteratorEntry(
		            filters.begin() +
		            UnsafeNumericCast<vector<unique_ptr<TableFilter>>::difference_type>(column_filter_count))};
	}

private:
	friend struct SerializedTableFilters;

	unique_ptr<TableFilterSet> CopyInternal(bool preserve_verification_stats) const;
	idx_t FindColumnFilter(ProjectionIndex column) const;
	void SetColumnFilter(idx_t index, unique_ptr<TableFilter> filter);
	map<ProjectionIndex, unique_ptr<TableFilter>> GetLegacyColumnFiltersForSerialization() const;
	vector<optional_ptr<const TableFilter>> GetLegacyMappedFiltersForSerialization() const;

	vector<unique_ptr<TableFilter>> filters;
	//! Single-column filters are sorted by column index; the remaining filters keep insertion order.
	idx_t column_filter_count = 0;
};

class DynamicTableFilterSet {
public:
	void ClearFilters(const PhysicalOperator &op);
	void PushFilter(const PhysicalOperator &op, ProjectionIndex column_index, unique_ptr<TableFilter> filter);
	void PushFilter(const PhysicalOperator &op, unique_ptr<TableFilter> filter);

	vector<shared_ptr<DynamicTableFilterSet>> AddDisjunction(ProjectionIndex column, idx_t alternative_count);
	vector<shared_ptr<DynamicTableFilterSet>> AddDisjunction(vector<ProjectionIndex> columns, idx_t alternative_count);
	vector<reference<DynamicTableFilterSet>> GetDisjunctionFilters() const;

	bool HasFilters() const;
	unique_ptr<TableFilterSet> GetFinalTableFilters(const PhysicalTableScan &scan,
	                                                optional_ptr<TableFilterSet> existing_filters) const;

private:
	TableFilterSet &GetOrCreateFilters(const PhysicalOperator &op);
	unique_ptr<Expression> CopyFilterOnColumns(const vector<ProjectionIndex> &columns) const;

	struct FilterDisjunction {
		vector<ProjectionIndex> columns;
		vector<shared_ptr<DynamicTableFilterSet>> alternatives;
	};

	mutable mutex lock;
	reference_map_t<const PhysicalOperator, unique_ptr<TableFilterSet>> filters;
	vector<FilterDisjunction> disjunctions;
};

} // namespace duckdb
