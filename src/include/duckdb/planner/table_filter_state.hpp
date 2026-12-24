//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/planner/table_filter_state.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/planner/table_filter.hpp"
#include "duckdb/execution/expression_executor.hpp"
#include "duckdb/common/shared_ptr.hpp"
#include "duckdb/common/optional.hpp"
#include "duckdb/common/optional_idx.hpp"
#include "duckdb/common/types/selection_result.hpp"

namespace duckdb {

struct SelectionVector;
class Vector;
struct TableFilterState;

struct TableFilterCacheIdentity {
	bool valid = true;
};

class TableFilterCache {
public:
	virtual ~TableFilterCache() = default;

	bool IsValidFor(const TableFilterState &state) const;
	void Filter(const SelectionVector &value_indices, SelectionVector &sel, idx_t &count);
	//! Apply a cache built on dictionary->data. On a nonempty result, sel indexes the original input rows.
	//! Only those positions may be read. With zero surviving rows, result is untouched.
	void FilterDictionary(const buffer_ptr<DictionaryEntry> &dictionary, const SelectionVector &value_indices,
	                      idx_t input_row_count, Vector &result, SelectionVector &sel, idx_t &selected_count);
	void FilterConstant(idx_t value_index, idx_t &count);
	//! Selection indexes runs; row_counts supplies the logical row weight of each run.
	void FilterRuns(const SelectionVector &value_indices, array_ptr<const idx_t> row_counts, SelectionVector &sel,
	                idx_t &count);
	bool CanSkipAll() const;
	//! Whether this batch can be filtered without reading value indices. Does not advance adaptive feedback.
	bool CanAcceptAll() const;
	//! Borrow a pure root mask while the cache and its filter state remain alive.
	optional<array_ptr<const bool>> GetPureMask() const;

protected:
	virtual optional<array_ptr<const bool>> GetPureMaskInternal() const {
		return {};
	}
	virtual bool CanAcceptAllInternal() const {
		return false;
	}
	virtual bool CanSkipAllInternal() const {
		return false;
	}
	virtual void FilterInternal(const SelectionVector &value_indices, SelectionVector &sel, idx_t &count) = 0;
	virtual void FilterConstantInternal(idx_t value_index, idx_t &count) = 0;
	virtual void FilterRunsInternal(const SelectionVector &value_indices, array_ptr<const idx_t> row_counts,
	                                SelectionVector &sel, idx_t &count) = 0;

private:
	friend struct TableFilterState;
	//! Set only when an immutable predicate selects exactly one dictionary entry and that entry is non-NULL.
	optional_idx single_matching_value_index;
	shared_ptr<TableFilterCacheIdentity> identity;
};

struct ExpressionFilterExecutor {
	virtual ~ExpressionFilterExecutor() = default;

	static unique_ptr<ExpressionFilterExecutor> TryCreate(const Expression &expression);

	virtual idx_t FilterSelection(SelectionVector &sel, Vector &vector, idx_t scan_count,
	                              idx_t &approved_tuple_count) = 0;
	//! Filter a result that may stay a bitmap between executors: evaluated into one through TryFilterBitmap when that
	//! pays off at BitmapLaneWidth, else flattened to an index selection for FilterSelection
	virtual idx_t FilterResult(SelectionResult &result, Vector &vector, idx_t scan_count, idx_t &approved_tuple_count);
	//! Lane width the bitmap evaluation runs at for this vector; 0 when it never applies
	virtual idx_t BitmapLaneWidth(const Vector &vector) const {
		return 0;
	}
	//! Evaluate the filter over the first span rows of a flat vector into a bitmap, ignoring any selection
	virtual bool TryFilterBitmap(Vector &vector, idx_t span, validity_t *bitmap) {
		return false;
	}
	virtual bool CanCache() const {
		return false;
	}
	virtual unique_ptr<TableFilterCache> CreateCache(Vector &values, idx_t count);
};

//! Thread-local state for executing a table filter
struct TableFilterState {
public:
	TableFilterState() = default;
	TableFilterState(const TableFilterState &) = delete;
	TableFilterState &operator=(const TableFilterState &) = delete;
	virtual ~TableFilterState();

public:
	static unique_ptr<TableFilterState> Initialize(ClientContext &context, const TableFilter &filter);
	unique_ptr<TableFilterCache> CreateCache(Vector &values, idx_t count);

	//! Whether a pure cache plan is available for this filter.
	bool can_cache = false;

public:
	template <class TARGET>
	TARGET &Cast() {
		DynamicCastCheck<TARGET>(this);
		return reinterpret_cast<TARGET &>(*this);
	}
	template <class TARGET>
	const TARGET &Cast() const {
		DynamicCastCheck<TARGET>(this);
		return reinterpret_cast<const TARGET &>(*this);
	}

private:
	friend class TableFilterCache;
	shared_ptr<TableFilterCacheIdentity> cache_identity;
};

struct ExpressionFilterState : public TableFilterState {
public:
	ExpressionFilterState(Context &context, const Expression &expression);
	~ExpressionFilterState() override;

	Context &GetContext() {
		D_ASSERT(executor);
		return executor->GetContext();
	}

	bool TryFilterDictionary(SelectionVector &sel, Vector &vector, idx_t &approved_tuple_count);
	//! Run the fast executor, carrying the selection through it as a bitmap where that pays off
	idx_t FilterFast(SelectionVector &sel, Vector &vector, idx_t scan_count, idx_t &approved_tuple_count);

	unique_ptr<ExpressionExecutor> executor;
	unique_ptr<ExpressionFilterExecutor> fast_executor;
	SelectionVector result_selection;
	bool can_cache_result = false;

private:
	string dictionary_id;
	//! Destroy before the executors, as adaptive caches reference their feedback state.
	unique_ptr<TableFilterCache> dictionary_cache;
	SelectionResult selection;
};

} // namespace duckdb
