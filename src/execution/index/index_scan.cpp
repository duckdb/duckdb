#include "duckdb/execution/index/index_scan.hpp"

#include "duckdb/common/algorithm.hpp"
#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/execution/expression_executor.hpp"
#include "duckdb/execution/index/bound_index.hpp"
#include "duckdb/function/scalar/struct_utils.hpp"
#include "duckdb/parser/column_list.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/expression/bound_operator_expression.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"
#include "duckdb/planner/filter/table_filter_functions.hpp"
#include "duckdb/planner/table_filter_set.hpp"
#include "duckdb/storage/table/index_entry.hpp"
#include "duckdb/storage/table/scan_state.hpp"

namespace duckdb {

namespace {

//! Gets the indexed column and the struct field path a key expression extracts from it (empty for the column itself)
bool TryGetKeyPath(const Expression &expr, idx_t &column, vector<idx_t> &path) {
	if (expr.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
		column = expr.Cast<BoundColumnRefExpression>().Binding().column_index.GetIndex();
		return true;
	}
	if (expr.GetExpressionClass() != ExpressionClass::BOUND_FUNCTION) {
		return false;
	}
	// the struct extracts a scan can push down
	auto &function = expr.Cast<BoundFunctionExpression>();
	const auto &name = function.Function().GetName();
	if (name != "struct_extract" && name != "struct_extract_at" && name != "array_extract") {
		return false;
	}
	auto &children = function.GetChildren();
	if (!function.BindInfo() || children.empty() || children[0]->GetReturnType().id() != LogicalTypeId::STRUCT) {
		return false;
	}
	if (!TryGetKeyPath(*children[0], column, path)) {
		return false;
	}
	path.push_back(function.BindInfo()->Cast<StructExtractBindData>().index);
	return true;
}

//! Rewrites filters over the columns of a table scan into predicates over the keys of an index
class IndexKeyMapper {
public:
	IndexKeyMapper(const IndexScanTableInput &input, const BoundIndex &index) : input(input), index(index) {
		// the references to the indexed columns, as the key expressions spell them
		indexed_columns.resize(index.GetColumnIds().size());
		for (auto &key : index.unbound_expressions) {
			ExpressionIterator::VisitExpression<BoundColumnRefExpression>(
			    *key, [&](const BoundColumnRefExpression &column) {
				    const auto ordinal = column.Binding().column_index.GetIndex();
				    if (ordinal < indexed_columns.size() && !indexed_columns[ordinal]) {
					    indexed_columns[ordinal] = column.Copy();
				    }
			    });
		}
		for (auto &scan_column : input.scan_columns) {
			scan_column_expressions.push_back(MapScanColumn(scan_column));
		}
	}

public:
	//! Whether any of the scan columns is part of the index
	bool MapsAny(array_ptr<const ProjectionIndex> columns) const {
		for (auto &column : columns) {
			if (column.IsValid() && column.GetIndex() < scan_column_expressions.size() &&
			    scan_column_expressions[column.GetIndex()]) {
				return true;
			}
		}
		return false;
	}

	//! Rewrites a predicate over scan columns to the keys of the index: nullptr if it uses anything but the keys
	unique_ptr<Expression> ToKeySpace(unique_ptr<Expression> predicate,
	                                  array_ptr<const ProjectionIndex> columns) const {
		bool is_mapped = true;
		predicate = ExpressionIterator::PreorderReplace<BoundReferenceExpression>(
		    std::move(predicate), [&](const BoundReferenceExpression &ref) -> unique_ptr<Expression> {
			    auto mapped = GetScanColumnExpression(ref, columns);
			    if (!mapped) {
				    is_mapped = false;
				    return nullptr;
			    }
			    return mapped->Copy();
		    });
		if (!is_mapped) {
			return nullptr;
		}
		predicate = ExpressionIterator::PreorderReplace(
		    std::move(predicate),
		    [&](const Expression &child) -> unique_ptr<Expression> { return GetKeyReference(child); });
		bool has_column = false;
		ExpressionIterator::VisitExpression<BoundColumnRefExpression>(
		    *predicate, [&](const BoundColumnRefExpression &) { has_column = true; });
		if (has_column) {
			return nullptr;
		}
		return ExpressionIterator::PreorderReplace(
		    std::move(predicate),
		    [&](const Expression &child) -> unique_ptr<Expression> { return FoldConstant(child); });
	}

private:
	//! The scan column in terms of the index: a key, an indexed column, or nullptr if it is neither
	unique_ptr<Expression> MapScanColumn(const ColumnIndex &scan_column) const {
		if (scan_column.IsVirtualColumn()) {
			return nullptr;
		}
		const auto ordinal = GetIndexedColumn(scan_column.ToLogical());
		if (!ordinal.IsValid()) {
			return nullptr;
		}
		if (!scan_column.IsPushdownExtract()) {
			auto &column = indexed_columns[ordinal.GetIndex()];
			if (!column || scan_column.HasChildren()) {
				return nullptr;
			}
			if (scan_column.HasType() && scan_column.GetScanType() != column->GetReturnType()) {
				return nullptr;
			}
			return column->Copy();
		}

		// the scan extracts a struct field: it is a key if the index is over that field
		vector<idx_t> scan_path;
		reference<const ColumnIndex> current = scan_column;
		while (current.get().IsPushdownExtract()) {
			current = current.get().GetChildIndex(0);
			if (!current.get().HasPrimaryIndex()) {
				return nullptr;
			}
			scan_path.push_back(current.get().GetPrimaryIndex());
		}
		for (idx_t i = 0; i < index.unbound_expressions.size(); i++) {
			auto &key = *index.unbound_expressions[i];
			idx_t key_column;
			vector<idx_t> key_path;
			if (!TryGetKeyPath(key, key_column, key_path)) {
				continue;
			}
			if (key_column == ordinal.GetIndex() && key_path == scan_path &&
			    key.GetReturnType() == scan_column.GetScanType()) {
				return make_uniq<BoundReferenceExpression>(key.GetReturnType(), i);
			}
		}
		return nullptr;
	}

	//! The position of a table column in the columns of the index
	optional_idx GetIndexedColumn(LogicalIndex column) const {
		auto &column_ids = index.GetColumnIds();
		for (idx_t i = 0; i < column_ids.size(); i++) {
			// the index stores physical column ids
			if (input.columns.GetColumn(PhysicalIndex(column_ids[i])).Logical() == column) {
				return i;
			}
		}
		return optional_idx();
	}

	optional_ptr<const Expression> GetScanColumnExpression(const BoundReferenceExpression &ref,
	                                                       array_ptr<const ProjectionIndex> columns) const {
		if (ref.Index() >= columns.size()) {
			return nullptr;
		}
		const auto column = columns[ref.Index()];
		if (!column.IsValid() || column.GetIndex() >= scan_column_expressions.size()) {
			return nullptr;
		}
		auto &mapped = scan_column_expressions[column.GetIndex()];
		if (!mapped || mapped->GetReturnType() != ref.GetReturnType()) {
			return nullptr;
		}
		return mapped.get();
	}

	unique_ptr<Expression> GetKeyReference(const Expression &expr) const {
		for (idx_t i = 0; i < index.unbound_expressions.size(); i++) {
			if (expr.Equals(*index.unbound_expressions[i])) {
				return make_uniq<BoundReferenceExpression>(expr.GetReturnType(), i);
			}
		}
		return nullptr;
	}

	unique_ptr<Expression> FoldConstant(const Expression &expr) const {
		if (expr.GetExpressionClass() == ExpressionClass::BOUND_CONSTANT || !expr.IsFoldable()) {
			return nullptr;
		}
		Value value;
		if (!ExpressionExecutor::TryEvaluateScalar(input.context, expr, value)) {
			return nullptr;
		}
		return make_uniq<BoundConstantExpression>(std::move(value));
	}

private:
	const IndexScanTableInput &input;
	const BoundIndex &index;
	//! For each column of the index, the reference its key expressions use (nullptr if unused)
	vector<unique_ptr<Expression>> indexed_columns;
	//! For each scan column, what it is in terms of the index (nullptr if not part of the index)
	vector<unique_ptr<Expression>> scan_column_expressions;
};

//! Splits a filter into its conjuncts, unwrapping optional filters
void SplitFilter(const Expression &filter, bool optional, vector<IndexScanPredicate> &result) {
	if (filter.GetExpressionType() == ExpressionType::CONJUNCTION_AND) {
		ExpressionIterator::EnumerateChildren(filter,
		                                      [&](const Expression &child) { SplitFilter(child, optional, result); });
		return;
	}
	if (ExpressionFilter::IsRootOptionalExpression(filter)) {
		if (!ExpressionFilter::GetOptionalFilterChild(filter)) {
			return;
		}
		auto child = ExpandOptionalFilterExpression(filter.Cast<BoundFunctionExpression>());
		SplitFilter(*child, true, result);
		return;
	}
	// filters with runtime state cannot be given to an index
	if (ExpressionFilter::ContainsInternalTableFilterFunction(filter)) {
		return;
	}
	IndexScanPredicate predicate;
	predicate.expression = filter.Copy();
	predicate.optional = optional;
	result.push_back(std::move(predicate));
}

//! Whether a row with a NULL in any of the keys the predicate uses can never satisfy it
bool RejectsNullKeys(ClientContext &context, const Expression &predicate, idx_t key_count) {
	if (predicate.PropagatesNullValues()) {
		return true;
	}
	if (predicate.GetExpressionType() == ExpressionType::COMPARE_IN) {
		// NULL IN (constants) is never true
		auto &children = predicate.Cast<BoundOperatorExpression>().GetChildren();
		bool is_constant_list = !children.empty() && children[0]->PropagatesNullValues();
		for (idx_t i = 1; i < children.size(); i++) {
			if (children[i]->GetExpressionType() != ExpressionType::VALUE_CONSTANT) {
				is_constant_list = false;
			}
		}
		if (is_constant_list) {
			return true;
		}
	}
	if (key_count != 1) {
		return false;
	}
	// evaluate the predicate for a NULL key
	auto null_predicate = ExpressionIterator::PreorderReplace<BoundReferenceExpression>(
	    predicate.Copy(), [&](const BoundReferenceExpression &ref) -> unique_ptr<Expression> {
		    return make_uniq<BoundConstantExpression>(Value(ref.GetReturnType()));
	    });
	Value result;
	if (!null_predicate->IsFoldable() || !ExpressionExecutor::TryEvaluateScalar(context, *null_predicate, result)) {
		return false;
	}
	if (result.type().id() != LogicalTypeId::BOOLEAN) {
		return false;
	}
	return result.IsNull() || !BooleanValue::Get(result);
}

//! The filters of the table scan as predicates over the keys of the index.
//! Empty unless they exclude every row with a NULL key, as an index does not have to contain those rows.
vector<IndexScanPredicate> GetKeyPredicates(const IndexScanTableInput &input, const BoundIndex &index) {
	const IndexKeyMapper mapper(input, index);
	const auto key_count = index.unbound_expressions.size();
	vector<bool> rejects_null(key_count, false);
	vector<IndexScanPredicate> result;

	input.filters.VisitFilters([&](const TableFilter &table_filter, array_ptr<const ProjectionIndex> columns) {
		if (!mapper.MapsAny(columns)) {
			return;
		}
		auto &filter = ExpressionFilter::GetExpressionFilter(table_filter, "IndexScan");
		vector<IndexScanPredicate> conjuncts;
		SplitFilter(*filter.expr, false, conjuncts);
		for (auto &conjunct : conjuncts) {
			auto predicate = mapper.ToKeySpace(std::move(conjunct.expression), columns);
			if (!predicate) {
				continue;
			}
			vector<bool> uses_key(key_count, false);
			idx_t used_key_count = 0;
			ExpressionIterator::VisitExpression<BoundReferenceExpression>(*predicate,
			                                                              [&](const BoundReferenceExpression &key) {
				                                                              if (!uses_key[key.Index()]) {
					                                                              uses_key[key.Index()] = true;
					                                                              used_key_count++;
				                                                              }
			                                                              });
			if (used_key_count == 0 || !RejectsNullKeys(input.context, *predicate, used_key_count)) {
				continue;
			}
			for (idx_t i = 0; i < key_count; i++) {
				rejects_null[i] = rejects_null[i] || uses_key[i];
			}
			conjunct.expression = std::move(predicate);
			result.push_back(std::move(conjunct));
		}
	});

	for (auto key_rejects_null : rejects_null) {
		if (!key_rejects_null) {
			result.clear();
		}
	}
	return result;
}

void SortAndDeduplicate(unsafe_vector<row_t> &row_ids) {
	if (!std::is_sorted(row_ids.begin(), row_ids.end())) {
		std::sort(row_ids.begin(), row_ids.end());
	}
	row_ids.erase(std::unique(row_ids.begin(), row_ids.end()), row_ids.end());
}

//! Appends the row ids of the scan of one index instance. Returns false if there are more than the limit.
bool ScanIndex(const IndexScanTableInput &input, const IndexType &index_type, const BoundIndex &index,
               IndexScanBindData &bind_data, Vector &scan_row_ids, unsafe_vector<row_t> &row_ids) {
	IndexScanInitInput init_input {input.context, index, index_type.index_info.get(), bind_data, input.row_limit};
	auto state = index_type.scan_init(init_input);
	if (!state) {
		throw InternalException("Index type \"%s\" did not create a scan state", index_type.name);
	}

	IndexScanInput scan_input {input.context, index, index_type.index_info.get(), bind_data, *state};
	while (true) {
		const auto count = index_type.scan(scan_input, scan_row_ids);
		if (count == 0) {
			return true;
		}
		if (count > STANDARD_VECTOR_SIZE || scan_row_ids.GetVectorType() != VectorType::FLAT_VECTOR) {
			throw InternalException("Index type \"%s\" must scan at most one flat vector of row ids at a time",
			                        index_type.name);
		}
		auto data = FlatVector::GetData<row_t>(scan_row_ids);
		row_ids.insert(row_ids.end(), data, data + count);
		if (row_ids.size() <= input.row_limit) {
			continue;
		}
		SortAndDeduplicate(row_ids);
		if (row_ids.size() > input.row_limit) {
			return false;
		}
	}
}

} // namespace

bool IndexScan::HasScanCallbacks(const IndexType &index_type) {
	return index_type.scan_match && index_type.scan_init && index_type.scan;
}

bool IndexScan::TryScan(const IndexScanTableInput &input, const IndexType &index_type, IndexEntry &entry,
                        unsafe_vector<row_t> &row_ids) {
	row_ids.clear();

	// writers are excluded while the handle is held; other scans are not
	auto handle = entry.GetReadHandle<BoundIndex>();
	auto &index = *handle;
	if (!index.SupportsDeltaIndexes() && !entry.RemovalsVisibleTo(input.visibility_bound)) {
		// a commit this transaction does not see removed rows from the index
		return false;
	}

	auto predicates = GetKeyPredicates(input, index);
	if (predicates.empty()) {
		return false;
	}

	IndexScanMatchInput match_input {
	    input.context,    index,          index_type.index_info.get(), IndexScanMatchKind::FILTER, predicates,
	    input.table_rows, input.row_limit};
	IndexScanMatchOutput match_output;
	auto bind_data = index_type.scan_match(match_input, match_output);
	if (!bind_data) {
		return false;
	}
	for (auto claimed : match_output.claimed_predicates) {
		if (claimed >= predicates.size()) {
			throw InternalException("Index type \"%s\" claimed a predicate it was not offered", index_type.name);
		}
	}
	if (match_output.estimated_rows.IsValid() && match_output.estimated_rows.GetIndex() > input.row_limit) {
		return false;
	}

	Vector scan_row_ids(LogicalType::ROW_TYPE);
	if (!ScanIndex(input, index_type, index, *bind_data, scan_row_ids, row_ids)) {
		return false;
	}
	// rows removed for transactions that still see them, and rows added during a checkpoint
	for (const auto delta_type : {IndexDeltaType::DELETED_ROWS_IN_USE, IndexDeltaType::ADDED_DATA}) {
		auto delta = handle.FindDelta(delta_type);
		if (delta && !ScanIndex(input, index_type, *delta, *bind_data, scan_row_ids, row_ids)) {
			return false;
		}
	}
	SortAndDeduplicate(row_ids);
	return true;
}

} // namespace duckdb
