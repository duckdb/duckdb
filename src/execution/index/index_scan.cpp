#include "duckdb/execution/index/index_scan.hpp"

#include "duckdb/common/algorithm.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/execution/expression_executor.hpp"
#include "duckdb/execution/index/bound_index.hpp"
#include "duckdb/execution/index/index_type_set.hpp"
#include "duckdb/function/scalar/comparison_functions.hpp"
#include "duckdb/function/scalar/list_functions.hpp"
#include "duckdb/function/scalar/struct_utils.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/parser/column_list.hpp"
#include "duckdb/planner/expression/bound_between_expression.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_comparison_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/expression/bound_operator_expression.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"
#include "duckdb/planner/filter/table_filter_functions.hpp"
#include "duckdb/planner/table_filter_set.hpp"
#include "duckdb/storage/table/data_table_info.hpp"
#include "duckdb/storage/table/scan_state.hpp"
#include "duckdb/storage/table/table_index_list.hpp"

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

//! A conjunct of the filters of the table scan
struct IndexScanPredicate {
	unique_ptr<Expression> expression;
	//! Whether the predicate is a hint the table scan may skip
	bool optional = false;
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

//! The value of an argument, if it is a constant
optional_ptr<const Value> GetConstant(const Expression &expr) {
	if (expr.GetExpressionClass() != ExpressionClass::BOUND_CONSTANT) {
		return nullptr;
	}
	return &expr.Cast<BoundConstantExpression>().GetValue();
}

//! The comparison a function name stands for, INVALID if it is not the name of a comparison
ExpressionType GetComparisonType(const string &function_name) {
	static constexpr std::pair<const char *, ExpressionType> COMPARISONS[] = {
	    {OperatorEqualFun::Name, ExpressionType::COMPARE_EQUAL},
	    {OperatorNotEqualFun::Name, ExpressionType::COMPARE_NOTEQUAL},
	    {"<>", ExpressionType::COMPARE_NOTEQUAL},
	    {OperatorLessThanFun::Name, ExpressionType::COMPARE_LESSTHAN},
	    {OperatorLessThanEqualsFun::Name, ExpressionType::COMPARE_LESSTHANOREQUALTO},
	    {OperatorGreaterThanFun::Name, ExpressionType::COMPARE_GREATERTHAN},
	    {OperatorGreaterThanEqualsFun::Name, ExpressionType::COMPARE_GREATERTHANOREQUALTO},
	    {IsDistinctFromFun::Name, ExpressionType::COMPARE_DISTINCT_FROM},
	    {IsNotDistinctFromFun::Name, ExpressionType::COMPARE_NOT_DISTINCT_FROM}};
	for (auto &comparison : COMPARISONS) {
		if (StringUtil::CIEquals(function_name, comparison.first)) {
			return comparison.second;
		}
	}
	return ExpressionType::INVALID;
}

//! The function of a predicate, as the filter strategies identify it
struct PredicateFunction {
	//! The schema of the function in the system catalog
	string schema;
	string name;
	//! The comparison the function performs, INVALID unless it is a built-in comparison
	ExpressionType comparison = ExpressionType::INVALID;

	//! A function DuckDB provides in the main schema
	static PredicateFunction BuiltIn(const string &name) {
		return PredicateFunction {DEFAULT_SCHEMA, name, ExpressionType::INVALID};
	}
	static PredicateFunction Comparison(const char *name) {
		return PredicateFunction {DEFAULT_SCHEMA, name, GetComparisonType(name)};
	}
};

//! Identifies the function of a call. Returns false for a function of another catalog than the system catalog.
bool GetPredicateFunction(const BoundFunctionExpression &call, PredicateFunction &result) {
	auto &function = call.Function();
	auto &catalog = function.GetCatalogName();
	auto &schema = function.GetSchemaName();
	if (!catalog.empty() && !(catalog == SYSTEM_CATALOG)) {
		return false;
	}
	// a function DuckDB bound without looking it up carries no schema: it is a built-in
	result.schema = schema.empty() ? DEFAULT_SCHEMA : schema.GetIdentifierName();
	result.name = function.GetName().GetIdentifierName();
	// only the built-in comparisons report a comparison as their expression type
	const auto type = call.GetExpressionType();
	result.comparison = BoundComparisonExpression::IsComparison(type) ? type : ExpressionType::INVALID;
	return true;
}

//! Whether the strategy is declared for the function, whatever the arguments
bool MatchesFunction(const IndexFilterStrategy &strategy, const PredicateFunction &function) {
	if (!StringUtil::CIEquals(strategy.function_schema, function.schema)) {
		return false;
	}
	const auto comparison = GetComparisonType(strategy.function_name);
	if (comparison != ExpressionType::INVALID) {
		// the name of a comparison stands for the built-in comparison only
		return comparison == function.comparison;
	}
	return StringUtil::CIEquals(strategy.function_name, function.name);
}

//! Whether the arguments are bound with the argument types of the strategy, if it declares them
bool MatchesArgumentTypes(const IndexFilterStrategy &strategy, const vector<reference<const Expression>> &arguments) {
	auto &types = strategy.argument_types;
	if (types.empty()) {
		return true;
	}
	if (types.size() != arguments.size()) {
		return false;
	}
	for (idx_t i = 0; i < types.size(); i++) {
		if (types[i].id() != LogicalTypeId::ANY && types[i] != arguments[i].get().GetReturnType()) {
			return false;
		}
	}
	return true;
}

bool HasStrategy(const IndexType &index_type, const PredicateFunction &function) {
	for (auto &strategy : index_type.filter_strategies) {
		if (MatchesFunction(strategy, function)) {
			return true;
		}
	}
	return false;
}

//! Matches "function(..., key, ...)" with constants for the other arguments against the filter strategies
void MatchFunction(const IndexType &index_type, const PredicateFunction &function,
                   const vector<reference<const Expression>> &arguments, bool optional, vector<IndexScanKey> &result) {
	for (auto &strategy : index_type.filter_strategies) {
		if (strategy.key_argument >= arguments.size() || !MatchesFunction(strategy, function) ||
		    !MatchesArgumentTypes(strategy, arguments)) {
			continue;
		}
		auto &key = arguments[strategy.key_argument].get();
		if (key.GetExpressionClass() != ExpressionClass::BOUND_REF) {
			continue;
		}
		IndexScanKey scan_key;
		scan_key.key_index = key.Cast<BoundReferenceExpression>().Index();
		scan_key.strategy_id = strategy.strategy_id;
		scan_key.optional = optional;
		bool is_constant = true;
		for (idx_t i = 0; i < arguments.size(); i++) {
			if (i == strategy.key_argument) {
				continue;
			}
			auto value = GetConstant(arguments[i].get());
			if (!value) {
				is_constant = false;
				break;
			}
			scan_key.arguments.push_back(*value);
		}
		if (!is_constant) {
			continue;
		}
		result.push_back(std::move(scan_key));
		return;
	}
}

//! Matches "key IN (constants)" as list_contains(list, key): the list holds the constants that are not NULL
void MatchInList(const IndexType &index_type, const BoundOperatorExpression &in_list, bool optional,
                 vector<IndexScanKey> &result) {
	auto &children = in_list.GetChildren();
	if (children.empty() || children[0]->GetExpressionClass() != ExpressionClass::BOUND_REF) {
		return;
	}
	const auto list_contains = PredicateFunction::BuiltIn(ListContainsFun::Name);
	if (!HasStrategy(index_type, list_contains)) {
		return;
	}
	auto &key_type = children[0]->GetReturnType();
	vector<Value> values;
	for (idx_t i = 1; i < children.size(); i++) {
		auto value = GetConstant(*children[i]);
		if (!value || value->type() != key_type) {
			return;
		}
		if (!value->IsNull()) {
			values.push_back(*value);
		}
	}
	const BoundConstantExpression list(Value::LIST(key_type, std::move(values)));
	MatchFunction(index_type, list_contains, {list, *children[0]}, optional, result);
}

//! Matches a predicate over the keys of the index against the filter strategies of the index type
void MatchPredicate(const IndexType &index_type, const Expression &predicate, bool optional,
                    vector<IndexScanKey> &result) {
	if (predicate.GetExpressionType() == ExpressionType::COMPARE_IN) {
		MatchInList(index_type, predicate.Cast<BoundOperatorExpression>(), optional, result);
		return;
	}
	if (predicate.GetExpressionClass() != ExpressionClass::BOUND_FUNCTION) {
		return;
	}
	auto &call = predicate.Cast<BoundFunctionExpression>();
	vector<reference<const Expression>> arguments;
	for (auto &child : call.GetChildren()) {
		arguments.push_back(*child);
	}
	if (predicate.GetExpressionType() != ExpressionType::COMPARE_BETWEEN) {
		PredicateFunction function;
		if (GetPredicateFunction(call, function)) {
			MatchFunction(index_type, function, arguments, optional, result);
		}
		return;
	}
	// BETWEEN is its two comparisons: the name of the function does not tell which bounds are inclusive
	if (arguments.size() != 3 || !BoundBetweenExpression::HasValidBindData(call)) {
		return;
	}
	const auto lower = BoundBetweenExpression::LowerInclusive(call) ? OperatorGreaterThanEqualsFun::Name
	                                                                : OperatorGreaterThanFun::Name;
	const auto upper =
	    BoundBetweenExpression::UpperInclusive(call) ? OperatorLessThanEqualsFun::Name : OperatorLessThanFun::Name;
	MatchFunction(index_type, PredicateFunction::Comparison(lower), {arguments[0], arguments[1]}, optional, result);
	MatchFunction(index_type, PredicateFunction::Comparison(upper), {arguments[0], arguments[2]}, optional, result);
}

//! The filters of the table scan the index type has a filter strategy for
vector<IndexScanKey> GetScanKeys(const IndexScanTableInput &input, const IndexType &index_type,
                                 const BoundIndex &index) {
	vector<IndexScanKey> result;
	for (auto &predicate : GetKeyPredicates(input, index)) {
		MatchPredicate(index_type, *predicate.expression, predicate.optional, result);
	}
	return result;
}

void SortAndDeduplicate(unsafe_vector<row_t> &row_ids) {
	if (!std::is_sorted(row_ids.begin(), row_ids.end())) {
		std::sort(row_ids.begin(), row_ids.end());
	}
	row_ids.erase(std::unique(row_ids.begin(), row_ids.end()), row_ids.end());
}

//! Initializes the scan of one index instance, nullptr if it declines. The row limit is the one scan init sets if it
//! is unset.
unique_ptr<IndexScanState> InitializeScan(const IndexScanTableInput &input, const IndexType &index_type,
                                          const BoundIndex &index, const vector<IndexScanKey> &scan_keys,
                                          optional_idx &row_limit) {
	IndexScanInitInput init_input {input.context,    index,         index_type.index_info.get(), scan_keys,
	                               input.table_rows, optional_idx()};
	auto state = index_type.scan_init(init_input);
	if (state && !row_limit.IsValid()) {
		row_limit = init_input.row_limit;
	}
	return state;
}

//! Appends the row ids of the initialized scan of one index instance. False if they exceed the row limit.
bool ScanIndex(const IndexScanTableInput &input, const IndexType &index_type, const BoundIndex &index,
               IndexScanState &state, Vector &scan_row_ids, unsafe_vector<row_t> &row_ids, optional_idx row_limit) {
	const auto max_rows = row_limit.IsValid() ? row_limit.GetIndex() : NumericLimits<idx_t>::Maximum();
	IndexScanInput scan_input {input.context, index, index_type.index_info.get(), state};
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
		if (row_ids.size() <= max_rows) {
			continue;
		}
		SortAndDeduplicate(row_ids);
		if (row_ids.size() > max_rows) {
			return false;
		}
	}
}

//! Whether the index type is asked at scan time (scan callbacks) or at planning time (plan callback as well)
bool IsAsked(const IndexType &index_type, bool planning) {
	return IndexScan::HasScanCallbacks(index_type) && (!planning || index_type.scan_plan);
}

//! Offers the callback the indexes of the table that a scan with the filters probes, in order, each with its scan
//! keys and no state, until the callback accepts one. Binds the unbound indexes of the types that are asked first.
//! An index the table scan probes whose type is not asked ends the walk as UNKNOWN.
IndexScanPlan WalkCandidates(const IndexScanTableInput &input, DataTableInfo &info, bool planning,
                             const std::function<bool(IndexScanCandidate &)> &callback) {
	// a row fetch can produce row ids, but not other virtual columns such as row_number
	for (const auto &column : input.scan_columns) {
		if (column.IsVirtualColumn() && !column.IsRowIdColumn()) {
			return IndexScanPlan::NONE;
		}
	}

	// a read does not need an index whose stored keys do not match, so it is left unbound and the scan does without it
	auto &indexes = info.GetIndexes();
	auto &index_types = DBConfig::GetConfig(input.context).GetIndexTypes();
	if (indexes.HasUnbound()) {
		for (auto &registered_type : index_types.GetIndexTypes()) {
			auto index_type = index_types.FindByName(registered_type.name);
			if (index_type && IsAsked(*index_type, planning)) {
				info.BindIndexes(input.context, registered_type.name, true);
			}
		}
	}

	for (auto entry : indexes.BuiltIndexEntries()) {
		if (!entry->AddedBefore(input.visibility_bound)) {
			continue;
		}
		auto index_type = index_types.FindByName(entry->GetIndexType());
		if (!index_type || !IndexScan::HasScanCallbacks(*index_type)) {
			continue;
		}
		const bool asked = IsAsked(*index_type, planning);
		if (entry->GetBindState() != IndexBindState::BOUND) {
			if (asked) {
				continue;
			}
			// the table scan binds and probes it
			return IndexScanPlan::UNKNOWN;
		}
		// writers are excluded while the handle is held, but other scans are not
		IndexScanCandidate candidate(*index_type, entry->GetReadHandle<BoundIndex>());
		auto &index = *candidate.handle;
		if (!index.SupportsDeltaIndexes() && !entry->RemovalsVisibleTo(input.visibility_bound)) {
			// a commit this transaction does not see removed rows from the index
			continue;
		}
		candidate.scan_keys = GetScanKeys(input, *index_type, index);
		if (candidate.scan_keys.empty()) {
			continue;
		}
		if (!asked) {
			return IndexScanPlan::UNKNOWN;
		}
		if (callback(candidate)) {
			return IndexScanPlan::ACCEPTED;
		}
	}
	return IndexScanPlan::NONE;
}

} // namespace

IndexScanCandidate::IndexScanCandidate(const IndexType &index_type, IndexReadHandle<BoundIndex> handle)
    : index_type(index_type), handle(std::move(handle)) {
}

IndexScanCandidate::~IndexScanCandidate() {
}

bool IndexScan::HasScanCallbacks(const IndexType &index_type) {
	return index_type.scan_init && index_type.scan;
}

bool IndexScan::TryCandidates(const IndexScanTableInput &input, DataTableInfo &info,
                              const std::function<bool(IndexScanCandidate &)> &callback) {
	const auto plan = WalkCandidates(input, info, false, [&](IndexScanCandidate &candidate) {
		candidate.state =
		    InitializeScan(input, candidate.index_type, *candidate.handle, candidate.scan_keys, candidate.row_limit);
		return candidate.state && callback(candidate);
	});
	D_ASSERT(plan != IndexScanPlan::UNKNOWN);
	return plan == IndexScanPlan::ACCEPTED;
}

IndexScanPlan IndexScan::PlanCandidates(const IndexScanTableInput &input, DataTableInfo &info,
                                        const std::function<bool(IndexScanCandidate &)> &callback) {
	return WalkCandidates(input, info, true, [&](IndexScanCandidate &candidate) {
		auto &index_type = candidate.index_type;
		IndexScanInitInput plan_input {input.context,       *candidate.handle, index_type.index_info.get(),
		                               candidate.scan_keys, input.table_rows,  optional_idx()};
		if (!index_type.scan_plan(plan_input)) {
			return false;
		}
		candidate.row_limit = plan_input.row_limit;
		return callback(candidate);
	});
}

bool IndexScan::Scan(const IndexScanTableInput &input, IndexScanCandidate &candidate, unsafe_vector<row_t> &row_ids) {
	row_ids.clear();
	auto &index_type = candidate.index_type;
	auto &index = *candidate.handle;

	Vector scan_row_ids(LogicalType::ROW_TYPE);
	auto row_limit = candidate.row_limit;
	if (!ScanIndex(input, index_type, index, *candidate.state, scan_row_ids, row_ids, row_limit)) {
		return false;
	}
	if (!row_limit.IsValid()) {
		// the deltas of an index without a limit have none either
		row_limit = NumericLimits<idx_t>::Maximum();
	}
	// rows removed for transactions that still see them, and rows added during a checkpoint
	for (const auto delta_type : {IndexDeltaType::DELETED_ROWS_IN_USE, IndexDeltaType::ADDED_DATA}) {
		auto delta = candidate.handle.FindDelta(delta_type);
		if (!delta) {
			continue;
		}
		auto delta_state = InitializeScan(input, index_type, *delta, candidate.scan_keys, row_limit);
		if (!delta_state || !ScanIndex(input, index_type, *delta, *delta_state, scan_row_ids, row_ids, row_limit)) {
			return false;
		}
	}
	SortAndDeduplicate(row_ids);
	return true;
}

} // namespace duckdb
