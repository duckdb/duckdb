#include "duckdb/execution/index/index_scan.hpp"

#include "duckdb/common/algorithm.hpp"
#include "duckdb/common/exception/conversion_exception.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/execution/expression_executor.hpp"
#include "duckdb/execution/index/bound_index.hpp"
#include "duckdb/function/cast/cast_function_set.hpp"
#include "duckdb/function/scalar/comparison_functions.hpp"
#include "duckdb/function/scalar/list_functions.hpp"
#include "duckdb/function/scalar/struct_utils.hpp"
#include "duckdb/parser/column_list.hpp"
#include "duckdb/planner/expression/bound_between_expression.hpp"
#include "duckdb/planner/expression/bound_cast_expression.hpp"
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

bool IsEqualityComparison(ExpressionType type) {
	switch (type) {
	case ExpressionType::COMPARE_EQUAL:
	case ExpressionType::COMPARE_NOTEQUAL:
	case ExpressionType::COMPARE_NOT_DISTINCT_FROM:
	case ExpressionType::COMPARE_DISTINCT_FROM:
		return true;
	default:
		return false;
	}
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
		for (idx_t i = 0; i < index.unbound_expressions.size(); i++) {
			CollectCastKeys(i, *index.unbound_expressions[i]);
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
			return RewriteCastKeyPredicate(*predicate);
		}
		return ExpressionIterator::PreorderReplace(
		    std::move(predicate),
		    [&](const Expression &child) -> unique_ptr<Expression> { return FoldConstant(child); });
	}

private:
	//! An index key formed by built-in equality-invertible (and possibly order-preserving) casts
	struct CastKey {
		idx_t key_index;
		reference<const Expression> source;
		idx_t cast_depth;
		bool order_preserving;
	};

	void CollectCastKeys(idx_t key_index, const Expression &key) {
		if (!BoundCastExpression::IsCast(key)) {
			return;
		}
		auto &casts = CastFunctionSet::Get(input.context);
		bool order_preserving = true;
		idx_t depth = 0;
		reference<const Expression> current = key;
		while (BoundCastExpression::IsCast(current.get())) {
			auto &cast_expr = current.get().Cast<BoundFunctionExpression>();
			if (!BoundCastExpression::HasValidBindData(cast_expr)) {
				break;
			}
			auto &target_type = cast_expr.GetReturnType();
			auto &child = BoundCastExpression::Child(cast_expr);
			auto &source_type = child.GetReturnType();
			if ((BoundCastExpression::IsTryCast(cast_expr) &&
			     BoundCastExpression::CastCanThrow(source_type, target_type, false)) ||
			    !BoundCastExpression::CastIsInvertibleForEquality(casts, source_type, target_type)) {
				break;
			}
			order_preserving = order_preserving && BoundCastExpression::CastIsOrderPreserving(source_type, target_type);
			cast_keys.push_back(CastKey {key_index, child, ++depth, order_preserving});
			current = child;
		}
	}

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
		auto &casts = CastFunctionSet::Get(input.context);
		auto matches = [&](const Expression &expr) {
			if (expr.GetReturnType() != scan_column.GetScanType()) {
				return false;
			}
			reference<const Expression> unwrapped = expr;
			if (BoundCastExpression::IsCast(unwrapped.get())) {
				auto &cast_expr = unwrapped.get().Cast<BoundFunctionExpression>();
				if (!BoundCastExpression::HasValidBindData(cast_expr) || BoundCastExpression::IsTryCast(cast_expr)) {
					return false;
				}
				auto &child = BoundCastExpression::Child(cast_expr);
				if (casts.CanOverrideDefaultCast(child.GetReturnType(), cast_expr.GetReturnType())) {
					return false;
				}
				unwrapped = child;
			}
			idx_t key_column;
			vector<idx_t> key_path;
			return TryGetKeyPath(unwrapped.get(), key_column, key_path) && key_column == ordinal.GetIndex() &&
			       key_path == scan_path;
		};
		for (idx_t i = 0; i < index.unbound_expressions.size(); i++) {
			auto &key = *index.unbound_expressions[i];
			if (matches(key)) {
				return make_uniq<BoundReferenceExpression>(key.GetReturnType(), i);
			}
		}
		for (auto &cast_key : cast_keys) {
			if (matches(cast_key.source.get())) {
				return cast_key.source.get().Copy();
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

	optional_ptr<const CastKey> FindCastKey(const Expression &expr, bool need_order_preserving) const {
		for (auto &cast_key : cast_keys) {
			if ((!need_order_preserving || cast_key.order_preserving) && expr.Equals(cast_key.source.get())) {
				return &cast_key;
			}
		}
		return nullptr;
	}

	unique_ptr<Expression> MakeKeyReference(const CastKey &cast_key) const {
		return make_uniq<BoundReferenceExpression>(index.unbound_expressions[cast_key.key_index]->GetReturnType(),
		                                           cast_key.key_index);
	}

	bool TryCastToKey(const Expression &expr, idx_t depth, Value &value) const {
		if (depth == 0) {
			return true;
		}
		auto &cast_expr = expr.Cast<BoundFunctionExpression>();
		if (!TryCastToKey(BoundCastExpression::Child(cast_expr), depth - 1, value)) {
			return false;
		}
		optional<Value> cast_value;
		try {
			cast_value = value.TryCastAs(input.context, cast_expr.GetReturnType());
		} catch (const ConversionException &) {
			return false;
		}
		if (!cast_value) {
			return false;
		}
		value = std::move(*cast_value);
		return true;
	}

	unique_ptr<Expression> CastConstant(const Expression &expr, const CastKey &cast_key) const {
		Value value;
		if (expr.GetExpressionClass() == ExpressionClass::BOUND_CONSTANT) {
			value = expr.Cast<BoundConstantExpression>().GetValue();
		} else if (!expr.IsFoldable() || !ExpressionExecutor::TryEvaluateScalar(input.context, expr, value)) {
			return nullptr;
		}
		auto &source_type = cast_key.source.get().GetReturnType();
		auto &key_expr = *index.unbound_expressions[cast_key.key_index];
		if (value.IsNull()) {
			if (value.type() != source_type && value.type().id() != LogicalTypeId::SQLNULL) {
				return nullptr;
			}
			return make_uniq<BoundConstantExpression>(Value(key_expr.GetReturnType()));
		}
		if (value.type() != source_type || !TryCastToKey(key_expr, cast_key.cast_depth, value)) {
			return nullptr;
		}
		return make_uniq<BoundConstantExpression>(std::move(value));
	}

	//! Rewrites a comparison, BETWEEN, or IN predicate over a cast key's source expression into key space
	unique_ptr<Expression> RewriteCastKeyPredicate(const Expression &predicate) const {
		if (cast_keys.empty()) {
			return nullptr;
		}
		const auto type = predicate.GetExpressionType();
		if (type == ExpressionType::COMPARE_IN) {
			auto &children = predicate.Cast<BoundOperatorExpression>().GetChildren();
			auto cast_key = children.size() >= 2 ? FindCastKey(*children[0], false) : nullptr;
			if (!cast_key) {
				return nullptr;
			}
			vector<unique_ptr<Expression>> new_children;
			new_children.reserve(children.size());
			new_children.push_back(MakeKeyReference(*cast_key));
			for (idx_t i = 1; i < children.size(); i++) {
				auto constant = CastConstant(*children[i], *cast_key);
				if (!constant) {
					return nullptr;
				}
				new_children.push_back(std::move(constant));
			}
			return make_uniq<BoundOperatorExpression>(ExpressionType::COMPARE_IN, LogicalType::BOOLEAN,
			                                          std::move(new_children));
		}
		if (predicate.GetExpressionClass() != ExpressionClass::BOUND_FUNCTION) {
			return nullptr;
		}
		auto &call = predicate.Cast<BoundFunctionExpression>();
		auto &children = call.GetChildren();
		if (type == ExpressionType::COMPARE_BETWEEN) {
			auto cast_key = children.size() == 3 && BoundBetweenExpression::HasValidBindData(call)
			                    ? FindCastKey(*children[0], true)
			                    : nullptr;
			if (!cast_key) {
				return nullptr;
			}
			auto lower = CastConstant(*children[1], *cast_key);
			auto upper = lower ? CastConstant(*children[2], *cast_key) : nullptr;
			if (!upper) {
				return nullptr;
			}
			return BoundBetweenExpression::Create(input.context, MakeKeyReference(*cast_key), std::move(lower),
			                                      std::move(upper), BoundBetweenExpression::LowerInclusive(call),
			                                      BoundBetweenExpression::UpperInclusive(call));
		}
		if (!BoundComparisonExpression::IsComparison(type) || children.size() != 2) {
			return nullptr;
		}
		const bool need_order = !IsEqualityComparison(type);
		auto left_key = FindCastKey(*children[0], need_order);
		auto cast_key = left_key ? left_key : FindCastKey(*children[1], need_order);
		if (!cast_key) {
			return nullptr;
		}
		auto constant = CastConstant(*children[left_key ? 1 : 0], *cast_key);
		if (!constant) {
			return nullptr;
		}
		auto key_ref = MakeKeyReference(*cast_key);
		return left_key ? BoundComparisonExpression::Create(type, std::move(key_ref), std::move(constant))
		                : BoundComparisonExpression::Create(type, std::move(constant), std::move(key_ref));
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
	//! Keys formed by invertible/order-preserving casts over a source expression
	vector<CastKey> cast_keys;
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

enum class IndexScanResult : uint8_t { COMPLETED, DECLINED, ROW_LIMIT_EXCEEDED };

//! Appends the row ids of the scan of one index instance. The row limit is the one scan init sets if it is unset.
IndexScanResult ScanIndex(const IndexScanTableInput &input, const IndexType &index_type, const BoundIndex &index,
                          const vector<IndexScanKey> &scan_keys, Vector &scan_row_ids, unsafe_vector<row_t> &row_ids,
                          optional_idx &row_limit) {
	IndexScanInitInput init_input {input.context,    index,         index_type.index_info.get(), scan_keys,
	                               input.table_rows, optional_idx()};
	auto state = index_type.scan_init(init_input);
	if (!state) {
		return IndexScanResult::DECLINED;
	}
	if (!row_limit.IsValid()) {
		row_limit = init_input.row_limit;
	}
	const auto max_rows = row_limit.IsValid() ? row_limit.GetIndex() : NumericLimits<idx_t>::Maximum();

	if (!scan_row_ids.GetBufferRef()) {
		scan_row_ids.Initialize();
	}

	IndexScanInput scan_input {input.context, index, index_type.index_info.get(), *state};
	while (true) {
		const auto count = index_type.scan(scan_input, scan_row_ids);
		if (count == 0) {
			return IndexScanResult::COMPLETED;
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
			return IndexScanResult::ROW_LIMIT_EXCEEDED;
		}
	}
}

} // namespace

bool IndexScan::HasScanCallbacks(const IndexType &index_type) {
	return index_type.scan_init && index_type.scan;
}

bool IndexScan::TryScan(const IndexScanTableInput &input, const IndexType &index_type, IndexEntry &entry,
                        unsafe_vector<row_t> &row_ids) {
	row_ids.clear();

	// writers are excluded while the handle is held; other scans are not
	auto handle = entry.GetReadHandle<BoundIndex>();
	auto &index = *handle;
	if (!index.SupportsIndexScan()) {
		return false;
	}
	if (!index.SupportsDeltaIndexes() && !entry.RemovalsVisibleTo(input.visibility_bound)) {
		// a commit this transaction does not see removed rows from the index
		return false;
	}

	const auto scan_keys = GetScanKeys(input, index_type, index);
	if (scan_keys.empty()) {
		return false;
	}

	Vector scan_row_ids(LogicalType::ROW_TYPE, nullptr);
	optional_idx row_limit;
	if (ScanIndex(input, index_type, index, scan_keys, scan_row_ids, row_ids, row_limit) !=
	    IndexScanResult::COMPLETED) {
		return false;
	}
	if (!row_limit.IsValid()) {
		// the deltas of an index without a limit have none either
		row_limit = NumericLimits<idx_t>::Maximum();
	}
	// rows removed for transactions that still see them, and rows added during a checkpoint
	for (const auto delta_type : {IndexDeltaType::DELETED_ROWS_IN_USE, IndexDeltaType::ADDED_DATA}) {
		auto delta = handle.FindDelta(delta_type);
		if (!delta) {
			continue;
		}
		if (ScanIndex(input, index_type, *delta, scan_keys, scan_row_ids, row_ids, row_limit) !=
		    IndexScanResult::COMPLETED) {
			return false;
		}
	}
	SortAndDeduplicate(row_ids);
	return true;
}

} // namespace duckdb
