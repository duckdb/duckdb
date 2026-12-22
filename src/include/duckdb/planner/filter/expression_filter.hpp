//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/planner/filter/expression_filter.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/array_ptr.hpp"
#include "duckdb/planner/expression.hpp"
#include "duckdb/planner/expression/bound_comparison_expression.hpp"
#include "duckdb/planner/expression/bound_conjunction_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/table_filter.hpp"

namespace duckdb {
class ExpressionExecutor;
class LogicalGet;
struct DynamicFilterData;

class BoundFunctionExpression;
class BoundLambdaExpression;
class ClientContext;
enum class SelectivityOptionalFilterType : uint8_t;

class ExpressionFilter : public TableFilter {
public:
	static constexpr const TableFilterType TYPE = TableFilterType::EXPRESSION_FILTER;

public:
	explicit ExpressionFilter(unique_ptr<Expression> expr);
	ExpressionFilter(unique_ptr<Expression> expr, vector<ProjectionIndex> column_indexes);

	//! The expression to evaluate
	unique_ptr<Expression> expr;

public:
	bool EvaluateWithConstant(ClientContext &context, const Value &val) const;
	bool EvaluateWithConstant(ExpressionExecutor &executor, const Value &val) const;

	//! Convert a legacy/deserialized TableFilter to an ExpressionFilter using a BoundReferenceExpression(0)
	//! as the column placeholder. The actual column type must be provided by the caller.
	static unique_ptr<ExpressionFilter> FromTableFilter(const TableFilter &filter, const LogicalType &col_type);
	//! Access a runtime ExpressionFilter, failing fast if a legacy filter somehow reached an active code path.
	static const ExpressionFilter &GetExpressionFilter(const TableFilter &filter, const char *context);
	static ExpressionFilter &GetExpressionFilter(TableFilter &filter, const char *context);
	//! Build a COMPARE_IN expression over a single-column filter subject.
	static unique_ptr<Expression> CreateInExpression(unique_ptr<Expression> column, vector<Value> values);
	//! Build an IS NULL/IS NOT NULL expression over a single-column filter subject.
	static unique_ptr<Expression> CreateNullCheckExpression(unique_ptr<Expression> column,
	                                                        ExpressionType expression_type);
	//! Build a single-column filter comparing against a constant.
	static unique_ptr<ExpressionFilter> CreateComparisonFilter(ExpressionType comparison_type, Value constant);
	//! Build an optional mapped filter, keeping its inputs together with their scan-column dependencies.
	static unique_ptr<ExpressionFilter> CreateOptionalFilter(unique_ptr<Expression> predicate,
	                                                         vector<ProjectionIndex> column_indexes);
	static unique_ptr<ExpressionFilter> CreateSelectivityOptionalFilter(unique_ptr<Expression> child_expr,
	                                                                    const LogicalType &column_type,
	                                                                    SelectivityOptionalFilterType type);
	//! Whether evaluation may move across other reorderable scan filters.
	bool CanReorder() const;
	bool IsColumnNotNullFilter() const;
	static bool IsSimpleFilterColumnRef(const Expression &expr);
	//! Copy input-domain verification to the same ordered expression tree. Only value-preserving input reindexing
	//! may differ; callers must preserve child order, even where expression equality ignores it.
	static void CopyVerificationStats(const Expression &source, Expression &target);
	//! Whether a literal IN can use the native single-column scan executor.
	static bool IsNativeInFilter(const Expression &expr);
	//! Whether a native IN is small enough to evaluate using the shared IN-list cutoff.
	static bool IsSmallNativeInFilter(const Expression &expr);
	static bool SupportsConstantFilterPushdown(const LogicalType &type);
	//! Flips comparison_type for a constant on the left
	static optional_ptr<const BoundConstantExpression>
	TryGetColumnConstantComparison(const BoundFunctionExpression &comparison, ExpressionType &comparison_type);

	//! Enhanced CheckStatistics that recognizes standard expression patterns
	static FilterPropagateResult CheckExpressionStatistics(const Expression &expr, const BaseStatistics &stats);
	static FilterPropagateResult CheckExpressionStatistics(optional_ptr<ClientContext> context_p,
	                                                       const Expression &expr, const BaseStatistics &stats);
	static FilterPropagateResult CheckExpressionStatistics(const Expression &expr,
	                                                       array_ptr<const BaseStatistics> input_stats);
	static FilterPropagateResult CheckExpressionStatistics(optional_ptr<ClientContext> context_p,
	                                                       const Expression &expr,
	                                                       array_ptr<const BaseStatistics> input_stats);
	//! Borrow statistics derived for function arguments; null entries denote unknown statistics.
	static FilterPropagateResult
	CheckExpressionStatistics(optional_ptr<ClientContext> context_p, const Expression &expr,
	                          const vector<optional_ptr<const BaseStatistics>> &input_stats);
	//! Prove row truth without treating optional pruning hints as required predicates.
	static FilterPropagateResult CheckRowStatistics(optional_ptr<ClientContext> context, const Expression &expression,
	                                                const BaseStatistics &stats);
	static FilterPropagateResult CheckRowStatistics(optional_ptr<ClientContext> context, const Expression &expression,
	                                                const vector<optional_ptr<const BaseStatistics>> &input_stats);
	//! Check comparisons against non-NULL constants of the statistics' type.
	static FilterPropagateResult CheckZonemapAgainstConstants(const BaseStatistics &stats,
	                                                          ExpressionType comparison_type,
	                                                          array_ptr<const Value> values);
	//! Whether statistics can be propagated through this filter expression
	static bool CanPropagateExpressionStatistics(const Expression &expr);
	//! Derive statistics for an expression over one or more input columns
	static unique_ptr<BaseStatistics> TryGetExpressionStatistics(ClientContext &context, const Expression &expr,
	                                                             array_ptr<const BaseStatistics> input_stats);
	//! Derive statistics for an expression over inputs of which some can have unknown (null) statistics
	static unique_ptr<BaseStatistics>
	TryGetExpressionStatistics(ClientContext &context, const Expression &expr,
	                           const vector<optional_ptr<const BaseStatistics>> &input_stats);
	//! Derive statistics for the body of a lambda from those of its input chunk: the parameters in reverse order,
	//! followed by the captures. Null entries denote unknown statistics.
	static unique_ptr<BaseStatistics>
	TryGetLambdaStatistics(ClientContext &context, const BoundLambdaExpression &lambda,
	                       const vector<optional_ptr<const BaseStatistics>> &input_stats);
	//! Check if an expression tree contains an internal function with the given name
	static bool ContainsInternalFunction(const Expression &expr, const string &func_name);
	//! Check the full expression tree, including optional bind data, for any internal table-filter function
	static bool ContainsInternalTableFilterFunction(const Expression &expr);
	//! Check if an expression tree is entirely optional filter semantics
	static bool IsOptionalExpression(const Expression &expr);
	//! Whether all conjuncts are pruning-only hints with no row-filtering work.
	static bool IsPruningOnlyExpression(const Expression &expr);
	//! Check if the root of an expression tree is an optional filter wrapper
	static bool IsRootOptionalExpression(const Expression &expr);
	//! Child of a root optional filter wrapper
	static optional_ptr<const Expression> GetOptionalFilterChild(const Expression &expr);
	//! Copies shared bind data before returning the child for editing.
	static optional_ptr<Expression> GetOptionalFilterChildMutable(Expression &expr);
	//! Check if a table filter tree is entirely optional filter semantics
	static bool IsOptionalFilter(const TableFilter &filter);
	//! Check if the root of a table filter tree is an optional filter wrapper
	static bool IsRootOptionalFilter(const TableFilter &filter);
	//! Check if the root of a table filter tree is a non-selectivity optional filter wrapper
	static bool IsRootNonSelectivityOptionalFilter(const TableFilter &filter);
	//! If this is an optional/selectivity-optional wrapper around a root dynamic filter,
	//! return the shared dynamic filter state.
	static shared_ptr<DynamicFilterData> GetRootOptionalDynamicFilterData(const TableFilter &filter);
	//! Dynamic filter data under optional wrappers or ANDs
	static shared_ptr<DynamicFilterData> GetOptionalDynamicFilterData(const TableFilter &filter);

	FilterPropagateResult CheckStatistics(const BaseStatistics &stats) const;
	FilterPropagateResult CheckStatistics(ClientContext &context, const BaseStatistics &stats) const;
	string ToString(const string &column_name) const;
	//! Names correspond to the predicate's declared input positions.
	string ToString(array_ptr<const string> column_names) const;
	string DebugToString() const;
	bool Equals(const ExpressionFilter &other) const;
	unique_ptr<ExpressionFilter> Copy() const;
	//! Copy for the same input domain, retaining verification on unchanged expression occurrences.
	unique_ptr<ExpressionFilter> CopyWithVerificationStats() const;
	//! Map declared inputs to this scan's positions, retaining input-domain verification.
	unique_ptr<Expression> CopyForScanInput(idx_t input_count) const;
	unique_ptr<Expression> ToExpression(const Expression &column) const override;
	//! Convert visible scan-input references to logical bindings using the declared scan projections.
	unique_ptr<Expression> ToExpression(const LogicalGet &get, array_ptr<const ProjectionIndex> columns) const;
	//! Check whether a logical expression matches this scan filter without copying or rebinding when possible.
	bool MatchesExpression(const Expression &logical, const LogicalGet &get,
	                       array_ptr<const ProjectionIndex> columns) const;
	//! Normalize a unary filter and its optional predicates to the scan column.
	//! Typed callers must first validate and convert visible logical inputs to scan references.
	static void BindToColumn(unique_ptr<Expression> &expression, optional_ptr<const LogicalType> column_type);
	//! Bind a rewritten logical predicate to the declared scan inputs, using the first slot for repeated columns.
	//! Callers requiring exact slot preservation must retain the original input layout.
	//! This converts representation; it does not ask the reader to accept the predicate.
	static unique_ptr<Expression> ToScanExpression(unique_ptr<Expression> expression, const LogicalGet &get,
	                                               array_ptr<const ProjectionIndex> columns);
	void Serialize(Serializer &serializer) const override;
	static unique_ptr<TableFilter> Deserialize(Deserializer &deserializer);
	static void ReplaceExpressionRecursive(unique_ptr<Expression> &expr, const Expression &column,
	                                       ExpressionType replace_type = ExpressionType::BOUND_REF);

private:
	//! Produce human-readable ToString for internal tablefilter functions
	static string InternalFunctionToString(const BoundFunctionExpression &func_expr, const string &column_name);
	//! Recursively convert expression to friendly string, handling internal functions
	static string ExpressionToFriendlyString(const Expression &expression, const string &column_name);
};

} // namespace duckdb
