//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/function/scalar_function_input.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/function/scalar_function_decl.hpp"

namespace duckdb {

class NodeStatistics;

//! Optional context passed to lambda bind callbacks
struct BindLambdaContext {
	virtual ~BindLambdaContext() = default;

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
};

struct FunctionStatisticsPruneInput {
	FunctionStatisticsPruneInput(const BoundFunctionExpression &function_p,
	                             optional_ptr<const FunctionData> bind_data_p,
	                             const vector<optional_ptr<const BaseStatistics>> &child_stats_p,
	                             optional_ptr<ClientContext> context_p = nullptr)
	    : function(function_p), bind_data(bind_data_p), child_stats(child_stats_p), context(context_p) {
	}

	//! The bound function expression being checked (gives access to the argument expressions)
	const BoundFunctionExpression &function;
	optional_ptr<const FunctionData> bind_data;

	//! Statistics for each function argument (an entry is null if it could not be derived for that argument)
	const vector<optional_ptr<const BaseStatistics>> &child_stats;
	//! Available when pruning through expressions whose statistics callbacks require a client context.
	optional_ptr<ClientContext> context;

	//! Convenience accessor: statistics of the i-th argument, or null if absent / not derivable
	optional_ptr<const BaseStatistics> ChildStats(idx_t i) const {
		return i < child_stats.size() ? child_stats[i] : optional_ptr<const BaseStatistics>();
	}
};

struct FunctionStatisticsInput {
	FunctionStatisticsInput(BoundFunctionExpression &expr_p, cow_ptr<FunctionData> &bind_data_p,
	                        vector<BaseStatistics> &child_stats_p, unique_ptr<Expression> *expr_ptr_p,
	                        optional_ptr<StatisticsPropagator> propagator_p = nullptr,
	                        optional_ptr<const NodeStatistics> node_stats_p = nullptr)
	    : expr(expr_p), bind_data(bind_data_p), child_stats(child_stats_p), expr_ptr(expr_ptr_p),
	      propagator(propagator_p), node_stats(node_stats_p) {
	}

	BoundFunctionExpression &expr;
	//! The bind data of the function - use write() to modify it
	cow_ptr<FunctionData> &bind_data;
	vector<BaseStatistics> &child_stats;
	//! Owning slot of the expression for statistics-based rewrites. Null when the callback is
	//! invoked outside the statistics propagator (e.g. join-order cardinality estimation).
	unique_ptr<Expression> *expr_ptr;
	//! The StatisticsPropagator optimizer pass that invokes this callback. Null when another caller invokes it,
	//! e.g. during filter pruning or cardinality estimation.
	optional_ptr<StatisticsPropagator> propagator;
	//! Statistics of the current operator, when available during statistics propagation.
	optional_ptr<const NodeStatistics> node_stats;

	//! Returns the statistics of the body of the lambda that is the argument at the given index, or nullptr if
	//! they cannot be derived or the argument is not a lambda.
	//! arg_stats: one entry per input that the function passes to the body before the captures, in that order and
	//! not in the order of the lambda's parameters: [index?, element, accumulator?] for the list functions, the
	//! arguments in reverse for invoke. A null entry leaves that input unknown.
	//! capture_stats: one entry per capture, in the order of the captures. Empty leaves the captures unknown.
	//! The body is only rewritten based on the statistics if the StatisticsPropagator invokes this callback.
	DUCKDB_API unique_ptr<BaseStatistics> TryPropagateLambdaStats(ClientContext &context, idx_t lambda_arg_idx,
	                                                              vector<unique_ptr<BaseStatistics>> arg_stats,
	                                                              vector<unique_ptr<BaseStatistics>> capture_stats);
};

struct FunctionModifiedDatabasesInput {
	FunctionModifiedDatabasesInput(optional_ptr<const FunctionData> bind_data_p, StatementProperties &properties)
	    : bind_data(bind_data_p), properties(properties) {
	}

	optional_ptr<const FunctionData> bind_data;
	StatementProperties &properties;
};

struct FunctionBindExpressionInput {
	FunctionBindExpressionInput(ClientContext &context_p, BoundScalarFunction &bound_function,
	                            optional_ptr<const FunctionData> bind_data_p,
	                            vector<unique_ptr<Expression>> &children_p, optional_ptr<Binder> binder_p = nullptr,
	                            optional_ptr<const DecimalWidthLimit> decimal_width_limit_p = nullptr)
	    : context(context_p), bound_function(bound_function), bind_data(bind_data_p), children(children_p),
	      binder(binder_p), decimal_width_limit(decimal_width_limit_p) {
	}

	ClientContext &context;
	BoundScalarFunction &bound_function;
	optional_ptr<const FunctionData> bind_data;
	vector<unique_ptr<Expression>> &children;
	//! The binder of the query the function is bound in, if any
	optional_ptr<Binder> binder;
	//! The fixed limit of a bind outside of a query, if any
	optional_ptr<const DecimalWidthLimit> decimal_width_limit;

	//! The widest DECIMAL the expression constructs: the limit of the binder, the fixed limit, or the setting
	DUCKDB_API DecimalWidthLimit GetDecimalWidthLimit() const;
};

struct FunctionUnbindInput {
	FunctionUnbindInput(const BoundFunctionExpression &expression_p, vector<unique_ptr<ParsedExpression>> children_p);
	~FunctionUnbindInput();

	const BoundFunctionExpression &expression;
	vector<unique_ptr<ParsedExpression>> children;
};

struct FunctionToStringInput {
	FunctionToStringInput(const BoundScalarFunction &bound_function, optional_ptr<const FunctionData> bind_data_p,
	                      const vector<unique_ptr<Expression>> &children_p)
	    : bound_function(bound_function), bind_data(bind_data_p), children(children_p) {
	}

	const BoundScalarFunction &bound_function;
	optional_ptr<const FunctionData> bind_data;
	const vector<unique_ptr<Expression>> &children;

	const Expression &GetChild(idx_t i) const {
		return *children[i];
	}
};

class BindScalarFunctionInput : public BindFunctionInput {
public:
	BindScalarFunctionInput(ClientContext &context_p, BoundScalarFunction &bound_function_p,
	                        vector<unique_ptr<Expression>> &arguments_p, optional_ptr<Binder> binder_p = nullptr,
	                        optional_ptr<const DecimalWidthLimit> decimal_width_limit_p = nullptr)
	    : BindFunctionInput(context_p, bound_function_p, bound_function_p.GetDefinition()->GetSignature(), arguments_p,
	                        binder_p, decimal_width_limit_p),
	      bound_function(bound_function_p) {
	}

	BoundScalarFunction &GetBoundFunction() const {
		return bound_function;
	}

private:
	BoundScalarFunction &bound_function;
};

//! Input of the resolve_types callback - the arguments are read-only, the bound function can be modified
class ResolveScalarFunctionTypesInput : private BindFunctionInput {
public:
	ResolveScalarFunctionTypesInput(ClientContext &context_p, BoundScalarFunction &bound_function_p,
	                                vector<unique_ptr<Expression>> &arguments_p,
	                                optional_ptr<Binder> binder_p = nullptr,
	                                optional_ptr<const DecimalWidthLimit> decimal_width_limit_p = nullptr)
	    : BindFunctionInput(context_p, bound_function_p, bound_function_p.GetDefinition()->GetSignature(), arguments_p,
	                        binder_p, decimal_width_limit_p),
	      bound_function(bound_function_p), arguments(arguments_p) {
	}

	using BindFunctionInput::GetArgumentName;
	using BindFunctionInput::GetClientContext;
	using BindFunctionInput::GetConstant;
	using BindFunctionInput::GetDecimalWidthLimit;
	using BindFunctionInput::GetNonNullConstant;
	using BindFunctionInput::NestedFunctionBinder;
	using BindFunctionInput::TryGetConstant;

	BoundScalarFunction &GetBoundFunction() const {
		return bound_function;
	}
	//! The argument expressions - these must not be modified
	const vector<unique_ptr<Expression>> &GetArguments() const {
		return arguments;
	}
	idx_t GetArgumentCount() const {
		return arguments.size();
	}
	DUCKDB_API const Expression &GetArgument(idx_t arg_idx) const;
	//! The type of the argument expression, before it is cast to the argument type of the bound function
	DUCKDB_API const LogicalType &GetArgumentType(idx_t arg_idx) const;
	DUCKDB_API vector<LogicalType> GetArgumentTypes() const;

private:
	BoundScalarFunction &bound_function;
	const vector<unique_ptr<Expression>> &arguments;
};

} // namespace duckdb
