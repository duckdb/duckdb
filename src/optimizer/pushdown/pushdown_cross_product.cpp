#include "duckdb/optimizer/filter_pushdown.hpp"
#include "duckdb/common/algorithm.hpp"
#include "duckdb/function/cast/cast_function_set.hpp"
#include "duckdb/function/function_binder.hpp"
#include "duckdb/function/scalar/operators.hpp"
#include "duckdb/function/table/table_scan.hpp"
#include "duckdb/optimizer/in_clause_rewriter.hpp"
#include "duckdb/planner/expression/bound_between_expression.hpp"
#include "duckdb/planner/expression/bound_cast_expression.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_comparison_expression.hpp"
#include "duckdb/planner/expression/expression_barrier.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"
#include "duckdb/planner/logical_operator_visitor.hpp"
#include "duckdb/planner/operator/logical_comparison_join.hpp"
#include "duckdb/planner/operator/logical_cross_product.hpp"
#include "duckdb/planner/operator/logical_filter.hpp"
#include "duckdb/planner/operator/logical_empty_result.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/subquery/has_volatile_expressions.hpp"

namespace duckdb {

using Filter = FilterPushdown::Filter;

static unique_ptr<Expression> WidenArithmeticKeyInput(ClientContext &context, const Expression &input,
                                                      const LogicalType &decimal_type) {
	if (input.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
		if (input.Cast<BoundColumnRefExpression>().Depth() != 0) {
			return nullptr;
		}
	} else if (input.GetExpressionClass() != ExpressionClass::BOUND_CONSTANT) {
		return nullptr;
	}
	if (!BoundCastExpression::CastIsInvertibleForEquality(CastFunctionSet::Get(context), input.GetReturnType(),
	                                                      decimal_type)) {
		return nullptr;
	}
	return BoundCastExpression::AddCastToType(context, input.Copy(), decimal_type);
}

static unique_ptr<Expression> WidenArithmeticKeyOperand(ClientContext &context, const Expression &operand,
                                                        const LogicalType &decimal_type,
                                                        const LogicalType &result_type) {
	if (operand.GetExpressionClass() != ExpressionClass::BOUND_FUNCTION) {
		return WidenArithmeticKeyInput(context, operand, result_type);
	}
	const auto &arithmetic = operand.Cast<BoundFunctionExpression>();
	const auto &name = arithmetic.Function().GetName();
	if (arithmetic.GetChildren().size() != 2 || (name != "+" && name != "-")) {
		return nullptr;
	}
	const auto &type = operand.GetReturnType();
	const auto builtin = name == "+" ? AddFunction::GetFunction(type, type) : SubtractFunction::GetFunction(type, type);
	if (arithmetic.Function().GetStatisticsCallback() != builtin.GetStatisticsCallback()) {
		return nullptr;
	}
	vector<unique_ptr<Expression>> arguments;
	for (const auto &child : arithmetic.GetChildren()) {
		if (child->GetReturnType() != type) {
			return nullptr;
		}
		auto widened = WidenArithmeticKeyInput(context, *child, decimal_type);
		if (!widened) {
			return nullptr;
		}
		arguments.push_back(std::move(widened));
	}
	auto function = name == "+" ? AddFunction::GetFunction(decimal_type, decimal_type)
	                            : SubtractFunction::GetFunction(decimal_type, decimal_type);
	FunctionBinder binder(context);
	return binder.BindScalarFunction(function, std::move(arguments), true);
}

static unique_ptr<Expression> TryArithmeticJoinKey(ClientContext &context, const Expression &left,
                                                   const Expression &right) {
	if (left.GetExpressionClass() != ExpressionClass::BOUND_FUNCTION &&
	    right.GetExpressionClass() != ExpressionClass::BOUND_FUNCTION) {
		return nullptr;
	}
	const auto &type = left.GetReturnType();
	if (right.GetReturnType() != type || !type.IsIntegral() || !type.IsSigned() ||
	    type.InternalType() == PhysicalType::INT128) {
		return nullptr;
	}
	unordered_set<TableIndex> left_bindings, right_bindings;
	LogicalJoin::GetExpressionBindings(left, left_bindings);
	LogicalJoin::GetExpressionBindings(right, right_bindings);
	if (left_bindings.empty() || right_bindings.empty() ||
	    std::any_of(left_bindings.begin(), left_bindings.end(),
	                [&](TableIndex binding) { return right_bindings.count(binding) != 0; })) {
		return nullptr;
	}
	uint32_t width, scale;
	if (!type.GetDecimalProperties(width, scale)) {
		return nullptr;
	}
	const auto decimal_type = LogicalType::DECIMAL(width, scale);
	const auto result_type = LogicalType::DECIMAL(width + 1, scale);
	// The arithmetic binder may cast its arguments to the result type.
	if (!BoundCastExpression::CastIsInvertibleForEquality(CastFunctionSet::Get(context), decimal_type, result_type)) {
		return nullptr;
	}
	auto widened_left = WidenArithmeticKeyOperand(context, left, decimal_type, result_type);
	auto widened_right = WidenArithmeticKeyOperand(context, right, decimal_type, result_type);
	if (!widened_left || !widened_right) {
		return nullptr;
	}
	auto candidate = BoundComparisonExpression::Bind(context, ExpressionType::COMPARE_EQUAL, std::move(widened_left),
	                                                 std::move(widened_right));
	if (ExpressionBarrier::Required(*candidate)) {
		return nullptr;
	}
	return candidate;
}

static bool HasObservableArithmeticJoinInput(const LogicalOperator &op) {
	if (op.HasLocalSideEffects() || (op.type == LogicalOperatorType::LOGICAL_GET &&
	                                 op.Cast<LogicalGet>().function.stability == FunctionStability::VOLATILE)) {
		return true;
	}
	bool observable = false;
	LogicalOperatorVisitor::EnumerateExpressions(op, [&](const unique_ptr<Expression> *expression) {
		observable |= HasVolatileExpressionsIgnoringError(**expression) || (*expression)->HasSubquery() ||
		              ExpressionBarrier::Contains(**expression);
	});
	return observable || std::any_of(op.children.begin(), op.children.end(),
	                                 [](const auto &child) { return HasObservableArithmeticJoinInput(*child); });
}

struct ArithmeticJoinCandidate {
	reference<LogicalOperator> filter;
	unique_ptr<Expression> expression;
};

static bool FiltersOverCrossProduct(const LogicalOperator &filter) {
	optional_ptr<const LogicalOperator> input = filter.children[0].get();
	while (input->type == LogicalOperatorType::LOGICAL_FILTER && !input->Cast<LogicalFilter>().HasProjectionMap()) {
		input = input->children[0].get();
	}
	return input->type == LogicalOperatorType::LOGICAL_CROSS_PRODUCT;
}

static void CollectArithmeticJoinCandidates(ClientContext &context, LogicalOperator &op, bool streaming_limit,
                                            vector<ArithmeticJoinCandidate> &candidates) {
	// An ORDER BY consumes its entire input even when the consumer stops after a LIMIT.
	if (op.type == LogicalOperatorType::LOGICAL_ORDER_BY) {
		streaming_limit = false;
	} else if (op.type == LogicalOperatorType::LOGICAL_LIMIT) {
		streaming_limit = true;
	}
	if (!streaming_limit && op.type == LogicalOperatorType::LOGICAL_FILTER && FiltersOverCrossProduct(op)) {
		for (const auto &expression : op.expressions) {
			if (expression->GetExpressionType() != ExpressionType::COMPARE_EQUAL ||
			    !BoundComparisonExpression::IsComparison(*expression) || !expression->CanThrow()) {
				continue;
			}
			const auto &comparison = expression->Cast<BoundFunctionExpression>();
			auto candidate = TryArithmeticJoinKey(context, BoundComparisonExpression::Left(comparison),
			                                      BoundComparisonExpression::Right(comparison));
			if (candidate) {
				candidates.push_back({op, std::move(candidate)});
			}
		}
	}
	for (auto &child : op.children) {
		CollectArithmeticJoinCandidates(context, *child, streaming_limit, candidates);
	}
}

bool FilterPushdown::AddArithmeticJoinKeys(ClientContext &context, LogicalOperator &op) {
	vector<ArithmeticJoinCandidate> candidates;
	CollectArithmeticJoinCandidates(context, op, false, candidates);
	if (candidates.empty() || HasObservableArithmeticJoinInput(op)) {
		return false;
	}
	for (auto &candidate : candidates) {
		// A true checked comparison also satisfies the widened comparison.
		candidate.filter.get().expressions.push_back(std::move(candidate.expression));
	}
	return true;
}

static void RemoveRedundantArithmeticKeys(ClientContext &context, LogicalComparisonJoin &join) {
	if (join.join_type != JoinType::INNER || join.conditions.size() < 2) {
		return;
	}
	vector<unique_ptr<Expression>> redundant;
	for (const auto &condition : join.conditions) {
		if (!condition.IsComparison() || condition.GetComparisonType() != ExpressionType::COMPARE_EQUAL ||
		    ExpressionBarrier::Required(condition.GetLHS()) || ExpressionBarrier::Required(condition.GetRHS())) {
			continue;
		}
		auto candidate = TryArithmeticJoinKey(context, condition.GetLHS(), condition.GetRHS());
		if (candidate) {
			redundant.push_back(std::move(candidate));
		}
	}
	if (redundant.empty()) {
		return;
	}
	for (idx_t i = join.conditions.size(); i > 0; i--) {
		const auto &condition = join.conditions[i - 1];
		if (!condition.IsComparison() || condition.GetComparisonType() != ExpressionType::COMPARE_EQUAL) {
			continue;
		}
		for (const auto &candidate : redundant) {
			const auto &comparison = candidate->Cast<BoundFunctionExpression>();
			if (condition.GetLHS().Equals(BoundComparisonExpression::Left(comparison)) &&
			    condition.GetRHS().Equals(BoundComparisonExpression::Right(comparison))) {
				join.conditions.erase_at(i - 1);
				break;
			}
		}
	}
}

void FilterPushdown::RemoveRedundantArithmeticJoinKeys(ClientContext &context, LogicalOperator &op) {
	if (op.type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
		RemoveRedundantArithmeticKeys(context, op.Cast<LogicalComparisonJoin>());
	}
	for (auto &child : op.children) {
		RemoveRedundantArithmeticJoinKeys(context, *child);
	}
}

static bool IsSafeCastJoinScan(const LogicalOperator &op) {
	if (op.type != LogicalOperatorType::LOGICAL_GET) {
		return false;
	}
	const auto &scan = op.Cast<LogicalGet>();
	if (scan.function.function != TableScanFunction::GetFunction().function || scan.dynamic_filters ||
	    scan.extra_info.sample_options || scan.has_pushed_projection) {
		return false;
	}
	bool safe = true;
	scan.table_filters.VisitFilters([&](const TableFilter &filter, array_ptr<const ProjectionIndex>) {
		if (filter.filter_type != TableFilterType::EXPRESSION_FILTER) {
			safe = false;
			return;
		}
		const auto &expr = *filter.Cast<ExpressionFilter>().expr;
		safe &= !ExpressionBarrier::Required(expr) && !ExpressionBarrier::Contains(expr);
	});
	return safe;
}

static optional<JoinCondition> TryCastJoinKey(ClientContext &context, const Expression &expr, TableIndex left_scan,
                                              TableIndex right_scan) {
	if (!BoundComparisonExpression::IsComparison(expr) || expr.GetExpressionType() != ExpressionType::COMPARE_EQUAL) {
		return {};
	}
	const auto &comparison = expr.Cast<BoundFunctionExpression>();
	const auto &left = BoundComparisonExpression::Left(comparison);
	const auto &right = BoundComparisonExpression::Right(comparison);
	const auto cast_on_left = BoundCastExpression::IsCast(left);
	const auto &cast_key = cast_on_left ? left : right;
	const auto &plain_key = cast_on_left ? right : left;
	if (!BoundCastExpression::IsCast(cast_key) || plain_key.GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF) {
		return {};
	}
	const auto &cast = cast_key.Cast<BoundFunctionExpression>();
	const auto &type = cast.GetReturnType();
	if (!BoundCastExpression::HasValidBindData(cast) || BoundCastExpression::IsTryCast(cast) ||
	    (type != LogicalType::INTEGER && type != LogicalType::BIGINT)) {
		return {};
	}
	const auto &raw = BoundCastExpression::Child(cast);
	if (raw.GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF || raw.GetReturnType() != LogicalType::VARCHAR ||
	    CastFunctionSet::Get(context).CanOverrideDefaultCast(raw.GetReturnType(), type)) {
		return {};
	}
	const auto &text_ref = raw.Cast<BoundColumnRefExpression>();
	const auto &key_ref = plain_key.Cast<BoundColumnRefExpression>();
	const auto text_table = text_ref.Binding().table_index;
	const auto key_table = key_ref.Binding().table_index;
	const bool text_on_left = text_table == left_scan && key_table == right_scan;
	const bool text_on_right = text_table == right_scan && key_table == left_scan;
	if (text_ref.Depth() != 0 || key_ref.Depth() != 0 || (!text_on_left && !text_on_right)) {
		return {};
	}
	auto candidate =
	    BoundCastExpression::Create(raw.Copy(), type, BoundCastExpression::GetBoundCast(cast).Copy(), true);
	if (ExpressionBarrier::Required(*candidate)) {
		return {};
	}
	auto key = plain_key.Copy();
	if (text_on_right) {
		std::swap(candidate, key);
	}
	return JoinCondition(std::move(candidate), std::move(key), ExpressionType::COMPARE_EQUAL);
}

static void ReplaceCrossProductWithCastJoin(ClientContext &context, LogicalFilter &filter) {
	auto &cross = filter.children[0];
	if (!IsSafeCastJoinScan(*cross->children[0]) || !IsSafeCastJoinScan(*cross->children[1])) {
		return;
	}
	const auto left_scan = cross->children[0]->Cast<LogicalGet>().table_index;
	const auto right_scan = cross->children[1]->Cast<LogicalGet>().table_index;
	for (const auto &expression : filter.expressions) {
		auto key = TryCastJoinKey(context, *expression, left_scan, right_scan);
		if (!key) {
			continue;
		}
		// Use the new key only to find candidates. The original WHERE still evaluates at the join output.
		vector<JoinCondition> conditions;
		conditions.push_back(std::move(*key));
		cross = LogicalComparisonJoin::CreateJoin(JoinType::INNER, JoinRefType::REGULAR, std::move(cross->children[0]),
		                                          std::move(cross->children[1]), std::move(conditions));
		return;
	}
}

static void AddCastJoinCandidates(ClientContext &context, LogicalOperator &op, bool preserve_input) {
	// A streaming consumer can stop before a later residual throws.
	if (op.type == LogicalOperatorType::LOGICAL_LIMIT) {
		return;
	}
	// Ordinary pushdown can separate observable predicates into adjacent filters.
	preserve_input &=
	    op.type == LogicalOperatorType::LOGICAL_FILTER || op.type == LogicalOperatorType::LOGICAL_PROJECTION;
	if (op.type == LogicalOperatorType::LOGICAL_FILTER) {
		auto &filter = op.Cast<LogicalFilter>();
		preserve_input |= std::any_of(filter.expressions.begin(), filter.expressions.end(), [](const auto &expr) {
			return expr->IsVolatile() || expr->HasSubquery() || ExpressionBarrier::Contains(*expr);
		});
		if (!preserve_input && filter.children[0]->type == LogicalOperatorType::LOGICAL_CROSS_PRODUCT) {
			ReplaceCrossProductWithCastJoin(context, filter);
		}
	}
	for (auto &child : op.children) {
		AddCastJoinCandidates(context, *child, preserve_input);
	}
}

void FilterPushdown::AddCastJoinKeys(ClientContext &context, LogicalOperator &op) {
	AddCastJoinCandidates(context, op, false);
}

static bool HasTransitiveJoinBounds(const vector<unique_ptr<Filter>> &filters) {
	unordered_set<TableIndex> bound_tables;
	for (auto &filter : filters) {
		if (filter->bindings.size() != 1) {
			continue;
		}
		auto &expr = *filter->filter;
		bool has_bound = false;
		if (BoundComparisonExpression::IsComparison(expr)) {
			auto &comparison = expr.Cast<BoundFunctionExpression>();
			has_bound = BoundComparisonExpression::Left(comparison).IsFoldable() ||
			            BoundComparisonExpression::Right(comparison).IsFoldable();
		} else if (expr.GetExpressionType() == ExpressionType::COMPARE_BETWEEN) {
			auto &between = expr.Cast<BoundFunctionExpression>();
			has_bound = BoundBetweenExpression::LowerBound(between).IsFoldable() ||
			            BoundBetweenExpression::UpperBound(between).IsFoldable();
		}
		if (has_bound) {
			bound_tables.insert(*filter->bindings.begin());
		}
	}
	if (bound_tables.empty()) {
		return false;
	}
	for (auto &filter : filters) {
		if (filter->bindings.size() < 2 || !BoundComparisonExpression::IsComparison(*filter->filter)) {
			continue;
		}
		auto &comparison = filter->filter->Cast<BoundFunctionExpression>();
		auto type = comparison.GetExpressionType();
		if (type != ExpressionType::COMPARE_GREATERTHAN && type != ExpressionType::COMPARE_GREATERTHANOREQUALTO &&
		    type != ExpressionType::COMPARE_LESSTHAN && type != ExpressionType::COMPARE_LESSTHANOREQUALTO) {
			continue;
		}
		auto &right = BoundComparisonExpression::Right(comparison);
		if (right.GetExpressionType() == ExpressionType::BOUND_COLUMN_REF &&
		    bound_tables.count(right.Cast<BoundColumnRefExpression>().Binding().table_index)) {
			return true;
		}
	}
	return false;
}

unique_ptr<LogicalOperator> FilterPushdown::PushdownCrossProduct(unique_ptr<LogicalOperator> op) {
	D_ASSERT(op->children.size() > 1);
	auto left_pushdown = CreateChildPushdown();
	auto right_pushdown = CreateChildPushdown();
	vector<unique_ptr<Expression>> join_expressions;
	vector<unique_ptr<Expression>> deferred_filters;
	auto join_ref_type = JoinRefType::REGULAR;
	switch (op->type) {
	case LogicalOperatorType::LOGICAL_CROSS_PRODUCT:
		break;
	default:
		throw InternalException("Unsupported join type for cross product push down");
	}
	unordered_set<TableIndex> left_bindings, right_bindings;
	if (!filters.empty()) {
		// Recombine useful join bounds before distributing filters to the inputs.
		if (HasTransitiveJoinBounds(filters)) {
			if (PushFilters() == FilterResult::UNSATISFIABLE) {
				return make_uniq<LogicalEmptyResult>(std::move(op));
			}
			GenerateFilters();
		}
		// check to see into which side we should push the filters
		// first get the LHS and RHS bindings
		LogicalJoin::GetTableReferences(*op->children[0], left_bindings);
		LogicalJoin::GetTableReferences(*op->children[1], right_bindings);
		// now check the set of filters
		for (auto &f : filters) {
			auto side = JoinSide::GetJoinSide(f->bindings, left_bindings, right_bindings);
			if (f->filter->IsVolatile()) {
				// Keep volatile filters on the complete cross-product input.
				deferred_filters.push_back(std::move(f->filter));
				continue;
			}
			if (side == JoinSide::LEFT) {
				// bindings match left side: push into left
				left_pushdown.filters.push_back(std::move(f));
			} else if (side == JoinSide::RIGHT) {
				right_pushdown.filters.push_back(std::move(f));
			} else {
				D_ASSERT(side == JoinSide::BOTH || side == JoinSide::NONE);
				if (InClauseRewriter::HasRewritableInClause(*f->filter)) {
					deferred_filters.push_back(std::move(f->filter));
				} else {
					// bindings match both: turn into join condition
					join_expressions.push_back(std::move(f->filter));
				}
			}
		}
	}

	op->children[0] = left_pushdown.Rewrite(std::move(op->children[0]));
	op->children[1] = right_pushdown.Rewrite(std::move(op->children[1]));

	unique_ptr<LogicalOperator> result;
	if (!join_expressions.empty()) {
		// join conditions found: turn into inner join
		// extract join conditions
		vector<JoinCondition> conditions;
		const auto join_type = JoinType::INNER;
		LogicalComparisonJoin::ExtractJoinConditions(GetContext(), join_type, join_ref_type, op->children[0],
		                                             op->children[1], left_bindings, right_bindings, join_expressions,
		                                             conditions);
		// create the join from the join conditions
		result = LogicalComparisonJoin::CreateJoin(join_type, join_ref_type, std::move(op->children[0]),
		                                           std::move(op->children[1]), std::move(conditions));

		// possible cases are: AnyJoin, ComparisonJoin, or Filter + ComparisonJoin
		if (op->has_estimated_cardinality) {
			// set the estimated cardinality of the new operator
			result->SetEstimatedCardinality(op->estimated_cardinality);
			if (result->type == LogicalOperatorType::LOGICAL_FILTER) {
				// if the new operators are Filter + ComparisonJoin, also set the estimated cardinality for the join
				D_ASSERT(result->children[0]->type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN);
				result->children[0]->SetEstimatedCardinality(op->estimated_cardinality);
			}
		}
	} else {
		// no join conditions found: keep as cross product
		D_ASSERT(op->type == LogicalOperatorType::LOGICAL_CROSS_PRODUCT);
		result = std::move(op);
	}
	if (deferred_filters.empty()) {
		return result;
	}
	auto filter = make_uniq<LogicalFilter>();
	filter->expressions = std::move(deferred_filters);
	filter->children.push_back(std::move(result));
	if (filter->children[0]->has_estimated_cardinality) {
		filter->SetEstimatedCardinality(filter->children[0]->estimated_cardinality);
	}
	return std::move(filter);
}

} // namespace duckdb
