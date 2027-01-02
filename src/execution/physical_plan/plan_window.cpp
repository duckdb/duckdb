#include "duckdb/execution/operator/aggregate/physical_streaming_window.hpp"
#include "duckdb/execution/operator/aggregate/physical_window.hpp"
#include "duckdb/execution/operator/projection/physical_projection.hpp"
#include "duckdb/execution/expression_executor.hpp"
#include "duckdb/execution/physical_plan_generator.hpp"
#include "duckdb/function/aggregate/distributive_function_utils.hpp"
#include "duckdb/function/aggregate/distributive_functions.hpp"
#include "duckdb/function/function_binder.hpp"
#include "duckdb/function/window_function.hpp"
#include "duckdb/optimizer/apply_functional_dependencies.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression_binder/base_select_binder.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/planner/expression/bound_window_expression.hpp"
#include "duckdb/planner/operator/logical_window.hpp"
#include "duckdb/main/settings/optimizer.hpp"

namespace duckdb {

namespace {

using ucc_set_t = vector<column_binding_set_t>;
using bindings_t = vector<ColumnBinding>;

// §4.2: Ranking functions require UCC partitions
bool IsRankingFunction(BoundWindowExpression &wexpr) {
	//	Aggregates are not ranking
	if (wexpr.AggregateFunction()) {
		return false;
	}

	return wexpr.WindowFunction()->IsRanking();
}

bool HasDegenerateFrameCase1(ClientContext &client, BoundWindowExpression &wexpr) {
	if (IsRankingFunction(wexpr)) {
		return false;
	}

	const auto start_boundary = wexpr.WindowStart();
	const auto end_boundary = wexpr.WindowEnd();
	if (start_boundary == WindowBoundary::CURRENT_ROW_ROWS && end_boundary == WindowBoundary::CURRENT_ROW_ROWS) {
		return true;
	}

	if (start_boundary != WindowBoundary::EXPR_PRECEDING_ROWS && end_boundary != WindowBoundary::EXPR_FOLLOWING_ROWS) {
		return false;
	}

	auto &start_expr = wexpr.StartExpr();
	if (!start_expr || !start_expr->IsFoldable()) {
		return false;
	}
	const auto start_val = ExpressionExecutor::EvaluateScalar(client, *start_expr);
	if (start_val.IsNull() || start_val.GetValue<int64_t>()) {
		return false;
	}

	auto &end_expr = wexpr.EndExpr();
	if (!end_expr || !end_expr->IsFoldable()) {
		return false;
	}
	const auto end_val = ExpressionExecutor::EvaluateScalar(client, *end_expr);
	if (end_val.IsNull() || end_val.GetValue<int64_t>()) {
		return false;
	}

	return true;
}

bool HasDegenerateFrameCase2(BoundWindowExpression &wexpr) {
	if (IsRankingFunction(wexpr)) {
		return false;
	}

	switch (wexpr.WindowStart()) {
	case WindowBoundary::CURRENT_ROW_RANGE:
	case WindowBoundary::CURRENT_ROW_GROUPS:
		break;
	default:
		return false;
	}
	switch (wexpr.WindowEnd()) {
	case WindowBoundary::CURRENT_ROW_RANGE:
	case WindowBoundary::CURRENT_ROW_GROUPS:
		break;
	default:
		return false;
	}
	return wexpr.WindowExclude() == WindowExcludeMode::TIES;
}

ColumnBinding GetColumnBinding(const Expression &expr, const bindings_t &bindings) {
	switch (expr.GetExpressionType()) {
	case ExpressionType::BOUND_COLUMN_REF:
		return expr.Cast<BoundColumnRefExpression>().Binding();
	case ExpressionType::BOUND_REF: {
		//	Hoisted keys are not child columns
		const auto index = expr.Cast<BoundReferenceExpression>().Index();
		if (index < bindings.size()) {
			return bindings.at(index);
		}
		break;
	}
	default:
		break;
	}

	//	Return invalid binding, which will not be in the UCCs
	return ColumnBinding();
}

bool HasDegenerateFrameCase3(BoundWindowExpression &wexpr, const ucc_set_t &uccs, const bindings_t &bindings) {
	if (IsRankingFunction(wexpr)) {
		return false;
	}

	switch (wexpr.WindowStart()) {
	case WindowBoundary::CURRENT_ROW_RANGE:
	case WindowBoundary::CURRENT_ROW_GROUPS:
		break;
	default:
		return false;
	}
	switch (wexpr.WindowEnd()) {
	case WindowBoundary::CURRENT_ROW_RANGE:
	case WindowBoundary::CURRENT_ROW_GROUPS:
		break;
	default:
		return false;
	}

	auto &order_bys = wexpr.OrderBy();
	if (order_bys.empty()) {
		return false;
	}

	for (const auto &ucc : uccs) {
		auto fds = ucc;
		for (const auto &order : order_bys) {
			fds.erase(GetColumnBinding(*order.expression, bindings));
		}
		if (fds.empty()) {
			return true;
		}
	}

	return false;
}

bool HasDegenerateFrameCase4(BoundWindowExpression &wexpr, const ucc_set_t &uccs, const bindings_t &bindings) {
	auto &partition_bys = wexpr.Partitions();
	if (partition_bys.empty()) {
		return false;
	}

	for (const auto &ucc : uccs) {
		auto fds = ucc;
		for (const auto &expr : partition_bys) {
			fds.erase(GetColumnBinding(*expr, bindings));
		}
		if (fds.empty()) {
			return true;
		}
	}

	return false;
}

bool HasDegenerateFrame(ClientContext &client, BoundWindowExpression &wexpr, const ucc_set_t &uccs,
                        const bindings_t &bindings) {
	//	From https://www.vldb.org/pvldb/vol19/p3525-lindner.pdf §4 Frame Analysis
	const bool case_iv = HasDegenerateFrameCase4(wexpr, uccs, bindings);
	const bool case_i_iv = case_iv || HasDegenerateFrameCase1(client, wexpr) || HasDegenerateFrameCase2(wexpr) ||
	                       HasDegenerateFrameCase3(wexpr, uccs, bindings);
	if (!case_i_iv) {
		return false;
	}

	//	Aggregates are simple
	if (wexpr.AggregateFunction()) {
		return true;
	}

	//	For window functions, we need to check their bounds needs
	const BoundWindowFunction wfunc(*wexpr.WindowFunction());
	if (!wfunc.HasBoundsCallback()) {
		return false;
	}

	WindowBoundsSet bounds;
	wfunc.GetBoundsCallback()(bounds, wexpr);

	//	Partition-only functions can only use case iv
	const auto part_bounds = bounds.count(WindowBounds::PARTITION_BEGIN) + bounds.count(WindowBounds::PARTITION_END);
	if (part_bounds == bounds.size()) {
		return case_iv;
	}

	//	Everything else can use cases i-iv
	return case_i_iv;
}

bool HoistVolatileKey(unique_ptr<Expression> &key, const idx_t input_width, vector<unique_ptr<Expression>> &hoisted) {
	if (!key->IsVolatile()) {
		return false;
	}
	auto ref = make_uniq<BoundReferenceExpression>(key->GetReturnType(), input_width + hoisted.size());
	hoisted.emplace_back(std::move(key));
	key = std::move(ref);
	return true;
}

bool ReplaceKey(unique_ptr<Expression> &expr, const Expression &key, const Expression &ref) {
	if (expr->Equals(key)) {
		expr = ref.Copy();
		return true;
	}
	bool replaced = false;
	ExpressionIterator::EnumerateChildren(
	    *expr, [&](unique_ptr<Expression> &child) { replaced = ReplaceKey(child, key, ref) || replaced; });
	return replaced;
}

//	RANGE boundaries are bound as offsets from a copy of the ordering key
void ReplaceRangeKey(const WindowBoundary boundary, unique_ptr<Expression> &expr, const Expression &key,
                     const Expression &ref) {
	switch (boundary) {
	case WindowBoundary::EXPR_PRECEDING_RANGE:
	case WindowBoundary::EXPR_FOLLOWING_RANGE:
		break;
	default:
		return;
	}
	if (!ReplaceKey(expr, key, ref)) {
		throw InternalException("Window RANGE boundary does not reference its volatile ordering key");
	}
}

//	COUNT(*) reads its answer off the size of the frame, but with a FILTER it has to test every row of the frame.
//	It has no argument to build a segment tree over, so count a constant instead.
void AddFilteredCountArgument(BoundWindowExpression &wexpr) {
	auto &aggregate = wexpr.AggregateFunctionMutable();
	if (!aggregate || !wexpr.Filter() || !wexpr.GetChildren().empty()) {
		return;
	}
	//	Compare the function and not its name: an extension can have a COUNT of its own
	if (*aggregate != BoundAggregateFunction(CountStarFun::GetFunction())) {
		return;
	}
	aggregate = make_uniq<BoundAggregateFunction>(CountFunctionBase::GetFunction());
	wexpr.GetChildrenMutable().push_back(make_uniq<BoundConstantExpression>(Value::BOOLEAN(true)));
}

}; // namespace

PhysicalOperator &PhysicalPlanGenerator::CreatePlan(LogicalWindow &op) {
	D_ASSERT(op.children.size() == 1);

	//	Extract the UCCs for simplifications
	auto &child = *op.children[0];
	const auto uccs = ApplyFunctionalDependencies::GetUniqueColumnCombinations(child);
	const auto bindings = child.GetColumnBindings();

	op.estimated_cardinality = op.EstimateCardinality(context);
	reference<PhysicalOperator> plan = CreatePlanRecursive(child);
#ifdef DEBUG
	for (auto &expr : op.expressions) {
		D_ASSERT(expr->IsWindow());
	}
#endif

	op.estimated_cardinality = op.EstimateCardinality(context);

	// Slice types
	auto types = op.types;
	const auto input_width = types.size() - op.expressions.size();
	types.resize(input_width);

	//	Evaluate volatile keys exactly once per row by projecting them below the window operators
	vector<unique_ptr<Expression>> hoisted;
	for (auto &expr : op.expressions) {
		auto &wexpr = expr->Cast<BoundWindowExpression>();
		for (auto &partition : wexpr.PartitionsMutable()) {
			HoistVolatileKey(partition, input_width, hoisted);
		}
		for (auto &order : wexpr.OrderByMutable()) {
			if (!HoistVolatileKey(order.expression, input_width, hoisted)) {
				continue;
			}
			const auto &key = *hoisted.back();
			ReplaceRangeKey(wexpr.WindowStart(), wexpr.StartExprMutable(), key, *order.expression);
			ReplaceRangeKey(wexpr.WindowEnd(), wexpr.EndExprMutable(), key, *order.expression);
		}
		for (auto &order : wexpr.ArgOrdersMutable()) {
			HoistVolatileKey(order.expression, input_width, hoisted);
		}
	}
	if (!hoisted.empty()) {
		vector<unique_ptr<Expression>> select_list;
		for (idx_t i = 0; i < input_width; ++i) {
			select_list.emplace_back(make_uniq<BoundReferenceExpression>(types[i], i));
		}
		for (auto &key : hoisted) {
			types.emplace_back(key->GetReturnType());
			select_list.emplace_back(std::move(key));
		}
		auto &proj = Make<PhysicalProjection>(types, std::move(select_list), op.estimated_cardinality);
		proj.children.push_back(plan);
		plan = proj;
	}
	const auto input_types = types;

	// Identify streaming windows, partitioned windows and degenerate frames (0,1)
	using Columns = set<column_t>;
	const bool enable_optimizer = Settings::Get<EnableOptimizerSetting>(context);
	const bool can_stream = enable_optimizer && (plan.get().GetSources().size() == 1);
	vector<idx_t> blocking_windows;
	vector<idx_t> streaming_windows;
	vector<idx_t> partitioned_windows;
	vector<idx_t> degenerate_frames;
	vector<Columns> partitioned_columns;
	for (idx_t expr_idx = 0; expr_idx < op.expressions.size(); expr_idx++) {
		auto &wexpr = op.expressions[expr_idx]->Cast<BoundWindowExpression>();
		vector<column_t> partition_vec;
		Columns partition_columns;
		if (HasDegenerateFrame(context, wexpr, uccs, bindings)) {
			degenerate_frames.emplace_back(expr_idx);
		} else if (can_stream && PhysicalStreamingWindow::IsStreamingFunction(context, wexpr)) {
			streaming_windows.push_back(expr_idx);
		} else {
			AddFilteredCountArgument(wexpr);
			if (!wexpr.Partitions().empty() &&
			    HasSingleValuePartitions(context, wexpr.Partitions(), plan, partition_vec)) {
				partition_columns.insert(partition_vec.begin(), partition_vec.end());
				partitioned_windows.push_back(expr_idx);
			} else {
				blocking_windows.push_back(expr_idx);
			}
		}
		//	Index these by expr_idx so we don't have to move them...
		partitioned_columns.emplace_back(std::move(partition_columns));
	}

	// 	Streaming takes priority over partitioning
	const bool has_streaming = !streaming_windows.empty();
	if (has_streaming) {
		for (auto &expr_idx : partitioned_windows) {
			blocking_windows.emplace_back(expr_idx);
		}
		partitioned_windows.clear();
	}

	//	Find the widest partitioning supported by the input
	if (!partitioned_windows.empty()) {
		vector<idx_t> remaining;
		auto widest = *std::max_element(partitioned_windows.begin(), partitioned_windows.end(),
		                                [&](const idx_t lhs, const idx_t rhs) {
			                                return partitioned_columns[lhs].size() < partitioned_columns[rhs].size();
		                                });
		for (auto &expr_idx : partitioned_windows) {
			if (partitioned_columns[expr_idx] == partitioned_columns[widest]) {
				remaining.emplace_back(expr_idx);
			} else {
				blocking_windows.emplace_back(expr_idx);
			}
		}
		remaining.swap(partitioned_windows);
	}

	//	Restore blocking function order
	std::sort(blocking_windows.begin(), blocking_windows.end());

	// Process the window functions by sharing the partition/order definitions
	unordered_map<idx_t, idx_t> projection_map;
	vector<vector<idx_t>> window_expressions;
	idx_t special_count = 0;
	auto output_pos = input_types.size();
	auto &special_windows = streaming_windows.empty() ? partitioned_windows : streaming_windows;
	while (!blocking_windows.empty() || !special_windows.empty()) {
		const bool process_blocking = special_windows.empty();
		auto &remaining = process_blocking ? blocking_windows : special_windows;
		special_count += process_blocking ? 0 : 1;

		// Find all functions that share the partitioning of the first remaining expression
		auto over_idx = remaining[0];

		vector<idx_t> matching;
		vector<idx_t> unprocessed;
		for (const auto &expr_idx : remaining) {
			D_ASSERT(op.expressions[expr_idx]->GetExpressionClass() == ExpressionClass::BOUND_WINDOW);
			auto &wexpr = op.expressions[expr_idx]->Cast<BoundWindowExpression>();

			// Just record the first one (it defines the partition)
			if (over_idx == expr_idx) {
				matching.emplace_back(expr_idx);
				continue;
			}

			// If it is in a different partition, skip it
			const auto &over_expr = op.expressions[over_idx]->Cast<BoundWindowExpression>();
			if (!over_expr.PartitionsAreEquivalent(wexpr)) {
				unprocessed.emplace_back(expr_idx);
				continue;
			}

			// CSE Elimination: Search for a previous match (volatile expressions must not be deduplicated)
			bool cse = false;
			if (!wexpr.IsVolatile()) {
				for (idx_t i = 0; i < matching.size(); ++i) {
					const auto match_idx = matching[i];
					auto &match_expr = op.expressions[match_idx]->Cast<BoundWindowExpression>();
					if (wexpr.Equals(match_expr)) {
						projection_map[input_width + expr_idx] = output_pos + i;
						cse = true;
						break;
					}
				}
			}
			if (cse) {
				continue;
			}

			// Is there a common sort prefix?
			const auto prefix = over_expr.GetSharedOrders(wexpr);
			if (prefix != MinValue<idx_t>(over_expr.OrderBy().size(), wexpr.OrderBy().size())) {
				unprocessed.emplace_back(expr_idx);
				continue;
			}
			matching.emplace_back(expr_idx);

			// Switch to the longer prefix
			if (prefix < wexpr.OrderBy().size()) {
				over_idx = expr_idx;
			}
		}
		remaining.swap(unprocessed);

		// Remember the projection order
		for (const auto &expr_idx : matching) {
			projection_map[input_width + expr_idx] = output_pos++;
		}

		window_expressions.emplace_back(std::move(matching));
	}

	// Build the window operators
	for (idx_t i = 0; i < window_expressions.size(); ++i) {
		// Extract the matching expressions
		const auto &matching = window_expressions[i];
		vector<unique_ptr<Expression>> select_list;
		for (const auto &expr_idx : matching) {
			select_list.emplace_back(std::move(op.expressions[expr_idx]));
			types.emplace_back(op.types[input_width + expr_idx]);
		}

		//	Apply the limit to the last window. For now this is always at most the second blocking operator,
		//	but if we ever make the optimiser smart enough to separate functions,
		//	we will need to enforce placing the limiting expression in the last window.
		const auto partition_limit = i + 1 == window_expressions.size() ? op.partition_limit : optional_idx();

		// Chain the new window operator on top of the plan
		if (i >= special_count) {
			auto &window =
			    Make<PhysicalWindow>(context, types, std::move(select_list), op.estimated_cardinality, partition_limit);
			window.children.push_back(plan);
			plan = window;
		} else if (has_streaming) {
			auto &window =
			    Make<PhysicalStreamingWindow>(types, std::move(select_list), op.estimated_cardinality, partition_limit);
			window.children.push_back(plan);
			plan = window;
		} else {
			const auto expr_idx = matching[0];
			auto &partitions = partitioned_columns[expr_idx];
			vector<column_t> partition_vec(partitions.begin(), partitions.end());
			auto &window = Make<PhysicalWindow>(context, types, std::move(select_list), op.estimated_cardinality,
			                                    std::move(partition_vec), partition_limit);
			window.children.push_back(plan);
			plan = window;
		}
	}

	// Put everything back into place if it moved
	vector<unique_ptr<Expression>> select_list(op.types.size());
	// The inputs don't move
	for (idx_t i = 0; i < input_width; ++i) {
		select_list[i] = make_uniq<BoundReferenceExpression>(op.types[i], i);
	}
	// The outputs have been rearranged
	for (const auto &p : projection_map) {
		select_list[p.first] = make_uniq<BoundReferenceExpression>(op.types[p.first], p.second);
	}
	// Evaluate the degenerate functions as scalar window functions
	FunctionBinder binder(context);
	for (const auto &expr_idx : degenerate_frames) {
		auto &wexpr = op.expressions[expr_idx]->Cast<BoundWindowExpression>();
		select_list[input_width + expr_idx] = binder.BindScalarWindowFunction(wexpr, input_types);
	}

	auto &proj = Make<PhysicalProjection>(op.types, std::move(select_list), op.estimated_cardinality);
	proj.children.push_back(plan);
	plan = proj;

	return plan;
}

} // namespace duckdb
