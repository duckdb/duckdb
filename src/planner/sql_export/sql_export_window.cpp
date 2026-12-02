#include "duckdb/planner/sql_export/bound_expression_sql_exporter_internal.hpp"
#include "duckdb/planner/expression/bound_aggregate_expression.hpp"
#include "duckdb/planner/sql_export_helpers.hpp"
#include "duckdb/planner/expression/bound_cast_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/function/window_function.hpp"
#include "duckdb/planner/expression/bound_window_expression.hpp"

namespace duckdb {

struct WindowSQLFrame {
	optional_ptr<const Expression> order;
	optional_ptr<const Expression> start;
	optional_ptr<const Expression> end;
	unique_ptr<Expression> start_constant;
	unique_ptr<Expression> end_constant;
};

static bool IsRangeOffset(WindowBoundary boundary) {
	return boundary == WindowBoundary::EXPR_PRECEDING_RANGE || boundary == WindowBoundary::EXPR_FOLLOWING_RANGE;
}

//! The SQL offset of a RANGE frame endpoint: the live input the binder's endpoint arithmetic was derived from, or a
//! zero offset when the optimizer reduced that arithmetic to the ordering key
static optional_ptr<const Expression> RangeOffset(const BoundWindowExpression &expression, const WindowSQLFrame &frame,
                                                  const unique_ptr<Expression> &endpoint, WindowBoundary boundary,
                                                  const unique_ptr<WindowRangeBoundary> &origin,
                                                  unique_ptr<Expression> &constant) {
	if (!IsRangeOffset(boundary)) {
		return endpoint.get();
	}
	if (!origin || !endpoint || !frame.order) {
		return nullptr;
	}
	auto &order = expression.OrderBy()[0];
	const bool origin_matches_endpoint = origin->boundary == boundary && origin->direction == order.type;
	if (!origin_matches_endpoint) {
		return nullptr;
	}
	// the type the call was bound with for its offset. The function binder resolves the call from this type and the
	// type of the key, so an offset exported in it binds the recorded call again. It is the type of the call's offset
	// operand unless the call fitted the operand itself: decimal arithmetic casts it to its result type
	auto &offset_type = origin->LogicalOffsetType();
	if (offset_type.IsNumeric() && Expression::Equals(*endpoint, *order.expression)) {
		// the endpoint is the ordering key: the optimizer removed the arithmetic of a zero offset, or folded it over a
		// constant key. Zero binds the call again and yields the key
		constant = make_uniq<BoundConstantExpression>(Value::Numeric(offset_type, 0));
		return constant.get();
	}
	auto input = origin->Match(*endpoint, *frame.order);
	if (!input) {
		return nullptr;
	}
	auto &offset = *input;
	const bool offset_is_constant = offset.GetExpressionClass() == ExpressionClass::BOUND_CONSTANT;
	if (offset_is_constant && offset.Cast<BoundConstantExpression>().GetValue().IsNull()) {
		return nullptr;
	}
	if (offset_type == origin->offset_type) {
		return &offset;
	}
	// an offset the call fitted: exported in the fitted type it is an operand of another call, which over a decimal
	// key binds a result one digit wider than the plan's, or none at all once that passes max_decimal_width
	if (!frame.order->GetReturnType().EqualsIncludingCollation(origin->arguments[0])) {
		return nullptr;
	}
	if (!offset_is_constant) {
		// the call wrapped the offset in a cast from the type it was bound with
		if (!BoundCastExpression::IsCast(offset)) {
			return nullptr;
		}
		auto &cast = offset.Cast<BoundFunctionExpression>();
		const bool is_fit = BoundCastExpression::HasValidBindData(cast) && !BoundCastExpression::IsTryCast(cast) &&
		                    BoundCastExpression::SourceType(cast).EqualsIncludingCollation(offset_type);
		return is_fit ? &BoundCastExpression::Child(cast) : nullptr;
	}
	// the function binder folded the cast of a constant
	auto &fitted = offset.Cast<BoundConstantExpression>().GetValue();
	auto value = fitted.DefaultTryCastAs(offset_type);
	if (!value) {
		return nullptr;
	}
	auto refitted = value->DefaultTryCastAs(origin->offset_type);
	if (!refitted || !Value::NotDistinctFrom(*refitted, fitted)) {
		// the type the call was bound with does not hold the constant the call has now
		return nullptr;
	}
	constant = make_uniq<BoundConstantExpression>(std::move(*value));
	return constant.get();
}

static bool IsOrderDependentBoundary(WindowBoundary boundary) {
	switch (boundary) {
	case WindowBoundary::EXPR_PRECEDING_RANGE:
	case WindowBoundary::EXPR_FOLLOWING_RANGE:
	case WindowBoundary::CURRENT_ROW_GROUPS:
	case WindowBoundary::EXPR_PRECEDING_GROUPS:
	case WindowBoundary::EXPR_FOLLOWING_GROUPS:
		return true;
	default:
		return false;
	}
}

static WindowSQLFrame ReconstructWindowFrame(const BoundWindowExpression &expression) {
	WindowSQLFrame frame;
	if (expression.OrderBy().size() == 1) {
		frame.order = WindowRangeCast::Match(*expression.OrderBy()[0].expression, expression.SQLRangeOrderCasts());
		if (frame.order && expression.SQLRangeOrderType().IsComplete() &&
		    !frame.order->GetReturnType().EqualsIncludingCollation(expression.SQLRangeOrderType())) {
			frame.order = nullptr;
		}
	}
	frame.start = RangeOffset(expression, frame, expression.StartExpr(), expression.WindowStart(),
	                          expression.SQLRangeStartBoundary(), frame.start_constant);
	frame.end = RangeOffset(expression, frame, expression.EndExpr(), expression.WindowEnd(),
	                        expression.SQLRangeEndBoundary(), frame.end_constant);
	return frame;
}

BoundExpressionSQLExportResult BoundExpressionSQLExportState::ExportWindow(const BoundWindowExpression &expression,
                                                                           const LogicalPlanVerificationPath &path) {
	if (expression.AggregateFunction()) {
		return BoundExpressionSQLExportState::PreserveCollation(
		    expression.GetReturnType(), ExportWindowFunction(expression, *expression.AggregateFunction(), path), path);
	}
	D_ASSERT(expression.WindowFunction());
	return BoundExpressionSQLExportState::PreserveCollation(
	    expression.GetReturnType(), ExportWindowFunction(expression, *expression.WindowFunction(), path), path);
}

template <class FUNCTION>
BoundExpressionSQLExportResult
BoundExpressionSQLExportState::ExportWindowFunction(const BoundWindowExpression &expression, const FUNCTION &function,
                                                    const LogicalPlanVerificationPath &path) {
	auto &definition = function.GetDefinition();
	D_ASSERT(definition);
	auto identity = BoundExpressionSQLExportState::DefinitionFunctionIdentity(
	    *definition, function.GetLogicalArguments(), function.GetLogicalReturnType());
	if (!identity.IsValid()) {
		identity.arguments.clear();
		for (auto &child : expression.GetChildren()) {
			identity.arguments.push_back(child->GetReturnType());
		}
		identity.return_type = expression.GetReturnType();
		if (!identity.IsValid()) {
			return BoundExpressionSQLExportResult::Failure({BoundExpressionSQLExportState::InternalExpressionInvariant(
			    path, expression, "Bound window function identity is incomplete")});
		}
		//	Without a complete logical signature the function cannot be rebound from SQL
		return BoundExpressionSQLExportResult::Failure({BoundExpressionSQLExportState::UnsupportedFunction(
		    path, std::move(identity), "The window function does not have a complete logical signature")});
	}
	if (expression.GetChildren().size() != function.GetLogicalArguments().size()) {
		return BoundExpressionSQLExportResult::Failure({BoundExpressionSQLExportState::UnsupportedFunction(
		    path, std::move(identity), "The window function does not retain every SQL argument")});
	}
	auto name = BoundExpressionSQLExportState::RebindableFunctionName(*definition);
	if (!name || !SQLExportHelpers::IsSQLValueType(expression.GetReturnType()) ||
	    definition->GetProperties().GetCaptureArgumentAliases()) {
		return BoundExpressionSQLExportResult::Failure({BoundExpressionSQLExportState::UnsupportedFunction(
		    path, std::move(identity), "The window function no longer represents its logical SQL signature")});
	}
	auto frame = ReconstructWindowFrame(expression);
	if ((expression.StartExpr() && !frame.start) || (expression.EndExpr() && !frame.end)) {
		return BoundExpressionSQLExportResult::Failure({BoundExpressionSQLExportState::UnsupportedFeature(
		    path, "window_range_offset", "The RANGE endpoint does not retain its SQL offset and ordering operand")});
	}

	vector<ChildExpression> source_children;
	for (auto &partition : expression.Partitions()) {
		source_children.emplace_back(partition.get());
	}
	for (auto &order : expression.OrderBy()) {
		source_children.emplace_back(frame.order ? frame.order : order.expression.get());
	}
	for (idx_t i = 0; i < expression.GetChildren().size(); i++) {
		source_children.emplace_back(expression.GetChildren()[i].get());
	}
	if (expression.Filter()) {
		source_children.emplace_back(expression.Filter().get(), LogicalType::BOOLEAN);
	}
	if (expression.StartExpr()) {
		source_children.emplace_back(frame.start);
	}
	if (expression.EndExpr()) {
		source_children.emplace_back(frame.end);
	}
	for (auto &order : expression.ArgOrders()) {
		source_children.emplace_back(order.expression.get());
	}
	vector<unique_ptr<ParsedExpression>> children;
	vector<LogicalPlanVerificationIssue> issues;
	ExportChildren(source_children, path, children, issues);
	if (!issues.empty()) {
		return BoundExpressionSQLExportResult::Failure(std::move(issues));
	}
	auto window = make_uniq<WindowExpression>(name->Catalog().GetIdentifierName(), name->Schema().GetIdentifierName(),
	                                          name->Name().GetIdentifierName());
	window->SetQualifiedName(*name);
	idx_t ordinal = 0;
	for (idx_t i = 0; i < expression.Partitions().size(); i++) {
		window->PartitionsMutable().push_back(std::move(children[ordinal++]));
	}
	// Some functions read the ORDER BY values (the argument ordering if there is one, else the window ordering)
	auto &window_function = expression.WindowFunction();
	bool requires_ordering = window_function && window_function->GetDefinition()->RequiresOrdering();
	// RANGE offsets and GROUPS frames are defined in terms of the ORDER BY
	bool needs_order =
	    IsOrderDependentBoundary(expression.WindowStart()) || IsOrderDependentBoundary(expression.WindowEnd());
	if (requires_ordering && expression.ArgOrders().empty()) {
		needs_order = true;
	}
	for (auto &order : expression.OrderBy()) {
		auto &child = children[ordinal++];
		if (!needs_order && SQLExportHelpers::IsConstantOrderKey(*order.expression, *child)) {
			continue;
		}
		window->OrderByMutable().emplace_back(
		    order.type, order.null_order,
		    SQLExportHelpers::OrderExpression(order.expression->GetReturnType(), std::move(child)));
	}
	auto &named_arguments = function.GetNamedArguments();
	auto positional_count = function.GetPositionalArgumentCount();
	if (!named_arguments.empty() && positional_count + named_arguments.size() != expression.GetChildren().size()) {
		return BoundExpressionSQLExportResult::Failure({BoundExpressionSQLExportState::UnsupportedFunction(
		    path, std::move(identity), "The named SQL arguments are incomplete")});
	}
	for (idx_t i = 0; i < expression.GetChildren().size(); i++) {
		auto argument_name =
		    !named_arguments.empty() && i >= positional_count ? named_arguments[i - positional_count] : Identifier();
		window->GetArgumentsMutable().emplace_back(std::move(argument_name), std::move(children[ordinal++]));
	}
	if (expression.Filter()) {
		window->FilterMutable() = std::move(children[ordinal++]);
	}
	if (expression.StartExpr()) {
		window->StartExprMutable() = std::move(children[ordinal++]);
	}
	if (expression.EndExpr()) {
		window->EndExprMutable() = std::move(children[ordinal++]);
	}
	for (auto &order : expression.ArgOrders()) {
		auto &child = children[ordinal++];
		if (!requires_ordering && SQLExportHelpers::IsConstantOrderKey(*order.expression, *child)) {
			continue;
		}
		window->ArgOrdersMutable().emplace_back(
		    order.type, order.null_order,
		    SQLExportHelpers::OrderExpression(order.expression->GetReturnType(), std::move(child)));
	}
	window->IgnoreNullsMutable() = expression.IgnoreNulls();
	window->HasIgnoreNullsMutable() = expression.IgnoreNulls();
	window->DistinctMutable() = expression.Distinct();
	window->WindowStartMutable() = expression.WindowStart();
	window->WindowEndMutable() = expression.WindowEnd();
	window->WindowExcludeMutable() = expression.WindowExclude();
	unique_ptr<ParsedExpression> result = std::move(window);
	if (SQLExportHelpers::IsSQLRepresentableType(expression.GetReturnType()) && definition->HasBindCallback() &&
	    definition->GetReturnType() != expression.GetReturnType()) {
		return RestoreResultType(expression.GetReturnType(), std::move(result), path);
	}
	return BoundExpressionSQLExportResult::Success(std::move(result));
}

} // namespace duckdb
