#include "duckdb/parser/expression/case_expression.hpp"
#include "duckdb/parser/expression/conjunction_expression.hpp"
#include "duckdb/planner/expression/bound_conjunction_expression.hpp"
#include "duckdb/planner/expression/bound_case_expression.hpp"
#include "duckdb/planner/expression/bound_cast_expression.hpp"
#include "duckdb/planner/expression_binder.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/logging/logger.hpp"

namespace duckdb {

static bool WarnCaseDecimalScaleReduction(ClientContext &context, const LogicalType &source_type,
                                          const LogicalType &target_type) {
	if (source_type.id() != LogicalTypeId::DECIMAL || target_type.id() != LogicalTypeId::DECIMAL) {
		return false;
	}
	auto source_scale = DecimalType::GetScale(source_type);
	auto target_scale = DecimalType::GetScale(target_type);
	if (source_scale <= target_scale) {
		return false;
	}
	DUCKDB_LOG_WARNING(context,
	                   "Potential loss of decimal precision while resolving a CASE expression: type %s is being cast "
	                   "to %s, reducing the scale from %d to %d. This may cause values to be rounded.",
	                   source_type.ToString(), target_type.ToString(), source_scale, target_scale);
	return true;
}

BindResult ExpressionBinder::BindExpression(CaseExpression &expr, idx_t depth) {
	ErrorData error;
	unique_ptr<Expression> operand;
	bool share_operand = false;
	auto checks = vector<pair<unique_ptr<Expression>, unique_ptr<Expression>>>::WithCapacity(
	    expr.SimpleChecks().size() + expr.CaseChecks().size());
	// A grouped predicate can be NULL when the operand is present in a different grouping set.
	// Try the complete WHEN condition first, then its individual alternatives.
	unique_ptr<ParsedExpression> searched;
	if (expr.CaseOperand() && HasCompoundGroups()) {
		searched = expr.Copy();
		searched->Cast<CaseExpression>().ConvertToSearched();
	}
	for (idx_t arm_idx = 0; arm_idx < expr.SimpleChecks().size(); arm_idx++) {
		auto &arm = expr.SimpleChecksMutable()[arm_idx];
		optional_ptr<ParsedExpression> predicate;
		if (searched) {
			predicate = searched->Cast<CaseExpression>().CaseChecks()[arm_idx].when_expr.get();
			auto group = TryBindCasePredicate(*predicate, depth);
			if (group) {
				checks.emplace_back(std::move(group), BindChild(arm.then_expr, depth, error));
				continue;
			}
		}
		auto conditions = vector<unique_ptr<Expression>>::WithCapacity(arm.when.size());
		for (idx_t i = 0; i < arm.when.size(); i++) {
			if (predicate && arm.when.size() > 1) {
				auto &alternative = predicate->Cast<ConjunctionExpression>().GetChildren()[i];
				auto group = TryBindCasePredicate(*alternative, depth);
				if (group) {
					conditions.push_back(std::move(group));
					continue;
				}
			}
			// Bind the bare operand only if a comparison needs it. It need not be a grouping key itself.
			if (!operand) {
				operand = BindChild(expr.CaseOperandMutable(), depth, error);
				if (!operand) {
					return BindResult(std::move(error));
				}
				// A subquery can sample or choose an unordered row even without a volatile scalar call.
				share_operand = operand->IsVolatile() || operand->HasSubquery();
			}
			auto &test = arm.when[i];
			auto rhs = BindChild(test.expression, depth, error);
			if (!rhs) {
				return BindResult(std::move(error));
			}
			unique_ptr<Expression> lhs;
			if (share_operand) {
				lhs = make_uniq<BoundCaseOperandExpression>(operand->GetReturnType());
			} else {
				lhs = operand->Copy();
			}
			auto comparison = CreateBoundComparison(test.comparison_type, std::move(lhs), std::move(rhs), error);
			if (!comparison) {
				error.AddQueryLocation(expr);
				return BindResult(std::move(error));
			}
			conditions.push_back(std::move(comparison));
		}
		auto condition = BoundConjunctionExpression::Create(ExpressionType::CONJUNCTION_OR, std::move(conditions));
		checks.emplace_back(std::move(condition), BindChild(arm.then_expr, depth, error));
	}
	for (auto &check : expr.CaseChecksMutable()) {
		auto when_expr = BindChild(check.when_expr, depth, error);
		auto then_expr = BindChild(check.then_expr, depth, error);
		checks.emplace_back(std::move(when_expr), std::move(then_expr));
	}
	auto else_expr = BindChild(expr.ElseMutable(), depth, error);
	if (error.HasError()) {
		return BindResult(std::move(error));
	}
	// the children have been successfully resolved
	// figure out the result type of the CASE expression
	auto return_type = ExpressionBinder::GetExpressionReturnType(*else_expr);
	const auto decimal_width_limit = binder.GetDecimalWidthLimit();
	for (auto &check : checks) {
		auto then_type = ExpressionBinder::GetExpressionReturnType(*check.second);
		if (!LogicalType::TryGetMaxLogicalType(context, return_type, then_type, return_type, decimal_width_limit)) {
			throw BinderException(
			    expr, "Cannot mix values of type %s and %s in CASE expression - an explicit cast is required",
			    return_type.ToString(), then_type.ToString());
		}
	}

	bool warned_about_scale_reduction =
	    WarnCaseDecimalScaleReduction(context, ExpressionBinder::GetExpressionReturnType(*else_expr), return_type);
	for (const auto &check : checks) {
		if (warned_about_scale_reduction) {
			break;
		}
		warned_about_scale_reduction =
		    WarnCaseDecimalScaleReduction(context, ExpressionBinder::GetExpressionReturnType(*check.second), return_type);
	}

	// bind all the individual components of the CASE statement
	auto result = make_uniq<BoundCaseExpression>(return_type);
	result->CaseChecksMutable().reserve(checks.size());
	for (auto &check : checks) {
		BoundCaseCheck result_check;
		result_check.when_expr =
		    BoundCastExpression::AddCastToType(context, std::move(check.first), LogicalType::BOOLEAN);
		result_check.then_expr = BoundCastExpression::AddCastToType(context, std::move(check.second), return_type);
		result->CaseChecksMutable().push_back(std::move(result_check));
	}
	result->ElseMutable() = BoundCastExpression::AddCastToType(context, std::move(else_expr), return_type);
	if (share_operand) {
		result->OperandMutable() = std::move(operand);
	}
	return BindResult(std::move(result));
}
} // namespace duckdb
