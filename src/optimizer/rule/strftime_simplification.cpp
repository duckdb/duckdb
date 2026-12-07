#include "duckdb/optimizer/rule/strftime_simplification.hpp"

#include "duckdb/common/enums/expression_type.hpp"
#include "duckdb/common/limits.hpp"
#include "duckdb/common/operator/add.hpp"
#include "duckdb/common/types/date.hpp"
#include "duckdb/common/types/interval.hpp"
#include "duckdb/common/types/time.hpp"
#include "duckdb/common/types/timestamp.hpp"
#include "duckdb/execution/expression_executor.hpp"
#include "duckdb/function/scalar/strftime_format.hpp"
#include "duckdb/optimizer/expression_rewriter.hpp"
#include "duckdb/optimizer/matcher/expression_matcher.hpp"
#include "duckdb/optimizer/matcher/function_matcher.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_comparison_expression.hpp"
#include "duckdb/planner/expression/bound_conjunction_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"

namespace duckdb {

namespace {

//! Exposes parsed specifiers/literals from StrfTimeFormat for exact injectivity verification and round-trip formatting.
struct StrftimeFormatInspector : public StrfTimeFormat {
	const vector<StrTimeSpecifier> &GetSpecifiers() const {
		return specifiers;
	}
	const vector<string> &GetLiterals() const {
		return literals;
	}
	string FormatForDateTime(date_t date, int32_t data[8]) const {
		auto len = GetLength(date, data, nullptr);
		string out(len, '\0');
		if (len > 0) {
			FormatString(date, data, nullptr, &out[0]);
		}
		return out;
	}
};

//! Map fixed-width calendar specifiers to contiguous hierarchy level 0..5, or -1 if unsupported.
int SpecifierLevel(StrTimeSpecifier spec) {
	switch (spec) {
	case StrTimeSpecifier::YEAR_DECIMAL:
		return 0;
	case StrTimeSpecifier::MONTH_DECIMAL_PADDED:
		return 1;
	case StrTimeSpecifier::DAY_OF_MONTH_PADDED:
		return 2;
	case StrTimeSpecifier::HOUR_24_PADDED:
		return 3;
	case StrTimeSpecifier::MINUTE_PADDED:
		return 4;
	case StrTimeSpecifier::SECOND_PADDED:
		return 5;
	default:
		return -1;
	}
}

bool ParseStrictTwoDigits(const string &s, idx_t pos, int32_t &out) {
	if (pos + 2 > s.size()) {
		return false;
	}
	char c0 = s[pos];
	char c1 = s[pos + 1];
	if (c0 < '0' || c0 > '9' || c1 < '0' || c1 > '9') {
		return false;
	}
	out = (c0 - '0') * 10 + (c1 - '0');
	return true;
}

bool ParseStrictSignedInt32(const string &s, idx_t pos, idx_t len, int32_t &out) {
	if (len == 0 || pos + len > s.size()) {
		return false;
	}
	idx_t i = pos;
	bool neg = false;
	if (s[i] == '-') {
		neg = true;
		i++;
		if (i == pos + len) {
			return false;
		}
	}
	int64_t acc = 0;
	for (; i < pos + len; i++) {
		char c = s[i];
		if (c < '0' || c > '9') {
			return false;
		}
		acc = acc * 10 + (c - '0');
		if (acc > int64_t(NumericLimits<int32_t>::Maximum()) + 1) {
			return false;
		}
	}
	int64_t signed_val = neg ? -acc : acc;
	if (signed_val < NumericLimits<int32_t>::Minimum() || signed_val > NumericLimits<int32_t>::Maximum()) {
		return false;
	}
	out = static_cast<int32_t>(signed_val);
	return true;
}

} // namespace

StrftimeSimplificationRule::StrftimeSimplificationRule(ExpressionRewriter &rewriter) : Rule(rewriter) {
	auto op = make_uniq<ComparisonExpressionMatcher>();
	op->policy = SetMatcher::Policy::UNORDERED;

	auto func = make_uniq<FunctionExpressionMatcher>();
	func->function = make_uniq<SpecificFunctionMatcher>("strftime");
	func->matchers.push_back(make_uniq<ExpressionMatcher>());
	func->matchers.push_back(make_uniq<ExpressionMatcher>());
	func->policy = SetMatcher::Policy::ORDERED;

	auto constant = make_uniq<FoldableConstantMatcher>();

	op->matchers.push_back(std::move(func));
	op->matchers.push_back(std::move(constant));
	root = std::move(op);
}

unique_ptr<Expression> StrftimeSimplificationRule::Apply(LogicalOperator &op, vector<reference<Expression>> &bindings,
                                                         bool &changes_made, bool is_root) {
	auto &comparison = bindings[0].get().Cast<BoundFunctionExpression>();
	auto cmp_type = comparison.GetExpressionType();
	if (cmp_type != ExpressionType::COMPARE_EQUAL && cmp_type != ExpressionType::COMPARE_NOTEQUAL) {
		return nullptr;
	}

	auto &left = BoundComparisonExpression::Left(comparison);
	auto &right = BoundComparisonExpression::Right(comparison);
	// Require default binary VARCHAR comparison (no custom collation such as NOCASE/NOACCENT).
	if (left.GetReturnType().id() != LogicalTypeId::VARCHAR || right.GetReturnType().id() != LogicalTypeId::VARCHAR ||
	    !StringType::GetCollation(left.GetReturnType()).empty() ||
	    !StringType::GetCollation(right.GetReturnType()).empty()) {
		return nullptr;
	}

	// Identify strftime() and foldable RHS directly from comparison operands (avoids relying on UNORDERED binding
	// slots).
	auto is_strftime = [](const Expression &expr) {
		return expr.GetExpressionClass() == ExpressionClass::BOUND_FUNCTION &&
		       expr.Cast<BoundFunctionExpression>().Function().GetName() == "strftime" &&
		       expr.Cast<BoundFunctionExpression>().GetChildren().size() == 2;
	};
	const BoundFunctionExpression *strftime_ptr = nullptr;
	const Expression *rhs_ptr = nullptr;
	if (is_strftime(left) && right.IsFoldable()) {
		strftime_ptr = &left.Cast<BoundFunctionExpression>();
		rhs_ptr = &right;
	} else if (is_strftime(right) && left.IsFoldable()) {
		strftime_ptr = &right.Cast<BoundFunctionExpression>();
		rhs_ptr = &left;
	} else {
		return nullptr;
	}
	auto &strftime_expr = *strftime_ptr;
	auto &rhs_expr = *rhs_ptr;

	// strftime supports both (data, format) and (format, data) argument orders.
	const Expression *col_expr_ptr = nullptr;
	const Expression *fmt_expr_ptr = nullptr;
	auto &arg0 = *strftime_expr.GetChildren()[0];
	auto &arg1 = *strftime_expr.GetChildren()[1];
	auto t0 = arg0.GetReturnType().id();
	auto t1 = arg1.GetReturnType().id();
	if ((t0 == LogicalTypeId::DATE || t0 == LogicalTypeId::TIMESTAMP) && t1 == LogicalTypeId::VARCHAR &&
	    arg1.IsFoldable()) {
		col_expr_ptr = &arg0;
		fmt_expr_ptr = &arg1;
	} else if ((t1 == LogicalTypeId::DATE || t1 == LogicalTypeId::TIMESTAMP) && t0 == LogicalTypeId::VARCHAR &&
	           arg0.IsFoldable()) {
		col_expr_ptr = &arg1;
		fmt_expr_ptr = &arg0;
	} else {
		return nullptr;
	}

	// Require a direct column reference so we never duplicate arbitrary/volatile sub-expressions.
	if (col_expr_ptr->GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF) {
		return nullptr;
	}
	auto col_type_id = col_expr_ptr->GetReturnType().id();

	Value fmt_val;
	Value rhs_val;
	if (!ExpressionExecutor::TryEvaluateScalar(GetContext(), *fmt_expr_ptr, fmt_val) || fmt_val.IsNull()) {
		return nullptr;
	}
	if (!ExpressionExecutor::TryEvaluateScalar(GetContext(), rhs_expr, rhs_val) || rhs_val.IsNull()) {
		return nullptr;
	}

	const auto &fmt_str = StringValue::Get(fmt_val);
	const auto &target_str = StringValue::Get(rhs_val);
	if (target_str == "infinity" || target_str == "-infinity") {
		return nullptr;
	}

	StrftimeFormatInspector inspector;
	if (!StrTimeFormat::ParseFormatSpecifier(fmt_str, inspector).empty()) {
		return nullptr;
	}
	const auto &specs = inspector.GetSpecifiers();
	const auto &literals = inspector.GetLiterals();
	if (specs.empty() || literals.size() != specs.size() + 1) {
		return nullptr;
	}

	// Verify specifiers form a unique, contiguous prefix {0..max_level} starting at YEAR_DECIMAL (%Y).
	// Because every specifier except %Y has fixed width 2, the preimage of target_str is uniquely determined.
	bool seen[6] = {false, false, false, false, false, false};
	int max_level = -1;
	for (auto spec : specs) {
		int lvl = SpecifierLevel(spec);
		if (lvl < 0 || seen[lvl]) {
			return nullptr;
		}
		seen[lvl] = true;
		if (lvl > max_level) {
			max_level = lvl;
		}
	}
	for (int lvl = 0; lvl <= max_level; lvl++) {
		if (!seen[lvl]) {
			return nullptr;
		}
	}

	idx_t fixed_len = static_cast<idx_t>(max_level) * 2;
	for (const auto &lit : literals) {
		fixed_len += lit.size();
	}
	if (target_str.size() <= fixed_len) {
		return nullptr;
	}
	idx_t year_len = target_str.size() - fixed_len;

	int32_t parts[6] = {0, 1, 1, 0, 0, 0}; // year, month, day, hour, minute, second
	idx_t pos = 0;
	for (idx_t i = 0; i <= specs.size(); i++) {
		const auto &lit = literals[i];
		if (pos + lit.size() > target_str.size() || target_str.compare(pos, lit.size(), lit) != 0) {
			return nullptr;
		}
		pos += lit.size();
		if (i == specs.size()) {
			break;
		}
		int lvl = SpecifierLevel(specs[i]);
		if (lvl == 0) {
			if (!ParseStrictSignedInt32(target_str, pos, year_len, parts[0])) {
				return nullptr;
			}
			pos += year_len;
		} else {
			if (!ParseStrictTwoDigits(target_str, pos, parts[lvl])) {
				return nullptr;
			}
			pos += 2;
		}
	}
	if (pos != target_str.size()) {
		return nullptr;
	}

	int32_t year = parts[0];
	int32_t month = parts[1];
	int32_t day = parts[2];
	int32_t hour = parts[3];
	int32_t minute = parts[4];
	int32_t second = parts[5];
	if (month < 1 || month > 12 || day < 1 || day > 31 || hour < 0 || hour > 23 || minute < 0 || minute > 59 ||
	    second < 0 || second > 59) {
		return nullptr;
	}
	if (!Date::IsValid(year, month, day)) {
		return nullptr;
	}

	date_t lo_date = Date::FromDate(year, month, day);
	if (!lo_date.IsFinite()) {
		return nullptr;
	}

	// Exact round-trip verification against StrfTimeFormat guarantees zero ambiguity (e.g. rejects
	// padded-zero anomalies like '002025-10', '-0000-01', or non-zero time components on DATE columns).
	int32_t rt_data[8] = {year, month, day, hour, minute, second, 0, 0};
	if (col_type_id == LogicalTypeId::DATE) {
		rt_data[3] = 0;
		rt_data[4] = 0;
		rt_data[5] = 0;
	}
	if (inspector.FormatForDateTime(lo_date, rt_data) != target_str) {
		return nullptr;
	}

	// For DATE columns at day-or-finer granularity, the preimage is a single date point.
	if (col_type_id == LogicalTypeId::DATE && max_level >= 2) {
		return BoundComparisonExpression::Create(cmp_type, col_expr_ptr->Copy(),
		                                         make_uniq<BoundConstantExpression>(Value::DATE(lo_date)));
	}

	// Compute the exclusive upper bound `hi` (+1 unit at `max_level`), bailing on any overflow or infinity.
	Value lo_val;
	Value hi_val;
	if (max_level <= 2) {
		date_t hi_date;
		if (max_level == 0) {
			if (!Date::IsValid(year + 1, 1, 1)) {
				return nullptr;
			}
			hi_date = Date::FromDate(year + 1, 1, 1);
		} else if (max_level == 1) {
			int32_t next_y = (month == 12) ? year + 1 : year;
			int32_t next_m = (month == 12) ? 1 : month + 1;
			if (!Date::IsValid(next_y, next_m, 1)) {
				return nullptr;
			}
			hi_date = Date::FromDate(next_y, next_m, 1);
		} else {
			if (!TryAddOperator::Operation<date_t, int32_t, date_t>(lo_date, 1, hi_date)) {
				return nullptr;
			}
		}
		if (!hi_date.IsFinite()) {
			return nullptr;
		}
		if (col_type_id == LogicalTypeId::DATE) {
			lo_val = Value::DATE(lo_date);
			hi_val = Value::DATE(hi_date);
		} else {
			timestamp_t lo_ts;
			timestamp_t hi_ts;
			if (!Timestamp::TryFromDatetime(lo_date, dtime_t(0), lo_ts) ||
			    !Timestamp::TryFromDatetime(hi_date, dtime_t(0), hi_ts)) {
				return nullptr;
			}
			lo_val = Value::TIMESTAMP(lo_ts);
			hi_val = Value::TIMESTAMP(hi_ts);
		}
	} else {
		// max_level in {3, 4, 5} on TIMESTAMP column
		timestamp_t lo_ts;
		if (!Timestamp::TryFromDatetime(lo_date, Time::FromTime(hour, minute, second, 0), lo_ts)) {
			return nullptr;
		}
		int64_t step_micros = (max_level == 3)
		                          ? Interval::MICROS_PER_HOUR
		                          : ((max_level == 4) ? Interval::MICROS_PER_MINUTE : Interval::MICROS_PER_SEC);
		int64_t hi_micros;
		if (!TryAddOperator::Operation<int64_t, int64_t, int64_t>(lo_ts.value, step_micros, hi_micros)) {
			return nullptr;
		}
		timestamp_t hi_ts(hi_micros);
		if (!hi_ts.IsFinite()) {
			return nullptr;
		}
		lo_val = Value::TIMESTAMP(lo_ts);
		hi_val = Value::TIMESTAMP(hi_ts);
	}

	if (cmp_type == ExpressionType::COMPARE_EQUAL) {
		auto lower =
		    BoundComparisonExpression::Create(ExpressionType::COMPARE_GREATERTHANOREQUALTO, col_expr_ptr->Copy(),
		                                      make_uniq<BoundConstantExpression>(lo_val));
		auto upper = BoundComparisonExpression::Create(ExpressionType::COMPARE_LESSTHAN, col_expr_ptr->Copy(),
		                                               make_uniq<BoundConstantExpression>(hi_val));
		return make_uniq<BoundConjunctionExpression>(ExpressionType::CONJUNCTION_AND, std::move(lower),
		                                             std::move(upper));
	}

	// COMPARE_NOTEQUAL: (col < lo) OR (col >= hi) preserves exact 3-valued logic on NULL and +-infinity.
	auto lower = BoundComparisonExpression::Create(ExpressionType::COMPARE_LESSTHAN, col_expr_ptr->Copy(),
	                                               make_uniq<BoundConstantExpression>(lo_val));
	auto upper = BoundComparisonExpression::Create(ExpressionType::COMPARE_GREATERTHANOREQUALTO, col_expr_ptr->Copy(),
	                                               make_uniq<BoundConstantExpression>(hi_val));
	return make_uniq<BoundConjunctionExpression>(ExpressionType::CONJUNCTION_OR, std::move(lower), std::move(upper));
}

} // namespace duckdb
