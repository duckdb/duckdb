#include "duckdb/optimizer/rule/monotone_preimage.hpp"

#include "duckdb/common/types/date.hpp"
#include "duckdb/common/types/decimal.hpp"
#include "duckdb/common/types/hugeint.hpp"
#include "duckdb/common/types/timestamp.hpp"
#include "duckdb/common/uhugeint.hpp"
#include "duckdb/common/value_operations/value_operations.hpp"
#include "duckdb/execution/expression_executor.hpp"
#include "duckdb/function/arg_properties.hpp"
#include "duckdb/optimizer/expression_rewriter.hpp"
#include "duckdb/optimizer/matcher/expression_matcher.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_comparison_expression.hpp"
#include "duckdb/planner/expression/bound_conjunction_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"

#include <cmath>

namespace duckdb {

MonotonePreimageRule::MonotonePreimageRule(ExpressionRewriter &rewriter) : Rule(rewriter) {
	// match a comparison between a foldable constant and a unary function of some expression
	auto op = make_uniq<ComparisonExpressionMatcher>();
	op->policy = SetMatcher::Policy::UNORDERED;
	op->matchers.push_back(make_uniq<FoldableConstantMatcher>());
	auto func = make_uniq<FunctionExpressionMatcher>();
	func->matchers.push_back(make_uniq<ExpressionMatcher>());
	func->policy = SetMatcher::Policy::ORDERED;
	op->matchers.push_back(std::move(func));
	root = std::move(op);
}

//! Finite integer domain of an exact-ordered column type, in hugeint_t internal representation.
static bool GetFiniteDomain(const LogicalType &type, hugeint_t &lo, hugeint_t &hi, bool &has_infinity) {
	has_infinity = false;
	switch (type.id()) {
	case LogicalTypeId::TINYINT:
		lo = NumericLimits<int8_t>::Minimum();
		hi = NumericLimits<int8_t>::Maximum();
		return true;
	case LogicalTypeId::SMALLINT:
		lo = NumericLimits<int16_t>::Minimum();
		hi = NumericLimits<int16_t>::Maximum();
		return true;
	case LogicalTypeId::INTEGER:
		lo = NumericLimits<int32_t>::Minimum();
		hi = NumericLimits<int32_t>::Maximum();
		return true;
	case LogicalTypeId::BIGINT:
		lo = NumericLimits<int64_t>::Minimum();
		hi = NumericLimits<int64_t>::Maximum();
		return true;
	case LogicalTypeId::HUGEINT:
		lo = NumericLimits<hugeint_t>::Minimum();
		hi = NumericLimits<hugeint_t>::Maximum();
		return true;
	case LogicalTypeId::UTINYINT:
		lo = 0;
		hi = int64_t(NumericLimits<uint8_t>::Maximum());
		return true;
	case LogicalTypeId::USMALLINT:
		lo = 0;
		hi = int64_t(NumericLimits<uint16_t>::Maximum());
		return true;
	case LogicalTypeId::UINTEGER:
		lo = 0;
		hi = int64_t(NumericLimits<uint32_t>::Maximum());
		return true;
	case LogicalTypeId::UBIGINT:
		lo = 0;
		hi = hugeint_t(0, NumericLimits<uint64_t>::Maximum());
		return true;
	case LogicalTypeId::DATE:
		// exclude the ±infinity sentinels so bisection stays inside the finite, totally-ordered range
		lo = int64_t(date_t::ninfinity().days) + 1;
		hi = int64_t(date_t::infinity().days) - 1;
		has_infinity = true;
		return true;
	case LogicalTypeId::TIMESTAMP:
	case LogicalTypeId::TIMESTAMP_TZ:
	case LogicalTypeId::TIMESTAMP_NS:
	case LogicalTypeId::TIMESTAMP_TZ_NS:
		// every non-sentinel int64 is a valid, comparable timestamp. Search between the ±infinity
		// sentinels; Apply handles the finite INT64_MIN below -infinity.
		lo = timestamp_t::ninfinity().value + 1;
		hi = timestamp_t::infinity().value - 1;
		has_infinity = true;
		return true;
	case LogicalTypeId::DECIMAL: {
		// the unscaled integer of a fixed-size decimal is exact like the integer types
		const auto width = DecimalType::GetWidth(type);
		if (Decimal::IsWide(width)) {
			return false;
		}
		hi = Hugeint::POWERS_OF_TEN[width] - 1;
		lo = -hi;
		return true;
	}
	default:
		// UHUGEINT and BIGNUM decimals exceed hugeint_t, TIMESTAMP_S/TIMESTAMP_MS have non-renderable values
		// outside the TIMESTAMP range, and floating types are handled by FloatRoundingPreimage.
		return false;
	}
}

//! Construct a Value of `type` from its internal hugeint_t representation.
static Value MakeDomainValue(const LogicalType &type, hugeint_t value) {
	switch (type.id()) {
	case LogicalTypeId::HUGEINT:
		return Value::HUGEINT(value);
	case LogicalTypeId::UBIGINT:
		return Value::UBIGINT(Hugeint::Cast<uint64_t>(value));
	case LogicalTypeId::DECIMAL: {
		const auto width = DecimalType::GetWidth(type);
		const auto scale = DecimalType::GetScale(type);
		if (width > Decimal::MAX_WIDTH_INT64) {
			return Value::DECIMAL(value, width, scale);
		}
		return Value::DECIMAL(Hugeint::Cast<int64_t>(value), width, scale);
	}
	default:
		return Value::Numeric(type, Hugeint::Cast<int64_t>(value));
	}
}

//! The functions rounding a FLOAT or DOUBLE to an integer. They are exact, unlike the libm functions that are
//! declared monotone, so their preimage is computed in closed form instead of by bisection.
static bool GetFloatRounding(const BoundFunctionExpression &func, const LogicalType &col_type,
                             IntegerRounding &rounding) {
	if (col_type.id() != LogicalTypeId::FLOAT && col_type.id() != LogicalTypeId::DOUBLE) {
		return false;
	}
	rounding = func.Function().GetArgProperties(0).integer_rounding;
	return rounding != IntegerRounding::UNKNOWN;
}

//! `rounding(col) >= k`, or its complement `rounding(col) < k`, as a comparison on col. NaN sorts above every number
//! and the infinities and NaN round to themselves, so this agrees with comparing the rounding for every value.
static unique_ptr<Expression> RoundingAtLeast(IntegerRounding rounding, double k, bool complement,
                                              const BoundColumnRefExpression &col, const LogicalType &col_type) {
	// floor and positive trunc reach k at k, ceil and non-positive trunc right above k - 1
	const bool from_k = rounding == IntegerRounding::FLOOR || (rounding == IntegerRounding::TRUNCATE && k > 0);
	auto type = from_k ? ExpressionType::COMPARE_GREATERTHANOREQUALTO : ExpressionType::COMPARE_GREATERTHAN;
	const double bound = from_k ? k : k - 1;
	if (complement) {
		type = NegateComparisonExpression(type);
	}
	auto value = col_type.id() == LogicalTypeId::FLOAT ? Value::FLOAT(static_cast<float>(bound)) : Value::DOUBLE(bound);
	return BoundComparisonExpression::Create(type, col.Copy(), make_uniq<BoundConstantExpression>(std::move(value)));
}

//! Preimage of `rounding(col) cmp c` on a FLOAT or DOUBLE column
static unique_ptr<Expression> FloatRoundingPreimage(ClientContext &context, IntegerRounding rounding,
                                                    ExpressionType cmp, const Value &c,
                                                    const BoundColumnRefExpression &col, const LogicalType &col_type) {
	const auto value = c.GetValue<double>();
	// the integers next to the constant must be exact, which they are not beyond 2^24 (FLOAT) or 2^53 (DOUBLE)
	const double exact_limit = col_type.id() == LogicalTypeId::FLOAT ? 16777216.0 : 9007199254740992.0;
	if (!Value::IsFinite(value) || std::fabs(value) > exact_limit - 2) {
		return nullptr;
	}
	// the rounding is an integer (or NaN or an infinity), so it is compared with the integer next to the constant
	if (cmp == ExpressionType::COMPARE_EQUAL) {
		if (std::floor(value) != value) {
			return ExpressionRewriter::ConstantOrNull(context, col.Copy(), Value::BOOLEAN(false));
		}
		auto lower = RoundingAtLeast(rounding, value, false, col, col_type);
		auto upper = RoundingAtLeast(rounding, value + 1, true, col, col_type);
		return make_uniq<BoundConjunctionExpression>(ExpressionType::CONJUNCTION_AND, std::move(lower),
		                                             std::move(upper));
	}
	const bool at_least =
	    cmp == ExpressionType::COMPARE_GREATERTHANOREQUALTO || cmp == ExpressionType::COMPARE_GREATERTHAN;
	const bool use_ceil =
	    cmp == ExpressionType::COMPARE_GREATERTHANOREQUALTO || cmp == ExpressionType::COMPARE_LESSTHAN;
	const double k = use_ceil ? std::ceil(value) : std::floor(value) + 1;
	return RoundingAtLeast(rounding, k, !at_least, col, col_type);
}

//! Evaluate f at the probe value with internal representation `i`, returning false if the result is
//! NULL or the evaluation fails (e.g. a domain error) - in which case the rewrite must bail.
static bool EvalFunc(ClientContext &context, const BoundFunctionExpression &func, const LogicalType &col_type,
                     hugeint_t i, Value &out) {
	auto clone = func.Copy();
	auto &clone_func = clone->Cast<BoundFunctionExpression>();
	clone_func.GetChildrenMutable()[0] = make_uniq<BoundConstantExpression>(MakeDomainValue(col_type, i));
	return ExpressionExecutor::TryEvaluateScalar(context, clone_func, out) && !out.IsNull();
}

//! Evaluate f at an infinity sentinel; returns true only if evaluation succeeds and yields NULL.
static bool EvalSentinelIsNull(ClientContext &context, const BoundFunctionExpression &func, Value sentinel) {
	auto clone = func.Copy();
	auto &clone_func = clone->Cast<BoundFunctionExpression>();
	clone_func.GetChildrenMutable()[0] = make_uniq<BoundConstantExpression>(std::move(sentinel));
	Value out;
	return ExpressionExecutor::TryEvaluateScalar(context, clone_func, out) && out.IsNull();
}

//! Midpoint of [l, h] (l <= h) that never overflows, even on the full hugeint_t domain where l + h or
//! h - l would.
static hugeint_t SafeMidpoint(hugeint_t l, hugeint_t h) {
	D_ASSERT(l <= h);
	const auto diff = static_cast<uhugeint_t>(h) - static_cast<uhugeint_t>(l);
	const uhugeint_t half(diff.upper >> 1, (diff.lower >> 1) | (diff.upper << 63));
	return l + hugeint_t(static_cast<int64_t>(half.upper), half.lower);
}

//! First index in [lo, hi] where `pred` becomes true, assuming pred is false on a prefix and true on
//! a suffix. Returns false if never true on [lo, hi], or if any probe cannot be evaluated (sets ok=false).
//! Always probes both endpoints so functions that throw or return NULL at either extreme cause a bail.
template <class PRED>
static bool FirstTrueSuffix(PRED pred, hugeint_t lo, hugeint_t hi, hugeint_t &out, bool &ok) {
	bool v_hi;
	if (!pred(hi, v_hi, ok) || !ok) {
		return false;
	}
	if (lo == hi) {
		if (!v_hi) {
			return false;
		}
		out = lo;
		return true;
	}
	bool v_lo;
	if (!pred(lo, v_lo, ok) || !ok) {
		return false;
	}
	if (!v_hi) {
		return false;
	}
	if (v_lo) {
		out = lo;
		return true;
	}
	hugeint_t l = lo, h = hi; // pred(l) false, pred(h) true
	while (l + 1 < h) {
		bool v;
		hugeint_t mid = SafeMidpoint(l, h);
		if (!pred(mid, v, ok) || !ok) {
			return false;
		}
		if (v) {
			h = mid;
		} else {
			l = mid;
		}
	}
	out = h;
	return true;
}

//! Last index in [lo, hi] where `pred` is true, assuming pred is true on a prefix and false on a
//! suffix. Returns false if never true on [lo, hi], or if any probe cannot be evaluated (sets ok=false).
//! Always probes both endpoints so functions that throw or return NULL at either extreme cause a bail.
template <class PRED>
static bool LastTruePrefix(PRED pred, hugeint_t lo, hugeint_t hi, hugeint_t &out, bool &ok) {
	bool v_lo;
	if (!pred(lo, v_lo, ok) || !ok) {
		return false;
	}
	if (lo == hi) {
		if (!v_lo) {
			return false;
		}
		out = hi;
		return true;
	}
	bool v_hi;
	if (!pred(hi, v_hi, ok) || !ok) {
		return false;
	}
	if (!v_lo) {
		return false;
	}
	if (v_hi) {
		out = hi;
		return true;
	}
	hugeint_t l = lo, h = hi; // pred(l) true, pred(h) false
	while (l + 1 < h) {
		bool v;
		hugeint_t mid = SafeMidpoint(l, h);
		if (!pred(mid, v, ok) || !ok) {
			return false;
		}
		if (v) {
			l = mid;
		} else {
			h = mid;
		}
	}
	out = l;
	return true;
}

//! Emit `col >= bound` (lower) or `col <= bound` (upper). On types with ±infinity a bound on the edge of the
//! finite domain is written as a strict comparison against the adjacent sentinel instead (`col > -infinity`,
//! `col < infinity`), as nothing lies between the two.
static unique_ptr<Expression> MakeColBound(bool lower, const BoundColumnRefExpression &col, const LogicalType &col_type,
                                           hugeint_t bound, hugeint_t dom_edge, bool has_infinity) {
	if (has_infinity && bound == dom_edge) {
		auto sentinel = lower ? Value::NegativeInfinity(col_type) : Value::Infinity(col_type);
		return BoundComparisonExpression::Create(lower ? ExpressionType::COMPARE_GREATERTHAN
		                                               : ExpressionType::COMPARE_LESSTHAN,
		                                         col.Copy(), make_uniq<BoundConstantExpression>(std::move(sentinel)));
	}
	return BoundComparisonExpression::Create(
	    lower ? ExpressionType::COMPARE_GREATERTHANOREQUALTO : ExpressionType::COMPARE_LESSTHANOREQUALTO, col.Copy(),
	    make_uniq<BoundConstantExpression>(MakeDomainValue(col_type, bound)));
}

static bool IsExtendedDomain(const LogicalType &type) {
	switch (type.id()) {
	case LogicalTypeId::TINYINT:
	case LogicalTypeId::SMALLINT:
	case LogicalTypeId::INTEGER:
	case LogicalTypeId::DATE:
	case LogicalTypeId::TIMESTAMP:
	case LogicalTypeId::TIMESTAMP_TZ:
		return false;
	case LogicalTypeId::DECIMAL:
		return DecimalType::GetWidth(type) > Decimal::MAX_WIDTH_INT64;
	default:
		return true;
	}
}

unique_ptr<Expression> MonotonePreimageRule::Apply(LogicalOperator &op, vector<reference<Expression>> &bindings,
                                                   bool &changes_made, bool is_root) {
	auto &comparison = bindings[0].get().Cast<BoundFunctionExpression>();
	auto &constant_expr = bindings[1].get();
	auto &func = bindings[2].get().Cast<BoundFunctionExpression>();

	// the matched function must be a monotone, deterministic unary function of a bare column
	if (func.GetChildren().size() != 1 || !func.Function().HasArgProperties() ||
	    func.Function().GetStability() == FunctionStability::VOLATILE ||
	    func.Function().GetNullHandling() != FunctionNullHandling::DEFAULT_NULL_HANDLING) {
		return nullptr;
	}
	const auto &arg_props = func.Function().GetArgProperties(0);
	const auto m = arg_props.monotonicity;
	if (!IsKnownMonotonic(m) || m == Monotonicity::CONSTANT) {
		return nullptr;
	}
	if (func.GetChildren()[0]->GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF) {
		return nullptr;
	}
	auto &col = func.GetChildren()[0]->Cast<BoundColumnRefExpression>();
	auto &col_type = col.GetReturnType();

	hugeint_t dom_lo = 0, dom_hi = 0;
	bool has_infinity = false;
	IntegerRounding rounding = IntegerRounding::FLOOR;
	const bool is_float_rounding = GetFloatRounding(func, col_type, rounding);
	// Values between the probes may be NULL or throw: only the original domains accept functions without the flag.
	const bool require_total = IsExtendedDomain(col_type);
	if (!is_float_rounding && ((require_total && !arg_props.total_on_finite_domain) ||
	                           !GetFiniteDomain(col_type, dom_lo, dom_hi, has_infinity))) {
		return nullptr;
	}
	// Infinity sentinels can make date/time functions return NULL for non-NULL inputs.
	if (has_infinity && (!is_root || op.type != LogicalOperatorType::LOGICAL_FILTER)) {
		return nullptr;
	}

	// evaluate the constant and cast it to the function's return type for the corner comparisons
	Value c;
	if (!ExpressionExecutor::TryEvaluateScalar(GetContext(), constant_expr, c) || c.IsNull()) {
		return nullptr;
	}
	if (c.type() != func.GetReturnType()) {
		auto cast = c.TryCastAs(GetContext(), func.GetReturnType());
		if (!cast) {
			return nullptr;
		}
		c = std::move(*cast);
	}

	// normalize the comparison so the function is on the left: f(col) OP c
	const bool func_is_left = RefersToSameObject(*comparison.GetChildren()[0], func);
	auto cmp = comparison.GetExpressionType();
	if (!func_is_left) {
		cmp = FlipComparisonExpression(cmp);
	}
	switch (cmp) {
	case ExpressionType::COMPARE_EQUAL:
	case ExpressionType::COMPARE_LESSTHAN:
	case ExpressionType::COMPARE_LESSTHANOREQUALTO:
	case ExpressionType::COMPARE_GREATERTHAN:
	case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
		break;
	default:
		return nullptr;
	}

	auto &context = GetContext();
	if (is_float_rounding) {
		return FloatRoundingPreimage(context, rounding, cmp, c, col, col_type);
	}
	// The emitted finite-domain bounds exclude ±infinity, which is only sound when f(±infinity) is NULL.
	if (has_infinity && (!EvalSentinelIsNull(context, func, Value::NegativeInfinity(col_type)) ||
	                     !EvalSentinelIsNull(context, func, Value::Infinity(col_type)))) {
		return nullptr;
	}
	bool ok = true;
	auto make_pred = [&](ExpressionType pred_cmp) {
		return [&, pred_cmp](hugeint_t i, bool &v, bool &okref) {
			Value fv;
			if (!EvalFunc(context, func, col_type, i, fv)) {
				okref = false;
				return false;
			}
			switch (pred_cmp) {
			case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
				v = ValueOperations::GreaterThanEquals(fv, c);
				break;
			case ExpressionType::COMPARE_GREATERTHAN:
				v = ValueOperations::GreaterThan(fv, c);
				break;
			case ExpressionType::COMPARE_LESSTHANOREQUALTO:
				v = ValueOperations::LessThanEquals(fv, c);
				break;
			default:
				D_ASSERT(pred_cmp == ExpressionType::COMPARE_LESSTHAN);
				v = ValueOperations::LessThan(fv, c);
				break;
			}
			return true;
		};
	};

	// [a, b] is the inclusive internal-integer preimage interval within [dom_lo, dom_hi]
	const bool inc = IsMonotonicIncreasing(m);
	const bool is_lower =
	    cmp == ExpressionType::COMPARE_GREATERTHANOREQUALTO || cmp == ExpressionType::COMPARE_GREATERTHAN;
	hugeint_t a = dom_lo;
	hugeint_t b = dom_hi;
	bool found = true;
	if (cmp == ExpressionType::COMPARE_EQUAL) {
		const auto lo_cmp =
		    inc ? ExpressionType::COMPARE_GREATERTHANOREQUALTO : ExpressionType::COMPARE_LESSTHANOREQUALTO;
		const auto hi_cmp =
		    inc ? ExpressionType::COMPARE_LESSTHANOREQUALTO : ExpressionType::COMPARE_GREATERTHANOREQUALTO;
		found = FirstTrueSuffix(make_pred(lo_cmp), dom_lo, dom_hi, a, ok) &&
		        LastTruePrefix(make_pred(hi_cmp), a, dom_hi, b, ok);
	} else if (inc == is_lower) {
		found = FirstTrueSuffix(make_pred(cmp), dom_lo, dom_hi, a, ok);
	} else {
		found = LastTruePrefix(make_pred(cmp), dom_lo, dom_hi, b, ok);
	}
	if (!ok) {
		return nullptr;
	}
	if (!found) {
		// empty preimage. On types with ±infinity, f(±inf) is NULL (not false), so returning a plain
		// constant would mishandle those rows - bail instead.
		if (has_infinity) {
			return nullptr;
		}
		return ExpressionRewriter::ConstantOrNull(GetContext(), col.Copy(), Value::BOOLEAN(false));
	}
	D_ASSERT(a >= dom_lo && a <= b && b <= dom_hi);

	// emit finite-domain bounds. On infinity types both bounds are always kept so ±infinity (whose f is
	// NULL) is excluded by construction; on infinity-free types a trivial bound is dropped.
	const bool need_lower = a > dom_lo || has_infinity;
	const bool need_upper = b < dom_hi || has_infinity;
	if (!need_lower && !need_upper) {
		return nullptr; // no narrowing
	}
	// include the finite value below -infinity when it satisfies the comparison
	bool below_sentinel_matches = false;
	if (has_infinity && a == dom_lo) {
		Value below_sentinel;
		if (!EvalFunc(context, func, col_type, dom_lo - 2, below_sentinel)) {
			return nullptr;
		}
		auto check = BoundComparisonExpression::Create(cmp, make_uniq<BoundConstantExpression>(below_sentinel),
		                                               make_uniq<BoundConstantExpression>(c));
		Value matches;
		if (!ExpressionExecutor::TryEvaluateScalar(context, *check, matches) || matches.IsNull()) {
			return nullptr;
		}
		below_sentinel_matches = BooleanValue::Get(matches);
	}
	unique_ptr<Expression> lower;
	unique_ptr<Expression> upper;
	if (need_lower && below_sentinel_matches) {
		lower =
		    BoundComparisonExpression::Create(ExpressionType::COMPARE_NOTEQUAL, col.Copy(),
		                                      make_uniq<BoundConstantExpression>(Value::NegativeInfinity(col_type)));
	} else if (need_lower) {
		lower = MakeColBound(true, col, col_type, a, dom_lo, has_infinity);
	}
	if (need_upper) {
		upper = MakeColBound(false, col, col_type, b, dom_hi, has_infinity);
	}
	if (lower && upper) {
		return make_uniq<BoundConjunctionExpression>(ExpressionType::CONJUNCTION_AND, std::move(lower),
		                                             std::move(upper));
	}
	return lower ? std::move(lower) : std::move(upper);
}

} // namespace duckdb
