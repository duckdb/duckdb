#include "duckdb/common/types/decimal.hpp"
#include "duckdb/parser/expression/constant_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression_binder.hpp"
#include "duckdb/planner/binder.hpp"

namespace duckdb {

ErrorData Binder::TryBindConstantValue(const ConstantExpression &expr, Value &result) const {
	auto value = expr.GetLiteral().ToValue();
	if (value.type().id() == LogicalTypeId::DECIMAL) {
		// a literal wider than the max_decimal_width setting is refused like a wider type: binding it to another type
		// would change its value with the setting
		const auto width = DecimalType::GetWidth(value.type());
		const auto limit = GetDecimalWidthLimit();
		if (width > limit.width) {
			return ErrorData(BinderException(expr,
			                                 "Decimal literal of %u digits exceeds the maximum DECIMAL width of %u (%s)",
			                                 width, limit.width, limit.hint));
		}
	}
	result = std::move(value);
	return ErrorData();
}

BindResult ExpressionBinder::BindExpression(ConstantExpression &expr, idx_t depth) {
	Value value;
	auto error = binder.TryBindConstantValue(expr, value);
	if (error.HasError()) {
		return BindResult(std::move(error));
	}
	return BindResult(make_uniq<BoundConstantExpression>(std::move(value)));
}

} // namespace duckdb
