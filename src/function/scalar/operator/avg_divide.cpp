#include "duckdb/common/exact_division.hpp"
#include "duckdb/common/types/decimal.hpp"
#include "duckdb/common/vector_operations/binary_executor.hpp"
#include "duckdb/function/scalar/operator_functions.hpp"
#include "duckdb/function/scalar_function.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"

namespace duckdb {

namespace {

struct AvgDivideBindData : public FunctionData {
	explicit AvgDivideBindData(uint32_t scale_p) : scale(scale_p) {
	}

	//! The scale of a DECIMAL sum, 0 for a HUGEINT sum
	uint32_t scale;

	unique_ptr<FunctionData> Copy() const override {
		return make_uniq<AvgDivideBindData>(scale);
	}

	bool Equals(const FunctionData &other) const override {
		return scale == other.Cast<AvgDivideBindData>().scale;
	}
};

unique_ptr<FunctionData> AvgDivideBind(BindScalarFunctionInput &input) {
	uint32_t width, scale;
	input.GetArguments()[0]->GetReturnType().GetDecimalProperties(width, scale);
	return make_uniq<AvgDivideBindData>(scale);
}

// every sum is widened to the HUGEINT-backed DECIMAL(38, s), the scale is kept
void AvgDivideResolveTypes(ResolveScalarFunctionTypesInput &input) {
	auto &sum_type = input.GetArgumentType(0);
	uint32_t width, scale;
	// UHUGEINT does not fit a DECIMAL(38, 0), and a scale above 38 does not fit a HUGEINT-backed DECIMAL
	if (sum_type.id() == LogicalTypeId::UHUGEINT || !sum_type.GetDecimalProperties(width, scale)) {
		throw BinderException("%s: unsupported sum type %s, expected HUGEINT or DECIMAL", AvgDivideFun::Name,
		                      sum_type.ToString());
	}
	if (scale > Decimal::MAX_WIDTH_INT128) {
		throw BinderException("%s: the scale %d of the sum exceeds the maximum scale %d", AvgDivideFun::Name, scale,
		                      Decimal::MAX_WIDTH_INT128);
	}
	if (sum_type.id() == LogicalTypeId::HUGEINT) {
		// a HUGEINT sum keeps its type: it may exceed the 38 digits of a DECIMAL(38, 0)
		return;
	}
	input.GetBoundFunction().GetArguments()[0] = LogicalType::DECIMAL(Decimal::MAX_WIDTH_INT128, scale);
}

void AvgDivideExecute(DataChunk &args, ExpressionState &state, Vector &result) {
	auto scale = state.expr.Cast<BoundFunctionExpression>().BindInfo()->Cast<AvgDivideBindData>().scale;
	BinaryExecutor::Execute<hugeint_t, int64_t, double>(
	    args.data[0], args.data[1], result, args.size(), [&](hugeint_t sum, int64_t count) -> optional<double> {
		    if (count == 0) {
			    // like `/`, a division by zero is NULL
			    return nullopt;
		    }
		    if (count < 0) {
			    // the rewrite only passes a positive count: divide by its magnitude and negate the quotient
			    return -DivideHugeintToDouble(sum, uint64_t(0) - static_cast<uint64_t>(count), scale);
		    }
		    return DivideHugeintToDouble(sum, static_cast<uint64_t>(count), scale);
	    });
}

} // namespace

ScalarFunctionSet AvgDivideFun::GetFunctions() {
	ScalarFunctionSet set(AvgDivideFun::Name);
	// the bind keeps the scale of a DECIMAL sum
	for (const auto &sum_type : vector<LogicalType> {LogicalType::HUGEINT, LogicalType(LogicalTypeId::DECIMAL)}) {
		ScalarFunction function({}, LogicalType::DOUBLE, AvgDivideExecute, AvgDivideBind);
		function.SetResolveTypesCallback(AvgDivideResolveTypes);
		function.GetSignature().AddParameter("sum", sum_type).AddParameter("count", LogicalType::BIGINT);
		set.AddFunction(function);
	}
	return set;
}

} // namespace duckdb
