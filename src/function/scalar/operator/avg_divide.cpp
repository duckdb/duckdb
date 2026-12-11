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
	auto &sum_type = input.GetArguments()[0]->GetReturnType();
	return make_uniq<AvgDivideBindData>(sum_type.id() == LogicalTypeId::DECIMAL ? DecimalType::GetScale(sum_type) : 0);
}

// every DECIMAL sum is widened to the HUGEINT-backed DECIMAL(38, s)
void AvgDivideResolveTypes(ResolveScalarFunctionTypesInput &input) {
	auto &sum_type = input.GetArgumentType(0);
	if (sum_type.id() == LogicalTypeId::DECIMAL) {
		input.GetBoundFunction().GetArguments()[0] =
		    LogicalType::DECIMAL(Decimal::MAX_WIDTH_INT128, DecimalType::GetScale(sum_type));
	}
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
