#include "core_functions/normalize_intervals.hpp"
#include "core_functions/scalar/union_functions.hpp"
#include "duckdb/common/exception/binder_exception.hpp"
#include "duckdb/function/scalar_function_input.hpp"

namespace duckdb {

static void ResolveUnionNormalizeIntervals(ResolveScalarFunctionTypesInput &input) {
	auto &function = input.GetBoundFunction();
	const auto &type = input.GetArgumentType(0);
	if (type.id() == LogicalTypeId::UNKNOWN) {
		throw ParameterNotResolvedException();
	}
	if (type.id() != LogicalTypeId::UNION) {
		throw BinderException("union_normalize_intervals requires a UNION argument");
	}
	function.GetArguments()[0] = type;
	function.SetReturnType(type);
}

//! Only the comparison key is normalized. The source may also be projected.
static void UnionNormalizeIntervals(DataChunk &args, ExpressionState &, Vector &result) {
	result.Append(args.data[0], args.size());
	NormalizeIntervals(result, args.size());
}

ScalarFunction UnionNormalizeIntervalsFun::GetFunction() {
	ScalarFunction fun({}, LogicalType::ANY, UnionNormalizeIntervals);
	fun.GetSignature().AddParameter("union", LogicalTypeId::UNION);
	fun.SetResolveTypesCallback(ResolveUnionNormalizeIntervals);
	return fun;
}

} // namespace duckdb
