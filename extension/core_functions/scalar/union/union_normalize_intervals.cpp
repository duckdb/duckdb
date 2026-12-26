#include "duckdb/common/normalize_intervals.hpp"
#include "core_functions/scalar/union_functions.hpp"
#include "duckdb/common/exception/binder_exception.hpp"
#include "duckdb/common/type_visitor.hpp"
#include "duckdb/function/scalar_function_input.hpp"

namespace duckdb {

static void ResolveUnionNormalizeIntervals(ResolveScalarFunctionTypesInput &input) {
	auto &function = input.GetBoundFunction();
	const auto &type = input.GetArgumentType(0);
	if (type.id() == LogicalTypeId::UNKNOWN) {
		throw ParameterNotResolvedException();
	}
	if (type.id() != LogicalTypeId::UNION && type.id() != LogicalTypeId::STRUCT &&
	    type.id() != LogicalTypeId::TUPLE && type.id() != LogicalTypeId::LIST &&
	    type.id() != LogicalTypeId::ARRAY) {
		throw BinderException("union_normalize_intervals requires a UNION or nested argument");
	}
	function.GetArguments()[0] = type;
	function.SetReturnType(type);
}

//! Only the comparison key is normalized. The source may also be projected.
static void UnionNormalizeIntervals(DataChunk &args, ExpressionState &, Vector &result) {
	auto &input = args.data[0];
	const auto count = args.size();
	if (input.GetType().id() != LogicalTypeId::UNION) {
		result.Append(input, count);
		NormalizeIntervals(result, count);
		return;
	}
	// Reference unaffected members. Only interval-bearing members need an owned copy.
	auto flat = Vector::Ref(input);
	flat.Flatten();
	auto &source_children = StructVector::GetEntries(flat);
	auto &result_children = StructVector::GetEntries(result);
	D_ASSERT(source_children.size() == result_children.size());
	for (idx_t i = 0; i < source_children.size(); i++) {
		auto &child = result_children[i];
		auto &source = source_children[i];
		if (!TypeVisitor::Contains(source.GetType(), LogicalTypeId::INTERVAL)) {
			child.Reference(source);
			continue;
		}
		child.Append(source, count);
		NormalizeIntervals(child, count);
	}
	FlatVector::CopyValidity(result, flat, count);
	FlatVector::SetSize(result, count);
}

ScalarFunction UnionNormalizeIntervalsFun::GetFunction() {
	ScalarFunction fun({}, LogicalType::ANY, UnionNormalizeIntervals);
	fun.GetSignature().AddParameter("union", LogicalTypeId::ANY);
	fun.SetResolveTypesCallback(ResolveUnionNormalizeIntervals);
	return fun;
}

} // namespace duckdb
