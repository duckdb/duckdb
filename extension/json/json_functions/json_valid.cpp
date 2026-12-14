#include "json_executors.hpp"

namespace duckdb {

//! The text size of the documents json_valid parses before it frees them
static constexpr idx_t JSON_VALID_RESET_SIZE = 65536;

static void ValidFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	auto &lstate = JSONFunctionLocalState::ResetAndGet(state);
	auto alc = lstate.json_allocator->GetYYAlc();
	const auto &inputs = args.data[0];
	idx_t parsed_size = 0;
	UnaryExecutor::Execute<string_t, bool>(inputs, result, [&](string_t input) {
		// Free the previous documents once they add up to the reset size, the result does not point into them
		parsed_size += input.GetSize();
		if (parsed_size > JSON_VALID_RESET_SIZE) {
			lstate.json_allocator->Reset();
			parsed_size = input.GetSize();
		}
		return JSONCommon::ReadDocumentUnsafe(input, JSONCommon::READ_FLAG, alc);
	});
}

static void GetValidFunctionInternal(ScalarFunctionSet &set, const LogicalType &input_type) {
	ScalarFunction fun("json_valid", {}, LogicalType::BOOLEAN, ValidFunction, nullptr, nullptr,
	                   JSONFunctionLocalState::Init);
	fun.GetSignature().AddParameter("json", input_type);
	set.AddFunction(fun);
}

ScalarFunctionSet JSONFunctions::GetValidFunction() {
	ScalarFunctionSet set("json_valid");
	GetValidFunctionInternal(set, LogicalType::VARCHAR);
	GetValidFunctionInternal(set, LogicalType::JSON());

	return set;
}

} // namespace duckdb
