#include "json_common.hpp"
#include "duckdb/common/vector/vector_iterator.hpp"
#include "duckdb/common/vector/vector_writer.hpp"
#include "json_functions.hpp"
#include "json_stack.hpp"

namespace duckdb {

//! RFC 7396 merge patch; a missing or non-object orig is treated as an empty object
static inline yyjson_mut_val *MergePatch(yyjson_mut_doc *doc, yyjson_mut_val *orig, yyjson_mut_val *patch) {
	if (yyjson_mut_get_tag(patch) != (YYJSON_TYPE_OBJ | YYJSON_SUBTYPE_NONE)) {
		// If patch is not an object, we just return it
		return patch;
	}

	// Patch is an object, a non-object orig counts as empty
	auto root_builder = yyjson_mut_obj(doc);

	struct stack_item {
		yyjson_mut_val *key;
		yyjson_mut_val *orig;
		yyjson_mut_val *patch;
		yyjson_mut_val *builder;
	};
	Stack<stack_item> stack;
	stack.Push(stack_item {nullptr, orig, patch, root_builder});

	while (!stack.Empty()) {
		auto nodes = stack.Pop();

		if (!yyjson_mut_is_obj(nodes.orig)) {
			// yyjson_mut_obj_getn on a non-object returns nullptr, so lookups below need no special case
			nodes.orig = nullptr;
		}

		// Copy orig keys that the patch does not touch
		if (nodes.orig) {
			idx_t idx, max;
			yyjson_mut_val *key, *orig_val;
			// NOLINTNEXTLINE(cppcoreguidelines-pro-type-cstyle-cast): yyjson iteration macro
			yyjson_mut_obj_foreach(nodes.orig, idx, max, key, orig_val) {
				auto patch_val =
				    yyjson_mut_obj_getn(nodes.patch, unsafe_yyjson_get_str(key), unsafe_yyjson_get_len(key));
				if (!patch_val) {
					yyjson_mut_obj_add(nodes.builder, JSONCommon::MutValMutCopy(doc, key),
					                   JSONCommon::MutValMutCopy(doc, orig_val));
				}
			}
		}

		// Merge patch keys; null removes the key
		idx_t idx, max;
		yyjson_mut_val *key, *patch_val;
		// NOLINTNEXTLINE(cppcoreguidelines-pro-type-cstyle-cast): yyjson iteration macro
		yyjson_mut_obj_foreach(nodes.patch, idx, max, key, patch_val) {
			if (unsafe_yyjson_is_null(patch_val)) {
				continue;
			}
			auto mut_key = JSONCommon::MutValMutCopy(doc, key);
			if (!yyjson_mut_is_obj(patch_val)) {
				yyjson_mut_obj_add(nodes.builder, mut_key, JSONCommon::MutValMutCopy(doc, patch_val));
				continue;
			}
			auto orig_val = yyjson_mut_obj_getn(nodes.orig, unsafe_yyjson_get_str(key), unsafe_yyjson_get_len(key));
			auto child_builder = yyjson_mut_obj(doc);
			yyjson_mut_obj_add(nodes.builder, mut_key, child_builder);
			stack.Push(stack_item {mut_key, orig_val, patch_val, child_builder});
		}
	}

	return root_builder;
}

//! Follows MySQL behaviour
static void MergePatchFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	auto &lstate = JSONFunctionLocalState::ResetAndGet(state);
	auto alc = lstate.json_allocator->GetYYAlc();
	JSONTransientParser parser(lstate.document_allocator);
	const auto count = args.size();

	vector<UnifiedVectorFormat> arg_data(args.ColumnCount());
	for (idx_t arg_idx = 0; arg_idx < args.ColumnCount(); arg_idx++) {
		args.data[arg_idx].ToUnifiedFormat(arg_data[arg_idx]);
	}

	auto result_data = FlatVector::Writer<string_t>(result, count);
	for (idx_t i = 0; i < count; i++) {
		parser.NextRow();
		auto doc = JSONCommon::CreateDocument(parser.GetYYAlc());

		// Merge the json args one by one into the first json arg
		yyjson_mut_val *orig = nullptr;
		for (auto &data : arg_data) {
			auto idx = data.sel->get_index(i);
			if (!data.validity.RowIsValid(idx)) {
				// Next json arg is NULL, obj becomes NULL
				orig = nullptr;
				continue;
			}
			auto input = UnifiedVectorFormat::GetData<string_t>(data)[idx];
			auto patch = yyjson_val_mut_copy(doc, parser.ParseOrThrow(input)->root);
			// If the current obj is NULL, obj becomes the next json arg, else merge them
			orig = orig ? MergePatch(doc, orig, patch) : patch;
		}

		if (orig == nullptr) {
			result_data.WriteNull();
		} else {
			result_data.WriteStringRef(JSONCommon::WriteVal<yyjson_mut_val>(orig, alc));
		}
	}
	JSONAllocator::AddBuffer(result, alc);
}

ScalarFunctionSet JSONFunctions::GetMergePatchFunction() {
	ScalarFunction fun("json_merge_patch", {}, LogicalType::JSON(), MergePatchFunction, nullptr, nullptr,
	                   JSONFunctionLocalState::Init);
	fun.GetSignature().AddParameter("json1", LogicalType::JSON()).AddParameter("json2", LogicalType::JSON());
	fun.GetSignature().AddArgs("args", LogicalType::JSON());
	fun.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);

	return ScalarFunctionSet(fun);
}

} // namespace duckdb
