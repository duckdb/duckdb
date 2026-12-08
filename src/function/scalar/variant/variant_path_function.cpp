#include "duckdb/function/scalar/variant_path_function.hpp"

namespace duckdb {

optional<VariantNode> VariantPathFunction::ResolveIndex(const VariantNode &node, int64_t index) {
	if (node.IsNull() || node.IsMissing() || node.GetTypeId() != LogicalTypeId::LIST) {
		return {};
	}
	const auto elements = node.GetArrayChildren();
	const auto length = elements.size();
	if (index >= 0) {
		if (static_cast<idx_t>(index) >= length) {
			return {};
		}
		return elements[static_cast<idx_t>(index)];
	}
	// -(index + 1) cannot overflow for the minimum int64_t
	const auto from_end = static_cast<idx_t>(-(index + 1));
	if (from_end >= length) {
		return {};
	}
	return elements[length - 1 - from_end];
}

void VariantPathFunction::TypedFieldLookup::Update(const ShreddedVariantIterator &typed_fields_p, const string_t &key) {
	typed_fields = typed_fields_p;
	field.SetInvalid();
	compare_from = typed_fields_p.children.size();
	const auto &names = StructType::GetChildTypes(typed_fields_p.logical_type);
	for (idx_t field_idx = 0; field_idx < names.size(); field_idx++) {
		const auto &name = names[field_idx].first;
		if (string_t(name.c_str(), NumericCast<uint32_t>(name.size())) != key) {
			continue;
		}
		if (field.IsValid()) {
			//! the first present field with the key wins, so every entry is compared as for an unshredded object
			field.SetInvalid();
			compare_from = 0;
			return;
		}
		field = field_idx;
	}
}

void VariantPathFunction::ResolvePaths(const VariantNode &root, const VariantPathBindData &info,
                                       vector<vector<TypedFieldLookup>> &lookups,
                                       vector<optional<VariantNode>> &selected) {
	//! Copied into locals so the matching loop keeps them in registers
	const auto &paths = info.paths;
	const auto path_count = paths.size();
	const auto key_data = info.single_keys.data();
	const auto selected_data = selected.data();

	idx_t pending = 0;
	for (idx_t path_idx = 0; path_idx < path_count; path_idx++) {
		if (key_data[path_idx]) {
			selected_data[path_idx].reset();
			pending++;
		} else {
			selected_data[path_idx] = ResolvePath(root, paths[path_idx], lookups[path_idx]);
		}
	}
	if (pending == 0 || root.IsNull() || root.IsMissing() || root.GetTypeId() != LogicalTypeId::STRUCT) {
		return;
	}
	const auto children = root.GetObjectChildren();
	const auto raw_count = children.GetRawCount();
	idx_t compare_from = 0;
	const auto typed_fields = children.GetTypedFields();
	if (typed_fields) {
		compare_from = children.GetTypedFieldCount();
		for (idx_t path_idx = 0; path_idx < path_count; path_idx++) {
			const auto &key = key_data[path_idx];
			if (!key) {
				continue;
			}
			auto &lookup = lookups[path_idx][0];
			if (lookup.typed_fields != typed_fields) {
				lookup.Update(*typed_fields, *key);
			}
			compare_from = MinValue(compare_from, lookup.compare_from);
			if (!lookup.field.IsValid()) {
				continue;
			}
			auto value = children.TypedFieldValue(lookup.field.GetIndex());
			if (!value.IsMissing()) {
				selected_data[path_idx] = value;
				pending--;
			}
		}
		if (pending == 0) {
			return;
		}
	}
	if (info.key_index) {
		//! the first child with a key is selected for all the paths with that key
		const auto &key_index = *info.key_index;
		const auto positions = key_index.GetPositions();
		for (idx_t raw_pos = compare_from; raw_pos < raw_count; raw_pos++) {
			const auto entry = children.RawEntry(raw_pos);
			if (entry.value.IsMissing()) {
				continue;
			}
			const auto match = key_index.Find(entry.key);
			if (match.length == 0 || selected_data[positions[match.offset]]) {
				continue;
			}
			for (idx_t i = 0; i < match.length; i++) {
				selected_data[positions[match.offset + i]] = entry.value;
			}
			pending -= match.length;
			if (pending == 0) {
				break;
			}
		}
		return;
	}
	for (idx_t raw_pos = compare_from; raw_pos < raw_count; raw_pos++) {
		const auto entry = children.RawEntry(raw_pos);
		if (entry.value.IsMissing()) {
			continue;
		}
		for (idx_t path_idx = 0; path_idx < path_count; path_idx++) {
			auto &value = selected_data[path_idx];
			const auto &key = key_data[path_idx];
			if (key && !value && *key == entry.key) {
				value = entry.value;
				pending--;
			}
		}
		if (pending == 0) {
			break;
		}
	}
}

ScalarFunctionSet VariantPathFunction::CreateFunctionSet(const Identifier &name, const scalar_function_t &function,
                                                         const LogicalType &return_type, const bool path_optional,
                                                         const init_local_state_t init_state) {
	ScalarFunctionSet fun_set(name);

	if (path_optional) {
		ScalarFunction no_path_fun({}, return_type, function, VariantBindUtils::VariantPathBind, nullptr);
		no_path_fun.GetSignature().AddParameter("input_variant", LogicalType::VARIANT());
		fun_set.AddFunction(std::move(no_path_fun));
	}

	ScalarFunction path_fun({}, return_type, function, VariantBindUtils::VariantPathBind, nullptr, init_state);
	path_fun.GetSignature()
	    .AddParameter("input_variant", LogicalType::VARIANT())
	    .AddParameter("path", LogicalType::VARCHAR);
	fun_set.AddFunction(std::move(path_fun));

	ScalarFunction path_list_fun({}, LogicalType::LIST(return_type), function, VariantBindUtils::VariantPathBind,
	                             nullptr, init_state);
	path_list_fun.GetSignature()
	    .AddParameter("input_variant", LogicalType::VARIANT())
	    .AddParameter("path", LogicalType::LIST(LogicalType::VARCHAR));
	fun_set.AddFunction(std::move(path_list_fun));

	return fun_set;
}

} // namespace duckdb
