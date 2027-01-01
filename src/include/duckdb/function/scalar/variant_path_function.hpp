//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/function/scalar/variant_path_function.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/execution/expression_executor_state.hpp"
#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/common/types/variant_iterator.hpp"
#include "duckdb/common/types/variant_writer.hpp"
#include "duckdb/common/vector/vector_iterator.hpp"
#include "duckdb/function/scalar/variant_utils.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"

namespace duckdb {

struct VariantPathFunction {
	//! Provides unified construction of path based processing functions.
	static ScalarFunctionSet CreateFunctionSet(const Identifier &name, const scalar_function_t &function,
	                                           const LogicalType &return_type, bool path_optional = true,
	                                           init_local_state_t init_state = nullptr);

	//! Executes scalar VARIANT functions that accept an optional constant path argument.
	//! The function may be called as f(VARIANT), f(VARIANT, VARCHAR), f(VARIANT, VARCHAR[]) or f(VARIANT, BIGINT).
	//! The callback `write_fn` writes the result for one row.
	template <class RESULT_TYPE, class WRITE_FUNCTION>
	static void Execute(DataChunk &input, const ExpressionState &state, Vector &result,
	                    const WRITE_FUNCTION &write_fn) {
		D_ASSERT(input.ColumnCount() == 1 || input.ColumnCount() == 2);
		const auto count = input.size();
		const auto &variant_vec = input.data[0];

		if (input.ColumnCount() == 2) {
			const auto &path = input.data[1];
			D_ASSERT(path.GetVectorType() == VectorType::CONSTANT_VECTOR);
			(void)path;
		}

		auto &func_expr = state.expr.Cast<BoundFunctionExpression>();
		auto &info = func_expr.BindInfo()->Cast<VariantPathBindData>();
		auto n_columns = input.ColumnCount();

		if (n_columns == 1) {
			ExecuteUnary<RESULT_TYPE>(variant_vec, {}, result, count, write_fn);
			return;
		}

		D_ASSERT(n_columns == 2);
		const auto &path_type_id = input.data[1].GetType().id();

		if (path_type_id == LogicalTypeId::LIST) {
			ExecuteMany<RESULT_TYPE>(variant_vec, info, result, count, write_fn);
			return;
		}
		D_ASSERT(path_type_id == LogicalTypeId::VARCHAR || path_type_id == LogicalTypeId::BIGINT);
		ExecuteUnary<RESULT_TYPE>(variant_vec, info.paths[0], result, count, write_fn);
	}

	//! The path of a call with a single VARCHAR or BIGINT path, or nullptr
	static optional_ptr<const vector<VariantPathComponent>> GetSinglePath(const DataChunk &input,
	                                                                      const ExpressionState &state) {
		if (input.ColumnCount() != 2 || input.data[1].GetType().id() == LogicalTypeId::LIST) {
			return nullptr;
		}
		auto &info = state.expr.Cast<BoundFunctionExpression>().BindInfo()->Cast<VariantPathBindData>();
		return info.paths[0];
	}

	//! Executes a single path and writes RESULT_TYPE per input row.
	template <class RESULT_TYPE, class WRITE_FUNCTION>
	static void ExecuteUnary(const Vector &input, const vector<VariantPathComponent> &path, Vector &result,
	                         const idx_t count, const WRITE_FUNCTION &write_fn) {
		const VectorIterator<VectorVariantType> variants(input);
		const auto typed_path = variants.ResolveTypedPath(path, count);
		ExecuteUnary<RESULT_TYPE>(variants, typed_path, path, result, count, write_fn, TypedNodeWriter(write_fn));
	}

	//! Executes a single path that results in a VARIANT, by referencing the typed column of the path if it holds every
	//! value (see VariantIterator::GetTypedPathColumn). 'write_fn' must write a NULL for a missing value, a VARIANT
	//! null and a NULL input, and a primitive value as it is.
	template <class WRITE_FUNCTION>
	static void ExecuteUnaryVariant(const Vector &input, const vector<VariantPathComponent> &path, Vector &result,
	                                const idx_t count, const WRITE_FUNCTION &write_fn) {
		const VectorIterator<VectorVariantType> variants(input);
		const auto typed_path = variants.ResolveTypedPath(path, count);
		const auto typed_column = variants.GetTypedPathColumn(typed_path, count);
		if (typed_column) {
			VariantUtils::ShredPrimitive(*typed_column, result, count);
			return;
		}
		ExecuteUnary<VectorVariantType>(variants, typed_path, path, result, count, write_fn, TypedNodeWriter(write_fn));
	}

	//! Executes a single path. The rows whose value is in the typed layer of the path are written with
	//! typed_fn(variants, typed_path, row, writer), the others with write_fn.
	template <class RESULT_TYPE, class WRITE_FUNCTION, class TYPED_FUNCTION>
	static void ExecuteUnary(const VectorIterator<VectorVariantType> &variants, const VariantTypedPath &typed_path,
	                         const vector<VariantPathComponent> &path, Vector &result, const idx_t count,
	                         const WRITE_FUNCTION &write_fn, const TYPED_FUNCTION &typed_fn) {
		vector<TypedFieldLookup> lookups(path.size());

		result.Initialize(VectorDataInitialization::UNINITIALIZED, count);
		auto row_writer = FlatVector::Writer<RESULT_TYPE>(result, count);

		for (idx_t row_idx = 0; row_idx < count; row_idx++) {
			if (typed_path.IsTypedRow(row_idx)) {
				typed_fn(variants, typed_path, row_idx, row_writer);
				continue;
			}
			const auto root = variants[row_idx];
			if (root.IsNull()) {
				row_writer.WriteNull();
				continue;
			}

			write_fn(ResolvePath(root, path, lookups), row_writer);
		}
	}

private:
	//! Executes a list of paths and writes LIST<RESULT_TYPE> per input row.
	template <class RESULT_TYPE, class WRITE_FUNCTION>
	static void ExecuteMany(const Vector &input, const VariantPathBindData &info, Vector &result, const idx_t count,
	                        const WRITE_FUNCTION &write_fn) {
		const VectorIterator<VectorVariantType> variants(input);
		const auto &paths = info.paths;
		vector<vector<TypedFieldLookup>> lookups(paths.size());
		for (idx_t path_idx = 0; path_idx < paths.size(); path_idx++) {
			lookups[path_idx].resize(paths[path_idx].size());
		}

		result.Initialize(VectorDataInitialization::UNINITIALIZED, count);
		auto result_writer = FlatVector::Writer<VectorListType<RESULT_TYPE>>(result, count);

		//! The value of the current row at each of the paths
		vector<optional<VariantNode>> selected(paths.size());
		for (idx_t row_idx = 0; row_idx < count; row_idx++) {
			const auto root = variants[row_idx];
			if (root.IsNull()) {
				result_writer.WriteNull();
				continue;
			}

			ResolvePaths(root, info, lookups, selected);

			idx_t path_idx = 0;
			for (auto &path_writer : result_writer.WriteList(paths.size())) {
				write_fn(selected[path_idx], path_writer);
				path_idx++;
			}
		}
	}

	//! The value, or nullopt if it is missing
	static optional<VariantNode> PresentValue(const VariantNode &value) {
		if (value.IsMissing()) {
			return {};
		}
		return value;
	}

	//! Writes a typed row by resolving its value into a VariantNode
	template <class WRITE_FUNCTION>
	struct TypedNodeWriter {
		explicit TypedNodeWriter(const WRITE_FUNCTION &write_fn) : write_fn(write_fn) {
		}
		template <class WRITER>
		void operator()(const VectorIterator<VectorVariantType> &variants, const VariantTypedPath &typed_path,
		                idx_t row_idx, WRITER &row_writer) const {
			write_fn(PresentValue(variants.GetTypedPathValue(typed_path, row_idx)), row_writer);
		}
		const WRITE_FUNCTION &write_fn;
	};

	//! Where a key is among the typed fields of a shredded object. The typed fields are the same for every row of a
	//! vector, so they are only searched again when they change.
	struct TypedFieldLookup {
		optional_ptr<const ShreddedVariantIterator> typed_fields;
		//! The typed field named after the key, if any. A key is either a typed field or a leftover field.
		optional_idx field;

		void Update(const ShreddedVariantIterator &typed_fields_p, const string_t &key);
	};

	//! Resolves every path for 'root' into 'selected', the single key paths in one pass over the children of the object
	static void ResolvePaths(const VariantNode &root, const VariantPathBindData &info,
	                         vector<vector<TypedFieldLookup>> &lookups, vector<optional<VariantNode>> &selected);

	//! Returns the element at a 0-based index of an ARRAY, negative indexes count from the end. Returns nullopt if the
	//! node is not an ARRAY or the index is out of range.
	static optional<VariantNode> ResolveIndex(const VariantNode &node, int64_t index);

	//! Walks the VARIANT using a path, which may be either (partially) shredded or unshredded. Returns nullopt if the
	//! path is missing in the VARIANT, and the present value with VariantNode otherwise.
	static optional<VariantNode> ResolvePath(VariantNode node, const vector<VariantPathComponent> &path,
	                                         vector<TypedFieldLookup> &lookups) {
		for (idx_t component_idx = 0; component_idx < path.size(); component_idx++) {
			const auto &component = path[component_idx];
			if (node.IsNull() || node.IsMissing()) {
				return {};
			}

			if (component.lookup_mode == VariantChildLookupMode::BY_INDEX) {
				auto element = ResolveIndex(node, component.index);
				if (!element) {
					return {};
				}
				node = *element;
				continue;
			}

			if (node.GetTypeId() != LogicalTypeId::STRUCT) {
				return {};
			}

			const string_t key(component.key.c_str(), NumericCast<uint32_t>(component.key.size()));
			auto child = ResolveKey(node.GetObjectChildren(), key, lookups[component_idx]);
			if (!child) {
				return {};
			}
			node = *child;
		}

		return node;
	}

	//! Returns the value of the first field named 'key', or nullopt if the object has none
	static optional<VariantNode> ResolveKey(const VariantObjectIterator &children, const string_t &key,
	                                        TypedFieldLookup &lookup) {
		idx_t raw_pos = 0;
		const auto typed_fields = children.GetTypedFields();
		if (typed_fields) {
			if (lookup.typed_fields != typed_fields) {
				lookup.Update(*typed_fields, key);
			}
			if (lookup.field.IsValid()) {
				auto value = children.TypedFieldValue(lookup.field.GetIndex());
				if (value.IsMissing()) {
					return {};
				}
				return value;
			}
			raw_pos = children.GetTypedFieldCount();
		}
		//! leftover and unshredded fields are never missing
		for (const auto raw_count = children.GetRawCount(); raw_pos < raw_count; raw_pos++) {
			if (children.RawKey(raw_pos) == key) {
				return children.RawValue(raw_pos);
			}
		}
		return {};
	}
};
} // namespace duckdb
