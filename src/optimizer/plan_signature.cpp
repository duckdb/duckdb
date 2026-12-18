#include "duckdb/optimizer/plan_signature.hpp"

#include "duckdb/catalog/catalog_entry/duck_table_entry.hpp"
#include "duckdb/common/allocator.hpp"
#include "duckdb/common/types/hash.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"
#include "duckdb/planner/logical_operator_repeatability.hpp"
#include "duckdb/planner/operator/list.hpp"
#include "duckdb/storage/storage_info.hpp"

namespace duckdb {

vector<ColumnBinding>
PlanSignature::GetExpandedColumnBindings(LogicalOperator &op, optional_ptr<vector<reference<LogicalGet>>> scans,
                                         optional_ptr<vector<reference<LogicalOperator>>> expression_sources) {
	switch (op.type) {
	case LogicalOperatorType::LOGICAL_FILTER:
	case LogicalOperatorType::LOGICAL_ORDER_BY:
	case LogicalOperatorType::LOGICAL_LIMIT:
	case LogicalOperatorType::LOGICAL_TOP_N:
		return GetExpandedColumnBindings(*op.children[0], scans, expression_sources);
	case LogicalOperatorType::LOGICAL_WINDOW:
	case LogicalOperatorType::LOGICAL_UNNEST: {
		auto bindings = GetExpandedColumnBindings(*op.children[0], scans, expression_sources);
		const auto table_index = op.GetTableIndex()[0];
		for (auto col_idx : ProjectionIndex::GetIndexes(op.expressions.size())) {
			bindings.emplace_back(table_index, col_idx);
		}
		return bindings;
	}
	case LogicalOperatorType::LOGICAL_ANY_JOIN:
	case LogicalOperatorType::LOGICAL_ASOF_JOIN:
	case LogicalOperatorType::LOGICAL_COMPARISON_JOIN: {
		auto &join = op.Cast<LogicalJoin>();
		if (join.join_type == JoinType::RIGHT_SEMI || join.join_type == JoinType::RIGHT_ANTI) {
			return GetExpandedColumnBindings(*op.children[1], scans, expression_sources);
		}
		auto left_bindings = GetExpandedColumnBindings(*op.children[0], scans, expression_sources);
		if (join.join_type == JoinType::SEMI || join.join_type == JoinType::ANTI) {
			return left_bindings;
		}
		if (join.join_type == JoinType::MARK) {
			left_bindings.emplace_back(join.mark_index, ProjectionIndex(0));
			return left_bindings;
		}
		auto right_bindings = GetExpandedColumnBindings(*op.children[1], scans, expression_sources);
		left_bindings.insert(left_bindings.end(), right_bindings.begin(), right_bindings.end());
		return left_bindings;
	}
	case LogicalOperatorType::LOGICAL_CROSS_PRODUCT:
	case LogicalOperatorType::LOGICAL_POSITIONAL_JOIN: {
		auto left_bindings = GetExpandedColumnBindings(*op.children[0], scans, expression_sources);
		auto right_bindings = GetExpandedColumnBindings(*op.children[1], scans, expression_sources);
		left_bindings.insert(left_bindings.end(), right_bindings.begin(), right_bindings.end());
		return left_bindings;
	}
	case LogicalOperatorType::LOGICAL_GET:
		if (scans) {
			scans->emplace_back(op.Cast<LogicalGet>());
		}
		return op.GetColumnBindings();
	case LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY:
	case LogicalOperatorType::LOGICAL_PROJECTION:
		if (expression_sources) {
			expression_sources->emplace_back(op);
		}
		return op.GetColumnBindings();
	default:
		return op.GetColumnBindings();
	}
}

static void ClearPrivatePredicateMetadata(Expression &expression) {
	expression.SetAlias(Identifier());
	expression.SetQueryLocation(QueryLocation());
	ExpressionIterator::EnumerateChildren(expression, [&](Expression &child) { ClearPrivatePredicateMetadata(child); });
	auto predicate = ExpressionFilter::GetOptionalFilterChildMutable(expression);
	if (predicate) {
		ClearPrivatePredicateMetadata(*predicate);
	}
}

//===--------------------------------------------------------------------===//
// PlanSignatureTableIndexMap
//===--------------------------------------------------------------------===//
PlanSignatureTableIndexMap::PlanSignatureTableIndexMap(ArenaAllocator &allocator_p)
    : allocator(allocator_p), table_index_map(allocator), to_canonical_table_index(allocator),
      restore_original_table_index(allocator), restore_original_table_filter_index(allocator) {
}

bool PlanSignatureTableIndexMap::Canonicalize(LogicalOperator &op) {
	constexpr auto TYPE = PlanSignatureConversionType::TO_CANONICAL;
	Initialize<TYPE>(op);
	ConvertTableIndices<TYPE>(op);
	ConvertProjectionMaps<TYPE>(op);
	auto can_materialize = ConvertColumnIndices<TYPE>(op);
	ConvertChildren<TYPE>(op);
	return ConvertExpressions<TYPE>(op) && can_materialize;
}

bool PlanSignatureTableIndexMap::Restore(LogicalOperator &op) {
	constexpr auto TYPE = PlanSignatureConversionType::RESTORE_ORIGINAL;
	Initialize<TYPE>(op);
	ConvertTableIndices<TYPE>(op);
	ConvertProjectionMaps<TYPE>(op);
	// Restore table-filter expressions while the scan columns still have canonical indexes.
	ConvertChildren<TYPE>(op);
	auto can_materialize = ConvertExpressions<TYPE>(op);
	return ConvertColumnIndices<TYPE>(op) && can_materialize;
}

template <PlanSignatureConversionType TYPE>
void PlanSignatureTableIndexMap::Initialize(LogicalOperator &op) {
	if (TYPE == PlanSignatureConversionType::TO_CANONICAL) {
		// Clear temporary data structures
		to_canonical_table_index.clear();
		restore_original_table_index.clear();
		restore_original_table_filter_index.clear();
		column_ids.clear();
		chunk_column_ids.clear();
		projection_ids.clear();
		table_indices.clear();
		projection_maps.clear();
		expression_info.clear();
		D_ASSERT(optional_filter_bindings.empty());

		// Store temporary mapping
		for (const auto &child_op : op.children) {
			for (const auto &child_cb : PlanSignature::GetExpandedColumnBindings(*child_op)) {
				const auto &original = child_cb.table_index;
				auto it = to_canonical_table_index.find(original);
				if (it != to_canonical_table_index.end()) {
					continue; // We've seen this table index before
				}
				TableIndex canonical(CANONICAL_TABLE_INDEX_OFFSET + to_canonical_table_index.size());
				D_ASSERT(to_canonical_table_index.find(original) == to_canonical_table_index.end());
				D_ASSERT(restore_original_table_index.find(canonical) == restore_original_table_index.end());
				to_canonical_table_index.emplace(make_pair(original, canonical));
				restore_original_table_index.emplace(make_pair(canonical, original));
			}
		}
	}
}

template <PlanSignatureConversionType TYPE>
void PlanSignatureTableIndexMap::ConvertTableIndices(LogicalOperator &op) {
#ifdef D_ASSERT_IS_ENABLED
	const auto table_indices_verification = op.GetTableIndex();
#endif
	switch (op.type) {
	case LogicalOperatorType::LOGICAL_GET:
		ConvertTableIndex<TYPE>(op.Cast<LogicalGet>().table_index, 0);
		break;
	case LogicalOperatorType::LOGICAL_CHUNK_GET:
		ConvertTableIndex<TYPE>(op.Cast<LogicalColumnDataGet>().table_index, 0);
		break;
	case LogicalOperatorType::LOGICAL_EXPRESSION_GET:
		ConvertTableIndex<TYPE>(op.Cast<LogicalExpressionGet>().table_index, 0);
		break;
	case LogicalOperatorType::LOGICAL_DUMMY_SCAN:
		ConvertTableIndex<TYPE>(op.Cast<LogicalDummyScan>().table_index, 0);
		break;
	case LogicalOperatorType::LOGICAL_CTE_REF:
		ConvertTableIndex<TYPE>(op.Cast<LogicalCTERef>().table_index, 0);
		break;
	case LogicalOperatorType::LOGICAL_PROJECTION:
		ConvertTableIndex<TYPE>(op.Cast<LogicalProjection>().table_index, 0);
		break;
	case LogicalOperatorType::LOGICAL_PIVOT:
		ConvertTableIndex<TYPE>(op.Cast<LogicalPivot>().pivot_index, 0);
		break;
	case LogicalOperatorType::LOGICAL_UNNEST:
		ConvertTableIndex<TYPE>(op.Cast<LogicalUnnest>().unnest_index, 0);
		break;
	case LogicalOperatorType::LOGICAL_WINDOW:
		ConvertTableIndex<TYPE>(op.Cast<LogicalWindow>().window_index, 0);
		break;
	case LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY: {
		auto &aggr = op.Cast<LogicalAggregate>();
		ConvertTableIndex<TYPE>(aggr.group_index, 0);
		ConvertTableIndex<TYPE>(aggr.aggregate_index, 1);
		if (aggr.groupings_index.IsValid()) {
			ConvertTableIndex<TYPE>(aggr.groupings_index, 2);
		}
		break;
	}
	case LogicalOperatorType::LOGICAL_ANY_JOIN:
	case LogicalOperatorType::LOGICAL_COMPARISON_JOIN: {
		auto &join = op.Cast<LogicalJoin>();
		if (join.join_type == JoinType::MARK) {
			ConvertTableIndex<TYPE>(join.mark_index, 0);
		}
		break;
	}
	case LogicalOperatorType::LOGICAL_UNION:
	case LogicalOperatorType::LOGICAL_EXCEPT:
	case LogicalOperatorType::LOGICAL_INTERSECT:
		ConvertTableIndex<TYPE>(op.Cast<LogicalSetOperation>().table_index, 0);
		break;
	default:
		break;
	}
#ifdef D_ASSERT_IS_ENABLED
	if (TYPE == PlanSignatureConversionType::TO_CANONICAL) {
		D_ASSERT(table_indices == table_indices_verification);
	}
#endif
}

template <PlanSignatureConversionType TYPE>
void PlanSignatureTableIndexMap::ConvertProjectionMaps(LogicalOperator &op) {
	switch (op.type) {
	case LogicalOperatorType::LOGICAL_ANY_JOIN:
	case LogicalOperatorType::LOGICAL_COMPARISON_JOIN: {
		auto &join = op.Cast<LogicalJoin>();
		if (TYPE == PlanSignatureConversionType::TO_CANONICAL) {
			D_ASSERT(projection_maps.empty());
			projection_maps.push_back(std::move(join.left_projection_map));
			projection_maps.push_back(std::move(join.right_projection_map));
		} else {
			D_ASSERT(TYPE == PlanSignatureConversionType::RESTORE_ORIGINAL);
			D_ASSERT(!projection_maps.empty());
			join.left_projection_map = std::move(projection_maps[0]);
			join.right_projection_map = std::move(projection_maps[1]);
		}
		break;
	}
	case LogicalOperatorType::LOGICAL_FILTER: {
		auto &filter = op.Cast<LogicalFilter>();
		if (TYPE == PlanSignatureConversionType::TO_CANONICAL) {
			D_ASSERT(projection_maps.empty());
			projection_maps.push_back(std::move(filter.projection_map));
		} else {
			D_ASSERT(TYPE == PlanSignatureConversionType::RESTORE_ORIGINAL);
			D_ASSERT(!projection_maps.empty());
			filter.projection_map = std::move(projection_maps[0]);
		}
		break;
	}
	case LogicalOperatorType::LOGICAL_ORDER_BY: {
		auto &order = op.Cast<LogicalOrder>();
		if (TYPE == PlanSignatureConversionType::TO_CANONICAL) {
			D_ASSERT(projection_maps.empty());
			projection_maps.push_back(std::move(order.projection_map));
		} else {
			D_ASSERT(TYPE == PlanSignatureConversionType::RESTORE_ORIGINAL);
			D_ASSERT(!projection_maps.empty());
			order.projection_map = std::move(projection_maps[0]);
		}
		break;
	}
	default:
		break;
	}
}

template <PlanSignatureConversionType TYPE>
void PlanSignatureTableIndexMap::ConvertTableIndex(TableIndex &table_index, const idx_t i) {
	switch (TYPE) {
	case PlanSignatureConversionType::TO_CANONICAL:
		D_ASSERT(table_indices.size() == i);
		D_ASSERT(table_index_map.find(table_index) == table_index_map.end());
		table_index_map.emplace(table_index, PlanSignatureColumnIndexMap(allocator));
		table_indices.emplace_back(table_index);
		table_index = TableIndex(CANONICAL_TABLE_INDEX_OFFSET + to_canonical_table_index.size() + i);
		break;
	case PlanSignatureConversionType::RESTORE_ORIGINAL:
		table_index = table_indices[i];
		break;
	}
}

template <PlanSignatureConversionType TYPE>
bool PlanSignatureTableIndexMap::ConvertColumnIndices(LogicalOperator &op) {
	if (op.type == LogicalOperatorType::LOGICAL_GET) {
		auto &get = op.Cast<LogicalGet>();
		switch (TYPE) {
		case PlanSignatureConversionType::TO_CANONICAL: {
			// Source ordinality is represented by the bound operators.
			source_ordinality = get.source_ordinality;
			get.source_ordinality = OrdinalityType::WITHOUT_ORDINALITY;
			D_ASSERT(column_ids.empty());
			// Grab selected GET columns and populate with all possible columns
			column_ids = std::move(get.GetMutableColumnIds());
			for (idx_t col_idx = 0; col_idx < get.names.size(); col_idx++) {
				get.GetMutableColumnIds().push_back(ColumnIndex(col_idx));
			}
			for (const auto &vc : get.virtual_columns) {
				get.GetMutableColumnIds().push_back(ColumnIndex(vc.first));
			}

			// Also temporarily don't project any columns out
			projection_ids = std::move(get.projection_ids);

			// FIXME: can probably work for nested columns in the future
			for (const auto &col_id : column_ids) {
				if (col_id.IsVirtualColumn() || col_id.HasChildren()) {
					return false;
				}
			}

			auto register_filter_index = [&](ProjectionIndex filter_index) {
				D_ASSERT(filter_index.GetIndex() < column_ids.size());
				const auto canonical_index = ProjectionIndex(column_ids[filter_index.GetIndex()].GetPrimaryIndex());
				auto entry = restore_original_table_filter_index.emplace(canonical_index, filter_index);
				return entry.second || entry.first->second == filter_index;
			};
			bool valid_filter_indexes = true;
			get.table_filters.VisitColumns([&](ProjectionIndex column) {
				valid_filter_indexes = valid_filter_indexes && register_filter_index(column);
			});
			if (!valid_filter_indexes) {
				restore_original_table_filter_index.clear();
				return false;
			}
			if (!restore_original_table_filter_index.empty()) {
				get.table_filters.RemapColumns([&](ProjectionIndex column) {
					return ProjectionIndex(column_ids[column.GetIndex()].GetPrimaryIndex());
				});
			}

			// Store mapping for base tables
			auto &column_index_map = table_index_map.at(table_indices[0]);
			if (projection_ids.empty()) {
				for (idx_t col_idx = 0; col_idx < column_ids.size(); col_idx++) {
					ProjectionIndex primary_index(column_ids[col_idx].GetPrimaryIndex());
					column_index_map.Insert(ProjectionIndex(col_idx), primary_index);
				}
			} else {
				for (const auto &proj_id : projection_ids) {
					ProjectionIndex primary_index(column_ids[proj_id].GetPrimaryIndex());
					column_index_map.Insert(proj_id, primary_index);
				}
			}
			break;
		}
		case PlanSignatureConversionType::RESTORE_ORIGINAL:
			get.source_ordinality = source_ordinality;
			D_ASSERT(!column_ids.empty());
			get.GetMutableColumnIds() = std::move(column_ids);
			D_ASSERT(get.projection_ids.empty());
			get.projection_ids = std::move(projection_ids);
			if (!restore_original_table_filter_index.empty()) {
				get.table_filters.RemapColumns(
				    [&](ProjectionIndex column) { return restore_original_table_filter_index.at(column); });
			}
			break;
		}
	}
	if (op.type == LogicalOperatorType::LOGICAL_CHUNK_GET) {
		auto &get = op.Cast<LogicalColumnDataGet>();
		switch (TYPE) {
		case PlanSignatureConversionType::TO_CANONICAL: {
			D_ASSERT(chunk_column_ids.empty());
			chunk_column_ids = get.GetColumnIds();

			unordered_set<column_t> selected_columns;
			for (auto column_id : chunk_column_ids) {
				if (!selected_columns.insert(column_id).second) {
					return false;
				}
			}

			// Expose all collection columns so pruning does not change the scan signature.
			vector<column_t> all_column_ids;
			all_column_ids.reserve(get.chunk_types.size());
			for (idx_t column_id = 0; column_id < get.chunk_types.size(); column_id++) {
				all_column_ids.push_back(column_id);
			}
			get.SetColumnIds(std::move(all_column_ids));

			auto &column_index_map = table_index_map.at(table_indices[0]);
			for (idx_t column_idx = 0; column_idx < chunk_column_ids.size(); column_idx++) {
				column_index_map.Insert(ProjectionIndex(column_idx), ProjectionIndex(chunk_column_ids[column_idx]));
			}
			break;
		}
		case PlanSignatureConversionType::RESTORE_ORIGINAL:
			get.SetColumnIds(std::move(chunk_column_ids));
			break;
		}
	}
	return true;
}

template <PlanSignatureConversionType TYPE>
void PlanSignatureTableIndexMap::ConvertChildren(LogicalOperator &op) {
	switch (TYPE) {
	case PlanSignatureConversionType::TO_CANONICAL:
		D_ASSERT(children.empty());
		children = std::move(op.children);
		break;
	case PlanSignatureConversionType::RESTORE_ORIGINAL:
		D_ASSERT(op.children.empty());
		op.children = std::move(children);
		break;
	}
}

template <PlanSignatureConversionType TYPE>
bool PlanSignatureTableIndexMap::ConvertExpressions(LogicalOperator &op) {
	idx_t info_idx = 0;
	bool can_materialize = true;
	auto convert = [&](unique_ptr<Expression> &expr) {
		ExpressionIterator::EnumerateExpression(
		    expr, [&](unique_ptr<Expression> &child) { ConvertExpression<TYPE>(child, info_idx, can_materialize); });
	};
	LogicalOperatorVisitor::EnumerateExpressions(op, [&](unique_ptr<Expression> *expr) { convert(*expr); });
	if (op.type == LogicalOperatorType::LOGICAL_GET) {
		auto &get = op.Cast<LogicalGet>();
		for (auto entry : get.table_filters.GetFilters()) {
			convert(ExpressionFilter::GetExpressionFilter(*entry, "CommonSubplanOptimizer").expr);
		}
	}
	if (TYPE == PlanSignatureConversionType::RESTORE_ORIGINAL) {
		for (auto &entry : optional_filter_bindings) {
			entry.first.get().BindInfoMutable() = std::move(entry.second);
		}
		optional_filter_bindings.clear();
	}
	D_ASSERT(TYPE != PlanSignatureConversionType::RESTORE_ORIGINAL || info_idx == expression_info.size());
	return can_materialize;
}

template <PlanSignatureConversionType TYPE>
void PlanSignatureTableIndexMap::ConvertExpression(unique_ptr<Expression> &expr_p, idx_t &info_idx,
                                                   bool &can_materialize) {
	const auto &table_index_mapping =
	    TYPE == PlanSignatureConversionType::TO_CANONICAL ? to_canonical_table_index : restore_original_table_index;

	// Determine the default fields: these are cleared when converting to canonical and restored afterwards
	Identifier alias;
	QueryLocation query_location;
	switch (TYPE) {
	case PlanSignatureConversionType::TO_CANONICAL:
		expression_info.emplace_back(expr_p->GetAlias(), expr_p->GetQueryLocation());
		break;
	case PlanSignatureConversionType::RESTORE_ORIGINAL: {
		auto &info = expression_info[info_idx++];
		alias = std::move(info.first);
		query_location = info.second;
		break;
	}
	}

	if (expr_p->GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
		// Replace column binding
		auto &col_ref = expr_p->Cast<BoundColumnRefExpression>();
		auto binding = col_ref.Binding();
		const auto lookup_idx = TYPE == PlanSignatureConversionType::TO_CANONICAL
		                            ? binding.table_index
		                            : restore_original_table_index.at(binding.table_index);
		auto &table_map = table_index_map.at(lookup_idx);
		if (!table_map.Empty<TYPE>()) {
			// Replace column index
			binding.column_index = table_map.Get<TYPE>(binding.column_index);
		}
		// Replace table index
		binding.table_index = table_index_mapping.at(binding.table_index);
		expr_p = make_uniq<BoundColumnRefExpression>(std::move(alias), col_ref.GetReturnType(), binding,
		                                             col_ref.Depth(), query_location);
	} else {
		expr_p->SetAlias(std::move(alias));
		expr_p->SetQueryLocation(query_location);
	}
	if (TYPE == PlanSignatureConversionType::TO_CANONICAL && ExpressionFilter::GetOptionalFilterChild(*expr_p)) {
		auto &function = expr_p->Cast<BoundFunctionExpression>();
		auto copy = function.BindInfo()->Copy();
		optional_filter_bindings.emplace_back(function, std::move(function.BindInfoMutable()));
		function.BindInfoMutable() = std::move(copy);
		// Private references index the optional function's arguments, so only clear their metadata.
		ClearPrivatePredicateMetadata(*ExpressionFilter::GetOptionalFilterChildMutable(function));
	}
	if (expr_p->IsVolatile()) {
		can_materialize = false;
	}
}

//===--------------------------------------------------------------------===//
// PlanSignature
//===--------------------------------------------------------------------===//
bool PlanSignature::Equals(const PlanSignature &other) const {
	D_ASSERT(RefersToSameObject(stream, other.stream));
	if (RefersToSameObject(*this, other)) {
		return true;
	}
	if (this->GetSignature() != other.GetSignature()) {
		return false;
	}
	if (this->child_signatures.size() != other.child_signatures.size()) {
		return false;
	}
	// Children are interned before their parents, so their identities prove exact subtree equality.
	for (idx_t child_idx = 0; child_idx < this->child_signatures.size(); ++child_idx) {
		if (!RefersToSameObject(this->child_signatures[child_idx].get(), other.child_signatures[child_idx].get())) {
			return false;
		}
	}
	return true;
}

hash_t PlanSignature::ComputeHash(const MemoryStream &stream, idx_t offset, idx_t length,
                                  const vector<reference<const PlanSignature>> &children) {
	auto result = Hash(stream.GetData() + offset, length);
	for (auto &child : children) {
		result = Hash(CombineHash(result, child.get().HashSignature()));
	}
	return result;
}

String PlanSignature::GetSignature() const {
	return String::Reference(char_ptr_cast(stream.GetData() + offset), NumericCast<uint32_t>(length));
}

bool PlanSignature::OperatorIsSupported(LogicalOperator &op) {
	if (!op.SupportSerialization()) {
		if (op.type != LogicalOperatorType::LOGICAL_GET) {
			return false;
		}
		// signatures only compare scans within this query, they are never deserialized
		auto &get = op.Cast<LogicalGet>();
		if (!get.bind_data || !get.bind_data->IsIdentifiedByCall()) {
			return false;
		}
	}
	switch (op.type) {
	case LogicalOperatorType::LOGICAL_PROJECTION:
	case LogicalOperatorType::LOGICAL_FILTER:
	case LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY:
	case LogicalOperatorType::LOGICAL_WINDOW:
	case LogicalOperatorType::LOGICAL_UNNEST:
	case LogicalOperatorType::LOGICAL_LIMIT:
	case LogicalOperatorType::LOGICAL_ORDER_BY:
	case LogicalOperatorType::LOGICAL_TOP_N:
	case LogicalOperatorType::LOGICAL_PIVOT:
	case LogicalOperatorType::LOGICAL_EXPRESSION_GET:
	case LogicalOperatorType::LOGICAL_DUMMY_SCAN:
	case LogicalOperatorType::LOGICAL_COMPARISON_JOIN:
	case LogicalOperatorType::LOGICAL_ANY_JOIN:
	case LogicalOperatorType::LOGICAL_CROSS_PRODUCT:
	case LogicalOperatorType::LOGICAL_POSITIONAL_JOIN:
	case LogicalOperatorType::LOGICAL_ASOF_JOIN:
	case LogicalOperatorType::LOGICAL_UNION:
	case LogicalOperatorType::LOGICAL_EXCEPT:
	case LogicalOperatorType::LOGICAL_INTERSECT:
		return true;
	case LogicalOperatorType::LOGICAL_GET: {
		auto &get = op.Cast<LogicalGet>();
		// A function's arguments do not describe hidden state or volatile work performed by its scan.
		// Only share scans that explicitly promise repeatable results, or scan an ordinary table.
		if (ClassifyLogicalOperatorRepeatability(get) != LogicalOperatorRepeatability::REPEATABLE) {
			return false;
		}
		if (get.bind_data && !get.bind_data->IsIdentifiedByCall() && !get.function.HasSerializationCallbacks() &&
		    get.parameters.empty()) {
			// Without serialization callbacks, the serialized form carries only the call parameters
			// (see LogicalGet::Serialize). A scan without positional parameters - e.g., one created through
			// an attached catalog - keeps its identity solely in the bind data, and its options do not
			// identify what it reads, so equal serialized bytes cannot prove that two scans read the same
			// table.
			return false;
		}
		return true;
	}
	case LogicalOperatorType::LOGICAL_CHUNK_GET:
		// Avoid serializing massive amounts of data (this is here because of the "Test TPCH arrow roundtrip" test)
		return op.Cast<LogicalColumnDataGet>().collection->Count() < 1000;
	default:
		// Unsupported:
		// - case LogicalOperatorType::LOGICAL_COPY_TO_FILE:
		// - case LogicalOperatorType::LOGICAL_SAMPLE:
		// - case LogicalOperatorType::LOGICAL_COPY_DATABASE:
		// - case LogicalOperatorType::LOGICAL_DELIM_GET:
		// - case LogicalOperatorType::LOGICAL_EMPTY_RESULT:
		// - case LogicalOperatorType::LOGICAL_CTE_REF:
		// - case LogicalOperatorType::LOGICAL_JOIN:
		// - case LogicalOperatorType::LOGICAL_DELIM_JOIN:
		// - case LogicalOperatorType::LOGICAL_DEPENDENT_JOIN:
		// - case LogicalOperatorType::LOGICAL_RECURSIVE_CTE:
		// - case LogicalOperatorType::LOGICAL_MATERIALIZED_CTE:
		// - case LogicalOperatorType::LOGICAL_EXTENSION_OPERATOR
		return false;
	}
}

optional_ptr<const PlanSignature> PlanSignature::Create(PlanSignatureCreateState &state, LogicalOperator &op,
                                                        vector<reference<const PlanSignature>> &&child_signatures,
                                                        const vector<vector<ColumnBinding>> &positional_inputs) {
	if (!OperatorIsSupported(op)) {
		return nullptr;
	}

	auto can_materialize = state.table_index_map.Canonicalize(op);

	// Serialize canonical representation of operator
	const auto offset = state.stream.GetPosition();
	state.serializer.Begin();
	state.serializer.WriteProperty(100, "positional_inputs", positional_inputs);
	state.serializer.End();
	can_materialize = state.SerializeOperator(op) && can_materialize;
	const auto length = state.stream.GetPosition() - offset;

	// Convert back from canonical
	state.table_index_map.Restore(op);

	if (!can_materialize) {
		return nullptr; // Cannot materialize, no point in adding it
	}

	// Collect some statistics so we can select a good candidate later
	idx_t operator_count = 1;
	for (auto &child_signature : child_signatures) {
		D_ASSERT(RefersToSameObject(state.stream, child_signature.get().stream));
		operator_count += child_signature.get().OperatorCount();
	}
	return state.Intern(PlanSignature(state.stream, offset, length, std::move(child_signatures), operator_count));
}

SerializationOptions PlanSignature::SignatureOptions() {
	SerializationOptions options;
	// Signatures live only within this optimizer pass and must include every current plan field.
	options.storage_compatibility = StorageCompatibility::Latest();
	return options;
}

string PlanSignature::SerializedValue(const Value &value) {
	MemoryStream stream;
	BinarySerializer::Serialize(value, stream, SignatureOptions());
	return string(const_char_ptr_cast(stream.GetData()), stream.GetPosition());
}

static void ClearNames(Expression &expr) {
	expr.SetAlias(Identifier());
	expr.SetQueryLocation(optional_idx());
	ExpressionIterator::EnumerateChildren(expr, [&](Expression &child) { ClearNames(child); });
}

string PlanSignature::SerializedExpression(const Expression &expr) {
	try {
		auto copy = expr.Copy();
		ClearNames(*copy);
		MemoryStream stream;
		BinarySerializer::Serialize(*copy, stream, SignatureOptions());
		return string(const_char_ptr_cast(stream.GetData()), stream.GetPosition());
	} catch (std::exception &) {
		return string();
	}
}

//===--------------------------------------------------------------------===//
// PlanSignatureCreateState
//===--------------------------------------------------------------------===//
PlanSignatureCreateState::PlanSignatureCreateState(ClientContext &context)
    : stream(DEFAULT_BLOCK_ALLOC_SIZE), serializer(stream, PlanSignature::SignatureOptions()),
      allocator(BufferAllocator::Get(context)), table_index_map(allocator) {
}

bool PlanSignatureCreateState::SerializeOperator(LogicalOperator &op) {
	bool serializable = true;
	serializer.Begin();
	try {
		op.Serialize(serializer);
	} catch (std::exception &) {
		serializable = false;
	}
	serializer.End();
	return serializable;
}

const PlanSignature &PlanSignatureCreateState::Intern(PlanSignature signature) {
	auto entry = signatures.find(signature);
	if (entry != signatures.end()) {
		return entry->first.get();
	}
	auto owned = allocator.MakePtr<PlanSignature>(std::move(signature));
	auto &result = *owned;
	signatures.emplace(result, std::move(owned));
	return result;
}

} // namespace duckdb
