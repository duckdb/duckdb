#include "duckdb/optimizer/common_subplan_optimizer.hpp"
#include "duckdb/function/aggregate_state_layout.hpp"

#include "duckdb/optimizer/optimizer.hpp"
#include "duckdb/optimizer/cte_inlining.hpp"
#include "duckdb/optimizer/column_binding_replacer.hpp"
#include "duckdb/optimizer/join_filter_pushdown_optimizer.hpp"
#include "duckdb/planner/operator/list.hpp"
#include "duckdb/common/serializer/memory_stream.hpp"
#include "duckdb/common/serializer/binary_serializer.hpp"
#include "duckdb/common/arena_containers/arena_unordered_map.hpp"
#include "duckdb/common/arena_containers/arena_vector.hpp"
#include "duckdb/common/reference_map.hpp"
#include "duckdb/common/type_visitor.hpp"
#include "duckdb/common/unordered_set.hpp"
#include "duckdb/common/limits.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"
#include "duckdb/planner/column_binding_map.hpp"
#include "duckdb/planner/expression/bound_comparison_expression.hpp"
#include "duckdb/planner/expression/bound_conjunction_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/expression/bound_operator_expression.hpp"
#include "duckdb/planner/expression/expression_barrier.hpp"
#include "duckdb/planner/logical_operator_repeatability.hpp"

#include <algorithm>

namespace duckdb {

//===--------------------------------------------------------------------===//
// Subplan Signature/Info
//===--------------------------------------------------------------------===//
static vector<ColumnBinding>
GetExpandedColumnBindings(LogicalOperator &op, optional_ptr<vector<reference<LogicalGet>>> scans = nullptr,
                          optional_ptr<vector<reference<LogicalOperator>>> expression_sources = nullptr) {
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

static TableIndex GetExpressionOutputTableIndex(const LogicalOperator &op) {
	switch (op.type) {
	case LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY:
		return op.Cast<LogicalAggregate>().aggregate_index;
	case LogicalOperatorType::LOGICAL_PROJECTION:
		return op.Cast<LogicalProjection>().table_index;
	default:
		throw InternalException("Operator has no expandable expression outputs");
	}
}

static bool CanShareSubplanExpression(const Expression &expr) {
	if (expr.IsVolatile() || expr.CanThrow() || ExpressionBarrier::Contains(expr)) {
		return false;
	}
	bool unsafe = false;
	ExpressionIterator::VisitExpression<BoundColumnRefExpression>(
	    expr, [&](const BoundColumnRefExpression &ref) { unsafe |= ref.Depth() != 0; });
	ExpressionIterator::VisitExpression<BoundFunctionExpression>(expr, [&](const BoundFunctionExpression &function) {
		unsafe |= ExpressionFilter::IsOptionalExpression(function);
	});
	return !unsafe;
}

//! Types of which two values are equal only when they are the same value, collated strings excluded
static bool EqualityIsIdentity(const LogicalType &type) {
	if (!BoundComparisonExpression::EqualityPreservesValueRepresentation(type)) {
		return false;
	}
	return !TypeVisitor::Contains(type, [](const LogicalType &child) {
		return child.id() == LogicalTypeId::VARCHAR && !StringType::GetCollation(child).empty();
	});
}

//! The expression as a plain reference to a column of the current scope, nullptr for anything else
static optional_ptr<const BoundColumnRefExpression> AsColumnRef(const Expression &expression) {
	if (expression.GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF) {
		return nullptr;
	}
	auto &column_ref = expression.Cast<BoundColumnRefExpression>();
	return column_ref.Depth() == 0 ? &column_ref : nullptr;
}

//! Whether Expression::Equals tells the expression from one that differs only in a constant
static bool HasOnlyIdentityConstants(const Expression &expr) {
	bool result = true;
	ExpressionIterator::VisitExpression<BoundConstantExpression>(expr, [&](const BoundConstantExpression &constant) {
		result = result && EqualityIsIdentity(constant.GetReturnType());
	});
	return result;
}

//! The same for the projections of a plan, whose expressions are matched with Expression::Equals as well
static bool ProjectionsHaveOnlyIdentityConstants(const LogicalOperator &op) {
	if (op.type == LogicalOperatorType::LOGICAL_PROJECTION) {
		for (auto &expression : op.expressions) {
			if (!HasOnlyIdentityConstants(*expression)) {
				return false;
			}
		}
	}
	for (auto &child : op.children) {
		if (!ProjectionsHaveOnlyIdentityConstants(*child)) {
			return false;
		}
	}
	return true;
}

static bool ContainsGroupedAggregate(const LogicalOperator &op) {
	if (op.type == LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY && !op.Cast<LogicalAggregate>().groups.empty()) {
		return true;
	}
	for (auto &child : op.children) {
		if (ContainsGroupedAggregate(*child)) {
			return true;
		}
	}
	return false;
}

static bool CanCombineAggregateState(const BoundAggregateExpression &aggregate) {
	const auto &function = aggregate.Function();
	if (aggregate.IsDistinct() || aggregate.GetOrderBys() ||
	    aggregate.StateExportMode() != AggregateStateExportMode::NONE || !function.HasGetStateTypeCallback() ||
	    function.HasExportAggregateStateCallback() || function.HasImportAggregateStateCallback()) {
		return false;
	}
	// Combining growing states can use more memory than evaluating the original aggregates separately.
	const auto layout = function.GetStateType(aggregate.BindInfo().get());
	return layout.field.IsFixedSize(layout.type);
}

enum class ConversionType {
	TO_CANONICAL,
	RESTORE_ORIGINAL,
};

static void ClearPrivatePredicateMetadata(Expression &expression) {
	expression.SetAlias(Identifier());
	expression.SetQueryLocation(QueryLocation());
	ExpressionIterator::EnumerateChildren(expression, [&](Expression &child) { ClearPrivatePredicateMetadata(child); });
	auto predicate = ExpressionFilter::GetOptionalFilterChildMutable(expression);
	if (predicate) {
		ClearPrivatePredicateMetadata(*predicate);
	}
}

class PlanSignatureColumnIndexMap {
public:
	explicit PlanSignatureColumnIndexMap(ArenaAllocator &allocator)
	    : to_canonical(allocator), restore_original(allocator) {
	}

public:
	template <ConversionType TYPE>
	bool Empty() const {
		return GetMap<TYPE>().empty();
	}

	void Insert(const ProjectionIndex original, const ProjectionIndex canonical) {
		D_ASSERT(to_canonical.find(original) == to_canonical.end());
		D_ASSERT(restore_original.find(canonical) == restore_original.end());
		to_canonical.emplace(make_pair(original, canonical));
		restore_original.emplace(make_pair(canonical, original));
	}

	template <ConversionType TYPE>
	ProjectionIndex Get(const ProjectionIndex index) const {
		D_ASSERT(!Empty<TYPE>());
		return GetMap<TYPE>().at(index);
	}

private:
	template <ConversionType TYPE>
	const arena_unordered_map<ProjectionIndex, ProjectionIndex> &GetMap() const {
		return TYPE == ConversionType::TO_CANONICAL ? to_canonical : restore_original;
	}

private:
	//! Map from original column index to canonical column index (and reverse)
	arena_unordered_map<ProjectionIndex, ProjectionIndex> to_canonical;
	arena_unordered_map<ProjectionIndex, ProjectionIndex> restore_original;
};

class PlanSignatureTableIndexMap {
public:
	explicit PlanSignatureTableIndexMap(ArenaAllocator &allocator_p)
	    : allocator(allocator_p), table_index_map(allocator), to_canonical_table_index(allocator),
	      restore_original_table_index(allocator), restore_original_table_filter_index(allocator) {
	}

public:
	const arena_unordered_map<TableIndex, PlanSignatureColumnIndexMap> &GetMap() const {
		return table_index_map;
	}

	void AddColumnMapping(TableIndex table_index, ProjectionIndex original, ProjectionIndex canonical) {
		table_index_map.at(table_index).Insert(original, canonical);
	}

	bool Canonicalize(LogicalOperator &op) {
		constexpr auto TYPE = ConversionType::TO_CANONICAL;
		Initialize<TYPE>(op);
		ConvertTableIndices<TYPE>(op);
		ConvertProjectionMaps<TYPE>(op);
		auto can_materialize = ConvertColumnIndices<TYPE>(op);
		ConvertChildren<TYPE>(op);
		return ConvertExpressions<TYPE>(op) && can_materialize;
	}

	bool Restore(LogicalOperator &op) {
		constexpr auto TYPE = ConversionType::RESTORE_ORIGINAL;
		Initialize<TYPE>(op);
		ConvertTableIndices<TYPE>(op);
		ConvertProjectionMaps<TYPE>(op);
		// Restore table-filter expressions while the scan columns still have canonical indexes.
		ConvertChildren<TYPE>(op);
		auto can_materialize = ConvertExpressions<TYPE>(op);
		return ConvertColumnIndices<TYPE>(op) && can_materialize;
	}

private:
	template <ConversionType TYPE>
	void Initialize(LogicalOperator &op) {
		if (TYPE == ConversionType::TO_CANONICAL) {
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
				for (const auto &child_cb : GetExpandedColumnBindings(*child_op)) {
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

	template <ConversionType TYPE>
	void ConvertTableIndices(LogicalOperator &op) {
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
		if (TYPE == ConversionType::TO_CANONICAL) {
			D_ASSERT(table_indices == table_indices_verification);
		}
#endif
	}

	template <ConversionType TYPE>
	void ConvertProjectionMaps(LogicalOperator &op) {
		switch (op.type) {
		case LogicalOperatorType::LOGICAL_ANY_JOIN:
		case LogicalOperatorType::LOGICAL_COMPARISON_JOIN: {
			auto &join = op.Cast<LogicalJoin>();
			if (TYPE == ConversionType::TO_CANONICAL) {
				D_ASSERT(projection_maps.empty());
				projection_maps.push_back(std::move(join.left_projection_map));
				projection_maps.push_back(std::move(join.right_projection_map));
			} else {
				D_ASSERT(TYPE == ConversionType::RESTORE_ORIGINAL);
				D_ASSERT(!projection_maps.empty());
				join.left_projection_map = std::move(projection_maps[0]);
				join.right_projection_map = std::move(projection_maps[1]);
			}
			break;
		}
		case LogicalOperatorType::LOGICAL_FILTER: {
			auto &filter = op.Cast<LogicalFilter>();
			if (TYPE == ConversionType::TO_CANONICAL) {
				D_ASSERT(projection_maps.empty());
				projection_maps.push_back(std::move(filter.projection_map));
			} else {
				D_ASSERT(TYPE == ConversionType::RESTORE_ORIGINAL);
				D_ASSERT(!projection_maps.empty());
				filter.projection_map = std::move(projection_maps[0]);
			}
			break;
		}
		case LogicalOperatorType::LOGICAL_ORDER_BY: {
			auto &order = op.Cast<LogicalOrder>();
			if (TYPE == ConversionType::TO_CANONICAL) {
				D_ASSERT(projection_maps.empty());
				projection_maps.push_back(std::move(order.projection_map));
			} else {
				D_ASSERT(TYPE == ConversionType::RESTORE_ORIGINAL);
				D_ASSERT(!projection_maps.empty());
				order.projection_map = std::move(projection_maps[0]);
			}
			break;
		}
		default:
			break;
		}
	}

	template <ConversionType TYPE>
	void ConvertTableIndex(TableIndex &table_index, const idx_t i) {
		switch (TYPE) {
		case ConversionType::TO_CANONICAL:
			D_ASSERT(table_indices.size() == i);
			D_ASSERT(table_index_map.find(table_index) == table_index_map.end());
			table_index_map.emplace(table_index, PlanSignatureColumnIndexMap(allocator));
			table_indices.emplace_back(table_index);
			table_index = TableIndex(CANONICAL_TABLE_INDEX_OFFSET + to_canonical_table_index.size() + i);
			break;
		case ConversionType::RESTORE_ORIGINAL:
			table_index = table_indices[i];
			break;
		}
	}

	template <ConversionType TYPE>
	bool ConvertColumnIndices(LogicalOperator &op) {
		if (op.type == LogicalOperatorType::LOGICAL_GET) {
			auto &get = op.Cast<LogicalGet>();
			switch (TYPE) {
			case ConversionType::TO_CANONICAL: {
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
			case ConversionType::RESTORE_ORIGINAL:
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
			case ConversionType::TO_CANONICAL: {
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
			case ConversionType::RESTORE_ORIGINAL:
				get.SetColumnIds(std::move(chunk_column_ids));
				break;
			}
		}
		return true;
	}

	template <ConversionType TYPE>
	void ConvertChildren(LogicalOperator &op) {
		switch (TYPE) {
		case ConversionType::TO_CANONICAL:
			D_ASSERT(children.empty());
			children = std::move(op.children);
			break;
		case ConversionType::RESTORE_ORIGINAL:
			D_ASSERT(op.children.empty());
			op.children = std::move(children);
			break;
		}
	}

	template <ConversionType TYPE>
	bool ConvertExpressions(LogicalOperator &op) {
		idx_t info_idx = 0;
		bool can_materialize = true;
		auto convert = [&](unique_ptr<Expression> &expr) {
			ExpressionIterator::EnumerateExpression(expr, [&](unique_ptr<Expression> &child) {
				ConvertExpression<TYPE>(child, info_idx, can_materialize);
			});
		};
		LogicalOperatorVisitor::EnumerateExpressions(op, [&](unique_ptr<Expression> *expr) { convert(*expr); });
		if (op.type == LogicalOperatorType::LOGICAL_GET) {
			auto &get = op.Cast<LogicalGet>();
			for (auto entry : get.table_filters.GetFilters()) {
				convert(ExpressionFilter::GetExpressionFilter(*entry, "CommonSubplanOptimizer").expr);
			}
		}
		if (TYPE == ConversionType::RESTORE_ORIGINAL) {
			for (auto &entry : optional_filter_bindings) {
				entry.first.get().BindInfoMutable() = std::move(entry.second);
			}
			optional_filter_bindings.clear();
		}
		D_ASSERT(TYPE != ConversionType::RESTORE_ORIGINAL || info_idx == expression_info.size());
		return can_materialize;
	}

	template <ConversionType TYPE>
	void ConvertExpression(unique_ptr<Expression> &expr_p, idx_t &info_idx, bool &can_materialize) {
		const auto &table_index_mapping =
		    TYPE == ConversionType::TO_CANONICAL ? to_canonical_table_index : restore_original_table_index;

		// Determine the default fields: these are cleared when converting to canonical and restored afterwards
		Identifier alias;
		QueryLocation query_location;
		switch (TYPE) {
		case ConversionType::TO_CANONICAL:
			expression_info.emplace_back(expr_p->GetAlias(), expr_p->GetQueryLocation());
			break;
		case ConversionType::RESTORE_ORIGINAL: {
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
			const auto lookup_idx = TYPE == ConversionType::TO_CANONICAL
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
		if (TYPE == ConversionType::TO_CANONICAL && ExpressionFilter::GetOptionalFilterChild(*expr_p)) {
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

private:
	//! Offset for table index conversion
	static constexpr idx_t CANONICAL_TABLE_INDEX_OFFSET = 10000000000000;

	//! For batching allocations
	ArenaAllocator &allocator;

	//! Map from original table index to column index map
	arena_unordered_map<TableIndex, PlanSignatureColumnIndexMap> table_index_map;

	//! Temporary map from original table index to canonical table index (and reverse)
	arena_unordered_map<TableIndex, TableIndex> to_canonical_table_index;
	arena_unordered_map<TableIndex, TableIndex> restore_original_table_index;
	//! Temporary map from canonical table filter index to original table filter index
	arena_unordered_map<ProjectionIndex, ProjectionIndex> restore_original_table_filter_index;
	//! Temporary vector to store table indices
	vector<TableIndex> table_indices;
	//! Temporary vector to store projection maps
	vector<vector<ProjectionIndex>> projection_maps;

	//! Utility to temporarily store column ids, projection_ids, table indices, expression info and children
	OrdinalityType source_ordinality = OrdinalityType::WITHOUT_ORDINALITY;
	vector<ColumnIndex> column_ids;
	vector<column_t> chunk_column_ids;
	vector<ProjectionIndex> projection_ids;
	vector<pair<Identifier, QueryLocation>> expression_info;
	//! Restore the original shared bind data after serializing the temporary predicate copies.
	vector<pair<reference<BoundFunctionExpression>, cow_ptr<FunctionData>>> optional_filter_bindings;
	vector<unique_ptr<LogicalOperator>> children;
};

class PlanSignatureCreateState;

class PlanSignature {
private:
	PlanSignature(const MemoryStream &stream_p, idx_t offset_p, idx_t length_p,
	              vector<reference<const PlanSignature>> &&child_signatures_p, idx_t operator_count_p)
	    : stream(stream_p), offset(offset_p), length(length_p),
	      signature_hash(ComputeHash(stream_p, offset_p, length_p, child_signatures_p)),
	      child_signatures(std::move(child_signatures_p)), operator_count(operator_count_p) {
	}

public:
	static optional_ptr<const PlanSignature> Create(PlanSignatureCreateState &state, LogicalOperator &op,
	                                                vector<reference<const PlanSignature>> &&child_signatures,
	                                                const vector<vector<ColumnBinding>> &positional_inputs = {},
	                                                bool expanded_expressions = false);

	PlanSignature(PlanSignature &&) = default;
	PlanSignature(const PlanSignature &) = delete;

	idx_t OperatorCount() const {
		return operator_count;
	}

	hash_t HashSignature() const {
		return signature_hash;
	}

	bool Equals(const PlanSignature &other) const {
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

private:
	static hash_t ComputeHash(const MemoryStream &stream, idx_t offset, idx_t length,
	                          const vector<reference<const PlanSignature>> &children) {
		auto result = Hash(stream.GetData() + offset, length);
		for (auto &child : children) {
			result = Hash(CombineHash(result, child.get().HashSignature()));
		}
		return result;
	}

	String GetSignature() const {
		return String::Reference(char_ptr_cast(stream.GetData() + offset), NumericCast<uint32_t>(length));
	}

	static bool OperatorIsSupported(LogicalOperator &op) {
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

private:
	const MemoryStream &stream;
	const idx_t offset;
	const idx_t length;

	const hash_t signature_hash;

	vector<reference<const PlanSignature>> child_signatures;
	const idx_t operator_count;
};

struct PlanSignatureHash {
	std::size_t operator()(const PlanSignature &k) const {
		return k.HashSignature();
	}
};

struct PlanSignatureEquality {
	bool operator()(const PlanSignature &a, const PlanSignature &b) const {
		return a.Equals(b);
	}
};

class PlanSignatureCreateState {
public:
	explicit PlanSignatureCreateState(ClientContext &context)
	    : stream(DEFAULT_BLOCK_ALLOC_SIZE), serializer(stream, SignatureOptions()),
	      allocator(BufferAllocator::Get(context)), table_index_map(allocator) {
	}

private:
	static SerializationOptions SignatureOptions() {
		SerializationOptions options;
		// Signatures live only within this optimizer pass and must include every current plan field.
		options.storage_compatibility = StorageCompatibility::Latest();
		return options;
	}

	//! For serializing operators to a binary string
	MemoryStream stream;
	BinarySerializer serializer;

public:
	//! For batching allocations together
	ArenaAllocator allocator;

	//! Manages mappings
	PlanSignatureTableIndexMap table_index_map;

private:
	friend class PlanSignature;

	bool SerializeOperator(LogicalOperator &op) {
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

	const PlanSignature &Intern(PlanSignature signature) {
		auto entry = signatures.find(signature);
		if (entry != signatures.end()) {
			return entry->first.get();
		}
		auto owned = allocator.MakePtr<PlanSignature>(std::move(signature));
		auto &result = *owned;
		signatures.emplace(result, std::move(owned));
		return result;
	}

private:
	//! Own canonical signatures for this discovery pass; parent signatures borrow their children.
	unordered_map<reference<const PlanSignature>, arena_ptr<PlanSignature>, PlanSignatureHash, PlanSignatureEquality>
	    signatures;
};

optional_ptr<const PlanSignature> PlanSignature::Create(PlanSignatureCreateState &state, LogicalOperator &op,
                                                        vector<reference<const PlanSignature>> &&child_signatures,
                                                        const vector<vector<ColumnBinding>> &positional_inputs,
                                                        bool expanded_expressions) {
	if (!OperatorIsSupported(op)) {
		return nullptr;
	}

	auto can_materialize = state.table_index_map.Canonicalize(op);

	// Serialize canonical representation of operator
	const auto offset = state.stream.GetPosition();
	state.serializer.Begin();
	state.serializer.WriteProperty(100, "positional_inputs", positional_inputs);
	// Tells an aggregate matched as a whole from the expanded form of one without aggregate functions
	state.serializer.WriteProperty(101, "expanded_expressions", expanded_expressions);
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

struct Subplan {
	reference<unique_ptr<LogicalOperator>> op;
	arena_vector<ColumnBinding> canonical_bindings;
};

struct SubplanInfo {
	SubplanInfo(ArenaAllocator &allocator, unique_ptr<LogicalOperator> &op,
	            arena_vector<idx_t> &&canonical_table_indices_p, arena_vector<ColumnBinding> &&canonical_bindings)
	    : canonical_table_indices(std::move(canonical_table_indices_p)), subplans(allocator),
	      lowest_common_ancestor(op) {
		subplans.push_back({op, std::move(canonical_bindings)});
	}
	arena_vector<idx_t> canonical_table_indices;
	arena_vector<Subplan> subplans;
	reference<unique_ptr<LogicalOperator>> lowest_common_ancestor;
};

using subplan_map_t =
    unordered_map<reference<const PlanSignature>, SubplanInfo, PlanSignatureHash, PlanSignatureEquality>;

//! Append generated CTEs in extraction order at each original lowest common ancestor.
class CommonSubplanCTEPlacement {
public:
	void Insert(unique_ptr<LogicalOperator> &ancestor, Identifier name, TableIndex index, idx_t column_count,
	            unique_ptr<LogicalOperator> producer) {
		auto entry = insertion_points.emplace(ancestor, ancestor).first;
		auto &consumer = entry->second.get();
		auto cte = make_uniq<LogicalMaterializedCTE>(std::move(name), index, column_count, std::move(producer),
		                                             std::move(consumer), CTEMaterialize::CTE_MATERIALIZE_DEFAULT);
		auto &result = *cte;
		consumer = std::move(cte);
		entry->second = result.children[1];
	}

private:
	//! Earlier CTEs must enclose later ones to preserve pipeline dependencies. The original ancestor slots
	//! identify insertion sites; their consumer tails move into the newly appended CTEs.
	//! Subplans are extracted smallest first, so a site's extractions finish before an enclosing subplan can remove it.
	reference_map_t<unique_ptr<LogicalOperator>, reference<unique_ptr<LogicalOperator>>> insertion_points;
};

//! Rewrite a consumer scope without revisiting the producers already finalized by this extraction.
class CommonSubplanBindingRewriter : public ColumnBindingReplacer {
public:
	CommonSubplanBindingRewriter(const BindingReplacementGraph &replacements, TableIndex first_cte_index_p)
	    : ColumnBindingReplacer(replacements), first_cte_index(first_cte_index_p) {
	}

	void VisitOperator(LogicalOperator &op) override {
		if (op.type == LogicalOperatorType::LOGICAL_MATERIALIZED_CTE &&
		    op.Cast<LogicalMaterializedCTE>().table_index >= first_cte_index) {
			VisitOperator(*op.children[1]);
			VisitOperatorBindings(op);
			return;
		}
		ColumnBindingReplacer::VisitOperator(op);
	}

private:
	TableIndex first_cte_index;
};

//===--------------------------------------------------------------------===//
// CommonSubplanFinder
//===--------------------------------------------------------------------===//
class CommonSubplanFinder {
public:
	explicit CommonSubplanFinder(ClientContext &context,
	                             reference_set_t<const LogicalOperator> unexpanded_aggregates_p = {})
	    : state(context), unexpanded_aggregates(std::move(unexpanded_aggregates_p)) {
	}

private:
	struct OperatorInfo {
		OperatorInfo(unique_ptr<LogicalOperator> &parent_p, const idx_t &depth_p) : parent(parent_p), depth(depth_p) {
		}

		unique_ptr<LogicalOperator> &parent;
		const idx_t depth;
		optional_ptr<const PlanSignature> signature;
	};

	struct StackNode {
		explicit StackNode(unique_ptr<LogicalOperator> &op_p) : op(op_p), child_index(0) {
		}

		bool HasMoreChildren() const {
			return child_index < op->children.size();
		}

		unique_ptr<LogicalOperator> &GetNextChild() {
			D_ASSERT(child_index < op->children.size());
			return op->children[child_index++];
		};

		unique_ptr<LogicalOperator> &op;
		idx_t child_index;
	};

	struct SubplanStats {
		idx_t base_table_count = 0;
		idx_t max_base_table_cardinality = 0;
		bool ends_in_aggregate_or_distinct = false;
	};

	using subplan_stats_map_t = reference_map_t<const LogicalOperator, SubplanStats>;

	struct SubplanBindings {
		struct ExpressionSource {
			ExpressionSource(LogicalOperator &op, const vector<unique_ptr<Expression>> &expressions,
			                 SubplanBindings input)
			    : op(op), expressions(expressions), input(make_uniq<SubplanBindings>(std::move(input))) {
			}

			LogicalOperator &op;
			const vector<unique_ptr<Expression>> &expressions;
			unique_ptr<SubplanBindings> input;
		};

		column_binding_map_t<ColumnBinding> bindings;
		unordered_map<TableIndex, optional_ptr<LogicalGet>> scans;
		unordered_map<TableIndex, unique_ptr<ExpressionSource>> expression_sources;

		bool Contains(const ColumnBinding &binding) const {
			auto scan = scans.find(binding.table_index);
			if (bindings.find(binding) != bindings.end() || (scan != scans.end() && scan->second)) {
				return true;
			}
			auto expression_source = expression_sources.find(binding.table_index);
			if (expression_source == expression_sources.end() || !expression_source->second) {
				return false;
			}
			auto &source = *expression_source->second;
			bool available = true;
			ExpressionIterator::VisitExpression<BoundColumnRefExpression>(
			    *source.expressions[binding.column_index],
			    [&](const BoundColumnRefExpression &ref) { available &= source.input->Contains(ref.Binding()); });
			return available;
		}

		ColumnBinding Expose(const ColumnBinding &binding) {
			auto entry = bindings.find(binding);
			if (entry != bindings.end()) {
				return entry->second;
			}
			ColumnBinding result;
			auto scan_entry = scans.find(binding.table_index);
			if (scan_entry != scans.end() && scan_entry->second) {
				auto &scan = *scan_entry->second;
				// Appending columns preserves existing filter and expression bindings.
				auto column_index = scan.TryGetProjectionIndex(binding.column_index.GetIndex());
				if (!column_index.IsValid()) {
					column_index = scan.AddColumnId(binding.column_index.GetIndex());
				}
				// Scan projections prune columns; they cannot reorder a full-width scan.
				scan.projection_ids.clear();
				result = ColumnBinding(scan.table_index, column_index);
			} else {
				auto &source = *expression_sources.at(binding.table_index);
				auto expression = source.expressions[binding.column_index]->Copy();
				expression = ExpressionIterator::PreorderReplace<BoundColumnRefExpression>(
				    std::move(expression), [&](const BoundColumnRefExpression &ref) {
					    return ref.WithBinding(source.input->Expose(ref.Binding()));
				    });
				result = ColumnBinding(GetExpressionOutputTableIndex(source.op),
				                       ProjectionIndex(source.op.expressions.size()));
				source.op.expressions.push_back(std::move(expression));
			}
			bindings.emplace(binding, result);
			return result;
		}
	};

public:
	void FindCommonSubplans(reference<unique_ptr<LogicalOperator>> root) {
		MarkLimitedAggregates(*root.get());
		// Filtering does not change the tree. Discard its statistics before CTE extraction starts.
		subplan_stats_map_t subplan_stats;
		CollectCommonSubplans(root, subplan_stats);
		FilterSubplans(subplan_stats);
	}

	//! Grouped aggregates that would be shared although a join filters their scan with keys from outside the siblings
	reference_set_t<const LogicalOperator> FindProbedAggregates(Optimizer &optimizer,
	                                                            unique_ptr<LogicalOperator> &root) {
		reference_map_t<const PlanSignature, idx_t> occurrences;
		for (auto &entry : operator_infos) {
			if (entry.second.signature) {
				occurrences[*entry.second.signature]++;
			}
		}
		reference_set_t<const PlanSignature> probed;
		reference_map_t<LogicalRecursiveCTE, vector<bool>> invariant_columns;
		CollectProbedAggregates(optimizer, root, occurrences, probed, invariant_columns);
		// Every aggregate of a probed signature is matched as a whole, so that equal ones still match
		reference_set_t<const LogicalOperator> result;
		for (auto &entry : operator_infos) {
			if (entry.second.signature && probed.find(*entry.second.signature) != probed.end()) {
				result.insert(*entry.first.get());
			}
		}
		return result;
	}

private:
	//! A join key that is a group of a grouped aggregate with a signature
	struct GroupKey {
		optional_ptr<const PlanSignature> signature;
		optional_ptr<LogicalOperator> aggregate;
		idx_t group_index = 0;
	};

	//! The operators between a join and the aggregate whose group its key is. A filter in between can drop groups,
	//! so UNFILTERED reads through projections and sorts only. READER reads what SharedAggregateJoins stacks, the
	//! projections and filters whose expressions neither vary nor throw, and only through plain column references.
	enum class KeyPath { UNFILTERED, READER };

	//! The column that a key or a projected expression on the path reads. A join filter passes casts and struct
	//! fields (JoinFilterPushdownBinding::Pushdown), the reader merge (ReferenceColumn) does not.
	static bool KeyColumn(const Expression &expression, KeyPath path, ColumnBinding &binding) {
		if (path == KeyPath::READER) {
			auto column_ref = AsColumnRef(expression);
			if (!column_ref) {
				return false;
			}
			binding = column_ref->Binding();
			return true;
		}
		JoinFilterPushdownBinding column;
		if (!column.Pushdown(expression)) {
			return false;
		}
		binding = column.probe_column_index;
		return true;
	}

	GroupKey FindGroupKey(unique_ptr<LogicalOperator> &op, const Expression &key, KeyPath path) {
		GroupKey result;
		ColumnBinding binding;
		if (!KeyColumn(key, path, binding)) {
			return result;
		}
		reference<unique_ptr<LogicalOperator>> current = op;
		while (true) {
			switch (current.get()->type) {
			case LogicalOperatorType::LOGICAL_PROJECTION: {
				auto &projection = current.get()->Cast<LogicalProjection>();
				if (binding.table_index != projection.table_index) {
					return result;
				}
				auto &expression = projection.GetExpression(binding);
				if (!KeyColumn(expression, path, binding)) {
					return result;
				}
				break;
			}
			case LogicalOperatorType::LOGICAL_ORDER_BY:
				if (path != KeyPath::UNFILTERED) {
					return result;
				}
				break;
			case LogicalOperatorType::LOGICAL_FILTER:
				if (path != KeyPath::READER) {
					return result;
				}
				break;
			case LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY: {
				if (binding.table_index != current.get()->Cast<LogicalAggregate>().group_index) {
					return result;
				}
				auto entry = operator_infos.find(current);
				if (entry == operator_infos.end() || !entry->second.signature) {
					return result;
				}
				result.signature = entry->second.signature;
				result.aggregate = current.get().get();
				result.group_index = binding.column_index.GetIndex();
				return result;
			}
			default:
				return result;
			}
			if (path == KeyPath::READER) {
				for (auto &expression : current.get()->expressions) {
					if (expression->IsVolatile() || expression->CanThrow()) {
						return result;
					}
				}
			}
			current = current.get()->children[0];
		}
	}

	//! Whether the join compares every group of two readers of one aggregate with itself. Sharing the aggregate then
	//! replaces the join by one reader (SharedAggregateJoins), and no join filter is generated for it.
	bool JoinRemovedBySharing(LogicalComparisonJoin &join) {
		if (join.join_type != JoinType::INNER || !join.expressions.empty() || join.conditions.empty()) {
			return false;
		}
		optional_ptr<LogicalOperator> aggregate;
		vector<ColumnBinding> compared;
		for (auto &condition : join.conditions) {
			if (!condition.IsComparison()) {
				return false;
			}
			const auto comparison = condition.GetComparisonType();
			if (comparison != ExpressionType::COMPARE_EQUAL &&
			    comparison != ExpressionType::COMPARE_NOT_DISTINCT_FROM) {
				return false;
			}
			auto left = FindGroupKey(join.children[0], condition.GetLHS(), KeyPath::READER);
			auto right = FindGroupKey(join.children[1], condition.GetRHS(), KeyPath::READER);
			if (!left.signature || !right.signature || !RefersToSameObject(*left.signature, *right.signature) ||
			    left.group_index != right.group_index) {
				return false;
			}
			if (aggregate && !RefersToSameObject(*aggregate, *left.aggregate)) {
				return false;
			}
			aggregate = left.aggregate;
			auto &group = aggregate->Cast<LogicalAggregate>();
			auto &type = group.groups[left.group_index]->GetReturnType();
			if (!EqualityIsIdentity(type) ||
			    (comparison == ExpressionType::COMPARE_EQUAL && type.id() == LogicalTypeId::UNION)) {
				return false;
			}
			compared.emplace_back(group.group_index, ProjectionIndex(left.group_index));
		}
		return LogicalAggregate::KeysAreUnique(*aggregate, std::move(compared));
	}

	//! Whether a group of the aggregate reaches one of the scan columns the join filter reaches
	static bool GroupReachesTarget(LogicalOperator &aggregate_op, idx_t group_index,
	                               const vector<PushdownFilterTarget> &targets,
	                               reference_map_t<LogicalRecursiveCTE, vector<bool>> &invariant_columns) {
		auto &aggregate = aggregate_op.Cast<LogicalAggregate>();
		vector<JoinFilterPushdownBinding> columns(1);
		if (group_index >= aggregate.groups.size() || !columns[0].Pushdown(*aggregate.groups[group_index])) {
			return false;
		}
		vector<PushdownFilterTarget> group_targets;
		JoinFilterPushdownOptimizer::GetPushdownFilterTargets(*aggregate.children[0], columns, group_targets,
		                                                      invariant_columns);
		for (auto &group_target : group_targets) {
			for (auto &target : targets) {
				if (!RefersToSameObject(group_target.get, target.get)) {
					continue;
				}
				for (auto &group_column : group_target.columns) {
					for (auto &column : target.columns) {
						if (group_column.probe_column_index == column.probe_column_index) {
							return true;
						}
					}
				}
			}
		}
		return false;
	}

	//! The grouped aggregates through whose groups a join filter reaches one of the scans
	static bool CollectAggregatesOverScans(unique_ptr<LogicalOperator> &op,
	                                       const reference_set_t<const LogicalOperator> &scans,
	                                       vector<reference<unique_ptr<LogicalOperator>>> &aggregates) {
		if (op->type == LogicalOperatorType::LOGICAL_GET) {
			return scans.find(*op) != scans.end();
		}
		bool found = false;
		for (auto &child : op->children) {
			found |= CollectAggregatesOverScans(child, scans, aggregates);
		}
		if (found && op->type == LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
			aggregates.push_back(op);
		}
		return found;
	}

	//! The signature of an aggregate that would be shared: one that occurs more than once and can be expanded
	optional_ptr<const PlanSignature> SharedSignature(unique_ptr<LogicalOperator> &aggregate,
	                                                  const reference_map_t<const PlanSignature, idx_t> &occurrences) {
		auto info = operator_infos.find(aggregate);
		if (info == operator_infos.end() || !info->second.signature) {
			return nullptr;
		}
		auto count = occurrences.find(*info->second.signature);
		if (count == occurrences.end() || count->second < 2 || !CanExpandExpressionOutputs(*aggregate)) {
			return nullptr;
		}
		return info->second.signature;
	}

	void CollectProbedAggregates(Optimizer &optimizer, unique_ptr<LogicalOperator> &op,
	                             const reference_map_t<const PlanSignature, idx_t> &occurrences,
	                             reference_set_t<const PlanSignature> &probed,
	                             reference_map_t<LogicalRecursiveCTE, vector<bool>> &invariant_columns) {
		for (auto &child : op->children) {
			CollectProbedAggregates(optimizer, child, occurrences, probed, invariant_columns);
		}
		if (op->type == LogicalOperatorType::LOGICAL_FILTER) {
			// Two LEFT joins below the filter push an OR of their Bloom filters into the scan of an aggregate
			auto target = JoinFilterPushdownOptimizer::GetLeftJoinAlternativeTarget(
			    optimizer, op->Cast<LogicalFilter>(), invariant_columns);
			if (!target) {
				return;
			}
			reference_set_t<const LogicalOperator> scans;
			scans.insert(*target);
			vector<reference<unique_ptr<LogicalOperator>>> aggregates;
			CollectAggregatesOverScans(op->children[0], scans, aggregates);
			for (auto &aggregate : aggregates) {
				auto signature = SharedSignature(aggregate, occurrences);
				if (signature) {
					probed.insert(*signature);
				}
			}
			return;
		}
		if (op->type != LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
			return;
		}
		auto &join = op->Cast<LogicalComparisonJoin>();
		if (!JoinFilterPushdownOptimizer::CanGenerateJoinFilters(join) || JoinRemovedBySharing(join)) {
			return;
		}
		for (auto &condition : join.conditions) {
			if (!condition.IsComparison()) {
				continue;
			}
			switch (condition.GetComparisonType()) {
			case ExpressionType::COMPARE_EQUAL:
			case ExpressionType::COMPARE_LESSTHAN:
			case ExpressionType::COMPARE_LESSTHANOREQUALTO:
			case ExpressionType::COMPARE_GREATERTHAN:
			case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
			case ExpressionType::COMPARE_NOT_DISTINCT_FROM:
				break;
			default:
				continue;
			}
			vector<JoinFilterPushdownBinding> columns(1);
			if (!columns[0].Pushdown(condition.GetLHS())) {
				continue;
			}
			vector<PushdownFilterTarget> targets;
			JoinFilterPushdownOptimizer::GetPushdownFilterTargets(*join.children[0], columns, targets,
			                                                      invariant_columns);
			reference_set_t<const LogicalOperator> scans;
			for (auto &target : targets) {
				scans.insert(target.get);
			}
			vector<reference<unique_ptr<LogicalOperator>>> aggregates;
			CollectAggregatesOverScans(join.children[0], scans, aggregates);
			if (aggregates.empty()) {
				continue;
			}
			auto key = FindGroupKey(join.children[1], condition.GetRHS(), KeyPath::UNFILTERED);
			for (auto &aggregate : aggregates) {
				auto signature = SharedSignature(aggregate, occurrences);
				if (!signature) {
					continue;
				}
				// The keys are the same group of a sibling with the same input and groups, leaving nothing to filter
				if (key.signature && RefersToSameObject(*key.signature, *signature) &&
				    GroupReachesTarget(*aggregate.get(), key.group_index, targets, invariant_columns)) {
					continue;
				}
				probed.insert(*signature);
			}
		}
	}

private:
	//! GroupByTopKey needs the LIMIT or Top-N right over the aggregate, with projections and the ORDER BY between
	void MarkLimitedAggregates(const LogicalOperator &op) {
		for (auto &child : op.children) {
			MarkLimitedAggregates(*child);
		}
		if (op.type != LogicalOperatorType::LOGICAL_LIMIT && op.type != LogicalOperatorType::LOGICAL_TOP_N) {
			return;
		}
		reference<const LogicalOperator> child = *op.children[0];
		while (child.get().type == LogicalOperatorType::LOGICAL_PROJECTION ||
		       child.get().type == LogicalOperatorType::LOGICAL_ORDER_BY) {
			child = *child.get().children[0];
		}
		if (child.get().type == LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
			unexpanded_aggregates.insert(child);
		}
	}

	void CollectCommonSubplans(reference<unique_ptr<LogicalOperator>> root, subplan_stats_map_t &subplan_stats) {
		// Find first operator with more than 1 child
		while (root.get()->children.size() == 1) {
			root = root.get()->children[0];
		}

		// Recurse through query plan using stack-based recursion
		arena_vector<StackNode> stack(state.allocator);
		stack.emplace_back(root);
		operator_infos.emplace(root, OperatorInfo(root, 0));

		while (!stack.empty()) {
			auto &current = stack.back();

			// Depth-first
			if (current.HasMoreChildren()) {
				auto &child = current.GetNextChild();
				operator_infos.emplace(child, OperatorInfo(current.op, stack.size()));
				stack.emplace_back(child);
				continue;
			}

			subplan_stats.emplace(
			    *current.op, GetSubplanStats(*current.op, [&](const LogicalOperator &child) -> const SubplanStats & {
				    return subplan_stats.at(child);
			    }));

			if (!RefersToSameObject(current.op, root.get())) {
				// We have all child information for this operator now, compute signature
				D_ASSERT(operator_infos.find(current.op) != operator_infos.end());
				auto &signature = operator_infos.find(current.op)->second.signature;
				signature = CreatePlanSignature(current.op);

				// Add to subplans (if we got actually got a signature)
				if (signature) {
					const auto current_op_table_index = current.op->GetTableIndex();
					auto it = subplans.find(*signature);
					if (it == subplans.end()) {
						// New subplan, map table indices
						arena_vector<idx_t> canonical_table_indices(state.allocator);
						for (auto &table_index : current_op_table_index) {
							const auto next_canonical_table_index = to_canonical_table_index.size();
							canonical_table_indices.push_back(next_canonical_table_index);
							D_ASSERT(to_canonical_table_index.find(table_index) == to_canonical_table_index.end());
							to_canonical_table_index.emplace(table_index, next_canonical_table_index);
						}
						RegisterExpressionBindings(current.op);

						// Add new subplan
						SubplanInfo subplan_info(state.allocator, current.op, std::move(canonical_table_indices),
						                         GetCanonicalBindings(*current.op));
						subplans.emplace(*signature, std::move(subplan_info));
					} else {
						auto &info = it->second;
						// Matches existing subplan, map already existing table indices
						D_ASSERT(current_op_table_index.size() == info.canonical_table_indices.size());
						for (idx_t i = 0; i < current_op_table_index.size(); i++) {
							to_canonical_table_index.emplace(current_op_table_index[i],
							                                 info.canonical_table_indices[i]);
						}
						RegisterExpressionBindings(current.op);

						// Add subplan to existing
						info.subplans.push_back({current.op, GetCanonicalBindings(*current.op)});
						info.lowest_common_ancestor = LowestCommonAncestor(info.lowest_common_ancestor, current.op);
					}
				}
			}

			// Done with current
			stack.pop_back();
		}
	}

	void FilterSubplans(const subplan_stats_map_t &subplan_stats) {
		// Filter out redundant or ineligible subplans before returning
		vector<subplan_map_t::key_type> to_remove;
		for (auto &entry : subplans) {
			auto &signature = entry.first.get();
			auto &subplan_info = entry.second;
			if (signature.OperatorCount() == 1) {
				to_remove.push_back(signature); // Just one operator in this subplan
				continue;
			}

			if (subplan_info.subplans.size() == 1) {
				to_remove.push_back(signature); // No other identical subplan
				continue;
			}

			D_ASSERT(operator_infos.find(subplan_info.subplans[0].op) != operator_infos.end());
			auto &parent_op = operator_infos.find(subplan_info.subplans[0].op)->second.parent;
			D_ASSERT(operator_infos.find(parent_op) != operator_infos.end());
			auto &parent_signature = operator_infos.find(parent_op)->second.signature;
			if (parent_signature) {
				auto parent_it = subplans.find(*parent_signature);
				if (parent_it != subplans.end()) {
					const auto subplan_count = subplan_info.subplans.size() * signature.OperatorCount();
					const auto parent_subplan_count = parent_it->second.subplans.size();
					const auto parent_count = parent_subplan_count * parent_signature->OperatorCount();
					if (parent_subplan_count != 1 && parent_count >= subplan_count &&
					    ShouldMaterialize(parent_it->second, subplan_stats)) {
						to_remove.push_back(signature); // Parent is better, this one is redundant
						continue;
					}
				}
			}

			// We can bail on a subplan for various reasons (some of which could potentially be fixed)
			bool bail = false;

			for (auto &subplan : subplan_info.subplans) {
				column_binding_set_t subplan_bindings;
				for (auto &cb : subplan.canonical_bindings) {
					if (subplan_bindings.find(cb) != subplan_bindings.end()) {
						bail =
						    true; // Subplan contains duplicate column bindings, i.e., another nested duplicate subplan
						break;
					}
					subplan_bindings.insert(cb);
				}
				if (bail) {
					break;
				}
			}

			if (bail || !SelectPrimarySubplan(subplan_info)) {
				to_remove.push_back(signature);
				continue;
			}
		}

		// Only remove them all at the end so the logic above doesn't get affected
		for (auto &signature : to_remove) {
			subplans.erase(signature);
		}
	}

public:
	void ConvertSubplansToCTEs(Optimizer &optimizer, unique_ptr<LogicalOperator> &op) {
		const auto sorted_subplans = GetSortedSubplans();
		CommonSubplanCTEPlacement placement;
		BindingReplacementGraph pending_replacements;
		idx_t index = 1;
		for (auto &entry : sorted_subplans) {
			auto &subplan_info = entry.get().second;
			if (!ShouldMaterialize(subplan_info)) {
				continue; // No longer worth materializing due to other materializations
			}
			if (!SelectPrimarySubplan(subplan_info)) {
				continue; // Nested subplans were replaced by CTE refs that no longer expose the required bindings
			}

			const auto cte_index = optimizer.binder.GenerateTableIndex();
			const auto cte_name = StringUtil::Format("__common_subplan_%llu", index++);
			if (!first_cte_index.IsValid()) {
				first_cte_index = cte_index;
			}
			const auto &primary_subplan = subplan_info.subplans[0];

			vector<vector<ColumnBinding>> old_bindings(subplan_info.subplans.size());
			vector<vector<LogicalType>> old_types(subplan_info.subplans.size());
			arena_vector<ColumnBinding> required_canonical_bindings(state.allocator);
			column_binding_set_t required_canonical_binding_set;
			for (idx_t subplan_idx = 0; subplan_idx < subplan_info.subplans.size(); subplan_idx++) {
				auto &subplan = subplan_info.subplans[subplan_idx];
				// Earlier extractions can introduce new CTE readers within this subplan.
				subplan.op.get()->ResolveOperatorTypes();
				old_bindings[subplan_idx] = subplan.op.get()->GetColumnBindings();
				old_types[subplan_idx] = subplan.op.get()->types;
				for (auto &cb : subplan.canonical_bindings) {
					if (required_canonical_binding_set.find(cb) != required_canonical_binding_set.end()) {
						continue;
					}
					required_canonical_binding_set.insert(cb);
					required_canonical_bindings.push_back(cb);
				}
			}

			auto available_bindings = GetAvailableBindings(*primary_subplan.op.get());
			vector<ColumnBinding> materialized_output_bindings;
			materialized_output_bindings.reserve(required_canonical_bindings.size());
			column_binding_map_t<idx_t> cte_binding_index;
			for (idx_t i = 0; i < required_canonical_bindings.size(); i++) {
				auto &cb = required_canonical_bindings[i];
				cte_binding_index.emplace(cb, i);
				materialized_output_bindings.push_back(available_bindings.Expose(cb));
			}
			ClearProjectionMaps(*primary_subplan.op.get());
			primary_subplan.op.get()->ResolveOperatorTypes();

			const auto materialized_bindings = primary_subplan.op.get()->GetColumnBindings();
			column_binding_map_t<idx_t> materialized_binding_index;
			for (idx_t i = 0; i < materialized_bindings.size(); i++) {
				materialized_binding_index.emplace(materialized_bindings[i], i);
			}
			vector<LogicalType> types;
			for (auto &binding : materialized_output_bindings) {
				types.push_back(primary_subplan.op.get()->types[materialized_binding_index.at(binding)]);
			}

			// Get names
			vector<Identifier> col_names;
			for (idx_t i = 0; i < types.size(); i++) {
				col_names.emplace_back(StringUtil::Format("%s_col_%llu", cte_name, i + 1));
			}
			vector<vector<idx_t>> cte_column_indexes(subplan_info.subplans.size());
			vector<bool> needs_projection(subplan_info.subplans.size(), false);
			for (idx_t subplan_idx = 0; subplan_idx < subplan_info.subplans.size(); subplan_idx++) {
				const auto &subplan = subplan_info.subplans[subplan_idx];
				const auto &canonical_bindings = subplan.canonical_bindings;
				cte_column_indexes[subplan_idx].reserve(canonical_bindings.size());
				needs_projection[subplan_idx] = canonical_bindings.size() != types.size();
				for (idx_t i = 0; i < canonical_bindings.size(); i++) {
					const auto &cb = canonical_bindings[i];
					const auto entry = cte_binding_index.find(cb);
					D_ASSERT(entry != cte_binding_index.end()); // guaranteed by FilterSubplans
					const auto cte_col_idx = entry->second;
					// Types must match: same canonical binding = same base column = same type
					D_ASSERT(old_types[subplan_idx][i] == types[cte_col_idx]);
					cte_column_indexes[subplan_idx].push_back(cte_col_idx);
					needs_projection[subplan_idx] = needs_projection[subplan_idx] || cte_col_idx != i;
				}
			}

			// Create CTE refs and figure out column binding replacements
			vector<unique_ptr<LogicalOperator>> cte_refs;
			BindingReplacementGraph replacements;
			for (idx_t subplan_idx = 0; subplan_idx < subplan_info.subplans.size(); subplan_idx++) {
				const auto &subplan = subplan_info.subplans[subplan_idx];
				const auto cte_ref_index = optimizer.binder.GenerateTableIndex();
				cte_refs.emplace_back(make_uniq<LogicalCTERef>(cte_ref_index, cte_index, types, col_names));
				if (subplan.op.get()->has_estimated_cardinality) {
					cte_refs.back()->SetEstimatedCardinality(subplan.op.get()->estimated_cardinality);
				}
				auto new_bindings = cte_refs.back()->GetColumnBindings();
				if (needs_projection[subplan_idx]) {
					// Preserve each subplan's original output order when it differs from the
					// materialized CTE.
					vector<unique_ptr<Expression>> select_list;
					for (auto cte_col_idx : cte_column_indexes[subplan_idx]) {
						select_list.emplace_back(make_uniq<BoundColumnRefExpression>(
						    types[cte_col_idx], ColumnBinding(cte_ref_index, ProjectionIndex(cte_col_idx))));
					}

					// Place the projection on top
					auto proj =
					    make_uniq<LogicalProjection>(optimizer.binder.GenerateTableIndex(), std::move(select_list));
					proj->children.emplace_back(std::move(cte_refs.back()));
					cte_refs.back() = std::move(proj);
					new_bindings = cte_refs.back()->GetColumnBindings();
				}
				D_ASSERT(old_bindings[subplan_idx].size() == new_bindings.size());
				D_ASSERT(subplan.canonical_bindings.size() == new_bindings.size());
				for (idx_t i = 0; i < old_bindings[subplan_idx].size(); i++) {
					replacements.Add(old_bindings[subplan_idx][i], new_bindings[i]);
#ifdef D_ASSERT_IS_ENABLED
					const auto inserted = generated_binding_map.emplace(new_bindings[i], subplan.canonical_bindings[i]);
					D_ASSERT(inserted.second);
#else
					generated_binding_map.emplace(new_bindings[i], subplan.canonical_bindings[i]);
#endif
				}
			}

			// Create the materialized CTE and replace the common subplans with references to it
			const auto materialized_column_count = types.size();
			auto materialized_subplan = std::move(primary_subplan.op.get());
			vector<unique_ptr<Expression>> materialized_select_list;
			for (idx_t i = 0; i < materialized_output_bindings.size(); i++) {
				materialized_select_list.emplace_back(
				    make_uniq<BoundColumnRefExpression>(types[i], materialized_output_bindings[i]));
			}
			auto materialized_projection = make_uniq<LogicalProjection>(optimizer.binder.GenerateTableIndex(),
			                                                            std::move(materialized_select_list));
			materialized_projection->children.emplace_back(std::move(materialized_subplan));
			// Finish this producer using only earlier extractions. Its own output replacements apply to
			// its readers, never to the retained definition. Later extractions cannot occur inside it.
			if (!pending_replacements.Empty()) {
				CommonSubplanBindingRewriter rewriter(pending_replacements, first_cte_index);
				rewriter.VisitOperator(*materialized_projection);
			}
			for (idx_t subplan_idx = 0; subplan_idx < subplan_info.subplans.size(); subplan_idx++) {
				const auto &subplan = subplan_info.subplans[subplan_idx];
				subplan.op.get() = std::move(cte_refs[subplan_idx]);
			}
			placement.Insert(subplan_info.lowest_common_ancestor, Identifier(cte_name), cte_index,
			                 materialized_column_count, std::move(materialized_projection));
			pending_replacements.Merge(replacements);
		}
		// Selection reads output bindings and canonical expressions, which do not require rewriting
		// the remaining consumer expressions after every extraction.
		if (!pending_replacements.Empty()) {
			CommonSubplanBindingRewriter rewriter(pending_replacements, first_cte_index);
			rewriter.VisitOperator(*op);
		}
	}

private:
	bool CanExpandExpressionOutputs(const LogicalOperator &op) {
		switch (op.type) {
		case LogicalOperatorType::LOGICAL_PROJECTION:
			// A constant that Expression::Equals equates with another (0.0 and -0.0) is read from one branch only
			for (const auto &expression : op.expressions) {
				if (!HasOnlyIdentityConstants(*expression) && ContainsGroupedAggregate(*op.children[0])) {
					return false;
				}
			}
			break;
		case LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY: {
			auto &aggregate = op.Cast<LogicalAggregate>();
			// The groups stay in the signature, so matching aggregates return the same groups
			if (aggregate.grouping_sets.size() > 1 || !aggregate.grouping_functions.empty()) {
				return false;
			}
			// Readers that order or limit the groups keep the Top-N over the aggregate itself, and a join whose
			// keys come from elsewhere keeps filtering the scan of the aggregate it probes
			if (!aggregate.groups.empty() && unexpanded_aggregates.find(op) != unexpanded_aggregates.end()) {
				return false;
			}
			// Equal aggregates of one node are computed once, which holds for aggregates over groups too
			const auto over_groups = !aggregate.groups.empty() || ContainsGroupedAggregate(*op.children[0]);
			for (const auto &expression : aggregate.expressions) {
				if (!CanCombineAggregateState(expression->Cast<BoundAggregateExpression>())) {
					return false;
				}
				if (over_groups && !HasOnlyIdentityConstants(*expression)) {
					return false;
				}
			}
			if (!aggregate.groups.empty() && !ProjectionsHaveOnlyIdentityConstants(*op.children[0])) {
				return false;
			}
			break;
		}
		default:
			return false;
		}
		for (const auto &expression : op.expressions) {
			if (!CanShareSubplanExpression(*expression)) {
				return false;
			}
		}
		unordered_map<TableIndex, TableIndex> input_tables;
		for (const auto &binding : GetExpandedColumnBindings(*op.children[0])) {
			const auto canonical_table_index = to_canonical_table_index.at(binding.table_index);
			auto entry = input_tables.emplace(canonical_table_index, binding.table_index);
			if (!entry.second && entry.first->second != binding.table_index) {
				// Expression matching must distinguish repeated occurrences of the same input.
				return false;
			}
		}
		return true;
	}

	void RegisterExpressionBindings(unique_ptr<LogicalOperator> &op) {
		if (!CanExpandExpressionOutputs(*op)) {
			return;
		}
		const auto output_table_index = GetExpressionOutputTableIndex(*op);
		auto &expressions = canonical_expressions[to_canonical_table_index.at(output_table_index)];
		unordered_set<idx_t> used_indexes;
		for (idx_t i = 0; i < op->expressions.size(); i++) {
			auto expression = op->expressions[i]->Copy();
			expression = ExpressionIterator::PreorderReplace<BoundColumnRefExpression>(
			    std::move(expression), [&](const BoundColumnRefExpression &ref) {
				    return ref.WithBinding(GetCanonicalBinding(ref.Binding()));
			    });
			idx_t index = 0;
			for (; index < expressions.size(); index++) {
				if (used_indexes.find(index) == used_indexes.end() &&
				    expression->GetReturnType().EqualsIncludingCollation(expressions[index]->GetReturnType()) &&
				    expression->Equals(*expressions[index])) {
					break;
				}
			}
			if (index == expressions.size()) {
				expressions.push_back(std::move(expression));
			}
			used_indexes.insert(index);
			state.table_index_map.AddColumnMapping(output_table_index, ProjectionIndex(i), ProjectionIndex(index));
		}
	}

	optional_ptr<const PlanSignature> CreatePlanSignature(unique_ptr<LogicalOperator> &op) {
		vector<reference<const PlanSignature>> child_signatures;
		for (auto &child : op->children) {
			auto it = operator_infos.find(child);
			D_ASSERT(it != operator_infos.end());
			if (!it->second.signature) {
				return nullptr; // Failed to create signature from one of the children
			}
			child_signatures.emplace_back(*it->second.signature);
		}
		vector<vector<ColumnBinding>> positional_inputs;
		switch (op->type) {
		case LogicalOperatorType::LOGICAL_UNION:
		case LogicalOperatorType::LOGICAL_EXCEPT:
		case LogicalOperatorType::LOGICAL_INTERSECT:
		case LogicalOperatorType::LOGICAL_PIVOT:
		case LogicalOperatorType::LOGICAL_GET:
			// These operators consume child values by position rather than by bound expressions.
			for (auto &child : op->children) {
				auto bindings = child->GetColumnBindings();
				for (auto &binding : bindings) {
					binding = GetCanonicalBinding(binding);
				}
				positional_inputs.push_back(std::move(bindings));
			}
			break;
		default:
			break;
		}
		if (CanExpandExpressionOutputs(*op)) {
			// Match the row domain separately from the expandable expression outputs.
			auto expressions = std::move(op->expressions);
			auto signature = PlanSignature::Create(state, *op, std::move(child_signatures), positional_inputs, true);
			op->expressions = std::move(expressions);
			return signature;
		}
		return PlanSignature::Create(state, *op, std::move(child_signatures), positional_inputs);
	}

	arena_vector<ColumnBinding> GetCanonicalBindings(LogicalOperator &op) {
		// Compute the canonical column bindings coming out of this operator for convenience later
		const auto original_bindings = op.GetColumnBindings();
		return GetCanonicalBindings(original_bindings);
	}

	unique_ptr<LogicalOperator> &LowestCommonAncestor(reference<unique_ptr<LogicalOperator>> a,
	                                                  reference<unique_ptr<LogicalOperator>> b) {
		auto a_it = operator_infos.find(a);
		auto b_it = operator_infos.find(b);
		D_ASSERT(a_it != operator_infos.end() && b_it != operator_infos.end());

		// Get parents of a and b until they're at the same depth
		while (a_it->second.depth > b_it->second.depth) {
			a = a_it->second.parent;
			a_it = operator_infos.find(a);
			D_ASSERT(a_it != operator_infos.end());
		}
		while (b_it->second.depth > a_it->second.depth) {
			b = b_it->second.parent;
			b_it = operator_infos.find(b);
			D_ASSERT(b_it != operator_infos.end());
		}

		// Move up one level at a time for both until ancestor is the same
		while (!RefersToSameObject(a, b)) {
			a_it = operator_infos.find(a);
			b_it = operator_infos.find(b);
			D_ASSERT(a_it != operator_infos.end() && b_it != operator_infos.end());
			a = a_it->second.parent;
			b = b_it->second.parent;
		}

		return a.get();
	}

	ColumnBinding GetCanonicalBinding(const ColumnBinding &binding) {
		auto generated_entry = generated_binding_map.find(binding);
		if (generated_entry != generated_binding_map.end()) {
			return generated_entry->second;
		}
		const auto &table_index_map = state.table_index_map.GetMap();
		const auto canonical_table_index = to_canonical_table_index.at(binding.table_index);
		auto &table_map = table_index_map.at(binding.table_index);
		auto column_index = table_map.Empty<ConversionType::TO_CANONICAL>()
		                        ? binding.column_index
		                        : table_map.Get<ConversionType::TO_CANONICAL>(binding.column_index);
		return ColumnBinding(canonical_table_index, column_index);
	}

	arena_vector<ColumnBinding> GetCanonicalBindings(const vector<ColumnBinding> &original_bindings) {
		arena_vector<ColumnBinding> canonical_bindings(state.allocator);
		for (auto &cb : original_bindings) {
			canonical_bindings.push_back(GetCanonicalBinding(cb));
		}
		return canonical_bindings;
	}

	SubplanBindings GetAvailableBindings(LogicalOperator &op) {
		vector<reference<LogicalGet>> scans;
		vector<reference<LogicalOperator>> expression_sources;
		const auto expanded_bindings = GetExpandedColumnBindings(op, scans, expression_sources);
		const auto canonical_bindings = GetCanonicalBindings(expanded_bindings);
		SubplanBindings result;
		for (idx_t i = 0; i < expanded_bindings.size(); i++) {
			result.bindings.emplace(canonical_bindings[i], expanded_bindings[i]);
		}
		for (auto &scan : scans) {
			if (!CanExpandScan(scan)) {
				continue;
			}
			const auto table_index = to_canonical_table_index.at(scan.get().table_index);
			auto entry = result.scans.emplace(table_index, scan.get());
			if (!entry.second) {
				// Multiple occurrences of the same scan do not identify an unambiguous column source.
				entry.first->second = nullptr;
			}
		}
		for (auto &op : expression_sources) {
			auto table_index = to_canonical_table_index.find(GetExpressionOutputTableIndex(op));
			if (table_index == to_canonical_table_index.end()) {
				continue; // Generated CTE reader projections expose only their existing bindings.
			}
			auto expressions = canonical_expressions.find(table_index->second);
			if (expressions == canonical_expressions.end()) {
				continue;
			}
			auto source = make_uniq<SubplanBindings::ExpressionSource>(op, expressions->second,
			                                                           GetAvailableBindings(*op.get().children[0]));
			auto entry = result.expression_sources.emplace(table_index->second, std::move(source));
			if (!entry.second) {
				entry.first->second.reset();
			}
		}
		return result;
	}

	//! Moves a subplan that can expose every binding required by the duplicate occurrences to the front
	bool SelectPrimarySubplan(SubplanInfo &subplan_info) {
		column_binding_set_t required_bindings;
		for (auto &subplan : subplan_info.subplans) {
			required_bindings.insert(subplan.canonical_bindings.begin(), subplan.canonical_bindings.end());
		}

		optional_idx primary_subplan_idx;
		idx_t primary_subplan_binding_count = 0;
		for (idx_t subplan_idx = 0; subplan_idx < subplan_info.subplans.size(); subplan_idx++) {
			auto &subplan = subplan_info.subplans[subplan_idx];
			const auto available_bindings = GetAvailableBindings(*subplan.op.get());
			bool contains_required_bindings = true;
			for (auto &cb : required_bindings) {
				if (!available_bindings.Contains(cb)) {
					contains_required_bindings = false;
					break;
				}
			}
			if (!contains_required_bindings) {
				continue;
			}
			if (!primary_subplan_idx.IsValid() || subplan.canonical_bindings.size() > primary_subplan_binding_count) {
				primary_subplan_idx = subplan_idx;
				primary_subplan_binding_count = subplan.canonical_bindings.size();
			}
		}
		if (!primary_subplan_idx.IsValid()) {
			return false;
		}
		std::swap(subplan_info.subplans[0], subplan_info.subplans[primary_subplan_idx.GetIndex()]);
		return true;
	}

	static void ClearProjectionMaps(LogicalOperator &op) {
		switch (op.type) {
		case LogicalOperatorType::LOGICAL_ANY_JOIN:
		case LogicalOperatorType::LOGICAL_ASOF_JOIN:
		case LogicalOperatorType::LOGICAL_COMPARISON_JOIN: {
			auto &join = op.Cast<LogicalJoin>();
			join.left_projection_map.clear();
			join.right_projection_map.clear();
			break;
		}
		case LogicalOperatorType::LOGICAL_FILTER:
			op.Cast<LogicalFilter>().projection_map.clear();
			break;
		case LogicalOperatorType::LOGICAL_ORDER_BY:
			op.Cast<LogicalOrder>().projection_map.clear();
			break;
		default:
			break;
		}
		for (auto &child : op.children) {
			ClearProjectionMaps(*child);
		}
	}

	bool ShouldMaterialize(const SubplanInfo &subplan_info) const {
		auto &subplan = subplan_info.subplans[0].op.get();
		return CTEInlining::EndsInAggregateOrDistinct(*subplan) ||
		       (subplan->has_estimated_cardinality &&
		        IsSelectiveMultiTablePlan(*subplan, subplan->estimated_cardinality));
	}

	bool ShouldMaterialize(const SubplanInfo &subplan_info, const subplan_stats_map_t &subplan_stats) const {
		auto &subplan = *subplan_info.subplans[0].op.get();
		const auto &stats = subplan_stats.at(subplan);
		return stats.ends_in_aggregate_or_distinct ||
		       (subplan.has_estimated_cardinality && IsSelectiveMultiTablePlan(stats, subplan.estimated_cardinality));
	}

	static bool CanExpandScan(const LogicalGet &get) {
		return get.children.empty() && !get.has_pushed_projection && !get.extra_info.sample_options &&
		       !get.dynamic_filters;
	}

	template <class GET_CHILD_STATS>
	static SubplanStats GetSubplanStats(const LogicalOperator &op, GET_CHILD_STATS get_child_stats) {
		SubplanStats subplan_stats;
		subplan_stats.ends_in_aggregate_or_distinct = CTEInlining::IsAggregateOrWindow(op);
		if (op.children.empty()) {
			subplan_stats.base_table_count = 1;
			subplan_stats.max_base_table_cardinality = op.has_estimated_cardinality ? op.estimated_cardinality : 0;
		} else {
			for (auto &child : op.children) {
				const auto &child_stats = get_child_stats(*child);
				subplan_stats.base_table_count += child_stats.base_table_count;
				subplan_stats.max_base_table_cardinality =
				    MaxValue(subplan_stats.max_base_table_cardinality, child_stats.max_base_table_cardinality);
				if (op.children.size() == 1) {
					subplan_stats.ends_in_aggregate_or_distinct |= child_stats.ends_in_aggregate_or_distinct;
				}
			}
		}
		return subplan_stats;
	}

	static SubplanStats GetSubplanStats(const LogicalOperator &op) {
		return GetSubplanStats(op, [](const LogicalOperator &child) { return GetSubplanStats(child); });
	}

	static bool IsSelectiveMultiTablePlan(const SubplanStats &subplan_stats, idx_t cardinality) {
		static constexpr idx_t CARDINALITY_THRESHOLD = 2048;
		static constexpr idx_t CARDINALITY_RATIO = 2;

		// Must select more than 1 base table
		if (subplan_stats.base_table_count < 2) {
			return false;
		}

		// If it has this cardinality or less, just materialize
		if (cardinality <= CARDINALITY_THRESHOLD) {
			return true;
		}

		// Otherwise, materialize if it is selective enough
		return cardinality < subplan_stats.max_base_table_cardinality / CARDINALITY_RATIO;
	}

public:
	//! The first CTE this finder generated, from which on every CTE is one of its shared subplans
	TableIndex FirstGeneratedCTE() const {
		return first_cte_index;
	}

	static bool IsSelectiveMultiTablePlan(const LogicalOperator &op, idx_t cardinality) {
		return IsSelectiveMultiTablePlan(GetSubplanStats(op), cardinality);
	}

private:
	vector<reference<subplan_map_t::value_type>> GetSortedSubplans() {
		// Grab entries from map, and sort by smallest plans first
		vector<reference<subplan_map_t::value_type>> subplan_infos;
		for (auto &entry : subplans) {
			subplan_infos.push_back(entry);
		}
		std::sort(subplan_infos.begin(), subplan_infos.end(),
		          [](reference<subplan_map_t::value_type> lhs, reference<subplan_map_t::value_type> rhs) {
			          return lhs.get().first.get().OperatorCount() < rhs.get().first.get().OperatorCount();
		          });
		return subplan_infos;
	}

private:
	//! State for creating PlanSignature with reusable data structures
	PlanSignatureCreateState state;
	//! Mapping from operator to info
	reference_map_t<unique_ptr<LogicalOperator>, OperatorInfo> operator_infos;
	//! Mapping from subplan signature to subplan information
	subplan_map_t subplans;
	//! Mapping from original table index to canonical table index
	unordered_map<TableIndex, TableIndex> to_canonical_table_index;
	//! Mapping from generated CTE bindings to canonical bindings
	column_binding_map_t<ColumnBinding> generated_binding_map;
	//! Output expressions in canonical input bindings, indexed by canonical output column.
	unordered_map<TableIndex, vector<unique_ptr<Expression>>> canonical_expressions;
	//! Grouped aggregates that are matched only as a whole
	reference_set_t<const LogicalOperator> unexpanded_aggregates;
	//! The first CTE generated by this optimizer
	TableIndex first_cte_index;
};

//===--------------------------------------------------------------------===//
// Filtered join inputs
//===--------------------------------------------------------------------===//
class CommonJoinFilters {
	struct Candidate {
		explicit Candidate(unique_ptr<LogicalOperator> &op) : op(op) {
		}

		reference<unique_ptr<LogicalOperator>> op;
		vector<reference<unique_ptr<LogicalOperator>>> scans;
	};

	struct CandidateGroup {
		explicit CandidateGroup(Candidate &candidate) {
			candidates.emplace_back(candidate);
		}

		bool TryAdd(Candidate &candidate) {
			auto &primary = candidates[0].get();
			if (candidate.scans.size() != primary.scans.size()) {
				return false;
			}
			auto varying_scan = differing_scan;
			for (idx_t i = 0; i < primary.scans.size(); i++) {
				auto &left = primary.scans[i].get()->Cast<LogicalGet>();
				auto &right = candidate.scans[i].get()->Cast<LogicalGet>();
				if (left.GetColumnIds() != right.GetColumnIds()) {
					return false;
				}
				if (left.table_filters.Equals(right.table_filters)) {
					continue;
				}
				// One varying input avoids cross-combinations between independent filter disjunctions.
				if (varying_scan.IsValid() && varying_scan.GetIndex() != i) {
					return false;
				}
				varying_scan = i;
			}
			differing_scan = varying_scan;
			candidates.emplace_back(candidate);
			return true;
		}

		vector<reference<Candidate>> candidates;
		optional_idx differing_scan;
	};

public:
	explicit CommonJoinFilters(ClientContext &context) : state(context) {
	}

	void Normalize(unique_ptr<LogicalOperator> &op) {
		FindCandidates(op);
		for (auto &entry : candidates) {
			vector<CandidateGroup> groups;
			for (auto &candidate : entry.second) {
				bool added = false;
				for (auto &group : groups) {
					if (group.TryAdd(candidate)) {
						added = true;
						break;
					}
				}
				if (!added) {
					groups.emplace_back(candidate);
				}
			}
			for (auto &group : groups) {
				NormalizeGroup(group);
			}
		}
	}

private:
	static bool IsInnerJoin(const LogicalOperator &op) {
		return op.type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN &&
		       op.Cast<LogicalComparisonJoin>().join_type == JoinType::INNER;
	}

	optional_ptr<const PlanSignature> Signature(unique_ptr<LogicalOperator> &op, Candidate &candidate, bool movable) {
		const bool traverse = movable && (IsInnerJoin(*op) || op->type == LogicalOperatorType::LOGICAL_FILTER);
		if (traverse) {
			bool safe = true;
			LogicalOperatorVisitor::EnumerateExpressions(
			    *op, [&](unique_ptr<Expression> *expr) { safe &= CanShareSubplanExpression(**expr); });
			if (!safe) {
				return nullptr;
			}
		}
		vector<reference<const PlanSignature>> children;
		for (auto &child : op->children) {
			auto signature = Signature(child, candidate, traverse);
			if (!signature) {
				return nullptr;
			}
			children.emplace_back(*signature);
		}
		auto create = [&]() {
			return PlanSignature::Create(state, *op, std::move(children));
		};
		if (!movable || op->type != LogicalOperatorType::LOGICAL_GET) {
			return create();
		}
		auto &get = op->Cast<LogicalGet>();
		if (!get.children.empty() || get.dynamic_filters || get.extra_info.sample_options ||
		    get.has_pushed_projection) {
			return create();
		}
		bool shareable = true;
		get.table_filters.VisitFilters([&](const TableFilter &entry, array_ptr<const ProjectionIndex>) {
			const auto &filter = ExpressionFilter::GetExpressionFilter(entry, "CommonJoinFilters");
			shareable &= CanShareSubplanExpression(*filter.expr) && !ExpressionFilter::IsOptionalFilter(filter);
		});
		if (!shareable) {
			return create();
		}
		auto filters = std::move(get.table_filters);
		auto signature = create();
		get.table_filters = std::move(filters);
		candidate.scans.emplace_back(op);
		return signature;
	}

	void FindCandidates(unique_ptr<LogicalOperator> &op) {
		if (IsInnerJoin(*op)) {
			Candidate candidate(op);
			auto signature = Signature(op, candidate, true);
			if (signature) {
				candidates[*signature].push_back(std::move(candidate));
			}
			return;
		}
		for (auto &child : op->children) {
			FindCandidates(child);
		}
	}

	static unique_ptr<Expression> ScanPredicate(LogicalGet &get) {
		vector<unique_ptr<Expression>> expressions;
		get.table_filters.VisitFilters([&](const TableFilter &entry, array_ptr<const ProjectionIndex> columns) {
			const auto &filter = ExpressionFilter::GetExpressionFilter(entry, "CommonJoinFilters");
			expressions.push_back(filter.ToExpression(get, columns));
		});
		if (expressions.empty()) {
			return make_uniq<BoundConstantExpression>(Value::BOOLEAN(true));
		}
		return BoundConjunctionExpression::Create(ExpressionType::CONJUNCTION_AND, std::move(expressions));
	}

	static void ExposeFilterColumns(LogicalOperator &op) {
		if (IsInnerJoin(op)) {
			auto &join = op.Cast<LogicalComparisonJoin>();
			join.left_projection_map.clear();
			join.right_projection_map.clear();
		} else if (op.type == LogicalOperatorType::LOGICAL_FILTER) {
			op.Cast<LogicalFilter>().projection_map.clear();
		} else {
			return;
		}
		for (auto &child : op.children) {
			ExposeFilterColumns(*child);
		}
	}

	void NormalizeGroup(CandidateGroup &candidate_group) {
		auto &group = candidate_group.candidates;
		auto differing_scan = candidate_group.differing_scan;
		if (group.size() < 2 || !differing_scan.IsValid()) {
			return;
		}
		auto &primary = group[0].get();
		idx_t cardinality = 0;
		for (Candidate &candidate : group) {
			auto &op = *candidate.op.get();
			if (!op.has_estimated_cardinality ||
			    op.estimated_cardinality > NumericLimits<idx_t>::Maximum() - cardinality) {
				return;
			}
			cardinality += op.estimated_cardinality;
		}
		if (!CommonSubplanFinder::IsSelectiveMultiTablePlan(*primary.op.get(), cardinality)) {
			return;
		}

		vector<unique_ptr<Expression>> predicates;
		vector<TableIndex> table_indexes;
		for (Candidate &candidate : group) {
			auto &get = candidate.scans[differing_scan.GetIndex()].get()->Cast<LogicalGet>();
			predicates.push_back(ScanPredicate(get));
			table_indexes.push_back(get.table_index);
		}
		for (idx_t i = 0; i < group.size(); i++) {
			auto &candidate = group[i].get();
			auto &op = candidate.op.get();
			const auto old_cardinality = op->estimated_cardinality;
			const auto old_bindings = op->GetColumnBindings();
			auto &scan = candidate.scans[differing_scan.GetIndex()].get();
			auto &get = scan->Cast<LogicalGet>();
			vector<unique_ptr<Expression>> disjuncts;
			for (idx_t j = 0; j < predicates.size(); j++) {
				auto predicate = predicates[j]->Copy();
				ColumnBindingReplacer replacer;
				for (auto index : ProjectionIndex::GetIndexes(get.GetColumnIds().size())) {
					replacer.replacement_bindings.emplace_back(ColumnBinding(table_indexes[j], index),
					                                           ColumnBinding(get.table_index, index));
				}
				replacer.VisitExpression(&predicate);
				disjuncts.push_back(std::move(predicate));
			}
			get.table_filters.ClearFilters();
			get.projection_ids.clear();
			auto guard = make_uniq<LogicalFilter>(
			    BoundConjunctionExpression::Create(ExpressionType::CONJUNCTION_OR, std::move(disjuncts)));
			guard->children.push_back(std::move(scan));
			scan = std::move(guard);
			ExposeFilterColumns(*op);
			op->SetEstimatedCardinality(cardinality);
			auto new_bindings = op->GetColumnBindings();
			auto residual = make_uniq<LogicalFilter>(predicates[i]->Copy());
			for (auto &binding : old_bindings) {
				auto entry = std::find(new_bindings.begin(), new_bindings.end(), binding);
				D_ASSERT(entry != new_bindings.end());
				residual->projection_map.emplace_back(NumericCast<idx_t>(entry - new_bindings.begin()));
			}
			residual->SetEstimatedCardinality(old_cardinality);
			residual->children.push_back(std::move(op));
			op = std::move(residual);
		}
	}

private:
	PlanSignatureCreateState state;
	unordered_map<reference<const PlanSignature>, vector<Candidate>, PlanSignatureHash, PlanSignatureEquality>
	    candidates;
};

//===--------------------------------------------------------------------===//
// Joins between the readers of one shared aggregate
//===--------------------------------------------------------------------===//
//! Replaces the INNER join of two readers of one shared aggregate on all of its groups by a single reader
class SharedAggregateJoins {
	//! [projection | filter]* over a reference to a shared subplan
	struct Reader {
		//! The operators between the join and the reference, from the top down
		vector<reference<LogicalOperator>> operators;
		optional_ptr<LogicalCTERef> ref;

		//! The slot that holds the reference, given the slot of the topmost operator
		unique_ptr<LogicalOperator> &RefSlot(unique_ptr<LogicalOperator> &top) const {
			return operators.empty() ? top : operators.back().get().children[0];
		}
	};

public:
	SharedAggregateJoins(Optimizer &optimizer, TableIndex first_generated_cte)
	    : optimizer(optimizer), first_generated_cte(first_generated_cte) {
	}

	void Optimize(unique_ptr<LogicalOperator> &plan) {
		if (!first_generated_cte.IsValid()) {
			return;
		}
		FindSharedSubplans(*plan);
		MergeReaders(plan, plan);
		for (auto &cte_index : merged) {
			if (CountReferences(*plan, cte_index) == 1) {
				Inline(plan, cte_index);
			}
		}
	}

private:
	void FindSharedSubplans(LogicalOperator &op) {
		for (auto &child : op.children) {
			FindSharedSubplans(*child);
		}
		if (op.type == LogicalOperatorType::LOGICAL_MATERIALIZED_CTE) {
			auto &cte = op.Cast<LogicalMaterializedCTE>();
			if (cte.table_index >= first_generated_cte) {
				shared_subplans.emplace(cte.table_index, cte);
			}
		}
	}

	//! An expression that both readers' rows can share wherever it sits
	static bool IsDeterministic(const Expression &expression) {
		return !expression.IsVolatile() && !expression.CanThrow();
	}

	//! Collects the operators between a side of the join and a reference to a shared subplan
	bool ReadShared(LogicalOperator &op, Reader &reader) {
		switch (op.type) {
		case LogicalOperatorType::LOGICAL_CTE_REF: {
			auto &ref = op.Cast<LogicalCTERef>();
			if (ref.is_recurring || shared_subplans.find(ref.cte_index) == shared_subplans.end()) {
				return false;
			}
			reader.ref = &ref;
			return true;
		}
		case LogicalOperatorType::LOGICAL_PROJECTION:
		case LogicalOperatorType::LOGICAL_FILTER:
			for (auto &expression : op.expressions) {
				if (!IsDeterministic(*expression)) {
					return false;
				}
			}
			reader.operators.push_back(op);
			return ReadShared(*op.children[0], reader);
		default:
			return false;
		}
	}

	//! The column of the reader's reference that `expression` (over the outputs of the reader) passes through
	static optional_idx ReferenceColumn(const Expression &expression, const Reader &reader) {
		auto column_ref = AsColumnRef(expression);
		if (!column_ref) {
			return optional_idx();
		}
		auto binding = column_ref->Binding();
		// a filter returns the columns of its child
		for (auto &op : reader.operators) {
			if (op.get().type != LogicalOperatorType::LOGICAL_PROJECTION) {
				continue;
			}
			auto &projection = op.get().Cast<LogicalProjection>();
			if (binding.table_index != projection.table_index ||
			    binding.column_index.GetIndex() >= projection.expressions.size()) {
				return optional_idx();
			}
			auto output = AsColumnRef(*projection.expressions[binding.column_index.GetIndex()]);
			if (!output) {
				return optional_idx();
			}
			binding = output->Binding();
		}
		if (binding.table_index != reader.ref->table_index) {
			return optional_idx();
		}
		return binding.column_index.GetIndex();
	}

	//! Makes `columns` of the operator below the reader reach its top, and returns their bindings there
	static vector<ColumnBinding> Forward(Reader &reader, vector<ColumnBinding> columns,
	                                     const vector<LogicalType> &types) {
		for (auto it = reader.operators.rbegin(); it != reader.operators.rend(); ++it) {
			auto &op = it->get();
			if (op.type == LogicalOperatorType::LOGICAL_FILTER) {
				auto &projection_map = op.Cast<LogicalFilter>().projection_map;
				if (projection_map.empty()) {
					continue;
				}
				const auto child_bindings = op.children[0]->GetColumnBindings();
				for (auto &column : columns) {
					auto entry = std::find(child_bindings.begin(), child_bindings.end(), column);
					D_ASSERT(entry != child_bindings.end());
					ProjectionIndex index(NumericCast<idx_t>(entry - child_bindings.begin()));
					if (std::find(projection_map.begin(), projection_map.end(), index) == projection_map.end()) {
						projection_map.push_back(index);
					}
				}
				continue;
			}
			auto &projection = op.Cast<LogicalProjection>();
			for (idx_t i = 0; i < columns.size(); i++) {
				idx_t index = 0;
				for (; index < projection.expressions.size(); index++) {
					auto output = AsColumnRef(*projection.expressions[index]);
					if (output && output->Binding() == columns[i]) {
						break;
					}
				}
				if (index == projection.expressions.size()) {
					projection.expressions.push_back(make_uniq<BoundColumnRefExpression>(types[i], columns[i]));
				}
				columns[i] = ColumnBinding(projection.table_index, ProjectionIndex(index));
			}
		}
		return columns;
	}

	void MergeReaders(unique_ptr<LogicalOperator> &plan, unique_ptr<LogicalOperator> &op) {
		for (auto &child : op->children) {
			MergeReaders(plan, child);
		}
		if (op->type != LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
			return;
		}
		auto &join = op->Cast<LogicalComparisonJoin>();
		if (join.join_type != JoinType::INNER || !join.expressions.empty()) {
			return;
		}
		Reader left;
		Reader right;
		if (!ReadShared(*op->children[0], left) || !ReadShared(*op->children[1], right) ||
		    left.ref->cte_index != right.ref->cte_index) {
			return;
		}
		const auto cte_index = left.ref->cte_index;
		auto &definition = *shared_subplans.at(cte_index).get().children[0];
		// Every condition compares a column of the shared subplan with itself
		const auto definition_bindings = definition.GetColumnBindings();
		vector<ColumnBinding> compared;
		// The columns of the reference that a condition written with = requires to be non-NULL
		vector<idx_t> not_null_columns;
		for (auto &condition : join.conditions) {
			if (!condition.IsComparison()) {
				return;
			}
			const auto comparison = condition.GetComparisonType();
			if (comparison != ExpressionType::COMPARE_EQUAL &&
			    comparison != ExpressionType::COMPARE_NOT_DISTINCT_FROM) {
				return;
			}
			auto left_column = ReferenceColumn(condition.GetLHS(), left);
			auto right_column = ReferenceColumn(condition.GetRHS(), right);
			if (!left_column.IsValid() || !right_column.IsValid() ||
			    left_column.GetIndex() != right_column.GetIndex()) {
				return;
			}
			const auto column = left_column.GetIndex();
			if (column >= definition_bindings.size() || !EqualityIsIdentity(left.ref->chunk_types[column])) {
				return;
			}
			compared.push_back(definition_bindings[column]);
			if (comparison != ExpressionType::COMPARE_EQUAL) {
				continue;
			}
			if (left.ref->chunk_types[column].id() == LogicalTypeId::UNION) {
				// An active NULL member fails equality but passes IS NOT NULL on the union.
				return;
			}
			if (std::find(not_null_columns.begin(), not_null_columns.end(), column) == not_null_columns.end()) {
				not_null_columns.push_back(column);
			}
		}
		// ... and the shared subplan is an aggregate that returns one row per value of the compared columns
		if (!LogicalAggregate::KeysAreUnique(definition, std::move(compared))) {
			return;
		}
		const auto old_bindings = op->GetColumnBindings();
		if (old_bindings.empty()) {
			return;
		}

		// A row of the aggregate only meets itself, so the right reader reads the left reader in place of the reference
		auto &left_ref = *left.ref;
		const auto right_index = right.ref->table_index;
		const auto left_bindings = op->children[0]->GetColumnBindings();
		auto right_bindings = op->children[1]->GetColumnBindings();
		auto left_top = std::move(op->children[0]);
		auto right_top = std::move(op->children[1]);
		if (!not_null_columns.empty()) {
			auto filter = make_uniq<LogicalFilter>();
			for (auto &column : not_null_columns) {
				filter->expressions.push_back(make_uniq<BoundOperatorExpression>(
				    ExpressionType::OPERATOR_IS_NOT_NULL, LogicalType::BOOLEAN,
				    make_uniq<BoundColumnRefExpression>(left_ref.chunk_types[column],
				                                        ColumnBinding(left_ref.table_index, ProjectionIndex(column)))));
			}
			auto &slot = left.RefSlot(left_top);
			filter->children.push_back(std::move(slot));
			slot = std::move(filter);
		}
		// The left reader forwards the columns of the reference, which a projection lays out as the reference did
		const auto forwarded = Forward(left, left_ref.GetColumnBindings(), left_ref.chunk_types);
		left_top->ResolveOperatorTypes();
		vector<LogicalType> left_types(left_top->types.begin(),
		                               left_top->types.begin() + NumericCast<int64_t>(left_bindings.size()));
		vector<unique_ptr<Expression>> bridge_columns;
		for (idx_t i = 0; i < forwarded.size(); i++) {
			bridge_columns.push_back(make_uniq<BoundColumnRefExpression>(left_ref.chunk_types[i], forwarded[i]));
		}
		for (idx_t i = 0; i < left_bindings.size(); i++) {
			bridge_columns.push_back(make_uniq<BoundColumnRefExpression>(left_types[i], left_bindings[i]));
		}
		auto bridge = make_uniq<LogicalProjection>(optimizer.binder.GenerateTableIndex(), std::move(bridge_columns));
		const auto bridge_index = bridge->table_index;
		bridge->children.push_back(std::move(left_top));
		right.RefSlot(right_top) = std::move(bridge);
		auto to_bridge = [&](const ColumnBinding &binding) {
			return binding.table_index == right_index ? ColumnBinding(bridge_index, binding.column_index) : binding;
		};
		for (auto &reader_op : right.operators) {
			for (auto &expression : reader_op.get().expressions) {
				expression = ExpressionIterator::PreorderReplace<BoundColumnRefExpression>(
				    std::move(expression), [&](const BoundColumnRefExpression &ref) -> unique_ptr<Expression> {
					    if (ref.Binding().table_index != right_index) {
						    return nullptr;
					    }
					    return ref.WithBinding(to_bridge(ref.Binding()));
				    });
			}
		}
		for (auto &binding : right_bindings) {
			binding = to_bridge(binding);
		}
		// The right reader forwards the columns of the left side
		vector<ColumnBinding> left_at_bridge;
		for (idx_t i = 0; i < left_bindings.size(); i++) {
			left_at_bridge.emplace_back(bridge_index, ProjectionIndex(forwarded.size() + i));
		}
		const auto left_at_top = Forward(right, std::move(left_at_bridge), left_types);
		right_top->ResolveOperatorTypes();

		// The columns of the join, in the order the join returned them
		vector<unique_ptr<Expression>> columns;
		const auto left_count =
		    join.left_projection_map.empty() ? left_bindings.size() : join.left_projection_map.size();
		for (idx_t i = 0; i < left_count; i++) {
			const auto index = join.left_projection_map.empty() ? i : join.left_projection_map[i].GetIndex();
			columns.push_back(make_uniq<BoundColumnRefExpression>(left_types[index], left_at_top[index]));
		}
		const auto right_count =
		    join.right_projection_map.empty() ? right_bindings.size() : join.right_projection_map.size();
		for (idx_t i = 0; i < right_count; i++) {
			const auto index = join.right_projection_map.empty() ? i : join.right_projection_map[i].GetIndex();
			columns.push_back(make_uniq<BoundColumnRefExpression>(right_top->types[index], right_bindings[index]));
		}
		D_ASSERT(old_bindings.size() == columns.size());
		auto projection = make_uniq<LogicalProjection>(optimizer.binder.GenerateTableIndex(), std::move(columns));
		projection->children.push_back(std::move(right_top));
		if (op->has_estimated_cardinality) {
			projection->SetEstimatedCardinality(op->estimated_cardinality);
		}
		projection->ResolveOperatorTypes();

		ColumnBindingReplacer replacer;
		for (idx_t i = 0; i < old_bindings.size(); i++) {
			replacer.replacement_bindings.emplace_back(old_bindings[i],
			                                           ColumnBinding(projection->table_index, ProjectionIndex(i)));
		}
		op = std::move(projection);
		// Only the operators above the join read its columns
		replacer.stop_operator = op.get();
		replacer.VisitOperator(*plan);
		if (std::find(merged.begin(), merged.end(), cte_index) == merged.end()) {
			merged.push_back(cte_index);
		}
	}

	static idx_t CountReferences(const LogicalOperator &op, TableIndex cte_index) {
		idx_t count =
		    op.type == LogicalOperatorType::LOGICAL_CTE_REF && op.Cast<LogicalCTERef>().cte_index == cte_index;
		for (auto &child : op.children) {
			count += CountReferences(*child, cte_index);
		}
		return count;
	}

	static optional_ptr<unique_ptr<LogicalOperator>> Find(unique_ptr<LogicalOperator> &op, LogicalOperatorType type,
	                                                      TableIndex cte_index) {
		if (op->type == type) {
			const auto index = type == LogicalOperatorType::LOGICAL_CTE_REF
			                       ? op->Cast<LogicalCTERef>().cte_index
			                       : op->Cast<LogicalMaterializedCTE>().table_index;
			if (index == cte_index) {
				return op;
			}
		}
		for (auto &child : op->children) {
			auto result = Find(child, type, cte_index);
			if (result) {
				return result;
			}
		}
		return nullptr;
	}

	//! Puts the definition of a shared aggregate with one reader in the place of that reader
	static void Inline(unique_ptr<LogicalOperator> &plan, TableIndex cte_index) {
		auto cte = Find(plan, LogicalOperatorType::LOGICAL_MATERIALIZED_CTE, cte_index);
		D_ASSERT(cte);
		auto ref_slot = Find(cte->get()->children[1], LogicalOperatorType::LOGICAL_CTE_REF, cte_index);
		D_ASSERT(ref_slot);
		auto definition = std::move(cte->get()->children[0]);
		const auto old_bindings = ref_slot->get()->GetColumnBindings();
		const auto new_bindings = definition->GetColumnBindings();
		D_ASSERT(old_bindings.size() == new_bindings.size());
		ColumnBindingReplacer replacer;
		for (idx_t i = 0; i < old_bindings.size(); i++) {
			replacer.replacement_bindings.emplace_back(old_bindings[i], new_bindings[i]);
		}
		*ref_slot = std::move(definition);
		auto query = std::move(cte->get()->children[1]);
		*cte = std::move(query);
		replacer.VisitOperator(*plan);
	}

private:
	Optimizer &optimizer;
	const TableIndex first_generated_cte;
	//! The CTEs the finder generated
	unordered_map<TableIndex, reference<LogicalMaterializedCTE>> shared_subplans;
	//! The shared aggregates that lost a reader
	vector<TableIndex> merged;
};

//===--------------------------------------------------------------------===//
// CommonSubplanOptimizer
//===--------------------------------------------------------------------===//
CommonSubplanOptimizer::CommonSubplanOptimizer(Optimizer &optimizer_p) : optimizer(optimizer_p) {
}

unique_ptr<LogicalOperator> CommonSubplanOptimizer::Optimize(unique_ptr<LogicalOperator> op) {
	CommonJoinFilters join_filters(optimizer.context);
	join_filters.Normalize(op);
	// Bottom-up identification of identical subplans
	auto finder = make_uniq<CommonSubplanFinder>(optimizer.context);
	finder->FindCommonSubplans(op);
	// Join filters do not reach the scan of a shared aggregate, so probed aggregates are matched only as a whole
	auto probed_aggregates = finder->FindProbedAggregates(optimizer, op);
	if (!probed_aggregates.empty()) {
		finder = make_uniq<CommonSubplanFinder>(optimizer.context, std::move(probed_aggregates));
		finder->FindCommonSubplans(op);
	}
	finder->ConvertSubplansToCTEs(optimizer, op);
	// Readers of one shared aggregate that are joined on its groups read it once
	SharedAggregateJoins shared_aggregate_joins(optimizer, finder->FirstGeneratedCTE());
	shared_aggregate_joins.Optimize(op);
	return op;
}

} // namespace duckdb
