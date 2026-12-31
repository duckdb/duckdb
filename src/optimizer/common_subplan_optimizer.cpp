#include "duckdb/optimizer/common_subplan_optimizer.hpp"
#include "duckdb/function/aggregate_state_layout.hpp"

#include "duckdb/common/arena_containers/arena_vector.hpp"
#include "duckdb/common/limits.hpp"
#include "duckdb/common/unordered_set.hpp"
#include "duckdb/optimizer/column_binding_replacer.hpp"
#include "duckdb/optimizer/cte_inlining.hpp"
#include "duckdb/optimizer/optimizer.hpp"
#include "duckdb/optimizer/plan_signature.hpp"
#include "duckdb/planner/column_binding_map.hpp"
#include "duckdb/planner/expression/bound_aggregate_expression.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_conjunction_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/expression/expression_barrier.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"
#include "duckdb/planner/operator/list.hpp"

#include <algorithm>

namespace duckdb {

//===--------------------------------------------------------------------===//
// Subplan Signature/Info
//===--------------------------------------------------------------------===//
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
	explicit CommonSubplanFinder(ClientContext &context) : state(context) {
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
		// Filtering does not change the tree. Discard its statistics before CTE extraction starts.
		subplan_stats_map_t subplan_stats;
		CollectCommonSubplans(root, subplan_stats);
		FilterSubplans(subplan_stats);
	}

private:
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
		TableIndex first_cte_index;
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
			break;
		case LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY: {
			auto &aggregate = op.Cast<LogicalAggregate>();
			if (!aggregate.groups.empty() || !aggregate.grouping_sets.empty() ||
			    !aggregate.grouping_functions.empty()) {
				return false;
			}
			for (const auto &expression : aggregate.expressions) {
				if (!CanCombineAggregateState(expression->Cast<BoundAggregateExpression>())) {
					return false;
				}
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
		for (const auto &binding : PlanSignature::GetExpandedColumnBindings(*op.children[0])) {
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
			auto signature = PlanSignature::Create(state, *op, std::move(child_signatures), positional_inputs);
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
		auto column_index = table_map.Empty<PlanSignatureConversionType::TO_CANONICAL>()
		                        ? binding.column_index
		                        : table_map.Get<PlanSignatureConversionType::TO_CANONICAL>(binding.column_index);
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
		const auto expanded_bindings = PlanSignature::GetExpandedColumnBindings(op, scans, expression_sources);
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
// CommonSubplanOptimizer
//===--------------------------------------------------------------------===//
CommonSubplanOptimizer::CommonSubplanOptimizer(Optimizer &optimizer_p) : optimizer(optimizer_p) {
}

unique_ptr<LogicalOperator> CommonSubplanOptimizer::Optimize(unique_ptr<LogicalOperator> op) {
	CommonJoinFilters join_filters(optimizer.context);
	join_filters.Normalize(op);
	// Bottom-up identification of identical subplans
	CommonSubplanFinder finder(optimizer.context);
	finder.FindCommonSubplans(op);
	finder.ConvertSubplansToCTEs(optimizer, op);
	return op;
}

} // namespace duckdb
