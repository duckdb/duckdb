#include "duckdb/optimizer/duplicate_eliminated_domain/domain_recovery.hpp"

#include "duckdb/optimizer/duplicate_eliminated_domain/domain_aggregate.hpp"
#include "duckdb/optimizer/duplicate_eliminated_domain/domain_expression.hpp"
#include "duckdb/optimizer/duplicate_eliminated_domain_optimizer.hpp"
#include "duckdb/optimizer/expression_heuristics.hpp"
#include "duckdb/optimizer/optimizer.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_comparison_expression.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/planner/operator/logical_cteref.hpp"
#include "duckdb/planner/operator/logical_materialized_cte.hpp"

namespace duckdb {

DomainRecovery::DomainRecovery(DomainAnalysis &analysis_p, LogicalComparisonJoin &outer_p,
                               LogicalComparisonJoin &domain_join_p, vector<reference<LogicalOperator>> chain_p)
    : analysis(analysis_p), outer(outer_p), domain_join(domain_join_p), chain(std::move(chain_p)) {
}

static bool IsSingleRow(LogicalOperator &op) {
	reference<LogicalOperator> current = op;
	while (current.get().type == LogicalOperatorType::LOGICAL_PROJECTION) {
		current = *current.get().children[0];
	}
	if (current.get().type != LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
		return false;
	}
	auto &aggregate = current.get().Cast<LogicalAggregate>();
	return aggregate.groups.empty() && aggregate.grouping_sets.size() <= 1;
}

static bool PreservesDomainLayout(LogicalOperator &input, const vector<ProjectionIndex> &map,
                                  const DomainAnalysis &analysis) {
	if (map.empty()) {
		return true;
	}
	if (map.size() != input.types.size()) {
		return false;
	}
	auto &bindings = analysis.Bindings(input);
	for (idx_t index = 0; index < bindings.size(); index++) {
		if (bindings[map[index]] != bindings[index]) {
			return false;
		}
	}
	return true;
}

//! Follow operators that compute exactly one row per row of the domain LEFT join.
static optional_ptr<LogicalComparisonJoin> MatchRecoveryChain(LogicalComparisonJoin &outer,
                                                              vector<reference<LogicalOperator>> &chain,
                                                              const DomainAnalysis &analysis) {
	if ((outer.join_type != JoinType::SINGLE && outer.join_type != JoinType::LEFT &&
	     outer.join_type != JoinType::INNER) ||
	    !outer.expressions.empty() || !outer.duplicate_eliminated_columns.empty() || outer.filter_pushdown ||
	    outer.children[1]->type != LogicalOperatorType::LOGICAL_PROJECTION ||
	    !PreservesDomainLayout(*outer.children[0], outer.left_projection_map, analysis)) {
		return nullptr;
	}
	optional_ptr<LogicalOperator> node = *outer.children[1];
	while (true) {
		if (node->type == LogicalOperatorType::LOGICAL_PROJECTION) {
			for (auto &expression : node->expressions) {
				if (!DomainExpression::IsSafe(*expression, DomainExpressionScope::NAMED_COLUMNS_ONLY)) {
					return nullptr;
				}
			}
		} else if (node->type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
			auto &join = node->Cast<LogicalComparisonJoin>();
			if (join.join_type != JoinType::LEFT || !join.expressions.empty() ||
			    !join.duplicate_eliminated_columns.empty() || join.filter_pushdown ||
			    !PreservesDomainLayout(*join.children[0], join.left_projection_map, analysis) ||
			    !PreservesDomainLayout(*join.children[1], join.right_projection_map, analysis)) {
				return nullptr;
			}
			if (!join.conditions.empty()) {
				return join;
			}
			if (!IsSingleRow(*join.children[1])) {
				return nullptr;
			}
		} else {
			return nullptr;
		}
		chain.push_back(*node);
		node = *node->children[0];
	}
}

static optional_ptr<const BoundColumnRefExpression> ForwardedColumn(LogicalOperator &projection, ColumnBinding binding,
                                                                    const DomainAnalysis &analysis) {
	auto index = analysis.BindingIndex(projection, binding);
	return index.IsValid() ? DomainExpression::DirectColumn(*projection.expressions[index.GetIndex()]) : nullptr;
}

//! All RHS join keys must pass directly through projections and filters to a full grouping set.
static bool MatchesGroupedRHS(LogicalOperator &rhs, vector<ColumnBinding> keys, DomainAnalysis &analysis) {
	optional_ptr<LogicalOperator> node = rhs;
	while (node->type == LogicalOperatorType::LOGICAL_FILTER || node->type == LogicalOperatorType::LOGICAL_PROJECTION) {
		if (node->type == LogicalOperatorType::LOGICAL_PROJECTION) {
			for (auto &key : keys) {
				auto column = ForwardedColumn(*node, key, analysis);
				if (!column) {
					return false;
				}
				key = column->Binding();
			}
		}
		node = *node->children[0];
	}
	if (node->type != LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
		return false;
	}
	auto &aggregate = node->Cast<LogicalAggregate>();
	if (aggregate.groups.empty()) {
		return aggregate.grouping_functions.empty() &&
		       (aggregate.grouping_sets.empty() ||
		        (aggregate.grouping_sets.size() == 1 && aggregate.grouping_sets[0].empty()));
	}
	return DomainAggregate::HasSimpleGrouping(aggregate) &&
	       analysis.IsDistinctOn(aggregate, {keys.begin(), keys.end()});
}

//! Identify the CTE column forwarded by an unfiltered reader of the source.
static optional<ColumnBinding> TraceSourceColumn(LogicalOperator &op, ColumnBinding binding,
                                                 const DomainAnalysis &analysis) {
	auto &input = analysis.Get(op);
	auto reader = input.row_source;
	auto origin = analysis.ResolveBinding(binding);
	if (!input.HasAllSourceRows() || !reader || reader->is_recurring || reader->correlated_columns ||
	    origin.table_index != reader->table_index) {
		return {};
	}
	return ColumnBinding(reader->cte_index, origin.column_index);
}

//! Every domain output compares one distinct group of the same materialized CTE, exactly once.
static optional<vector<ColumnBinding>> MatchDomainKeys(LogicalComparisonJoin &join, idx_t key_count,
                                                       DomainAnalysis &analysis) {
	auto &domain = *join.children[0];
	auto &input = analysis.Get(domain);
	auto &bindings = analysis.Bindings(domain);
	if (key_count == 0 || bindings.size() != key_count || join.conditions.size() != key_count ||
	    !input.HasAllSourceRows() || !input.domain) {
		return {};
	}
	auto &distinct = input.domain->aggregate.get();
	if (distinct.groups.size() != key_count) {
		return {};
	}
	vector<ColumnBinding> sources(key_count), rhs_keys;
	vector<bool> matched(key_count, false);
	for (auto &condition : join.conditions) {
		if (!condition.IsComparison() || (condition.GetComparisonType() != ExpressionType::COMPARE_EQUAL &&
		                                  condition.GetComparisonType() != ExpressionType::COMPARE_NOT_DISTINCT_FROM)) {
			return {};
		}
		auto rhs = DomainExpression::DirectColumn(condition.GetRHS());
		auto index = analysis.ReferenceIndex(condition.GetLHS(), domain);
		if (!index.IsValid() || !rhs) {
			return {};
		}
		auto group = analysis.ResolveBinding(bindings[index.GetIndex()]);
		if (group.table_index != distinct.group_index || group.column_index.GetIndex() >= key_count ||
		    matched[group.column_index.GetIndex()]) {
			return {};
		}
		matched[group.column_index.GetIndex()] = true;
		auto column = DomainExpression::DirectColumn(*distinct.groups[group.column_index]);
		auto origin = column ? TraceSourceColumn(*distinct.children[0], column->Binding(), analysis) : nullopt;
		if (!origin) {
			return {};
		}
		sources[index.GetIndex()] = *origin;
		rhs_keys.push_back(rhs->Binding());
	}
	if (!MatchesGroupedRHS(*join.children[1], std::move(rhs_keys), analysis)) {
		return {};
	}
	return sources;
}

struct RecoveryOuterKey {
public:
	//! Trace the RHS binding down to the domain while retaining the corresponding outer column.
	ColumnBinding binding;
	ColumnBinding source;
	idx_t demand_index;
	bool sensitive;
};

struct ProjectionKeyUses {
public:
	explicit ProjectionKeyUses(LogicalOperator &projection) {
		vector<reference<const Expression>> pending;
		for (auto &expression : projection.expressions) {
			pending.push_back(*expression);
		}
		while (!pending.empty()) {
			auto &child = pending.back().get();
			pending.pop_back();
			switch (child.GetExpressionClass()) {
			case ExpressionClass::BOUND_COLUMN_REF: {
				auto &column = child.Cast<BoundColumnRefExpression>();
				opaque |= column.Depth() != 0;
				observations[column.Binding()]++;
				break;
			}
			case ExpressionClass::BOUND_LAMBDA:
			case ExpressionClass::BOUND_LAMBDA_REF:
			case ExpressionClass::BOUND_SUBQUERY:
			case ExpressionClass::BOUND_REF:
				opaque = true;
				break;
			default:
				break;
			}
			ExpressionIterator::EnumerateChildren(child,
			                                      [&](const Expression &expression) { pending.push_back(expression); });
		}
	}

public:
	//! A sensitive key can only occur in its own direct passthrough expression.
	column_binding_map_t<idx_t> observations;
	bool opaque = false;
};

static bool TraceProjectedKeys(const vector<reference<LogicalOperator>> &chain, vector<RecoveryOuterKey> &keys,
                               const DomainAnalysis &analysis) {
	const auto has_sensitive =
	    std::any_of(keys.begin(), keys.end(), [](const RecoveryOuterKey &key) { return key.sensitive; });
	for (auto &entry : chain) {
		auto &node = entry.get();
		if (node.type != LogicalOperatorType::LOGICAL_PROJECTION) {
			continue;
		}
		optional<ProjectionKeyUses> uses;
		if (has_sensitive) {
			uses.emplace(node);
			if (uses->opaque) {
				return false;
			}
		}
		for (auto &key : keys) {
			auto column = ForwardedColumn(node, key.binding, analysis);
			if (!column || (key.sensitive && (!uses || uses->observations.at(column->Binding()) != 1))) {
				return false;
			}
			key.binding = column->Binding();
		}
	}
	return true;
}

bool DomainRecovery::MatchOuterKeys(const vector<ColumnBinding> &source_keys) {
	auto &demand = *outer.children[0];
	vector<RecoveryOuterKey> keys;
	for (auto &condition : outer.conditions) {
		if (!condition.IsComparison() || condition.GetComparisonType() != ExpressionType::COMPARE_NOT_DISTINCT_FROM) {
			return false;
		}
		auto index = analysis.ReferenceIndex(condition.GetLHS(), demand);
		auto rhs = DomainExpression::DirectColumn(condition.GetRHS());
		if (!index.IsValid() || !rhs) {
			return false;
		}
		auto origin = TraceSourceColumn(demand, analysis.Bindings(demand)[index.GetIndex()], analysis);
		auto &type = condition.GetLHS().GetReturnType();
		auto sensitive = !BoundComparisonExpression::EqualityPreservesValueRepresentation(type);
		if (!origin || (sensitive && (!type.IsFloating() || analysis.BindingIndex(outer, rhs->Binding()).IsValid()))) {
			return false;
		}
		keys.push_back({rhs->Binding(), *origin, index.GetIndex(), sensitive});
	}
	if (!TraceProjectedKeys(chain, keys, analysis)) {
		return false;
	}
	vector<bool> matched(keys.size(), false);
	demand_indices.resize(keys.size());
	for (auto &key : keys) {
		auto index = analysis.BindingIndex(*domain_join.children[0], key.binding);
		if (!index.IsValid() || matched[index.GetIndex()] || key.source != source_keys[index.GetIndex()]) {
			return false;
		}
		matched[index.GetIndex()] = true;
		demand_indices[index.GetIndex()] = key.demand_index;
	}
	return true;
}

void DomainRecovery::MatchAggregateRestriction() {
	auto &input = *domain_join.children[1];
	vector<idx_t> aggregate_keys;
	for (auto &condition : domain_join.conditions) {
		auto index = analysis.ReferenceIndex(condition.GetRHS(), input);
		if (!index.IsValid()) {
			return;
		}
		aggregate_keys.push_back(index.GetIndex());
	}
	auto match = DomainAggregate::Match(input, std::move(aggregate_keys), analysis);
	if (!match) {
		return;
	}
	vector<idx_t> demand_keys(demand_indices.size());
	vector<ExpressionType> comparisons(demand_indices.size());
	for (idx_t index = 0; index < domain_join.conditions.size(); index++) {
		auto group = match->group_indices[index];
		auto &condition = domain_join.conditions[index];
		auto domain_key = analysis.ReferenceIndex(condition.GetLHS(), *domain_join.children[0]);
		demand_keys[group] = demand_indices[domain_key.GetIndex()];
		comparisons[group] = condition.GetComparisonType();
	}
	DomainRestriction candidate(analysis, match->aggregate, comparisons);
	auto join = candidate.GetJoin();
	if (join && analysis.ReadsEarlierSources(*join->children[0], source) &&
	    candidate.ContainsDemand(*outer.children[0], demand_keys)) {
		restriction.emplace(AggregateRestriction {match->aggregate, std::move(candidate)});
	}
}

optional<DomainRecovery> DomainRecovery::Match(DomainAnalysis &analysis, LogicalComparisonJoin &outer) {
	vector<reference<LogicalOperator>> chain;
	auto domain_join = MatchRecoveryChain(outer, chain, analysis);
	if (!domain_join) {
		return {};
	}
	auto sources = MatchDomainKeys(*domain_join, outer.conditions.size(), analysis);
	if (!sources) {
		return {};
	}
	DomainRecovery result(analysis, outer, *domain_join, std::move(chain));
	result.source = sources->front().table_index;
	if (!result.MatchOuterKeys(*sources)) {
		return {};
	}
	result.MatchAggregateRestriction();
	return result;
}

//! Only a single direct reader is needed by the matched domain shapes.
static idx_t CountDomainReference(LogicalOperator &op, TableIndex source, const DomainAnalysis &analysis) {
	auto reference = analysis.Get(op).single_reference;
	return reference && reference->cte_index == source ? 1 : 0;
}

//! Credit an inline domain, or a shared producer whose last readers disappear with the rewrite.
static ReleasedDomainWork FindReleasedDomainWork(LogicalOperator &demand, LogicalOperator &domain,
                                                 optional_ptr<LogicalOperator> restriction_keys, TableIndex source,
                                                 const DomainAnalysis &analysis) {
	ReleasedDomainWork released;
	reference<LogicalOperator> production = domain;
	while (production.get().type == LogicalOperatorType::LOGICAL_PROJECTION) {
		production = *production.get().children[0];
	}
	auto released_source_references =
	    CountDomainReference(domain, source, analysis) +
	    (restriction_keys ? CountDomainReference(*restriction_keys, source, analysis) : 0);
	bool production_stops = true;
	if (production.get().type == LogicalOperatorType::LOGICAL_CTE_REF) {
		auto index = production.get().Cast<LogicalCTERef>().cte_index;
		auto owner = analysis.FindMaterializedOwner(index);
		production_stops = owner && index != source &&
		                   analysis.ReferenceCount(index) ==
		                       CountDomainReference(domain, index, analysis) +
		                           (restriction_keys ? CountDomainReference(*restriction_keys, index, analysis) : 0);
		if (production_stops) {
			production = *owner->children[0];
			released_source_references += CountDomainReference(production, source, analysis);
		}
	}
	if (production_stops) {
		released.production = production.get();
	}
	auto owner = analysis.FindMaterializedOwner(source);
	if (owner && owner->materialize != CTEMaterialize::CTE_MATERIALIZE_ALWAYS &&
	    CountDomainReference(demand, source, analysis) == 1 &&
	    analysis.ReferenceCount(source) == 1 + released_source_references) {
		released.source = *owner->children[0];
	}
	return released;
}

optional<double> DomainRecovery::RecoverySavings(const ReleasedDomainWork &released) const {
	double expression_work = 0;
	idx_t single_row_joins = 0;
	for (auto &entry : chain) {
		auto &node = entry.get();
		if (node.type == LogicalOperatorType::LOGICAL_PROJECTION) {
			for (auto &expression : node.expressions) {
				if (!DomainExpression::IsWorkReference(*expression)) {
					expression_work += static_cast<double>(ExpressionHeuristics::Cost(*expression));
				}
			}
		} else {
			single_row_joins++;
		}
	}
	if (expression_work == 0 && single_row_joins == 0) {
		return 0.0;
	}
	auto outer_stats = analysis.Stats(*outer.children[0]);
	auto domain_stats = analysis.Stats(*domain_join.children[0]);
	if (!outer_stats || !domain_stats) {
		return {};
	}
	return DomainCostModel::RecoverySavings(outer_stats->cardinality.GetDouble(), *domain_stats, expression_work,
	                                        single_row_joins,
	                                        DomainCostModel::EstimateReleasedWork(analysis, released));
}

DomainChoice DomainRecovery::Choose() const {
	auto &demand = *outer.children[0];
	auto &domain = *domain_join.children[0];
	auto collapse_released = FindReleasedDomainWork(demand, domain, nullptr, source, analysis);
	auto recovery_savings = RecoverySavings(collapse_released);
	DomainChoice choice;
	if (recovery_savings) {
		choice.Consider({RestrictionAction::KEEP, RecoveryAction::REMOVE, *recovery_savings});
	}
	if (!restriction) {
		return choice;
	}
	auto &existing = restriction->input;
	DomainCostModel costs(analysis, restriction->aggregate);
	choice.Consider(costs.ChooseRestriction(existing));
	if (recovery_savings) {
		auto released = FindReleasedDomainWork(demand, domain, *existing.GetJoin()->children[1], source, analysis);
		// Credit only the work released in addition to collapsing recovery alone.
		if (collapse_released.production) {
			released.production = nullptr;
		}
		if (collapse_released.source) {
			released.source = nullptr;
		}
		costs.SetReleasedWork(released);
		auto combined = costs.ChooseRestriction(existing);
		if (combined.restriction == RestrictionAction::REMOVE) {
			combined.recovery = RecoveryAction::REMOVE;
			combined.savings += *recovery_savings;
			choice.Consider(combined);
		}
	}
	return choice;
}

unique_ptr<LogicalOperator> DomainRecovery::SpliceJoin(unique_ptr<LogicalOperator> &op,
                                                       const BindingReplacementGraph &keys) {
	auto top = std::move(outer.children[1]);
	auto &slot = chain.back().get().children[0];
	D_ASSERT(slot.get() == &domain_join);
	outer.left_projection_map.clear();
	outer.right_projection_map.clear();
	outer.children[1] = std::move(domain_join.children[1]);
	analysis.RemoveSubtree(domain_join);
	outer.conditions = std::move(domain_join.conditions);
	ColumnBindingRewrite::ApplyToOperatorBindings(outer, keys);
	outer.join_type = JoinType::LEFT;
	outer.ResolveOperatorTypesFromChildren();
	slot = std::move(op);
	return top;
}

void DomainRecovery::PassOuterColumns(vector<ColumnBinding> bindings, const BindingReplacementGraph &keys) {
	auto &types = outer.children[0]->types;
	for (auto entry = chain.rbegin(); entry != chain.rend(); ++entry) {
		auto &node = entry->get();
		analysis.Invalidate(node);
		if (node.type == LogicalOperatorType::LOGICAL_PROJECTION) {
			ColumnBindingRewrite::ApplyToOperatorBindings(node, keys);
			auto index = node.Cast<LogicalProjection>().table_index;
			for (idx_t column = 0; column < bindings.size(); column++) {
				auto passed = ColumnBinding::PushExpression(
				    node.expressions, make_uniq<BoundColumnRefExpression>(types[column], bindings[column]));
				bindings[column] = ColumnBinding(index, passed);
			}
		} else {
			auto &join = node.Cast<LogicalComparisonJoin>();
			join.left_projection_map.clear();
			join.right_projection_map.clear();
		}
		node.ResolveOperatorTypesFromChildren();
	}
}

//! The lifted projection emits its original RHS columns followed by the appended outer columns.
static unique_ptr<LogicalOperator> RestoreRecoveryLayout(Optimizer &optimizer, unique_ptr<LogicalOperator> top,
                                                         idx_t rhs_count, const vector<ProjectionIndex> &rhs_map) {
	auto table = top->Cast<LogicalProjection>().table_index;
	vector<unique_ptr<Expression>> expressions;
	auto append = [&](ProjectionIndex index) {
		expressions.push_back(make_uniq<BoundColumnRefExpression>(top->types[index], ColumnBinding(table, index)));
	};
	for (idx_t column = rhs_count; column < top->types.size(); column++) {
		append(ProjectionIndex(column));
	}
	if (rhs_map.empty()) {
		for (auto index : ProjectionIndex::GetIndexes(rhs_count)) {
			append(index);
		}
	} else {
		for (auto index : rhs_map) {
			append(index);
		}
	}
	auto projection = make_uniq<LogicalProjection>(optimizer.binder.GenerateTableIndex(), std::move(expressions));
	projection->children.push_back(std::move(top));
	projection->ResolveOperatorTypesFromChildren();
	return std::move(projection);
}

void DomainRecovery::Apply(Optimizer &optimizer, unique_ptr<LogicalOperator> &op, const DomainChoice &choice,
                           BindingReplacementGraph &replacements) {
	D_ASSERT(choice.restriction == RestrictionAction::KEEP || choice.restriction == RestrictionAction::REMOVE);
	if (restriction && choice.restriction == RestrictionAction::REMOVE) {
		analysis.InvalidateProjectionPath(*domain_join.children[1], restriction->aggregate);
		restriction->input.Remove();
	}
	if (choice.recovery == RecoveryAction::KEEP) {
		analysis.Invalidate(domain_join);
		for (auto &node : chain) {
			analysis.Invalidate(node.get());
		}
		return;
	}
	auto old_bindings = analysis.Bindings(outer);
	auto outer_bindings = analysis.Bindings(*outer.children[0]);
	auto &domain_bindings = analysis.Bindings(*domain_join.children[0]);
	BindingReplacementGraph keys;
	for (idx_t index = 0; index < demand_indices.size(); index++) {
		keys.Add(domain_bindings[index], outer_bindings[demand_indices[index]]);
	}
	auto rhs_map = std::move(outer.right_projection_map);
	auto rhs_count = chain.front().get().expressions.size();
	auto top = SpliceJoin(op, keys);
	PassOuterColumns(std::move(outer_bindings), keys);
	op = RestoreRecoveryLayout(optimizer, std::move(top), rhs_count, rhs_map);
	ColumnBindingRewrite::ReplaceOutputBindings(op, old_bindings, replacements);
}

bool DuplicateEliminatedDomainOptimizer::TryPullUpOuterDomainJoin(unique_ptr<LogicalOperator> &op,
                                                                  BindingReplacementGraph &replacements) {
	auto recovery = DomainRecovery::Match(analysis, op->Cast<LogicalComparisonJoin>());
	if (!recovery) {
		return false;
	}
	auto choice = recovery->Choose();
	if (choice.IsKeep()) {
		return false;
	}
	recovery->Apply(optimizer, op, choice, replacements);
	return true;
}

} // namespace duckdb
