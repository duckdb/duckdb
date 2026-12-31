#include "duckdb/optimizer/duplicate_eliminated_domain_optimizer.hpp"

#include "duckdb/function/cast/cast_function_set.hpp"
#include "duckdb/optimizer/duplicate_eliminated_domain/domain_cost_model.hpp"
#include "duckdb/optimizer/duplicate_eliminated_domain/domain_expression.hpp"
#include "duckdb/optimizer/expression_heuristics.hpp"
#include "duckdb/planner/expression/bound_cast_expression.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_comparison_expression.hpp"
#include "duckdb/planner/expression/bound_operator_expression.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/planner/operator/logical_aggregate.hpp"
#include "duckdb/planner/operator/logical_comparison_join.hpp"
#include "duckdb/planner/operator/logical_cte.hpp"
#include "duckdb/planner/operator/logical_cteref.hpp"
#include "duckdb/planner/operator/logical_filter.hpp"
#include "duckdb/planner/operator/logical_projection.hpp"

namespace duckdb {

struct ExistenceMatch {
public:
	void AddCondition(JoinCondition condition, idx_t domain_index, idx_t base_index) {
		expression_work += static_cast<double>(ExpressionHeuristics::Cost(condition.GetLHS()));
		key_columns.emplace_back(domain_index, base_index);
		conditions.push_back(std::move(condition));
	}

	double FilterWork() const {
		double work = 0;
		for (auto &filter : filters) {
			work += static_cast<double>(ExpressionHeuristics::Cost(*filter));
		}
		return work;
	}

public:
	//! The restriction, its duplicate-eliminated domain, and the consuming join.
	optional_ptr<LogicalOperator> restriction;
	optional_ptr<LogicalAggregate> domain;
	idx_t base_side = 0;
	JoinType recovery = JoinType::INVALID;

	//! Predicates above the restriction and bindings connecting them to the probe.
	vector<reference<const Expression>> predicates;
	BindingReplacementGraph aliases;
	BindingReplacementGraph probe_keys;

	//! Conditions on the probe and filters retained on the base input.
	vector<JoinCondition> conditions;
	vector<unique_ptr<Expression>> filters;

	//! Matched domain/base positions and the expression work used in costing.
	vector<pair<idx_t, idx_t>> key_columns;
	double expression_work = 0;
};

//! Matches and rewrites one consumer of a duplicate-eliminated existence domain.
class ExistenceDomainUse {
public:
	explicit ExistenceDomainUse(DomainAnalysis &analysis_p) : analysis(analysis_p) {
	}

public:
	bool Apply(unique_ptr<LogicalOperator> &op);

private:
	bool MatchRecovery(LogicalComparisonJoin &join, ExistenceMatch &match);
	bool MatchRestriction(LogicalOperator &input, ExistenceMatch &match);
	bool TransferPredicates(ExistenceMatch &match);
	optional_ptr<const ReplacementBinding> FindProbeKey(const Expression &expression,
	                                                    const ExistenceMatch &match) const;
	bool TransferKeyCondition(const Expression &predicate, const ColumnBindingLayout &base_layout,
	                          const ColumnBindingLayout &domain_layout, ExistenceMatch &match);
	DomainChoice Choose(LogicalComparisonJoin &join, const ExistenceMatch &match);

private:
	//! Published facts shared with the other domain consumers in this plan.
	DomainAnalysis &analysis;
};

bool ExistenceDomainUse::MatchRestriction(LogicalOperator &input, ExistenceMatch &match) {
	optional_ptr<LogicalOperator> current = input;
	while (current->type == LogicalOperatorType::LOGICAL_PROJECTION ||
	       current->type == LogicalOperatorType::LOGICAL_FILTER) {
		if (current->HasProjectionMap()) {
			return false;
		}
		if (current->type == LogicalOperatorType::LOGICAL_PROJECTION) {
			auto table = current->Cast<LogicalProjection>().table_index;
			for (idx_t index = 0; index < current->expressions.size(); index++) {
				auto &expression = *current->expressions[index];
				auto column = DomainExpression::DirectColumn(expression);
				if (column) {
					match.aliases.Add(ColumnBinding(table, ProjectionIndex(index)), column->Binding());
				} else if (expression.GetExpressionClass() != ExpressionClass::BOUND_CONSTANT) {
					return false;
				}
			}
		} else {
			for (auto &expression : current->expressions) {
				match.predicates.push_back(*expression);
			}
		}
		current = *current->children[0];
	}
	if (current->children.size() != 2 || current->HasProjectionMap()) {
		return false;
	}
	if (current->type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
		auto &join = current->Cast<LogicalComparisonJoin>();
		if (join.join_type != JoinType::INNER || !join.expressions.empty() || join.filter_pushdown ||
		    !join.duplicate_eliminated_columns.empty() || join.HasArbitraryConditions()) {
			return false;
		}
	} else if (current->type != LogicalOperatorType::LOGICAL_CROSS_PRODUCT) {
		return false;
	}
	auto &left = analysis.Get(*current->children[0]);
	auto &right = analysis.Get(*current->children[1]);
	if (left.domain) {
		if (right.domain) {
			return false;
		}
		match.base_side = 1;
		match.domain = left.domain->aggregate.get();
	} else if (right.domain) {
		match.base_side = 0;
		match.domain = right.domain->aggregate.get();
	} else {
		return false;
	}
	match.restriction = current;
	auto &base = analysis.Get(*current->children[match.base_side]);
	return base.safe && base.repeatable;
}

bool ExistenceDomainUse::MatchRecovery(LogicalComparisonJoin &join, ExistenceMatch &match) {
	if ((join.join_type != JoinType::MARK && join.join_type != JoinType::SEMI && join.join_type != JoinType::ANTI) ||
	    !join.expressions.empty() || !join.duplicate_eliminated_columns.empty() || !join.right_projection_map.empty() ||
	    join.filter_pushdown || !MatchRestriction(*join.children[1], match)) {
		return false;
	}
	match.recovery = join.join_type;
	if (!join.mark_types.empty() && join.mark_types.size() != join.conditions.size()) {
		return false;
	}
	auto &outer = analysis.Get(*join.children[0]);
	auto &domain_input = analysis.Get(*match.domain->children[0]);
	if (!outer.row_source || outer.row_source->cte_index != domain_input.row_source->cte_index ||
	    join.conditions.size() != match.domain->groups.size()) {
		return false;
	}
	auto owner = analysis.FindOwner(outer.row_source->cte_index);
	if (!owner ||
	    (owner->type != LogicalOperatorType::LOGICAL_MATERIALIZED_CTE &&
	     owner->type != LogicalOperatorType::LOGICAL_RECURSIVE_CTE) ||
	    outer.row_source->correlated_columns || outer.row_source->is_recurring ||
	    domain_input.row_source->correlated_columns || domain_input.row_source->is_recurring) {
		return false;
	}
	vector<bool> seen(match.domain->groups.size(), false);
	for (auto &condition : join.conditions) {
		if (!condition.IsComparison() || condition.GetComparisonType() != ExpressionType::COMPARE_NOT_DISTINCT_FROM) {
			return false;
		}
		auto left = DomainExpression::DirectColumn(condition.GetLHS());
		auto right = DomainExpression::DirectColumn(condition.GetRHS());
		if (!left || !right || !left->GetReturnType().EqualsIncludingCollation(right->GetReturnType())) {
			return false;
		}
		auto key = analysis.ResolveBinding(match.aliases.Resolve(right->Binding()));
		if (key.table_index != match.domain->group_index || key.column_index.GetIndex() >= seen.size()) {
			return false;
		}
		auto index = key.column_index.GetIndex();
		auto &group = *match.domain->groups[index];
		auto source = analysis.ResolveBinding(DomainExpression::DirectColumn(group)->Binding());
		auto demand = analysis.ResolveBinding(left->Binding());
		if (seen[index] || source.table_index != domain_input.row_source->table_index ||
		    demand.table_index != outer.row_source->table_index || source.column_index != demand.column_index ||
		    !group.GetReturnType().EqualsIncludingCollation(left->GetReturnType())) {
			return false;
		}
		seen[index] = true;
		match.probe_keys.Add(key, left->Binding());
	}
	return true;
}

static unique_ptr<Expression> CopyProbeKey(const Expression &expression) {
	if (DomainExpression::DirectColumn(expression)) {
		return expression.Copy();
	}
	if (!BoundCastExpression::IsCast(expression)) {
		return nullptr;
	}
	auto &cast = expression.Cast<BoundFunctionExpression>();
	if (!BoundCastExpression::HasValidBindData(cast) ||
	    !DomainExpression::DirectColumn(BoundCastExpression::Child(cast))) {
		return nullptr;
	}
	auto source_type = BoundCastExpression::SourceType(cast);
	if (!BoundComparisonExpression::EqualityPreservesValueRepresentation(source_type) &&
	    !(source_type.IsFloating() && cast.GetReturnType().IsIntegral())) {
		return nullptr;
	}
	if (DomainExpression::IsSafe(cast) && !source_type.IsFloating()) {
		return cast.Copy();
	}
	if (!source_type.IsFloating() || !cast.GetReturnType().IsIntegral()) {
		return nullptr;
	}
	auto &bound = BoundCastExpression::GetBoundCast(cast);
	CastFunctionSet defaults;
	auto input = GetCastFunctionInput::Default();
	auto expected = defaults.GetCastFunction(BoundCastExpression::SourceType(cast), cast.GetReturnType(), input);
	if (bound.GetCastData() || bound.HasInitLocalState() || !bound.Equals(expected) || cast.IsVolatile()) {
		return nullptr;
	}
	// A cast that can fail stays a CAST, so the rewritten join raises the same error.
	return cast.Copy();
}

static vector<unique_ptr<Expression>> CollectRestrictionPredicates(const ExistenceMatch &match) {
	vector<unique_ptr<Expression>> predicates;
	for (auto &expression : match.predicates) {
		predicates.push_back(expression.get().Copy());
	}
	auto &restriction = *match.restriction;
	if (restriction.type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
		for (auto &condition : restriction.Cast<LogicalComparisonJoin>().conditions) {
			predicates.push_back(BoundComparisonExpression::Create(
			    condition.GetComparisonType(), condition.GetLHS().Copy(), condition.GetRHS().Copy()));
		}
	}
	return predicates;
}

static bool UsesOnlyBaseColumns(const Expression &predicate, const ColumnBindingLayout &base_layout) {
	bool base_only = true;
	ExpressionIterator::VisitExpression<BoundColumnRefExpression>(predicate, [&](const auto &column) {
		base_only &= column.Depth() == 0 && base_layout.positions.count(column.Binding());
	});
	return base_only;
}

optional_ptr<const ReplacementBinding> ExistenceDomainUse::FindProbeKey(const Expression &expression,
                                                                        const ExistenceMatch &match) const {
	auto &key = BoundCastExpression::IsCast(expression)
	                ? BoundCastExpression::Child(expression.Cast<BoundFunctionExpression>())
	                : expression;
	auto column = DomainExpression::DirectColumn(key);
	return column ? match.probe_keys.Find(analysis.ResolveBinding(column->Binding())) : nullptr;
}

static bool PreserveMarkNulls(JoinCondition &condition, ExistenceMatch &match) {
	if (condition.GetComparisonType() == ExpressionType::COMPARE_NOT_DISTINCT_FROM) {
		return true;
	}
	auto &base = condition.GetRHS();
	if (base.GetReturnType().id() == LogicalTypeId::UNION) {
		return false;
	}
	// Ordinary equality discarded NULL base keys before the original null-safe MARK join.
	match.filters.push_back(
	    make_uniq<BoundOperatorExpression>(ExpressionType::OPERATOR_IS_NOT_NULL, LogicalType::BOOLEAN, base.Copy()));
	condition.SetComparisonType(ExpressionType::COMPARE_NOT_DISTINCT_FROM);
	return true;
}

bool ExistenceDomainUse::TransferKeyCondition(const Expression &predicate, const ColumnBindingLayout &base_layout,
                                              const ColumnBindingLayout &domain_layout, ExistenceMatch &match) {
	auto type = predicate.GetExpressionType();
	if (!BoundComparisonExpression::IsComparison(predicate) ||
	    (type != ExpressionType::COMPARE_EQUAL && type != ExpressionType::COMPARE_NOT_DISTINCT_FROM)) {
		return false;
	}
	auto &comparison = predicate.Cast<BoundFunctionExpression>();
	auto &left = BoundComparisonExpression::Left(comparison);
	auto &right = BoundComparisonExpression::Right(comparison);
	auto left_key = FindProbeKey(left, match);
	auto right_key = FindProbeKey(right, match);
	if (bool(left_key) == bool(right_key)) {
		return false;
	}
	auto base_column = DomainExpression::DirectColumn(left_key ? right : left);
	if (!base_column) {
		return false;
	}
	auto domain_binding = (left_key ? left_key : right_key)->old_binding;
	auto domain_index = domain_layout.positions.find(domain_binding);
	auto base_index = base_layout.positions.find(base_column->Binding());
	if (domain_index == domain_layout.positions.end() || base_index == base_layout.positions.end()) {
		return false;
	}
	auto key = CopyProbeKey(left_key ? left : right);
	if (!key) {
		return false;
	}
	// The transferred key is a single column, optionally wrapped in the validated cast.
	auto &column = BoundCastExpression::IsCast(*key)
	                   ? BoundCastExpression::ChildMutable(key->Cast<BoundFunctionExpression>())
	                   : key;
	column = column->Cast<BoundColumnRefExpression>().WithBinding(match.probe_keys.Resolve(domain_binding));
	JoinCondition condition(std::move(key), base_column->Copy(), type);
	if (match.recovery == JoinType::MARK && !PreserveMarkNulls(condition, match)) {
		return false;
	}
	match.AddCondition(std::move(condition), domain_index->second, base_index->second);
	return true;
}

bool ExistenceDomainUse::TransferPredicates(ExistenceMatch &match) {
	auto &base = analysis.Get(*match.restriction->children[match.base_side]);
	auto &domain = analysis.Get(*match.domain);
	if (!base.layout || !domain.layout) {
		return false;
	}
	ColumnBindingReplacer chain_replacer(match.aliases);
	auto predicates = CollectRestrictionPredicates(match);
	for (auto &predicate : predicates) {
		chain_replacer.VisitExpression(&predicate);
		if (UsesOnlyBaseColumns(*predicate, *base.layout)) {
			if (!DomainExpression::IsSafe(*predicate, DomainExpressionScope::NAMED_COLUMNS_ONLY)) {
				return false;
			}
			match.filters.push_back(std::move(predicate));
		} else if (!TransferKeyCondition(*predicate, *base.layout, *domain.layout, match)) {
			return false;
		}
	}
	// Another key can remove a row before its cast runs, which a single join does not guarantee.
	if (match.conditions.size() > 1) {
		for (auto &condition : match.conditions) {
			if (condition.GetLHS().CanThrow()) {
				return false;
			}
		}
	}
	return !match.conditions.empty();
}

DomainChoice ExistenceDomainUse::Choose(LogicalComparisonJoin &join, const ExistenceMatch &match) {
	auto outer = analysis.Stats(*join.children[0]);
	auto domain = analysis.Stats(*match.domain);
	auto base = analysis.Stats(*match.restriction->children[match.base_side]);
	if (!outer || !domain || !base) {
		return {};
	}
	auto &input = analysis.Get(*match.restriction->children[1 - match.base_side]);
	ReleasedDomainWork released;
	if (input.IsInlineDomain()) {
		released.production = match.domain.get_mutable();
	}
	auto base_work = DomainCostModel::ExistenceBaseWork(
	    join.join_type, *base, *domain, match.key_columns, match.FilterWork(),
	    analysis.Estimate(*match.restriction->children[match.base_side]).indexed_scan_work);
	return DomainCostModel::ChooseExistence(*outer, *domain, match.expression_work, base_work,
	                                        DomainCostModel::EstimateReleasedWork(analysis, released));
}

bool ExistenceDomainUse::Apply(unique_ptr<LogicalOperator> &op) {
	if (op->type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
		auto &join = op->Cast<LogicalComparisonJoin>();
		ExistenceMatch match;
		if (MatchRecovery(join, match) && TransferPredicates(match) && !Choose(join, match).IsKeep()) {
			auto base = std::move(match.restriction->children[match.base_side]);
			analysis.RemoveSubtree(*join.children[1]);
			if (!match.filters.empty()) {
				auto filter = make_uniq<LogicalFilter>();
				filter->expressions = std::move(match.filters);
				filter->children.push_back(std::move(base));
				filter->ResolveOperatorTypesFromChildren();
				analysis.Summarize(*filter);
				base = std::move(filter);
			}
			join.children[1] = std::move(base);
			join.conditions = std::move(match.conditions);
			join.mark_types.clear();
			join.ResolveOperatorTypesFromChildren();
			return true;
		}
	}
	return false;
}

bool DuplicateEliminatedDomainOptimizer::TryOptimizeExistence(unique_ptr<LogicalOperator> &op) {
	ExistenceDomainUse use(analysis);
	return use.Apply(op);
}

} // namespace duckdb
