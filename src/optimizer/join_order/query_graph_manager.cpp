#include "duckdb/optimizer/join_order/query_graph_manager.hpp"
#include "duckdb/optimizer/join_order/join_order_optimizer.hpp"
#include "duckdb/optimizer/join_order/cardinality_estimation.hpp"
#include "duckdb/optimizer/relation_statistics/relation_statistics_extractor.hpp"

#include "duckdb/common/assert.hpp"
#include "duckdb/common/enums/join_type.hpp"
#include "duckdb/main/settings/debug_force_no_cross_product.hpp"
#include "duckdb/optimizer/column_binding_replacer.hpp"
#include "duckdb/planner/column_binding_map.hpp"
#include "duckdb/optimizer/join_order/join_relation_set.hpp"
#include "duckdb/planner/expression/bound_cast_expression.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_conjunction_expression.hpp"
#include "duckdb/planner/expression/bound_comparison_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/planner/logical_operator.hpp"
#include "duckdb/planner/operator/list.hpp"

namespace duckdb {

QueryGraphManager::QueryGraphManager(ClientContext &context) : context(context), relation_manager(context) {
}

void QueryGraphManager::BuildPredicateModel() {
	predicate_model.Clear();

	for (auto &filter : filters_and_bindings) {
		auto predicate_class = JoinOrderUtil::ClassifyJoinPredicate(*filter);
		ColumnBinding left_equality_binding;
		ColumnBinding right_equality_binding;
		if (BoundComparisonExpression::IsComparison(*filter->filter)) {
			auto &comparison = filter->filter->Cast<BoundFunctionExpression>();
			GetEquivalenceBinding(BoundComparisonExpression::Left(comparison), left_equality_binding);
			GetEquivalenceBinding(BoundComparisonExpression::Right(comparison), right_equality_binding);
		}
		predicate_model.RegisterPredicate(*filter, predicate_class, left_equality_binding, right_equality_binding);
	}
	predicate_model.BuildEqualityClosure();
	BuildLeftJoinPredicates();
}

void QueryGraphManager::BuildLeftJoinPredicates() {
	idx_t next_left_equality_group = 0;
	for (auto &op : join_operators) {
		if (op->type != JoinOrderOperatorType::LEFT) {
			continue;
		}
		JoinEqualityGroups groups;
		auto add_equality = [&](ExpressionType type, const Expression &left, const Expression &right) {
			if (type != ExpressionType::COMPARE_EQUAL && type != ExpressionType::COMPARE_NOT_DISTINCT_FROM) {
				return ColumnBinding();
			}
			ColumnBinding left_binding;
			ColumnBinding right_binding;
			GetEquivalenceBinding(left, left_binding);
			GetEquivalenceBinding(right, right_binding);
			if (!left_binding.table_index.IsValid() || !right_binding.table_index.IsValid()) {
				return ColumnBinding();
			}
			groups.AddEquality(left_binding, right_binding);
			return left_binding;
		};
		vector<ColumnBinding> modeled_equalities;
		vector<reference<const Expression>> pending_residuals;
		vector<pair<reference<const Expression>, ColumnBinding>> residuals;
		for (auto &condition : op->conditions) {
			if (condition.IsComparison()) {
				auto binding = add_equality(condition.GetComparisonType(), condition.GetLHS(), condition.GetRHS());
				if (binding.table_index.IsValid()) {
					modeled_equalities.push_back(binding);
				}
			} else {
				pending_residuals.push_back(condition.GetJoinExpression());
			}
		}
		// Same-side ON equalities can connect keys even though they are not costing predicates.
		while (!pending_residuals.empty()) {
			auto &expression = pending_residuals.back().get();
			pending_residuals.pop_back();
			if (expression.GetExpressionType() == ExpressionType::CONJUNCTION_AND) {
				for (auto &child : expression.Cast<BoundConjunctionExpression>().GetChildren()) {
					pending_residuals.push_back(*child);
				}
				continue;
			}
			ColumnBinding binding;
			if (BoundComparisonExpression::IsComparison(expression)) {
				auto &comparison = expression.Cast<BoundFunctionExpression>();
				binding = add_equality(expression.GetExpressionType(), BoundComparisonExpression::Left(comparison),
				                       BoundComparisonExpression::Right(comparison));
			}
			residuals.emplace_back(expression, binding);
		}
		reference_map_t<JoinRelationSet, RelationPairEqualitySummary> summaries;
		vector<pair<reference<JoinPredicate>, reference<JoinRelationSet>>> pairs;
		unordered_map<idx_t, idx_t> group_ids;
		for (auto predicate_index : op->costing_predicate_indices) {
			auto &predicate = predicate_model.GetPredicates()[predicate_index].get();
			auto type = predicate.GetComparisonType();
			if (!predicate.CanBuildSelectivityDomain() || !predicate.HasValidEqualityBindings() ||
			    (type != ExpressionType::COMPARE_EQUAL && type != ExpressionType::COMPARE_NOT_DISTINCT_FROM)) {
				continue;
			}
			auto first_binding = predicate.GetEqualityBinding(true);
			auto second_binding = predicate.GetEqualityBinding(false);
			auto first_relation = JoinOrderUtil::GetBindingRelation(first_binding);
			auto second_relation = JoinOrderUtil::GetBindingRelation(second_binding);
			if (first_relation == second_relation) {
				continue;
			}
			auto &pair = set_manager.Union(set_manager.GetJoinRelation(first_relation),
			                               set_manager.GetJoinRelation(second_relation));
			if (pair.relations[0] != first_relation) {
				std::swap(first_binding, second_binding);
			}
			auto group_root = groups.GetGroup(first_binding);
			auto group_entry = group_ids.find(group_root);
			if (group_entry == group_ids.end()) {
				group_entry = group_ids.insert(make_pair(group_root, next_left_equality_group++)).first;
			}
			predicate.GetFilter().left_equality_group = optional_idx(group_entry->second);
			summaries[pair].AddEquality(group_root, first_binding, second_binding);
			pairs.emplace_back(predicate, pair);
		}
		for (auto &entry : pairs) {
			if (summaries.at(entry.second).HasDirectCompositeEquality()) {
				entry.first.get().SetCompositeJoinPair(entry.second);
			}
		}
		unordered_set<idx_t> accounted_groups;
		for (auto &binding : modeled_equalities) {
			accounted_groups.insert(groups.GetGroup(binding));
		}
		for (auto &residual : residuals) {
			auto &binding = residual.second;
			if (!binding.table_index.IsValid() || accounted_groups.insert(groups.GetGroup(binding)).second) {
				op->residual_predicates.push_back(residual.first);
			}
		}
	}
}

void QueryGraphManager::BuildInnerCompanionSets() {
	inner_companion_roots.resize(relation_manager.NumRelations());
	for (idx_t relation_idx = 0; relation_idx < inner_companion_roots.size(); relation_idx++) {
		inner_companion_roots[relation_idx] = relation_idx;
	}
	auto find_root = [&](idx_t relation_idx) {
		while (inner_companion_roots[relation_idx] != relation_idx) {
			inner_companion_roots[relation_idx] = inner_companion_roots[inner_companion_roots[relation_idx]];
			relation_idx = inner_companion_roots[relation_idx];
		}
		return relation_idx;
	};
	auto merge_set = [&](const JoinRelationSet &set) {
		if (set.count < 2) {
			return;
		}
		auto first_root = find_root(set.relations[0].index);
		for (idx_t set_idx = 1; set_idx < set.count; set_idx++) {
			auto next_root = find_root(set.relations[set_idx].index);
			if (first_root != next_root) {
				inner_companion_roots[MaxValue(first_root, next_root)] = MinValue(first_root, next_root);
				first_root = MinValue(first_root, next_root);
			}
		}
	};
	bool unconstrained_product = candidate_constraints.empty() && predicate_model.GetPredicates().empty();
	for (auto &op : join_operators) {
		unconstrained_product &= op->type == JoinOrderOperatorType::CROSS_PRODUCT;
		if (op->type == JoinOrderOperatorType::INNER) {
			merge_set(op->syntactic_set);
		}
	}
	if (unconstrained_product) {
		// Explicit products already permit every partition inside this unrestricted region.
		std::fill(inner_companion_roots.begin(), inner_companion_roots.end(), 0);
		return;
	}
	for (auto &filter : filters_and_bindings) {
		if (!filter->source_operator_index.IsValid() && filter->join_type == JoinType::INNER) {
			merge_set(filter->set);
		}
	}
	for (idx_t relation_idx = 0; relation_idx < inner_companion_roots.size(); relation_idx++) {
		inner_companion_roots[relation_idx] = find_root(relation_idx);
	}
}

bool QueryGraphManager::Build(JoinOrderOptimizer &optimizer, LogicalOperator &op) {
	relation_manager.SetSourceStats(optimizer.GetSourceStats());
	// have the relation manager extract the join relations and create a reference list of all the
	// filter operators.
	auto can_reorder = relation_manager.ExtractJoinRelations(optimizer, op, filter_operators);
	auto num_relations = relation_manager.NumRelations();
	if (num_relations <= 1 || !relation_manager.HasCompleteStats()) {
		return false;
	}
	PreparePredicateModel(op);
	relation_manager.PrepareSharedGroupDomains(predicate_model, nullptr);
	if (!can_reorder) {
		// Keep the complete model available for statistics without enumerating a different join order.
		return false;
	}
	BuildInnerCompanionSets();
	CreateHyperGraphEdges();
	return true;
}

bool QueryGraphManager::BuildForEstimation(RelationStatsExtractor &extractor, LogicalOperator &op) {
	relation_manager.SetSourceStats(extractor.GetSourceStats(op));
	if (!relation_manager.ExtractJoinRelationsForEstimation(extractor, op, filter_operators) ||
	    relation_manager.NumRelations() <= 1) {
		return false;
	}
	for (auto &filter : filter_operators) {
		bool valid_bindings = true;
		LogicalOperatorVisitor::EnumerateExpressions(
		    static_cast<const LogicalOperator &>(filter.get()), [&](optional_ptr<const unique_ptr<Expression>> expr) {
			    ExpressionIterator::VisitExpression<BoundColumnRefExpression>(
			        **expr, [&](const BoundColumnRefExpression &column) {
				        ColumnBinding normalized;
				        if (column.Depth() != 0 ||
				            !relation_manager.TryNormalizeBinding(column.Binding(), normalized)) {
					        valid_bindings = false;
				        }
			        });
			    for (auto expr_class : {ExpressionClass::BOUND_REF, ExpressionClass::BOUND_SUBQUERY}) {
				    if (expr_class == ExpressionClass::BOUND_REF &&
				        filter.get().type == LogicalOperatorType::LOGICAL_FILTER) {
					    // Positional root filters stay with the generic operator statistics owner.
					    continue;
				    }
				    ExpressionIterator::VisitExpressionClass(**expr, expr_class,
				                                             [&](const Expression &) { valid_bindings = false; });
			    }
		    });
		if (!valid_bindings) {
			return false;
		}
	}
	PreparePredicateModel(op);
	relation_manager.PrepareSharedGroupDomains(predicate_model, extractor);
	return true;
}

void QueryGraphManager::PreparePredicateModel(LogicalOperator &op) {
	// extract the edges of the hypergraph, creating a list of filters and their associated bindings.
	auto extraction = relation_manager.ExtractEdges(op, filter_operators, set_manager);
	filters_and_bindings = std::move(extraction.filters);
	join_operators = std::move(extraction.join_operators);
	extracted_filter_expressions = std::move(extraction.extracted_filter_expressions);
	inner_predicate_occurrences = std::move(extraction.inner_predicate_occurrences);
	JoinOrderConflictDetector::Build(join_operators, set_manager, relation_manager.relation_mapping);
	candidate_constraints.clear();
	for (auto &join_operator : join_operators) {
		// An unconstrained cross product is always applicable when first completed.
		auto constrained_product =
		    join_operator->type == JoinOrderOperatorType::CROSS_PRODUCT &&
		    (!join_operator->left_total_set.get().Empty() || !join_operator->right_total_set.get().Empty() ||
		     !join_operator->conflict_rules.empty());
		if (constrained_product || JoinOrderConflictDetector::MustApplyAsOperator(*join_operator)) {
			candidate_constraints.push_back(*join_operator);
		}
		for (auto predicate_index : join_operator->costing_predicate_indices) {
			filters_and_bindings[predicate_index]->semantic_left_set =
			    optional_ptr<JoinRelationSet>(join_operator->left_total_set.get());
			filters_and_bindings[predicate_index]->semantic_right_set =
			    optional_ptr<JoinRelationSet>(join_operator->right_total_set.get());
		}
		if (!JoinOrderConflictDetector::MustApplyAsOperator(*join_operator)) {
			continue;
		}
		for (auto predicate_index : join_operator->costing_predicate_indices) {
			auto inserted = operator_costing_predicates.insert(predicate_index);
			if (!inserted.second) {
				throw InternalException("Join-order predicate %llu belongs to multiple operator occurrences",
				                        predicate_index);
			}
		}
	}
	// Populate left/right endpoints and stats bindings before building the predicate model.
	BindFilterEndpoints();
	// Build the predicate model after BindFilterEndpoints so that left_binding/right_binding are populated.
	BuildPredicateModel();
}

bool QueryGraphManager::NormalizeStatsBindings(const vector<ColumnBinding> &bindings,
                                               vector<ColumnBinding> &normalized) const {
	normalized.reserve(bindings.size());
	for (auto &binding : bindings) {
		ColumnBinding result;
		if (!relation_manager.TryNormalizeBinding(binding, result)) {
			return false;
		}
		normalized.push_back(result);
	}
	return true;
}

void QueryGraphManager::RestoreStatsBindings(optional<RelationStats> &stats, const vector<ColumnBinding> &bindings) {
	if (stats) {
		for (idx_t i = 0; i < bindings.size(); i++) {
			stats->columns[i].binding = bindings[i];
		}
		stats->Verify(bindings);
	}
}

optional<RelationStats> QueryGraphManager::ProjectStats(CardinalityEstimator &estimator, JoinRelationSet &set,
                                                        const vector<ColumnBinding> &bindings) const {
	vector<ColumnBinding> normalized;
	if (!NormalizeStatsBindings(bindings, normalized)) {
		return {};
	}
	auto stats = estimator.ProjectStats(set, normalized);
	RestoreStatsBindings(stats, bindings);
	return stats;
}

optional<RelationStats> QueryGraphManager::ProjectStageStats(CardinalityEstimator &estimator, JoinRelationSet &set,
                                                             const vector<ColumnBinding> &bindings,
                                                             const CardinalityStage &stage,
                                                             const vector<RelationStats> &original_inputs) {
	vector<ColumnBinding> normalized;
	if (!NormalizeStatsBindings(bindings, normalized)) {
		return {};
	}
	auto stats = estimator.ProjectStageStats(set, normalized, stage, original_inputs, join_operators,
	                                         relation_manager.GetColumnSources());
	RestoreStatsBindings(stats, bindings);
	return stats;
}

const JoinPredicateModel &QueryGraphManager::GetPredicateModel() const {
	return predicate_model;
}

const vector<unique_ptr<JoinOrderOperator>> &QueryGraphManager::GetJoinOperators() const {
	return join_operators;
}

void QueryGraphManager::GetColumnBinding(const Expression &root_expr, ColumnBinding &binding) {
	ExpressionIterator::VisitExpression<BoundColumnRefExpression>(
	    root_expr, [&](const BoundColumnRefExpression &colref) {
		    D_ASSERT(colref.Depth() == 0);
		    D_ASSERT(colref.Binding().table_index.IsValid());
		    // Map the logical output binding to the relation-local statistics column.
		    auto normalized = relation_manager.TryNormalizeBinding(colref.Binding(), binding);
		    D_ASSERT(normalized);
		    if (!normalized) {
			    return;
		    }
	    });
}

void QueryGraphManager::GetEquivalenceBinding(const Expression &expression, ColumnBinding &binding) {
	auto source = JoinOrderUtil::GetEquivalenceBinding(expression);
	if (source.table_index.IsValid()) {
		auto normalized = relation_manager.TryNormalizeBinding(source, binding);
		D_ASSERT(normalized);
		(void)normalized;
	}
}

static bool RelationSetsEqual(const JoinRelationSet &left, const JoinRelationSet &right) {
	return JoinRelationSet::IsSubset(left, right) && JoinRelationSet::IsSubset(right, left);
}

static bool IsStrictIntegralFunction(const Expression &expr) {
	if (expr.GetExpressionClass() != ExpressionClass::BOUND_FUNCTION || !expr.GetReturnType().IsIntegral()) {
		return false;
	}
	auto &function = expr.Cast<BoundFunctionExpression>();
	auto &args = function.GetChildren();
	return args.size() == 2 && args[0]->GetReturnType().IsIntegral() && args[1]->GetReturnType().IsIntegral() &&
	       IsStrict(function.Function().GetArgProperties(0).monotonicity) &&
	       IsStrict(function.Function().GetArgProperties(1).monotonicity) && !function.IsVolatile();
}

static ColumnBinding GetSequenceInput(const Expression &expr) {
	if (IsStrictIntegralFunction(expr)) {
		auto &args = expr.Cast<BoundFunctionExpression>().GetChildren();
		for (idx_t i = 0; i < 2; i++) {
			if (args[i]->GetExpressionClass() == ExpressionClass::BOUND_CONSTANT &&
			    !args[i]->Cast<BoundConstantExpression>().GetValue().IsNull()) {
				return GetSequenceInput(*args[1 - i]);
			}
		}
	}
	if (BoundCastExpression::IsCast(expr)) {
		// Even a narrowing integer cast preserves distinctness on success. TRY_CAST can introduce NULLs.
		auto &cast = expr.Cast<BoundFunctionExpression>();
		if (!BoundCastExpression::IsTryCast(cast) && expr.GetReturnType().IsIntegral() &&
		    BoundCastExpression::SourceType(cast).IsIntegral()) {
			return GetSequenceInput(BoundCastExpression::Child(cast));
		}
	}
	return JoinOrderUtil::GetEquivalenceBinding(expr);
}

// Row removal and strictly monotone projections preserve distinctness of a sequence.
static bool IsSequenceColumn(const LogicalOperator &root, ColumnBinding source) {
	reference<const LogicalOperator> current = root;
	while (true) {
		auto &op = current.get();
		switch (op.type) {
		case LogicalOperatorType::LOGICAL_GET: {
			auto &get = op.Cast<LogicalGet>();
			auto key = get.function.unique_column;
			if (!key.IsValid() || !get.children.empty() || get.table_index != source.table_index ||
			    source.column_index.GetIndex() >= get.GetColumnIds().size()) {
				return false;
			}
			auto &column = get.GetColumnIndex(source);
			return column.HasPrimaryIndex() && !column.HasChildren() && !column.IsVirtualColumn() &&
			       column.GetPrimaryIndex() == key.GetIndex();
		}
		case LogicalOperatorType::LOGICAL_LIMIT:
		case LogicalOperatorType::LOGICAL_FILTER:
		case LogicalOperatorType::LOGICAL_ORDER_BY:
			break;
		case LogicalOperatorType::LOGICAL_PROJECTION: {
			auto &projection = op.Cast<LogicalProjection>();
			if (projection.table_index != source.table_index) {
				return false;
			}
			source = GetSequenceInput(*projection.expressions[source.column_index.GetIndex()]);
			if (!source.table_index.IsValid()) {
				return false;
			}
			break;
		}
		default:
			return false;
		}
		current = *op.children[0];
	}
}

enum class AddendEvidence : uint8_t { NONE, UNIQUE, MIN_MAX, OBSERVED };

static AddendEvidence GetAddendEvidence(const RelationManager &manager, ColumnBinding binding) {
	auto &relation = manager.GetRelation(JoinOrderUtil::GetBindingRelation(binding));
	auto index = binding.column_index.GetIndex();
	auto &column = relation.stats.columns[index];
	if (column.total_domain.CanEstimateCoverage()) {
		return column.total_domain.IsObserved() ? AddendEvidence::OBSERVED : AddendEvidence::MIN_MAX;
	}
	// A composite key does not establish uniqueness of an individual addend.
	for (auto &key : relation.stats.unique_keys) {
		if (key.size() == 1 && key[0] == index) {
			return AddendEvidence::UNIQUE;
		}
	}
	return IsSequenceColumn(relation.op, column.binding) ? AddendEvidence::UNIQUE : AddendEvidence::NONE;
}

static idx_t CountObservedSources(const JoinColumnSources &sources) {
	idx_t count = sources.direct.domain.IsObserved() ? 1 : 0;
	for (auto &source : sources.equivalents) {
		if (source.domain.IsObserved()) {
			count++;
		}
	}
	return count;
}

static bool PreferLeftAddendSource(const RelationManager &manager, ColumnBinding comparison, ColumnBinding left,
                                   ColumnBinding right, AddendEvidence evidence, CardinalityValue domain) {
	auto &sources = manager.GetColumnSources();
	auto lhs = sources.find(left);
	auto rhs = sources.find(right);
	const bool stable_order = left.table_index != right.table_index ? left.table_index < right.table_index
	                                                                : left.column_index < right.column_index;
	if (lhs == sources.end() || rhs == sources.end()) {
		return lhs == rhs ? stable_order : lhs != sources.end();
	}
	auto &left_source = lhs->second.direct;
	auto &right_source = rhs->second.direct;
	if (evidence == AddendEvidence::MIN_MAX) {
		auto &stats = manager.GetRelation(JoinOrderUtil::GetBindingRelation(comparison)).stats;
		auto index = comparison.column_index.GetIndex();
		auto other = sources.find(comparison);
		if (other != sources.end() && index < stats.columns.size() && stats.columns[index].total_domain.IsObserved()) {
			auto &observed = stats.columns[index].total_domain;
			auto left_domain = CardinalityEstimation::EstimateMinMaxJoin(domain, lhs->second, observed, other->second);
			auto right_domain = CardinalityEstimation::EstimateMinMaxJoin(domain, rhs->second, observed, other->second);
			if (left_domain != right_domain) {
				return left_domain > right_domain;
			}
		}
	}
	// Only a single observed source can support a wider min/max domain.
	auto left_count = CountObservedSources(lhs->second);
	auto right_count = CountObservedSources(rhs->second);
	if (left_count != right_count) {
		return left_count < right_count;
	}
	if (left_source.source_cardinality != right_source.source_cardinality) {
		return left_source.source_cardinality > right_source.source_cardinality;
	}
	return stable_order;
}

static void BindAdditiveDomain(const RelationManager &manager, const Expression &expr, ColumnBinding comparison,
                               ColumnBinding &binding) {
	if (BoundCastExpression::IsCast(expr)) {
		auto &cast = expr.Cast<BoundFunctionExpression>();
		if (!BoundCastExpression::IsTryCast(cast) && expr.GetReturnType().IsIntegral() &&
		    BoundCastExpression::CastIsInvertible(BoundCastExpression::SourceType(cast), expr.GetReturnType())) {
			BindAdditiveDomain(manager, BoundCastExpression::Child(cast), comparison, binding);
		}
		return;
	}
	if (!IsStrictIntegralFunction(expr)) {
		return;
	}
	auto &args = expr.Cast<BoundFunctionExpression>().GetChildren();
	ColumnBinding inputs[2];
	CardinalityValue domains[2] = {0, 0};
	for (idx_t i = 0; i < 2; i++) {
		auto source = JoinOrderUtil::GetEquivalenceBinding(*args[i]);
		if (!source.table_index.IsValid() || !manager.TryNormalizeBinding(source, inputs[i])) {
			return;
		}
		auto &stats = manager.GetRelation(JoinOrderUtil::GetBindingRelation(inputs[i])).stats;
		auto index = inputs[i].column_index.GetIndex();
		if (index >= stats.columns.size()) {
			return;
		}
		domains[i] = stats.columns[index].total_domain.distinct_count;
	}
	// Holding one addend fixed preserves every distinct value of the other.
	// Pick a stable costing endpoint without introducing an equality between the keys.
	if (domains[0] == domains[1]) {
		// Prefer a supported domain, then the scan-backed estimate over a local fallback.
		auto left = GetAddendEvidence(manager, inputs[0]);
		auto right = GetAddendEvidence(manager, inputs[1]);
		if (left != right) {
			binding = left > right ? inputs[0] : inputs[1];
		} else {
			auto prefer_left = PreferLeftAddendSource(manager, comparison, inputs[0], inputs[1], left, domains[0]);
			binding = prefer_left ? inputs[0] : inputs[1];
		}
		return;
	}
	if (domains[0] < domains[1]) {
		std::swap(inputs[0], inputs[1]);
	}
	binding = GetAddendEvidence(manager, inputs[0]) != AddendEvidence::NONE ? inputs[0] : inputs[1];
}

void QueryGraphManager::BindFilterEndpoints() {
	for (auto &filter_info : filters_and_bindings) {
		if (filter_info->must_remain_filter) {
			D_ASSERT(filter_info->from_logical_filter);
			D_ASSERT(!filter_info->left_set);
			D_ASSERT(!filter_info->right_set);
			continue;
		}
		auto &filter = filter_info->filter;
		// now check if it can be used as a join predicate
		if (BoundComparisonExpression::IsComparison(*filter)) {
			auto &comparison = filter->Cast<BoundFunctionExpression>();
			auto &left = BoundComparisonExpression::Left(comparison);
			auto &right = BoundComparisonExpression::Right(comparison);
			// extract the bindings that are required for the left and right side of the comparison
			unordered_set<RelationIndex> left_bindings, right_bindings;
			relation_manager.ExtractBindings(left, left_bindings);
			relation_manager.ExtractBindings(right, right_bindings);
			GetColumnBinding(left, filter_info->left_binding);
			GetColumnBinding(right, filter_info->right_binding);
			if (!left_bindings.empty() && !right_bindings.empty()) {
				// both the left and the right side have bindings
				// first create the relation sets, if they do not exist
				if (!filter_info->left_set) {
					filter_info->left_set = &set_manager.GetJoinRelation(left_bindings);
				}
				if (!filter_info->right_set) {
					filter_info->right_set = &set_manager.GetJoinRelation(right_bindings);
				}
				D_ASSERT(filter_info->left_set && filter_info->right_set);
				auto &condition_set = set_manager.Union(*filter_info->left_set, *filter_info->right_set);
				if (!RelationSetsEqual(filter_info->set.get(), condition_set)) {
					filter_info->SetLeftSet(nullptr);
					filter_info->SetRightSet(nullptr);
				} else if (filter_info->join_type == JoinType::INNER && condition_set.count == 3 &&
				           (filter->GetExpressionType() == ExpressionType::COMPARE_EQUAL ||
				            filter->GetExpressionType() == ExpressionType::COMPARE_NOT_DISTINCT_FROM)) {
					if (left_bindings.size() == 2 &&
					    JoinOrderUtil::GetEquivalenceBinding(right).table_index.IsValid()) {
						BindAdditiveDomain(relation_manager, left, filter_info->right_binding,
						                   filter_info->left_binding);
					} else if (right_bindings.size() == 2 &&
					           JoinOrderUtil::GetEquivalenceBinding(left).table_index.IsValid()) {
						BindAdditiveDomain(relation_manager, right, filter_info->left_binding,
						                   filter_info->right_binding);
					}
				}
			}
		} else if (filter->GetExpressionClass() == ExpressionClass::BOUND_CONJUNCTION) {
			auto &conjunction = filter->Cast<BoundConjunctionExpression>();
			if (conjunction.GetExpressionType() == ExpressionType::CONJUNCTION_OR) {
				continue;
			}
			if (filter_info->join_type == JoinType::INNER || filter_info->join_type == JoinType::INVALID) {
				continue;
			}
			unordered_set<RelationIndex> left_bindings, right_bindings;
			D_ASSERT(filter_info->left_set);
			D_ASSERT(filter_info->right_set);
			D_ASSERT(filter_info->join_type == JoinType::SEMI || filter_info->join_type == JoinType::ANTI);
			for (auto &child_comp : conjunction.GetChildren()) {
				if (!BoundComparisonExpression::IsComparison(*child_comp)) {
					continue;
				}
				auto &comparison = child_comp->Cast<BoundFunctionExpression>();
				auto &left = BoundComparisonExpression::Left(comparison);
				auto &right = BoundComparisonExpression::Right(comparison);
				// extract the bindings that are required for the left and right side of the comparison
				relation_manager.ExtractBindings(left, left_bindings);
				relation_manager.ExtractBindings(right, right_bindings);
				if (!filter_info->left_binding.table_index.IsValid() &&
				    !filter_info->left_binding.column_index.IsValid()) {
					GetColumnBinding(left, filter_info->left_binding);
				}
				if (!filter_info->right_binding.table_index.IsValid() &&
				    !filter_info->right_binding.column_index.IsValid()) {
					GetColumnBinding(right, filter_info->right_binding);
				}
			}
			if (!left_bindings.empty() && !right_bindings.empty()) {
				D_ASSERT(filter_info->left_set && filter_info->right_set);
			}
		}
	}
}

void QueryGraphManager::CreateHyperGraphEdges() {
	graph_component_roots.resize(relation_manager.NumRelations());
	for (idx_t relation_idx = 0; relation_idx < graph_component_roots.size(); relation_idx++) {
		graph_component_roots[relation_idx] = relation_idx;
	}

	vector<optional_ptr<JoinPredicate>> predicates_by_index(filters_and_bindings.size(), nullptr);
	for (auto predicate_ref : predicate_model.GetPredicates()) {
		auto &predicate = predicate_ref.get();
		D_ASSERT(predicate.GetIndex() < predicates_by_index.size());
		predicates_by_index[predicate.GetIndex()] = predicate;
	}

	// Predicates originating in LogicalFilters remain ordinary query-graph edges. Predicates carried by binary
	// operators are emitted below using the operator's CD-C eligibility sets.
	for (auto predicate_ref : predicate_model.GetGraphPredicates()) {
		auto &predicate = predicate_ref.get();
		D_ASSERT(predicate.GetLeftSetOptional() && predicate.GetRightSetOptional());
		auto operator_index = filters_and_bindings[predicate.GetIndex()]->source_operator_index;
		if (operator_index.IsValid()) {
			D_ASSERT(operator_index.GetIndex() < join_operators.size());
			if (JoinOrderConflictDetector::MustApplyAsOperator(*join_operators[operator_index.GetIndex()])) {
				continue;
			}
		}
		query_graph.CreateEdge(predicate.GetLeftSet(), predicate.GetRightSet(), predicate);
		query_graph.CreateEdge(predicate.GetRightSet(), predicate.GetLeftSet(), predicate);
		ConnectGraphComponents(predicate.GetLeftSet(), predicate.GetRightSet());
	}

	for (auto &operator_ptr : join_operators) {
		auto &op = *operator_ptr;
		if (op.type == JoinOrderOperatorType::CROSS_PRODUCT) {
			continue;
		}
		if (!JoinOrderConflictDetector::MustApplyAsOperator(op)) {
			D_ASSERT(op.type == JoinOrderOperatorType::INNER);
			// Filter pushdown can place an INNER predicate on an original operator boundary that does not match the
			// predicate's executable expression endpoints. If CD-C found no constraint, preserve DuckDB's existing
			// independently movable predicate edge. It was emitted above in the existing filter order; the descriptor
			// remains available for ancestor conflict detection.
			continue;
		}

		bool created_edge = false;
		for (auto predicate_index : op.costing_predicate_indices) {
			if (filters_and_bindings[predicate_index]->from_residual_predicate) {
				continue;
			}
			auto predicate = predicates_by_index[predicate_index];
			if (!predicate || !predicate->GetLeftSetOptional() || !predicate->GetRightSetOptional()) {
				continue;
			}
			query_graph.CreateEdge(op.left_total_set, op.right_total_set, *predicate, op);
			query_graph.CreateEdge(op.right_total_set, op.left_total_set, *predicate, op);
			ConnectGraphComponents(op.left_total_set, op.right_total_set);
			created_edge = true;
		}
		if (!created_edge) {
			query_graph.CreateEdge(op.left_total_set, op.right_total_set, nullptr, op);
			query_graph.CreateEdge(op.right_total_set, op.left_total_set, nullptr, op);
			ConnectGraphComponents(op.left_total_set, op.right_total_set);
		}
	}
}

const QueryGraphEdges &QueryGraphManager::GetQueryGraphEdges() const {
	return query_graph;
}

void QueryGraphManager::CreateQueryGraphCrossProduct(JoinRelationSet &left, JoinRelationSet &right) {
	query_graph.CreateEdge(left, right, nullptr, nullptr, true);
	query_graph.CreateEdge(right, left, nullptr, nullptr, true);
}

idx_t QueryGraphManager::FindGraphComponent(RelationIndex relation) {
	auto component = relation.index;
	D_ASSERT(component < graph_component_roots.size());
	while (graph_component_roots[component] != component) {
		graph_component_roots[component] = graph_component_roots[graph_component_roots[component]];
		component = graph_component_roots[component];
	}
	return component;
}

idx_t QueryGraphManager::GetGraphComponent(RelationIndex relation) const {
	auto component = relation.index;
	D_ASSERT(component < graph_component_roots.size());
	while (graph_component_roots[component] != component) {
		component = graph_component_roots[component];
	}
	return component;
}

void QueryGraphManager::ConnectGraphComponents(const JoinRelationSet &left, const JoinRelationSet &right) {
	D_ASSERT(!left.Empty() && !right.Empty());
	auto root = FindGraphComponent(left.relations[0]);
	auto connect = [&](const JoinRelationSet &relations) {
		for (idx_t relation_idx = 0; relation_idx < relations.count; relation_idx++) {
			auto next_root = FindGraphComponent(relations.relations[relation_idx]);
			if (root == next_root) {
				continue;
			}
			graph_component_roots[MaxValue(root, next_root)] = MinValue(root, next_root);
			root = MinValue(root, next_root);
		}
	};
	connect(left);
	connect(right);
}

bool QueryGraphManager::ActivateRequiredCrossProducts() {
	if (required_cross_products_activated || Settings::Get<DebugForceNoCrossProductSetting>(context)) {
		return false;
	}
	required_cross_products_activated = true;

	bool added_edge = false;
	// Hypergraph connectivity does not guarantee that an operator's input sets can be assembled.
	// On a stall, admit the original cross products and let the eligibility checks enforce their legality.
	for (auto &operator_ptr : join_operators) {
		auto &op = *operator_ptr;
		if (op.type != JoinOrderOperatorType::CROSS_PRODUCT) {
			continue;
		}
		D_ASSERT(!op.left_relations.get().Empty() && !op.right_relations.get().Empty());
		for (idx_t left_idx = 0; left_idx < op.left_relations.get().count; left_idx++) {
			auto &left = set_manager.GetJoinRelation(op.left_relations.get().relations[left_idx]);
			for (idx_t right_idx = 0; right_idx < op.right_relations.get().count; right_idx++) {
				auto &right = set_manager.GetJoinRelation(op.right_relations.get().relations[right_idx]);
				query_graph.CreateEdge(left, right, nullptr, op);
				query_graph.CreateEdge(right, left, nullptr, op);
			}
		}
		ConnectGraphComponents(op.left_relations, op.right_relations);
		added_edge = true;
	}
	return added_edge;
}

bool QueryGraphManager::RequiresCrossProduct() const {
	D_ASSERT(!graph_component_roots.empty());
	auto root = GetGraphComponent(RelationIndex(0));
	for (idx_t relation_idx = 1; relation_idx < graph_component_roots.size(); relation_idx++) {
		if (GetGraphComponent(RelationIndex(relation_idx)) != root) {
			return true;
		}
	}
	return false;
}

bool QueryGraphManager::IsConnectionApplicable(const NeighborInfo &connection, const JoinRelationSet &left,
                                               const JoinRelationSet &right) const {
	if ((connection.generated_cross_product ||
	     (connection.join_operator && connection.join_operator->type == JoinOrderOperatorType::CROSS_PRODUCT)) &&
	    Settings::Get<DebugForceNoCrossProductSetting>(context)) {
		return false;
	}
	if (!connection.join_operator) {
		return true;
	}
	return JoinOrderConflictDetector::IsApplicable(*connection.join_operator, left, right);
}

bool QueryGraphManager::IsJoinOrderCandidate(optional_ptr<JoinOrderOperator> selected_operator,
                                             bool generated_cross_product, JoinRelationSet &left,
                                             JoinRelationSet &right) {
	if (generated_cross_product && !CanCreateCrossProduct(left, right)) {
		return false;
	}
	if (!selected_operator && candidate_constraints.empty()) {
		return true;
	}
	auto &combined = set_manager.Union(left, right);
	if (selected_operator && (!JoinOrderConflictDetector::IsApplicable(*selected_operator, left, right) ||
	                          JoinOrderConflictDetector::IsCompletedBy(*selected_operator, left) ||
	                          JoinOrderConflictDetector::IsCompletedBy(*selected_operator, right) ||
	                          !JoinOrderConflictDetector::IsCompletedBy(*selected_operator, combined))) {
		return false;
	}
	for (auto &constraint : candidate_constraints) {
		auto &op = constraint.get();
		if (JoinOrderConflictDetector::IsCompletedBy(op, left) || JoinOrderConflictDetector::IsCompletedBy(op, right) ||
		    !JoinOrderConflictDetector::IsCompletedBy(op, combined)) {
			continue;
		}
		if (op.type == JoinOrderOperatorType::CROSS_PRODUCT) {
			if (!JoinOrderConflictDetector::IsApplicable(op, left, right)) {
				return false;
			}
		} else if (selected_operator.get() != &op) {
			return false;
		}
	}
	return true;
}

bool QueryGraphManager::CanCreateCrossProduct(const JoinRelationSet &left, const JoinRelationSet &right) const {
	if (Settings::Get<DebugForceNoCrossProductSetting>(context) || left.Empty() || right.Empty() ||
	    inner_companion_roots.empty()) {
		return false;
	}
	auto root = inner_companion_roots[left.relations[0].index];
	for (idx_t left_idx = 0; left_idx < left.count; left_idx++) {
		if (inner_companion_roots[left.relations[left_idx].index] != root) {
			return false;
		}
	}
	for (idx_t right_idx = 0; right_idx < right.count; right_idx++) {
		if (inner_companion_roots[right.relations[right_idx].index] != root) {
			return false;
		}
	}
	return true;
}

} // namespace duckdb
