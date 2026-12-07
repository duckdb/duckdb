#include "duckdb/optimizer/join_order/join_predicate.hpp"
#include "duckdb/planner/expression/bound_cast_expression.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"

#include "duckdb/common/assert.hpp"
#include "duckdb/planner/expression/bound_comparison_expression.hpp"

namespace duckdb {

ColumnBinding JoinOrderUtil::GetEquivalenceBinding(const Expression &expression) {
	if (expression.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
		auto &colref = expression.Cast<BoundColumnRefExpression>();
		return colref.Depth() == 0 ? colref.Binding() : ColumnBinding();
	}
	if (BoundCastExpression::IsCast(expression)) {
		auto &cast = expression.Cast<BoundFunctionExpression>();
		if (!BoundCastExpression::IsTryCast(cast) &&
		    BoundCastExpression::CastIsInvertible(BoundCastExpression::SourceType(cast), cast.GetReturnType())) {
			return GetEquivalenceBinding(BoundCastExpression::Child(cast));
		}
	}
	return ColumnBinding();
}

ExpressionType JoinOrderUtil::GetJoinPredicateComparisonType(const FilterInfo &filter) {
	if (!filter.filter) {
		return ExpressionType::INVALID;
	}
	if (!BoundComparisonExpression::IsComparison(*filter.filter)) {
		return ExpressionType::INVALID;
	}
	return filter.filter->GetExpressionType();
}

JoinPredicateClass JoinOrderUtil::ClassifyJoinPredicate(const FilterInfo &filter) {
	switch (filter.join_type) {
	case JoinType::INNER: {
		const auto comparison_type = GetJoinPredicateComparisonType(filter);
		if (comparison_type == ExpressionType::COMPARE_EQUAL ||
		    comparison_type == ExpressionType::COMPARE_NOT_DISTINCT_FROM) {
			return JoinPredicateClass::INNER_EQUALITY;
		}
		return comparison_type == ExpressionType::INVALID ? JoinPredicateClass::OTHER
		                                                  : JoinPredicateClass::INNER_NON_EQUALITY;
	}
	case JoinType::LEFT:
		return JoinPredicateClass::LEFT_JOIN;
	case JoinType::SEMI:
	case JoinType::ANTI:
		return JoinPredicateClass::SEMI_ANTI_JOIN;
	default:
		return JoinPredicateClass::OTHER;
	}
}

bool JoinOrderUtil::HasAnyValidJoinBinding(const FilterInfo &filter) {
	return filter.left_binding.table_index.IsValid() || filter.right_binding.table_index.IsValid();
}

bool JoinOrderUtil::HasValidJoinEndpoints(const FilterInfo &filter) {
	return filter.left_set && filter.right_set && !filter.left_set->Empty() && !filter.right_set->Empty() &&
	       filter.left_set != filter.right_set;
}

bool JoinOrderUtil::HasDisjointJoinEndpoints(const FilterInfo &filter) {
	if (!HasValidJoinEndpoints(filter)) {
		return false;
	}
	auto &left = *filter.left_set;
	auto &right = *filter.right_set;
	for (idx_t left_idx = 0; left_idx < left.count; left_idx++) {
		for (idx_t right_idx = 0; right_idx < right.count; right_idx++) {
			if (left.relations[left_idx] == right.relations[right_idx]) {
				return false;
			}
		}
	}
	return true;
}

RelationIndex JoinOrderUtil::GetBindingRelation(const ColumnBinding &binding) {
	D_ASSERT(binding.table_index.IsValid());
	return RelationIndex(binding.table_index.index);
}

JoinPredicate::JoinPredicate(idx_t index, FilterInfo &filter, JoinPredicateClass predicate_class,
                             ColumnBinding left_equality_binding, ColumnBinding right_equality_binding)
    : index(index), filter(filter), predicate_class(predicate_class),
      comparison_type(JoinOrderUtil::GetJoinPredicateComparisonType(filter)),
      is_volatile(filter.filter && filter.filter->IsVolatile()), left_equality_binding(left_equality_binding),
      right_equality_binding(right_equality_binding) {
}

idx_t JoinPredicate::GetIndex() const {
	return index;
}

FilterInfo &JoinPredicate::GetFilter() const {
	return filter.get();
}

JoinPredicateClass JoinPredicate::GetPredicateClass() const {
	return predicate_class;
}

JoinType JoinPredicate::GetJoinType() const {
	return filter.get().join_type;
}

ExpressionType JoinPredicate::GetComparisonType() const {
	return comparison_type;
}

bool JoinPredicate::IsVolatile() const {
	return is_volatile;
}

JoinRelationSet &JoinPredicate::GetSet() const {
	return filter.get().set;
}

JoinRelationSet &JoinPredicate::GetLeftSet() const {
	D_ASSERT(filter.get().left_set);
	return *filter.get().left_set;
}

JoinRelationSet &JoinPredicate::GetRightSet() const {
	D_ASSERT(filter.get().right_set);
	return *filter.get().right_set;
}

optional_ptr<JoinRelationSet> JoinPredicate::GetLeftSetOptional() const {
	return filter.get().left_set;
}

optional_ptr<JoinRelationSet> JoinPredicate::GetRightSetOptional() const {
	return filter.get().right_set;
}

optional_ptr<JoinRelationSet> JoinPredicate::GetSemanticLeftSetOptional() const {
	return filter.get().semantic_left_set;
}

optional_ptr<JoinRelationSet> JoinPredicate::GetSemanticRightSetOptional() const {
	return filter.get().semantic_right_set;
}

const ColumnBinding &JoinPredicate::GetStatsBinding(bool left) const {
	return left ? filter.get().left_binding : filter.get().right_binding;
}

const ColumnBinding &JoinPredicate::GetEqualityBinding(bool left) const {
	return left ? left_equality_binding : right_equality_binding;
}

bool JoinPredicate::HasValidJoinEndpoints() const {
	return JoinOrderUtil::HasValidJoinEndpoints(filter.get());
}

bool JoinPredicate::HasDisjointJoinEndpoints() const {
	return JoinOrderUtil::HasDisjointJoinEndpoints(filter.get());
}

bool JoinPredicate::HasAnyValidStatsBinding() const {
	return JoinOrderUtil::HasAnyValidJoinBinding(filter.get());
}

bool JoinPredicate::HasValidEqualityBindings() const {
	return left_equality_binding.table_index.IsValid() && right_equality_binding.table_index.IsValid();
}

bool JoinPredicate::CanBuildEqualityClosure() const {
	return predicate_class == JoinPredicateClass::INNER_EQUALITY && HasValidEqualityBindings() &&
	       HasValidJoinEndpoints();
}

bool JoinPredicate::CanBuildSelectivityDomain() const {
	if (!HasValidJoinEndpoints() || !HasAnyValidStatsBinding()) {
		return false;
	}
	return predicate_class != JoinPredicateClass::INNER_EQUALITY || !CanBuildEqualityClosure();
}

bool JoinPredicate::IsEquivalencePredicate() const {
	return CanBuildEqualityClosure();
}

bool JoinPredicate::IsResidualFilter() const {
	auto &info = filter.get();
	if (info.join_type != JoinType::INNER) {
		return false;
	}
	// FILTERs collected from inside this join region are not included in leaf statistics.
	// An unsupported expression still has one fallback estimate and one runtime owner.
	if (info.from_logical_filter && !CanBuildEqualityClosure() && !CanBuildSelectivityDomain()) {
		return true;
	}
	if (info.set.get().count < 2 && !info.source_operator_index.IsValid()) {
		return false;
	}
	return info.must_remain_filter || info.from_residual_predicate ||
	       (info.filter && info.filter->GetExpressionType() == ExpressionType::CONJUNCTION_OR);
}

void JoinPredicate::SetCompositeJoinPair(JoinRelationSet &pair) {
	composite_join_pair = pair;
}

optional_ptr<JoinRelationSet> JoinPredicate::GetCompositeJoinPair() const {
	return composite_join_pair;
}

JoinEqualityPredicateEdge::JoinEqualityPredicateEdge(JoinPredicate &predicate, RelationIndex left_relation,
                                                     RelationIndex right_relation, ColumnBinding left_binding,
                                                     ColumnBinding right_binding)
    : predicate(predicate), left_relation(left_relation), right_relation(right_relation), left_binding(left_binding),
      right_binding(right_binding) {
}

idx_t JoinEqualityGroups::GetOrCreateGroup(const ColumnBinding &binding) {
	auto entry = binding_to_group.emplace(binding, parents.size());
	if (entry.second) {
		parents.push_back(entry.first->second);
	}
	return entry.first->second;
}

idx_t JoinEqualityGroups::FindRoot(idx_t group) {
	while (parents[group] != group) {
		parents[group] = parents[parents[group]];
		group = parents[group];
	}
	return group;
}

void JoinEqualityGroups::AddEquality(const ColumnBinding &left, const ColumnBinding &right) {
	auto left_root = FindRoot(GetOrCreateGroup(left));
	auto right_root = FindRoot(GetOrCreateGroup(right));
	if (left_root != right_root) {
		parents[MaxValue(left_root, right_root)] = MinValue(left_root, right_root);
	}
}

idx_t JoinEqualityGroups::GetGroup(const ColumnBinding &binding) {
	auto entry = binding_to_group.find(binding);
	D_ASSERT(entry != binding_to_group.end());
	return FindRoot(entry->second);
}

void RelationPairEqualitySummary::AddEquality(idx_t equality_class_index, ColumnBinding first_binding,
                                              ColumnBinding second_binding) {
	if (std::find(direct_equality_class_indices.begin(), direct_equality_class_indices.end(), equality_class_index) ==
	    direct_equality_class_indices.end()) {
		direct_equality_class_indices.push_back(equality_class_index);
	}
	first_relation_bindings.insert(first_binding);
	second_relation_bindings.insert(second_binding);
}

bool RelationPairEqualitySummary::HasDirectCompositeEquality() const {
	return direct_equality_class_indices.size() >= 2 && first_relation_bindings.size() >= 2 &&
	       second_relation_bindings.size() >= 2;
}

void JoinEqualityClosure::Clear() {
	equality_classes.clear();
	predicate_classes.clear();
	equality_pairs.clear();
}

void JoinEqualityClosure::Build(const vector<reference<JoinPredicate>> &predicates, JoinRelationSetManager &set_manager,
                                const unordered_set<idx_t> &deferred_filters) {
	Clear();
	JoinEqualityGroups equality_groups;
	for (auto predicate_ref : predicates) {
		auto &predicate = predicate_ref.get();
		if (predicate.CanBuildEqualityClosure() && !deferred_filters.count(predicate.GetIndex())) {
			equality_groups.AddEquality(predicate.GetEqualityBinding(true), predicate.GetEqualityBinding(false));
		}
	}
	// Then assign stable final ids to every equality edge using the final roots.
	unordered_map<idx_t, idx_t> root_to_equivalence_id;
	vector<vector<reference<JoinPredicate>>> equality_class_predicates;
	for (auto predicate_ref : predicates) {
		auto &predicate = predicate_ref.get();
		if (!predicate.CanBuildEqualityClosure() || deferred_filters.count(predicate.GetIndex())) {
			continue;
		}
		auto root = equality_groups.GetGroup(predicate.GetEqualityBinding(true));
		auto entry = root_to_equivalence_id.find(root);
		if (entry == root_to_equivalence_id.end()) {
			entry = root_to_equivalence_id.insert(make_pair(root, root_to_equivalence_id.size())).first;
			equality_class_predicates.emplace_back();
		}
		equality_class_predicates[entry->second].push_back(predicate);
	}

	for (idx_t equality_class_index = 0; equality_class_index < equality_class_predicates.size();
	     equality_class_index++) {
		JoinEqualityClass equality_class;
		equality_class.index = equality_class_index;
		for (auto predicate_ref : equality_class_predicates[equality_class_index]) {
			auto &predicate = predicate_ref.get();
			auto &left_binding = predicate.GetEqualityBinding(true);
			auto &right_binding = predicate.GetEqualityBinding(false);
			auto left_relation = JoinOrderUtil::GetBindingRelation(left_binding);
			auto right_relation = JoinOrderUtil::GetBindingRelation(right_binding);
			equality_class.columns.insert(left_binding);
			equality_class.columns.insert(right_binding);
			equality_class.relations.insert(left_relation);
			equality_class.relations.insert(right_relation);
			equality_class.edges.emplace_back(predicate, left_relation, right_relation, left_binding, right_binding);
		}
		AddEqualityClass(std::move(equality_class));
	}

	for (auto &equality_class : equality_classes) {
		for (auto &edge : equality_class.edges) {
			auto &left = set_manager.GetJoinRelation(edge.left_relation);
			auto &right = set_manager.GetJoinRelation(edge.right_relation);
			auto &pair = set_manager.Union(left, right);
			auto first_binding = edge.left_binding;
			auto second_binding = edge.right_binding;
			if (pair.relations[0] != edge.left_relation) {
				D_ASSERT(pair.relations[0] == edge.right_relation);
				first_binding = edge.right_binding;
				second_binding = edge.left_binding;
			}
			AddDirectEqualityPairClass(pair, equality_class.index, first_binding, second_binding);
		}
	}
}

void JoinPredicateModel::BuildEqualityClosure(JoinRelationSetManager &set_manager) {
	equality_closure.Build(all_predicates, set_manager);
}

const JoinEqualityClosure &JoinPredicateModel::GetEqualityClosure() const {
	return equality_closure;
}

void JoinPredicateModel::Clear() {
	predicates.clear();
	all_predicates.clear();
	selectivity_predicates.clear();
	graph_predicates.clear();
	equality_closure.Clear();
}

JoinPredicate &JoinPredicateModel::RegisterPredicate(FilterInfo &filter, JoinPredicateClass predicate_class,
                                                     ColumnBinding left_equality_binding,
                                                     ColumnBinding right_equality_binding) {
	auto predicate = make_uniq<JoinPredicate>(predicates.size(), filter, predicate_class, left_equality_binding,
	                                          right_equality_binding);
	auto &result = *predicate;
	predicates.push_back(std::move(predicate));
	all_predicates.push_back(result);
	if (result.HasDisjointJoinEndpoints()) {
		graph_predicates.push_back(result);
	}
	if (result.CanBuildSelectivityDomain()) {
		selectivity_predicates.push_back(result);
	}
	return result;
}

void JoinPredicateModel::AddEqualityClass(JoinEqualityClass equality_class) {
	equality_closure.AddEqualityClass(std::move(equality_class));
}

void JoinPredicateModel::AddDirectEqualityPairClass(JoinRelationSet &pair, idx_t equality_class_index,
                                                    ColumnBinding first_binding, ColumnBinding second_binding) {
	equality_closure.AddDirectEqualityPairClass(pair, equality_class_index, first_binding, second_binding);
}

void JoinEqualityClosure::AddEqualityClass(JoinEqualityClass equality_class) {
	D_ASSERT(equality_class.index == equality_classes.size());
	for (auto &edge : equality_class.edges) {
		auto index = edge.predicate.get().GetIndex();
		if (index >= predicate_classes.size()) {
			predicate_classes.resize(index + 1);
		}
		predicate_classes[index] = optional_idx(equality_class.index);
	}
	equality_classes.push_back(std::move(equality_class));
}

void JoinEqualityClosure::AddDirectEqualityPairClass(JoinRelationSet &pair, idx_t equality_class_index,
                                                     ColumnBinding first_binding, ColumnBinding second_binding) {
	equality_pairs[pair].AddEquality(equality_class_index, first_binding, second_binding);
}

optional_ptr<const JoinPredicate> JoinPredicateModel::GetPredicateByFilterIndex(idx_t filter_index) const {
	if (filter_index >= all_predicates.size()) {
		return nullptr;
	}
	auto &predicate = all_predicates[filter_index].get();
	D_ASSERT(predicate.GetIndex() == filter_index);
	if (predicate.GetFilter().filter_index != filter_index) {
		return nullptr;
	}
	return predicate;
}

const vector<reference<JoinPredicate>> &JoinPredicateModel::GetPredicates() const {
	return all_predicates;
}

const vector<reference<JoinPredicate>> &JoinPredicateModel::GetSelectivityPredicates() const {
	return selectivity_predicates;
}

const vector<reference<JoinPredicate>> &JoinPredicateModel::GetGraphPredicates() const {
	return graph_predicates;
}

const vector<JoinEqualityClass> &JoinEqualityClosure::GetClasses() const {
	return equality_classes;
}

optional_idx JoinEqualityClosure::GetClassIndex(const JoinPredicate &predicate) const {
	auto index = predicate.GetIndex();
	return index < predicate_classes.size() ? predicate_classes[index] : optional_idx();
}

optional_ptr<const RelationPairEqualitySummary>
JoinEqualityClosure::GetDirectEqualityPair(JoinRelationSet &pair) const {
	auto entry = equality_pairs.find(pair);
	if (entry == equality_pairs.end()) {
		return nullptr;
	}
	return entry->second;
}

bool JoinEqualityClosure::HasDirectCompositeEquality(JoinRelationSet &pair) const {
	auto summary = GetDirectEqualityPair(pair);
	return summary && summary->HasDirectCompositeEquality();
}

} // namespace duckdb
