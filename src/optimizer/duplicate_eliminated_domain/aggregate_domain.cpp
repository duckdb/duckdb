#include "duckdb/optimizer/duplicate_eliminated_domain/domain_aggregate.hpp"
#include "duckdb/optimizer/duplicate_eliminated_domain/domain_expression.hpp"
#include "duckdb/optimizer/duplicate_eliminated_domain/domain_restriction.hpp"
#include "duckdb/optimizer/duplicate_eliminated_domain_optimizer.hpp"

#include "duckdb/optimizer/aggregate_rewrite_helper.hpp"
#include "duckdb/optimizer/optimizer.hpp"
#include "duckdb/parser/expression_map.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/planner/logical_operator_deep_copy.hpp"
#include "duckdb/planner/operator/logical_cteref.hpp"
#include "duckdb/planner/operator/logical_dummy_scan.hpp"
#include "duckdb/planner/operator/logical_expression_get.hpp"
#include "duckdb/planner/operator/logical_materialized_cte.hpp"
#include "duckdb/planner/operator/logical_projection.hpp"

namespace duckdb {

bool DomainAggregate::HasSimpleGrouping(const LogicalAggregate &aggregate) {
	return !aggregate.groups.empty() && aggregate.grouping_functions.empty() &&
	       (aggregate.grouping_sets.empty() ||
	        (aggregate.grouping_sets.size() == 1 && aggregate.grouping_sets[0].size() == aggregate.groups.size()));
}

unique_ptr<Expression> DomainAggregate::GroupKey(const LogicalAggregate &domain) {
	return make_uniq<BoundColumnRefExpression>(domain.groups[0]->GetReturnType(),
	                                           ColumnBinding(domain.group_index, ProjectionIndex(0)));
}

static void ResolveDomainTypes(LogicalOperator &op) {
	vector<reference<LogicalOperator>> pending {op};
	for (idx_t index = 0; index < pending.size(); index++) {
		for (auto &child : pending[index].get().children) {
			pending.push_back(*child);
		}
	}
	for (auto entry = pending.rbegin(); entry != pending.rend(); ++entry) {
		entry->get().ResolveOperatorTypesFromChildren();
	}
}

//! One full grouping set preserves the directly referenced key and its comparison semantics.
static optional_idx GroupKeyIndex(LogicalAggregate &aggregate, idx_t key, const LogicalType &type,
                                  const DomainAnalysis &analysis) {
	if (!DomainAggregate::HasSimpleGrouping(aggregate) || key >= aggregate.groups.size() ||
	    !aggregate.groups[key]->GetReturnType().EqualsIncludingCollation(type)) {
		return {};
	}
	return analysis.ReferenceIndex(*aggregate.groups[key], *aggregate.children[0]);
}

//! Trace output positions to the complete grouping key.
optional<AggregateKeyMatch> DomainAggregate::Match(LogicalOperator &op, vector<idx_t> keys,
                                                   const DomainAnalysis &analysis) {
	auto candidate = analysis.Get(op).aggregate;
	if (!candidate || candidate->preserve_input_order || candidate->groups.size() != keys.size() ||
	    !DomainAggregate::HasSimpleGrouping(*candidate) || !analysis.Get(*candidate).repeatable) {
		return {};
	}
	auto &bindings = analysis.Bindings(op);
	vector<bool> matched(keys.size(), false);
	for (auto &key : keys) {
		if (key >= bindings.size()) {
			return {};
		}
		auto origin = analysis.ResolveBinding(bindings[key]);
		key = origin.column_index.GetIndex();
		if (origin.table_index != candidate->group_index || key >= keys.size() || matched[key] ||
		    !analysis.ReferenceIndex(*candidate->groups[key], *candidate->children[0]).IsValid()) {
			return {};
		}
		matched[key] = true;
	}
	for (auto &expression : candidate->expressions) {
		bool supported = true;
		ExpressionIterator::EnumerateChildren(
		    *expression, [&](const Expression &child) { supported &= DomainExpression::IsWorkReference(child); });
		if (!supported) {
			return {};
		}
	}
	return AggregateKeyMatch {*candidate, std::move(keys)};
}

static bool AppendFixedKey(vector<vector<unique_ptr<Expression>>> &rows, const Expression &expression,
                           const LogicalType &type) {
	if ((expression.GetExpressionClass() != ExpressionClass::BOUND_CONSTANT &&
	     expression.GetExpressionClass() != ExpressionClass::BOUND_PARAMETER) ||
	    !expression.GetReturnType().EqualsIncludingCollation(type)) {
		return false;
	}
	vector<unique_ptr<Expression>> row;
	row.push_back(expression.Copy());
	rows.push_back(std::move(row));
	return true;
}

//! Copy keys already represented by expressions, leaving columnar inputs on the runtime path.
//! The caller's payload and its evaluation remain in place.
static bool CopyFixedKeys(LogicalOperator &op, idx_t key, const LogicalType &type,
                          vector<vector<unique_ptr<Expression>>> &rows, const DomainAnalysis &analysis) {
	optional_ptr<LogicalOperator> current = op;
	while (true) {
		switch (current->type) {
		case LogicalOperatorType::LOGICAL_PROJECTION: {
			auto &expression = *current->expressions[key];
			auto index = analysis.ReferenceIndex(expression, *current->children[0]);
			if (!index.IsValid()) {
				auto count = analysis.Get(*current->children[0]).fixed_rows;
				return count.IsValid() && (count.GetIndex() == 0 || AppendFixedKey(rows, expression, type));
			}
			key = index.GetIndex();
			break;
		}
		case LogicalOperatorType::LOGICAL_FILTER: {
			auto index = analysis.BindingIndex(*current->children[0], analysis.Bindings(*current)[key]);
			if (!index.IsValid()) {
				return false;
			}
			key = index.GetIndex();
			break;
		}
		case LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY: {
			auto index = GroupKeyIndex(current->Cast<LogicalAggregate>(), key, type, analysis);
			if (!index.IsValid()) {
				return false;
			}
			key = index.GetIndex();
			break;
		}
		case LogicalOperatorType::LOGICAL_EXPRESSION_GET:
			if (!analysis.Get(*current).fixed_rows.IsValid()) {
				return false;
			}
			for (auto &row : current->Cast<LogicalExpressionGet>().expressions) {
				if (!AppendFixedKey(rows, *row[key], type)) {
					return false;
				}
			}
			return true;
		case LogicalOperatorType::LOGICAL_EMPTY_RESULT:
			return true;
		default:
			return false;
		}
		current = *current->children[0];
	}
}

//! The old restriction must be proven to contain every demanded key.
static bool CopyExactFixedKeys(LogicalOperator &op, idx_t key, const LogicalType &type,
                               vector<vector<unique_ptr<Expression>>> &rows, const DomainAnalysis &analysis) {
	optional_ptr<LogicalOperator> current = op;
	while (true) {
		optional_idx index;
		switch (current->type) {
		case LogicalOperatorType::LOGICAL_PROJECTION: {
			auto &expression = *current->expressions[key];
			index = analysis.ReferenceIndex(expression, *current->children[0], type);
			if (!index.IsValid()) {
				return current->children[0]->type == LogicalOperatorType::LOGICAL_DUMMY_SCAN &&
				       AppendFixedKey(rows, expression, type);
			}
			break;
		}
		case LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY:
			index = GroupKeyIndex(current->Cast<LogicalAggregate>(), key, type, analysis);
			break;
		case LogicalOperatorType::LOGICAL_COMPARISON_JOIN:
		case LogicalOperatorType::LOGICAL_ANY_JOIN: {
			if (current->Cast<LogicalJoin>().join_type != JoinType::LEFT) {
				return false;
			}
			index = analysis.BindingIndex(*current->children[0], analysis.Bindings(*current)[key]);
			break;
		}
		case LogicalOperatorType::LOGICAL_EXPRESSION_GET:
		case LogicalOperatorType::LOGICAL_EMPTY_RESULT:
			return CopyFixedKeys(*current, key, type, rows, analysis);
		default:
			return false;
		}
		if (!index.IsValid()) {
			return false;
		}
		key = index.GetIndex();
		current = *current->children[0];
	}
}

static unique_ptr<LogicalAggregate> CreateKeyDomain(Optimizer &optimizer, unique_ptr<LogicalOperator> input,
                                                    unique_ptr<Expression> key) {
	auto domain = make_uniq<LogicalAggregate>(optimizer.binder.GenerateTableIndex(),
	                                          optimizer.binder.GenerateTableIndex(), vector<unique_ptr<Expression>>());
	domain->groups.push_back(std::move(key));
	domain->grouping_sets.push_back({ProjectionIndex(0)});
	domain->children.push_back(std::move(input));
	ResolveDomainTypes(*domain);
	return domain;
}

enum class DomainProducerKind { FIXED_KEYS, SOURCE_REFERENCE, MATERIALIZED_DEMAND, SCAN_COPY };

//! Owns a candidate's new nodes; rejected candidates discard their transient facts.
struct DomainProducer {
public:
	DomainProducer(DomainAnalysis &analysis_p, DomainProducerKind kind_p, unique_ptr<LogicalAggregate> plan_p)
	    : analysis(analysis_p), kind(kind_p), plan(std::move(plan_p)) {
		D_ASSERT(kind != DomainProducerKind::SCAN_COPY && plan);
	}
	DomainProducer(DomainAnalysis &analysis_p, DomainScanSource scan_p, DomainChoice choice_p)
	    : analysis(analysis_p), kind(DomainProducerKind::SCAN_COPY), scan(scan_p), choice(choice_p) {
		D_ASSERT(scan.input && choice.restriction != RestrictionAction::INSERT);
	}
	~DomainProducer() {
		if (plan) {
			analysis.RemoveSubtree(*plan);
		}
	}

public:
	//! A reference or fixed-key plan is ready to install. A scan is copied only if replacement wins.
	DomainAnalysis &analysis;
	DomainProducerKind kind;
	unique_ptr<LogicalAggregate> plan;
	DomainScanSource scan;
	DomainChoice choice;
};

static bool FixedRestrictionContainsDemand(const DomainRestriction &existing, LogicalAggregate &domain,
                                           const DomainAnalysis &analysis) {
	auto restriction = existing.GetJoin();
	if (!restriction || analysis.Get(*restriction->children[1]).shared_source) {
		return false;
	}
	auto &condition = existing.GetCondition(0);
	auto key = analysis.ReferenceIndex(condition.GetRHS(), *restriction->children[1]).GetIndex();
	vector<vector<unique_ptr<Expression>>> original_rows;
	if (!CopyExactFixedKeys(*restriction->children[1], key, condition.GetRHS().GetReturnType(), original_rows,
	                        analysis)) {
		return false;
	}
	expression_set_t original_keys;
	for (auto &row : original_rows) {
		original_keys.insert(*row[0]);
	}
	for (auto &row : domain.children[0]->Cast<LogicalExpressionGet>().expressions) {
		if (!original_keys.count(*row[0])) {
			return false;
		}
	}
	return true;
}

static optional<RelationStats> EstimateDomainProducer(LogicalAggregate &domain, const RelationStats &source,
                                                      DomainAnalysis &analysis) {
	auto rebound = RelationStatisticsHelper::RebindOutputStats(source, *domain.children[0]);
	if (!rebound) {
		return {};
	}
	auto &extractor = analysis.Statistics();
	auto result = RelationStatisticsHelper::ExtractAggregationStats(domain, *rebound, extractor);
	// Keep shared producer facts, but discard facts keyed by the temporary proposal.
	extractor.Invalidate(*domain.children[0]);
	return result;
}

//! Prices exact key domains against the same aggregate and its existing restriction.
struct AggregateDomainConsumer {
public:
	AggregateDomainConsumer(DomainAnalysis &analysis_p, LogicalAggregate &aggregate_p, ExpressionType comparison_p,
	                        JoinType join_type_p)
	    : analysis(analysis_p), aggregate(aggregate_p), existing(analysis, aggregate, comparison_p),
	      comparison(comparison_p), join_type(join_type_p) {
	}

public:
	DomainChoice ChooseExact(LogicalAggregate &domain, const RelationStats &keys, bool contains_demand,
	                         double input_rows, double reader_work) const {
		DomainCostModel costs(analysis, aggregate, input_rows, reader_work);
		DomainChoice best;
		if (contains_demand) {
			best = costs.ChooseRestriction(existing, domain, keys, DomainKeyContainment::EXACT);
			// Replacement applies these keys without retaining the redundant restriction.
			if (best.restriction == RestrictionAction::REPLACE &&
			    existing.GetCondition(0).GetComparisonType() == comparison) {
				return best;
			}
		}
		LogicalComparisonJoin restriction(JoinType::SEMI);
		restriction.conditions.emplace_back(aggregate.groups[0]->Copy(), DomainAggregate::GroupKey(domain), comparison);
		auto choice = best;
		choice.Consider(costs.ChooseInsertion(restriction, keys));
		if (choice.restriction == RestrictionAction::INSERT &&
		    (join_type == JoinType::SINGLE || !analysis.HasRuntimeFilterTargets(aggregate))) {
			return choice;
		}
		return best;
	}

	void Apply(Optimizer &optimizer, DomainProducer &producer);

public:
	//! Matched aggregate input and its consumer's key comparison.
	DomainAnalysis &analysis;
	LogicalAggregate &aggregate;
	DomainRestriction existing;
	ExpressionType comparison;
	JoinType join_type;
};

void AggregateDomainConsumer::Apply(Optimizer &optimizer, DomainProducer &producer) {
	switch (producer.choice.restriction) {
	case RestrictionAction::REMOVE:
		existing.Remove();
		return;
	case RestrictionAction::REPLACE:
		if (producer.kind == DomainProducerKind::SCAN_COPY) {
			auto parameters = optimizer.binder.GetParameters();
			LogicalOperatorDeepCopy copier(optimizer.binder, parameters ? parameters->GetParametersPtr() : nullptr);
			auto scan = copier.DeepCopy(*producer.scan.input);
			auto key = make_uniq<BoundColumnRefExpression>(aggregate.groups[0]->GetReturnType(),
			                                               scan->GetColumnBindings()[producer.scan.key]);
			producer.plan = CreateKeyDomain(optimizer, std::move(scan), std::move(key));
		}
		existing.Replace(producer.plan);
		return;
	case RestrictionAction::INSERT: {
		auto restriction = make_uniq<LogicalComparisonJoin>(JoinType::SEMI);
		restriction->conditions.emplace_back(aggregate.groups[0]->Copy(), DomainAggregate::GroupKey(*producer.plan),
		                                     comparison);
		restriction->children.push_back(std::move(aggregate.children[0]));
		restriction->children.push_back(std::move(producer.plan));
		restriction->ResolveOperatorTypesFromChildren();
		aggregate.children[0] = std::move(restriction);
		return;
	}
	default:
		throw InternalException("Cannot apply an unchanged aggregate domain");
	}
}

struct RuntimeDomainSource {
public:
	//! Existing CTE definition or a demand input that can be materialized for a second reader.
	LogicalOperator &input;
	optional_ptr<const LogicalMaterializedCTE> owner;
	idx_t key;
};

static optional<RuntimeDomainSource> FindRuntimeDomainSource(LogicalOperator &demand, idx_t demand_index,
                                                             const DomainAnalysis &analysis) {
	auto &input = analysis.Get(demand);
	auto key = analysis.KeySource(demand, demand_index);
	if (key && input.HasAllSourceRows()) {
		auto owner = analysis.FindMaterializedOwner(input.row_source->cte_index);
		// Statistics can make the original reader filterable after this pass.
		if (!owner || !analysis.Get(*input.row_source).can_change_readers) {
			return {};
		}
		return RuntimeDomainSource {*owner->children[0], owner, key->column_index.GetIndex()};
	}
	if (!input.can_change_readers) {
		return {};
	}
	return RuntimeDomainSource {demand, nullptr, demand_index};
}

static unique_ptr<LogicalAggregate> CreateReferenceDomain(Optimizer &optimizer, TableIndex owner,
                                                          const vector<LogicalType> &types, idx_t key_index,
                                                          const string &name) {
	auto reference = make_uniq<LogicalCTERef>(optimizer.binder.GenerateTableIndex(), owner, types,
	                                          AggregateRewriteHelper::GenerateColumnNames(name, types.size()));
	auto key = make_uniq<BoundColumnRefExpression>(types[key_index],
	                                               ColumnBinding(reference->table_index, ProjectionIndex(key_index)));
	return CreateKeyDomain(optimizer, std::move(reference), std::move(key));
}

static unique_ptr<DomainProducer> ChooseScanProducer(Optimizer &optimizer, AggregateDomainConsumer &consumer,
                                                     const RuntimeDomainSource &source) {
	auto scan = consumer.analysis.FindScanSource(*source.owner, source.key);
	if (!scan.input) {
		return nullptr;
	}
	// Price the scan with its own output statistics, without copying it or refining against another CTE.
	auto estimate = CreateReferenceDomain(optimizer, optimizer.binder.GenerateTableIndex(), (*scan.input)->types,
	                                      scan.key, "scan_domain");
	auto keys = EstimateDomainProducer(*estimate, *consumer.analysis.Stats(**scan.input), consumer.analysis);
	if (!keys) {
		return nullptr;
	}
	DomainCostModel costs(consumer.analysis, consumer.aggregate, scan.rows, scan.scan_rows);
	auto choice = costs.ChooseRestriction(consumer.existing, *estimate, *keys, DomainKeyContainment::SUPERSET);
	if (choice.IsKeep()) {
		return nullptr;
	}
	return make_uniq<DomainProducer>(consumer.analysis, scan, choice);
}

static unique_ptr<DomainProducer> ChooseRuntimeProducer(Optimizer &optimizer, AggregateDomainConsumer &consumer,
                                                        const RuntimeDomainSource &source,
                                                        const RelationStats &source_stats, bool contains_demand) {
	unique_ptr<DomainProducer> best;
	if (source.owner && contains_demand) {
		best = ChooseScanProducer(optimizer, consumer, source);
	}
	auto owner = source.owner ? source.owner->table_index : optimizer.binder.GenerateTableIndex();
	auto kind = source.owner ? DomainProducerKind::SOURCE_REFERENCE : DomainProducerKind::MATERIALIZED_DEMAND;
	auto domain = CreateReferenceDomain(optimizer, owner, source.input.types, source.key, "domain");
	auto keys = EstimateDomainProducer(*domain, source_stats, consumer.analysis);
	if (keys) {
		auto rows = source_stats.cardinality.GetDouble();
		auto reader_work = (source.owner ? 1 : 3) * rows * static_cast<double>(source.input.types.size());
		auto choice = consumer.ChooseExact(*domain, *keys, contains_demand, rows, reader_work);
		if (!choice.IsKeep() && (!best || choice.savings > best->choice.savings)) {
			best = make_uniq<DomainProducer>(consumer.analysis, kind, std::move(domain));
			best->choice = choice;
		}
	}
	return best;
}

static BindingReplacementGraph MaterializeRuntimeDomain(Optimizer &optimizer, const DomainAnalysis &analysis,
                                                        unique_ptr<LogicalOperator> &op, idx_t demand_side,
                                                        const LogicalCTERef &domain) {
	BindingReplacementGraph replacements;
	auto definition = std::move(op->children[demand_side]);
	auto &reference = op->children[demand_side];
	reference = make_uniq<LogicalCTERef>(optimizer.binder.GenerateTableIndex(), domain.cte_index, domain.chunk_types,
	                                     domain.bound_columns);
	reference->ResolveOperatorTypesFromChildren();
	ColumnBindingRewrite::ReplaceOutputBindings(reference, analysis.Bindings(*definition), replacements);
	ColumnBindingRewrite::ApplyToOperatorBindings(*op, replacements);
	auto cte_definition =
	    LogicalProjection::CreateIdentity(optimizer.binder.GenerateTableIndex(), std::move(definition));
	cte_definition->ResolveOperatorTypesFromChildren();
	op = make_uniq<LogicalMaterializedCTE>("domain_source", domain.cte_index, domain.chunk_types.size(),
	                                       std::move(cte_definition), std::move(op),
	                                       CTEMaterialize::CTE_MATERIALIZE_ALWAYS);
	op->ResolveOperatorTypesFromChildren();
	return replacements;
}

bool DuplicateEliminatedDomainOptimizer::TryOptimizeRuntimeDomain(unique_ptr<LogicalOperator> &op,
                                                                  LogicalAggregate &aggregate, idx_t aggregate_side,
                                                                  idx_t demand_index, ExpressionType comparison,
                                                                  BindingReplacementGraph &replacements) {
	auto &join = op->Cast<LogicalComparisonJoin>();
	auto &demand = *join.children[1 - aggregate_side];
	if (!analysis.Get(demand).visible_references || !analysis.Get(aggregate).visible_references) {
		return false;
	}
	auto source = FindRuntimeDomainSource(demand, demand_index, analysis);
	if (!source) {
		return false;
	}
	auto stats = analysis.Stats(source->input);
	if (!stats) {
		return false;
	}
	AggregateDomainConsumer consumer(analysis, aggregate, comparison, join.join_type);
	auto contains_demand = consumer.existing.ContainsDemand(demand, {demand_index});
	auto producer = ChooseRuntimeProducer(optimizer, consumer, *source, *stats, contains_demand);
	if (!producer) {
		return false;
	}
	optional_ptr<LogicalCTERef> new_reader;
	if (producer->kind == DomainProducerKind::MATERIALIZED_DEMAND &&
	    producer->choice.restriction != RestrictionAction::REMOVE) {
		new_reader = producer->plan->children[0]->Cast<LogicalCTERef>();
	}
	consumer.Apply(optimizer, *producer);
	if (new_reader) {
		replacements.Merge(MaterializeRuntimeDomain(optimizer, analysis, op, 1 - aggregate_side, *new_reader));
	}
	return true;
}

bool DuplicateEliminatedDomainOptimizer::TryOptimizeDomain(unique_ptr<LogicalOperator> &op, idx_t aggregate_side,
                                                           idx_t condition_index,
                                                           BindingReplacementGraph &replacements) {
	auto &join = op->Cast<LogicalComparisonJoin>();
	auto &condition = join.conditions[condition_index];
	auto &aggregate_key = aggregate_side == 0 ? condition.GetLHS() : condition.GetRHS();
	auto &demand_key = aggregate_side == 0 ? condition.GetRHS() : condition.GetLHS();
	auto aggregate_index = analysis.ReferenceIndex(aggregate_key, *join.children[aggregate_side]);
	auto demand_index = analysis.ReferenceIndex(demand_key, *join.children[1 - aggregate_side]);
	if (!aggregate_index.IsValid() || !demand_index.IsValid() ||
	    !aggregate_key.GetReturnType().EqualsIncludingCollation(demand_key.GetReturnType())) {
		return false;
	}
	auto match = DomainAggregate::Match(*join.children[aggregate_side], {aggregate_index.GetIndex()}, analysis);
	if (!match) {
		return false;
	}
	auto &aggregate = match->aggregate.get();
	vector<vector<unique_ptr<Expression>>> rows;
	if (!CopyFixedKeys(*join.children[1 - aggregate_side], demand_index.GetIndex(), demand_key.GetReturnType(), rows,
	                   analysis)) {
		auto changed = TryOptimizeRuntimeDomain(op, aggregate, aggregate_side, demand_index.GetIndex(),
		                                        condition.GetComparisonType(), replacements);
		if (changed) {
			analysis.InvalidateProjectionPath(*join.children[aggregate_side], aggregate);
		}
		return changed;
	}
	auto key_index = optimizer.binder.GenerateTableIndex();
	auto fixed =
	    make_uniq<LogicalExpressionGet>(key_index, vector<LogicalType> {demand_key.GetReturnType()}, std::move(rows));
	fixed->children.push_back(make_uniq<LogicalDummyScan>(optimizer.binder.GenerateTableIndex()));
	auto key_expression =
	    make_uniq<BoundColumnRefExpression>(demand_key.GetReturnType(), ColumnBinding(key_index, ProjectionIndex(0)));
	DomainProducer producer(analysis, DomainProducerKind::FIXED_KEYS,
	                        CreateKeyDomain(optimizer, std::move(fixed), std::move(key_expression)));
	analysis.Refresh(*producer.plan);
	auto stats = analysis.Stats(*producer.plan);
	if (!stats) {
		return false;
	}
	auto row_count = producer.plan->children[0]->Cast<LogicalExpressionGet>().expressions.size();
	AggregateDomainConsumer consumer(analysis, aggregate, condition.GetComparisonType(), join.join_type);
	auto contains_demand = FixedRestrictionContainsDemand(consumer.existing, *producer.plan, analysis);
	producer.choice = consumer.ChooseExact(*producer.plan, *stats, contains_demand, static_cast<double>(row_count), 0);
	if (producer.choice.IsKeep()) {
		return false;
	}
	consumer.Apply(optimizer, producer);
	analysis.InvalidateProjectionPath(*join.children[aggregate_side], aggregate);
	return true;
}

} // namespace duckdb
