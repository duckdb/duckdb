#include "duckdb/optimizer/duplicate_eliminated_domain/domain_analysis.hpp"
#include "duckdb/optimizer/duplicate_eliminated_domain/domain_aggregate.hpp"
#include "duckdb/optimizer/duplicate_eliminated_domain/domain_expression.hpp"
#include "duckdb/optimizer/duplicate_eliminated_domain/domain_cost_model.hpp"

#include "duckdb/common/reference_map.hpp"
#include "duckdb/function/cast/cast_function_set.hpp"
#include "duckdb/optimizer/expression_heuristics.hpp"
#include "duckdb/optimizer/join_filter_pushdown_optimizer.hpp"
#include "duckdb/optimizer/optimizer.hpp"
#include "duckdb/optimizer/relation_statistics/relation_statistics_helper.hpp"
#include "duckdb/planner/expression/bound_cast_expression.hpp"
#include "duckdb/planner/expression/bound_aggregate_expression.hpp"
#include "duckdb/storage/statistics/node_statistics.hpp"
#include "duckdb/storage/statistics/numeric_stats.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_comparison_expression.hpp"
#include "duckdb/planner/expression/bound_operator_expression.hpp"
#include "duckdb/planner/expression/expression_barrier.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"
#include "duckdb/planner/logical_operator_repeatability.hpp"
#include "duckdb/planner/operator/logical_aggregate.hpp"
#include "duckdb/planner/operator/logical_comparison_join.hpp"
#include "duckdb/planner/operator/logical_cteref.hpp"
#include "duckdb/planner/operator/logical_filter.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/operator/logical_materialized_cte.hpp"
#include "duckdb/planner/operator/logical_projection.hpp"
#include "duckdb/planner/operator/logical_recursive_cte.hpp"
#include "duckdb/planner/operator/logical_order.hpp"

#include <cmath>

#include "duckdb/planner/operator/logical_column_data_get.hpp"
#include "duckdb/planner/operator/logical_expression_get.hpp"
#include "duckdb/common/types/column/column_data_collection.hpp"
#include "duckdb/catalog/catalog_entry/duck_table_entry.hpp"
#include "duckdb/storage/data_table.hpp"
#include "duckdb/storage/table/table_index_list.hpp"

namespace duckdb {

DomainAnalysis::DomainAnalysis(ClientContext &context_p)
    : context(context_p), properties(DistinctnessPropagation::UNARY_OPERATORS, context_p),
      statistics(
          context_p, [this](LogicalOperator &op) { return Stats(op); },
          [this](TableIndex index) -> optional_ptr<LogicalOperator> {
	          auto owner = FindOwner(index);
	          return owner && owner->type == LogicalOperatorType::LOGICAL_MATERIALIZED_CTE ? owner->children[0].get()
	                                                                                       : nullptr;
          },
          properties) {
}

DomainAnalysis::~DomainAnalysis() = default;

void DomainAnalysis::Initialize(LogicalOperator &root) {
	vector<reference<LogicalOperator>> pending {root};
	while (!pending.empty()) {
		auto &op = pending.back().get();
		pending.pop_back();
		if (op.type == LogicalOperatorType::LOGICAL_CTE_REF) {
			registered_references.insert(op);
			reference_counts[op.Cast<LogicalCTERef>().cte_index]++;
		}
		for (auto &child : op.children) {
			pending.push_back(*child);
		}
	}
}

bool DomainAnalysis::RegisterOwner(LogicalCTE &cte) {
	auto entry = source_order.emplace(cte.table_index, source_order.size() + 1);
	if (entry.second && cte.type == LogicalOperatorType::LOGICAL_MATERIALIZED_CTE) {
		PublishKeys(cte.Cast<LogicalMaterializedCTE>());
	}
	return owners.emplace(cte.table_index, cte).second;
}

idx_t DomainAnalysis::ReferenceCount(TableIndex index) const {
	auto entry = reference_counts.find(index);
	return entry == reference_counts.end() ? 0 : entry->second;
}

bool DomainAnalysis::ReadsEarlierSources(LogicalOperator &op, TableIndex source) const {
	auto entry = source_order.find(source);
	return entry != source_order.end() && Get(op).latest_source < entry->second;
}

void DomainAnalysis::EnterChild(LogicalOperator &op, idx_t child_index) {
	if (child_index == 1 && (op.type == LogicalOperatorType::LOGICAL_MATERIALIZED_CTE ||
	                         op.type == LogicalOperatorType::LOGICAL_RECURSIVE_CTE)) {
		auto &cte = op.Cast<LogicalCTE>();
		RegisterOwner(cte);
	}
}

DomainScanSource DomainAnalysis::FindScanSource(const LogicalMaterializedCTE &owner, idx_t key) {
	auto entry = scan_sources.find(owner.table_index);
	if (entry == scan_sources.end()) {
		entry = scan_sources
		            .emplace(owner.table_index, make_uniq<DomainScanSourceFinder>(context, *this, owner.children[0]))
		            .first;
	}
	return entry->second->Find(key);
}

void DomainAnalysis::CaptureColumns(LogicalOperator &op, DomainInput &result) {
	vector<ColumnBinding> bindings;
	switch (op.type) {
	case LogicalOperatorType::LOGICAL_PROJECTION: {
		auto table = op.Cast<LogicalProjection>().table_index;
		for (idx_t index = 0; index < op.expressions.size(); index++) {
			auto column = DomainExpression::DirectColumn(*op.expressions[index]);
			if (column && ReferenceIndex(*column, *op.children[0], column->GetReturnType()).IsValid()) {
				origins.insert_or_assign(ColumnBinding(table, ProjectionIndex(index)),
				                         ResolveBinding(column->Binding()));
			}
		}
		bindings = op.GetColumnBindings();
		break;
	}
	case LogicalOperatorType::LOGICAL_FILTER: {
		auto &child = inputs.at(*op.children[0]);
		if (!child.layout) {
			return;
		}
		auto &map = op.Cast<LogicalFilter>().projection_map;
		if (map.empty()) {
			result.layout = child.layout;
			return;
		}
		bindings = child.layout->ProjectBindings(map);
		break;
	}
	case LogicalOperatorType::LOGICAL_COMPARISON_JOIN:
	case LogicalOperatorType::LOGICAL_CROSS_PRODUCT: {
		auto &left = inputs.at(*op.children[0]);
		auto &right = inputs.at(*op.children[1]);
		if (!left.layout || !right.layout) {
			return;
		}
		if (op.type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
			bindings =
			    op.Cast<LogicalComparisonJoin>().GetColumnBindings(left.layout->bindings, right.layout->bindings);
		} else {
			bindings = left.layout->bindings;
			bindings.insert(bindings.end(), right.layout->bindings.begin(), right.layout->bindings.end());
		}
		break;
	}
	case LogicalOperatorType::LOGICAL_MATERIALIZED_CTE:
		result.layout = inputs.at(*op.children[1]).layout;
		return;
	case LogicalOperatorType::LOGICAL_ORDER_BY: {
		auto &child = inputs.at(*op.children[0]);
		if (!child.layout) {
			return;
		}
		bindings = child.layout->ProjectBindings(op.Cast<LogicalOrder>().projection_map);
		break;
	}
	case LogicalOperatorType::LOGICAL_LIMIT:
	case LogicalOperatorType::LOGICAL_TOP_N:
	case LogicalOperatorType::LOGICAL_SAMPLE:
		result.layout = inputs.at(*op.children[0]).layout;
		return;
	case LogicalOperatorType::LOGICAL_CTE_REF:
	case LogicalOperatorType::LOGICAL_GET:
	case LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY:
	case LogicalOperatorType::LOGICAL_UNION:
	case LogicalOperatorType::LOGICAL_INTERSECT:
	case LogicalOperatorType::LOGICAL_EXCEPT:
	case LogicalOperatorType::LOGICAL_RECURSIVE_CTE:
	case LogicalOperatorType::LOGICAL_EXPRESSION_GET:
	case LogicalOperatorType::LOGICAL_CHUNK_GET:
	case LogicalOperatorType::LOGICAL_DUMMY_SCAN:
	case LogicalOperatorType::LOGICAL_EMPTY_RESULT:
		bindings = op.GetColumnBindings();
		break;
	default:
		return;
	}
	result.layout = make_shared_ptr<ColumnBindingLayout>(std::move(bindings), "domain input",
	                                                     ColumnBindingLayout::DuplicatePosition::FIRST);
}

void DomainAnalysis::SummarizeSafety(LogicalOperator &op, DomainInput &result) {
	result.safe = !op.HasLocalSideEffects();
	result.can_change_readers = result.safe;
	result.repeatable = ClassifyLogicalOperatorLocalRepeatability(op) == LogicalOperatorRepeatability::REPEATABLE;
	switch (op.type) {
	case LogicalOperatorType::LOGICAL_GET:
	case LogicalOperatorType::LOGICAL_PROJECTION:
	case LogicalOperatorType::LOGICAL_FILTER:
	case LogicalOperatorType::LOGICAL_CTE_REF:
	case LogicalOperatorType::LOGICAL_CROSS_PRODUCT:
	case LogicalOperatorType::LOGICAL_DUMMY_SCAN:
	case LogicalOperatorType::LOGICAL_EMPTY_RESULT:
		break;
	case LogicalOperatorType::LOGICAL_COMPARISON_JOIN:
		result.safe &= op.Cast<LogicalComparisonJoin>().join_type != JoinType::SINGLE;
		break;
	default:
		result.safe = false;
		break;
	}
	LogicalOperatorVisitor::EnumerateExpressions(op, [&](const unique_ptr<Expression> *expression) {
		auto safe = DomainExpression::IsSafe(**expression);
		result.safe &= safe;
		result.can_change_readers &= safe;
	});
	if (op.type == LogicalOperatorType::LOGICAL_GET) {
		auto &get = op.Cast<LogicalGet>();
		// Scan predicates are not included in EnumerateExpressions.
		result.safe &= get.GetTable() && get.children.empty();
		get.table_filters.VisitFilters([&](const TableFilter &filter, array_ptr<const ProjectionIndex>) {
			auto &expression = *ExpressionFilter::GetExpressionFilter(filter, "DomainAnalysis").expr;
			auto safe = DomainExpression::IsSafe(expression);
			result.can_change_readers &= safe;
			result.safe &= safe;
		});
	}
	for (auto &child : op.children) {
		auto &child_input = inputs.at(*child);
		result.safe &= child_input.safe;
		result.repeatable &= child_input.repeatable;
		result.can_change_readers &= child_input.can_change_readers;
	}
	result.can_change_readers &= result.repeatable;
	if (op.type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
		result.can_change_readers &= op.Cast<LogicalComparisonJoin>().join_type != JoinType::SINGLE;
	}
}

void DomainAnalysis::SummarizeSources(LogicalOperator &op, DomainInput &result) {
	for (auto &child : op.children) {
		auto &input = Get(*child);
		result.visible_references &= input.visible_references;
		result.shared_source |= input.shared_source;
		result.latest_source = MaxValue(result.latest_source, input.latest_source);
		result.indexed_scan_work += input.indexed_scan_work;
		result.reference_count += input.reference_count;
		if (input.single_reference) {
			result.single_reference = input.single_reference;
		}
	}
	if (result.reference_count != 1) {
		result.single_reference = nullptr;
	}
}

void DomainAnalysis::SummarizeReference(LogicalCTERef &ref, DomainInput &result) {
	result.row_source = ref;
	result.single_reference = ref;
	result.reference_count = 1;
	if (registered_references.insert(ref).second) {
		reference_counts[ref.cte_index]++;
	}
	auto order = source_order.find(ref.cte_index);
	result.latest_source = order == source_order.end() ? NumericLimits<idx_t>::Maximum() : order->second;
	result.shared_source = true;
	result.visible_references = !ref.is_recurring && !ref.correlated_columns && FindMaterializedOwner(ref.cte_index);
	result.source_rows = DomainSourceRows::DIRECT;
	auto owner = owners.find(ref.cte_index);
	if (owner != owners.end()) {
		auto &cte = owner->second.get();
		if (cte.type == LogicalOperatorType::LOGICAL_RECURSIVE_CTE) {
			result.latest_source = NumericLimits<idx_t>::Maximum();
		}
		auto &definition = inputs.at(*cte.children[0]);
		result.repeatable = definition.repeatable;
		result.safe &= definition.safe;
		result.can_change_readers &= definition.can_change_readers && result.visible_references;
		if (cte.type == LogicalOperatorType::LOGICAL_MATERIALIZED_CTE) {
			if (definition.domain) {
				result.domain.emplace(definition.domain->aggregate, DomainProduction::SHARED);
			}
			if (definition.layout && definition.layout->bindings.size() == ref.chunk_types.size()) {
				for (idx_t index = 0; index < ref.chunk_types.size(); index++) {
					auto binding = ColumnBinding(ref.table_index, ProjectionIndex(index));
					auto source = definition.layout->bindings[index];
					if (result.domain) {
						origins.insert_or_assign(binding, ResolveBinding(source));
					}
				}
			} else {
				result.domain.reset();
			}
		}
	} else {
		result.safe = false;
		result.can_change_readers = false;
	}
}

void DomainAnalysis::SummarizeDomain(LogicalAggregate &aggregate, DomainInput &result) {
	auto &child = inputs.at(*aggregate.children[0]);
	if (!DomainAggregate::HasSimpleGrouping(aggregate)) {
		return;
	}
	result.row_source = child.row_source;
	result.source_rows = child.HasAllSourceRows() ? DomainSourceRows::COMPLETE : DomainSourceRows::FILTERED;
	if (!child.row_source || !child.IsDirectSource() || !aggregate.expressions.empty()) {
		return;
	}
	for (auto &group : aggregate.groups) {
		auto column = DomainExpression::DirectColumn(*group);
		if (!column || ResolveBinding(column->Binding()).table_index != child.row_source->table_index) {
			return;
		}
	}
	result.domain.emplace(aggregate, DomainProduction::INLINE);
}

void DomainAnalysis::SummarizePassthrough(LogicalOperator &op, DomainInput &result) {
	auto &child = inputs.at(*op.children[0]);
	result.row_source = child.row_source;
	result.source_rows =
	    op.type == LogicalOperatorType::LOGICAL_FILTER ? DomainSourceRows::FILTERED : child.source_rows;
	if (op.type != LogicalOperatorType::LOGICAL_PROJECTION) {
		return;
	}
	result.domain = child.domain;
	for (auto &expression : op.expressions) {
		if (!DomainExpression::DirectColumn(*expression)) {
			result.domain.reset();
			if (result.IsDirectSource() && expression->GetExpressionClass() != ExpressionClass::BOUND_CONSTANT) {
				result.source_rows = DomainSourceRows::COMPLETE;
			}
		}
	}
}

static bool DomainScanHasIndex(LogicalGet &get) {
	auto table = get.GetTable();
	if (!table || !table->IsDuckTable()) {
		return false;
	}
	auto &storage = table->Cast<DuckTableEntry>().GetStorage();
	for (auto &index : storage.GetDataTableInfo()->GetIndexes().GetStorageInfo()) {
		// Compound index scans are not supported.
		if (index.column_set.size() == 1) {
			return true;
		}
	}
	return false;
}

void DomainAnalysis::Summarize(LogicalOperator &op) {
	DomainInput result;
	SummarizeSafety(op, result);
	SummarizeSources(op, result);
	if (op.type == LogicalOperatorType::LOGICAL_CTE_REF) {
		SummarizeReference(op.Cast<LogicalCTERef>(), result);
	} else if (op.type == LogicalOperatorType::LOGICAL_PROJECTION || op.type == LogicalOperatorType::LOGICAL_FILTER) {
		SummarizePassthrough(op, result);
	} else if (op.type == LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
		SummarizeDomain(op.Cast<LogicalAggregate>(), result);
	}
	CaptureColumns(op, result);
	CaptureKeys(op, result);
	properties.GetUniqueSets(op);
	auto stats = EstimateStats(op, result);
	if (stats) {
		result.maximum_rows = stats->max_cardinality;
		result.stats = make_shared_ptr<RelationStats>(std::move(*stats));
		if (op.type == LogicalOperatorType::LOGICAL_GET && DomainScanHasIndex(op.Cast<LogicalGet>())) {
			result.indexed_scan_work += result.stats->cardinality.GetDouble();
		}
		if (op.type == LogicalOperatorType::LOGICAL_CTE_REF) {
			result.key_production_work =
			    result.stats->cardinality.GetDouble() * static_cast<double>(result.stats->columns.size());
		} else if (op.type == LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
			auto &child = inputs.at(*op.children[0]);
			if (child.stats) {
				result.key_production_work =
				    DomainCostModel::EstimateDomainProductionWork(child.stats->cardinality.GetDouble(),
				                                                  result.stats->cardinality.GetDouble()) +
				    child.key_production_work;
			}
		}
	}
	if (op.type == LogicalOperatorType::LOGICAL_PROJECTION) {
		result.key_production_work = inputs.at(*op.children[0]).key_production_work;
	}
	SummarizeStructure(op, result);
	CaptureBounds(op, result);
	inputs.insert_or_assign(op, std::move(result));
}

optional_ptr<const RelationStats> DomainAnalysis::Stats(const LogicalOperator &op) const {
	auto entry = inputs.find(op);
	return entry == inputs.end() ? nullptr : entry->second.stats.get();
}

RelationStatsExtractor &DomainAnalysis::Statistics() {
	return statistics;
}

optional<RelationStats> DomainAnalysis::EstimateStats(LogicalOperator &op, DomainInput &input_layout) {
	static constexpr idx_t MAX_ESTIMATION_NODES = 64;
	for (auto &child : op.children) {
		input_layout.estimation_nodes =
		    MinValue(MAX_ESTIMATION_NODES + 1, input_layout.estimation_nodes + Get(*child).estimation_nodes);
	}
	input_layout.join_region = op.type == LogicalOperatorType::LOGICAL_CROSS_PRODUCT ||
	                           (op.type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN &&
	                            (op.Cast<LogicalComparisonJoin>().join_type == JoinType::INNER ||
	                             op.Cast<LogicalComparisonJoin>().join_type == JoinType::LEFT)) ||
	                           (op.type == LogicalOperatorType::LOGICAL_FILTER && Get(*op.children[0]).join_region);
	if (!input_layout.layout) {
		return {};
	}
	if (input_layout.join_region) {
		// Do not substitute generic join estimates when a region exceeds the work budget.
		if (input_layout.estimation_nodes > MAX_ESTIMATION_NODES) {
			return {};
		}
		auto stats = statistics.ExtractJoinStats(op);
		if (stats) {
			return stats;
		}
		// Retain operator-specific estimates for boundaries the join model cannot represent.
	}
	if (op.type == LogicalOperatorType::LOGICAL_CTE_REF) {
		auto &reference = op.Cast<LogicalCTERef>();
		auto owner = FindOwner(reference.cte_index);
		if (!owner || reference.is_recurring || reference.correlated_columns) {
			return {};
		}
		auto input = Stats(*owner->children[0]);
		if (!input) {
			return {};
		}
		if (owner->type == LogicalOperatorType::LOGICAL_RECURSIVE_CTE) {
			auto frontier = RelationStatisticsHelper::RecursiveReferenceStats(*input, input->cardinality);
			return RelationStatisticsHelper::RebindOutputStats(frontier, op);
		}
		return RelationStatisticsHelper::RebindOutputStats(*input, op);
	}
	if (op.type == LogicalOperatorType::LOGICAL_MATERIALIZED_CTE) {
		auto input = Stats(*op.children[1]);
		return input ? RelationStatisticsHelper::ProjectOutputStats(*input, input_layout.layout->bindings)
		             : optional<RelationStats>();
	}
	if (op.type == LogicalOperatorType::LOGICAL_RECURSIVE_CTE) {
		return {};
	}
	vector<reference<const RelationStats>> children;
	for (auto &child : op.children) {
		auto stats = Stats(*child);
		if (!stats) {
			return {};
		}
		children.push_back(*stats);
	}
	if (op.type == LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
		return RelationStatisticsHelper::ExtractAggregationStats(op.Cast<LogicalAggregate>(), children[0], statistics);
	}
	return RelationStatisticsHelper::ExtractOperatorStats(op, context, children, input_layout.layout->bindings);
}

void DomainAnalysis::EnterOperator(LogicalOperator &op) {
	// a trampoline evaluates its branches once per wave, like a recursive member per iteration
	if (op.type == LogicalOperatorType::LOGICAL_RECURSIVE_CTE || op.type == LogicalOperatorType::LOGICAL_TRAMPOLINE) {
		recursive_depth++;
	}
}

void DomainAnalysis::LeaveOperator(LogicalOperator &op) {
	if (op.type == LogicalOperatorType::LOGICAL_MATERIALIZED_CTE ||
	    op.type == LogicalOperatorType::LOGICAL_RECURSIVE_CTE) {
		owners.erase(op.Cast<LogicalCTE>().table_index);
		scan_sources.erase(op.Cast<LogicalCTE>().table_index);
	}
	if (op.type == LogicalOperatorType::LOGICAL_RECURSIVE_CTE || op.type == LogicalOperatorType::LOGICAL_TRAMPOLINE) {
		D_ASSERT(recursive_depth > 0);
		recursive_depth--;
	}
}

bool DomainAnalysis::InRecursiveScope() const {
	return recursive_depth != 0;
}

optional_ptr<LogicalCTE> DomainAnalysis::FindOwner(TableIndex index) const {
	auto entry = owners.find(index);
	return entry == owners.end() ? nullptr : optional_ptr<LogicalCTE>(entry->second.get());
}

optional_ptr<const LogicalMaterializedCTE> DomainAnalysis::FindMaterializedOwner(TableIndex index) const {
	auto owner = FindOwner(index);
	return owner && owner->type == LogicalOperatorType::LOGICAL_MATERIALIZED_CTE
	           ? &owner->Cast<LogicalMaterializedCTE>()
	           : nullptr;
}

const DomainInput &DomainAnalysis::Get(const LogicalOperator &op) const {
	return inputs.at(op);
}

ColumnBinding DomainAnalysis::ResolveBinding(ColumnBinding binding) const {
	auto entry = origins.find(binding);
	return entry == origins.end() ? binding : entry->second;
}

void DomainAnalysis::CaptureKeys(LogicalOperator &op, const DomainInput &input) {
	if (op.type == LogicalOperatorType::LOGICAL_CTE_REF) {
		if (!input.visible_references) {
			return;
		}
		auto &ref = op.Cast<LogicalCTERef>();
		for (idx_t index = 0; index < ref.chunk_types.size(); index++) {
			lineage.SetSource(ColumnBinding(ref.table_index, ProjectionIndex(index)),
			                  ColumnBinding(ref.cte_index, ProjectionIndex(index)));
		}
		return;
	}
	if (!input.row_source || !input.layout || !Get(*input.row_source).visible_references) {
		return;
	}
	if (op.type != LogicalOperatorType::LOGICAL_PROJECTION &&
	    op.type != LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
		return;
	}
	auto &expressions =
	    op.type == LogicalOperatorType::LOGICAL_PROJECTION ? op.expressions : op.Cast<LogicalAggregate>().groups;
	for (idx_t index = 0; index < expressions.size(); index++) {
		auto child_key = ReferenceIndex(*expressions[index], *op.children[0], op.types[index]);
		if (!child_key.IsValid()) {
			continue;
		}
		auto source = KeySource(*op.children[0], child_key.GetIndex());
		if (source) {
			lineage.SetSource(input.layout->bindings[index], *source);
		}
	}
}

optional<ColumnBinding> DomainAnalysis::KeySource(LogicalOperator &op, idx_t key) const {
	auto &input = Get(op);
	if (!input.row_source || key >= Bindings(op).size()) {
		return {};
	}
	auto source = lineage.Source(Bindings(op)[key]);
	return source && source->table_index == input.row_source->cte_index ? source : optional<ColumnBinding>();
}

void DomainAnalysis::PublishKeys(LogicalMaterializedCTE &cte) {
	auto &definition = *cte.children[0];
	auto &input = Get(definition);
	vector<optional<ColumnBinding>> sources;
	for (idx_t index = 0; index < definition.types.size(); index++) {
		sources.push_back(KeySource(definition, index));
	}
	lineage.Publish(cte.table_index,
	                input.row_source ? optional<TableIndex>(input.row_source->cte_index) : optional<TableIndex>(),
	                !input.HasAllSourceRows(), sources);
}

bool DomainAnalysis::ContainsKeys(LogicalOperator &original, const vector<idx_t> &original_keys,
                                  LogicalOperator &demand, const vector<idx_t> &demand_keys) const {
	auto &input = Get(original);
	if (!input.row_source || !input.HasAllSourceRows() || original_keys.empty() ||
	    original_keys.size() != demand_keys.size()) {
		return false;
	}
	vector<ColumnBinding> originals, demands;
	for (idx_t index = 0; index < original_keys.size(); index++) {
		auto original_key = KeySource(original, original_keys[index]);
		auto demand_key = KeySource(demand, demand_keys[index]);
		if (!original_key || !demand_key ||
		    !original.types[original_keys[index]].EqualsIncludingCollation(demand.types[demand_keys[index]])) {
			return false;
		}
		originals.push_back(*original_key);
		demands.push_back(*demand_key);
	}
	return lineage.Contains(input.row_source->cte_index, originals, demands);
}

const vector<ColumnBinding> &DomainAnalysis::Bindings(LogicalOperator &op) const {
	auto &input = Get(op);
	return input.layout ? input.layout->bindings : empty_bindings;
}

optional_idx DomainAnalysis::BindingIndex(LogicalOperator &op, ColumnBinding binding) const {
	auto &input = Get(op);
	if (!input.layout) {
		return {};
	}
	auto entry = input.layout->positions.find(binding);
	return entry == input.layout->positions.end() ? optional_idx() : optional_idx(entry->second);
}

bool DomainAnalysis::IsDistinctOn(LogicalOperator &op, const column_binding_set_t &keys) {
	return properties.IsDistinctOn(op, keys);
}

optional_idx DomainAnalysis::ReferenceIndex(const Expression &expression, LogicalOperator &op) const {
	auto column = DomainExpression::DirectColumn(expression);
	return column ? BindingIndex(op, column->Binding()) : optional_idx();
}

optional_idx DomainAnalysis::ReferenceIndex(const Expression &expression, LogicalOperator &op,
                                            const LogicalType &type) const {
	auto index = ReferenceIndex(expression, op);
	return index.IsValid() && expression.GetReturnType().EqualsIncludingCollation(type) &&
	               op.types[index.GetIndex()].EqualsIncludingCollation(type)
	           ? index
	           : optional_idx();
}

bool DomainAnalysis::HasRuntimeFilterTargets(LogicalAggregate &aggregate) {
	if (!filter_targets) {
		filter_targets = make_uniq<JoinFilterTargetCache>();
	}
	return filter_targets->HasTargets(aggregate);
}

void DomainAnalysis::Invalidate(LogicalOperator &op) {
	auto entry = inputs.find(op);
	if (entry != inputs.end() && entry->second.layout &&
	    (op.type == LogicalOperatorType::LOGICAL_PROJECTION || op.type == LogicalOperatorType::LOGICAL_CTE_REF ||
	     op.type == LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY)) {
		for (auto &binding : entry->second.layout->bindings) {
			origins.erase(binding);
			lineage.RemoveSource(binding);
			value_bounds.erase(binding);
		}
	}
	inputs.erase(op);
	statistics.Invalidate(op);
	if (filter_targets) {
		filter_targets->Invalidate(op);
	}
}

void DomainAnalysis::Refresh(LogicalOperator &op) {
	struct Frame {
		explicit Frame(LogicalOperator &op_p) : op(op_p) {
		}
		reference<LogicalOperator> op;
		idx_t child = 0;
		bool owns_scope = false;
	};
	vector<Frame> stack;
	stack.emplace_back(op);
	while (!stack.empty()) {
		auto &frame = stack.back();
		auto &node = frame.op.get();
		if (inputs.find(node) != inputs.end()) {
			stack.pop_back();
			continue;
		}
		if (frame.child < node.children.size()) {
			if (frame.child == 1 && node.type == LogicalOperatorType::LOGICAL_MATERIALIZED_CTE) {
				auto &cte = node.Cast<LogicalMaterializedCTE>();
				frame.owns_scope = RegisterOwner(cte);
			}
			stack.emplace_back(*node.children[frame.child++]);
			continue;
		}
		Summarize(node);
		if (frame.owns_scope) {
			owners.erase(node.Cast<LogicalMaterializedCTE>().table_index);
		}
		stack.pop_back();
	}
}

void DomainAnalysis::InvalidateProjectionPath(LogicalOperator &root, LogicalOperator &target) {
	optional_ptr<LogicalOperator> current = root;
	while (current.get() != &target) {
		D_ASSERT(current->type == LogicalOperatorType::LOGICAL_PROJECTION);
		Invalidate(*current);
		current = *current->children[0];
	}
	Invalidate(target);
}

void DomainAnalysis::RemoveSubtree(LogicalOperator &op) {
	vector<reference<LogicalOperator>> pending {op};
	while (!pending.empty()) {
		auto &node = pending.back().get();
		pending.pop_back();
		if (registered_references.erase(node)) {
			auto &count = reference_counts.at(node.Cast<LogicalCTERef>().cte_index);
			D_ASSERT(count > 0);
			count--;
		}
		Invalidate(node);
		for (auto &child : node.children) {
			if (!child) {
				continue;
			}
			pending.push_back(*child);
		}
	}
}

unique_ptr<BaseStatistics> DomainAnalysis::ExpressionBounds(const Expression &expression) const {
	auto column = DomainExpression::DirectColumn(expression);
	if (column) {
		auto entry = value_bounds.find(column->Binding());
		if (entry != value_bounds.end()) {
			return entry->second->Copy().ToUnique();
		}
	}
	auto &type = expression.GetReturnType();
	if (type.id() != LogicalTypeId::DECIMAL || BaseStatistics::GetStatsType(type) != StatisticsType::NUMERIC_STATS) {
		return nullptr;
	}
	auto stats = NumericStats::CreateUnknown(type).ToUnique();
	NumericStats::SetMin(*stats, Value::MinimumValue(type));
	NumericStats::SetMax(*stats, Value::MaximumValue(type));
	return stats;
}

void DomainAnalysis::CaptureBounds(LogicalOperator &op, DomainInput &result) {
	if (!result.layout) {
		return;
	}
	auto remember = [&](ColumnBinding binding, unique_ptr<BaseStatistics> bounds) {
		if (bounds) {
			value_bounds.insert_or_assign(binding, std::move(bounds));
		}
	};
	if (op.type == LogicalOperatorType::LOGICAL_PROJECTION) {
		for (idx_t index = 0; index < op.expressions.size(); index++) {
			remember(result.layout->bindings[index], ExpressionBounds(*op.expressions[index]));
		}
	} else if (op.type == LogicalOperatorType::LOGICAL_CTE_REF) {
		auto &ref = op.Cast<LogicalCTERef>();
		auto owner = FindMaterializedOwner(ref.cte_index);
		if (!owner || ref.correlated_columns || ref.is_recurring) {
			return;
		}
		auto &bindings = Bindings(*owner->children[0]);
		if (bindings.size() != result.layout->bindings.size()) {
			return;
		}
		for (idx_t index = 0; index < bindings.size(); index++) {
			auto entry = value_bounds.find(bindings[index]);
			if (entry != value_bounds.end()) {
				remember(result.layout->bindings[index], entry->second->Copy().ToUnique());
			}
		}
	} else if (op.type == LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
		auto &aggregate = op.Cast<LogicalAggregate>();
		if (aggregate.grouping_sets.size() > 1 || !aggregate.grouping_functions.empty()) {
			return;
		}
		for (idx_t index = 0; index < aggregate.groups.size(); index++) {
			remember(ColumnBinding(aggregate.group_index, ProjectionIndex(index)),
			         ExpressionBounds(*aggregate.groups[index]));
		}
		result.aggregate_can_expand = true;
		for (idx_t index = 0; index < aggregate.expressions.size(); index++) {
			auto copy = aggregate.expressions[index]->Copy();
			unique_ptr<BaseStatistics> bounds;
			auto maximum = Get(*op.children[0]).maximum_rows;
			if (copy->GetExpressionClass() == ExpressionClass::BOUND_AGGREGATE && maximum.IsValid()) {
				auto &bound = copy->Cast<BoundAggregateExpression>();
				if (bound.Function().HasStatisticsCallback()) {
					vector<BaseStatistics> children;
					for (auto &child : bound.GetChildren()) {
						auto stats = ExpressionBounds(*child);
						children.push_back(stats ? stats->Copy()
						                         : BaseStatistics::CreateUnknown(child->GetReturnType()));
					}
					NodeStatistics rows(maximum.GetIndex(), maximum.GetIndex());
					AggregateStatisticsInput statistics(bound.BindInfoMutable(), children, &rows);
					bounds = bound.Function().GetCallbacks().GetStatisticsCallback()(context, bound, statistics);
				}
			}
			result.aggregate_can_expand &= !copy->CanThrow();
			if (!copy->CanThrow()) {
				remember(ColumnBinding(aggregate.aggregate_index, ProjectionIndex(index)), std::move(bounds));
			}
		}
	}
}

void DomainAnalysis::SummarizeStructure(LogicalOperator &op, DomainInput &result) {
	switch (op.type) {
	case LogicalOperatorType::LOGICAL_DUMMY_SCAN:
		result.fixed_rows = 1;
		break;
	case LogicalOperatorType::LOGICAL_EMPTY_RESULT:
		result.fixed_rows = 0;
		break;
	case LogicalOperatorType::LOGICAL_CHUNK_GET: {
		auto &get = op.Cast<LogicalColumnDataGet>();
		if (get.collection.get_owned_unique()) {
			result.fixed_rows = get.collection->Count();
		}
		break;
	}
	case LogicalOperatorType::LOGICAL_EXPRESSION_GET:
		if (op.children.size() == 1 && op.children[0]->type == LogicalOperatorType::LOGICAL_DUMMY_SCAN) {
			result.fixed_rows = op.Cast<LogicalExpressionGet>().expressions.size();
		}
		break;
	case LogicalOperatorType::LOGICAL_GET:
		if (op.children.empty() && op.Cast<LogicalGet>().GetTable()) {
			result.closed_scan = op.Cast<LogicalGet>();
		}
		break;
	case LogicalOperatorType::LOGICAL_PROJECTION:
	case LogicalOperatorType::LOGICAL_FILTER: {
		auto &child = inputs.at(*op.children[0]);
		result.fixed_rows = child.fixed_rows;
		result.maximum_rows = child.maximum_rows;
		result.closed_scan = child.closed_scan;
		if (op.type == LogicalOperatorType::LOGICAL_PROJECTION) {
			bool safe_projection = true;
			for (auto &expression : op.expressions) {
				safe_projection &= !expression->CanThrow() && !expression->IsVolatile();
			}
			if (safe_projection) {
				result.aggregate = child.aggregate;
			}
		}
		break;
	}
	case LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY: {
		auto &aggregate = op.Cast<LogicalAggregate>();
		result.aggregate = aggregate;
		if (aggregate.groups.empty() && aggregate.grouping_sets.size() <= 1) {
			result.maximum_rows = 1;
		} else if (!aggregate.groups.empty() && aggregate.grouping_functions.empty() &&
		           (aggregate.grouping_sets.empty() ||
		            (aggregate.grouping_sets.size() == 1 &&
		             aggregate.grouping_sets[0].size() == aggregate.groups.size()))) {
			result.maximum_rows = inputs.at(*op.children[0]).maximum_rows;
		}
		if (aggregate.grouping_sets.size() == 1 && !aggregate.grouping_sets[0].empty()) {
			result.fixed_rows = inputs.at(*op.children[0]).fixed_rows;
		}
		break;
	}
	case LogicalOperatorType::LOGICAL_COMPARISON_JOIN:
	case LogicalOperatorType::LOGICAL_CROSS_PRODUCT: {
		auto &left = inputs.at(*op.children[0]);
		auto &right = inputs.at(*op.children[1]);
		auto type = op.type == LogicalOperatorType::LOGICAL_CROSS_PRODUCT ? JoinType::INNER
		                                                                  : op.Cast<LogicalComparisonJoin>().join_type;
		if (type == JoinType::SEMI || type == JoinType::ANTI) {
			result.maximum_rows = left.maximum_rows;
		} else if (type == JoinType::INNER) {
			result.maximum_rows =
			    RelationStatisticsHelper::MultiplyCardinalityBounds(left.maximum_rows, right.maximum_rows);
		}
		break;
	}
	case LogicalOperatorType::LOGICAL_MATERIALIZED_CTE:
		result.shared_source = true;
		break;
	default:
		break;
	}
	if (!result.maximum_rows.IsValid()) {
		result.maximum_rows = result.fixed_rows;
	}
}

} // namespace duckdb
