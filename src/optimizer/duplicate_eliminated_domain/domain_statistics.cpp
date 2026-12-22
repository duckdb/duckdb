#include "duckdb/optimizer/duplicate_eliminated_domain/domain_statistics.hpp"
#include "duckdb/function/aggregate_state.hpp"
#include "duckdb/optimizer/duplicate_eliminated_domain/domain_analysis.hpp"
#include "duckdb/optimizer/duplicate_eliminated_domain/domain_cost_model.hpp"
#include "duckdb/optimizer/duplicate_eliminated_domain/domain_expression.hpp"
#include "duckdb/optimizer/relation_statistics/relation_statistics_helper.hpp"
#include "duckdb/catalog/catalog_entry/duck_table_entry.hpp"
#include "duckdb/planner/expression/bound_aggregate_expression.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/operator/logical_aggregate.hpp"
#include "duckdb/planner/operator/logical_comparison_join.hpp"
#include "duckdb/planner/operator/logical_cteref.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/operator/logical_materialized_cte.hpp"
#include "duckdb/storage/data_table.hpp"
#include "duckdb/storage/table/table_index_list.hpp"
#include "duckdb/storage/statistics/node_statistics.hpp"
#include "duckdb/storage/statistics/numeric_stats.hpp"

namespace duckdb {

static constexpr idx_t MAX_ESTIMATION_NODES = 64;

DomainStatistics::DomainStatistics(ClientContext &context_p, const DomainAnalysis &analysis_p,
                                   RelationStatsExtractor &statistics_p)
    : context(context_p), analysis(analysis_p), statistics(statistics_p) {
}

DomainStatistics::~DomainStatistics() = default;

void DomainStatistics::Register(LogicalOperator &op, DomainInput &input, optional_ptr<LogicalCTE> owner) {
	for (auto &child : op.children) {
		input.estimation_nodes =
		    MinValue(MAX_ESTIMATION_NODES + 1, input.estimation_nodes + analysis.Get(*child).estimation_nodes);
	}
	input.join_region = op.type == LogicalOperatorType::LOGICAL_CROSS_PRODUCT ||
	                    (op.type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN &&
	                     (op.Cast<LogicalComparisonJoin>().join_type == JoinType::INNER ||
	                      op.Cast<LogicalComparisonJoin>().join_type == JoinType::LEFT)) ||
	                    (op.type == LogicalOperatorType::LOGICAL_FILTER && analysis.Get(*op.children[0]).join_region);
	entries.insert_or_assign(op, Entry(op, owner));
}

optional_ptr<DomainStatistics::Entry> DomainStatistics::Dependency(Entry &entry, idx_t index) {
	auto &op = entry.op.get();
	optional_ptr<LogicalOperator> dependency;
	if (index < op.children.size()) {
		dependency = *op.children[index];
	} else if (entry.owner) {
		dependency = *entry.owner->children[0];
	}
	if (!dependency) {
		return nullptr;
	}
	auto found = entries.find(*dependency);
	return found == entries.end() ? nullptr : &found->second;
}

const DomainStatistics::Estimate &DomainStatistics::Get(const LogicalOperator &op) {
	auto found = entries.find(op);
	if (found == entries.end() || found->second.state == Evaluation::ACTIVE) {
		return unavailable;
	}
	auto &root = found->second;
	if (root.state == Evaluation::COMPLETE) {
		return root.estimate;
	}
	struct Frame {
		explicit Frame(Entry &entry_p) : entry(entry_p) {
		}
		reference<Entry> entry;
		idx_t child = 0;
	};
	vector<Frame> stack;
	root.state = Evaluation::ACTIVE;
	stack.emplace_back(root);
	while (!stack.empty()) {
		auto &frame = stack.back();
		auto &entry = frame.entry.get();
		auto count = entry.op.get().children.size() + (entry.owner ? 1 : 0);
		if (frame.child < count) {
			auto dependency = Dependency(entry, frame.child++);
			if (dependency && dependency->state == Evaluation::UNREQUESTED) {
				dependency->state = Evaluation::ACTIVE;
				stack.emplace_back(*dependency);
			}
			continue;
		}
		Evaluate(entry);
		entry.state = Evaluation::COMPLETE;
		stack.pop_back();
	}
	return root.estimate;
}

optional_ptr<LogicalOperator> DomainStatistics::Definition(const LogicalCTERef &reference) const {
	auto found = entries.find(reference);
	if (found != entries.end()) {
		auto owner = found->second.owner;
		return owner && owner->type == LogicalOperatorType::LOGICAL_MATERIALIZED_CTE ? owner->children[0].get()
		                                                                             : nullptr;
	}
	auto owner = analysis.FindMaterializedOwner(reference.cte_index);
	return owner ? owner->children[0].get() : nullptr;
}

void DomainStatistics::Invalidate(LogicalOperator &op) {
	if (entries.erase(op) == 0) {
		return;
	}
	auto &input = analysis.Get(op);
	if (input.layout &&
	    (op.type == LogicalOperatorType::LOGICAL_PROJECTION || op.type == LogicalOperatorType::LOGICAL_CTE_REF ||
	     op.type == LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY)) {
		for (auto &binding : input.layout->bindings) {
			value_bounds.erase(binding);
		}
	}
}

bool DomainStatistics::ScanHasIndex(LogicalGet &get) {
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

void DomainStatistics::Evaluate(Entry &entry) {
	auto &op = entry.op.get();
	auto &result = entry.estimate;
	for (auto &child : op.children) {
		result.indexed_scan_work += Get(*child).indexed_scan_work;
	}
	auto stats = EstimateStats(entry);
	if (stats) {
		result.maximum_rows = stats->max_cardinality;
		result.stats = make_shared_ptr<RelationStats>(std::move(*stats));
		if (op.type == LogicalOperatorType::LOGICAL_GET && ScanHasIndex(op.Cast<LogicalGet>())) {
			result.indexed_scan_work += result.stats->cardinality.GetDouble();
		}
		if (op.type == LogicalOperatorType::LOGICAL_CTE_REF) {
			result.key_production_work =
			    result.stats->cardinality.GetDouble() * static_cast<double>(result.stats->columns.size());
		} else if (op.type == LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
			auto &child = Get(*op.children[0]);
			if (child.stats) {
				result.key_production_work =
				    DomainCostModel::EstimateDomainProductionWork(child.stats->cardinality.GetDouble(),
				                                                  result.stats->cardinality.GetDouble()) +
				    child.key_production_work;
			}
		}
	}
	if (op.type == LogicalOperatorType::LOGICAL_PROJECTION) {
		result.key_production_work = Get(*op.children[0]).key_production_work;
	}
	CaptureCardinalityBounds(op, result);
	CaptureBounds(op, result);
}

optional<RelationStats> DomainStatistics::EstimateStats(Entry &entry) {
	auto &op = entry.op.get();
	auto &input_layout = analysis.Get(op);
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
		auto owner = entry.owner;
		if (!owner || reference.is_recurring || reference.correlated_columns) {
			return {};
		}
		auto input = analysis.Stats(*owner->children[0]);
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
		auto input = analysis.Stats(*op.children[1]);
		return input ? RelationStatisticsHelper::ProjectOutputStats(*input, input_layout.layout->bindings)
		             : optional<RelationStats>();
	}
	if (op.type == LogicalOperatorType::LOGICAL_RECURSIVE_CTE) {
		return {};
	}
	vector<reference<const RelationStats>> children;
	for (auto &child : op.children) {
		auto stats = analysis.Stats(*child);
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

void DomainStatistics::CaptureCardinalityBounds(LogicalOperator &op, Estimate &result) {
	switch (op.type) {
	case LogicalOperatorType::LOGICAL_PROJECTION:
	case LogicalOperatorType::LOGICAL_FILTER:
		result.maximum_rows = Get(*op.children[0]).maximum_rows;
		break;
	case LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY: {
		auto &aggregate = op.Cast<LogicalAggregate>();
		if (aggregate.groups.empty() && aggregate.grouping_sets.size() <= 1) {
			result.maximum_rows = 1;
		} else if (!aggregate.groups.empty() && aggregate.grouping_functions.empty() &&
		           (aggregate.grouping_sets.empty() ||
		            (aggregate.grouping_sets.size() == 1 &&
		             aggregate.grouping_sets[0].size() == aggregate.groups.size()))) {
			result.maximum_rows = Get(*op.children[0]).maximum_rows;
		}
		break;
	}
	case LogicalOperatorType::LOGICAL_COMPARISON_JOIN:
	case LogicalOperatorType::LOGICAL_CROSS_PRODUCT: {
		auto type = op.type == LogicalOperatorType::LOGICAL_CROSS_PRODUCT ? JoinType::INNER
		                                                                  : op.Cast<LogicalComparisonJoin>().join_type;
		if (type == JoinType::SEMI || type == JoinType::ANTI) {
			result.maximum_rows = Get(*op.children[0]).maximum_rows;
		} else if (type == JoinType::INNER) {
			result.maximum_rows = RelationStatisticsHelper::MultiplyCardinalityBounds(
			    Get(*op.children[0]).maximum_rows, Get(*op.children[1]).maximum_rows);
		}
		break;
	}
	default:
		break;
	}
	if (!result.maximum_rows.IsValid()) {
		result.maximum_rows = analysis.Get(op).fixed_rows;
	}
}

unique_ptr<BaseStatistics> DomainStatistics::ExpressionBounds(const Expression &expression) const {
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

void DomainStatistics::CaptureBounds(LogicalOperator &op, Estimate &result) {
	auto &layout = analysis.Get(op).layout;
	if (!layout) {
		return;
	}
	auto remember = [&](ColumnBinding binding, unique_ptr<BaseStatistics> bounds) {
		if (bounds) {
			value_bounds.insert_or_assign(binding, std::move(bounds));
		}
	};
	if (op.type == LogicalOperatorType::LOGICAL_PROJECTION) {
		for (idx_t index = 0; index < op.expressions.size(); index++) {
			remember(layout->bindings[index], ExpressionBounds(*op.expressions[index]));
		}
	} else if (op.type == LogicalOperatorType::LOGICAL_CTE_REF) {
		auto &ref = op.Cast<LogicalCTERef>();
		auto definition = Definition(ref);
		if (!definition || ref.correlated_columns || ref.is_recurring) {
			return;
		}
		auto &bindings = analysis.Bindings(*definition);
		if (bindings.size() != layout->bindings.size()) {
			return;
		}
		for (idx_t index = 0; index < bindings.size(); index++) {
			auto entry = value_bounds.find(bindings[index]);
			if (entry != value_bounds.end()) {
				remember(layout->bindings[index], entry->second->Copy().ToUnique());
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

} // namespace duckdb
