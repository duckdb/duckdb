#include "duckdb/optimizer/filter_pushdown.hpp"

#include "duckdb/common/reference_map.hpp"
#include "duckdb/optimizer/column_binding_replacer.hpp"
#include "duckdb/optimizer/cte_filter_helpers.hpp"
#include "duckdb/optimizer/optimizer.hpp"
#include "duckdb/planner/expression/bound_conjunction_expression.hpp"
#include "duckdb/planner/expression/expression_barrier.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"
#include "duckdb/planner/logical_operator_visitor.hpp"
#include "duckdb/planner/operator/logical_cteref.hpp"
#include "duckdb/planner/operator/logical_filter.hpp"
#include "duckdb/planner/operator/logical_materialized_cte.hpp"
#include "duckdb/planner/subquery/has_volatile_expressions.hpp"

namespace duckdb {

using CTEConsumer = CTEFilterInfo::Consumer;

static bool ConsumersPermitRestriction(const LogicalMaterializedCTE &cte, const vector<CTEConsumer> &consumers) {
	if (consumers.empty()) {
		return false;
	}
	idx_t filtered_count = 0;
	optional_ptr<LogicalCTERef> filtered_ref;
	vector<reference<LogicalCTERef>> references;
	for (auto &consumer : consumers) {
		references.push_back(consumer.ref);
		if (consumer.filter) {
			filtered_count++;
			filtered_ref = consumer.ref;
		}
	}
	if (filtered_count == consumers.size()) {
		return true;
	}
	return filtered_count == 1 && cte.filter_dependency && cte.filter_dependency->MatchesConsumers(references) &&
	       filtered_ref->table_index == cte.filter_dependency->row_scan;
}

static void BindToProducer(ColumnBindingReplacer &replacer, LogicalCTERef &reader,
                           const vector<ColumnBinding> &producer_bindings) {
	replacer.AddReplacements(reader.GetColumnBindings(), producer_bindings);
	replacer.BuildIndex();
}

static unique_ptr<Expression> CopyConsumerFilter(const CTEConsumer &consumer,
                                                 const vector<ColumnBinding> &producer_bindings, bool may_skip) {
	D_ASSERT(consumer.filter);
	ColumnBindingReplacer replacer;
	BindToProducer(replacer, consumer.ref, producer_bindings);
	bool all_repeatable = true;
	for (auto &expr : consumer.filter->expressions) {
		all_repeatable &= !expr->IsVolatile() && !ExpressionBarrier::Contains(*expr);
	}
	auto conjunction = make_uniq<BoundConjunctionExpression>(ExpressionType::CONJUNCTION_AND);
	for (auto &expr : consumer.filter->expressions) {
		if (ExpressionFilter::IsOptionalExpression(*expr)) {
			continue;
		}
		// Dropping a guard must not expose errors it previously short-circuited.
		if (expr->IsVolatile() || ExpressionBarrier::Contains(*expr) ||
		    ((!all_repeatable || may_skip) && expr->CanThrow())) {
			continue;
		}
		auto copy = expr->Copy();
		replacer.VisitExpression(&copy);
		conjunction->GetChildrenMutable().push_back(std::move(copy));
	}
	if (conjunction->GetChildren().empty()) {
		return nullptr;
	}
	if (conjunction->GetChildren().size() == 1) {
		return std::move(conjunction->GetChildrenMutable()[0]);
	}
	return std::move(conjunction);
}

static unique_ptr<Expression> GetConsumerRestriction(CTEFilterInfo &info,
                                                     const reference_set_t<LogicalCTERef> &conditional_consumers) {
	if (!ConsumersPermitRestriction(info.cte, info.consumers) || !info.ValidateProducerBindings()) {
		return nullptr;
	}
	auto disjunction = make_uniq<BoundConjunctionExpression>(ExpressionType::CONJUNCTION_OR);
	// The coordination walk visits children in reverse order; restore the original OR-arm order.
	for (auto it = info.consumers.rbegin(); it != info.consumers.rend(); ++it) {
		auto &consumer = *it;
		if (!consumer.filter) {
			// ConsumersPermitRestriction validated this consumer's dependency on the filtered row scan.
			continue;
		}
		auto conjunction =
		    CopyConsumerFilter(consumer, info.producer_bindings, conditional_consumers.count(consumer.ref) != 0);
		if (!conjunction) {
			return nullptr;
		}
		disjunction->GetChildrenMutable().push_back(std::move(conjunction));
	}
	if (disjunction->GetChildren().size() == 1) {
		return std::move(disjunction->GetChildrenMutable()[0]);
	}
	return std::move(disjunction);
}

static bool CanRemoveRepeatedFilter(const Expression &expr) {
	return !expr.IsVolatile() && !expr.CanThrow() && !expr.HasParameter() && !ExpressionBarrier::Contains(expr) &&
	       !ExpressionFilter::ContainsInternalTableFilterFunction(expr) && FilterCombiner::CanMatchExpression(expr);
}

static void RemoveEnforcedConjuncts(const LogicalFilter &restriction, const vector<ColumnBinding> &producer_bindings,
                                    const vector<reference<unique_ptr<LogicalOperator>>> &reader_filters) {
	expression_set_t enforced;
	for (auto &expr : restriction.expressions) {
		if (CanRemoveRepeatedFilter(*expr)) {
			enforced.insert(*expr);
		}
	}
	if (enforced.empty()) {
		return;
	}
	for (auto &reader : reader_filters) {
		auto &op = reader.get();
		auto &filter = op->Cast<LogicalFilter>();
		ColumnBindingReplacer replacer;
		BindToProducer(replacer, filter.children[0]->Cast<LogicalCTERef>(), producer_bindings);
		for (idx_t i = filter.expressions.size(); i > 0; i--) {
			if (!CanRemoveRepeatedFilter(*filter.expressions[i - 1])) {
				continue;
			}
			auto copy = filter.expressions[i - 1]->Copy();
			replacer.VisitExpression(&copy);
			if (enforced.count(*copy)) {
				filter.expressions.erase_at(i - 1);
			}
		}
		if (filter.expressions.empty() && !filter.HasProjectionMap()) {
			op = std::move(filter.children[0]);
		}
	}
}

struct FilterPushdown::CTEFilterState {
	unordered_map<TableIndex, ProjectionMode> deferred_producers;
};

//! Ordinary pushdown has settled each consumer region before this walk records its references.
//! After installing a producer restriction, discard its exact conjuncts at the readers.
class FilterPushdown::CTEFilterRewriter {
	struct Properties {
		bool side_effects = false;
		bool volatile_expressions = false;

		void Combine(const Properties &other) {
			side_effects |= other.side_effects;
			volatile_expressions |= other.volatile_expressions;
		}
	};

	struct CTEContext {
		CTEContext(LogicalMaterializedCTE &cte, idx_t recursive_depth) : info(cte), recursive_depth(recursive_depth) {
		}

		CTEFilterInfo info;
		idx_t recursive_depth;
		reference_set_t<LogicalCTERef> conditional_consumers;
		vector<reference<unique_ptr<LogicalOperator>>> reader_filters;
	};

public:
	explicit CTEFilterRewriter(FilterPushdown &pushdown) : pushdown(pushdown) {
	}

	void Rewrite(unique_ptr<LogicalOperator> &op) {
		Initialize(*op);
		Visit(op, nullptr);
#ifdef DEBUG
		VerifyComplete(*op);
#endif
	}

private:
	FilterPushdown &pushdown;
	unordered_map<TableIndex, Properties> producer_properties;
	unordered_map<TableIndex, reference<CTEContext>> active_ctes;
	idx_t recursive_depth = 0;

#ifdef DEBUG
	void VerifyComplete(const LogicalOperator &op) const {
		// Deferred entries from eliminated branches can remain, but every surviving producer must be visited.
		if (op.type == LogicalOperatorType::LOGICAL_MATERIALIZED_CTE) {
			D_ASSERT(!pushdown.cte_state->deferred_producers.count(op.Cast<LogicalMaterializedCTE>().table_index));
		}
		for (auto &child : op.children) {
			VerifyComplete(*child);
		}
	}
#endif

	static Properties LocalProperties(const LogicalOperator &op) {
		Properties result;
		result.side_effects = op.HasLocalSideEffects();
		LogicalOperatorVisitor::EnumerateExpressions(op, [&](optional_ptr<const unique_ptr<Expression>> expr) {
			result.volatile_expressions |= HasVolatileExpressionsIgnoringError(**expr);
		});
		return result;
	}

	Properties Initialize(LogicalOperator &op) {
		auto properties = LocalProperties(op);
		for (idx_t i = 0; i < op.children.size(); i++) {
			auto child_properties = Initialize(*op.children[i]);
			if (i == 0 && op.type == LogicalOperatorType::LOGICAL_MATERIALIZED_CTE) {
				// Producer deferral keeps this subtree untouched until its owner's turn.
				auto inserted =
				    producer_properties.emplace(op.Cast<LogicalMaterializedCTE>().table_index, child_properties);
				D_ASSERT(inserted.second);
				(void)inserted;
			}
			properties.Combine(child_properties);
		}
		op.ResolveOperatorTypesFromChildren();
		return properties;
	}

	void Visit(unique_ptr<LogicalOperator> &node, optional_ptr<unique_ptr<LogicalOperator>> parent) {
		auto &op = *node;
		if (op.type == LogicalOperatorType::LOGICAL_MATERIALIZED_CTE) {
			VisitCTE(op.Cast<LogicalMaterializedCTE>());
			return;
		}
		if (op.type == LogicalOperatorType::LOGICAL_CTE_REF) {
			auto &ref = op.Cast<LogicalCTERef>();
			auto owner = active_ctes.find(ref.cte_index);
			if (owner != active_ctes.end()) {
				auto &context = owner->second.get();
				context.info.consumers.emplace_back(ref, parent ? parent->get() : nullptr);
				if (context.info.consumers.back().filter) {
					context.reader_filters.push_back(*parent);
				}
				if (recursive_depth > context.recursive_depth) {
					// An empty recursive frontier can skip this reader even though its producer runs.
					context.conditional_consumers.insert(ref);
				}
			}
		}
		for (idx_t i = op.children.size(); i > 0; i--) {
			// a trampoline branch, like a recursive member, runs only on a nonempty input
			const bool recursive_step = (op.type == LogicalOperatorType::LOGICAL_RECURSIVE_CTE && i == 2) ||
			                            (op.type == LogicalOperatorType::LOGICAL_TRAMPOLINE && i >= 2);
			recursive_depth += recursive_step;
			Visit(op.children[i - 1], node);
			recursive_depth -= recursive_step;
		}
	}

	void VisitCTE(LogicalMaterializedCTE &cte) {
		CTEContext context(cte, recursive_depth);
		auto inserted = active_ctes.emplace(cte.table_index, context);
		D_ASSERT(inserted.second);
		(void)inserted;
		Visit(cte.children[1], nullptr);
		auto &producer = producer_properties.at(cte.table_index);
		unique_ptr<Expression> restriction;
		if (!producer.side_effects && !producer.volatile_expressions) {
			restriction = GetConsumerRestriction(context.info, context.conditional_consumers);
		}
		active_ctes.erase(cte.table_index);
		auto &deferred = pushdown.cte_state->deferred_producers;
		auto entry = deferred.find(cte.table_index);
		const bool rewrite_producer = restriction || entry != deferred.end();
		// Copied consumer predicates refer to materialized values; do not duplicate their computations.
		auto mode = ProjectionMode::PRESERVE_COMPUTED_EXPRESSIONS;
		if (entry != deferred.end()) {
			if (!restriction) {
				mode = entry->second;
			}
			deferred.erase(entry);
		}
		if (restriction) {
			auto filter = make_uniq<LogicalFilter>(std::move(restriction));
			LogicalFilter::SplitPredicates(filter->expressions);
			pushdown.optimizer.rewriter.VisitOperator(*filter);
			filter->children.push_back(std::move(cte.children[0]));
			filter->ResolveOperatorTypesFromChildren();
			cte.children[0] = std::move(filter);
			RemoveEnforcedConjuncts(cte.children[0]->Cast<LogicalFilter>(), context.info.producer_bindings,
			                        context.reader_filters);
		}
		if (rewrite_producer) {
			auto producer_pushdown = pushdown.CreateChildPushdown(mode);
			cte.children[0] = producer_pushdown.Rewrite(std::move(cte.children[0]));
		}
		Visit(cte.children[0], nullptr);
	}
};

unique_ptr<LogicalOperator> FilterPushdown::RewriteAndRestrictCTEs(Optimizer &optimizer,
                                                                   unique_ptr<LogicalOperator> op) {
	if (optimizer.OptimizerDisabled(OptimizerType::FILTER_PUSHDOWN)) {
		return op;
	}
	FilterPushdown pushdown(optimizer);
	if (optimizer.OptimizerDisabled(OptimizerType::CTE_FILTER_PUSHER)) {
		return pushdown.Rewrite(std::move(op));
	}
	CTEFilterState state;
	pushdown.cte_state = state;
	op = pushdown.Rewrite(std::move(op));
	CTEFilterRewriter rewriter(pushdown);
	rewriter.Rewrite(op);
	return op;
}

unique_ptr<LogicalOperator> FilterPushdown::PushdownMaterializedCTE(unique_ptr<LogicalOperator> op) {
	if (cte_state) {
		// The later entrypoint settles consumers before rewriting their producers.
		cte_state->deferred_producers[op->Cast<LogicalMaterializedCTE>().table_index] = projection_mode;
	} else {
		auto producer_pushdown = CreateChildPushdown();
		op->children[0] = producer_pushdown.Rewrite(std::move(op->children[0]));
	}
	op->children[1] = Rewrite(std::move(op->children[1]));
	return op;
}

} // namespace duckdb
