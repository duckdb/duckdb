#include "duckdb/optimizer/duplicate_eliminated_domain/domain_scan_source.hpp"
#include "duckdb/optimizer/duplicate_eliminated_domain/domain_analysis.hpp"
#include "duckdb/optimizer/duplicate_eliminated_domain/domain_expression.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/operator/logical_comparison_join.hpp"
#include "duckdb/planner/operator/logical_get.hpp"

namespace duckdb {

DomainScanSourceFinder::DomainScanSourceFinder(ClientContext &context_p, const DomainAnalysis &analysis_p,
                                               const unique_ptr<LogicalOperator> &definition_p)
    : context(context_p), analysis(analysis_p), definition(definition_p) {
}

const DomainScanSourceFinder::JoinSources &DomainScanSourceFinder::GetJoinSources(LogicalComparisonJoin &join) {
	auto entry = join_sources.find(join);
	if (entry != join_sources.end()) {
		return entry->second;
	}
	JoinSources sources;
	for (auto &condition : join.conditions) {
		if (!condition.IsComparison() || condition.GetComparisonType() != ExpressionType::COMPARE_EQUAL) {
			continue;
		}
		for (idx_t side = 0; side < 2; side++) {
			auto &other = side == 0 ? condition.GetRHS() : condition.GetLHS();
			auto &candidate = side == 0 ? condition.GetLHS() : condition.GetRHS();
			auto column = DomainExpression::DirectColumn(other);
			auto index = analysis.ReferenceIndex(candidate, *join.children[side], other.GetReturnType());
			if (column && index.IsValid()) {
				auto &direction = side == 0 ? sources.left : sources.right;
				direction.emplace(column->Binding(), EqualitySource {index.GetIndex(), other.GetReturnType()});
			}
		}
	}
	return join_sources.emplace(join, std::move(sources)).first->second;
}

vector<DomainScanSourceFinder::InputKey> DomainScanSourceFinder::GetChildren(const InputKey &input) {
	vector<InputKey> children;
	auto &current = input.input.get();
	auto key = input.key;
	if (key >= analysis.Bindings(*current).size() || analysis.Get(*current).closed_scan) {
		return children;
	}
	auto &type = current->types[key];
	BoundColumnRefExpression reference(type, analysis.Bindings(*current)[key]);
	if (current->type == LogicalOperatorType::LOGICAL_PROJECTION ||
	    current->type == LogicalOperatorType::LOGICAL_FILTER) {
		auto &expression =
		    current->type == LogicalOperatorType::LOGICAL_PROJECTION ? *current->expressions[key] : reference;
		auto index = analysis.ReferenceIndex(expression, *current->children[0], type);
		if (index.IsValid()) {
			children.emplace_back(current->children[0], index.GetIndex());
		}
		return children;
	}
	if (current->type != LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
		return children;
	}
	auto &join = current->Cast<LogicalComparisonJoin>();
	if (join.join_type != JoinType::INNER || !join.duplicate_eliminated_columns.empty()) {
		return children;
	}
	for (idx_t side = 0; side < 2; side++) {
		auto index = analysis.ReferenceIndex(reference, *join.children[side]);
		if (!index.IsValid()) {
			auto &sources = GetJoinSources(join);
			auto &direction = side == 0 ? sources.left : sources.right;
			auto source = direction.find(reference.Binding());
			if (source != direction.end() && source->second.type.EqualsIncludingCollation(type)) {
				index = source->second.key;
			}
		}
		if (index.IsValid()) {
			children.emplace_back(join.children[side], index.GetIndex());
		}
	}
	return children;
}

DomainScanSource DomainScanSourceFinder::GetCandidate(const InputKey &input) {
	auto &current = input.input.get();
	auto &facts = analysis.Get(*current);
	if (input.key >= analysis.Bindings(*current).size() || !facts.closed_scan || !facts.safe || !facts.repeatable) {
		return {};
	}
	auto stats = analysis.Stats(*current);
	if (!stats) {
		return {};
	}
	auto scan = facts.closed_scan;
	auto entry = scan_rows.find(*scan);
	if (entry == scan_rows.end()) {
		entry = scan_rows.emplace(*facts.closed_scan, scan->EstimateSourceCardinality(context)).first;
	}
	return {current, input.key, stats->cardinality.GetDouble(), entry->second};
}

DomainScanSource DomainScanSourceFinder::Find(idx_t key) {
	struct Frame {
	public:
		Frame(InputKey input_p, vector<InputKey> children_p, DomainScanSource candidate_p)
		    : input(input_p), children(std::move(children_p)), candidate(candidate_p) {
		}

	public:
		//! Pending child results are combined in the original left-to-right order.
		InputKey input;
		vector<InputKey> children;
		DomainScanSource candidate;
		idx_t child = 0;
	};
	vector<Frame> stack;
	auto push = [&](const InputKey &input) {
		stack.emplace_back(input, GetChildren(input), GetCandidate(input));
	};
	if (!results[*definition].count(key)) {
		push(InputKey(definition, key));
	}
	while (!stack.empty()) {
		auto &frame = stack.back();
		if (frame.child == frame.children.size()) {
			results[*frame.input.input.get()].emplace(frame.input.key, frame.candidate);
			stack.pop_back();
			continue;
		}
		auto child = frame.children[frame.child];
		auto &cached = results[*child.input.get()];
		auto entry = cached.find(child.key);
		if (entry == cached.end()) {
			push(child);
			continue;
		}
		auto &candidate = entry->second;
		if (candidate.input && (!frame.candidate.input || candidate.rows < frame.candidate.rows)) {
			frame.candidate = candidate;
		}
		frame.child++;
	}
	return results.at(*definition).at(key);
}

} // namespace duckdb
