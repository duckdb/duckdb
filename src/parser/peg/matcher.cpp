#include "duckdb/parser/peg/matcher.hpp"
#include "duckdb/parser/peg/matcher_stack.hpp"
#include "duckdb/parser/peg/compiled_grammar.hpp"
#include "duckdb/parser/peg/matcher_factory.hpp"
#include "duckdb/parser/peg/matcher/list_matcher.hpp"
#include "duckdb/parser/peg/matcher/optional_matcher.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/parser/peg/transformer/peg_transformer.hpp"

#include "duckdb/common/printer.hpp"
#include "duckdb/common/optional.hpp"
#include "duckdb/common/string_map_set.hpp"
#include "duckdb/common/types/string_type.hpp"
#include "duckdb/parser/peg/keyword_helper.hpp"
#include "duckdb/common/case_insensitive_map.hpp"
#include "duckdb/common/exception/parser_exception.hpp"
#include "duckdb/parser/peg/tokenizer/tokenizer.hpp"
#include "duckdb/parser/peg/peg_parser.hpp"
#include "duckdb/parser/peg/transformer/parse_result.hpp"

namespace duckdb {

MatcherResult Matcher::MatchParseResult(MatchState &state) const {
	MatchInput input {*this, state};
	MatchStack stack;
	return stack.Execute(input);
}

SuggestionType Matcher::AddSuggestion(MatchState &state) const {
	auto &context = state.context;
	if (context.memoizable_suggestions) {
		// the walk does not depend on the position, so each matcher needs to be walked only once
		auto key = std::make_pair(this, context.active_label.get());
		auto entry = context.walked_suggestions.find(key);
		if (entry != context.walked_suggestions.end()) {
			return entry->second;
		}
		auto result = AddLabelledSuggestion(state);
		context.walked_suggestions.emplace(key, result);
		return result;
	}
	if (!state.added_suggestions) {
		state.added_suggestions = make_uniq<reference_set_t<const Matcher>>();
	}
	auto &added_suggestions = *state.added_suggestions;
	auto entry = added_suggestions.find(*this);
	if (entry != added_suggestions.end()) {
		return SuggestionType::MANDATORY;
	}
	added_suggestions.insert(*this);
	return AddLabelledSuggestion(state);
}

SuggestionType Matcher::AddLabelledSuggestion(MatchState &state) const {
	auto &context = state.context;
	if (label.empty() || context.active_label) {
		return AddSuggestionInternal(state);
	}
	context.active_label = label;
	if (context.memoizable_suggestions && !context.expand_labels) {
		// only the label is reported, so the rule is not walked; labelled rules never match empty input
		state.AddSuggestion(MatcherSuggestion(SuggestionState::SUGGEST_VARIABLE));
		context.active_label = nullptr;
		return SuggestionType::MANDATORY;
	}
	// suggestions added inside a labelled rule are summarised by its label
	auto result = AddSuggestionInternal(state);
	context.active_label = nullptr;
	return result;
}

string Matcher::GetPrintName() const {
	if (name.empty()) {
		return ToString();
	}
	return name;
}

void Matcher::Print() const {
	Printer::Print(ToString());
}

void ParseResult::ThrowCastError(ParseResultType target) const {
	throw InternalException("Failed to cast parse result of type %s to type %s for rule %s",
	                        ParseResultToString(target), ParseResultToString(type), Name());
}

void MatchState::AddSuggestion(MatcherSuggestion suggestion) {
	suggestion.label = context.active_label;
	context.suggestions.push_back(std::move(suggestion));
}

MatcherAllocator::MatcherAllocator() = default;
MatcherAllocator::MatcherAllocator(idx_t &next_packrat_id) : shared_packrat_ids(next_packrat_id) {
}
MatcherAllocator::MatcherAllocator(MatcherAllocator &&) noexcept = default;
MatcherAllocator &MatcherAllocator::operator=(MatcherAllocator &&) noexcept = default;
MatcherAllocator::~MatcherAllocator() = default;

Matcher &MatcherAllocator::Allocate(unique_ptr<Matcher> matcher) {
	auto &result = *matcher;
	result.packrat_id = optional_idx(shared_packrat_ids ? (*shared_packrat_ids)++ : matchers.size());
	matchers.push_back(std::move(matcher));
	return result;
}

static bool CanGroupList(const ListMatcher &list) {
	if (!list.IsCollapsible() || list.suppress_suggestions || list.matchers.empty() || !list.first_set.computed ||
	    list.first_set.nullable || !list.first_set.table) {
		return false;
	}

	const auto chain_child = list.GetChainChild();
	const idx_t child_index = chain_child ? list.GetChainChildIndex() : 0;
	for (idx_t i = 0; i < list.matchers.size(); i++) {
		if (i == child_index) {
			continue;
		}
		auto &child = list.matchers[i].get();
		if (!child.IsStructural() || child.Type() != MatcherType::OPTIONAL) {
			return false;
		}
		auto &first = child.Cast<OptionalMatcher>().GetChildMatcher().first_set;
		if (!first.computed || first.any || first.nullable || first.table != list.first_set.table) {
			return false;
		}
	}
	return true;
}

static bool SameFirstPredicate(const MatcherFirstSet &left, const MatcherFirstSet &right) {
	return left.computed && right.computed && left.nullable == right.nullable && left.table == right.table &&
	       left.Equals(right);
}

//! Derive, per token, the members of a chain whose tail elements can start with it
static void InitializeTailDispatch(ListMatchChain &chain) {
	if (chain.lists.size() > ListMatchChain::MAX_DISPATCH_MEMBERS) {
		return;
	}
	vector<pair<idx_t, uint64_t>> literals;
	for (idx_t member = 0; member < chain.lists.size(); member++) {
		auto &list = chain.lists[member].get();
		auto bit = uint64_t(1) << member;
		const auto chain_child = list.GetChainChild();
		const idx_t child_index = chain_child ? list.GetChainChildIndex() : 0;
		for (idx_t child = child_index + 1; child < list.matchers.size(); child++) {
			auto &first = list.matchers[child].get().Cast<OptionalMatcher>().GetChildMatcher().first_set;
			if (first.class_mask >= ListMatchChain::CLASS_COUNT) {
				return;
			}
			for (idx_t token_class = 0; token_class < ListMatchChain::CLASS_COUNT; token_class++) {
				if (token_class & first.class_mask) {
					chain.tail_classes[token_class] |= bit;
				}
			}
			for (idx_t word = 0; word < first.literals.size(); word++) {
				for (idx_t literal_bit = 0; literal_bit < 64; literal_bit++) {
					if ((first.literals[word] >> literal_bit) & 1) {
						literals.emplace_back(word * 64 + literal_bit, bit);
					}
				}
			}
		}
	}
	if (!literals.empty()) {
		idx_t slot_count = 4;
		while (slot_count < literals.size() * 2) {
			slot_count *= 2;
		}
		chain.tail_slots.resize(slot_count);
		chain.tail_slot_mask = slot_count - 1;
		for (auto &entry : literals) {
			auto index = entry.first & chain.tail_slot_mask;
			while (chain.tail_slots[index].literal_id && chain.tail_slots[index].literal_id != entry.first) {
				index = (index + 1) & chain.tail_slot_mask;
			}
			chain.tail_slots[index].literal_id = static_cast<uint16_t>(entry.first);
			chain.tail_slots[index].members |= entry.second;
		}
	}
	chain.has_tail_dispatch = true;
}

void MatcherAllocator::InitializeListChains() {
	if (shared_packrat_ids) {
		// the chains are found through packrat ids that are positions in this allocator
		throw InternalException("List chains cannot be prepared for matchers whose packrat ids are shared");
	}
	// Clear borrowed links before releasing their owners or making any allocation that can throw.
	for (auto &matcher : matchers) {
		if (matcher->IsStructural() && matcher->Type() == MatcherType::LIST) {
			matcher->Cast<ListMatcher>().InitializeListChain();
		}
	}
	list_chains.clear();
	vector<bool> eligible(matchers.size(), false);
	for (idx_t i = 0; i < matchers.size(); i++) {
		auto &matcher = *matchers[i];
		if (matcher.IsStructural() && matcher.Type() == MatcherType::LIST) {
			auto &list = matcher.Cast<ListMatcher>();
			eligible[i] = CanGroupList(list);
		}
	}
	vector<optional_idx> next(matchers.size());
	vector<idx_t> parents(matchers.size(), 0);
	for (idx_t i = 0; i < matchers.size(); i++) {
		if (!eligible[i]) {
			continue;
		}
		auto &list = matchers[i]->Cast<ListMatcher>();
		auto child = list.GetChainChild();
		if (!child || !child->GetPackratId().IsValid()) {
			continue;
		}
		auto child_id = child->GetPackratId().GetIndex();
		if (child_id >= matchers.size() || matchers[child_id].get() != child.get() || !eligible[child_id] ||
		    (list.GetChainChildIndex() == 0 && !SameFirstPredicate(list.first_set, child->first_set))) {
			continue;
		}
		next[i] = optional_idx(child_id);
		parents[child_id]++;
	}
	// a list with several parents continues the chain of the parent with the most members above it
	vector<idx_t> members_above(matchers.size(), 0);
	bool changed = true;
	for (idx_t round = 0; changed && round < matchers.size(); round++) {
		changed = false;
		for (idx_t i = 0; i < matchers.size(); i++) {
			if (!next[i].IsValid()) {
				continue;
			}
			auto child_id = next[i].GetIndex();
			if (members_above[child_id] < members_above[i] + 1) {
				members_above[child_id] = members_above[i] + 1;
				changed = true;
			}
		}
	}
	vector<bool> has_parent(matchers.size(), false);
	for (idx_t i = 0; i < matchers.size(); i++) {
		if (!next[i].IsValid()) {
			continue;
		}
		auto child_id = next[i].GetIndex();
		if (changed || parents[child_id] == 1) {
			// a cycle of chain links keeps the single-parent rule
			continue;
		}
		if (has_parent[child_id] || members_above[child_id] != members_above[i] + 1) {
			next[i] = optional_idx();
			parents[child_id]--;
		} else {
			has_parent[child_id] = true;
		}
	}
	for (idx_t i = 0; i < matchers.size(); i++) {
		if (!eligible[i] || parents[i] == 1) {
			continue;
		}
		vector<idx_t> members {i};
		auto current = i;
		while (next[current].IsValid() && parents[next[current].GetIndex()] == 1) {
			current = next[current].GetIndex();
			members.push_back(current);
		}
		if (members.size() < 2) {
			continue;
		}
		auto chain = make_uniq<ListMatchChain>();
		chain->tail_first_set.computed = true;
		chain->tail_first_set.table = matchers[i]->first_set.table;
		chain->prefix_first_set.computed = true;
		chain->prefix_first_set.table = matchers[i]->first_set.table;
		for (auto member : members) {
			auto &list = matchers[member]->Cast<ListMatcher>();
			chain->lists.push_back(list);

			const auto chain_child = list.GetChainChild();
			const idx_t child_index = chain_child ? list.GetChainChildIndex() : 0;
			for (idx_t child = 0; child < list.matchers.size(); child++) {
				if (child == child_index) {
					continue;
				}
				auto &first = list.matchers[child].get().Cast<OptionalMatcher>().GetChildMatcher().first_set;
				if (child < child_index) {
					chain->has_optional_prefix = true;
					chain->prefix_first_set.Merge(first);
				} else {
					chain->tail_first_set.Merge(first);
				}
			}
		}
		chain->tail_first_set.Finalize();
		chain->prefix_first_set.Finalize();
		InitializeTailDispatch(*chain);
		// Publish the owner before installing borrowed pointers: vector growth can throw.
		auto chain_ptr = chain.get();
		list_chains.push_back(std::move(chain));
		for (idx_t index = 0; index < members.size(); index++) {
			auto &list = matchers[members[index]]->Cast<ListMatcher>();
			list.prepared_chain = chain_ptr;
			list.prepared_chain_index = index;
		}
	}
}

ParseResultAllocator::ParseResultAllocator() : ParseResultAllocator(Allocator::DefaultAllocator()) {
}

ParseResultAllocator::ParseResultAllocator(Allocator &allocator)
    : arena(allocator, PARSER_ARENA_INITIAL_CAPACITY), pending_destructors(arena) {
}

ParseResultAllocator::~ParseResultAllocator() = default;

} // namespace duckdb
