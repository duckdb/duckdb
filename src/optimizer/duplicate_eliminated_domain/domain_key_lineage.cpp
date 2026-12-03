#include "duckdb/optimizer/duplicate_eliminated_domain/domain_key_lineage.hpp"

namespace duckdb {

void DomainKeyLineage::SetSource(ColumnBinding binding, ColumnBinding source) {
	key_sources.insert_or_assign(binding, source);
}

optional<ColumnBinding> DomainKeyLineage::Source(ColumnBinding binding) const {
	auto entry = key_sources.find(binding);
	return entry == key_sources.end() ? optional<ColumnBinding>() : optional<ColumnBinding>(entry->second);
}

void DomainKeyLineage::RemoveSource(ColumnBinding binding) {
	key_sources.erase(binding);
}

void DomainKeyLineage::Publish(TableIndex producer, optional<TableIndex> parent_id, bool filtered,
                               const vector<optional<ColumnBinding>> &sources) {
	ProducerLineage lineage;
	if (parent_id) {
		auto parent = producer_lineage.find(*parent_id);
		if (parent != producer_lineage.end()) {
			lineage.depth = parent->second.depth + 1;
			lineage.unfiltered_depth = filtered ? lineage.depth : parent->second.unfiltered_depth;
		}
	}
	producer_lineage.emplace(producer, lineage);
	for (idx_t index = 0; index < sources.size(); index++) {
		KeyLineage key(ColumnBinding(producer, ProjectionIndex(index)), lineage.depth);
		auto &source = sources[index];
		auto parent = source ? producer_keys.find(*source) : producer_keys.end();
		if (parent != producer_keys.end() && key_lineage[parent->second].depth + 1 == lineage.depth) {
			key.ancestors.push_back(parent->second);
			for (idx_t level = 0; level < key.ancestors.size(); level++) {
				auto &ancestor = key_lineage[key.ancestors[level]];
				if (level >= ancestor.ancestors.size()) {
					break;
				}
				key.ancestors.push_back(ancestor.ancestors[level]);
			}
		}
		producer_keys.emplace(key.binding, key_lineage.size());
		key_lineage.push_back(std::move(key));
	}
}

optional_idx DomainKeyLineage::LiftKey(idx_t key, idx_t depth) const {
	D_ASSERT(depth <= key_lineage[key].depth);
	auto distance = key_lineage[key].depth - depth;
	for (idx_t level = 0; distance; level++, distance >>= 1) {
		if (!(distance & 1)) {
			continue;
		}
		if (level >= key_lineage[key].ancestors.size()) {
			return {};
		}
		key = key_lineage[key].ancestors[level];
	}
	return key;
}

optional_idx DomainKeyLineage::CommonKey(idx_t left, idx_t right) const {
	auto depth = MinValue(key_lineage[left].depth, key_lineage[right].depth);
	auto l = LiftKey(left, depth);
	auto r = LiftKey(right, depth);
	if (!l.IsValid() || !r.IsValid()) {
		return {};
	}
	left = l.GetIndex();
	right = r.GetIndex();
	if (left == right) {
		return left;
	}
	auto levels = MinValue(key_lineage[left].ancestors.size(), key_lineage[right].ancestors.size());
	for (idx_t level = levels; level-- > 0;) {
		auto &left_ancestors = key_lineage[left].ancestors;
		auto &right_ancestors = key_lineage[right].ancestors;
		if (level < left_ancestors.size() && level < right_ancestors.size() &&
		    left_ancestors[level] != right_ancestors[level]) {
			left = left_ancestors[level];
			right = right_ancestors[level];
		}
	}
	auto &left_ancestors = key_lineage[left].ancestors;
	auto &right_ancestors = key_lineage[right].ancestors;
	if (left_ancestors.empty() || right_ancestors.empty() || left_ancestors[0] != right_ancestors[0]) {
		return {};
	}
	return left_ancestors[0];
}

bool DomainKeyLineage::Contains(TableIndex producer_id, const vector<ColumnBinding> &originals,
                                const vector<ColumnBinding> &demands) const {
	D_ASSERT(!originals.empty() && originals.size() == demands.size());
	auto producer = producer_lineage.find(producer_id);
	if (producer == producer_lineage.end()) {
		return false;
	}
	vector<pair<idx_t, idx_t>> keys;
	auto depth = producer->second.depth;
	for (idx_t index = 0; index < originals.size(); index++) {
		auto left = producer_keys.find(originals[index]);
		auto right = producer_keys.find(demands[index]);
		if (left == producer_keys.end() || right == producer_keys.end()) {
			return false;
		}
		auto common = CommonKey(left->second, right->second);
		if (!common.IsValid()) {
			return false;
		}
		depth = MinValue(depth, key_lineage[common.GetIndex()].depth);
		keys.emplace_back(left->second, right->second);
	}
	if (depth < producer->second.unfiltered_depth) {
		return false;
	}
	// All columns must agree at one producer to preserve tuple correlation.
	for (auto &key : keys) {
		auto left = LiftKey(key.first, depth);
		auto right = LiftKey(key.second, depth);
		if (!left.IsValid() || !right.IsValid() || left.GetIndex() != right.GetIndex()) {
			return false;
		}
	}
	return true;
}

} // namespace duckdb
