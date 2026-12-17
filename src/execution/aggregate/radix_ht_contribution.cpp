#include "duckdb/execution/aggregate/radix_ht_contribution.hpp"

#include "duckdb/common/error_data.hpp"
#include "duckdb/execution/aggregate/aggregate_state_spilling.hpp"
#include "duckdb/execution/aggregate_hashtable.hpp"
#include "duckdb/storage/buffer_manager.hpp"

namespace duckdb {

void RadixHTContribution::Append(GroupedAggregateHashTable &ht, optional_idx next_radix_bits) {
	const auto group_count = ht.GetAdaptivityState().LookupsSkipped() ? 0 : ht.Count();
	auto data = ht.AcquireData(next_radix_bits);
	for (auto &input : data) {
		auto &partitions = native[input.radix_bits];
		if (partitions.empty()) {
			partitions.resize(RadixPartitioning::NumberOfPartitions(input.radix_bits));
		}
		partitions[input.partition_index].push_back(std::move(input.data));
	}
	indexed_groups = group_count;
}

bool RadixHTContribution::CanScanDirectly() const {
	for (auto &partitions : raw) {
		if (!partitions.empty()) {
			return false;
		}
	}
	return exported_bytes == 0 && NativeCount() == indexed_groups;
}

idx_t RadixHTContribution::NativeCount() const {
	idx_t count = 0;
	for (auto &partitions : native) {
		for (auto &partition : partitions) {
			for (auto &input : partition) {
				count += input->Rows().Count();
			}
		}
	}
	return count;
}

idx_t RadixHTContribution::MaximumRadixBits() const {
	idx_t result = 0;
	for (idx_t bits = 0; bits < native.size(); bits++) {
		if (!native[bits].empty() || !exported[bits].empty() || !raw[bits].empty()) {
			result = bits;
		}
	}
	return result;
}

void RadixHTContribution::Clear() {
	ErrorData error;
	for (auto &partitions : native) {
		for (auto &partition : partitions) {
			AggregateData::Clear(partition, error);
		}
		partitions.clear();
	}
	for (auto &partitions : exported) {
		partitions.clear();
	}
	for (auto &partitions : raw) {
		partitions.clear();
	}
	in_combined_hll = false;
	exported_bytes = 0;
	indexed_groups = 0;
	if (error.HasError()) {
		error.Throw();
	}
}

void RadixHTContribution::Export(ClientContext &context, const AggregateStateSpillPlan &plan, idx_t batch_size) {
	unique_ptr<AggregateStateExporter> exporter;
	for (idx_t bits = 0; bits < native.size(); bits++) {
		auto &inputs = native[bits];
		if (inputs.empty()) {
			continue;
		}
		auto &bucket = exported[bits];
		if (bucket.empty()) {
			bucket.resize(inputs.size());
		}
		for (idx_t i = 0; i < inputs.size(); i++) {
			if (inputs[i].empty()) {
				continue;
			}
			if (bucket[i].empty()) {
				bucket[i].push_back(
				    make_uniq<ColumnDataCollection>(BufferManager::GetBufferManager(context), plan.exported_types));
			}
			auto &target = *bucket[i].front();
			const auto previous_size = target.SizeInBytes();
			for (auto &input : inputs[i]) {
				if (!exporter) {
					exporter = make_uniq<AggregateStateExporter>(context, plan, input->Rows(), batch_size);
				}
				exporter->Export(input->Rows(), target);
				input.reset();
			}
			exported_bytes += target.SizeInBytes() - previous_size;
		}
		inputs.clear();
	}
}

} // namespace duckdb
