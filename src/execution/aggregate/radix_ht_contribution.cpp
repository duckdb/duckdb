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

idx_t RadixHTContribution::NativeSizeInBytes() const {
	idx_t size = 0;
	for (auto &partitions : native) {
		for (auto &partition : partitions) {
			for (auto &input : partition) {
				size += input->Rows().SizeInBytes();
			}
		}
	}
	return size;
}

idx_t RadixHTContribution::MaximumRadixBits() const {
	idx_t result = 0;
	for (idx_t bits = 0; bits < native.size(); bits++) {
		if (!native[bits].empty() || !exported[bits].empty()) {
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
	exported_bytes = 0;
	largest_exported_partition = 0;
	largest_partition_by_width.fill(0);
	indexed_groups = 0;
	if (error.HasError()) {
		error.Throw();
	}
}

void RadixHTContribution::Export(ClientContext &context, const AggregateStateSpillPlan &plan, idx_t batch_size,
                                 idx_t target_bits) {
	unique_ptr<AggregateStateExporter> exporter;
	for (idx_t bits = 0; bits < native.size(); bits++) {
		auto &inputs = native[bits];
		if (inputs.empty()) {
			continue;
		}
		// Inputs wider than the target keep their width
		const auto bucket_bits = MaxValue(bits, target_bits);
		auto &bucket = exported[bucket_bits];
		if (bucket.empty()) {
			bucket.resize(RadixPartitioning::NumberOfPartitions(bucket_bits));
		}
		const auto fanout = RadixPartitioning::NumberOfPartitions(bucket_bits - bits);
		for (idx_t i = 0; i < inputs.size(); i++) {
			if (inputs[i].empty()) {
				continue;
			}
			for (idx_t child = 0; child < fanout; child++) {
				auto &slot = bucket[i * fanout + child];
				if (slot.empty()) {
					slot.push_back(
					    make_uniq<ColumnDataCollection>(BufferManager::GetBufferManager(context), plan.exported_types));
				}
				// An append pins its destination's whole chunk, so a chunk holds one export batch at most
				slot.front()->SetChunkCapacity(batch_size);
			}
			idx_t previous_size = 0;
			for (idx_t child = 0; child < fanout; child++) {
				previous_size += bucket[i * fanout + child].front()->SizeInBytes();
			}
			for (auto &input : inputs[i]) {
				if (!exporter) {
					exporter = make_uniq<AggregateStateExporter>(context, plan, input->Rows(), batch_size);
				}
				exporter->Export(input->Rows(), bucket, i * fanout, bucket_bits);
				input.reset();
			}
			// A final partition can receive the largest exported partition of every width
			auto &largest = largest_partition_by_width[bucket_bits];
			const auto largest_before = largest;
			idx_t new_size = 0;
			for (idx_t child = 0; child < fanout; child++) {
				const auto slot_size = bucket[i * fanout + child].front()->SizeInBytes();
				new_size += slot_size;
				largest = MaxValue(largest, slot_size);
			}
			largest_exported_partition += largest - largest_before;
			exported_bytes += new_size - previous_size;
		}
		inputs.clear();
	}
}

} // namespace duckdb
