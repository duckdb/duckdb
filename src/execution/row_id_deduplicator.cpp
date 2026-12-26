#include "duckdb/execution/row_id_deduplicator.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/common/vector/vector_iterator.hpp"
#include "duckdb/execution/aggregate_hashtable.hpp"
#include "duckdb/main/client_context.hpp"

namespace duckdb {

RowIdDeduplicator::RowIdDeduplicator(ClientContext &context, vector<LogicalType> row_id_types_p)
    : context(context), row_id_types(std::move(row_id_types_p)),
      is_single_row_id(row_id_types.size() == 1 && row_id_types[0] == LogicalType::ROW_TYPE),
      addresses(LogicalType::POINTER, nullptr) {
	if (row_id_types.empty()) {
		throw InternalException("Cannot deduplicate an empty row ID");
	}
}

RowIdDeduplicator::~RowIdDeduplicator() {
}

idx_t RowIdDeduplicator::Register(DataChunk &input, idx_t row_id_start, optional_ptr<SelectionVector> sel) {
	if (row_id_start >= input.ColumnCount() || input.ColumnCount() - row_id_start != row_id_types.size()) {
		throw InternalException("Row ID column range does not match the deduplicator types");
	}
	for (idx_t i = 0; i < row_id_types.size(); i++) {
		if (input.data[row_id_start + i].GetType() != row_id_types[i]) {
			throw InternalException("Row ID type mismatch in deduplicator");
		}
	}
	auto count = input.size();
	if (count == 0) {
		return 0;
	}
	if (row_id_chunk.ColumnCount() == 0) {
		row_id_chunk.InitializeEmpty(row_id_types);
	}
	for (idx_t i = 0; i < row_id_types.size(); i++) {
		row_id_chunk.data[i].Reference(input.data[row_id_start + i]);
	}
	row_id_chunk.SetCardinalityUnsafe(count);
	return Register(row_id_chunk, sel);
}

idx_t RowIdDeduplicator::Register(const Vector &row_ids, idx_t count, optional_ptr<SelectionVector> sel) {
	if (row_id_types.size() != 1 || row_ids.GetType() != row_id_types[0]) {
		throw InternalException("Single row ID vector does not match the deduplicator types");
	}
	if (count > row_ids.size()) {
		throw InternalException("Row ID count exceeds vector size");
	}
	if (count == 0) {
		return 0;
	}
	if (row_id_chunk.ColumnCount() == 0) {
		row_id_chunk.InitializeEmpty(row_id_types);
	}
	row_id_chunk.data[0].Reference(row_ids);
	row_id_chunk.SetCardinalityUnsafe(count);
	return Register(row_id_chunk, sel);
}

idx_t RowIdDeduplicator::Register(DataChunk &row_ids, optional_ptr<SelectionVector> sel) {
	auto count = row_ids.size();
	if (count == 0) {
		return 0;
	}
	if (!hash_table && is_single_row_id && count <= SMALL_ID_MAX_CHUNK_SIZE) {
		auto distinct = TryRegisterSmall(row_ids.data[0], count, sel);
		if (distinct.IsValid()) {
			return distinct.GetIndex();
		}
	}
	if (!hash_table) {
		InitializeHashTable();
	}
	return RegisterHashTable(row_ids, sel);
}

optional_idx RowIdDeduplicator::TryRegisterSmall(const Vector &row_ids, idx_t count,
                                                 optional_ptr<SelectionVector> sel) {
	if (sel && sel->Capacity() < count) {
		sel->Initialize(count);
	}
	auto values = row_ids.Values<row_t>();
	const idx_t prev_count = small_count;
	idx_t distinct_count = 0;
	for (idx_t i = 0; i < count; i++) {
		auto entry = values[i];
		if (!entry.IsValid()) {
			small_count = prev_count;
			return optional_idx();
		}
		auto row_id = entry.GetValue();
		bool seen = false;
		for (idx_t j = 0; j < small_count; j++) {
			if (small_ids[j] == row_id) {
				seen = true;
				break;
			}
		}
		if (seen) {
			continue;
		}
		if (small_count == SMALL_ID_CAPACITY) {
			small_count = prev_count;
			return optional_idx();
		}
		small_ids[small_count++] = row_id;
		if (sel) {
			sel->set_index(distinct_count, i);
		}
		distinct_count++;
	}
	return distinct_count;
}

void RowIdDeduplicator::InitializeHashTable() {
	D_ASSERT(!hash_table);
	auto ht = make_uniq<GroupedAggregateHashTable>(context, Allocator::Get(context), row_id_types);
	if (small_count > 0) {
		addresses.Reserve(STANDARD_VECTOR_SIZE);
		for (idx_t offset = 0; offset < small_count; offset += STANDARD_VECTOR_SIZE) {
			auto batch_size = MinValue<idx_t>(small_count - offset, STANDARD_VECTOR_SIZE);
			DataChunk small_chunk;
			small_chunk.data.emplace_back(LogicalType::ROW_TYPE, data_ptr_cast(small_ids.data() + offset), batch_size);
			small_chunk.CheckCardinality(batch_size);
			ht->FindOrCreateGroups(small_chunk, addresses);
		}
	}
	if (row_id_chunk.ColumnCount() == 0) {
		row_id_chunk.InitializeEmpty(row_id_types);
	}
	hash_table = std::move(ht);
	small_count = 0;
}

idx_t RowIdDeduplicator::RegisterHashTable(DataChunk &row_ids, optional_ptr<SelectionVector> sel) {
	D_ASSERT(hash_table);
	auto count = row_ids.size();
	D_ASSERT(count > 0);
	addresses.Reserve(count);
	auto &result_sel = sel ? *sel : new_groups;
	if (result_sel.Capacity() < count) {
		result_sel.Initialize(count);
	}
	auto distinct_count = hash_table->FindOrCreateGroups(row_ids, addresses, result_sel);
	if (sel) {
		// The hash table may discover new groups in probe order rather than input order.
		result_sel.Sort(distinct_count);
	}
	return distinct_count;
}

} // namespace duckdb
