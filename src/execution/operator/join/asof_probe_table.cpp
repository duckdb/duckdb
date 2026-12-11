#include "duckdb/execution/operator/join/asof_probe_table.hpp"

#include "duckdb/common/numeric_utils.hpp"
#include "duckdb/common/operator/comparison_operators.hpp"
#include "duckdb/common/radix.hpp"
#include "duckdb/common/types/hash.hpp"
#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/common/vector/vector_iterator.hpp"
#include "duckdb/common/vector/vector_writer.hpp"
#include "duckdb/execution/operator/join/physical_asof_join.hpp"
#include "duckdb/storage/buffer_manager.hpp"

namespace duckdb {

//===--------------------------------------------------------------------===//
// Encoding
//===--------------------------------------------------------------------===//
static bool IsFixedWidth(const LogicalType &type) {
	if (type.id() == LogicalTypeId::TIME_TZ) {
		return false;
	}
	switch (type.InternalType()) {
	case PhysicalType::BOOL:
	case PhysicalType::INT8:
	case PhysicalType::INT16:
	case PhysicalType::INT32:
	case PhysicalType::INT64:
	case PhysicalType::UINT8:
	case PhysicalType::UINT16:
	case PhysicalType::UINT32:
	case PhysicalType::UINT64:
	case PhysicalType::FLOAT:
	case PhysicalType::DOUBLE:
		return true;
	default:
		return false;
	}
}

//! Bits that order and compare like the value, as Radix orders them
template <class T>
static inline uint64_t OrderBits(T value) {
	if (std::is_signed<T>::value) {
		return uint64_t(int64_t(value)) ^ (uint64_t(1) << 63);
	}
	return uint64_t(value);
}

template <>
inline uint64_t OrderBits(float value) {
	return Radix::EncodeFloat(value);
}

template <>
inline uint64_t OrderBits(double value) {
	return Radix::EncodeDouble(value);
}

//! Write the order bits of each row to result[row * stride + offset], and set null_bit in result[row * stride] if NULL
template <class T>
static void EncodeTyped(const Vector &input, unsafe_vector<uint64_t> &result, idx_t stride, idx_t offset,
                        uint64_t null_bit) {
	for (auto entry : input.Values<T>()) {
		const auto row = entry.GetIndex() * stride;
		if (entry.IsValid()) {
			result[row + offset] = OrderBits(entry.GetValueUnsafe());
		} else {
			result[row + offset] = 0;
			result[row] |= null_bit;
		}
	}
}

static void EncodeFixedWidth(const Vector &input, unsafe_vector<uint64_t> &result, idx_t stride, idx_t offset,
                             uint64_t null_bit) {
	switch (input.GetType().InternalType()) {
	case PhysicalType::BOOL:
	case PhysicalType::UINT8:
		EncodeTyped<uint8_t>(input, result, stride, offset, null_bit);
		break;
	case PhysicalType::INT8:
		EncodeTyped<int8_t>(input, result, stride, offset, null_bit);
		break;
	case PhysicalType::INT16:
		EncodeTyped<int16_t>(input, result, stride, offset, null_bit);
		break;
	case PhysicalType::INT32:
		EncodeTyped<int32_t>(input, result, stride, offset, null_bit);
		break;
	case PhysicalType::INT64:
		EncodeTyped<int64_t>(input, result, stride, offset, null_bit);
		break;
	case PhysicalType::UINT16:
		EncodeTyped<uint16_t>(input, result, stride, offset, null_bit);
		break;
	case PhysicalType::UINT32:
		EncodeTyped<uint32_t>(input, result, stride, offset, null_bit);
		break;
	case PhysicalType::UINT64:
		EncodeTyped<uint64_t>(input, result, stride, offset, null_bit);
		break;
	case PhysicalType::FLOAT:
		EncodeTyped<float>(input, result, stride, offset, null_bit);
		break;
	case PhysicalType::DOUBLE:
		EncodeTyped<double>(input, result, stride, offset, null_bit);
		break;
	default:
		throw InternalException("ASOF probe cannot encode %s as fixed width", input.GetType().ToString());
	}
}

static void ReadStrings(const Vector &input, unsafe_vector<string_t> &result) {
	for (auto entry : input.Values<string_t>()) {
		result[entry.GetIndex()] = entry.GetValueUnsafe();
	}
}

//===--------------------------------------------------------------------===//
// AsOfProbeKeys
//===--------------------------------------------------------------------===//
AsOfProbeKeys::AsOfProbeKeys(const AsOfProbeTable &table)
    : table(table), key_bytes(LogicalType::BLOB), value_bytes(LogicalType::BLOB) {
	const auto &types = table.op.join_key_types;
	if (table.fixed_keys) {
		fixed_keys.resize(STANDARD_VECTOR_SIZE * (table.key_count + 1));
	} else {
		byte_keys.resize(STANDARD_VECTOR_SIZE);
		if (!table.varchar_key) {
			key_columns.InitializeEmpty(
			    vector<LogicalType>(types.begin(), types.begin() + NumericCast<int64_t>(table.key_count)));
		}
	}
	if (table.fixed_value) {
		fixed_values.resize(STANDARD_VECTOR_SIZE);
	} else {
		byte_values.resize(STANDARD_VECTOR_SIZE);
		value_column.InitializeEmpty({types.back()});
	}
}

void AsOfProbeKeys::Encode(DataChunk &keys) {
	count = keys.size();
	table.op.MaskUnmatchableKeys(keys, valid);

	if (table.fixed_keys) {
		const auto width = table.key_count + 1;
		for (idx_t i = 0; i < count; ++i) {
			fixed_keys[i * width] = 0;
		}
		for (idx_t col_idx = 0; col_idx < table.key_count; ++col_idx) {
			EncodeFixedWidth(keys.data[col_idx], fixed_keys, width, col_idx + 1, uint64_t(1) << col_idx);
		}
	} else if (table.varchar_key) {
		ReadStrings(keys.data[0], byte_keys);
	} else {
		for (idx_t col_idx = 0; col_idx < table.key_count; ++col_idx) {
			key_columns.data[col_idx].Reference(keys.data[col_idx]);
		}
		key_columns.CheckCardinality(count);
		key_bytes.Initialize();
		CreateSortKeyHelpers::CreateSortKey(key_columns, table.key_modifiers, key_bytes);
		ReadStrings(key_bytes, byte_keys);
	}

	auto &value = keys.data.back();
	if (table.fixed_value) {
		EncodeFixedWidth(value, fixed_values, 1, 0, 0);
		if (table.value_descending) {
			for (idx_t i = 0; i < count; ++i) {
				fixed_values[i] = ~fixed_values[i];
			}
		}
	} else {
		value_column.data[0].Reference(value);
		value_column.CheckCardinality(count);
		value_bytes.Initialize();
		CreateSortKeyHelpers::CreateSortKey(value_column, {table.value_modifiers}, value_bytes);
		ReadStrings(value_bytes, byte_values);
	}
}

//===--------------------------------------------------------------------===//
// AsOfProbeRightState
//===--------------------------------------------------------------------===//
AsOfProbeRightState::AsOfProbeRightState(ClientContext &client, AsOfProbeTable &table)
    : executor(client), encoded(table) {
	for (const auto &cond : table.op.conditions) {
		executor.AddExpression(cond.GetRHS());
	}
	keys.Initialize(client, table.op.join_key_types);
}

//===--------------------------------------------------------------------===//
// AsOfProbeTable
//===--------------------------------------------------------------------===//
AsOfProbeTable::AsOfProbeTable(ClientContext &client, const PhysicalAsOfJoin &op, idx_t threshold)
    : op(op), threshold(threshold), memory_limit(BufferManager::GetBufferManager(client).GetOperatorMemoryLimit()),
      value_modifiers(op.lhs_orders[0].type, op.lhs_orders[0].null_order), capturing(true),
      heap(BufferAllocator::Get(client)) {
	const auto &types = op.join_key_types;
	key_count = types.size() - 1;
	fixed_keys = true;
	for (idx_t col_idx = 0; col_idx < key_count; ++col_idx) {
		fixed_keys = fixed_keys && IsFixedWidth(types[col_idx]);
		key_modifiers.emplace_back(OrderType::ASCENDING, OrderByNullType::NULLS_LAST);
	}
	fixed_keys = fixed_keys && key_count < 64;
	//	A single VARCHAR equality compares as its bytes
	varchar_key = !fixed_keys && key_count == 1 && types[0].id() == LogicalTypeId::VARCHAR &&
	              op.conditions[0].GetComparisonType() == ExpressionType::COMPARE_EQUAL;
	fixed_value = IsFixedWidth(types.back());
	value_descending = value_modifiers.order_type == OrderType::DESCENDING;
	strict = op.comparison_type == ExpressionType::COMPARE_GREATERTHAN ||
	         op.comparison_type == ExpressionType::COMPARE_LESSTHAN;

	right_capture = make_uniq<ColumnDataCollection>(client, op.children[1].get().GetTypes());
	buffer_types = op.children[0].get().GetTypes();
	buffer_types.emplace_back(LogicalType::UBIGINT);
	buffer = make_uniq<ColumnDataCollection>(client, buffer_types);
}

bool AsOfProbeTable::CanProbe(const PhysicalAsOfJoin &op) {
	switch (op.join_type) {
	case JoinType::INNER:
	case JoinType::LEFT:
	case JoinType::RIGHT:
	case JoinType::OUTER:
		break;
	default:
		return false;
	}
	//	The probe keeps no input partitions
	if (!op.partition_infos.empty()) {
		return false;
	}
	//	The right rows the probe gives back are sorted, so a volatile right key would be evaluated twice
	for (const auto &partition : op.rhs_partitions) {
		if (partition->IsVolatile()) {
			return false;
		}
	}
	for (const auto &order : op.rhs_orders) {
		if (order.expression->IsVolatile()) {
			return false;
		}
	}
	return true;
}

bool AsOfProbeTable::SinkRight(AsOfProbeRightState &state, DataChunk &chunk,
                               unique_ptr<ColumnDataCollection> &released) {
	if (!capturing) {
		return false;
	}
	auto &encoded = state.encoded;
	state.keys.Reset();
	state.executor.Execute(chunk, state.keys);
	encoded.Encode(state.keys);

	lock_guard<mutex> guard(capture_lock);
	if (!right_capture) {
		return false;
	}
	right_capture->Append(chunk);
	const auto base = right_count;
	right_count += chunk.size();
	if (right_count <= threshold && right_count <= NumericLimits<uint32_t>::Maximum()) {
		const auto width = key_count + 1;
		for (idx_t i = 0; i < chunk.size(); ++i) {
			if (!encoded.valid.RowIsValid(i)) {
				continue;
			}
			right_key_rows.push_back(UnsafeNumericCast<uint32_t>(base + i));
			if (fixed_keys) {
				const auto key = encoded.fixed_keys.data() + i * width;
				right_fixed_keys.insert(right_fixed_keys.end(), key, key + width);
			} else {
				right_byte_keys.push_back(heap.AddBlob(encoded.byte_keys[i]));
			}
			if (fixed_value) {
				right_fixed_values.push_back(encoded.fixed_values[i]);
			} else {
				right_byte_values.push_back(heap.AddBlob(encoded.byte_values[i]));
			}
		}
		if (!IsTooLarge()) {
			return true;
		}
	}

	//	Too large to probe, so the right side is sorted after all
	capturing = false;
	released = std::move(right_capture);
	unsafe_vector<uint64_t>().swap(right_fixed_keys);
	unsafe_vector<string_t>().swap(right_byte_keys);
	unsafe_vector<uint64_t>().swap(right_fixed_values);
	unsafe_vector<string_t>().swap(right_byte_values);
	unsafe_vector<uint32_t>().swap(right_key_rows);
	heap.Destroy();
	return false;
}

bool AsOfProbeTable::IsTooLarge() const {
	//	Building copies the right rows once more
	const auto row_bytes = right_capture->SizeInBytes() * 2;
	const auto key_bytes = (right_fixed_keys.capacity() + right_fixed_values.capacity()) * sizeof(uint64_t) +
	                       (right_byte_keys.capacity() + right_byte_values.capacity()) * sizeof(string_t) +
	                       right_key_rows.capacity() * sizeof(uint32_t) + heap.SizeInBytes();
	return row_bytes + key_bytes > memory_limit;
}

idx_t AsOfProbeTable::FindSlot(const unsafe_vector<uint64_t> &fixed, const unsafe_vector<string_t> &bytes,
                               idx_t row) const {
	if (fixed_keys) {
		const auto width = key_count + 1;
		const auto key = fixed.data() + row * width;
		hash_t hash = key[0];
		for (idx_t i = 1; i < width; ++i) {
			hash = Hash<uint64_t>(hash ^ key[i]);
		}
		for (auto slot = hash & slot_mask;; slot = (slot + 1) & slot_mask) {
			if (slot_groups[slot] == DConstants::INVALID_INDEX) {
				return slot;
			}
			const auto candidate = slot_fixed_keys.data() + slot * width;
			idx_t i = 0;
			while (i < width && candidate[i] == key[i]) {
				++i;
			}
			if (i == width) {
				return slot;
			}
		}
	}
	const auto &key = bytes[row];
	for (auto slot = Hash(key.GetData(), key.GetSize()) & slot_mask;; slot = (slot + 1) & slot_mask) {
		if (slot_groups[slot] == DConstants::INVALID_INDEX || Equals::Operation(slot_byte_keys[slot], key)) {
			return slot;
		}
	}
}

idx_t AsOfProbeTable::FindGroup(const unsafe_vector<uint64_t> &fixed, const unsafe_vector<string_t> &bytes,
                                idx_t row) const {
	return slot_groups[FindSlot(fixed, bytes, row)];
}

idx_t AsOfProbeTable::AddGroup(idx_t key) {
	const auto slot = FindSlot(right_fixed_keys, right_byte_keys, key);
	if (slot_groups[slot] == DConstants::INVALID_INDEX) {
		slot_groups[slot] = group_count++;
		if (fixed_keys) {
			const auto width = key_count + 1;
			memcpy(slot_fixed_keys.data() + slot * width, right_fixed_keys.data() + key * width,
			       width * sizeof(uint64_t));
		} else {
			slot_byte_keys[slot] = right_byte_keys[key];
		}
	}
	return slot_groups[slot];
}

void AsOfProbeTable::Build(ClientContext &client) {
	const auto &right_types = op.children[1].get().GetTypes();
	const idx_t row_count = right_count;
	const idx_t keyed_rows = right_key_rows.size();
	idx_t capacity = 16;
	while (capacity < 2 * keyed_rows) {
		capacity *= 2;
	}
	slot_mask = capacity - 1;
	slot_groups.resize(capacity);
	std::fill(slot_groups.begin(), slot_groups.end(), DConstants::INVALID_INDEX);
	if (fixed_keys) {
		slot_fixed_keys.resize(capacity * (key_count + 1));
	} else {
		slot_byte_keys.resize(capacity);
	}

	//	The (group, value) of each right row that can match, by its index among them
	struct Entry {
		idx_t group;
		uint64_t value;
		uint32_t key;
	};
	vector<Entry> entries;
	entries.reserve(keyed_rows);
	for (idx_t key = 0; key < keyed_rows; ++key) {
		entries.push_back({AddGroup(key), fixed_value ? right_fixed_values[key] : 0, UnsafeNumericCast<uint32_t>(key)});
	}
	//	Allocated through the buffer manager, so the memory limit covers the rows
	right_rows.Initialize(BufferAllocator::Get(client), right_types, row_count + 1);
	for (auto &chunk : right_capture->Chunks()) {
		right_rows.Append(chunk, VectorAppendMode::ALLOW_RESIZE);
	}
	right_capture.reset();

	std::sort(entries.begin(), entries.end(), [&](const Entry &lhs, const Entry &rhs) {
		if (lhs.group != rhs.group) {
			return lhs.group < rhs.group;
		}
		if (fixed_value) {
			if (lhs.value != rhs.value) {
				return lhs.value < rhs.value;
			}
		} else if (!Equals::Operation(right_byte_values[lhs.key], right_byte_values[rhs.key])) {
			return LessThan::Operation(right_byte_values[lhs.key], right_byte_values[rhs.key]);
		}
		return lhs.key < rhs.key;
	});
	group_begin.resize(group_count);
	group_end.resize(group_count);
	for (idx_t i = 0; i < entries.size(); ++i) {
		const auto &entry = entries[i];
		if (i == 0 || entries[i - 1].group != entry.group) {
			group_begin[entry.group] = i;
		}
		group_end[entry.group] = i + 1;
		if (fixed_value) {
			sorted_fixed_values.push_back(entry.value);
		} else {
			sorted_byte_values.push_back(right_byte_values[entry.key]);
		}
		sorted_rows.push_back(right_key_rows[entry.key]);
	}
	//	The slots and sorted values hold what the left side needs
	unsafe_vector<uint64_t>().swap(right_fixed_keys);
	unsafe_vector<string_t>().swap(right_byte_keys);
	unsafe_vector<uint64_t>().swap(right_fixed_values);
	unsafe_vector<string_t>().swap(right_byte_values);
	unsafe_vector<uint32_t>().swap(right_key_rows);

	//	Unmatched left rows point at a row of NULLs
	DataChunk nulls;
	nulls.Initialize(client, right_types, 1);
	for (idx_t col_idx = 0; col_idx < right_types.size(); ++col_idx) {
		nulls.data[col_idx].Reference(Value(right_types[col_idx]), count_t(1));
	}
	nulls.CheckCardinality(1);
	right_rows.Append(nulls, VectorAppendMode::ALLOW_RESIZE);
	null_row = row_count;

	if (IsRightOuterJoin(op.join_type)) {
		right_matched.assign(row_count, false);
	}
	active = true;
}

void AsOfProbeTable::Probe(const AsOfProbeKeys &keys, unsafe_vector<idx_t> &matches) const {
	if (fixed_value) {
		ProbeValues<true>(keys, matches);
	} else {
		ProbeValues<false>(keys, matches);
	}
}

template <bool FIXED_VALUE>
void AsOfProbeTable::ProbeValues(const AsOfProbeKeys &keys, unsafe_vector<idx_t> &matches) const {
	for (idx_t i = 0; i < keys.count; ++i) {
		matches[i] = null_row;
		if (!keys.valid.RowIsValid(i)) {
			continue;
		}
		const auto group = FindGroup(keys.fixed_keys, keys.byte_keys, i);
		if (group == DConstants::INVALID_INDEX) {
			continue;
		}
		//	Find the first right value past the left value, so the one before it matches
		const auto begin = group_begin[group];
		idx_t lo = begin;
		idx_t hi = group_end[group];
		while (lo < hi) {
			const auto mid = lo + (hi - lo) / 2;
			bool before;
			if (FIXED_VALUE) {
				before = strict ? sorted_fixed_values[mid] < keys.fixed_values[i]
				                : sorted_fixed_values[mid] <= keys.fixed_values[i];
			} else {
				before = strict ? LessThan::Operation(sorted_byte_values[mid], keys.byte_values[i])
				                : !LessThan::Operation(keys.byte_values[i], sorted_byte_values[mid]);
			}
			//	Branch free, since the comparison is unpredictable
			lo = before ? mid + 1 : lo;
			hi = before ? hi : mid;
		}
		if (lo > begin) {
			matches[i] = sorted_rows[lo - 1];
		}
	}
}

//===--------------------------------------------------------------------===//
// AsOfProbeLocalState
//===--------------------------------------------------------------------===//
AsOfProbeLocalState::AsOfProbeLocalState(ClientContext &client, AsOfProbeTable &table)
    : table(table), executor(client), encoded(table) {
	for (const auto &cond : table.op.conditions) {
		executor.AddExpression(cond.GetLHS());
	}
	keys.Initialize(client, table.op.join_key_types);
	matches.resize(STANDARD_VECTOR_SIZE);
	sel.Initialize();
	out.Initialize(client, table.buffer_types);
	buffer = make_uniq<ColumnDataCollection>(client, table.buffer_types);
	buffer->InitializeAppend(append_state);
	right_matched.assign(table.right_matched.size(), false);
}

void AsOfProbeLocalState::Sink(DataChunk &chunk) {
	const auto count = chunk.size();
	keys.Reset();
	executor.Execute(chunk, keys);
	encoded.Encode(keys);
	table.Probe(encoded, matches);

	const bool keep_unmatched = IsLeftOuterJoin(table.op.join_type);
	const bool mark_right = !right_matched.empty();
	idx_t kept = 0;
	for (idx_t i = 0; i < count; ++i) {
		const bool matched = matches[i] != table.null_row;
		if (matched && mark_right) {
			right_matched[matches[i]] = true;
		}
		if (matched || keep_unmatched) {
			sel.set_index(kept++, i);
		}
	}
	if (!kept) {
		return;
	}

	out.Reset();
	for (idx_t col_idx = 0; col_idx < chunk.ColumnCount(); ++col_idx) {
		if (kept == count) {
			out.data[col_idx].Reference(chunk.data[col_idx]);
		} else {
			out.data[col_idx].Slice(chunk.data[col_idx], sel, kept);
		}
	}
	auto rows = FlatVector::Writer<uint64_t>(out.data.back(), kept);
	for (idx_t i = 0; i < kept; ++i) {
		rows.WriteValue(matches[sel.get_index(i)]);
	}
	out.CheckCardinality(kept);
	buffer->Append(append_state, out);
}

void AsOfProbeLocalState::Combine() {
	lock_guard<mutex> guard(table.lock);
	table.buffer->Combine(*buffer);
	for (idx_t row = 0; row < right_matched.size(); ++row) {
		if (right_matched[row]) {
			table.right_matched[row] = true;
		}
	}
}

//===--------------------------------------------------------------------===//
// Source
//===--------------------------------------------------------------------===//
AsOfProbeGlobalSourceState::AsOfProbeGlobalSourceState(AsOfProbeTable &table)
    : table(table), scanned_chunks(0), next_right(0) {
	table.buffer->InitializeScan(scan_state);
}

idx_t AsOfProbeGlobalSourceState::MaxThreads() {
	return MaxValue<idx_t>(table.buffer->ChunkCount(), 1);
}

ProgressData AsOfProbeGlobalSourceState::GetProgress() const {
	//	The joined chunks, then the right rows checked for a missing match
	const auto chunk_count = table.buffer->ChunkCount();
	const auto right_count = table.right_matched.size();
	ProgressData res;
	res.done = double(MinValue<idx_t>(scanned_chunks, chunk_count) + MinValue<idx_t>(next_right, right_count));
	res.total = double(chunk_count + right_count);
	if (res.total == 0) {
		res.done = res.total = 1;
	}
	return res;
}

AsOfProbeLocalSourceState::AsOfProbeLocalSourceState(AsOfProbeGlobalSourceState &gsource) {
	gsource.table.buffer->InitializeScanChunk(scan_chunk);
}

SourceResultType AsOfProbeLocalSourceState::GetData(AsOfProbeGlobalSourceState &gsource, DataChunk &chunk) {
	auto &table = gsource.table;
	const auto &op = table.op;
	const auto left_columns = table.buffer_types.size() - 1;

	if (!joined_done) {
		scan_chunk.Reset();
		if (table.buffer->Scan(gsource.scan_state, local_scan, scan_chunk)) {
			++gsource.scanned_chunks;
			const auto count = scan_chunk.size();
			for (idx_t col_idx = 0; col_idx < left_columns; ++col_idx) {
				chunk.data[col_idx].Reference(scan_chunk.data[col_idx]);
			}
			SelectionVector sel(count);
			for (auto entry : scan_chunk.data[left_columns].Values<uint64_t>()) {
				sel.set_index(entry.GetIndex(), entry.GetValueUnsafe());
			}
			for (idx_t col_idx = 0; col_idx < op.right_projection_map.size(); ++col_idx) {
				const auto &source = table.right_rows.data[op.right_projection_map[col_idx]];
				chunk.data[left_columns + col_idx].Slice(source, sel, count);
			}
			chunk.CheckCardinality(count);
			return SourceResultType::HAVE_MORE_OUTPUT;
		}
		joined_done = true;
	}

	//	The right rows that no left row matched
	const auto row_count = table.right_matched.size();
	while (true) {
		const auto begin = gsource.next_right.fetch_add(STANDARD_VECTOR_SIZE);
		if (begin >= row_count) {
			return SourceResultType::FINISHED;
		}
		const auto end = MinValue<idx_t>(begin + STANDARD_VECTOR_SIZE, row_count);
		SelectionVector sel(end - begin);
		idx_t count = 0;
		for (auto row = begin; row < end; ++row) {
			if (!table.right_matched[row]) {
				sel.set_index(count++, row);
			}
		}
		if (!count) {
			continue;
		}
		for (idx_t col_idx = 0; col_idx < left_columns; ++col_idx) {
			chunk.data[col_idx].Reference(Value(chunk.data[col_idx].GetType()), count_t(count));
		}
		for (idx_t col_idx = 0; col_idx < op.right_projection_map.size(); ++col_idx) {
			const auto &source = table.right_rows.data[op.right_projection_map[col_idx]];
			chunk.data[left_columns + col_idx].Slice(source, sel, count);
		}
		chunk.CheckCardinality(count);
		return SourceResultType::HAVE_MORE_OUTPUT;
	}
}

} // namespace duckdb
