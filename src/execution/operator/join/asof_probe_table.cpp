#include "duckdb/execution/operator/join/asof_probe_table.hpp"

#include "duckdb/common/numeric_utils.hpp"
#include "duckdb/common/operator/comparison_operators.hpp"
#include "duckdb/common/radix.hpp"
#include "duckdb/common/types/hash.hpp"
#include "duckdb/common/vector/array_vector.hpp"
#include "duckdb/common/vector/dictionary_vector.hpp"
#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/common/vector/list_vector.hpp"
#include "duckdb/common/vector/struct_vector.hpp"
#include "duckdb/common/vector/vector_iterator.hpp"
#include "duckdb/common/vector/vector_writer.hpp"
#include "duckdb/execution/operator/join/physical_asof_join.hpp"
#include "duckdb/logging/log_manager.hpp"
#include "duckdb/main/client_context.hpp"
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

idx_t AsOfProbeKeys::KeptSize() const {
	const auto width = table.key_count + 1;
	idx_t size = 0;
	for (idx_t i = 0; i < count; ++i) {
		if (!valid.RowIsValid(i)) {
			continue;
		}
		size += sizeof(uint32_t);
		size += table.fixed_keys ? width * sizeof(uint64_t) : sizeof(string_t) + byte_keys[i].GetSize();
		size += table.fixed_value ? sizeof(uint64_t) : sizeof(string_t) + byte_values[i].GetSize();
	}
	return size;
}

//===--------------------------------------------------------------------===//
// AsOfProbeMemory
//===--------------------------------------------------------------------===//
shared_ptr<AsOfProbeMemory> AsOfProbeMemory::Get(ClientContext &client) {
	return client.GetContext().GetRegisteredState().GetOrCreate<AsOfProbeMemory>("asof_probe_memory");
}

bool AsOfProbeMemory::Resize(ClientContext &client, idx_t &held, idx_t size) {
	lock_guard<mutex> guard(lock);
	const auto new_total = total - held + size;
	if (new_total == 0) {
		state.reset();
		total = held = 0;
		return true;
	}
	auto &context = client.GetContext();
	if (!state) {
		state = TemporaryMemoryManager::Get(context).Register(context);
	}
	//	The manager grants every state its minimum, so the probes never ask for more
	if (size > held && new_total > state->GetMinimumReservation()) {
		return false;
	}
	//	Update the manager in steps, so small chunks do not each take its lock
	const auto remaining = state->GetRemainingSize();
	if (new_total > remaining) {
		state->SetRemainingSizeAndUpdateReservation(context, MinValue(2 * new_total, state->GetMinimumReservation()));
	} else if (new_total < remaining / 4) {
		state->SetRemainingSizeAndUpdateReservation(context, new_total);
	}
	total = new_total;
	held = size;
	return true;
}

//===--------------------------------------------------------------------===//
// AsOfProbeRightState
//===--------------------------------------------------------------------===//
AsOfProbeRightState::AsOfProbeRightState(ClientContext &client, AsOfProbeTable &table)
    : client(client), executor(client), encoded(table), memory(table.memory) {
	for (const auto &cond : table.op.conditions) {
		executor.AddExpression(cond.GetRHS());
	}
	keys.Initialize(client, table.op.join_key_types);
}

AsOfProbeRightState::~AsOfProbeRightState() {
	memory->Resize(client, encoding, 0);
}

//===--------------------------------------------------------------------===//
// AsOfProbeTable
//===--------------------------------------------------------------------===//
AsOfProbeTable::AsOfProbeTable(ClientContext &client, const PhysicalAsOfJoin &op, idx_t threshold)
    : client(client), op(op), threshold(threshold), value_modifiers(op.lhs_orders[0].type, op.lhs_orders[0].null_order),
      capturing(true), right_count(0), heap(BufferAllocator::Get(client)) {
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
	memory = AsOfProbeMemory::Get(client);
	buffer_types = op.children[0].get().GetTypes();
	buffer_types.emplace_back(LogicalType::UBIGINT);
	buffer = make_uniq<ColumnDataCollection>(client, buffer_types);
}

AsOfProbeTable::~AsOfProbeTable() {
	memory->Resize(client, reserved, 0);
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
	//	A right side over the threshold is sorted, so its keys are not evaluated here
	if (ExceedsRows(right_count + chunk.size())) {
		lock_guard<mutex> guard(capture_lock);
		if (right_capture) {
			GiveUp(released, "rows");
		}
		return false;
	}
	const auto row_bytes = 2 * CopySize(chunk);
	auto &encoded = state.encoded;
	state.keys.Reset();
	state.executor.Execute(chunk, state.keys);
	//	Threads encode at the same time, so each holds its largest evaluated keys and their encoding
	const auto key_bytes = 2 * CopySize(state.keys);
	if (key_bytes > state.encoding && !memory->Resize(client, state.encoding, key_bytes)) {
		lock_guard<mutex> guard(capture_lock);
		if (right_capture) {
			GiveUp(released, "memory");
		}
		return false;
	}
	encoded.Encode(state.keys);

	lock_guard<mutex> guard(capture_lock);
	if (!right_capture) {
		return false;
	}
	//	Decide before copying the chunk, so a chunk that does not fit is sorted without a copy
	const auto count = right_count + chunk.size();
	const bool keep = CanKeep(count, row_bytes + encoded.KeptSize());
	if (keep) {
		right_capture->Append(chunk);
		const idx_t base = right_count;
		right_count = count;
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
	} else {
		GiveUp(released, ExceedsRows(count) ? "rows" : "memory");
	}
	return keep;
}

void AsOfProbeTable::GiveUp(unique_ptr<ColumnDataCollection> &released, const char *reason) {
	//	Too large to probe, so the right side is sorted after all
	DUCKDB_LOG(client, PhysicalOperatorLogType, op, "PhysicalAsOfJoin", "ProbeGiveUp",
	           {{"kept_rows", to_string(right_count.load())}, {"reason", reason}});
	capturing = false;
	released = std::move(right_capture);
	unsafe_vector<uint64_t>().swap(right_fixed_keys);
	unsafe_vector<string_t>().swap(right_byte_keys);
	unsafe_vector<uint64_t>().swap(right_fixed_values);
	unsafe_vector<string_t>().swap(right_byte_values);
	unsafe_vector<uint32_t>().swap(right_key_rows);
	heap.Destroy();
}

bool AsOfProbeTable::ExceedsRows(idx_t row_count) const {
	return row_count > threshold || row_count > NumericLimits<uint32_t>::Maximum();
}

bool AsOfProbeTable::CanKeep(idx_t row_count, idx_t chunk_bytes) {
	if (ExceedsRows(row_count)) {
		return false;
	}
	//	Building copies the right rows once more
	const auto row_bytes = right_capture->SizeInBytes() * 2 + chunk_bytes;
	const auto key_bytes = (right_fixed_keys.capacity() + right_fixed_values.capacity()) * sizeof(uint64_t) +
	                       (right_byte_keys.capacity() + right_byte_values.capacity()) * sizeof(string_t) +
	                       right_key_rows.capacity() * sizeof(uint32_t) + heap.SizeInBytes();
	const auto required = row_bytes + key_bytes + IndexSize(row_count);
	return memory->Resize(client, reserved, required);
}

void AsOfProbeTable::ReleaseMemory() {
	memory->Resize(client, reserved, 0);
}

//! The memory a copy of the count rows that sel selects takes, with strings and nested values counted wherever stored
static idx_t VectorCopySize(const Vector &vec, const SelectionVector &sel, idx_t count) {
	const auto physical_type = vec.GetType().InternalType();
	if (TypeIsConstantSize(physical_type)) {
		return count * GetTypeIdSize(physical_type);
	}
	switch (physical_type) {
	case PhysicalType::VARCHAR: {
		auto values = vec.Values<string_t>();
		idx_t bytes = 0;
		for (idx_t i = 0; i < count; ++i) {
			auto entry = values[sel.get_index(i)];
			if (entry.IsValid() && !entry.GetValue().IsInlined()) {
				bytes += entry.GetValue().GetSize();
			}
		}
		return count * sizeof(string_t) + bytes;
	}
	case PhysicalType::LIST: {
		//	Only the child elements these lists reach are copied, not the whole child
		auto lists = vec.Values<list_entry_t>();
		idx_t elements = 0;
		for (idx_t i = 0; i < count; ++i) {
			auto entry = lists[sel.get_index(i)];
			if (entry.IsValid()) {
				elements += entry.GetValue().length;
			}
		}
		const auto &child = ListVector::GetChild(vec);
		if (TypeIsConstantSize(child.GetType().InternalType())) {
			return count * sizeof(list_entry_t) + elements * GetTypeIdSize(child.GetType().InternalType());
		}
		SelectionVector child_sel(elements);
		idx_t next = 0;
		for (idx_t i = 0; i < count; ++i) {
			auto entry = lists[sel.get_index(i)];
			if (!entry.IsValid()) {
				continue;
			}
			const auto &list = entry.GetValue();
			for (idx_t k = 0; k < list.length; ++k) {
				child_sel.set_index(next++, list.offset + k);
			}
		}
		return count * sizeof(list_entry_t) + VectorCopySize(child, child_sel, elements);
	}
	case PhysicalType::ARRAY: {
		const auto array_size = ArrayType::GetSize(vec.GetType());
		const auto &child = ArrayVector::GetChild(vec);
		if (TypeIsConstantSize(child.GetType().InternalType())) {
			return count * array_size * GetTypeIdSize(child.GetType().InternalType());
		}
		//	The child holds the elements of the rows under a dictionary, or of the one row of a constant vector
		const bool is_dictionary = vec.GetVectorType() == VectorType::DICTIONARY_VECTOR;
		const bool is_constant = vec.GetVectorType() == VectorType::CONSTANT_VECTOR;
		SelectionVector child_sel(count * array_size);
		for (idx_t i = 0; i < count; ++i) {
			auto row = sel.get_index(i);
			if (is_dictionary) {
				row = DictionaryVector::SelVector(vec).get_index(row);
			} else if (is_constant) {
				row = 0;
			}
			for (idx_t k = 0; k < array_size; ++k) {
				child_sel.set_index(i * array_size + k, row * array_size + k);
			}
		}
		return VectorCopySize(child, child_sel, count * array_size);
	}
	case PhysicalType::STRUCT: {
		idx_t size = 0;
		for (auto &child : StructVector::GetEntries(vec)) {
			size += VectorCopySize(child, sel, count);
		}
		return size;
	}
	default:
		return vec.size()
		           ? LossyNumericCast<idx_t>(double(vec.GetAllocationSize()) * double(count) / double(vec.size()))
		           : 0;
	}
}

idx_t AsOfProbeTable::CopySize(DataChunk &chunk) {
	idx_t size = 0;
	for (auto &vec : chunk.data) {
		size += VectorCopySize(vec, *FlatVector::IncrementalSelectionVector(), chunk.size());
	}
	return size;
}

//! A right row that can match, with its group, its value and its index among them
struct AsOfProbeEntry {
	idx_t group;
	uint64_t value;
	uint32_t key;
};

idx_t AsOfProbeTable::IndexSize(idx_t row_count) const {
	const auto key_size = fixed_keys ? (key_count + 1) * sizeof(uint64_t) : sizeof(string_t);
	const auto value_size = fixed_value ? sizeof(uint64_t) : sizeof(string_t);
	//	The slots, the rows sorted with their groups and values, and the first and last row of each group
	const auto slot_bytes = SlotCapacity(row_count) * (sizeof(idx_t) + key_size);
	const auto entry_bytes = sizeof(AsOfProbeEntry) + value_size + sizeof(uint32_t) + 2 * sizeof(idx_t);
	return slot_bytes + row_count * entry_bytes + row_count / 8;
}

idx_t AsOfProbeTable::SlotCapacity(idx_t keyed_rows) {
	idx_t capacity = 16;
	while (capacity < 2 * keyed_rows) {
		capacity *= 2;
	}
	return capacity;
}

idx_t AsOfProbeTable::BuiltSize() {
	return CopySize(right_rows) + heap.SizeInBytes() +
	       (slot_groups.capacity() + group_begin.capacity() + group_end.capacity()) * sizeof(idx_t) +
	       (slot_fixed_keys.capacity() + sorted_fixed_values.capacity()) * sizeof(uint64_t) +
	       (slot_byte_keys.capacity() + sorted_byte_values.capacity()) * sizeof(string_t) +
	       sorted_rows.capacity() * sizeof(uint32_t) + right_matched.capacity() / 8;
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

void AsOfProbeTable::Build() {
	const auto &right_types = op.children[1].get().GetTypes();
	const idx_t row_count = right_count;
	const idx_t keyed_rows = right_key_rows.size();
	const auto capacity = SlotCapacity(keyed_rows);
	slot_mask = capacity - 1;
	slot_groups.resize(capacity);
	std::fill(slot_groups.begin(), slot_groups.end(), DConstants::INVALID_INDEX);
	if (fixed_keys) {
		slot_fixed_keys.resize(capacity * (key_count + 1));
	} else {
		slot_byte_keys.resize(capacity);
	}

	vector<AsOfProbeEntry> entries;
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

	std::sort(entries.begin(), entries.end(), [&](const AsOfProbeEntry &lhs, const AsOfProbeEntry &rhs) {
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
	//	Hold only what the left side probes
	memory->Resize(client, reserved, MinValue(BuiltSize(), reserved));
	active = true;
	DUCKDB_LOG(client, PhysicalOperatorLogType, op, "PhysicalAsOfJoin", "ProbeBuild",
	           {{"rows", to_string(row_count)}, {"reserved", to_string(reserved)}});
}

void AsOfProbeTable::Release() {
	buffer->Reset();
	right_rows.Destroy();
	unsafe_vector<idx_t>().swap(slot_groups);
	unsafe_vector<uint64_t>().swap(slot_fixed_keys);
	unsafe_vector<string_t>().swap(slot_byte_keys);
	unsafe_vector<idx_t>().swap(group_begin);
	unsafe_vector<idx_t>().swap(group_end);
	unsafe_vector<uint64_t>().swap(sorted_fixed_values);
	unsafe_vector<string_t>().swap(sorted_byte_values);
	unsafe_vector<uint32_t>().swap(sorted_rows);
	vector<bool>().swap(right_matched);
	heap.Destroy();
	ReleaseMemory();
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
	unmatched_sel.Initialize();
	out.Initialize(client, table.buffer_types);
	buffer = make_uniq<ColumnDataCollection>(client, table.buffer_types);
	buffer->InitializeAppend(append_state);
	unmatched = make_uniq<ColumnDataCollection>(client, table.buffer_types);
	unmatched->InitializeAppend(unmatched_append_state);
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
	idx_t matched_count = 0;
	idx_t unmatched_count = 0;
	for (idx_t i = 0; i < count; ++i) {
		if (matches[i] == table.null_row) {
			if (keep_unmatched) {
				unmatched_sel.set_index(unmatched_count++, i);
			}
			continue;
		}
		if (mark_right) {
			right_matched[matches[i]] = true;
		}
		sel.set_index(matched_count++, i);
	}
	Append(chunk, sel, matched_count, *buffer, append_state);
	Append(chunk, unmatched_sel, unmatched_count, *unmatched, unmatched_append_state);
}

void AsOfProbeLocalState::Append(DataChunk &chunk, const SelectionVector &rows, idx_t count,
                                 ColumnDataCollection &target, ColumnDataAppendState &state) {
	if (!count) {
		return;
	}
	out.Reset();
	for (idx_t col_idx = 0; col_idx < chunk.ColumnCount(); ++col_idx) {
		if (count == chunk.size()) {
			out.data[col_idx].Reference(chunk.data[col_idx]);
		} else {
			out.data[col_idx].Slice(chunk.data[col_idx], rows, count);
		}
	}
	auto right_rows = FlatVector::Writer<uint64_t>(out.data.back(), count);
	for (idx_t i = 0; i < count; ++i) {
		right_rows.WriteValue(matches[rows.get_index(i)]);
	}
	out.CheckCardinality(count);
	target.Append(state, out);
}

void AsOfProbeLocalState::Combine() {
	lock_guard<mutex> guard(table.lock);
	table.buffer->Combine(*buffer);
	table.buffer->Combine(*unmatched);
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
    : table(table), chunk_count(table.buffer->ChunkCount()), right_count(table.right_matched.size()), scanned_chunks(0),
      next_right(0) {
	table.buffer->InitializeScan(scan_state);
}

idx_t AsOfProbeGlobalSourceState::MaxThreads() {
	return MaxValue<idx_t>(chunk_count, 1);
}

void AsOfProbeGlobalSourceState::StartScan() {
	lock_guard<mutex> guard(lock);
	++active_scans;
}

void AsOfProbeGlobalSourceState::FinishScan() {
	lock_guard<mutex> guard(lock);
	if (--active_scans == 0) {
		table.Release();
	}
}

ProgressData AsOfProbeGlobalSourceState::GetProgress() const {
	//	The joined chunks, then the right rows checked for a missing match
	ProgressData res;
	res.done = double(MinValue<idx_t>(scanned_chunks, chunk_count) + MinValue<idx_t>(next_right, right_count));
	res.total = double(chunk_count + right_count);
	if (res.total == 0) {
		res.done = res.total = 1;
	}
	return res;
}

AsOfProbeLocalSourceState::AsOfProbeLocalSourceState(AsOfProbeGlobalSourceState &gsource) {
	gsource.StartScan();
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
			bool unmatched = true;
			for (auto entry : scan_chunk.data[left_columns].Values<uint64_t>()) {
				sel.set_index(entry.GetIndex(), entry.GetValueUnsafe());
				unmatched = unmatched && entry.GetValueUnsafe() == table.null_row;
			}
			for (idx_t col_idx = 0; col_idx < op.right_projection_map.size(); ++col_idx) {
				auto &target = chunk.data[left_columns + col_idx];
				if (unmatched) {
					target.Reference(Value(target.GetType()), count_t(count));
				} else {
					target.Slice(table.right_rows.data[op.right_projection_map[col_idx]], sel, count);
				}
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
			if (!finished) {
				finished = true;
				gsource.FinishScan();
			}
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
