#include "duckdb/execution/index/art/art.hpp"
#include "duckdb/common/algorithm.hpp"
#include "duckdb/common/types/variant_comparison.hpp"
#include "duckdb/common/helper.hpp"
#include "duckdb/common/types/decimal.hpp"
#include "duckdb/main/attached_database.hpp"
#include "duckdb/main/settings/debug.hpp"

#include "duckdb/common/types/conflict_manager.hpp"
#include "duckdb/execution/expression_executor.hpp"
#include "duckdb/execution/index/art/art_builder.hpp"
#include "duckdb/execution/index/art/art_key.hpp"
#include "duckdb/execution/index/art/art_merger.hpp"
#include "duckdb/execution/index/art/art_operator.hpp"
#include "duckdb/execution/index/art/art_scanner.hpp"
#include "duckdb/execution/index/art/base_leaf.hpp"
#include "duckdb/execution/index/art/base_node.hpp"
#include "duckdb/execution/index/art/iterator.hpp"
#include "duckdb/execution/index/art/leaf.hpp"
#include "duckdb/execution/index/art/node256.hpp"
#include "duckdb/execution/index/art/node256_leaf.hpp"
#include "duckdb/execution/index/art/node48.hpp"
#include "duckdb/execution/index/art/prefix_handle.hpp"
#include "duckdb/function/scalar/comparison_functions.hpp"
#include "duckdb/function/scalar/list_functions.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/common/types/value_map.hpp"
#include "duckdb/common/value_operations/value_operations.hpp"
#include "duckdb/storage/arena_allocator.hpp"
#include "duckdb/storage/index_storage_info.hpp"
#include "duckdb/storage/metadata/metadata_reader.hpp"
#include "duckdb/storage/storage_info.hpp"
#include "duckdb/execution/index/index_lock.hpp"
#include "duckdb/storage/table/scan_state.hpp"
#include "duckdb/storage/table_io_manager.hpp"
#include "duckdb/storage/storage_manager.hpp"
#include "duckdb/storage/checkpoint/table_index_writer.hpp"
#include "duckdb/storage/partial_block_manager.hpp"
#include "duckdb/storage/table/table_index_list.hpp"
#include <utility>

namespace duckdb {

//===--------------------------------------------------------------------===//
// ART
//===--------------------------------------------------------------------===//

//! The physical type the keys of a column are generated from: VARIANT keys are variant_comparator BLOBs.
static PhysicalType GetKeyPhysicalType(const LogicalType &type) {
	if (type.id() == LogicalTypeId::VARIANT) {
		return PhysicalType::VARCHAR;
	}
	return type.InternalType();
}

static idx_t GetNode256LeafSegmentSize(const IndexStorageInfo &info, StorageVersion storage_version) {
	// Preserve the oversized mask and padding of the persisted legacy layout.
	struct LegacyNode256Leaf {
		uint16_t count;
		validity_t mask[Node256Leaf::CAPACITY / sizeof(validity_t)];
	};
	constexpr idx_t compact_size = sizeof(Node256Leaf);
	constexpr idx_t legacy_size = sizeof(LegacyNode256Leaf);
	const auto allocator_idx = NodePtr::GetAllocatorIdx(NType::NODE_256_LEAF);
	if (info.allocator_infos.size() > allocator_idx) {
		// Preserve the persisted segment size so existing buffers retain their original layout.
		const auto saved_segment_size = info.allocator_infos[allocator_idx].segment_size;
		if (saved_segment_size != compact_size && saved_segment_size != legacy_size) {
			throw SerializationException("Invalid Node256Leaf segment size %llu (expected %llu or %llu)",
			                             saved_segment_size, compact_size, legacy_size);
		}
		return saved_segment_size;
	}
	// New indexes must retain the original layout when targeting older storage versions.
	return storage_version >= StorageVersion::V2_0_0 ? compact_size : legacy_size;
}

ART::ART(const Identifier &name, const IndexConstraintType index_constraint_type, const vector<column_t> &column_ids,
         TableIOManager &table_io_manager, const vector<unique_ptr<Expression>> &unbound_expressions,
         AttachedDatabase &db, const shared_ptr<AllocatorArray> &allocators_ptr, const IndexStorageInfo &info)
    : BoundIndex(name, ART::TYPE_NAME, index_constraint_type, column_ids, table_io_manager, unbound_expressions, db),
      allocators(allocators_ptr), owns_data(false) {
	// FIXME: Use the new byte representation function to support nested types.
	for (idx_t i = 0; i < types.size(); i++) {
		switch (GetKeyPhysicalType(logical_types[i])) {
		case PhysicalType::BOOL:
		case PhysicalType::INT8:
		case PhysicalType::INT16:
		case PhysicalType::INT32:
		case PhysicalType::INT64:
		case PhysicalType::INT128:
		case PhysicalType::UINT8:
		case PhysicalType::UINT16:
		case PhysicalType::UINT32:
		case PhysicalType::UINT64:
		case PhysicalType::UINT128:
		case PhysicalType::FLOAT:
		case PhysicalType::DOUBLE:
		case PhysicalType::VARCHAR:
			break;
		default:
			throw InvalidTypeException(logical_types[i], "Invalid type for index key.");
		}
	}

	// Initialize the allocators.
	SetPrefixCount(info);
	if (!allocators) {
		owns_data = true;
		auto prefix_size = NumericCast<idx_t>(prefix_count) + NumericCast<idx_t>(PrefixHandle::METADATA_SIZE);
		auto &block_manager = table_io_manager.GetIndexBlockManager();
		const auto leaf256_size = GetNode256LeafSegmentSize(info, db.GetStorageManager().GetStorageVersion());

		AllocatorArray allocator_array = {
		    make_unsafe_uniq<FixedSizeAllocator>(prefix_size, block_manager),
		    make_unsafe_uniq<FixedSizeAllocator>(sizeof(Leaf), block_manager),
		    make_unsafe_uniq<FixedSizeAllocator>(sizeof(Node4), block_manager),
		    make_unsafe_uniq<FixedSizeAllocator>(sizeof(Node16), block_manager),
		    make_unsafe_uniq<FixedSizeAllocator>(sizeof(Node48), block_manager),
		    make_unsafe_uniq<FixedSizeAllocator>(sizeof(Node256), block_manager),
		    make_unsafe_uniq<FixedSizeAllocator>(sizeof(Node7Leaf), block_manager),
		    make_unsafe_uniq<FixedSizeAllocator>(sizeof(Node15Leaf), block_manager),
		    make_unsafe_uniq<FixedSizeAllocator>(leaf256_size, block_manager),
		};
		allocators = make_shared_ptr<AllocatorArray>(std::move(allocator_array));
	}

	if (!info.IsValid()) {
		// We create a new ART.
		storage_version = db.GetStorageManager().GetStorageVersion();
		return;
	}
	// The keys of a bound ART are the keys this engine computes: it checkpoints them with its encoding version.
	auto encoding_difference = DescribeVariantKeyEncodingDifference(logical_types, info);
	if (!encoding_difference.empty()) {
		throw InternalException("Cannot load index %s as an ART: %s", name, encoding_difference);
	}

	if (info.root_block_ptr.IsValid()) {
		// Backwards compatibility.
		Deserialize(info.root_block_ptr);
		return;
	}

	// Set the root node and initialize the allocators.
	root_ptr.Set(info.root);
	InitAllocators(info);

	// Set the storage version of the ART
	auto it = info.options.find("storage_version");
	if (it != info.options.end()) {
		// If this is an existing index with a saved storage version, use it.
		storage_version = static_cast<StorageVersion>(it->second.GetValue<uint64_t>());
	} else {
		// Otherwise, this must be an existing index without a saved storage version.
		// We started saving the storage version in v1.5.0, so if it is not present,
		// we can not make any general assumptions about the exact storage version.
		storage_version = StorageVersion::INVALID;
	}
}

ART::ART(const ART &src, shared_ptr<AllocatorArray> allocators_ptr)
    : BoundIndex(src.name, ART::TYPE_NAME, src.index_constraint_type, src.column_ids, src.table_io_manager,
                 src.unbound_expressions, src.db),
      root_ptr(src.root_ptr), allocators(std::move(allocators_ptr)), owns_data(true),
      storage_version(src.storage_version), prefix_count(src.prefix_count) {
	D_ASSERT(allocators);
}

uint8_t ART::GetAllocatorCount(const ARTSerializationFormat format) {
	if (format == ARTSerializationFormat::V1_0_0) {
		return DEPRECATED_ALLOCATOR_COUNT;
	}

	return ALLOCATOR_COUNT;
}

//===--------------------------------------------------------------------===//
// Initialize Scans
//===--------------------------------------------------------------------===//

//! The filter strategies of an ART: the comparison of the key with the argument of the scan key.
enum class ARTStrategy : idx_t { EQUAL, NOT_EQUAL, LESS, LESS_EQUAL, GREATER, GREATER_EQUAL, IN_LIST };

void ART::AddFilterStrategies(IndexType &index_type) {
	auto add = [&](const char *function_name, idx_t key_argument, ARTStrategy strategy) {
		index_type.AddFilterStrategy(function_name, key_argument, static_cast<idx_t>(strategy));
	};
	// "constant < key" is "key > constant"
	add(OperatorEqualFun::Name, 0, ARTStrategy::EQUAL);
	add(OperatorEqualFun::Name, 1, ARTStrategy::EQUAL);
	// Table filters discard NULL and false alike, so IS NOT DISTINCT FROM a non-NULL constant is an equality.
	add(IsNotDistinctFromFun::Name, 0, ARTStrategy::EQUAL);
	add(IsNotDistinctFromFun::Name, 1, ARTStrategy::EQUAL);
	add(OperatorNotEqualFun::Name, 0, ARTStrategy::NOT_EQUAL);
	add(OperatorNotEqualFun::Name, 1, ARTStrategy::NOT_EQUAL);
	add(OperatorLessThanFun::Name, 0, ARTStrategy::LESS);
	add(OperatorLessThanFun::Name, 1, ARTStrategy::GREATER);
	add(OperatorLessThanEqualsFun::Name, 0, ARTStrategy::LESS_EQUAL);
	add(OperatorLessThanEqualsFun::Name, 1, ARTStrategy::GREATER_EQUAL);
	add(OperatorGreaterThanFun::Name, 0, ARTStrategy::GREATER);
	add(OperatorGreaterThanFun::Name, 1, ARTStrategy::LESS);
	add(OperatorGreaterThanEqualsFun::Name, 0, ARTStrategy::GREATER_EQUAL);
	add(OperatorGreaterThanEqualsFun::Name, 1, ARTStrategy::LESS_EQUAL);
	add(ListContainsFun::Name, 1, ARTStrategy::IN_LIST);
}

struct ComparisonCondition {
	ARTStrategy strategy;
	reference<const Value> constant;
};

//! Check if a value qualifies against all extracted comparison conditions.
static bool ValueQualifies(const Value &value, const vector<ComparisonCondition> &comparisons) {
	for (const auto &comp : comparisons) {
		bool passes;
		switch (comp.strategy) {
		case ARTStrategy::NOT_EQUAL:
			passes = ValueOperations::NotEquals(value, comp.constant.get());
			break;
		case ARTStrategy::GREATER:
			passes = ValueOperations::GreaterThan(value, comp.constant.get());
			break;
		case ARTStrategy::GREATER_EQUAL:
			passes = ValueOperations::GreaterThanEquals(value, comp.constant.get());
			break;
		case ARTStrategy::LESS:
			passes = ValueOperations::LessThan(value, comp.constant.get());
			break;
		case ARTStrategy::LESS_EQUAL:
			passes = ValueOperations::LessThanEquals(value, comp.constant.get());
			break;
		default:
			continue;
		}
		if (!passes) {
			return false;
		}
	}
	return true;
}

static bool ListContainsValue(const vector<Value> &elements, const Value &target) {
	for (const auto &element : elements) {
		if (!element.IsNull() && ValueOperations::Equals(element, target)) {
			return true;
		}
	}
	return false;
}

static bool HasVariantKey(const vector<LogicalType> &logical_types) {
	// Constants are not converted to variant_comparator keys, so VARIANT indexes are not used for scans.
	for (auto &type : logical_types) {
		if (type.id() == LogicalTypeId::VARIANT) {
			return true;
		}
	}
	return false;
}

enum class ColumnPredicateKind : uint8_t { NONE, EMPTY, VALUES, RANGE };

static ColumnPredicateKind ExtractInListValues(const vector<reference<const vector<Value>>> &in_lists,
                                               const vector<ComparisonCondition> &comparisons, const idx_t max_values,
                                               vector<Value> &values) {
	idx_t smallest_idx = 0;
	for (idx_t i = 1; i < in_lists.size(); i++) {
		if (in_lists[i].get().size() < in_lists[smallest_idx].get().size()) {
			smallest_idx = i;
		}
	}
	value_set_t in_values;
	for (const auto &element : in_lists[smallest_idx].get()) {
		if (element.IsNull() || !ValueQualifies(element, comparisons)) {
			continue;
		}
		in_values.insert(element);
		if (in_lists.size() == 1 && in_values.size() > max_values) {
			return ColumnPredicateKind::NONE;
		}
	}
	if (in_values.empty()) {
		return ColumnPredicateKind::EMPTY;
	}
	for (idx_t i = 0; i < in_lists.size(); i++) {
		if (i == smallest_idx) {
			continue;
		}
		value_set_t intersection;
		for (const auto &element : in_lists[i].get()) {
			if (!element.IsNull() && in_values.find(element) != in_values.end()) {
				intersection.insert(element);
			}
		}
		in_values = std::move(intersection);
		if (in_values.empty()) {
			return ColumnPredicateKind::EMPTY;
		}
	}
	if (in_values.size() > max_values) {
		return ColumnPredicateKind::NONE;
	}
	values.reserve(in_values.size());
	for (const auto &value : in_values) {
		values.push_back(value);
	}
	return ColumnPredicateKind::VALUES;
}

static ColumnPredicateKind ExtractColumnPredicate(const vector<IndexScanKey> &scan_keys, const idx_t col_idx,
                                                  const LogicalType &key_type, const idx_t max_values,
                                                  vector<Value> &values, ARTScanRange &range) {
	D_ASSERT(max_values >= 1);
	Value equal_value;
	vector<reference<const vector<Value>>> in_lists;
	vector<ComparisonCondition> comparisons;
	for (const auto &scan_key : scan_keys) {
		if (scan_key.key_index != col_idx || scan_key.arguments.size() != 1) {
			continue;
		}
		const auto strategy = static_cast<ARTStrategy>(scan_key.strategy_id);
		const auto &value = scan_key.arguments[0];
		if (value.IsNull()) {
			if (!scan_key.optional) {
				// A NULL constant matches no rows.
				return ColumnPredicateKind::EMPTY;
			}
			continue;
		}
		if (strategy == ARTStrategy::IN_LIST) {
			if (value.type() == LogicalType::LIST(key_type)) {
				in_lists.push_back(ListValue::GetChildren(value));
			}
			continue;
		}
		if (value.type() != key_type) {
			continue;
		}
		if (strategy == ARTStrategy::EQUAL) {
			if (equal_value.IsNull()) {
				equal_value = value;
			} else if (!ValueOperations::Equals(equal_value, value)) {
				return ColumnPredicateKind::EMPTY;
			}
			continue;
		}
		comparisons.push_back({strategy, value});
		if (scan_key.optional) {
			continue;
		}
		switch (strategy) {
		case ARTStrategy::GREATER:
		case ARTStrategy::GREATER_EQUAL: {
			const auto inclusive = strategy == ARTStrategy::GREATER_EQUAL;
			if (range.lower.IsNull() || ValueOperations::GreaterThan(value, range.lower) ||
			    (!inclusive && range.lower_inclusive && ValueOperations::Equals(value, range.lower))) {
				range.lower = value;
				range.lower_inclusive = inclusive;
			}
			break;
		}
		case ARTStrategy::LESS:
		case ARTStrategy::LESS_EQUAL: {
			const auto inclusive = strategy == ARTStrategy::LESS_EQUAL;
			if (range.upper.IsNull() || ValueOperations::LessThan(value, range.upper) ||
			    (!inclusive && range.upper_inclusive && ValueOperations::Equals(value, range.upper))) {
				range.upper = value;
				range.upper_inclusive = inclusive;
			}
			break;
		}
		default:
			break;
		}
	}
	if (!equal_value.IsNull()) {
		if (!ValueQualifies(equal_value, comparisons)) {
			return ColumnPredicateKind::EMPTY;
		}
		for (const auto &in_list : in_lists) {
			if (!ListContainsValue(in_list.get(), equal_value)) {
				return ColumnPredicateKind::EMPTY;
			}
		}
		values.push_back(std::move(equal_value));
		return ColumnPredicateKind::VALUES;
	}
	if (!in_lists.empty()) {
		const auto in_kind = ExtractInListValues(in_lists, comparisons, max_values, values);
		if (in_kind != ColumnPredicateKind::NONE) {
			return in_kind;
		}
	}
	if (!range.HasBounds()) {
		return ColumnPredicateKind::NONE;
	}
	if (!range.lower.IsNull() && !range.upper.IsNull()) {
		if (ValueOperations::GreaterThan(range.lower, range.upper)) {
			return ColumnPredicateKind::EMPTY;
		}
		if (ValueOperations::Equals(range.lower, range.upper)) {
			if (!range.lower_inclusive || !range.upper_inclusive || !ValueQualifies(range.lower, comparisons)) {
				return ColumnPredicateKind::EMPTY;
			}
			values.push_back(std::move(range.lower));
			return ColumnPredicateKind::VALUES;
		}
	}
	return ColumnPredicateKind::RANGE;
}

unique_ptr<ARTScanData> ART::TryInitializeScan(const vector<IndexScanKey> &scan_keys, idx_t max_count) const {
	if (max_count == 0 || HasVariantKey(logical_types)) {
		return nullptr;
	}
	vector<vector<Value>> prefix_values;
	ARTScanRange trailing_range;
	idx_t prefix_count = 1;
	for (idx_t col_idx = 0; col_idx < logical_types.size(); col_idx++) {
		vector<Value> values;
		ARTScanRange range;
		const auto kind =
		    ExtractColumnPredicate(scan_keys, col_idx, logical_types[col_idx], max_count / prefix_count, values, range);
		if (kind == ColumnPredicateKind::EMPTY) {
			return nullptr;
		}
		if (kind == ColumnPredicateKind::VALUES) {
			prefix_count *= values.size();
			prefix_values.push_back(std::move(values));
			continue;
		}
		if (kind == ColumnPredicateKind::RANGE) {
			trailing_range = std::move(range);
		}
		break;
	}
	if (prefix_values.empty() && !trailing_range.HasBounds()) {
		return nullptr;
	}
	auto result = make_uniq<ARTScanData>();
	result->prefix_values = std::move(prefix_values);
	result->trailing_range = std::move(trailing_range);
	return result;
}

//===--------------------------------------------------------------------===//
// ART Keys
//===--------------------------------------------------------------------===//

template <class T, bool IS_NOT_NULL>
static void TemplatedGenerateKeys(ArenaAllocator &allocator, const Vector &input, unsafe_vector<ARTKey> &keys) {
	const idx_t count = input.size();
	D_ASSERT(keys.size() >= count);

	UnifiedVectorFormat data;
	input.ToUnifiedFormat(data);
	auto input_data = UnifiedVectorFormat::GetData<T>(data);

	for (idx_t i = 0; i < count; i++) {
		auto idx = data.sel->get_index(i);
		if (IS_NOT_NULL || data.validity.RowIsValid(idx)) {
			ARTKey::CreateARTKey<T>(allocator, keys[i], input_data[idx]);
			continue;
		}

		// We need to reset the key value in the reusable keys vector.
		keys[i] = ARTKey();
	}
}

template <class T, bool IS_NOT_NULL>
static void ConcatenateKeys(ArenaAllocator &allocator, const Vector &input, unsafe_vector<ARTKey> &keys) {
	const idx_t count = input.size();
	UnifiedVectorFormat data;
	input.ToUnifiedFormat(data);
	auto input_data = UnifiedVectorFormat::GetData<T>(data);

	for (idx_t i = 0; i < count; i++) {
		auto idx = data.sel->get_index(i);

		if (IS_NOT_NULL) {
			auto other_key = ARTKey::CreateARTKey<T>(allocator, input_data[idx]);
			keys[i].Concat(allocator, other_key);
			continue;
		}

		// A previous column entry was NULL.
		if (keys[i].Empty()) {
			continue;
		}

		// This column entry is NULL, so we set the whole key to NULL.
		if (!data.validity.RowIsValid(idx)) {
			keys[i] = ARTKey();
			continue;
		}

		// Concatenate the keys.
		auto other_key = ARTKey::CreateARTKey<T>(allocator, input_data[idx]);
		keys[i].Concat(allocator, other_key);
	}
}

template <bool IS_NOT_NULL>
void GenerateKeysInternal(ArenaAllocator &allocator, DataChunk &input, unsafe_vector<ARTKey> &keys) {
	if (input.size() == 0) {
		return;
	}
	switch (input.data[0].GetType().InternalType()) {
	case PhysicalType::BOOL:
		TemplatedGenerateKeys<bool, IS_NOT_NULL>(allocator, input.data[0], keys);
		break;
	case PhysicalType::INT8:
		TemplatedGenerateKeys<int8_t, IS_NOT_NULL>(allocator, input.data[0], keys);
		break;
	case PhysicalType::INT16:
		TemplatedGenerateKeys<int16_t, IS_NOT_NULL>(allocator, input.data[0], keys);
		break;
	case PhysicalType::INT32:
		TemplatedGenerateKeys<int32_t, IS_NOT_NULL>(allocator, input.data[0], keys);
		break;
	case PhysicalType::INT64:
		TemplatedGenerateKeys<int64_t, IS_NOT_NULL>(allocator, input.data[0], keys);
		break;
	case PhysicalType::INT128:
		TemplatedGenerateKeys<hugeint_t, IS_NOT_NULL>(allocator, input.data[0], keys);
		break;
	case PhysicalType::UINT8:
		TemplatedGenerateKeys<uint8_t, IS_NOT_NULL>(allocator, input.data[0], keys);
		break;
	case PhysicalType::UINT16:
		TemplatedGenerateKeys<uint16_t, IS_NOT_NULL>(allocator, input.data[0], keys);
		break;
	case PhysicalType::UINT32:
		TemplatedGenerateKeys<uint32_t, IS_NOT_NULL>(allocator, input.data[0], keys);
		break;
	case PhysicalType::UINT64:
		TemplatedGenerateKeys<uint64_t, IS_NOT_NULL>(allocator, input.data[0], keys);
		break;
	case PhysicalType::UINT128:
		TemplatedGenerateKeys<uhugeint_t, IS_NOT_NULL>(allocator, input.data[0], keys);
		break;
	case PhysicalType::FLOAT:
		TemplatedGenerateKeys<float, IS_NOT_NULL>(allocator, input.data[0], keys);
		break;
	case PhysicalType::DOUBLE:
		TemplatedGenerateKeys<double, IS_NOT_NULL>(allocator, input.data[0], keys);
		break;
	case PhysicalType::VARCHAR:
		TemplatedGenerateKeys<string_t, IS_NOT_NULL>(allocator, input.data[0], keys);
		break;
	default:
		throw InternalException("Invalid type for index");
	}

	// We concatenate the keys for each remaining column of a compound key.
	for (idx_t i = 1; i < input.ColumnCount(); i++) {
		switch (input.data[i].GetType().InternalType()) {
		case PhysicalType::BOOL:
			ConcatenateKeys<bool, IS_NOT_NULL>(allocator, input.data[i], keys);
			break;
		case PhysicalType::INT8:
			ConcatenateKeys<int8_t, IS_NOT_NULL>(allocator, input.data[i], keys);
			break;
		case PhysicalType::INT16:
			ConcatenateKeys<int16_t, IS_NOT_NULL>(allocator, input.data[i], keys);
			break;
		case PhysicalType::INT32:
			ConcatenateKeys<int32_t, IS_NOT_NULL>(allocator, input.data[i], keys);
			break;
		case PhysicalType::INT64:
			ConcatenateKeys<int64_t, IS_NOT_NULL>(allocator, input.data[i], keys);
			break;
		case PhysicalType::INT128:
			ConcatenateKeys<hugeint_t, IS_NOT_NULL>(allocator, input.data[i], keys);
			break;
		case PhysicalType::UINT8:
			ConcatenateKeys<uint8_t, IS_NOT_NULL>(allocator, input.data[i], keys);
			break;
		case PhysicalType::UINT16:
			ConcatenateKeys<uint16_t, IS_NOT_NULL>(allocator, input.data[i], keys);
			break;
		case PhysicalType::UINT32:
			ConcatenateKeys<uint32_t, IS_NOT_NULL>(allocator, input.data[i], keys);
			break;
		case PhysicalType::UINT64:
			ConcatenateKeys<uint64_t, IS_NOT_NULL>(allocator, input.data[i], keys);
			break;
		case PhysicalType::UINT128:
			ConcatenateKeys<uhugeint_t, IS_NOT_NULL>(allocator, input.data[i], keys);
			break;
		case PhysicalType::FLOAT:
			ConcatenateKeys<float, IS_NOT_NULL>(allocator, input.data[i], keys);
			break;
		case PhysicalType::DOUBLE:
			ConcatenateKeys<double, IS_NOT_NULL>(allocator, input.data[i], keys);
			break;
		case PhysicalType::VARCHAR:
			ConcatenateKeys<string_t, IS_NOT_NULL>(allocator, input.data[i], keys);
			break;
		default:
			throw InternalException("Invalid type for index");
		}
	}
}

//! Whether the GEOMETRY keys of an index of the storage version are in the legacy (pre-v1.5.0) encoding.
static bool HasLegacyGeometryEncoding(StorageVersion storage_version) {
	// We only started tracking the storage version of the index in v1.5.0.
	return storage_version == StorageVersion::INVALID || storage_version < StorageVersion::V1_5_0;
}

static bool HasLegacyGeometryKey(const vector<LogicalType> &types, StorageVersion storage_version) {
	if (!HasLegacyGeometryEncoding(storage_version)) {
		return false;
	}
	for (auto &type : types) {
		// ART does not support nested types, so we only need to check the top-level type.
		if (type.id() == LogicalTypeId::GEOMETRY) {
			return true;
		}
	}
	return false;
}

//! Whether the keys of a column are generated from a converted column rather than from the column itself.
static bool KeyColumnNeedsConversion(const LogicalType &type, bool legacy_geometry) {
	return type.id() == LogicalTypeId::VARIANT || (legacy_geometry && type.id() == LogicalTypeId::GEOMETRY);
}

template <bool IS_NOT_NULL>
static void GenerateConvertedKeys(ArenaAllocator &allocator, DataChunk &input, unsafe_vector<ARTKey> &keys,
                                  StorageVersion storage_version) {
	const auto legacy_geometry = HasLegacyGeometryEncoding(storage_version);
	bool needs_conversion = false;
	for (auto &type : input.GetTypes()) {
		needs_conversion = needs_conversion || KeyColumnNeedsConversion(type, legacy_geometry);
	}
	if (!needs_conversion) {
		GenerateKeysInternal<IS_NOT_NULL>(allocator, input, keys);
		return;
	}

	vector<LogicalType> new_types;
	for (auto &type : input.GetTypes()) {
		new_types.push_back(KeyColumnNeedsConversion(type, legacy_geometry) ? LogicalType::BLOB : type);
	}
	DataChunk converted;
	converted.Initialize(Allocator::DefaultAllocator(), new_types, input.size());
	for (idx_t i = 0; i < input.ColumnCount(); i++) {
		auto &type = input.data[i].GetType();
		if (!KeyColumnNeedsConversion(type, legacy_geometry)) {
			converted.data[i].Reference(input.data[i]);
		} else if (type.id() == LogicalTypeId::VARIANT) {
			CreateVariantComparatorKeys(input.data[i], input.size(), converted.data[i]);
		} else {
			Geometry::ToSpatialGeometry(input.data[i], converted.data[i], input.size());
		}
	}
	// The keys are copied into the allocator, so they outlive the converted chunk.
	GenerateKeysInternal<IS_NOT_NULL>(allocator, converted, keys);
}

template <>
void ART::GenerateKeys<>(ArenaAllocator &allocator, DataChunk &input, unsafe_vector<ARTKey> &keys) const {
	GenerateConvertedKeys<false>(allocator, input, keys, storage_version);
}

template <>
void ART::GenerateKeys<true>(ArenaAllocator &allocator, DataChunk &input, unsafe_vector<ARTKey> &keys) const {
	GenerateConvertedKeys<true>(allocator, input, keys, storage_version);
}

void ART::GenerateKeyVectors(ArenaAllocator &allocator, DataChunk &input, const Vector &row_ids,
                             unsafe_vector<ARTKey> &keys, unsafe_vector<ARTKey> &row_id_keys) {
	if (input.size() == 0) {
		return;
	}
	GenerateKeys<>(allocator, input, keys);

	D_ASSERT(row_ids.GetType().InternalType() == ROW_TYPE);
	TemplatedGenerateKeys<row_t, false>(allocator, row_ids, row_id_keys);
}

//===--------------------------------------------------------------------===//
// Build from sorted data.
//===--------------------------------------------------------------------===//

ARTConflictType ART::Build(unsafe_vector<ARTKey> &keys, unsafe_vector<ARTKey> &row_ids, const idx_t row_count) {
	ArenaAllocator arena(BufferAllocator::Get(db));
	ARTBuilder builder(arena, *this, keys, row_ids);
	builder.Init(root_ptr, row_count - 1);

	auto result = builder.Build();
	if (result != ARTConflictType::NO_CONFLICT) {
		return result;
	}

#ifdef DEBUG
	set<row_t> row_ids_debug;
	Iterator it(*this);
	it.FindMinimum(root_ptr);
	ARTKey empty_key = ARTKey();
	RowIdSetOutput output(row_ids_debug, NumericLimits<idx_t>().Maximum());
	it.Scan(empty_key, output, false);
	D_ASSERT(row_count == row_ids_debug.size());
#endif

	return ARTConflictType::NO_CONFLICT;
}

//===--------------------------------------------------------------------===//
// Insert and Constraint Checking
//===--------------------------------------------------------------------===//

ErrorData ART::Insert(IndexLock &l, DataChunk &chunk, Vector &row_ids) {
	l.AssertHeld(*this);
	IndexAppendInfo info;
	return Insert(l, chunk, row_ids, info);
}

ErrorData ART::Insert(IndexLock &l, DataChunk &chunk, Vector &row_ids, IndexAppendInfo &info) {
	l.AssertHeld(*this);
	D_ASSERT(row_ids.GetType().InternalType() == ROW_TYPE);
	auto row_count = chunk.size();

	ArenaAllocator arena(BufferAllocator::Get(db));
	unsafe_vector<ARTKey> keys(row_count);
	unsafe_vector<ARTKey> row_id_keys(row_count);
	GenerateKeyVectors(arena, chunk, row_ids, keys, row_id_keys);

	return InsertKeys(arena, keys, row_id_keys, row_count, DeleteIndexInfo(info.delete_indexes), info.append_mode,
	                  &chunk);
}

ErrorData ART::InsertKeys(ArenaAllocator &arena, unsafe_vector<ARTKey> &keys, unsafe_vector<ARTKey> &row_id_keys,
                          idx_t row_count, const DeleteIndexInfo &delete_info, IndexAppendMode append_mode,
                          optional_ptr<DataChunk> chunk) {
	auto conflict_type = ARTConflictType::NO_CONFLICT;
	optional_idx conflict_idx;
	auto was_empty = !root_ptr.HasMetadata();

	// Insert the entries into the index.
	for (idx_t i = 0; i < row_count; i++) {
		if (keys[i].Empty()) {
			continue;
		}
		conflict_type = ARTOperator::Insert(arena, *this, root_ptr, keys[i], 0, row_id_keys[i],
		                                    GateStatus::GATE_NOT_SET, delete_info, append_mode);
		if (conflict_type != ARTConflictType::NO_CONFLICT) {
			conflict_idx = i;
			break;
		}
	}

	// Remove any previously inserted entries.
	if (conflict_type != ARTConflictType::NO_CONFLICT) {
		D_ASSERT(conflict_idx.IsValid());
		for (idx_t i = 0; i < conflict_idx.GetIndex(); i++) {
			if (keys[i].Empty()) {
				continue;
			}
			D_ASSERT(root_ptr.GetGateStatus() == GateStatus::GATE_NOT_SET);
			ARTOperator::Delete(*this, root_ptr, keys[i], row_id_keys[i]);
		}
	}

	if (was_empty) {
		// All nodes are in-memory.
		VerifyAllocationsInternal();
	}

	if (conflict_type == ARTConflictType::CONSTRAINT) {
		// chunk is only null when merging a delta.
		auto msg = chunk ? AppendRowError(*chunk, conflict_idx.GetIndex()) : string("???");
		return ErrorData(ConstraintException("PRIMARY KEY or UNIQUE constraint violation: duplicate key \"%s\"", msg));
	}

#ifdef DEBUG
	for (idx_t i = 0; i < row_count; i++) {
		if (keys[i].Empty()) {
			continue;
		}
		auto leaf_ptr = ARTOperator::Lookup(*this, root_ptr, keys[i], 0);
		D_ASSERT(leaf_ptr);
		D_ASSERT(ARTOperator::LookupInLeaf(*this, leaf_ptr.Get(), row_id_keys[i]));
	}
#endif
	return ErrorData();
}

ErrorData ART::Append(IndexLock &l, DataChunk &chunk, Vector &row_ids) {
	l.AssertHeld(*this);
	IndexAppendInfo info;
	return Append(l, chunk, row_ids, info);
}

ErrorData ART::Append(IndexLock &l, DataChunk &chunk, Vector &row_ids, IndexAppendInfo &info) {
	l.AssertHeld(*this);
	// Execute all column expressions before inserting the data chunk.
	DataChunk expr_chunk;
	InitializeExpressionChunk(expr_chunk, chunk.size());
	try {
		ExecuteExpressions(chunk, expr_chunk);
	} catch (std::exception &ex) {
		// nothing was inserted yet: return the error instead of throwing
		return ErrorData(ex);
	}

	// Now insert the data chunk.
	return Insert(l, expr_chunk, row_ids, info);
}

void ART::VerifyAppend(DataChunk &chunk, IndexAppendInfo &info, optional_ptr<ConflictManager> manager) {
	if (manager) {
		D_ASSERT(manager->GetVerifyExistenceType() == VerifyExistenceType::APPEND);
		return VerifyConstraint(chunk, info, *manager);
	}
	ConflictManager local_manager(VerifyExistenceType::APPEND, chunk.size());
	VerifyConstraint(chunk, info, local_manager);
}

//===--------------------------------------------------------------------===//
// Drop and Delete
//===--------------------------------------------------------------------===//

void ART::ResetStorage(IndexLock &index_lock) {
	index_lock.AssertHeld(*this);
	for (auto &allocator : *allocators) {
		allocator->Reset();
	}
	root_ptr.Clear();
}

void ART::DisownStorage(IndexLock &index_lock) {
	index_lock.AssertHeld(*this);
	D_ASSERT(owns_data);
	for (auto &allocator : *allocators) {
		allocator->DisownBuffers();
	}
	root_ptr.Clear();
}

idx_t ART::TryDelete(IndexLock &state, DataChunk &entries, Vector &row_ids, optional_ptr<SelectionVector> deleted_sel,
                     optional_ptr<SelectionVector> non_deleted_sel) {
	state.AssertHeld(*this);
	// FIXME: We could pass a row_count in here, as we sometimes don't have to delete all row IDs in the chunk,
	// FIXME: but rather all row IDs up to the conflicting row.
	auto row_count = entries.size();

	DataChunk expr_chunk;
	InitializeExpressionChunk(expr_chunk, row_count);
	ExecuteExpressions(entries, expr_chunk);

	ArenaAllocator allocator(BufferAllocator::Get(db));
	unsafe_vector<ARTKey> keys(row_count);
	unsafe_vector<ARTKey> row_id_keys(row_count);
	GenerateKeyVectors(allocator, expr_chunk, row_ids, keys, row_id_keys);

	return DeleteKeys(keys, row_id_keys, row_count, deleted_sel, non_deleted_sel);
}

idx_t ART::DeleteKeys(unsafe_vector<ARTKey> &keys, unsafe_vector<ARTKey> &row_id_keys, idx_t row_count,
                      optional_ptr<SelectionVector> deleted_sel, optional_ptr<SelectionVector> non_deleted_sel) {
	idx_t delete_count = 0;
	for (idx_t i = 0; i < row_count; i++) {
		bool deleted = true;
		if (!keys[i].Empty()) {
			D_ASSERT(root_ptr.GetGateStatus() == GateStatus::GATE_NOT_SET);
			deleted = ARTOperator::Delete(*this, root_ptr, keys[i], row_id_keys[i]);
		}
		if (deleted) {
			if (deleted_sel) {
				deleted_sel->set_index(delete_count, i);
			}
			delete_count++;
		} else if (non_deleted_sel) {
			idx_t non_delete_count = i - delete_count;
			non_deleted_sel->set_index(non_delete_count, i);
		}
	}

	if (!root_ptr.HasMetadata()) {
		// No more allocations.
		VerifyAllocationsInternal();
	}

#ifdef DEBUG
	for (idx_t i = 0; i < row_count; i++) {
		if (keys[i].Empty()) {
			continue;
		}
		auto leaf_ptr = ARTOperator::Lookup(*this, root_ptr, keys[i], 0);
		if (leaf_ptr) {
			auto contains_row_id = ARTOperator::LookupInLeaf(*this, leaf_ptr.Get(), row_id_keys[i]);
			D_ASSERT(!contains_row_id);
		}
	}
#endif
	return delete_count;
}

string ART::DescribeVariantKeyEncodingDifference(const vector<LogicalType> &key_types, const IndexStorageInfo &info) {
	bool has_variant_key = false;
	for (auto &type : key_types) {
		has_variant_key = has_variant_key || type.id() == LogicalTypeId::VARIANT;
	}
	if (!has_variant_key) {
		return string();
	}
	auto entry = info.options.find(VARIANT_KEY_ENCODING_OPTION);
	if (entry == info.options.end()) {
		return "the index does not record the encoding version of its stored VARIANT keys";
	}
	auto version = entry->second.GetValue<uint64_t>();
	if (version != VARIANT_COMPARATOR_ENCODING_VERSION) {
		return StringUtil::Format(
		    "the stored VARIANT keys have encoding version %llu, this engine computes version %llu", version,
		    VARIANT_COMPARATOR_ENCODING_VERSION);
	}
	return string();
}

bool ART::HasLegacyGeometryKeys() const {
	// Equivalent to asking whether key generation applies the legacy GEOMETRY conversion for this index.
	return HasLegacyGeometryKey(logical_types, storage_version);
}

//===--------------------------------------------------------------------===//
// Point and range lookups
//===--------------------------------------------------------------------===//
ARTSearchResult ART::SearchEqual(const ARTKey &key, RowIdVectorOutput &row_ids) const {
	auto node_ptr = ARTOperator::Lookup(*this, root_ptr, key, 0);
	if (!node_ptr) {
		return ARTSearchResult::COMPLETED;
	}
	if (node_ptr.Get().GetType() == NType::LEAF_INLINED) {
		return row_ids.TryAdd(node_ptr.Get().GetRowId()) ? ARTSearchResult::COMPLETED
		                                                 : ARTSearchResult::CAPACITY_EXCEEDED;
	}

	Iterator it(*this);
	it.FindMinimum(node_ptr.Get());
	const auto empty_key = ARTKey();
	return it.Scan(empty_key, row_ids, false) == ARTScanProgress::COMPLETED ? ARTSearchResult::COMPLETED
	                                                                        : ARTSearchResult::CAPACITY_EXCEEDED;
}

ARTSearchResult ART::SearchGreater(const ARTKey &key, bool equal, RowIdVectorOutput &row_ids) const {
	if (!root_ptr.HasMetadata()) {
		return ARTSearchResult::COMPLETED;
	}

	// Find the lowest value that satisfies the predicate.
	Iterator it(*this);

	// Early-out, if the maximum value in the ART is lower than the lower bound.
	if (!it.LowerBound(root_ptr, key, equal)) {
		return ARTSearchResult::COMPLETED;
	}

	// We continue the scan. We do not check the bounds as any value following this value is
	// greater and satisfies our predicate.
	return it.Scan(ARTKey(), row_ids, false) == ARTScanProgress::COMPLETED ? ARTSearchResult::COMPLETED
	                                                                       : ARTSearchResult::CAPACITY_EXCEEDED;
}

ARTSearchResult ART::SearchLess(const ARTKey &upper_bound, bool equal, RowIdVectorOutput &row_ids) const {
	if (!root_ptr.HasMetadata()) {
		return ARTSearchResult::COMPLETED;
	}

	// Find the minimum value in the ART: we start scanning from this value.
	Iterator it(*this);
	it.FindMinimum(root_ptr);

	// Early-out, if the minimum value is higher than the upper bound.
	if (it.current_key.GreaterThan(upper_bound, equal, it.GetNestedDepth())) {
		return ARTSearchResult::COMPLETED;
	}

	// Continue the scan until we reach the upper bound.
	return it.Scan(upper_bound, row_ids, equal) == ARTScanProgress::COMPLETED ? ARTSearchResult::COMPLETED
	                                                                          : ARTSearchResult::CAPACITY_EXCEEDED;
}

ARTSearchResult ART::SearchCloseRange(const ARTKey &lower_bound, const ARTKey &upper_bound, bool left_equal,
                                      bool right_equal, RowIdVectorOutput &row_ids) const {
	if (!root_ptr.HasMetadata()) {
		return ARTSearchResult::COMPLETED;
	}

	// Find the first node that satisfies the left predicate.
	Iterator it(*this);

	// Early-out, if the maximum value in the ART is lower than the lower bound.
	if (!it.LowerBound(root_ptr, lower_bound, left_equal)) {
		return ARTSearchResult::COMPLETED;
	}

	// Continue the scan until we reach the upper bound.
	return it.Scan(upper_bound, row_ids, right_equal) == ARTScanProgress::COMPLETED
	           ? ARTSearchResult::COMPLETED
	           : ARTSearchResult::CAPACITY_EXCEEDED;
}

struct ARTPrefixScanState {
	//! Sorted, deduplicated keys per prefix column.
	vector<vector<ARTKey>> prefix_keys;
	//! Trailing range bounds, empty if unbounded.
	ARTKey lower_key;
	ARTKey upper_key;
	bool lower_inclusive = false;
	bool upper_inclusive = false;
	//! The current prefix, and the bounds concatenated to it.
	unsafe_vector<data_t> prefix_buf;
	unsafe_vector<data_t> lower_buf;
	unsafe_vector<data_t> upper_buf;
};

static ARTKey ConcatKeys(const ARTKey &prefix, const ARTKey &suffix, unsafe_vector<data_t> &buf) {
	D_ASSERT(!prefix.Empty());
	if (suffix.Empty()) {
		return prefix;
	}
	buf.resize(prefix.len + suffix.len);
	memcpy(buf.data(), prefix.data, prefix.len);
	memcpy(buf.data() + prefix.len, suffix.data, suffix.len);
	return ARTKey(buf.data(), buf.size());
}

ARTSearchResult ART::ScanPrefixRecursive(ARTPrefixScanState &scan, const idx_t col_idx,
                                         RowIdVectorOutput &row_ids) const {
	if (col_idx == scan.prefix_keys.size()) {
		ARTKey prefix(scan.prefix_buf.data(), scan.prefix_buf.size());
		D_ASSERT(!prefix.Empty());
		if (scan.lower_key.Empty() && scan.upper_key.Empty()) {
			return SearchEqual(prefix, row_ids);
		}
		// A missing bound falls back to the prefix (inclusive).
		auto lower = ConcatKeys(prefix, scan.lower_key, scan.lower_buf);
		auto upper = ConcatKeys(prefix, scan.upper_key, scan.upper_buf);
		const auto lower_inclusive = scan.lower_key.Empty() || scan.lower_inclusive;
		const auto upper_inclusive = scan.upper_key.Empty() || scan.upper_inclusive;
		return SearchCloseRange(lower, upper, lower_inclusive, upper_inclusive, row_ids);
	}
	auto &prefix_buf = scan.prefix_buf;
	const auto base_len = prefix_buf.size();
	const auto next_col_has_multiple_keys =
	    col_idx + 1 < scan.prefix_keys.size() && scan.prefix_keys[col_idx + 1].size() > 1;
	for (const auto &col_key : scan.prefix_keys[col_idx]) {
		prefix_buf.resize(base_len + col_key.len);
		memcpy(prefix_buf.data() + base_len, col_key.data, col_key.len);
		// Skip a missing prefix before expanding it by each key of the next column.
		if (next_col_has_multiple_keys &&
		    !ARTOperator::Lookup(*this, root_ptr, ARTKey(prefix_buf.data(), prefix_buf.size()), 0)) {
			continue;
		}
		if (ScanPrefixRecursive(scan, col_idx + 1, row_ids) == ARTSearchResult::CAPACITY_EXCEEDED) {
			return ARTSearchResult::CAPACITY_EXCEEDED;
		}
	}
	prefix_buf.resize(base_len);
	return ARTSearchResult::COMPLETED;
}

bool ART::Scan(const ARTScanData &scan_data, RowIdVectorOutput &row_ids) const {
	return ScanInternal(scan_data, row_ids) != ARTSearchResult::CAPACITY_EXCEEDED;
}

ARTSearchResult ART::ScanInternal(const ARTScanData &scan_state, RowIdVectorOutput &row_ids) const {
	row_ids.BeginScan(/*guarantees_unique_row_ids=*/true);
	const auto &range = scan_state.trailing_range;
	bool is_single_prefix = true;
	for (const auto &values : scan_state.prefix_values) {
		D_ASSERT(!values.empty());
		if (values.size() != 1) {
			is_single_prefix = false;
			break;
		}
	}
	if (is_single_prefix) {
		auto &allocator = Allocator::Get(db);
		OwnedARTKey prefix;
		for (const auto &values : scan_state.prefix_values) {
			prefix.Append(allocator, values[0], storage_version);
		}
		if (!range.HasBounds()) {
			D_ASSERT(!prefix.GetKey().Empty());
			IndexLock l(*this);
			return SearchEqual(prefix.GetKey(), row_ids);
		}
		OwnedARTKey lower_bound;
		if (!range.lower.IsNull()) {
			lower_bound.Append(allocator, prefix.GetKey());
			lower_bound.Append(allocator, range.lower, storage_version);
		}
		OwnedARTKey upper_bound;
		if (!range.upper.IsNull()) {
			upper_bound.Append(allocator, prefix.GetKey());
			upper_bound.Append(allocator, range.upper, storage_version);
		}
		const auto &lower = range.lower.IsNull() ? prefix.GetKey() : lower_bound.GetKey();
		const auto &upper = range.upper.IsNull() ? prefix.GetKey() : upper_bound.GetKey();
		const auto lower_inclusive = range.lower.IsNull() || range.lower_inclusive;
		const auto upper_inclusive = range.upper.IsNull() || range.upper_inclusive;
		IndexLock l(*this);
		if (lower.Empty()) {
			return SearchLess(upper, upper_inclusive, row_ids);
		}
		if (upper.Empty()) {
			return SearchGreater(lower, lower_inclusive, row_ids);
		}
		return SearchCloseRange(lower, upper, lower_inclusive, upper_inclusive, row_ids);
	}

	ArenaAllocator arena(Allocator::Get(db));
	ARTPrefixScanState scan;
	scan.prefix_keys.reserve(scan_state.prefix_values.size());
	for (const auto &values : scan_state.prefix_values) {
		vector<ARTKey> keys;
		keys.reserve(values.size());
		for (const auto &value : values) {
			keys.push_back(ARTKey::CreateKey(arena, value, storage_version));
		}
		if (keys.size() > 1) {
			std::sort(keys.begin(), keys.end(), [](const ARTKey &a, const ARTKey &b) { return b > a; });
			keys.erase(std::unique(keys.begin(), keys.end()), keys.end());
		}
		scan.prefix_keys.push_back(std::move(keys));
	}
	if (!range.lower.IsNull()) {
		scan.lower_key = ARTKey::CreateKey(arena, range.lower, storage_version);
		scan.lower_inclusive = range.lower_inclusive;
	}
	if (!range.upper.IsNull()) {
		scan.upper_key = ARTKey::CreateKey(arena, range.upper, storage_version);
		scan.upper_inclusive = range.upper_inclusive;
	}

	IndexLock guard(*this);
	if (!root_ptr.HasMetadata()) {
		return ARTSearchResult::COMPLETED;
	}
	return ScanPrefixRecursive(scan, 0, row_ids);
}

//===--------------------------------------------------------------------===//
// More Constraint Checking
//===--------------------------------------------------------------------===//

string ART::GenerateErrorKeyName(DataChunk &input, idx_t row_idx) const {
	DataChunk expr_chunk;
	InitializeExpressionChunk(expr_chunk, input.size());
	ExecuteExpressions(input, expr_chunk);

	string key_name;
	for (idx_t k = 0; k < expr_chunk.ColumnCount(); k++) {
		if (k > 0) {
			key_name += ", ";
		}
		key_name += unbound_expressions[k]->GetName() + ": " + expr_chunk.data[k].GetValue(row_idx).ToString();
	}
	return key_name;
}

string ART::GenerateConstraintErrorMessage(VerifyExistenceType verify_type, const string &key_name) const {
	switch (verify_type) {
	case VerifyExistenceType::APPEND: {
		// APPEND to PK/UNIQUE table, but node/key already exists in PK/UNIQUE table.
		string type = IsPrimary() ? "primary key" : "unique";
		return StringUtil::Format("Duplicate key \"%s\" violates %s constraint.", key_name, type);
	}
	case VerifyExistenceType::APPEND_FK: {
		// APPEND_FK to FK table, node/key does not exist in PK/UNIQUE table.
		return StringUtil::Format(
		    "Violates foreign key constraint because key \"%s\" does not exist in the referenced table", key_name);
	}
	case VerifyExistenceType::DELETE_FK: {
		// DELETE_FK that still exists in a FK table, i.e., not a valid delete.
		return StringUtil::Format(
		    "Violates foreign key constraint because key \"%s\" is still referenced by a foreign "
		    "key in a different table. If this is an unexpected constraint violation, please refer to our "
		    "foreign key limitations in the documentation",
		    key_name);
	}
	default:
		throw NotImplementedException("Type not implemented for VerifyExistenceType");
	}
}

void ART::VerifyLeaf(const NodePtr &leaf_ptr, const ARTKey &key, DeleteIndexInfo delete_index_info,
                     ConflictManager &manager, optional_idx &conflict_idx, idx_t i) const {
	// Get the set of deleted row ids for this value if we have any delete indexes
	vector<row_t> deleted_row_ids;
	if (delete_index_info.delete_indexes) {
		for (auto &index : *delete_index_info.delete_indexes) {
			auto &delete_art = index.get().Cast<ART>();
			auto deleted_leaf_ptr = ARTOperator::Lookup(delete_art, delete_art.root_ptr, key, 0);
			if (!deleted_leaf_ptr) {
				continue;
			}
			// All leaves in the delete ART are inlined.
			if (deleted_leaf_ptr.Get().GetType() != NType::LEAF_INLINED) {
				throw InternalException("Non-inlined leaf?");
			}
			auto deleted_row_id = deleted_leaf_ptr.Get().GetRowId();
			deleted_row_ids.push_back(deleted_row_id);
		}
	}

	if (leaf_ptr.GetType() == NType::LEAF_INLINED) {
		auto this_row_id = leaf_ptr.GetRowId();
		if (!deleted_row_ids.empty()) {
			// The leaf is inlined, and the same key exists in the delete ART.
			// check if the row-id matches - if it does there is no conflict
			for (auto &deleted_row_id : deleted_row_ids) {
				if (deleted_row_id == this_row_id) {
					return;
				}
			}
		}

		if (manager.AddHit(i, this_row_id)) {
			conflict_idx = i;
		}
		return;
	}

	// Fast path for FOREIGN KEY constraints.
	// Up to here, the above code paths work implicitly for FKs, as the leaf is inlined.
	// FIXME: proper foreign key + delete ART support.
	if (index_constraint_type == IndexConstraintType::FOREIGN) {
		D_ASSERT(deleted_row_ids.empty());
		// We don't handle FK conflicts in UPSERT, so the row ID should not matter.
		if (manager.AddHit(i, MAX_ROW_ID)) {
			conflict_idx = i;
		}
		return;
	}

	// Scan the two row IDs in the leaf.
	Iterator it(*this);
	it.FindMinimum(leaf_ptr);
	ARTKey empty_key = ARTKey();
	set<row_t> row_ids;
	RowIdSetOutput output(row_ids, 2);
	auto result = it.Scan(empty_key, output, false);
	if (result != ARTScanProgress::COMPLETED || row_ids.size() != 2) {
		throw InternalException("VerifyLeaf expects exactly two row IDs to be scanned");
	}

	if (!deleted_row_ids.empty()) {
		for (const auto row_id : row_ids) {
			for (auto deleted_row_id : deleted_row_ids) {
				if (deleted_row_id == row_id) {
					return;
				}
			}
		}
	}

	auto row_id_it = row_ids.begin();
	if (manager.AddHit(i, *row_id_it)) {
		conflict_idx = i;
	}
	row_id_it++;
	manager.AddSecondHit(i, *row_id_it);
}

void ART::VerifyConstraint(DataChunk &chunk, IndexAppendInfo &info, ConflictManager &manager) {
	// Lock the index during constraint checking.
	IndexLock l(*this);

	DataChunk expr_chunk;
	InitializeExpressionChunk(expr_chunk, chunk.size());
	ExecuteExpressions(chunk, expr_chunk);

	ArenaAllocator arena_allocator(BufferAllocator::Get(db));
	unsafe_vector<ARTKey> keys(expr_chunk.size());
	GenerateKeys<>(arena_allocator, expr_chunk, keys);

	optional_idx conflict_idx;
	for (idx_t i = 0; !conflict_idx.IsValid() && i < chunk.size(); i++) {
		if (keys[i].Empty()) {
			if (manager.AddNull(i)) {
				conflict_idx = i;
			}
			continue;
		}

		auto leaf_ptr = ARTOperator::Lookup(*this, root_ptr, keys[i], 0);
		if (!leaf_ptr) {
			continue;
		}
		VerifyLeaf(leaf_ptr.Get(), keys[i], DeleteIndexInfo(info.delete_indexes), manager, conflict_idx, i);
	}

	manager.FinishLookup();
	if (!conflict_idx.IsValid()) {
		return;
	}

	auto key_name = GenerateErrorKeyName(chunk, conflict_idx.GetIndex());
	auto exception_msg = GenerateConstraintErrorMessage(manager.GetVerifyExistenceType(), key_name);
	throw ConstraintException(exception_msg);
}

string ART::GetConstraintViolationMessage(VerifyExistenceType verify_type, idx_t failed_index, DataChunk &input) const {
	IndexLock l(*this);
	auto key_name = GenerateErrorKeyName(input, failed_index);
	auto exception_msg = GenerateConstraintErrorMessage(verify_type, key_name);
	return exception_msg;
}

//===--------------------------------------------------------------------===//
// Storage and Memory
//===--------------------------------------------------------------------===//

void ART::TransformToDeprecated() {
	auto idx = NodePtr::GetAllocatorIdx(NType::PREFIX);
	auto &block_manager = (*allocators)[idx]->block_manager;
	unsafe_unique_ptr<FixedSizeAllocator> deprecated_allocator = nullptr;
	if (prefix_count != PrefixHandle::DEPRECATED_COUNT) {
		auto prefix_size =
		    NumericCast<idx_t>(PrefixHandle::DEPRECATED_COUNT) + NumericCast<idx_t>(PrefixHandle::METADATA_SIZE);
		deprecated_allocator = make_unsafe_uniq<FixedSizeAllocator>(prefix_size, block_manager);
	}

	unique_ptr<TransformToDeprecatedState> state =
	    make_uniq<TransformToDeprecatedState>(std::move(deprecated_allocator));

	// Transform all leaves, and possibly the prefixes.
	if (root_ptr.HasMetadata()) {
		NodePtr::TransformToDeprecated(*this, root_ptr, *state);
	}

	// Replace the prefix allocator with the deprecated allocator.
	if (state->HasAllocator()) {
		deprecated_allocator = state->TakeAllocator();
		prefix_count = PrefixHandle::DEPRECATED_COUNT;

		D_ASSERT((*allocators)[idx]->Empty());
		(*allocators)[idx]->Reset();
		(*allocators)[idx] = std::move(deprecated_allocator);
	}
}

IndexStorageInfo ART::PrepareSerialize(const ARTSerializationFormat target_format) {
	if (target_format == ARTSerializationFormat::V1_0_0) {
		TransformToDeprecated();
	}

	IndexStorageInfo info(name);
	info.root = root_ptr.Get();

	// It never hurts to serialize the storage version, even to older formats
	if (storage_version != StorageVersion::INVALID) {
		info.options["storage_version"] = Value::UBIGINT(static_cast<uint64_t>(storage_version));
	}
	// From the storage version of wide decimals on, the types of the keys are recorded: the stored keys are encoded
	// from them, so an index whose expressions bind to other types when it is loaded (the result type of a key
	// expression is decided by the engine that binds it) is not used with keys it cannot match
	if (storage_version != StorageVersion::INVALID &&
	    !StorageManager::IsPriorToVersion(Decimal::WIDE_VERSION_ADDED, storage_version)) {
		vector<Value> key_types;
		for (auto &type : logical_types) {
			key_types.push_back(Value::TYPE(type));
		}
		info.options["key_types"] = Value::LIST(LogicalType::TYPE(), std::move(key_types));
	}
	for (auto &type : logical_types) {
		if (type.id() == LogicalTypeId::VARIANT) {
			// a test can record another version, as if another engine had computed the keys
			auto version = Settings::Get<DebugVariantKeyEncodingVersionSetting>(db.GetDatabase());
			if (version == 0) {
				version = VARIANT_COMPARATOR_ENCODING_VERSION;
			}
			info.options[VARIANT_KEY_ENCODING_OPTION] = Value::UBIGINT(version);
			break;
		}
	}

#ifdef DEBUG
	if (target_format == ARTSerializationFormat::V1_0_0) {
		D_ASSERT((*allocators)[NodePtr::GetAllocatorIdx(NType::NODE_7_LEAF)]->Empty());
		D_ASSERT((*allocators)[NodePtr::GetAllocatorIdx(NType::NODE_15_LEAF)]->Empty());
		D_ASSERT((*allocators)[NodePtr::GetAllocatorIdx(NType::NODE_256_LEAF)]->Empty());
		D_ASSERT((*allocators)[NodePtr::GetAllocatorIdx(NType::PREFIX)]->GetSegmentSize() ==
		         PrefixHandle::DEPRECATED_COUNT + PrefixHandle::METADATA_SIZE);
	}
#endif

	return info;
}

ARTSerializationFormat ART::GetSerializationFormat(const StorageVersion storage_version) {
	if (StorageManager::IsPriorToVersion(StorageVersion::V1_2_0, storage_version)) {
		return ARTSerializationFormat::V1_0_0;
	}

	return ARTSerializationFormat::CURRENT;
}

IndexCheckpointResult ART::Checkpoint(PartialBlockManager &partial_block_manager, const StorageVersion version) {
	const auto target_format = GetSerializationFormat(version);
	// This may mutate the live ART into a deprecated representation, but we accept this to prevent double copying.
	auto storage_info = PrepareSerialize(target_format);

	const auto new_allocators = make_shared_ptr<AllocatorArray>();
	const auto allocator_count = GetAllocatorCount(target_format);

	// We allocate all allocators, but serialize in accordance with the target format.
	for (idx_t i = 0; i < ALLOCATOR_COUNT; i++) {
		auto &new_allocator = (*new_allocators)[i];

		new_allocator = (*allocators)[i]->Persist(partial_block_manager);

		if (i < allocator_count) {
			storage_info.allocator_infos.push_back(new_allocator->GetInfo());
		}
	}

	auto shadow = unique_ptr<ART>(new ART(*this, new_allocators));
	return {make_shared_ptr<IndexStorageInfo>(std::move(storage_info)), std::move(shadow)};
}

IndexStorageInfo ART::SerializeToWAL(const StorageVersion target_version) {
	// If the storage format uses deprecated leaf storage,
	// then we need to transform all nested leaves before serialization.
	const auto target_format = GetSerializationFormat(target_version);
	auto info = PrepareSerialize(target_format);
	const auto allocator_count = GetAllocatorCount(target_format);

	// Set the correct allocation sizes and get the map containing all buffers.
	for (idx_t i = 0; i < allocator_count; i++) {
		info.buffers.push_back((*allocators)[i]->InitSerializationToWAL());
	}

	for (idx_t i = 0; i < allocator_count; i++) {
		info.allocator_infos.push_back((*allocators)[i]->GetInfo());
		D_ASSERT(info.buffers[i].size() == info.allocator_infos[i].buffer_ids.size());
	}

	return info;
}

void ART::InitAllocators(const IndexStorageInfo &info) {
	for (idx_t i = 0; i < info.allocator_infos.size(); i++) {
		(*allocators)[i]->Init(info.allocator_infos[i]);
	}
}

void ART::Deserialize(const BlockPointer &pointer) {
	D_ASSERT(pointer.IsValid());

	auto &metadata_manager = table_io_manager.GetMetadataManager();
	MetadataReader reader(metadata_manager, pointer);
	root_ptr = reader.Read<NodePtr>();

	for (idx_t i = 0; i < DEPRECATED_ALLOCATOR_COUNT; i++) {
		(*allocators)[i]->Deserialize(metadata_manager, reader.Read<BlockPointer>());
	}
}

void ART::SetPrefixCount(const IndexStorageInfo &info) {
	if (info.IsValid() && info.root_block_ptr.IsValid()) {
		prefix_count = PrefixHandle::DEPRECATED_COUNT;
		return;
	}

	if (info.IsValid()) {
		auto serialized_count = info.allocator_infos[0].segment_size - PrefixHandle::METADATA_SIZE;
		prefix_count = NumericCast<uint8_t>(serialized_count);
		return;
	}

	idx_t compound_size = 0;
	for (const auto &type : logical_types) {
		compound_size += GetTypeIdSize(GetKeyPhysicalType(type));
	}

	// Get the maximum possible prefix size.
	// Minus one to index the prefix count (last byte).
	auto numeric_max = NumericLimits<uint8_t>().Maximum();
	uint8_t max_aligned = AlignValueFloor<uint8_t>(numeric_max - PrefixHandle::METADATA_SIZE) - 1;

	// Ceiling of compound size,
	// minus one to index the prefix count (last byte).
	idx_t key_aligned = AlignValue(compound_size) - 1;

	// Set the prefix size to the maximum of the (compound) key size and the maximum prefix size.
	bool exceeds_max = key_aligned > NumericCast<idx_t>(max_aligned);
	prefix_count = exceeds_max ? max_aligned : NumericCast<uint8_t>(key_aligned);
}

idx_t ART::GetInMemorySize(IndexLock &index_lock) const {
	index_lock.AssertHeld(*this);
	D_ASSERT(owns_data);

	idx_t in_memory_size = 0;
	for (const auto &allocator : *allocators) {
		in_memory_size += allocator->GetInMemorySize();
	}
	return in_memory_size;
}

bool ART::SupportsDeltaIndexes() const {
	return true;
}

unique_ptr<BoundIndex> ART::CreateEmptyCopy(const IndexConstraintType constraint_type) const {
	return make_uniq<ART>(name, constraint_type, GetColumnIds(), table_io_manager, unbound_expressions, db);
}

//===-------------------------------------------------------------------===//
// Vacuum
//===--------------------------------------------------------------------===//

void ART::InitializeVacuum(unordered_set<uint8_t> &indexes) {
	for (idx_t i = 0; i < allocators->size(); i++) {
		if ((*allocators)[i]->InitializeVacuum()) {
			indexes.insert(NumericCast<uint8_t>(i));
		}
	}
}

void ART::FinalizeVacuum(const unordered_set<uint8_t> &indexes) {
	for (const auto &idx : indexes) {
		(*allocators)[idx]->FinalizeVacuum();
	}
}

static bool PointerNeedsVacuum(const ART &art, const unordered_set<uint8_t> &indexes, const NodePtr &node_ptr) {
	const auto type = node_ptr.GetType();
	if (type == NType::LEAF_INLINED) {
		return false;
	}
	const auto idx = NodePtr::GetAllocatorIdx(type);
	if (indexes.find(idx) == indexes.end()) {
		return false;
	}
	return NodePtr::GetAllocator(art, type).NeedsVacuum(node_ptr);
}

static void VacuumPointer(ART &art, NodePtr &node_ptr) {
	const auto type = node_ptr.GetType();
	auto &allocator = NodePtr::GetAllocator(art, type);
	const auto status = node_ptr.GetGateStatus();
	node_ptr = allocator.VacuumPointer(node_ptr);
	node_ptr.SetMetadata(static_cast<uint8_t>(type));
	node_ptr.SetGateStatus(status);
}

void ART::Vacuum(IndexLock &state) {
	state.AssertHeld(*this);
	D_ASSERT(owns_data);

	if (!root_ptr.HasMetadata()) {
		for (auto &allocator : *allocators) {
			allocator->Reset();
		}
		return;
	}
	// True, if an allocator needs a vacuum, false otherwise.
	unordered_set<uint8_t> indexes;
	InitializeVacuum(indexes);

	// Skip vacuum, if no allocators require it.
	if (indexes.empty()) {
		return;
	}

	auto &art = *this;
	const auto vacuum_deprecated_leaves = indexes.find(NodePtr::GetAllocatorIdx(NType::LEAF)) != indexes.end();

	auto needs_update = [&](const NodePtr &child_ptr) -> bool {
		return PointerNeedsVacuum(art, indexes, child_ptr);
	};
	auto update_child = [&](NodePtr &child_ptr) {
		VacuumPointer(art, child_ptr);
	};
	auto on_child = [](const NodePtr &child_ptr) -> OptionalNodePtr {
		if (child_ptr.GetType() == NType::LEAF_INLINED || child_ptr.IsNestedLeaf()) {
			return OptionalNodePtr();
		}
		return child_ptr;
	};
	auto on_pop = [&](NodePtr current_ptr) -> ARTScanNodeResult {
		D_ASSERT(current_ptr.HasMetadata());
		if (current_ptr.GetType() == NType::LEAF) {
			if (vacuum_deprecated_leaves) {
				// Vacuum the internal pointers in the deprecated leaf chain.
				Leaf::DeprecatedVacuum(art, current_ptr);
			}
			return ARTScanNodeResult::SKIP;
		}
		return ARTScanNodeResult::SCAN_CHILDREN;
	};
	ARTScanPreorderLazy(art, root_ptr, needs_update, update_child, on_child, on_pop);

	// Finalize the vacuum operation.
	FinalizeVacuum(indexes);
}

//===--------------------------------------------------------------------===//
// Merging
//===--------------------------------------------------------------------===//

void ART::InitializeMergeUpperBounds(unsafe_vector<idx_t> &upper_bounds) {
	D_ASSERT(owns_data);
	for (auto &allocator : *allocators) {
		upper_bounds.emplace_back(allocator->GetUpperBoundBufferId());
	}
}

void ART::InitializeMerge(NodePtr &other_root_ptr, unsafe_vector<idx_t> &upper_bounds) {
	D_ASSERT(other_root_ptr.HasMetadata());

	auto child_handler = [&](NodePtr &child_ptr) -> OptionalNodePtr {
		D_ASSERT(child_ptr.HasMetadata());
		auto type = child_ptr.GetType();
		// no-op
		if (type == NType::LEAF_INLINED) {
			return OptionalNodePtr();
		}
		// FIXME: Implement merging for deprecated leaves.
		if (type == NType::LEAF) {
			throw InternalException("deprecated ART storage in InitializeMerge");
		}
		auto original_ptr = child_ptr;
		// remap BufferId in-place within the parent.
		auto idx = NodePtr::GetAllocatorIdx(type);
		child_ptr.IncreaseBufferId(upper_bounds[idx]);

		switch (type) {
		case NType::NODE_7_LEAF:
		case NType::NODE_15_LEAF:
		case NType::NODE_256_LEAF:
			// no-op
			return OptionalNodePtr();
		case NType::PREFIX:
		case NType::NODE_4:
		case NType::NODE_16:
		case NType::NODE_48:
		case NType::NODE_256:
			// Original pointer is pushed onto the stack.
			return original_ptr;
		default:
			throw InternalException("invalid node type for InitializeMerge: %d", type);
		}
	};

	auto on_pop = [](NodePtr node_ptr) -> ARTScanNodeResult {
		D_ASSERT(node_ptr.HasMetadata());
		return ARTScanNodeResult::SCAN_CHILDREN;
	};

	ARTScanPreorder(*this, other_root_ptr, child_handler, on_pop);
}

bool ART::MergeIndexes(IndexLock &state, BoundIndex &source_index) {
	state.AssertHeld(*this);
	auto &other_art = source_index.Cast<ART>();
	if (!other_art.root_ptr.HasMetadata()) {
		return true;
	}

	if (other_art.owns_data) {
		if (prefix_count != other_art.prefix_count) {
			throw InternalException("Failed to merge ARTs - prefix count does not match");
		}
		const auto target_size = NodePtr::GetAllocator(*this, NType::NODE_256_LEAF).GetSegmentSize();
		const auto source_size = NodePtr::GetAllocator(other_art, NType::NODE_256_LEAF).GetSegmentSize();
		if (target_size != source_size) {
			throw InternalException(
			    "Failed to merge ARTs - Node256Leaf segment sizes do not match (target %llu, source %llu)", target_size,
			    source_size);
		}
		if (root_ptr.HasMetadata()) {
			// Fully deserialize other_index, and traverse it to increment its buffer IDs.
			unsafe_vector<idx_t> upper_bounds;
			InitializeMergeUpperBounds(upper_bounds);
			other_art.InitializeMerge(other_art.root_ptr, upper_bounds);
		}

		// Merge the node storage.
		for (idx_t i = 0; i < allocators->size(); i++) {
			(*allocators)[i]->Merge(*(*other_art.allocators)[i]);
		}
	}

	// Merge the ARTs.
	D_ASSERT(root_ptr.GetGateStatus() == other_art.root_ptr.GetGateStatus());
	if (root_ptr.HasMetadata()) {
		ArenaAllocator arena(Allocator::Get(db));
		ARTMerger merger(arena, *this);
		merger.Init(root_ptr, other_art.root_ptr);
		const auto conflict_type = merger.Merge();
		other_art.root_ptr.Clear();
		return conflict_type == ARTConflictType::NO_CONFLICT;
	}

	root_ptr = other_art.root_ptr;
	other_art.root_ptr.Clear();
	return true;
}

// FIXME : Make this a more efficient structural tree removal merge
//		   Right now this is only used to merge deltas, to avoid having to do a table scan.
void ART::RemovalMerge(IndexLock &state, BoundIndex &source_index) {
	state.AssertHeld(*this);
	auto &source = source_index.Cast<ART>();
	if (!source.root_ptr.HasMetadata()) {
		return;
	}

	ArenaAllocator arena(BufferAllocator::Get(db));
	idx_t scan_count = 0;
	idx_t delete_count = 0;

	Iterator it(source);
	it.FindMinimum(source.root_ptr);

	unsafe_vector<ARTKey> keys(STANDARD_VECTOR_SIZE);
	unsafe_vector<ARTKey> row_id_keys(STANDARD_VECTOR_SIZE);
	ARTKey empty_key = ARTKey();

	KeyRowIdOutput output(arena, keys, row_id_keys, STANDARD_VECTOR_SIZE);
	ARTScanProgress result;
	do {
		output.Reset();
		result = it.Scan(empty_key, output, false);
		if (output.Count() > 0) {
			scan_count += output.Count();
			delete_count += DeleteKeys(keys, row_id_keys, output.Count());
		}
	} while (result == ARTScanProgress::PAUSED);

	if (delete_count != scan_count) {
		throw InternalException("Failed to remove all rows while merging checkpoint deltas - "
		                        "this signifies a bug or broken index");
	}
}

void ART::RemovalMerge(BoundIndex &source_index) {
	IndexLock state(*this);
	RemovalMerge(state, source_index);
}

// FIXME: We already have a structural tree merge, this only exists right now since the structural merge doesn't
// handle deprecated leaves. This is being used in merging checkpoint deltas, to avoid a more inefficient table scan.
// Once the structural merge adds support for deprecated leaves, we can replace the calls of this function with that.
ErrorData ART::InsertMerge(IndexLock &state, BoundIndex &source_index, IndexAppendMode append_mode) {
	state.AssertHeld(*this);
	auto &source = source_index.Cast<ART>();
	if (!source.root_ptr.HasMetadata()) {
		return ErrorData();
	}

	ArenaAllocator arena(BufferAllocator::Get(db));

	Iterator it(source);
	it.FindMinimum(source.root_ptr);

	unsafe_vector<ARTKey> keys(STANDARD_VECTOR_SIZE);
	unsafe_vector<ARTKey> row_id_keys(STANDARD_VECTOR_SIZE);
	ARTKey empty_key = ARTKey();

	KeyRowIdOutput output(arena, keys, row_id_keys, STANDARD_VECTOR_SIZE);
	ARTScanProgress result;
	do {
		output.Reset();
		result = it.Scan(empty_key, output, false);
		if (output.Count() > 0) {
			auto error = InsertKeys(arena, keys, row_id_keys, output.Count(), DeleteIndexInfo(), append_mode);
			if (error.HasError()) {
				return error;
			}
		}
	} while (result == ARTScanProgress::PAUSED);

	return ErrorData();
}

ErrorData ART::InsertMerge(BoundIndex &source_index, IndexAppendMode append_mode) {
	IndexLock state(*this);
	return InsertMerge(state, source_index, append_mode);
}

ErrorData ART::MergeDelta(const IndexDeltaType type, BoundIndex &delta_index, const IndexAppendMode append_mode) {
	switch (type) {
	case IndexDeltaType::REMOVED_DATA:
		RemovalMerge(delta_index);
		return ErrorData();
	case IndexDeltaType::ADDED_DATA:
		return InsertMerge(delta_index, append_mode);
	default:
		throw InternalException("Unsupported ART delta type");
	}
}

//===--------------------------------------------------------------------===//
// Verification
//===--------------------------------------------------------------------===//

string ART::ToString(IndexLock &l, bool display_ascii) {
	l.AssertHeld(*this);
	return ToStringInternal(display_ascii);
}

string ART::ToStringInternal(bool display_ascii) {
	if (root_ptr.HasMetadata()) {
		return "\nART: \n" +
		       root_ptr.ToString(*this, ToStringOptions(false, display_ascii, nullptr, 0, 0, true, false));
	}
	return "[empty]";
}

void ART::Verify(IndexLock &l) {
	l.AssertHeld(*this);
	VerifyInternal();
}

void ART::VerifyInternal() {
#ifdef D_ASSERT_IS_ENABLED
	if (root_ptr.HasMetadata()) {
		root_ptr.Verify(*this);
	}
#endif
}

void ART::VerifyAllocations(IndexLock &l) {
	l.AssertHeld(*this);
	return VerifyAllocationsInternal();
}

void ART::VerifyAllocationsInternal() {
#ifdef DEBUG
	unordered_map<uint8_t, idx_t> node_counts;
	for (idx_t i = 0; i < allocators->size(); i++) {
		node_counts[NumericCast<uint8_t>(i)] = 0;
	}

	if (root_ptr.HasMetadata()) {
		root_ptr.VerifyAllocations(*this, node_counts);
	}

	for (idx_t i = 0; i < allocators->size(); i++) {
		auto segment_count = (*allocators)[i]->GetSegmentCount();
		D_ASSERT(segment_count == node_counts[NumericCast<uint8_t>(i)]);
	}
#endif
}

void ART::VerifyBuffers(IndexLock &l) {
	l.AssertHeld(*this);
	for (auto &allocator : *allocators) {
		allocator->VerifyBuffers();
	}
}

constexpr const char *ART::TYPE_NAME;

} // namespace duckdb
