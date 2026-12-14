#include "duckdb/common/types/sql_value_map.hpp"
#include "duckdb/common/types/string_heap.hpp"
#include "duckdb/common/types/value_map.hpp"
#include "duckdb/common/operator/comparison_operators.hpp"
#include "duckdb/common/vector/constant_vector.hpp"
#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/common/vector/map_vector.hpp"
#include "duckdb/common/vector/string_vector.hpp"
#include "duckdb/common/vector/struct_vector.hpp"
#include "duckdb/common/vector_operations/vector_operations.hpp"
#include "duckdb/execution/expression_executor_state.hpp"
#include "duckdb/function/scalar/map_functions.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/storage/statistics/list_stats.hpp"
#include "duckdb/storage/statistics/struct_stats.hpp"

namespace duckdb {

namespace {

//! A requested key which was found in the row
struct KeyMatch {
	idx_t key_idx;
	idx_t row_idx;
	idx_t entry_idx;
};

//! Lets the local state hold a KeyIndexTable without knowing the key type
class KeyTable {
public:
	virtual ~KeyTable() = default;

	template <class TARGET>
	TARGET &Cast() {
		DynamicCastCheck<TARGET>(this);
		return reinterpret_cast<TARGET &>(*this);
	}
};

//! Holds the requested keys, and a hash table mapping each key to its position in the arguments array.
template <class T>
struct KeyIndexTable : public KeyTable {
	explicit KeyIndexTable(DataChunk &args) {
		auto key_count = args.ColumnCount() - 1;
		key_index.reserve(key_count);
		for (idx_t key_idx = 0; key_idx < key_count; key_idx++) {
			auto &key_vec = args.data[key_idx + 1];
			D_ASSERT(key_vec.GetVectorType() == VectorType::CONSTANT_VECTOR && !ConstantVector::IsNull(key_vec));
			auto key = ConstantVector::GetData<T>(key_vec)[0];
			if constexpr (std::is_same<T, string_t>::value) {
				key = heap.AddString(key);
			}
			auto inserted = key_index.emplace(key, key_idx).second;
			D_ASSERT(inserted); // bind rejects duplicate keys
			(void)inserted;
			keys.push_back(key);
		}
	}

	//! The keys in argument order
	vector<T> keys;
	sql_value_map_t<T, idx_t> key_index;
	//! The table outlives the chunk the keys were read from, so it keeps its own copy of string keys
	StringHeap heap;
};

struct MapExtractValuesLocalState : public FunctionLocalState {
	//! Built on the first chunk and reused for subsequent chunks.
	unique_ptr<KeyTable> table;
	//! All key matches for all rows in the current chunk, in row order. Cleared and reused
	//! across chunks.
	vector<KeyMatch> matches;
	//! Last row each key matched in, so the hashed search keeps only the first match per row.
	//! SQL's MAP constructor rejects duplicate keys, but e.g. the Parquet reader doesn't.
	vector<idx_t> last_row;
};

unique_ptr<FunctionLocalState> MapExtractValuesInitLocalState(ExpressionState &state,
                                                              const BoundFunctionExpression &expr,
                                                              optional_ptr<const FunctionData> bind_data) {
	auto result = make_uniq<MapExtractValuesLocalState>();
	result->last_row.resize(expr.GetChildren().size() - 1);
	return std::move(result);
}

//! For a small number of keys, comparing each map entry against every key (O(keys * entries) per row)
//! is faster than hashing each entry and probing the key table (O(entries)). This is because most of
//! the required string comparisons return false, which often only needs to compare the string lengths
//! or inlined prefixes. The value below was chosen based on some manual benchmarking.
constexpr idx_t LINEAR_SCAN_MAX_KEYS = 4;

//! Compares each entry against the keys not yet found in its row
template <class T>
void FindKeysLinear(const Vector &map_vec, idx_t count, const KeyIndexTable<T> &table, vector<KeyMatch> &matches) {
	D_ASSERT(table.keys.size() <= LINEAR_SCAN_MAX_KEYS);
	T remaining_keys[LINEAR_SCAN_MAX_KEYS];
	idx_t remaining_key_idx[LINEAR_SCAN_MAX_KEYS];
	auto maps = map_vec.Values<list_entry_t>();
	auto keys = MapVector::GetKeys(map_vec).Values<T>();
	for (idx_t row_idx = 0; row_idx < count; row_idx++) {
		auto map_entry = maps[row_idx];
		if (!map_entry.IsValid()) {
			continue;
		}
		auto &map = map_entry.GetValue();
		idx_t remaining = table.keys.size();
		for (idx_t i = 0; i < remaining; i++) {
			remaining_keys[i] = table.keys[i];
			remaining_key_idx[i] = i;
		}
		for (idx_t entry_idx = map.offset; entry_idx < map.offset + map.length && remaining > 0; entry_idx++) {
			auto key = keys[entry_idx];
			if (!key.IsValid()) {
				continue;
			}
			for (idx_t i = 0; i < remaining; i++) {
				if (Equals::Operation<T>(remaining_keys[i], key.GetValue())) {
					// drop the found key, so a later duplicate can't match it and the remaining entries
					// are compared against fewer keys (and thus are faster)
					matches.push_back({remaining_key_idx[i], row_idx, entry_idx});
					remaining--;
					remaining_keys[i] = remaining_keys[remaining];
					remaining_key_idx[i] = remaining_key_idx[remaining];
					break;
				}
			}
		}
	}
}

//! Probes the key table with each entry
template <class T>
void FindKeysHashed(const Vector &map_vec, idx_t count, const KeyIndexTable<T> &table, vector<KeyMatch> &matches,
                    vector<idx_t> &last_row) {
	std::fill(last_row.begin(), last_row.end(), DConstants::INVALID_INDEX);
	auto maps = map_vec.Values<list_entry_t>();
	auto keys = MapVector::GetKeys(map_vec).Values<T>();
	for (idx_t row_idx = 0; row_idx < count; row_idx++) {
		auto map_entry = maps[row_idx];
		if (!map_entry.IsValid()) {
			continue;
		}
		auto &map = map_entry.GetValue();
		idx_t found = 0;
		for (idx_t entry_idx = map.offset; entry_idx < map.offset + map.length; entry_idx++) {
			auto key = keys[entry_idx];
			if (!key.IsValid()) {
				continue;
			}
			auto lookup = table.key_index.find(key.GetValue());
			if (lookup == table.key_index.end()) {
				continue;
			}
			auto key_idx = lookup->second;
			if (last_row[key_idx] == row_idx) {
				continue;
			}
			last_row[key_idx] = row_idx;
			matches.push_back({key_idx, row_idx, entry_idx});
			if (++found == table.keys.size()) {
				break;
			}
		}
	}
}

template <class T>
void FindKeys(DataChunk &args, MapExtractValuesLocalState &lstate) {
	const auto count = args.size();
	const auto &map_vec = args.data[0];
	if (!lstate.table) {
		lstate.table = make_uniq<KeyIndexTable<T>>(args);
	}
	auto &table = lstate.table->Cast<KeyIndexTable<T>>();

	auto &matches = lstate.matches;
	matches.clear();
	if (table.keys.size() <= LINEAR_SCAN_MAX_KEYS) {
		FindKeysLinear(map_vec, count, table, matches);
	} else {
		FindKeysHashed(map_vec, count, table, matches, lstate.last_row);
	}
}

//! Scatters each match into its key's child.
template <class T>
void WriteValues(const Vector &val_vec, vector<Vector> &children, const vector<KeyMatch> &matches) {
	auto values = val_vec.Values<T>();
	// we're using raw pointers here because matches are interleaved across children (preventing
	// the use of FlatVector::Writer) and ScatterWriter would incur an extra copy for strings.
	vector<T *> data;
	vector<reference<ValidityMask>> validity;
	for (auto &child : children) {
		data.push_back(FlatVector::GetDataMutable<T>(child));
		validity.push_back(FlatVector::ValidityMutable(child));
	}
	for (auto &match : matches) {
		auto value = values[match.entry_idx];
		if (value.IsValid()) {
			data[match.key_idx][match.row_idx] = value.GetValue();
			validity[match.key_idx].get().SetValid(match.row_idx);
		}
	}
	if constexpr (std::is_same<T, string_t>::value) {
		// share the values' heap instead of copying long strings
		for (auto &child : children) {
			StringVector::AddHeapReference(child, val_vec);
		}
	}
}

//! Fallback for nested value types, copying one match at a time
void CopyValues(const Vector &val_vec, vector<Vector> &children, const vector<KeyMatch> &matches, idx_t count) {
	for (auto &match : matches) {
		VectorOperations::Copy(val_vec, children[match.key_idx], match.entry_idx + 1, match.entry_idx, match.row_idx);
	}
	for (auto &child : children) {
		auto &validity = FlatVector::Validity(child);
		for (idx_t row_idx = 0; row_idx < count; row_idx++) {
			if (!validity.RowIsValid(row_idx)) {
				// SetAllInvalid only sets top-level validity, but struct_extract (i.e. m['a'].x) reads
				// without checking this, which could cause it to return stale data from a previous row.
				// SetNull also nulls child structs' fields, avoiding this bug.
				FlatVector::SetNull(child, row_idx, true);
			}
		}
	}
}

void MapExtractValuesFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	const auto count = args.size();
	auto &lstate = ExecuteFunctionState::GetFunctionState(state)->Cast<MapExtractValuesLocalState>();

	const auto &map_vec = args.data[0];
	switch (MapType::KeyType(map_vec.GetType()).InternalType()) {
	case PhysicalType::BOOL:
	case PhysicalType::INT8:
		FindKeys<int8_t>(args, lstate);
		break;
	case PhysicalType::INT16:
		FindKeys<int16_t>(args, lstate);
		break;
	case PhysicalType::INT32:
		FindKeys<int32_t>(args, lstate);
		break;
	case PhysicalType::INT64:
		FindKeys<int64_t>(args, lstate);
		break;
	case PhysicalType::INT128:
		FindKeys<hugeint_t>(args, lstate);
		break;
	case PhysicalType::UINT8:
		FindKeys<uint8_t>(args, lstate);
		break;
	case PhysicalType::UINT16:
		FindKeys<uint16_t>(args, lstate);
		break;
	case PhysicalType::UINT32:
		FindKeys<uint32_t>(args, lstate);
		break;
	case PhysicalType::UINT64:
		FindKeys<uint64_t>(args, lstate);
		break;
	case PhysicalType::UINT128:
		FindKeys<uhugeint_t>(args, lstate);
		break;
	case PhysicalType::FLOAT:
		FindKeys<float>(args, lstate);
		break;
	case PhysicalType::DOUBLE:
		FindKeys<double>(args, lstate);
		break;
	case PhysicalType::VARCHAR:
		FindKeys<string_t>(args, lstate);
		break;
	case PhysicalType::INTERVAL:
		FindKeys<interval_t>(args, lstate);
		break;
	default:
		throw InternalException("Unsupported key type for %s", MapExtractValuesFun::Name);
	}

	// start with all NULLs, then write only the matches
	result.SetVectorType(VectorType::FLAT_VECTOR);
	auto &children = StructVector::GetEntries(result);
	for (auto &child : children) {
		child.SetVectorType(VectorType::FLAT_VECTOR);
		FlatVector::ValidityMutable(child).SetAllInvalid(count);
	}

	const auto &val_vec = MapVector::GetValues(map_vec);
	auto &matches = lstate.matches;
	switch (val_vec.GetType().InternalType()) {
	case PhysicalType::BOOL:
	case PhysicalType::INT8:
		WriteValues<int8_t>(val_vec, children, matches);
		break;
	case PhysicalType::INT16:
		WriteValues<int16_t>(val_vec, children, matches);
		break;
	case PhysicalType::INT32:
		WriteValues<int32_t>(val_vec, children, matches);
		break;
	case PhysicalType::INT64:
		WriteValues<int64_t>(val_vec, children, matches);
		break;
	case PhysicalType::INT128:
		WriteValues<hugeint_t>(val_vec, children, matches);
		break;
	case PhysicalType::UINT8:
		WriteValues<uint8_t>(val_vec, children, matches);
		break;
	case PhysicalType::UINT16:
		WriteValues<uint16_t>(val_vec, children, matches);
		break;
	case PhysicalType::UINT32:
		WriteValues<uint32_t>(val_vec, children, matches);
		break;
	case PhysicalType::UINT64:
		WriteValues<uint64_t>(val_vec, children, matches);
		break;
	case PhysicalType::UINT128:
		WriteValues<uhugeint_t>(val_vec, children, matches);
		break;
	case PhysicalType::FLOAT:
		WriteValues<float>(val_vec, children, matches);
		break;
	case PhysicalType::DOUBLE:
		WriteValues<double>(val_vec, children, matches);
		break;
	case PhysicalType::VARCHAR:
		WriteValues<string_t>(val_vec, children, matches);
		break;
	case PhysicalType::INTERVAL:
		WriteValues<interval_t>(val_vec, children, matches);
		break;
	default:
		CopyValues(val_vec, children, matches, count);
		break;
	}
	result.Verify();
}

bool IsSupportedKeyType(const LogicalType &type) {
	switch (type.InternalType()) {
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
	case PhysicalType::INTERVAL:
		return true;
	case PhysicalType::VARCHAR:
		// map_extract_value ignores collations today; refuse them in case that changes
		return type.id() != LogicalTypeId::VARCHAR || StringType::GetCollation(type).empty();
	default:
		return false;
	}
}

unique_ptr<FunctionData> MapExtractValuesBind(BindScalarFunctionInput &input) {
	auto &bound_function = input.GetBoundFunction();
	auto &arguments = input.GetArguments();
	auto &map_type = arguments[0]->GetReturnType();
	if (map_type.id() != LogicalTypeId::MAP) {
		throw BinderException("%s expects a MAP as its first argument", MapExtractValuesFun::Name);
	}
	auto &key_type = MapType::KeyType(map_type);
	if (!IsSupportedKeyType(key_type)) {
		throw BinderException("%s does not support MAP keys of type %s", MapExtractValuesFun::Name,
		                      key_type.ToString());
	}
	if (arguments.size() < 2) {
		throw BinderException("%s expects at least one key", MapExtractValuesFun::Name);
	}
	value_set_t keys;
	for (idx_t i = 1; i < arguments.size(); i++) {
		if (arguments[i]->GetReturnType() != key_type) {
			throw BinderException("%s keys must have the map's key type %s", MapExtractValuesFun::Name,
			                      key_type.ToString());
		}
		auto key = input.GetNonNullConstant(i);
		// Value equality here agrees with the Equals used at execution (e.g. 0.0 == -0.0),
		// so duplicate keys are rejected even if they are written differently.
		if (!keys.insert(key).second) {
			throw BinderException("%s keys must be distinct, got %s more than once", MapExtractValuesFun::Name,
			                      key.ToString());
		}
	}
	auto &value_type = MapType::ValueType(map_type);
	bound_function.SetReturnType(LogicalType::TUPLE(vector<LogicalType>(arguments.size() - 1, value_type)));
	return nullptr;
}

unique_ptr<BaseStatistics> MapExtractValuesStats(ClientContext &, FunctionStatisticsInput &input) {
	auto &entry_stats = ListStats::GetChildStats(input.child_stats[0]);
	auto value_stats = StructStats::GetChildStats(entry_stats, 1).Copy();
	value_stats.Set(StatsInfo::CAN_HAVE_NULL_VALUES); // missing keys
	if (!input.child_stats[0].CanHaveNoNull()) {
		value_stats.Set(StatsInfo::CANNOT_HAVE_VALID_VALUES);
	}
	auto &return_type = input.expr.GetReturnType();
	auto result = StructStats::CreateEmpty(return_type);
	result.Set(StatsInfo::CANNOT_HAVE_NULL_VALUES);
	result.Set(StatsInfo::CAN_HAVE_VALID_VALUES);
	for (idx_t i = 0; i < StructType::GetChildCount(return_type); i++) {
		StructStats::SetChildStats(result, i, value_stats);
	}
	return result.ToUnique();
}

} // namespace

bool MapExtractValuesFun::SupportsKeyType(const LogicalType &type) {
	return IsSupportedKeyType(type);
}

ScalarFunction MapExtractValuesFun::GetFunction() {
	ScalarFunction fun(MapExtractValuesFun::Name, {}, LogicalTypeId::TUPLE, MapExtractValuesFunction,
	                   MapExtractValuesBind, MapExtractValuesStats, MapExtractValuesInitLocalState);
	fun.GetSignature().AddParameter("map", LogicalType::ANY).AddArgs("keys", LogicalType::ANY);
	fun.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
	return fun;
}

} // namespace duckdb
