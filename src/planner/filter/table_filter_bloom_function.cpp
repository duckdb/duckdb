//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/planner/filter/table_filter_bloom_function.cpp
//
//
//===----------------------------------------------------------------------===//

#include "duckdb/function/scalar_function_input.hpp"
#include "duckdb/common/vector/vector_iterator.hpp"
#include "duckdb/storage/statistics/base_statistics.hpp"
#include "duckdb/planner/filter/table_filter_functions.hpp"
#include "duckdb/planner/filter/table_filter_function_helpers.hpp"

#include "duckdb/common/operator/cast_operators.hpp"
#include "duckdb/common/operator/subtract.hpp"
#include "duckdb/common/types/hash.hpp"
#include "duckdb/common/vector/constant_vector.hpp"
#include "duckdb/common/vector_operations/vector_operations.hpp"
#include "duckdb/common/vector_size.hpp"
#include "duckdb/execution/chunk_hasher.hpp"
#include "duckdb/execution/expression_executor_state.hpp"
#include "duckdb/execution/ht_entry.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/storage/block_allocator.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/expression/bound_conjunction_expression.hpp"
#include "duckdb/storage/statistics/numeric_stats.hpp"
#include "duckdb/storage/buffer_manager.hpp"

#include <bitset>
#include <cmath>

namespace duckdb {

static constexpr idx_t MAX_NUM_SECTORS = (1ULL << 26);
static constexpr idx_t MIN_NUM_BITS_PER_KEY = 12;
static constexpr idx_t MIN_NUM_BITS = 512;
static constexpr idx_t LOG_SECTOR_SIZE = 6; // a sector is 64 bits, log2(64) = 6
static constexpr idx_t N_BITS = 4;          // the number of bits to set per hash
static constexpr idx_t BITS_PER_SECTOR = 1ULL << LOG_SECTOR_SIZE;
static constexpr idx_t SECTOR_HASH_SHIFT = 32;

//! A sector is one entry of the bit array, so the two have to agree on how wide it is
static_assert(BITS_PER_SECTOR == sizeof(uint64_t) * 8, "a bloom filter sector must be exactly one array entry");
static_assert(MAX_NUM_SECTORS <= (1ULL << SECTOR_HASH_SHIFT) && N_BITS * 8 <= SECTOR_HASH_SHIFT,
              "sector and within-sector bits must use separate hash halves");

//! A filter is sized from a cardinality estimate, so never let it claim more than this share of the memory budget
static constexpr idx_t MAX_MEMORY_FRACTION = 64;

idx_t BloomFilter::GetRequiredAllocationSize(idx_t number_of_rows, idx_t max_bitmap_bytes) {
	const auto min_sectors = MIN_NUM_BITS >> LOG_SECTOR_SIZE;
	const auto budget_sectors = MaxValue(PreviousPowerOfTwo(max_bitmap_bytes / sizeof(uint64_t)), min_sectors);
	return 64 + MinValue(GetNumberOfSectors(number_of_rows), budget_sectors) * sizeof(uint64_t);
}

void BloomFilter::Initialize(ClientContext &context_p, idx_t number_of_rows, idx_t max_bitmap_bytes,
                             Initialization initialization_p) {
	// a published filter is shared with probe-side consumers and must stay immutable
	D_ASSERT(!published);
	read_copy.Reset();
	BufferManager &buffer_manager = BufferManager::GetBufferManager(context_p);

	// a capped filter stays complete - fewer sectors only raise the false positive rate, and Seal drops a
	// filter that ended up too dense to reject anything
	const idx_t budget_bytes = MinValue(buffer_manager.GetMaxMemory() / MAX_MEMORY_FRACTION, max_bitmap_bytes);
	memory_budget = budget_bytes;
	const auto allocation_size = GetRequiredAllocationSize(number_of_rows, budget_bytes);
	num_sectors = (allocation_size - 64) / sizeof(uint64_t);
	bitmask = num_sectors - 1;

	if (buf_.GetSize() < allocation_size) {
		buf_ = buffer_manager.GetBufferAllocator().AllocateHuge(allocation_size);
	}
	// Reused read buffers need the same cache-line alignment as fresh build buffers.
	bf = reinterpret_cast<uint64_t *>((64ULL + reinterpret_cast<uint64_t>(buf_.get())) & ~63ULL);
	initialization = initialization_p;
	if (initialization == Initialization::IMMEDIATE) {
		std::fill_n(bf, num_sectors, 0);
	}

	initialized = true;
	sealed = false;
	useful = false;
}

void BloomFilter::InitializeRange(idx_t begin, idx_t end, idx_t total) {
	if (initialization != Initialization::DEFERRED || sealed) {
		return;
	}
	D_ASSERT(initialized);
	D_ASSERT(IsPowerOfTwo(total) && total >= num_sectors);
	D_ASSERT(begin <= end && end <= total);
	// Both extents are powers of two; division maps adjacent work ranges to disjoint sectors.
	const auto entries_per_sector = total / num_sectors;
	const auto sector_begin = begin / entries_per_sector;
	const auto sector_end = end / entries_per_sector;
	std::fill_n(bf + sector_begin, sector_end - sector_begin, 0);
}

void BloomFilter::Fold(idx_t new_num_sectors) {
	D_ASSERT(initialized);
	D_ASSERT(!sealed);
	D_ASSERT(IsPowerOfTwo(new_num_sectors));
	D_ASSERT(new_num_sectors <= num_sectors);
	for (idx_t block = new_num_sectors; block < num_sectors; block += new_num_sectors) {
		for (idx_t sector = 0; sector < new_num_sectors; ++sector) {
			bf[sector] |= bf[block + sector];
		}
	}
	num_sectors = new_num_sectors;
	bitmask = new_num_sectors - 1;
}

double BloomFilter::Density() const {
	D_ASSERT(initialized);
	idx_t bits_set = 0;
	for (idx_t i = 0; i < num_sectors; i++) {
		bits_set += static_cast<idx_t>(std::bitset<BITS_PER_SECTOR>(bf[i]).count());
	}
	return static_cast<double>(bits_set) / static_cast<double>(num_sectors * BITS_PER_SECTOR);
}

//! False positive rate the sizing in GetNumberOfSectors aims for. With m bits, n keys and k probes per key a
//! given bit stays zero with probability (1 - 1/m)^(n*k) ~ e^(-k*n/m), so all k probed bits are set - a false
//! positive - with probability (1 - e^(-k*n/m))^k. Here m/n is MIN_NUM_BITS_PER_KEY and k is N_BITS.
static double TargetFalsePositiveRate() {
	const double load = static_cast<double>(N_BITS) / static_cast<double>(MIN_NUM_BITS_PER_KEY);
	return std::pow(1.0 - std::exp(-load), static_cast<double>(N_BITS));
}

void BloomFilter::Seal(ClientContext &context) {
	if (!initialized || sealed) {
		sealed = true;
		return;
	}
	const idx_t min_sectors = MIN_NUM_BITS >> LOG_SECTOR_SIZE;
	double density = Density();
	// a density of exactly zero means no key was ever inserted, so there is nothing to fold down
	if (density > 0.0) {
		// each fold ORs two sectors together, so the expected density goes from p to 1 - (1 - p)^2
		const double target = TargetFalsePositiveRate();
		// target_sectors is only a candidate size - nothing is folded until the loop has settled on one
		idx_t target_sectors = num_sectors;
		while (target_sectors > min_sectors) {
			const double folded_density = 1.0 - (1.0 - density) * (1.0 - density);
			if (std::pow(folded_density, static_cast<double>(N_BITS)) > target) {
				break;
			}
			density = folded_density;
			target_sectors >>= 1;
		}
		if (target_sectors < num_sectors) {
			Fold(target_sectors);
		}
	}
	// Keep modest spare capacity; reuse can shrink the active size even without folding.
	if (num_sectors <= (buf_.GetSize() - 64) / sizeof(uint64_t) / 4) {
		auto &allocator = BufferManager::GetBufferManager(context).GetBufferAllocator();
		auto compacted_buf = allocator.AllocateHuge(64 + num_sectors * sizeof(uint64_t));
		auto compacted_bf =
		    reinterpret_cast<uint64_t *>((64ULL + reinterpret_cast<uint64_t>(compacted_buf.get())) & ~63ULL);
		std::copy_n(bf, num_sectors, compacted_bf);
		buf_ = std::move(compacted_buf);
		bf = compacted_bf;
	}
	sealed = true;
	// a filter that accepts more than the scan-time policy tolerates gets paused on its first vectors anyway,
	// so it is not worth the memory it holds or the hashing it costs
	float selectivity_threshold;
	idx_t n_vectors_to_check;
	GetThresholdAndVectorsToCheck(SelectivityOptionalFilterType::BF, selectivity_threshold, n_vectors_to_check);
	useful = std::pow(density, static_cast<double>(N_BITS)) < static_cast<double>(selectivity_threshold);
}

void BloomFilter::CopyBuffer(ClientContext &context, HugeAllocation &buffer) const {
	D_ASSERT(initialized && sealed && !published);
	const auto size = GetBitmapSize();
	D_ASSERT(buffer.IsSet() && buffer.GetSize() == size);
	constexpr idx_t COPY_CHUNK_SIZE = idx_t(4) * 1024 * 1024;
	for (idx_t offset = 0; offset < size; offset += COPY_CHUNK_SIZE) {
		context.InterruptCheck();
		memcpy(buffer.get() + offset, data_ptr_cast(bf) + offset, MinValue(COPY_CHUNK_SIZE, size - offset));
	}
}

void BloomFilter::ReplaceBuffer(HugeAllocation buffer) {
	D_ASSERT(initialized && sealed && !published && !read_copy.IsSet());
	D_ASSERT(buffer.IsSet() && buffer.GetSize() == GetBitmapSize());
	// Move assignment exchanges owners; the old buffer is released before returning.
	buf_ = std::move(buffer);
	bf = reinterpret_cast<uint64_t *>(buf_.get());
}

void BloomFilter::InstallReadCopy(HugeAllocation buffer) {
	D_ASSERT(initialized && sealed && !published && !read_copy.IsSet());
	D_ASSERT(buffer.IsSet() && buffer.GetSize() == GetBitmapSize());
	read_copy = std::move(buffer);
}

BloomFilter::ReadView BloomFilter::GetReadView(idx_t buffer_index) const {
	D_ASSERT(initialized && sealed);
	D_ASSERT(buffer_index == 0 || (buffer_index == 1 && read_copy.IsSet()));
	return ReadView(buffer_index == 0 ? bf : reinterpret_cast<const uint64_t *>(read_copy.get()), bitmask);
}

BloomFilter::ReadView GetBloomFilterReadView(const BloomFilter &filter, const BloomFilterReadLocality &locality) {
	if (!locality.replica_group.IsValid()) {
		return filter.GetReadView();
	}
	const auto group = BlockAllocator::GetLocalShardGroup(locality.shard_count);
	return filter.GetReadView(group == locality.replica_group.GetIndex() ? 1 : 0);
}

idx_t BloomFilter::GetNumberOfSectors(idx_t number_of_rows) {
	const idx_t min_bits = MaxValue(MIN_NUM_BITS, number_of_rows * MIN_NUM_BITS_PER_KEY);
	return MinValue(NextPowerOfTwo(min_bits) >> LOG_SECTOR_SIZE, MAX_NUM_SECTORS);
}

static inline idx_t GetBloomSectorIndex(const hash_t hash, const uint64_t bitmask) {
	// Align sector indexing with the high hash bits used for radix partitioning.
	return (hash >> SECTOR_HASH_SHIFT) & bitmask;
}

inline uint64_t GetMask(const hash_t hash) {
	uint64_t mask = 0;
	for (idx_t bit_idx = 0; bit_idx < N_BITS; bit_idx++) {
		const auto bit_pos = (hash >> (bit_idx * 8)) & (BITS_PER_SECTOR - 1);
		mask |= (1ULL << bit_pos);
	}

	return mask;
}

static inline bool LookupBloomBuffer(const uint64_t *buffer, hash_t hash, uint64_t bitmask) {
	const auto mask = GetMask(hash);
	const auto &slot = *reinterpret_cast<const atomic<uint64_t> *>(&buffer[GetBloomSectorIndex(hash, bitmask)]);
	return (slot.load(std::memory_order_relaxed) & mask) == mask;
}

void BloomFilter::InsertHashes(const Vector &hashes_v, const SelectionVector &sel, const idx_t count) {
	D_ASSERT(hashes_v.GetType() == LogicalType::HASH);
	if (count == 0) {
		return;
	}
	// VectorOperations::Hash produces a constant vector for a constant input, and a flat one otherwise
	if (hashes_v.GetVectorType() == VectorType::CONSTANT_VECTOR) {
		InsertOne(*ConstantVector::GetData<hash_t>(hashes_v));
		return;
	}
	D_ASSERT(hashes_v.GetVectorType() == VectorType::FLAT_VECTOR);
	const auto hashes = FlatVector::GetData<uint64_t>(hashes_v);
	for (idx_t i = 0; i < count; i++) {
		// sel can be the incremental selection vector, so this cannot use get_index_unsafe
		InsertOne(hashes[sel.get_index(i)]);
	}
}

void BloomFilter::InsertHashes(const Vector &hashes_v) {
	for (auto hash : hashes_v.Values<uint64_t>()) {
		InsertOne(hash.GetValue());
	}
}

bool BloomFilter::ReadView::ShouldPrefetch(idx_t count) const {
	return count >= 128 && (bitmask + 1) * sizeof(uint64_t) >= 1024ULL * 1024ULL;
}

idx_t BloomFilter::ReadView::LookupHashes(const Vector &hashes_v, SelectionVector &result_sel,
                                          const idx_t count) const {
	D_ASSERT(hashes_v.GetVectorType() == VectorType::FLAT_VECTOR);
	D_ASSERT(hashes_v.GetType() == LogicalType::HASH);

	const auto hashes = FlatVector::GetData<uint64_t>(hashes_v);
	const bool prefetch = ShouldPrefetch(count);
	idx_t found_count = 0;
	for (idx_t i = 0; i < count; i++) {
		result_sel.set_index(found_count, i);
		found_count += LookupBloomBuffer(buffer, hashes[i], bitmask);
		if (prefetch) {
			PrefetchHashTableEntry(
			    i, count, [&](idx_t next_idx) { return &buffer[GetBloomSectorIndex(hashes[next_idx], bitmask)]; });
		}
	}
	return found_count;
}

idx_t BloomFilter::ReadView::LookupHashes(const Vector &hashes_v, const SelectionVector &sel,
                                          SelectionVector &result_sel, const idx_t count) const {
	D_ASSERT(hashes_v.GetVectorType() == VectorType::FLAT_VECTOR);
	D_ASSERT(hashes_v.GetType() == LogicalType::HASH);

	const auto hashes = FlatVector::GetData<uint64_t>(hashes_v);
	const bool prefetch = ShouldPrefetch(count);
	idx_t found_count = 0;
	for (idx_t i = 0; i < count; i++) {
		result_sel.set_index(found_count, i);
		found_count += LookupBloomBuffer(buffer, hashes[sel.get_index_unsafe(i)], bitmask);
		if (prefetch) {
			PrefetchHashTableEntry(i, count, [&](idx_t next_idx) {
				return &buffer[GetBloomSectorIndex(hashes[sel.get_index_unsafe(next_idx)], bitmask)];
			});
		}
	}
	return found_count;
}

idx_t BloomFilter::ReadView::LookupDisjunction(const ReadView &other, const Vector &hashes, SelectionVector &matches,
                                               idx_t count, idx_t &first_hits) const {
	D_ASSERT(hashes.GetVectorType() == VectorType::FLAT_VECTOR && hashes.GetType() == LogicalType::HASH);
	const auto values = FlatVector::GetData<hash_t>(hashes);
	const bool prefetch_first = ShouldPrefetch(count);
	const bool prefetch_second = other.ShouldPrefetch(count);
	first_hits = 0;
	idx_t hits = 0;
	for (idx_t i = 0; i < count; i++) {
		auto hash = values[i];
		auto left = LookupOne(hash);
		auto right = other.LookupOne(hash);
		matches.set_index(hits, i);
		first_hits += left;
		hits += left | right;
		if (prefetch_first) {
			PrefetchHashTableEntry(i, count,
			                       [&](idx_t next) { return &buffer[GetBloomSectorIndex(values[next], bitmask)]; });
		}
		if (prefetch_second) {
			PrefetchHashTableEntry(
			    i, count, [&](idx_t next) { return &other.buffer[GetBloomSectorIndex(values[next], other.bitmask)]; });
		}
	}
	return hits;
}

inline void BloomFilter::InsertOne(const hash_t hash) {
	D_ASSERT(initialized);
	D_ASSERT(!sealed);
	const auto bf_offset = GetBloomSectorIndex(hash, bitmask);
	const uint64_t mask = GetMask(hash);
	atomic<uint64_t> &slot = *reinterpret_cast<atomic<uint64_t> *>(&bf[bf_offset]);

	// duplicate keys find their bits already set - checking first keeps the shared sector read-only then,
	// instead of a contended read-modify-write
	if ((slot.load(std::memory_order_relaxed) & mask) != mask) {
		slot.fetch_or(mask, std::memory_order_relaxed);
	}
}

bool BloomFilter::ReadView::LookupOne(const uint64_t hash) const {
	return LookupBloomBuffer(buffer, hash, bitmask);
}

bool BloomFilter::LookupOne(const uint64_t hash) const {
	return GetReadView().LookupOne(hash);
}

idx_t BloomFilter::LookupHashes(const Vector &hashes, SelectionVector &result, idx_t count) const {
	return GetReadView().LookupHashes(hashes, result, count);
}

idx_t BloomFilter::LookupHashes(const Vector &hashes, const SelectionVector &sel, SelectionVector &result,
                                idx_t count) const {
	return GetReadView().LookupHashes(hashes, sel, result, count);
}

BloomFilterFunctionData::BloomFilterFunctionData(shared_ptr<const BloomFilter> filter_p, bool filters_null_values_p,
                                                 const string &key_column_name_p, const LogicalType &key_type_p,
                                                 float selectivity_threshold_p, idx_t n_vectors_to_check_p,
                                                 BloomFilterReadLocality locality_p)
    : filter(std::move(filter_p)), locality(locality_p), filters_null_values(filters_null_values_p),
      key_column_name(key_column_name_p), key_type(key_type_p), selectivity_threshold(selectivity_threshold_p),
      n_vectors_to_check(n_vectors_to_check_p) {
}

unique_ptr<FunctionData> BloomFilterFunctionData::Copy() const {
	return make_uniq<BloomFilterFunctionData>(filter, filters_null_values, key_column_name, key_type,
	                                          selectivity_threshold, n_vectors_to_check, locality);
}

bool BloomFilterFunctionData::Equals(const FunctionData &other_p) const {
	auto &other = other_p.Cast<BloomFilterFunctionData>();
	return filter.get() == other.filter.get() && filters_null_values == other.filters_null_values &&
	       key_column_name == other.key_column_name && key_type == other.key_type;
}

struct BloomFilterLocalState : public SelectivityTrackingLocalState {
	BloomFilterLocalState(idx_t n_vectors_to_check, float selectivity_threshold)
	    : SelectivityTrackingLocalState(n_vectors_to_check, selectivity_threshold), hashes(LogicalType::HASH) {
	}

	void Prepare(idx_t count) {
		if (count <= capacity) {
			return;
		}
		hashes.Initialize(VectorDataInitialization::UNINITIALIZED, count);
		bloom_sel.Initialize(count);
		capacity = count;
	}

	Vector hashes;
	SelectionVector bloom_sel;
	SelectionVector result_sel;
	idx_t capacity = 0;
};

static idx_t SelectBloomFilter(Vector &input, const BloomFilterFunctionData &func_data, BloomFilterLocalState &state,
                               SelectionVector &result_sel, idx_t count) {
	D_ASSERT(func_data.filter);
	state.Prepare(count);
	auto &hashes = state.hashes;
	VectorOperations::Hash(input, hashes, count);
	auto validity = input.Validity();
	auto &bloom_sel = validity.CannotHaveNull() ? result_sel : state.bloom_sel;
	const auto view = GetBloomFilterReadView(*func_data.filter, func_data.locality);
	idx_t bloom_count;
	if (hashes.GetVectorType() == VectorType::CONSTANT_VECTOR) {
		bloom_count = view.LookupOne(*ConstantVector::GetData<hash_t>(hashes)) ? count : 0;
		for (idx_t i = 0; i < bloom_count; i++) {
			bloom_sel.set_index(i, i);
		}
	} else {
		bloom_count = view.LookupHashes(hashes, bloom_sel, count);
	}

	if (validity.CannotHaveNull()) {
		return bloom_count;
	}

	if (func_data.filters_null_values) {
		idx_t result_count = 0;
		for (idx_t i = 0; i < bloom_count; i++) {
			const auto row_idx = bloom_sel.get_index(i);
			result_sel.set_index(result_count, row_idx);
			result_count += validity.IsValid(row_idx);
		}
		return result_count;
	}

	idx_t result_count = 0;
	idx_t bloom_idx = 0;
	for (idx_t i = 0; i < count; i++) {
		const auto matched = bloom_idx < bloom_count && bloom_sel.get_index_unsafe(bloom_idx) == i;
		if (matched) {
			bloom_idx++;
		}
		bool passed;
		if (!validity.IsValid(i)) {
			passed = !func_data.filters_null_values;
		} else {
			passed = matched;
		}
		if (passed) {
			result_sel.set_index(result_count++, i);
		}
	}
	return result_count;
}

static unique_ptr<FunctionLocalState> BloomFilterInitLocalState(ExpressionState &state,
                                                                const BoundFunctionExpression &expr,
                                                                optional_ptr<const FunctionData> bind_data) {
	auto &data = bind_data->Cast<BloomFilterFunctionData>();
	if (!data.filter) {
		return nullptr;
	}
	return make_uniq<BloomFilterLocalState>(data.n_vectors_to_check, data.selectivity_threshold);
}

static idx_t SelectCompositeBloomFilter(DataChunk &args, const BloomFilterFunctionData &data,
                                        BloomFilterLocalState &state, SelectionVector &selection) {
	const auto count = args.size();
	state.Prepare(count);
	auto &hashes = state.hashes;
	ChunkHasher::HashColumns(args, hashes);
	const auto view = GetBloomFilterReadView(*data.filter, data.locality);
	if (hashes.GetVectorType() == VectorType::CONSTANT_VECTOR) {
		return view.LookupOne(hashes.Values<hash_t>()[0].GetValue()) ? SetAllTrueSelection(count, &selection, nullptr)
		                                                             : 0;
	}
	return view.LookupHashes(hashes, selection, count);
}

static idx_t BloomFilterSelect(DataChunk &args, ExpressionState &state, optional_ptr<const SelectionVector> sel,
                               optional_ptr<SelectionVector> true_sel, optional_ptr<SelectionVector> false_sel) {
	auto &func_expr = state.expr.Cast<BoundFunctionExpression>();
	auto &func_data = func_expr.BindInfo()->Cast<BloomFilterFunctionData>();
	auto local_state_ptr = ExecuteFunctionState::GetFunctionState(state);
	auto count = args.size();
	if (!func_data.filter) {
		return SetAllTrueSelection(count, sel, true_sel, false_sel);
	}
	D_ASSERT(local_state_ptr);
	auto &local_state = local_state_ptr->Cast<BloomFilterLocalState>();
	if (func_data.n_vectors_to_check != 0 && !local_state.IsActive()) {
		local_state.Update(0, 0);
		return SetAllTrueSelection(count, sel, true_sel, false_sel);
	}

	auto &result_true_sel = GetFilterResultSelection(count, sel, true_sel, local_state.result_sel);
	auto approved_count = args.ColumnCount() == 1
	                          ? SelectBloomFilter(args.data[0], func_data, local_state, result_true_sel, count)
	                          : SelectCompositeBloomFilter(args, func_data, local_state, result_true_sel);
	approved_count = TranslateSelection(count, sel, result_true_sel, approved_count, true_sel, false_sel);
	if (func_data.n_vectors_to_check != 0) {
		local_state.Update(approved_count, count);
	}
	return approved_count;
}

bool BloomFilterScalarFun::CanShareProbeHashes(const BoundConjunctionExpression &expr) {
	if (expr.GetExpressionType() != ExpressionType::CONJUNCTION_OR) {
		return false;
	}
	const auto &arms = expr.GetChildren();
	if (arms.size() != 2) {
		return false;
	}
	for (const auto &arm : arms) {
		if (arm->GetExpressionClass() != ExpressionClass::BOUND_FUNCTION) {
			return false;
		}
		const auto &function = arm->Cast<BoundFunctionExpression>();
		if (function.Function().GetSelectCallback() != BloomFilterSelect || !function.BindInfo() ||
		    !function.BindInfo()->Cast<BloomFilterFunctionData>().filter || function.GetChildren().size() < 2) {
			return false;
		}
		for (const auto &key : function.GetChildren()) {
			if (key->GetExpressionClass() != ExpressionClass::BOUND_REF) {
				return false;
			}
		}
	}
	return Expression::ListEquals(arms[0]->Cast<BoundFunctionExpression>().GetChildren(),
	                              arms[1]->Cast<BoundFunctionExpression>().GetChildren());
}

optional_idx BloomFilterScalarFun::TrySelectDisjunction(const DataChunk &keys, ExecuteFunctionState &first,
                                                        ExecuteFunctionState &second,
                                                        optional_ptr<const SelectionVector> sel,
                                                        SelectionVector &true_sel,
                                                        optional_ptr<SelectionVector> false_sel) {
	if (!first.local_state || !second.local_state || keys.AllConstant()) {
		return optional_idx();
	}
	auto &first_state = first.local_state->Cast<BloomFilterLocalState>();
	auto &second_state = second.local_state->Cast<BloomFilterLocalState>();
	if (!first_state.IsActive() || !second_state.IsActive()) {
		return optional_idx();
	}
	const auto count = keys.size();
	const auto &first_data = first.expr.Cast<BoundFunctionExpression>().BindInfo()->Cast<BloomFilterFunctionData>();
	const auto &second_data = second.expr.Cast<BoundFunctionExpression>().BindInfo()->Cast<BloomFilterFunctionData>();
	first_state.Prepare(count);
	ChunkHasher::HashColumns(keys, first_state.hashes);
	if (first_state.hashes.GetVectorType() == VectorType::CONSTANT_VECTOR) {
		return optional_idx();
	}
	auto &matches = GetFilterResultSelection(count, sel, true_sel, first_state.result_sel);
	const auto left = GetBloomFilterReadView(*first_data.filter, first_data.locality);
	const auto right = GetBloomFilterReadView(*second_data.filter, second_data.locality);
	idx_t first_hits;
	auto hits = left.LookupDisjunction(right, first_state.hashes, matches, count, first_hits);
	if (first_data.n_vectors_to_check) {
		first_state.Update(first_hits, count);
	}
	// Ordinary OR evaluates the second arm only on the first arm's misses.
	if (second_data.n_vectors_to_check && first_hits < count) {
		second_state.Update(hits - first_hits, count - first_hits);
	}
	return TranslateSelection(count, sel, matches, hits, true_sel, false_sel);
}

// Zero means the inclusive range is inverted or exceeds the budget.
template <class T>
static idx_t BoundedWidth(T min, T max, idx_t budget) {
	if (min > max) {
		return 0;
	}
	uint64_t distance;
	if constexpr (std::is_integral<T>::value) {
		// Unsigned subtraction also works for signed ranges that cross zero.
		distance = static_cast<uint64_t>(max) - static_cast<uint64_t>(min);
	} else {
		T difference;
		if (!TrySubtractOperator::Operation(max, min, difference) || !TryCast::Operation(difference, distance)) {
			return 0;
		}
	}
	return distance < budget ? distance + 1 : 0;
}

struct BloomKeyRange {
	Value min;
	idx_t width = 0;

	template <class VISITOR>
	auto WithMinimum(VISITOR visit) const -> decltype(visit(int8_t(0))) {
		switch (min.type().InternalType()) {
		case PhysicalType::UINT8:
			return visit(min.GetValueUnsafe<uint8_t>());
		case PhysicalType::UINT16:
			return visit(min.GetValueUnsafe<uint16_t>());
		case PhysicalType::UINT32:
			return visit(min.GetValueUnsafe<uint32_t>());
		case PhysicalType::UINT64:
			return visit(min.GetValueUnsafe<uint64_t>());
		case PhysicalType::UINT128:
			return visit(min.GetValueUnsafe<uhugeint_t>());
		case PhysicalType::INT8:
			return visit(min.GetValueUnsafe<int8_t>());
		case PhysicalType::INT16:
			return visit(min.GetValueUnsafe<int16_t>());
		case PhysicalType::INT32:
			return visit(min.GetValueUnsafe<int32_t>());
		case PhysicalType::INT64:
			return visit(min.GetValueUnsafe<int64_t>());
		case PhysicalType::INT128:
			return visit(min.GetValueUnsafe<hugeint_t>());
		default:
			throw InternalException("Expected an integral Bloom filter key");
		}
	}

	bool Initialize(const BaseStatistics &stats, idx_t budget) {
		if (!TypeIsIntegral(stats.GetType().InternalType()) || !NumericStats::HasMin(stats) ||
		    !NumericStats::HasMax(stats)) {
			return false;
		}
		min = NumericStats::Min(stats);
		const auto max = NumericStats::Max(stats);
		width =
		    WithMinimum([&](auto first) { return BoundedWidth(first, max.GetValueUnsafe<decltype(first)>(), budget); });
		return width != 0;
	}
};

struct BloomKeyCursor : BloomKeyRange {
	bool has_null = false;
	idx_t offset = 0;
	hash_t hash;

	idx_t Count() const {
		return width + has_null;
	}

	bool Initialize(const BaseStatistics &stats, idx_t budget) {
		// Tuple probes hash NULL keys too. Outer joins can retain those hashes on the build side.
		has_null = stats.CanHaveNull();
		if (!stats.CanHaveNoNull()) {
			return has_null;
		}
		return BloomKeyRange::Initialize(stats, budget - has_null);
	}

	template <class VISITOR>
	bool AnyHash(VISITOR matches) const {
		if (has_null && matches(VectorOperations::NULL_HASH)) {
			return true;
		}
		if (!width) {
			return false;
		}
		return WithMinimum([&](auto value) {
			if (matches(Hash(value))) {
				return true;
			}
			// Try both ends first. A match at the upper bound can keep the group without probing its interior.
			if (width > 1 && matches(Hash(static_cast<decltype(value)>(value + static_cast<int32_t>(width - 1))))) {
				return true;
			}
			for (idx_t i = 1; i + 1 < width; i++) {
				value += 1;
				if (matches(Hash(value))) {
					return true;
				}
			}
			return false;
		});
	}

	void UpdateHash() {
		if (offset == width) {
			hash = VectorOperations::NULL_HASH;
			return;
		}
		// Visit the lower bound, the upper bound, then the interior in ascending order.
		const auto value_offset = offset == 0 ? 0 : (offset == 1 ? width - 1 : offset - 1);
		hash = WithMinimum(
		    [&](auto first) { return Hash(static_cast<decltype(first)>(first + static_cast<int32_t>(value_offset))); });
	}

	bool Advance() {
		if (++offset == Count()) {
			offset = 0;
		}
		UpdateHash();
		return offset != 0;
	}
};

static bool TupleRangeMayMatch(const BloomFilter::ReadView &view, array_ptr<BloomKeyCursor> keys, idx_t widest) {
	// Vary the widest key in the inner loop so the other column hashes can be reused.
	// Always combine them in join-key order, even when the first column has the widest range.
	for (idx_t i = 0; i < keys.size(); i++) {
		if (i != widest) {
			keys[i].UpdateHash();
		}
	}
	for (;;) {
		hash_t prefix = 0;
		for (idx_t i = 0; i < widest; i++) {
			prefix = i == 0 ? keys[i].hash : CombineHashScalar(prefix, keys[i].hash);
		}
		if (keys[widest].AnyHash([&](hash_t hash) {
			    if (widest != 0) {
				    hash = CombineHashScalar(prefix, hash);
			    }
			    for (idx_t i = widest + 1; i < keys.size(); i++) {
				    hash = CombineHashScalar(hash, keys[i].hash);
			    }
			    return view.LookupOne(hash);
		    })) {
			return true;
		}
		idx_t i = 0;
		for (; i < keys.size(); i++) {
			if (i != widest && keys[i].Count() > 1 && keys[i].Advance()) {
				break;
			}
		}
		if (i == keys.size()) {
			return false;
		}
	}
}

static FilterPropagateResult PruneCompositeBloom(const BloomFilter::ReadView &view,
                                                 const FunctionStatisticsPruneInput &input) {
	const auto &children = input.function.GetChildren();
	constexpr idx_t INLINE_KEYS = 2;
	BloomKeyCursor local[INLINE_KEYS];
	vector<BloomKeyCursor> extra;
	if (children.size() > INLINE_KEYS) {
		extra.resize(children.size());
	}
	array_ptr<BloomKeyCursor> keys(extra.empty() ? local : extra.data(), children.size());
	idx_t remaining = DEFAULT_STANDARD_VECTOR_SIZE;
	idx_t widest = 0;
	for (idx_t i = 0; i < keys.size(); i++) {
		auto stats = input.ChildStats(i);
		if (!stats || stats->GetType() != children[i]->GetReturnType() || !stats->GetType().IsIntegral() ||
		    !keys[i].Initialize(*stats, remaining)) {
			return FilterPropagateResult::NO_PRUNING_POSSIBLE;
		}
		remaining /= keys[i].Count();
		if (keys[i].Count() >= keys[widest].Count()) {
			widest = i;
		}
	}
	return TupleRangeMayMatch(view, keys, widest) ? FilterPropagateResult::NO_PRUNING_POSSIBLE
	                                              : FilterPropagateResult::FILTER_ALWAYS_FALSE;
}

ScalarFunction BloomFilterScalarFun::GetFunction(const LogicalType &input_type) {
	return GetFunction(vector<LogicalType> {input_type});
}

ScalarFunction BloomFilterScalarFun::GetFunction(const vector<LogicalType> &input_types) {
	ScalarFunction func(NAME, input_types, LogicalType::BOOLEAN, nullptr, TableFilterFunctions::Bind);
	func.GetSignature().GetParameter(0).SetName("col");
	func.SetInitStateCallback(BloomFilterInitLocalState);
	func.SetSelectCallback(BloomFilterSelect);
	func.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
	if (input_types.size() == 1 || std::all_of(input_types.begin(), input_types.end(),
	                                           [](const LogicalType &type) { return type.IsIntegral(); })) {
		func.SetFilterPruneCallback(BloomFilterScalarFun::FilterPrune);
	}
	func.SetSerializeCallback(TableFilterFunctionSerialize);
	func.SetDeserializeCallback(TableFilterFunctionDeserialize);
	return func;
}

string BloomFilterScalarFun::ToString(const string &column_name, const string &key_column_name) {
	return column_name + " IN BF(" + key_column_name + ")";
}

FilterPropagateResult BloomFilterScalarFun::FilterPrune(const FunctionStatisticsPruneInput &input) {
	if (!input.bind_data) {
		return FilterPropagateResult::NO_PRUNING_POSSIBLE;
	}
	auto &data = input.bind_data->Cast<BloomFilterFunctionData>();
	if (!data.filter || !data.filter->IsInitialized() || !data.filter->IsSealed()) {
		return FilterPropagateResult::NO_PRUNING_POSSIBLE;
	}
	const auto view = GetBloomFilterReadView(*data.filter, data.locality);
	if (input.function.GetChildren().size() > 1) {
		return PruneCompositeBloom(view, input);
	}
	auto stats = input.ChildStats(0);
	if (!stats || stats->GetType() != data.key_type) {
		return FilterPropagateResult::NO_PRUNING_POSSIBLE;
	}
	if (!stats->CanHaveNoNull()) {
		return data.filters_null_values ? FilterPropagateResult::FILTER_ALWAYS_FALSE
		                                : FilterPropagateResult::FILTER_ALWAYS_TRUE;
	}
	BloomKeyRange range;
	if (!range.Initialize(*stats, DEFAULT_STANDARD_VECTOR_SIZE)) {
		return FilterPropagateResult::NO_PRUNING_POSSIBLE;
	}
	const auto hits = range.WithMinimum([&](auto value) {
		idx_t count = 0;
		for (idx_t i = 0; i < range.width; i++) {
			count += view.LookupOne(Hash(value));
			value += i + 1 < range.width;
		}
		return count;
	});
	if (hits == 0 && (data.filters_null_values || !stats->CanHaveNull())) {
		return FilterPropagateResult::FILTER_ALWAYS_FALSE;
	}
	if (hits == range.width && (!data.filters_null_values || !stats->CanHaveNull())) {
		return FilterPropagateResult::FILTER_ALWAYS_TRUE;
	}
	return FilterPropagateResult::NO_PRUNING_POSSIBLE;
}

ScalarFunction TableFilterBloomFilterFun::GetFunction() {
	return BloomFilterScalarFun::GetFunction(LogicalType::ANY);
}

} // namespace duckdb
