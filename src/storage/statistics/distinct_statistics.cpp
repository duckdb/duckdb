#include "duckdb/storage/statistics/distinct_statistics.hpp"
#include "duckdb/common/vector/vector_iterator.hpp"
#include "duckdb/common/no_destructor.hpp"

#include "duckdb/common/random_engine.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types/hash.hpp"
#include "duckdb/common/types/hyperloglog.hpp"
#include "duckdb/common/vector_operations/vector_operations.hpp"

namespace duckdb {

DistinctStatistics::DistinctStatistics() : sample_count(0), total_count(0), log(make_uniq<HyperLogLog>()) {
}

DistinctStatistics::DistinctStatistics(unique_ptr<HyperLogLog> log, idx_t sample_count, idx_t total_count)
    : sample_count(sample_count), total_count(total_count), log(std::move(log)) {
}

DistinctStatistics::~DistinctStatistics() = default;

unique_ptr<DistinctStatistics> DistinctStatistics::Copy() const {
	auto result = make_uniq<DistinctStatistics>(log->Copy(), sample_count.load(std::memory_order_relaxed),
	                                            total_count.load(std::memory_order_relaxed));
	result->cached_hll_count.store(cached_hll_count.load(std::memory_order_relaxed), std::memory_order_relaxed);
	return result;
}

static SelectionVector CreateSampleSelection(idx_t sample_count) {
	SelectionVector result(sample_count);
	RandomEngine random(0);
	for (idx_t i = 0; i < sample_count; i++) {
		const auto begin = i * STANDARD_VECTOR_SIZE / sample_count;
		const auto end = (i + 1) * STANDARD_VECTOR_SIZE / sample_count;
		result.set_index(i, begin + random.NextRandomInteger64() % (end - begin));
	}
	return result;
}

template <class T>
static void UpdateSampleValues(HyperLogLog &log, const Vector &input, const SelectionVector &selection, idx_t count) {
	auto values = input.Values<T>();
	if (values.CanHaveNull()) {
		for (idx_t i = 0; i < count; i++) {
			auto entry = values[selection.get_index(i)];
			if (entry.IsValid()) {
				log.InsertElement(duckdb::Hash<T>(entry.GetValue()));
			}
		}
	} else {
		for (idx_t i = 0; i < count; i++) {
			log.InsertElement(duckdb::Hash<T>(values[selection.get_index(i)].GetValue()));
		}
	}
}

static bool TryUpdateSampleValues(HyperLogLog &log, const Vector &input, const SelectionVector &selection,
                                  idx_t count) {
	if (input.GetVectorType() != VectorType::FLAT_VECTOR) {
		return false;
	}
	switch (input.GetType().InternalType()) {
	case PhysicalType::INT8:
		UpdateSampleValues<int8_t>(log, input, selection, count);
		break;
	case PhysicalType::INT16:
		UpdateSampleValues<int16_t>(log, input, selection, count);
		break;
	case PhysicalType::INT32:
		UpdateSampleValues<int32_t>(log, input, selection, count);
		break;
	case PhysicalType::INT64:
		UpdateSampleValues<int64_t>(log, input, selection, count);
		break;
	case PhysicalType::UINT8:
		UpdateSampleValues<uint8_t>(log, input, selection, count);
		break;
	case PhysicalType::UINT16:
		UpdateSampleValues<uint16_t>(log, input, selection, count);
		break;
	case PhysicalType::UINT32:
		UpdateSampleValues<uint32_t>(log, input, selection, count);
		break;
	case PhysicalType::UINT64:
		UpdateSampleValues<uint64_t>(log, input, selection, count);
		break;
	case PhysicalType::INT128:
		UpdateSampleValues<hugeint_t>(log, input, selection, count);
		break;
	case PhysicalType::UINT128:
		UpdateSampleValues<uhugeint_t>(log, input, selection, count);
		break;
	case PhysicalType::FLOAT:
		UpdateSampleValues<float>(log, input, selection, count);
		break;
	case PhysicalType::DOUBLE:
		UpdateSampleValues<double>(log, input, selection, count);
		break;
	case PhysicalType::INTERVAL:
		UpdateSampleValues<interval_t>(log, input, selection, count);
		break;
	case PhysicalType::VARCHAR:
		UpdateSampleValues<string_t>(log, input, selection, count);
		break;
	default:
		return false;
	}
	return true;
}

void DistinctStatistics::Merge(const DistinctStatistics &other) {
	if (log->Merge(*other.log)) {
		cached_hll_count.store(DConstants::INVALID_INDEX, std::memory_order_relaxed);
	}
	sample_count += other.sample_count;
	total_count += other.total_count;
}

void DistinctStatistics::UpdateSample(const Vector &new_data, idx_t count, Vector &hashes) {
	total_count += count;
	const auto original_count = count;
	const auto sample_rate = new_data.GetType().IsIntegral() ? INTEGRAL_SAMPLE_RATE : BASE_SAMPLE_RATE;
	// Sample up to 'sample_rate' of STANDARD_VECTOR_SIZE of this vector (at least 1)
	count = MaxValue<idx_t>(LossyNumericCast<idx_t>(sample_rate * static_cast<double>(STANDARD_VECTOR_SIZE)), 1);
	// But never more than the original count
	count = MinValue<idx_t>(count, original_count);

	if (original_count != STANDARD_VECTOR_SIZE || count == original_count) {
		UpdateInternal(new_data, count, hashes);
		return;
	}

	static NoDestructor<SelectionVector> integral_sample(CreateSampleSelection(
	    MaxValue<idx_t>(LossyNumericCast<idx_t>(INTEGRAL_SAMPLE_RATE * STANDARD_VECTOR_SIZE), 1)));
	static NoDestructor<SelectionVector> other_sample(
	    CreateSampleSelection(MaxValue<idx_t>(LossyNumericCast<idx_t>(BASE_SAMPLE_RATE * STANDARD_VECTOR_SIZE), 1)));
	auto &sample_selection = new_data.GetType().IsIntegral() ? *integral_sample : *other_sample;
	if (TryUpdateSampleValues(*log, new_data, sample_selection, count)) {
		sample_count += count;
		cached_hll_count.store(DConstants::INVALID_INDEX, std::memory_order_relaxed);
		return;
	}
	// Borrow the static indices to avoid reference-count contention between insertion threads.
	SelectionVector selection(sample_selection.data(), count);
	Vector sample(new_data, selection, count);
	UpdateInternal(sample, count, hashes);
}

void DistinctStatistics::Update(const Vector &new_data, idx_t count, Vector &hashes) {
	total_count += count;
	UpdateInternal(new_data, count, hashes);
}

void DistinctStatistics::UpdateInternal(const Vector &new_data, idx_t count, Vector &hashes) {
	sample_count += count;
	VectorOperations::Hash(new_data, hashes, count);

	log->Update(new_data, hashes);
	cached_hll_count.store(DConstants::INVALID_INDEX, std::memory_order_relaxed);
}

string DistinctStatistics::ToString() const {
	return StringUtil::Format("[Approx Unique: %llu]", GetCount());
}

idx_t DistinctStatistics::GetCount() const {
	const auto sample = sample_count.load(std::memory_order_relaxed);
	const auto total = total_count.load(std::memory_order_relaxed);
	if (sample == 0 || total == 0) {
		return 0;
	}

	auto hll_count = cached_hll_count.load(std::memory_order_relaxed);
	if (hll_count == DConstants::INVALID_INDEX) {
		hll_count = log->Count();
		cached_hll_count.store(hll_count, std::memory_order_relaxed);
	} else {
		D_ASSERT(hll_count == log->Count());
	}

	const auto sampled_uniques = MinValue<idx_t>(hll_count, sample);
	if (sample == total) {
		return sampled_uniques;
	}

	double u = static_cast<double>(sampled_uniques);
	double s = static_cast<double>(sample);
	double n = static_cast<double>(total);

	// Assume this proportion of the sampled values occurred only once
	const double ratio = u / s;
	double u1 = ratio * ratio * u;

	// Estimate total uniques using Good Turing Estimation
	idx_t estimate = LossyNumericCast<idx_t>(u + u1 / s * (n - s));
	return MinValue<idx_t>(estimate, total);
}

bool DistinctStatistics::TypeIsSupported(const LogicalType &type) {
	switch (type.InternalType()) {
	case PhysicalType::LIST:
	case PhysicalType::STRUCT:
	case PhysicalType::ARRAY:
		return false; // We don't support nested types
	case PhysicalType::BIT:
	case PhysicalType::BOOL:
		return false; // Doesn't make much sense
	default:
		return true;
	}
}

} // namespace duckdb
