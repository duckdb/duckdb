//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/planner/filter/table_filter_functions.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/common.hpp"
#include "duckdb/common/limits.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/common/optional_ptr.hpp"
#include "duckdb/common/enums/expression_type.hpp"
#include "duckdb/common/enums/filter_propagate_result.hpp"
#include "duckdb/common/types/value.hpp"
#include "duckdb/function/scalar/tablefilter_functions.hpp"
#include "duckdb/function/scalar_function_decl.hpp"
#include "duckdb/planner/table_filter_state.hpp"

namespace duckdb {

class BaseStatistics;
class Expression;
class PrefixRangeFilter;
struct DynamicFilterData;
struct ExecuteFunctionState;
class BoundConjunctionExpression;

struct SelectivityOptionalFilterState final : public TableFilterState {
	enum class FilterStatus { ACTIVE, PAUSED_DUE_TO_HIGH_SELECTIVITY };

	struct SelectivityStats {
		SelectivityStats(idx_t n_vectors_to_check, float selectivity_threshold);

		void Update(idx_t accepted, idx_t processed);
		bool IsActive() const;
		double GetSelectivity() const;

		//! Configuration
		const idx_t n_vectors_to_check;
		const float selectivity_threshold;

		//! For computing selectivity stats
		idx_t tuples_accepted;
		idx_t tuples_processed;
		idx_t vectors_processed;

		//! Whether currently paused
		FilterStatus status;

		//! For increasing pause if filter is not selective enough
		idx_t pause_multiplier;
	};

	unique_ptr<TableFilterState> child_state;
	SelectivityStats stats;

	explicit SelectivityOptionalFilterState(unique_ptr<TableFilterState> child_state, const idx_t n_vectors_to_check,
	                                        const float selectivity_threshold)
	    : child_state(std::move(child_state)), stats(n_vectors_to_check, selectivity_threshold) {
	}
};

enum class SelectivityOptionalFilterType : uint8_t { MIN_MAX = 0, BF = 1, PRF = 3, IN_FILTER = 4 };

void GetThresholdAndVectorsToCheck(SelectivityOptionalFilterType type, float &selectivity_threshold,
                                   idx_t &n_vectors_to_check);

unique_ptr<Expression> CreateOptionalFilterExpression(unique_ptr<Expression> child_expr,
                                                      const LogicalType &target_type);
//! Substitute an optional predicate's argument-local references with its actual input expressions.
unique_ptr<Expression> ExpandOptionalFilterExpression(const BoundFunctionExpression &expression);
unique_ptr<Expression> CreateSelectivityOptionalFilterExpression(unique_ptr<Expression> child_expr,
                                                                 const LogicalType &target_type,
                                                                 float selectivity_threshold, idx_t n_vectors_to_check);
unique_ptr<Expression> CreateDynamicFilterExpression(shared_ptr<DynamicFilterData> filter_data,
                                                     const LogicalType &target_type);
//! Variant that evaluates the dynamic filter on top of a custom input expression (e.g. a cast chain over
//! the raw scan column). The input must return `target_type`. When `input` is nullptr, a
//! BoundReferenceExpression(0) placeholder in `target_type` is used instead.
unique_ptr<Expression> CreateDynamicFilterExpression(shared_ptr<DynamicFilterData> filter_data,
                                                     const LogicalType &target_type, unique_ptr<Expression> input);

//! Bind function that prevents user access to internal tablefilter functions
struct TableFilterFunctions {
	static unique_ptr<FunctionData> Bind(BindScalarFunctionInput &input);
	static bool IsTableFilterFunction(const Identifier &name);
	static bool IsTableFilterFunction(const BoundScalarFunction &function) {
		return IsTableFilterFunction(function.GetName());
	}
};

//! Runtime bloom-filter state used by join pushdown and internal tablefilter functions.
//! A filter is first built (Initialize, then InsertHashes) and afterwards sealed. Only a sealed filter
//! describes a complete key set, so only a sealed filter may be looked up or handed to a scan.
class BloomFilter {
public:
	class ReadView {
	public:
		ReadView(const uint64_t *buffer, uint64_t bitmask) : buffer(buffer), bitmask(bitmask) {
		}

		bool LookupOne(hash_t hash) const;
		idx_t LookupHashes(const Vector &hashes, SelectionVector &result, idx_t count) const;
		idx_t LookupHashes(const Vector &hashes, const SelectionVector &sel, SelectionVector &result,
		                   idx_t count) const;

		//! Select rows matching either bitmap and count matches of the first arm for its adaptive policy.
		idx_t LookupDisjunction(const ReadView &other, const Vector &hashes, SelectionVector &matches, idx_t count,
		                        idx_t &first_hits) const;

	private:
		bool ShouldPrefetch(idx_t count) const;
		const uint64_t *buffer;
		uint64_t bitmask;
	};

	//! Deferred buffers must be cleared through InitializeRange before inserting any keys.
	enum class Initialization { IMMEDIATE, DEFERRED };

	//! Cap the bitmap size without reducing its desired bits per key.
	void Initialize(ClientContext &context_p, idx_t number_of_rows,
	                idx_t max_bitmap_bytes = NumericLimits<idx_t>::Maximum(),
	                Initialization initialization = Initialization::IMMEDIATE);
	//! Deferred initialization must cover disjoint ranges of [0,total) before insertion begins.
	void InitializeRange(idx_t begin, idx_t end, idx_t total);

	//! VectorOperations::Hash writes at the source row positions, so the hashes to insert are the ones sel
	//! points at rather than the first count entries
	void InsertHashes(const Vector &hashes_v, const SelectionVector &sel, idx_t count);
	//! Inserts every hash the vector carries
	void InsertHashes(const Vector &hashes_v);
	idx_t LookupHashes(const Vector &hashes_v, SelectionVector &result_sel, idx_t count) const;
	//! result_sel contains local positions into sel rather than source row ids.
	idx_t LookupHashes(const Vector &hashes_v, const SelectionVector &sel, SelectionVector &result_sel,
	                   idx_t count) const;

	void InsertOne(hash_t hash);
	bool LookupOne(hash_t hash) const;
	//! Folds the filter down to the smallest size that still meets the target false positive rate, releases excess
	//! spare capacity, and marks the filter complete.
	void Seal(ClientContext &context);

	idx_t GetBitmapSize() const {
		return num_sectors * sizeof(uint64_t);
	}
	idx_t GetAllocationSize() const {
		return buf_.GetSize();
	}
	idx_t GetMemoryBudget() const {
		return memory_budget;
	}
	//! Completed buffers may be replaced only before publication.
	void CopyBuffer(ClientContext &context, HugeAllocation &buffer) const;
	void ReplaceBuffer(HugeAllocation buffer);
	void InstallReadCopy(HugeAllocation buffer);
	ReadView GetReadView(idx_t buffer_index = 0) const;

	//! Allocation and geometry are configured; only a sealed filter is ready for lookup.
	bool IsInitialized() const {
		return initialized;
	}
	bool IsSealed() const {
		return sealed;
	}
	bool CanPublish() const {
		return sealed && useful;
	}
	//! Whether the sealed filter still rejects enough for pushing it into a scan to pay off
	bool IsUseful() const {
		D_ASSERT(sealed);
		return useful;
	}
	bool IsPublished() const {
		return published;
	}
	//! Marks the filter as handed to a probe-side consumer: it must stay immutable afterwards
	void MarkPublished() {
		D_ASSERT(initialized && sealed);
		published = true;
	}

	static idx_t GetNumberOfSectors(idx_t number_of_rows);
	static idx_t GetRequiredAllocationSize(idx_t number_of_rows, idx_t max_bitmap_bytes);

private:
	//! Combine sectors whose indices differ only in bits discarded by the new sector mask.
	//! The bit positions within each sector stay the same.
	void Fold(idx_t new_num_sectors);
	//! Fraction of bits that are set, over the sectors currently in use
	double Density() const;

private:
	idx_t num_sectors;
	idx_t memory_budget = 0;
	uint64_t bitmask; // num_sectors - 1 -> used to get the sector offset

	bool initialized = false;
	bool sealed = false;
	bool useful = false;
	bool published = false;
	Initialization initialization = Initialization::IMMEDIATE;
	HugeAllocation buf_;
	uint64_t *bf;
	HugeAllocation read_copy;
};

//! Captured by the producer; a missing group selects the primary buffer.
struct BloomFilterReadLocality {
	idx_t shard_count = 1;
	optional_idx replica_group;
};

BloomFilter::ReadView GetBloomFilterReadView(const BloomFilter &filter, const BloomFilterReadLocality &locality);

//! FunctionData for bloom filter internal function
struct BloomFilterFunctionData : public FunctionData {
	BloomFilterFunctionData(shared_ptr<const BloomFilter> filter_p, bool filters_null_values_p,
	                        const string &key_column_name_p, const LogicalType &key_type_p,
	                        float selectivity_threshold_p, idx_t n_vectors_to_check_p,
	                        BloomFilterReadLocality locality_p = {});

	//! Published filters are shared and immutable: the hash table may drop its own reference at any time
	shared_ptr<const BloomFilter> filter;
	BloomFilterReadLocality locality;
	bool filters_null_values;
	string key_column_name;
	LogicalType key_type;
	float selectivity_threshold;
	idx_t n_vectors_to_check;

	unique_ptr<FunctionData> Copy() const override;
	bool Equals(const FunctionData &other) const override;
};

//! Runtime prefix-range filter state used by join pushdown and internal tablefilter functions.
class PrefixRangeFilter {
public:
	struct BuildState {
		virtual ~BuildState() = default;
		template <class TARGET>

		TARGET &Cast() {
			DynamicCastCheck<TARGET>(this);
			return reinterpret_cast<TARGET &>(*this);
		}
		template <class TARGET>
		const TARGET &Cast() const {
			DynamicCastCheck<TARGET>(this);
			return reinterpret_cast<const TARGET &>(*this);
		}
	};

	virtual ~PrefixRangeFilter() = default;
	virtual void Initialize(ClientContext &context, idx_t number_of_rows, Value min, Value max, idx_t max_bits) = 0;
	virtual unique_ptr<BuildState> InitializeBuildState(ClientContext &context) const = 0;
	virtual void InsertKeys(Vector &keys, BuildState &state) const = 0;
	virtual void InsertKeysParallel(Vector &keys, BuildState &state) const = 0;
	//! Consumes a completed state after all writers have finished.
	virtual void MergeBuildState(unique_ptr<BuildState> state) = 0;
	virtual idx_t GetBuildStateSize() const = 0;
	virtual idx_t LookupKeys(Vector &keys, SelectionVector &result_sel, idx_t count) const = 0;
	//! result_sel contains local positions into sel rather than source row ids.
	virtual idx_t LookupKeys(Vector &keys, const SelectionVector &sel, SelectionVector &result_sel,
	                         idx_t count) const = 0;
	virtual FilterPropagateResult LookupRange(const Value &lower_bound, const Value &upper_bound) const = 0;
	virtual bool IsInitialized() const = 0;
	bool IsPublished() const {
		return published;
	}
	void MarkPublished() {
		D_ASSERT(IsInitialized());
		published = true;
	}
	//! Read a completed perfect-hash membership bitmap without copying its words.
	static unique_ptr<PrefixRangeFilter> FromMembershipBitmap(const Value &min, idx_t domain_size,
	                                                          shared_ptr<const HugeAllocation> words);
	static bool SupportedType(const LogicalType &type);
	static unique_ptr<PrefixRangeFilter> CreatePrefixRangeFilter(const LogicalType &key_type);
	//! Allocation required for a numeric bitmap with one bit per key; zero if its word indices would overflow.
	static idx_t ExactBitmapSize(uhugeint_t span);
	static bool TryComputeSpan(const Value &lower_bound, const Value &upper_bound, uhugeint_t &result);

private:
	bool published = false;
};

enum class PrefixRangeFilterMode {
	MATCHES,
	MATCHES_OR_NULL,
	//! An anti scan keeps misses, including NULL. Each value in the range must have its own bit.
	EXACT_MISSES
};

//! FunctionData for prefix range internal function
struct PrefixRangeFunctionData : public FunctionData {
	PrefixRangeFunctionData(optional_ptr<PrefixRangeFilter> filter_p, bool filters_null_values_p,
	                        const string &key_column_name_p, const LogicalType &key_type_p,
	                        float selectivity_threshold_p, idx_t n_vectors_to_check_p);

	PrefixRangeFunctionData(optional_ptr<PrefixRangeFilter> filter_p, PrefixRangeFilterMode mode_p,
	                        const string &key_column_name_p, const LogicalType &key_type_p,
	                        float selectivity_threshold_p, idx_t n_vectors_to_check_p);

	optional_ptr<const PrefixRangeFilter> filter;
	PrefixRangeFilterMode mode;
	string key_column_name;
	LogicalType key_type;
	float selectivity_threshold;
	idx_t n_vectors_to_check;

	unique_ptr<FunctionData> Copy() const override;
	bool Equals(const FunctionData &other) const override;
};

//! Runtime dynamic-filter state shared by internal tablefilter functions.
//! Virtual operations keep lock bookkeeping in the module that created the state.
struct DynamicFilterData {
public:
	explicit DynamicFilterData(ExpressionType comparison_type_p) : comparison_type(comparison_type_p) {
	}
	virtual ~DynamicFilterData() = default;

	//! The comparison type is immutable, so reading it needs no lock.
	ExpressionType GetComparisonType() const {
		return comparison_type;
	}

	//! Copy the current constant under the shared lock. Returns false and leaves result untouched if
	//! the filter is not yet initialized.
	virtual bool TryGetConstant(Value &result) const = 0;
	//! A NULL value leaves the boundary unchanged. Otherwise store the constant and mark initialized.
	virtual void SetValue(Value val) = 0;
	//! Clear initialized while keeping the current constant.
	virtual void Reset() = 0;

	//! Build a comparison expression from the current constant, even before initialization or after Reset.
	virtual unique_ptr<Expression> ToExpression(const Expression &column) const = 0;

	//! Create a concrete instance owned by this module's runtime.
	static shared_ptr<DynamicFilterData> Create(ExpressionType comparison_type, Value constant);
	static bool CompareValue(ExpressionType comparison_type, const Value &constant, const Value &value);
	static FilterPropagateResult CheckStatistics(const BaseStatistics &stats, ExpressionType comparison_type,
	                                             const Value &constant);

protected:
	const ExpressionType comparison_type;
};

//! FunctionData for dynamic filter internal function
struct DynamicFilterFunctionData : public FunctionData {
	explicit DynamicFilterFunctionData(shared_ptr<DynamicFilterData> filter_data_p);

	shared_ptr<DynamicFilterData> filter_data;

	unique_ptr<FunctionData> Copy() const override;
	bool Equals(const FunctionData &other) const override;
};

//! FunctionData for optional filter internal function (always returns TRUE, used for statistics only)
struct OptionalFilterFunctionData : public FunctionData {
	//! The child filter expression, used for CheckStatistics via FilterPruneCallback
	unique_ptr<Expression> child_filter_expr;

	explicit OptionalFilterFunctionData(unique_ptr<Expression> child_filter_expr_p);

	unique_ptr<FunctionData> Copy() const override;
	bool Equals(const FunctionData &other) const override;
};

//! FunctionData for selectivity-optional filter internal function
struct SelectivityOptionalFilterFunctionData : public FunctionData {
	//! The child filter expression, executed only while it remains selective enough
	unique_ptr<Expression> child_filter_expr;
	float selectivity_threshold;
	idx_t n_vectors_to_check;

	SelectivityOptionalFilterFunctionData(unique_ptr<Expression> child_filter_expr_p, float selectivity_threshold_p,
	                                      idx_t n_vectors_to_check_p);

	unique_ptr<FunctionData> Copy() const override;
	bool Equals(const FunctionData &other) const override;
};

//! Factory for bloom filter internal function
struct BloomFilterScalarFun : public TableFilterBloomFilterFun {
	using TableFilterBloomFilterFun::GetFunction;
	static constexpr const char *NAME = TableFilterBloomFilterFun::Name;
	static ScalarFunction GetFunction(const vector<LogicalType> &input_types);
	static ScalarFunction GetFunction(const LogicalType &input_type);
	static FilterPropagateResult FilterPrune(const FunctionStatisticsPruneInput &input);
	static string ToString(const string &column_name, const string &key_column_name);

private:
	friend class ExpressionExecutor;
	//! Eligible OR arms probe the same ordered tuple of column references.
	static bool CanShareProbeHashes(const BoundConjunctionExpression &expr);
	static optional_idx TrySelectDisjunction(const DataChunk &keys, ExecuteFunctionState &first,
	                                         ExecuteFunctionState &second, optional_ptr<const SelectionVector> sel,
	                                         SelectionVector &true_sel, optional_ptr<SelectionVector> false_sel);
};

//! Factory for prefix range internal function
struct PrefixRangeScalarFun : public TableFilterPrefixRangeFun {
	using TableFilterPrefixRangeFun::GetFunction;
	static constexpr const char *NAME = TableFilterPrefixRangeFun::Name;
	static ScalarFunction GetFunction(const LogicalType &input_type);
	static FilterPropagateResult FilterPrune(const FunctionStatisticsPruneInput &input);
	static string ToString(const string &column_name, const string &key_column_name, PrefixRangeFilterMode mode);
};

//! Factory for dynamic filter internal function
struct DynamicFilterScalarFun : public TableFilterDynamicFun {
	using TableFilterDynamicFun::GetFunction;
	static constexpr const char *NAME = TableFilterDynamicFun::Name;
	static ScalarFunction GetFunction(const LogicalType &input_type);
	static FilterPropagateResult FilterPrune(const FunctionStatisticsPruneInput &input);
	static string ToString(const string &column_name, bool has_filter_data);
};

//! Factory for optional filter internal function (always returns TRUE)
struct OptionalFilterScalarFun : public TableFilterOptionalFun {
	using TableFilterOptionalFun::GetFunction;
	static constexpr const char *NAME = TableFilterOptionalFun::Name;
	static ScalarFunction GetFunction(const LogicalType &input_type);
	static ScalarFunction GetFunction(vector<LogicalType> input_types);
	static FilterPropagateResult FilterPrune(const FunctionStatisticsPruneInput &input);
	static string ToString(const string &child_filter_string);
};

//! Factory for selectivity-optional filter internal function
struct SelectivityOptionalFilterScalarFun : public TableFilterSelectivityOptionalFun {
	using TableFilterSelectivityOptionalFun::GetFunction;
	static constexpr const char *NAME = TableFilterSelectivityOptionalFun::Name;
	static ScalarFunction GetFunction(const LogicalType &input_type);
	static FilterPropagateResult FilterPrune(const FunctionStatisticsPruneInput &input);
	static string ToString(const string &child_filter_string);
};

} // namespace duckdb
