#include "duckdb/main/client_context.hpp"
#include "duckdb/main/context.hpp"
#include "duckdb/planner/table_filter_state.hpp"
#include "duckdb/common/algorithm.hpp"
#include "duckdb/common/operator/comparison_operators.hpp"
#include "duckdb/common/vector_operations/string_comparison.hpp"
#include "duckdb/common/vector_operations/vector_operations.hpp"
#include "duckdb/common/vector_operations/selection_helpers.hpp"
#include "duckdb/common/vector_operations/bitmap_comparison.hpp"
#include "duckdb/common/vector/constant_vector.hpp"
#include "duckdb/common/vector/dictionary_vector.hpp"
#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/common/vector/for_vector.hpp"
#include "duckdb/planner/expression/bound_conjunction_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/expression/bound_operator_expression.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"
#include "duckdb/planner/filter/table_filter_functions.hpp"
#include "duckdb/planner/filter/table_filter_function_helpers.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/storage/table/column_segment.hpp"
#include "duckdb/common/shared_ptr_ipp.hpp"
#include "duckdb/optimizer/expression_heuristics.hpp"
#include "duckdb/execution/adaptive_filter.hpp"

namespace duckdb {

class BooleanFilterCache final : public TableFilterCache {
public:
	BooleanFilterCache(const SelectionVector &selected, idx_t selected_count, idx_t count)
	    : matches(make_unsafe_uniq_array<bool>(count)), match_count(selected_count), value_count(count) {
		memset(matches.get(), 0, count * sizeof(bool));
		for (idx_t i = 0; i < selected_count; i++) {
			matches[selected.get_index(i)] = true;
		}
		// a few codes on one side of the mask make compares over the codes cheaper than a lookup per row
		few_codes_match = match_count * 2 <= count;
		if (MinValue(match_count, count - match_count) <= FEW_CODES) {
			for (idx_t i = 0; i < count; i++) {
				if (matches[i] == few_codes_match) {
					few_codes.push_back(UnsafeNumericCast<sel_t>(i));
				}
			}
		}
	}

	bool CanSkipAllInternal() const override {
		return match_count == 0;
	}

protected:
	optional<array_ptr<const bool>> GetPureMaskInternal() const override {
		return array_ptr<const bool>(matches.get(), value_count);
	}

	bool CanAcceptAllInternal() const override {
		return match_count == value_count;
	}

	void FilterConstantInternal(idx_t value_index, idx_t &count) override {
		if (count != 0 && !matches[value_index]) {
			count = 0;
		}
	}

	void FilterInternal(const SelectionVector &values, SelectionVector &sel, idx_t &count) override {
		if (count == 0 || match_count == value_count) {
			return;
		}
		if (!result.IsSet() || result.Capacity() < count) {
			result.Initialize(count);
		}
		idx_t accepted = 0;
		if (sel.IsSet()) {
			for (idx_t i = 0; i < count; i++) {
				const auto row = sel.get_index(i);
				result.set_index(accepted, row);
				accepted += matches[values.get_index(row)];
			}
		} else if (few_codes.empty() || !values.IsSet() || count > SelectionResult::MAX_SPAN) {
			accepted = SelectionVector::SelectFromBoolean(matches.get(), &values, count,
			                                              array_ptr<sel_t>(result.data(), result.Capacity()));
		} else {
			accepted = FilterFewCodes(values.data(), count);
		}
		if (accepted != count) {
			// Transfer ownership so later filters cannot overwrite a retained selection.
			sel = std::move(result);
		}
		count = accepted;
	}

	void FilterRunsInternal(const SelectionVector &values, array_ptr<const idx_t>, SelectionVector &sel,
	                        idx_t &count) override {
		FilterInternal(values, sel, count);
	}

	//! Every row's code compared against the few codes: a bitmap, emitted like a comparison filter's
	idx_t FilterFewCodes(const sel_t *codes, idx_t count) {
		D_ASSERT(count <= SelectionResult::MAX_SPAN);
		validity_t bitmap[SelectionResult::WORDS];
		validity_t other[SelectionResult::WORDS];
		// matching codes are set in an empty bitmap, non-matching ones are cleared from a full one
		const idx_t words = ValidityMask::EntryCount(count);
		memset(bitmap, few_codes_match ? 0 : 0xff, words * sizeof(validity_t));
		if (!few_codes_match && count % 64) {
			bitmap[words - 1] &= (validity_t(1) << (count % 64)) - 1;
		}
		idx_t selected = few_codes_match ? 0 : count;
		for (auto code : few_codes) {
			if (few_codes_match) {
				CompareToBitmap<sel_t, Equals>(codes, code, count, other);
				selected = SelectionResult::Combine<true>(other, count, bitmap);
			} else {
				CompareToBitmap<sel_t, NotEquals>(codes, code, count, other);
				selected = SelectionResult::Combine<false>(other, count, bitmap);
			}
		}
		return SelectionVector::SelectFromBitmap(bitmap, count, selected,
		                                         array_ptr<sel_t>(result.data(), result.Capacity()));
	}

private:
	static constexpr idx_t FEW_CODES = 4;
	unsafe_unique_array<bool> matches;
	idx_t match_count;
	idx_t value_count;
	SelectionVector result;
	//! The matching codes (or, when few_codes_match is false, the non-matching ones) when there are at most FEW_CODES
	vector<sel_t> few_codes;
	bool few_codes_match;
};

static unique_ptr<TableFilterCache> CreateBooleanCache(ExpressionFilterExecutor &executor, Vector &values,
                                                       idx_t count) {
	SelectionVector selected;
	auto selected_count = count;
	executor.FilterSelection(selected, values, count, selected_count);
	return make_uniq<BooleanFilterCache>(selected, selected_count, count);
}

TableFilterState::~TableFilterState() {
	if (cache_identity) {
		cache_identity->valid = false;
	}
}

bool TableFilterCache::IsValidFor(const TableFilterState &state) const {
	return identity && identity->valid && identity == state.cache_identity;
}

bool TableFilterCache::CanSkipAll() const {
	return (!identity || identity->valid) && CanSkipAllInternal();
}

bool TableFilterCache::CanAcceptAll() const {
	return (!identity || identity->valid) && CanAcceptAllInternal();
}

optional<array_ptr<const bool>> TableFilterCache::GetPureMask() const {
	if (identity && !identity->valid) {
		throw InternalException("Filter cache outlived its filter state");
	}
	return GetPureMaskInternal();
}

void TableFilterCache::Filter(const SelectionVector &values, SelectionVector &sel, idx_t &count) {
	if (identity && !identity->valid) {
		throw InternalException("Filter cache outlived its filter state");
	}
	FilterInternal(values, sel, count);
}

void TableFilterCache::FilterDictionary(const buffer_ptr<DictionaryEntry> &dictionary,
                                        const SelectionVector &value_indices, idx_t input_row_count, Vector &result,
                                        SelectionVector &sel, idx_t &selected_count) {
	D_ASSERT(selected_count <= input_row_count);
	D_ASSERT(result.GetType() == dictionary->data.GetType());
	Filter(value_indices, sel, selected_count);
	if (selected_count == 0) {
		return;
	}
	if (single_matching_value_index.IsValid()) {
		auto &values = dictionary->data;
		ConstantVector::Reference(result, count_t(input_row_count), values, single_matching_value_index.GetIndex(),
		                          values.size());
	} else {
		result.Dictionary(dictionary, value_indices, input_row_count);
	}
}

void TableFilterCache::FilterConstant(idx_t value_index, idx_t &count) {
	if (identity && !identity->valid) {
		throw InternalException("Filter cache outlived its filter state");
	}
	FilterConstantInternal(value_index, count);
}

void TableFilterCache::FilterRuns(const SelectionVector &values, array_ptr<const idx_t> row_counts,
                                  SelectionVector &sel, idx_t &count) {
	if (identity && !identity->valid) {
		throw InternalException("Filter cache outlived its filter state");
	}
	FilterRunsInternal(values, row_counts, sel, count);
}

unique_ptr<TableFilterCache> ExpressionFilterExecutor::CreateCache(Vector &values, idx_t count) {
	throw InternalException("Filter executor does not support cached evaluation");
}

unique_ptr<TableFilterCache> TableFilterState::CreateCache(Vector &values, idx_t count) {
	D_ASSERT(can_cache);
	auto &state = Cast<ExpressionFilterState>();
	unique_ptr<TableFilterCache> result;
	if (state.can_cache_result) {
		SelectionVector selected;
		auto selected_count = count;
		ColumnSegment::FilterSelection(selected, values, *this, count, selected_count);
		result = make_uniq<BooleanFilterCache>(selected, selected_count, count);
		// Both storage readers supply flat dictionary entries. A NULL match has no value payload to propagate.
		if (selected_count == 1 && values.GetVectorType() == VectorType::FLAT_VECTOR) {
			auto index = selected.get_index(0);
			if (!FlatVector::IsNull(values, index)) {
				result->single_matching_value_index = index;
			}
		}
	} else {
		result = state.fast_executor->CreateCache(values, count);
	}
	if (!cache_identity) {
		cache_identity = make_shared_ptr<TableFilterCacheIdentity>();
	}
	result->identity = cache_identity;
	return result;
}

struct FilterCacheProperties {
	bool safe = true;
	bool adaptive = false;
};

static FilterCacheProperties GetCacheProperties(const Expression &expression) {
	FilterCacheProperties result;
	// Verification statistics describe logical rows, not unused dictionary entries.
	if (expression.CanThrow() || expression.IsVolatile() || expression.GetVerificationStats()) {
		result.safe = false;
		return result;
	}
	if (expression.GetExpressionClass() == ExpressionClass::BOUND_FUNCTION) {
		auto &function = expression.Cast<BoundFunctionExpression>();
		const auto &name = function.Function().GetName();
		if (name == DynamicFilterScalarFun::NAME) {
			result.safe = false;
			return result;
		}
		if (name == SelectivityOptionalFilterScalarFun::NAME) {
			result.adaptive = true;
			auto child = ExpressionFilter::GetOptionalFilterChild(expression);
			if (child) {
				const auto properties = GetCacheProperties(*child);
				result.safe = properties.safe;
			}
		}
		if (name == BloomFilterScalarFun::NAME || name == PrefixRangeScalarFun::NAME) {
			if (!function.BindInfo()) {
				result.safe = false;
				return result;
			}
			if (name == BloomFilterScalarFun::NAME) {
				auto &data = function.BindInfo()->Cast<BloomFilterFunctionData>();
				result.safe = data.filter && data.filter->IsSealed() && data.filter->IsPublished();
				result.adaptive = data.n_vectors_to_check != 0;
			} else {
				auto &data = function.BindInfo()->Cast<PrefixRangeFunctionData>();
				result.safe = data.filter && data.filter->IsInitialized() && data.filter->IsPublished();
				result.adaptive = data.n_vectors_to_check != 0;
			}
		}
	}
	ExpressionIterator::EnumerateChildren(expression, [&](const Expression &child) {
		const auto properties = GetCacheProperties(child);
		result.safe = result.safe && properties.safe;
		result.adaptive = result.adaptive || properties.adaptive;
	});
	return result;
}

static unique_ptr<ExpressionFilterExecutor> TryCreateFastExecutor(const Expression &expression,
                                                                  bool inside_selectivity_optional,
                                                                  optional_ptr<idx_t> cost = nullptr);

static void InitializeExecutor(Context &context, const Expression &expression, ExpressionFilterState &state) {
	state.executor = make_uniq<ExpressionExecutor>(context);
	state.executor->AddExpression(expression);
}

ExpressionFilterState::ExpressionFilterState(Context &context, const Expression &expression) {
	fast_executor = ExpressionFilterExecutor::TryCreate(expression);
	InitializeExecutor(context, expression, *this);
	const auto properties = GetCacheProperties(expression);
	can_cache_result = properties.safe && !properties.adaptive;
	can_cache = properties.safe && (can_cache_result || (fast_executor && fast_executor->CanCache()));
}

ExpressionFilterState::~ExpressionFilterState() {
}

//! A bitmap when comparing all span rows beats selecting the count rows one by one. An index selection is never
//! converted back: the bitmap starts from the identity and is carried from there.
idx_t ExpressionFilterExecutor::FilterResult(SelectionResult &result, Vector &vector, idx_t scan_count,
                                             idx_t &approved_tuple_count) {
	// the compare gains a full 32-byte register per lane and nothing reads its bitmap through a selection: no margin
	if (result.AcceptsBitmap() && approved_tuple_count > 0 && scan_count <= SelectionResult::MAX_SPAN &&
	    DenseAutoVecPaysOff(approved_tuple_count, scan_count, BitmapLaneWidth(vector), 48)) {
		validity_t bitmap[SelectionResult::WORDS];
		if (TryFilterBitmap(vector, scan_count, bitmap)) {
			approved_tuple_count = result.Apply(bitmap, approved_tuple_count, scan_count);
			return approved_tuple_count;
		}
	}
	return FilterSelection(result.Flattened(approved_tuple_count), vector, scan_count, approved_tuple_count);
}

idx_t ExpressionFilterState::FilterFast(SelectionVector &sel, Vector &vector, idx_t scan_count,
                                        idx_t &approved_tuple_count) {
	const auto before_count = approved_tuple_count;
	selection.Initialize(sel);
	fast_executor->FilterResult(selection, vector, scan_count, approved_tuple_count);
	// an unset selection that lost no rows stays unset, as FilterSelection leaves it
	if (sel.IsSet() || approved_tuple_count != before_count) {
		sel.Initialize(selection.Flattened(approved_tuple_count));
	}
	return approved_tuple_count;
}

//! AND (or OR) the bitmaps of every child over the first span rows
template <bool IS_OR, class CHILD>
static bool TryFilterChildrenBitmap(vector<unique_ptr<CHILD>> &children, Vector &vector, idx_t span,
                                    validity_t *bitmap) {
	validity_t child_bitmap[SelectionResult::WORDS];
	for (idx_t i = 0; i < children.size(); i++) {
		if (!children[i]->TryFilterBitmap(vector, span, i == 0 ? bitmap : child_bitmap)) {
			return false;
		}
		if (i > 0) {
			SelectionResult::Combine<IS_OR>(child_bitmap, span, bitmap);
		}
	}
	return true;
}

bool ExpressionFilterState::TryFilterDictionary(SelectionVector &sel, Vector &vector, idx_t &approved_tuple_count) {
	static constexpr idx_t MAX_DICTIONARY_SIZE_THRESHOLD = 20000;
	if (!can_cache || vector.GetVectorType() != VectorType::DICTIONARY_VECTOR) {
		return false;
	}
	const auto size = DictionaryVector::DictionarySize(vector);
	const auto &id = DictionaryVector::DictionaryId(vector);
	auto &values = DictionaryVector::Child(vector);
	if (!size.IsValid() || id.empty() || size.GetIndex() >= MAX_DICTIONARY_SIZE_THRESHOLD ||
	    values.GetVectorType() != VectorType::FLAT_VECTOR) {
		return false;
	}
	if (approved_tuple_count == 0) {
		return true;
	}
	if (!dictionary_cache || dictionary_id != id) {
		// Avoid evaluating a large dictionary for only a few selected rows.
		if (size.GetIndex() > STANDARD_VECTOR_SIZE && approved_tuple_count <= STANDARD_VECTOR_SIZE / 2) {
			return false;
		}
		auto new_cache = CreateCache(values, size.GetIndex());
		dictionary_id = id;
		dictionary_cache = std::move(new_cache);
	}
	dictionary_cache->Filter(DictionaryVector::SelVector(vector), sel, approved_tuple_count);
	return true;
}

template <class CHILD, class FILTER>
static void FilterConjunction(AdaptiveFilter &adaptive_filter, vector<unique_ptr<CHILD>> &children, idx_t &count,
                              FILTER filter, bool adapt = true) {
	if (count == 0) {
		return;
	}
	auto state = adapt ? adaptive_filter.BeginFilter() : AdaptiveFilterState();
	for (auto child_idx : adaptive_filter.GetPermutation()) {
		filter(*children[child_idx]);
		if (count == 0) {
			break;
		}
	}
	if (adapt) {
		adaptive_filter.EndFilter(state);
	}
}

class ConjunctionAndFilterExecutor final : public ExpressionFilterExecutor {
public:
	ConjunctionAndFilterExecutor(const Expression &expression, vector<unique_ptr<ExpressionFilterExecutor>> children_p)
	    : children(std::move(children_p)), adaptive_filter(expression) {
	}

	bool CanCache() const override {
		for (const auto &child : children) {
			if (!child->CanCache()) {
				return false;
			}
		}
		return true;
	}
	unique_ptr<TableFilterCache> CreateCache(Vector &values, idx_t count) override;

	idx_t FilterSelection(SelectionVector &sel, Vector &vector, idx_t scan_count,
	                      idx_t &approved_tuple_count) override {
		FilterConjunction(adaptive_filter, children, approved_tuple_count, [&](ExpressionFilterExecutor &child) {
			child.FilterSelection(sel, vector, scan_count, approved_tuple_count);
		});
		return approved_tuple_count;
	}
	idx_t FilterResult(SelectionResult &result, Vector &vector, idx_t scan_count,
	                   idx_t &approved_tuple_count) override {
		FilterConjunction(adaptive_filter, children, approved_tuple_count, [&](ExpressionFilterExecutor &child) {
			child.FilterResult(result, vector, scan_count, approved_tuple_count);
		});
		return approved_tuple_count;
	}
	bool TryFilterBitmap(Vector &vector, idx_t span, validity_t *bitmap) override {
		return TryFilterChildrenBitmap<false>(children, vector, span, bitmap);
	}

private:
	vector<unique_ptr<ExpressionFilterExecutor>> children;
	AdaptiveFilter adaptive_filter;
};

class OptionalFilterExecutor final : public ExpressionFilterExecutor {
public:
	bool CanCache() const override {
		return true;
	}
	unique_ptr<TableFilterCache> CreateCache(Vector &values, idx_t count) override {
		return CreateBooleanCache(*this, values, count);
	}
	idx_t FilterSelection(SelectionVector &sel, Vector &vector, idx_t scan_count,
	                      idx_t &approved_tuple_count) override {
		return approved_tuple_count;
	}
};

class ConjunctionOrFilterExecutor final : public ExpressionFilterExecutor {
public:
	explicit ConjunctionOrFilterExecutor(vector<unique_ptr<ExpressionFilterExecutor>> children_p)
	    : children(std::move(children_p)), input_sel(STANDARD_VECTOR_SIZE), child_input(STANDARD_VECTOR_SIZE),
	      result_sel(STANDARD_VECTOR_SIZE), merge_sel(STANDARD_VECTOR_SIZE) {
	}

	//! The children compare at their own widths; the union costs a word per 64 rows
	idx_t BitmapLaneWidth(const Vector &vector) const override {
		return sizeof(int64_t);
	}
	bool TryFilterBitmap(Vector &vector, idx_t span, validity_t *bitmap) override {
		return TryFilterChildrenBitmap<true>(children, vector, span, bitmap);
	}

	idx_t FilterSelection(SelectionVector &sel, Vector &vector, idx_t scan_count,
	                      idx_t &approved_tuple_count) override {
		if (approved_tuple_count == 0) {
			return 0;
		}
		if (approved_tuple_count > input_sel.Capacity()) {
			input_sel.Initialize(approved_tuple_count);
			child_input.Initialize(approved_tuple_count);
			result_sel.Initialize(approved_tuple_count);
			merge_sel.Initialize(approved_tuple_count);
		}
		const auto has_selection = sel.IsSet();
		if (has_selection) {
			for (idx_t i = 0; i < approved_tuple_count; i++) {
				input_sel.set_index(i, sel.get_index(i));
			}
		}
		idx_t result_count = 0;
		for (auto &child : children) {
			SelectionVector child_sel;
			if (has_selection) {
				for (idx_t i = 0; i < approved_tuple_count; i++) {
					child_input.set_index(i, input_sel.get_index(i));
				}
				child_sel.Initialize(child_input);
			}
			auto child_count = approved_tuple_count;
			child->FilterSelection(child_sel, vector, scan_count, child_count);
			if (child_count == approved_tuple_count) {
				if (has_selection) {
					sel.Initialize(input_sel);
				}
				return approved_tuple_count;
			}
			// Scan filters preserve ordered selections; merge without repeating overlapping matches.
			idx_t left = 0;
			idx_t right = 0;
			idx_t merged_count = 0;
			while (left < result_count || right < child_count) {
				auto left_index = left < result_count ? result_sel.get_index(left) : scan_count;
				auto right_index = right < child_count ? child_sel.get_index(right) : scan_count;
				auto index = MinValue(left_index, right_index);
				merge_sel.set_index(merged_count++, index);
				left += left_index == index;
				right += right_index == index;
			}
			std::swap(result_sel, merge_sel);
			result_count = merged_count;
		}
		sel.Initialize(result_sel);
		approved_tuple_count = result_count;
		return result_count;
	}

private:
	vector<unique_ptr<ExpressionFilterExecutor>> children;
	SelectionVector input_sel;
	SelectionVector child_input;
	SelectionVector result_sel;
	SelectionVector merge_sel;
};

class ComparisonFilterExecutor final : public ExpressionFilterExecutor {
public:
	bool CanCache() const override {
		return true;
	}
	unique_ptr<TableFilterCache> CreateCache(Vector &values, idx_t count) override {
		return CreateBooleanCache(*this, values, count);
	}
	ComparisonFilterExecutor(ExpressionType comparison_type_p, Value constant_p)
	    : comparison_type(comparison_type_p), constant(std::move(constant_p)),
	      bitmap_width(BitmapComparisonWidth(constant.type().InternalType())) {
		if (bitmap_width && !constant.IsNull() && TypeIsInteger(constant.type().InternalType())) {
			const auto value = IntegralValue::Get(constant);
			has_stored_constant = value.upper >= 0;
			stored_constant = value.upper > 0 ? NumericLimits<uint64_t>::Maximum() : value.lower;
		}
	}

	idx_t BitmapLaneWidth(const Vector &vector) const override {
		return ForVector::IsFor(vector) ? ForVector::StoredWidth(vector) : bitmap_width;
	}
	bool TryFilterBitmap(Vector &vector, idx_t span, validity_t *bitmap) override {
		if (!bitmap_width || constant.IsNull() || span > SelectionResult::MAX_SPAN) {
			return false;
		}
		uint64_t stored = stored_constant;
		if (has_stored_constant && ForVector::IsFor(vector) && ForVector::TryStoredConstant(vector, stored)) {
			// compare the narrow payload in its stored domain
			ForVector::DispatchStored(ForVector::StoredType(vector), [&](auto s) {
				using S = decltype(s);
				CompareStored<S>(reinterpret_cast<const S *>(FlatVector::GetDataUnsafe(vector)), static_cast<S>(stored),
				                 span, bitmap);
			});
		} else if (vector.GetVectorType() == VectorType::FLAT_VECTOR) {
			CompareFlat(FlatVector::GetData(vector), span, bitmap);
		} else {
			return false;
		}
		auto &validity = FlatVector::Validity(vector);
		if (validity.CanHaveNull()) {
			SelectionResult::Combine<false>(validity.GetData(), span, bitmap);
		}
		return true;
	}

	idx_t FilterSelection(SelectionVector &sel, Vector &vector, idx_t scan_count,
	                      idx_t &approved_tuple_count) override {
		(void)scan_count;
		if (approved_tuple_count == 0) {
			return 0;
		}
		PrepareCapacity(approved_tuple_count);
		const auto before_count = approved_tuple_count;
		auto &current_sel = sel.IsSet() ? sel : *FlatVector::IncrementalSelectionVector();
		uint64_t stored = stored_constant;
		UnifiedVectorFormat vdata;
		if (constant.IsNull()) {
			approved_tuple_count = 0;
		} else if (has_stored_constant && ForVector::IsFor(vector) && ForVector::TryStoredConstant(vector, stored)) {
			// compare the narrow payload in its stored domain
			ForVector::TryToUnifiedFormat(vector, vdata);
			approved_tuple_count = ForVector::DispatchStored(vdata.physical_type, [&](auto s) {
				return SelectStored(vdata, current_sel, approved_tuple_count, static_cast<decltype(s)>(stored));
			});
		} else {
			vector.ToUnifiedFormat(vdata);
			approved_tuple_count = Select(vdata, current_sel, approved_tuple_count);
		}
		if (approved_tuple_count != before_count) {
			sel.Initialize(result_sel);
		}
		return approved_tuple_count;
	}

private:
	//! Lane width of the types the bitmap comparison handles, 0 for the others
	static idx_t BitmapComparisonWidth(PhysicalType type) {
		const bool numeric = type == PhysicalType::FLOAT || type == PhysicalType::DOUBLE ||
		                     (TypeIsInteger(type) && GetTypeIdSize(type) <= sizeof(int64_t));
		return numeric ? GetTypeIdSize(type) : 0;
	}

	//! Call fun with a zero of the C++ type of the constant
	template <class FUNC>
	auto DispatchType(FUNC fun) {
		switch (constant.type().InternalType()) {
		case PhysicalType::BOOL:
			return fun(bool());
		case PhysicalType::INT8:
			return fun(int8_t());
		case PhysicalType::INT16:
			return fun(int16_t());
		case PhysicalType::INT32:
			return fun(int32_t());
		case PhysicalType::INT64:
			return fun(int64_t());
		case PhysicalType::INT128:
			return fun(hugeint_t());
		case PhysicalType::UINT8:
			return fun(uint8_t());
		case PhysicalType::UINT16:
			return fun(uint16_t());
		case PhysicalType::UINT32:
			return fun(uint32_t());
		case PhysicalType::UINT64:
			return fun(uint64_t());
		case PhysicalType::UINT128:
			return fun(uhugeint_t());
		case PhysicalType::FLOAT:
			return fun(float());
		case PhysicalType::DOUBLE:
			return fun(double());
		case PhysicalType::INTERVAL:
			return fun(interval_t());
		case PhysicalType::VARCHAR:
			return fun(string_t());
		default:
			InternalException::Throw("Unsupported physical type for comparison filter executor");
		}
	}

	//! Call fun with the comparison operator
	template <class FUNC>
	auto DispatchComparison(FUNC fun) {
		switch (comparison_type) {
		case ExpressionType::COMPARE_EQUAL:
			return fun(Equals());
		case ExpressionType::COMPARE_NOTEQUAL:
			return fun(NotEquals());
		case ExpressionType::COMPARE_GREATERTHAN:
			return fun(GreaterThan());
		case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
			return fun(GreaterThanEquals());
		case ExpressionType::COMPARE_LESSTHAN:
			return fun(LessThan());
		case ExpressionType::COMPARE_LESSTHANOREQUALTO:
			return fun(LessThanEquals());
		default:
			InternalException::Throw("Unsupported comparison type for comparison filter executor");
		}
	}

	//! Compare a narrow payload against the constant in its stored domain
	template <class S>
	void CompareStored(const S *data, S predicate, idx_t span, validity_t *bitmap) {
		DispatchComparison([&](auto op) { CompareToBitmap<S, decltype(op)>(data, predicate, span, bitmap); });
	}
	template <class S>
	idx_t SelectStored(const UnifiedVectorFormat &vdata, const SelectionVector &sel, idx_t approved_tuple_count,
	                   S predicate) {
		return DispatchComparison(
		    [&](auto op) { return SelectOperation<S, decltype(op)>(vdata, sel, approved_tuple_count, predicate); });
	}

	void CompareFlat(const_data_ptr_t data, idx_t span, validity_t *bitmap) {
		DispatchType([&](auto t) {
			using T = decltype(t);
			if constexpr (std::is_arithmetic<T>::value && !std::is_same<T, bool>::value) {
				DispatchComparison([&](auto op) {
					CompareToBitmap<T, decltype(op)>(reinterpret_cast<const T *>(data), constant.GetValueUnsafe<T>(),
					                                 span, bitmap);
				});
			}
		});
	}

	//! Inlined string equality stages booleans in batches; the fixed-width types compare into a bitmap instead
	template <class OP>
	static constexpr bool UseSelectionBatch() {
		return std::is_same_v<OP, InlinedStringEquals> || std::is_same_v<OP, InlinedStringNotEquals>;
	}

	template <class T, class OP, bool CAN_HAVE_NULL>
	idx_t TemplatedSelect(const UnifiedVectorFormat &vdata, T predicate, const SelectionVector &sel,
	                      idx_t approved_tuple_count) {
		auto data = UnifiedVectorFormat::GetData<T>(vdata);
		auto &mask = vdata.validity;
		idx_t result_count = 0;
		idx_t i = 0;
		if constexpr (UseSelectionBatch<OP>() && !CAN_HAVE_NULL) {
			if (!sel.IsSet() && !vdata.sel->IsSet()) {
				array_ptr<sel_t> output(result_sel.data(), result_sel.Capacity());
				for (; i + 64 <= approved_tuple_count; i += 64) {
					bool matches[64];
					for (idx_t j = 0; j < 64; j++) {
						matches[j] = OP::Operation(data[i + j], predicate);
					}
					auto destination = output.SubArray(result_count, 64);
					result_count += SelectionVector::SelectFromBoolean(matches, nullptr, 64, destination, {}, i);
				}
			}
		}
		for (; i < approved_tuple_count; i++) {
			auto idx = sel.get_index(i);
			auto vector_idx = vdata.sel->get_index(idx);
			bool comparison_result =
			    (!CAN_HAVE_NULL || mask.RowIsValid(vector_idx)) && OP::Operation(data[vector_idx], predicate);
			result_sel.set_index(result_count, idx);
			result_count += comparison_result;
		}
		return result_count;
	}

	template <class T, class OP>
	idx_t SelectOperation(const UnifiedVectorFormat &vdata, const SelectionVector &sel, idx_t approved_tuple_count,
	                      T predicate) {
		if (vdata.validity.CannotHaveNull()) {
			return TemplatedSelect<T, OP, false>(vdata, predicate, sel, approved_tuple_count);
		}
		return TemplatedSelect<T, OP, true>(vdata, predicate, sel, approved_tuple_count);
	}

	template <class T, class OP>
	idx_t SelectOperation(const UnifiedVectorFormat &vdata, const SelectionVector &sel, idx_t approved_tuple_count) {
		return SelectOperation<T, OP>(vdata, sel, approved_tuple_count, constant.GetValueUnsafe<T>());
	}

	template <class T, class OP>
	idx_t SelectEquality(const UnifiedVectorFormat &vdata, const SelectionVector &sel, idx_t approved_tuple_count) {
		if constexpr (std::is_same_v<T, string_t>) {
			if (constant.GetValueUnsafe<string_t>().IsInlined()) {
				using INLINED_OP = typename InlinedStringEqualityOperator<OP>::OPERATOR;
				return SelectOperation<string_t, INLINED_OP>(vdata, sel, approved_tuple_count);
			}
		}
		return SelectOperation<T, OP>(vdata, sel, approved_tuple_count);
	}

	template <class T, class OP>
	idx_t SelectOrdering(const UnifiedVectorFormat &vdata, const SelectionVector &sel, idx_t approved_tuple_count) {
		if constexpr (std::is_same_v<T, string_t>) {
			auto mode =
			    StringComparison::SelectMode(vdata, constant.GetValueUnsafe<string_t>(), sel, approved_tuple_count);
			return StringComparison::Dispatch<OP>(
			    mode, [&](auto op) { return SelectOperation<T, decltype(op)>(vdata, sel, approved_tuple_count); });
		}
		return SelectOperation<T, OP>(vdata, sel, approved_tuple_count);
	}

	template <class T>
	idx_t SelectTyped(const UnifiedVectorFormat &vdata, const SelectionVector &sel, idx_t approved_tuple_count) {
		return DispatchComparison([&](auto op) {
			using OP = decltype(op);
			if constexpr (std::is_same<OP, Equals>::value || std::is_same<OP, NotEquals>::value) {
				return SelectEquality<T, OP>(vdata, sel, approved_tuple_count);
			} else {
				return SelectOrdering<T, OP>(vdata, sel, approved_tuple_count);
			}
		});
	}

	idx_t Select(const UnifiedVectorFormat &vdata, const SelectionVector &sel, idx_t approved_tuple_count) {
		return DispatchType([&](auto t) { return SelectTyped<decltype(t)>(vdata, sel, approved_tuple_count); });
	}

	void PrepareCapacity(idx_t count) {
		if (current_capacity >= count) {
			return;
		}
		result_sel.Initialize(count);
		current_capacity = count;
	}

	ExpressionType comparison_type;
	Value constant;
	SelectionVector result_sel;
	idx_t current_capacity = 0;
	idx_t bitmap_width;
	//! The constant as an unsigned stored value, absent for non-integers and for negatives (below every stored value)
	uint64_t stored_constant = 0;
	bool has_stored_constant = false;
};

class InFilterExecutor final : public ExpressionFilterExecutor {
public:
	explicit InFilterExecutor(vector<Value> constants) : executor(CreateComparisons(std::move(constants))) {
	}

	bool CanCache() const override {
		return true;
	}
	unique_ptr<TableFilterCache> CreateCache(Vector &values, idx_t count) override {
		return CreateBooleanCache(*this, values, count);
	}
	idx_t FilterSelection(SelectionVector &sel, Vector &vector, idx_t scan_count,
	                      idx_t &approved_tuple_count) override {
		return executor.FilterSelection(sel, vector, scan_count, approved_tuple_count);
	}
	idx_t BitmapLaneWidth(const Vector &vector) const override {
		return executor.BitmapLaneWidth(vector);
	}
	bool TryFilterBitmap(Vector &vector, idx_t span, validity_t *bitmap) override {
		return executor.TryFilterBitmap(vector, span, bitmap);
	}

private:
	static vector<unique_ptr<ExpressionFilterExecutor>> CreateComparisons(vector<Value> constants) {
		vector<unique_ptr<ExpressionFilterExecutor>> children;
		for (auto &constant : constants) {
			children.push_back(make_uniq<ComparisonFilterExecutor>(ExpressionType::COMPARE_EQUAL, std::move(constant)));
		}
		return children;
	}

	ConjunctionOrFilterExecutor executor;
};

static bool KeepOptionalSelection(const SelectivityOptionalFilterState::SelectivityStats &stats, idx_t accepted,
                                  idx_t processed) {
	return static_cast<double>(accepted) < static_cast<double>(processed) * stats.selectivity_threshold;
}

class SelectivityOptionalFilterExecutor final : public ExpressionFilterExecutor {
public:
	SelectivityOptionalFilterExecutor(unique_ptr<ExpressionFilterExecutor> child_p, idx_t n_vectors_to_check,
	                                  float selectivity_threshold)
	    : child(std::move(child_p)), stats(n_vectors_to_check, selectivity_threshold) {
	}

	bool CanCache() const override {
		return child && child->CanCache();
	}
	unique_ptr<TableFilterCache> CreateCache(Vector &values, idx_t count) override;

	idx_t FilterSelection(SelectionVector &sel, Vector &vector, idx_t scan_count,
	                      idx_t &approved_tuple_count) override {
		return Filter(
		    sel.IsSet(), approved_tuple_count,
		    [&]() { child->FilterSelection(sel, vector, scan_count, approved_tuple_count); },
		    [&]() { sel = SelectionVector(); });
	}
	idx_t FilterResult(SelectionResult &result, Vector &vector, idx_t scan_count,
	                   idx_t &approved_tuple_count) override {
		return Filter(
		    result.IsSet(), approved_tuple_count,
		    [&]() { child->FilterResult(result, vector, scan_count, approved_tuple_count); },
		    [&]() { result.Reset(); });
	}

private:
	//! Run the child, dropping its selection when it does not filter enough to be worth keeping
	template <class FILTER, class RESET>
	idx_t Filter(bool had_selection, idx_t &approved_tuple_count, FILTER filter, RESET reset) {
		if (approved_tuple_count == 0) {
			return 0;
		}
		if (!child) {
			return approved_tuple_count;
		}
		if (!stats.IsActive()) {
			stats.Update(0, 0);
			return approved_tuple_count;
		}
		const auto before_count = approved_tuple_count;
		filter();
		stats.Update(approved_tuple_count, before_count);
		if (!had_selection && !KeepOptionalSelection(stats, approved_tuple_count, before_count)) {
			reset();
			approved_tuple_count = before_count;
		}
		return approved_tuple_count;
	}

	unique_ptr<ExpressionFilterExecutor> child;
	SelectivityOptionalFilterState::SelectivityStats stats;
};

class ConjunctionFilterCache final : public TableFilterCache {
public:
	ConjunctionFilterCache(vector<unique_ptr<TableFilterCache>> children_p, AdaptiveFilter &adaptive_filter_p)
	    : children(std::move(children_p)), adaptive_filter(adaptive_filter_p) {
	}

protected:
	bool CanAcceptAllInternal() const override {
		for (const auto &child : children) {
			if (!child->CanAcceptAll()) {
				return false;
			}
		}
		return true;
	}

	void FilterConstantInternal(idx_t value_index, idx_t &count) override {
		// A cached constant only requires a mask lookup per child.
		FilterConjunction(
		    adaptive_filter.get(), children, count,
		    [&](TableFilterCache &child) { child.FilterConstant(value_index, count); }, false);
	}

	void FilterInternal(const SelectionVector &values, SelectionVector &sel, idx_t &count) override {
		FilterConjunction(
		    adaptive_filter.get(), children, count, [&](TableFilterCache &child) { child.Filter(values, sel, count); },
		    !CanAcceptAllInternal());
	}

	void FilterRunsInternal(const SelectionVector &values, array_ptr<const idx_t> row_counts, SelectionVector &sel,
	                        idx_t &count) override {
		FilterConjunction(
		    adaptive_filter.get(), children, count,
		    [&](TableFilterCache &child) { child.FilterRuns(values, row_counts, sel, count); },
		    !CanAcceptAllInternal());
	}

private:
	vector<unique_ptr<TableFilterCache>> children;
	reference<AdaptiveFilter> adaptive_filter;
};

static idx_t CountRunRows(array_ptr<const idx_t> row_counts, const SelectionVector &sel, idx_t count) {
	idx_t rows = 0;
	for (idx_t i = 0; i < count; i++) {
		rows += row_counts[sel.get_index(i)];
	}
	return rows;
}

class OptionalFilterCache final : public TableFilterCache {
public:
	OptionalFilterCache(unique_ptr<TableFilterCache> child_p, SelectivityOptionalFilterState::SelectivityStats &stats_p)
	    : child(std::move(child_p)), stats(stats_p) {
	}

protected:
	bool CanAcceptAllInternal() const override {
		return !stats.get().IsActive() || child->CanAcceptAll();
	}

	void FilterConstantInternal(idx_t value_index, idx_t &count) override {
		if (count == 0) {
			return;
		}
		if (!stats.get().IsActive()) {
			stats.get().Update(0, 0);
			return;
		}
		const auto before_count = count;
		child->FilterConstant(value_index, count);
		stats.get().Update(count, before_count);
		if (!KeepOptionalSelection(stats.get(), count, before_count)) {
			count = before_count;
		}
	}

	void FilterInternal(const SelectionVector &values, SelectionVector &sel, idx_t &count) override {
		if (count == 0) {
			return;
		}
		if (!stats.get().IsActive()) {
			stats.get().Update(0, 0);
			return;
		}
		const auto before_count = count;
		const auto had_selection = sel.IsSet();
		child->Filter(values, sel, count);
		stats.get().Update(count, before_count);
		if (!had_selection && !KeepOptionalSelection(stats.get(), count, before_count)) {
			sel = SelectionVector();
			count = before_count;
		}
	}

	void FilterRunsInternal(const SelectionVector &values, array_ptr<const idx_t> row_counts, SelectionVector &sel,
	                        idx_t &count) override {
		if (!stats.get().IsActive()) {
			for (idx_t i = 0; i < count; i++) {
				if (row_counts[sel.get_index(i)] != 0) {
					stats.get().Update(0, 0);
					break;
				}
			}
			return;
		}
		const auto before_rows = CountRunRows(row_counts, sel, count);
		if (before_rows == 0) {
			return;
		}
		const auto before_count = count;
		const auto had_selection = sel.IsSet();
		child->FilterRuns(values, row_counts, sel, count);
		const auto accepted_rows = count == before_count ? before_rows : CountRunRows(row_counts, sel, count);
		stats.get().Update(accepted_rows, before_rows);
		if (!had_selection && !KeepOptionalSelection(stats.get(), accepted_rows, before_rows)) {
			sel = SelectionVector();
			count = before_count;
		}
	}

private:
	unique_ptr<TableFilterCache> child;
	reference<SelectivityOptionalFilterState::SelectivityStats> stats;
};

unique_ptr<TableFilterCache> ConjunctionAndFilterExecutor::CreateCache(Vector &values, idx_t count) {
	vector<unique_ptr<TableFilterCache>> caches;
	for (auto &child : children) {
		caches.push_back(child->CreateCache(values, count));
	}
	return make_uniq<ConjunctionFilterCache>(std::move(caches), adaptive_filter);
}

unique_ptr<TableFilterCache> SelectivityOptionalFilterExecutor::CreateCache(Vector &values, idx_t count) {
	return make_uniq<OptionalFilterCache>(child->CreateCache(values, count), stats);
}

class BloomFilterExecutor final : public ExpressionFilterExecutor {
public:
	BloomFilterExecutor(const BloomFilterFunctionData &data, bool inside_selectivity_optional)
	    : filter(data.filter), locality(data.locality), filters_null_values(data.filters_null_values),
	      hashes(LogicalType::HASH) {
		if (!inside_selectivity_optional && data.n_vectors_to_check != 0) {
			stats = make_uniq<SelectivityOptionalFilterState::SelectivityStats>(data.n_vectors_to_check,
			                                                                    data.selectivity_threshold);
		}
	}

	bool CanCache() const override {
		return !stats && filter && filter->IsSealed() && filter->IsPublished();
	}
	unique_ptr<TableFilterCache> CreateCache(Vector &values, idx_t count) override {
		D_ASSERT(CanCache());
		return CreateBooleanCache(*this, values, count);
	}

	idx_t FilterSelection(SelectionVector &sel, Vector &vector, idx_t scan_count,
	                      idx_t &approved_tuple_count) override {
		if (approved_tuple_count == 0) {
			return 0;
		}
		if (!filter || !filter->IsInitialized()) {
			return approved_tuple_count;
		}
		if (stats && !stats->IsActive()) {
			stats->Update(0, 0);
			return approved_tuple_count;
		}

		const auto hash_capacity = sel.IsSet() ? scan_count : approved_tuple_count;
		PrepareCapacity(hash_capacity);
		if (sel.IsSet() && sel.data() == bloom_sel.data()) {
			bloom_sel.Initialize(current_capacity);
		}
		if (sel.IsSet()) {
			VectorOperations::Hash(vector, hashes, sel, approved_tuple_count);
			if (hashes.GetVectorType() == VectorType::FLAT_VECTOR) {
				FlatVector::SetSize(hashes, count_t(hash_capacity));
			}
		} else {
			VectorOperations::Hash(vector, hashes, approved_tuple_count);
		}

		optional_ptr<const SelectionVector> active_sel = sel.IsSet() ? &sel : nullptr;
		const auto bloom_count = ProbeBloomFilter(active_sel, approved_tuple_count);
		if (filters_null_values || bloom_count == approved_tuple_count) {
			if (stats) {
				stats->Update(bloom_count, approved_tuple_count);
			}
			TranslateSelection(sel, bloom_count, approved_tuple_count);
			approved_tuple_count = bloom_count;
			return approved_tuple_count;
		}

		auto result_count = AddNullsToBloomSelection(sel, vector, bloom_count, approved_tuple_count);
		if (stats) {
			stats->Update(result_count, approved_tuple_count);
		}
		approved_tuple_count = result_count;
		return approved_tuple_count;
	}

private:
	idx_t ProbeBloomFilter(optional_ptr<const SelectionVector> sel, idx_t approved_tuple_count) {
		const auto view = GetBloomFilterReadView(*filter, locality);
		if (hashes.GetVectorType() == VectorType::CONSTANT_VECTOR) {
			const auto hash = *ConstantVector::GetData<hash_t>(hashes);
			return view.LookupOne(hash) ? approved_tuple_count : 0;
		}
		if (hashes.GetVectorType() != VectorType::FLAT_VECTOR) {
			hashes.Flatten();
		}
		D_ASSERT(hashes.GetVectorType() == VectorType::FLAT_VECTOR);
		if (sel) {
			return view.LookupHashes(hashes, *sel, bloom_sel, approved_tuple_count);
		}
		return view.LookupHashes(hashes, bloom_sel, approved_tuple_count);
	}

	idx_t AddNullsToBloomSelection(SelectionVector &sel, Vector &vector, idx_t bloom_count,
	                               idx_t approved_tuple_count) {
		UnifiedVectorFormat input_data;
		vector.ToUnifiedFormat(input_data);
		if (input_data.validity.CannotHaveNull()) {
			TranslateSelection(sel, bloom_count, approved_tuple_count);
			return bloom_count;
		}

		PrepareResultCapacity(approved_tuple_count);
		idx_t result_count = 0;
		idx_t bloom_idx = 0;
		for (idx_t i = 0; i < approved_tuple_count; i++) {
			const auto matched = bloom_idx < bloom_count && bloom_sel.get_index_unsafe(bloom_idx) == i;
			if (matched) {
				bloom_idx++;
			}
			const auto idx = sel.IsSet() ? sel.get_index(i) : i;
			const auto input_idx = input_data.sel->get_index(idx);
			bool passed;
			if (!input_data.validity.RowIsValid(input_idx)) {
				passed = !filters_null_values;
			} else {
				passed = matched;
			}
			if (passed) {
				result_sel.set_index(result_count++, idx);
			}
		}
		sel.Initialize(result_sel);
		return result_count;
	}

	void PrepareCapacity(idx_t count) {
		if (current_capacity >= count) {
			return;
		}
		hashes.Initialize(VectorDataInitialization::UNINITIALIZED, count);
		bloom_sel.Initialize(count);
		current_capacity = count;
	}

	void PrepareResultCapacity(idx_t count) {
		if (result_capacity >= count) {
			return;
		}
		result_sel.Initialize(count);
		result_capacity = count;
	}

	void TranslateSelection(SelectionVector &sel, idx_t result_count, idx_t approved_tuple_count) {
		if (result_count == approved_tuple_count) {
			return;
		}
		if (sel.IsSet()) {
			for (idx_t i = 0; i < result_count; i++) {
				const auto flat_sel_idx = bloom_sel.get_index(i);
				const auto original_sel_idx = sel.get_index(flat_sel_idx);
				sel.set_index(i, original_sel_idx);
			}
		} else {
			sel.Initialize(bloom_sel);
		}
	}

	shared_ptr<const BloomFilter> filter;
	BloomFilterReadLocality locality;
	bool filters_null_values;
	Vector hashes;
	SelectionVector bloom_sel;
	SelectionVector result_sel;
	idx_t current_capacity = 0;
	idx_t result_capacity = 0;
	unique_ptr<SelectivityOptionalFilterState::SelectivityStats> stats;
};

class PrefixRangeFilterExecutor final : public ExpressionFilterExecutor {
public:
	PrefixRangeFilterExecutor(const PrefixRangeFunctionData &data, bool inside_selectivity_optional)
	    : filter(data.filter), mode(data.mode) {
		if (!inside_selectivity_optional && data.n_vectors_to_check != 0) {
			stats = make_uniq<SelectivityOptionalFilterState::SelectivityStats>(data.n_vectors_to_check,
			                                                                    data.selectivity_threshold);
		}
	}

	bool CanCache() const override {
		return !stats && filter && filter->IsInitialized() && filter->IsPublished();
	}
	unique_ptr<TableFilterCache> CreateCache(Vector &values, idx_t count) override {
		D_ASSERT(CanCache());
		return CreateBooleanCache(*this, values, count);
	}

	idx_t FilterSelection(SelectionVector &sel, Vector &vector, idx_t scan_count,
	                      idx_t &approved_tuple_count) override {
		if (approved_tuple_count == 0) {
			return 0;
		}
		if (!filter || !filter->IsInitialized()) {
			return approved_tuple_count;
		}
		if (stats && !stats->IsActive()) {
			stats->Update(0, 0);
			return approved_tuple_count;
		}

		auto &local_sel = matches.Prepare(approved_tuple_count);
		const auto has_selection = sel.IsSet();
		const auto result_count = has_selection ? filter->LookupKeys(vector, sel, local_sel, approved_tuple_count)
		                                        : filter->LookupKeys(vector, local_sel, approved_tuple_count);
		idx_t final_count;
		if (mode == PrefixRangeFilterMode::EXACT_MISSES) {
			final_count = approved_tuple_count - result_count;
			if (final_count > 0 && final_count < approved_tuple_count) {
				auto &result_sel = results.Prepare(final_count);
				TranslateSelection(approved_tuple_count, has_selection ? &sel : nullptr, local_sel, result_count,
				                   nullptr, &result_sel);
				sel.Initialize(result_sel);
			}
		} else if (mode == PrefixRangeFilterMode::MATCHES_OR_NULL && result_count != approved_tuple_count) {
			final_count = AddNullsToSelection(sel, vector, local_sel, result_count, approved_tuple_count);
		} else {
			final_count = result_count;
			if (result_count != approved_tuple_count && has_selection) {
				MapMatches(sel, local_sel, result_count);
			} else if (result_count != approved_tuple_count) {
				sel.Initialize(local_sel);
			}
		}
		if (stats) {
			stats->Update(final_count, approved_tuple_count);
		}
		approved_tuple_count = final_count;
		return approved_tuple_count;
	}

private:
	struct SelectionBuffer {
		SelectionVector &Prepare(idx_t count) {
			count = MaxValue<idx_t>(count, STANDARD_VECTOR_SIZE);
			// A returned dictionary may still reference the last selection.
			if (output.Capacity() < count) {
				output.Initialize(count);
			} else if (output.sel_data().use_count(std::memory_order_acquire) > 1) {
				if (spare.Capacity() < count || spare.sel_data().use_count(std::memory_order_acquire) > 1) {
					spare.Initialize(count);
				}
				std::swap(output, spare);
			}
			return output;
		}

	private:
		SelectionVector output;
		SelectionVector spare;
	};

	idx_t AddNullsToSelection(SelectionVector &sel, Vector &vector, const SelectionVector &local_sel,
	                          idx_t filter_count, idx_t approved_tuple_count) {
		UnifiedVectorFormat input_data;
		vector.ToUnifiedFormat(input_data);
		if (input_data.validity.CannotHaveNull()) {
			if (sel.IsSet()) {
				MapMatches(sel, local_sel, filter_count);
			} else if (filter_count != approved_tuple_count) {
				sel.Initialize(local_sel);
			}
			return filter_count;
		}

		auto &result_sel = results.Prepare(approved_tuple_count);
		idx_t result_count = 0;
		idx_t filter_idx = 0;
		for (idx_t i = 0; i < approved_tuple_count; i++) {
			const auto matched = filter_idx < filter_count && local_sel.get_index_unsafe(filter_idx) == i;
			filter_idx += matched;
			const auto idx = sel.IsSet() ? sel.get_index(i) : i;
			const auto input_idx = input_data.sel->get_index(idx);
			if (matched || !input_data.validity.RowIsValid(input_idx)) {
				result_sel.set_index(result_count++, idx);
			}
		}
		sel.Initialize(result_sel);
		return result_count;
	}

	void MapMatches(SelectionVector &sel, const SelectionVector &local_sel, idx_t result_count) {
		auto &result_sel = results.Prepare(result_count);
		for (idx_t i = 0; i < result_count; i++) {
			result_sel.set_index(i, sel.get_index(local_sel.get_index(i)));
		}
		sel.Initialize(result_sel);
	}

	optional_ptr<const PrefixRangeFilter> filter;
	PrefixRangeFilterMode mode;
	SelectionBuffer matches;
	SelectionBuffer results;
	unique_ptr<SelectivityOptionalFilterState::SelectivityStats> stats;
};

static bool IsColumnReferenceFunction(const BoundFunctionExpression &func) {
	auto &children = func.GetChildren();
	if (children.size() != 1 || children[0]->GetExpressionClass() != ExpressionClass::BOUND_REF) {
		return false;
	}
	auto &ref = children[0]->Cast<BoundReferenceExpression>();
	return ref.Index() == 0;
}

static bool IsColumnReferenceExpression(const Expression &expr) {
	if (expr.GetExpressionClass() != ExpressionClass::BOUND_REF) {
		return false;
	}
	auto &ref = expr.Cast<BoundReferenceExpression>();
	return ref.Index() == 0;
}

static bool IsSupportedComparisonType(PhysicalType type) {
	switch (type) {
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
	case PhysicalType::VARCHAR:
		return true;
	default:
		return false;
	}
}

static unique_ptr<ExpressionFilterExecutor> TryCreateComparisonExecutor(const BoundFunctionExpression &func) {
	auto comparison_type = func.GetExpressionType();
	switch (comparison_type) {
	case ExpressionType::COMPARE_EQUAL:
	case ExpressionType::COMPARE_NOTEQUAL:
	case ExpressionType::COMPARE_GREATERTHAN:
	case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
	case ExpressionType::COMPARE_LESSTHAN:
	case ExpressionType::COMPARE_LESSTHANOREQUALTO:
		break;
	default:
		return nullptr;
	}

	auto &left = BoundComparisonExpression::Left(func);
	auto &right = BoundComparisonExpression::Right(func);
	optional_ptr<const BoundConstantExpression> constant;
	optional_ptr<const Expression> column;
	if (IsColumnReferenceExpression(left) && right.GetExpressionClass() == ExpressionClass::BOUND_CONSTANT) {
		column = &left;
		constant = &right.Cast<BoundConstantExpression>();
	} else if (IsColumnReferenceExpression(right) && left.GetExpressionClass() == ExpressionClass::BOUND_CONSTANT) {
		column = &right;
		comparison_type = FlipComparisonExpression(comparison_type);
		constant = &left.Cast<BoundConstantExpression>();
	}
	if (!constant) {
		return nullptr;
	}
	const auto column_type = column->GetReturnType().InternalType();
	const auto constant_type = constant->GetValue().type().InternalType();
	if (column_type != constant_type || !IsSupportedComparisonType(column_type)) {
		return nullptr;
	}
	return make_uniq<ComparisonFilterExecutor>(comparison_type, constant->GetValue());
}

static unique_ptr<ExpressionFilterExecutor> TryCreateInExecutor(const BoundOperatorExpression &expr) {
	if (!ExpressionFilter::IsNativeInFilter(expr)) {
		return nullptr;
	}
	vector<Value> constants;
	for (idx_t i = 1; i < expr.GetChildren().size(); i++) {
		constants.push_back(expr.GetChildren()[i]->Cast<BoundConstantExpression>().GetValue());
	}
	return make_uniq<InFilterExecutor>(std::move(constants));
}

static unique_ptr<ExpressionFilterExecutor> TryCreateFunctionExecutor(const BoundFunctionExpression &func,
                                                                      bool inside_selectivity_optional,
                                                                      optional_ptr<idx_t> cost) {
	if (func.GetChildren().size() == 2 && BoundComparisonExpression::IsComparison(func.GetExpressionType())) {
		return TryCreateComparisonExecutor(func);
	}
	if (!IsColumnReferenceFunction(func)) {
		return nullptr;
	}

	const auto &func_name = func.Function().GetName();
	if (func_name == OptionalFilterScalarFun::NAME) {
		return make_uniq<OptionalFilterExecutor>();
	}
	if (func_name == SelectivityOptionalFilterScalarFun::NAME) {
		auto optional_child = ExpressionFilter::GetOptionalFilterChild(func);
		if (!optional_child) {
			return make_uniq<OptionalFilterExecutor>();
		}
		auto child = TryCreateFastExecutor(*optional_child, true, cost);
		if (!child) {
			return nullptr;
		}
		auto &data = func.BindInfo()->Cast<SelectivityOptionalFilterFunctionData>();
		return make_uniq<SelectivityOptionalFilterExecutor>(std::move(child), data.n_vectors_to_check,
		                                                    data.selectivity_threshold);
	}
	if (func_name == BloomFilterScalarFun::NAME) {
		if (!func.BindInfo()) {
			return nullptr;
		}
		return make_uniq<BloomFilterExecutor>(func.BindInfo()->Cast<BloomFilterFunctionData>(),
		                                      inside_selectivity_optional);
	}
	if (func_name == PrefixRangeScalarFun::NAME) {
		if (!func.BindInfo()) {
			return nullptr;
		}
		return make_uniq<PrefixRangeFilterExecutor>(func.BindInfo()->Cast<PrefixRangeFunctionData>(),
		                                            inside_selectivity_optional);
	}
	return nullptr;
}

static unique_ptr<ExpressionFilterExecutor>
TryCreateFastExecutor(const Expression &expression, bool inside_selectivity_optional, optional_ptr<idx_t> cost) {
	if (cost) {
		*cost = ExpressionHeuristics::Cost(expression);
	}
	switch (expression.GetExpressionClass()) {
	case ExpressionClass::BOUND_FUNCTION:
		return TryCreateFunctionExecutor(expression.Cast<BoundFunctionExpression>(), inside_selectivity_optional, cost);
	case ExpressionClass::BOUND_OPERATOR:
		return TryCreateInExecutor(expression.Cast<BoundOperatorExpression>());
	case ExpressionClass::BOUND_CONJUNCTION: {
		if (expression.GetExpressionType() != ExpressionType::CONJUNCTION_AND &&
		    expression.GetExpressionType() != ExpressionType::CONJUNCTION_OR) {
			return nullptr;
		}
		auto &conjunction = expression.Cast<BoundConjunctionExpression>();
		struct FilterCost {
			unique_ptr<ExpressionFilterExecutor> executor;
			idx_t cost;
		};
		vector<FilterCost> filters;
		const auto is_and = expression.GetExpressionType() == ExpressionType::CONJUNCTION_AND;
		idx_t row_filter_count = 0;
		idx_t row_filter_index = 0;
		for (auto &child_expr : conjunction.GetChildren()) {
			idx_t child_cost = 0;
			auto child_executor =
			    TryCreateFastExecutor(*child_expr, inside_selectivity_optional, is_and ? &child_cost : nullptr);
			if (!child_executor) {
				return nullptr;
			}
			if (is_and && !ExpressionFilter::IsPruningOnlyExpression(*child_expr)) {
				row_filter_count++;
				row_filter_index = filters.size();
			}
			filters.push_back({std::move(child_executor), child_cost});
		}
		if (is_and) {
			// Keep pruning hints in the expression, but avoid an AND executor for zero or one row filter.
			if (row_filter_count == 0) {
				if (cost) {
					*cost = 0;
				}
				return make_uniq<OptionalFilterExecutor>();
			}
			if (row_filter_count == 1) {
				if (cost) {
					*cost = filters[row_filter_index].cost;
				}
				return std::move(filters[row_filter_index].executor);
			}
			std::stable_sort(filters.begin(), filters.end(),
			                 [](const FilterCost &left, const FilterCost &right) { return left.cost < right.cost; });
		}
		vector<unique_ptr<ExpressionFilterExecutor>> children;
		for (auto &filter : filters) {
			children.push_back(std::move(filter.executor));
		}
		if (is_and) {
			return make_uniq<ConjunctionAndFilterExecutor>(expression, std::move(children));
		}
		return make_uniq<ConjunctionOrFilterExecutor>(std::move(children));
	}
	default:
		return nullptr;
	}
}

unique_ptr<ExpressionFilterExecutor> ExpressionFilterExecutor::TryCreate(const Expression &expression) {
	return TryCreateFastExecutor(expression, false);
}

unique_ptr<TableFilterState> TableFilterState::Initialize(ClientContext &context, const TableFilter &filter) {
	auto &expr_filter = ExpressionFilter::GetExpressionFilter(filter, "TableFilterState::Initialize");
	return make_uniq<ExpressionFilterState>(context.GetContext(), *expr_filter.expr);
}

} // namespace duckdb
