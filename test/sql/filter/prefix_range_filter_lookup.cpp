#include "duckdb/function/scalar_function_input.hpp"
#include "catch.hpp"
#include "test_helpers.hpp"

#include "duckdb/common/array.hpp"
#include "duckdb/common/limits.hpp"
#include "duckdb/common/shared_ptr.hpp"
#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/common/vector/vector_writer.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"
#include "duckdb/planner/filter/table_filter_functions.hpp"
#include "duckdb/storage/statistics/base_statistics.hpp"
#include "duckdb/storage/statistics/numeric_stats.hpp"

using namespace duckdb;

TEST_CASE("Perfect hash scan filters retain the numeric membership words", "[filter][prefix_range]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto words = make_shared_ptr<HugeAllocation>(BufferAllocator::Get(*con.context).AllocateHuge(2 * sizeof(uint64_t)));
	auto data = reinterpret_cast<uint64_t *>(words->get());
	data[0] = ~uint64_t(0);
	// 65 numeric keys followed by the separate NULL slot.
	data[1] = 3;
	weak_ptr<HugeAllocation> owner = words;
	auto filter = PrefixRangeFilter::FromMembershipBitmap(Value::INTEGER(-64), 65, std::move(words));
	REQUIRE_FALSE(owner.expired());
	REQUIRE(filter->LookupRange(Value::INTEGER(-64), Value::INTEGER(0)) == FilterPropagateResult::FILTER_ALWAYS_TRUE);
	REQUIRE(filter->LookupRange(Value::INTEGER(1), Value::INTEGER(1)) == FilterPropagateResult::FILTER_ALWAYS_FALSE);
	filter.reset();
	REQUIRE(owner.expired());
}

TEST_CASE("Sparse prefix ranges respect inclusive bounds across build lanes", "[filter][prefix_range]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto &context = *con.context;
	auto filter = PrefixRangeFilter::CreatePrefixRangeFilter(LogicalType::INTEGER);
	constexpr int32_t BLOCK = 4096;
	constexpr int32_t LEFT = 64 * BLOCK - 1;
	constexpr int32_t RIGHT = 128 * BLOCK + 65;
	constexpr int32_t MAX_KEY = 256 * BLOCK + 2;
	const auto bitmap_bytes = PrefixRangeFilter::ExactBitmapSize(MAX_KEY);
	const vector<Value> keys {Value::INTEGER(0), Value::INTEGER(LEFT), Value(LogicalType::INTEGER),
	                          Value::INTEGER(RIGHT), Value::INTEGER(MAX_KEY)};
	auto lookup = [&](int32_t lower, int32_t upper, idx_t max_words = NumericLimits<idx_t>::Maximum()) {
		return filter->LookupRange(Value::INTEGER(lower), Value::INTEGER(upper), max_words);
	};
	auto build = [&](idx_t budget) {
		filter->Initialize(context, keys.size(), keys.front(), keys.back(), budget);
		for (const auto &key : keys) {
			Vector value(key, count_t(1));
			auto lane = filter->InitializeBuildState(context);
			filter->InsertKeysParallel(value, *lane);
			filter->MergeBuildState(std::move(lane));
		}
	};

	for (bool summary : {true, false}) {
		CAPTURE(summary);
		build(summary ? 2 * MAX_KEY : MAX_KEY + 1);
		REQUIRE((filter->GetBuildStateSize() > bitmap_bytes) == summary);
		REQUIRE(lookup(RIGHT, RIGHT) == FilterPropagateResult::NO_PRUNING_POSSIBLE);
		REQUIRE(lookup(RIGHT - 1, RIGHT - 1) == FilterPropagateResult::FILTER_ALWAYS_FALSE);
		REQUIRE(lookup(1, LEFT - 1) == FilterPropagateResult::FILTER_ALWAYS_FALSE);
		REQUIRE(lookup(1, LEFT) == FilterPropagateResult::NO_PRUNING_POSSIBLE);
		REQUIRE(lookup(LEFT + 1, RIGHT - 1) == FilterPropagateResult::FILTER_ALWAYS_FALSE);
		// The gap spans 4098 words. Only the summary can rule it out within the fetch budget.
		const auto expected =
		    summary ? FilterPropagateResult::FILTER_ALWAYS_FALSE : FilterPropagateResult::NO_PRUNING_POSSIBLE;
		REQUIRE(lookup(LEFT + 1, RIGHT - 1, 4096) == expected);
		REQUIRE(lookup(LEFT + 1, RIGHT, 4096) == FilterPropagateResult::NO_PRUNING_POSSIBLE);
		// Only the last or first bit of a summary word matches.
		REQUIRE(lookup(1, 64 * BLOCK) == FilterPropagateResult::NO_PRUNING_POSSIBLE);
		REQUIRE(lookup(64 * BLOCK, 129 * BLOCK) == FilterPropagateResult::NO_PRUNING_POSSIBLE);
		REQUIRE(lookup(LEFT + 1, MAX_KEY - 1) == FilterPropagateResult::NO_PRUNING_POSSIBLE);
		// The only hit is inside a partial block.
		REQUIRE(lookup(63 * BLOCK + 1, 65 * BLOCK) == FilterPropagateResult::NO_PRUNING_POSSIBLE);
		REQUIRE(lookup(126 * BLOCK, 128 * BLOCK + 128) == FilterPropagateResult::NO_PRUNING_POSSIBLE);
		// Both bounds are in the same block, with a full word between them.
		REQUIRE(lookup(128 * BLOCK, 128 * BLOCK + 128) == FilterPropagateResult::NO_PRUNING_POSSIBLE);
		REQUIRE(lookup(128 * BLOCK + 128, 129 * BLOCK - 1) == FilterPropagateResult::FILTER_ALWAYS_FALSE);
		// The upper bound is in the first word of the last block, just before or at its only key.
		REQUIRE(lookup(255 * BLOCK, MAX_KEY - 1) == FilterPropagateResult::FILTER_ALWAYS_FALSE);
		REQUIRE(lookup(255 * BLOCK, MAX_KEY) == FilterPropagateResult::NO_PRUNING_POSSIBLE);
	}

	// With two keys per bit, 127 and 128 straddle a word boundary.
	build(MAX_KEY / 2 + 1);
	REQUIRE(lookup(2, 127, 1) == FilterPropagateResult::FILTER_ALWAYS_FALSE);
	REQUIRE(lookup(2, 128, 1) == FilterPropagateResult::NO_PRUNING_POSSIBLE);
	REQUIRE(lookup(2, 128, 2) == FilterPropagateResult::FILTER_ALWAYS_FALSE);
	REQUIRE(lookup(MAX_KEY + 1, MAX_KEY + 1024, 1) == FilterPropagateResult::FILTER_ALWAYS_FALSE);

	// The summary is only built below four rows per block.
	constexpr idx_t ROW_LIMIT = 4 * (MAX_KEY / BLOCK + 1);
	filter->Initialize(context, ROW_LIMIT - 1, keys.front(), keys.back(), 2 * MAX_KEY);
	REQUIRE(filter->GetBuildStateSize() > bitmap_bytes);
	filter->Initialize(context, ROW_LIMIT, keys.front(), keys.back(), 2 * MAX_KEY);
	REQUIRE(filter->GetBuildStateSize() == bitmap_bytes);
}

TEST_CASE("Prefix range membership collisions follow the configured representation", "[filter][prefix_range]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto &context = *con.context;
	constexpr idx_t MAX_BITS = 64;

	SECTION("Numeric span below the budget is exact") {
		auto filter = PrefixRangeFilter::CreatePrefixRangeFilter(LogicalType::BIGINT);
		filter->Initialize(context, 2, Value::BIGINT(0), Value::BIGINT(MAX_BITS - 1), MAX_BITS);
		REQUIRE_FALSE(filter->IsInitialized());

		Vector keys(LogicalType::BIGINT, 2);
		{
			auto writer = FlatVector::Writer<int64_t>(keys, 2);
			writer.WriteValue(0);
			writer.WriteValue(MAX_BITS - 1);
		}
		auto state = filter->InitializeBuildState(context);
		filter->InsertKeys(keys, *state);
		filter->MergeBuildState(std::move(state));
		Vector probe(Value::BIGINT(1), count_t(1));
		SelectionVector selection(1);
		REQUIRE(filter->LookupKeys(probe, selection, 1) == 0);
	}

	SECTION("An exact bitmap covers the full UINTEGER domain") {
		constexpr idx_t bit_count = 1ULL << 32;
		auto filter = PrefixRangeFilter::CreatePrefixRangeFilter(LogicalType::UINTEGER);
		filter->Initialize(context, 2, Value::UINTEGER(0), Value::UINTEGER(NumericLimits<uint32_t>::Maximum()),
		                   bit_count);
		REQUIRE(filter->GetBuildStateSize() >= bit_count / 8);
		REQUIRE(filter->GetBuildStateSize() == PrefixRangeFilter::ExactBitmapSize(bit_count - 1));
		REQUIRE(PrefixRangeFilter::ExactBitmapSize(1ULL << 38) == 0);
	}

	SECTION("Numeric span at the budget has collisions") {
		auto filter = PrefixRangeFilter::CreatePrefixRangeFilter(LogicalType::BIGINT);
		filter->Initialize(context, 2, Value::BIGINT(0), Value::BIGINT(MAX_BITS), MAX_BITS);
		REQUIRE_FALSE(filter->IsInitialized());

		Vector keys(LogicalType::BIGINT, 2);
		{
			auto writer = FlatVector::Writer<int64_t>(keys, 2);
			writer.WriteValue(0);
			writer.WriteValue(MAX_BITS);
		}
		auto state = filter->InitializeBuildState(context);
		filter->InsertKeys(keys, *state);
		filter->MergeBuildState(std::move(state));
		Vector probe(Value::BIGINT(1), count_t(1));
		SelectionVector selection(1);
		REQUIRE(filter->LookupKeys(probe, selection, 1) == 1);
	}

	SECTION("Unshifted string prefixes still have collisions") {
		if (!PrefixRangeFilter::SupportedType(LogicalType::VARCHAR)) {
			return;
		}
		auto filter = PrefixRangeFilter::CreatePrefixRangeFilter(LogicalType::VARCHAR);
		filter->Initialize(context, 2, Value("same-a"), Value("same-z"), MAX_BITS);
		REQUIRE_FALSE(filter->IsInitialized());

		Vector keys(LogicalType::VARCHAR, 2);
		{
			auto writer = FlatVector::Writer<string_t>(keys, 2);
			writer.WriteValue(string_t("same-a"));
			writer.WriteValue(string_t("same-z"));
		}
		auto state = filter->InitializeBuildState(context);
		filter->InsertKeys(keys, *state);
		filter->MergeBuildState(std::move(state));
		Vector probe(Value("same-b"), count_t(1));
		SelectionVector selection(1);
		REQUIRE(filter->LookupKeys(probe, selection, 1) == 1);
	}
}

// A concurrent append can grow a scanned column past the row count captured at scan init, so the
// filter can be handed a vector holding more rows than count. The caller sizes result_sel to count
// only, so a lookup that runs to the end of the vector writes past the end of result_sel. That race
// cannot be driven from SQL, so the bound is asserted directly here.
TEST_CASE("Prefix range filter lookup is bounded by the filter count", "[filter][prefix_range]") {
	constexpr idx_t VECTOR_ROWS = STANDARD_VECTOR_SIZE;
	constexpr idx_t FILTER_ROWS = VECTOR_ROWS >= 64 ? VECTOR_ROWS / 64 : 1;
	constexpr idx_t NULL_ROW = FILTER_ROWS - 1;
	constexpr idx_t MAX_BITS = 1ULL << 26;

	DuckDB db(nullptr);
	Connection con(db);
	auto &context = *con.context;

	Vector keys(LogicalType::BIGINT, VECTOR_ROWS);
	auto key_data = FlatVector::GetDataMutable<int64_t>(keys);
	FlatVector::SetSize(keys, count_t(VECTOR_ROWS));

	for (idx_t i = 0; i < VECTOR_ROWS; i++) {
		key_data[i] = NumericCast<int64_t>(2 * i + 1);
	}
	auto filter = PrefixRangeFilter::CreatePrefixRangeFilter(LogicalType::BIGINT);
	filter->Initialize(context, VECTOR_ROWS, Value::BIGINT(1), Value::BIGINT(NumericCast<int64_t>(2 * VECTOR_ROWS - 1)),
	                   MAX_BITS);
	auto build_state = filter->InitializeBuildState(context);
	filter->InsertKeys(keys, *build_state);
	filter->MergeBuildState(std::move(build_state));

	// only the odd keys are in the bitmap, key 0 sits below its lower bound, and NULLs never match
	for (idx_t i = 0; i < VECTOR_ROWS; i++) {
		key_data[i] = NumericCast<int64_t>(i);
	}
	FlatVector::SetNull(keys, NULL_ROW, true);

	vector<idx_t> expected_rows;
	for (idx_t i = 0; i < FILTER_ROWS; i++) {
		if (i % 2 == 1 && i != NULL_ROW) {
			expected_rows.push_back(i);
		}
	}
	SelectionVector result_sel;
	result_sel.Initialize(FILTER_ROWS);
	auto found_count = filter->LookupKeys(keys, result_sel, FILTER_ROWS);
	REQUIRE(found_count == expected_rows.size());
	for (idx_t i = 0; i < found_count; i++) {
		REQUIRE(result_sel.get_index(i) == expected_rows[i]);
	}

	// the selection overload reports positions in sel rather than the row ids it selected
	SelectionVector input_sel;
	input_sel.Initialize(FILTER_ROWS);
	for (idx_t i = 0; i < FILTER_ROWS; i++) {
		input_sel.set_index(i, FILTER_ROWS - i - 1);
	}
	vector<idx_t> expected_positions;
	for (idx_t i = 0; i < FILTER_ROWS; i++) {
		const auto row = FILTER_ROWS - i - 1;
		if (row % 2 == 1 && row != NULL_ROW) {
			expected_positions.push_back(i);
		}
	}
	SelectionVector selected_sel;
	selected_sel.Initialize(FILTER_ROWS);
	auto selected_count = filter->LookupKeys(keys, input_sel, selected_sel, FILTER_ROWS);
	REQUIRE(selected_count == expected_positions.size());
	for (idx_t i = 0; i < selected_count; i++) {
		REQUIRE(selected_sel.get_index(i) == expected_positions[i]);
	}
}

TEST_CASE("Prefix range filter prune handles all-NULL and missing statistics", "[filter][prefix_range]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto &context = *con.context;

	constexpr int64_t MAX_KEY = 1 << 20;
	Vector keys(LogicalType::BIGINT, 2);
	auto key_data = FlatVector::GetDataMutable<int64_t>(keys);
	FlatVector::SetSize(keys, count_t(2));
	key_data[0] = 1;
	key_data[1] = MAX_KEY;

	auto filter = PrefixRangeFilter::CreatePrefixRangeFilter(LogicalType::BIGINT);
	// Use the entire bit budget so the bitmap has no summary.
	filter->Initialize(context, 2, Value::BIGINT(1), Value::BIGINT(MAX_KEY), MAX_KEY);
	auto build_state = filter->InitializeBuildState(context);
	filter->InsertKeys(keys, *build_state);
	filter->MergeBuildState(std::move(build_state));
	REQUIRE(filter->IsInitialized());

	auto make_expr = [](optional_ptr<PrefixRangeFilter> prf, PrefixRangeFilterMode mode) {
		vector<unique_ptr<Expression>> children;
		children.push_back(make_uniq<BoundReferenceExpression>(LogicalType::BIGINT, 0ULL));
		return make_uniq<BoundFunctionExpression>(
		    BoundScalarFunction(PrefixRangeScalarFun::GetFunction(LogicalType::BIGINT)), std::move(children),
		    make_uniq<PrefixRangeFunctionData>(prf, mode, "k", LogicalType::BIGINT, 0.0f, 0ULL));
	};

	auto prune = [](BoundFunctionExpression &expr, optional_ptr<const BaseStatistics> stats) {
		vector<optional_ptr<const BaseStatistics>> child_stats;
		child_stats.push_back(stats);
		FunctionStatisticsPruneInput input(expr, expr.BindInfo().get(), child_stats);
		return PrefixRangeScalarFun::FilterPrune(input);
	};

	auto all_null = BaseStatistics::CreateEmpty(LogicalType::BIGINT);
	all_null.SetHasNull();
	auto unknown = BaseStatistics::CreateUnknown(LogicalType::BIGINT);

	auto null_rejecting = make_expr(filter.get(), PrefixRangeFilterMode::MATCHES);
	REQUIRE(prune(*null_rejecting, &all_null) == FilterPropagateResult::FILTER_ALWAYS_FALSE);
	REQUIRE(prune(*null_rejecting, &unknown) == FilterPropagateResult::NO_PRUNING_POSSIBLE);
	REQUIRE(prune(*null_rejecting, nullptr) == FilterPropagateResult::NO_PRUNING_POSSIBLE);

	auto null_keeping = make_expr(filter.get(), PrefixRangeFilterMode::MATCHES_OR_NULL);
	REQUIRE(prune(*null_keeping, &all_null) == FilterPropagateResult::FILTER_ALWAYS_TRUE);
	REQUIRE(prune(*null_keeping, &unknown) == FilterPropagateResult::NO_PRUNING_POSSIBLE);

	auto anti = make_expr(filter.get(), PrefixRangeFilterMode::EXACT_MISSES);
	REQUIRE(prune(*anti, &all_null) == FilterPropagateResult::FILTER_ALWAYS_TRUE);
	REQUIRE(prune(*anti, &unknown) == FilterPropagateResult::NO_PRUNING_POSSIBLE);
	auto gap = BaseStatistics::CreateEmpty(LogicalType::BIGINT);
	gap.SetHasNoNull();
	NumericStats::SetMin(gap, Value::BIGINT(2));
	NumericStats::SetMax(gap, Value::BIGINT(MAX_KEY - 1));
	REQUIRE(prune(*anti, &gap) == FilterPropagateResult::FILTER_ALWAYS_TRUE);
	gap.SetHasNull();
	REQUIRE(prune(*anti, &gap) == FilterPropagateResult::FILTER_ALWAYS_TRUE);
	REQUIRE(prune(*null_keeping, &gap) == FilterPropagateResult::NO_PRUNING_POSSIBLE);
	REQUIRE(prune(*null_rejecting, &gap) == FilterPropagateResult::FILTER_ALWAYS_FALSE);

	// The empty range spans 16384 words. Both optional wrappers must forward the fetch candidate count.
	auto optional = CreateSelectivityOptionalFilterExpression(std::move(null_rejecting), LogicalType::BIGINT, 0.5f, 6);
	optional = CreateOptionalFilterExpression(std::move(optional), LogicalType::BIGINT);
	auto check = [&](idx_t candidate_count) {
		return ExpressionFilter::CheckExpressionStatistics(&context, *optional, array_ptr<const BaseStatistics>(gap),
		                                                   candidate_count);
	};
	REQUIRE(check(0) == FilterPropagateResult::FILTER_ALWAYS_FALSE);
	REQUIRE(check(1) == FilterPropagateResult::NO_PRUNING_POSSIBLE);
	REQUIRE(check(128) == FilterPropagateResult::FILTER_ALWAYS_FALSE);

	auto uninitialized = PrefixRangeFilter::CreatePrefixRangeFilter(LogicalType::BIGINT);
	auto no_build = make_expr(uninitialized.get(), PrefixRangeFilterMode::MATCHES);
	REQUIRE(prune(*no_build, &all_null) == FilterPropagateResult::NO_PRUNING_POSSIBLE);
}

static void TestStagedPrefixRangeLookup(ClientContext &context, const vector<Value> &build_values,
                                        const vector<pair<Value, bool>> &candidates, idx_t max_bits) {
	const auto &type = build_values.front().type();
	Vector build_keys(type, build_values.size());
	for (idx_t i = 0; i < build_values.size(); i++) {
		build_keys.SetValue(i, build_values[i]);
	}
	FlatVector::SetSize(build_keys, count_t(build_values.size()));
	auto filter = PrefixRangeFilter::CreatePrefixRangeFilter(type);
	filter->Initialize(context, build_values.size(), build_values.front(), build_values.back(), max_bits);
	REQUIRE(filter->GetBuildStateSize() >= 2 * 1024 * 1024);
	auto build_state = filter->InitializeBuildState(context);
	filter->InsertKeys(build_keys, *build_state);
	filter->MergeBuildState(std::move(build_state));

	for (idx_t count : {idx_t(0), idx_t(1), idx_t(127), idx_t(128), idx_t(129), idx_t(STANDARD_VECTOR_SIZE),
	                    idx_t(STANDARD_VECTOR_SIZE + 17)}) {
		for (bool has_nulls : {false, true}) {
			for (bool dictionary : {false, true}) {
				for (bool mapped : {false, true}) {
					CAPTURE(type, count, has_nulls, dictionary, mapped);
					const auto vector_rows = count + 19;
					Vector source(type, vector_rows);
					for (idx_t i = 0; i < vector_rows; i++) {
						source.SetValue(i, has_nulls && i % 8 == 7 ? Value(type)
						                                           : candidates[i % candidates.size()].first);
					}
					if (count >= 128) {
						// Ensure the sampled rows span both ends of the sparse bitmap.
						const auto step = count / 16;
						source.SetValue(dictionary != mapped ? vector_rows - 1 : 0, build_values.front());
						source.SetValue(dictionary != mapped ? vector_rows - 1 - step : step, build_values.back());
					}
					FlatVector::SetSize(source, count_t(vector_rows));
					SelectionVector dictionary_sel(vector_rows), input_sel(count), result_sel(count);
					for (idx_t i = 0; i < vector_rows; i++) {
						dictionary_sel.set_index(i, vector_rows - i - 1);
					}
					Vector keys(type);
					if (dictionary) {
						keys.Slice(source, dictionary_sel, vector_rows);
					} else {
						keys.Reference(source);
					}

					vector<idx_t> expected;
					for (idx_t i = 0; i < count; i++) {
						input_sel.set_index(i, vector_rows - i - 1);
						const auto row = mapped ? input_sel.get_index(i) : i;
						const auto value = keys.GetValue(row);
						if (value.IsNull()) {
							continue;
						}
						for (const auto &candidate : candidates) {
							if (candidate.second && value == candidate.first) {
								expected.push_back(i);
								break;
							}
						}
					}
					const auto found_count = mapped ? filter->LookupKeys(keys, input_sel, result_sel, count)
					                                : filter->LookupKeys(keys, result_sel, count);
					REQUIRE(found_count == expected.size());
					for (idx_t i = 0; i < found_count; i++) {
						REQUIRE(result_sel.get_index(i) == expected[i]);
					}
				}
			}
		}
	}
}

TEST_CASE("Prefix range staged lookup preserves validity and local positions", "[filter][prefix_range]") {
	DuckDB db(nullptr);
	Connection con(db);
	constexpr int64_t MIN_KEY = -5;
	constexpr int64_t MAX_KEY = MIN_KEY + (1 << 24) - 1;
	constexpr int64_t MID_KEY = MIN_KEY + (1 << 23);

	for (const auto &type : {LogicalType::BIGINT, LogicalType::INTEGER}) {
		auto value = [&](int64_t key) {
			return Value::BIGINT(key).DefaultCastAs(type);
		};
		TestStagedPrefixRangeLookup(*con.context, {value(MIN_KEY), value(MID_KEY), value(MAX_KEY)},
		                            {{value(MIN_KEY), true},
		                             {value(MAX_KEY), true},
		                             {value(MIN_KEY + 1), false},
		                             {value(MAX_KEY - 1), false},
		                             {value(MIN_KEY - 1), false},
		                             {value(MAX_KEY + 1), false},
		                             {value(MID_KEY), true}},
		                            1ULL << 24);
	}
}

TEST_CASE("Prefix range staged lookup handles unsigned bounds", "[filter][prefix_range]") {
	DuckDB db(nullptr);
	Connection con(db);
	constexpr uint64_t MAX_KEY = NumericLimits<uint64_t>::Maximum() - 1;
	constexpr uint64_t MIN_KEY = MAX_KEY - (1ULL << 24) + 1;
	constexpr uint64_t MID_KEY = MIN_KEY + (1ULL << 23);
	auto value = [](uint64_t key) {
		return Value::UBIGINT(key);
	};
	TestStagedPrefixRangeLookup(*con.context, {value(MIN_KEY), value(MID_KEY), value(MAX_KEY)},
	                            {{value(MIN_KEY), true},
	                             {value(MAX_KEY), true},
	                             {value(MIN_KEY + 1), false},
	                             {value(MAX_KEY - 1), false},
	                             {value(MIN_KEY - 1), false},
	                             {value(MAX_KEY + 1), false},
	                             {value(MID_KEY), true},
	                             {value(0), false}},
	                            1ULL << 24);
}

TEST_CASE("Prefix range staged lookup handles coarsened buckets", "[filter][prefix_range]") {
	DuckDB db(nullptr);
	Connection con(db);
	constexpr int64_t MIN_KEY = -5;
	constexpr int64_t MAX_KEY = MIN_KEY + (1 << 26) - 1;
	constexpr int64_t MID_KEY = MIN_KEY + (1 << 25);
	auto value = [](int64_t key) {
		return Value::BIGINT(key);
	};
	// Four adjacent keys share a bit: collisions may match, but out-of-range keys must not.
	TestStagedPrefixRangeLookup(*con.context, {value(MIN_KEY), value(MID_KEY), value(MAX_KEY)},
	                            {{value(MIN_KEY), true},
	                             {value(MAX_KEY), true},
	                             {value(MID_KEY), true},
	                             {value(MIN_KEY + 3), true},
	                             {value(MIN_KEY + 4), false},
	                             {value(MID_KEY - 1), false},
	                             {value(MID_KEY + 3), true},
	                             {value(MID_KEY + 4), false},
	                             {value(MAX_KEY - 3), true},
	                             {value(MAX_KEY - 4), false},
	                             {value(MIN_KEY - 1), false},
	                             {value(MAX_KEY + 1), false}},
	                            1ULL << 24);
}

TEST_CASE("Prefix range staged lookup handles string prefixes", "[filter][prefix_range]") {
	if (!PrefixRangeFilter::SupportedType(LogicalType::VARCHAR)) {
		return;
	}
	DuckDB db(nullptr);
	Connection con(db);
	// Suffixes beyond the four-byte prefix do not affect bitmap membership.
	TestStagedPrefixRangeLookup(*con.context, {Value("a"), Value("amiddle-key-is-long"), Value("b")},
	                            {{Value("a"), true},
	                             {Value("b"), true},
	                             {Value("amiddle-key-is-long"), true},
	                             {Value("amid-other"), true},
	                             {Value(string("a\0\0\0suffix", 10)), true},
	                             {Value("aardvark"), false},
	                             {Value("amie"), false},
	                             {Value("beyond"), false},
	                             {Value(string("a\0\0\1", 4)), false},
	                             {Value(""), false}},
	                            1ULL << 25);
}

TEST_CASE("Dense prefix range batches preserve bounds and selection positions", "[filter][prefix_range]") {
	DuckDB db(nullptr);
	Connection con(db);

	auto check = [&](auto min) {
		using T = decltype(min);
		const T max = static_cast<T>(min + 63);
		auto value = [](T key) {
			return Value::CreateValue<T>(key);
		};
		const auto min_value = value(min);
		const auto &type = min_value.type();

		Vector build(type, 64);
		for (idx_t i = 0; i < 64; i++) {
			build.SetValue(i, value(static_cast<T>(min + NumericCast<T>(i))));
		}
		FlatVector::SetSize(build, count_t(64));
		auto filter = PrefixRangeFilter::CreatePrefixRangeFilter(type);
		filter->Initialize(*con.context, build.size(), min_value, value(max), 64);
		auto state = filter->InitializeBuildState(*con.context);
		filter->InsertKeys(build, *state);
		filter->MergeBuildState(std::move(state));
		REQUIRE(filter->LookupRange(min_value, value(max)) == FilterPropagateResult::FILTER_ALWAYS_TRUE);

		const array<T, 5> pattern {T(min - 1), min, max, T(max + 1), T(min + 1)};
		Vector probe(type, 137);
		for (idx_t i = 0; i < 137; i++) {
			probe.SetValue(i, value(pattern[i % pattern.size()]));
		}
		FlatVector::SetSize(probe, count_t(137));
		for (idx_t count : {63, 64, 65, 131}) {
			CAPTURE(type, count);
			const auto sentinel = NumericLimits<sel_t>::Maximum();
			vector<sel_t> positions(count + 1, sentinel);
			SelectionVector result(positions.data(), count);
			const auto found = filter->LookupKeys(probe, result, count);
			idx_t expected_count = 0;
			for (idx_t i = 0; i < count; i++) {
				const auto key = pattern[i % pattern.size()];
				if (key >= min && key <= max) {
					REQUIRE(expected_count < found);
					REQUIRE(result.get_index(expected_count++) == i);
				}
			}
			REQUIRE(found == expected_count);
			REQUIRE(positions[count] == sentinel);
		}
	};
	check(int16_t(-32));
	check(NumericLimits<uint32_t>::Maximum() - 64);
	check(int64_t(-32));
	check(NumericLimits<uint64_t>::Maximum() - 64);
}

TEST_CASE("Dense numeric prefix filters prune only contained non-NULL ranges", "[filter][prefix_range]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto &context = *con.context;
	bool unsigned_keys = false;
	bool missing_bucket = false;
	SECTION("Signed bounds across zero") {
	}
	SECTION("Unsigned bounds near the maximum") {
		unsigned_keys = true;
	}
	SECTION("A missing bucket keeps row filtering") {
		missing_bucket = true;
	}

	const auto type = unsigned_keys ? LogicalType::UBIGINT : LogicalType::BIGINT;
	Vector keys(type, 65);
	Value min_value, max_value, before, after;
	if (unsigned_keys) {
		const auto start = NumericLimits<uint64_t>::Maximum() - 65;
		auto writer = FlatVector::Writer<uint64_t>(keys, 65);
		for (idx_t i = 0; i < 65; i++) {
			writer.WriteValue(start + i);
		}
		min_value = Value::UBIGINT(start);
		max_value = Value::UBIGINT(start + 64);
		before = Value::UBIGINT(start - 1);
		after = Value::UBIGINT(start + 65);
	} else {
		auto writer = FlatVector::Writer<int64_t>(keys, 65);
		for (idx_t i = 0; i < 65; i++) {
			if (missing_bucket && i == 32) {
				writer.WriteNull();
			} else {
				writer.WriteValue(NumericCast<int64_t>(i) - 32);
			}
		}
		min_value = Value::BIGINT(-32);
		max_value = Value::BIGINT(32);
		before = Value::BIGINT(-33);
		after = Value::BIGINT(33);
	}

	auto filter = PrefixRangeFilter::CreatePrefixRangeFilter(type);
	filter->Initialize(context, keys.size(), min_value, max_value, 128);
	auto state = filter->InitializeBuildState(context);
	filter->InsertKeys(keys, *state);
	filter->MergeBuildState(std::move(state));
	const auto contained =
	    missing_bucket ? FilterPropagateResult::NO_PRUNING_POSSIBLE : FilterPropagateResult::FILTER_ALWAYS_TRUE;
	REQUIRE(filter->LookupRange(min_value, max_value) == contained);
	REQUIRE(filter->LookupRange(before, max_value) == FilterPropagateResult::NO_PRUNING_POSSIBLE);
	REQUIRE(filter->LookupRange(min_value, after) == FilterPropagateResult::NO_PRUNING_POSSIBLE);
	REQUIRE(filter->LookupRange(before, before) == FilterPropagateResult::FILTER_ALWAYS_FALSE);
	REQUIRE(filter->LookupRange(after, after) == FilterPropagateResult::FILTER_ALWAYS_FALSE);

	for (bool anti : {false, true}) {
		vector<unique_ptr<Expression>> children;
		children.push_back(make_uniq<BoundReferenceExpression>(type, idx_t(0)));
		auto mode = anti ? PrefixRangeFilterMode::EXACT_MISSES : PrefixRangeFilterMode::MATCHES;
		auto expression = make_uniq<BoundFunctionExpression>(
		    BoundScalarFunction(PrefixRangeScalarFun::GetFunction(type)), std::move(children),
		    make_uniq<PrefixRangeFunctionData>(filter.get(), mode, "k", type, 0.0f, idx_t(0)));
		auto stats = BaseStatistics::CreateEmpty(type);
		stats.SetHasNoNull();
		NumericStats::SetMin(stats, min_value);
		NumericStats::SetMax(stats, max_value);
		vector<optional_ptr<const BaseStatistics>> child_stats {&stats};
		FunctionStatisticsPruneInput input(*expression, expression->BindInfo().get(), child_stats);
		const auto expected = anti && !missing_bucket ? FilterPropagateResult::FILTER_ALWAYS_FALSE : contained;
		REQUIRE(PrefixRangeScalarFun::FilterPrune(input) == expected);
		stats.SetHasNull();
		REQUIRE(PrefixRangeScalarFun::FilterPrune(input) == FilterPropagateResult::NO_PRUNING_POSSIBLE);
	}
}
