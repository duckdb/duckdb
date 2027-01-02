#include "catch.hpp"
#include "duckdb/common/vector/vector_iterator.hpp"
#include "test_helpers.hpp"
#include "duckdb/common/vector/constant_vector.hpp"
#include "duckdb/common/vector/dictionary_vector.hpp"
#include "duckdb/common/vector/vector_writer.hpp"
#include "duckdb/planner/expression/bound_conjunction_expression.hpp"
#include "duckdb/planner/expression/bound_cast_expression.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/common/shared_ptr_ipp.hpp"
#include "duckdb/common/optional.hpp"
#include "duckdb/common/vector_operations/vector_operations.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"
#include "duckdb/planner/filter/table_filter_functions.hpp"
#include "duckdb/planner/table_filter_state.hpp"
#include "duckdb/storage/table/column_segment.hpp"

#include <limits>

using namespace duckdb;

static unique_ptr<Expression> CacheFunction(ScalarFunction function, unique_ptr<FunctionData> data) {
	vector<unique_ptr<Expression>> arguments;
	arguments.push_back(make_uniq<BoundReferenceExpression>(LogicalType::BIGINT, 0));
	return make_uniq<BoundFunctionExpression>(BoundScalarFunction(function), std::move(arguments), std::move(data));
}

TEST_CASE("Published pure runtime-filter children support adaptive caches", "[filter][adaptive_cache]") {
	DuckDB db(nullptr);
	Connection con(db);
	Vector keys(Value::BIGINT(3000), count_t(1));
	Vector hashes(LogicalType::HASH);
	VectorOperations::Hash(keys, hashes, 1);
	auto bloom = make_shared_ptr<BloomFilter>();
	bloom->Initialize(*con.context, 1);
	bloom->InsertHashes(hashes);
	bloom->Seal(*con.context);
	auto prefix = PrefixRangeFilter::CreatePrefixRangeFilter(LogicalType::BIGINT);
	prefix->Initialize(*con.context, 1, Value::BIGINT(3000), Value::BIGINT(3000), 1);
	auto build_state = prefix->InitializeBuildState(*con.context);
	prefix->InsertKeys(keys, *build_state);
	prefix->MergeBuildState(std::move(build_state));
	float threshold;
	idx_t vectors;
	GetThresholdAndVectorsToCheck(SelectivityOptionalFilterType::BF, threshold, vectors);
	for (bool use_bloom : {false, true}) {
		for (bool published : {false, true}) {
			CAPTURE(use_bloom, published);
			if (published) {
				if (use_bloom) {
					bloom->MarkPublished();
				} else {
					prefix->MarkPublished();
				}
			}
			auto child =
			    use_bloom ? CacheFunction(BloomFilterScalarFun::GetFunction(LogicalType::BIGINT),
			                              make_uniq<BloomFilterFunctionData>(bloom, true, "k", LogicalType::BIGINT,
			                                                                 threshold, vectors))
			              : CacheFunction(PrefixRangeScalarFun::GetFunction(LogicalType::BIGINT),
			                              make_uniq<PrefixRangeFunctionData>(prefix.get(), true, "k",
			                                                                 LogicalType::BIGINT, threshold, vectors));
			ExpressionFilter independently_adaptive(child->Copy());
			REQUIRE_FALSE(TableFilterState::Initialize(*con.context, independently_adaptive)->can_cache);
			ExpressionFilter wrapped(
			    CreateSelectivityOptionalFilterExpression(std::move(child), LogicalType::BIGINT, threshold, vectors));
			auto state = TableFilterState::Initialize(*con.context, wrapped);
			REQUIRE(state->can_cache == published);
			if (published) {
				auto cache = state->CreateCache(keys, 1);
				SelectionVector codes, selected;
				idx_t count = 1;
				cache->Filter(codes, selected, count);
				REQUIRE(count == 1);
			}
		}
	}
}

TEST_CASE("Cached comparisons preserve NULLs and selected row indices", "[filter][adaptive_cache]") {
	DuckDB db(nullptr);
	Connection con(db);
	const idx_t count = GENERATE(0, 2, 4);
	Vector source(LogicalType::BIGINT, 4);
	{
		auto writer = FlatVector::Writer<int64_t>(source, 4);
		writer.WriteNull();
		writer.WriteValue(-1);
		writer.WriteValue(0);
		writer.WriteValue(1);
	}
	const vector<vector<idx_t>> expected_rows {{2, 3}, {0}, {0, 1, 2, 3}, {}, {}};
	for (idx_t representation = 0; representation < expected_rows.size(); representation++) {
		Vector values(LogicalType::BIGINT);
		if (representation == 0) {
			values.Reference(source);
		} else if (representation == 1) {
			SelectionVector order(4);
			order.set_index(0, 3);
			order.set_index(1, 1);
			order.set_index(2, 0);
			order.set_index(3, 1);
			values.Slice(source, order, 4);
		} else {
			auto value = representation == 2   ? Value::BIGINT(1)
			             : representation == 3 ? Value::BIGINT(-1)
			                                   : Value(LogicalType::BIGINT);
			values.Reference(value, count_t(4));
		}
		for (const bool null_predicate : {false, true}) {
			CAPTURE(representation, null_predicate, count);
			auto predicate = null_predicate ? Value(LogicalType::BIGINT) : Value::BIGINT(0);
			auto comparison =
			    ExpressionFilter::CreateComparisonFilter(ExpressionType::COMPARE_GREATERTHANOREQUALTO, predicate);
			ExpressionFilter optional(
			    CreateSelectivityOptionalFilterExpression(comparison->expr->Copy(), LogicalType::BIGINT, 1.0f, 6));
			auto state = TableFilterState::Initialize(*con.context, optional);
			REQUIRE(state->can_cache);
			auto cache = state->CreateCache(values, count);
			SelectionVector codes, selected;
			auto selected_count = count;
			cache->Filter(codes, selected, selected_count);
			auto expected = null_predicate ? vector<idx_t> {} : expected_rows[representation];
			while (!expected.empty() && expected.back() >= count) {
				expected.pop_back();
			}
			REQUIRE(selected_count == expected.size());
			for (idx_t row = 0; row < selected_count; row++) {
				REQUIRE(selected.get_index(row) == expected[row]);
			}
		}
	}
}

TEST_CASE("Run-weighted cached selections match expanded rows", "[filter][adaptive_cache]") {
	const auto in_filter = GENERATE(false, true);
	DuckDB db(nullptr);
	Connection con(db);
	float threshold;
	idx_t vectors;
	GetThresholdAndVectorsToCheck(in_filter ? SelectivityOptionalFilterType::IN_FILTER
	                                        : SelectivityOptionalFilterType::MIN_MAX,
	                              threshold, vectors);
	Vector dictionary(LogicalType::BIGINT, 3);
	{
		auto writer = FlatVector::Writer<int64_t>(dictionary, 3);
		writer.WriteValue(1);
		writer.WriteValue(2500);
		writer.WriteValue(3000);
	}
	for (int32_t order = 0; order < 3; order++) {
		auto lower =
		    ExpressionFilter::CreateComparisonFilter(ExpressionType::COMPARE_GREATERTHANOREQUALTO, Value::BIGINT(2700));
		if (in_filter) {
			lower = make_uniq<ExpressionFilter>(ExpressionFilter::CreateInExpression(
			    make_uniq<BoundReferenceExpression>(LogicalType::BIGINT, 0),
			    vector<Value> {Value::BIGINT(2700), Value::BIGINT(3000), Value(LogicalType::BIGINT)}));
		}
		auto required =
		    ExpressionFilter::CreateComparisonFilter(ExpressionType::COMPARE_GREATERTHANOREQUALTO, Value::BIGINT(2000));
		auto optional =
		    CreateSelectivityOptionalFilterExpression(lower->expr->Copy(), LogicalType::BIGINT, threshold, vectors);
		unique_ptr<Expression> expression;
		if (order == 0) {
			expression = std::move(optional);
		} else {
			expression = make_uniq<BoundConjunctionExpression>(
			    ExpressionType::CONJUNCTION_AND, order == 1 ? required->expr->Copy() : std::move(optional),
			    order == 1 ? std::move(optional) : required->expr->Copy());
		}
		ExpressionFilter filter(std::move(expression));
		auto state = TableFilterState::Initialize(*con.context, filter);
		auto oracle = TableFilterState::Initialize(*con.context, filter);
		REQUIRE(state->can_cache);
		auto cache = state->CreateCache(dictionary, dictionary.size());
		for (idx_t batch = 0; batch < 6 * vectors; batch++) {
			CAPTURE(order, batch);
			vector<idx_t> lengths {0, 9, 1};
			SelectionVector run_codes(3), row_codes(10), selected_runs, expected_rows;
			const auto first = batch < vectors ? 2 : 0;
			run_codes.set_index(0, 2);
			run_codes.set_index(1, first);
			run_codes.set_index(2, 1);
			if (order == 0) {
				for (const idx_t selected_count : {0, 2, 3}) {
					vector<idx_t> empty_lengths {0, 0, selected_count == 2 ? idx_t(1) : idx_t(0)};
					SelectionVector empty_selected(3);
					empty_selected.set_index(0, 1);
					empty_selected.set_index(1, 0);
					empty_selected.set_index(2, 2);
					idx_t empty_count = selected_count;
					cache->FilterRuns(run_codes, array_ptr<const idx_t>(empty_lengths.data(), empty_lengths.size()),
					                  empty_selected, empty_count);
					REQUIRE(empty_count == selected_count);
				}
			}
			for (idx_t row = 0; row < 10; row++) {
				row_codes.set_index(row, row < lengths[1] ? first : 1);
			}
			idx_t run_count = lengths.size(), expected_count = 10;
			auto expected_cache = oracle->CreateCache(dictionary, dictionary.size());
			cache->FilterRuns(run_codes, array_ptr<const idx_t>(lengths.data(), lengths.size()), selected_runs,
			                  run_count);
			expected_cache->Filter(row_codes, expected_rows, expected_count);
			vector<idx_t> actual_rows;
			for (idx_t idx = 0; idx < run_count; idx++) {
				const auto run = selected_runs.get_index(idx);
				const auto offset = run < 2 ? 0 : lengths[1];
				for (idx_t row = 0; row < lengths[run]; row++) {
					actual_rows.push_back(offset + row);
				}
			}
			REQUIRE(actual_rows.size() == expected_count);
			for (idx_t row = 0; row < expected_count; row++) {
				REQUIRE(actual_rows[row] == expected_rows.get_index(row));
			}
			if (batch == vectors) {
				cache = state->CreateCache(dictionary, dictionary.size());
			}
		}
	}
}

TEST_CASE("Run cache accounting survives selections partial batches and row fallback", "[filter][adaptive_cache]") {
	DuckDB db(nullptr);
	Connection con(db);
	float threshold;
	idx_t vectors;
	GetThresholdAndVectorsToCheck(SelectivityOptionalFilterType::MIN_MAX, threshold, vectors);
	auto comparison =
	    ExpressionFilter::CreateComparisonFilter(ExpressionType::COMPARE_GREATERTHANOREQUALTO, Value::BIGINT(2700));
	ExpressionFilter filter(
	    CreateSelectivityOptionalFilterExpression(comparison->expr->Copy(), LogicalType::BIGINT, threshold, vectors));
	Vector dictionary(LogicalType::BIGINT, 2);
	{
		auto writer = FlatVector::Writer<int64_t>(dictionary, 2);
		writer.WriteValue(1);
		writer.WriteValue(3000);
	}
	for (const bool incoming : {false, true}) {
		auto state = TableFilterState::Initialize(*con.context, filter);
		auto oracle = TableFilterState::Initialize(*con.context, filter);
		auto cache = state->CreateCache(dictionary, dictionary.size());
		for (idx_t batch = 0; batch < vectors * 6; batch++) {
			const idx_t count = STANDARD_VECTOR_SIZE - batch % 2;
			vector<idx_t> lengths {count - 1, 1};
			if (batch % 2) {
				std::swap(lengths[0], lengths[1]);
			}
			const idx_t first_code = batch < vectors ? 1 : 0;
			SelectionVector run_codes(2), codes(count), selected_runs, selected_rows, expected;
			run_codes.set_index(0, first_code);
			run_codes.set_index(1, 1 - first_code);
			Vector input(LogicalType::BIGINT, count);
			{
				auto writer = FlatVector::Writer<int64_t>(input, count);
				for (idx_t row = 0; row < count; row++) {
					const auto code = row < lengths[0] ? first_code : 1 - first_code;
					codes.set_index(row, code);
					writer.WriteValue(code == 0 ? 1 : 3000);
				}
			}
			idx_t run_count = 2, expected_count = count;
			if (incoming) {
				selected_runs.Initialize(1);
				selected_runs.set_index(0, 0);
				run_count = 1;
				expected_count = lengths[0];
				expected.Initialize(count);
				selected_rows.Initialize(count);
				for (idx_t row = 0; row < expected_count; row++) {
					expected.set_index(row, row);
					selected_rows.set_index(row, row);
				}
			}
			const auto before_count = expected_count;
			ColumnSegment::FilterSelection(expected, input, *oracle, count, expected_count);
			vector<idx_t> actual;
			if (batch % 2) {
				idx_t selected_count = before_count;
				ColumnSegment::FilterSelection(selected_rows, input, *state, count, selected_count);
				for (idx_t row = 0; row < selected_count; row++) {
					actual.push_back(selected_rows.get_index(row));
				}
			} else {
				cache->FilterRuns(run_codes, array_ptr<const idx_t>(lengths.data(), lengths.size()), selected_runs,
				                  run_count);
				for (idx_t i = 0; i < run_count; i++) {
					const auto run = selected_runs.get_index(i);
					const auto offset = run == 0 ? 0 : lengths[0];
					for (idx_t row = 0; row < lengths[run]; row++) {
						actual.push_back(offset + row);
					}
				}
			}
			CAPTURE(incoming, batch);
			REQUIRE(actual.size() == expected_count);
			for (idx_t row = 0; row < expected_count; row++) {
				REQUIRE(actual[row] == expected.get_index(row));
			}
			if (batch == vectors) {
				cache = state->CreateCache(dictionary, dictionary.size());
			}
		}
		auto replacement = TableFilterState::Initialize(*con.context, filter);
		REQUIRE_FALSE(cache->IsValidFor(*replacement));
		state.reset();
		REQUIRE_FALSE(cache->CanAcceptAll());
		REQUIRE_FALSE(cache->CanSkipAll());
#ifndef DUCKDB_CRASH_ON_ASSERT
		SelectionVector values, selected;
		idx_t count = 0;
		const idx_t row_count = 0;
		REQUIRE_THROWS_WITH(cache->FilterRuns(values, array_ptr<const idx_t>(row_count), selected, count),
		                    Catch::Contains("Filter cache outlived its filter state"));
#endif
	}
}

TEST_CASE("Empty mandatory masks preserve feedback from preceding optional filters", "[filter][adaptive_cache]") {
	DuckDB db(nullptr);
	Connection con(db);
	float threshold;
	idx_t vectors;
	GetThresholdAndVectorsToCheck(SelectivityOptionalFilterType::MIN_MAX, threshold, vectors);
	auto lower =
	    ExpressionFilter::CreateComparisonFilter(ExpressionType::COMPARE_GREATERTHANOREQUALTO, Value::BIGINT(2700));
	auto mandatory = ExpressionFilter::CreateComparisonFilter(ExpressionType::COMPARE_LESSTHAN, Value::BIGINT(0));
	ExpressionFilter filter(make_uniq<BoundConjunctionExpression>(
	    ExpressionType::CONJUNCTION_AND,
	    CreateSelectivityOptionalFilterExpression(lower->expr->Copy(), LogicalType::BIGINT, threshold, vectors),
	    mandatory->expr->Copy()));
	auto state = TableFilterState::Initialize(*con.context, filter);
	auto oracle = TableFilterState::Initialize(*con.context, filter);
	Vector dictionary(Value::BIGINT(3000), count_t(1));
	auto cache = state->CreateCache(dictionary, 1);
	SelectionVector codes(STANDARD_VECTOR_SIZE);
	for (idx_t row = 0; row < STANDARD_VECTOR_SIZE; row++) {
		codes.set_index(row, 0);
	}
	Vector input(Value::BIGINT(3000), count_t(STANDARD_VECTOR_SIZE));
	for (idx_t batch = 0; batch < vectors; batch++) {
		SelectionVector selected;
		idx_t count = STANDARD_VECTOR_SIZE;
		if (cache->CanSkipAll()) {
			count = 0;
		} else {
			cache->Filter(codes, selected, count);
		}
		REQUIRE(count == 0);
		SelectionVector expected;
		idx_t expected_count = STANDARD_VECTOR_SIZE;
		ColumnSegment::FilterSelection(expected, input, *oracle, STANDARD_VECTOR_SIZE, expected_count);
		REQUIRE(expected_count == 0);
	}
	Vector tail(Value::BIGINT(-1), count_t(STANDARD_VECTOR_SIZE));
	cache = state->CreateCache(tail, 1);
	SelectionVector selected, expected;
	idx_t count = STANDARD_VECTOR_SIZE, expected_count = STANDARD_VECTOR_SIZE;
	cache->Filter(codes, selected, count);
	ColumnSegment::FilterSelection(expected, tail, *oracle, STANDARD_VECTOR_SIZE, expected_count);
	REQUIRE(count == expected_count);
	REQUIRE(count == STANDARD_VECTOR_SIZE);
}

TEST_CASE("Expired filter caches cannot prune pages", "[filter][adaptive_cache]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto filter =
	    ExpressionFilter::CreateComparisonFilter(ExpressionType::COMPARE_GREATERTHANOREQUALTO, Value::BIGINT(2700));
	auto state = TableFilterState::Initialize(*con.context, *filter);
	Vector input(Value::BIGINT(1), count_t(1));
	auto cache = state->CreateCache(input, 1);
	REQUIRE(cache->CanSkipAll());
	state.reset();
	REQUIRE_FALSE(cache->CanSkipAll());
}

static unique_ptr<ExpressionFilter> AdaptiveCacheFilter(bool mandatory, bool in_filter = false) {
	float threshold;
	idx_t vectors;
	GetThresholdAndVectorsToCheck(in_filter ? SelectivityOptionalFilterType::IN_FILTER
	                                        : SelectivityOptionalFilterType::MIN_MAX,
	                              threshold, vectors);
	auto lower =
	    ExpressionFilter::CreateComparisonFilter(ExpressionType::COMPARE_GREATERTHANOREQUALTO, Value::BIGINT(2700));
	auto upper =
	    ExpressionFilter::CreateComparisonFilter(ExpressionType::COMPARE_LESSTHANOREQUALTO, Value::BIGINT(3000));
	unique_ptr<Expression> optional;
	if (in_filter) {
		optional = CreateSelectivityOptionalFilterExpression(
		    ExpressionFilter::CreateInExpression(
		        make_uniq<BoundReferenceExpression>(LogicalType::BIGINT, 0),
		        vector<Value> {Value::BIGINT(2900), Value::BIGINT(3000), Value(LogicalType::BIGINT)}),
		    LogicalType::BIGINT, threshold, vectors);
	} else {
		optional = make_uniq<BoundConjunctionExpression>(
		    ExpressionType::CONJUNCTION_AND,
		    CreateSelectivityOptionalFilterExpression(lower->expr->Copy(), LogicalType::BIGINT, threshold, vectors),
		    CreateSelectivityOptionalFilterExpression(upper->expr->Copy(), LogicalType::BIGINT, threshold, vectors));
	}
	if (!mandatory) {
		return make_uniq<ExpressionFilter>(std::move(optional));
	}
	auto required =
	    ExpressionFilter::CreateComparisonFilter(ExpressionType::COMPARE_GREATERTHANOREQUALTO, Value::BIGINT(2000));
	return make_uniq<ExpressionFilter>(make_uniq<BoundConjunctionExpression>(
	    ExpressionType::CONJUNCTION_AND, required->expr->Copy(), std::move(optional)));
}

TEST_CASE("Pure filter caches expose borrowed masks with root lifetime checks", "[filter][adaptive_cache]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto entry = DictionaryVector::CreateReusableDictionary(LogicalType::BIGINT, 4);
	auto &dictionary = entry->data;
	{
		auto writer = FlatVector::Writer<int64_t>(dictionary, 4);
		writer.WriteValue(1);
		writer.WriteValue(2500);
		writer.WriteValue(3000);
		writer.WriteNull();
	}
	auto lower =
	    ExpressionFilter::CreateComparisonFilter(ExpressionType::COMPARE_GREATERTHANOREQUALTO, Value::BIGINT(2000));
	auto upper =
	    ExpressionFilter::CreateComparisonFilter(ExpressionType::COMPARE_LESSTHANOREQUALTO, Value::BIGINT(2700));
	ExpressionFilter filter(make_uniq<BoundConjunctionExpression>(ExpressionType::CONJUNCTION_AND, lower->expr->Copy(),
	                                                              upper->expr->Copy()));
	auto state = TableFilterState::Initialize(*con.context, filter);
	auto cache = state->CreateCache(dictionary, dictionary.size());
	auto mask = cache->GetPureMask();
	REQUIRE(mask.has_value());
	REQUIRE(mask->size() == dictionary.size());
	REQUIRE_FALSE((*mask)[0]);
	REQUIRE((*mask)[1]);
	REQUIRE_FALSE((*mask)[2]);
	REQUIRE_FALSE((*mask)[3]);
	REQUIRE(mask->data() == cache->GetPureMask()->data());
	SelectionVector codes(4), selected;
	codes.set_index(0, 2);
	codes.set_index(1, 1);
	codes.set_index(2, 1);
	codes.set_index(3, 0);
	Vector result(LogicalType::BIGINT);
	idx_t count = 4;
	cache->FilterDictionary(entry, codes, 4, result, selected, count);
	REQUIRE(count == 2);
	REQUIRE(selected.get_index(0) == 1);
	REQUIRE(selected.get_index(1) == 2);
	REQUIRE(result.GetVectorType() == VectorType::CONSTANT_VECTOR);
	REQUIRE(result.GetValue(1) == Value::BIGINT(2500));

	auto replacement = state->CreateCache(dictionary, dictionary.size());
	state.reset();
	REQUIRE_FALSE(cache->CanAcceptAll());
	REQUIRE_FALSE(cache->CanSkipAll());
#ifndef DUCKDB_CRASH_ON_ASSERT
	REQUIRE_THROWS_WITH(cache->FilterDictionary(entry, codes, 4, result, selected, count),
	                    Catch::Contains("Filter cache outlived its filter state"));
	REQUIRE_THROWS_WITH(cache->GetPureMask(), Catch::Contains("Filter cache outlived its filter state"));
	REQUIRE_THROWS_WITH(replacement->GetPureMask(), Catch::Contains("Filter cache outlived its filter state"));
#endif
}

TEST_CASE("A singleton NULL dictionary match retains row indices", "[filter][adaptive_cache]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto entry = DictionaryVector::CreateReusableDictionary(LogicalType::BIGINT, 2);
	{
		auto writer = FlatVector::Writer<int64_t>(entry->data, 2);
		writer.WriteValue(42);
		writer.WriteNull();
	}
	ExpressionFilter filter(ExpressionFilter::CreateNullCheckExpression(
	    make_uniq<BoundReferenceExpression>(LogicalType::BIGINT, 0), ExpressionType::OPERATOR_IS_NULL));
	auto state = TableFilterState::Initialize(*con.context, filter);
	auto cache = state->CreateCache(entry->data, entry->data.size());
	SelectionVector codes(3), selected;
	codes.set_index(0, 1);
	codes.set_index(1, 0);
	codes.set_index(2, 1);
	Vector result(LogicalType::BIGINT);
	idx_t count = 3;
	cache->FilterDictionary(entry, codes, 3, result, selected, count);
	REQUIRE(count == 2);
	REQUIRE(selected.get_index(0) == 0);
	REQUIRE(selected.get_index(1) == 2);
	REQUIRE(result.GetVectorType() == VectorType::DICTIONARY_VECTOR);
	REQUIRE(result.GetValue(0).IsNull());
	REQUIRE(result.GetValue(2).IsNull());
}

TEST_CASE("Singleton dictionary output preserves physical row positions and string lifetime",
          "[filter][adaptive_cache]") {
	DuckDB db(nullptr);
	Connection con(db);
	const string expected = "a matching string too long to inline";
	Vector result(LogicalType::VARCHAR);
	SelectionVector selected(2);
	{
		auto dictionary = DictionaryVector::CreateReusableDictionary(LogicalType::VARCHAR, 2);
		{
			auto writer = FlatVector::Writer<string_t>(dictionary->data, 2);
			writer.WriteValue(string_t("other"));
			writer.WriteValue(string_t(expected));
		}
		auto filter = ExpressionFilter::CreateComparisonFilter(ExpressionType::COMPARE_EQUAL, Value(expected));
		auto state = TableFilterState::Initialize(*con.context, *filter);
		auto cache = state->CreateCache(dictionary->data, dictionary->data.size());

		// Row 0 also matches the predicate, but an earlier filter excluded it.
		SelectionVector codes(4);
		codes.set_index(0, 1);
		codes.set_index(1, 0);
		codes.set_index(2, 0);
		codes.set_index(3, 1);
		selected.set_index(0, 1);
		selected.set_index(1, 3);
		idx_t selected_count = 2;
		cache->FilterDictionary(dictionary, codes, 4, result, selected, selected_count);
		REQUIRE(selected_count == 1);
		REQUIRE(selected.get_index(0) == 3);
	}
	REQUIRE(result.size() == 4);
	REQUIRE(result.GetVectorType() == VectorType::CONSTANT_VECTOR);
	auto retained = Vector::Ref(result);
	result.Slice(selected, 1);
	REQUIRE(result.size() == 1);
	REQUIRE(result.GetValue(0) == Value(expected));
	REQUIRE(retained.size() == 4);
	REQUIRE(retained.GetValue(3) == Value(expected));
}

TEST_CASE("Adaptive roots never expose a static pure mask", "[filter][adaptive_cache]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto entry = DictionaryVector::CreateReusableDictionary(LogicalType::BIGINT, 1);
	{
		auto writer = FlatVector::Writer<int64_t>(entry->data, 1);
		writer.WriteValue(3000);
	}
	float threshold;
	idx_t vectors;
	GetThresholdAndVectorsToCheck(SelectivityOptionalFilterType::MIN_MAX, threshold, vectors);
	for (bool mandatory : {false, true}) {
		auto filter = AdaptiveCacheFilter(mandatory);
		auto state = TableFilterState::Initialize(*con.context, *filter);
		auto cache = state->CreateCache(entry->data, entry->data.size());
		for (idx_t batch = 0; batch <= vectors; batch++) {
			if (batch == vectors) {
				REQUIRE(cache->CanAcceptAll());
			}
			REQUIRE_FALSE(cache->GetPureMask().has_value());
			idx_t count = STANDARD_VECTOR_SIZE;
			Vector result(LogicalType::BIGINT);
			SelectionVector selected;
			cache->FilterDictionary(entry, *ConstantVector::ZeroSelectionVector(), STANDARD_VECTOR_SIZE, result,
			                        selected, count);
			REQUIRE(count == STANDARD_VECTOR_SIZE);
			REQUIRE(result.GetVectorType() == VectorType::DICTIONARY_VECTOR);
		}
	}
}

TEST_CASE("Accept-all cache checks preserve adaptive recovery and mandatory masks", "[filter][adaptive_cache]") {
	DuckDB db(nullptr);
	Connection con(db);
	float threshold;
	idx_t vectors;
	GetThresholdAndVectorsToCheck(SelectivityOptionalFilterType::MIN_MAX, threshold, vectors);
	Vector dictionary(LogicalType::BIGINT, 2);
	{
		auto writer = FlatVector::Writer<int64_t>(dictionary, 2);
		writer.WriteValue(1);
		writer.WriteValue(3000);
	}
	SelectionVector codes(STANDARD_VECTOR_SIZE);
	for (idx_t row = 0; row < STANDARD_VECTOR_SIZE; row++) {
		codes.set_index(row, 1);
	}
	for (bool mandatory : {false, true}) {
		auto filter = AdaptiveCacheFilter(mandatory);
		auto state = TableFilterState::Initialize(*con.context, *filter);
		auto oracle = TableFilterState::Initialize(*con.context, *filter);
		auto cache = state->CreateCache(dictionary, dictionary.size());
		REQUIRE_FALSE(cache->CanAcceptAll());
		Vector input(Value::BIGINT(3000), count_t(STANDARD_VECTOR_SIZE));
		for (idx_t batch = 0; batch < vectors; batch++) {
			SelectionVector selected, expected;
			idx_t count = STANDARD_VECTOR_SIZE, expected_count = count;
			cache->Filter(codes, selected, count);
			ColumnSegment::FilterSelection(expected, input, *oracle, STANDARD_VECTOR_SIZE, expected_count);
			REQUIRE(count == expected_count);
		}
		// The mandatory mask distinguishes 1 from 3000 even while optional predicates are paused.
		REQUIRE(cache->CanAcceptAll() == !mandatory);
		for (idx_t batch = 0; batch < 2 * vectors; batch++) {
			CAPTURE(mandatory, batch);
			const auto accepts_all = cache->CanAcceptAll();
			REQUIRE(cache->CanAcceptAll() == accepts_all);
			SelectionVector selected, expected, no_codes;
			idx_t count = STANDARD_VECTOR_SIZE, expected_count = count;
			Vector tail(Value::BIGINT(1), count_t(STANDARD_VECTOR_SIZE));
			cache->Filter(accepts_all ? no_codes : codes, selected, count);
			// The encoded input must correspond to whichever code path is being tested.
			ColumnSegment::FilterSelection(expected, input, *oracle, STANDARD_VECTOR_SIZE, expected_count);
			REQUIRE(count == expected_count);
			// Exercise rejection and recovery using the lower dictionary entry next.
			for (idx_t row = 0; row < STANDARD_VECTOR_SIZE; row++) {
				codes.set_index(row, 0);
			}
			count = expected_count = STANDARD_VECTOR_SIZE;
			selected = SelectionVector();
			expected = SelectionVector();
			const auto tail_accepts_all = cache->CanAcceptAll();
			cache->Filter(tail_accepts_all ? no_codes : codes, selected, count);
			ColumnSegment::FilterSelection(expected, tail, *oracle, STANDARD_VECTOR_SIZE, expected_count);
			REQUIRE(count == expected_count);
			for (idx_t row = 0; row < STANDARD_VECTOR_SIZE; row++) {
				codes.set_index(row, 1);
			}
		}
		state.reset();
		REQUIRE_FALSE(cache->CanAcceptAll());
	}
}

TEST_CASE("Dense optional batches avoid selections while feedback measures the predicate", "[filter][adaptive_cache]") {
	DuckDB db(nullptr);
	Connection con(db);
	float threshold;
	idx_t vectors;
	GetThresholdAndVectorsToCheck(SelectivityOptionalFilterType::MIN_MAX, threshold, vectors);
	auto filter = AdaptiveCacheFilter(false);
	auto state = TableFilterState::Initialize(*con.context, *filter);
	auto oracle = TableFilterState::Initialize(*con.context, *filter);
	Vector dictionary(LogicalType::BIGINT, 2);
	{
		auto writer = FlatVector::Writer<int64_t>(dictionary, 2);
		writer.WriteValue(1);
		writer.WriteValue(3000);
	}
	auto cache = state->CreateCache(dictionary, dictionary.size());
	SelectionVector codes(STANDARD_VECTOR_SIZE);
	// These two batches distinguish predicate feedback from the number of rows returned after bypassing.
	const auto dense_count = idx_t(STANDARD_VECTOR_SIZE * double(threshold)) + 1;
	const auto selective_count = idx_t(STANDARD_VECTOR_SIZE * (2 * double(threshold) - 1)) + 1;
	if (dense_count > STANDARD_VECTOR_SIZE || selective_count >= dense_count ||
	    double(dense_count + selective_count) / (2 * STANDARD_VECTOR_SIZE) >= threshold) {
		// Small vectors cannot contain this near-full counterexample.
		return;
	}
	REQUIRE(double(dense_count) / STANDARD_VECTOR_SIZE >= threshold);
	REQUIRE(double(selective_count) / STANDARD_VECTOR_SIZE < threshold);
	REQUIRE(double(dense_count + selective_count) / (2 * STANDARD_VECTOR_SIZE) < threshold);
	REQUIRE(double(STANDARD_VECTOR_SIZE + selective_count) / (2 * STANDARD_VECTOR_SIZE) >= threshold);
	for (idx_t batch = 0; batch < vectors; batch++) {
		const auto accepted = batch % 2 == 0 ? dense_count : selective_count;
		Vector input(LogicalType::BIGINT, STANDARD_VECTOR_SIZE);
		{
			auto writer = FlatVector::Writer<int64_t>(input, STANDARD_VECTOR_SIZE);
			for (idx_t row = 0; row < STANDARD_VECTOR_SIZE; row++) {
				codes.set_index(row, row < accepted ? 1 : 0);
				writer.WriteValue(row < accepted ? 3000 : 1);
			}
		}
		SelectionVector selected, expected;
		idx_t count = STANDARD_VECTOR_SIZE, expected_count = count;
		cache->Filter(codes, selected, count);
		ColumnSegment::FilterSelection(expected, input, *oracle, STANDARD_VECTOR_SIZE, expected_count);
		REQUIRE(count == (batch % 2 == 0 ? STANDARD_VECTOR_SIZE : selective_count));
		REQUIRE(count == expected_count);
		if (batch % 2 == 0) {
			REQUIRE_FALSE(selected.IsSet());
			REQUIRE_FALSE(expected.IsSet());
		}
	}
	REQUIRE_FALSE(cache->CanAcceptAll());
	for (idx_t row = 0; row < STANDARD_VECTOR_SIZE; row++) {
		codes.set_index(row, row == 0 ? 0 : 1);
	}
	state = TableFilterState::Initialize(*con.context, *filter);
	cache = state->CreateCache(dictionary, dictionary.size());
	SelectionVector selected;
	idx_t prefix_count = STANDARD_VECTOR_SIZE - 1;
	if (double(prefix_count - 1) / prefix_count < threshold) {
		return;
	}
	cache->Filter(codes, selected, prefix_count);
	REQUIRE(prefix_count == STANDARD_VECTOR_SIZE - 1);
	REQUIRE_FALSE(selected.IsSet());
}

TEST_CASE("Dense optional selection bypass preserves mandatory filters in either order", "[filter][adaptive_cache]") {
	DuckDB db(nullptr);
	Connection con(db);
	float threshold;
	idx_t vectors;
	GetThresholdAndVectorsToCheck(SelectivityOptionalFilterType::MIN_MAX, threshold, vectors);
	if (STANDARD_VECTOR_SIZE <= 2 || double(STANDARD_VECTOR_SIZE - 2) / STANDARD_VECTOR_SIZE < threshold) {
		return;
	}
	auto lower =
	    ExpressionFilter::CreateComparisonFilter(ExpressionType::COMPARE_GREATERTHANOREQUALTO, Value::BIGINT(2700));
	auto required =
	    ExpressionFilter::CreateComparisonFilter(ExpressionType::COMPARE_GREATERTHANOREQUALTO, Value::BIGINT(2000));
	auto optional =
	    CreateSelectivityOptionalFilterExpression(lower->expr->Copy(), LogicalType::BIGINT, threshold, vectors);
	Vector dictionary(LogicalType::BIGINT, 3), input(LogicalType::BIGINT, STANDARD_VECTOR_SIZE);
	{
		auto writer = FlatVector::Writer<int64_t>(dictionary, 3);
		writer.WriteValue(1);
		writer.WriteValue(2500);
		writer.WriteValue(3000);
	}
	SelectionVector codes(STANDARD_VECTOR_SIZE);
	{
		auto writer = FlatVector::Writer<int64_t>(input, STANDARD_VECTOR_SIZE);
		for (idx_t row = 0; row < STANDARD_VECTOR_SIZE; row++) {
			codes.set_index(row, row < 2 ? row : 2);
			writer.WriteValue(row == 0 ? 1 : (row == 1 ? 2500 : 3000));
		}
	}
	for (bool mandatory_first : {false, true}) {
		ExpressionFilter filter(make_uniq<BoundConjunctionExpression>(
		    ExpressionType::CONJUNCTION_AND, mandatory_first ? required->expr->Copy() : optional->Copy(),
		    mandatory_first ? optional->Copy() : required->expr->Copy()));
		auto state = TableFilterState::Initialize(*con.context, filter);
		auto oracle = TableFilterState::Initialize(*con.context, filter);
		auto cache = state->CreateCache(dictionary, dictionary.size());
		for (idx_t batch = 0; batch <= vectors; batch++) {
			CAPTURE(mandatory_first, batch);
			SelectionVector selected, expected;
			idx_t count = STANDARD_VECTOR_SIZE, expected_count = count;
			cache->Filter(codes, selected, count);
			ColumnSegment::FilterSelection(expected, input, *oracle, STANDARD_VECTOR_SIZE, expected_count);
			const auto rejected = mandatory_first && batch < vectors ? 2 : 1;
			REQUIRE(count == STANDARD_VECTOR_SIZE - rejected);
			REQUIRE(count == expected_count);
			for (idx_t row = 0; row < count; row++) {
				REQUIRE(selected.get_index(row) == expected.get_index(row));
				REQUIRE(selected.get_index(row) != 0);
			}
		}
	}
}

TEST_CASE("Filter cache capabilities reject mutable, throwing, and unsupported adaptive expressions",
          "[filter][adaptive_cache]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto dynamic_data = make_shared_ptr<DynamicFilterData>(ExpressionType::COMPARE_GREATERTHAN, Value::BIGINT(1));
	ExpressionFilter dynamic_filter(CreateDynamicFilterExpression(dynamic_data, LogicalType::BIGINT));
	REQUIRE_FALSE(TableFilterState::Initialize(*con.context, dynamic_filter)->can_cache);

	auto adaptive = AdaptiveCacheFilter(false);
	auto comparison = ExpressionFilter::CreateComparisonFilter(ExpressionType::COMPARE_EQUAL, Value::BIGINT(1));
	ExpressionFilter disjunction(make_uniq<BoundConjunctionExpression>(
	    ExpressionType::CONJUNCTION_OR, adaptive->expr->Copy(), comparison->expr->Copy()));
	auto disjunction_state = TableFilterState::Initialize(*con.context, disjunction);
	REQUIRE_FALSE(disjunction_state->Cast<ExpressionFilterState>().can_cache_result);
	REQUIRE_FALSE(disjunction_state->can_cache);

	float threshold;
	idx_t vectors;
	GetThresholdAndVectorsToCheck(SelectivityOptionalFilterType::MIN_MAX, threshold, vectors);
	auto throwing = BoundCastExpression::AddCastToType(
	    *con.context, make_uniq<BoundReferenceExpression>(LogicalType::VARCHAR, 0), LogicalType::BOOLEAN);
	REQUIRE(throwing->CanThrow());
	ExpressionFilter hidden_throw(
	    CreateSelectivityOptionalFilterExpression(std::move(throwing), LogicalType::VARCHAR, threshold, vectors));
	REQUIRE_FALSE(TableFilterState::Initialize(*con.context, hidden_throw)->can_cache);
}

TEST_CASE("Adaptive predicate caches share row feedback with fallback", "[filter][adaptive_cache]") {
	const auto in_filter = GENERATE(false, true);
	DuckDB db(nullptr);
	Connection con(db);
	Vector dictionary(LogicalType::BIGINT, 6);
	{
		auto writer = FlatVector::Writer<int64_t>(dictionary, 6);
		for (auto value : {int64_t(1), int64_t(2500), int64_t(2900), int64_t(3000), int64_t(3100)}) {
			writer.WriteValue(value);
		}
		writer.WriteNull();
	}
	for (const bool mandatory : {false, true}) {
		auto filter = AdaptiveCacheFilter(mandatory, in_filter);
		auto state = TableFilterState::Initialize(*con.context, *filter);
		auto oracle = TableFilterState::Initialize(*con.context, *filter);
		REQUIRE(state->can_cache);
		REQUIRE_FALSE(state->Cast<ExpressionFilterState>().can_cache_result);
		auto cache = state->CreateCache(dictionary, dictionary.size());
		REQUIRE(cache->IsValidFor(*state));
		bool saw_pause = false, saw_recovery = false;
		for (idx_t batch = 0; batch < 60; batch++) {
			CAPTURE(mandatory, batch);
			Vector input(LogicalType::BIGINT, STANDARD_VECTOR_SIZE);
			SelectionVector codes(STANDARD_VECTOR_SIZE), incoming(STANDARD_VECTOR_SIZE);
			idx_t count = 0;
			idx_t matching_count = 0;
			{
				auto writer = FlatVector::Writer<int64_t>(input, STANDARD_VECTOR_SIZE);
				auto values = dictionary.Values<int64_t>();
				for (idx_t row = 0; row < STANDARD_VECTOR_SIZE; row++) {
					// Only the optional lower bound or IN predicate rejects these values, in either order.
					const auto code = batch < 6 || (batch + row) % 4 == 0 ? 3 : 1;
					codes.set_index(row, code);
					const auto value = values[code];
					if (value.IsValid()) {
						writer.WriteValue(value.GetValue());
					} else {
						writer.WriteNull();
					}
					if (batch % 11 != 10 && (batch < 6 || row % 3 != 1)) {
						incoming.set_index(count++, row);
						matching_count += code == 3;
					}
				}
			}
			SelectionVector selected, expected;
			if (count != STANDARD_VECTOR_SIZE) {
				selected.Initialize(incoming);
				expected.Initialize(incoming);
			}
			auto actual_count = count;
			auto expected_count = count;
			if (batch % 7 == 0) {
				ColumnSegment::FilterSelection(selected, input, *state, STANDARD_VECTOR_SIZE, actual_count);
			} else {
				cache->Filter(codes, selected, actual_count);
			}
			ColumnSegment::FilterSelection(expected, input, *oracle, STANDARD_VECTOR_SIZE, expected_count);
			REQUIRE(actual_count == expected_count);
			for (idx_t row = 0; row < actual_count; row++) {
				REQUIRE(selected.get_index(row) == expected.get_index(row));
			}
			if (batch >= 6 && count > matching_count) {
				saw_pause |= actual_count == count;
				saw_recovery |= saw_pause && actual_count == matching_count;
			}
			if (batch == 5 || batch == 6 || batch == 10) {
				cache = state->CreateCache(dictionary, dictionary.size());
			}
		}
		REQUIRE(saw_pause);
		REQUIRE(saw_recovery);
		auto replacement = TableFilterState::Initialize(*con.context, *filter);
		REQUIRE_FALSE(cache->IsValidFor(*replacement));
		state.reset();
		REQUIRE_FALSE(cache->CanAcceptAll());
		REQUIRE_FALSE(cache->CanSkipAll());
#ifndef DUCKDB_CRASH_ON_ASSERT
		SelectionVector codes;
		SelectionVector selected;
		idx_t count = 1;
		REQUIRE_THROWS_WITH(cache->Filter(codes, selected, count),
		                    Catch::Contains("Filter cache outlived its filter state"));
#endif
	}
}

TEST_CASE("Constant cached batches preserve adaptive feedback and mandatory predicates", "[filter][adaptive_cache]") {
	const auto in_filter = GENERATE(false, true);
	DuckDB db(nullptr);
	Connection con(db);
	vector<Value> keys {Value::BIGINT(1),    Value::BIGINT(2500), Value::BIGINT(2900),
	                    Value::BIGINT(3000), Value::BIGINT(3100), Value(LogicalType::BIGINT)};
	Vector dictionary(LogicalType::BIGINT, keys.size());
	{
		auto writer = FlatVector::Writer<int64_t>(dictionary, keys.size());
		for (const auto &key : keys) {
			if (key.IsNull()) {
				writer.WriteNull();
			} else {
				writer.WriteValue(key.GetValue<int64_t>());
			}
		}
	}
	for (bool mandatory : {false, true}) {
		auto filter = AdaptiveCacheFilter(mandatory, in_filter);
		auto state = TableFilterState::Initialize(*con.context, *filter);
		auto oracle = TableFilterState::Initialize(*con.context, *filter);
		auto cache = state->CreateCache(dictionary, dictionary.size());
		bool saw_pause = false, saw_recovery = false;
		for (idx_t batch = 0; batch < 60; batch++) {
			CAPTURE(mandatory, batch);
			const auto code = batch < 6 || batch % 4 == 0 ? 3 : 1;
			Vector input(keys[code], count_t(STANDARD_VECTOR_SIZE));
			idx_t count = batch > 6 && batch % 11 == 0 ? 0 : STANDARD_VECTOR_SIZE;
			const auto input_count = count;
			idx_t expected_count = count;
			SelectionVector expected;
			ColumnSegment::FilterSelection(expected, input, *oracle, STANDARD_VECTOR_SIZE, expected_count);
			cache->FilterConstant(code, count);
			REQUIRE(count == expected_count);
			if (code == 1 && input_count > 0) {
				saw_pause |= count == input_count;
				saw_recovery |= saw_pause && count == 0;
			}
			if (batch == 5 || batch == 6) {
				cache = state->CreateCache(dictionary, dictionary.size());
			}
		}
		REQUIRE(saw_pause);
		REQUIRE(saw_recovery);
		if (mandatory) {
			// Mandatory failures must still be rejected immediately after the optional children pause.
			for (const idx_t code : {0, 5}) {
				auto mandatory_state = TableFilterState::Initialize(*con.context, *filter);
				auto mandatory_cache = mandatory_state->CreateCache(dictionary, dictionary.size());
				for (idx_t batch = 0; batch < 6; batch++) {
					idx_t count = STANDARD_VECTOR_SIZE;
					mandatory_cache->FilterConstant(3, count);
					REQUIRE(count == STANDARD_VECTOR_SIZE);
				}
				idx_t count = STANDARD_VECTOR_SIZE;
				mandatory_cache->FilterConstant(code, count);
				REQUIRE(count == 0);
			}
		}
		state.reset();
		REQUIRE_FALSE(cache->CanAcceptAll());
		REQUIRE_FALSE(cache->CanSkipAll());
#ifndef DUCKDB_CRASH_ON_ASSERT
		idx_t count = STANDARD_VECTOR_SIZE;
		REQUIRE_THROWS_WITH(cache->FilterConstant(0, count), Catch::Contains("Filter cache outlived its filter state"));
#endif
	}
}

TEST_CASE("ComparisonFilterExecutor constant vector fast path matches flat evaluation", "[filter][adaptive_cache]") {
	DuckDB db(nullptr);
	Connection con(db);
	const auto float_nan = Value::FLOAT(std::numeric_limits<float>::quiet_NaN());
	const auto nan = Value::DOUBLE(std::numeric_limits<double>::quiet_NaN());
	struct ConstantComparisonCase {
		Value input;
		Value predicate;
	};
	const vector<ConstantComparisonCase> cases {
	    {Value::BOOLEAN(true), Value::BOOLEAN(false)},
	    {Value::BOOLEAN(true), Value::BOOLEAN(true)},
	    {Value::TINYINT(-3), Value::TINYINT(7)},
	    {Value::SMALLINT(12), Value::SMALLINT(12)},
	    {Value::INTEGER(42), Value::INTEGER(42)},
	    {Value::INTEGER(42), Value::INTEGER(99)},
	    {Value::BIGINT(-5), Value::BIGINT(5)},
	    {Value::HUGEINT(hugeint_t(1, 2)), Value::HUGEINT(hugeint_t(1, 3))},
	    {Value::UTINYINT(4), Value::UTINYINT(4)},
	    {Value::USMALLINT(10), Value::USMALLINT(20)},
	    {Value::UINTEGER(30), Value::UINTEGER(30)},
	    {Value::UBIGINT(100), Value::UBIGINT(200)},
	    {Value::UHUGEINT(uhugeint_t(2, 5)), Value::UHUGEINT(uhugeint_t(2, 5))},
	    {Value::FLOAT(-0.0f), Value::FLOAT(0.0f)},
	    {float_nan, float_nan},
	    {float_nan, Value::FLOAT(1.0f)},
	    {Value::DOUBLE(-0.0), Value::DOUBLE(0.0)},
	    {nan, nan},
	    {nan, Value::DOUBLE(1.0)},
	    {Value::DOUBLE(1.0), nan},
	    {Value("abc"), Value("abc")},
	    {Value("abc"), Value("abd")},
	    {Value("a_long_non_inlined_string"), Value("a_long_non_inlined_string")},
	    {Value("a_long_non_inlined_string"), Value("a_long_non_inlined_strinh")},
	    {Value::BLOB_RAW(string("a\0b", 3)), Value::BLOB_RAW(string("a\0c", 3))},
	    {Value::INTERVAL(1, 2, 3), Value::INTERVAL(1, 2, 3)},
	    {Value::INTERVAL(1, 2, 3), Value::INTERVAL(1, 2, 4)},
	    {Value(LogicalType::BIGINT), Value::BIGINT(42)},
	    {Value(LogicalType::VARCHAR), Value("abc")},
	    {Value::BIGINT(42), Value(LogicalType::BIGINT)},
	    {Value(LogicalType::BIGINT), Value(LogicalType::BIGINT)},
	};
	const vector<ExpressionType> ops {
	    ExpressionType::COMPARE_EQUAL,       ExpressionType::COMPARE_NOTEQUAL,
	    ExpressionType::COMPARE_GREATERTHAN, ExpressionType::COMPARE_GREATERTHANOREQUALTO,
	    ExpressionType::COMPARE_LESSTHAN,    ExpressionType::COMPARE_LESSTHANOREQUALTO,
	};

	for (const auto &test_case : cases) {
		for (const auto op : ops) {
			const auto input_str = test_case.input.ToString();
			const auto pred_str = test_case.predicate.ToString();
			const auto op_str = ExpressionTypeToString(op);
			CAPTURE(input_str, pred_str, op_str);
			auto filter = ExpressionFilter::CreateComparisonFilter(op, test_case.predicate);
			auto state = TableFilterState::Initialize(*con.context, *filter);
			auto oracle = TableFilterState::Initialize(*con.context, *filter);
			auto &expr_state = state->Cast<ExpressionFilterState>();
			auto &oracle_state = oracle->Cast<ExpressionFilterState>();
			REQUIRE(expr_state.fast_executor);
			REQUIRE(oracle_state.fast_executor);

			for (const bool with_selection : {false, true}) {
				const idx_t scan_count = 8;
				Vector constant_vec(test_case.input, count_t(scan_count));
				REQUIRE(constant_vec.GetVectorType() == VectorType::CONSTANT_VECTOR);
				Vector flat_vec(test_case.input, count_t(scan_count));
				flat_vec.Flatten();
				REQUIRE(flat_vec.GetVectorType() == VectorType::FLAT_VECTOR);

				SelectionVector actual_sel;
				SelectionVector expected_sel;
				idx_t actual_count = scan_count;
				idx_t expected_count = scan_count;
				const sel_t *original_data = nullptr;
				if (with_selection) {
					actual_sel.Initialize(3);
					expected_sel.Initialize(3);
					const sel_t rows[3] {1, 4, 7};
					for (idx_t i = 0; i < 3; i++) {
						actual_sel.set_index(i, rows[i]);
						expected_sel.set_index(i, rows[i]);
					}
					actual_count = 3;
					expected_count = 3;
					original_data = actual_sel.data();
				}

				const auto returned =
				    expr_state.fast_executor->FilterSelection(actual_sel, constant_vec, scan_count, actual_count);
				oracle_state.fast_executor->FilterSelection(expected_sel, flat_vec, scan_count, expected_count);
				REQUIRE(returned == actual_count);
				REQUIRE(actual_count == expected_count);
				if (actual_count > 0) {
					REQUIRE(actual_sel.IsSet() == with_selection);
					if (with_selection) {
						REQUIRE(actual_sel.data() == original_data);
					}
					for (idx_t i = 0; i < actual_count; i++) {
						REQUIRE(actual_sel.get_index(i) == expected_sel.get_index(i));
					}
				}
			}

			Vector empty_vec(test_case.input, count_t(8));
			SelectionVector empty_sel;
			idx_t zero_count = 0;
			REQUIRE(expr_state.fast_executor->FilterSelection(empty_sel, empty_vec, 8, zero_count) == 0);
			REQUIRE(zero_count == 0);
		}
	}
}
