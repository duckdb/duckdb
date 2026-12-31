#include "catch.hpp"
#include "duckdb.hpp"
#include "duckdb/common/vector/fsst_vector.hpp"
#include "duckdb/common/vector/vector_iterator.hpp"
#include "duckdb/common/vector/vector_writer.hpp"
#include "duckdb/execution/adaptive_filter.hpp"
#include "duckdb/execution/expression_executor.hpp"
#include "duckdb/function/function_binder.hpp"
#include "duckdb/planner/expression/bound_case_expression.hpp"
#include "duckdb/planner/expression/bound_cast_expression.hpp"
#include "duckdb/planner/expression/bound_conjunction_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/expression/bound_lambda_expression.hpp"
#include "duckdb/planner/expression/bound_lambdaref_expression.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/planner/expression/bound_operator_expression.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"
#include "duckdb/planner/filter/table_filter_functions.hpp"
#include "duckdb/storage/table/scan_state.hpp"
#include "fsst.h"

using namespace duckdb; // NOLINT

TEST_CASE("Adaptive filter trials stop when they cannot improve the previous order", "[adaptive_filter]") {
	BoundConjunctionExpression expression(ExpressionType::CONJUNCTION_AND,
	                                      make_uniq<BoundReferenceExpression>(LogicalType::BOOLEAN, 0),
	                                      make_uniq<BoundReferenceExpression>(LogicalType::BOOLEAN, 1));
	AdaptiveFilter filter(expression);
	// Warm up and measure the original order before the first (guaranteed) swap.
	for (idx_t i = 0; i < 25; i++) {
		filter.AdaptRuntimeStatistics(1);
	}
	REQUIRE(filter.GetPermutation()[0] == 1);

	SECTION("One expensive chunk exhausts the trial budget") {
		filter.AdaptRuntimeStatistics(11);
		REQUIRE(filter.GetPermutation()[0] == 0);
	}
	SECTION("Several chunks exhaust the trial budget") {
		filter.AdaptRuntimeStatistics(6);
		REQUIRE(filter.GetPermutation()[0] == 1);
		filter.AdaptRuntimeStatistics(4);
		REQUIRE(filter.GetPermutation()[0] == 0);
	}
	SECTION("An initially slower trial can still improve overall") {
		filter.AdaptRuntimeStatistics(2);
		for (idx_t i = 0; i < 9; i++) {
			filter.AdaptRuntimeStatistics(0.5);
		}
		REQUIRE(filter.GetPermutation()[0] == 1);
	}
	SECTION("A tie is rejected only when its budget is exhausted") {
		for (idx_t i = 0; i < 9; i++) {
			filter.AdaptRuntimeStatistics(1);
			REQUIRE(filter.GetPermutation()[0] == 1);
		}
		filter.AdaptRuntimeStatistics(1);
		REQUIRE(filter.GetPermutation()[0] == 0);
	}
}

TEST_CASE("Adaptive filter reads the clock only for a trial", "[adaptive_filter]") {
	BoundConjunctionExpression expression(ExpressionType::CONJUNCTION_AND,
	                                      make_uniq<BoundReferenceExpression>(LogicalType::BOOLEAN, 0),
	                                      make_uniq<BoundReferenceExpression>(LogicalType::BOOLEAN, 1));
	AdaptiveFilter filter(expression);
	auto starts_clock = [&]() {
		return TimePoint::ElapsedNanos(TimePoint(), filter.BeginFilter().monotonic_start) > 0;
	};
	// Warmup durations are discarded and must not skew the first baseline mean.
	for (idx_t i = 0; i < 5; i++) {
		REQUIRE_FALSE(starts_clock());
		filter.AdaptRuntimeStatistics(1000);
	}
	REQUIRE(filter.GetPermutation()[0] == 0);
	idx_t untimed_intervals = 0;
	for (idx_t interval = 0; interval < 200; interval++) {
		const bool timed = starts_clock();
		for (idx_t i = 0; i < 20; i++) {
			REQUIRE(starts_clock() == timed);
			filter.AdaptRuntimeStatistics(1);
		}
		// Only a timed interval ends in a trial.
		REQUIRE((filter.GetPermutation()[0] == 1) == timed);
		if (timed) {
			REQUIRE(starts_clock());
			filter.AdaptRuntimeStatistics(10);
			REQUIRE(filter.GetPermutation()[0] == 0);
		} else {
			untimed_intervals++;
		}
	}
	REQUIRE(untimed_intervals > 0);
}

TEST_CASE("ScanFilterInfo skips adaptive filter updates with at most one active filter", "[adaptive_filter]") {
	DuckDB db(nullptr);
	Connection con(db);
	TableFilterSet filters;
	filters.PushFilter(ProjectionIndex(0),
	                   ExpressionFilter::CreateComparisonFilter(ExpressionType::COMPARE_EQUAL, Value::INTEGER(1)));
	filters.PushFilter(ProjectionIndex(1),
	                   ExpressionFilter::CreateComparisonFilter(ExpressionType::COMPARE_EQUAL, Value::INTEGER(2)));
	vector<StorageIndex> column_ids {StorageIndex(0), StorageIndex(1)};
	TableScanState scan_state;
	scan_state.Initialize(column_ids, *con.context, filters);
	auto &filter_info = scan_state.GetFilterInfo();
	REQUIRE(filter_info.GetAdaptiveFilter());
	const auto initial_order = filter_info.GetAdaptiveFilter()->GetPermutation();

	// With one of two filters always true, reordering has no effect and BeginFilter/EndFilter is a no-op.
	filter_info.SetFilterAlwaysTrue(0);
	for (idx_t i = 0; i < 25; i++) {
		auto state = filter_info.BeginFilter();
		filter_info.EndFilter(state);
	}
	REQUIRE(filter_info.GetAdaptiveFilter()->GetPermutation() == initial_order);

	// Re-enabling both filters resumes adaptive reordering on the first guaranteed swap at iteration 25.
	filter_info.CheckAllFilters();
	for (idx_t i = 0; i < 24; i++) {
		auto state = filter_info.BeginFilter();
		filter_info.EndFilter(state);
	}
	REQUIRE(filter_info.GetAdaptiveFilter()->GetPermutation() == initial_order);
	auto swap_state = filter_info.BeginFilter();
	filter_info.EndFilter(swap_state);
	REQUIRE(filter_info.GetAdaptiveFilter()->GetPermutation() != initial_order);

	// AdaptiveFilter::BeginFilter/EndFilter is also a no-op with a single filter or disabled permutations.
	TableFilterSet single_filter;
	single_filter.PushFilter(
	    ProjectionIndex(0), ExpressionFilter::CreateComparisonFilter(ExpressionType::COMPARE_EQUAL, Value::INTEGER(1)));
	AdaptiveFilter single_adaptive(single_filter);
	for (idx_t i = 0; i < 30; i++) {
		auto state = single_adaptive.BeginFilter();
		single_adaptive.EndFilter(state);
	}
	REQUIRE(single_adaptive.GetPermutation() == vector<idx_t> {0});

	auto throwing = BoundCastExpression::AddCastToType(
	    *con.context, make_uniq<BoundReferenceExpression>(LogicalType::VARCHAR, 0), LogicalType::BOOLEAN);
	REQUIRE(throwing->CanThrow());
	BoundConjunctionExpression throwing_expr(ExpressionType::CONJUNCTION_AND, std::move(throwing),
	                                         make_uniq<BoundReferenceExpression>(LogicalType::BOOLEAN, 1));
	AdaptiveFilter disabled_adaptive(throwing_expr);
	for (idx_t i = 0; i < 30; i++) {
		auto state = disabled_adaptive.BeginFilter();
		disabled_adaptive.EndFilter(state);
	}
	REQUIRE(disabled_adaptive.GetPermutation() == vector<idx_t> {0, 1});
}

static void VerifyBooleanSelection(ExpressionExecutor &executor, DataChunk &input) {
	auto values = input.data[0].Values<bool>();
	SelectionVector mapping(input.size());
	for (idx_t i = 0; i < input.size(); i++) {
		mapping.set_index(i, (i * 17) % 97);
	}
	for (idx_t count : {0, 1, 7, 8, 9, 63, 64, 65, 129, 193}) {
		DataChunk prefix;
		prefix.InitializeEmpty(input.GetTypes());
		prefix.Slice(input, 0, count);
		for (bool mapped : {false, true}) {
			vector<sel_t> expected_true;
			vector<sel_t> expected_false;
			for (idx_t i = 0; i < count; i++) {
				auto row = mapped ? mapping.get_index(i) : i;
				auto entry = values[row];
				auto &expected = entry.IsValid() && entry.GetValue() ? expected_true : expected_false;
				expected.push_back(NumericCast<sel_t>(row));
			}
			for (idx_t outputs = 1; outputs <= 3; outputs++) {
				INFO("count=" << count << " mapped=" << mapped << " outputs=" << outputs);
				SelectionVector true_sel(input.size());
				SelectionVector false_sel(input.size());
				auto true_count =
				    executor.SelectExpression(mapped ? input : prefix, outputs & 1 ? &true_sel : nullptr,
				                              outputs & 2 ? &false_sel : nullptr, mapped ? &mapping : nullptr, count);
				REQUIRE(true_count == expected_true.size());
				if (outputs & 1) {
					for (idx_t i = 0; i < expected_true.size(); i++) {
						REQUIRE(true_sel.get_index(i) == expected_true[i]);
					}
				}
				if (outputs & 2) {
					for (idx_t i = 0; i < expected_false.size(); i++) {
						REQUIRE(false_sel.get_index(i) == expected_false[i]);
					}
				}
			}
		}
	}
}

TEST_CASE("Default expression selection preserves Boolean representations and row mappings", "[expression_executor]") {
	constexpr idx_t COUNT = 193;
	DuckDB db(nullptr);
	Connection con(db);
	DataChunk input;
	input.Initialize(Allocator::DefaultAllocator(), {LogicalType::BOOLEAN}, COUNT);

	bool nullable = false;
	bool dictionary = false;
	optional<bool> uniform;
	optional<Value> constant;
	SECTION("dense") {
	}
	SECTION("flat true") {
		uniform = true;
	}
	SECTION("flat false") {
		uniform = false;
	}
	SECTION("mixed and entirely null validity words") {
		nullable = true;
	}
	SECTION("dictionary with duplicates") {
		dictionary = true;
	}
	SECTION("dictionary with duplicates and nulls") {
		nullable = true;
		dictionary = true;
	}
	SECTION("constant true") {
		constant = Value::BOOLEAN(true);
	}
	SECTION("constant false") {
		constant = Value::BOOLEAN(false);
	}
	SECTION("constant null") {
		constant = Value(LogicalType::BOOLEAN);
	}

	Vector source(LogicalType::BOOLEAN, COUNT);
	{
		auto writer = FlatVector::Writer<bool>(source, COUNT);
		for (idx_t i = 0; i < COUNT; i++) {
			if (nullable && ((i >= 64 && i < 128) || (i >= 128 && i % 7 == 0))) {
				writer.WriteNull();
			} else {
				writer.WriteValue(uniform ? *uniform : i % 3 == 0);
			}
		}
	}
	if (constant) {
		Vector constant_vector(*constant, count_t(COUNT));
		input.data[0].Reference(constant_vector);
	} else if (dictionary) {
		SelectionVector dictionary_sel(COUNT);
		for (idx_t i = 0; i < COUNT; i++) {
			dictionary_sel.set_index(i, (i * 13) % 97);
		}
		input.data[0].Slice(source, dictionary_sel, COUNT);
	} else {
		input.data[0].Reference(source);
	}
	input.CheckCardinality(COUNT);

	for (bool function : {false, true}) {
		INFO("function=" << function);
		unique_ptr<Expression> expression = make_uniq<BoundReferenceExpression>(LogicalType::BOOLEAN, 0);
		if (function) {
			ScalarFunction identity(
			    "boolean_identity", {}, LogicalType::BOOLEAN,
			    [](DataChunk &args, ExpressionState &, Vector &result) { result.Reference(args.data[0]); });
			identity.GetSignature().AddParameter("input", LogicalType::BOOLEAN);
			REQUIRE(!identity.HasSelectCallback());
			vector<unique_ptr<Expression>> arguments;
			arguments.push_back(std::move(expression));
			expression =
			    make_uniq<BoundFunctionExpression>(BoundScalarFunction(identity), std::move(arguments), nullptr);
		}
		ExpressionExecutor executor(*con.context, *expression);
		VerifyBooleanSelection(executor, input);
	}
}

TEST_CASE("Table filter selection preserves both partitions with mapped input", "[expression_executor]") {
	constexpr idx_t COUNT = 17;
	DuckDB db(nullptr);
	Connection con(db);
	DataChunk input;
	input.Initialize(Allocator::DefaultAllocator(), {LogicalType::BOOLEAN}, COUNT);

	for (idx_t pattern = 0; pattern < 3; pattern++) {
		{
			auto writer = FlatVector::Writer<bool>(input.data[0], COUNT);
			for (idx_t i = 0; i < COUNT; i++) {
				if (pattern == 2 && i % 3 == 2) {
					writer.WriteNull();
				} else {
					writer.WriteValue(pattern == 1 || (pattern == 2 && i % 3 == 0));
				}
			}
		}
		input.CheckCardinality(COUNT);
		auto values = input.data[0].Values<bool>();
		for (idx_t count : {0, 1, 2, 17}) {
			DataChunk prefix;
			prefix.InitializeEmpty(input.GetTypes());
			prefix.Slice(input, 0, count);
			for (bool mapped : {false, true}) {
				for (idx_t outputs = 1; outputs <= 3; outputs++) {
					for (idx_t alias = 0; alias <= 2; alias++) {
						if (alias && (!mapped || !(outputs & alias))) {
							continue;
						}
						INFO("pattern=" << pattern << " count=" << count << " mapped=" << mapped
						                << " outputs=" << outputs << " alias=" << alias);
						SelectionVector mapping(COUNT), true_sel(COUNT), false_sel(COUNT);
						vector<sel_t> expected_true, expected_false;
						for (idx_t i = 0; i < count; i++) {
							auto row = mapped ? (i * 7 + 3) % 11 : i;
							mapping.set_index(i, row);
							auto entry = values[row];
							auto &expected = entry.IsValid() && entry.GetValue() ? expected_true : expected_false;
							expected.push_back(NumericCast<sel_t>(row));
						}
						auto true_output = outputs & 1 ? (alias == 1 ? &mapping : &true_sel) : nullptr;
						auto false_output = outputs & 2 ? (alias == 2 ? &mapping : &false_sel) : nullptr;
						auto expression = CreateSelectivityOptionalFilterExpression(
						    make_uniq<BoundReferenceExpression>(LogicalType::BOOLEAN, 0), LogicalType::BOOLEAN, 1.0f,
						    9);
						ExpressionExecutor executor(*con.context, *expression);
						auto true_count = executor.SelectExpression(mapped ? input : prefix, true_output, false_output,
						                                            mapped ? &mapping : nullptr, count);
						REQUIRE(true_count == expected_true.size());
						if (true_output) {
							for (idx_t i = 0; i < expected_true.size(); i++) {
								REQUIRE(true_output->get_index(i) == expected_true[i]);
							}
						}
						if (false_output) {
							for (idx_t i = 0; i < expected_false.size(); i++) {
								REQUIRE(false_output->get_index(i) == expected_false[i]);
							}
						}
					}
				}
			}
		}
	}
}

TEST_CASE("NULL selection preserves overlapping output views", "[expression_executor]") {
	DuckDB db(nullptr);
	Connection con(db);
	constexpr idx_t count = 128;
	DataChunk input;
	input.Initialize(Allocator::DefaultAllocator(), {LogicalType::INTEGER}, count);
	auto writer = FlatVector::Writer<int32_t>(input.data[0], count);
	for (idx_t i = 0; i < count; ++i) {
		if (i < 15 || i == count - 1) {
			writer.WriteValue(0);
		} else {
			writer.WriteNull();
		}
	}
	input.CheckCardinality(count);

	// Both views have scratch space. Their selected prefixes are adjacent.
	sel_t output[count + 16] {};
	SelectionVector valid(output, count), nulls(output + 16, count);
	BoundOperatorExpression expr(ExpressionType::OPERATOR_IS_NOT_NULL, LogicalType::BOOLEAN,
	                             make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0));
	ExpressionExecutor executor(*con.context, expr);

	REQUIRE(executor.SelectExpression(input, &valid, &nulls, nullptr, count) == 16);
	for (idx_t i = 0; i < 15; ++i) {
		REQUIRE(valid.get_index(i) == i);
	}
	REQUIRE(valid.get_index(15) == count - 1);
	for (idx_t i = 0; i < count - 16; ++i) {
		REQUIRE(nulls.get_index(i) == 15 + i);
	}
}

TEST_CASE("Simple CASE keeps duplicate input occurrences distinct", "[expression_executor]") {
	DuckDB db(nullptr);
	Connection con(db);
	DataChunk input;
	input.Initialize(Allocator::DefaultAllocator(), {LogicalType::INTEGER});
	const auto input_count = MinValue<idx_t>(8, STANDARD_VECTOR_SIZE);
	auto writer = FlatVector::Writer<int32_t>(input.data[0], input_count);
	for (idx_t i = 0; i < input_count; i++) {
		writer.WriteValue(10 + NumericCast<int32_t>(i));
	}
	input.CheckCardinality(input_count);

	ScalarFunction alternate("alternate", {}, LogicalType::BOOLEAN,
	                         [](DataChunk &args, ExpressionState &, Vector &result) {
		                         auto output = FlatVector::Writer<bool>(result, args.size());
		                         for (idx_t i = 0; i < args.size(); i++) {
			                         output.WriteValue(i % 2 == 0);
		                         }
	                         });
	alternate.SetVolatile();
	BoundCaseExpression expr(make_uniq<BoundCaseOperandExpression>(LogicalType::BOOLEAN),
	                         make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0),
	                         make_uniq<BoundConstantExpression>(Value::INTEGER(-1)));
	expr.OperandMutable() =
	    make_uniq<BoundFunctionExpression>(BoundScalarFunction(alternate), vector<unique_ptr<Expression>>(), nullptr);
	ExpressionExecutor executor(*con.context, expr);
	executor.SetChunk(input);
	const auto count = MinValue<idx_t>(4, input_count);
	const auto last_row = input_count - 1;
	SelectionVector selection(count);
	for (idx_t i = 0; i < count; i++) {
		selection.set_index(i, i == 2 ? last_row / 2 : last_row);
	}
	Vector result(LogicalType::INTEGER);
	executor.ExecuteExpression(0, result, selection, count);
	for (idx_t i = 0; i < count; i++) {
		REQUIRE(result.GetValue(i) == Value::INTEGER(i % 2 == 0 ? 10 + selection.get_index(i) : -1));
	}
}

TEST_CASE("TRY restores the outer CASE operand and selected input", "[expression_executor]") {
	DuckDB db;
	Connection con(db);
	ScalarFunction fail("fail", {}, LogicalType::INTEGER, [](DataChunk &, ExpressionState &, Vector &) {
		throw InvalidInputException("inner CASE failed");
	});
	fail.SetFallible();
	auto throw_expr =
	    make_uniq<BoundFunctionExpression>(BoundScalarFunction(fail), vector<unique_ptr<Expression>>(), nullptr);
	auto inner =
	    make_uniq<BoundCaseExpression>(make_uniq<BoundCaseOperandExpression>(LogicalType::BOOLEAN),
	                                   make_uniq<BoundConstantExpression>(Value::INTEGER(0)), std::move(throw_expr));
	// An operand in the body is bound; the same reference in the operand expression is free.
	inner->OperandMutable() =
	    make_uniq<BoundOperatorExpression>(ExpressionType::OPERATOR_NOT, LogicalType::BOOLEAN,
	                                       make_uniq<BoundCaseOperandExpression>(LogicalType::BOOLEAN));
	REQUIRE(BoundCaseOperandExpression::HasFreeReference(*inner));
	inner->OperandMutable() = make_uniq<BoundConstantExpression>(Value::BOOLEAN(false));
	REQUIRE_FALSE(BoundCaseOperandExpression::HasFreeReference(*inner));
	auto try_inner =
	    make_uniq<BoundOperatorExpression>(ExpressionType::OPERATOR_TRY, LogicalType::INTEGER, std::move(inner));
	BoundCaseExpression outer(LogicalType::INTEGER);
	outer.OperandMutable() = make_uniq<BoundConstantExpression>(Value::BOOLEAN(true));
	outer.CaseChecksMutable().push_back(
	    {make_uniq<BoundReferenceExpression>(LogicalType::BOOLEAN, 0), std::move(try_inner)});
	outer.CaseChecksMutable().push_back({make_uniq<BoundCaseOperandExpression>(LogicalType::BOOLEAN),
	                                     make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 1)});
	outer.ElseMutable() = make_uniq<BoundConstantExpression>(Value::INTEGER(-1));

	const auto count = MinValue<idx_t>(4, STANDARD_VECTOR_SIZE);
	DataChunk input;
	input.Initialize(Allocator::DefaultAllocator(), {LogicalType::BOOLEAN, LogicalType::INTEGER});
	auto first_arm = FlatVector::Writer<bool>(input.data[0], count);
	auto payload = FlatVector::Writer<int32_t>(input.data[1], count);
	SelectionVector sel(count);
	for (idx_t i = 0; i < count; i++) {
		first_arm.WriteValue(i == count - 1);
		payload.WriteValue(10 + NumericCast<int32_t>(i));
		sel.set_index(i, count - 1 - i);
	}
	input.CheckCardinality(count);
	ExpressionExecutor executor(*con.context, outer);
	executor.SetChunk(input);
	Vector result(LogicalType::INTEGER);
	executor.ExecuteExpression(0, result, sel, count);
	REQUIRE(result.GetValue(0).IsNull());
	for (idx_t i = 1; i < count; i++) {
		REQUIRE(result.GetValue(i) == Value::INTEGER(10 + sel.get_index(i)));
	}
}

TEST_CASE("An executor that is created from a lambda executes its body", "[expression_executor]") {
	DuckDB db(nullptr);
	Connection con(db);
	// the input chunk of the body of a lambda with two parameters and one capture: the parameters in reverse order,
	// followed by the capture
	DataChunk input;
	input.Initialize(Allocator::DefaultAllocator(), {LogicalType::INTEGER, LogicalType::INTEGER, LogicalType::INTEGER});
	for (idx_t i = 0; i < input.ColumnCount(); i++) {
		auto writer = FlatVector::Writer<int32_t>(input.data[i], 1);
		writer.WriteValue(10 * NumericCast<int32_t>(i + 1));
	}
	input.CheckCardinality(1);

	auto create_lambda = [](LambdaRefKind kind, idx_t index) {
		auto lambda =
		    make_uniq<BoundLambdaExpression>(ExpressionType::LAMBDA, LogicalType::LAMBDA,
		                                     make_uniq<BoundLambdaRefExpression>(LogicalType::INTEGER, kind, index), 2);
		lambda->CapturesMutable().push_back(make_uniq<BoundConstantExpression>(Value::INTEGER(42)));
		return lambda;
	};
	auto execute = [&](ExpressionExecutor &executor) {
		Vector result(LogicalType::INTEGER);
		executor.ExecuteExpression(input, result);
		return result.GetValue(0);
	};

	SECTION("The body reads the parameters and the captures of the lambda, with every kind of context") {
		// the first parameter, the second parameter and the capture
		vector<pair<LambdaRefKind, idx_t>> references {
		    {LambdaRefKind::PARAMETER, 0}, {LambdaRefKind::PARAMETER, 1}, {LambdaRefKind::CAPTURE, 0}};
		vector<int32_t> expected {20, 10, 30};
		for (idx_t i = 0; i < references.size(); i++) {
			auto lambda = create_lambda(references[i].first, references[i].second);
			ExpressionExecutor context_executor(con.context->GetContext(), *lambda);
			ExpressionExecutor client_executor(*con.context, *lambda);
			ExpressionExecutor database_executor(*db.instance, *lambda);
			for (auto executor : {&context_executor, &client_executor, &database_executor}) {
				REQUIRE(executor->expressions == vector<const Expression *> {lambda->LambdaExpr().get()});
			}
			REQUIRE(execute(context_executor) == Value::INTEGER(expected[i]));
			REQUIRE(execute(client_executor) == Value::INTEGER(expected[i]));
			REQUIRE(execute(database_executor) == Value::INTEGER(expected[i]));
		}
	}
	SECTION("A lambda that is passed as an expression is executed like any other expression") {
		// the lambda itself, which the function that it is an argument of evaluates to its captures
		auto lambda = create_lambda(LambdaRefKind::PARAMETER, 0);
		const Expression &expression = *lambda;
		ExpressionExecutor executor(*con.context, expression);
		REQUIRE(executor.expressions == vector<const Expression *> {lambda.get()});
		ExpressionExecutor added_executor(*con.context);
		added_executor.AddExpression(*lambda);
		REQUIRE(added_executor.expressions == vector<const Expression *> {lambda.get()});
	}
#ifndef DUCKDB_CRASH_ON_ASSERT
	SECTION("A reference outside of the body of a lambda is not executed") {
		for (auto kind : {LambdaRefKind::PARAMETER, LambdaRefKind::CAPTURE}) {
			BoundLambdaRefExpression reference(LogicalType::INTEGER, kind, 0);
			ExpressionExecutor executor(*con.context, reference);
			REQUIRE_THROWS_WITH(execute(executor), Catch::Contains("outside of the body of a lambda"));
		}
	}
	SECTION("A reference to a parameter that the lambda does not have is not executed") {
		BoundLambdaRefExpression reference(LogicalType::INTEGER, LambdaRefKind::PARAMETER, 2);
		REQUIRE(reference.InputIndex(3) == 0);
		REQUIRE_THROWS_WITH(reference.InputIndex(2),
		                    Catch::Contains("Reference to parameter 2 of a lambda with 2 parameters"));
		auto lambda = create_lambda(LambdaRefKind::PARAMETER, 2);
		ExpressionExecutor executor(*con.context, *lambda);
		REQUIRE_THROWS_WITH(execute(executor),
		                    Catch::Contains("Reference to parameter 2 of a lambda with 2 parameters"));
	}
#endif
}

TEST_CASE("Struct regexp_extract owns the strings decompressed from an FSST input", "[expression_executor]") {
	DuckDB db(nullptr);
	Connection con(db);
	con.BeginTransaction();

	// without symbols, every byte of an FSST string follows an escape code
	const string value = "a string that is not inlined";
	string compressed;
	for (auto &c : value) {
		compressed += static_cast<char>(FSST_ESC);
		compressed += c;
	}
	buffer_ptr<void> decoder = make_buffer<duckdb_fsst_decoder_t>();
	DataChunk input;
	input.InitializeEmpty({LogicalType::VARCHAR});
	auto &strings = input.data[0];
	FSSTVector::Create(strings, decoder, value.size(), 1);
	FSSTVector::GetCompressedData(strings)[0] =
	    FSSTVector::AddCompressedString(strings, compressed.c_str(), compressed.size());
	FSSTVector::SetCount(strings, 1);
	input.SetChildCardinality(1);

	vector<unique_ptr<Expression>> children;
	children.push_back(make_uniq<BoundReferenceExpression>(LogicalType::VARCHAR, 0));
	children.push_back(make_uniq<BoundConstantExpression>(Value("(zzz)")));
	children.push_back(make_uniq<BoundConstantExpression>(Value::LIST({Value("g")})));
	children.push_back(make_uniq<BoundConstantExpression>(Value("k")));
	auto expr = FunctionBinder(*con.context)
	                .BindScalarFunction(Identifier::DefaultSchema(), "regexp_extract", std::move(children));
	ExpressionExecutor executor(*con.context, *expr);
	Vector result(expr->GetReturnType());
	executor.ExecuteExpression(input, result);
	REQUIRE(result.GetValue(0) == Value::STRUCT({{"g", Value(value)}}));

	// the executor drops its decompressed argument with the next chunk, so the result has to share its heap
	auto &argument = executor.GetStates()[0]->root_state->intermediate_chunk.data[0];
	auto &heap = argument.GetBufferRef()->GetAuxiliaryData();
	REQUIRE(heap);
	REQUIRE(heap.use_count() > 1);
}
