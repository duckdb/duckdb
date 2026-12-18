#include "catch.hpp"
#include "test_helpers.hpp"

#include "duckdb/common/types/selection_result.hpp"
#include "duckdb/common/vector/dictionary_vector.hpp"
#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/common/vector/vector_writer.hpp"
#include "duckdb/planner/expression/bound_comparison_expression.hpp"
#include "duckdb/planner/expression/bound_conjunction_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"
#include "duckdb/planner/table_filter_state.hpp"
#include "duckdb/storage/table/column_segment.hpp"

using namespace duckdb;

namespace {

unique_ptr<Expression> Compare(ExpressionType type, int32_t constant) {
	return BoundComparisonExpression::Create(type, make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0),
	                                         make_uniq<BoundConstantExpression>(Value::INTEGER(constant)));
}

} // namespace

TEST_CASE("A dictionary filter with few matching codes falls back above the bitmap span", "[filter][bitmap]") {
	DuckDB db(nullptr);
	Connection con(db);
	ExpressionFilter filter(Compare(ExpressionType::COMPARE_EQUAL, 1));
	auto state = TableFilterState::Initialize(*con.context, filter);
	// three codes, one matching: the few-codes compare serves one vector, more rows take the boolean selection
	auto dictionary = DictionaryVector::CreateReusableDictionary(LogicalType::INTEGER, 3);
	auto writer = FlatVector::Writer<int32_t>(dictionary->data, 3);
	for (int32_t code = 0; code < 3; code++) {
		writer.WriteValue(code);
	}
	for (idx_t rows : {SelectionResult::MAX_SPAN, SelectionResult::MAX_SPAN + 1}) {
		SelectionVector indices(rows);
		for (idx_t i = 0; i < rows; i++) {
			indices.set_index(i, i % 3);
		}
		Vector input(LogicalType::INTEGER);
		input.Dictionary(dictionary, indices, rows);
		SelectionVector sel;
		idx_t count = rows;
		ColumnSegment::FilterSelection(sel, input, *state, rows, count);
		REQUIRE(count == (rows + 1) / 3);
		for (idx_t i = 0; i < count; i++) {
			REQUIRE(sel.get_index(i) == 3 * i + 1);
		}
	}
}

TEST_CASE("A conjunction flattens its bitmap for a child the bitmap does not pay off for", "[filter][bitmap]") {
	if (STANDARD_VECTOR_SIZE < 2048) {
		return;
	}
	Vector column(LogicalType::INTEGER);
	auto writer = FlatVector::Writer<int32_t>(column, STANDARD_VECTOR_SIZE);
	for (int32_t i = 0; i < STANDARD_VECTOR_SIZE; i++) {
		writer.WriteValue(i);
	}
	// the first child keeps few rows, so the second compares them one by one through the flattened selection
	auto few_then_many = make_uniq<BoundConjunctionExpression>(ExpressionType::CONJUNCTION_AND,
	                                                           Compare(ExpressionType::COMPARE_LESSTHAN, 100),
	                                                           Compare(ExpressionType::COMPARE_GREATERTHAN, 5));
	auto executor = ExpressionFilterExecutor::TryCreate(*few_then_many);
	REQUIRE(executor);
	SelectionResult result;
	idx_t approved = STANDARD_VECTOR_SIZE;
	executor->FilterResult(result, column, STANDARD_VECTOR_SIZE, approved);
	REQUIRE(approved == 94);
	REQUIRE_FALSE(result.AcceptsBitmap());
	// in the other order both children keep most rows and the bitmap is carried through the conjunction
	auto many_then_few = make_uniq<BoundConjunctionExpression>(ExpressionType::CONJUNCTION_AND,
	                                                           Compare(ExpressionType::COMPARE_GREATERTHAN, 5),
	                                                           Compare(ExpressionType::COMPARE_LESSTHAN, 100));
	executor = ExpressionFilterExecutor::TryCreate(*many_then_few);
	REQUIRE(executor);
	SelectionResult carried;
	approved = STANDARD_VECTOR_SIZE;
	executor->FilterResult(carried, column, STANDARD_VECTOR_SIZE, approved);
	REQUIRE(approved == 94);
	REQUIRE(carried.AcceptsBitmap());
}
