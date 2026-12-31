#include "catch.hpp"
#include "duckdb.hpp"
#include "duckdb/common/types/value.hpp"
#include "duckdb/common/vector/array_vector.hpp"
#include "duckdb/common/vector/dictionary_vector.hpp"
#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/common/vector/vector_iterator.hpp"
#include "duckdb/execution/expression_executor.hpp"
#include "duckdb/function/function_binder.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"

namespace duckdb {

static Value IntArray(const vector<Value> &values) {
	return Value::ARRAY(LogicalType::INTEGER, values);
}

static vector<int32_t> ReadArray(const VectorIterator<VectorArrayType<int32_t>>::ValueEntry &entry) {
	vector<int32_t> result;
	for (auto child : entry.GetChildValues()) {
		result.push_back(child.IsValid() ? child.GetValue() : -1);
	}
	return result;
}

TEST_CASE("Array vector iterator", "[vector_iterator]") {
	const auto type = LogicalType::ARRAY(LogicalType::INTEGER, 3);
	Vector arrays(type, 4);
	arrays.SetValue(0, IntArray({Value::INTEGER(1), Value::INTEGER(2), Value::INTEGER(3)}));
	arrays.SetValue(1, Value(type));
	arrays.SetValue(2, IntArray({Value::INTEGER(4), Value(LogicalType::INTEGER), Value::INTEGER(6)}));
	arrays.SetValue(3, IntArray({Value::INTEGER(7), Value::INTEGER(8), Value::INTEGER(9)}));
	FlatVector::SetSize(arrays, count_t(4));

	SECTION("Flat arrays") {
		auto values = arrays.Values<VectorArrayType<int32_t>>();
		REQUIRE(values.size() == 4);
		REQUIRE(values.CanHaveNull());

		idx_t row = 0;
		for (auto entry : values) {
			REQUIRE(entry.GetIndex() == row++);
			REQUIRE(entry.GetArraySize() == 3);
		}
		REQUIRE(row == 4);

		REQUIRE(values[0].IsValid());
		REQUIRE(ReadArray(values[0]) == vector<int32_t> {1, 2, 3});
		auto data = values[0].TryGetData();
		REQUIRE(data);
		REQUIRE(data[0] == 1);
		REQUIRE(data[2] == 3);

		REQUIRE(!values[1].IsValid());

		// a NULL element prevents reading the array in place
		REQUIRE(values[2].IsValid());
		REQUIRE(!values[2].TryGetData());
		REQUIRE(ReadArray(values[2]) == vector<int32_t> {4, -1, 6});
		REQUIRE(!values[2].GetChildValue(1).IsValid());
		REQUIRE(values[2].GetChildValue(2).GetValue() == 6);

		REQUIRE(values[3].TryGetData()[1] == 8);
		REQUIRE(!values.CanReadAllInPlace());
	}
	SECTION("Dictionary arrays") {
		SelectionVector sel(3);
		sel.set_index(0, 3);
		sel.set_index(1, 2);
		sel.set_index(2, 3);
		auto dictionary = DictionaryVector::CreateReusableGlobalDictionary(type, 4);
		dictionary->data.Reference(arrays);
		Vector sliced(type);
		sliced.Dictionary(dictionary, sel, 3);
		REQUIRE(sliced.GetVectorType() == VectorType::DICTIONARY_VECTOR);

		auto values = sliced.Values<VectorArrayType<int32_t>>();
		REQUIRE(values.size() == 3);
		REQUIRE(ReadArray(values[0]) == vector<int32_t> {7, 8, 9});
		REQUIRE(ReadArray(values[1]) == vector<int32_t> {4, -1, 6});
		REQUIRE(values[0].TryGetData()[0] == 7);
		REQUIRE(!values[1].TryGetData());
		REQUIRE(values[2].TryGetData() == values[0].TryGetData());
	}
	SECTION("Constant arrays") {
		Vector constant(IntArray({Value::INTEGER(5), Value::INTEGER(6), Value::INTEGER(7)}), count_t(2));
		auto values = constant.Values<VectorArrayType<int32_t>>();
		REQUIRE(values.size() == 2);
		REQUIRE(ReadArray(values[1]) == vector<int32_t> {5, 6, 7});
		REQUIRE(values[1].TryGetData()[2] == 7);

		REQUIRE(values.CanReadAllInPlace());
		REQUIRE(values[1].GetDataUnsafe() == values[0].GetDataUnsafe());
		REQUIRE(values[1].GetDataUnsafe()[2] == 7);
	}
	SECTION("Arrays without NULLs") {
		Vector valid_arrays(type, 2);
		valid_arrays.SetValue(0, IntArray({Value::INTEGER(1), Value::INTEGER(2), Value::INTEGER(3)}));
		valid_arrays.SetValue(1, IntArray({Value::INTEGER(4), Value::INTEGER(5), Value::INTEGER(6)}));
		FlatVector::SetSize(valid_arrays, count_t(2));

		auto values = valid_arrays.Values<VectorArrayType<int32_t>>();
		REQUIRE(values.CanReadAllInPlace());
		REQUIRE(values[0].GetDataUnsafe() == values[0].TryGetData());
		REQUIRE(values[1].GetDataUnsafe() == values[0].GetDataUnsafe() + 3);
		REQUIRE(values[1].GetDataUnsafe()[2] == 6);
	}
}

TEST_CASE("Array vector iterator with dictionary elements", "[vector_iterator]") {
	const auto type = LogicalType::ARRAY(LogicalType::FLOAT, 3);
	Vector elements(LogicalType::FLOAT, 2);
	elements.SetValue(0, Value::FLOAT(1));
	elements.SetValue(1, Value::FLOAT(2));
	FlatVector::SetSize(elements, count_t(2));
	SelectionVector sel(6);
	for (idx_t i = 0; i < 6; i++) {
		sel.set_index(i, i % 2);
	}

	DuckDB db;
	Connection con(db);
	con.BeginTransaction();
	DataChunk input;
	input.Initialize(*con.context, {type});
	ArrayVector::GetChildMutable(input.data[0]).Slice(elements, sel, 6);
	input.SetCardinality(2);

	SECTION("Iterator") {
		auto values = input.data[0].Values<VectorArrayType<float>>();
		REQUIRE(!values.CanReadAllInPlace());
		REQUIRE(!values[0].TryGetData());
		REQUIRE(values[0].GetChildValue(0).GetValue() == 1);
		REQUIRE(values[0].GetChildValue(1).GetValue() == 2);
		REQUIRE(values[1].GetChildValue(0).GetValue() == 2);
		REQUIRE(values[1].GetChildValue(1).GetValue() == 1);
	}
	SECTION("Array functions") {
		auto evaluate = [&](const char *name, const LogicalType &return_type) {
			vector<unique_ptr<Expression>> children;
			children.push_back(make_uniq<BoundReferenceExpression>(type, 0));
			children.push_back(make_uniq<BoundReferenceExpression>(type, 0));
			auto function = FunctionBinder(*con.context).BindScalarFunction(DEFAULT_SCHEMA, name, std::move(children));
			REQUIRE(function->GetReturnType() == return_type);
			ExpressionExecutor executor(*con.context, *function);
			Vector result(return_type);
			executor.ExecuteExpression(input, result);
			return vector<Value> {result.GetValue(0), result.GetValue(1)};
		};
		// the arrays are [1, 2, 1] and [2, 1, 2]
		REQUIRE(evaluate("array_inner_product", LogicalType::FLOAT) ==
		        vector<Value> {Value::FLOAT(6), Value::FLOAT(9)});
		REQUIRE(evaluate("array_distance", LogicalType::FLOAT) == vector<Value> {Value::FLOAT(0), Value::FLOAT(0)});
		const auto zeros = Value::ARRAY(LogicalType::FLOAT, {Value::FLOAT(0), Value::FLOAT(0), Value::FLOAT(0)});
		REQUIRE(evaluate("array_cross_product", type) == vector<Value> {zeros, zeros});
	}
	con.Rollback();
}

TEST_CASE("Array vector iterator with nested elements", "[vector_iterator]") {
	SECTION("Lists") {
		const auto list_type = LogicalType::LIST(LogicalType::INTEGER);
		Vector arrays(LogicalType::ARRAY(list_type, 2), 2);
		for (int32_t row = 0; row < 2; row++) {
			auto list = Value::LIST(LogicalType::INTEGER, {Value::INTEGER(row), Value::INTEGER(row + 10)});
			arrays.SetValue(static_cast<idx_t>(row), Value::ARRAY(list_type, {std::move(list), Value(list_type)}));
		}
		FlatVector::SetSize(arrays, count_t(2));

		auto values = arrays.Values<VectorArrayType<VectorListType<int32_t>>>();
		REQUIRE(values.size() == 2);
		for (auto entry : values) {
			auto list = entry.GetChildValue(0);
			REQUIRE(list.GetListLength() == 2);
			REQUIRE(list.GetChildValue(1).GetValue() == static_cast<int32_t>(entry.GetIndex()) + 10);
			REQUIRE(!entry.GetChildValue(1).IsValid());
		}
	}
	SECTION("Arrays") {
		const auto inner_type = LogicalType::ARRAY(LogicalType::INTEGER, 2);
		Vector arrays(LogicalType::ARRAY(inner_type, 2), 2);
		for (int32_t row = 0; row < 2; row++) {
			auto first = IntArray({Value::INTEGER(row), Value::INTEGER(row + 1)});
			auto second = IntArray({Value::INTEGER(row + 2), Value::INTEGER(row + 3)});
			arrays.SetValue(static_cast<idx_t>(row), Value::ARRAY(inner_type, {std::move(first), std::move(second)}));
		}
		FlatVector::SetSize(arrays, count_t(2));

		auto values = arrays.Values<VectorArrayType<VectorArrayType<int32_t>>>();
		for (auto entry : values) {
			auto expected = static_cast<int32_t>(entry.GetIndex());
			for (auto inner : entry.GetChildValues()) {
				for (auto element : inner.GetChildValues()) {
					REQUIRE(element.GetValue() == expected++);
				}
			}
			REQUIRE(expected == static_cast<int32_t>(entry.GetIndex()) + 4);
		}
	}
}

} // namespace duckdb
