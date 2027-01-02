#include "catch.hpp"
#include "duckdb_cpp.hpp"
#include "duckdb_v2.h"
#include "test_cpp_api.hpp"
#include "test_helpers.hpp"

#include <string>
#include <vector>

// ---------------------------------------------------------------------------
// Stable C++ API tests: reading and writing VARIANT vectors.
// ---------------------------------------------------------------------------

namespace {

using namespace duckdb::cxx;

// Renders a VARIANT value through the reader only, so the tests see what the reader exposes.
std::string Describe(const VariantNode &node) {
	switch (node.GetTypeId()) {
	case LogicalTypeId::SQLNULL:
		return "null";
	case LogicalTypeId::BOOLEAN:
		return node.GetBool() ? "true" : "false";
	case LogicalTypeId::TINYINT:
	case LogicalTypeId::SMALLINT:
	case LogicalTypeId::INTEGER:
	case LogicalTypeId::BIGINT:
		return std::to_string(node.GetInt64());
	case LogicalTypeId::UBIGINT:
		return std::to_string(node.GetUInt64()) + "u";
	case LogicalTypeId::DOUBLE:
		return std::to_string(node.GetDouble());
	case LogicalTypeId::VARCHAR:
		return "'" + std::string(node.GetString()) + "'";
	case LogicalTypeId::STRUCT: {
		std::string result = "{";
		for (idx_t i = 0; i < node.GetChildCount(); i++) {
			result += i ? ", " : "";
			result += node.GetChildKey(i) + ": " + Describe(node.GetChild(i));
		}
		return result + "}";
	}
	case LogicalTypeId::LIST: {
		std::string result = "[";
		for (idx_t i = 0; i < node.GetChildCount(); i++) {
			result += i ? ", " : "";
			result += Describe(node.GetChild(i));
		}
		return result + "]";
	}
	default:
		return "<" + node.GetValue().ToText() + ">";
	}
}

// variant_describe(v VARIANT) -> VARCHAR
void DescribeExec(ScalarFunction::ExecInput &input) {
	auto arg = input.GetArg(0);
	auto result = input.GetResult();
	result.SetSize(input.GetRowCount());
	VariantReader reader(arg);
	for (idx_t row = 0; row < input.GetRowCount(); row++) {
		auto node = reader.Read(row);
		if (!node) {
			result.SetNull(row);
			continue;
		}
		result.AssignString(row, Describe(*node));
	}
}

// variant_copy(v VARIANT) -> VARIANT, a copy of each row through AppendNode
void CopyExec(ScalarFunction::ExecInput &input) {
	auto arg = input.GetArg(0);
	auto result = input.GetResult();
	VariantReader reader(arg);
	VariantWriter writer(input.GetContext().GetFactory(), result, input.GetRowCount());
	for (idx_t row = 0; row < input.GetRowCount(); row++) {
		auto node = reader.Read(row);
		if (!node) {
			writer.WriteNull();
			continue;
		}
		writer.AppendNode(*node);
	}
	writer.Finish();
}

// variant_get(v VARIANT, key VARCHAR) -> VARIANT, the field `key` of an OBJECT (NULL when absent)
void GetExec(ScalarFunction::ExecInput &input) {
	auto arg = input.GetArg(0);
	auto keys = input.GetArg(1);
	auto result = input.GetResult();
	VariantReader reader(arg);
	VariantWriter writer(input.GetContext().GetFactory(), result, input.GetRowCount());
	for (idx_t row = 0; row < input.GetRowCount(); row++) {
		auto node = reader.Read(row);
		auto key = keys.GetValue(row);
		if (!node || key.IsNull()) {
			writer.WriteNull();
			continue;
		}
		auto child = node->FindChild(key.ToText());
		if (child) {
			writer.AppendNode(*child);
		} else {
			writer.AppendNull();
		}
	}
	writer.Finish();
}

// variant_build(i BIGINT) -> VARIANT, a nested value built with the writer
void BuildExec(ScalarFunction::ExecInput &input) {
	auto &factory = input.GetContext().GetFactory();
	auto arg = input.GetArg(0);
	auto result = input.GetResult();
	VariantWriter writer(factory, result, input.GetRowCount());
	for (idx_t row = 0; row < input.GetRowCount(); row++) {
		auto i = arg.GetValue(row).Get<int64_t>();
		if (i % 4 == 3) {
			writer.WriteNull();
			continue;
		}
		writer.BeginObject(4);
		writer.AppendKey("id");
		writer.AppendInt64(i);
		writer.AppendKey("name");
		writer.AppendVarchar("row " + std::to_string(i));
		writer.AppendKey("tags");
		writer.BeginArray(static_cast<idx_t>(i % 3));
		for (int64_t t = 0; t < i % 3; t++) {
			if (t == 1) {
				writer.AppendNull();
			} else {
				writer.AppendBool(i % 2 == 0);
			}
		}
		writer.AppendKey("extra");
		writer.BeginObject(2);
		writer.AppendKey("d");
		writer.AppendValue(Value::CreateDecimal(factory, int128_t {12345, 0}, 6, 2));
		writer.AppendKey("half");
		writer.AppendDouble(static_cast<double>(i) / 2);
	}
	writer.Finish();
}

// variant_empty_key(i BIGINT) -> VARIANT, objects whose only key is empty: {"": i}, {"x": {"": i}} and [{"": i}]
void EmptyKeyExec(ScalarFunction::ExecInput &input) {
	auto arg = input.GetArg(0);
	auto result = input.GetResult();
	VariantWriter writer(input.GetContext().GetFactory(), result, input.GetRowCount());
	for (idx_t row = 0; row < input.GetRowCount(); row++) {
		auto i = arg.GetValue(row).Get<int64_t>();
		if (i % 3 == 1) {
			writer.BeginObject(1);
			writer.AppendKey("x");
		} else if (i % 3 == 2) {
			writer.BeginArray(1);
		}
		writer.BeginObject(1);
		writer.AppendKey("");
		writer.AppendInt64(i);
	}
	writer.Finish();
}

std::vector<std::string> CollectText(QueryResult result) {
	std::vector<std::string> rows;
	while (auto chunk = result.FetchChunk()) {
		auto vec = chunk.GetVector(0);
		for (idx_t i = 0; i < chunk.GetRowCount(); i++) {
			auto value = vec.GetValue(i);
			rows.push_back(value.IsNull() ? "NULL" : value.ToText());
		}
	}
	return rows;
}

void RegisterFunctions(Connection &conn) {
	auto &factory = conn.GetFactory();
	const auto variant = factory.ParseType("VARIANT");
	const auto varchar = factory.ParseType("VARCHAR");
	const auto bigint = factory.ParseType("BIGINT");

	auto describe = ScalarFunction::Create(factory);
	describe.SetName("variant_describe").SetExecCallback(DescribeExec);
	describe.GetSignature().AddParameter("v", variant).SetReturnType(varchar);
	conn.Register(describe);

	auto copy = ScalarFunction::Create(factory);
	copy.SetName("variant_copy").SetExecCallback(CopyExec);
	copy.GetSignature().AddParameter("v", variant).SetReturnType(variant);
	conn.Register(copy);

	auto get = ScalarFunction::Create(factory);
	get.SetName("variant_get_field").SetExecCallback(GetExec);
	get.GetSignature().AddParameter("v", variant).AddParameter("key", varchar).SetReturnType(variant);
	conn.Register(get);

	auto empty_key = ScalarFunction::Create(factory);
	empty_key.SetName("variant_empty_key").SetExecCallback(EmptyKeyExec);
	empty_key.GetSignature().AddParameter("i", bigint).SetReturnType(variant);
	conn.Register(empty_key);

	auto build = ScalarFunction::Create(factory);
	build.SetName("variant_build").SetExecCallback(BuildExec);
	build.GetSignature().AddParameter("i", bigint).SetReturnType(variant);
	conn.Register(build);
}

const char *const SAMPLE =
    "SELECT v FROM (VALUES (1, {'a': 1, 'b': [1::VARIANT, 'x'::VARIANT, NULL], 'c': {'d': true}}::VARIANT), "
    "(2, NULL), (3, NULL::INTEGER::VARIANT), (4, 'a much longer string value'::VARIANT), "
    "(5, [[1, 2], []]::VARIANT), (6, 42::UBIGINT::VARIANT), (7, 1.5::DECIMAL(4,1)::VARIANT), "
    "(8, {}::VARIANT)) t(i, v) ORDER BY i";

} // namespace

TEST_CASE("Stable C++API: VARIANT reader walks unshredded values", "[cpp_api]") {
	auto db = Instance(":memory:");
	auto conn = db.Connect();
	RegisterFunctions(conn);

	auto rows = CollectText(conn.Execute(std::string("SELECT variant_describe(v) FROM (") + SAMPLE + ")"));
	REQUIRE(rows == std::vector<std::string> {"{a: 1, b: [1, 'x', null], c: {d: true}}", "NULL", "NULL",
	                                          "'a much longer string value'", "[[1, 2], []]", "42u", "<1.5>", "{}"});
}

TEST_CASE("Stable C++API: VARIANT writer copies and extracts values", "[cpp_api]") {
	auto db = Instance(":memory:");
	auto conn = db.Connect();
	RegisterFunctions(conn);

	// a copy through AppendNode equals the original, NULLs included
	auto mismatches = CollectText(
	    conn.Execute(std::string("SELECT count(*) FROM (") + SAMPLE + ") WHERE variant_copy(v) IS DISTINCT FROM v"));
	REQUIRE(mismatches == std::vector<std::string> {"0"});
	auto copies = CollectText(conn.Execute(std::string("SELECT variant_copy(v)::VARCHAR FROM (") + SAMPLE + ")"));
	auto originals = CollectText(conn.Execute(std::string("SELECT v::VARCHAR FROM (") + SAMPLE + ")"));
	REQUIRE(copies == originals);

	auto fields = CollectText(conn.Execute(std::string("SELECT variant_get_field(v, 'b')::VARCHAR FROM (") + SAMPLE +
	                                       ") WHERE v IS NOT NULL LIMIT 1"));
	REQUIRE(fields == std::vector<std::string> {"[1, x, NULL]"});

	// the key is read per row
	auto varying = CollectText(conn.Execute("SELECT variant_get_field({'a': 1, 'b': 2}::VARIANT, CASE i WHEN 0 THEN "
	                                        "'a' WHEN 1 THEN 'b' END)::VARCHAR FROM range(3) t(i) ORDER BY i"));
	REQUIRE(varying == std::vector<std::string> {"1", "2", "NULL"});
}

TEST_CASE("Stable C++API: VARIANT nulls render as NULL", "[cpp_api]") {
	auto db = Instance(":memory:");
	auto conn = db.Connect();
	auto &factory = conn.GetFactory();

	const char *const queries[] = {"SELECT NULL::INTEGER::VARIANT",
	                               "SELECT variant_extract({'a': NULL::INTEGER}::VARIANT, 'a')",
	                               "SELECT variant_extract([NULL::INTEGER, 1]::VARIANT, 1)"};
	for (auto query : queries) {
		INFO(query);
		auto result = conn.Execute(query);
		auto chunk = result.FetchChunk();
		auto vec = chunk.GetVector(0);
		REQUIRE(vec.GetValue(0).ToText() == "NULL");
		REQUIRE(!VariantReader(vec).Read(0));
	}

	// a NULL value appended at the root is a NULL row
	std::vector<LogicalType> types;
	types.push_back(factory.ParseType("VARIANT"));
	DataChunk chunk(factory, types);
	auto variant = chunk.GetVector(0);
	{
		VariantWriter writer(factory, variant, 1);
		writer.AppendValue(Value::CreateNull(factory, factory.ParseType("INTEGER")));
		writer.Finish();
	}
	REQUIRE(variant.GetValue(0).ToText() == "NULL");
	REQUIRE(!VariantReader(variant).Read(0));
}

TEST_CASE("Stable C++API: VARIANT copies keep keys that differ only in case", "[cpp_api]") {
	auto db = Instance(":memory:");
	auto conn = db.Connect();
	RegisterFunctions(conn);

	// the elements' types are equal case-insensitively, so the engine reads them as one typed LIST
	const std::string values = "(VALUES (1, [{'a': 1}::VARIANT, {'A': 2}::VARIANT]::VARIANT), "
	                           "(2, {'x': [{'b': 3}::VARIANT, {'B': 4}::VARIANT]}::VARIANT)) t(i, v)";
	auto same = CollectText(conn.Execute("SELECT variant_copy(v) = v FROM " + values + " ORDER BY i"));
	REQUIRE(same == std::vector<std::string> {"true", "true"});
	auto copied = CollectText(conn.Execute(
	    "SELECT variant_extract(variant_extract(variant_copy(v), 2), 'A')::VARCHAR FROM " + values + " WHERE i = 1"));
	REQUIRE(copied == std::vector<std::string> {"2"});
	auto described =
	    CollectText(conn.Execute("SELECT variant_describe(variant_copy(v)) FROM " + values + " ORDER BY i"));
	REQUIRE(described == std::vector<std::string> {"[{a: 1}, {A: 2}]", "{x: [{b: 3}, {B: 4}]}"});
}

TEST_CASE("Stable C++API: VARIANT reader and writer handle an OBJECT whose only key is empty", "[cpp_api]") {
	auto db = Instance(":memory:");
	auto conn = db.Connect();
	RegisterFunctions(conn);

	auto described = CollectText(conn.Execute("SELECT variant_describe(variant_empty_key(i)) FROM range(3) t(i)"));
	REQUIRE(described == std::vector<std::string> {"{: 0}", "{x: {: 1}}", "[{: 2}]"});
	auto fields = CollectText(conn.Execute("SELECT variant_get_field(variant_empty_key(0), '')::VARCHAR"));
	REQUIRE(fields == std::vector<std::string> {"0"});
	auto mismatches = CollectText(conn.Execute("SELECT count(*) FROM (SELECT variant_empty_key(i) AS v FROM range(3) "
	                                           "t(i)) WHERE variant_copy(v) IS DISTINCT FROM v"));
	REQUIRE(mismatches == std::vector<std::string> {"0"});

	auto result = conn.Execute("SELECT variant_empty_key(6)");
	auto chunk = result.FetchChunk();
	auto vec = chunk.GetVector(0);
	auto node = VariantReader(vec).Read(0);
	REQUIRE(node);
	REQUIRE(node->GetTypeId() == LogicalTypeId::STRUCT);
	REQUIRE(node->GetChildCount() == 1);
	REQUIRE(node->GetChildKey(0).empty());
	REQUIRE(node->GetChild(0).GetInt64() == 6);
	auto child = node->FindChild("");
	REQUIRE(child);
	REQUIRE(child->GetInt64() == 6);
	REQUIRE(!node->FindChild("x"));
}

TEST_CASE("Stable C++API: VARIANT reader and writer keep the elements of a mixed-type ARRAY", "[cpp_api]") {
	auto db = Instance(":memory:");
	auto conn = db.Connect();
	RegisterFunctions(conn);

	// [1, {"": 3}], [[{"a": 1}, {"A": 2}], 9] and {"a": [{"": 6}, "x"]}
	const std::string values = "(VALUES (1, [1::VARIANT, variant_empty_key(3)]::VARIANT), "
	                           "(2, [[{'a': 1}::VARIANT, {'A': 2}::VARIANT]::VARIANT, 9::VARIANT]::VARIANT), "
	                           "(3, {'a': [variant_empty_key(6), 'x'::VARIANT]}::VARIANT)) t(i, v)";
	auto described = CollectText(conn.Execute("SELECT variant_describe(v) FROM " + values + " ORDER BY i"));
	REQUIRE(described == std::vector<std::string> {"[1, {: 3}]", "[[{a: 1}, {A: 2}], 9]", "{a: [{: 6}, 'x']}"});
	auto copies = CollectText(conn.Execute("SELECT variant_describe(variant_copy(v)) FROM " + values + " ORDER BY i"));
	REQUIRE(copies == described);
	auto same = CollectText(conn.Execute("SELECT variant_copy(v) = v FROM " + values + " ORDER BY i"));
	REQUIRE(same == std::vector<std::string> {"true", "true", "true"});
	auto copied = CollectText(
	    conn.Execute("SELECT variant_extract(variant_extract(variant_extract(variant_copy(v), 1), 2), 'A')::VARCHAR "
	                 "FROM " +
	                 values + " WHERE i = 2"));
	REQUIRE(copied == std::vector<std::string> {"2"});

	auto result = conn.Execute("SELECT [1::VARIANT, variant_empty_key(3)]::VARIANT");
	auto chunk = result.FetchChunk();
	auto vec = chunk.GetVector(0);
	auto node = VariantReader(vec).Read(0);
	REQUIRE(node);
	REQUIRE(node->GetTypeId() == LogicalTypeId::LIST);
	auto object = node->GetChild(1);
	REQUIRE(object.GetTypeId() == LogicalTypeId::STRUCT);
	REQUIRE(object.GetChildCount() == 1);
	REQUIRE(object.GetChildKey(0).empty());
	auto child = object.FindChild("");
	REQUIRE(child);
	REQUIRE(child->GetInt64() == 3);
}

// VARIANT[] -> VARIANT, rejecting every value
void RejectExec(ScalarFunction::ExecInput &) {
	throw InvalidInputException("rejected");
}

TEST_CASE("Stable C++API: VARIANT writer fails when an ARRAY does not close", "[cpp_api]") {
	auto db = Instance(":memory:");
	auto conn = db.Connect();
	auto &factory = conn.GetFactory();
	const auto variant_type = factory.ParseType("VARIANT");
	const auto list_type = factory.ParseType("VARIANT[]");

	auto make_function = [&]() {
		auto function = ScalarFunction::Create(factory);
		function.SetName("reject_variant_list");
		function.WithSignature([&](FunctionSignature &sig) {
			sig.AddParameter("value", list_type);
			sig.SetReturnType(variant_type);
		});
		function.SetExecCallback(RejectExec);
		return function;
	};
	auto reject = make_function();
	auto try_reject = make_function();
	auto cast = CastFunction::Create(factory);
	cast.SetSourceType(list_type).SetTargetType(variant_type);
	cast.SetFunction(reject).SetTryFunction(try_reject);
	conn.Register(cast);

	std::vector<LogicalType> types;
	types.push_back(factory.ParseType("VARIANT"));
	DataChunk chunk(factory, types);
	auto variant = chunk.GetVector(0);
	{
		VariantWriter writer(factory, variant, 1);
		writer.BeginArray(1);
		REQUIRE_THROWS_WITH(writer.AppendInt64(10), Catch::Contains("rejected"));
		// the row that failed cannot be completed by a later value
		REQUIRE_THROWS_WITH(writer.AppendInt64(20), Catch::Contains("cannot continue"));
		REQUIRE_THROWS_WITH(writer.WriteNull(), Catch::Contains("cannot continue"));
		REQUIRE_THROWS_WITH(writer.Finish(), Catch::Contains("cannot continue"));
	}
	REQUIRE(variant.GetSize() == 1);
	REQUIRE(!VariantReader(variant).Read(0));

	// an empty ARRAY is cast when it begins
	{
		VariantWriter writer(factory, variant, 1);
		REQUIRE_THROWS_WITH(writer.BeginArray(0), Catch::Contains("rejected"));
		REQUIRE_THROWS_WITH(writer.AppendInt64(20), Catch::Contains("cannot continue"));
		REQUIRE_THROWS_WITH(writer.Finish(), Catch::Contains("cannot continue"));
	}
	REQUIRE(variant.GetSize() == 1);
	REQUIRE(!VariantReader(variant).Read(0));

	// inside an open OBJECT, the failed empty ARRAY discards the whole row
	{
		VariantWriter writer(factory, variant, 1);
		writer.BeginObject(2);
		writer.AppendKey("a");
		writer.BeginObject(0);
		writer.AppendKey("b");
		REQUIRE_THROWS_WITH(writer.BeginArray(0), Catch::Contains("rejected"));
		REQUIRE_THROWS_WITH(writer.AppendKey("c"), Catch::Contains("cannot continue"));
		REQUIRE_THROWS_WITH(writer.AppendInt64(20), Catch::Contains("cannot continue"));
		REQUIRE_THROWS_WITH(writer.Finish(), Catch::Contains("cannot continue"));
	}
	REQUIRE(variant.GetSize() == 1);
	REQUIRE(!VariantReader(variant).Read(0));
}

TEST_CASE("Stable C++API: VARIANT writer builds nested values", "[cpp_api]") {
	auto db = Instance(":memory:");
	auto conn = db.Connect();
	RegisterFunctions(conn);

	auto rows = CollectText(conn.Execute("SELECT variant_build(i)::VARCHAR FROM range(4) t(i)"));
	REQUIRE(rows.size() == 4);
	REQUIRE(rows[0] == R"({'extra': {'d': 123.45, 'half': 0.0}, 'id': 0, 'name': row 0, 'tags': []})");
	REQUIRE(rows[1] == R"({'extra': {'d': 123.45, 'half': 0.5}, 'id': 1, 'name': row 1, 'tags': [false]})");
	REQUIRE(rows[2] == R"({'extra': {'d': 123.45, 'half': 1.0}, 'id': 2, 'name': row 2, 'tags': [true, NULL]})");
	REQUIRE(rows[3] == "NULL");

	// the built values are real VARIANTs: SQL can extract from them
	auto sum = CollectText(conn.Execute("SELECT sum(variant_build(i).id::BIGINT) FROM range(200) t(i)"));
	REQUIRE(sum == std::vector<std::string> {"14850"});
	auto count = CollectText(conn.Execute("SELECT count(variant_build(i)) FROM range(200) t(i)"));
	REQUIRE(count == std::vector<std::string> {"150"});

	// and the reader reads them back
	auto described = CollectText(conn.Execute("SELECT variant_describe(variant_build(2))"));
	REQUIRE(described == std::vector<std::string> {"{extra: {d: <123.45>, half: 1.000000}, id: 2, "
	                                               "name: 'row 2', tags: [true, null]}"});
}

TEST_CASE("Stable C++API: VARIANT reader walks shredded values", "[cpp_api]") {
	const auto path = duckdb::TestCreatePath("cpp_variant_shredded.db");
	auto db = Instance(path);
	auto conn = db.Connect();
	RegisterFunctions(conn);

	conn.Execute("SET variant_minimum_shredding_size = 0").Drain();
	conn.Execute("CREATE TABLE t (i BIGINT, v VARIANT)").Drain();
	conn.Execute(
	        "INSERT INTO t SELECT i, CASE WHEN i % 7 = 0 THEN NULL WHEN i % 5 = 0 THEN {'a': 'odd one out'}::VARIANT "
	        "ELSE {'a': i, 'b': 'x' || i, 'c': [i, i + 1]}::VARIANT END FROM range(300) t(i)")
	    .Drain();
	conn.Execute("CHECKPOINT").Drain();

	// a copy of the shredded column equals the original, row for row
	auto mismatches = CollectText(conn.Execute("SELECT count(*) FROM t WHERE variant_copy(v) IS DISTINCT FROM v"));
	REQUIRE(mismatches == std::vector<std::string> {"0"});
	auto copies = CollectText(conn.Execute("SELECT variant_copy(v)::VARCHAR FROM t ORDER BY i"));
	auto originals = CollectText(conn.Execute("SELECT v::VARCHAR FROM t ORDER BY i"));
	REQUIRE(copies.size() == 300);
	REQUIRE(copies == originals);

	auto described = CollectText(conn.Execute("SELECT variant_describe(v) FROM t WHERE i IN (5, 6, 7) ORDER BY i"));
	REQUIRE(described == std::vector<std::string> {"{a: 'odd one out'}", "{a: 6, b: 'x6', c: [6, 7]}", "NULL"});

	auto fields = CollectText(conn.Execute("SELECT variant_get_field(v, 'b')::VARCHAR FROM t WHERE i IN (5, 6) "
	                                       "ORDER BY i"));
	REQUIRE(fields == std::vector<std::string> {"NULL", "x6"});
}

TEST_CASE("Stable C++API: VARIANT reader and writer reject misuse", "[cpp_api]") {
	auto db = Instance(":memory:");
	auto conn = db.Connect();
	auto &factory = conn.GetFactory();

	std::vector<LogicalType> types;
	types.push_back(factory.ParseType("VARIANT"));
	types.push_back(factory.ParseType("INTEGER"));
	DataChunk chunk(factory, types);
	auto variant = chunk.GetVector(0);
	auto integer = chunk.GetVector(1);

	REQUIRE_THROWS_WITH(VariantReader(integer), Catch::Contains("expects a VARIANT vector"));
	REQUIRE_THROWS_WITH(VariantWriter(factory, integer, 1), Catch::Contains("expects a VARIANT vector"));

	{
		VariantWriter writer(factory, variant, 4);
		// object children need keys, and keys are unique
		writer.BeginObject(3);
		REQUIRE_THROWS_WITH(writer.AppendInt64(1), Catch::Contains("needs a key"));
		writer.AppendKey("k");
		REQUIRE_THROWS_WITH(writer.AppendKey("k2"), Catch::Contains("twice"));
		writer.AppendInt64(1);
		REQUIRE_THROWS_WITH(writer.AppendKey("k"), Catch::Contains("duplicate key"));
		REQUIRE_THROWS_WITH(writer.WriteNull(), Catch::Contains("a row is being written"));
		REQUIRE_THROWS_WITH(writer.Finish(), Catch::Contains("incomplete"));
		// an invalid key is rejected before it is stored
		REQUIRE_THROWS(writer.AppendKey(std::string("\xff", 1)));
		writer.AppendKey("l");
		writer.AppendVarchar("v");
		// a nested Value is written whole
		writer.AppendKey("m");
		writer.AppendValue(conn.Execute("SELECT [1, 2]").FetchChunk().GetVector(0).GetValue(0));
		// keys only belong in objects
		REQUIRE_THROWS_WITH(writer.AppendKey("k"), Catch::Contains("only valid inside an OBJECT"));
		REQUIRE_THROWS(writer.AppendVarchar(std::string("\xff", 1)));
		writer.WriteNull();
		REQUIRE_THROWS_WITH(writer.Finish(), Catch::Contains("2 of 4 rows"));
		writer.BeginArray(0);
		// a root VARIANT null is a SQL NULL row
		writer.AppendNull();
		REQUIRE_THROWS_WITH(writer.AppendInt64(1), Catch::Contains("all of its 4 rows"));
		writer.Finish();
		REQUIRE_THROWS_WITH(writer.Finish(), Catch::Contains("already finished"));
		REQUIRE_THROWS_WITH(writer.AppendInt64(1), Catch::Contains("already finished"));
	}
	REQUIRE(variant.GetSize() == 4);

	VariantReader reader(variant);
	REQUIRE(reader.GetSize() == 4);
	REQUIRE(!reader.Read(1));
	REQUIRE(!reader.Read(3));
	REQUIRE_THROWS(reader.Read(4));
	auto root = *reader.Read(0);
	REQUIRE(root.GetTypeId() == LogicalTypeId::STRUCT);
	REQUIRE(root.GetChildCount() == 3);
	REQUIRE_THROWS_WITH(root.GetChild(3), Catch::Contains("out of range"));
	REQUIRE_THROWS_WITH(root.GetInt64(), Catch::Contains("GetInt64 cannot read a VARIANT value of type STRUCT("));
	REQUIRE(!root.FindChild("missing"));
	auto k = root.FindChild("k");
	REQUIRE(k);
	REQUIRE(k->GetInt64() == 1);
	REQUIRE_THROWS_WITH(k->GetString(), Catch::Contains("GetString cannot read a VARIANT value of type BIGINT"));
	REQUIRE(k->GetChildCount() == 0);
	REQUIRE(root.FindChild("l")->GetString() == "v");
	REQUIRE(Describe(root) == "{k: 1, l: 'v', m: [1, 2]}");
	auto empty = *reader.Read(2);
	REQUIRE(empty.GetTypeId() == LogicalTypeId::LIST);
	REQUIRE(empty.GetChildCount() == 0);
	REQUIRE_THROWS_WITH(empty.GetChildKey(0), Catch::Contains("cannot read"));
	REQUIRE_THROWS_WITH(empty.FindChild("k"), Catch::Contains("cannot read"));

	// nodes own their values: they outlive the reader and the vector's next write
	auto kept = *VariantReader(variant).Read(0);
	{
		VariantWriter writer(factory, variant, 1);
		writer.AppendVarchar("overwritten");
		writer.Finish();
	}
	REQUIRE(Describe(kept) == "{k: 1, l: 'v', m: [1, 2]}");
}

TEST_CASE("Stable C++API: VARIANT writer appends at an offset", "[cpp_api]") {
	auto db = Instance(":memory:");
	auto conn = db.Connect();
	auto &factory = conn.GetFactory();

	std::vector<LogicalType> types;
	types.push_back(factory.ParseType("VARIANT"));
	DataChunk chunk(factory, types);
	auto variant = chunk.GetVector(0);
	// rows before the offset must already exist: a gap would hold rows nobody wrote
	REQUIRE(variant.GetSize() == 0);
	REQUIRE_THROWS_WITH(VariantWriter(factory, variant, 1, 2), Catch::Contains("beyond the end of a vector of 0 rows"));
	REQUIRE(variant.GetSize() == 0);
	{
		VariantWriter writer(factory, variant, 2);
		writer.AppendInt64(1);
		writer.AppendVarchar("two");
		writer.Finish();
	}
	{
		VariantWriter writer(factory, variant, 2, 2);
		writer.BeginArray(2);
		writer.AppendDouble(3.5);
		writer.AppendNull();
		writer.BeginObject(1);
		writer.AppendKey("deep");
		writer.BeginArray(1);
		writer.BeginArray(0);
		writer.Finish();
	}
	REQUIRE(variant.GetSize() == 4);
	VariantReader reader(variant);
	REQUIRE(Describe(*reader.Read(0)) == "1");
	REQUIRE(Describe(*reader.Read(1)) == "'two'");
	REQUIRE(Describe(*reader.Read(2)) == "[3.500000, null]");
	REQUIRE(Describe(*reader.Read(3)) == "{deep: [[]]}");
	REQUIRE(variant.GetValue(2).ToText() == "[3.5, NULL]");
	REQUIRE_THROWS_WITH(VariantWriter(factory, variant, 1, 5), Catch::Contains("offset 5 is beyond the end"));
	REQUIRE(variant.GetSize() == 4);

	// a writer dropped before Finish keeps the rows it completed and NULLs the rest
	{
		VariantWriter writer(factory, variant, 2, 4);
		writer.AppendBool(true);
	}
	REQUIRE(variant.GetSize() == 6);
	REQUIRE(Describe(*VariantReader(variant).Read(4)) == "true");
	REQUIRE(!VariantReader(variant).Read(5));
}
