#include "catch.hpp"

#include "duckdb.hpp"
#include "duckdb/common/serializer/binary_deserializer.hpp"
#include "duckdb/common/serializer/binary_serializer.hpp"
#include "duckdb/common/serializer/memory_stream.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/function/table_macro_function.hpp"
#include "duckdb/main/secret/secret.hpp"
#include "duckdb/main/secret/secret_manager.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/parser/parsed_data/create_macro_info.hpp"
#include "duckdb/parser/parsed_data/create_view_info.hpp"
#include "duckdb/parser/query_node/select_node.hpp"
#include "duckdb/parser/statement/create_statement.hpp"
#include "duckdb/storage/data_pointer.hpp"
#include "duckdb/storage/storage_info.hpp"
#include "duckdb/parser/constraints/unique_constraint.hpp"

namespace duckdb {

static void CreateMacroWithoutCatalogTags(Connection &connection, const string &definition) {
	auto parser = Parser::GetBuiltinParser();
	parser.ParseQuery(definition);
	auto &create = parser.statements[0]->Cast<CreateStatement>().info->Cast<CreateMacroInfo>();

	// Serialize the macro body alone, as older readers skip the catalog tag with the typed definition.
	MemoryStream stream;
	SerializationOptions options;
	options.storage_compatibility = StorageCompatibility::FromString("v2.0.0");
	BinarySerializer::Serialize(*create.macros[0], stream, options);
	MemoryStream input(stream.GetData(), stream.GetPosition());
	create.macros[0] = BinaryDeserializer::Deserialize<MacroFunction>(input);
	connection.Query(std::move(parser.statements[0]))->ThrowIfError();
}

TEST_CASE("Scalar macro subquery names in the v2.0 body", "[serialization]") {
	DuckDB db(nullptr);
	Connection connection(db);
	CreateMacroWithoutCatalogTags(connection, "CREATE MACRO param_row(x) AS (SELECT q FROM (SELECT x = ANY([5])) q)");
	CreateMacroWithoutCatalogTags(connection,
	                              "CREATE MACRO cols_value() AS ("
	                              "SELECT \"(greatest(t.i, t.j) = ANY(SELECT unnest(CAST(NULL AS INTEGER[]))))\" "
	                              "FROM (SELECT greatest(*COLUMNS(*)) = ANY(NULL::INTEGER[]) "
	                              "FROM (VALUES (5, 6)) t(i, j)) q)");
	CreateMacroWithoutCatalogTags(connection, "CREATE MACRO fixed_value(xs) AS (SELECT 5 = ANY(xs))");
	auto result = connection.Query("SELECT r.\"(5 = ANY(SELECT unnest(list_value(5))))\", cols_value(), "
	                               "fixed_value(NULL::INT[]) FROM (SELECT param_row(5) AS r)");
	result->ThrowIfError();
	auto chunk = result->Fetch();
	REQUIRE(chunk->size() == 1);
	CHECK(chunk->GetValue(0, 0) == Value::BOOLEAN(true));
	CHECK(chunk->GetValue(1, 0) == Value::BOOLEAN(false));
	CHECK(chunk->GetValue(2, 0).IsNull());
}

TEST_CASE("Fixed table macro names in the v2.0 body", "[serialization]") {
	const string shadowed = "CREATE MACRO m(x) AS TABLE "
	                        "SELECT list_transform([1], lambda x: x)[1] = ANY(NULL::INTEGER[])";
	const string scalar = "CREATE MACRO m(xs) AS TABLE SELECT (SELECT 5 = ANY(xs)) AS answer";
	const string scalar_limit = "CREATE MACRO m(xs) AS TABLE SELECT (SELECT 5 = ANY(xs) LIMIT 1) AS answer";
	const string scalar_limit_expr = "CREATE MACRO m(xs) AS TABLE SELECT (SELECT 5 = ANY(xs) LIMIT 1 + 0) AS answer";
	const string scalar_offset_expr =
	    "CREATE MACRO m(xs) AS TABLE SELECT (SELECT 5 = ANY(xs) ORDER BY 1 OFFSET 0 + 0) AS answer";
	const string scalar_distinct = "CREATE MACRO m(xs) AS TABLE SELECT (SELECT DISTINCT 5 = ANY(xs)) AS answer";
	const string scalar_order = "CREATE MACRO m(xs) AS TABLE SELECT (SELECT 5 = ANY(xs) ORDER BY 1) AS answer";
	const string exists = "CREATE MACRO m(xs) AS TABLE SELECT EXISTS (SELECT 5 = ANY(xs)) AS e, "
	                      "5 = ANY(xs) AS answer";
	const string derived = "CREATE MACRO m(xs) AS TABLE SELECT * FROM (SELECT 5 = ANY(xs)) AS t(answer)";
	const string cte = "CREATE MACRO m(xs) AS TABLE WITH t(answer) AS (SELECT 5 = ANY(xs)) SELECT * FROM t";
	const string struct_alias = "CREATE MACRO m(xs) AS TABLE "
	                            "SELECT * FROM (SELECT unnest({'a': 1, 'b': 2}), 5 = ANY(xs) AS answer) AS t(a, b)";
	const string setop = "CREATE MACRO m(xs) AS TABLE SELECT TRUE AS answer UNION ALL SELECT 5 = ANY(xs)";
	const string setop_order = setop + " ORDER BY 1";
	struct MacroCase {
		string definition;
		string query;
	};
	const vector<MacroCase> cases {{shadowed, "SELECT * FROM m(42)"},
	                               {scalar, "SELECT * FROM m(NULL::INT[])"},
	                               {scalar_limit, "SELECT * FROM m(NULL::INT[])"},
	                               {scalar_limit_expr, "SELECT * FROM m(NULL::INT[])"},
	                               {scalar_offset_expr, "SELECT * FROM m(NULL::INT[])"},
	                               {scalar_distinct, "SELECT * FROM m(NULL::INT[])"},
	                               {scalar_order, "SELECT * FROM m(NULL::INT[])"},
	                               {exists, "SELECT * FROM m(NULL::INT[])"},
	                               {derived, "SELECT * FROM m(NULL::INT[])"},
	                               {cte, "SELECT * FROM m(NULL::INT[])"},
	                               {struct_alias, "SELECT answer FROM m(NULL::INT[])"},
	                               {setop, "SELECT * FROM m(NULL::INT[])"},
	                               {setop_order, "SELECT * FROM m(NULL::INT[])"}};
	for (const auto &test : cases) {
		CAPTURE(test.definition);
		DuckDB db(nullptr);
		Connection connection(db);
		DuckDB old_body_db(nullptr);
		Connection old_body_connection(old_body_db);
		connection.Query(test.definition)->ThrowIfError();
		auto expected = connection.Query(test.query);
		CreateMacroWithoutCatalogTags(old_body_connection, test.definition);
		auto old_body = old_body_connection.Query(test.query);
		expected->ThrowIfError();
		old_body->ThrowIfError();
		CHECK(old_body->Equals(*expected));
	}
}

TEST_CASE("Struct expansion keeps inferred table macro names in the v2.0 body", "[serialization]") {
	const string derived = "SELECT * FROM (SELECT unnest(payload), 5 = ANY(xs)) AS named(a, b)";
	const string cte = "WITH named(a, b) AS (SELECT unlist(payload), 5 = ANY(xs)) SELECT * FROM named";
	for (const auto &body : {derived, cte}) {
		CAPTURE(body);
		DuckDB db(nullptr);
		Connection connection(db);
		CreateMacroWithoutCatalogTags(connection, "CREATE MACRO m(payload, xs) AS TABLE " + body);
		auto result = connection.Query("SELECT \"(5 = ANY(SELECT unnest(CAST(NULL AS INTEGER[]))))\" "
		                               "FROM m({'a': 1, 'b': 2}, NULL::INT[])");
		result->ThrowIfError();
		auto chunk = result->Fetch();
		REQUIRE(chunk->size() == 1);
		CHECK(chunk->GetValue(0, 0) == Value::BOOLEAN(false));
	}
}

TEST_CASE("Table macros keep inferred names used by enclosing queries in the v2.0 body", "[serialization]") {
	DuckDB db(nullptr);
	Connection connection(db);
	CreateMacroWithoutCatalogTags(connection, "CREATE MACRO m(x) AS TABLE "
	                                          "SELECT COLUMNS('unnest\\(list_value\\(5\\)\\)') AS answer "
	                                          "FROM (SELECT x = ANY([5]))");
	auto result = connection.Query("SELECT answer FROM m(5)");
	result->ThrowIfError();
	auto chunk = result->Fetch();
	REQUIRE(chunk->size() == 1);
	CHECK(chunk->GetValue(0, 0) == Value::BOOLEAN(true));
}

TEST_CASE("Table macro names in v2.0 storage", "[serialization]") {
	auto parser = Parser::GetBuiltinParser();
	parser.ParseQuery("CREATE MACRO m(lhs, xs) AS TABLE SELECT lhs = ANY(xs)");
	auto &create = parser.statements[0]->Cast<CreateStatement>().info->Cast<CreateMacroInfo>();
	auto &macro = *create.macros[0];

	for (const auto property_version : {StorageVersion::V2_0_0, StorageVersion::V2_1_0}) {
		CAPTURE(property_version);
		MemoryStream stream;
		SerializationOptions options;
		options.storage_compatibility = StorageCompatibility::FromString("v2.0.0");
		// Adding newer optional fields must preserve the query form required by the target reader.
		options.storage_compatibility.storage_version = property_version;
		BinarySerializer::Serialize(macro, stream, options);
		MemoryStream input(stream.GetData(), stream.GetPosition());
		auto copy = BinaryDeserializer::Deserialize<MacroFunction>(input);
		REQUIRE(copy->Cast<TableMacroFunction>().query_node->ToString() == "SELECT (lhs = ANY(SELECT unnest(xs)))");
	}
}

TEST_CASE("COLUMNS replacement with a parameter keeps its name in the v2.0 body", "[serialization]") {
	DuckDB db(nullptr);
	Connection connection(db);
	CreateMacroWithoutCatalogTags(connection, "CREATE MACRO m(x) AS TABLE "
	                                          "SELECT COLUMNS(* REPLACE (x AS i)) = ANY([5]) FROM (VALUES (0)) t(i)");
	auto result = connection.Query("SELECT * FROM m(5)");
	result->ThrowIfError();
	REQUIRE(result->GetNames() == vector<Identifier> {"(5 = ANY(SELECT unnest(list_value(5))))"});
	auto chunk = result->Fetch();
	REQUIRE(chunk->size() == 1);
	CHECK(chunk->GetValue(0, 0) == Value::BOOLEAN(true));
}

TEST_CASE("View aliases cover positional set operation names in legacy storage", "[serialization]") {
	const string projection = "SELECT greatest(*COLUMNS(*)) = ANY(NULL::INT[]) FROM t";
	auto keeps_quantifier = [](const string &body, bool deferred = false) {
		auto parser = Parser::GetBuiltinParser();
		parser.ParseQuery("CREATE VIEW v AS " + body);
		auto &view = parser.statements[0]->Cast<CreateStatement>().info->Cast<CreateViewInfo>();
		SelectNode::LowerViewNames(*view.query->node, deferred);
		return SelectNode::HasListQuantifier(*view.query->node);
	};
	CHECK(keeps_quantifier(projection + " UNION ALL SELECT true"));
	CHECK(keeps_quantifier(projection + " UNION ALL SELECT true ORDER BY 1"));
	CHECK_FALSE(
	    keeps_quantifier(projection + " UNION ALL " + projection + " ORDER BY greatest(t.i, t.j) = ANY(NULL::INT[])"));
	CHECK_FALSE(keeps_quantifier(projection + " UNION ALL BY NAME SELECT true"));
	CHECK_FALSE(keeps_quantifier("SELECT * FROM (" + projection + " UNION ALL SELECT true) q"));
	CHECK_FALSE(keeps_quantifier(projection, true));
	CHECK_FALSE(keeps_quantifier(projection + " UNION ALL SELECT true", true));
	CHECK(keeps_quantifier(projection + " ORDER BY i"));
	const string grouped = projection + " GROUP BY greatest(i, j) = ANY(NULL::INT[])";
	CHECK(keeps_quantifier(grouped));
	CHECK_FALSE(keeps_quantifier("SELECT * FROM (" + grouped + ") q"));
}

TEST_CASE("An older checkpoint can add names without invalidating a deferred view", "[serialization]") {
	auto parser = Parser::GetBuiltinParser();
	parser.ParseQuery("CREATE VIEW v WITH (DEFER_BINDING) AS "
	                  "SELECT greatest(*COLUMNS(*)) = ANY(NULL::INT[]) FROM (VALUES (5, 6)) t(i, j)");
	auto &create = *parser.statements[0]->Cast<CreateStatement>().info;
	SerializationOptions options;
	options.storage_compatibility = StorageCompatibility::FromString("v2.0.0");

	// Hide the companion from the intermediate reader without changing the serialized field length.
	auto roundtrip = [&](CreateInfo &info, const string &from, const string &to) {
		MemoryStream stream;
		BinarySerializer::Serialize(info, stream, options);
		string bytes(const_char_ptr_cast(stream.GetData()), stream.GetPosition());
		auto pos = bytes.find(from);
		REQUIRE(pos != string::npos);
		bytes.replace(pos, from.size(), to);
		MemoryStream input(data_ptr_cast(bytes.data()), bytes.size());
		return BinaryDeserializer::Deserialize<CreateInfo>(input);
	};
	const string tag = "duckdb.list_quantifier.v1";
	const string hidden = "legacy.list_quantifier.v1";
	auto legacy = roundtrip(create, tag, hidden);
	auto &view = legacy->Cast<CreateViewInfo>();
	REQUIRE_FALSE(SelectNode::HasListQuantifier(*view.query->node));
	DuckDB db(nullptr);
	Connection connection(db);
	auto bound = connection.Query(view.query->Copy());
	bound->ThrowIfError();
	view.names = bound->GetNames();
	view.types = bound->GetTypes();
	REQUIRE(view.names == vector<Identifier> {"(greatest(t.i, t.j) = ANY(SELECT unnest(CAST(NULL AS INTEGER[]))))"});
	auto restored = roundtrip(view, hidden, tag);
	auto result = connection.Query(std::move(restored->Cast<CreateViewInfo>().query));
	result->ThrowIfError();
	CHECK(result->GetNames() == view.names);
	auto chunk = result->Fetch();
	REQUIRE(chunk->size() == 1);
	CHECK(chunk->GetValue(0, 0).IsNull());

	// A tag retained alongside a different body must be ignored.
	view.query->node->Cast<SelectNode>().select_list[0] = parser.ParseExpressionList("false")[0]->Copy();
	auto stale = roundtrip(view, hidden, tag);
	CHECK_FALSE(SelectNode::HasListQuantifier(*stale->Cast<CreateViewInfo>().query->node));
}

TEST_CASE("Legacy quantifier recovery follows deferred projection names", "[serialization]") {
	const auto restores_quantifier = [](const string &sql, const string &storage_version, idx_t overload = 0) {
		auto parser = Parser::GetBuiltinParser();
		parser.ParseQuery(sql);
		auto &create = parser.statements[0]->Cast<CreateStatement>();
		MemoryStream stream;
		SerializationOptions options;
		options.storage_compatibility = StorageCompatibility::FromString(storage_version);
		BinarySerializer::Serialize(*create.info, stream, options);
		MemoryStream input(stream.GetData(), stream.GetPosition());
		auto copy = BinaryDeserializer::Deserialize<CreateInfo>(input);
		if (copy->type == CatalogType::VIEW_ENTRY) {
			return SelectNode::HasListQuantifier(*copy->Cast<CreateViewInfo>().query->node);
		}
		auto &macro = copy->Cast<CreateMacroInfo>().macros[overload]->Cast<TableMacroFunction>();
		return SelectNode::HasListQuantifier(*macro.query_node);
	};

	const string deferred = "CREATE VIEW v AS SELECT greatest(*COLUMNS(*)) = ANY([5]) FROM t";
	const string nested = "SELECT \"(greatest(src.i, src.j) = ANY(SELECT unnest(list_value(5))))\" "
	                      "FROM (SELECT greatest(*COLUMNS(*)) = ANY([5]) FROM t AS src) AS source";
	const string overloads = "CREATE MACRO m(xs) AS TABLE (SELECT 5 = ANY(xs) AS answer), "
	                         "(lhs, xs) AS TABLE SELECT lhs = ANY(xs)";
	for (const auto *version : {"v1.5.0", "v2.0.0"}) {
		CAPTURE(version);
		CHECK_FALSE(restores_quantifier("CREATE VIEW v AS SELECT 5 = ANY(NULL::INTEGER[]) AS answer", version));
		CHECK_FALSE(restores_quantifier("CREATE VIEW v AS SELECT (SELECT 5 = ANY([5])) AS answer", version));
		CHECK(restores_quantifier(deferred, version));
		CHECK(restores_quantifier("CREATE VIEW v AS SELECT (" + nested + ") AS answer", version));
		CHECK(restores_quantifier("CREATE VIEW v AS SELECT FALSE = ANY(ARRAY(" + nested + ")) AS answer", version));
		CHECK_FALSE(restores_quantifier("CREATE MACRO m(xs) AS TABLE SELECT 5 = ANY(xs) AS answer", version));
		CHECK_FALSE(restores_quantifier("CREATE MACRO m() AS TABLE SELECT 5 = ANY(NULL::INTEGER[])", version));
		CHECK_FALSE(restores_quantifier("CREATE MACRO m(xs) AS TABLE SELECT 5 AS answer WHERE 5 = ANY(xs)", version));
		CHECK_FALSE(restores_quantifier("CREATE MACRO m(xs) AS TABLE SELECT COLUMNS(*) = ANY([5]) AS answer "
		                                "FROM (VALUES (5)) t(i)",
		                                version));
		CHECK_FALSE(restores_quantifier("CREATE MACRO m(xs) AS TABLE SELECT COLUMNS(*) = ANY(xs) FROM t", version));
		CHECK_FALSE(restores_quantifier(overloads, version));
		CHECK(restores_quantifier(overloads, version, 1));
		CHECK(restores_quantifier("CREATE MACRO m(lhs, xs) AS TABLE SELECT lhs = ANY(xs)", version));
		CHECK(restores_quantifier("CREATE MACRO m(xs := [5]) AS TABLE SELECT 5 = ANY(xs)", version));
		CHECK(restores_quantifier("CREATE MACRO m(xs) AS TABLE SELECT * FROM (SELECT 5 = ANY(xs))", version));
		CHECK(
		    restores_quantifier("CREATE MACRO m(x) AS TABLE SELECT * FROM f(1, p := (SELECT x = ANY([5])))", version));
		CHECK_FALSE(restores_quantifier(
		    "CREATE MACRO m(x) AS TABLE SELECT * FROM f(1, p := (SELECT x = ANY([5]) AS a))", version));
		CHECK(
		    restores_quantifier("CREATE MACRO m(xs) AS TABLE WITH q AS (SELECT 5 = ANY(xs)) SELECT * FROM q", version));
		CHECK(restores_quantifier("CREATE MACRO m(xs) AS TABLE SELECT true AS a UNION ALL BY NAME SELECT 5 = ANY(xs)",
		                          version));
		CHECK(restores_quantifier("CREATE MACRO m(x) AS TABLE SELECT "
		                          "list_transform([1], lambda y: list_transform([y], lambda z: z + x))[1][1] "
		                          "= ANY(NULL::INT[])",
		                          version));
		CHECK_FALSE(restores_quantifier("CREATE MACRO m(xs) AS TABLE SELECT (SELECT 5 = ANY(xs)) AS answer", version));
		CHECK(restores_quantifier("CREATE MACRO m() AS TABLE SELECT greatest(*COLUMNS(*)) = ANY([5]) FROM t", version));
	}
	CHECK(restores_quantifier("CREATE VIEW v AS SELECT 5 = ANY(NULL::INTEGER[]) AS answer", "v2.1.0"));
	CHECK(restores_quantifier("CREATE MACRO m(xs) AS TABLE SELECT 5 = ANY(xs) AS answer", "v2.1.0"));
}

struct Bar {
	uint32_t b;
	void Serialize(Serializer &serializer) const {
		serializer.WriteProperty<uint32_t>(1, "b", b);
	}

	static unique_ptr<Bar> Deserialize(Deserializer &deserializer) {
		auto result = make_uniq<Bar>();
		deserializer.ReadProperty<uint32_t>(1, "b", result->b);
		return result;
	}
};

struct Foo {
	int32_t a;
	unique_ptr<Bar> bar;
	int32_t c;

	void Serialize(Serializer &serializer) const {
		serializer.WriteProperty<int32_t>(1, "a", a);
		serializer.WritePropertyWithDefault<unique_ptr<Bar>>(2, "bar", bar, unique_ptr<Bar>());
		serializer.WriteProperty<int32_t>(3, "c", c);
	}

	static unique_ptr<Foo> Deserialize(Deserializer &deserializer) {
		auto result = make_uniq<Foo>();
		deserializer.ReadProperty<int32_t>(1, "a", result->a);
		deserializer.ReadPropertyWithExplicitDefault<unique_ptr<Bar>>(2, "bar", result->bar, unique_ptr<Bar>());
		deserializer.ReadProperty<int32_t>(3, "c", result->c);
		return result;
	}
};

TEST_CASE("Test default values", "[serialization]") {
	Foo foo_in;
	foo_in.a = 42;
	foo_in.bar = make_uniq<Bar>();
	foo_in.bar->b = 43;
	foo_in.c = 44;

	Allocator allocator;
	MemoryStream stream(allocator);
	SerializationOptions options;
	options.serialize_default_values = false;
	BinarySerializer::Serialize(foo_in, stream, options);
	auto pos1 = stream.GetPosition();
	stream.Rewind();
	auto foo_out_ptr = BinaryDeserializer::Deserialize<Foo>(stream);
	auto &foo_out = *foo_out_ptr.get();

	REQUIRE(foo_in.a == foo_out.a);
	REQUIRE(foo_in.bar->b == foo_out.bar->b);
	REQUIRE(foo_in.c == foo_out.c);

	// Now try with a default value
	foo_in.bar = nullptr;

	stream.Rewind();

	options.serialize_default_values = false;
	BinarySerializer::Serialize(foo_in, stream, options);
	auto pos2 = stream.GetPosition();
	stream.Rewind();

	foo_out_ptr = BinaryDeserializer::Deserialize<Foo>(stream);
	auto &foo_out2 = *foo_out_ptr.get();

	REQUIRE(foo_in.a == foo_out2.a);
	REQUIRE(foo_out2.bar == nullptr);
	REQUIRE(foo_in.c == foo_out2.c);

	// We should not have written the default value
	REQUIRE(pos1 > pos2);
}

//------------------------------------------------------
// Test deleted properties
//------------------------------------------------------

struct Complex {
	int c1;
	string c2;
	Complex(int c1, string c2) : c1(c1), c2(c2) {
	}
	Complex() : c1(0), c2("") {
	}

	void Serialize(Serializer &serializer) const {
		serializer.WriteProperty<int>(1, "c1", c1);
		serializer.WriteProperty<string>(2, "c2", c2);
	}

	static unique_ptr<Complex> Deserialize(Deserializer &deserializer) {
		auto result = make_uniq<Complex>();
		deserializer.ReadProperty<int>(1, "c1", result->c1);
		deserializer.ReadProperty<string>(2, "c2", result->c2);
		return result;
	}
};

struct FooV1 {
	int p1;
	vector<unique_ptr<Complex>> p2;
	int p3;
	unique_ptr<Complex> p4;

	void Serialize(Serializer &serializer) const {
		serializer.WriteProperty<int>(1, "p1", p1);
		serializer.WritePropertyWithDefault<vector<unique_ptr<Complex>>>(2, "p2", p2);
		serializer.WriteProperty<int>(3, "p3", p3);
		serializer.WriteProperty<unique_ptr<Complex>>(4, "p4", p4);
	}

	static unique_ptr<FooV1> Deserialize(Deserializer &deserializer) {
		auto result = make_uniq<FooV1>();
		deserializer.ReadProperty<int>(1, "p1", result->p1);
		deserializer.ReadPropertyWithDefault<vector<unique_ptr<Complex>>>(2, "p2", result->p2);
		deserializer.ReadProperty<int>(3, "p3", result->p3);
		deserializer.ReadProperty<unique_ptr<Complex>>(4, "p4", result->p4);
		return result;
	}
};

struct FooV2 {
	int p1;
	/*vector<unique_ptr<Complex>> p2;*/ // In v2, this is deleted
	int p3;
	unique_ptr<Complex> p4;
	unique_ptr<Complex> p5; // In v2, this is added

	void Serialize(Serializer &serializer) const {
		serializer.WriteProperty<int>(1, "p1", p1);
		// This field is deleted!
		/* serializer.WriteDeletedProperty<vector<unique_ptr<Complex>>>(2, "p2"); */
		serializer.WriteProperty<int>(3, "p3", p3);
		serializer.WriteProperty<unique_ptr<Complex>>(4, "p4", p4);

		// Because this is a new field, we have to provide a default value
		// to try to preserve backwards compatibility (in best case)
		serializer.WritePropertyWithDefault<unique_ptr<Complex>>(5, "p5", p5);
	}

	static unique_ptr<FooV2> Deserialize(Deserializer &deserializer) {
		auto result = make_uniq<FooV2>();
		deserializer.ReadProperty(1, "p1", result->p1);
		deserializer.ReadDeletedProperty<vector<unique_ptr<Complex>>>(2, "p2");
		deserializer.ReadProperty(3, "p3", result->p3);
		deserializer.ReadProperty(4, "p4", result->p4);
		deserializer.ReadPropertyWithDefault<unique_ptr<Complex>>(5, "p5", result->p5);
		return result;
	}
};

TEST_CASE("Test deleted values", "[serialization]") {
	FooV1 v1_in = {1, {}, 6, make_uniq<Complex>(1, "foo")};
	v1_in.p2.push_back(make_uniq<Complex>(2, "3"));
	v1_in.p2.push_back(make_uniq<Complex>(4, "5"));

	FooV2 v2_in = {1, 3, make_uniq<Complex>(1, "foo"), nullptr};

	Allocator allocator;
	MemoryStream stream(allocator);
	SerializationOptions options;
	options.serialize_default_values = false;
	// First of, sanity check that foov1 <-> foov1 works
	BinarySerializer::Serialize(v1_in, stream, options);
	{
		stream.Rewind();
		auto v1_out_ptr = BinaryDeserializer::Deserialize<FooV1>(stream);
		auto &v1_out = *v1_out_ptr.get();
		REQUIRE(v1_in.p1 == v1_out.p1);
		REQUIRE(v1_in.p2.size() == v1_out.p2.size());
		REQUIRE(v1_in.p2[0]->c1 == v1_out.p2[0]->c1);
		REQUIRE(v1_in.p2[0]->c2 == v1_out.p2[0]->c2);
		REQUIRE(v1_in.p2[1]->c1 == v1_out.p2[1]->c1);
		REQUIRE(v1_in.p2[1]->c2 == v1_out.p2[1]->c2);
		REQUIRE(v1_in.p3 == v1_out.p3);
		REQUIRE(v1_in.p4->c1 == v1_out.p4->c1);
		REQUIRE(v1_in.p4->c2 == v1_out.p4->c2);
	}

	stream.Rewind();

	// Also check that foov2 <-> foov2 works
	options.serialize_default_values = false;
	BinarySerializer::Serialize(v2_in, stream, options);
	{
		stream.Rewind();
		auto v2_out_ptr = BinaryDeserializer::Deserialize<FooV2>(stream);
		auto &v2_out = *v2_out_ptr.get();
		REQUIRE(v2_in.p1 == v2_out.p1);
		REQUIRE(v2_in.p3 == v2_out.p3);
		REQUIRE(v2_in.p4->c1 == v2_out.p4->c1);
		REQUIRE(v2_in.p4->c2 == v2_out.p4->c2);
		REQUIRE(v2_in.p5 == v2_out.p5);
	}

	// Check that foov1 -> foov2 works (backwards compatible)
	stream.Rewind();
	options.serialize_default_values = false;
	BinarySerializer::Serialize(v1_in, stream, options);
	{
		stream.Rewind();
		auto v2_out_ptr = BinaryDeserializer::Deserialize<FooV2>(stream);
		auto &v2_out = *v2_out_ptr.get();
		REQUIRE(v1_in.p1 == v2_out.p1);
		REQUIRE(v1_in.p3 == v2_out.p3);
		REQUIRE(v1_in.p4->c1 == v2_out.p4->c1);
		REQUIRE(v1_in.p4->c2 == v2_out.p4->c2);
		REQUIRE(v2_out.p5 == nullptr);
	}

	// Check that foov2 -> foov1 works (forwards compatible)
	// This should be ok, since the property we deleted was optional (had a default value)
	stream.Rewind();
	options.serialize_default_values = false;
	BinarySerializer::Serialize(v2_in, stream, options);
	{
		stream.Rewind();
		auto v1_out_ptr = BinaryDeserializer::Deserialize<FooV1>(stream);
		auto &v1_out = *v1_out_ptr.get();
		REQUIRE(v2_in.p1 == v1_out.p1);
		REQUIRE(v2_in.p3 == v1_out.p3);
		REQUIRE(v2_in.p4->c1 == v1_out.p4->c1);
		REQUIRE(v2_in.p4->c2 == v1_out.p4->c2);
		REQUIRE(v1_out.p2.empty());
	}

	// If we change the new value in foov2 to something thats not the default, we break forwards compatibility.
	// But thats life. Tough shit.
	stream.Rewind();
	v2_in.p5 = make_uniq<Complex>(2, "foo");
	options.serialize_default_values = false;
	BinarySerializer::Serialize(v2_in, stream, options);
	{
		stream.Rewind();
		REQUIRE_THROWS(BinaryDeserializer::Deserialize<FooV1>(stream));
	}

	// However, the new value should be read correctly!
	stream.Rewind();
	options.serialize_default_values = false;
	BinarySerializer::Serialize(v2_in, stream, options);
	{
		stream.Rewind();
		auto v2_out_ptr = BinaryDeserializer::Deserialize<FooV2>(stream);
		auto &v2_out = *v2_out_ptr.get();
		REQUIRE(v2_in.p1 == v2_out.p1);
		REQUIRE(v2_in.p3 == v2_out.p3);
		REQUIRE(v2_in.p4->c1 == v2_out.p4->c1);
		REQUIRE(v2_in.p4->c2 == v2_out.p4->c2);
		REQUIRE(v2_out.p5->c1 == 2);
		REQUIRE(v2_out.p5->c2 == "foo");
	}
}

static DataPointer DeserializeDataPointer(MemoryStream &stream, const LogicalType &type) {
	BinaryDeserializer deserializer(stream);
	deserializer.Set<const LogicalType &>(type);
	deserializer.Begin();
	auto result = DataPointer::Deserialize(deserializer);
	deserializer.End();
	return result;
}

TEST_CASE("Test DataPointer byte size storage version compatibility", "[serialization]") {
	Allocator allocator;
	MemoryStream stream(allocator);
	auto type = LogicalType::INTEGER;
	DataPointer pointer(BaseStatistics::CreateUnknown(type));
	pointer.tuple_count = 42;
	pointer.block_pointer = BlockPointer(7, 11);
	pointer.compression_type = CompressionType::COMPRESSION_UNCOMPRESSED;
	pointer.byte_size = 1234;

	SerializationOptions options;
	options.storage_compatibility.storage_version = StorageVersion::V2_0_0;
	BinarySerializer::Serialize(pointer, stream, options);
	stream.Rewind();
	auto current = DeserializeDataPointer(stream, type);
	REQUIRE(current.byte_size == pointer.byte_size);

	stream.Rewind();
	options.storage_compatibility.storage_version = StorageVersion::V1_5_0;
	BinarySerializer::Serialize(pointer, stream, options);
	stream.Rewind();
	auto legacy = DeserializeDataPointer(stream, type);
	REQUIRE(!legacy.byte_size);
}

TEST_CASE("Test the empty member name STRUCT marker is only written for v2.1.0 readers", "[serialization]") {
	// readers before v2.1.0 fail on the unknown marker, and read a STRUCT with only empty member names as a TUPLE
	child_list_t<LogicalType> children;
	children.emplace_back(Identifier(string()), LogicalType::INTEGER);
	auto type = LogicalType::STRUCT(children);
	REQUIRE(type.id() == LogicalTypeId::STRUCT);
	for (auto version : {StorageVersion::V1_5_0, StorageVersion::V2_0_0, StorageVersion::V2_1_0}) {
		INFO(GetStorageVersionName(version, false));
		Allocator allocator;
		MemoryStream stream(allocator);
		SerializationOptions options;
		options.storage_compatibility.storage_version = version;
		BinarySerializer::Serialize(type, stream, options);
		stream.Rewind();
		BinaryDeserializer deserializer(stream);
		deserializer.Begin();
		auto copy = LogicalType::Deserialize(deserializer);
		deserializer.End();
		auto expected = version >= StorageVersion::V2_1_0 ? LogicalTypeId::STRUCT : LogicalTypeId::TUPLE;
		REQUIRE(copy.id() == expected);
	}
}

TEST_CASE("Constraint check mode survives serialization", "[serialization][deferred]") {
	for (auto check_mode :
	     {ConstraintCheckMode::DEFAULT, ConstraintCheckMode::IMMEDIATE, ConstraintCheckMode::DEFERRED}) {
		for (auto primary_key : {false, true}) {
			UniqueConstraint constraint(vector<Identifier> {Identifier("i")}, primary_key, check_mode);

			Allocator allocator;
			MemoryStream stream(allocator);
			SerializationOptions options;
			options.storage_compatibility = StorageCompatibility::Latest();
			BinarySerializer::Serialize(constraint, stream, options);
			stream.Rewind();
			auto restored = BinaryDeserializer::Deserialize<Constraint>(stream);
			REQUIRE(restored->Cast<UniqueConstraint>().check_mode == check_mode);
			REQUIRE(restored->ToString() == constraint.ToString());
		}
	}
}

TEST_CASE("Test window expression type survives serialization", "[serialization]") {
	auto parser = Parser::GetBuiltinParser();
	auto expressions = parser.ParseExpressionList(
	    "row_number() OVER (), lag(x, 1) OVER (ORDER BY x), sum(x) OVER (PARTITION BY y), first_value(x) OVER ()");
	for (auto version : {StorageVersion::V1_5_0, StorageVersion::V2_0_0}) {
		for (auto &expr : expressions) {
			INFO(expr->ToString());
			Allocator allocator;
			MemoryStream stream(allocator);
			SerializationOptions options;
			options.storage_compatibility.storage_version = version;
			BinarySerializer::Serialize(*expr, stream, options);
			stream.Rewind();
			auto copy = BinaryDeserializer::Deserialize<ParsedExpression>(stream);
			REQUIRE(copy->GetExpressionType() == expr->GetExpressionType());
		}
	}
}

TEST_CASE("Test KeyValueSecret deserialization validates redact_keys", "[serialization]") {
	for (bool valid : {true, false}) {
		Allocator allocator;
		MemoryStream stream(allocator);
		BinarySerializer serializer(stream);
		serializer.Begin();
		auto map_type = LogicalType::MAP(LogicalType::VARCHAR, LogicalType::ANY);
		serializer.WriteProperty(201, "secret_map", Value::MAP(ListType::GetChildType(map_type), vector<Value>()));
		auto redact_keys = valid ? Value::LIST(LogicalType::VARCHAR, vector<Value>()) : Value::INTEGER(42);
		serializer.WriteProperty(202, "redact_keys", redact_keys);
		serializer.End();
		stream.Rewind();

		BinaryDeserializer deserializer(stream);
		deserializer.Begin();
		BaseSecret base({"s3://"}, Identifier("s3"), Identifier("config"), Identifier("name"));
		if (valid) {
			REQUIRE_NOTHROW(KeyValueSecret::Deserialize<KeyValueSecret>(deserializer, base));
		} else {
			REQUIRE_THROWS_WITH(KeyValueSecret::Deserialize<KeyValueSecret>(deserializer, base),
			                    Catch::Contains("Secret redact_keys must be a non-NULL list"));
		}
	}
}

TEST_CASE("Test refresh metadata redaction with legacy redaction lists", "[serialization][secrets]") {
	DuckDB db(nullptr);
	KeyValueSecret secret({"s3://"}, "s3", "config", "legacy_refresh");
	secret.redact_keys = {"secret", "session_token"};
	secret.secret_map["key_id"] = "visible-key";
	auto refresh_info = Value::STRUCT({{"secret", "dummy-secret"}, {"session_token", "dummy-session-token"}});
	secret.secret_map["REFRESH_INFO"] = refresh_info;

	auto check_redaction = [&](const KeyValueSecret &value) {
		auto redacted = value.ToString();
		REQUIRE(StringUtil::Contains(redacted, "REFRESH_INFO=redacted"));
		REQUIRE(StringUtil::Contains(redacted, "key_id=visible-key"));
		REQUIRE_FALSE(StringUtil::Contains(redacted, "dummy-secret"));
		REQUIRE_FALSE(StringUtil::Contains(redacted, "dummy-session-token"));
		auto unredacted = value.ToString(SecretDisplayType::UNREDACTED);
		REQUIRE(StringUtil::Contains(unredacted, refresh_info.ToString()));
		REQUIRE(Value::NotDistinctFrom(value.TryGetValue("refresh_info"), refresh_info));
	};
	check_redaction(secret);

	Allocator allocator;
	MemoryStream stream(allocator);
	BinarySerializer::Serialize(secret, stream);
	stream.Rewind();
	BinaryDeserializer deserializer(stream);
	deserializer.Begin();
	auto restored = SecretManager::Get(*db.instance).DeserializeSecret(deserializer);
	deserializer.End();
	check_redaction(restored->Cast<KeyValueSecret>());
}

} // namespace duckdb
