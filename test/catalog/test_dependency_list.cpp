#include "catch.hpp"
#include "duckdb/catalog/dependency_list.hpp"
#include "duckdb/common/to_string.hpp"

using namespace duckdb;

TEST_CASE("LogicalDependency hash and equality are case-insensitive", "[catalog]") {
	LogicalDependencyHashFunction hash_fn;
	LogicalDependencyEquality eq_fn;

	LogicalDependency dep_lower(nullptr,
	                            CatalogEntryInfo {CatalogType::TABLE_ENTRY,
	                                              {Identifier("outer_schema"), Identifier("inner_schema")},
	                                              Identifier("my_table"),
	                                              Identifier()},
	                            Identifier("my_db"));
	LogicalDependency dep_mixed(nullptr,
	                            CatalogEntryInfo {CatalogType::TABLE_ENTRY,
	                                              {Identifier("Outer_Schema"), Identifier("Inner_Schema")},
	                                              Identifier("My_Table"),
	                                              Identifier()},
	                            Identifier("My_Db"));
	LogicalDependency dep_upper(nullptr,
	                            CatalogEntryInfo {CatalogType::TABLE_ENTRY,
	                                              {Identifier("OUTER_SCHEMA"), Identifier("INNER_SCHEMA")},
	                                              Identifier("MY_TABLE"),
	                                              Identifier()},
	                            Identifier("MY_DB"));

	REQUIRE(eq_fn(dep_lower, dep_mixed));
	REQUIRE(hash_fn(dep_lower) == hash_fn(dep_mixed));
	REQUIRE(hash_fn(dep_lower) == hash_fn(dep_upper));

	// Equal schema and entry names must not cancel each other out in the hash
	unordered_set<uint64_t> hashes;
	for (idx_t i = 0; i < 16; i++) {
		Identifier name("s_" + to_string(i));
		hashes.insert(hash_fn(LogicalDependency(
		    nullptr, CatalogEntryInfo {CatalogType::TYPE_ENTRY, {name}, name, Identifier()}, Identifier("memory"))));
	}
	REQUIRE(hashes.size() == 16);

	// Deduplication and flag merging across mixed-case entries
	dep_lower.flags = DependencyDependentFlags().SetBlocking();
	dep_mixed.flags = DependencyDependentFlags().SetAlterBlocking();

	LogicalDependencyList list_a;
	list_a.AddDependency(dep_lower);
	list_a.AddDependency(dep_mixed);

	REQUIRE(list_a.Set().size() == 1);
	REQUIRE(list_a.Set().count(dep_lower) == 1);
	REQUIRE(list_a.Set().count(dep_mixed) == 1);
	REQUIRE(list_a.Set().count(dep_upper) == 1);
	auto &merged = *list_a.Set().begin();
	REQUIRE(merged.flags.IsBlocking());
	REQUIRE(merged.flags.IsAlterBlocking());

	// Set equality across mixed-case representations
	LogicalDependencyList list_b;
	list_b.AddDependency(dep_upper);
	REQUIRE(list_a == list_b);
	REQUIRE(list_b == list_a);

	// Unset vs set-empty identifiers agree on both hash and equality
	LogicalDependency dep_unset(
	    nullptr, CatalogEntryInfo {CatalogType::TABLE_ENTRY, {}, Identifier("tbl"), Identifier()}, Identifier());
	LogicalDependency dep_empty(
	    nullptr, CatalogEntryInfo {CatalogType::TABLE_ENTRY, {}, Identifier("TBL"), Identifier("")}, Identifier(""));
	REQUIRE(eq_fn(dep_unset, dep_empty));
	REQUIRE(hash_fn(dep_unset) == hash_fn(dep_empty));
}

TEST_CASE("LogicalDependency distinguishes trigger owning table case-insensitively", "[catalog]") {
	LogicalDependencyHashFunction hash_fn;
	LogicalDependencyEquality eq_fn;

	LogicalDependency trig_a_lower(
	    nullptr,
	    CatalogEntryInfo {CatalogType::TRIGGER_ENTRY, {Identifier("main")}, Identifier("on_ins"), Identifier("tbl_a")},
	    Identifier("memory"));
	LogicalDependency trig_a_upper(
	    nullptr,
	    CatalogEntryInfo {CatalogType::TRIGGER_ENTRY, {Identifier("MAIN")}, Identifier("ON_INS"), Identifier("TBL_A")},
	    Identifier("MEMORY"));
	LogicalDependency trig_b(
	    nullptr,
	    CatalogEntryInfo {CatalogType::TRIGGER_ENTRY, {Identifier("main")}, Identifier("on_ins"), Identifier("tbl_b")},
	    Identifier("memory"));

	REQUIRE(eq_fn(trig_a_lower, trig_a_upper));
	REQUIRE(hash_fn(trig_a_lower) == hash_fn(trig_a_upper));
	REQUIRE(!eq_fn(trig_a_lower, trig_b));

	LogicalDependencyList list;
	list.AddDependency(trig_a_lower);
	list.AddDependency(trig_a_upper);
	list.AddDependency(trig_b);
	REQUIRE(list.Set().size() == 2);
	REQUIRE(list.Set().count(trig_a_lower) == 1);
	REQUIRE(list.Set().count(trig_a_upper) == 1);
	REQUIRE(list.Set().count(trig_b) == 1);
}
