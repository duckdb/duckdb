#include "catch.hpp"
#include "duckdb_cpp.hpp"
#include "duckdb_v2.h"
#include "test_cpp_api.hpp"
#include "test_helpers.hpp"

#include <algorithm>
#include <atomic>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <type_traits>
#include <vector>

// ---------------------------------------------------------------------------
// Stable C++ API tests: VirtualCatalog. A database type implemented by deriving
// from VirtualDatabase, VirtualCatalogTransaction and the entry classes:
// attach, transactions, lookups and listings, scans, views, DDL, and what a
// database that overrides nothing optional answers.
// ---------------------------------------------------------------------------

namespace {

using namespace duckdb::cxx;

// The objects of a virtual catalog keep their address: DuckDB refers to them by it.
static_assert(!std::is_copy_constructible<VirtualTableEntry>::value, "entries are not copyable");
static_assert(!std::is_move_constructible<VirtualTableEntry>::value, "entries are not movable");
static_assert(!std::is_move_constructible<VirtualViewEntry>::value, "entries are not movable");
static_assert(!std::is_copy_assignable<VirtualCatalogTransaction>::value, "transactions are not copyable");

// What the virtual catalog saw, latched for the test to assert on afterwards. A function DuckDB calls must not use
// REQUIRE: it would throw through the callback boundary into the engine.
struct MemObserved {
	std::string attached_name;
	std::string attached_path;
	bool attached_read_only = false;
	int64_t option_rows = -1;
	std::string user_data_tag;

	int live_databases = 0;
	int live_transactions = 0;
	int begins = 0;
	int commits = 0;
	int rollbacks = 0;
	int read_only_begins = 0;
	int lookups_in_transaction = 0;
	int auto_commit_begins = 0;
	int table_lists = 0;
	int view_lists = 0;

	std::vector<std::string> created_columns;
	std::vector<std::string> built_columns;
	std::vector<std::string> created_constraints;
	std::string created_view_query;
	std::vector<std::string> created_view_aliases;
	int cascade_drops = 0;
};
MemObserved observed;

struct MemUserData {
	std::string tag;
};

int64_t QueryBigint(Connection &conn, const std::string &sql) {
	auto result = conn.Execute(sql);
	auto chunk = result.FetchChunk();
	REQUIRE(static_cast<bool>(chunk));
	REQUIRE(chunk.GetRowCount() == 1);
	auto view = chunk.GetVector(0).GetView();
	REQUIRE(view.IsValid(0));
	return view.Data<int64_t>()[view.SelAt(0)];
}

// --- The scan function: every column is BIGINT, and column c of row r carries base + r + c. ---

struct MemScanData {
	int64_t base = 0;
	int64_t count = 0;

	bool operator==(const MemScanData &other) const {
		return base == other.base && count == other.count;
	}
};
struct MemScanGlobal {
	int64_t position = 0;
};

constexpr int64_t MEM_BATCH_ROWS = 2;

void MemScanInitGlobal(TableFunction::InitGlobalInput &input) {
	input.SetGlobalState<MemScanGlobal>();
}

void MemScanExec(TableFunction::ExecInput &input) {
	const auto &bind = input.GetBindData<MemScanData>();
	auto &global = input.GetGlobalState<MemScanGlobal>();

	auto chunk = input.GetOutputChunk();
	auto produced = bind.count - global.position;
	if (produced > MEM_BATCH_ROWS) {
		produced = MEM_BATCH_ROWS;
	}
	if (produced > 0) {
		for (idx_t c = 0; c < chunk.GetVectorCount(); c++) {
			auto *out = chunk.GetVector(c).GetDataMutable<int64_t>();
			for (int64_t i = 0; i < produced; i++) {
				out[i] = bind.base + global.position + i + static_cast<int64_t>(c);
			}
		}
	}
	global.position += produced;
	chunk.GetVector(0).SetSize(static_cast<idx_t>(produced));
}

// --- The implementation ---

class MemDatabase;

class MemTransaction final : public VirtualCatalogTransaction {
public:
	MemTransaction() {
		observed.live_transactions++;
	}
	~MemTransaction() override {
		observed.live_transactions--;
	}

	void Commit() override {
		observed.commits++;
	}
	void Rollback() override {
		observed.rollbacks++;
	}

	int lookups = 0;
};

class MemTable final : public VirtualTableEntry {
public:
	MemTable(VirtualSchemaEntry &schema, const VirtualTableInfo &info, int64_t base, int64_t rows)
	    : VirtualTableEntry(schema, info), base(base), rows(rows) {
	}

	void BindScan(ScanBindInput &input) override {
		// The transaction arrives as the class of the implementation.
		input.GetTransaction().Cast<MemTransaction>().lookups++;
		input.SetBindData<MemScanData>(MemScanData {base, rows});
		input.SetCardinality(static_cast<idx_t>(rows), true);
	}

	int64_t base;
	int64_t rows;
};

//! DuckDB may list the tables of a schema on several threads at once
void CountList(int &count) {
	static std::mutex lock;
	std::lock_guard<std::mutex> guard(lock);
	count++;
}

class MemSchema final : public VirtualSchemaEntry {
public:
	MemSchema(MemDatabase &database, std::string_view name);

	VirtualCatalogEntry *FindTable(TableFindInput &input) override {
		observed.lookups_in_transaction = ++input.GetTransaction().Cast<MemTransaction>().lookups;
		auto name = std::string(input.GetName());
		if (name == "broken") {
			throw InvalidInputException("the mem schema refused to look");
		}
		auto table = tables.find(name);
		if (table != tables.end()) {
			return table->second.get();
		}
		auto view = views.find(name);
		if (view != views.end()) {
			return view->second.get();
		}
		return nullptr;
	}

	void ListTables(TableListInput &input) override {
		// A listing of tables also lists the views; a listing of views needs no tables.
		if (input.GetKind() == TableListInput::Kind::TABLE) {
			CountList(observed.table_lists);
			for (auto &table : tables) {
				input.Add(*table.second);
			}
		} else {
			CountList(observed.view_lists);
		}
		for (auto &view : views) {
			input.Add(*view.second);
		}
	}

	VirtualTableEntry &CreateTable(TableCreateInput &input) override;
	VirtualViewEntry &CreateView(ViewCreateInput &input) override;
	void DropTable(VirtualTableEntry &table, TableDropInput &input) override;
	void DropView(VirtualViewEntry &view, ViewDropInput &input) override;

	MemDatabase &mem;
	std::map<std::string, std::unique_ptr<MemTable>> tables;
	std::map<std::string, std::unique_ptr<VirtualViewEntry>> views;
};

class MemDatabase final : public VirtualDatabase {
public:
	explicit MemDatabase(VirtualCatalog::AttachInput &input)
	    : VirtualDatabase(input), scan(*this, MakeScan(input.GetContext().GetFactory())) {
		observed.attached_name = std::string(input.GetName());
		observed.attached_path = std::string(input.GetPath());
		observed.attached_read_only = input.IsReadOnly();
		observed.user_data_tag = input.GetUserData<MemUserData>().tag;

		auto &factory = input.GetContext().GetFactory();
		int64_t rows = 3;
		auto option = input.GetOption("rows");
		if (option) {
			rows = option->Cast(factory, factory.ParseType("BIGINT")).Get<int64_t>();
			observed.option_rows = rows;
		}
		if (rows > 1000) {
			throw InvalidInputException("the mem database holds at most 1000 rows");
		}
		auto default_schema = input.GetOption("default_schema");
		if (default_schema) {
			input.SetDefaultSchema(default_schema->ToText());
		}

		auto main = std::make_unique<MemSchema>(*this, "main");

		VirtualTableInfo numbers("numbers");
		numbers.AddColumn("value", factory.ParseType("BIGINT")).SetScanFunction(scan);
		numbers.SetColumnDefault(0, "5").AddConstraint("PRIMARY KEY (value)");
		numbers.SetComment("some numbers").SetColumnComment(0, "the value");
		main->tables["numbers"] = std::make_unique<MemTable>(*main, numbers, 10, rows);

		VirtualTableInfo pairs("pairs");
		pairs.AddColumn("a", factory.ParseType("BIGINT")).AddColumn("b", factory.ParseType("BIGINT"));
		pairs.SetScanFunction(scan);
		main->tables["pairs"] = std::make_unique<MemTable>(*main, pairs, 100, rows);

		// A table without a scan function, as a plain VirtualTableEntry would be.
		VirtualTableInfo opaque("opaque");
		opaque.AddColumn("value", factory.ParseType("BIGINT"));
		main->tables["opaque"] = std::make_unique<MemTable>(*main, opaque, 0, 0);

		auto check = input.GetOption("check");
		if (check) {
			VirtualTableInfo checked("checked");
			checked.AddColumn("value", factory.ParseType("BIGINT")).SetScanFunction(scan);
			checked.AddConstraint(check->ToText());
			main->tables["checked"] = std::make_unique<MemTable>(*main, checked, 10, rows);
		}

		VirtualViewInfo doubled("doubled", "SELECT value * 2 AS twice FROM numbers");
		doubled.SetComment("twice the numbers");
		main->views["doubled"] = std::make_unique<VirtualViewEntry>(*main, doubled);

		auto renamed = VirtualViewInfo::FromSQL("CREATE VIEW renamed (first) AS SELECT a FROM pairs");
		main->views["renamed"] = std::make_unique<VirtualViewEntry>(*main, renamed);

		schemas["main"] = std::move(main);
		// Counted once constructed: a constructor that throws has no destructor to count it down again.
		observed.live_databases++;
	}

	~MemDatabase() override {
		observed.live_databases--;
	}

	static TableFunction MakeScan(Factory &factory) {
		auto function = TableFunction::Create(factory);
		function.SetInitGlobalCallback(MemScanInitGlobal).SetExecCallback(MemScanExec);
		return function;
	}

	std::unique_ptr<VirtualCatalogTransaction> BeginTransaction(BeginTransactionInput &input) override {
		observed.begins++;
		if (input.IsReadOnly()) {
			observed.read_only_begins++;
		}
		if (input.IsAutoCommit()) {
			observed.auto_commit_begins++;
		}
		return std::make_unique<MemTransaction>();
	}

	VirtualSchemaEntry *FindSchema(SchemaFindInput &input) override {
		auto schema = schemas.find(std::string(input.GetName()));
		return schema == schemas.end() ? nullptr : schema->second.get();
	}

	void ListSchemas(SchemaListInput &input) override {
		for (auto &schema : schemas) {
			input.Add(*schema.second);
		}
	}

	VirtualSchemaEntry &CreateSchema(SchemaCreateInput &input) override {
		auto name = std::string(input.GetName());
		auto &slot = schemas[name];
		slot = std::make_unique<MemSchema>(*this, name);
		return *slot;
	}

	void DropSchema(VirtualSchemaEntry &schema, SchemaDropInput &input) override {
		if (input.IsCascade()) {
			observed.cascade_drops++;
		}
		auto entry = schemas.find(std::string(schema.GetName()));
		dropped_schemas.push_back(std::move(entry->second));
		schemas.erase(entry);
	}

	VirtualScanFunction scan;
	std::map<std::string, std::unique_ptr<MemSchema>> schemas;
	// Dropped entries outlive the transactions that may still use them: kept until the database is detached.
	std::vector<std::unique_ptr<MemSchema>> dropped_schemas;
	std::vector<std::unique_ptr<VirtualCatalogEntry>> dropped_entries;
};

MemSchema::MemSchema(MemDatabase &database, std::string_view name) : VirtualSchemaEntry(database, name), mem(database) {
}

VirtualTableEntry &MemSchema::CreateTable(TableCreateInput &input) {
	auto name = std::string(input.GetName());
	VirtualTableInfo info(name);
	observed.created_columns.clear();
	observed.created_constraints.clear();
	for (idx_t i = 0; i < input.GetColumnCount(); i++) {
		auto column = std::string(input.GetColumnName(i)) + " " + input.GetColumnType(i).ToText();
		if (input.IsColumnNotNull(i)) {
			column += " NOT NULL";
		}
		auto column_default = input.GetColumnDefault(i);
		if (column_default) {
			column += " DEFAULT " + std::string(*column_default);
		}
		observed.created_columns.push_back(column);
		info.AddColumn(std::string(input.GetColumnName(i)), input.GetColumnType(i));
		if (input.IsColumnNotNull(i)) {
			info.SetColumnNotNull(i);
		}
	}
	for (idx_t i = 0; i < input.GetConstraintCount(); i++) {
		observed.created_constraints.emplace_back(input.GetConstraint(i));
	}
	info.SetScanFunction(mem.scan);
	// Created tables are empty: the scan function only writes BIGINT.
	auto &slot = tables[name];
	slot = std::make_unique<MemTable>(*this, info, 0, 0);
	// What the table that was built reports about itself.
	observed.built_columns.clear();
	for (idx_t i = 0; i < slot->GetColumnCount(); i++) {
		auto column = std::string(slot->GetColumnName(i)) + " " + slot->GetColumnType(i).ToText();
		if (slot->IsColumnNotNull(i)) {
			column += " NOT NULL";
		}
		observed.built_columns.push_back(column);
	}
	return *slot;
}

VirtualViewEntry &MemSchema::CreateView(ViewCreateInput &input) {
	auto name = std::string(input.GetName());
	observed.created_view_query = std::string(input.GetQuery());
	observed.created_view_aliases.clear();
	VirtualViewInfo info(name, std::string(input.GetQuery()));
	for (idx_t i = 0; i < input.GetColumnAliasCount(); i++) {
		observed.created_view_aliases.emplace_back(input.GetColumnAlias(i));
		info.AddColumnAlias(std::string(input.GetColumnAlias(i)));
	}
	auto &slot = views[name];
	slot = std::make_unique<VirtualViewEntry>(*this, info);
	return *slot;
}

void MemSchema::DropTable(VirtualTableEntry &table, TableDropInput &input) {
	if (input.IsCascade()) {
		observed.cascade_drops++;
	}
	auto entry = tables.find(std::string(table.GetName()));
	mem.dropped_entries.push_back(std::move(entry->second));
	tables.erase(entry);
}

void MemSchema::DropView(VirtualViewEntry &view, ViewDropInput &) {
	auto entry = views.find(std::string(view.GetName()));
	mem.dropped_entries.push_back(std::move(entry->second));
	views.erase(entry);
}

void RegisterMem(Connection &conn) {
	observed = MemObserved();
	auto catalog = VirtualCatalog::Create<MemDatabase>(conn.GetFactory(), "vmem");
	catalog.SetUserData<MemUserData>(MemUserData {"shared"});
	conn.Register(catalog);
}

// --- A database that implements only what it must ---

class BareSchema final : public VirtualSchemaEntry {
public:
	BareSchema(VirtualDatabase &database, Factory &factory) : VirtualSchemaEntry(database, "main") {
		VirtualTableInfo info("plain");
		info.AddColumn("value", factory.ParseType("BIGINT"));
		plain = std::make_unique<VirtualTableEntry>(*this, info);
	}

	VirtualCatalogEntry *FindTable(TableFindInput &input) override {
		return input.GetName() == "plain" ? plain.get() : nullptr;
	}
	void ListTables(TableListInput &input) override {
		input.Add(*plain);
	}

	std::unique_ptr<VirtualTableEntry> plain;
};

class BareTransaction final : public VirtualCatalogTransaction {
public:
	void Commit() override {
	}
	void Rollback() override {
	}
};

class BareDatabase final : public VirtualDatabase {
public:
	explicit BareDatabase(VirtualCatalog::AttachInput &input)
	    : VirtualDatabase(input), main(*this, input.GetContext().GetFactory()) {
	}

	std::unique_ptr<VirtualCatalogTransaction> BeginTransaction(BeginTransactionInput &) override {
		return std::make_unique<BareTransaction>();
	}
	VirtualSchemaEntry *FindSchema(SchemaFindInput &input) override {
		return input.GetName() == "main" ? &main : nullptr;
	}
	void ListSchemas(SchemaListInput &input) override {
		input.Add(main);
		// A schema added twice is listed once.
		input.Add(main);
	}

	BareSchema main;
};

// --- A database whose readable table carries the constraint the ATTACH options give ---

// Reads the rows 1 and 2, whatever the transaction.
class ConstrainedTable final : public VirtualTableEntry {
public:
	ConstrainedTable(VirtualSchemaEntry &schema, const VirtualTableInfo &info) : VirtualTableEntry(schema, info) {
	}

	void BindScan(ScanBindInput &input) override {
		input.SetBindData<MemScanData>(MemScanData {1, 2});
		input.SetCardinality(2, true);
	}
};

class ConstrainedSchema final : public VirtualSchemaEntry {
public:
	ConstrainedSchema(VirtualDatabase &database, std::string_view name) : VirtualSchemaEntry(database, name) {
	}

	// Adds the table (column BIGINT) with the constraints, which are separated by semicolons
	void AddTable(Factory &factory, VirtualScanFunction &scan, const std::string &table_name, const std::string &column,
	              const std::string &constraints) {
		VirtualTableInfo info(table_name);
		info.AddColumn(column, factory.ParseType("BIGINT")).SetScanFunction(scan);
		std::string::size_type start = 0;
		while (start < constraints.size()) {
			auto end = constraints.find(';', start);
			end = end == std::string::npos ? constraints.size() : end;
			info.AddConstraint(constraints.substr(start, end - start));
			start = end + 1;
		}
		tables.push_back(std::make_unique<ConstrainedTable>(*this, info));
	}

	VirtualCatalogEntry *FindTable(TableFindInput &input) override {
		for (auto &table : tables) {
			if (table->GetName() == input.GetName()) {
				return table.get();
			}
		}
		return nullptr;
	}
	void ListTables(TableListInput &input) override {
		for (auto &table : tables) {
			input.Add(*table);
		}
	}

	std::vector<std::unique_ptr<VirtualTableEntry>> tables;
};

// Schema main holds t (value BIGINT) with the constraints of the option constraint, and other (id BIGINT) with those
// of the option other if it is given; schema s2 holds other (id BIGINT) with those of the option s2_other.
class ConstrainedDatabase final : public VirtualDatabase {
public:
	explicit ConstrainedDatabase(VirtualCatalog::AttachInput &input)
	    : VirtualDatabase(input), scan(*this, MemDatabase::MakeScan(input.GetContext().GetFactory())),
	      main(*this, "main"), s2(*this, "s2") {
		auto &factory = input.GetContext().GetFactory();
		main.AddTable(factory, scan, "t", "value", input.GetOption("constraint")->ToText());
		auto other = input.GetOption("other");
		if (other) {
			main.AddTable(factory, scan, "other", "id", other->ToText());
		}
		auto s2_other = input.GetOption("s2_other");
		s2.AddTable(factory, scan, "other", "id", s2_other ? s2_other->ToText() : std::string());
	}

	std::unique_ptr<VirtualCatalogTransaction> BeginTransaction(BeginTransactionInput &) override {
		return std::make_unique<BareTransaction>();
	}
	VirtualSchemaEntry *FindSchema(SchemaFindInput &input) override {
		if (input.GetName() == "main") {
			return &main;
		}
		return input.GetName() == "s2" ? &s2 : nullptr;
	}
	void ListSchemas(SchemaListInput &input) override {
		input.Add(main);
		input.Add(s2);
	}

	VirtualScanFunction scan;
	ConstrainedSchema main;
	ConstrainedSchema s2;
};

} // namespace

TEST_CASE("Stable C++API: virtual catalog attaches and scans", "[cpp_api][cpp_api_vcatalog]") {
	auto db = Instance(":memory:");
	auto conn = db.Connect();
	RegisterMem(conn);

	conn.Execute("ATTACH 'somewhere' AS mem (TYPE vmem, rows 5)").Drain();
	REQUIRE(observed.live_databases == 1);
	REQUIRE(observed.attached_name == "mem");
	REQUIRE(observed.attached_path == "somewhere");
	REQUIRE_FALSE(observed.attached_read_only);
	REQUIRE(observed.option_rows == 5);
	REQUIRE(observed.user_data_tag == "shared");

	SECTION("tables are read through the scan function") {
		// 10 + 11 + 12 + 13 + 14
		REQUIRE(QueryBigint(conn, "SELECT sum(value)::BIGINT FROM mem.main.numbers") == 60);
		REQUIRE(QueryBigint(conn, "SELECT count(*) FROM mem.numbers") == 5);
		// column c of row r carries base + r + c
		REQUIRE(QueryBigint(conn, "SELECT sum(b - a)::BIGINT FROM mem.main.pairs") == 5);
		REQUIRE(QueryBigint(conn, "SELECT min(a) FROM mem.main.pairs") == 100);
	}

	SECTION("views bind against the tables of their schema") {
		REQUIRE(QueryBigint(conn, "SELECT sum(twice)::BIGINT FROM mem.main.doubled") == 120);
		REQUIRE(QueryBigint(conn, "SELECT sum(first)::BIGINT FROM mem.main.renamed") == 510);
	}

	SECTION("schemas, tables and views are listed") {
		REQUIRE(QueryBigint(conn, "SELECT count(*) FROM duckdb_schemas() WHERE database_name = 'mem'") == 1);
		REQUIRE(QueryBigint(conn, "SELECT count(*) FROM duckdb_tables() WHERE database_name = 'mem'") == 3);
		REQUIRE(QueryBigint(conn, "SELECT count(*) FROM duckdb_views() WHERE database_name = 'mem'") == 2);
	}

	SECTION("a table without a scan function cannot be read") {
		REQUIRE_THROWS_WITH(conn.Execute("SELECT * FROM mem.main.opaque").Drain(),
		                    Catch::Matchers::Contains("has no scan"));
	}

	SECTION("what a function throws is the error of the statement") {
		REQUIRE_THROWS_WITH(conn.Execute("SELECT * FROM mem.main.broken").Drain(),
		                    Catch::Matchers::Contains("the mem schema refused to look"));
		REQUIRE_THROWS_WITH(conn.Execute("SELECT * FROM mem.main.missing").Drain(),
		                    Catch::Matchers::Contains("does not exist"));
	}

	SECTION("detaching destroys the database") {
		conn.Execute("DETACH mem").Drain();
		REQUIRE(observed.live_databases == 0);
		REQUIRE(observed.live_transactions == 0);
	}
}

TEST_CASE("Stable C++API: virtual catalog attach failures", "[cpp_api][cpp_api_vcatalog]") {
	auto db = Instance(":memory:");
	auto conn = db.Connect();
	RegisterMem(conn);

	// The constructor throws: nothing is attached, and the half-built database is gone.
	REQUIRE_THROWS_WITH(conn.Execute("ATTACH 'x' AS bad (TYPE vmem, rows 5000)").Drain(),
	                    Catch::Matchers::Contains("holds at most 1000 rows"));
	REQUIRE(observed.live_databases == 0);

	// An option the constructor never asked for.
	REQUIRE_THROWS_WITH(conn.Execute("ATTACH 'x' AS bad (TYPE vmem, colour 'red')").Drain(),
	                    Catch::Matchers::Contains("colour"));
	REQUIRE(observed.live_databases == 0);

	// An option that was not given has no value.
	observed.option_rows = -1;
	conn.Execute("ATTACH 'x' AS ro (TYPE vmem, READ_ONLY)").Drain();
	REQUIRE(observed.attached_read_only);
	REQUIRE(observed.option_rows == -1);
	REQUIRE(QueryBigint(conn, "SELECT count(*) FROM ro.numbers") == 3);

	// A database names its default schema: the one a name without a schema refers to.
	conn.Execute("ATTACH 'x' AS other (TYPE vmem, default_schema 'extra')").Drain();
	conn.Execute("CREATE SCHEMA other.extra").Drain();
	conn.Execute("CREATE TABLE other.extra.only_here (i BIGINT)").Drain();
	REQUIRE(QueryBigint(conn, "SELECT count(*) FROM other.only_here") == 0);
	REQUIRE_THROWS_WITH(conn.Execute("SELECT * FROM other.numbers").Drain(),
	                    Catch::Matchers::Contains("does not exist"));
	REQUIRE(QueryBigint(conn, "SELECT count(*) FROM other.main.numbers") == 3);

	// The name is taken once registered.
	auto again = VirtualCatalog::Create<MemDatabase>(conn.GetFactory(), "vmem");
	REQUIRE_THROWS_AS(conn.Register(again), Exception);
}

TEST_CASE("Stable C++API: virtual catalog transactions", "[cpp_api][cpp_api_vcatalog]") {
	auto db = Instance(":memory:");
	auto conn = db.Connect();
	RegisterMem(conn);
	conn.Execute("ATTACH 'x' AS mem (TYPE vmem)").Drain();

	auto begins = observed.begins;
	auto commits = observed.commits;
	auto rollbacks = observed.rollbacks;

	conn.Execute("BEGIN").Drain();
	REQUIRE(QueryBigint(conn, "SELECT count(*) FROM mem.numbers") == 3);
	REQUIRE(QueryBigint(conn, "SELECT count(*) FROM mem.pairs") == 3);
	// Both statements ran in the one transaction: its object counted their lookups and binds.
	REQUIRE(observed.begins == begins + 1);
	REQUIRE(observed.lookups_in_transaction >= 3);
	REQUIRE(observed.live_transactions == 1);
	conn.Execute("COMMIT").Drain();
	REQUIRE(observed.commits == commits + 1);
	REQUIRE(observed.live_transactions == 0);

	conn.Execute("BEGIN").Drain();
	REQUIRE(QueryBigint(conn, "SELECT count(*) FROM mem.numbers") == 3);
	conn.Execute("ROLLBACK").Drain();
	REQUIRE(observed.rollbacks == rollbacks + 1);
	REQUIRE(observed.live_transactions == 0);

	auto read_only = observed.read_only_begins;
	conn.Execute("BEGIN TRANSACTION READ ONLY").Drain();
	REQUIRE(QueryBigint(conn, "SELECT count(*) FROM mem.numbers") == 3);
	conn.Execute("COMMIT").Drain();
	REQUIRE(observed.read_only_begins == read_only + 1);

	// A statement outside BEGIN commits automatically, an explicit transaction does not.
	auto auto_commit = observed.auto_commit_begins;
	REQUIRE(QueryBigint(conn, "SELECT count(*) FROM mem.numbers") == 3);
	REQUIRE(observed.auto_commit_begins == auto_commit + 1);
	conn.Execute("BEGIN").Drain();
	REQUIRE(QueryBigint(conn, "SELECT count(*) FROM mem.numbers") == 3);
	conn.Execute("COMMIT").Drain();
	REQUIRE(observed.auto_commit_begins == auto_commit + 1);
}

TEST_CASE("Stable C++API: virtual catalog DDL", "[cpp_api][cpp_api_vcatalog]") {
	auto db = Instance(":memory:");
	auto conn = db.Connect();
	RegisterMem(conn);
	conn.Execute("ATTACH 'x' AS mem (TYPE vmem)").Drain();

	SECTION("schemas") {
		conn.Execute("CREATE SCHEMA mem.extra").Drain();
		REQUIRE(QueryBigint(conn, "SELECT count(*) FROM duckdb_schemas() WHERE database_name = 'mem'") == 2);
		conn.Execute("CREATE SCHEMA IF NOT EXISTS mem.extra").Drain();
		REQUIRE_THROWS_AS(conn.Execute("CREATE SCHEMA mem.extra").Drain(), Exception);

		conn.Execute("DROP SCHEMA mem.extra CASCADE").Drain();
		REQUIRE(observed.cascade_drops == 1);
		REQUIRE(QueryBigint(conn, "SELECT count(*) FROM duckdb_schemas() WHERE database_name = 'mem'") == 1);
		conn.Execute("DROP SCHEMA IF EXISTS mem.extra").Drain();
	}

	SECTION("tables") {
		conn.Execute("CREATE TABLE mem.main.made (id BIGINT NOT NULL DEFAULT 7, name VARCHAR, PRIMARY KEY (id))")
		    .Drain();
		REQUIRE(observed.created_columns.size() == 2);
		REQUIRE(observed.created_columns[0] == "id BIGINT NOT NULL DEFAULT 7");
		REQUIRE(observed.created_columns[1] == "name VARCHAR");
		REQUIRE(observed.created_constraints.size() == 1);
		REQUIRE(observed.created_constraints[0] == "PRIMARY KEY(id)");
		REQUIRE(QueryBigint(conn, "SELECT count(*) FROM mem.main.made") == 0);
		// The table that was built reports its columns, and carries the NOT NULL it was given.
		REQUIRE(observed.built_columns.size() == 2);
		REQUIRE(observed.built_columns[0] == "id BIGINT NOT NULL");
		REQUIRE(observed.built_columns[1] == "name VARCHAR");
		REQUIRE(QueryBigint(conn, "SELECT count(*) FROM pragma_table_info('mem.main.made') WHERE \"notnull\"") == 1);

		conn.Execute("CREATE TABLE IF NOT EXISTS mem.main.made (other INTEGER)").Drain();
		REQUIRE(observed.created_columns.size() == 2);
		conn.Execute("CREATE OR REPLACE TABLE mem.main.made (other INTEGER)").Drain();
		REQUIRE(observed.created_columns.size() == 1);
		REQUIRE(observed.created_columns[0] == "other INTEGER");

		conn.Execute("DROP TABLE mem.main.made").Drain();
		REQUIRE_THROWS_WITH(conn.Execute("SELECT * FROM mem.main.made").Drain(),
		                    Catch::Matchers::Contains("does not exist"));
		// A table is not a view.
		REQUIRE_THROWS_AS(conn.Execute("DROP VIEW mem.main.numbers").Drain(), Exception);
	}

	SECTION("views") {
		conn.Execute("CREATE VIEW mem.main.tripled (thrice) AS SELECT value * 3 FROM numbers").Drain();
		REQUIRE(observed.created_view_aliases.size() == 1);
		REQUIRE(observed.created_view_aliases[0] == "thrice");
		// The query arrives as DuckDB renders it.
		REQUIRE(observed.created_view_query == "SELECT (\"value\" * 3) FROM numbers");
		// 30 + 33 + 36
		REQUIRE(QueryBigint(conn, "SELECT sum(thrice)::BIGINT FROM mem.main.tripled") == 99);

		conn.Execute("DROP VIEW mem.main.tripled").Drain();
		REQUIRE_THROWS_WITH(conn.Execute("SELECT * FROM mem.main.tripled").Drain(),
		                    Catch::Matchers::Contains("does not exist"));
	}
}

TEST_CASE("Stable C++API: virtual catalog main schema is not dropped or replaced", "[cpp_api][cpp_api_vcatalog]") {
	auto db = Instance(":memory:");
	auto conn = db.Connect();
	RegisterMem(conn);
	conn.Execute("ATTACH 'x' AS mem (TYPE vmem)").Drain();

	const char *statements[] = {"DROP SCHEMA mem.main", "DROP SCHEMA mem.main CASCADE",
	                            "DROP SCHEMA IF EXISTS mem.main CASCADE", "CREATE OR REPLACE SCHEMA mem.main"};
	for (auto statement : statements) {
		INFO(statement);
		REQUIRE_THROWS_WITH(
		    conn.Execute(statement).Drain(),
		    Catch::Matchers::Contains("Cannot drop entry \"main\" because it is an internal system entry"));
		// No callback ran, and the database is still usable.
		REQUIRE(observed.cascade_drops == 0);
		REQUIRE(QueryBigint(conn, "SELECT 42::BIGINT") == 42);
		REQUIRE(QueryBigint(conn, "SELECT sum(value)::BIGINT FROM mem.main.numbers") == 33);
		REQUIRE(QueryBigint(conn, "SELECT count(*) FROM duckdb_tables() WHERE database_name = 'mem'") == 3);
	}
	conn.Execute("CREATE SCHEMA IF NOT EXISTS mem.main").Drain();
	REQUIRE(QueryBigint(conn, "SELECT count(*) FROM duckdb_schemas() WHERE database_name = 'mem'") == 1);

	// Other schemas are still replaced and dropped through the callbacks
	conn.Execute("CREATE SCHEMA mem.extra").Drain();
	conn.Execute("CREATE OR REPLACE SCHEMA mem.extra").Drain();
	conn.Execute("DROP SCHEMA mem.extra CASCADE").Drain();
	REQUIRE(observed.cascade_drops == 1);
	REQUIRE(QueryBigint(conn, "SELECT count(*) FROM duckdb_schemas() WHERE database_name = 'mem'") == 1);
}

TEST_CASE("Stable C++API: virtual catalog defaults", "[cpp_api][cpp_api_vcatalog]") {
	auto db = Instance(":memory:");
	auto conn = db.Connect();
	auto catalog = VirtualCatalog::Create<BareDatabase>(conn.GetFactory(), "vbare");
	conn.Register(catalog);
	conn.Execute("ATTACH 'x' AS bare (TYPE vbare)").Drain();

	REQUIRE(QueryBigint(conn, "SELECT count(*) FROM duckdb_schemas() WHERE database_name = 'bare'") == 1);
	REQUIRE(QueryBigint(conn, "SELECT count(*) FROM duckdb_tables() WHERE database_name = 'bare'") == 1);

	// What is not overridden is not supported.
	REQUIRE_THROWS_WITH(conn.Execute("CREATE SCHEMA bare.extra").Drain(),
	                    Catch::Matchers::Contains("Creating schemas is not supported"));
	// main is internal, whether or not dropping schemas is supported
	REQUIRE_THROWS_WITH(conn.Execute("DROP SCHEMA bare.main").Drain(),
	                    Catch::Matchers::Contains("Cannot drop entry \"main\" because it is an internal system entry"));
	REQUIRE_THROWS_WITH(conn.Execute("CREATE TABLE bare.main.t (i INTEGER)").Drain(),
	                    Catch::Matchers::Contains("Creating tables is not supported"));
	REQUIRE_THROWS_WITH(conn.Execute("CREATE VIEW bare.main.v AS SELECT 1").Drain(),
	                    Catch::Matchers::Contains("Creating views is not supported"));
	REQUIRE_THROWS_WITH(conn.Execute("DROP TABLE bare.main.plain").Drain(),
	                    Catch::Matchers::Contains("Dropping tables is not supported"));
	REQUIRE_THROWS_WITH(conn.Execute("SELECT * FROM bare.main.plain").Drain(),
	                    Catch::Matchers::Contains("has no scan"));
}

TEST_CASE("Stable C++API: virtual catalog objects cast to the class of the implementation",
          "[cpp_api][cpp_api_vcatalog]") {
	BareTransaction transaction;
	VirtualCatalogTransaction &base = transaction;
	REQUIRE(&base.Cast<BareTransaction>() == &transaction);
	const VirtualCatalogTransaction &const_base = transaction;
	REQUIRE(&const_base.Cast<BareTransaction>() == &transaction);
}

TEST_CASE("Stable C++API: virtual catalog lists tables and views by kind", "[cpp_api][cpp_api_vcatalog]") {
	auto db = Instance(":memory:");
	auto conn = db.Connect();
	RegisterMem(conn);
	conn.Execute("ATTACH 'x' AS mem (TYPE vmem)").Drain();

	// duckdb_views() asks for the views only, which need no tables to be built.
	auto tables = observed.table_lists;
	auto views = observed.view_lists;
	REQUIRE(QueryBigint(conn, "SELECT count(*) FROM duckdb_tables() WHERE database_name = 'mem'") == 3);
	REQUIRE(observed.table_lists == tables + 1);
	REQUIRE(observed.view_lists == views);
	REQUIRE(QueryBigint(conn, "SELECT count(*) FROM duckdb_views() WHERE database_name = 'mem'") == 2);
	REQUIRE(observed.view_lists == views + 1);
	REQUIRE(observed.table_lists == tables + 1);

	// A listing of tables includes the views: their columns are listed too.
	REQUIRE(QueryBigint(conn, "SELECT count(*) FROM duckdb_columns() WHERE database_name = 'mem' AND table_name = "
	                          "'doubled'") == 1);
	REQUIRE(QueryBigint(conn, "SELECT count(*) FROM information_schema.columns WHERE table_catalog = 'mem' AND "
	                          "table_name = 'doubled'") == 1);
	REQUIRE(QueryBigint(conn, "SELECT count(*) FROM duckdb_columns() WHERE database_name = 'mem'") == 6);
}

TEST_CASE("Stable C++API: virtual catalog tables carry defaults, constraints and comments",
          "[cpp_api][cpp_api_vcatalog]") {
	auto db = Instance(":memory:");
	auto conn = db.Connect();
	RegisterMem(conn);
	conn.Execute("ATTACH 'x' AS mem (TYPE vmem)").Drain();

	REQUIRE(QueryBigint(
	            conn,
	            "SELECT count(*) FROM duckdb_tables() WHERE database_name = 'mem' AND comment = 'some numbers'") == 1);
	REQUIRE(QueryBigint(conn, "SELECT count(*) FROM duckdb_columns() WHERE database_name = 'mem' AND column_name = "
	                          "'value' AND comment = 'the value' AND column_default = '5'") == 1);
	REQUIRE(QueryBigint(conn, "SELECT count(*) FROM duckdb_constraints() WHERE database_name = 'mem' AND "
	                          "constraint_type = 'PRIMARY KEY'") == 1);
	REQUIRE(QueryBigint(
	            conn,
	            "SELECT count(*) FROM duckdb_views() WHERE database_name = 'mem' AND comment = 'twice the numbers'") ==
	        1);
}

TEST_CASE("Stable C++API: virtual catalog scans of different tables stay apart", "[cpp_api][cpp_api_vcatalog]") {
	auto db = Instance(":memory:");
	auto conn = db.Connect();
	RegisterMem(conn);
	conn.Execute("ATTACH 'x' AS mem (TYPE vmem)").Drain();

	// Two tables of one layout in one database, read by the same scan function without arguments.
	conn.Execute("CREATE TABLE mem.main.empty_numbers (value BIGINT)").Drain();
	const std::string sums = "(SELECT sum(value)::BIGINT FROM mem.main.numbers UNION ALL SELECT sum(value)::BIGINT "
	                         "FROM mem.main.empty_numbers) sums(s)";
	REQUIRE(QueryBigint(conn, "SELECT count(*) FROM " + sums) == 2);
	REQUIRE(QueryBigint(conn, "SELECT count(*) FROM " + sums + " WHERE s IS NULL") == 1);
	REQUIRE(QueryBigint(conn, "SELECT sum(s)::BIGINT FROM " + sums) == 33);

	// The same table name in two databases of one type.
	conn.Execute("ATTACH 'y' AS none (TYPE vmem, rows 0)").Drain();
	REQUIRE(QueryBigint(conn, "SELECT count(*) FROM (SELECT value FROM mem.main.numbers EXCEPT SELECT value FROM "
	                          "none.main.numbers)") == 3);
	REQUIRE(QueryBigint(conn, "SELECT count(*) FROM (SELECT value FROM none.main.numbers EXCEPT SELECT value FROM "
	                          "mem.main.numbers)") == 0);
}

TEST_CASE("Stable C++API: virtual catalog primary keys are NOT NULL", "[cpp_api][cpp_api_vcatalog]") {
	auto db = Instance(":memory:");
	auto conn = db.Connect();
	RegisterMem(conn);
	conn.Execute("ATTACH 'x' AS mem (TYPE vmem)").Drain();

	REQUIRE(QueryBigint(conn, "SELECT count(*) FROM pragma_table_info('mem.main.numbers') WHERE \"notnull\" AND pk") ==
	        1);
	REQUIRE(QueryBigint(conn, "SELECT count(*) FROM duckdb_columns() WHERE database_name = 'mem' AND table_name = "
	                          "'numbers' AND NOT is_nullable") == 1);
	REQUIRE(QueryBigint(conn, "SELECT count(*) FROM duckdb_constraints() WHERE database_name = 'mem' AND table_name = "
	                          "'numbers' AND constraint_type = 'NOT NULL'") == 1);
}

TEST_CASE("Stable C++API: virtual catalog constraints name columns of their table", "[cpp_api][cpp_api_vcatalog]") {
	auto db = Instance(":memory:");
	auto conn = db.Connect();
	auto catalog = VirtualCatalog::Create<ConstrainedDatabase>(conn.GetFactory(), "vconstrained");
	conn.Register(catalog);

	const char *invalid[] = {"UNIQUE (missing)",        "PRIMARY KEY (missing)",
	                         "UNIQUE (value, missing)", "CHECK (nosuch > 0)",
	                         "CHECK (t.nosuch > 0)",    "FOREIGN KEY (missing) REFERENCES other (id)"};
	for (auto constraint : invalid) {
		INFO(constraint);
		auto sql = std::string("ATTACH 'x' AS bad (TYPE vconstrained, constraint '") + constraint + "')";
		REQUIRE_THROWS_AS(conn.Execute(sql).Drain(), InvalidInputException);
		REQUIRE_THROWS_WITH(conn.Execute(sql).Drain(), Catch::Matchers::Contains("does not have"));
		// Nothing is attached, and the database is still usable.
		REQUIRE(QueryBigint(conn, "SELECT count(*) FROM duckdb_databases() WHERE database_name = 'bad'") == 0);
		REQUIRE(QueryBigint(conn, "SELECT 42::BIGINT") == 42);
		REQUIRE(QueryBigint(conn, "SELECT count(*) FROM duckdb_constraints()") == 0);
	}

	const char *valid[] = {"UNIQUE (value)", "PRIMARY KEY (VALUE)", "CHECK (value > 0)", "CHECK (t.value > 0)",
	                       "FOREIGN KEY (value) REFERENCES other (id)"};
	for (auto constraint : valid) {
		INFO(constraint);
		conn.Execute(std::string("ATTACH 'x' AS good (TYPE vconstrained, constraint '") + constraint + "')").Drain();
		REQUIRE(QueryBigint(conn, "SELECT count(*) FROM duckdb_constraints() WHERE database_name = 'good' AND "
		                          "constraint_type <> 'NOT NULL'") == 1);
		conn.Execute("DETACH good").Drain();
	}
}

TEST_CASE("Stable C++API: virtual catalog foreign key positions use the primary key order",
          "[cpp_api][cpp_api_vcatalog]") {
	auto db = Instance(":memory:");
	auto conn = db.Connect();
	auto catalog = VirtualCatalog::Create<ConstrainedDatabase>(conn.GetFactory(), "vconstrained");
	conn.Register(catalog);

	conn.Execute("ATTACH 'x' AS v (TYPE vconstrained, constraint 'FOREIGN KEY (value) REFERENCES other', other "
	             "'PRIMARY KEY (id)')")
	    .Drain();
	REQUIRE(QueryBigint(conn, "SELECT count(*) FROM information_schema.key_column_usage WHERE table_catalog = 'v' "
	                          "AND table_name = 't' AND position_in_unique_constraint = 1") == 1);
}

TEST_CASE("Stable C++API: virtual catalog create callbacks keep the check mode of a constraint",
          "[cpp_api][cpp_api_vcatalog]") {
	auto db = Instance(":memory:");
	auto conn = db.Connect();
	RegisterMem(conn);
	conn.Execute("ATTACH 'x' AS mem (TYPE vmem)").Drain();

	conn.Execute("CREATE TABLE mem.main.deferred_key (id BIGINT UNIQUE DEFERRED)").Drain();
	REQUIRE(observed.created_constraints.size() == 1);
	REQUIRE(observed.created_constraints[0] == "UNIQUE(id) DEFERRED");
}

TEST_CASE("Stable C++API: virtual catalog refuses secure views", "[cpp_api][cpp_api_vcatalog]") {
	auto db = Instance(":memory:");
	auto conn = db.Connect();
	RegisterMem(conn);
	conn.Execute("ATTACH 'x' AS mem (TYPE vmem)").Drain();
	conn.Execute("CREATE TABLE private_rows (i INTEGER, p VARCHAR)").Drain();

	observed.created_view_query.clear();
	REQUIRE_THROWS_WITH(
	    conn.Execute("CREATE SECURE VIEW mem.main.public_rows AS SELECT * FROM memory.main.private_rows").Drain(),
	    Catch::Matchers::Contains("secure views is not supported"));
	REQUIRE_THROWS_WITH(conn.Execute("CREATE OR REPLACE SECURE VIEW mem.main.doubled AS SELECT 1").Drain(),
	                    Catch::Matchers::Contains("secure views is not supported"));
	// The callback was never invoked, and the view it would have replaced is still there.
	REQUIRE(observed.created_view_query.empty());
	REQUIRE(QueryBigint(conn, "SELECT count(*) FROM duckdb_views() WHERE database_name = 'mem'") == 2);
	REQUIRE(QueryBigint(conn, "SELECT sum(twice)::BIGINT FROM mem.main.doubled") == 66);
}

TEST_CASE("Stable C++API: virtual catalog refuses DML and indexes", "[cpp_api][cpp_api_vcatalog]") {
	auto db = Instance(":memory:");
	auto conn = db.Connect();
	RegisterMem(conn);
	conn.Execute("ATTACH 'x' AS mem (TYPE vmem)").Drain();

	const char *statements[] = {
	    "INSERT INTO mem.main.numbers VALUES (1)",
	    "DELETE FROM mem.main.numbers",
	    "DELETE FROM mem.main.numbers WHERE value = 10",
	    "UPDATE mem.main.numbers SET value = value + 1",
	    "TRUNCATE mem.main.numbers",
	    "MERGE INTO mem.main.numbers USING (SELECT 10 AS v) s ON value = v WHEN MATCHED THEN DELETE",
	    "MERGE INTO mem.main.numbers USING (SELECT 1 AS v) s ON value = v WHEN NOT MATCHED THEN INSERT VALUES (v)",
	    "CREATE INDEX idx ON mem.main.numbers (value)",
	    "CREATE UNIQUE INDEX idx ON mem.main.pairs (a, b)",
	    "ALTER TABLE mem.main.pairs ADD PRIMARY KEY (a)"};
	for (auto statement : statements) {
		INFO(statement);
		REQUIRE_THROWS_AS(conn.Execute(statement).Drain(), NotImplementedException);
		REQUIRE_THROWS_WITH(conn.Execute(statement).Drain(), Catch::Matchers::Contains("not supported"));
		// The database is still usable.
		REQUIRE(QueryBigint(conn, "SELECT sum(value)::BIGINT FROM mem.main.numbers") == 33);
		REQUIRE(QueryBigint(conn, "SELECT count(*) FROM duckdb_indexes() WHERE database_name = 'mem'") == 0);
	}
	REQUIRE_THROWS_WITH(conn.Execute("CREATE INDEX idx ON mem.main.numbers (value)").Drain(),
	                    Catch::Matchers::Contains("Creating indexes is not supported in vmem databases"));
}

TEST_CASE("Stable C++API: virtual catalog refuses DML on tables with constraints", "[cpp_api][cpp_api_vcatalog]") {
	auto db = Instance(":memory:");
	auto conn = db.Connect();
	auto catalog = VirtualCatalog::Create<ConstrainedDatabase>(conn.GetFactory(), "vconstrained");
	conn.Register(catalog);

	const char *constraints[] = {"FOREIGN KEY (value) REFERENCES other (id)",
	                             "FOREIGN KEY (value) REFERENCES other",
	                             "FOREIGN KEY (value) REFERENCES t (value)",
	                             "FOREIGN KEY (value) REFERENCES s2.other (id)",
	                             "PRIMARY KEY (value)",
	                             "UNIQUE (value)",
	                             "CHECK (value > 0)"};
	struct Refused {
		const char *statement;
		const char *error;
	};
	const Refused statements[] = {
	    {"INSERT INTO v.main.t VALUES (1)", "INSERT is not supported in vconstrained databases"},
	    {"DELETE FROM v.main.t", "DELETE is not supported in vconstrained databases"},
	    {"DELETE FROM v.main.t WHERE value = 1", "DELETE is not supported in vconstrained databases"},
	    {"UPDATE v.main.t SET value = 2", "UPDATE is not supported in vconstrained databases"},
	    {"TRUNCATE v.main.t", "DELETE is not supported in vconstrained databases"},
	    {"MERGE INTO v.main.t USING (SELECT 1 AS id) s ON value = id WHEN MATCHED THEN DELETE "
	     "WHEN NOT MATCHED THEN INSERT VALUES (id)",
	     "MERGE INTO is not supported in vconstrained databases"},
	    {"CREATE INDEX idx ON v.main.t (value)", "Creating indexes is not supported in vconstrained databases"}};
	for (auto constraint : constraints) {
		conn.Execute(std::string("ATTACH 'x' AS v (TYPE vconstrained, constraint '") + constraint + "')").Drain();
		// The table is readable, so each statement reaches the catalog that refuses it.
		REQUIRE(QueryBigint(conn, "SELECT sum(value)::BIGINT FROM v.main.t") == 3);
		for (auto &refused : statements) {
			INFO(constraint << ": " << refused.statement);
			REQUIRE_THROWS_AS(conn.Execute(refused.statement).Drain(), NotImplementedException);
			REQUIRE_THROWS_WITH(conn.Execute(refused.statement).Drain(), Catch::Matchers::Contains(refused.error));
			// The database is still usable.
			REQUIRE(QueryBigint(conn, "SELECT count(*) FROM duckdb_constraints() WHERE database_name = 'v' AND "
			                          "constraint_type <> 'NOT NULL'") == 1);
			REQUIRE(QueryBigint(conn, "SELECT sum(value)::BIGINT FROM v.main.t") == 3);
		}
		conn.Execute("DETACH v").Drain();
	}
}

TEST_CASE("Stable C++API: virtual catalog foreign keys DuckDB cannot order refuse EXPORT and COPY",
          "[cpp_api][cpp_api_vcatalog]") {
	auto db = Instance(":memory:");
	auto conn = db.Connect();
	auto catalog = VirtualCatalog::Create<ConstrainedDatabase>(conn.GetFactory(), "vconstrained");
	conn.Register(catalog);
	conn.Execute("ATTACH ':memory:' AS target").Drain();

	// The table itself, and a table its schema does not list, also when another schema lists it
	const char *constraints[] = {"FOREIGN KEY (value) REFERENCES t (value)",
	                             "FOREIGN KEY (value) REFERENCES other (id)",
	                             "FOREIGN KEY (value) REFERENCES main.other (id)"};
	auto dir = duckdb::TestCreatePath("vcatalog_fk_export");
	for (auto constraint : constraints) {
		INFO(constraint);
		conn.Execute(std::string("ATTACH 'x' AS v (TYPE vconstrained, constraint '") + constraint + "')").Drain();
		const std::string statements[] = {"EXPORT DATABASE v TO '" + dir + "'", "COPY FROM DATABASE v TO target"};
		for (auto &statement : statements) {
			INFO(statement);
			REQUIRE_THROWS_AS(conn.Execute(statement).Drain(), BinderException);
			REQUIRE_THROWS_WITH(conn.Execute(statement).Drain(),
			                    Catch::Matchers::Contains("Cannot order the tables main.t by their foreign keys"));
		}
		// Nothing was copied, and the database is still usable.
		REQUIRE(QueryBigint(conn, "SELECT count(*) FROM duckdb_tables() WHERE database_name = 'target'") == 0);
		REQUIRE(QueryBigint(conn, "SELECT sum(value)::BIGINT FROM v.main.t") == 3);
		conn.Execute("DETACH v").Drain();
	}
}

TEST_CASE("Stable C++API: virtual catalog foreign keys CREATE TABLE refuses refuse EXPORT and COPY",
          "[cpp_api][cpp_api_vcatalog]") {
	auto db = Instance(":memory:");
	auto conn = db.Connect();
	auto catalog = VirtualCatalog::Create<ConstrainedDatabase>(conn.GetFactory(), "vconstrained");
	conn.Register(catalog);
	conn.Execute("ATTACH ':memory:' AS target").Drain();

	struct Refused {
		const char *constraint;
		//! The constraints of main.other and of s2.other
		const char *other;
		const char *s2_other;
		const char *error;
	};
	const Refused refused[] = {
	    // s2.other is not satisfied by main.other
	    {"FOREIGN KEY (value) REFERENCES s2.other (id)", "PRIMARY KEY (id)", "PRIMARY KEY (id)",
	     "Creating foreign keys across different schemas or catalogs is not supported"},
	    // main.other of another catalog, attached or not, is not main.other of v
	    {"FOREIGN KEY (value) REFERENCES elsewhere.main.other (id)", "PRIMARY KEY (id)", "PRIMARY KEY (id)",
	     "Creating foreign keys across different schemas or catalogs is not supported"},
	    {"FOREIGN KEY (value) REFERENCES target.main.other (id)", "PRIMARY KEY (id)", "PRIMARY KEY (id)",
	     "Creating foreign keys across different schemas or catalogs is not supported"},
	    {"FOREIGN KEY (value) REFERENCES other (id)", "", "PRIMARY KEY (id)",
	     "there is no primary key or unique constraint for referenced table \"other\""},
	    {"FOREIGN KEY (value) REFERENCES other", "UNIQUE (id)", "PRIMARY KEY (id)",
	     "there is no primary key for referenced table \"other\""},
	    {"FOREIGN KEY (value) REFERENCES other (missing)", "PRIMARY KEY (id)", "",
	     "referenced table \"other\" does not have a column named \"missing\""}};
	auto dir = duckdb::TestCreatePath("vcatalog_fk_refused_export");
	for (auto &fk : refused) {
		INFO(fk.constraint << " to other " << fk.other);
		conn.Execute(std::string("ATTACH 'x' AS v (TYPE vconstrained, constraint '") + fk.constraint + "', other '" +
		             fk.other + "', s2_other '" + fk.s2_other + "')")
		    .Drain();
		const std::string statements[] = {"EXPORT DATABASE v TO '" + dir + "'", "COPY FROM DATABASE v TO target"};
		for (auto &statement : statements) {
			INFO(statement);
			REQUIRE_THROWS_AS(conn.Execute(statement).Drain(), BinderException);
			REQUIRE_THROWS_WITH(conn.Execute(statement).Drain(), Catch::Matchers::Contains(fk.error));
		}
		// Nothing was copied, and the database is still usable.
		REQUIRE(QueryBigint(conn, "SELECT count(*) FROM duckdb_tables() WHERE database_name = 'target'") == 0);
		REQUIRE(QueryBigint(conn, "SELECT sum(value)::BIGINT FROM v.main.t") == 3);
		conn.Execute("DETACH v").Drain();
	}
}

TEST_CASE("Stable C++API: virtual catalog foreign keys round-trip through EXPORT and COPY",
          "[cpp_api][cpp_api_vcatalog]") {
	auto db = Instance(":memory:");
	auto conn = db.Connect();
	auto catalog = VirtualCatalog::Create<ConstrainedDatabase>(conn.GetFactory(), "vconstrained");
	conn.Register(catalog);

	struct RoundTrip {
		const char *constraint;
		const char *other;
	};
	const RoundTrip round_trips[] = {
	    {"FOREIGN KEY (value) REFERENCES other (id)", "PRIMARY KEY (id)"},
	    {"FOREIGN KEY (value) REFERENCES other", "PRIMARY KEY (id)"},
	    {"FOREIGN KEY (value) REFERENCES main.other (id)", "UNIQUE (id)"},
	    // As in CREATE TABLE, a reference naming the catalog of the table is written without it
	    {"FOREIGN KEY (value) REFERENCES v.main.other (id)", "PRIMARY KEY (id)"}};
	for (auto &round_trip : round_trips) {
		INFO(round_trip.constraint << " to other " << round_trip.other);
		conn.Execute(std::string("ATTACH 'x' AS v (TYPE vconstrained, constraint '") + round_trip.constraint +
		             "', other '" + round_trip.other + "', s2_other 'PRIMARY KEY (id)')")
		    .Drain();

		auto dir = duckdb::TestCreatePath("vcatalog_fk_export");
		conn.Execute("EXPORT DATABASE v TO '" + dir + "'").Drain();
		auto imported = Instance(":memory:");
		auto import_conn = imported.Connect();
		import_conn.Execute("IMPORT DATABASE '" + dir + "'").Drain();

		conn.Execute("ATTACH ':memory:' AS target").Drain();
		conn.Execute("COPY FROM DATABASE v TO target").Drain();

		struct Copy {
			Connection &conn;
			std::string database;
		};
		Copy copies[] = {{import_conn, "memory"}, {conn, "target"}};
		for (auto &copy : copies) {
			INFO(copy.database);
			auto prefix = copy.database + ".";
			REQUIRE(QueryBigint(copy.conn, "SELECT sum(value)::BIGINT FROM " + prefix + "main.t") == 3);
			REQUIRE(QueryBigint(copy.conn, "SELECT sum(id)::BIGINT FROM " + prefix + "main.other") == 3);
			REQUIRE(QueryBigint(copy.conn, "SELECT count(*) FROM duckdb_constraints() WHERE database_name = '" +
			                                   copy.database +
			                                   "' AND table_name = 't' AND constraint_type = 'FOREIGN KEY' AND "
			                                   "referenced_table = 'other'") == 1);
			// The copied foreign key is enforced.
			REQUIRE_THROWS_WITH(copy.conn.Execute("INSERT INTO " + prefix + "main.t VALUES (5)").Drain(),
			                    Catch::Matchers::Contains("foreign key constraint"));
			copy.conn.Execute("INSERT INTO " + prefix + "main.t VALUES (2)").Drain();
		}
		conn.Execute("DETACH target").Drain();
		conn.Execute("DETACH v").Drain();
	}
}

TEST_CASE("Stable C++API: virtual catalog tables with constraints round-trip through EXPORT and COPY",
          "[cpp_api][cpp_api_vcatalog]") {
	auto db = Instance(":memory:");
	auto conn = db.Connect();
	auto catalog = VirtualCatalog::Create<ConstrainedDatabase>(conn.GetFactory(), "vconstrained");
	conn.Register(catalog);

	struct RoundTrip {
		const char *constraint;
		//! A row the copied constraint refuses, and the error refusing it
		const char *refused_row;
		const char *error;
	};
	const RoundTrip round_trips[] = {{"PRIMARY KEY (value)", "1", "violates primary key constraint"},
	                                 {"UNIQUE (value)", "2", "violates unique constraint"},
	                                 {"CHECK (value > 0)", "0", "CHECK constraint failed"}};
	for (auto &round_trip : round_trips) {
		INFO(round_trip.constraint);
		conn.Execute(std::string("ATTACH 'x' AS v (TYPE vconstrained, constraint '") + round_trip.constraint + "')")
		    .Drain();
		// Its main schema is internal, as DuckDB's own: EXPORT leaves it to the database imported into.
		REQUIRE(QueryBigint(conn, "SELECT count(*) FROM duckdb_schemas() WHERE database_name = 'v' AND "
		                          "schema_name = 'main' AND internal") == 1);
		REQUIRE(QueryBigint(conn, "SELECT count(*) FROM duckdb_schemas() WHERE database_name = 'v' AND "
		                          "schema_name = 's2' AND NOT internal") == 1);

		auto dir = duckdb::TestCreatePath("vcatalog_constraint_export");
		conn.Execute("EXPORT DATABASE v TO '" + dir + "'").Drain();
		auto imported = Instance(":memory:");
		auto import_conn = imported.Connect();
		import_conn.Execute("IMPORT DATABASE '" + dir + "'").Drain();

		conn.Execute("ATTACH ':memory:' AS target").Drain();
		conn.Execute("COPY FROM DATABASE v TO target").Drain();

		struct Copy {
			Connection &conn;
			std::string database;
		};
		Copy copies[] = {{import_conn, "memory"}, {conn, "target"}};
		for (auto &copy : copies) {
			INFO(copy.database);
			auto prefix = copy.database + ".";
			REQUIRE(QueryBigint(copy.conn, "SELECT sum(value)::BIGINT FROM " + prefix + "main.t") == 3);
			REQUIRE(QueryBigint(copy.conn, "SELECT sum(id)::BIGINT FROM " + prefix + "s2.other") == 3);
			REQUIRE(QueryBigint(copy.conn, "SELECT count(*) FROM duckdb_constraints() WHERE database_name = '" +
			                                   copy.database +
			                                   "' AND table_name = 't' AND constraint_type <> 'NOT NULL'") == 1);
			// The copied constraint is enforced.
			REQUIRE_THROWS_WITH(
			    copy.conn.Execute("INSERT INTO " + prefix + "main.t VALUES (" + round_trip.refused_row + ")").Drain(),
			    Catch::Matchers::Contains(round_trip.error));
		}
		conn.Execute("DETACH target").Drain();
		conn.Execute("DETACH v").Drain();
	}
}

TEST_CASE("Stable C++API: virtual catalog CHECKs bind where they are used, not when the table is found",
          "[cpp_api][cpp_api_vcatalog]") {
	auto db = Instance(":memory:");
	auto conn = db.Connect();
	RegisterMem(conn);
	conn.Execute("CREATE TABLE memory.main.native_tbl (i INTEGER)").Drain();
	conn.Execute("ATTACH ':memory:' AS target").Drain();
	auto dir = duckdb::TestCreatePath("vcatalog_unbound_check_export");

	struct Unbindable {
		const char *constraint;
		const char *error;
	};
	const Unbindable unbindable[] = {
	    {"CHECK (sum(value) > 0)", "aggregate functions are not allowed in check constraints"},
	    {"CHECK (row_number() OVER () > 0)", "window functions are not allowed in check constraints"}};
	for (auto &check : unbindable) {
		INFO(check.constraint);
		conn.Execute(std::string("ATTACH 'x' AS mem (TYPE vmem, check '") + check.constraint + "')").Drain();
		// As a table whose CHECK no longer binds, the table is read, listed and looked past
		REQUIRE(QueryBigint(conn, "SELECT sum(value)::BIGINT FROM mem.main.checked") == 33);
		conn.Execute("SHOW ALL TABLES").Drain();
		REQUIRE(QueryBigint(conn, "SELECT count(*) FROM duckdb_tables() WHERE database_name = 'mem'") == 4);
		REQUIRE_THROWS_WITH(conn.Execute("SELECT * FROM memory.main.native_tbx").Drain(),
		                    Catch::Matchers::Contains("native_tbx does not exist"));
		conn.Execute("CREATE TABLE IF NOT EXISTS mem.main.checked (other INTEGER)").Drain();
		// duckdb_constraints() lists it by its text, as the constraints of tables of other catalogs
		REQUIRE(QueryBigint(conn, "SELECT count(*) FROM duckdb_constraints() WHERE database_name = 'mem' AND "
		                          "table_name = 'checked' AND constraint_type = 'CHECK'") == 1);

		// Where the CHECK is used, it is bound and refused as CREATE TABLE refuses it
		const std::string statements[] = {"INSERT INTO mem.main.checked VALUES (1)",
		                                  "UPDATE mem.main.checked SET value = 1",
		                                  "DELETE FROM mem.main.checked",
		                                  "MERGE INTO mem.main.checked USING (SELECT 1 AS v) s ON value = v "
		                                  "WHEN NOT MATCHED THEN INSERT VALUES (v)",
		                                  "EXPORT DATABASE mem TO '" + dir + "'",
		                                  "COPY FROM DATABASE mem TO target",
		                                  "COPY FROM DATABASE mem TO target (SCHEMA)"};
		for (auto &statement : statements) {
			INFO(statement);
			REQUIRE_THROWS_AS(conn.Execute(statement).Drain(), BinderException);
			REQUIRE_THROWS_WITH(conn.Execute(statement).Drain(), Catch::Matchers::Contains(check.error));
		}
		REQUIRE(QueryBigint(conn, "SELECT count(*) FROM duckdb_tables() WHERE database_name = 'target'") == 0);

		// The table is dropped through the drop callback
		conn.Execute("DROP TABLE mem.main.checked").Drain();
		REQUIRE(QueryBigint(conn, "SELECT count(*) FROM duckdb_tables() WHERE database_name = 'mem'") == 3);
		conn.Execute("DETACH mem").Drain();
	}

	// Each use binds the CHECK anew, in the session as it is then
	conn.Execute("CREATE MACRO positive(x) AS x > 0").Drain();
	conn.Execute("ATTACH 'x' AS mem (TYPE vmem, check 'CHECK (positive(value))')").Drain();
	REQUIRE_THROWS_WITH(conn.Execute("INSERT INTO mem.main.checked VALUES (1)").Drain(),
	                    Catch::Matchers::Contains("INSERT is not supported in vmem databases"));
	conn.Execute("DROP MACRO positive").Drain();
	REQUIRE_THROWS_WITH(conn.Execute("INSERT INTO mem.main.checked VALUES (1)").Drain(),
	                    Catch::Matchers::Contains("positive does not exist"));
	REQUIRE(QueryBigint(conn, "SELECT sum(value)::BIGINT FROM mem.main.checked") == 33);
	conn.Execute("CREATE MACRO positive(x) AS x > 0").Drain();
	REQUIRE_THROWS_WITH(conn.Execute("INSERT INTO mem.main.checked VALUES (1)").Drain(),
	                    Catch::Matchers::Contains("INSERT is not supported in vmem databases"));
}

TEST_CASE("Stable C++API: virtual catalog constraints are refused as CREATE TABLE refuses them",
          "[cpp_api][cpp_api_vcatalog]") {
	auto db = Instance(":memory:");
	auto conn = db.Connect();
	auto catalog = VirtualCatalog::Create<ConstrainedDatabase>(conn.GetFactory(), "vconstrained");
	conn.Register(catalog);

	auto attach = [&](const char *constraint) {
		conn.Execute(std::string("ATTACH 'x' AS bad (TYPE vconstrained, constraint '") + constraint + "')").Drain();
	};
	REQUIRE_THROWS_AS(attach("CHECK (list_transform([1], lambda x: x + missing) = [1])"), NotImplementedException);
	REQUIRE_THROWS_AS(attach("CHECK (list_transform([value], lambda x: x + 1) = [1])"), NotImplementedException);
	const char *invalid[] = {"UNIQUE (value, value)", "PRIMARY KEY (value, VALUE)",
	                         "FOREIGN KEY (value, value) REFERENCES other (a, b)"};
	for (auto constraint : invalid) {
		INFO(constraint);
		REQUIRE_THROWS_AS(attach(constraint), InvalidInputException);
	}
	REQUIRE_THROWS_AS(attach("PRIMARY KEY (value);PRIMARY KEY (value)"), InvalidInputException);
	REQUIRE_THROWS_WITH(attach("PRIMARY KEY (value);UNIQUE (value);PRIMARY KEY (value)"),
	                    Catch::Matchers::Contains("The table \"t\" has more than one primary key"));
	REQUIRE(QueryBigint(conn, "SELECT count(*) FROM duckdb_databases() WHERE database_name = 'bad'") == 0);
	REQUIRE(QueryBigint(conn, "SELECT count(*) FROM duckdb_constraints()") == 0);
	// What CREATE TABLE accepts is still accepted.
	attach("CHECK (value IN (1, 2))");
	REQUIRE(QueryBigint(conn, "SELECT count(*) FROM duckdb_constraints() WHERE constraint_type = 'CHECK'") == 1);
}

namespace {

// --- A parallel scan of 0, 1, ..., count - 1 where every third row is NULL, accepting `value < constant` ---

struct NullableScanData {
	int64_t count = 0;
	//! The accepted upper bound of `value < bound`, or -1
	int64_t bound = -1;

	bool operator==(const NullableScanData &other) const {
		return count == other.count && bound == other.bound;
	}
};
struct NullableScanGlobal {
	std::atomic<int64_t> position {0};
};

//! The rows a thread claims at most per call, if the output chunk holds that many
constexpr int64_t NULLABLE_CLAIM_ROWS = 64;
std::atomic<int64_t> nullable_rows_produced {0};

void NullableScanPushdown(TableFunction::FilterPushdownInput &input) {
	auto &bind = input.GetBindData<NullableScanData>();
	for (idx_t i = 0; i < input.GetFilterCount(); i++) {
		auto filter = input.GetFilter(i);
		if (filter.GetType() != ExpressionType::COMPARE_LESSTHAN) {
			continue;
		}
		auto left = filter.GetChild(0);
		auto right = filter.GetChild(1);
		if (left.GetType() != ExpressionType::BOUND_COLUMN_REF || right.GetType() != ExpressionType::VALUE_CONSTANT ||
		    input.GetColumnIndex(left.GetColumnIndex()) != 0) {
			continue;
		}
		bind.bound = right.GetConstantValue().Get<int64_t>();
		input.Accept(i);
	}
}

void NullableScanInitGlobal(TableFunction::InitGlobalInput &input) {
	input.SetGlobalState<NullableScanGlobal>();
	input.SetMaxThreads(4);
}

void NullableScanExec(TableFunction::ExecInput &input) {
	const auto &bind = input.GetBindData<NullableScanData>();
	auto &global = input.GetGlobalState<NullableScanGlobal>();
	auto chunk = input.GetOutputChunk();
	auto vector = chunk.GetVector(0);
	auto *out = vector.GetDataMutable<int64_t>();
	idx_t produced = 0;
	std::vector<idx_t> null_rows;
	// Capped by the capacity, so a tiny STANDARD_VECTOR_SIZE still splits the scan into many claims
	const auto claim = std::min<int64_t>(NULLABLE_CLAIM_ROWS, static_cast<int64_t>(chunk.GetCapacity()));
	// A claim the accepted filter leaves empty is followed by the next one: no rows ends the scan of this thread
	while (produced == 0) {
		const auto start = global.position.fetch_add(claim);
		if (start >= bind.count) {
			break;
		}
		const auto end = std::min<int64_t>(start + claim, bind.count);
		for (auto row = start; row < end; row++) {
			const bool is_null = row % 3 == 0;
			if (bind.bound >= 0 && (is_null || row >= bind.bound)) {
				continue;
			}
			out[produced] = row;
			if (is_null) {
				null_rows.push_back(produced);
			}
			produced++;
		}
	}
	nullable_rows_produced += static_cast<int64_t>(produced);
	vector.SetSize(produced);
	for (auto row : null_rows) {
		vector.SetNull(row);
	}
}

class NullableTable final : public VirtualTableEntry {
public:
	NullableTable(VirtualSchemaEntry &schema, const VirtualTableInfo &info) : VirtualTableEntry(schema, info) {
	}

	void BindScan(ScanBindInput &input) override {
		input.SetBindData<NullableScanData>(NullableScanData {5000, -1});
	}
};

class NullableSchema final : public VirtualSchemaEntry {
public:
	NullableSchema(VirtualDatabase &database, Factory &factory, VirtualScanFunction &scan)
	    : VirtualSchemaEntry(database, "main") {
		VirtualTableInfo info("numbers");
		info.AddColumn("value", factory.ParseType("BIGINT")).SetScanFunction(scan);
		numbers = std::make_unique<NullableTable>(*this, info);
	}

	VirtualCatalogEntry *FindTable(TableFindInput &input) override {
		return input.GetName() == "numbers" ? numbers.get() : nullptr;
	}
	void ListTables(TableListInput &input) override {
		input.Add(*numbers);
	}

	std::unique_ptr<VirtualTableEntry> numbers;
};

class NullableDatabase final : public VirtualDatabase {
public:
	explicit NullableDatabase(VirtualCatalog::AttachInput &input)
	    : VirtualDatabase(input), scan(*this, MakeScan(input.GetContext().GetFactory())),
	      main(*this, input.GetContext().GetFactory(), scan) {
	}

	static TableFunction MakeScan(Factory &factory) {
		auto function = TableFunction::Create(factory);
		function.SetInitGlobalCallback(NullableScanInitGlobal)
		    .SetExecCallback(NullableScanExec)
		    .SetFilterPushdownCallback(NullableScanPushdown);
		return function;
	}

	std::unique_ptr<VirtualCatalogTransaction> BeginTransaction(BeginTransactionInput &) override {
		return std::make_unique<BareTransaction>();
	}
	VirtualSchemaEntry *FindSchema(SchemaFindInput &input) override {
		return input.GetName() == "main" ? &main : nullptr;
	}
	void ListSchemas(SchemaListInput &input) override {
		input.Add(main);
	}

	VirtualScanFunction scan;
	NullableSchema main;
};

} // namespace

TEST_CASE("Stable C++API: virtual catalog scans in parallel, with NULLs and an accepted filter",
          "[cpp_api][cpp_api_vcatalog]") {
	auto db = Instance(":memory:");
	auto conn = db.Connect();
	auto catalog = VirtualCatalog::Create<NullableDatabase>(conn.GetFactory(), "vnullable");
	conn.Register(catalog);
	conn.Execute("SET threads = 4").Drain();
	conn.Execute("ATTACH 'x' AS n (TYPE vnullable)").Drain();

	// 1667 of the 5000 rows are NULL
	REQUIRE(QueryBigint(conn, "SELECT count(*) FROM n.main.numbers") == 5000);
	REQUIRE(QueryBigint(conn, "SELECT count(value) FROM n.main.numbers") == 3333);
	REQUIRE(QueryBigint(conn, "SELECT count(*) FROM n.main.numbers WHERE value IS NULL") == 1667);
	REQUIRE(QueryBigint(conn, "SELECT sum(value)::BIGINT FROM n.main.numbers") == 8331667);

	// The scan applies the filter it accepted, and produces only the rows that pass it
	nullable_rows_produced = 0;
	REQUIRE(QueryBigint(conn, "SELECT count(*) FROM n.main.numbers WHERE value < 100") == 66);
	REQUIRE(nullable_rows_produced == 66);
	REQUIRE(QueryBigint(conn, "SELECT sum(value)::BIGINT FROM n.main.numbers WHERE value < 100") == 3267);
	// A filter it did not accept is applied by DuckDB
	nullable_rows_produced = 0;
	REQUIRE(QueryBigint(conn, "SELECT count(*) FROM n.main.numbers WHERE value > 4900") == 66);
	REQUIRE(nullable_rows_produced == 5000);
}
