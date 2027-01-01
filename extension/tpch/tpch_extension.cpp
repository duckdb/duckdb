// The TPC-H extension, written against the stable C++ API (duckdb_cpp.hpp) only.
//
// dbgen runs SQL in the transaction of the statement calling it, through a connection that inherits it: it creates
// the tables, and inserts the generated rows by work item, in a deterministic order.

#ifndef DUCKDB_EXTENSION_NAME
#define DUCKDB_EXTENSION_NAME tpch
#endif

#include "duckdb_cpp_extension.hpp"

#include "dbgen/dbgen.hpp"

#include <algorithm>
#include <atomic>
#include <limits>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <vector>

using namespace duckdb::cxx;

namespace {

constexpr int TPCH_QUERY_COUNT = 22;

//===--------------------------------------------------------------------===//
// Helpers
//===--------------------------------------------------------------------===//

std::string SQLString(std::string_view text) {
	std::string result = "'";
	for (auto c : text) {
		if (c == '\'') {
			result += '\'';
		}
		result += c;
	}
	return result + "'";
}

std::string Lower(std::string text) {
	std::transform(text.begin(), text.end(), text.begin(),
	               [](unsigned char c) { return static_cast<char>(std::tolower(c)); });
	return text;
}

//! The first value of the first row of a query, as text
std::string QueryText(Connection &conn, const std::string &sql) {
	auto result = conn.Execute(sql);
	std::string value;
	bool found = false;
	while (auto chunk = result.FetchChunk()) {
		if (!found && chunk.GetRowCount() > 0) {
			value = chunk.GetVector(0).GetValue(0).ToText();
			found = true;
		}
	}
	if (!found) {
		throw InvalidInputException("query returned no rows: " + sql);
	}
	return value;
}

//! Splits a schema path into its components as the engine does: dots separate components, a double-quoted component
//! may contain dots and doubled quotes. Returns false when the text does not parse.
bool TryParseSchemaPath(const std::string &input, std::vector<std::string> &result) {
	result.clear();
	idx_t idx = 0;
	while (idx < input.size()) {
		std::string entry;
		if (input[idx] == '"') {
			bool terminated = false;
			for (idx++; idx < input.size(); idx++) {
				if (input[idx] != '"') {
					entry += input[idx];
				} else if (idx + 1 < input.size() && input[idx + 1] == '"') {
					entry += '"';
					idx++;
				} else {
					idx++;
					terminated = true;
					break;
				}
			}
			if (!terminated || entry.empty() || (idx < input.size() && input[idx] != '.')) {
				return false;
			}
		} else {
			for (; idx < input.size() && input[idx] != '.'; idx++) {
				if (input[idx] == '"') {
					return false;
				}
				entry += input[idx];
			}
		}
		result.push_back(std::move(entry));
		if (idx < input.size()) {
			idx++;
		}
	}
	if (input.empty() || input.back() == '.') {
		result.emplace_back();
	}
	return true;
}

std::string RenderPath(const std::string &catalog, const std::vector<std::string> &schema_path) {
	auto result = RenderQuotedIdentifier(catalog);
	for (auto &part : schema_path) {
		result += "." + RenderQuotedIdentifier(part);
	}
	return result;
}

//! The oid of the schema at the (possibly nested) path of the catalog, or empty if there is none
std::string SchemaOid(Connection &conn, const std::string &catalog, const std::vector<std::string> &schema_path) {
	std::string path_list;
	for (auto &part : schema_path) {
		path_list += (path_list.empty() ? "" : ", ") + SQLString(Lower(part));
	}
	auto sql = "WITH RECURSIVE paths(oid, path) AS (SELECT oid, [lower(schema_name)] FROM duckdb_schemas() WHERE "
	           "lower(database_name) = " +
	           SQLString(Lower(catalog)) +
	           " AND parent_schema_oid IS NULL UNION ALL SELECT s.oid, list_append(p.path, lower(s.schema_name)) "
	           "FROM duckdb_schemas() s JOIN paths p ON s.parent_schema_oid = p.oid) "
	           "SELECT coalesce(any_value(oid)::VARCHAR, '') FROM paths WHERE path = [" +
	           path_list + "]";
	return QueryText(conn, sql);
}

bool SchemaExists(Connection &conn, const std::string &catalog, const std::vector<std::string> &schema_path) {
	return !SchemaOid(conn, catalog, schema_path).empty();
}

//! Resolves a schema argument the way the engine's functions do: an unquoted dotted name prefers a nested schema
//! path and falls back to a schema named literally like the argument. Returns the schema path.
std::vector<std::string> ResolveSchema(Connection &conn, const std::string &catalog, const std::string &schema_arg) {
	std::vector<std::vector<std::string>> candidates;
	std::string parse_error;
	std::vector<std::string> nested_path;
	if (!TryParseSchemaPath(schema_arg, nested_path)) {
		candidates.push_back({schema_arg});
	} else if (std::any_of(nested_path.begin(), nested_path.end(), [](const std::string &p) { return p.empty(); })) {
		parse_error = "Failed to parse schema path \"" + schema_arg +
		              "\" - schema paths cannot contain empty components. Schema names that contain a '.' or a '\"' "
		              "must be double-quoted (e.g. '\"my.schema\"')";
		candidates.push_back({schema_arg});
	} else {
		bool is_literal = nested_path.size() == 1 && nested_path[0] == schema_arg;
		candidates.push_back(nested_path);
		if (!is_literal) {
			candidates.push_back({schema_arg});
		}
	}
	if (candidates.size() > 1 || !parse_error.empty()) {
		for (auto &candidate : candidates) {
			if (SchemaExists(conn, catalog, candidate)) {
				return candidate;
			}
		}
		if (!parse_error.empty()) {
			throw InvalidInputException(parse_error);
		}
	}
	return candidates[0];
}

//! The catalog and schema path of the current schema: the default database, as the engine resolved it, and the schema
//! path of the first search path entry. The search path quotes the components of its entries, unlike
//! current_schema(), so a schema named "a.b" is told from the schema b nested in a. The engine stores an entry either
//! as a schema path of the default database or qualified by it.
void GetCurrentSchemaPath(Connection &conn, std::string &catalog, std::vector<std::string> &schema_path) {
	catalog = QueryText(conn, "SELECT current_database()");
	auto search_path = QueryText(conn, "SELECT current_setting('search_path')");
	std::string first_entry;
	bool quoted = false;
	for (auto c : search_path) {
		if (c == '"') {
			quoted = !quoted;
		} else if (c == ',' && !quoted) {
			break;
		}
		first_entry += c;
	}
	std::vector<std::string> components;
	if (first_entry.empty() || !TryParseSchemaPath(first_entry, components) ||
	    std::any_of(components.begin(), components.end(), [](const std::string &c) { return c.empty(); })) {
		schema_path = {QueryText(conn, "SELECT current_schema()")};
		return;
	}
	if (components.size() >= 2 && Lower(components[0]) == Lower(catalog)) {
		components.erase(components.begin());
	}
	schema_path = std::move(components);
}

void SetNoResult(TableFunction::ExecInput &input) {
	auto chunk = input.GetOutputChunk();
	for (idx_t col = 0; col < chunk.GetVectorCount(); col++) {
		chunk.GetVector(col).SetSize(0);
	}
}

//===--------------------------------------------------------------------===//
// dbgen
//===--------------------------------------------------------------------===//

struct DBGenBindData {
	double sf = 0;
	std::optional<std::string> catalog;
	std::optional<std::string> schema;
	std::string suffix;
	uint32_t children = 1;
	int step = -1;
};

//! A running dbgen call: the generator the scans of __tpch_dbgen_table read from
struct DBGenRun {
	std::unique_ptr<tpch::DBGenGenerator> generator;
	//! Rows of the driving tables generated so far, and in total
	std::atomic<idx_t> generated_rows {0};
	idx_t total_rows = 0;
};

//! The running dbgen calls by id, so that the SQL a call runs can refer to its generator
struct DBGenRunRegistry {
	std::mutex lock;
	std::map<int64_t, std::shared_ptr<DBGenRun>> runs;
	int64_t next_id = 0;

	static DBGenRunRegistry &Get() {
		static DBGenRunRegistry registry;
		return registry;
	}

	int64_t Register(std::shared_ptr<DBGenRun> run) {
		std::lock_guard<std::mutex> guard(lock);
		auto id = next_id++;
		runs.emplace(id, std::move(run));
		return id;
	}

	void Unregister(int64_t id) {
		std::lock_guard<std::mutex> guard(lock);
		runs.erase(id);
	}

	std::shared_ptr<DBGenRun> Lookup(int64_t id) {
		std::lock_guard<std::mutex> guard(lock);
		auto entry = runs.find(id);
		return entry == runs.end() ? nullptr : entry->second;
	}
};

struct DBGenGlobalState {
	std::shared_ptr<DBGenRun> run;
	int64_t run_id = -1;
	//! Per TPC-H table, the qualified name
	std::vector<std::string> table_names;
	//! The tables to load, the biggest first, and how many are claimed and loaded
	std::vector<idx_t> load_order;
	std::atomic<idx_t> next_table {0};
	std::atomic<idx_t> loaded_tables {0};
	std::mutex lock;
	bool finished = false;

	void Finish() {
		std::lock_guard<std::mutex> guard(lock);
		if (run_id >= 0) {
			DBGenRunRegistry::Get().Unregister(run_id);
			run_id = -1;
		}
		finished = true;
	}

	bool IsFinished() {
		std::lock_guard<std::mutex> guard(lock);
		return finished;
	}

	~DBGenGlobalState() {
		if (run_id >= 0) {
			DBGenRunRegistry::Get().Unregister(run_id);
		}
	}
};

//! The global state of a dbgen call, which is not movable
struct DBGenGlobalStateHolder {
	std::unique_ptr<DBGenGlobalState> state;
};

//! The value of a named argument, which must not be NULL. Omitted arguments carry their default value.
Value GetNamedArgument(FunctionBindInput &input, const char *name) {
	auto value = input.GetConstantArgument(*input.FindArg(name));
	if (value.IsNull()) {
		throw InvalidInputException("Cannot use NULL as function argument");
	}
	return value;
}

//! The step argument when the call passes none
constexpr uint32_t DBGEN_NO_STEP = std::numeric_limits<uint32_t>::max();

void DbgenBind(TableFunction::BindInput &input) {
	DBGenBindData data;
	data.sf = GetNamedArgument(input, "sf").Get<double>();
	auto catalog = std::string(GetNamedArgument(input, "catalog").Get<varchar_t>().view());
	if (!catalog.empty()) {
		data.catalog = catalog;
	}
	auto schema = std::string(GetNamedArgument(input, "schema").Get<varchar_t>().view());
	if (!schema.empty()) {
		data.schema = schema;
	}
	data.suffix = std::string(GetNamedArgument(input, "suffix").Get<varchar_t>().view());
	GetNamedArgument(input, "overwrite");
	data.children = GetNamedArgument(input, "children").Get<uint32_t>();
	auto step = GetNamedArgument(input, "step").Get<uint32_t>();
	if (step != DBGEN_NO_STEP) {
		data.step = static_cast<int>(step);
	}
	if (data.children != 1 && data.step == -1) {
		throw InvalidInputException("Step must be defined when children are defined");
	}
	input.AddResultColumn("Success", input.GetContext().GetFactory().ParseType("BOOLEAN"));
	// the call returns no rows: its threads, one per table being loaded, need not keep an order
	input.SetOrderPreservation(OrderPreservation::NO_ORDER);
	input.SetBindData<DBGenBindData>(std::move(data));
}

//! Creates the table unless it exists, and checks that an existing one has the TPC-H columns
void CreateTPCHTable(Connection &conn, const tpch::TPCHTableSchema &schema, const std::string &display_name,
                     const std::string &qualified_name) {
	std::string sql = "CREATE TABLE IF NOT EXISTS " + qualified_name + " (";
	for (idx_t i = 0; i < schema.column_count; i++) {
		sql += (i > 0 ? ", " : "") + RenderQuotedIdentifier(schema.columns[i]) + " " + schema.types[i] + " NOT NULL";
	}
	conn.Execute(sql + ")").Drain();

	auto statements = conn.ParseSQL("SELECT * FROM " + qualified_name);
	auto columns = conn.Bind(statements.Next()).output;
	auto prefix = "TPC-H table \"" + display_name + "\" has an incompatible schema: ";
	if (columns.GetFieldCount() != schema.column_count) {
		throw InvalidInputException(prefix + "expected " + std::to_string(schema.column_count) + " columns but found " +
		                            std::to_string(columns.GetFieldCount()));
	}
	for (idx_t i = 0; i < schema.column_count; i++) {
		auto name = std::string(columns.GetFieldName(i));
		if (Lower(name) != schema.columns[i]) {
			throw InvalidInputException(prefix + "expected column \"" + schema.columns[i] + "\" at position " +
			                            std::to_string(i) + " but found " + name);
		}
		auto type = columns.GetFieldType(i).ToText();
		if (type != schema.types[i]) {
			throw InvalidInputException(prefix + "column \"" + name + "\" has type " + type + " but expected " +
			                            schema.types[i]);
		}
	}
}

//! Orders the tables to load so that a table comes after the tables it references, in TPC-H order otherwise. A cycle
//! of references is broken in TPC-H order.
std::vector<idx_t> ReferencedTablesFirst(const std::vector<std::pair<idx_t, idx_t>> &table_rows,
                                         const std::vector<std::vector<idx_t>> &references) {
	std::vector<idx_t> pending;
	for (auto &entry : table_rows) {
		pending.push_back(entry.second);
	}
	std::vector<idx_t> result;
	while (!pending.empty()) {
		auto ready = std::find_if(pending.begin(), pending.end(), [&](idx_t table) {
			return std::none_of(references[table].begin(), references[table].end(), [&](idx_t referenced) {
				return std::find(pending.begin(), pending.end(), referenced) != pending.end();
			});
		});
		if (ready == pending.end()) {
			ready = pending.begin();
		}
		result.push_back(*ready);
		pending.erase(ready);
	}
	return result;
}

void DbgenInitGlobal(TableFunction::InitGlobalInput &input) {
	auto &data = input.GetBindData<DBGenBindData>();
	auto &context = input.GetContext();
	auto state = std::unique_ptr<DBGenGlobalState>(new DBGenGlobalState());
	// sets up the tables; the exec threads load them through connections of their own
	auto conn = context.ConnectInTransaction();

	// By default, the tables go to the current schema
	std::string default_catalog;
	std::vector<std::string> default_schema_path;
	GetCurrentSchemaPath(conn, default_catalog, default_schema_path);
	auto catalog = data.catalog ? *data.catalog : default_catalog;
	auto schema_path = data.schema ? ResolveSchema(conn, catalog, *data.schema) : default_schema_path;
	auto target = RenderPath(catalog, schema_path) + ".";
	// several connections may write to DuckDB tables of one transaction at once; other catalogs load one at a time
	auto catalog_type = QueryText(conn, "SELECT coalesce(any_value(type), '') FROM duckdb_databases() WHERE "
	                                    "lower(database_name) = " +
	                                        SQLString(Lower(catalog)));
	auto load_concurrently = catalog_type == "duckdb";
	for (idx_t i = 0; i < tpch::TPCH_TABLE_COUNT; i++) {
		auto &table = tpch::GetTPCHTableSchema(i);
		auto table_name = std::string(table.name) + data.suffix;
		state->table_names.push_back(target + RenderQuotedIdentifier(table_name));
		CreateTPCHTable(conn, table, table_name, state->table_names.back());
	}

	auto run = std::make_shared<DBGenRun>();
	run->generator = std::unique_ptr<tpch::DBGenGenerator>(
	    new tpch::DBGenGenerator(data.sf, static_cast<int>(data.children), data.step));
	for (idx_t table = 0; table < tpch::TPCH_TABLE_COUNT; table++) {
		for (auto &item : run->generator->WorkItems(table)) {
			run->total_rows += item.count;
		}
	}
	// tables with foreign keys load one at a time, referenced tables first
	std::vector<std::string> lower_names;
	std::string table_list;
	for (idx_t i = 0; i < tpch::TPCH_TABLE_COUNT; i++) {
		lower_names.push_back(Lower(std::string(tpch::GetTPCHTableSchema(i).name) + data.suffix));
		table_list += (table_list.empty() ? "" : ", ") + SQLString(lower_names.back());
	}
	// per table, the tables it references
	std::vector<std::vector<idx_t>> references(tpch::TPCH_TABLE_COUNT);
	bool has_foreign_keys = false;
	auto schema_oid = SchemaOid(conn, catalog, schema_path);
	if (!schema_oid.empty()) {
		auto result = conn.Execute("SELECT lower(table_name), lower(referenced_table) FROM duckdb_constraints() WHERE "
		                           "constraint_type = 'FOREIGN KEY' AND schema_oid = " +
		                           schema_oid + " AND lower(table_name) IN (" + table_list + ")");
		while (auto chunk = result.FetchChunk()) {
			for (idx_t row = 0; row < chunk.GetRowCount(); row++) {
				has_foreign_keys = true;
				auto referenced = chunk.GetVector(1).GetValue(row);
				if (referenced.IsNull()) {
					continue;
				}
				auto from =
				    std::find(lower_names.begin(), lower_names.end(), chunk.GetVector(0).GetValue(row).ToText());
				auto to = std::find(lower_names.begin(), lower_names.end(), referenced.ToText());
				if (from != lower_names.end() && to != lower_names.end() && from != to) {
					references[from - lower_names.begin()].push_back(to - lower_names.begin());
				}
			}
		}
	}
	if (has_foreign_keys) {
		load_concurrently = false;
	}
	// otherwise, the biggest tables first, so that the small ones fill in at the end
	std::vector<std::pair<idx_t, idx_t>> table_rows;
	for (idx_t table = 0; table < tpch::TPCH_TABLE_COUNT; table++) {
		idx_t rows = 0;
		for (auto &item : run->generator->WorkItems(table)) {
			rows += item.count;
		}
		if (rows > 0) {
			table_rows.emplace_back(std::string(tpch::GetTPCHTableSchema(table).name) == "lineitem" ? 4 * rows : rows,
			                        table);
		}
	}
	if (!has_foreign_keys) {
		std::stable_sort(
		    table_rows.begin(), table_rows.end(),
		    [](const std::pair<idx_t, idx_t> &a, const std::pair<idx_t, idx_t> &b) { return a.first > b.first; });
		for (auto &entry : table_rows) {
			state->load_order.push_back(entry.second);
		}
	} else {
		state->load_order = ReferencedTablesFirst(table_rows, references);
	}
	state->run = run;
	state->run_id = DBGenRunRegistry::Get().Register(std::move(run));
	if (state->load_order.empty()) {
		state->Finish();
	}
	input.SetMaxThreads(load_concurrently ? std::max<idx_t>(state->load_order.size(), 1) : 1);
	input.SetGlobalState<DBGenGlobalStateHolder>(DBGenGlobalStateHolder {std::move(state)});
}

//! Loads the tables, one INSERT per table, each on a connection of its own in the transaction of the call. The
//! threads of the call load different tables at once, and each INSERT generates its table's rows in parallel.
void DbgenExec(TableFunction::ExecInput &input) {
	auto &state = *input.GetGlobalState<DBGenGlobalStateHolder>().state;
	SetNoResult(input);
	while (true) {
		auto index = state.next_table++;
		if (index >= state.load_order.size()) {
			return;
		}
		auto table = state.load_order[index];
		{
			// closed before the call returns, so before the transaction ends
			auto conn = input.GetContext().ConnectInTransaction();
			conn.Execute("INSERT INTO " + state.table_names[table] + " SELECT * FROM __tpch_dbgen_table(" +
			             std::to_string(state.run_id) + ", " + std::to_string(table) + ")")
			    .Drain();
		}
		if (++state.loaded_tables == state.load_order.size()) {
			state.Finish();
		}
	}
}

void DbgenProgress(TableFunction::ProgressInput &input) {
	auto holder = input.TryGetGlobalState<DBGenGlobalStateHolder>();
	auto state = holder ? holder->state.get() : nullptr;
	if (!state) {
		input.SetProgress(0);
		return;
	}
	// the engine reports 100 once the call has returned its result
	if (state->IsFinished()) {
		input.SetProgress(0.999);
		return;
	}
	auto total = state->run ? state->run->total_rows : 0;
	if (total == 0) {
		input.SetProgress(0);
		return;
	}
	auto generated = std::min<idx_t>(state->run->generated_rows, total);
	input.SetProgress(std::min(static_cast<double>(generated) / static_cast<double>(total), 0.999));
}

//===--------------------------------------------------------------------===//
// __tpch_dbgen_table: the rows of one table of a running dbgen call
//===--------------------------------------------------------------------===//

struct DBGenTableBindData {
	std::shared_ptr<DBGenRun> run;
	idx_t table;
};

struct DBGenTableGlobalState {
	explicit DBGenTableGlobalState(idx_t total_rows) : total_rows(total_rows) {
	}
	std::atomic<idx_t> next_work_item {0};
	//! Rows of the driving table generated so far, and in total
	std::atomic<idx_t> generated_rows {0};
	idx_t total_rows;
};

struct DBGenTableLocalState {
	std::unique_ptr<tpch::DBGenScanner> scanner;
	//! The position of the work item: the rows of a table follow the order of its work items
	idx_t batch_index = 0;
};

void DBGenTableBind(TableFunction::BindInput &input) {
	auto run = DBGenRunRegistry::Get().Lookup(input.GetConstantArgument(0).Get<int64_t>());
	auto table = input.GetConstantArgument(1).Get<int64_t>();
	if (!run || table < 0 || table >= static_cast<int64_t>(tpch::TPCH_TABLE_COUNT)) {
		throw InvalidInputException("__tpch_dbgen_table is internal to dbgen");
	}
	auto &factory = input.GetContext().GetFactory();
	auto &schema = tpch::GetTPCHTableSchema(static_cast<idx_t>(table));
	for (idx_t col = 0; col < schema.column_count; col++) {
		input.AddResultColumn(schema.columns[col], factory.ParseType(schema.types[col]));
	}
	input.SetBindData<DBGenTableBindData>(DBGenTableBindData {std::move(run), static_cast<idx_t>(table)});
}

void DBGenTableInitGlobal(TableFunction::InitGlobalInput &input) {
	auto &data = input.GetBindData<DBGenTableBindData>();
	auto &work_items = data.run->generator->WorkItems(data.table);
	idx_t total_rows = 0;
	for (auto &item : work_items) {
		total_rows += item.count;
	}
	input.SetGlobalState<DBGenTableGlobalState>(total_rows);
	input.SetMaxThreads(std::max<idx_t>(work_items.size(), 1));
}

void DBGenTableInitLocal(TableFunction::InitLocalInput &input) {
	input.SetLocalState<DBGenTableLocalState>();
}

void DBGenTableExec(TableFunction::ExecInput &input) {
	auto &data = input.GetBindData<DBGenTableBindData>();
	auto &global = input.GetGlobalState<DBGenTableGlobalState>();
	auto &local = input.GetLocalState<DBGenTableLocalState>();
	auto &work_items = data.run->generator->WorkItems(data.table);
	auto chunk = input.GetOutputChunk();
	while (true) {
		if (!local.scanner) {
			auto work_item = global.next_work_item++;
			if (work_item >= work_items.size()) {
				SetNoResult(input);
				return;
			}
			local.scanner = std::unique_ptr<tpch::DBGenScanner>(
			    new tpch::DBGenScanner(*data.run->generator, data.table, work_items[work_item]));
			local.batch_index = work_item;
		}
		auto generated = local.scanner->Fill(chunk);
		data.run->generated_rows += generated;
		global.generated_rows += generated;
		if (chunk.GetRowCount() > 0) {
			return;
		}
		local.scanner.reset();
	}
}

void DBGenTableProgress(TableFunction::ProgressInput &input) {
	auto state = input.TryGetGlobalState<DBGenTableGlobalState>();
	if (!state || state->total_rows == 0) {
		input.SetProgress(0);
		return;
	}
	auto generated = std::min<idx_t>(state->generated_rows, state->total_rows);
	input.SetProgress(static_cast<double>(generated) / static_cast<double>(state->total_rows));
}

void DBGenTablePartitionData(TableFunction::PartitionDataInput &input) {
	input.SetBatchIndex(input.GetLocalState<DBGenTableLocalState>().batch_index);
}

//===--------------------------------------------------------------------===//
// tpch_rf1_inserts, tpch_rf2_deletes: the rows of a refresh set
//===--------------------------------------------------------------------===//

struct TPCHRefreshBindData {
	//! Whether the call returns the order keys RF2 deletes, rather than the rows RF1 inserts
	bool deletes = false;
	//! The table RF1 inserts into, an index into GetTPCHTableSchema
	idx_t table = 0;
	double sf = 0;
	idx_t refresh_set = 1;
	tpch::DBGenDeletePattern pattern = tpch::DBGenDeletePattern::SPEC;
	//! Owns the distributions and text pool the generated strings point into
	std::unique_ptr<tpch::DBGenGenerator> generator;

	bool operator==(const TPCHRefreshBindData &other) const {
		return deletes == other.deletes && table == other.table && sf == other.sf && refresh_set == other.refresh_set &&
		       pattern == other.pattern;
	}
};

struct TPCHRefreshGlobalState {
	std::unique_ptr<tpch::DBGenScanner> scanner;
	//! The delete keys returned so far
	idx_t offset = 0;
};

//! The index into GetTPCHTableSchema of a TPC-H table
idx_t TPCHTableIndex(const std::string &name) {
	for (idx_t table = 0; table < tpch::TPCH_TABLE_COUNT; table++) {
		if (tpch::GetTPCHTableSchema(table).name == name) {
			return table;
		}
	}
	throw InvalidInputException("Unknown TPC-H table " + name);
}

//! Binds the scale factor and the refresh set, and creates the generator
void BindRefreshSet(TableFunction::BindInput &input, const std::string &function_name, TPCHRefreshBindData &data) {
	data.sf = GetNamedArgument(input, "sf").Get<double>();
	if (!(data.sf > 0)) {
		throw InvalidInputException(function_name + ": the scale factor must be greater than 0");
	}
	auto refresh_set = GetNamedArgument(input, "set").Get<int64_t>();
	if (refresh_set < 1 || refresh_set > static_cast<int64_t>(tpch::DBGEN_MAX_REFRESH_SET)) {
		throw InvalidInputException(function_name + ": set must be between 1 and " +
		                            std::to_string(tpch::DBGEN_MAX_REFRESH_SET));
	}
	data.refresh_set = static_cast<idx_t>(refresh_set);
	data.generator = std::make_unique<tpch::DBGenGenerator>(data.sf, 1, -1);
}

void TPCHRF1Bind(TableFunction::BindInput &input) {
	TPCHRefreshBindData data;
	auto table_name = Lower(std::string(GetNamedArgument(input, "table_name").Get<varchar_t>().view()));
	if (table_name != "orders" && table_name != "lineitem") {
		throw InvalidInputException("tpch_rf1_inserts: unknown table_name \"" + table_name +
		                            "\", expected \"orders\" or \"lineitem\"");
	}
	data.table = TPCHTableIndex(table_name);
	BindRefreshSet(input, "tpch_rf1_inserts", data);
	auto &factory = input.GetContext().GetFactory();
	auto &schema = tpch::GetTPCHTableSchema(data.table);
	for (idx_t col = 0; col < schema.column_count; col++) {
		input.AddResultColumn(schema.columns[col], factory.ParseType(schema.types[col]));
	}
	// an order has 1 to 7 lines, 4 on average
	auto orders = data.generator->RefreshOrderCount();
	auto is_orders = table_name == "orders";
	input.SetCardinality(is_orders ? orders : 4 * orders, is_orders);
	input.SetBindData<TPCHRefreshBindData>(std::move(data));
}

void TPCHRF2Bind(TableFunction::BindInput &input) {
	TPCHRefreshBindData data;
	data.deletes = true;
	BindRefreshSet(input, "tpch_rf2_deletes", data);
	auto pattern = Lower(std::string(GetNamedArgument(input, "delete_pattern").Get<varchar_t>().view()));
	if (pattern == "spec") {
		data.pattern = tpch::DBGenDeletePattern::SPEC;
	} else if (pattern == "scattered") {
		data.pattern = tpch::DBGenDeletePattern::SCATTERED;
	} else {
		throw InvalidInputException("tpch_rf2_deletes: unknown delete_pattern \"" + pattern +
		                            "\", expected \"spec\" or \"scattered\"");
	}
	input.AddResultColumn("o_orderkey", input.GetContext().GetFactory().ParseType("BIGINT"));
	input.SetCardinality(data.generator->RefreshOrderCount(), true);
	input.SetBindData<TPCHRefreshBindData>(std::move(data));
}

//! From this scale factor dbgen draws o_custkey and l_partkey from 64-bit streams, which it skips as 32-bit ones
constexpr double TPCH_RF1_64_BIT_SCALE = 30000;

void TPCHRefreshInitGlobal(TableFunction::InitGlobalInput &input) {
	auto &data = input.GetBindData<TPCHRefreshBindData>();
	TPCHRefreshGlobalState state;
	if (!data.deletes) {
		if (data.sf >= TPCH_RF1_64_BIT_SCALE && data.refresh_set > 1) {
			input.GetContext().Log(LogLevel::LOG_WARNING,
			                       "tpch_rf1_inserts: from SF 30000, the o_custkey, l_partkey, l_suppkey and price "
			                       "values of set " +
			                           std::to_string(data.refresh_set) +
			                           " match dbgen -U n -S n rather than an in-order dbgen -U n run");
		}
		state.scanner =
		    std::unique_ptr<tpch::DBGenScanner>(new tpch::DBGenScanner(*data.generator, data.table, data.refresh_set));
	}
	input.SetGlobalState<TPCHRefreshGlobalState>(std::move(state));
	// the rows of a set are generated in sequence, as the random streams of the reference dbgen
	input.SetMaxThreads(1);
}

void TPCHRefreshExec(TableFunction::ExecInput &input) {
	auto &data = input.GetBindData<TPCHRefreshBindData>();
	auto &state = input.GetGlobalState<TPCHRefreshGlobalState>();
	auto chunk = input.GetOutputChunk();
	if (state.scanner) {
		state.scanner->Fill(chunk);
		return;
	}
	auto total = data.generator->RefreshOrderCount();
	auto count = std::min<idx_t>(total - state.offset, chunk.GetCapacity());
	auto keys = chunk.GetVector(0);
	keys.SetSize(count);
	auto key_data = keys.GetDataMutable<int64_t>();
	for (idx_t i = 0; i < count; i++) {
		key_data[i] = data.generator->RefreshDeleteKey(data.refresh_set, data.pattern, state.offset + i);
	}
	state.offset += count;
}

//===--------------------------------------------------------------------===//
// tpch_queries, tpch_answers
//===--------------------------------------------------------------------===//

//! The "sf" argument, taken through **kwargs so that an omitted one can be told from a NULL one
std::optional<Value> GetScaleFactorKwarg(FunctionBindInput &input, const char *function_name) {
	auto counts = input.GetArgumentCounts();
	std::optional<Value> result;
	for (auto index = counts.NamedOffset() + counts.named_fixed; index < counts.Total(); index++) {
		auto name = Lower(input.GetArgName(index));
		if (name != "sf") {
			throw InvalidInputException(std::string(function_name) + ": unknown named parameter \"" + name + "\"");
		}
		result = input.GetConstantArgument(index);
	}
	return result;
}

struct TPCHQueriesBindData {
	//! Without a scale factor the stored queries are returned unchanged
	bool has_sf = false;
	double sf = 1;

	bool operator==(const TPCHQueriesBindData &other) const {
		return has_sf == other.has_sf && (!has_sf || sf == other.sf);
	}
};

struct TPCHScanState {
	idx_t offset = 0;
};

void TPCHQueriesBind(TableFunction::BindInput &input) {
	TPCHQueriesBindData data;
	auto counts = input.GetArgumentCounts();
	if (counts.positional_variadic > 1) {
		throw InvalidInputException("tpch_queries: expected at most one positional argument, the scale factor");
	}
	std::optional<Value> sf;
	if (counts.positional_variadic == 1) {
		sf = input.GetConstantArgument(counts.positional_fixed);
	}
	if (auto named_sf = GetScaleFactorKwarg(input, "tpch_queries")) {
		if (sf) {
			throw InvalidInputException(
			    "tpch_queries: the scale factor can be given as a positional argument or as \"sf\", not both");
		}
		sf = std::move(named_sf);
	}
	if (sf) {
		if (sf->IsNull()) {
			throw InvalidInputException("tpch_queries: cannot use NULL as scale factor");
		}
		data.has_sf = true;
		data.sf = sf->Cast(input.GetContext().GetFactory(), input.GetContext().GetFactory().ParseType("DOUBLE"))
		              .Get<double>();
	}
	auto &factory = input.GetContext().GetFactory();
	input.AddResultColumn("query_nr", factory.ParseType("INTEGER"));
	input.AddResultColumn("query", factory.ParseType("VARCHAR"));
	input.SetBindData<TPCHQueriesBindData>(data);
}

void TPCHScanInit(TableFunction::InitGlobalInput &input) {
	input.SetGlobalState<TPCHScanState>();
}

void TPCHQueriesExec(TableFunction::ExecInput &input) {
	auto &data = input.GetBindData<TPCHQueriesBindData>();
	auto &state = input.GetGlobalState<TPCHScanState>();
	auto chunk = input.GetOutputChunk();
	auto count = std::min<idx_t>(TPCH_QUERY_COUNT - state.offset, chunk.GetCapacity());
	auto query_nr = chunk.GetVector(0);
	auto query = chunk.GetVector(1);
	query_nr.SetSize(count);
	query.SetSize(count);
	for (idx_t i = 0; i < count; i++) {
		auto nr = static_cast<int>(state.offset + i + 1);
		query_nr.GetDataMutable<int32_t>()[i] = nr;
		query.AssignStringUnsafe(i, data.has_sf ? tpch::DBGenWrapper::GetQuery(nr, data.sf)
		                                        : tpch::DBGenWrapper::GetQuery(nr));
	}
	state.offset += count;
}

void TPCHAnswersBind(TableFunction::BindInput &input) {
	auto &factory = input.GetContext().GetFactory();
	input.AddResultColumn("query_nr", factory.ParseType("INTEGER"));
	input.AddResultColumn("scale_factor", factory.ParseType("DOUBLE"));
	input.AddResultColumn("answer", factory.ParseType("VARCHAR"));
}

void TPCHAnswersExec(TableFunction::ExecInput &input) {
	static constexpr double SCALE_FACTORS[] = {0.01, 0.1, 1};
	static constexpr idx_t TOTAL_ANSWERS = TPCH_QUERY_COUNT * 3;
	auto &state = input.GetGlobalState<TPCHScanState>();
	auto chunk = input.GetOutputChunk();
	auto count = std::min<idx_t>(TOTAL_ANSWERS - state.offset, chunk.GetCapacity());
	auto query_nr = chunk.GetVector(0);
	auto scale_factor = chunk.GetVector(1);
	auto answer = chunk.GetVector(2);
	query_nr.SetSize(count);
	scale_factor.SetSize(count);
	answer.SetSize(count);
	for (idx_t i = 0; i < count; i++) {
		auto offset = state.offset + i;
		auto query = static_cast<int>(offset % TPCH_QUERY_COUNT) + 1;
		auto sf = SCALE_FACTORS[offset / TPCH_QUERY_COUNT];
		query_nr.GetDataMutable<int32_t>()[i] = query;
		scale_factor.GetDataMutable<double>()[i] = sf;
		answer.AssignStringUnsafe(i, tpch::DBGenWrapper::GetAnswer(sf, query));
	}
	state.offset += count;
}

//===--------------------------------------------------------------------===//
// PRAGMA tpch
//===--------------------------------------------------------------------===//

std::string PragmaTpchQuery(PragmaFunction::QueryInput &input) {
	auto query_nr = input.GetConstantArgument(0);
	if (query_nr.IsNull()) {
		throw InvalidInputException("Cannot use NULL as argument for the TPC-H query number");
	}
	auto index = query_nr.Get<int64_t>();
	if (index <= 0 || index > TPCH_QUERY_COUNT) {
		throw InvalidInputException("Out of range TPC-H query number " + std::to_string(index));
	}
	auto sf = GetScaleFactorKwarg(input, "tpch");
	if (!sf) {
		return tpch::DBGenWrapper::GetQuery(static_cast<int>(index));
	}
	if (sf->IsNull()) {
		throw InvalidInputException("Cannot use NULL as scale factor for the TPC-H query");
	}
	return tpch::DBGenWrapper::GetQuery(static_cast<int>(index), sf->Get<double>());
}

} // namespace

DUCKDB_CPP_EXTENSION_ENTRYPOINT(Extension &extension, Context &context) {
	auto &factory = context.GetFactory();
	auto type = [&](const char *name) {
		return factory.ParseType(name);
	};

	auto dbgen = TableFunction::Create(factory);
	dbgen.SetName("dbgen")
	    .SetBindCallback(DbgenBind)
	    .SetInitGlobalCallback(DbgenInitGlobal)
	    .SetExecCallback(DbgenExec)
	    .SetProgressCallback(DbgenProgress);
	auto named = [&](FunctionSignature &signature, const char *name, const char *type_name,
	                 const Value &default_value) {
		signature.AddParameter(name, type(type_name), default_value, FunctionParameterKind::NAMED_ONLY);
	};
	auto dbgen_signature = dbgen.GetSignature();
	named(dbgen_signature, "sf", "DOUBLE", Value::Create(factory, 0.0));
	named(dbgen_signature, "overwrite", "BOOLEAN", Value::Create(factory, false));
	named(dbgen_signature, "catalog", "VARCHAR", Value::Create(factory, varchar_t("")));
	named(dbgen_signature, "schema", "VARCHAR", Value::Create(factory, varchar_t("")));
	named(dbgen_signature, "suffix", "VARCHAR", Value::Create(factory, varchar_t("")));
	named(dbgen_signature, "children", "UINTEGER", Value::Create(factory, uint32_t {1}));
	named(dbgen_signature, "step", "UINTEGER", Value::Create(factory, DBGEN_NO_STEP));
	dbgen.GetDocs().SetDescription("Generates the TPC-H tables at the given scale factor");
	extension.Register(dbgen);

	auto dbgen_table = TableFunction::Create(factory);
	dbgen_table.SetName("__tpch_dbgen_table")
	    .SetBindCallback(DBGenTableBind)
	    .SetInitGlobalCallback(DBGenTableInitGlobal)
	    .SetInitLocalCallback(DBGenTableInitLocal)
	    .SetExecCallback(DBGenTableExec)
	    .SetProgressCallback(DBGenTableProgress)
	    .SetPartitionDataCallback(DBGenTablePartitionData);
	dbgen_table.GetSignature().AddParameter("run_id", type("BIGINT")).AddParameter("table_index", type("BIGINT"));
	dbgen_table.GetDocs().SetDescription("Generates the rows of a TPC-H table for dbgen; internal to dbgen");
	extension.Register(dbgen_table);

	auto rf1 = TableFunction::Create(factory);
	rf1.SetName("tpch_rf1_inserts")
	    .SetStability(FunctionStability::CONSISTENT_WITHIN_QUERY)
	    .SetBindCallback(TPCHRF1Bind)
	    .SetInitGlobalCallback(TPCHRefreshInitGlobal)
	    .SetExecCallback(TPCHRefreshExec);
	auto rf1_signature = rf1.GetSignature();
	rf1_signature.AddParameter("table_name", type("VARCHAR"));
	rf1_signature.AddParameter("sf", type("DOUBLE"), FunctionParameterKind::NAMED_ONLY);
	named(rf1_signature, "set", "BIGINT", Value::Create(factory, int64_t {1}));
	rf1.GetDocs().SetDescription(
	    "Returns the rows the TPC-H refresh function RF1 inserts into \"orders\" or \"lineitem\" for a refresh set. "
	    "From SF 30000, the o_custkey, l_partkey, l_suppkey and price values of sets 2 and up match dbgen -U n -S n "
	    "rather than set n of an in-order dbgen -U n run");
	extension.Register(rf1);

	auto rf2 = TableFunction::Create(factory);
	rf2.SetName("tpch_rf2_deletes")
	    .SetStability(FunctionStability::CONSISTENT_WITHIN_QUERY)
	    .SetBindCallback(TPCHRF2Bind)
	    .SetInitGlobalCallback(TPCHRefreshInitGlobal)
	    .SetExecCallback(TPCHRefreshExec);
	auto rf2_signature = rf2.GetSignature();
	rf2_signature.AddParameter("sf", type("DOUBLE"), FunctionParameterKind::NAMED_ONLY);
	named(rf2_signature, "set", "BIGINT", Value::Create(factory, int64_t {1}));
	named(rf2_signature, "delete_pattern", "VARCHAR", Value::Create(factory, varchar_t("spec")));
	rf2.GetDocs().SetDescription(
	    "Returns the order keys the TPC-H refresh function RF2 deletes for a refresh set. Only base orders are "
	    "deleted. With delete_pattern 'spec' they are a contiguous range, as the reference dbgen -U writes them; from "
	    "set 1000 on, the keys exist in neither the base data nor the inserts, so those sets delete nothing. With "
	    "'scattered' they are spread over all base orders: after base orders / orders per set sets (1000 at SF 1 and "
	    "up) every base order but the last base orders % orders per set is deleted, and later sets repeat the keys of "
	    "earlier ones");
	extension.Register(rf2);

	auto queries = TableFunction::Create(factory);
	queries.SetName("tpch_queries")
	    .SetBindCallback(TPCHQueriesBind)
	    .SetInitGlobalCallback(TPCHScanInit)
	    .SetExecCallback(TPCHQueriesExec)
	    .SetStability(FunctionStability::CONSISTENT_WITHIN_QUERY);
	queries.GetSignature().AddArgs("scale_factor", type("DOUBLE")).AddKwargs("options", type("DOUBLE"));
	queries.GetDocs().SetDescription(
	    "Returns the TPC-H queries, with the substitution parameters of the scale factor if one is given");
	extension.Register(queries);

	auto answers = TableFunction::Create(factory);
	answers.SetName("tpch_answers")
	    .SetBindCallback(TPCHAnswersBind)
	    .SetInitGlobalCallback(TPCHScanInit)
	    .SetExecCallback(TPCHAnswersExec)
	    .SetStability(FunctionStability::CONSISTENT_WITHIN_QUERY);
	answers.GetDocs().SetDescription("Returns the answers of the TPC-H queries at scale factors 0.01, 0.1 and 1");
	extension.Register(answers);

	auto pragma = PragmaFunction::Create(factory);
	pragma.SetName("tpch").SetQueryCallback(PragmaTpchQuery);
	pragma.GetSignature()
	    .AddParameter("query_nr", type("BIGINT"), FunctionParameterKind::POSITIONAL_ONLY)
	    .AddKwargs("options", type("DOUBLE"));
	pragma.GetDocs().SetDescription("Runs a TPC-H query");
	extension.Register(pragma);
}
