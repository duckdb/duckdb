#include "duckdb/main/external_resources_manager.hpp"

#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "duckdb/catalog/catalog_search_path.hpp"
#include "duckdb/catalog/entry_lookup_info.hpp"
#include "duckdb/common/enums/on_entry_not_found.hpp"
#include "duckdb/common/error_data.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/pair.hpp"
#include "duckdb/logging/log_type.hpp"
#include "duckdb/logging/logger.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/client_data.hpp"
#include "duckdb/main/connection.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/main/database_manager.hpp"
#include "duckdb/main/external_resource_type_registry.hpp"
#include "duckdb/parser/qualified_name.hpp"

#include <algorithm>

namespace duckdb {

//! Callbacks can call external resource functions themselves - bound the nesting before it exhausts the stack
static constexpr idx_t MAX_EXTERNAL_RESOURCE_CALLBACK_DEPTH = 16;

unique_ptr<Connection> CreateExternalResourceCallbackConnection(DatabaseInstance &db,
                                                                optional_ptr<ClientContext> caller) {
	if (!caller) {
		return make_uniq<Connection>(Connection::CreateInternal(db));
	}
	if (caller->internal_depth + 1 > MAX_EXTERNAL_RESOURCE_CALLBACK_DEPTH) {
		throw InvalidInputException("External resource callbacks are nested too deeply (maximum depth %llu) - does a "
		                            "callback call itself recursively?",
		                            MAX_EXTERNAL_RESOURCE_CALLBACK_DEPTH);
	}
	return make_uniq<Connection>(Connection::CreateInternal(*caller));
}

ResourceDeleter::ResourceDeleter(DatabaseInstance &db, string deleter_function_p, Value deleter_payload_p,
                                 string resource_type_p, string resource_name_p, string deleter_search_path_p)
    : db(db), deleter_function(std::move(deleter_function_p)), deleter_payload(std::move(deleter_payload_p)),
      resource_type(std::move(resource_type_p)), resource_name(std::move(resource_name_p)),
      deleter_search_path(std::move(deleter_search_path_p)) {
}

//! The connection's search path entries, each with its catalog name, so the rendered path keeps meaning the
//! same databases on any connection.
static vector<CatalogSearchEntry> QualifiedSearchEntries(ClientContext &context) {
	auto &search_path = *ClientData::Get(context).catalog_search_path;
	auto entries = search_path.GetSetPaths();
	if (entries.empty()) {
		entries.push_back(search_path.GetDefault());
	}
	auto default_catalog = DatabaseManager::TryGetDefaultDatabase(context);
	vector<CatalogSearchEntry> qualified;
	for (auto &entry : entries) {
		auto catalog = entry.GetCatalog().empty() ? default_catalog : entry.GetCatalog();
		qualified.push_back(CatalogSearchEntry::FromSchemaPath(std::move(catalog), entry.GetSchemaPath(),
		                                                       entry.DefaultSchemaPrecedence()));
	}
	return qualified;
}

string ResourceDeleter::DeleteSQL() const {
	if (deleter_function.empty()) {
		return string();
	}
	// Render the (possibly schema-qualified) function name with each component properly quoted, so a
	// name needing quoting is valid SQL and a registry-supplied string cannot inject SQL.
	auto function_name = QualifiedName::Parse(deleter_function).ToString();
	return "SELECT * FROM " + function_name + "(" + deleter_payload.ToSQLString() + ")";
}

void ResourceDeleter::Delete() {
	auto sql = DeleteSQL();
	if (sql.empty()) {
		return;
	}
	// On a separate internal connection, since the current connection's context lock is held.
	auto con = CreateExternalResourceCallbackConnection(db, nullptr);
	// The deleter's own name was qualified at registration, but the names inside its body were not: they
	// resolve on this fresh connection, so re-apply the search path stored with the deleter - the path into
	// the database the deleter lives in - and the type's for a type-derived deleter. A path that no longer
	// applies (its catalog was detached) fails the teardown rather than resolving the body against the wrong
	// catalog.
	string applied_path;
	string error;
	try {
		if (!deleter_search_path.empty()) {
			ApplySearchPath(*con, deleter_search_path, "the deleter's captured", "external resource teardown");
		} else {
			auto type = ExternalResourceTypeRegistry::Get(db).Lookup(resource_type);
			if (type) {
				ApplyTypeSearchPath(*con, *type, "external resource teardown");
			}
		}
		// The retry hint names the path this teardown runs under - the applied one, or this connection's
		// default - with the database name in each entry, so the retry resolves the deleter's body the same
		// way from any database. A path that did not apply is left out: it would only fail the retry's SET,
		// while the query alone may still work.
		applied_path = CatalogSearchEntry::ListToString(QualifiedSearchEntries(*con->context));
		auto result = con->Query(sql);
		if (result->HasError()) {
			error = result->GetError();
		}
	} catch (std::exception &ex) {
		error = ErrorData(ex).Message();
	}
	DUCKDB_LOG(db, ExternalResourceLogType, resource_type, resource_name, string("destroy"), error,
	           Value::MAP(LogicalType::VARCHAR, LogicalType::VARCHAR, vector<Value>(), vector<Value>()));
	if (!error.empty()) {
		// A failed teardown is a leak, so fail loudly and say how to retry it manually.
		auto retry = applied_path.empty() ? sql : "SET search_path = " + Value(applied_path).ToSQLString() + "; " + sql;
		throw IOException("external resource teardown failed: %s. The resource was NOT torn down; run `%s;` "
		                  "to retry the teardown",
		                  error, retry);
	}
}

void ResourceDeleter::TryDelete() {
	try {
		Delete();
	} catch (std::exception &ex) {
		DUCKDB_LOG_WARNING(db, ErrorData(ex).Message());
	}
}

void ApplySearchPath(Connection &con, const string &search_path, const string &description, const string &caller) {
	if (search_path.empty()) {
		return;
	}
	auto set_res = con.Query("SET search_path = " + Value(search_path).ToSQLString());
	if (set_res->HasError()) {
		throw InvalidInputException("%s: could not apply %s search path (%s): %s", caller, description, search_path,
		                            set_res->GetError());
	}
}

void ApplyTypeSearchPath(Connection &con, const ExternalResourceType &type, const string &caller) {
	ApplySearchPath(con, type.search_path, StringUtil::Format("resource type \"%s\" registered", type.name), caller);
}

string ResolveDestroyFunction(DatabaseInstance &db, optional_ptr<ClientContext> caller_context,
                              const ExternalResourceType &type, const string &caller) {
	if (type.destroy_function.empty()) {
		return type.destroy_function;
	}
	auto con = CreateExternalResourceCallbackConnection(db, caller_context);
	ApplyTypeSearchPath(*con, type, caller);
	con->BeginTransaction();
	auto qualified = QualifyTableCallback(*con->context, type.destroy_function);
	con->Commit();
	return qualified.empty() ? type.destroy_function : qualified;
}

string CaptureDeleterSearchPath(ClientContext &context, const string &qualified_deleter, const string &type_name) {
	auto &db = DatabaseInstance::GetDatabase(context);
	auto type = ExternalResourceTypeRegistry::Get(db).Lookup(type_name);
	if (type && !type->destroy_function.empty()) {
		try {
			if (ResolveDestroyFunction(db, &context, *type, "register_external_resource") == qualified_deleter) {
				// The type's own destroy function: no capture, so the type's search path applies.
				return string();
			}
		} catch (std::exception &) {
			// The type's destroy function cannot be resolved (e.g. its search path no longer applies): the
			// given deleter is not it, and does not depend on the type - capture the deleter's own path.
		}
	}
	auto deleter_catalog = QualifiedName::Parse(qualified_deleter).Catalog();
	// The deleter runs against the database it lives in: keep the registering connection's entries into that
	// database, each stored with its catalog name so it keeps meaning that database wherever teardown runs.
	vector<CatalogSearchEntry> captured;
	for (auto &entry : QualifiedSearchEntries(context)) {
		if (entry.GetCatalog() != deleter_catalog) {
			continue;
		}
		captured.push_back(std::move(entry));
	}
	if (captured.empty()) {
		// The connection was not looking at the deleter's database at all: its own default schema, rather
		// than this connection's unrelated path.
		Identifier schema(DEFAULT_SCHEMA);
		auto catalog_entry = Catalog::GetCatalogEntry(context, deleter_catalog);
		if (catalog_entry) {
			auto default_schema = catalog_entry->GetDefaultSchema();
			if (default_schema) {
				schema = *default_schema;
			}
		}
		captured.emplace_back(deleter_catalog, std::move(schema));
	}
	return CatalogSearchEntry::ListToString(captured);
}

string QualifyTableCallback(ClientContext &context, const string &name) {
	EntryLookupInfo table_fn(CatalogType::TABLE_FUNCTION_ENTRY, QualifiedName::Parse(name));
	auto entry = Catalog::GetEntry(context, table_fn, OnEntryNotFound::RETURN_NULL);
	if (!entry) {
		EntryLookupInfo table_macro(CatalogType::TABLE_MACRO_ENTRY, QualifiedName::Parse(name));
		entry = Catalog::GetEntry(context, table_macro, OnEntryNotFound::RETURN_NULL);
	}
	if (!entry) {
		return string();
	}
	// Qualified through the schema, so a function in a nested schema keeps every parent schema in its name.
	return entry->ParentSchema().GetQualifiedName(entry->name).ToString();
}

Value TeardownValue(ClientContext &context, const ExternalResource &instance) {
	if (!instance.lazy) {
		return Value::BOOLEAN(!instance.deleter_function.empty());
	}
	auto type = ExternalResourceTypeRegistry::Get(context).Lookup(instance.type);
	if (!type) {
		return Value(LogicalType::BOOLEAN);
	}
	return Value::BOOLEAN(!type->destroy_function.empty());
}

Value ExternalResourcesManager::NormalizeHandle(const Value &handle) {
	if (handle.IsNull() || handle.type().id() != LogicalTypeId::MAP) {
		return handle;
	}
	vector<pair<string, Value>> entries;
	for (auto &entry : MapValue::GetChildren(handle)) {
		auto &kv = StructValue::GetChildren(entry);
		if (kv[1].IsNull()) {
			continue;
		}
		entries.emplace_back(StringValue::Get(kv[0]), kv[1]);
	}
	// Sorted, so handles that only order their keys differently compare equal as values.
	std::sort(entries.begin(), entries.end(),
	          [](const pair<string, Value> &a, const pair<string, Value> &b) { return a.first < b.first; });
	vector<Value> keys, values;
	for (auto &entry : entries) {
		keys.emplace_back(entry.first);
		values.push_back(std::move(entry.second));
	}
	return Value::MAP(LogicalType::VARCHAR, LogicalType::VARCHAR, std::move(keys), std::move(values));
}

ExternalResourcesManager &ExternalResourcesManager::Get(DatabaseInstance &db) {
	return db.GetExternalResourcesManager();
}

ExternalResourcesManager &ExternalResourcesManager::Get(ClientContext &context) {
	return ExternalResourcesManager::Get(*context.db);
}

//! Shared by every way in: the instance validated and its handles normalized.
static void PrepareRecord(ExternalResource &instance) {
	if (instance.name.empty()) {
		throw InvalidInputException("an external resource instance must have a name");
	}
	if (instance.type.empty()) {
		throw InvalidInputException("external resource \"%s\": a type is required", instance.name);
	}
	instance.handle = ExternalResourcesManager::NormalizeHandle(instance.handle);
	instance.deleter_payload = ExternalResourcesManager::NormalizeHandle(instance.deleter_payload);
}

void ExternalResourcesManager::Add(ExternalResource instance) {
	PrepareRecord(instance);
	lock_guard<mutex> guard(lock);
	for (auto &existing : instances) {
		if (existing.name == instance.name) {
			throw InvalidInputException("external resource \"%s\" is already registered", instance.name);
		}
	}
	instances.push_back(std::move(instance));
}

static bool SameRecord(const ExternalResource &a, const ExternalResource &b) {
	return a.name == b.name && a.type == b.type && Value::NotDistinctFrom(a.handle, b.handle);
}

//! Whether two rendered search paths name the same entries. Catalog and schema lookup is case-insensitive,
//! so two spellings of the same path are the same path: compare as identifiers, not as strings.
static bool SameSearchPath(const string &a, const string &b) {
	if (a == b) {
		return true;
	}
	return CatalogSearchEntry::ParseList(a) == CatalogSearchEntry::ParseList(b);
}

//! The deregister statement that removes exactly this record, quoted so it can be run as given.
static string DeregisterCall(const ExternalResource &record) {
	return StringUtil::Format("CALL deregister_external_resource(%s, type := %s, handle := %s)",
	                          Value(record.name).ToSQLString(), Value(record.type).ToSQLString(),
	                          record.handle.ToSQLString());
}

//! Record() on a vector of records: the caller holds the lock, or owns the vector.
static bool RecordInstance(vector<ExternalResource> &instances, ExternalResource instance) {
	for (auto &existing : instances) {
		if (!SameRecord(existing, instance)) {
			continue;
		}
		// A lazy record carries no metadata of its own, so an existing record covers it. An explicit
		// registration must not silently drop metadata that differs from the stored record: the record
		// cannot be changed in place, so that is an error, not a no-op.
		if (!instance.lazy && existing.lazy) {
			// Lazy-ness is metadata too: a lazy record lets DESTROY derive its teardown from the type,
			// an explicit one says the caller decides. Leaving the record lazy would silently keep a
			// teardown the caller did not ask for.
			throw InvalidInputException(
			    "external resource \"%s\" is already registered by REGISTER, which lets DESTROY derive its "
			    "teardown from the type. A record cannot be changed in place: run %s to free it, then register "
			    "again",
			    instance.name, DeregisterCall(existing));
		}
		if (!instance.lazy && (existing.uri != instance.uri || existing.attached_db_type != instance.attached_db_type ||
		                       existing.deleter_function != instance.deleter_function ||
		                       !SameSearchPath(existing.deleter_search_path, instance.deleter_search_path))) {
			// An unset field was registered as NULL, so it is named as NULL, not as an empty string.
			auto field = [](const string &value) {
				return value.empty() ? string("NULL") : Value(value).ToSQLString();
			};
			// The search path is derived, not a parameter: name it only when it is what differs.
			string path_difference;
			if (existing.deleter_function == instance.deleter_function &&
			    !SameSearchPath(existing.deleter_search_path, instance.deleter_search_path)) {
				path_difference =
				    StringUtil::Format(" (its teardown runs under search path %s, this registration's would run "
				                       "under %s)",
				                       field(existing.deleter_search_path), field(instance.deleter_search_path));
			}
			throw InvalidInputException(
			    "external resource \"%s\" is already registered with uri := %s, attached_db_type := %s and "
			    "deleter_function := %s%s. A record cannot be changed in place: run %s to free it, then register "
			    "again",
			    instance.name, field(existing.uri), field(existing.attached_db_type), field(existing.deleter_function),
			    path_difference, DeregisterCall(existing));
		}
		return false;
	}
	instances.push_back(std::move(instance));
	return true;
}

bool ExternalResourcesManager::Record(ExternalResource instance) {
	PrepareRecord(instance);
	lock_guard<mutex> guard(lock);
	return RecordInstance(instances, std::move(instance));
}

//! Whether the record matches the selector: the name, and when given, the type and the handle.
static bool MatchesSelector(const ExternalResource &record, const string &name, const string &type,
                            const Value &handle) {
	if (record.name != name) {
		return false;
	}
	if (!type.empty() && record.type != type) {
		return false;
	}
	if (!handle.IsNull() && !Value::NotDistinctFrom(record.handle, handle)) {
		return false;
	}
	return true;
}

//! The index of the single record matching the selector; -1 if none. Several matches are an error listing
//! the deregister call for each: the caller has to say which record is meant.
static int64_t FindUnique(const vector<ExternalResource> &instances, const string &name, const string &type,
                          const Value &handle) {
	int64_t found = -1;
	for (idx_t i = 0; i < instances.size(); i++) {
		if (!MatchesSelector(instances[i], name, type, handle)) {
			continue;
		}
		if (found < 0) {
			found = static_cast<int64_t>(i);
			continue;
		}
		// A second match: only now is the (rendered) candidate list needed.
		vector<string> candidates;
		for (auto &candidate : instances) {
			if (MatchesSelector(candidate, name, type, handle)) {
				candidates.push_back(DeregisterCall(candidate));
			}
		}
		throw InvalidInputException("external resource \"%s\" has %llu registrations. Deregister the ones not "
		                            "meant: %s",
		                            name, candidates.size(), StringUtil::Join(candidates, "; "));
	}
	return found;
}

vector<bool> ExternalResourcesManager::RecordAll(ClientContext &context, vector<ExternalResource> resources) {
	for (auto &resource : resources) {
		PrepareRecord(resource);
	}
	lock_guard<mutex> guard(lock);
	// Checked and recorded on a copy, replacing the records only once every row passed: a refused row then
	// leaves no earlier row behind, and a corrected retry starts from the state the batch found.
	auto updated = instances;
	vector<bool> recorded;
	recorded.reserve(resources.size());
	for (auto &resource : resources) {
		if (!resource.lazy) {
			// A row with teardown = false: a record that already has no teardown covers it whichever way it
			// got there - a listing shows teardown = false both for a record registered without a deleter
			// (with or without a uri) and for a lazy record whose type derives none - so the row re-registers
			// as the no-op it is everywhere else, and the record keeps the metadata the row does not carry.
			auto index = FindUnique(updated, resource.name, resource.type, resource.handle);
			if (index >= 0) {
				auto effective = TeardownValue(context, updated[static_cast<idx_t>(index)]);
				if (!effective.IsNull() && !BooleanValue::Get(effective)) {
					recorded.push_back(false);
					continue;
				}
			}
		}
		recorded.push_back(RecordInstance(updated, std::move(resource)));
	}
	instances = std::move(updated);
	return recorded;
}

unique_ptr<ExternalResource> ExternalResourcesManager::Remove(const string &name, const string &type,
                                                              const Value &handle) {
	// The selector meets the same normalization the records got on the way in.
	auto handle_selector = NormalizeHandle(handle);
	lock_guard<mutex> guard(lock);
	auto index = FindUnique(instances, name, type, handle_selector);
	if (index < 0) {
		return nullptr;
	}
	auto result = make_uniq<ExternalResource>(std::move(instances[static_cast<idx_t>(index)]));
	instances.erase(instances.begin() + index);
	return result;
}

unique_ptr<ExternalResource> ExternalResourcesManager::Find(const string &name, const string &type,
                                                            const Value &handle) const {
	D_ASSERT(!type.empty() && !handle.IsNull());
	auto handle_selector = NormalizeHandle(handle);
	lock_guard<mutex> guard(lock);
	auto index = FindUnique(instances, name, type, handle_selector);
	if (index < 0) {
		return nullptr;
	}
	return make_uniq<ExternalResource>(instances[static_cast<idx_t>(index)]);
}

unique_ptr<ExternalResource> ExternalResourcesManager::Lookup(const string &name) const {
	lock_guard<mutex> guard(lock);
	auto index = FindUnique(instances, name, string(), Value());
	if (index < 0) {
		return nullptr;
	}
	return make_uniq<ExternalResource>(instances[static_cast<idx_t>(index)]);
}

vector<ExternalResource> ExternalResourcesManager::List() const {
	lock_guard<mutex> guard(lock);
	return instances;
}

} // namespace duckdb
