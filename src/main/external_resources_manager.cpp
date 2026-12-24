#include "duckdb/main/external_resources_manager.hpp"

#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "duckdb/catalog/entry_lookup_info.hpp"
#include "duckdb/common/enums/on_entry_not_found.hpp"
#include "duckdb/common/error_data.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/pair.hpp"
#include "duckdb/logging/log_type.hpp"
#include "duckdb/logging/logger.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/connection.hpp"
#include "duckdb/main/database.hpp"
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
	// resolve on this fresh connection, so re-apply the search path captured with the deleter when it was
	// given, and the type's otherwise. A path that no longer applies (its catalog was detached) fails the
	// teardown rather than resolving the body against the wrong catalog.
	auto search_path = deleter_search_path;
	string error;
	try {
		if (!search_path.empty()) {
			ApplySearchPath(*con, search_path, "the deleter's captured", "external resource teardown");
		} else {
			auto type = ExternalResourceTypeRegistry::Get(db).Lookup(resource_type);
			if (type) {
				search_path = type->search_path;
				ApplyTypeSearchPath(*con, *type, "external resource teardown");
			}
		}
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
		// A failed teardown is a leak, so fail loudly and say how to retry it manually. The retry statement
		// carries the search path the teardown would use, so it runs the deleter's body against the same names.
		auto retry = search_path.empty() ? sql : "SET search_path = " + Value(search_path).ToSQLString() + "; " + sql;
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
	if (type.destroy_function.empty() || type.search_path.empty()) {
		return type.destroy_function;
	}
	auto con = CreateExternalResourceCallbackConnection(db, caller_context);
	ApplyTypeSearchPath(*con, type, caller);
	con->BeginTransaction();
	auto qualified = QualifyTableCallback(*con->context, type.destroy_function);
	con->Commit();
	return qualified.empty() ? type.destroy_function : qualified;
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
	return QualifiedName(entry->ParentCatalog().GetName(), entry->ParentSchema().name, entry->name).ToString();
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

void ExternalResourcesManager::Add(ExternalResource instance) {
	if (instance.name.empty()) {
		throw InvalidInputException("an external resource instance must have a name");
	}
	if (instance.type.empty()) {
		throw InvalidInputException("external resource \"%s\": a type is required", instance.name);
	}
	instance.handle = NormalizeHandle(instance.handle);
	instance.deleter_payload = NormalizeHandle(instance.deleter_payload);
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

//! The deregister statement that removes exactly this record, quoted so it can be run as given.
static string DeregisterCall(const ExternalResource &record) {
	return StringUtil::Format("CALL deregister_external_resource(%s, type := %s, handle := %s)",
	                          Value(record.name).ToSQLString(), Value(record.type).ToSQLString(),
	                          record.handle.ToSQLString());
}

bool ExternalResourcesManager::Record(ExternalResource instance) {
	if (instance.name.empty()) {
		throw InvalidInputException("an external resource instance must have a name");
	}
	if (instance.type.empty()) {
		throw InvalidInputException("external resource \"%s\": a type is required", instance.name);
	}
	instance.handle = NormalizeHandle(instance.handle);
	instance.deleter_payload = NormalizeHandle(instance.deleter_payload);
	lock_guard<mutex> guard(lock);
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
		                       existing.deleter_function != instance.deleter_function)) {
			// An unset field was registered as NULL, so it is named as NULL, not as an empty string.
			auto field = [](const string &value) {
				return value.empty() ? string("NULL") : Value(value).ToSQLString();
			};
			throw InvalidInputException(
			    "external resource \"%s\" is already registered with uri := %s, attached_db_type := %s and "
			    "deleter_function := %s. A record cannot be changed in place: run %s to free it, then register "
			    "again",
			    instance.name, field(existing.uri), field(existing.attached_db_type), field(existing.deleter_function),
			    DeregisterCall(existing));
		}
		return false;
	}
	instances.push_back(std::move(instance));
	return true;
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
