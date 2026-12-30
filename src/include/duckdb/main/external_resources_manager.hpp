//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/main/external_resources_manager.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/mutex.hpp"
#include "duckdb/common/optional_ptr.hpp"
#include "duckdb/common/unique_ptr.hpp"
#include "duckdb/common/types/value.hpp"
#include "duckdb/common/vector.hpp"

namespace duckdb {
class DatabaseInstance;
class ClientContext;
class Connection;
struct ExternalResourceType;

//! Creates the internal connection that external resource callbacks run on (the caller's context lock is held),
//! one callback level deeper than the caller - throws when the callbacks are nested too deeply
DUCKDB_API unique_ptr<Connection> CreateExternalResourceCallbackConnection(DatabaseInstance &db,
                                                                           optional_ptr<ClientContext> caller);

//! Applies a captured search path to a callback connection, so unqualified callback names resolve as they did
//! when captured. `description` says whose path it is and `caller` is the statement or function, both named in
//! the error text. A no-op for an empty path.
void ApplySearchPath(Connection &con, const string &search_path, const string &description, const string &caller);

//! Applies the type's captured search path to a callback connection, so unqualified callback names resolve as
//! they did at registration. `caller` is the statement or function named in the error text.
void ApplyTypeSearchPath(Connection &con, const ExternalResourceType &type, const string &caller);

//! Resolve the type's destroy function to a deleter binding usable from any connection: qualified on a callback
//! connection under the type's captured search path (see QualifyTableCallback). Empty when the type has none.
string ResolveDestroyFunction(DatabaseInstance &db, optional_ptr<ClientContext> caller_context,
                              const ExternalResourceType &type, const string &caller);

//! An external resource this instance tracks, registered under a local name (from CREATE/REGISTER EXTERNAL
//! RESOURCE). `name` is the local alias; the record's identity is `(name, type, handle)`, and several records
//! may share a name until a use of it has to pick one. The handle is opaque - two different maps may well
//! denote the same resource, and only the provider could say, at the cost of a round-trip that is not always
//! possible. The rest is the binding kept for display + teardown: from the type's status callback on create,
//! from the caller on register. Parallels ExternalResourceType (the recipe) — one provisioned instance of it.
struct ExternalResource {
	//! The local registration name.
	string name;
	//! The resource type (provider) that provisioned it — the key into the type registry.
	string type;
	//! Opaque create handle: the resource's identity, passed back to status/destroy.
	Value handle;
	//! Endpoint + db type from the ready status result (for display / later ATTACH). May be empty.
	string uri;
	string attached_db_type;
	//! Deleter binding for teardown: `<deleter_function>(<deleter_payload>)`. deleter_payload is the handle.
	//! Stored fully qualified where possible, see QualifyTableCallback.
	string deleter_function;
	Value deleter_payload;
	//! The search path the deleter's body runs under at teardown: the registering connection's entries into
	//! the deleter's own database (each stored with its catalog name), or that database's default schema when
	//! the connection had none - see CaptureDeleterSearchPath. Empty for a deleter derived from the type (or
	//! equal to its destroy function), whose captured search path applies instead.
	string deleter_search_path;
	//! True for a record REGISTER made without resolving its type. DESTROY derives the deleter of such a
	//! record from the type; a record registered with an empty deleter on purpose has no teardown.
	bool lazy = false;
};

//! Resolve a table-producing callback (a table function or table macro) to its fully-qualified
//! `catalog.schema.name` in `context`'s search path, so it stays resolvable from any other connection later:
//! teardown runs the deleter on a separate internal connection, under a search path that need not match the
//! one in effect at registration. Returns empty if the callback cannot be resolved.
string QualifyTableCallback(ClientContext &context, const string &name);

//! The search path to store with a caller-given deleter (already resolved to `qualified_deleter`): the
//! registering connection's entries into the deleter's own database, each database-qualified, so the deleter's
//! body runs against the database the deleter lives in wherever teardown runs; the database's default schema
//! when the connection has no entry into it. Empty for the type's own destroy function, whose captured search
//! path applies instead.
string CaptureDeleterSearchPath(ClientContext &context, const string &qualified_deleter, const string &type_name);

//! Whether DESTROY would tear the record's resource down. A lazy record defers to its type's destroy function,
//! so until the type is known (it may autoload only when used) the answer is NULL rather than a guess.
Value TeardownValue(ClientContext &context, const ExternalResource &instance);

//! A deleter binding for an external resource: runs `<deleter_function>(<deleter_payload>)` to tear the
//! resource down. Used to reap a resource on a failed CREATE and to run DESTROY.
class ResourceDeleter {
public:
	//! `deleter_search_path` is the search path captured with a caller-given deleter; when empty, teardown
	//! falls back to the type's captured search path.
	ResourceDeleter(DatabaseInstance &db, string deleter_function, Value deleter_payload, string resource_type,
	                string resource_name, string deleter_search_path = string());

	//! The teardown query `SELECT * FROM <deleter_function>(<deleter_payload>)`, with the function name
	//! safely quoted. Empty if there is no deleter. The single source of the teardown SQL.
	string DeleteSQL() const;
	//! Run the teardown on a private internal connection; throws on failure, with a retry hint.
	void Delete();
	//! Best-effort teardown: logs a warning on failure instead of throwing.
	void TryDelete();

private:
	DatabaseInstance &db;
	string deleter_function;
	Value deleter_payload;
	string resource_type;
	string resource_name;
	string deleter_search_path;
};

//! In-memory, instance-scoped manager of external resource instances (shared across connections). The
//! external resources themselves are durable, but this manager is not: it is the instance's local view of
//! what it manages, rebuilt across restarts via REGISTER. CREATE claims a name (Add); REGISTER records what it
//! is given (Record), so two records may share a name - a stale saved listing only fails to load where a row
//! contradicts a record's stored metadata, see Record - and a use of the name (Lookup / Remove) then fails
//! until the records not meant are deregistered by handle.
//! Deliberately not transactional: the resource exists out in the world whether or not the transaction that
//! registered it commits, so dropping the record on rollback would strand it with nothing left to reap it.
class ExternalResourcesManager {
public:
	static ExternalResourcesManager &Get(DatabaseInstance &db);
	static ExternalResourcesManager &Get(ClientContext &context);

	//! Register an instance. Throws if the name is already registered.
	void Add(ExternalResource instance);
	//! Record an instance: a no-op for an identical record, returning false; otherwise it is added, also under
	//! a name other records use, and true is returned. Re-registering an existing (name, type, handle) with
	//! different metadata (uri, attached_db_type, deleter_function) throws - a record cannot be changed in
	//! place - except for a lazy record, which carries no metadata and defers to what is stored.
	bool Record(ExternalResource instance);
	//! Record the REGISTER statement's rows - (name, type, handle) plus lazy-ness, no other metadata - all or
	//! none: the batch is checked and recorded on a copy under one lock, so a row Record() refuses leaves no
	//! earlier row behind. Returns per row what Record() returns, except that a non-lazy row (teardown = false)
	//! an existing record without a teardown already covers reads as a no-op rather than a metadata change.
	vector<bool> RecordAll(ClientContext &context, vector<ExternalResource> resources);
	//! Remove the single record matching the selector: the name, narrowed by the type (when non-empty) and the
	//! handle (when non-NULL). Returns it if exactly one matches, nullptr if none; throws if several match,
	//! listing the deregister call for each.
	unique_ptr<ExternalResource> Remove(const string &name, const string &type, const Value &handle);
	//! The registered instance with the given name, or nullptr if none. Throws if several records share the
	//! name: a use needs exactly one.
	unique_ptr<ExternalResource> Lookup(const string &name) const;
	//! The record with exactly this (name, type, handle) identity, or nullptr if none. At most one exists.
	unique_ptr<ExternalResource> Find(const string &name, const string &type, const Value &handle) const;
	//! Snapshot of all registered instances, in registration order.
	vector<ExternalResource> List() const;
	//! A handle as the registry stores it: an entry whose value is NULL means the same as an absent key (a
	//! callback reads NULL for both), so it is dropped, and the keys are sorted by bytes, so handles that only
	//! order their keys differently compare equal as values. Keeps a listing read back through a format that
	//! fills absent keys with NULL (e.g. JSON) equal to the records it was saved from.
	static Value NormalizeHandle(const Value &handle);

private:
	mutable mutex lock;
	vector<ExternalResource> instances;
};

} // namespace duckdb
