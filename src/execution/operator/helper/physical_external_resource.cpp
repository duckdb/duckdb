#include "duckdb/execution/operator/helper/physical_external_resource.hpp"

#include "duckdb/common/atomic.hpp"
#include "duckdb/common/error_data.hpp"
#include "duckdb/common/types/column/column_data_collection.hpp"
#include "duckdb/execution/operator/helper/launch_external_resource.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/main/database_manager.hpp"
#include "duckdb/main/external_resource_type_registry.hpp"
#include "duckdb/main/external_resources_manager.hpp"

namespace duckdb {

//! What a statement did to a record, reported in its `status` column.
static constexpr const char *STATUS_CREATED = "created";
static constexpr const char *STATUS_REGISTERED = "registered";
static constexpr const char *STATUS_PRE_EXISTING = "pre-existing";
static constexpr const char *STATUS_DESTROYED = "destroyed";
static constexpr const char *STATUS_DEREGISTERED = "deregistered";

//! REGISTER records (name, type, handle) and nothing else: no type lookup, no status call, no autoload. The
//! type is resolved, and the handle checked, when the registration is used (ATTACH / CONNECT / DESTROY), so a
//! registration works before the providing extension is available. A `teardown` of false records the resource
//! without a deleter, as the listing it was saved from said; any other value defers to the type. The handle is
//! the normalized one, so the caller echoes what gets recorded.
static ExternalResource RegisteredResource(string name, string type, const Value &normalized_handle,
                                           const Value &teardown) {
	ExternalResource resource;
	resource.name = std::move(name);
	resource.type = std::move(type);
	resource.handle = normalized_handle;
	resource.deleter_payload = normalized_handle;
	resource.lazy = teardown.IsNull() || BooleanValue::Get(teardown);
	return resource;
}

//! Record the single REGISTER form's row. An identical (or covered, see RecordAll) record is a no-op.
static const char *RecordExternalResource(ClientContext &client, const string &name, const string &type, Value &handle,
                                          const Value &teardown) {
	handle = ExternalResourcesManager::NormalizeHandle(handle);
	vector<ExternalResource> rows;
	rows.push_back(RegisteredResource(name, type, handle, teardown));
	auto recorded = ExternalResourcesManager::Get(client).RecordAll(client, std::move(rows));
	return recorded[0] ? STATUS_REGISTERED : STATUS_PRE_EXISTING;
}

//! Provision it (CREATE), then record it under its name.
static ExternalResource CreateExternalResource(ClientContext &client, const BoundExternalResource &data) {
	auto &manager = ExternalResourcesManager::Get(client);
	// Reject a duplicate name before provisioning, so a name clash does not spin up (and tear down) a
	// resource needlessly. Add() below re-checks under its lock for the rare concurrent race.
	if (manager.Lookup(data.name)) {
		throw InvalidInputException("external resource \"%s\" is already registered", data.name);
	}
	auto launched = ProvisionExternalResource(client, data.type, data.params, data.name);

	ExternalResource resource;
	resource.name = data.name;
	resource.type = data.type;
	// The create handle (== deleter payload), in the registry's canonical form so the returned row
	// matches the record.
	resource.handle = ExternalResourcesManager::NormalizeHandle(launched.deleter_payload);
	resource.uri = launched.uri;
	resource.attached_db_type = launched.attached_db_type;
	resource.deleter_function = launched.deleter_function;
	resource.deleter_payload = launched.deleter_payload;

	try {
		manager.Add(resource);
	} catch (...) {
		// Registration failed (e.g. duplicate name): the resource was provisioned but nothing owns it,
		// so tear it down best-effort. The registration error takes precedence.
		ResourceDeleter(DatabaseInstance::GetDatabase(client), launched.deleter_function, launched.deleter_payload,
		                data.type, data.name)
		    .TryDelete();
		throw;
	}
	return resource;
}

//! The deleter of a lazy registration, which recorded the handle without resolving its type: the type's destroy
//! function, qualified against the type's search path so it resolves on the deleter's own connection. Resolving
//! the type autoloads its extension, and an unknown type is an error: the resource cannot be torn down without it.
static string DeriveDeleterFunction(ClientContext &client, const ExternalResource &instance) {
	auto &db = DatabaseInstance::GetDatabase(client);
	auto type = ExternalResourceTypeRegistry::Require(db, instance.type, "DESTROY EXTERNAL RESOURCE");
	return ResolveDestroyFunction(db, &client, *type, "DESTROY EXTERNAL RESOURCE");
}

//! Tear down and deregister a registered resource. Teardown-first: on a failed teardown the resource
//! stays registered so DESTROY can be retried. `status` says what happened: `destroyed` when a teardown
//! ran, `deregistered` when there was nothing to tear down (the record or its type has no deleter) and
//! only the record was removed - the external resource, if any, is still there.
static ExternalResource DestroyExternalResource(ClientContext &client, const BoundExternalResource &data,
                                                string &status) {
	auto &manager = ExternalResourcesManager::Get(client);
	auto instance = manager.Lookup(data.name);
	if (!instance) {
		throw InvalidInputException("external resource \"%s\" is not registered", data.name);
	}
	// A lazy record carries no deleter: derive it from the type. A record registered with an empty deleter on
	// purpose (register_external_resource without deleter_function) has no teardown and is only removed.
	auto deleter_function = instance->deleter_function;
	if (deleter_function.empty() && instance->lazy) {
		deleter_function = DeriveDeleterFunction(client, *instance);
	}
	// Never blocked by a borrower: DESTROY is what stops the meter, so it cannot depend on a DETACH
	// that may itself be refused. A stranded resource costs money; a dangling attachment costs nothing.
	auto &db = DatabaseInstance::GetDatabase(client);
	ResourceDeleter(db, deleter_function, instance->deleter_payload, instance->type, instance->name,
	                instance->deleter_search_path)
	    .Delete();
	status = deleter_function.empty() ? STATUS_DEREGISTERED : STATUS_DESTROYED;
	manager.Remove(instance->name, instance->type, instance->handle);
	// Then clean up after it: the borrowing attachments now point at nothing, so detach them best-effort.
	// Runs only after a successful teardown, so the scan never sits in front of the remote call.
	DatabaseManager::Get(client).DetachResourceBorrowers(client, instance->name);
	return *instance;
}

//===--------------------------------------------------------------------===//
// REGISTER EXTERNAL RESOURCES FROM <source>
//===--------------------------------------------------------------------===//
class RegisterExternalResourcesSinkState : public GlobalSinkState {
public:
	RegisterExternalResourcesSinkState(ClientContext &context, const vector<LogicalType> &types)
	    : rows(context, types) {
	}

	//! The source rows: type, handle, name, teardown.
	ColumnDataCollection rows;
};

class RegisterExternalResourcesSourceState : public GlobalSourceState {
public:
	bool done = false;
	//! One (status, name, type, handle) row per source row.
	unique_ptr<ColumnDataCollection> result;
	ColumnDataScanState scan;
	//! For progress: the rows in `result` once it is built, and the rows returned so far.
	atomic<idx_t> total_rows {0};
	atomic<idx_t> returned_rows {0};
};

unique_ptr<GlobalSinkState> PhysicalExternalResource::GetGlobalSinkState(ClientContext &context) const {
	return make_uniq<RegisterExternalResourcesSinkState>(context, children[0].get().GetTypes());
}

SinkResultType PhysicalExternalResource::Sink(ExecutionContext &context, DataChunk &chunk,
                                              OperatorSinkInput &input) const {
	input.global_state.Cast<RegisterExternalResourcesSinkState>().rows.Append(chunk);
	return SinkResultType::NEED_MORE_INPUT;
}

unique_ptr<GlobalSourceState> PhysicalExternalResource::GetGlobalSourceState(ClientContext &context) const {
	return make_uniq<RegisterExternalResourcesSourceState>();
}

//! Register the rows, all or none: every row is checked before any is recorded, so a malformed row registers
//! nothing, and the records are replaced in one step (RecordAll), so a refused row registers nothing either.
//! Each row is returned with what happened to it (an identical record is left in place).
static void RegisterExternalResourcesFromRows(ClientContext &client, ColumnDataCollection &rows,
                                              ColumnDataCollection &result) {
	D_ASSERT(rows.ColumnCount() == 4);
	const idx_t type_column = 0, handle_column = 1, name_column = 2, teardown_column = 3;

	auto describe = [](const string &type, const Value &handle) {
		return StringUtil::Format("'%s' %s", type, handle.ToString());
	};
	DataChunk chunk;
	rows.InitializeScanChunk(chunk);
	ColumnDataScanState scan;
	rows.InitializeScan(scan);
	idx_t row_number = 0;
	vector<ExternalResource> resources;
	while (rows.Scan(scan, chunk)) {
		for (idx_t i = 0; i < chunk.size(); i++) {
			row_number++;
			auto type = chunk.GetValue(type_column, i);
			auto handle = chunk.GetValue(handle_column, i);
			auto name = chunk.GetValue(name_column, i);
			if (type.IsNull() || StringValue::Get(type).empty()) {
				throw InvalidInputException("REGISTER EXTERNAL RESOURCES: row %llu has no type. Nothing was registered",
				                            row_number);
			}
			if (handle.IsNull()) {
				throw InvalidInputException(
				    "REGISTER EXTERNAL RESOURCES: row %llu (type '%s') has a NULL handle. Nothing was registered",
				    row_number, StringValue::Get(type));
			}
			if (name.IsNull() || StringValue::Get(name).empty()) {
				throw InvalidInputException(
				    "REGISTER EXTERNAL RESOURCES: row %llu (%s) has no name. Nothing was registered", row_number,
				    describe(StringValue::Get(type), handle));
			}
			auto teardown = chunk.GetValue(teardown_column, i);
			resources.push_back(RegisteredResource(StringValue::Get(name), StringValue::Get(type),
			                                       ExternalResourcesManager::NormalizeHandle(handle), teardown));
		}
	}

	vector<bool> recorded;
	try {
		recorded = ExternalResourcesManager::Get(client).RecordAll(client, resources);
	} catch (std::exception &ex) {
		throw InvalidInputException("%s. Nothing was registered", ErrorData(ex).RawMessage());
	}

	DataChunk output;
	output.Initialize(Allocator::Get(client), result.Types());
	idx_t emitted = 0;
	for (idx_t row = 0; row < resources.size(); row++) {
		output.data[0].Append(Value(recorded[row] ? STATUS_REGISTERED : STATUS_PRE_EXISTING));
		output.data[1].Append(Value(resources[row].name));
		output.data[2].Append(Value(resources[row].type));
		output.data[3].Append(resources[row].handle);
		if (++emitted == STANDARD_VECTOR_SIZE) {
			output.CheckCardinality(emitted);
			result.Append(output);
			output.Reset();
			emitted = 0;
		}
	}
	if (emitted > 0) {
		output.CheckCardinality(emitted);
		result.Append(output);
	}
}

SourceResultType PhysicalExternalResource::GetDataInternal(ExecutionContext &context, DataChunk &chunk,
                                                           OperatorSourceInput &input) const {
	if (!children.empty()) {
		auto &gsource = input.global_state.Cast<RegisterExternalResourcesSourceState>();
		if (!gsource.done) {
			auto &gsink = sink_state->Cast<RegisterExternalResourcesSinkState>();
			gsource.result = make_uniq<ColumnDataCollection>(context.client, types);
			RegisterExternalResourcesFromRows(context.client, gsink.rows, *gsource.result);
			gsource.result->InitializeScan(gsource.scan);
			gsource.total_rows.store(gsource.result->Count(), std::memory_order_relaxed);
			gsource.done = true;
		}
		gsource.result->Scan(gsource.scan, chunk);
		gsource.returned_rows.fetch_add(chunk.size(), std::memory_order_relaxed);
		return chunk.size() == 0 ? SourceResultType::FINISHED : SourceResultType::HAVE_MORE_OUTPUT;
	}

	// One row: status, name, type, handle.
	string status;
	ExternalResource record;
	switch (data.operation) {
	case ExternalResourceOperation::CREATE:
		record = CreateExternalResource(context.client, data);
		status = STATUS_CREATED;
		break;
	case ExternalResourceOperation::REGISTER: {
		auto handle = data.handle;
		status = RecordExternalResource(context.client, data.name, data.type, handle, Value(LogicalType::BOOLEAN));
		record.name = data.name;
		record.type = data.type;
		record.handle = std::move(handle);
		break;
	}
	case ExternalResourceOperation::DESTROY:
		record = DestroyExternalResource(context.client, data, status);
		break;
	default:
		throw InternalException("Unsupported operation in PhysicalExternalResource");
	}
	chunk.data[0].Append(Value(status));
	chunk.data[1].Append(Value(record.name));
	chunk.data[2].Append(Value(record.type));
	chunk.data[3].Append(record.handle);
	chunk.CheckCardinality(1);
	auto &gsource = input.global_state.Cast<RegisterExternalResourcesSourceState>();
	gsource.total_rows.store(1, std::memory_order_relaxed);
	gsource.returned_rows.store(1, std::memory_order_relaxed);
	return SourceResultType::FINISHED;
}

ProgressData PhysicalExternalResource::GetProgress(ClientContext &context, GlobalSourceState &gstate) const {
	auto &state = gstate.Cast<RegisterExternalResourcesSourceState>();
	ProgressData progress;
	auto total = state.total_rows.load(std::memory_order_relaxed);
	progress.total = static_cast<double>(MaxValue<idx_t>(total, 1));
	progress.done = static_cast<double>(state.returned_rows.load(std::memory_order_relaxed));
	return progress;
}

} // namespace duckdb
