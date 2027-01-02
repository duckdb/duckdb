#include "duckdb/main/client_data.hpp"
#include "duckdb/common/multi_file/multi_file_list.hpp"

#include "duckdb/catalog/catalog_search_path.hpp"
#include "duckdb/common/constants.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/common/random_engine.hpp"
#include "duckdb/common/serializer/buffered_file_writer.hpp"
#include "duckdb/main/attached_database.hpp"
#include "duckdb/main/client_config.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/main/database_manager.hpp"
#include "duckdb/main/query_profiler.hpp"
#include "duckdb/optimizer/expression_rewriter.hpp"

namespace duckdb {

void PreparedStatementMap::Insert(const Identifier &name, shared_ptr<PreparedStatementData> statement) {
	// swapped into the parameter so a replaced entry is destroyed without holding the lock
	lock_guard<mutex> guard(lock);
	statements[name].swap(statement);
}

shared_ptr<PreparedStatementData> PreparedStatementMap::Find(const Identifier &name) const {
	lock_guard<mutex> guard(lock);
	auto entry = statements.find(name);
	if (entry == statements.end()) {
		return nullptr;
	}
	return entry->second;
}

void PreparedStatementMap::Erase(const Identifier &name) {
	// moved out so the entry is destroyed without holding the lock
	shared_ptr<PreparedStatementData> removed;
	{
		lock_guard<mutex> guard(lock);
		auto entry = statements.find(name);
		if (entry == statements.end()) {
			return;
		}
		removed = std::move(entry->second);
		statements.erase(entry);
	}
}

void PreparedStatementMap::Clear() {
	identifier_map_t<shared_ptr<PreparedStatementData>> removed;
	{
		lock_guard<mutex> guard(lock);
		removed = std::move(statements);
		statements.clear();
	}
}

bool PreparedStatementMap::Empty() const {
	lock_guard<mutex> guard(lock);
	return statements.empty();
}

vector<pair<Identifier, shared_ptr<PreparedStatementData>>> PreparedStatementMap::Snapshot() const {
	lock_guard<mutex> guard(lock);
	vector<pair<Identifier, shared_ptr<PreparedStatementData>>> result;
	result.reserve(statements.size());
	for (auto &entry : statements) {
		result.emplace_back(entry.first, entry.second);
	}
	return result;
}

ClientData::ClientData(ClientContext &context) : catalog_search_path(make_uniq<CatalogSearchPath>(context)) {
	auto &db = DatabaseInstance::GetDatabase(context);

	default_database = DatabaseManager::Get(db).GetDefaultDatabase();
	temporary_objects = make_shared_ptr<AttachedDatabase>(db, AttachedDatabaseType::TEMP_DATABASE);
	temporary_objects->oid = DatabaseManager::Get(db).NextOid();
	random_engine = make_uniq<RandomEngine>();

	temporary_objects->Initialize();
}

ClientData::~ClientData() {
	// This needs to be destroyed first because PreparedStatementData holds a PhysicalPlan,
	// and the PhysicalPlan holds objects that might rely on the client file system/buffer manager
	prepared_statements.Clear();
	if (temporary_objects.use_count() == 1) {
		// otherwise a shared transaction still uses it and the last reference closes it
		temporary_objects->Close(DatabaseCloseAction::SKIP_CHECKPOINT);
	}
}

ClientData &ClientData::Get(ClientContext &context) {
	return *context.client_data;
}

const ClientData &ClientData::Get(const ClientContext &context) {
	return *context.client_data;
}

RandomEngine &RandomEngine::Get(ClientContext &context) {
	return *ClientData::Get(context).random_engine;
}

} // namespace duckdb
