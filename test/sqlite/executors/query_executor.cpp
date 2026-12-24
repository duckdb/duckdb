#include "query_executor.hpp"

#include "sqllogic_test_runner.hpp"
#include "test_config.hpp"

namespace duckdb {

void RegisterBuiltinQueryExecutors(QueryExecutorRegistry &registry);
void RestartEngineDatabasePreservingSession(SQLLogicTestRunner &runner, bool load_extensions);

void QueryExecutor::RestartDatabase(SQLLogicTestRunner &runner, bool load_extensions) {
	if (runner.db && runner.con && runner.db->TryGetEngineDatabase() && runner.con->TryGetEngineConnection()) {
		// every in-process path preserves the session the way the runner historically did
		RestartEngineDatabasePreservingSession(runner, load_extensions);
		return;
	}
	// the generic restart: close and reopen through the runner; session state does not survive
	runner.LoadDatabase(runner.dbpath, load_extensions);
}

QueryExecutorRegistry &QueryExecutorRegistry::Instance() {
	static NoDestructor<QueryExecutorRegistry> registry;
	static NoDestructor<std::once_flag> builtins_registered;
	std::call_once(*builtins_registered, []() { RegisterBuiltinQueryExecutors(*registry); });
	return *registry;
}

void QueryExecutorRegistry::Register(unique_ptr<QueryExecutor> executor) {
	lock_guard<mutex> guard(lock);
	for (auto &entry : executors) {
		if (entry->Name() == executor->Name()) {
			throw InvalidInputException("a query executor named '%s' is already registered", executor->Name());
		}
	}
	executors.push_back(std::move(executor));
}

optional_ptr<QueryExecutor> QueryExecutorRegistry::TryGet(const string &name) {
	lock_guard<mutex> guard(lock);
	for (auto &entry : executors) {
		if (entry->Name() == name) {
			return entry.get();
		}
	}
	return nullptr;
}

bool QueryExecutorRegistry::Remove(const string &name) {
	lock_guard<mutex> guard(lock);
	for (auto entry = executors.begin(); entry != executors.end(); entry++) {
		if ((*entry)->Name() == name) {
			executors.erase(entry);
			return true;
		}
	}
	return false;
}

vector<string> QueryExecutorRegistry::Names() {
	lock_guard<mutex> guard(lock);
	vector<string> names;
	for (auto &entry : executors) {
		names.push_back(entry->Name());
	}
	return names;
}

QueryExecutor &GetSelectedQueryExecutor() {
	auto name = TestConfiguration::Get().GetQueryExecutorName();
	auto executor = QueryExecutorRegistry::Instance().TryGet(name);
	if (!executor) {
		throw std::runtime_error(StringUtil::Format("unknown query executor '%s' (registered: %s)", name,
		                                            StringUtil::Join(QueryExecutorRegistry::Instance().Names(), ", ")));
	}
	return *executor;
}

} // namespace duckdb
