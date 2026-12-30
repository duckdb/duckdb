#include "duckdb.hpp"
#include "duckdb/main/settings/execution.hpp"
#include "duckdb/parallel/task_executor.hpp"
#include "duckdb/parallel/task_scheduler.hpp"

#include <atomic>
#include <cerrno>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <dlfcn.h>
#include <pthread.h>
#include <thread>
#include <unistd.h>

using namespace duckdb;

static std::atomic<int32_t> thread_budget {-1};

// Interpose in this executable so failures also reach std::thread inside the shared library.
extern "C" int
pthread_create(pthread_t *thread, const pthread_attr_t *attributes, void *(*entry)(void *),
               void *argument) noexcept(noexcept(::pthread_create(thread, attributes, entry, argument))) {
	using create_t = int (*)(pthread_t *, const pthread_attr_t *, void *(*)(void *), void *);
	static auto create = reinterpret_cast<create_t>(dlsym(RTLD_NEXT, "pthread_create"));
	auto remaining = thread_budget.load();
	while (remaining >= 0) {
		if (remaining == 0) {
			return EAGAIN;
		}
		if (thread_budget.compare_exchange_weak(remaining, remaining - 1)) {
			break;
		}
	}
	return create(thread, attributes, entry, argument);
}

static void CheckQuery(Connection &connection, const string &sql) {
	auto result = connection.Query(sql);
	if (result->HasError()) {
		throw std::runtime_error(result->GetError());
	}
}

static void CheckSum(Connection &connection, const string &sql) {
	auto result = connection.Query(sql);
	if (result->HasError()) {
		throw std::runtime_error(result->GetError());
	}
	if (result->RowCount() != 1 || result->ColumnCount() != 1 ||
	    result->Collection().GetValue(0, 0) != Value::HUGEINT(4999950000)) {
		throw std::runtime_error("Scan returned an incorrect sum: " + sql);
	}
}

struct CompletionTask : BaseExecutorTask {
	CompletionTask(TaskExecutor &executor, atomic<bool> &done) : BaseExecutorTask(executor), done(done) {
	}
	void ExecuteTask() override {
		done = true;
	}
	atomic<bool> &done;
};

int main() {
	alarm(30);
	char directory[] = "/tmp/duckdb-scheduler-XXXXXX";
	if (!mkdtemp(directory)) {
		return 1;
	}
	const string database = string(directory) + "/test.db";
	const string parquet = string(directory) + "/test.parquet";
	const string csv = string(directory) + "/test.csv";
	try {
		DBConfig config;
		Settings::Set<ThreadsSetting>(config, SetScope::GLOBAL, Value::BIGINT(1));
		Settings::Set<AsyncThreadsSetting>(config, SetScope::GLOBAL, Value::BIGINT(1));
		{
			DuckDB db(database, &config);
			Connection con(db);
			CheckQuery(con, "CREATE TABLE t AS SELECT i, repeat('x', 512) s FROM range(100000) r(i)");
			CheckQuery(con, "COPY t TO '" + parquet + "' (FORMAT parquet)");
			CheckQuery(con, "COPY t TO '" + csv + "' (FORMAT csv)");
		}
		for (int32_t allowed : {0, 1}) {
			DBConfig read_config;
			Settings::Set<ThreadsSetting>(read_config, SetScope::GLOBAL, Value::BIGINT(1));
			Settings::Set<AsyncThreadsSetting>(read_config, SetScope::GLOBAL, Value::BIGINT(4));
			thread_budget = allowed;
			DuckDB db(database, &read_config);
			Connection con(db);
			auto &scheduler = TaskScheduler::GetScheduler(*db.instance);
			if (allowed == 0 && scheduler.NumberOfAsyncThreads() != 0) {
				throw std::runtime_error("Unavailable async workers must report zero");
			}
			if (allowed == 1) {
				TaskExecutor executor(scheduler, TaskSchedulerType::ASYNC);
				atomic<bool> done {false};
				executor.ScheduleTask(make_uniq<CompletionTask>(executor, done));
				const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
				while (!done && std::chrono::steady_clock::now() < deadline) {
					std::this_thread::sleep_for(std::chrono::milliseconds(1));
				}
				const bool background_finished = done;
				executor.WorkOnTasks();
				if (!background_finished || scheduler.NumberOfAsyncThreads() != 1) {
					throw std::runtime_error("The resident worker must survive failed expansion");
				}
			}
			CheckSum(con, "SELECT sum(i) FROM '" + parquet + "'");
			CheckSum(con, "SELECT sum(i) FROM read_csv('" + csv + "')");
			CheckQuery(con, "SET storage_block_prefetch='always_prefetch'");
			CheckSum(con, "SELECT sum(i) FROM t");
			thread_budget = -1;
		}
	} catch (const std::exception &ex) {
		std::fprintf(stderr, "%s\n", ex.what());
		return 1;
	}
	std::remove(csv.c_str());
	std::remove(parquet.c_str());
	std::remove(database.c_str());
	rmdir(directory);
	return 0;
}
