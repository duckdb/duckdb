//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/thread.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#ifndef DUCKDB_NO_THREADS
#include <thread>
#include "duckdb/common/typedefs.hpp"
#include "duckdb/common/string.hpp"

namespace duckdb {
using std::thread;
using thread_id = std::thread::id;

} // namespace duckdb

#else
#include "duckdb/common/typedefs.hpp"
#include "duckdb/common/string.hpp"

namespace duckdb {
using thread_id = uint64_t;
} // namespace duckdb
#endif

#include "duckdb/common/optional_ptr.hpp"

namespace duckdb {

class ClientContext;

struct ThreadUtil {
	static void SleepMs(idx_t ms, optional_ptr<ClientContext> context = nullptr);
	static void SleepMicroSeconds(idx_t micros);
	static thread_id GetThreadId();
	static string GetThreadIdString();
};

} // namespace duckdb
