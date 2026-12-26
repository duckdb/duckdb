//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/main/client_data.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/case_insensitive_map.hpp"
#include "duckdb/common/common.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/common/once_flag.hpp"

namespace duckdb {

class AttachedDatabase;
class BufferedFileWriter;
class ClientContext;
class CatalogSearchPath;
class ExpressionRewriter;
class FileSystem;
class QueryProfiler;
class PreparedStatementData;
class RandomEngine;

//! The client's prepared statements. Guarded by a lock: PhysicalPrepare and PhysicalDrop run on pipeline worker
//! threads, while ~PreparedStatement can erase its registration from the client thread with that query still in
//! flight (destroying the handle does not end the submitted query).
class PreparedStatementMap {
public:
	void Insert(const Identifier &name, shared_ptr<PreparedStatementData> statement);
	//! Returns the entry, or nullptr when there is none
	shared_ptr<PreparedStatementData> Find(const Identifier &name) const;
	void Erase(const Identifier &name);
	void Clear();
	bool Empty() const;
	//! A copy of the entries, for iteration
	vector<pair<Identifier, shared_ptr<PreparedStatementData>>> Snapshot() const;

private:
	mutable mutex lock;
	identifier_map_t<shared_ptr<PreparedStatementData>> statements;
};

struct ClientData {
public:
	explicit ClientData(ClientContext &context);
	~ClientData();

public:
	//! The set of temporary objects belonging to this client.
	shared_ptr<AttachedDatabase> temporary_objects;
	//! The set of bound prepared statements belonging to this client.
	PreparedStatementMap prepared_statements;

	//! The random generator used by random().
	//! Its seed value can be set by setseed().
	unique_ptr<RandomEngine> random_engine;

	//! The catalog search path.
	unique_ptr<CatalogSearchPath> catalog_search_path;
	//! The instance's default database as it was when this client connected; later DatabaseManager::SetDefaultDatabase
	//! calls only affect new clients. Empty when there was none.
	Identifier default_database;

	//! Owns the default expression rewrite rules, which are stateless and shared by every optimizer run of this client.
	unique_ptr<ExpressionRewriter> default_expression_rewriter;
	OnceFlag default_expression_rewriter_once;

	//! The writer used to log queries, if logging is enabled.
	//! DEPRECATED: Now, queries are written to the generic log.
	unique_ptr<BufferedFileWriter> log_query_writer;

public:
	DUCKDB_API static ClientData &Get(ClientContext &context);
	DUCKDB_API static const ClientData &Get(const ClientContext &context);
};

} // namespace duckdb
