//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/catalog/catalog_transaction.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/common.hpp"
#include "duckdb/common/optional_ptr.hpp"
#include "duckdb/transaction/transaction_data.hpp"

namespace duckdb {
class Catalog;
class ClientContext;
class Context;
class DatabaseInstance;
class Transaction;

struct CatalogTransaction {
	CatalogTransaction(Catalog &catalog, ClientContext &context);
	CatalogTransaction(DatabaseInstance &db, transaction_t transaction_id_p, VisibilityBound visibility_bound_p);

	DatabaseInstance &db;
	optional_ptr<ClientContext> context;
	optional_ptr<Transaction> transaction;
	SnapshotView view;
	//! Whether the bound is the catalog's latest commit, read while the catalog set is locked
	bool read_latest_commit = false;

	transaction_t GetTransactionId() const {
		return view.transaction_id;
	}
	bool HasContext() const {
		return context;
	}
	ClientContext &GetContext();

	static CatalogTransaction GetSystemCatalogTransaction(ClientContext &context);
	//! The system transaction of the client of the services, or a read of the latest commit if they do not belong to
	//! a client (see GetLatestCommitRead)
	static CatalogTransaction GetSystemCatalogTransaction(Context &context);
	static CatalogTransaction GetSystemTransaction(DatabaseInstance &db);
	//! Reads what is committed at the time of each access, for readers without a client transaction. It must not
	//! write, and nothing keeps the entries it reads alive: copy them while the catalog set is locked.
	static CatalogTransaction GetLatestCommitRead(DatabaseInstance &db);
};

} // namespace duckdb
