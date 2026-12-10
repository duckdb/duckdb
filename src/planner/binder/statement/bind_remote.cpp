#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry.hpp"
#include "duckdb/main/database_manager.hpp"
#include "duckdb/optimizer/optimizer.hpp"
#include "duckdb/planner/remote_bind_analyzer.hpp"
#include "duckdb/parser/statement/explain_statement.hpp"
#include "duckdb/parser/statement/select_statement.hpp"
#include "duckdb/parser/tableref/basetableref.hpp"
#include "duckdb/planner/binder.hpp"

namespace duckdb {

//===--------------------------------------------------------------------===//
// Entry points
//===--------------------------------------------------------------------===//
static bool CanBindRemotely(const SQLStatement &statement) {
	switch (statement.type) {
	case StatementType::SELECT_STATEMENT:
	case StatementType::INSERT_STATEMENT:
	case StatementType::DELETE_STATEMENT:
	case StatementType::UPDATE_STATEMENT:
	case StatementType::MERGE_INTO_STATEMENT:
	case StatementType::CREATE_STATEMENT:
	case StatementType::DROP_STATEMENT:
	case StatementType::ALTER_STATEMENT:
	case StatementType::EXPLAIN_STATEMENT:
		return true;
	default:
		return false;
	}
}

void Binder::EnableRemoteBinding(const SQLStatement &statement) {
	// without remote catalogs there is nothing to push down. Disabling the optimizers disables the pushdown
	remote_binding_enabled = CanBindRemotely(statement) && DatabaseManager::Get(context).GetRemoteCatalogCount() > 0 &&
	                         !Optimizer::OptimizerDisabled(context, OptimizerType::REMOTE_PUSHDOWN);
}

//===--------------------------------------------------------------------===//
// Table resolution
//===--------------------------------------------------------------------===//
optional_ptr<Catalog> Binder::ResolveRemoteTable(BaseTableRef &ref) {
	try {
		// the same resolution Bind(BaseTableRef) performs
		EntryLookupInfo table_lookup(CatalogType::TABLE_ENTRY, QualifiedName(ref.Table()),
		                             entry_retriever.GetAtClause(), QueryErrorContext(ref.query_location));
		auto bound_name = BindTableName(entry_retriever, ref.GetQualifiedName());
		auto entry = entry_retriever.GetEntry(EntryLookupInfo(table_lookup, bound_name), OnEntryNotFound::RETURN_NULL);
		if (!entry) {
			return nullptr;
		}
		auto &catalog = entry->ParentCatalog();
		if (!catalog.Supports(RemoteCapability::EXECUTE_QUERY_NODE)) {
			return nullptr;
		}
		// the pushed reference keeps only the name and schema that were written, without the catalog
		if (!(entry->name == ref.GetQualifiedName().Name())) {
			// e.g. the default table of a catalog, referenced by the name of the catalog
			return nullptr;
		}
		if (bound_name.Schema().empty()) {
			// the pushed reference names no schema, so the remote resolves it in its default schema
			auto default_schema = catalog.GetDefaultSchema();
			if (!default_schema || !(entry->ParentSchema().name == *default_schema)) {
				return nullptr;
			}
		}
		return catalog;
	} catch (std::exception &) {
		// let the real bind report the error
		return nullptr;
	}
}

//===--------------------------------------------------------------------===//
// Materialization
//===--------------------------------------------------------------------===//
unique_ptr<SQLStatement> Binder::TryRemoteStatement(SQLStatement &statement) {
	RemoteBindAnalyzer analyzer(*this);
	if (statement.type == StatementType::EXPLAIN_STATEMENT) {
		// the explained statement is rewritten in place
		analyzer.Rewrite(statement.Cast<ExplainStatement>().stmt);
		return nullptr;
	}
	// the analyzer walks the statement with its own scopes (CTEs, correlated subqueries, lateral joins) and resolves
	// every table reference through ResolveRemoteTable
	auto result = analyzer.AnalyzeStatement(statement);
	// a fully remote statement becomes "SELECT * FROM <remote query>"
	return analyzer.PushdownStatement(statement, std::move(result));
}

} // namespace duckdb
