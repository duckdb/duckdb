#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry.hpp"
#include "duckdb/main/database_manager.hpp"
#include "duckdb/optimizer/optimizer.hpp"
#include "duckdb/planner/remote_bind_analyzer.hpp"
#include "duckdb/parser/statement/explain_statement.hpp"
#include "duckdb/parser/tableref/basetableref.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/tableref/bound_at_clause.hpp"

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
		auto bound_name = BindTableName(entry_retriever, ref.GetQualifiedName());
		auto lookup_entry = [&](optional_ptr<BoundAtClause> entry_at_clause) {
			EntryLookupInfo table_lookup(CatalogType::TABLE_ENTRY, QualifiedName(ref.Table()), entry_at_clause,
			                             QueryErrorContext(ref.query_location));
			return entry_retriever.GetEntry(EntryLookupInfo(table_lookup, bound_name), OnEntryNotFound::RETURN_NULL);
		};
		// binding rewrites the expression in place, while the reference is still pushed as written
		auto at_clause_copy = ref.at_clause ? ref.at_clause->Copy() : nullptr;
		auto at_clause = BindAtClause(at_clause_copy);
		optional_ptr<CatalogEntry> entry;
		try {
			entry = lookup_entry(at_clause ? at_clause.get() : entry_retriever.GetAtClause());
		} catch (std::exception &) {
			if (!at_clause) {
				throw;
			}
		}
		if (!entry && at_clause) {
			// a catalog without local time travel receives the AT clause with the pushed query
			entry = lookup_entry(entry_retriever.GetAtClause());
			if (entry && entry->ParentCatalog().SupportsTimeTravel()) {
				return nullptr;
			}
		}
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
		if (bound_name.Schema().empty() && !IsRemoteDefaultSchema(entry->ParentSchema())) {
			// the pushed reference names no schema, so the remote resolves it in its default schema
			return nullptr;
		}
		return catalog;
	} catch (std::exception &) {
		// let the real bind report the error
		return nullptr;
	}
}

bool Binder::IsRemoteDefaultSchema(SchemaCatalogEntry &schema) {
	auto default_schema = schema.ParentCatalog().GetDefaultSchema();
	// a nested schema named like the default schema is not the default schema
	return default_schema && schema.name == *default_schema && !schema.GetParentSchema();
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
