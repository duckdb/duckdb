#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry.hpp"
#include "duckdb/main/database_manager.hpp"
#include "duckdb/optimizer/optimizer.hpp"
#include "duckdb/planner/remote_bind_analyzer.hpp"
#include "duckdb/parser/query_node/select_node.hpp"
#include "duckdb/parser/statement/explain_statement.hpp"
#include "duckdb/parser/statement/select_statement.hpp"
#include "duckdb/parser/tableref/basetableref.hpp"
#include "duckdb/parser/tableref/joinref.hpp"
#include "duckdb/parser/tableref/subqueryref.hpp"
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
// Lazy binding
//===--------------------------------------------------------------------===//
optional_ptr<Catalog> Binder::ResolveRemoteTable(BaseTableRef &ref) {
	if (GetCTEBinding(BindingAlias(ref.GetQualifiedName().Schema(), ref.Table()))) {
		return nullptr;
	}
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
		return catalog;
	} catch (std::exception &) {
		// let the real bind report the error
		return nullptr;
	}
}

CatalogPushdownResult Binder::BindLazy(RemoteBindAnalyzer &analyzer, unique_ptr<TableRef> &ref_ptr) {
	auto &ref = *ref_ptr;
	CatalogPushdownResult result;
	switch (ref.type) {
	case TableReferenceType::BASE_TABLE: {
		auto catalog = ResolveRemoteTable(ref.Cast<BaseTableRef>());
		result = catalog ? CatalogPushdownResult::RemoteReference(*catalog) : CatalogPushdownResult::Unknown();
		break;
	}
	case TableReferenceType::JOIN: {
		auto &join = ref.Cast<JoinRef>();
		result = RemoteBindAnalyzer::Merge(BindLazy(analyzer, join.left), BindLazy(analyzer, join.right));
		if (join.condition) {
			result = RemoteBindAnalyzer::Merge(std::move(result), analyzer.AnalyzeExpressionTree(join.condition));
		}
		break;
	}
	case TableReferenceType::SUBQUERY:
		result = BindLazy(analyzer, *ref.Cast<SubqueryRef>().subquery->node);
		break;
	case TableReferenceType::EMPTY_FROM:
		result = CatalogPushdownResult::NoCatalogReference();
		break;
	default:
		// table functions, VALUES lists, ...: analyzed by the RemoteBindAnalyzer (which also performs the checks below)
		return analyzer.AnalyzeTableRef(ref_ptr);
	}
	if (result.reference_type == CatalogReferenceType::SINGLE_REMOTE_CATALOG) {
		// the remote catalog can veto the table reference (e.g. DuckDB-specific join types or TABLESAMPLE)
		if (!result.catalog->SupportsPushdown(ref)) {
			return CatalogPushdownResult::Unknown();
		}
	} else if (result.reference_type == CatalogReferenceType::NO_CATALOG_REFERENCED) {
		// record the reference so that a remote catalog can veto it during a later merge
		result.used_table_constructs.push_back(ref);
	}
	return result;
}

CatalogPushdownResult Binder::BindLazy(RemoteBindAnalyzer &analyzer, QueryNode &node) {
	if (node.type != QueryNodeType::SELECT_NODE || !node.cte_map.map.empty()) {
		// CTEs, set operations, DML nodes: analyzed by the RemoteBindAnalyzer
		return analyzer.AnalyzeQueryNode(node);
	}
	auto &select = node.Cast<SelectNode>();
	auto from_result = CatalogPushdownResult::NoCatalogReference();
	if (select.from_table) {
		from_result = BindLazy(analyzer, select.from_table);
	}
	auto result = analyzer.RewriteSelectNode(select, std::move(from_result));
	if (result.reference_type == CatalogReferenceType::SINGLE_REMOTE_CATALOG) {
		if (!result.catalog->SupportsPushdown(node)) {
			return CatalogPushdownResult::Unknown();
		}
	} else if (result.reference_type == CatalogReferenceType::NO_CATALOG_REFERENCED) {
		result.used_nodes.push_back(node);
	}
	return result;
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
	CatalogPushdownResult result;
	if (statement.type == StatementType::SELECT_STATEMENT) {
		result = BindLazy(analyzer, *statement.Cast<SelectStatement>().node);
	} else {
		// DML and DDL statements are analyzed by the RemoteBindAnalyzer
		result = analyzer.AnalyzeStatement(statement);
	}
	// a fully remote statement becomes "SELECT * FROM <remote query>"
	return analyzer.PushdownStatement(statement, std::move(result));
}

} // namespace duckdb
