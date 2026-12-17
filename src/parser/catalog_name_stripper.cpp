#include "duckdb/parser/catalog_name_stripper.hpp"

#include "duckdb/common/reference_map.hpp"
#include "duckdb/function/scalar_macro_function.hpp"
#include "duckdb/function/table_macro_function.hpp"
#include "duckdb/parser/expression/cast_expression.hpp"
#include "duckdb/parser/expression/columnref_expression.hpp"
#include "duckdb/parser/expression/function_expression.hpp"
#include "duckdb/parser/expression/subquery_expression.hpp"
#include "duckdb/parser/expression/type_expression.hpp"
#include "duckdb/parser/expression/window_expression.hpp"
#include "duckdb/parser/parsed_data/alter_info.hpp"
#include "duckdb/parser/parsed_data/create_index_info.hpp"
#include "duckdb/parser/parsed_data/create_info.hpp"
#include "duckdb/parser/parsed_data/create_macro_info.hpp"
#include "duckdb/parser/parsed_data/create_schema_info.hpp"
#include "duckdb/parser/parsed_data/create_table_info.hpp"
#include "duckdb/parser/parsed_data/create_type_info.hpp"
#include "duckdb/parser/parsed_data/create_view_info.hpp"
#include "duckdb/parser/parsed_expression_iterator.hpp"
#include "duckdb/parser/query_node/delete_query_node.hpp"
#include "duckdb/parser/query_node/insert_query_node.hpp"
#include "duckdb/parser/query_node/merge_query_node.hpp"
#include "duckdb/parser/query_node/recursive_cte_node.hpp"
#include "duckdb/parser/query_node/trampoline_cte_node.hpp"
#include "duckdb/parser/query_node/update_query_node.hpp"
#include "duckdb/parser/statement/alter_statement.hpp"
#include "duckdb/parser/statement/create_statement.hpp"
#include "duckdb/parser/statement/delete_statement.hpp"
#include "duckdb/parser/statement/drop_statement.hpp"
#include "duckdb/parser/statement/insert_statement.hpp"
#include "duckdb/parser/statement/merge_into_statement.hpp"
#include "duckdb/parser/statement/select_statement.hpp"
#include "duckdb/parser/statement/update_statement.hpp"
#include "duckdb/parser/tableref/basetableref.hpp"

#include <algorithm>

namespace duckdb {

static void StripCatalogFromName(QualifiedName &name, const Identifier &catalog_name) {
	if (name.Catalog() == catalog_name) {
		name.StripCatalog();
	} else if (name.Catalog().empty() && name.Schema() == catalog_name) {
		name = QualifiedName(Identifier(), Identifier(), name.Name());
	}
}

namespace {

//! The CTE qualifiers that resolve at one table reference: frontier.<name> inside the seed or a branch of
//! trampoline <name>, recurring.<name> inside the recursive member of recursive CTE <name>
struct CTEQualifierScope {
	vector<Identifier> frontier;
	vector<Identifier> recurring;

	static bool Contains(const vector<Identifier> &names, const Identifier &name) {
		return std::find(names.begin(), names.end(), name) != names.end();
	}
	//! Whether the two-part schema.name form of this table name is a CTE qualifier in scope
	bool IsQualifier(const Identifier &schema, const Identifier &name) const {
		return (schema == "frontier" && Contains(frontier, name)) ||
		       (schema == "recurring" && Contains(recurring, name));
	}
};

using QualifierScopes = reference_map_t<const TableRef, CTEQualifierScope>;

void EnumerateTableRefs(QueryNode &node, const std::function<void(TableRef &ref)> &callback);

void EnumerateTableRefs(ParsedExpression &expr, const std::function<void(TableRef &ref)> &callback) {
	if (expr.GetExpressionClass() == ExpressionClass::SUBQUERY) {
		EnumerateTableRefs(*expr.Cast<SubqueryExpression>().SubqueryMutable()->node, callback);
	}
	ParsedExpressionIterator::EnumerateChildren(expr,
	                                            [&](ParsedExpression &child) { EnumerateTableRefs(child, callback); });
}

//! Calls back for every table reference of a query node, including those of its subquery expressions
void EnumerateTableRefs(QueryNode &node, const std::function<void(TableRef &ref)> &callback) {
	ParsedExpressionIterator::EnumerateAllQueryNodeChildren(
	    node, [&](unique_ptr<ParsedExpression> &expr) { EnumerateTableRefs(*expr, callback); }, callback,
	    [](QueryNode &) {});
}

//! Mirrors the binder's CTE scopes: recursive CTE <name> binds recurring.<name> while binding its recursive
//! member, trampoline <name> binds frontier.<name> while binding its seed (as a guard) and its branches. Lookups
//! walk the enclosing binders, so the qualifier resolves everywhere below, and nowhere else
void AddQualifierScopes(QueryNode &node, QualifierScopes &scopes) {
	if (node.type == QueryNodeType::RECURSIVE_CTE_NODE) {
		auto &cte = node.Cast<RecursiveCTENode>();
		EnumerateTableRefs(*cte.right, [&](TableRef &ref) { scopes[ref].recurring.push_back(cte.ctename); });
	} else if (node.type == QueryNodeType::TRAMPOLINE_CTE_NODE) {
		auto &cte = node.Cast<TrampolineCTENode>();
		EnumerateTableRefs(*cte.seed, [&](TableRef &ref) { scopes[ref].frontier.push_back(cte.ctename); });
		for (auto &branch : cte.branches) {
			EnumerateTableRefs(*branch, [&](TableRef &ref) { scopes[ref].frontier.push_back(cte.ctename); });
		}
	}
}

//! Strips the catalog from table names, except where the binder would then resolve the name to an in-scope
//! frontier.<name> or recurring.<name> CTE qualifier. Like the binder, only an exactly two-part name is a qualifier
void StripCatalogFromTableName(QualifiedName &name, const Identifier &catalog_name, const CTEQualifierScope &scope) {
	auto is_qualifier = [&](const QualifiedName &candidate) {
		auto &path = candidate.Path();
		return path.size() == 2 && scope.IsQualifier(path[0], path[1]);
	};
	if (is_qualifier(name)) {
		// in a catalog named frontier, frontier.t is still the trampoline frontier
		return;
	}
	auto stripped = name;
	StripCatalogFromName(stripped, catalog_name);
	if (is_qualifier(stripped)) {
		// db.frontier.t reads the table, frontier.t would read the trampoline frontier
		return;
	}
	name = std::move(stripped);
}

struct ScopedCatalogNameStripper {
	const Identifier &catalog_name;
	const QualifierScopes &scopes;

	void StripBaseTable(TableRef &ref) const {
		if (ref.type != TableReferenceType::BASE_TABLE) {
			return;
		}
		auto &base = ref.Cast<BaseTableRef>();
		auto name = base.GetQualifiedName();
		auto entry = scopes.find(ref);
		if (entry == scopes.end()) {
			StripCatalogFromName(name, catalog_name);
		} else {
			StripCatalogFromTableName(name, catalog_name, entry->second);
		}
		base.SetQualifiedName(std::move(name));
	}
	void Strip(ParsedExpression &expr) const;
	void Strip(QueryNode &node) const;
	void Strip(TableRef &ref) const;
};

} // namespace

static void StripUnboundType(LogicalType &type, const Identifier &catalog_name) {
	if (type.id() != LogicalTypeId::UNBOUND) {
		return;
	}
	auto type_expr = UnboundType::GetTypeExpression(type)->Copy();
	CatalogNameStripper::Strip(*type_expr, catalog_name);
	type = LogicalType::UNBOUND(std::move(type_expr));
}

void CatalogNameStripper::StripMacroFunction(MacroFunction &macro, const Identifier &catalog_name) {
	for (auto &type : macro.types) {
		StripUnboundType(type, catalog_name);
	}
	StripUnboundType(macro.return_type, catalog_name);
	for (auto &default_param : macro.default_parameters) {
		Strip(*default_param.second, catalog_name);
	}
	if (macro.type == MacroType::SCALAR_MACRO) {
		Strip(*macro.Cast<ScalarMacroFunction>().expression, catalog_name);
	} else if (macro.type == MacroType::TABLE_MACRO) {
		Strip(*macro.Cast<TableMacroFunction>().query_node, catalog_name);
	}
}

void CatalogNameStripper::Strip(QualifiedName &name, const Identifier &catalog_name) {
	StripCatalogFromName(name, catalog_name);
}

void ScopedCatalogNameStripper::Strip(ParsedExpression &expr) const {
	switch (expr.GetExpressionClass()) {
	case ExpressionClass::COLUMN_REF: {
		auto &col_ref = expr.Cast<ColumnRefExpression>();
		// Strip the catalog prefix from qualified column references, keeping everything after it.
		// Require at least 3 names: a 2-part ref like "rpc.field" is either table.col or struct-column.field -
		// not catalog-qualified - so stripping would be wrong.
		// Only the catalog is dropped: the parser keeps arbitrarily deep refs in a single ColumnRef, so trailing
		// names may be struct fields (catalog.table.s.a.b -> table.s.a.b) and must be preserved.
		if (col_ref.ColumnNames().size() >= 3 && col_ref.ColumnNames()[0] == catalog_name) {
			auto &names = col_ref.ColumnNamesMutable();
			names.erase(names.begin());
		}
		return;
	}
	case ExpressionClass::SUBQUERY: {
		auto &subquery = expr.Cast<SubqueryExpression>();
		Strip(*subquery.SubqueryMutable()->node);
		if (subquery.GetChild()) {
			Strip(*subquery.GetChildMutable());
		}
		return;
	}
	case ExpressionClass::FUNCTION: {
		auto &func = expr.Cast<FunctionExpression>();
		auto name = func.GetQualifiedName();
		// keep the whole schema path, which a nested schema makes longer than one schema
		StripCatalogFromName(name, catalog_name);
		func.SetQualifiedName(std::move(name));
		break;
	}
	case ExpressionClass::WINDOW: {
		auto &window = expr.Cast<WindowExpression>();
		auto name = window.GetQualifiedName();
		StripCatalogFromName(name, catalog_name);
		window.SetQualifiedName(std::move(name));
		break;
	}
	case ExpressionClass::CAST:
		// the cast target is not an expression child, so the children enumeration below only visits the cast value
		Strip(expr.Cast<CastExpression>().TargetTypeMutable());
		break;
	case ExpressionClass::TYPE: {
		auto &type_expr = expr.Cast<TypeExpression>();
		if (type_expr.GetCatalog() == catalog_name) {
			type_expr.SetCatalog("");
		} else if (type_expr.GetCatalog().empty() && type_expr.GetSchema() == catalog_name) {
			type_expr.SetSchema("");
		}
		break;
	}
	default:
		break;
	}
	ParsedExpressionIterator::EnumerateChildren(expr, [&](ParsedExpression &child) { Strip(child); });
}

void ScopedCatalogNameStripper::Strip(TableRef &ref) const {
	ParsedExpressionIterator::EnumerateTableRefChildren(
	    ref, [&](unique_ptr<ParsedExpression> &expr) { Strip(*expr); },
	    [&](TableRef &child) { StripBaseTable(child); });
}

void ScopedCatalogNameStripper::Strip(QueryNode &node) const {
	ParsedExpressionIterator::EnumerateAllQueryNodeChildren(
	    node, [&](unique_ptr<ParsedExpression> &expr) { Strip(*expr); },
	    [&](TableRef &child) { StripBaseTable(child); },
	    [&](QueryNode &child) {
		    if (child.type == QueryNodeType::INSERT_QUERY_NODE) {
			    // the name of the target table is what ToString() serializes - also for an INSERT nested in a CTE
			    StripCatalogFromName(child.Cast<InsertQueryNode>().qualified_name, catalog_name);
		    }
		    for (auto &macro : child.cte_map.macros) {
			    for (auto &function : macro.functions) {
				    CatalogNameStripper::StripMacroFunction(*function, catalog_name);
			    }
		    }
	    });
}

void CatalogNameStripper::Strip(ParsedExpression &expr, const Identifier &catalog_name) {
	QualifierScopes scopes;
	ParsedExpressionIterator::EnumerateQueryNodes(expr, [&](QueryNode &node) { AddQualifierScopes(node, scopes); });
	ScopedCatalogNameStripper {catalog_name, scopes}.Strip(expr);
}

void CatalogNameStripper::Strip(TableRef &ref, const Identifier &catalog_name) {
	QualifierScopes scopes;
	ParsedExpressionIterator::EnumerateQueryNodes(ref, [&](QueryNode &node) { AddQualifierScopes(node, scopes); });
	ScopedCatalogNameStripper {catalog_name, scopes}.Strip(ref);
}

void CatalogNameStripper::Strip(QueryNode &node, const Identifier &catalog_name) {
	QualifierScopes scopes;
	ParsedExpressionIterator::EnumerateQueryNodes(node, [&](QueryNode &child) { AddQualifierScopes(child, scopes); });
	ScopedCatalogNameStripper {catalog_name, scopes}.Strip(node);
}

void CatalogNameStripper::Strip(CreateInfo &info, const Identifier &catalog_name) {
	if (info.type == CatalogType::SCHEMA_ENTRY) {
		// the name is [catalog, parent schemas..., new schema, <empty name>] - the catalog is only ever
		// the leading component, so the two-part fallback must not be applied
		if (info.Cast<CreateSchemaInfo>().SchemaCatalog() == catalog_name) {
			info.StripCatalogQualification();
		}
		return;
	}
	auto name = info.GetQualifiedName();
	StripCatalogFromName(name, catalog_name);
	info.SetQualifiedName(std::move(name));
	// a definition body is shipped verbatim, so any catalog qualifier the user wrote in it still has to go
	switch (info.type) {
	case CatalogType::TABLE_ENTRY: {
		auto &table_info = info.Cast<CreateTableInfo>();
		if (table_info.query) {
			Strip(*table_info.query->node, catalog_name);
		}
		break;
	}
	case CatalogType::VIEW_ENTRY: {
		auto &view_info = info.Cast<CreateViewInfo>();
		if (view_info.query) {
			Strip(*view_info.query->node, catalog_name);
		}
		break;
	}
	case CatalogType::TYPE_ENTRY: {
		auto &type_info = info.Cast<CreateTypeInfo>();
		if (type_info.query && type_info.query->type == StatementType::SELECT_STATEMENT) {
			Strip(*type_info.query->Cast<SelectStatement>().node, catalog_name);
		}
		break;
	}
	case CatalogType::INDEX_ENTRY: {
		auto &index_info = info.Cast<CreateIndexInfo>();
		for (auto &expr : index_info.parsed_expressions) {
			Strip(*expr, catalog_name);
		}
		for (auto &expr : index_info.expressions) {
			Strip(*expr, catalog_name);
		}
		break;
	}
	case CatalogType::MACRO_ENTRY:
	case CatalogType::TABLE_MACRO_ENTRY: {
		auto &macro_info = info.Cast<CreateMacroInfo>();
		for (auto &macro : macro_info.macros) {
			StripMacroFunction(*macro, catalog_name);
		}
		break;
	}
	default:
		break;
	}
}

void CatalogNameStripper::Strip(AlterInfo &info, const Identifier &catalog_name) {
	auto name = info.GetQualifiedName();
	StripCatalogFromName(name, catalog_name);
	info.SetQualifiedName(std::move(name));
}

void CatalogNameStripper::Strip(SQLStatement &statement, const Identifier &catalog_name) {
	switch (statement.type) {
	case StatementType::SELECT_STATEMENT:
		Strip(*statement.Cast<SelectStatement>().node, catalog_name);
		break;
	case StatementType::INSERT_STATEMENT:
		Strip(*statement.Cast<InsertStatement>().node, catalog_name);
		break;
	case StatementType::DELETE_STATEMENT:
		Strip(*statement.Cast<DeleteStatement>().node, catalog_name);
		break;
	case StatementType::UPDATE_STATEMENT:
		Strip(*statement.Cast<UpdateStatement>().node, catalog_name);
		break;
	case StatementType::MERGE_INTO_STATEMENT:
		Strip(*statement.Cast<MergeIntoStatement>().node, catalog_name);
		break;
	case StatementType::CREATE_STATEMENT:
		Strip(*statement.Cast<CreateStatement>().info, catalog_name);
		break;
	case StatementType::DROP_STATEMENT: {
		auto &info = *statement.Cast<DropStatement>().info;
		auto name = info.GetQualifiedName();
		StripCatalogFromName(name, catalog_name);
		info.SetQualifiedName(std::move(name));
		break;
	}
	case StatementType::ALTER_STATEMENT:
		Strip(*statement.Cast<AlterStatement>().info, catalog_name);
		break;
	default:
		break;
	}
}

} // namespace duckdb
