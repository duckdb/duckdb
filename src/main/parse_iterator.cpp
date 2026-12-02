#include "duckdb/main/parse_iterator.hpp"
#include "duckdb/main/database.hpp"

#include "duckdb/main/client_context.hpp"
#include "duckdb/main/extension_callback_manager.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/parser/parser_extension.hpp"
#include "duckdb/parser/token_iterator.hpp"
#include "duckdb/parser/peg/matcher.hpp"
#include "duckdb/parser/peg/compiled_grammar.hpp"
#include "duckdb/parser/peg/tokenizer/parser_tokenizer.hpp"
#include "duckdb/parser/sql_statement.hpp"
#include "duckdb/parser/statement/create_statement.hpp"
#include "duckdb/parser/parsed_data/create_info.hpp"
#include "duckdb/parser/parsed_data/create_table_info.hpp"
#include "duckdb/parser/parsed_data/create_view_info.hpp"
#include "duckdb/parser/peg/syntax_error.hpp"
#include "duckdb/parser/parsed_expression_iterator.hpp"
#include "duckdb/parser/expression/columnref_expression.hpp"
#include "duckdb/parser/expression/subquery_expression.hpp"
#include "duckdb/parser/query_node/recursive_cte_node.hpp"
#include "duckdb/parser/query_node/select_node.hpp"
#include "duckdb/parser/query_node/set_operation_node.hpp"
#include "duckdb/parser/statement/select_statement.hpp"
#include "duckdb/parser/tableref/basetableref.hpp"
#include "duckdb/parser/tableref/joinref.hpp"
#include "duckdb/parser/tableref/subqueryref.hpp"
#include "duckdb/parser/result_modifier.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_search_path.hpp"
#include "duckdb/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/main/client_data.hpp"
#include "duckdb/common/case_insensitive_map.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/unordered_set.hpp"

namespace duckdb {

ParseIterator::ParseIterator(ClientContext &context_p, const string &sql_p, bool apply_invalidation_policy_p,
                             optional_ptr<ClientContextLock> held_lock_p)
    : context(context_p), apply_invalidation_policy(apply_invalidation_policy_p), held_lock(held_lock_p) {
	try {
		sql = Parser::NormalizeSQLString(sql_p);
	} catch (std::exception &ex) {
		ApplyInvalidationPolicy(ErrorData(ex));
		throw;
	}
}

void ParseIterator::ApplyInvalidationPolicy(const ErrorData &error) {
	if (!apply_invalidation_policy) {
		return;
	}
	if (held_lock) {
		context.ApplyInvalidationPolicy(error);
		return;
	}
	// Parsing itself can run without the context lock, but the transaction state must not change underneath us
	auto lock = context.LockContext();
	context.ApplyInvalidationPolicy(error);
}

namespace {

//! What the names of a repaired statement refer to (see ConfirmSyntaxRepair). The statement is one the user sent and
//! it is walked with the context lock held, so the walk is bounded: every expression, table and query is visited once,
//! and a statement that is larger or nested deeper than the limits is not confirmed.
class RepairedStatementNames {
public:
	//! The most expressions, tables and queries that are looked at, over the walk and the lookups after it
	static constexpr idx_t MAX_VISITS = 100000;
	//! How deep expressions and queries can be nested
	static constexpr idx_t MAX_DEPTH = 1000;

	//! The tables one query can name: those of its FROM clause. A query also sees the tables of the queries around it
	//! (`parent`), and the columns of the queries in its FROM clause and of the branches of a set operation
	//! (`derived`) - never those of a subquery in one of its expressions.
	struct Scope {
		optional_idx parent;
		vector<idx_t> tables;
		vector<idx_t> derived;
	};
	//! A column reference whose name is one of the names to confirm
	struct ColumnUse {
		string name;
		string qualifier;
		idx_t scope;
	};

	explicit RepairedStatementNames(const vector<string> &names_p) : names(names_p) {
	}

	//! Names of column references, table qualifiers of column references and referenced tables
	case_insensitive_set_t columns;
	case_insensitive_set_t qualifiers;
	vector<reference<BaseTableRef>> tables;
	//! Names the statement itself defines: aliases and common table expressions
	case_insensitive_set_t defined;
	vector<Scope> scopes;
	vector<ColumnUse> uses;
	//! The query of each common table expression
	case_insensitive_map_t<idx_t> cte_scopes;
	//! The statement is too large or nested too deep to be confirmed
	bool exceeded = false;

	void Visit(QueryNode &node) {
		VisitNode(node, optional_idx());
	}

	//! The table entry of a referenced table, looked up once
	optional_ptr<TableCatalogEntry> Lookup(ClientContext &context, idx_t table);

	//! The table that the column of a reference comes from: a table its query can name that has the column
	optional_ptr<TableCatalogEntry> FindOwner(ClientContext &context, const ColumnUse &use);

private:
	//! Counts a visit; false if the statement is over the limits
	bool Enter() {
		if (exceeded || visits >= MAX_VISITS || depth >= MAX_DEPTH) {
			exceeded = true;
			return false;
		}
		visits++;
		depth++;
		return true;
	}
	void Leave() {
		depth--;
	}
	//! Counts a lookup; false if the statement is over the limits
	bool Count() {
		if (exceeded || visits >= MAX_VISITS) {
			exceeded = true;
			return false;
		}
		visits++;
		return true;
	}

	bool IsName(const string &name) const {
		for (auto &entry : names) {
			if (StringUtil::CIEquals(entry, name)) {
				return true;
			}
		}
		return false;
	}

	idx_t NewScope(optional_idx parent) {
		Scope scope;
		scope.parent = parent;
		scopes.push_back(std::move(scope));
		return scopes.size() - 1;
	}

	void VisitExpression(ParsedExpression &expr, idx_t scope) {
		if (!Enter()) {
			return;
		}
		if (expr.HasAlias()) {
			defined.insert(expr.GetAlias().GetIdentifierName());
		}
		if (expr.GetExpressionClass() == ExpressionClass::COLUMN_REF) {
			auto &column_names = expr.Cast<ColumnRefExpression>().ColumnNames();
			auto &column = column_names.back().GetIdentifierName();
			columns.insert(column);
			for (idx_t i = 0; i + 1 < column_names.size(); i++) {
				qualifiers.insert(column_names[i].GetIdentifierName());
			}
			if (IsName(column)) {
				ColumnUse use;
				use.name = column;
				if (column_names.size() > 1) {
					use.qualifier = column_names[column_names.size() - 2].GetIdentifierName();
				}
				use.scope = scope;
				uses.push_back(std::move(use));
			}
		}
		if (expr.GetExpressionClass() == ExpressionClass::SUBQUERY) {
			auto &subquery = expr.Cast<SubqueryExpression>();
			if (subquery.Subquery() && subquery.Subquery()->node) {
				// a subquery sees the tables of the query it is in; its own tables are not visible outside of it
				VisitNode(*subquery.Subquery()->node, scope);
			}
		}
		ParsedExpressionIterator::EnumerateChildren(expr,
		                                            [&](ParsedExpression &child) { VisitExpression(child, scope); });
		Leave();
	}

	//! A table reference that is not looked into any further
	void RecordTableRef(TableRef &ref, idx_t scope) {
		if (!ref.alias.empty()) {
			defined.insert(ref.alias.GetIdentifierName());
		}
		if (ref.type == TableReferenceType::BASE_TABLE) {
			tables.push_back(ref.Cast<BaseTableRef>());
			scopes[scope].tables.push_back(tables.size() - 1);
		}
	}

	void VisitTableRef(TableRef &ref, idx_t scope) {
		if (!Enter()) {
			return;
		}
		auto visit_expression = [&](unique_ptr<ParsedExpression> &child) {
			if (child) {
				VisitExpression(*child, scope);
			}
		};
		switch (ref.type) {
		case TableReferenceType::JOIN: {
			auto &join = ref.Cast<JoinRef>();
			RecordTableRef(ref, scope);
			if (join.left) {
				VisitTableRef(*join.left, scope);
			}
			if (join.right) {
				VisitTableRef(*join.right, scope);
			}
			visit_expression(join.condition);
			for (auto &column : join.duplicate_eliminated_columns) {
				visit_expression(column);
			}
			visit_expression(join.ranking_expression);
			break;
		}
		case TableReferenceType::SUBQUERY: {
			auto &subquery = ref.Cast<SubqueryRef>();
			RecordTableRef(ref, scope);
			if (subquery.subquery && subquery.subquery->node) {
				// the columns of a query in the FROM clause are columns of this query
				auto derived = VisitNode(*subquery.subquery->node, scope);
				if (derived.IsValid()) {
					scopes[scope].derived.push_back(derived.GetIndex());
				}
			}
			break;
		}
		default:
			// a table, a table function, a list of values, ...: their expressions belong to this query
			ParsedExpressionIterator::EnumerateTableRefChildren(ref, visit_expression,
			                                                    [&](TableRef &child) { RecordTableRef(child, scope); });
			break;
		}
		Leave();
	}

	//! Visits a query that is nested in the query of `parent`; returns its scope
	optional_idx VisitNode(QueryNode &node, optional_idx parent) {
		if (!Enter()) {
			return optional_idx();
		}
		const idx_t scope = NewScope(parent);
		auto visit_expression = [&](unique_ptr<ParsedExpression> &child) {
			if (child) {
				VisitExpression(*child, scope);
			}
		};
		auto visit_branch = [&](unique_ptr<QueryNode> &branch) {
			if (!branch) {
				return;
			}
			// ORDER BY of a set operation names the columns of its branches
			auto derived = VisitNode(*branch, parent);
			if (derived.IsValid()) {
				scopes[scope].derived.push_back(derived.GetIndex());
			}
		};
		bool walked = false;
		switch (node.type) {
		case QueryNodeType::SELECT_NODE: {
			auto &select = node.Cast<SelectNode>();
			if (select.from_table) {
				VisitTableRef(*select.from_table, scope);
			}
			for (auto &expr : select.select_list) {
				visit_expression(expr);
			}
			visit_expression(select.where_clause);
			for (auto &expr : select.groups.group_expressions) {
				visit_expression(expr);
			}
			visit_expression(select.having);
			visit_expression(select.qualify);
			break;
		}
		case QueryNodeType::SET_OPERATION_NODE:
			for (auto &child : node.Cast<SetOperationNode>().children) {
				visit_branch(child);
			}
			break;
		case QueryNodeType::RECURSIVE_CTE_NODE: {
			auto &recursive = node.Cast<RecursiveCTENode>();
			visit_branch(recursive.left);
			visit_branch(recursive.right);
			break;
		}
		default:
			// a statement that changes data, used as a query: everything it names is taken as one query
			ParsedExpressionIterator::EnumerateQueryNodeChildren(
			    node, visit_expression, [&](TableRef &child) { RecordTableRef(child, scope); });
			walked = true;
			break;
		}
		if (!walked) {
			ParsedExpressionIterator::EnumerateQueryNodeModifiers(node, visit_expression);
		}
		for (auto &cte : node.cte_map.map) {
			defined.insert(cte.first.GetIdentifierName());
			if (walked || !cte.second->query_node) {
				continue;
			}
			// the query of a common table expression does not see the tables of the query that uses it
			auto cte_scope = VisitNode(*cte.second->query_node, parent);
			if (cte_scope.IsValid()) {
				cte_scopes[cte.first.GetIdentifierName()] = cte_scope.GetIndex();
			}
		}
		Leave();
		return scope;
	}

	//! The table that has the column among the tables of `scope` and of the queries its columns come from
	optional_ptr<TableCatalogEntry> FindOwnerInScope(ClientContext &context, const string &name,
	                                                 const string &qualifier, idx_t scope, bool &qualifier_found,
	                                                 unordered_set<idx_t> &seen);

private:
	const vector<string> &names;
	idx_t visits = 0;
	idx_t depth = 0;
	//! Per table: the entry that was found, once it was looked up
	vector<optional_ptr<TableCatalogEntry>> entries;
	vector<bool> looked_up;
};

//! The table entry a table reference names, looked up in the catalogs that answer from memory only. Nothing is
//! bound, no replacement scan runs and no extension is loaded.
optional_ptr<TableCatalogEntry> LookupLocalTable(ClientContext &context, BaseTableRef &ref) {
	struct Candidate {
		Identifier catalog;
		Identifier schema;
		//! The schema is the default schema of the catalog
		bool default_schema;
	};
	vector<Candidate> candidates;
	auto &name = ref.GetQualifiedName();
	if (!name.Catalog().empty()) {
		candidates.push_back({name.Catalog(), name.Schema(), false});
	} else if (!name.Schema().empty()) {
		// schema.table: the schema is looked up directly in each catalog of the search path, whether or not the
		// search path has that schema. The name in front of the table can also be a catalog.
		for (auto &entry : ClientData::Get(context).catalog_search_path->Get()) {
			bool known = false;
			for (auto &candidate : candidates) {
				known = known || StringUtil::CIEquals(candidate.catalog.GetIdentifierName(),
				                                      entry.GetCatalog().GetIdentifierName());
			}
			if (!known) {
				candidates.push_back({entry.GetCatalog(), name.Schema(), false});
			}
		}
		candidates.push_back({name.Schema(), Identifier(), true});
	} else {
		for (auto &entry : ClientData::Get(context).catalog_search_path->Get()) {
			candidates.push_back({entry.GetCatalog(), entry.GetSchema(), false});
		}
	}
	for (auto &candidate : candidates) {
		auto catalog = Catalog::GetCatalogEntry(context, candidate.catalog);
		if (!catalog || !catalog->IsDuckCatalog()) {
			// only DuckDB's own catalogs are known to answer without leaving the process
			continue;
		}
		auto schema_name = candidate.schema;
		if (candidate.default_schema) {
			auto default_schema = catalog->GetDefaultSchema();
			schema_name = default_schema ? *default_schema : Identifier(DEFAULT_SCHEMA);
		}
		auto transaction = catalog->GetCatalogTransaction(context);
		auto schema = catalog->GetSchema(transaction, schema_name, OnEntryNotFound::RETURN_NULL);
		if (!schema) {
			continue;
		}
		auto entry = schema->GetEntry(transaction, CatalogType::TABLE_ENTRY, ref.Table());
		if (entry && entry->type == CatalogType::TABLE_ENTRY) {
			return &entry->Cast<TableCatalogEntry>();
		}
	}
	return nullptr;
}

optional_ptr<TableCatalogEntry> RepairedStatementNames::Lookup(ClientContext &context, idx_t table) {
	if (entries.size() < tables.size()) {
		entries.resize(tables.size());
		looked_up.resize(tables.size(), false);
	}
	if (!looked_up[table]) {
		looked_up[table] = true;
		entries[table] = LookupLocalTable(context, tables[table].get());
	}
	return entries[table];
}

optional_ptr<TableCatalogEntry> RepairedStatementNames::FindOwnerInScope(ClientContext &context, const string &name,
                                                                         const string &qualifier, idx_t scope,
                                                                         bool &qualifier_found,
                                                                         unordered_set<idx_t> &seen) {
	if (!seen.insert(scope).second || !Enter()) {
		return nullptr;
	}
	auto is_qualifier = [&](BaseTableRef &ref) {
		auto &ref_name = ref.alias.empty() ? ref.Table() : ref.alias;
		return StringUtil::CIEquals(ref_name.GetIdentifierName(), qualifier);
	};
	// With a qualifier (t.name) only the table of that name counts, if this query has one. A qualifier that names a
	// query in the FROM clause leaves the tables of that query.
	bool restricted = false;
	for (idx_t i = 0; i < scopes[scope].tables.size() && !qualifier.empty() && !restricted; i++) {
		restricted = is_qualifier(tables[scopes[scope].tables[i]].get());
	}
	qualifier_found = qualifier_found || restricted;
	optional_ptr<TableCatalogEntry> owner;
	for (auto index : scopes[scope].tables) {
		auto &ref = tables[index].get();
		if (restricted && !is_qualifier(ref)) {
			continue;
		}
		if (!Count()) {
			break;
		}
		auto table = Lookup(context, index);
		if (table) {
			if (table->ColumnExists(Identifier(name))) {
				owner = table;
				break;
			}
			continue;
		}
		// not a table of the catalog: it can be a common table expression, whose columns come from its query
		auto &qualified_name = ref.GetQualifiedName();
		auto cte = cte_scopes.find(ref.Table().GetIdentifierName());
		if (qualified_name.Catalog().empty() && qualified_name.Schema().empty() && cte != cte_scopes.end()) {
			bool unused = false;
			owner = FindOwnerInScope(context, name, string(), cte->second, unused, seen);
			if (owner) {
				break;
			}
		}
	}
	for (idx_t i = 0; i < scopes[scope].derived.size() && !owner && !restricted; i++) {
		bool unused = false;
		owner = FindOwnerInScope(context, name, string(), scopes[scope].derived[i], unused, seen);
	}
	Leave();
	return owner;
}

optional_ptr<TableCatalogEntry> RepairedStatementNames::FindOwner(ClientContext &context, const ColumnUse &use) {
	// the query of the reference first, then the queries around it: a query can name the tables of the queries it is
	// nested in, and never those of a query nested in one of its expressions
	unordered_set<idx_t> seen;
	optional_idx scope = use.scope;
	while (scope.IsValid() && !exceeded) {
		bool qualifier_found = false;
		auto owner = FindOwnerInScope(context, use.name, use.qualifier, scope.GetIndex(), qualifier_found, seen);
		if (owner || qualifier_found) {
			return owner;
		}
		scope = scopes[scope.GetIndex()].parent;
	}
	return nullptr;
}

//! Decides whether the repair attached to a syntax error holds up. On true `annotation` describes what was found.
bool ConfirmQuotedNames(ClientContext &context, const ParserOptions &options, const string &repaired_statement,
                        const vector<string> &names, const vector<string> &other_keywords, string &annotation) {
	Parser parser(options);
	parser.ParseQuery(repaired_statement);
	if (parser.statements.size() != 1) {
		return false;
	}
	auto &statement = *parser.statements[0];
	optional_ptr<QueryNode> node;
	switch (statement.type) {
	case StatementType::SELECT_STATEMENT:
		node = statement.Cast<SelectStatement>().node.get();
		break;
	case StatementType::CREATE_STATEMENT: {
		// a new table or view: its own names are definitions, a query it is created from is checked
		auto &info = *statement.Cast<CreateStatement>().info;
		if (info.type == CatalogType::TABLE_ENTRY && info.Cast<CreateTableInfo>().query) {
			node = info.Cast<CreateTableInfo>().query->node.get();
		} else if (info.type == CatalogType::VIEW_ENTRY && info.Cast<CreateViewInfo>().query) {
			node = info.Cast<CreateViewInfo>().query->node.get();
		}
		if (!node) {
			return true;
		}
		break;
	}
	default:
		// other statements name the columns they write or change: nothing to look up
		return true;
	}
	RepairedStatementNames found(names);
	found.Visit(*node);
	if (found.exceeded) {
		return false;
	}
	// A keyword that was left alone but is a column of a referenced table as well may be a name too: the repaired
	// statement would run and mean something else.
	for (auto &keyword : other_keywords) {
		for (idx_t i = 0; i < found.tables.size(); i++) {
			auto table = found.Lookup(context, i);
			if (table && table->ColumnExists(Identifier(keyword))) {
				return false;
			}
		}
	}
	vector<string> annotations;
	for (auto &name : names) {
		bool referenced = false;
		if (found.columns.count(name)) {
			referenced = true;
			// every reference has to find the column in a table that its own query can name
			optional_ptr<TableCatalogEntry> owner;
			for (auto &use : found.uses) {
				if (!StringUtil::CIEquals(use.name, name)) {
					continue;
				}
				auto use_owner = found.FindOwner(context, use);
				if (!use_owner) {
					return false;
				}
				if (!owner) {
					owner = use_owner;
				}
			}
			if (!owner) {
				return false;
			}
			annotations.push_back("\"" + name + "\" is a column of \"" + owner->name.GetIdentifierName() + "\"");
		}
		bool is_table = false;
		for (idx_t i = 0; i < found.tables.size(); i++) {
			auto &ref = found.tables[i].get();
			if (!StringUtil::CIEquals(ref.Table().GetIdentifierName(), name)) {
				continue;
			}
			referenced = true;
			is_table = true;
			if (found.defined.count(name)) {
				// a common table expression of the statement
				break;
			}
			if (!found.Lookup(context, i)) {
				return false;
			}
			annotations.push_back("\"" + name + "\" is a table");
			break;
		}
		if (!is_table && found.qualifiers.count(name)) {
			// qualifies a column: it has to name a table or an alias of the statement
			referenced = true;
			if (!found.defined.count(name)) {
				return false;
			}
		}
		if (!referenced && !found.defined.count(name)) {
			// neither a reference nor a name the statement defines (a type, a window, ...)
			return false;
		}
	}
	if (found.exceeded) {
		return false;
	}
	annotation = StringUtil::Join(annotations, ", ");
	return true;
}

} // namespace

bool ParseIterator::ConfirmSyntaxRepair(const ErrorData &error, unordered_map<string, string> &extra_info,
                                        string &message) {
	extra_info = error.ExtraInfo();
	auto kind = extra_info.find(SyntaxRepair::KIND);
	if (kind == extra_info.end()) {
		return false;
	}
	message = error.RawMessage();
	auto repaired_statement = extra_info[SyntaxRepair::STATEMENT];
	vector<string> names;
	for (auto &name : StringUtil::Split(extra_info[SyntaxRepair::NAMES], ',')) {
		if (std::find(names.begin(), names.end(), name) == names.end()) {
			names.push_back(name);
		}
	}
	auto other_keywords = StringUtil::Split(extra_info[SyntaxRepair::OTHER_KEYWORDS], ',');
	string fallback_suggested;
	auto fallback_suggested_entry = extra_info.find(SyntaxRepair::FALLBACK_SUGGESTED_STATEMENTS);
	if (fallback_suggested_entry != extra_info.end()) {
		fallback_suggested = fallback_suggested_entry->second;
		extra_info.erase(fallback_suggested_entry);
	}
	auto fallback_message = extra_info[SyntaxRepair::FALLBACK_MESSAGE];
	auto fallback_offset = extra_info[SyntaxRepair::FALLBACK_OFFSET];
	auto fallback_length = extra_info[SyntaxRepair::FALLBACK_LENGTH];
	for (auto key : {SyntaxRepair::KIND, SyntaxRepair::NAMES, SyntaxRepair::OTHER_KEYWORDS, SyntaxRepair::STATEMENT,
	                 SyntaxRepair::FALLBACK_MESSAGE, SyntaxRepair::FALLBACK_OFFSET, SyntaxRepair::FALLBACK_LENGTH}) {
		extra_info.erase(key);
	}
	bool confirmed = false;
	string annotation;
	try {
		auto confirm = [&]() {
			confirmed = ConfirmQuotedNames(context, context.GetParserOptions(), repaired_statement, names,
			                               other_keywords, annotation);
		};
		if (held_lock) {
			context.RunFunctionInTransactionInternal(*held_lock, confirm, false);
		} else {
			context.RunFunctionInTransaction(confirm, false);
		}
	} catch (std::exception &) { // NOLINT
		// the repaired statement could not be checked: the repair stays unconfirmed
		confirmed = false;
	}
	if (confirmed) {
		if (!annotation.empty()) {
			message += " (" + annotation + ")";
		}
		return true;
	}
	message = fallback_message;
	// the suggested statements are those of the error that is reported
	extra_info.erase(SyntaxRepair::SUGGESTED_STATEMENTS);
	extra_info.erase(SyntaxRepair::SUGGESTION_VERIFIED);
	if (!fallback_suggested.empty()) {
		extra_info[SyntaxRepair::SUGGESTED_STATEMENTS] = fallback_suggested;
		extra_info[SyntaxRepair::SUGGESTION_VERIFIED] = "parse";
	}
	Exception::SetQueryLocation(QueryLocation(std::stoull(fallback_offset), std::stoull(fallback_length)), extra_info);
	return true;
}

ParseIterator::~ParseIterator() = default;

ParseIterator::ParseIterator(ParseIterator &&) noexcept = default;

ClientContext &ParseIterator::GetClientContext() {
	return context;
}

bool ParseIterator::Peek() {
	// Already buffered from a prior Peek — just report it.
	if (current_statement) {
		return true;
	}
	if (exhausted) {
		return false;
	}
	try {
		return PeekInternal();
	} catch (std::exception &ex) {
		// Retrying would parse the failing statement again, and apply the policy again to whatever transaction is
		// active by then
		exhausted = true;
		ErrorData error(ex);
		// a syntax error can carry a repair that only the catalog can judge: settle it before it is reported
		unordered_map<string, string> extra_info;
		string message;
		if (error.Type() == ExceptionType::PARSER && ConfirmSyntaxRepair(error, extra_info, message)) {
			ApplyInvalidationPolicy(ErrorData(ParserException(extra_info, message)));
			throw ParserException(extra_info, message);
		}
		// Rendering the error for display is left to the caller, since some render errors themselves
		ApplyInvalidationPolicy(error);
		throw;
	}
}

bool ParseIterator::PeekInternal() {
	auto &client_context = context;
	auto options = client_context.GetParserOptions();
	// On the very first Peek, give `parser_override` extensions a chance to claim the whole
	// query. If one does, we yield its statements one at a time and skip the PEG path entirely.
	if (!override_resolved) {
		override_resolved = true;
		if (options.extensions) {
			bool has_strict_extension_error = false;
			ErrorData last_strict_extension_error;
			for (auto &ext : options.extensions->ParserExtensions()) {
				if (!ext.parser_override) {
					continue;
				}
				if (options.parser_override_setting == AllowParserOverride::DEFAULT_OVERRIDE) {
					continue;
				}
				auto result = ext.parser_override(ext.parser_info.get(), sql, options);
				if (result.type == ParserExtensionResultType::PARSE_SUCCESSFUL) {
					overridden_statements = make_uniq<vector<unique_ptr<SQLStatement>>>(std::move(result.statements));
					break;
				}
				if (options.parser_override_setting == AllowParserOverride::STRICT_OVERRIDE) {
					if (result.type == ParserExtensionResultType::DISPLAY_EXTENSION_ERROR) {
						has_strict_extension_error = true;
						last_strict_extension_error = std::move(result.error);
					} else {
						has_strict_extension_error = false;
					}
					continue;
				}
			}
			if (!overridden_statements && options.parser_override_setting == AllowParserOverride::STRICT_OVERRIDE &&
			    has_strict_extension_error) {
				last_strict_extension_error.Throw();
			}
		}
	}
	if (overridden_statements) {
		if (override_cursor >= overridden_statements->size()) {
			exhausted = true;
			return false;
		}
		current_statement = std::move((*overridden_statements)[override_cursor++]);
		return true;
	}
	// parser options can change between statements of the same input (SET statements such as
	// integer_division or active_grammar_extensions), so each statement gets a parser with fresh options
	// a syntax error of this parser is settled in Peek before it is reported
	options.confirm_syntax_repairs = true;
	Parser parser(options);
	EnsureTokenized();
	// Walk the token cursor through the cached `tokens`, calling Parser::ParseTopLevelStatement
	// repeatedly. A nullptr return with cursor advanced means a separator-only TopLevelStatement
	// (e.g. between statements or trailing ';'s); we loop past it. A nullptr return with cursor
	// at end means the input is exhausted.
	while (true) {
		if (token_iterator->AtEnd()) {
			exhausted = true;
			return false;
		}
		auto stmt = parser.ParseTopLevelStatement(*token_iterator, sql);
		// ParseTopLevelStatement doesn't populate stmt->query (it operates on tokens, not the
		// source string). Mirror Parser::ParseQuery's slicing: a statement's text starts where the
		// previous one ended and runs through its own terminators, so comments before a statement
		// belong to it; the last statement runs to the end of the input.
		idx_t stmt_start = next_statement_offset;
		idx_t stmt_end = token_iterator->AtEnd() ? sql.size() : token_iterator->ConsumedEndOffset();
		next_statement_offset = stmt_end;
		if (stmt) {
			stmt->query = sql.substr(stmt_start, stmt_end - stmt_start);
			stmt->stmt_location = QueryLocation(0, stmt->query.size());
			if (stmt->type == StatementType::CREATE_STATEMENT) {
				auto &create = stmt->Cast<CreateStatement>();
				create.info->sql = stmt->query;
			}
			current_statement = std::move(stmt);
			return true;
		}
		if (token_iterator->AtEnd()) {
			exhausted = true;
			return false;
		}
		// separator-only TLS in the middle of the input — loop and try the next.
	}
}

void ParseIterator::EnsureTokenized() {
	if (!token_iterator) {
		// Tokenize the full input once. Subsequent Peek/HasMore calls walk through the iterator;
		// we never re-tokenize. Tokenization is grammar-free.
		ParserTokenizerBehavior behavior(sql);
		auto compiled_grammar = CompiledGrammar::Get(context);
		auto &tokenizer = compiled_grammar->GetTokenizer();
		tokenizer.TokenizeInput(behavior);
		token_iterator = make_uniq<TokenIterator>(behavior);
	}
}

bool ParseIterator::HasMore() {
	// A statement is already parsed and buffered by a prior Peek.
	if (current_statement) {
		return true;
	}
	if (exhausted) {
		return false;
	}
	// parser_override path: yield remaining overridden statements.
	if (overridden_statements) {
		return override_cursor < overridden_statements->size();
	}
	// PEG path: inspect the remaining tokens without parsing or advancing the committed position.
	EnsureTokenized();
	TokenIterator lookahead(*token_iterator);
	return lookahead.HasMoreStatements();
}

unique_ptr<SQLStatement> ParseIterator::GetStatement() {
	if (!current_statement) {
		return nullptr;
	}
	return std::move(current_statement);
}

} // namespace duckdb
