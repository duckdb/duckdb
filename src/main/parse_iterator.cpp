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
#include "duckdb/parser/query_node/select_node.hpp"
#include "duckdb/parser/statement/select_statement.hpp"
#include "duckdb/parser/tableref/basetableref.hpp"
#include "duckdb/parser/result_modifier.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_search_path.hpp"
#include "duckdb/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/main/client_data.hpp"
#include "duckdb/common/case_insensitive_map.hpp"
#include "duckdb/common/string_util.hpp"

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

//! What the quoted names of a repaired statement refer to (see ConfirmSyntaxRepair)
struct RepairedStatementNames {
	//! Names of column references, table qualifiers of column references and referenced tables
	case_insensitive_set_t columns;
	case_insensitive_set_t qualifiers;
	vector<reference<BaseTableRef>> tables;
	//! Names the statement itself defines: aliases and common table expressions
	case_insensitive_set_t defined;

	void VisitExpression(ParsedExpression &expr) {
		if (expr.HasAlias()) {
			defined.insert(expr.GetAlias().GetIdentifierName());
		}
		if (expr.GetExpressionClass() == ExpressionClass::COLUMN_REF) {
			auto &names = expr.Cast<ColumnRefExpression>().ColumnNames();
			columns.insert(names.back().GetIdentifierName());
			for (idx_t i = 0; i + 1 < names.size(); i++) {
				qualifiers.insert(names[i].GetIdentifierName());
			}
		}
		if (expr.GetExpressionClass() == ExpressionClass::SUBQUERY) {
			auto &subquery = expr.Cast<SubqueryExpression>();
			if (subquery.Subquery() && subquery.Subquery()->node) {
				VisitNode(*subquery.Subquery()->node);
			}
		}
		ParsedExpressionIterator::EnumerateChildren(expr, [&](ParsedExpression &child) { VisitExpression(child); });
	}

	void VisitTableRef(TableRef &ref) {
		if (!ref.alias.empty()) {
			defined.insert(ref.alias.GetIdentifierName());
		}
		if (ref.type == TableReferenceType::BASE_TABLE) {
			tables.push_back(ref.Cast<BaseTableRef>());
		}
	}

	void VisitNode(QueryNode &node) {
		for (auto &cte : node.cte_map.map) {
			defined.insert(cte.first.GetIdentifierName());
			if (cte.second->query_node) {
				VisitNode(*cte.second->query_node);
			}
		}
		for (auto &modifier : node.modifiers) {
			if (modifier->type != ResultModifierType::ORDER_MODIFIER) {
				continue;
			}
			for (auto &order : modifier->Cast<OrderModifier>().orders) {
				VisitExpression(*order.expression);
			}
		}
		if (node.type == QueryNodeType::SELECT_NODE) {
			auto &select = node.Cast<SelectNode>();
			if (select.from_table) {
				VisitTableRef(*select.from_table);
			}
		}
		ParsedExpressionIterator::EnumerateQueryNodeChildren(
		    node, [&](unique_ptr<ParsedExpression> &child) { VisitExpression(*child); },
		    [&](TableRef &ref) { VisitTableRef(ref); });
	}
};

//! The table entry a table reference names, looked up in the catalogs that answer from memory only. Nothing is
//! bound, no replacement scan runs and no extension is loaded.
optional_ptr<TableCatalogEntry> LookupLocalTable(ClientContext &context, BaseTableRef &ref) {
	vector<CatalogSearchEntry> candidates;
	if (!ref.GetQualifiedName().Catalog().empty()) {
		candidates.emplace_back(ref.GetQualifiedName().Catalog(), ref.GetQualifiedName().Schema());
	} else {
		for (auto &entry : ClientData::Get(context).catalog_search_path->Get()) {
			if (ref.GetQualifiedName().Schema().empty() ||
			    StringUtil::CIEquals(entry.GetSchema().GetIdentifierName(),
			                         ref.GetQualifiedName().Schema().GetIdentifierName())) {
				candidates.push_back(entry);
			}
		}
	}
	for (auto &candidate : candidates) {
		auto catalog = Catalog::GetCatalogEntry(context, candidate.GetCatalog());
		if (!catalog || !catalog->IsDuckCatalog()) {
			// only DuckDB's own catalogs are known to answer without leaving the process
			continue;
		}
		auto transaction = catalog->GetCatalogTransaction(context);
		auto schema = catalog->GetSchema(transaction, candidate.GetSchema(), OnEntryNotFound::RETURN_NULL);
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
	RepairedStatementNames found;
	found.VisitNode(*node);
	// A keyword that was left alone but is a column of a referenced table as well may be a name too: the repaired
	// statement would run and mean something else.
	for (auto &keyword : other_keywords) {
		for (auto &ref : found.tables) {
			auto table = LookupLocalTable(context, ref.get());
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
			optional_ptr<TableCatalogEntry> owner;
			for (auto &ref : found.tables) {
				auto table = LookupLocalTable(context, ref.get());
				if (table && table->ColumnExists(Identifier(name))) {
					owner = table;
					break;
				}
			}
			if (!owner) {
				return false;
			}
			annotations.push_back("\"" + name + "\" is a column of \"" + owner->name.GetIdentifierName() + "\"");
		}
		bool is_table = false;
		for (auto &ref : found.tables) {
			if (!StringUtil::CIEquals(ref.get().Table().GetIdentifierName(), name)) {
				continue;
			}
			referenced = true;
			is_table = true;
			if (found.defined.count(name)) {
				// a common table expression of the statement
				break;
			}
			if (!LookupLocalTable(context, ref.get())) {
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
