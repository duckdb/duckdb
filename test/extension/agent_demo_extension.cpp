#include "duckdb/main/extension/extension_loader.hpp"
#include "duckdb.hpp"
#include "duckdb/catalog/duck_catalog.hpp"
#include "duckdb/common/no_destructor.hpp"
#include "duckdb/main/attached_database.hpp"
#include "duckdb/parser/expression/constant_expression.hpp"
#include "duckdb/parser/parsed_data/attach_info.hpp"
#include "duckdb/parser/peg/passthrough_dialect.hpp"
#include "duckdb/parser/peg/tokenizer/tokenizer.hpp"
#include "duckdb/parser/query_node/select_node.hpp"
#include "duckdb/parser/statement/select_statement.hpp"
#include "duckdb/parser/tableref/emptytableref.hpp"
#include "duckdb/parser/tableref/subqueryref.hpp"
#include "duckdb/storage/storage_extension.hpp"
#include "duckdb/transaction/duck_transaction_manager.hpp"

using namespace duckdb;

namespace {

//! Tokenizes free text: whitespace separates words, and every other character - quotes, semicolons,
//! '#' - is an ordinary word character. Takes each submission whole as one statement.
class NaturalTextTokenizer final : public Tokenizer {
public:
	using Tokenizer::Tokenizer;

	bool TakesInputWhole() const override {
		return true;
	}

	bool TokenizeInput(TokenizerBehavior &behavior) const override {
		auto &sql = behavior.sql;
		auto &tokens = behavior.tokens;
		auto first_token = tokens.size();
		idx_t i = 0;
		while (i < sql.size()) {
			if (StringUtil::CharacterIsSpace(sql[i])) {
				i++;
				continue;
			}
			idx_t end = i + 1;
			while (end < sql.size() && !StringUtil::CharacterIsSpace(sql[end])) {
				end++;
			}
			// the literal lookup keeps DISCONNECT matching as a keyword
			PushWordToken(behavior, i, end);
			i = end;
		}
		auto terminator = behavior.GetTerminator();
		tokens.emplace_back("", sql.size(), terminator);
		auto &table = keyword_helper.GetLiteralTable();
		for (idx_t token_idx = first_token; token_idx < tokens.size(); token_idx++) {
			auto &token = tokens[token_idx];
			if (!token.HasLiteralInfo(table)) {
				token.SetLiteralInfo(table, table.Lookup(token.text));
			}
		}
		return terminator == TokenType::END_OF_INPUT_AUTOCOMPLETE;
	}
};

//! The passthrough grammar (DISCONNECT stays local, everything else is routed whole) over the
//! natural-text tokenizer
class AgentDialect final : public PassthroughDialect {
public:
	unique_ptr<Tokenizer> CreateTokenizer(CreateTokenizerInput &input) override {
		return make_uniq<NaturalTextTokenizer>(input.keyword_helper);
	}
};

shared_ptr<CompiledGrammar> GetAgentGrammar(ClientContext &context) {
	static NoDestructor<AgentDialect> dialect;
	return dialect->GetCompiledGrammar(context);
}

//! An agent catalog that answers every routed message by echoing it
class AgentCatalog final : public DuckCatalog {
public:
	explicit AgentCatalog(AttachedDatabase &db) : DuckCatalog(db) {
	}

	bool Supports(RemoteCapability capability) const override {
		return capability == RemoteCapability::CONNECT;
	}

	unique_ptr<TableRef> RemoteExecute(ClientContext &, const string &text) override {
		auto node = make_uniq<SelectNode>();
		node->select_list.push_back(ConstantExpression::String("agent received: " + text));
		node->select_list.back()->SetAlias(Identifier("response"));
		node->from_table = make_uniq<EmptyTableRef>();
		auto select = make_uniq<SelectStatement>();
		select->node = std::move(node);
		return make_uniq<SubqueryRef>(std::move(select));
	}
};

struct AgentStorageExtension : StorageExtension {
	AgentStorageExtension() {
		attach = [](optional_ptr<StorageExtensionInfo>, ClientContext &context, AttachedDatabase &db, const string &,
		            AttachInfo &info, AttachOptions &) -> unique_ptr<Catalog> {
			info.path = IN_MEMORY_PATH;
			db.SetConnectedGrammar(GetAgentGrammar(context));
			return make_uniq_base<Catalog, AgentCatalog>(db);
		};
		create_transaction_manager = [](optional_ptr<StorageExtensionInfo>, AttachedDatabase &db,
		                                Catalog &) -> unique_ptr<TransactionManager> {
			return make_uniq<DuckTransactionManager>(db);
		};
	}
};

} // namespace

extern "C" {

DUCKDB_CPP_EXTENSION_ENTRY(agent_demo, loader) {
	loader.RegisterStorageExtension("agent", make_shared_ptr<AgentStorageExtension>());
}
}
