#include "duckdb/common/string_util.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/parser/peg/compiled_grammar.hpp"
#include "duckdb/parser/peg/dialect_extension.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/client_config.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/main/extension_callback_manager.hpp"
#include "duckdb/parser/grammar_extension.hpp"
#include "duckdb/parser/peg/passthrough_dialect.hpp"

namespace duckdb {

Parser::Parser(ClientContext &context) : Parser(context.GetParserOptions()) {
}

Parser::Parser(ClientContext &context, IdentifierCaseMode identifier_case_mode) : Parser(context) {
	options.identifier_case_mode = identifier_case_mode;
}

//! The names in a session's effective selection that are not registered grammar extensions.
//! Both settings validate at SET time, so this re-check guards future paths that could publish an
//! unvalidated default (a broken database default would otherwise make every parse fail, including
//! the SET that fixes it)
static vector<string> MissingGrammarExtensions(const ExtensionCallbackManager &callback_manager,
                                               const vector<string> &names) {
	vector<string> missing;
	for (auto &name : names) {
		if (!callback_manager.FindGrammarExtension(name)) {
			missing.push_back(name);
		}
	}
	return missing;
}

shared_ptr<CompiledGrammar> CompiledGrammar::Get(ClientContext &context) {
	auto &client_config = ClientConfig::GetConfig(context);
	auto &callback_manager = ExtensionCallbackManager::Get(context);
	if (client_config.connected_grammar) {
		// while CONNECT-ed, the database being talked to decides how its statements are parsed
		return client_config.connected_grammar;
	}
	if (client_config.current_dialect) {
		auto dialect_extension = callback_manager.GetDialectExtension(*client_config.current_dialect);
		if (!dialect_extension) {
			throw InternalException("Dialect extension set to '%s' but couldn't be located in the registry",
			                        *client_config.current_dialect);
		}
		return dialect_extension->GetCompiledGrammar(context);
	}
	auto registry_version = callback_manager.GrammarRegistryVersion();
	// the session selection wins when set (an explicitly empty list opts out of the database
	// default), otherwise the database-wide default applies
	auto selection = client_config.active_grammar_extensions.atomic_load();
	bool from_database_default = false;
	if (!selection) {
		selection = DBConfig::GetConfig(context).default_grammar_extensions.atomic_load();
		from_database_default = selection != nullptr;
	}
	auto cached = client_config.cached_grammar.atomic_load();
	if (cached && cached->registry_version == registry_version && cached->selection == selection) {
		return cached->grammar;
	}
	// recompose: either nothing is cached yet, a grammar extension registered since (e.g. a LOAD
	// between two statements of this session), or the effective selection was replaced by a SET
	// (local or global, both publish fresh immutable snapshots)
	if (from_database_default) {
		auto missing = MissingGrammarExtensions(callback_manager, *selection);
		if (!missing.empty()) {
			throw InvalidConfigurationException(
			    "The 'default_grammar_extensions' setting names grammar extensions that are not loaded: %s. LOAD "
			    "them, change the global setting, or override the session with SET active_grammar_extensions",
			    StringUtil::Join(missing, ", "));
		}
	}
	auto grammar = ComposeSessionGrammar(context, selection ? *selection : vector<string>());
	client_config.cached_grammar.atomic_store(
	    make_shared_ptr<CachedSessionGrammar>(CachedSessionGrammar {grammar, registry_version, std::move(selection)}));
	return grammar;
}

shared_ptr<CompiledGrammar> CompiledGrammar::ComposeSessionGrammar(ClientContext &context,
                                                                   const vector<string> &extension_names) {
	auto &parser_cache = DatabaseInstance::GetDatabase(context).GetParserCache();
	if (extension_names.empty()) {
		return parser_cache.GetMatcher();
	}
	return parser_cache.GetMatcher(context, extension_names);
}

shared_ptr<CompiledGrammar> CompiledGrammar::Create(const ClientContext &context,
                                                    const vector<string> &active_extensions) {
	return context.db->GetParserCache().GetMatcher(context, active_extensions);
}

shared_ptr<CompiledGrammar> CompiledGrammar::CreateCandidate(const ClientContext &context,
                                                             const vector<string> &active_extensions,
                                                             const string &name) {
	return context.db->GetParserCache().GetCandidateMatcher(context, active_extensions, name);
}

ParserCache::ParserCache() {
}

ParserCache::~ParserCache() {
}

shared_ptr<CompiledGrammar> ParserCache::GetMatcher() {
	{
		std::unique_lock<std::mutex> lock(mutex);
		if (matcher) {
			return matcher;
		}
	}
	auto new_matcher = CompiledGrammar::DefaultGrammar();

	std::unique_lock<std::mutex> lock(mutex);
	if (!matcher) {
		matcher = std::move(new_matcher);
	}
	return matcher;
}

shared_ptr<CompiledGrammar> ParserCache::GetMatcher(const ClientContext &context,
                                                    const vector<string> &active_extensions) {
	vector<reference<GrammarExtension>> selected_extensions;
	vector<string> extension_names;
	auto &callback_manager = ExtensionCallbackManager::Get(context);
	for (auto &name : active_extensions) {
		auto grammar_extension = callback_manager.FindGrammarExtension(name);
		if (grammar_extension) {
			selected_extensions.emplace_back(*grammar_extension);
			extension_names.push_back(grammar_extension->Name());
		}
	}
	// compile while holding the lock, so concurrent first uses of the same extensions only compile once
	lock_guard<std::mutex> lock(extension_mutex);
	for (idx_t i = 0; i < extension_matchers.size(); i++) {
		if (extension_matchers[i].first == extension_names) {
			// move the entry to the back, which holds the most recently used grammar
			auto entry = std::move(extension_matchers[i]);
			extension_matchers.erase(extension_matchers.begin() + NumericCast<int64_t>(i));
			extension_matchers.push_back(std::move(entry));
			return extension_matchers.back().second;
		}
	}
	// the grammar may be there as a candidate: a syntax error composed it to name its last extension
	shared_ptr<CompiledGrammar> new_matcher;
	if (!extension_names.empty() && candidate_registry_version == callback_manager.GrammarRegistryVersion()) {
		const vector<string> selection(extension_names.begin(), extension_names.end() - 1);
		for (auto &candidates : candidate_matchers) {
			if (candidates.first != selection) {
				continue;
			}
			auto candidate = candidates.second.find(extension_names.back());
			if (candidate != candidates.second.end()) {
				new_matcher = candidate->second;
			}
		}
	}
	if (!new_matcher) {
		// compile before evicting, so a grammar that fails to compile does not evict a valid one
		new_matcher = CompiledGrammar::Create(selected_extensions);
	}
	if (extension_matchers.size() >= MAX_CACHED_EXTENSION_MATCHERS) {
		// connections that still use the evicted grammar keep their own reference to it
		extension_matchers.erase(extension_matchers.begin());
	}
	extension_matchers.emplace_back(std::move(extension_names), std::move(new_matcher));
	return extension_matchers.back().second;
}

shared_ptr<CompiledGrammar> ParserCache::GetCandidateMatcher(const ClientContext &context,
                                                             const vector<string> &active_extensions,
                                                             const string &name) {
	auto &callback_manager = ExtensionCallbackManager::Get(context);
	auto registry_version = callback_manager.GrammarRegistryVersion();
	lock_guard<std::mutex> lock(extension_mutex);
	if (candidate_registry_version != registry_version) {
		// a grammar extension registered since: the candidates are composed again
		candidate_matchers.clear();
		candidate_registry_version = registry_version;
	}
	idx_t index = 0;
	while (index < candidate_matchers.size() && candidate_matchers[index].first != active_extensions) {
		index++;
	}
	if (index == candidate_matchers.size()) {
		if (candidate_matchers.size() >= MAX_CACHED_EXTENSION_MATCHERS) {
			candidate_matchers.erase(candidate_matchers.begin());
		}
		candidate_matchers.emplace_back(active_extensions, candidate_matchers_t());
	} else if (index + 1 < candidate_matchers.size()) {
		// move the selection to the back, which holds the most recently used one
		auto entry = std::move(candidate_matchers[index]);
		candidate_matchers.erase(candidate_matchers.begin() + NumericCast<int64_t>(index));
		candidate_matchers.push_back(std::move(entry));
	}
	auto &candidates = candidate_matchers.back().second;
	auto entry = candidates.find(name);
	if (entry != candidates.end()) {
		return entry->second;
	}
	auto extension_names = active_extensions;
	extension_names.push_back(name);
	shared_ptr<CompiledGrammar> candidate;
	// a connection may use the grammar already
	for (auto &extension_matcher : extension_matchers) {
		if (extension_matcher.first == extension_names) {
			candidate = extension_matcher.second;
		}
	}
	if (!candidate) {
		vector<reference<GrammarExtension>> selected_extensions;
		for (auto &extension_name : extension_names) {
			auto grammar_extension = callback_manager.FindGrammarExtension(extension_name);
			if (grammar_extension) {
				selected_extensions.emplace_back(*grammar_extension);
			}
		}
		if (selected_extensions.size() == extension_names.size()) {
			try {
				candidate = CompiledGrammar::Create(selected_extensions);
			} catch (std::exception &) { // NOLINT
				// the grammar extension does not compose with the selection: remembered as nullptr
				candidate.reset();
			}
		}
	}
	candidates.emplace(name, candidate);
	return candidate;
}

shared_ptr<CompiledGrammar> ParserCache::GetPassthroughMatcher(const ClientContext &context) {
	lock_guard<std::mutex> lock(passthrough_mutex);
	if (!passthrough_dialect) {
		passthrough_dialect = make_uniq<PassthroughDialect>();
	}
	// the dialect caches the compiled grammar itself
	return passthrough_dialect->GetCompiledGrammar(context);
}

} // namespace duckdb
