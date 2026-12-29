#include "duckdb/catalog/catalog_entry/duck_schema_entry.hpp"
#include "duckdb/catalog/default/default_functions.hpp"
#include "duckdb/parser/parsed_data/create_function_info.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/function/function_list.hpp"
#include "duckdb/function/register_function_list_helper.hpp"
#include "duckdb/parser/parsed_data/create_aggregate_function_info.hpp"
#include "duckdb/parser/parsed_data/create_scalar_function_info.hpp"
#include "duckdb/parser/parsed_data/create_window_function_info.hpp"
#include "duckdb/main/extension/extension_loader.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/standard_entry.hpp"
#include "duckdb/common/once_flag.hpp"

namespace duckdb {

struct MainRegisterContext {
	MainRegisterContext(Catalog &catalog, CatalogTransaction transaction) : catalog(catalog), transaction(transaction) {
	}

	Catalog &catalog;
	CatalogTransaction transaction;
};

struct MainRegister {
	template <class T>
	static void FillExtraInfo(T &info) {
	}

	template <class T>
	static void RegisterFunction(MainRegisterContext &context, T &info) {
		context.catalog.CreateFunction(context.transaction, info);
	}
};

struct ExtensionRegister {
	template <class T>
	static void FillExtraInfo(T &info) {
		info.on_conflict = OnCreateConflict::ALTER_ON_CONFLICT;
	}

	template <class T>
	static void RegisterFunction(ExtensionLoader &loader, T &info) {
		loader.RegisterFunction(std::move(info));
	}
};

template <class OP, class T>
static void FillExtraInfo(const StaticFunctionDefinition &function, T &info) {
	info.internal = true;
	info.alias_of = Identifier(function.alias_of);
	FillFunctionDescriptions(function, info);
	OP::FillExtraInfo(info);
}

template <class VISITOR>
static void VisitStaticFunction(const StaticFunctionDefinition &function, VISITOR &&visit) {
	if (function.get_function || function.get_function_set) {
		// scalar function
		ScalarFunctionSet result;
		if (function.get_function) {
			result.AddFunction(function.get_function());
		} else {
			result = function.get_function_set();
		}
		result.name = Identifier(function.name);
		CreateScalarFunctionInfo info(std::move(result));
		visit(info);
	} else if (function.get_aggregate_function || function.get_aggregate_function_set) {
		// aggregate function
		AggregateFunctionSet result;
		if (function.get_aggregate_function) {
			result.AddFunction(function.get_aggregate_function());
		} else {
			result = function.get_aggregate_function_set();
		}
		result.name = Identifier(function.name);
		CreateAggregateFunctionInfo info(std::move(result));
		visit(info);
	} else if (function.get_window_function || function.get_window_function_set) {
		WindowFunctionSet result;
		if (function.get_window_function) {
			result.AddFunction(function.get_window_function());
		} else {
			result = function.get_window_function_set();
		}
		result.name = Identifier(function.name);
		CreateWindowFunctionInfo info(std::move(result));
		visit(info);
	} else {
		throw InternalException("Do not know how to register function of this type");
	}
}

template <class OP, class REGISTER_CONTEXT>
static void RegisterFunctionList(REGISTER_CONTEXT &context, const StaticFunctionDefinition *functions) {
	for (idx_t i = 0; functions[i].name; i++) {
		auto &function = functions[i];
		VisitStaticFunction(function, [&](auto &info) {
			FillExtraInfo<OP>(function, info);
			OP::RegisterFunction(context, info);
		});
	}
}

void FunctionList::RegisterExtensionFunctions(ExtensionLoader &loader, const StaticFunctionDefinition *functions) {
	RegisterFunctionList<ExtensionRegister>(loader, functions);
}

void FunctionList::RegisterFunctions(Catalog &catalog, CatalogTransaction transaction) {
	MainRegisterContext context(catalog, transaction);
	RegisterFunctionList<MainRegister>(context, FunctionList::GetInternalFunctionList());
}

struct StaticExtensionFunctionList::State {
	struct Metadata {
		explicit Metadata(const StaticFunctionDefinition &definition_p)
		    : definition(definition_p), alias_of(definition.alias_of) {
		}

		void SetProperties(CreateFunctionInfo &info) const {
			CallOnce(initialize, [&] {
				FunctionDescriptions parsed;
				parsed.alias_of = alias_of;
				FillFunctionDescriptions(definition, parsed);
				descriptions = std::move(parsed.descriptions);
			});
			info.alias_of = alias_of;
			info.descriptions = descriptions;
			info.internal = true;
			info.on_conflict = OnCreateConflict::ALTER_ON_CONFLICT;
		}

		const StaticFunctionDefinition &definition;
		const Identifier alias_of;

	private:
		struct FunctionDescriptions {
			Identifier alias_of;
			vector<FunctionDescription> descriptions;
		};

		mutable OnceFlag initialize;
		mutable vector<FunctionDescription> descriptions;
	};

	vector<Identifier> names;
	identifier_map_t<unique_ptr<Metadata>> functions;
};

StaticExtensionFunctionList::StaticExtensionFunctionList(const StaticFunctionDefinition *functions)
    : state(make_uniq<State>()) {
	for (idx_t i = 0; functions[i].name; i++) {
		const auto &definition = functions[i];
		auto name = Identifier(definition.name);
		state->names.push_back(name);
		if (!state->functions.emplace(std::move(name), make_uniq<State::Metadata>(definition)).second) {
			throw InternalException("Function \"%s\" is listed twice", definition.name);
		}
	}
}

StaticExtensionFunctionList::~StaticExtensionFunctionList() {
}

void StaticExtensionFunctionList::Register(ExtensionLoader &loader) const {
	auto &db = loader.GetDatabaseInstance();
	auto &catalog = Catalog::GetSystemCatalog(db);
	auto &schema = catalog.GetSchema(CatalogTransaction::GetSystemTransaction(db), loader.GetDefaultSchema())
	                   .Cast<DuckSchemaEntry>();
	auto &set = schema.GetCatalogSet(CatalogType::SCALAR_FUNCTION_ENTRY);
	auto extension_name = loader.GetRegisteredExtensionName();
	auto existing = set.UpdateDefaultGenerator(state->names, [&](DefaultGenerator &generator) {
		auto &defaults = static_cast<DefaultFunctionGenerator &>(generator);
		defaults.RegisterExtensionFunctions(state->names, [this, &schema, extension_name](const Identifier &name) {
			unique_ptr<CatalogEntry> result;
			auto entry = state->functions.find(name);
			if (entry == state->functions.end()) {
				return result;
			}
			const auto &metadata = *entry->second;
			VisitStaticFunction(metadata.definition, [&](auto &info) {
				metadata.SetProperties(info);
				info.extension_name = extension_name;
				result = schema.CreateFunctionEntry(info);
			});
			return result;
		});
	});
	try {
		for (auto &name : existing) {
			auto &metadata = *state->functions.at(name);
			VisitStaticFunction(metadata.definition, [&](auto &info) {
				metadata.SetProperties(info);
				loader.RegisterFunction(std::move(info));
			});
		}
	} catch (...) {
		set.UpdateDefaultGenerator({}, [](DefaultGenerator &generator) {
			static_cast<DefaultFunctionGenerator &>(generator).ClearExtensionFunctions();
		});
		throw;
	}
}

} // namespace duckdb
