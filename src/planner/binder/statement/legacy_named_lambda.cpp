#include "duckdb/planner/legacy_named_lambda.hpp"

#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/scalar_function_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "duckdb/function/scalar_macro_function.hpp"
#include "duckdb/function/table_macro_function.hpp"
#include "duckdb/main/attached_database.hpp"
#include "duckdb/parser/constraints/check_constraint.hpp"
#include "duckdb/parser/expression/function_expression.hpp"
#include "duckdb/parser/expression/lambda_expression.hpp"
#include "duckdb/parser/expression/subquery_expression.hpp"
#include "duckdb/parser/parsed_data/create_index_info.hpp"
#include "duckdb/parser/parsed_data/create_macro_info.hpp"
#include "duckdb/parser/parsed_data/create_table_info.hpp"
#include "duckdb/parser/parsed_data/create_trigger_info.hpp"
#include "duckdb/parser/parsed_data/create_view_info.hpp"
#include "duckdb/parser/parsed_expression_iterator.hpp"
#include "duckdb/planner/column_qualifier.hpp"
#include "duckdb/planner/expression_binder.hpp"
#include "duckdb/storage/storage_manager.hpp"

namespace duckdb {

namespace {

optional_ptr<StorageManager> LegacyLambdaStorage(Catalog &catalog, bool temporary) {
	auto &db = catalog.GetAttached();
	if (temporary || db.IsTemporary() || !db.HasStorageManager()) {
		return nullptr;
	}
	auto &storage = db.GetStorageManager();
	if (storage.InMemory() || !storage.HasStorageVersion() || storage.GetStorageVersion() >= StorageVersion::V2_1_0) {
		return nullptr;
	}
	return storage;
}

class StoredLambdaCheck {
public:
	StoredLambdaCheck(ClientContext &context, Catalog &catalog, const StorageManager &storage,
	                  vector<Identifier> schema_path, bool can_forward_lambda)
	    : context(context), catalog(catalog), storage(storage), schema_path(std::move(schema_path)),
	      can_forward_lambda(can_forward_lambda) {
	}

	void CheckExpression(const ParsedExpression &expression) {
		switch (expression.GetExpressionClass()) {
		case ExpressionClass::FUNCTION:
			CheckCall(expression.Cast<FunctionExpression>());
			break;
		case ExpressionClass::SUBQUERY:
			CheckQuery(*expression.Cast<SubqueryExpression>().Subquery()->node);
			break;
		default:
			break;
		}
		ParsedExpressionIterator::EnumerateChildren(expression,
		                                            [&](const ParsedExpression &child) { CheckExpression(child); });
	}

	void CheckQuery(QueryNode &query) {
		// Only scalar calls use the legacy lambda argument mapping.
		ParsedExpressionIterator::EnumerateAllQueryNodeChildren(
		    query, [&](unique_ptr<ParsedExpression> &child) { CheckExpression(*child); },
		    /*include_table_function_calls=*/false);
	}

private:
	void CheckCall(const FunctionExpression &function) {
		if (function.UsesPositionalLambdaArguments() ||
		    (storage.GetStorageVersion() < StorageVersion::V2_0_0 && function.IsLegacyFunctionCall()) ||
		    ExpressionBinder::IsUnnestFunction(function.FunctionName())) {
			return;
		}
		auto &args = function.GetArguments();
		bool has_name = false;
		bool could_have_lambda = false;
		for (auto &arg : args) {
			has_name = has_name || arg.HasName();
			auto expression_class = arg.GetExpression().GetExpressionClass();
			could_have_lambda = could_have_lambda || expression_class == ExpressionClass::LAMBDA ||
			                    (can_forward_lambda && expression_class == ExpressionClass::COLUMN_REF);
		}
		if (!has_name || !could_have_lambda) {
			return;
		}
		if (!binder) {
			binder = Binder::CreateBinder(context);
			binder->SetSearchPath(catalog, schema_path);
		}
		ColumnQualifier qualifier(*binder);
		auto resolved = qualifier.ResolveFunction(function, ColumnBindType::EXPAND_GENERATED_COLUMNS);
		if (!resolved.entry) {
			// A deferred call can resolve to a lambda function when the definition is used.
			RequireCurrentStorage(function);
		}
		if (resolved.entry->type == CatalogType::SCALAR_FUNCTION_ENTRY) {
			// The implicit receiver occupies a positional argument in both mappings.
			unique_ptr<ParsedExpression> qualified;
			if (resolved.receiver) {
				qualified = function.Copy();
				resolved.Apply(qualified->Cast<FunctionExpression>());
			}
			auto &call = qualified ? qualified->Cast<FunctionExpression>() : function;
			CheckResolvedCall(resolved.entry->Cast<ScalarFunctionCatalogEntry>(), call);
		}
		if (function.GetQualifiedName().Path().size() == 1 && !resolved.entry->ParentCatalog().IsSystemCatalog()) {
			// A stored definition can see the built-in after a shadowing function is dropped.
			auto &system_catalog = Catalog::GetSystemCatalog(context);
			auto system_name =
			    QualifiedName(system_catalog.GetName(), Identifier::DefaultSchema(), function.FunctionName());
			EntryLookupInfo lookup(CatalogType::SCALAR_FUNCTION_ENTRY, system_name);
			auto fallback = Catalog::GetEntry(context, lookup, OnEntryNotFound::RETURN_NULL);
			if (fallback && fallback->type == CatalogType::SCALAR_FUNCTION_ENTRY) {
				CheckResolvedCall(fallback->Cast<ScalarFunctionCatalogEntry>(), function);
			}
		}
	}

	void CheckResolvedCall(const ScalarFunctionCatalogEntry &entry, const FunctionExpression &function) const {
		if (!LegacyNamedLambda::PreservesBinding(entry.functions, function, storage.GetStorageVersion(),
		                                         can_forward_lambda)) {
			RequireCurrentStorage(function);
		}
	}

	[[noreturn]] void RequireCurrentStorage(const FunctionExpression &function) const {
		throw BinderException(
		    function, "%s",
		    storage.GetUnsupportedPriorToVersionReason("Named lambda calls with a different legacy argument mapping",
		                                               StorageVersion::V2_1_0));
	}

	ClientContext &context;
	Catalog &catalog;
	const StorageManager &storage;
	vector<Identifier> schema_path;
	bool can_forward_lambda;
	shared_ptr<Binder> binder;
};

} // namespace

void LegacyNamedLambda::Check(ClientContext &context, Catalog &catalog, CreateInfo &info) {
	auto storage = LegacyLambdaStorage(catalog, info.temporary);
	if (!storage) {
		return;
	}
	const bool is_macro = info.type == CatalogType::MACRO_ENTRY || info.type == CatalogType::TABLE_MACRO_ENTRY;
	StoredLambdaCheck check(context, catalog, *storage, info.GetQualifiedName().SchemaPath(), is_macro);
	switch (info.type) {
	case CatalogType::VIEW_ENTRY: {
		auto &view = info.Cast<CreateViewInfo>();
		if (view.query) {
			check.CheckQuery(*view.query->node);
		}
		break;
	}
	case CatalogType::MACRO_ENTRY:
	case CatalogType::TABLE_MACRO_ENTRY:
		for (auto &macro : info.Cast<CreateMacroInfo>().macros) {
			if (info.type == CatalogType::MACRO_ENTRY) {
				check.CheckExpression(*macro->Cast<ScalarMacroFunction>().expression);
			} else {
				check.CheckQuery(*macro->Cast<TableMacroFunction>().query_node);
			}
			for (auto &parameter : macro->default_parameters) {
				check.CheckExpression(*parameter.second);
			}
		}
		break;
	case CatalogType::TABLE_ENTRY: {
		auto &table = info.Cast<CreateTableInfo>();
		for (auto &column : table.columns.Logical()) {
			if (column.HasDefaultValue()) {
				check.CheckExpression(column.DefaultValue());
			}
			if (column.Generated() && column.HasGeneratedExpression()) {
				check.CheckExpression(column.GeneratedExpression());
			}
		}
		for (auto &constraint : table.constraints) {
			if (constraint->type == ConstraintType::CHECK) {
				check.CheckExpression(*constraint->Cast<CheckConstraint>().expression);
			}
		}
		break;
	}
	case CatalogType::INDEX_ENTRY: {
		auto &index = info.Cast<CreateIndexInfo>();
		for (auto &expr : index.parsed_expressions) {
			check.CheckExpression(*expr);
		}
		break;
	}
	case CatalogType::TRIGGER_ENTRY:
		check.CheckQuery(*info.Cast<CreateTriggerInfo>().trigger_action);
		break;
	default:
		break;
	}
}

void LegacyNamedLambda::Check(ClientContext &context, CatalogEntry &entry, const ParsedExpression &expression) {
	auto &catalog = entry.ParentCatalog();
	auto storage = LegacyLambdaStorage(catalog, entry.temporary);
	if (storage) {
		StoredLambdaCheck check(context, catalog, *storage, entry.ParentSchema().GetSchemaPath(), false);
		check.CheckExpression(expression);
	}
}

void LegacyNamedLambda::RewriteForExport(ClientContext &context, CatalogEntry &entry, CreateInfo &info) {
	const bool is_scalar_macro = info.type == CatalogType::MACRO_ENTRY;
	if (info.type != CatalogType::VIEW_ENTRY && !is_scalar_macro) {
		return;
	}
	shared_ptr<Binder> binder;
	idx_t rewritten_calls = 0;
	auto rewrite_call = [&](FunctionExpression &function) {
		if (!function.UsesPositionalLambdaArguments() || !function.IsLambdaFunction() ||
		    ExpressionBinder::IsUnnestFunction(function.FunctionName())) {
			return;
		}
		if (!binder) {
			binder = Binder::CreateBinder(context);
			binder->SetSearchPath(entry.ParentCatalog(), info.GetQualifiedName().SchemaPath());
		}
		ColumnQualifier qualifier(*binder);
		auto resolved = qualifier.ResolveFunction(function, ColumnBindType::EXPAND_GENERATED_COLUMNS);
		if (!resolved.entry || resolved.entry->type != CatalogType::SCALAR_FUNCTION_ENTRY) {
			return;
		}
		// Include a dot receiver when checking the lambda slot without changing the exported call syntax.
		unique_ptr<ParsedExpression> qualified;
		if (resolved.receiver) {
			qualified = function.Copy();
			resolved.Apply(qualified->Cast<FunctionExpression>());
		}
		auto &call = qualified ? qualified->Cast<FunctionExpression>() : function;
		auto &functions = resolved.entry->Cast<ScalarFunctionCatalogEntry>().functions;
		auto index = ExpressionBinder::GetLambdaArgumentIndex(functions, call);
		if (!index.IsValid() ||
		    call.GetArguments()[index.GetIndex()].GetExpression().GetExpressionClass() != ExpressionClass::LAMBDA) {
			return;
		}
		for (auto &arg : function.GetArgumentsMutable()) {
			arg = FunctionArgument(std::move(arg.GetExpressionMutable()));
		}
		rewritten_calls++;
	};
	std::function<void(ParsedExpression &)> visit;
	auto visit_select_item = [&](unique_ptr<ParsedExpression> &child) {
		if (!is_scalar_macro || !child->GetAlias().empty() || child->GetExpressionClass() == ExpressionClass::STAR) {
			visit(*child);
			return;
		}
		auto name = child->GetName();
		auto previous_rewrites = rewritten_calls;
		visit(*child);
		if (previous_rewrites != rewritten_calls && name != child->GetName()) {
			child->SetAlias(std::move(name));
		}
	};
	auto visit_query = [&](QueryNode &query) {
		ParsedExpressionIterator::EnumerateAllQueryNodeChildren(
		    query, [&](unique_ptr<ParsedExpression> &child) { visit(*child); }, /*include_table_function_calls=*/false,
		    visit_select_item);
	};
	visit = [&](ParsedExpression &expr) {
		if (expr.GetExpressionClass() == ExpressionClass::SUBQUERY) {
			visit_query(*expr.Cast<SubqueryExpression>().Subquery()->node);
		} else if (expr.GetExpressionClass() == ExpressionClass::FUNCTION) {
			rewrite_call(expr.Cast<FunctionExpression>());
		}
		ParsedExpressionIterator::EnumerateChildren(expr, visit);
	};
	if (is_scalar_macro) {
		for (auto &macro : info.Cast<CreateMacroInfo>().macros) {
			visit(*macro->Cast<ScalarMacroFunction>().expression);
		}
		return;
	}
	auto &view = info.Cast<CreateViewInfo>();
	if (!view.query) {
		return;
	}
	visit_query(*view.query->node);
	if (rewritten_calls && !view.names.empty()) {
		// Rendering a call positionally can change the derived name of an output column.
		view.aliases = view.names;
	}
}

} // namespace duckdb
