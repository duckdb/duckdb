#include "duckdb/planner/legacy_named_lambda.hpp"

#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/scalar_function_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "duckdb/function/scalar_macro_function.hpp"
#include "duckdb/function/table_macro_function.hpp"
#include "duckdb/main/attached_database.hpp"
#include "duckdb/parser/constraints/check_constraint.hpp"
#include "duckdb/parser/expression/columnref_expression.hpp"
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
#include "duckdb/planner/constraints/bound_check_constraint.hpp"
#include "duckdb/storage/storage_manager.hpp"

namespace duckdb {

namespace {

template <class VISITOR>
void VisitMacroExpressions(MacroFunction &macro, VISITOR &visitor);

optional_ptr<StorageManager> LegacyLambdaStorage(Catalog &catalog, bool temporary) {
	auto &db = catalog.GetAttached();
	if (temporary || db.IsTemporary() || !db.HasStorageManager()) {
		return nullptr;
	}
	auto &storage = db.GetStorageManager();
	// Loading a database restores definitions accepted by the original writer.
	if (!storage.IsLoaded()) {
		return nullptr;
	}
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

	void VisitExpression(ParsedExpression &expression) {
		switch (expression.GetExpressionClass()) {
		case ExpressionClass::FUNCTION:
			if (VisitFunction(expression.Cast<FunctionExpression>())) {
				return;
			}
			break;
		case ExpressionClass::SUBQUERY:
			VisitQuery(*expression.Cast<SubqueryExpression>().Subquery()->node);
			break;
		default:
			break;
		}
		ParsedExpressionIterator::EnumerateChildren(expression,
		                                            [&](ParsedExpression &child) { VisitExpression(child); });
	}

	void VisitQuery(QueryNode &query) {
		// Only scalar calls use the legacy lambda argument mapping.
		ParsedExpressionIterator::EnumerateAllQueryNodeChildren(
		    query, [&](unique_ptr<ParsedExpression> &child) { VisitExpression(*child); },
		    /*include_table_function_calls=*/false);
	}

	void VisitCheck(CheckConstraint &check) {
		VisitExpression(*check.expression);
	}

	void VisitMacro(MacroFunction &macro) {
		VisitMacroExpressions(macro, *this);
	}

private:
	bool NeedsMappingCheck(const FunctionExpression &function) const {
		if (function.UsesPositionalLambdaArguments() ||
		    (storage.GetStorageVersion() < StorageVersion::V2_0_0 && function.IsLegacyFunctionCall())) {
			return false;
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
		return has_name && could_have_lambda;
	}

	bool VisitFunction(FunctionExpression &function) {
		const bool is_unnest = ExpressionBinder::IsUnnestFunction(function.FunctionName());
		const bool check_mapping = !is_unnest && NeedsMappingCheck(function);
		if (!check_mapping && !function.IsLambdaFunction()) {
			return false;
		}
		if (!qualifier) {
			binder = Binder::CreateBinder(context);
			binder->SetSearchPath(catalog, schema_path);
			qualifier = make_uniq<ColumnQualifier>(*binder);
		}
		LambdaArgumentScope scope {optional_idx(), true};
		if (!is_unnest) {
			auto resolved = qualifier->ResolveFunction(function, ColumnBindType::EXPAND_GENERATED_COLUMNS);
			const bool has_receiver =
			    resolved.entry && resolved.entry->type == CatalogType::SCALAR_FUNCTION_ENTRY && resolved.receiver;
			unique_ptr<ParsedExpression> qualified;
			if (has_receiver) {
				// Match both mappings with the implicit receiver in its positional slot.
				qualified = function.Copy();
				resolved.Apply(qualified->Cast<FunctionExpression>());
			}
			auto &call = qualified ? qualified->Cast<FunctionExpression>() : function;
			if (check_mapping) {
				CheckCall(function, resolved.entry, call);
			}
			scope = qualifier->GetLambdaArgumentScope(call, resolved.entry);
			if (has_receiver && scope.index.IsValid()) {
				// Visit the original arguments without the receiver.
				auto index = scope.index.GetIndex();
				scope.index = index > 0 ? optional_idx(index - 1) : optional_idx();
			}
		}
		qualifier->VisitFunctionChildren(function, scope, lambda_params,
		                                 [&](unique_ptr<ParsedExpression> &child) { VisitExpression(*child); });
		return true;
	}

	void CheckCall(const FunctionExpression &function, optional_ptr<CatalogEntry> entry,
	               const FunctionExpression &call) {
		if (!entry) {
			// A deferred call can resolve to a lambda function when the definition is used.
			RequireCurrentStorage(function);
		}
		if (entry->type == CatalogType::SCALAR_FUNCTION_ENTRY) {
			CheckResolvedCall(entry->Cast<ScalarFunctionCatalogEntry>(), call);
		}
		if (function.GetQualifiedName().Path().size() == 1 && !entry->ParentCatalog().IsSystemCatalog()) {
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
	unique_ptr<ColumnQualifier> qualifier;
	vector<identifier_set_t> lambda_params;
};

template <class VISITOR>
void VisitMacroExpressions(MacroFunction &macro, VISITOR &visitor) {
	if (macro.type == MacroType::SCALAR_MACRO) {
		visitor.VisitExpression(*macro.Cast<ScalarMacroFunction>().expression);
	} else {
		visitor.VisitQuery(*macro.Cast<TableMacroFunction>().query_node);
	}
	for (auto &parameter : macro.default_parameters) {
		visitor.VisitExpression(*parameter.second);
	}
}

template <class VISITOR>
void VisitStoredExpressions(CreateInfo &info, VISITOR &visitor) {
	switch (info.type) {
	case CatalogType::VIEW_ENTRY: {
		auto &view = info.Cast<CreateViewInfo>();
		if (view.query) {
			visitor.VisitQuery(*view.query->node);
		}
		break;
	}
	case CatalogType::MACRO_ENTRY:
	case CatalogType::TABLE_MACRO_ENTRY:
		for (auto &macro : info.Cast<CreateMacroInfo>().macros) {
			visitor.VisitMacro(*macro);
		}
		break;
	case CatalogType::TABLE_ENTRY: {
		auto &table = info.Cast<CreateTableInfo>();
		for (auto &column : table.columns.Logical()) {
			auto &mutable_column = table.columns.GetColumnMutable(column.Logical());
			if (column.HasDefaultValue()) {
				visitor.VisitExpression(mutable_column.DefaultValueMutable());
			}
			if (column.Generated() && column.HasGeneratedExpression()) {
				visitor.VisitExpression(mutable_column.GeneratedExpressionMutable());
			}
		}
		for (auto &constraint : table.constraints) {
			if (constraint->type == ConstraintType::CHECK) {
				visitor.VisitCheck(constraint->Cast<CheckConstraint>());
			}
		}
		break;
	}
	case CatalogType::INDEX_ENTRY: {
		auto &index = info.Cast<CreateIndexInfo>();
		for (auto &expr : index.parsed_expressions) {
			visitor.VisitExpression(*expr);
		}
		break;
	}
	case CatalogType::TRIGGER_ENTRY:
		visitor.VisitQuery(*info.Cast<CreateTriggerInfo>().trigger_action);
		break;
	default:
		break;
	}
}
} // namespace

void LegacyNamedLambda::Check(ClientContext &context, Catalog &catalog, CreateInfo &info) {
	auto storage = LegacyLambdaStorage(catalog, info.temporary);
	if (!storage) {
		return;
	}
	const bool is_macro = info.type == CatalogType::MACRO_ENTRY || info.type == CatalogType::TABLE_MACRO_ENTRY;
	StoredLambdaCheck check(context, catalog, *storage, info.GetQualifiedName().SchemaPath(), is_macro);
	VisitStoredExpressions(info, check);
}

void LegacyNamedLambda::Check(ClientContext &context, CatalogEntry &entry, const ParsedExpression &expression) {
	auto &catalog = entry.ParentCatalog();
	auto storage = LegacyLambdaStorage(catalog, entry.temporary);
	if (storage) {
		StoredLambdaCheck check(context, catalog, *storage, entry.ParentSchema().GetSchemaPath(), false);
		auto expression_copy = expression.Copy();
		check.VisitExpression(*expression_copy);
	}
}

namespace {

class StoredLambdaSQLRewrite {
public:
	StoredLambdaSQLRewrite(ClientContext &context, Catalog &catalog, vector<Identifier> schema_path,
	                       optional_ptr<CreateInfo> export_info = nullptr)
	    : context(context), catalog(catalog), schema_path(std::move(schema_path)), export_info(export_info) {
	}

	void VisitExpression(ParsedExpression &expr) {
		if (expr.GetExpressionClass() == ExpressionClass::SUBQUERY) {
			VisitQuery(*expr.Cast<SubqueryExpression>().Subquery()->node);
		} else if (expr.GetExpressionClass() == ExpressionClass::FUNCTION) {
			auto &function = expr.Cast<FunctionExpression>();
			const bool can_forward = MayForwardLambda(function);
			if (function.IsLambdaFunction() || can_forward) {
				VisitFunction(function, can_forward);
				return;
			}
		}
		ParsedExpressionIterator::EnumerateChildren(expr, [&](ParsedExpression &child) { VisitExpression(child); });
	}

	void VisitQuery(QueryNode &query) {
		ParsedExpressionIterator::EnumerateAllQueryNodeChildren(
		    query, [&](unique_ptr<ParsedExpression> &child) { VisitExpression(*child); },
		    /*include_table_function_calls=*/false,
		    [&](unique_ptr<ParsedExpression> &child) { VisitSelectItem(*child); });
	}

	void VisitCheck(CheckConstraint &check) {
		current_check = check;
		VisitExpression(*check.expression);
		current_check = nullptr;
	}

	void VisitMacro(MacroFunction &definition) {
		macro = &definition;
		VisitMacroExpressions(definition, *this);
		macro = nullptr;
	}

	bool Rewritten() const {
		return rewritten_calls != 0;
	}

private:
	bool IsForwardedParameter(const FunctionArgument &argument) const {
		auto &expression = argument.GetExpression();
		if (expression.GetExpressionClass() != ExpressionClass::COLUMN_REF) {
			return false;
		}
		auto &column = expression.Cast<ColumnRefExpression>();
		const auto &name = column.GetColumnName();
		if (column.IsQualified() || LambdaExpression::IsLambdaParameter(lambda_params, name)) {
			return false;
		}
		for (idx_t i = 0; i < macro->parameters.size(); i++) {
			if (macro->parameters[i]->Cast<ColumnRefExpression>().GetColumnName() == name) {
				// A typed parameter binds a cast around the supplied argument.
				return macro->types[i].id() == LogicalTypeId::UNKNOWN;
			}
		}
		return false;
	}

	bool MayForwardLambda(const FunctionExpression &function) const {
		if (!macro || (!function.UsesPositionalLambdaArguments() && !function.IsLegacyFunctionCall())) {
			return false;
		}
		auto &arguments = function.GetArguments();
		return std::any_of(arguments.begin(), arguments.end(),
		                   [](const FunctionArgument &arg) { return arg.HasName(); }) &&
		       std::any_of(arguments.begin(), arguments.end(),
		                   [&](const FunctionArgument &arg) { return IsForwardedParameter(arg); });
	}

	void VisitSelectItem(ParsedExpression &expr) {
		if (expr.HasAlias() || expr.GetExpressionClass() == ExpressionClass::STAR) {
			VisitExpression(expr);
			return;
		}
		auto name = expr.GetName();
		auto previous_rewrites = rewritten_calls;
		VisitExpression(expr);
		if (previous_rewrites != rewritten_calls && name != expr.GetName()) {
			expr.SetAlias(std::move(name));
		}
	}

	void VisitFunction(FunctionExpression &function, bool can_forward) {
		if (!qualifier) {
			binder = Binder::CreateBinder(context);
			binder->SetSearchPath(catalog, schema_path);
			qualifier = make_uniq<ColumnQualifier>(*binder);
		}
		LambdaArgumentScope scope {optional_idx(), true};
		if (!ExpressionBinder::IsUnnestFunction(function.FunctionName())) {
			auto resolved = qualifier->ResolveFunction(function, ColumnBindType::EXPAND_GENERATED_COLUMNS,
			                                           OnAmbiguousQualifier::RETURN_UNRESOLVED);
			if (resolved.entry && resolved.entry->type == CatalogType::SCALAR_FUNCTION_ENTRY) {
				scope = RewriteScalarCall(function, resolved, can_forward);
			} else {
				scope = qualifier->GetLambdaArgumentScope(function, resolved.entry);
			}
		}
		qualifier->VisitFunctionChildren(function, scope, lambda_params,
		                                 [&](unique_ptr<ParsedExpression> &child) { VisitExpression(*child); });
	}

	bool BindStoredArrow(FunctionArgument &argument) {
		if (!export_info || argument.GetExpression().Cast<LambdaExpression>().GetLambdaSyntaxType() !=
		                        LambdaSyntaxType::SINGLE_ARROW_STORAGE) {
			return false;
		}
		// Only the containing definition can supply column types for a mixed overload.
		auto selected = argument.TrackStoredLambda();
		if (export_info->type == CatalogType::VIEW_ENTRY) {
			auto &view = export_info->Cast<CreateViewInfo>();
			vector<LogicalType> types;
			vector<Identifier> names;
			Binder::BindView(context, *view.query, catalog.GetName(), schema_path, nullptr, view.aliases, types, names);
		} else if (current_check) {
			auto &table = export_info->Cast<CreateTableInfo>();
			binder->BindConstraint(*current_check, table.GetTableName(), table.columns);
		}
		if (!selected->has_value()) {
			throw BinderException(argument.GetExpression(),
			                      "Cannot export \"%s\" because the stored arrow binding is unknown",
			                      export_info->GetQualifiedName().Name().GetIdentifierName());
		}
		return **selected;
	}

	LambdaArgumentScope RewriteScalarCall(FunctionExpression &function, FunctionResolution &resolved,
	                                      bool can_forward) {
		// Resolve the lambda slot with the receiver present while keeping the original dot call.
		const idx_t receiver_count = resolved.receiver ? 1 : 0;
		unique_ptr<ParsedExpression> qualified;
		if (resolved.receiver) {
			qualified = function.Copy();
			resolved.Apply(qualified->Cast<FunctionExpression>());
		}
		auto &call = qualified ? qualified->Cast<FunctionExpression>() : function;
		auto &functions = resolved.entry->Cast<ScalarFunctionCatalogEntry>().functions;
		bool use_argument_names = true;
		optional_idx unresolved;
		auto index = ExpressionBinder::GetLambdaArgumentIndex(functions, call, use_argument_names, qualifier.get(),
		                                                      nullopt, &unresolved);
		if (unresolved.IsValid() && unresolved.GetIndex() >= receiver_count &&
		    BindStoredArrow(function.GetArgumentsMutable()[unresolved.GetIndex() - receiver_count])) {
			index = unresolved;
		}
		optional_idx forwarded_index;
		if (can_forward) {
			auto &call_args = call.GetArguments();
			vector<bool> forwarded_arguments(call_args.size(), false);
			for (idx_t i = receiver_count; i < call_args.size(); i++) {
				forwarded_arguments[i] = IsForwardedParameter(call_args[i]);
			}
			const auto forwarded = LegacyNamedLambda::GetForwardedBinding(functions, call, forwarded_arguments);
			if (forwarded.ambiguous) {
				if (export_info) {
					throw BinderException(
					    function,
					    "Cannot export legacy macro \"%s\" because a forwarded argument can change function binding. "
					    "Recreate the macro using positional arguments.",
					    export_info->GetQualifiedName().Name().GetIdentifierName());
				}
				return {optional_idx(), true};
			}
			if (forwarded.positional_argument.IsValid()) {
				forwarded_index = forwarded.positional_argument;
				index = forwarded_index;
				use_argument_names = false;
			}
		}
		if (!index.IsValid() || index.GetIndex() < receiver_count) {
			return {optional_idx(), false};
		}
		auto source_index = index.GetIndex() - receiver_count;
		auto &args = function.GetArgumentsMutable();
		auto &expression = *args[source_index].GetExpressionMutable();
		const bool literal_lambda = expression.GetExpressionClass() == ExpressionClass::LAMBDA;
		const bool remove_names =
		    !use_argument_names && (literal_lambda || forwarded_index.IsValid()) &&
		    std::any_of(args.begin(), args.end(), [](const FunctionArgument &arg) { return arg.HasName(); });
		bool promote_syntax = false;
		if (literal_lambda) {
			auto &syntax = expression.Cast<LambdaExpression>().GetLambdaSyntaxTypeMutable();
			promote_syntax = syntax == LambdaSyntaxType::SINGLE_ARROW_STORAGE ||
			                 (remove_names && syntax != LambdaSyntaxType::LAMBDA_KEYWORD);
			if (promote_syntax) {
				// Stored single arrows lose their storage-specific syntax permission when printed.
				syntax = LambdaSyntaxType::LAMBDA_KEYWORD;
			}
		}
		if (remove_names) {
			for (auto &arg : args) {
				arg = FunctionArgument(std::move(arg.GetExpressionMutable()));
			}
		}
		if (remove_names || promote_syntax) {
			rewritten_calls++;
		}
		return {source_index, false};
	}

	ClientContext &context;
	Catalog &catalog;
	vector<Identifier> schema_path;
	optional_ptr<CreateInfo> export_info;
	optional_ptr<CheckConstraint> current_check;
	optional_ptr<const MacroFunction> macro;
	shared_ptr<Binder> binder;
	unique_ptr<ColumnQualifier> qualifier;
	vector<identifier_set_t> lambda_params;
	idx_t rewritten_calls = 0;
};

} // namespace

string LegacyNamedLambda::ExpressionToSQL(ClientContext &context, CatalogEntry &entry,
                                          const ParsedExpression &expression) {
	if (entry.internal) {
		return expression.ToString();
	}
	auto copy = expression.Copy();
	StoredLambdaSQLRewrite rewrite(context, entry.ParentCatalog(), entry.ParentSchema().GetSchemaPath());
	rewrite.VisitExpression(*copy);
	return copy->ToString();
}

void LegacyNamedLambda::RewriteForSQL(ClientContext &context, CatalogEntry &entry, CreateInfo &info, bool for_export) {
	if (entry.internal) {
		return;
	}
	StoredLambdaSQLRewrite rewrite(context, entry.ParentCatalog(), info.GetQualifiedName().SchemaPath(),
	                               for_export ? &info : nullptr);
	VisitStoredExpressions(info, rewrite);
	if (info.type == CatalogType::VIEW_ENTRY && rewrite.Rewritten()) {
		auto &view = info.Cast<CreateViewInfo>();
		if (!view.names.empty()) {
			view.aliases = view.names;
		}
	}
}

void LegacyNamedLambda::RewriteMacroForSQL(ClientContext &context, CatalogEntry &entry, MacroFunction &macro) {
	if (entry.internal) {
		return;
	}
	StoredLambdaSQLRewrite rewrite(context, entry.ParentCatalog(), entry.ParentSchema().GetSchemaPath());
	rewrite.VisitMacro(macro);
}

} // namespace duckdb
