#include "duckdb/planner/column_qualifier.hpp"

#include "duckdb/catalog/catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/scalar_function_catalog_entry.hpp"
#include "duckdb/main/settings.hpp"
#include "duckdb/parser/parsed_expression_iterator.hpp"
#include "duckdb/parser/expression/columnref_expression.hpp"
#include "duckdb/parser/expression/constant_expression.hpp"
#include "duckdb/parser/expression/function_expression.hpp"
#include "duckdb/parser/expression/lambda_expression.hpp"
#include "duckdb/parser/expression/operator_expression.hpp"
#include "duckdb/parser/expression/positional_reference_expression.hpp"
#include "duckdb/planner/expression_binder/having_binder.hpp"
#include "duckdb/planner/legacy_named_lambda.hpp"
#include "duckdb/planner/planner_extension.hpp"

namespace duckdb {

ColumnQualifier::ColumnQualifier(Binder &binder_p, optional_ptr<vector<DummyBinding>> lambda_bindings_p,
                                 optional_ptr<ColumnAliasBinder> alias_binder_p,
                                 optional_ptr<HavingBinder> having_binder_p)
    : binder(binder_p), lambda_bindings(lambda_bindings_p), alias_binder(alias_binder_p),
      having_binder(having_binder_p) {
}

Identifier ColumnQualifier::SQLValueFunctionName(const Identifier &column_name) {
	if (column_name == "current_catalog") {
		return "current_catalog";
	}
	if (column_name == "current_date") {
		return "current_date";
	}
	if (column_name == "current_schema") {
		return "current_schema";
	}
	if (column_name == "current_role") {
		return "current_role";
	}
	if (column_name == "current_time") {
		return "get_current_time";
	}
	if (column_name == "current_timestamp") {
		return "get_current_timestamp";
	}
	if (column_name == "current_user") {
		return "current_user";
	}
	if (column_name == "localtime") {
		return "current_localtime";
	}
	if (column_name == "localtimestamp") {
		return "current_localtimestamp";
	}
	if (column_name == "session_user") {
		return "session_user";
	}
	if (column_name == "user") {
		return "user";
	}
	return Identifier();
}

unique_ptr<ParsedExpression> Binder::GetSQLValueFunction(const Identifier &column_name) {
	for (auto &ext : PlannerExtension::Iterate(context)) {
		if (ext.get_sql_value_function) {
			PlannerExtensionInput input {context, *this, ext.planner_info.get()};
			unique_ptr<ParsedExpression> result;
			auto result_type = ext.get_sql_value_function(input, column_name.GetIdentifierName(), result);
			if (result_type == GetSQLValueFunctionReturnType::FINISH_BINDING || result) {
				return result;
			}
		}
	}

	auto value_function = ColumnQualifier::SQLValueFunctionName(column_name);
	if (value_function.empty()) {
		return nullptr;
	}

	vector<unique_ptr<ParsedExpression>> children;
	return make_uniq<FunctionExpression>(value_function, std::move(children));
}

unique_ptr<ParsedExpression> ColumnQualifier::CreateStructExtract(unique_ptr<ParsedExpression> base,
                                                                  const Identifier &field_name) {
	auto children = vector<unique_ptr<ParsedExpression>>::WithCapacity(2);
	children.push_back(std::move(base));
	children.push_back(ConstantExpression::String(field_name.GetIdentifierName()));
	auto extract_fun = make_uniq<OperatorExpression>(ExpressionType::STRUCT_EXTRACT, std::move(children));
	return std::move(extract_fun);
}

// Build the candidate table-qualification interpretations for a reference "[qualifiers...].table", in precedence
// order (most top-level first): "catalog + schema path" before "schema path only".
static vector<BindingAlias> GetTableQualifications(const vector<Identifier> &names, idx_t table_index) {
	auto result = vector<BindingAlias>::WithCapacity(table_index >= 1 ? 2 : 1);
	auto &table = names[table_index];
	if (table.empty()) {
		// tables cannot have an empty name
		return result;
	}
	if (table_index >= 1) {
		// interpret names[0] as the catalog and names[1..table_index-1] as the schema path
		auto schema_path = vector<Identifier>::WithCapacity(table_index - 1);
		for (idx_t i = 1; i < table_index; i++) {
			schema_path.push_back(names[i]);
		}
		result.emplace_back(names[0], std::move(schema_path), table);
	}
	// interpret all qualifiers as a (nested) schema path with no catalog
	auto schema_path = vector<Identifier>::WithCapacity(table_index);
	for (idx_t i = 0; i < table_index; i++) {
		schema_path.push_back(names[i]);
	}
	result.emplace_back(Identifier(), std::move(schema_path), table);
	return result;
}

unique_ptr<ParsedExpression> ColumnQualifier::CreateStructPack(const ColumnRefExpression &col_ref) {
	D_ASSERT(!col_ref.ColumnNames().empty());

	// the whole reference names a table - try to interpret it as "[catalog.][schema path.]table"
	ErrorData error;
	optional_ptr<Binding> binding;
	auto &names = col_ref.ColumnNames();
	for (auto &alias : GetTableQualifications(names, names.size() - 1)) {
		binding = binder.bind_context.GetBinding(alias, error);
		if (binding) {
			break;
		}
	}
	if (!binding) {
		return nullptr;
	}

	// We found the table, now create the struct_pack expression
	auto &column_names = binding->GetColumnNames();
	vector<FunctionArgument> child_expressions;
	child_expressions.reserve(column_names.size());
	for (const auto &column_name : column_names) {
		auto ref = binder.bind_context.CreateColumnReference(binding->GetBindingAlias(), column_name,
		                                                     ColumnBindType::DO_NOT_EXPAND_GENERATED_COLUMNS);
		child_expressions.emplace_back(column_name, std::move(ref));
	}
	return make_uniq<FunctionExpression>("struct_pack", std::move(child_expressions));
}

unique_ptr<ParsedExpression> ColumnQualifier::QualifyColumnName(const ParsedExpression &expr,
                                                                const Identifier &column_name, ErrorData &error,
                                                                ColumnBindType bind_type) {
	auto using_binding = binder.bind_context.GetUsingBinding(column_name);
	if (using_binding) {
		// we are referencing a USING column
		// check if we can refer to one of the base columns directly
		unique_ptr<Expression> expression;
		if (using_binding->primary_binding.IsSet()) {
			// we can! just assign the table name and re-bind
			return binder.bind_context.CreateColumnReference(using_binding->primary_binding, column_name, bind_type);
		} else {
			// we cannot! we need to bind this as COALESCE between all the relevant columns
			auto coalesce = make_uniq<OperatorExpression>(ExpressionType::OPERATOR_COALESCE);
			coalesce->GetChildrenMutable().reserve(using_binding->bindings.size());
			for (auto &entry : using_binding->bindings) {
				coalesce->GetChildrenMutable().push_back(make_uniq<ColumnRefExpression>(column_name, entry));
			}
			return std::move(coalesce);
		}
	}

	// try binding as a lambda parameter
	auto lambda_ref = LambdaRefExpression::FindMatchingBinding(lambda_bindings, column_name);
	if (lambda_ref) {
		return lambda_ref;
	}

	// find a table binding that contains this column name
	auto table_binding = binder.bind_context.GetMatchingBinding(column_name, expr);

	// throw an error if a macro parameter name conflicts with a column name
	auto is_macro_column = false;
	if (binder.macro_binding && binder.macro_binding->HasMatchingBinding(column_name)) {
		is_macro_column = true;
		if (table_binding) {
			throw BinderException(expr, "Conflicting column names for column " + column_name + "!");
		}
	}

	// bind as a macro column
	if (is_macro_column) {
		return binder.bind_context.CreateColumnReference(binder.macro_binding->GetBindingAlias(), column_name,
		                                                 bind_type);
	}

	// bind as a regular column
	if (table_binding) {
		return binder.bind_context.CreateColumnReference(table_binding->GetBindingAlias(), column_name, bind_type);
	}

	// it's not, find candidates and error
	auto similar_bindings = binder.bind_context.GetSimilarBindings(column_name);
	error = ErrorData(BinderException::ColumnNotFound(column_name, similar_bindings));
	return nullptr;
}

void ColumnQualifier::QualifyColumnNames(unique_ptr<ParsedExpression> &expr, vector<identifier_set_t> &lambda_params,
                                         const bool within_function_expression) {
	bool next_within_function_expression = false;
	switch (expr->GetExpressionType()) {
	case ExpressionType::COLUMN_REF: {
		auto &col_ref = expr->Cast<ColumnRefExpression>();

		// don't qualify lambda parameters
		if (LambdaExpression::IsLambdaParameter(lambda_params, col_ref.GetColumnName())) {
			return;
		}

		ErrorData error;
		auto new_expr = QualifyColumnName(col_ref, error);

		if (new_expr) {
			if (expr->HasAlias()) {
				// Pre-existing aliases are added to the qualified column reference
				new_expr->SetAlias(expr->GetAlias());
			} else if (within_function_expression) {
				// Qualifying the column reference may add an alias, but this needs to be removed within function
				// expressions, because the alias here means a named parameter instead of a positional parameter
				new_expr->ClearAlias();
			}

			// replace the expression with the qualified column reference
			new_expr->SetQueryLocation(col_ref.GetQueryLocation());
			expr = std::move(new_expr);
		}
		return;
	}
	case ExpressionType::POSITIONAL_REFERENCE: {
		auto &ref = expr->Cast<PositionalReferenceExpression>();
		if (!ref.HasAlias() && !within_function_expression) {
			Identifier table_name, column_name;
			auto error = binder.bind_context.BindColumn(ref, table_name, column_name);
			if (error.empty()) {
				ref.SetAlias(column_name);
			}
		}
		break;
	}
	case ExpressionType::FUNCTION: {
		// Special-handling for lambdas, which are inside function expressions.
		auto &function = expr->Cast<FunctionExpression>();
		optional_ptr<CatalogEntry> function_entry;
		if (!ExpressionBinder::IsUnnestFunction(function.FunctionName())) {
			function_entry = QualifyFunction(function, lambda_params);
		}
		if (function.IsLambdaFunction()) {
			auto scope = GetLambdaArgumentScope(function, function_entry);
			VisitFunctionChildren(function, scope, lambda_params, [&](unique_ptr<ParsedExpression> &child) {
				QualifyColumnNames(child, lambda_params, true);
			});
			return;
		}

		next_within_function_expression = true;
		break;
	}
	default: // fall through
		break;
	}

	// recurse on the child expressions
	ParsedExpressionIterator::EnumerateChildren(*expr, [&](unique_ptr<ParsedExpression> &child) {
		QualifyColumnNames(child, lambda_params, next_within_function_expression);
	});
}

bool ColumnQualifier::IsActiveLambdaParameter(const Identifier &name) {
	// while qualifying a lambda body, the parameters live in definite_lambda_params
	if (LambdaExpression::IsLambdaParameter(definite_lambda_params, name)) {
		return true;
	}
	// while binding a lambda body, the parameters live in the lambda bindings
	return LambdaRefExpression::FindMatchingBinding(lambda_bindings, name) != nullptr;
}

void FunctionResolution::Apply(FunctionExpression &function) {
	function.SetQualifiedName(std::move(name));
	if (receiver) {
		function.GetArgumentsMutable().insert(function.GetArgumentsMutable().begin(), std::move(receiver));
	}
}

static void ApplyFunctionResolution(FunctionExpression &function, FunctionResolution &resolved) {
	resolved.Apply(function);
	const bool legacy = function.IsLegacyFunctionCall();
	if (!resolved.entry || (legacy ? !function.IsLambdaFunction() : !function.UsesPositionalLambdaArguments())) {
		return;
	}
	// Pre-v2 calls can fall back to names. A forwarded lambda fixes their mapping only after substitution.
	const auto version = legacy ? StorageVersion::V1_5_0 : StorageVersion::V2_0_0;
	const bool positional =
	    resolved.entry->type == CatalogType::SCALAR_FUNCTION_ENTRY &&
	    !LegacyNamedLambda::PreservesBinding(resolved.entry->Cast<ScalarFunctionCatalogEntry>().functions, function,
	                                         version, /*can_forward_lambda=*/!legacy);
	function.SetPositionalLambdaArguments(positional);
}

optional_ptr<CatalogEntry> ColumnQualifier::QualifyFunction(const FunctionExpression &function,
                                                            unique_ptr<FunctionExpression> &qualified) {
	auto resolved = ResolveFunction(function, ColumnBindType::EXPAND_GENERATED_COLUMNS);
	if (resolved.receiver || !(resolved.name == function.GetQualifiedName()) ||
	    function.UsesPositionalLambdaArguments()) {
		qualified = unique_ptr_cast<ParsedExpression, FunctionExpression>(function.Copy());
		ApplyFunctionResolution(*qualified, resolved);
	}
	return resolved.entry;
}

optional_ptr<CatalogEntry> ColumnQualifier::QualifyFunction(FunctionExpression &function,
                                                            const vector<identifier_set_t> &lambda_params) {
	auto resolved = ResolveFunction(function, ColumnBindType::EXPAND_GENERATED_COLUMNS,
	                                OnAmbiguousQualifier::THROW_EXCEPTION, lambda_params);
	ApplyFunctionResolution(function, resolved);
	return resolved.entry;
}

FunctionResolution ColumnQualifier::ResolveFunction(const FunctionExpression &function,
                                                    ColumnBindType receiver_bind_type,
                                                    OnAmbiguousQualifier on_ambiguous,
                                                    optional_ptr<const vector<identifier_set_t>> shadowed) {
	D_ASSERT(!ExpressionBinder::IsUnnestFunction(function.FunctionName()));
	// lookup the function in the catalog
	QueryErrorContext error_context(function.GetQueryLocation());
	EntryLookupInfo function_lookup(CatalogType::SCALAR_FUNCTION_ENTRY, QualifiedName(function.FunctionName()),
	                                error_context);
	auto name = function.GetQualifiedName();
	const auto &schema = name.Schema();

	// a lone qualifier that names a lambda parameter and a search-path function is a dot call on that parameter
	if (name.Catalog().empty() && !schema.empty() && IsActiveLambdaParameter(schema)) {
		auto func = binder.GetCatalogEntry(Identifier::InvalidCatalog(), Identifier::InvalidSchema(), function_lookup,
		                                   OnEntryNotFound::RETURN_NULL);
		if (func) {
			// leave the parameter as an unqualified column reference - the lambda binding resolves it
			return {func, QualifiedName(name.Name()), make_uniq<ColumnRefExpression>(schema)};
		}
		// the function is not on the search path - fall through to the catalog and schema interpretation
	}

	// promote a lone qualifier that names an attached database to a catalog, so that "db.f()" is not mistaken for a
	// dot-call on a column named "db" by the rewrite below
	if (!binder.BindSchemaOrCatalog(name, on_ambiguous)) {
		return {nullptr, std::move(name), nullptr};
	}

	// resolve the qualification: this decides whether a leading component (e.g. "s1" in "s1.s2.my_macro()") is a
	// catalog or the outermost schema of a nested schema path. The name as written is left alone - the dot-call
	// rewrite below turns the qualification into a column reference and needs it unresolved.
	auto bound_name = Binder::BindTableName(binder.EntryRetriever(), name);
	auto func = binder.GetCatalogEntry(EntryLookupInfo(function_lookup, bound_name), OnEntryNotFound::RETURN_NULL);
	if (func || name.Schema().empty()) {
		return {func, std::move(name), nullptr};
	}
	// the schema is set - check if we can turn this the schema into a column ref
	// does this function exist in the system catalog?
	func = binder.GetCatalogEntry(Identifier::InvalidCatalog(), Identifier::InvalidSchema(), function_lookup,
	                              OnEntryNotFound::RETURN_NULL);
	if (!func) {
		// we could not find the function - bail
		return {nullptr, std::move(name), nullptr};
	}
	// the function exists in the system catalog - turn this into a dot call
	ErrorData error;
	unique_ptr<ColumnRefExpression> colref;
	if (name.Catalog().empty()) {
		colref = make_uniq<ColumnRefExpression>(name.Schema());
		// A lambda or nested macro parameter shadows the outer binding only for a dot call.
		if (shadowed && LambdaExpression::IsLambdaParameter(*shadowed, name.Schema())) {
			return {func, QualifiedName(name.Name()), std::move(colref)};
		}
	} else {
		colref = make_uniq<ColumnRefExpression>(name.Schema(), name.Catalog());
	}
	auto new_colref = QualifyColumnName(*colref, error, receiver_bind_type);
	if (!new_colref) {
		new_colref = std::move(colref);
	}
	new_colref->ClearAlias();
	// we can! transform this into a function call on the column
	// i.e. "x.lower()" becomes "lower(x)"
	return {func, QualifiedName(name.Name()), std::move(new_colref)};
}

LambdaArgumentScope ColumnQualifier::GetLambdaArgumentScope(const FunctionExpression &function,
                                                            optional_ptr<CatalogEntry> entry) {
	if (entry && entry->type == CatalogType::SCALAR_FUNCTION_ENTRY && function.IsLambdaFunction()) {
		auto &scalar = entry->Cast<ScalarFunctionCatalogEntry>();
		bool use_argument_names;
		auto syntax = Settings::Get<LambdaSyntaxSetting>(binder.context);
		return {ExpressionBinder::GetLambdaArgumentIndex(scalar.functions, function, use_argument_names, this, syntax),
		        false};
	}
	// Preserve the treatment of arrows forwarded through unexpanded macros.
	return {optional_idx(), !entry || entry->type == CatalogType::MACRO_ENTRY};
}

LambdaArgumentScope ColumnQualifier::ResolveLambdaArgumentScope(FunctionExpression &function,
                                                                optional_ptr<const vector<identifier_set_t>> shadowed) {
	if (ExpressionBinder::IsUnnestFunction(function.FunctionName())) {
		return {optional_idx(), true};
	}
	auto resolution = ResolveFunction(function, ColumnBindType::EXPAND_GENERATED_COLUMNS,
	                                  OnAmbiguousQualifier::THROW_EXCEPTION, shadowed);
	if (resolution.entry && resolution.entry->type == CatalogType::SCALAR_FUNCTION_ENTRY && resolution.receiver) {
		resolution.Apply(function);
	}
	return GetLambdaArgumentScope(function, resolution.entry);
}

void ColumnQualifier::VisitFunctionChildren(FunctionExpression &function, LambdaArgumentScope scope,
                                            vector<identifier_set_t> &lambda_params,
                                            const std::function<void(unique_ptr<ParsedExpression> &)> &visit) {
	optional_ptr<ParsedExpression> lambda_argument;
	if (scope.index.IsValid()) {
		lambda_argument = *function.GetArgumentsMutable()[scope.index.GetIndex()].GetExpressionMutable();
	}
	ParsedExpressionIterator::EnumerateChildren(function, [&](unique_ptr<ParsedExpression> &child) {
		if (child->GetExpressionClass() == ExpressionClass::LAMBDA) {
			auto &lambda = child->Cast<LambdaExpression>();
			VisitLambdaChildren(
			    lambda, lambda_argument.get() == child.get(), scope.unresolved, lambda_params,
			    [&] { visit(lambda.LeftMutable()); }, [&] { visit(lambda.RightMutable()); });
		} else {
			visit(child);
		}
	});
}

void ColumnQualifier::VisitLambdaChildren(const LambdaExpression &lambda, bool lambda_argument, bool unresolved,
                                          vector<identifier_set_t> &lambda_params,
                                          const std::function<void()> &visit_left,
                                          const std::function<void()> &visit_right) {
	const bool definite_lambda = lambda_argument || lambda.GetLambdaSyntaxType() == LambdaSyntaxType::LAMBDA_KEYWORD;
	if (definite_lambda || unresolved) {
		string error;
		auto parameters = lambda.ExtractColumnRefExpressions(error);
		if (error.empty()) {
			identifier_set_t names;
			for (auto &parameter : parameters) {
				names.emplace(parameter.get().Cast<ColumnRefExpression>().GetName());
			}
			if (definite_lambda) {
				definite_lambda_params.push_back(names);
			}
			lambda_params.push_back(std::move(names));
			visit_right();
			lambda_params.pop_back();
			if (definite_lambda) {
				definite_lambda_params.pop_back();
			}
			return;
		}
	}
	visit_left();
	visit_right();
}

unique_ptr<ParsedExpression> ColumnQualifier::QualifyColumnNameWithManyDotsInternal(const ColumnRefExpression &col_ref,
                                                                                    ErrorData &error,
                                                                                    idx_t &struct_extract_start,
                                                                                    ColumnBindType bind_type) {
	// two or more dots (i.e. "part1.part2.part3.part4...")
	// the reference can be qualified with an arbitrarily deep catalog/schema path, e.g.:
	// -> catalog.schema1.schema2...table.column.field...
	// -> schema1.schema2...table.column.field...
	// -> catalog.table.column.field...
	// -> table.column.field...
	// -> column.field...

	// we always prefer the most top-level view - i.e. we resolve the table as far to the right as possible (so the
	// leading components are treated as catalog/schema rather than column/struct fields), and within a given table
	// position we prefer treating the leading component as a catalog over a schema
	auto &names = col_ref.ColumnNames();
	// we could not find the column - remember the most specific error to return. In order of preference:
	//  2. the table qualification matched a binding, but it has no such column
	//  1. the table name matches a binding, but the catalog/schema qualification does not
	//  0. the shallowest "table.column" error (nothing matched)
	ErrorData best_error;
	idx_t best_error_priority = 0;
	// try each possible table position, from the most-qualified (table furthest to the right) to the least
	for (idx_t table_index = names.size() - 2;; table_index--) {
		auto &column_name = names[table_index + 1];
		for (auto &alias : GetTableQualifications(names, table_index)) {
			ErrorData attempt_error;
			auto binding = binder.GetMatchingBinding(alias, column_name, attempt_error);
			if (binding) {
				struct_extract_start = table_index + 2;
				return binder.bind_context.CreateColumnReference(binding->GetBindingAlias(), column_name, bind_type);
			}
			idx_t priority = 0;
			if (TableBindingExists(alias)) {
				// the full qualification matched a binding, but it has no such column
				priority = 2;
			} else if (TableNameExists(alias.GetAlias())) {
				// the table name matches a binding, but the catalog/schema qualification does not
				priority = 1;
			}
			// prefer the first (most-qualified) error of the highest priority we have seen
			if (priority > best_error_priority || (priority == best_error_priority && !best_error.HasError())) {
				best_error = std::move(attempt_error);
				best_error_priority = priority;
			}
		}
		if (table_index == 0) {
			break;
		}
	}
	// part1 could be a column
	ErrorData unused_error;
	auto result_expr = QualifyColumnName(col_ref, names[0], unused_error, bind_type);
	if (result_expr) {
		// it is! add the struct extract calls
		struct_extract_start = 1;
		return result_expr;
	}
	auto struct_pack = CreateStructPack(col_ref);
	if (struct_pack) {
		return struct_pack;
	}

	// we could not find the column - return the most specific error we encountered
	error = std::move(best_error);
	return nullptr;
}

bool ColumnQualifier::TableNameExists(const Identifier &table_name) {
	for (const auto &binding_entry : binder.bind_context.GetBindingsList()) {
		if (binding_entry->GetBindingAlias().GetAlias() == table_name) {
			return true;
		}
	}
	return false;
}

bool ColumnQualifier::TableBindingExists(const BindingAlias &alias) {
	try {
		ErrorData error;
		return binder.bind_context.GetBinding(alias, error) != nullptr;
	} catch (const std::exception &) {
		// an ambiguity between multiple matching tables still means the table qualification exists
		return true;
	}
}

unique_ptr<ParsedExpression> ColumnQualifier::QualifyColumnNameWithManyDots(const ColumnRefExpression &col_ref,
                                                                            ErrorData &error,
                                                                            ColumnBindType bind_type) {
	idx_t struct_extract_start = col_ref.ColumnNames().size();
	auto result_expr = QualifyColumnNameWithManyDotsInternal(col_ref, error, struct_extract_start, bind_type);
	if (!result_expr) {
		return nullptr;
	}

	// create a struct extract with all remaining column names
	for (idx_t i = struct_extract_start; i < col_ref.ColumnNames().size(); i++) {
		result_expr = CreateStructExtract(std::move(result_expr), col_ref.ColumnNames()[i]);
	}

	return result_expr;
}

unique_ptr<ParsedExpression> ColumnQualifier::QualifyColumnName(const ColumnRefExpression &colref, ErrorData &error,
                                                                ColumnBindType bind_type) {
	auto qualified_colref = QualifyColumnNameInternal(colref, error, bind_type);
	if (!qualified_colref) {
		if (alias_binder) {
			return alias_binder->ResolveAlias(colref);
		}
		return nullptr;
	}
	if (!having_binder) {
		return qualified_colref;
	}
	auto group_index = having_binder->TryBindGroup(*qualified_colref);
	if (group_index.IsValid()) {
		return qualified_colref;
	}
	if (having_binder->column_alias_binder.DoesColumnAliasExist(colref)) {
		return nullptr;
	}
	return qualified_colref;
}

unique_ptr<ParsedExpression> ColumnQualifier::QualifyColumnNameInternal(const ColumnRefExpression &col_ref,
                                                                        ErrorData &error, ColumnBindType bind_type) {
	if (!col_ref.IsQualified()) {
		// Try binding as a lambda parameter.
		auto lambda_ref = LambdaRefExpression::FindMatchingBinding(lambda_bindings, col_ref.GetColumnName());
		if (lambda_ref) {
			return lambda_ref;
		}
	}

	idx_t column_parts = col_ref.ColumnNames().size();

	// column names can have an arbitrary amount of dots
	// here is how the resolution works:
	if (column_parts == 1) {
		// no dots (i.e. "part1")
		// -> part1 refers to a column
		// check if we can qualify the column name with the table name
		auto qualified_col_ref = QualifyColumnName(col_ref, col_ref.GetColumnName(), error, bind_type);
		if (qualified_col_ref) {
			// we could: return it
			return qualified_col_ref;
		}
		// we could not! Try creating an implicit struct_pack
		return CreateStructPack(col_ref);
	}

	if (column_parts == 2) {
		// one dot (i.e. "part1.part2")
		// EITHER:
		// -> part1 is a table, part2 is a column
		// -> part1 is a column, part2 is a property of that column (i.e. struct_extract)

		// first check if part1 is a table, and part2 is a standard column name
		auto binding = binder.GetMatchingBinding(col_ref.ColumnNames()[0], col_ref.ColumnNames()[1], error);
		if (binding) {
			// it is! return the column reference directly
			return binder.bind_context.CreateColumnReference(binding->GetBindingAlias(), col_ref.GetColumnName(),
			                                                 bind_type);
		}

		// otherwise check if we can turn this into a struct extract
		ErrorData other_error;
		auto qualified_col_ref = QualifyColumnName(col_ref, col_ref.ColumnNames()[0], other_error, bind_type);
		if (qualified_col_ref) {
			// we could: create a struct extract
			return CreateStructExtract(std::move(qualified_col_ref), col_ref.ColumnNames()[1]);
		}
		// we could not! Try creating an implicit struct_pack
		return CreateStructPack(col_ref);
	}

	// three or more dots
	return QualifyColumnNameWithManyDots(col_ref, error, bind_type);
}

} // namespace duckdb
