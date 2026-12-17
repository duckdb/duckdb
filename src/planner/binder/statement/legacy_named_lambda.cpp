#include "duckdb/planner/legacy_named_lambda.hpp"

#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/scalar_function_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "duckdb/common/reference_map.hpp"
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
#include "duckdb/parser/expression_map.hpp"
#include "duckdb/parser/query_node/select_node.hpp"
#include "duckdb/planner/expression_binder/index_binder.hpp"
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

bool IsUntypedParameter(const MacroFunction &macro, const vector<identifier_set_t> &lambda_params,
                        const Identifier &name) {
	if (LambdaExpression::IsLambdaParameter(lambda_params, name)) {
		return false;
	}
	for (idx_t i = 0; i < macro.parameters.size(); i++) {
		if (macro.parameters[i]->Cast<ColumnRefExpression>().GetColumnName() == name) {
			// A typed parameter binds a cast around the supplied argument.
			return macro.types[i].id() == LogicalTypeId::UNKNOWN;
		}
	}
	return false;
}

bool MayForwardReceiver(const FunctionExpression &function, const MacroFunction &macro,
                        const vector<identifier_set_t> &lambda_params) {
	auto &name = function.GetQualifiedName();
	return name.Catalog().empty() && !name.Schema().empty() && IsUntypedParameter(macro, lambda_params, name.Schema());
}

class StoredLambdaCheck {
public:
	StoredLambdaCheck(ClientContext &context, Catalog &catalog, const StorageManager &storage,
	                  vector<Identifier> schema_path)
	    : context(context), catalog(catalog), storage(storage), schema_path(std::move(schema_path)) {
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

	void VisitDefault(ColumnDefinition &column) {
		VisitExpression(column.DefaultValueMutable());
	}

	void VisitCheck(CheckConstraint &check) {
		VisitExpression(*check.expression);
	}

	void VisitMacro(MacroFunction &definition) {
		macro = &definition;
		VisitMacroExpressions(definition, *this);
		macro = nullptr;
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
			                    (macro && expression_class == ExpressionClass::COLUMN_REF);
		}
		return has_name && (could_have_lambda || (macro && MayForwardReceiver(function, *macro, lambda_params)));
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
		                                         /*can_forward_lambda=*/macro != nullptr, macro)) {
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
	optional_ptr<const MacroFunction> macro;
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
				visitor.VisitDefault(mutable_column);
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
	StoredLambdaCheck check(context, catalog, *storage, info.GetQualifiedName().SchemaPath());
	VisitStoredExpressions(info, check);
}

void LegacyNamedLambda::Check(ClientContext &context, CatalogEntry &entry, const ParsedExpression &expression) {
	auto &catalog = entry.ParentCatalog();
	auto storage = LegacyLambdaStorage(catalog, entry.temporary);
	if (storage) {
		StoredLambdaCheck check(context, catalog, *storage, entry.ParentSchema().GetSchemaPath());
		auto expression_copy = expression.Copy();
		check.VisitExpression(*expression_copy);
	}
}

namespace {

class StoredLambdaSQLRewrite {
public:
	StoredLambdaSQLRewrite(ClientContext &context, Catalog &catalog, vector<Identifier> schema_path,
	                       optional_ptr<CreateInfo> info = nullptr, bool for_export = false)
	    : context(context), catalog(catalog), schema_path(std::move(schema_path)), info(info), for_export(for_export) {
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

	void VisitDefault(ColumnDefinition &column) {
		current_default = column;
		VisitExpression(column.DefaultValueMutable());
		current_default = nullptr;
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
		return !column.IsQualified() && IsUntypedParameter(*macro, lambda_params, column.GetColumnName());
	}

	bool MayForwardLambda(const FunctionExpression &function) const {
		if (!macro || (!function.UsesPositionalLambdaArguments() && !function.IsLegacyFunctionCall())) {
			return false;
		}
		auto &arguments = function.GetArguments();
		return std::any_of(arguments.begin(), arguments.end(),
		                   [](const FunctionArgument &arg) { return arg.HasName(); }) &&
		       (MayForwardReceiver(function, *macro, lambda_params) ||
		        std::any_of(arguments.begin(), arguments.end(),
		                    [&](const FunctionArgument &arg) { return IsForwardedParameter(arg); }));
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

	using ArrowBinding = shared_ptr<optional<bool>>;
	struct CallBindings {
		explicit CallBindings(const SelectNode &select) : select(select) {
		}

		struct ArgumentBinding {
			ArrowBinding selected;
			unique_ptr<CallBindings> nested;
		};

		vector<ArgumentBinding> &Slots(FunctionExpression &call) {
			// A reference to the sole FROM alias can be written with or without the qualifier.
			if (!select.from_table || select.from_table->alias.empty() ||
			    select.from_table->type == TableReferenceType::JOIN) {
				return slots[call];
			}
			auto copy = call.Copy();
			for (auto &arg : copy->Cast<FunctionExpression>().GetArgumentsMutable()) {
				if (arg.GetExpression().GetExpressionClass() != ExpressionClass::COLUMN_REF) {
					continue;
				}
				auto &names = arg.GetExpressionMutable()->Cast<ColumnRefExpression>().ColumnNamesMutable();
				if (names.size() == 2 && names[0] == select.from_table->alias) {
					names.erase(names.begin());
				}
			}
			keys.push_back(std::move(copy));
			return slots[*keys.back()];
		}

		const SelectNode &select;
		vector<unique_ptr<ParsedExpression>> keys;
		parsed_expression_map_t<vector<ArgumentBinding>> slots;
	};

	using ArrowVisitor = std::function<void(FunctionExpression &, idx_t)>;

	static void VisitArrows(ParsedExpression &expr, const ArrowVisitor &visit) {
		if (expr.GetExpressionClass() == ExpressionClass::FUNCTION) {
			auto &function = expr.Cast<FunctionExpression>();
			auto &args = function.GetArguments();
			for (idx_t i = 0; i < args.size(); i++) {
				auto &child = args[i].GetExpression();
				if (child.GetExpressionClass() == ExpressionClass::LAMBDA &&
				    child.Cast<LambdaExpression>().GetLambdaSyntaxType() == LambdaSyntaxType::SINGLE_ARROW_STORAGE) {
					visit(function, i);
				}
			}
		} else if (expr.GetExpressionClass() == ExpressionClass::SUBQUERY) {
			VisitArrows(*expr.Cast<SubqueryExpression>().Subquery()->node, visit);
		}
		ParsedExpressionIterator::EnumerateChildren(expr, [&](ParsedExpression &child) { VisitArrows(child, visit); });
	}

	static void VisitArrows(QueryNode &query, const ArrowVisitor &visit) {
		ParsedExpressionIterator::EnumerateAllQueryNodeChildren(
		    query, [&](unique_ptr<ParsedExpression> &child) { VisitArrows(*child, visit); });
	}

	void PreserveUnusedCTEs(QueryNode &node) {
		for (auto &cte : node.cte_map.map) {
			vector<ArrowBinding> pending;
			bool bound = false;
			if (!cte.second->query_node) {
				continue;
			}
			VisitArrows(*cte.second->query_node, [&](FunctionExpression &call, idx_t index) {
				auto &selected = bindings.at(call.GetArgumentsMutable()[index]);
				if (selected->has_value()) {
					bound = true;
				} else {
					pending.push_back(selected);
				}
			});
			if (!bound) {
				// An unreferenced CTE is never bound. Preserve its arrows verbatim.
				for (auto &selected : pending) {
					*selected = false;
				}
			}
		}
	}

	void ShareBindings(ParsedExpression &expr, CallBindings &calls) {
		if (expr.GetExpressionClass() == ExpressionClass::FUNCTION) {
			auto &call = expr.Cast<FunctionExpression>();
			auto &args = call.GetArgumentsMutable();
			for (idx_t i = 0; i < args.size(); i++) {
				auto &child = *args[i].GetExpressionMutable();
				if (child.GetExpressionClass() != ExpressionClass::LAMBDA) {
					continue;
				}
				auto &slots = calls.Slots(call);
				slots.resize(args.size());
				auto &slot = slots[i];
				if (child.Cast<LambdaExpression>().GetLambdaSyntaxType() == LambdaSyntaxType::SINGLE_ARROW_STORAGE) {
					auto &selected = bindings.at(args[i]);
					if (selected->has_value()) {
						slot.selected = selected;
					} else if (slot.selected) {
						selected = slot.selected;
					}
				}
				// A repeated lambda body can share readings only under the same enclosing call and argument.
				if (!slot.nested) {
					slot.nested = make_uniq<CallBindings>(calls.select);
				}
				ShareBindings(child, *slot.nested);
			}
		}
		ParsedExpressionIterator::EnumerateChildren(expr, [&](ParsedExpression &child) {
			if (expr.GetExpressionClass() != ExpressionClass::FUNCTION ||
			    child.GetExpressionClass() != ExpressionClass::LAMBDA) {
				ShareBindings(child, calls);
			}
		});
	}

	void ShareBindings(QueryNode &node) {
		if (node.type != QueryNodeType::SELECT_NODE) {
			return;
		}
		// A group can supply the projection, which in turn can supply ORDER BY.
		// Equal calls in different SELECTs can have different column types.
		auto &select = node.Cast<SelectNode>();
		CallBindings calls(select);
		auto share = [&](ParsedExpression &expr) {
			ShareBindings(expr, calls);
		};
		for (auto &expr : select.groups.group_expressions) {
			share(*expr);
		}
		for (auto &expr : select.select_list) {
			share(*expr);
		}
		if (select.having) {
			share(*select.having);
		}
		if (select.qualify) {
			share(*select.qualify);
		}
		ParsedExpressionIterator::EnumerateQueryNodeModifiers(
		    node, [&](unique_ptr<ParsedExpression> &expr) { share(*expr); });
	}

	void BindArrows() {
		auto track = [&](FunctionExpression &call, idx_t index) {
			auto &arg = call.GetArgumentsMutable()[index];
			bindings[arg] = arg.TrackStoredLambda();
		};
		if (info->type == CatalogType::VIEW_ENTRY) {
			auto &view = info->Cast<CreateViewInfo>();
			VisitArrows(*view.query->node, track);
			vector<LogicalType> types;
			vector<Identifier> names;
			Binder::BindView(context, *view.query, catalog.GetName(), schema_path, nullptr, view.aliases, types, names);
			if (std::all_of(bindings.begin(), bindings.end(),
			                [](const auto &entry) { return entry.second->has_value(); })) {
				return;
			}
			ParsedExpressionIterator::EnumerateQueryNodes(*view.query->node, [&](QueryNode &node) {
				ShareBindings(node);
				PreserveUnusedCTEs(node);
			});
		} else if (current_check) {
			auto &table = info->Cast<CreateTableInfo>();
			VisitArrows(*current_check->expression, track);
			binder->BindConstraint(*current_check, table.GetTableName(), table.columns);
		} else if (current_default) {
			VisitArrows(current_default->DefaultValueMutable(), track);
			vector<unique_ptr<Expression>> defaults;
			binder->BindDefaultValue(*current_default, defaults, catalog.GetName().GetIdentifierName(), schema_path);
		} else if (info->type == CatalogType::INDEX_ENTRY) {
			auto &index = info->Cast<CreateIndexInfo>();
			auto &table = Catalog::GetEntry<TableCatalogEntry>(context, index.GetQualifiedName().WithName(index.table));
			auto &columns = table.GetColumns();
			vector<ColumnIndex> ids;
			auto key_binder = Binder::CreateBinder(context);
			key_binder->SetSearchPath(catalog, schema_path);
			key_binder->bind_context.AddBaseTable(TableIndex(0), index.table,
			                                      StringsToIdentifiers(columns.GetColumnNames()),
			                                      columns.GetColumnTypes(), ids, table);
			IndexBinder index_binder(*key_binder, context);
			for (auto &expr : index.parsed_expressions) {
				VisitArrows(*expr, track);
			}
			for (auto &expr : index.parsed_expressions) {
				index_binder.Bind(*expr);
			}
		}
	}

	bool BindStoredArrow(FunctionArgument &argument) {
		if (!info || argument.GetExpression().Cast<LambdaExpression>().GetLambdaSyntaxType() !=
		                 LambdaSyntaxType::SINGLE_ARROW_STORAGE) {
			return false;
		}
		if (!bindings.count(argument)) {
			try {
				BindArrows();
			} catch (const std::exception &ex) {
				if (for_export || Exception::InvalidatesTransaction(ErrorData(ex).Type())) {
					throw;
				}
				// Discard partial binding results for invalidated views.
				for (auto &entry : bindings) {
					entry.second->reset();
				}
				return false;
			}
		}
		auto selected = bindings.find(argument);
		if (selected != bindings.end()) {
			const auto &binding = *selected->second;
			if (binding.has_value()) {
				return *binding;
			}
		}
		if (for_export) {
			throw BinderException(argument.GetExpression(),
			                      "Cannot export \"%s\" because the stored arrow binding is unknown",
			                      info->GetQualifiedName().Name().GetIdentifierName());
		}
		return false;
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
			for (idx_t i = 0; i < call_args.size(); i++) {
				forwarded_arguments[i] = IsForwardedParameter(call_args[i]);
			}
			const auto forwarded = LegacyNamedLambda::GetForwardedBinding(functions, call, forwarded_arguments);
			if (forwarded.ambiguous) {
				if (for_export) {
					throw BinderException(
					    function,
					    "Cannot export legacy macro \"%s\" because a forwarded argument can change function binding. "
					    "Recreate the macro using positional arguments.",
					    info->GetQualifiedName().Name().GetIdentifierName());
				}
				return {optional_idx(), true};
			}
			if (forwarded.positional_argument.IsValid()) {
				forwarded_index = forwarded.positional_argument;
				index = forwarded_index;
				use_argument_names = false;
			}
		}
		if (!index.IsValid()) {
			return {optional_idx(), false};
		}
		optional_idx source_index;
		auto &args = function.GetArgumentsMutable();
		if (index.GetIndex() >= receiver_count) {
			source_index = index.GetIndex() - receiver_count;
		}
		const bool literal_lambda =
		    source_index.IsValid() &&
		    args[source_index.GetIndex()].GetExpression().GetExpressionClass() == ExpressionClass::LAMBDA;
		const bool remove_names =
		    !use_argument_names && (literal_lambda || forwarded_index.IsValid()) &&
		    std::any_of(args.begin(), args.end(), [](const FunctionArgument &arg) { return arg.HasName(); });
		bool promote_syntax = false;
		if (literal_lambda) {
			auto &expression = *args[source_index.GetIndex()].GetExpressionMutable();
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
	optional_ptr<CreateInfo> info;
	bool for_export;
	reference_map_t<FunctionArgument, ArrowBinding> bindings;
	optional_ptr<ColumnDefinition> current_default;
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
	StoredLambdaSQLRewrite rewrite(context, entry.ParentCatalog(), info.GetQualifiedName().SchemaPath(), &info,
	                               for_export);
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
