#include "duckdb/main/client_context.hpp"
#include "duckdb/main/database_manager.hpp"
#include "duckdb/main/settings.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/common/types/decimal.hpp"
#include "duckdb/execution/expression_executor.hpp"
#include "duckdb/parser/expression/constant_expression.hpp"
#include "duckdb/parser/expression/type_expression.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression_binder.hpp"
#include "duckdb/planner/expression_binder/constant_binder.hpp"
#include "duckdb/catalog/catalog_entry/type_catalog_entry.hpp"

namespace duckdb {

static bool IsValidTypeLookup(optional_ptr<CatalogEntry> entry) {
	if (!entry) {
		return false;
	}
	return entry->Cast<TypeCatalogEntry>().user_type.id() != LogicalTypeId::INVALID;
}

LogicalType Binder::BindTypeExpression(const TypeExpression &type_expr, idx_t stack_depth) {
	auto max_expression_depth = Settings::Get<MaxExpressionDepthSetting>(context);
	if (stack_depth >= max_expression_depth) {
		throw BinderException("Max expression depth limit of %lld exceeded. Use \"SET max_expression_depth TO x\" to "
		                      "increase the maximum expression depth.",
		                      max_expression_depth);
	}

	auto &type_name = type_expr.GetTypeName();
	QueryErrorContext error_context(type_expr);
	EntryLookupInfo type_lookup(CatalogType::TYPE_ENTRY, QualifiedName(type_name), error_context);

	optional_ptr<CatalogEntry> entry = nullptr;
	auto &qualified_name = type_expr.GetQualifiedName();

	if (qualified_name.Path().size() == 1) {
		if (!DatabaseManager::Get(context).HasAttachedDatabase()) {
			entry = entry_retriever.GetEntry(
			    EntryLookupInfo(type_lookup, QualifiedName(Identifier::SystemCatalog(), Identifier(), type_name)));
		} else {
			entry = entry_retriever.GetEntry(type_lookup, OnEntryNotFound::RETURN_NULL);
			if (!IsValidTypeLookup(entry)) {
				entry = entry_retriever.GetEntry(
				    EntryLookupInfo(type_lookup,
				                    QualifiedName(Identifier::SystemCatalog(), Identifier::DefaultSchema(), type_name)),
				    OnEntryNotFound::THROW_EXCEPTION);
			}
		}
	} else {
		// Resolve the qualification the same way a table reference is resolved: a leading component is the catalog when
		// it names an attached database, and otherwise the outermost schema of a (possibly nested) schema path.
		auto bound_name = Binder::BindTableName(entry_retriever, qualified_name);
		auto &type_catalog = bound_name.Catalog();
		bool is_qualified = bound_name.Path().size() > 1;

		if (type_catalog.empty() && !DatabaseManager::Get(context).HasAttachedDatabase()) {
			// Look in the system catalog if no catalog was specified
			entry = entry_retriever.GetEntry(
			    EntryLookupInfo(type_lookup, bound_name.WithCatalog(Identifier::SystemCatalog())));
		} else {
			// Try to search from most specific to least specific
			// The search path should already have been set to the correct catalog/schema,
			// in case we are looking for a type in the same schema as a table we are creating

			entry = entry_retriever.GetEntry(EntryLookupInfo(type_lookup, bound_name), OnEntryNotFound::RETURN_NULL);

			if (!IsValidTypeLookup(entry)) {
				if (is_qualified) {
					// re-run the lookup to report the qualification that was given
					entry = entry_retriever.GetEntry(EntryLookupInfo(type_lookup, bound_name),
					                                 OnEntryNotFound::THROW_EXCEPTION);
				}
				entry = entry_retriever.GetEntry(
				    EntryLookupInfo(type_lookup, QualifiedName(type_catalog, Identifier::InvalidSchema(),
				                                               type_lookup.GetEntryIdentifier())),
				    OnEntryNotFound::RETURN_NULL);
			}
			if (!IsValidTypeLookup(entry)) {
				entry = entry_retriever.GetEntry(
				    EntryLookupInfo(type_lookup, QualifiedName(Identifier::InvalidCatalog(), Identifier::InvalidSchema(),
				                                               type_lookup.GetEntryIdentifier())),
				    OnEntryNotFound::RETURN_NULL);
			}
			if (!IsValidTypeLookup(entry)) {
				entry = entry_retriever.GetEntry(
				    EntryLookupInfo(type_lookup, QualifiedName(Identifier::SystemCatalog(), Identifier::DefaultSchema(),
				                                               type_lookup.GetEntryIdentifier())),
				    OnEntryNotFound::THROW_EXCEPTION);
			}
		}
	}

	// By this point we have to have found a type in the catalog
	D_ASSERT(entry != nullptr);
	auto &type_entry = entry->Cast<TypeCatalogEntry>();

	// Now handle type parameters
	auto &unbound_parameters = type_expr.GetChildren();
	vector<TypeArgument> bound_parameters;
	if (!unbound_parameters.empty()) {
		bound_parameters.reserve(unbound_parameters.size());
		for (auto &param : unbound_parameters) {
			// The location comes from the parsed parameter, not the bound one.
			// Binding may have rewritten it into something with no corresponding source text.
			auto location = param->GetQueryLocation();

			if (param->GetExpressionClass() == ExpressionClass::TYPE) {
				auto child_type = BindTypeExpression(param->Cast<TypeExpression>(), stack_depth + 1);
				bound_parameters.emplace_back(param->GetAlias().GetIdentifierName(), Value::TYPE(std::move(child_type)),
				                              location);
				continue;
			}
			if (param->GetExpressionClass() == ExpressionClass::CONSTANT) {
				auto value = param->Cast<ConstantExpression>().GetLiteral().ToValue();
				if (value.type().id() == LogicalTypeId::DECIMAL) {
					const auto width = DecimalType::GetWidth(value.type());
					const auto limit = GetDecimalWidthLimit();
					if (width > limit.width) {
						throw BinderException(
						    *param, "Decimal literal of %u digits exceeds the maximum DECIMAL width of %u (%s)", width,
						    limit.width, limit.hint);
					}
				}
				bound_parameters.emplace_back(param->GetAlias().GetIdentifierName(), std::move(value), location);
				continue;
			}

			// Otherwise, try to fold it to a constant value
			ConstantBinder param_binder(*this, context, StringUtil::Format("Type parameter for type %s", type_name));
			param_binder.ContinueStackDepth(stack_depth);

			auto expr = param->Copy();
			auto bound_expr = param_binder.Bind(expr);

			if (!bound_expr->IsFoldable()) {
				throw BinderException(type_expr, "Type parameter expression for type %s is not a constant", type_name);
			}

			// Shortcut for constant expressions
			if (bound_expr->GetExpressionClass() == ExpressionClass::BOUND_CONSTANT) {
				auto &const_expr = bound_expr->Cast<BoundConstantExpression>();
				bound_parameters.emplace_back(param->GetAlias().GetIdentifierName(), const_expr.GetValue(), location);
				continue;
			}

			// Otherwise we need to evaluate the expression
			auto bound_param = ExpressionExecutor::EvaluateScalar(context, *bound_expr);
			bound_parameters.emplace_back(param->GetAlias().GetIdentifierName(), std::move(bound_param), location);
		}
	}

	// Select the matching constructor and call it, binding decimals within the limit of the binder
	const auto decimal_width_limit = GetDecimalWidthLimit();
	return type_entry.constructors.Bind(context, type_entry.user_type, bound_parameters, type_expr.GetQueryLocation(),
	                                    &decimal_width_limit);
}

BindResult ExpressionBinder::BindExpression(TypeExpression &type_expr, idx_t depth) {
	auto result_type = binder.BindTypeExpression(type_expr, stack_depth);
	auto result_expr = make_uniq<BoundConstantExpression>(Value::TYPE(std::move(result_type)), Identifier(),
	                                                      type_expr.GetQueryLocation());
	return BindResult(std::move(result_expr));
}

} // namespace duckdb
