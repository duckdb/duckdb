#include "duckdb/planner/collation_binding.hpp"
#include "duckdb/common/type_visitor.hpp"
#include "duckdb/common/exception/binder_exception.hpp"
#include "duckdb/catalog/catalog_entry/scalar_function_catalog_entry.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/expression/bound_cast_expression.hpp"
#include "duckdb/planner/expression/bound_comparison_expression.hpp"
#include "duckdb/planner/expression/bound_case_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_lambda_expression.hpp"
#include "duckdb/planner/expression/bound_operator_expression.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/main/settings/sql.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "duckdb/common/exception/catalog_exception.hpp"
#include <algorithm>
#include "duckdb/function/function_binder.hpp"

namespace duckdb {
Identifier CollationFunctions::GetSchema() {
	return Identifier(SCHEMA);
}

void CollationFunctions::SetCombinable(ScalarFunction &function) {
	function.GetProperties().SetProperty(COMBINABLE_PROPERTY, Value::BOOLEAN(true));
}

CollationFunction CollationFunctions::Lookup(ClientContext &context, const string &collation) {
	auto &catalog = Catalog::GetSystemCatalog(context);
	QualifiedName qualified_name(catalog.GetName(), GetSchema(), Identifier(collation));
	auto entry = catalog.GetEntry<ScalarFunctionCatalogEntry>(context, qualified_name, OnEntryNotFound::RETURN_NULL);
	if (!entry &&
	    Catalog::AutoLoadExtensionByCatalogEntry(*context.db, CatalogType::COLLATION_ENTRY, Identifier(collation))) {
		entry = catalog.GetEntry<ScalarFunctionCatalogEntry>(context, qualified_name, OnEntryNotFound::RETURN_NULL);
	}
	if (!entry) {
		auto candidates = StringUtil::TopNJaroWinkler(GetCollations(context), collation, 1);
		throw CatalogException::MissingEntry(CatalogType::COLLATION_ENTRY, Identifier(collation),
		                                     candidates.empty() ? string() : candidates[0]);
	}
	auto function = entry->functions.GetFunctionByArguments(context, {LogicalType::VARCHAR});
	if (!function) {
		throw CatalogException("Collation function \"%s\" must take a single VARCHAR argument", collation);
	}
	return CollationFunction {CollationFunctionName(GetSchema(), entry->name),
	                          function->GetProperties().GetBooleanProperty(COMBINABLE_PROPERTY)};
}

vector<string> CollationFunctions::GetCollations(ClientContext &context) {
	// only list what Lookup resolves: scalar functions in the collation schema that take a single VARCHAR
	vector<string> result;
	auto schema = Catalog::GetSystemCatalog(context).GetSchema(context, GetSchema(), OnEntryNotFound::RETURN_NULL);
	if (!schema) {
		return result;
	}
	schema->Scan(context, CatalogType::SCALAR_FUNCTION_ENTRY, [&](CatalogEntry &entry) {
		if (entry.type != CatalogType::SCALAR_FUNCTION_ENTRY) {
			return;
		}
		auto &function_entry = entry.Cast<ScalarFunctionCatalogEntry>();
		if (!FunctionBinder::SelectFunction(context, function_entry.functions, {LogicalType::VARCHAR}).IsSuccess()) {
			return;
		}
		result.push_back(entry.name.GetIdentifierName());
	});
	return result;
}

//! The collation of a VARCHAR of the given type, or empty for the binary collation
static string GetVarcharCollation(ClientContext &context, const LogicalType &sql_type, CollationType type) {
	// replace default collation with system collation
	auto str_collation = StringType::GetCollation(sql_type);
	string collation;
	if (str_collation.empty() && type != CollationType::EXPLICIT_COLLATIONS) {
		collation = Settings::Get<DefaultCollationSetting>(context);
	} else {
		collation = str_collation;
	}
	return CollationBinding::GetCanonicalCollation(collation);
}

static vector<CollationFunctionName> GetVarcharCollationFunctions(ClientContext &context, const LogicalType &sql_type,
                                                                  CollationType type) {
	if (sql_type.id() != LogicalTypeId::VARCHAR) {
		// only VARCHAR columns require collation
		return vector<CollationFunctionName>();
	}
	auto collation = GetVarcharCollation(context, sql_type, type);
	// bind the collation
	if (collation.empty()) {
		// no collation or binary collation: skip
		return vector<CollationFunctionName>();
	}
	vector<CollationFunctionName> functions;
	string non_combinable_collation;
	vector<CollationFunctionName> combinable_functions;
	unordered_set<string> collations;
	for (auto &collation_argument : StringUtil::Split(collation, ".")) {
		if (collations.count(collation_argument)) {
			// we already applied this collation
			continue;
		}
		collations.insert(collation_argument);
		auto function = CollationFunctions::Lookup(context, collation_argument);
		if (function.combinable) {
			combinable_functions.push_back(function.function);
			continue;
		}
		if (!functions.empty()) {
			throw BinderException("Cannot combine collation types %s and %s", Identifier(non_combinable_collation),
			                      Identifier(collation_argument));
		}
		non_combinable_collation = collation_argument;
		functions.push_back(function.function);
	}
	// combinable collations are applied first, in reverse order of specification
	std::reverse(combinable_functions.begin(), combinable_functions.end());
	if (type == CollationType::COMBINABLE_COLLATIONS) {
		// only apply the combinable collations
		return combinable_functions;
	}
	combinable_functions.insert(combinable_functions.end(), functions.begin(), functions.end());
	return combinable_functions;
}

static vector<CollationFunctionName> GetTimeTZCollationFunctions(ClientContext &, const LogicalType &sql_type,
                                                                 CollationType) {
	if (sql_type.id() != LogicalTypeId::TIME_TZ) {
		return vector<CollationFunctionName>();
	}
	return {CollationFunctionName(Identifier("timetz_byte_comparable"))};
}

static vector<CollationFunctionName> GetBitStringCollationFunctions(ClientContext &, const LogicalType &sql_type,
                                                                    CollationType) {
	if (sql_type.id() != LogicalTypeId::BIT) {
		return vector<CollationFunctionName>();
	}
	return {CollationFunctionName(Identifier("bitstring_byte_comparable"))};
}

static vector<CollationFunctionName> GetIntervalCollationFunctions(ClientContext &, const LogicalType &sql_type,
                                                                   CollationType) {
	if (sql_type.id() != LogicalTypeId::INTERVAL) {
		return vector<CollationFunctionName>();
	}
	return {CollationFunctionName(Identifier("normalized_interval"))};
}

static vector<CollationFunctionName> GetVariantCollationFunctions(ClientContext &, const LogicalType &sql_type,
                                                                  CollationType) {
	if (sql_type.id() != LogicalTypeId::VARIANT) {
		return vector<CollationFunctionName>();
	}
	return {CollationFunctionName(Identifier("variant_comparator"))};
}

CollationBinding::CollationBinding() {
	RegisterCollation(CollationCallback(GetVarcharCollationFunctions));
	RegisterCollation(CollationCallback(GetTimeTZCollationFunctions));
	RegisterCollation(CollationCallback(GetBitStringCollationFunctions));
	RegisterCollation(CollationCallback(GetIntervalCollationFunctions));
	RegisterCollation(CollationCallback(GetVariantCollationFunctions));
}

void CollationBinding::RegisterCollation(CollationCallback callback) {
	collations.push_back(callback);
}

//! Binds the given collation function around "source"
static unique_ptr<Expression> ApplyCollationFunction(ClientContext &context, const CollationFunctionName &function_name,
                                                     unique_ptr<Expression> source) {
	auto source_alias = source->GetAlias();
	vector<unique_ptr<Expression>> children;
	children.push_back(std::move(source));
	FunctionBinder function_binder(context);
	unique_ptr<Expression> function;
	if (function_name.schema == Identifier::DefaultSchema()) {
		function = function_binder.BindScalarFunction(function_name.schema, function_name.name, std::move(children));
	} else {
		// functions outside of the default schema, such as the collations, live in the system catalog
		auto &catalog = Catalog::GetSystemCatalog(context);
		auto entry = catalog.GetEntry<ScalarFunctionCatalogEntry>(
		    context, QualifiedName(catalog.GetName(), function_name.schema, function_name.name),
		    OnEntryNotFound::THROW_EXCEPTION);
		ErrorData error;
		function = function_binder.BindScalarFunction(*entry, std::move(children), error);
		if (!function) {
			error.Throw();
		}
	}
	function->SetAlias(source_alias);
	return function;
}

static void InvokeCollation(FunctionBinder &binder, unique_ptr<Expression> &source, const Identifier &parameter,
                            unique_ptr<Expression> body) {
	auto lambda =
	    make_uniq<BoundLambdaExpression>(ExpressionType::LAMBDA, LogicalType::LAMBDA, std::move(body), idx_t(1));
	lambda->SetParameterNames({parameter});
	auto alias = source->GetAlias();
	vector<unique_ptr<Expression>> arguments;
	arguments.push_back(std::move(lambda));
	arguments.push_back(std::move(source));
	source = binder.BindScalarFunction(Identifier::DefaultSchema(), "invoke", std::move(arguments), false, nullptr,
	                                   std::move(alias));
}

// Select by tag so a tagged NULL remains distinct from a NULL union.
static bool PushUnionCollation(ClientContext &context, unique_ptr<Expression> &source, const LogicalType &sql_type,
                               CollationType type, const CollationBinding &binding) {
	FunctionBinder binder(context);
	const Identifier parameter("x");
	BoundReferenceExpression input(parameter, sql_type, idx_t(0));
	auto &catalog = Catalog::GetSystemCatalog(context);
	auto union_value = catalog.GetEntry<ScalarFunctionCatalogEntry>(
	    context, QualifiedName(catalog.GetName(), Identifier::DefaultSchema(), "union_value"),
	    OnEntryNotFound::RETURN_NULL);
	if (!union_value) {
		return false;
	}
	vector<unique_ptr<Expression>> tag_args;
	tag_args.push_back(input.Copy());
	auto tag = binder.BindScalarFunction(Identifier::DefaultSchema(), "union_tag", std::move(tag_args));
	auto body = make_uniq<BoundCaseExpression>(sql_type);
	for (idx_t i = 0; i < UnionType::GetMemberCount(sql_type); i++) {
		const auto &member_type = UnionType::GetMemberType(sql_type, i);
		if (!TypeVisitor::Contains(member_type, LogicalTypeId::INTERVAL)) {
			continue;
		}
		const auto &name = UnionType::GetMemberName(sql_type, i);
		vector<unique_ptr<Expression>> extract_args;
		extract_args.push_back(input.Copy());
		extract_args.push_back(make_uniq<BoundConstantExpression>(Value(name.GetIdentifierName())));
		auto field = binder.BindScalarFunction(Identifier::DefaultSchema(), "union_extract", std::move(extract_args));
		if (!binding.PushCollation(context, field, member_type, type)) {
			continue;
		}

		// list_transform returns a LIST even for fixed-size ARRAY members.
		field = BoundCastExpression::AddCastToType(context, std::move(field), member_type);
		vector<pair<Identifier, unique_ptr<Expression>>> args;
		args.emplace_back(name.AsSet(), std::move(field));
		ErrorData error;
		auto value = binder.BindScalarFunction(*union_value, std::move(args), error);
		if (!value) {
			error.Throw();
		}

		BoundCaseCheck check;
		auto label = make_uniq<BoundConstantExpression>(Value::ENUM(i, tag->GetReturnType()));
		check.when_expr =
		    BoundComparisonExpression::Create(ExpressionType::COMPARE_EQUAL, tag->Copy(), std::move(label));
		check.then_expr = BoundCastExpression::AddCastToType(context, std::move(value), sql_type);
		body->CaseChecksMutable().push_back(std::move(check));
	}
	if (body->CaseChecks().empty()) {
		return false;
	}
	body->ElseMutable() = input.Copy();
	InvokeCollation(binder, source, parameter, std::move(body));
	return true;
}

//! Pushes collations into STRUCT/TUPLE fields using invoke with a lambda that rebuilds the value and preserves NULLs.
//! Evaluates the source once. Returns false if no fields require collation.
static bool PushStructCollation(ClientContext &context, unique_ptr<Expression> &source, const LogicalType &sql_type,
                                CollationType type, const CollationBinding &binding) {
	const Identifier lambda_parameter("x");
	auto lambda_parameter_expr = make_uniq<BoundReferenceExpression>(lambda_parameter, sql_type, idx_t(0));
	const bool is_tuple = sql_type.id() == LogicalTypeId::TUPLE;
	vector<unique_ptr<Expression>> fields;
	FunctionBinder function_binder(context);

	auto &child_types = StructType::GetChildTypes(sql_type);
	// check whether any field requires a collation first: binding the field extracts is linear in the number of
	// fields per field
	bool any_field_requires_collation = false;
	for (auto &child_type : child_types) {
		unique_ptr<Expression> field_ref = make_uniq<BoundReferenceExpression>(child_type.second, idx_t(0));
		if (binding.PushCollation(context, field_ref, child_type.second, type)) {
			any_field_requires_collation = true;
			break;
		}
	}
	if (!any_field_requires_collation) {
		return false;
	}

	bool requires_collation = false;
	for (idx_t i = 0; i < child_types.size(); i++) {
		vector<unique_ptr<Expression>> arguments;
		arguments.push_back(lambda_parameter_expr->Copy());
		arguments.push_back(make_uniq<BoundConstantExpression>(Value::BIGINT(NumericCast<int64_t>(i + 1))));
		auto field = function_binder.BindScalarFunction(Identifier::DefaultSchema(),
		                                                Identifier(is_tuple ? "struct_extract" : "struct_extract_at"),
		                                                std::move(arguments));
		// Wrap the extracted field in its collation functions, recursing into nested fields.
		requires_collation |= binding.PushCollation(context, field, child_types[i].second, type);
		// a STRUCT member is passed by name to struct_pack, also when that name is empty
		field->SetAlias(is_tuple ? Identifier() : child_types[i].first.AsSet());
		fields.push_back(std::move(field));
	}

	if (!requires_collation) {
		return false;
	}

	// Rebuild with the transformed field types, as the fields type can change
	auto result = function_binder.BindScalarFunction(Identifier::DefaultSchema(),
	                                                 Identifier(is_tuple ? "row" : "struct_pack"), std::move(fields));
	// A NULL struct must remain distinct from a struct containing only NULL fields.
	auto is_null = make_uniq<BoundOperatorExpression>(ExpressionType::OPERATOR_IS_NULL, LogicalType::BOOLEAN,
	                                                  lambda_parameter_expr->Copy());
	auto null_result = make_uniq<BoundConstantExpression>(Value(result->GetReturnType()));
	auto body = make_uniq<BoundCaseExpression>(std::move(is_null), std::move(null_result), std::move(result));
	InvokeCollation(function_binder, source, lambda_parameter, std::move(body));
	return true;
}

//! Pushes a collation into a LIST/ARRAY type by wrapping the source in a list_transform that applies the collation to
//! every element via a lambda. Returns false if the elements do not require collation, or if list_transform is not
//! available (i.e. the core_functions extension is not loaded).
static bool PushNestedCollation(ClientContext &context, unique_ptr<Expression> &source, const LogicalType &child_type,
                                CollationType type, const CollationBinding &binding) {
	// build a lambda body that applies the collation to the lambda parameter (a reference to the child element)
	const Identifier lambda_parameter("x");
	unique_ptr<Expression> lambda_body = make_uniq<BoundReferenceExpression>(lambda_parameter, child_type, idx_t(0));
	if (!binding.PushCollation(context, lambda_body, child_type, type)) {
		// the child type does not require collation - nothing to push
		return false;
	}

	auto &catalog = Catalog::GetSystemCatalog(context);
	auto list_transform = catalog.GetEntry<ScalarFunctionCatalogEntry>(
	    context, QualifiedName(catalog.GetName(), Identifier::DefaultSchema(), "list_transform"),
	    OnEntryNotFound::RETURN_NULL);
	if (!list_transform) {
		// list_transform is not available - cannot push the collation into the list
		return false;
	}

	auto bound_lambda =
	    make_uniq<BoundLambdaExpression>(ExpressionType::LAMBDA, LogicalType::LAMBDA, std::move(lambda_body), idx_t(1));
	bound_lambda->SetParameterNames({lambda_parameter});
	vector<unique_ptr<Expression>> children;
	children.push_back(std::move(source));
	children.push_back(std::move(bound_lambda));

	FunctionBinder function_binder(context);
	ErrorData error;
	auto function = function_binder.BindScalarFunction(*list_transform, std::move(children), error);
	if (!function) {
		error.Throw();
	}
	source = std::move(function);
	return true;
}

//! Replaces the VARCHAR fields that PushCollation collates, it leaves aliased types to the registered callbacks
template <class REPLACE>
static LogicalType ReplaceCollatedFields(const LogicalType &sql_type, const REPLACE &replace) {
	if (!sql_type.HasAlias()) {
		if (StructType::IsStruct(sql_type)) {
			auto child_types = StructType::GetChildTypes(sql_type);
			for (auto &child_type : child_types) {
				child_type.second = ReplaceCollatedFields(child_type.second, replace);
			}
			return sql_type.id() == LogicalTypeId::TUPLE ? LogicalType::TUPLE(std::move(child_types))
			                                             : LogicalType::STRUCT(std::move(child_types));
		}
		if (sql_type.id() == LogicalTypeId::LIST) {
			return LogicalType::LIST(ReplaceCollatedFields(ListType::GetChildType(sql_type), replace));
		}
		if (sql_type.id() == LogicalTypeId::ARRAY) {
			return LogicalType::ARRAY(ReplaceCollatedFields(ArrayType::GetChildType(sql_type), replace),
			                          ArrayType::GetSize(sql_type));
		}
	}
	return sql_type.id() == LogicalTypeId::VARCHAR ? replace(sql_type) : sql_type;
}

LogicalType CollationBinding::GetCollatedType(ClientContext &context, const LogicalType &sql_type, CollationType type) {
	// the collation that PushCollation applies to each field
	return ReplaceCollatedFields(sql_type, [&](const LogicalType &varchar_type) {
		auto collation = GetVarcharCollation(context, varchar_type, type);
		return collation.empty() ? varchar_type : LogicalType::VARCHAR_COLLATION(std::move(collation));
	});
}

LogicalType CollationBinding::AddCollations(const LogicalType &pushed_type, const LogicalType &collated_type) {
	if (collated_type.id() == LogicalTypeId::VARCHAR) {
		return HasCollation(collated_type) ? collated_type : pushed_type;
	}
	if (pushed_type.HasAlias()) {
		return pushed_type;
	}
	if (StructType::IsStruct(pushed_type) && StructType::IsStruct(collated_type) &&
	    StructType::GetChildCount(pushed_type) == StructType::GetChildCount(collated_type)) {
		auto children = StructType::GetChildTypes(pushed_type);
		for (idx_t i = 0; i < children.size(); i++) {
			children[i].second = AddCollations(children[i].second, StructType::GetChildType(collated_type, i));
		}
		return pushed_type.id() == LogicalTypeId::TUPLE ? LogicalType::TUPLE(std::move(children))
		                                                : LogicalType::STRUCT(std::move(children));
	}
	// list_transform collates the elements of an array into a list
	if (pushed_type.id() == LogicalTypeId::LIST &&
	    (collated_type.id() == LogicalTypeId::LIST || collated_type.id() == LogicalTypeId::ARRAY)) {
		auto &collated_child = collated_type.id() == LogicalTypeId::LIST ? ListType::GetChildType(collated_type)
		                                                                 : ArrayType::GetChildType(collated_type);
		return LogicalType::LIST(AddCollations(ListType::GetChildType(pushed_type), collated_child));
	}
	if (pushed_type.id() == LogicalTypeId::ARRAY && collated_type.id() == LogicalTypeId::ARRAY) {
		return LogicalType::ARRAY(
		    AddCollations(ArrayType::GetChildType(pushed_type), ArrayType::GetChildType(collated_type)),
		    ArrayType::GetSize(pushed_type));
	}
	return pushed_type;
}

bool CollationBinding::HasCollation(const LogicalType &type) {
	return TypeVisitor::Contains(type, [](const LogicalType &child) {
		return child.id() == LogicalTypeId::VARCHAR && !StringType::GetCollation(child).empty();
	});
}

string CollationBinding::GetCanonicalCollation(const string &collation) {
	auto lower = StringUtil::Lower(collation);
	return lower == "binary" || lower == "c" || lower == "posix" ? string() : lower;
}

LogicalType CollationBinding::RemoveCollations(const LogicalType &type) {
	return ReplaceCollatedFields(type, [](const LogicalType &varchar_type) {
		return StringType::GetCollation(varchar_type).empty() ? varchar_type : LogicalType::VARCHAR;
	});
}

LogicalType CollationBinding::NormalizeCollations(const LogicalType &type) {
	return TypeVisitor::VisitReplace(type, [](const LogicalType &child) -> LogicalType {
		auto collation = child.id() == LogicalTypeId::VARCHAR ? StringType::GetCollation(child) : string();
		if (collation.empty()) {
			return child;
		}
		auto canonical = GetCanonicalCollation(collation);
		return canonical.empty() ? LogicalType::VARCHAR : LogicalType::VARCHAR_COLLATION(std::move(canonical));
	});
}

optional_ptr<const Expression> CollationBinding::GetCollationSource(ClientContext &context, const Expression &collated,
                                                                    const LogicalType &sql_type) const {
	// the collation functions take the expression they collate as their first argument
	reference<const Expression> candidate = collated;
	while (candidate.get().GetExpressionClass() == ExpressionClass::BOUND_FUNCTION) {
		auto &children = candidate.get().Cast<BoundFunctionExpression>().GetChildren();
		if (children.empty()) {
			break;
		}
		candidate = *children[0];
		auto pushed = candidate.get().Copy();
		if (PushCollation(context, pushed, sql_type, CollationType::EXPLICIT_COLLATIONS) && pushed->Equals(collated)) {
			return &candidate.get();
		}
	}
	return nullptr;
}

bool CollationBinding::PushCollation(ClientContext &context, unique_ptr<Expression> &source,
                                     const LogicalType &sql_type, CollationType type) const {
	// Leave collation of aliased structs, lists and arrays to the registered callbacks.
	if (!sql_type.HasAlias()) {
		if (sql_type.id() == LogicalTypeId::UNION && TypeVisitor::Contains(sql_type, LogicalTypeId::INTERVAL)) {
			// An interval member must not change comparison semantics for unrelated fields.
			CollationBinding intervals;
			intervals.collations = {CollationCallback(GetIntervalCollationFunctions)};
			return PushUnionCollation(context, source, sql_type, type, intervals);
		}
		if (StructType::IsStruct(sql_type)) {
			return PushStructCollation(context, source, sql_type, type, *this);
		}
		if (sql_type.id() == LogicalTypeId::LIST) {
			return PushNestedCollation(context, source, ListType::GetChildType(sql_type), type, *this);
		}
		if (sql_type.id() == LogicalTypeId::ARRAY) {
			return PushNestedCollation(context, source, ArrayType::GetChildType(sql_type), type, *this);
		}
	}
	for (auto &collation : collations) {
		auto functions = collation.get_collation_functions(context, sql_type, type);
		if (functions.empty()) {
			continue;
		}
		// successfully retrieved the collation functions - apply them to the source expression
		for (auto &function_name : functions) {
			source = ApplyCollationFunction(context, function_name, std::move(source));
		}
		return true;
	}
	return false;
}

} // namespace duckdb
