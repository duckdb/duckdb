#include "duckdb/planner/collation_binding.hpp"
#include "duckdb/common/type_visitor.hpp"
#include "duckdb/common/exception/binder_exception.hpp"
#include "duckdb/catalog/catalog_entry/scalar_function_catalog_entry.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/expression/bound_case_expression.hpp"
#include "duckdb/planner/expression/bound_cast_expression.hpp"
#include "duckdb/function/builtin_function_lookup.hpp"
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

//! Looks up a scalar function that lives in the core_functions extension, returning NULL if it is not loaded
static optional_ptr<ScalarFunctionCatalogEntry> LookupOptionalFunction(ClientContext &context, const char *name) {
	auto &catalog = Catalog::GetSystemCatalog(context);
	return catalog.GetEntry<ScalarFunctionCatalogEntry>(
	    context, QualifiedName(catalog.GetName(), Identifier::DefaultSchema(), Identifier(name)),
	    OnEntryNotFound::RETURN_NULL);
}

//! Wraps a rebuilt value in an invoke with a lambda, so that the source is evaluated once even when several of its
//! parts need collations
static void WrapInInvoke(ClientContext &context, unique_ptr<Expression> &source, const Identifier &lambda_parameter,
                         unique_ptr<Expression> body) {
	auto lambda =
	    make_uniq<BoundLambdaExpression>(ExpressionType::LAMBDA, LogicalType::LAMBDA, std::move(body), idx_t(1));
	lambda->SetParameterNames({lambda_parameter});

	auto source_alias = source->GetAlias();
	vector<unique_ptr<Expression>> arguments;
	arguments.push_back(std::move(lambda));
	arguments.push_back(std::move(source));
	FunctionBinder function_binder(context);
	source = function_binder.BindScalarFunction(Identifier::DefaultSchema(), "invoke", std::move(arguments), false,
	                                            nullptr, std::move(source_alias));
}

//! Rebuilds a value from its collated fields inside an invoke with a lambda, evaluating the source once
static void PushFieldCollation(ClientContext &context, unique_ptr<Expression> &source,
                               const Identifier &lambda_parameter, const Expression &lambda_parameter_expr,
                               vector<unique_ptr<Expression>> fields, bool is_tuple) {
	FunctionBinder function_binder(context);
	// Rebuild with the transformed field types, as the fields type can change
	auto result = function_binder.BindScalarFunction(Identifier::DefaultSchema(),
	                                                 Identifier(is_tuple ? "row" : "struct_pack"), std::move(fields));
	// A NULL value must remain distinct from one containing only NULL fields.
	auto is_null = make_uniq<BoundOperatorExpression>(ExpressionType::OPERATOR_IS_NULL, LogicalType::BOOLEAN,
	                                                  lambda_parameter_expr.Copy());
	auto null_result = make_uniq<BoundConstantExpression>(Value(result->GetReturnType()));
	auto body = make_uniq<BoundCaseExpression>(std::move(is_null), std::move(null_result), std::move(result));
	WrapInInvoke(context, source, lambda_parameter, std::move(body));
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

	PushFieldCollation(context, source, lambda_parameter, *lambda_parameter_expr, std::move(fields), is_tuple);
	return true;
}

//! Builds the body of the lambda that collates one element: a reference to the element wrapped in its collation
//! functions. Returns NULL if the element type does not require collation, which is also how the callers below learn
//! that there is nothing to push, without building the body twice.
static unique_ptr<Expression> BuildCollatedElement(ClientContext &context, const Identifier &lambda_parameter,
                                                   const LogicalType &child_type, CollationType type,
                                                   const CollationBinding &binding) {
	unique_ptr<Expression> lambda_body = make_uniq<BoundReferenceExpression>(lambda_parameter, child_type, idx_t(0));
	if (!binding.PushCollation(context, lambda_body, child_type, type)) {
		return nullptr;
	}
	return lambda_body;
}

//! Wraps the source in a list_transform that applies an already-built collated element body to every element
static void WrapInListTransform(ClientContext &context, unique_ptr<Expression> &source,
                                const Identifier &lambda_parameter, unique_ptr<Expression> lambda_body,
                                const ScalarFunctionCatalogEntry &list_transform) {
	auto bound_lambda =
	    make_uniq<BoundLambdaExpression>(ExpressionType::LAMBDA, LogicalType::LAMBDA, std::move(lambda_body), idx_t(1));
	bound_lambda->SetParameterNames({lambda_parameter});
	vector<unique_ptr<Expression>> children;
	children.push_back(std::move(source));
	children.push_back(std::move(bound_lambda));

	FunctionBinder function_binder(context);
	ErrorData error;
	auto function = function_binder.BindScalarFunction(list_transform, std::move(children), error);
	if (!function) {
		error.Throw();
	}
	source = std::move(function);
}

//! Pushes a collation into a LIST/ARRAY type by wrapping the source in a list_transform that applies the collation to
//! every element via a lambda. Returns false if the elements do not require collation, or if list_transform is not
//! available (i.e. the core_functions extension is not loaded).
static bool PushNestedCollation(ClientContext &context, unique_ptr<Expression> &source, const LogicalType &child_type,
                                CollationType type, const CollationBinding &binding) {
	const Identifier lambda_parameter("x");
	auto lambda_body = BuildCollatedElement(context, lambda_parameter, child_type, type, binding);
	if (!lambda_body) {
		// the child type does not require collation - nothing to push
		return false;
	}

	auto list_transform = LookupOptionalFunction(context, "list_transform");
	if (!list_transform) {
		// list_transform is not available - cannot push the collation into the list
		return false;
	}

	WrapInListTransform(context, source, lambda_parameter, std::move(lambda_body), *list_transform);
	return true;
}

//! Pushes a collation into a MAP by rewriting it into its entry list, which the LIST path then collates. Maps are
//! already compared as their entries, so the rewrite preserves comparison semantics. Returns false if the entries do
//! not require collation, or if the required functions are not available.
static bool PushMapCollation(ClientContext &context, unique_ptr<Expression> &source, const LogicalType &sql_type,
                             CollationType type, const CollationBinding &binding) {
	auto &entry_type = ListType::GetChildType(sql_type);
	// collate an entry once: the body says whether the map needs rewriting at all, and it is the body the entry list
	// is transformed with below. Building it here instead of letting the LIST path build its own saves collating the
	// entries a second time at this level. It does not make the whole walk linear in the nesting depth: the entries
	// are STRUCTs, and PushStructCollation still probes its fields before collating them.
	const Identifier lambda_parameter("x");
	auto lambda_body = BuildCollatedElement(context, lambda_parameter, entry_type, type, binding);
	if (!lambda_body) {
		return false;
	}
	auto map_entries = LookupOptionalFunction(context, "map_entries");
	auto list_transform = LookupOptionalFunction(context, "list_transform");
	// the rewrite changes the type, so bail out before it when either function is unavailable
	if (!map_entries || !list_transform) {
		return false;
	}

	vector<unique_ptr<Expression>> arguments;
	arguments.push_back(std::move(source));
	FunctionBinder function_binder(context);
	ErrorData error;
	auto entries = function_binder.BindScalarFunction(*map_entries, std::move(arguments), error);
	if (!entries) {
		error.Throw();
	}
	source = std::move(entries);
	WrapInListTransform(context, source, lambda_parameter, std::move(lambda_body), *list_transform);
	return true;
}

//! Pushes collations into UNION members, rebuilding the value as a UNION of the same shape whose members carry their
//! collations. The rebuilt value stays a UNION so that it keeps union comparison semantics: a STRUCT of the tag and
//! the members would compare two NULL members as equal, where a UNION leaves that comparison unknown. Returns false
//! if no member requires collation, or if the union functions are not available.
static bool PushUnionCollation(ClientContext &context, unique_ptr<Expression> &source, const LogicalType &sql_type,
                               CollationType type, const CollationBinding &binding) {
	auto union_tag = LookupOptionalFunction(context, "union_tag");
	auto union_extract = LookupOptionalFunction(context, "union_extract");
	auto union_value = LookupOptionalFunction(context, "union_value");
	if (!union_tag || !union_extract || !union_value) {
		return false;
	}

	const auto member_count = UnionType::GetMemberCount(sql_type);
	const Identifier lambda_parameter("x");
	auto lambda_parameter_expr = make_uniq<BoundReferenceExpression>(lambda_parameter, sql_type, idx_t(0));
	FunctionBinder function_binder(context);
	ErrorData error;

	// collate every member, and record the member types that the rebuilt union carries
	bool any_member_requires_collation = false;
	vector<unique_ptr<Expression>> members;
	child_list_t<LogicalType> member_types;
	for (idx_t i = 0; i < member_count; i++) {
		auto &member_type = UnionType::GetMemberType(sql_type, i);
		auto &member_name = UnionType::GetMemberName(sql_type, i);
		vector<unique_ptr<Expression>> arguments;
		arguments.push_back(lambda_parameter_expr->Copy());
		arguments.push_back(make_uniq<BoundConstantExpression>(Value(member_name.GetIdentifierName())));
		auto member = function_binder.BindScalarFunction(*union_extract, std::move(arguments), error);
		if (!member) {
			error.Throw();
		}
		// Wrap the extracted member in its collation functions, recursing into nested members.
		any_member_requires_collation |= binding.PushCollation(context, member, member_type, type);
		member_types.emplace_back(member_name, member->GetReturnType());
		members.push_back(std::move(member));
	}
	if (!any_member_requires_collation) {
		return false;
	}
	auto rebuilt_type = LogicalType::UNION(std::move(member_types));

	// the tag says which member to rebuild. It is an ENUM over the member names, and it is compared as that ENUM:
	// comparing it as text would apply the default collation to the member names, so that two members whose names
	// are equal under that collation would be rebuilt from one another.
	vector<unique_ptr<Expression>> tag_arguments;
	tag_arguments.push_back(lambda_parameter_expr->Copy());
	auto tag = function_binder.BindScalarFunction(*union_tag, std::move(tag_arguments), error);
	if (!tag) {
		error.Throw();
	}
	auto tag_type = tag->GetReturnType();
	// Resolve equality through the catalog so extensions using the planner do not link the comparison executors.
	auto equal = GetBuiltinScalarFunction(context, "=", {tag_type, tag_type});

	auto body = make_uniq<BoundCaseExpression>(rebuilt_type);
	for (idx_t i = 0; i < member_count; i++) {
		BoundCaseCheck check;
		vector<unique_ptr<Expression>> operands;
		operands.push_back(tag->Copy());
		operands.push_back(make_uniq<BoundConstantExpression>(Value::ENUM(i, tag_type)));
		check.when_expr =
		    make_uniq<BoundFunctionExpression>(BoundScalarFunction(equal), std::move(operands), nullptr, true);
		// union_value names the member it builds with the name of its keyword argument
		vector<pair<Identifier, unique_ptr<Expression>>> value_arguments;
		value_arguments.emplace_back(UnionType::GetMemberName(sql_type, i).AsSet(), std::move(members[i]));
		auto value = function_binder.BindScalarFunction(*union_value, std::move(value_arguments), error);
		if (!value) {
			error.Throw();
		}
		// union_value builds a union of the one member, so widen it to the whole rebuilt type
		check.then_expr = BoundCastExpression::AddCastToType(context, std::move(value), rebuilt_type);
		body->CaseChecksMutable().push_back(std::move(check));
	}
	// a NULL union has no tag, so no member matches and the rebuilt value is NULL as well
	body->ElseMutable() = make_uniq<BoundConstantExpression>(Value(rebuilt_type));

	WrapInInvoke(context, source, lambda_parameter, std::move(body));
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
		if (sql_type.id() == LogicalTypeId::MAP) {
			return LogicalType::MAP(ReplaceCollatedFields(MapType::KeyType(sql_type), replace),
			                        ReplaceCollatedFields(MapType::ValueType(sql_type), replace));
		}
		if (sql_type.id() == LogicalTypeId::UNION) {
			child_list_t<LogicalType> members;
			for (idx_t i = 0; i < UnionType::GetMemberCount(sql_type); i++) {
				members.emplace_back(UnionType::GetMemberName(sql_type, i),
				                     ReplaceCollatedFields(UnionType::GetMemberType(sql_type, i), replace));
			}
			return LogicalType::UNION(std::move(members));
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
	// map_entries collates the entries of a map into a list of entry structs
	if (pushed_type.id() == LogicalTypeId::LIST && collated_type.id() == LogicalTypeId::MAP) {
		return LogicalType::LIST(
		    AddCollations(ListType::GetChildType(pushed_type), ListType::GetChildType(collated_type)));
	}
	// the union rebuild keeps the union shape, with every member carrying its collations
	if (pushed_type.id() == LogicalTypeId::UNION && collated_type.id() == LogicalTypeId::UNION &&
	    UnionType::GetMemberCount(pushed_type) == UnionType::GetMemberCount(collated_type)) {
		child_list_t<LogicalType> members;
		for (idx_t i = 0; i < UnionType::GetMemberCount(pushed_type); i++) {
			members.emplace_back(
			    UnionType::GetMemberName(pushed_type, i),
			    AddCollations(UnionType::GetMemberType(pushed_type, i), UnionType::GetMemberType(collated_type, i)));
		}
		return LogicalType::UNION(std::move(members));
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
	// Leave collation of aliased nested types to the registered callbacks.
	if (!sql_type.HasAlias()) {
		if (StructType::IsStruct(sql_type)) {
			return PushStructCollation(context, source, sql_type, type, *this);
		}
		if (sql_type.id() == LogicalTypeId::LIST) {
			return PushNestedCollation(context, source, ListType::GetChildType(sql_type), type, *this);
		}
		if (sql_type.id() == LogicalTypeId::ARRAY) {
			return PushNestedCollation(context, source, ArrayType::GetChildType(sql_type), type, *this);
		}
		if (sql_type.id() == LogicalTypeId::MAP) {
			return PushMapCollation(context, source, sql_type, type, *this);
		}
		if (sql_type.id() == LogicalTypeId::UNION) {
			return PushUnionCollation(context, source, sql_type, type, *this);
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
