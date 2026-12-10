//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/parser/expression/function_expression.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/identifier.hpp"
#include "duckdb/common/vector.hpp"
#include "duckdb/parser/parsed_expression.hpp"
#include "duckdb/parser/qualified_name.hpp"
#include "duckdb/parser/result_modifier.hpp"
#include "duckdb/parser/keyword_helper.hpp"

namespace duckdb {

// An argument passed to a function, consisting of an optional name and an expression.
// The name is used for named arguments, and the expression is the value of the argument.
class FunctionArgument {
public:
	// NOLINTNEXTLINE (allow implicit conversions)
	FunctionArgument(unique_ptr<ParsedExpression> expression_p) : expression(std::move(expression_p)) {
	}

	FunctionArgument(Identifier name_p, unique_ptr<ParsedExpression> expression_p)
	    : name(std::move(name_p)), expression(std::move(expression_p)) {
	}

	//! Deserialization: the name in its serialized form (see Identifier::GetSerializedName)
	template <class STRING, typename = typename std::enable_if<std::is_same<STRING, string>::value>::type>
	FunctionArgument(STRING serialized_name, unique_ptr<ParsedExpression> expression_p)
	    : name(Identifier::FromSerializedName(std::move(serialized_name))), expression(std::move(expression_p)) {
	}

	const Identifier &GetName() const {
		return name;
	}

	string GetSerializedName() const {
		return name.GetSerializedName();
	}

	bool HasName() const {
		return name.IsSet();
	}

	unique_ptr<ParsedExpression> &GetExpressionMutable() {
		return expression;
	}
	const ParsedExpression &GetExpression() const {
		return *expression;
	}

	FunctionArgument Copy() const {
		auto copy = FunctionArgument(name, expression ? expression->Copy() : nullptr);
		copy.legacy_view_lambda = legacy_view_lambda;
		return copy;
	}

	bool Equals(const FunctionArgument &other) const {
		if (name.IsSet() != other.name.IsSet() || name != other.name) {
			return false;
		}
		if (expression && other.expression) {
			return expression->Equals(*other.expression);
		}
		return !expression && !other.expression;
	}

	hash_t Hash() const;

	string ToString() const {
		if (!name.IsSet()) {
			return expression->ToString();
		}
		return StringUtil::Format("%s := %s", SQLIdentifier(name), expression->ToString());
	}

	void Serialize(Serializer &serializer) const;
	static FunctionArgument Deserialize(Deserializer &deserializer);

private:
	friend class Binder;
	friend class ExpressionBinder;

	//! Share the binding decision with the stored view's argument slot across copies.
	shared_ptr<bool> legacy_view_lambda;
	Identifier name;
	unique_ptr<ParsedExpression> expression;
};

//! Represents a function call
class FunctionExpression : public ParsedExpression {
public:
	static constexpr const ExpressionClass TYPE = ExpressionClass::FUNCTION;

public:
	DUCKDB_API FunctionExpression(const QualifiedName &function_name, vector<unique_ptr<ParsedExpression>> children,
	                              unique_ptr<ParsedExpression> filter = nullptr,
	                              unique_ptr<OrderModifier> order_bys = nullptr, bool distinct = false,
	                              bool is_operator = false, bool export_state = false);
	DUCKDB_API FunctionExpression(const Identifier &function_name, vector<unique_ptr<ParsedExpression>> children,
	                              unique_ptr<ParsedExpression> filter = nullptr,
	                              unique_ptr<OrderModifier> order_bys = nullptr, bool distinct = false,
	                              bool is_operator = false, bool export_state = false);
	DUCKDB_API FunctionExpression(const QualifiedName &function_name, vector<FunctionArgument> children,
	                              unique_ptr<ParsedExpression> filter = nullptr,
	                              unique_ptr<OrderModifier> order_bys = nullptr, bool distinct = false,
	                              bool is_operator = false, bool export_state = false);
	DUCKDB_API FunctionExpression(const Identifier &function_name, vector<FunctionArgument> children,
	                              unique_ptr<ParsedExpression> filter = nullptr,
	                              unique_ptr<OrderModifier> order_bys = nullptr, bool distinct = false,
	                              bool is_operator = false, bool export_state = false);

public:
	const QualifiedName &GetQualifiedName() const {
		return qualified_name;
	}
	QualifiedName &GetQualifiedNameMutable() {
		return qualified_name;
	}
	void SetQualifiedName(QualifiedName name) {
		qualified_name = std::move(name);
	}
	void SetQualifiedName(Identifier catalog, Identifier schema, Identifier name) {
		qualified_name = QualifiedName(std::move(catalog), std::move(schema), std::move(name));
	}
	const Identifier &FunctionName() const {
		return qualified_name.Name();
	}
	void SetFunctionName(string function_name_p) {
		qualified_name = qualified_name.WithName(Identifier(std::move(function_name_p)));
	}
	bool IsOperator() const {
		return is_operator;
	}
	bool &IsOperatorMutable() {
		return is_operator;
	}
	bool Distinct() const {
		return distinct;
	}
	bool &DistinctMutable() {
		return distinct;
	}
	const unique_ptr<ParsedExpression> &Filter() const {
		return filter;
	}
	unique_ptr<ParsedExpression> &FilterMutable() {
		return filter;
	}
	const unique_ptr<OrderModifier> &OrderBy() const {
		return order_bys;
	}
	unique_ptr<OrderModifier> &OrderByMutable() {
		return order_bys;
	}
	bool ExportState() const {
		return export_state;
	}
	bool &ExportStateMutable() {
		return export_state;
	}

	string ToString() const override;

	unique_ptr<ParsedExpression> Copy() const override;

	bool Equals(const ParsedExpression &other) const override;
	hash_t Hash() const override;

	void Serialize(Serializer &serializer) const override;
	static unique_ptr<ParsedExpression> Deserialize(Deserializer &deserializer);

	void Verify() const override;

	//! Returns a pointer to the lambda expression, if the function has a lambda expression as a child, else nullptr.
	optional_ptr<ParsedExpression> IsLambdaFunction();

	bool IsLegacyFunctionCall() const {
		return is_legacy_function_call;
	}
	bool UsesPositionalLambdaArguments() const {
		return positional_lambda_arguments;
	}

	const vector<FunctionArgument> &GetArguments() const {
		return arguments;
	}
	vector<FunctionArgument> &GetArgumentsMutable() {
		return arguments;
	}

private:
	//! Whether this is a struct_pack call with an empty member name, which is rendered as a struct literal.
	//! HACK: `"" := x` does not parse because empty identifiers are rejected. Once they are allowed, remove this.
	bool RendersAsStructLiteral() const;

private:
	//! Qualified name of the function (catalog.schema.name)
	QualifiedName qualified_name;
	//! Whether or not the function is an operator, only used for rendering
	bool is_operator;
	//! List of arguments to the function
	vector<FunctionArgument> arguments;
	//! Whether or not the aggregate function is distinct, only used for aggregates
	bool distinct;
	//! Expression representing a filter, only used for aggregates
	unique_ptr<ParsedExpression> filter;
	//! Modifier representing an ORDER BY, only used for aggregates
	unique_ptr<OrderModifier> order_bys;
	//! whether this function should export its state or not
	bool export_state;

	//! Whether this function is a legacy function call, which means it was parsed from a function call that does not
	//! use the new function argument syntax. This is used to determine how to handle named arguments during binding.
	bool is_legacy_function_call = false;
	//! Catalog calls written in the v2.0 format ignored argument names when binding lambdas.
	bool positional_lambda_arguments = false;

private:
	FunctionExpression();
};
} // namespace duckdb
