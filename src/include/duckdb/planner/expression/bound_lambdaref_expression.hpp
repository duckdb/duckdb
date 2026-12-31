//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/planner/expression/bound_lambdaref_expression.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/planner/expression.hpp"

namespace duckdb {

enum class LambdaRefKind : uint8_t {
	//! A parameter of the lambda
	PARAMETER = 0,
	//! A capture of the lambda, i.e. an entry of BoundLambdaExpression::Captures()
	CAPTURE = 1
};

//! A BoundLambdaRefExpression is a reference in the body of a lambda to a parameter or to a capture of that lambda. It
//! is relative to the innermost lambda around it: the body reaches a parameter of an enclosing lambda as a capture.
//! The function that executes the body provides both in the input chunk of the body, which holds the parameters in
//! reverse order, followed by the captures.
class BoundLambdaRefExpression : public Expression {
public:
	static constexpr const ExpressionClass TYPE = ExpressionClass::BOUND_LAMBDA_REF;

public:
	BoundLambdaRefExpression(LogicalType type, LambdaRefKind kind, idx_t index);
	BoundLambdaRefExpression(Identifier alias, LogicalType type, LambdaRefKind kind, idx_t index);

public:
	LambdaRefKind Kind() const {
		return kind;
	}
	//! The index of the parameter among the parameters of the lambda, or of the capture among its captures
	idx_t Index() const {
		return index;
	}
	bool IsParameter() const {
		return kind == LambdaRefKind::PARAMETER;
	}
	bool IsCapture() const {
		return kind == LambdaRefKind::CAPTURE;
	}
	//! The position of the referenced vector in the input chunk of the body of a lambda with that many parameters
	idx_t InputIndex(idx_t parameter_count) const;
	//! The reference to a position in the input chunk of the body of a lambda with that many parameters
	static unique_ptr<Expression> FromInputIndex(Identifier alias, LogicalType type, idx_t input_index,
	                                             idx_t parameter_count);

	bool IsScalar() const override {
		return false;
	}
	bool IsFoldable() const override {
		return false;
	}

	string ToString() const override;

	bool Equals(const BaseExpression &other) const override;
	hash_t Hash() const override;

	unique_ptr<Expression> Copy() const override;

	void Serialize(Serializer &serializer) const override;
	static unique_ptr<Expression> Deserialize(Deserializer &deserializer);

private:
	//! Whether this refers to a parameter or to a capture
	LambdaRefKind kind;
	//! The index of the parameter or of the capture
	idx_t index;
};
} // namespace duckdb
