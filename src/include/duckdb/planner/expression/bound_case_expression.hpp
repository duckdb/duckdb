//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/planner/expression/bound_case_expression.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/planner/expression.hpp"

namespace duckdb {

//! Reads the innermost active CASE operand. Its value is scoped to that CASE's body:
//! optimizers moving a subtree out of the body must keep any free operand references in scope.
//! A nested CASE evaluates its own operand in the enclosing scope before entering its body.
class BoundCaseOperandExpression : public Expression {
public:
	static constexpr const ExpressionClass TYPE = ExpressionClass::BOUND_CASE_OPERAND;

	static bool HasFreeReference(const Expression &expr);

	explicit BoundCaseOperandExpression(LogicalType type)
	    : Expression(ExpressionType::CASE_OPERAND, TYPE, std::move(type)) {
	}
	bool IsFoldable() const override {
		return false;
	}
	bool IsScalar() const override {
		return false;
	}
	string ToString() const override {
		return "<case operand>";
	}
	unique_ptr<Expression> Copy() const override {
		auto result = make_uniq<BoundCaseOperandExpression>(return_type);
		result->CopyProperties(*this);
		return std::move(result);
	}
	void Serialize(Serializer &serializer) const override;
	static unique_ptr<Expression> Deserialize(Deserializer &deserializer);
};

struct BoundCaseCheck {
	unique_ptr<Expression> when_expr;
	unique_ptr<Expression> then_expr;

	void Serialize(Serializer &serializer) const;
	static BoundCaseCheck Deserialize(Deserializer &deserializer);
};

class BoundCaseExpression : public Expression {
public:
	static constexpr const ExpressionClass TYPE = ExpressionClass::BOUND_CASE;

public:
	explicit BoundCaseExpression(LogicalType type);
	BoundCaseExpression(unique_ptr<Expression> when_expr, unique_ptr<Expression> then_expr,
	                    unique_ptr<Expression> else_expr);

public:
	bool UseLegacySerialization() const {
		return operand != nullptr;
	}
	void LegacySerialize(Serializer &serializer) const;
	const unique_ptr<Expression> &Operand() const {
		return operand;
	}
	unique_ptr<Expression> &OperandMutable() {
		return operand;
	}
	const vector<BoundCaseCheck> &CaseChecks() const {
		return case_checks;
	}
	vector<BoundCaseCheck> &CaseChecksMutable() {
		return case_checks;
	}
	const Expression &Else() const {
		return *else_expr;
	}
	const unique_ptr<Expression> &ElseExpression() const {
		return else_expr;
	}
	unique_ptr<Expression> &ElseMutable() {
		return else_expr;
	}

public:
	string ToString() const override;

	bool Equals(const BaseExpression &other) const override;

	unique_ptr<Expression> Copy() const override;

	void Serialize(Serializer &serializer) const override;
	static unique_ptr<Expression> Deserialize(Deserializer &deserializer);

private:
	unique_ptr<Expression> operand;
	vector<BoundCaseCheck> case_checks;
	unique_ptr<Expression> else_expr;
};
} // namespace duckdb
