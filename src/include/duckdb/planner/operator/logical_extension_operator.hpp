//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/planner/operator/logical_extension_operator.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/planner/logical_operator.hpp"
#include "duckdb/planner/operator_extension.hpp"

namespace duckdb {

class ColumnBindingResolver;

//! Extensions can specify how dependent joins may be pushed into children
enum class DecorrelationMode {
	//! The operator is rejected where a correlated subquery has to be decorrelated through it
	NOT_SUPPORTED,
	//! The operator has exactly one child and handles each row on its own. It forwards every column of that child with
	//! its current binding and type, including the key columns that decorrelation adds. Its input holds the rows of all
	//! outer rows at once, once per distinct key, and can hold keys that no outer row has.
	SINGLE_CHILD_PASSTHROUGH
};

struct LogicalExtensionOperator : public LogicalOperator {
public:
	LogicalPlanSQLExportResult ToSQL(LogicalPlanSQLExportContext &context,
	                                 const LogicalPlanVerificationPath &path) override;

	static constexpr const LogicalOperatorType TYPE = LogicalOperatorType::LOGICAL_EXTENSION_OPERATOR;

public:
	LogicalExtensionOperator() : LogicalOperator(LogicalOperatorType::LOGICAL_EXTENSION_OPERATOR) {
	}
	explicit LogicalExtensionOperator(vector<unique_ptr<Expression>> expressions)
	    : LogicalOperator(LogicalOperatorType::LOGICAL_EXTENSION_OPERATOR, std::move(expressions)) {
	}

	void Serialize(Serializer &serializer) const override;
	static unique_ptr<LogicalOperator> Deserialize(Deserializer &deserializer);

	virtual PhysicalOperator &CreatePlan(ClientContext &context, PhysicalPlanGenerator &planner) = 0;

	//! Return a non-empty stable identity to opt into standard traversal and exact output binding/type verification
	virtual optional_ptr<const string> GetTypeBindingVerificationIdentifier() const noexcept {
		return nullptr;
	}

	virtual void ResolveColumnBindings(ColumnBindingResolver &res, vector<ColumnBinding> &bindings);
	virtual string GetExtensionName() const;

	virtual DecorrelationMode GetDecorrelationMode() const {
		return DecorrelationMode::NOT_SUPPORTED;
	}
	//! By default the largest child estimate, or one row for an operator without children
	idx_t EstimateCardinality(ClientContext &context) override;
};
} // namespace duckdb
