//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/planner/planner.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/parser/sql_statement.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/logical_operator.hpp"
#include "duckdb/planner/bound_parameter_map.hpp"

namespace duckdb {
class ClientContext;
class PreparedStatementData;
class ExecuteStatement;
struct PreparedExecution;
struct PreparedStatementReplacement;

//! FULL plans for execution; BIND_ONLY stops after the bind, which already decides names, types, parameters and
//! properties
enum class PlanningMode : uint8_t { FULL, BIND_ONLY };

//! The planner creates a logical query plan from the parsed SQL statements
//! using the Binder and LogicalPlanGenerator.
class Planner {
	friend class Binder;

public:
	explicit Planner(ClientContext &context, PlanningMode mode = PlanningMode::FULL);

public:
	unique_ptr<LogicalOperator> plan;
	vector<Identifier> names;
	vector<LogicalType> types;
	identifier_map_t<BoundParameterData> parameter_data;
	//! Types that parameters without data are bound with
	identifier_map_t<LogicalType> parameter_types;

	shared_ptr<Binder> binder;
	ClientContext &context;
	const PlanningMode mode;

	StatementProperties properties;
	bound_parameter_map_t value_map;

	//! Whether a top-level EXECUTE may re-use the physical plan of its prepared statement
	bool reuse_prepared_plans = false;
	//! The prepared statement whose physical plan is re-used - set instead of plan
	shared_ptr<PreparedStatementData> reused_statement;
	//! Replaces the prepared statement an EXECUTE found bound under an older search path
	unique_ptr<PreparedStatementReplacement> replacement;
	//! The type of the prepared statement that a top-level EXECUTE runs
	StatementType executed_statement_type = StatementType::INVALID_STATEMENT;

public:
	void CreatePlan(unique_ptr<SQLStatement> statement);
	//! Apply the execution planner's optimizer policy, including mandatory rewrites.
	void Optimize();
	//! Plan an EXECUTE again with its argument values
	void PlanExecuteWithValues(PreparedExecution &execution);
	static void VerifyPlan(ClientContext &context, unique_ptr<LogicalOperator> &op,
	                       optional_ptr<bound_parameter_map_t> map = nullptr);

private:
	void CreatePlan(SQLStatement &statement);
	//! The passes a bound plan gets before optimization, which check the depth of statement_root
	void PlanBoundStatement(const LogicalOperator &statement_root, bool decorrelate);
	void CreateExecutePlan(ExecuteStatement &statement);
	shared_ptr<PreparedStatementData> PrepareSQLStatement(unique_ptr<SQLStatement> statement);
	unique_ptr<PreparedStatementReplacement> PrepareAgain(const Identifier &name, PreparedExecution &execution);
};

//! How the replacement of a prepared statement gets its plan
enum class ReplacementPlan {
	//! planned with its parameter slots, and executions run on it if its plan takes their arguments
	KEEP,
	//! planned with its parameter slots for this execution, and later executions bind with their values
	THIS_EXECUTION,
	//! has no plan and binds at every execution
	NONE
};

//! A prepared statement bound under the current search path, installed once the EXECUTE is planned
struct PreparedStatementReplacement {
	~PreparedStatementReplacement();

	Identifier name;
	shared_ptr<PreparedStatementData> prepared;
	ReplacementPlan plan_source = ReplacementPlan::NONE;
	//! The parameter map the binder of planner points to, kept until the plan is planned physically
	unique_ptr<BoundParameterMap> parameters;
	//! Holds the plan of the statement until it is planned physically
	unique_ptr<Planner> planner;
	//! The EXECUTE, which binds with its values if the replacement cannot run it
	unique_ptr<PreparedExecution> execution;

public:
	//! Whether an EXECUTE binds with its values instead when preparing its statement again fails with this error
	static bool CanFallBack(const PreparedExecution &execution, ExceptionType type);
};
} // namespace duckdb
