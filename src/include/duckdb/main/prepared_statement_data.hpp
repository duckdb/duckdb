//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/main/prepared_statement_data.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/catalog/catalog_search_path.hpp"
#include "duckdb/common/enums/statement_type.hpp"
#include "duckdb/common/types/value.hpp"
#include "duckdb/common/unordered_map.hpp"
#include "duckdb/common/unordered_set.hpp"
#include "duckdb/common/winapi.hpp"
#include "duckdb/planner/expression/bound_parameter_data.hpp"
#include "duckdb/planner/bound_parameter_map.hpp"

namespace duckdb {
class CatalogEntry;
class ClientContext;
class PhysicalPlan;
class SQLStatement;

//! The search path and the catalog identities of a binding that kept its plan
struct KeptBinding {
	vector<CatalogSearchEntry> search_path;
	StatementProperties properties;
};

class PreparedStatementData {
public:
	DUCKDB_API explicit PreparedStatementData(StatementType type);
	DUCKDB_API ~PreparedStatementData();

	StatementType statement_type;
	//! The unbound SQL statement that was prepared
	unique_ptr<SQLStatement> unbound_statement;

	//! The physical plan.
	unique_ptr<PhysicalPlan> physical_plan;
	//! The prepared statement whose physical plan is referenced by this plan - keeps that plan alive
	shared_ptr<PreparedStatementData> reused_statement;

	//! The result names of the transaction
	vector<Identifier> names;
	//! The result types of the transaction
	vector<LogicalType> types;

	//! The statement properties
	StatementProperties properties;

	//! The map of parameter index to the actual value entry
	bound_parameter_map_t value_map;
	//! The search path the statement was bound with
	vector<CatalogSearchEntry> search_path;
	//! The earlier binding of the statement that kept its plan last
	shared_ptr<const KeptBinding> kept_binding;

public:
	void CheckParameterCount(idx_t parameter_count);
	//! Whether or not the prepared statement data requires the query to rebound for the given parameters
	bool RequireRebind(ClientContext &context, optional_ptr<identifier_map_t<BoundParameterData>> values);
	//! Whether the search path changed since the statement was prepared
	bool SearchPathChanged(ClientContext &context) const;
	//! Whether all parameters are bound and these values have their types
	bool ParametersFit(ClientContext &context, const identifier_map_t<BoundParameterData> &values) const;
	//! Whether all parameters are bound and these values have the types TryGetType reports, which are the types they
	//! were bound with also where optimization invalidated a parameter
	bool BoundTypesFit(ClientContext &context, const identifier_map_t<BoundParameterData> &values) const;
	//! Whether the statement runs its plan for these values under its own search path, without a rebind for a catalog
	//! change, where a detached catalog counts as changed
	bool RunsPlan(ClientContext &context, const identifier_map_t<BoundParameterData> &values) const;
	//! The binding that kept its plan last, which is this statement's own if it keeps a plan
	shared_ptr<const KeptBinding> LastKeptBinding() const;
	//! Whether the binding that kept its plan last has the current search path and nothing it read changed since
	bool KeptPlanUnchanged(ClientContext &context) const;
	//! A copy without a plan that binds at every execution, recorded under the given search path
	shared_ptr<PreparedStatementData> CopyWithoutPlan(vector<CatalogSearchEntry> search_path,
	                                                  shared_ptr<const KeptBinding> kept_binding) const;
	//! Fill in missing parameter values from user variables
	void PopulateMissingParameterValues(ClientContext &context, identifier_map_t<BoundParameterData> &values) const;
	//! Bind a set of values to the prepared statement data
	DUCKDB_API void Bind(ClientContext &context, const identifier_map_t<BoundParameterData> &values);
	//! Try to bind values to the prepared statement data, returning false if a parameter cast fails
	bool TryBind(ClientContext &context, const identifier_map_t<BoundParameterData> &values);
	//! Get the expected SQL Type of the bound parameter
	DUCKDB_API LogicalType GetType(const Identifier &identifier);
	//! Try to get the expected SQL Type of the bound parameter
	DUCKDB_API bool TryGetType(const Identifier &identifier, LogicalType &result);

private:
	bool BindInternal(ClientContext &context, const identifier_map_t<BoundParameterData> &values,
	                  bool throw_on_cast_failure);
};

//! An EXECUTE statement with the prepared statement and the parameter values it is executed with resolved
struct PreparedExecution {
	shared_ptr<PreparedStatementData> prepared;
	identifier_map_t<BoundParameterData> bind_values;
	//! Whether the prepared statement has to be planned again instead of re-using its physical plan
	bool rebind = false;
	//! Whether a client context state asked to plan this execution again, which then binds with its values
	bool rebind_requested = false;
	idx_t parameter_count = 0;
};

DUCKDB_API bool CheckCatalogIdentity(ClientContext &context, const Identifier &catalog_name,
                                     StatementProperties::CatalogIdentity catalog_identity);

} // namespace duckdb
