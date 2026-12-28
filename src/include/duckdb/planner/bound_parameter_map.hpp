//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/planner/bound_parameter_map.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/types.hpp"
#include "duckdb/common/unordered_map.hpp"
#include "duckdb/planner/expression/bound_parameter_data.hpp"
#include "duckdb/common/case_insensitive_map.hpp"

namespace duckdb {

class ParameterExpression;
class BoundParameterExpression;

using bound_parameter_map_t = identifier_map_t<shared_ptr<BoundParameterData>>;

struct BoundParameterMap {
public:
	explicit BoundParameterMap(identifier_map_t<BoundParameterData> &parameter_data);
	//! Parameters in parameter_types are bound as slots of that type
	BoundParameterMap(identifier_map_t<BoundParameterData> &parameter_data,
	                  const identifier_map_t<LogicalType> &parameter_types);

public:
	LogicalType GetReturnType(const Identifier &identifier);

	bound_parameter_map_t *GetParametersPtr();

	const bound_parameter_map_t &GetParameters();

	const identifier_map_t<BoundParameterData> &GetParameterData();

	unique_ptr<BoundParameterExpression> BindParameterExpression(const ParameterExpression &expr);

	//! Copy the map and the types bound so far, so that binding with the copy does not change this map
	unique_ptr<BoundParameterMap> Copy() const;

	//! Flag to indicate that we need to rebind this prepared statement before execution
	bool rebind = false;

private:
	shared_ptr<BoundParameterData> CreateOrGetData(const Identifier &identifier);
	void CreateNewParameter(const string &id, const shared_ptr<BoundParameterData> &param_data);

private:
	bound_parameter_map_t parameters;
	// Pre-provided parameter data if populated
	identifier_map_t<BoundParameterData> &parameter_data;
	//! Types of parameters without pre-provided data, if set
	optional_ptr<const identifier_map_t<LogicalType>> parameter_types;
};

} // namespace duckdb
