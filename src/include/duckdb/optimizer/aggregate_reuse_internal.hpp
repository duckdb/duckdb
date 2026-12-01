#pragma once

#include "duckdb/optimizer/column_origin.hpp"

namespace duckdb {

class LogicalAggregate;

bool HasCompleteGrouping(const LogicalAggregate &aggregate);
optional_ptr<LogicalAggregate> FindUnaryAggregate(LogicalOperator &op);

} // namespace duckdb
