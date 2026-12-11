//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/optimizer/duplicate_eliminated_domain/domain_expression.hpp
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/planner/expression.hpp"

namespace duckdb {
class BoundColumnRefExpression;

enum class DomainExpressionScope { ALLOW_POSITIONAL, NAMED_COLUMNS_ONLY };

struct DomainExpression {
public:
	static optional_ptr<const BoundColumnRefExpression> DirectColumn(const Expression &expression);
	static bool IsSafe(const Expression &expression,
	                   DomainExpressionScope scope = DomainExpressionScope::ALLOW_POSITIONAL);
	static bool IsWorkReference(const Expression &expression);
};

} // namespace duckdb
