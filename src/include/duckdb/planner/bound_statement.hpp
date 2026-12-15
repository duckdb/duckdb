//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/planner/bound_statement.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include <algorithm>

#include "duckdb/common/string.hpp"
#include "duckdb/common/unique_ptr.hpp"
#include "duckdb/common/vector.hpp"
#include "duckdb/common/enums/set_operation_type.hpp"
#include "duckdb/common/shared_ptr.hpp"

namespace duckdb {

class LogicalOperator;
struct LogicalType;
struct BoundStatement;
class ParsedExpression;
class Binder;

struct ExtraBoundInfo {
	SetOperationType setop_type = SetOperationType::NONE;
	vector<shared_ptr<Binder>> child_binders;
	vector<BoundStatement> bound_children;
	vector<unique_ptr<ParsedExpression>> original_expressions;
	//! The first result column of every original expression: an UNNEST of a struct expands to several columns
	vector<idx_t> original_expression_columns;
};

//! Columns anchored before the first or after the last variable-width expansion.
struct FixedColumnRanges {
	idx_t prefix = 0;
	idx_t suffix = 0;
	//! Sorted positions whose types can widen when a missing set-operation input becomes known.
	vector<idx_t> provisional_types;

	bool HasProvisionalType(idx_t index) const {
		return !provisional_types.empty() &&
		       std::binary_search(provisional_types.begin(), provisional_types.end(), index);
	}
};

struct BoundStatement {
	unique_ptr<LogicalOperator> plan;
	vector<LogicalType> types;
	vector<Identifier> names;
	ExtraBoundInfo extra_info;
	//! A wildcard in table-name extraction used a schema with an unknown column count.
	bool has_unknown_column_count = false;
	FixedColumnRanges fixed_column_ranges;
	//! Sorted positions whose names are placeholders during table-name extraction.
	vector<idx_t> unknown_column_name_positions;
};

} // namespace duckdb
