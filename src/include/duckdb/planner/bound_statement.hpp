//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/planner/bound_statement.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/types.hpp"

#include "duckdb/common/string.hpp"
#include "duckdb/common/unique_ptr.hpp"
#include "duckdb/common/vector.hpp"
#include "duckdb/common/enums/set_operation_type.hpp"
#include "duckdb/common/shared_ptr.hpp"

namespace duckdb {

class LogicalOperator;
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

//! Discovery can infer a useful overload type before all input schemas are available.
struct DiscoveryColumn {
	DiscoveryColumn(LogicalType type, bool provisional) : type(std::move(type)), provisional(provisional) {
	}

	LogicalType type;
	bool provisional;
};

//! Columns anchored before the first or after the last variable-width expansion.
struct FixedColumnRanges {
	idx_t prefix = 0;
	idx_t suffix = 0;
	//! Populated only during table-name extraction.
	vector<DiscoveryColumn> columns;

	DiscoveryColumn GetColumn(const vector<LogicalType> &types, idx_t index) const {
		if (columns.empty()) {
			return {types[index], false};
		}
		D_ASSERT(columns.size() == types.size());
		return columns[index];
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
