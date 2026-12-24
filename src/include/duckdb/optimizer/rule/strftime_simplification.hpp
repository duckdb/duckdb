//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/optimizer/rule/strftime_simplification.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/optimizer/rule.hpp"

namespace duckdb {

//! StrftimeSimplificationRule rewrites equality and inequality-of-equality comparisons on
//! strftime() with a constant format specifier over timezone-naive DATE / TIMESTAMP columns
//! into sargable column comparisons / half-open intervals [lo, hi):
//!
//!   strftime(col, '%Y-%m') = '2025-10'   -->   col >= '2025-10-01' AND col < '2025-11-01'
//!   strftime(col, '%Y-%m') != '2025-10'  -->   col <  '2025-10-01' OR  col >= '2025-11-01'
//!   strftime(d, '%Y-%m-%d') = '2025-10-15' ->  d = DATE '2025-10-15'
//!
//! Supported formats are any literal-delimited combination containing a contiguous prefix of
//! calendar specifiers starting at %Y: {%Y, %m, %d, %H, %M, %S} (each at most once, in any order,
//! including %x / %c which expand to those specifiers). Only %Y is variable-width (derived from
//! the constant's length); all other supported specifiers have fixed width 2.
//!
//! Ordering comparisons (<, <=, >, >=) are intentionally NOT rewritten because strftime() is not
//! globally order-preserving across the full DATE/TIMESTAMP domain (e.g. year 10000 formats as
//! '10000-01' < '2025-10', negative BC years invert lexicographical order, and +-infinity format
//! as 'infinity'/'-infinity'). TIMESTAMPTZ is excluded because formatting depends on session TZ.
class StrftimeSimplificationRule : public Rule {
public:
	explicit StrftimeSimplificationRule(ExpressionRewriter &rewriter);

	unique_ptr<Expression> Apply(LogicalOperator &op, vector<reference<Expression>> &bindings, bool &changes_made,
	                             bool is_root) override;
};

} // namespace duckdb
