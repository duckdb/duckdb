//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/execution/scan_filter_executor.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/execution/expression_executor.hpp"
#include "duckdb/common/projection_index.hpp"

namespace duckdb {
class TableFilterSet;

//! The row predicate left after the scan's single-column filters, bound to scan-column positions.
struct ScanFilterExpression {
	DUCKDB_API static ScanFilterExpression Bind(const TableFilterSet &filters, idx_t column_count);

	unique_ptr<Expression> expression;
	vector<ProjectionIndex> inputs;
};

class ScanFilterExecutor {
public:
	//! The expression must outlive this reader-local executor.
	DUCKDB_API ScanFilterExecutor(Context &context, const Expression &expression);
	//! Keep matching rows in their original input positions. Output chunks may retain the selection.
	DUCKDB_API idx_t Select(DataChunk &input, SelectionVector &selection, idx_t count);

private:
	ExpressionExecutor executor;
	SelectionVector output;
	SelectionVector spare;
};

} // namespace duckdb
