#pragma once

#include "duckdb/parser/common_table_expression_info.hpp"

namespace duckdb {

//! A single entry of a WITH clause, which is either a CTE or a macro
struct WithEntry {
	//! The name of the CTE or macro
	Identifier name;
	//! Set when the entry is a CTE
	unique_ptr<CommonTableExpressionInfo> cte;
	//! Set when the entry is a macro
	unique_ptr<CommonTableExpressionMacro> macro;
};

} // namespace duckdb
