#pragma once

#include "duckdb/parser/common_table_expression_info.hpp"

namespace duckdb {

//! A single entry of a WITH clause: either a CTE or a macro
struct WithEntry {
	//! Set when the entry is a CTE
	Identifier name;
	unique_ptr<CommonTableExpressionInfo> cte;
	//! Set when the entry is a macro
	unique_ptr<CommonTableExpressionMacro> macro;
};

} // namespace duckdb
