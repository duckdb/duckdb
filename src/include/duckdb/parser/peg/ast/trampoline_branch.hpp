#pragma once

#include "duckdb/common/common.hpp"
#include "duckdb/common/query_location.hpp"
#include "duckdb/parser/statement/select_statement.hpp"
#include "duckdb/parser/trampoline_branch_options.hpp"

namespace duckdb {

//! One parsed BRANCH clause of a trampoline CTE
struct TrampolineBranch {
	idx_t label;
	//! Location of the label, for errors about the set of labels
	QueryLocation label_location;
	TrampolineBranchOptions options;
	unique_ptr<SelectStatement> statement;
};

} // namespace duckdb
