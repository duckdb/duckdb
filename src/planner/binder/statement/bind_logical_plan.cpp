#include "duckdb/common/exception/binder_exception.hpp"
#include "duckdb/parser/statement/logical_plan_statement.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include <algorithm>

namespace duckdb {

static void VerifyPlan(ClientContext &context, LogicalOperator &op) {
	for (auto &child : op.children) {
		VerifyPlan(context, *child);
	}
	if (op.type == LogicalOperatorType::LOGICAL_GET) {
		auto &get = op.Cast<LogicalGet>();
		get.table_filters.Verify(get);
		if (!get.RebindMultiColumnFilters(context)) {
			throw BinderException("Table function %s rejected a multi-column row filter in the supplied plan",
			                      get.function.GetName());
		}
	}
}

static TableIndex GetMaxTableIndex(LogicalOperator &op) {
	TableIndex result(0);
	for (auto &child : op.children) {
		result = MaxValue<TableIndex>(result, GetMaxTableIndex(*child));
	}
	auto indexes = op.GetTableIndex();
	for (auto &index : indexes) {
		result = MaxValue<TableIndex>(result, index);
	}
	return result;
}

BoundStatement Binder::Bind(LogicalPlanStatement &stmt) {
	BoundStatement result;
	result.types = stmt.plan->types;
	for (idx_t i = 0; i < result.types.size(); i++) {
		result.names.emplace_back(StringUtil::Format("col%d", i));
	}
	result.plan = std::move(stmt.plan);

	auto &properties = GetStatementProperties();
	properties.return_type = StatementReturnType::QUERY_RESULT; // TODO could also be something else

	if (parent) {
		throw InternalException("LogicalPlanStatement should be bound in root binder");
	}
	VerifyPlan(context, *result.plan);
	global_binder_state->bound_tables = GetMaxTableIndex(*result.plan).index + 1;
	return result;
}

} // namespace duckdb
