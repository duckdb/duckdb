#include "duckdb/common/enums/implicit_lateral_subqueries.hpp"
#include "duckdb/logging/logger.hpp"
#include "duckdb/main/settings/sql.hpp"
#include "duckdb/parser/tableref/subqueryref.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/query_node/bind_cte_aliases.hpp"

namespace duckdb {

static ImplicitLateralSubqueries ResolveImplicitLateralSubqueries(ClientContext &context) {
	auto setting = Settings::Get<ImplicitLateralSubqueriesSetting>(context);
	if (setting == ImplicitLateralSubqueries::DEFAULT) {
		// implicit lateral subqueries are deprecated: this becomes ERROR in a future release
		return ImplicitLateralSubqueries::WARN;
	}
	return setting;
}

void Binder::CheckImplicitLateralSubquery(const SubqueryRef &ref, const Binder &subquery_binder) {
	// correlations up to this depth reference FROM items of the same FROM clause, deeper ones an enclosing query
	bool references_from_item = false;
	for (auto &col : subquery_binder.correlated_columns) {
		if (col.depth <= from_clause_lateral_scopes) {
			references_from_item = true;
			break;
		}
	}
	if (!references_from_item) {
		return;
	}
	auto behavior = ResolveImplicitLateralSubqueries(context);
	if (behavior == ImplicitLateralSubqueries::ALLOW) {
		return;
	}
	const string msg = "Subquery in FROM references a column of an earlier FROM item without the LATERAL keyword. "
	                   "Implicit lateral subqueries are deprecated and will be an error in a future release - add "
	                   "LATERAL before the subquery (e.g. \"FROM t, LATERAL (SELECT t.x)\"), or use SET "
	                   "implicit_lateral_subqueries='allow' to keep the old behavior.";
	if (behavior == ImplicitLateralSubqueries::ERROR) {
		throw BinderException(ref, msg);
	}
	DUCKDB_LOG_WARNING(context, msg);
}

BoundStatement Binder::Bind(SubqueryRef &ref) {
	auto binder = Binder::CreateBinder(context, this);
	binder->SetCanContainNulls(true);
	binder->SetInsideSubquery();
	if (ref.lateral == SubqueryLateralType::FROM_CLAUSE_WRAPPER) {
		// the FROM clause of a generated wrapper belongs to the FROM clause that contains the wrapper
		binder->from_clause_lateral_scopes = from_clause_lateral_scopes;
	}
	auto subquery = binder->BindNode(*ref.subquery->node);
	// only subqueries the user wrote without LATERAL are checked, table functions (e.g. unnest) are exempt
	if (ref.lateral == SubqueryLateralType::IMPLICIT) {
		CheckImplicitLateralSubquery(ref, *binder);
	}
	binder->alias = ref.alias.empty() ? "unnamed_subquery" : ref.alias;
	if (subquery.has_unknown_column_count) {
		ApplyCTEColumnAliases(*binder, subquery, ref.column_name_alias);
	}
	auto bind_index = subquery.plan->GetRootIndex();
	Identifier subquery_alias;
	if (ref.alias.empty()) {
		auto index = unnamed_subquery_index++;
		subquery_alias = "unnamed_subquery";
		if (index > 1) {
			subquery_alias = Identifier(subquery_alias + to_string(index));
		}
	} else {
		subquery_alias = ref.alias;
	}
	binder->is_outside_flattened = is_outside_flattened;
	bind_context.AddSubquery(bind_index, subquery_alias, ref, subquery);
	MoveCorrelatedExpressions(*binder);

	return subquery;
}

} // namespace duckdb
