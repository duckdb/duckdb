#include "duckdb/optimizer/row_number_rewriter.hpp"

#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/planner/operator/logical_comparison_join.hpp"
#include "duckdb/planner/operator/logical_filter.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/operator/logical_projection.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_window_expression.hpp"
#include "duckdb/optimizer/column_binding_replacer.hpp"
#include "duckdb/planner/operator/logical_window.hpp"

namespace duckdb {

//! The child whose rows the operator returns at most once each, so that their rowid stays unique
static optional_idx GetFilteredChild(const LogicalOperator &op) {
	if (op.type == LogicalOperatorType::LOGICAL_FILTER || op.type == LogicalOperatorType::LOGICAL_PROJECTION) {
		return 0;
	}
	if (op.type != LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
		return optional_idx();
	}
	switch (op.Cast<LogicalComparisonJoin>().join_type) {
	case JoinType::SEMI:
	case JoinType::ANTI:
	case JoinType::MARK:
		return 0;
	case JoinType::RIGHT_SEMI:
	case JoinType::RIGHT_ANTI:
		return 1;
	default:
		return optional_idx();
	}
}

static bool IsMarkJoin(const LogicalOperator &op) {
	return op.type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN &&
	       op.Cast<LogicalComparisonJoin>().join_type == JoinType::MARK;
}

//! Keep a column that was added to the input at "position", and return its position in the output
static idx_t ProjectAddedColumn(vector<ProjectionIndex> &projection_map, idx_t position, idx_t input_count) {
	if (projection_map.empty()) {
		if (position + 1 == input_count) {
			return position;
		}
		// the parents expect the other columns where they were, so the added one has to come last
		for (idx_t i = 0; i + 1 < input_count; i++) {
			projection_map.emplace_back(i);
		}
	}
	for (auto &index : projection_map) {
		if (index.GetIndex() >= position) {
			index = ProjectionIndex(index.GetIndex() + 1);
		}
	}
	projection_map.emplace_back(position);
	return projection_map.size() - 1;
}

//! Add the rowid to the scan and pass it up. Returns its position in the output of the operator
static idx_t AddRowId(LogicalOperator &op, ColumnBinding &row_id) {
	if (op.type == LogicalOperatorType::LOGICAL_GET) {
		auto &get = op.Cast<LogicalGet>();
		auto column_index = get.AddColumnId(COLUMN_IDENTIFIER_ROW_ID);
		if (!get.projection_ids.empty()) {
			get.projection_ids.push_back(column_index);
		}
		row_id = ColumnBinding(get.table_index, column_index);
		return get.GetColumnBindings().size() - 1;
	}
	const auto child_idx = GetFilteredChild(op).GetIndex();
	const auto position = AddRowId(*op.children[child_idx], row_id);
	if (op.type == LogicalOperatorType::LOGICAL_PROJECTION) {
		auto &projection = op.Cast<LogicalProjection>();
		projection.expressions.push_back(make_uniq<BoundColumnRefExpression>(LogicalType::ROW_TYPE, row_id));
		row_id = ColumnBinding(projection.table_index, ProjectionIndex(projection.expressions.size() - 1));
		return projection.expressions.size() - 1;
	}
	const auto input_count = op.children[child_idx]->GetColumnBindings().size();
	if (op.type == LogicalOperatorType::LOGICAL_FILTER) {
		return ProjectAddedColumn(op.Cast<LogicalFilter>().projection_map, position, input_count);
	}
	auto &join = op.Cast<LogicalComparisonJoin>();
	return ProjectAddedColumn(child_idx == 0 ? join.left_projection_map : join.right_projection_map, position,
	                          input_count);
}

bool RowNumberRewriter::CanUseRowId(LogicalOperator &op) {
	if (op.type != LogicalOperatorType::LOGICAL_WINDOW || !op.Cast<LogicalWindow>().is_delim_row_number) {
		return false;
	}
	// a MARK join adds its marker after the rowid, only an operator above it can put the rowid last again
	reference<LogicalOperator> child(*op.children[0]);
	if (IsMarkJoin(child.get())) {
		return false;
	}
	for (auto idx = GetFilteredChild(child.get()); idx.IsValid(); idx = GetFilteredChild(child.get())) {
		child = *child.get().children[idx.GetIndex()];
	}
	if (child.get().type != LogicalOperatorType::LOGICAL_GET) {
		return false;
	}
	// the rowid of other scans may repeat, e.g. read_duckdb numbers the rows of each file from zero
	auto table = child.get().Cast<LogicalGet>().GetTable();
	return table && table->TryGetDuckTableEntry();
}

unique_ptr<LogicalOperator> RowNumberRewriter::RewriteToRowId(unique_ptr<LogicalOperator> op,
                                                              BindingReplacementGraph &replacements) {
	auto &window = op->Cast<LogicalWindow>();
	auto child = std::move(window.children[0]);
	ColumnBinding row_id;
	const auto position = AddRowId(*child, row_id);
	if (position + 1 != child->GetColumnBindings().size()) {
		throw InternalException("RowNumberRewriter expected the rowid to be the last column");
	}
	child->ResolveOperatorTypes();
	replacements.Add(ColumnBinding(window.window_index, ProjectionIndex(0)), row_id);
	return child;
}

bool RowNumberRewriter::CanOptimize(LogicalOperator &op) {
	if (op.type != LogicalOperatorType::LOGICAL_WINDOW) {
		return false;
	}
	if (op.expressions.size() != 1) {
		return false;
	}

	//	If we have window fusion enabled, then we are also filtering on the row number,
	//	which reduces the number of scanned rows. This is faster than scanning them all
	//	and discarding most of them.
	auto &window = op.Cast<LogicalWindow>();
	if (window.partition_limit.IsValid()) {
		return false;
	}

	auto &expression = op.expressions[0];
	if (expression->GetExpressionType() != ExpressionType::WINDOW_ROW_NUMBER) {
		return false;
	}
	auto &window_expr = expression->Cast<BoundWindowExpression>();
	if (!window_expr.Partitions().empty() || !window_expr.OrderBy().empty()) {
		return false;
	}

	// Should be followed by a get
	auto &window_ch = op.children[0];
	if (window_ch->type != LogicalOperatorType::LOGICAL_GET) {
		return false;
	}

	auto &get = window_ch->Cast<LogicalGet>();

	// the get must support the row_number virtual column
	if (get.virtual_columns.find(COLUMN_IDENTIFIER_ROW_NUMBER) == get.virtual_columns.end()) {
		return false;
	}

	// only rewrite for a base-table scan: its virtual row_number column has SQL
	// window semantics (dense, over the visible rows of this scan). Table
	// functions such as read_duckdb also expose a row_number virtual column, but
	// with different (e.g. file-local) semantics, so mapping ROW_NUMBER() OVER ()
	// onto it would return the wrong values (issue #23586).
	if (!get.GetTable()) {
		return false;
	}

	// cannot rewrite if rows are filtered, sampled, or partitioned during the scan:
	// the virtual row_number column counts absolute row positions in storage,
	// which does not match row_number() over() when rows are skipped
	if (get.table_filters.HasFilters() || get.extra_info.sample_options ||
	    (get.dynamic_filters && get.dynamic_filters->HasFilters()) || !get.scan_partition_indices.empty()) {
		return false;
	}

	return true;
}

unique_ptr<LogicalOperator> RowNumberRewriter::Optimize(unique_ptr<LogicalOperator> op) {
	BindingReplacementGraph replacements;
	op = RewritePlan(std::move(op), replacements);

	if (!replacements.Empty()) {
		ColumnBindingReplacer replacer(replacements);
		replacer.VisitOperator(*op);
	}

	return op;
}

unique_ptr<LogicalOperator> RowNumberRewriter::RewriteGet(unique_ptr<LogicalOperator> op,
                                                          BindingReplacementGraph &replacements) {
	auto &window = op->Cast<LogicalWindow>();
	auto &child = window.children[0];
	auto &get = child->Cast<LogicalGet>();

	// Add virtual row_number column to the LogicalGet
	auto proj_index = get.AddColumnId(COLUMN_IDENTIFIER_ROW_NUMBER);
	if (!get.projection_ids.empty()) {
		get.projection_ids.push_back(proj_index);
	}
	get.types.push_back(LogicalType::BIGINT);

	// Existing scan bindings stay unchanged; only the removed window output needs replacing.
	replacements.Add(ColumnBinding(window.window_index, ProjectionIndex(0)),
	                 ColumnBinding(get.table_index, proj_index));
	return std::move(window.children[0]);
}

unique_ptr<LogicalOperator> RowNumberRewriter::RewritePlan(unique_ptr<LogicalOperator> op,
                                                           BindingReplacementGraph &replacements) {
	if (CanUseRowId(*op)) {
		// the other side of a join below it can hold a window as well
		return RewritePlan(RewriteToRowId(std::move(op), replacements), replacements);
	}
	if (CanOptimize(*op)) {
		return RewriteGet(std::move(op), replacements);
	}

	// Recurse into children
	for (auto &child : op->children) {
		child = RewritePlan(std::move(child), replacements);
	}
	return op;
}

} // namespace duckdb
