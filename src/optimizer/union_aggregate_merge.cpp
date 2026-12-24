#include "duckdb/optimizer/union_aggregate_merge.hpp"

#include "duckdb/catalog/catalog_entry/duck_table_entry.hpp"
#include "duckdb/common/in_clause.hpp"
#include "duckdb/common/limits.hpp"
#include "duckdb/common/optional.hpp"
#include "duckdb/common/types/hash.hpp"
#include "duckdb/common/types/hugeint.hpp"
#include "duckdb/common/types/uhugeint.hpp"
#include "duckdb/common/unordered_map.hpp"
#include "duckdb/common/unordered_set.hpp"
#include "duckdb/common/value_operations/value_operations.hpp"
#include "duckdb/execution/index/index_scan.hpp"
#include "duckdb/function/aggregate_state_layout.hpp"
#include "duckdb/function/partition_stats.hpp"
#include "duckdb/function/table_function_input.hpp"
#include "duckdb/optimizer/column_binding_replacer.hpp"
#include "duckdb/optimizer/filter_combiner.hpp"
#include "duckdb/optimizer/filter_pushdown.hpp"
#include "duckdb/optimizer/join_filter_pushdown_optimizer.hpp"
#include "duckdb/optimizer/optimizer.hpp"
#include "duckdb/optimizer/partition_filter_statistics.hpp"
#include "duckdb/optimizer/plan_signature.hpp"
#include "duckdb/optimizer/relation_statistics/relation_statistics_extractor.hpp"
#include "duckdb/optimizer/relation_statistics/relation_statistics_helper.hpp"
#include "duckdb/optimizer/remove_redundant_order.hpp"
#include "duckdb/parallel/task_scheduler.hpp"
#include "duckdb/planner/expression/bound_aggregate_expression.hpp"
#include "duckdb/planner/expression/bound_case_expression.hpp"
#include "duckdb/planner/expression/bound_cast_expression.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_comparison_expression.hpp"
#include "duckdb/planner/expression/bound_conjunction_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/expression/bound_operator_expression.hpp"
#include "duckdb/planner/expression/expression_barrier.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"
#include "duckdb/planner/operator/list.hpp"
#include "duckdb/storage/buffer_manager.hpp"
#include "duckdb/storage/data_table.hpp"
#include "duckdb/storage/statistics/numeric_stats.hpp"
#include "duckdb/storage/statistics/string_stats.hpp"
#include "duckdb/storage/storage_info.hpp"
#include "duckdb/storage/table/data_table_info.hpp"
#include "duckdb/transaction/duck_transaction.hpp"

#include <algorithm>
#include <cmath>
#include <limits>
#include <type_traits>

namespace duckdb {

// The branches of a UNION ALL are often the same aggregate over the same input, each restricted to another value of
// one column, such as
//
//     SELECT 'jan' AS month, sum(x) FROM t WHERE m = 1
//     UNION ALL
//     SELECT 'feb' AS month, sum(x) FROM t WHERE m = 2
//
// Every branch then reads the input again. As the values differ, a row of the input belongs to at most one branch,
// and grouping by the column computes all of them at once
//
//     PROJECTION b.month, <the sum, or its value over no rows where the group is missing>
//       LEFT JOIN b.m = a.m
//         (VALUES (1, 'jan'), (2, 'feb')) b(m, month)
//         AGGREGATE sum(x) GROUP BY m                                                   a
//           t WHERE m IN (1, 2)
//
// What is matched are branches of the form PROJECTION, optional FILTER, AGGREGATE whose plans are the same
// (PlanSignature) up to constants in the select list and among the groups (GROUP BY 'jan'), and up to the table
// filters of one scan below the aggregate. That scan is reached from the aggregate through inner joins, cross
// products and filters only, so that its columns are columns of the aggregate's input and each of its rows flows into
// the aggregate as it does in its branch. The filters have to differ in the constants of equality comparisons only
// (col = constant, on one or more columns), and the constants of two branches have to differ. Branches that repeat
// the constants of an earlier one are left alone, as their rows are needed twice.
//
// Branches in which an expression at or below the aggregate (its arguments and groups, a HAVING, the joins, filters
// and table filters below it) can throw or is volatile are kept as they are, because the merged plan evaluates such
// an expression for other rows, or another number of times, than the branches do (see CanThrowOrIsVolatile). So are
// branches with an operator below the aggregate that can fail on its own, a SINGLE join of a scalar subquery or a
// table function that reads data (a CSV reader), whose scan is dropped where nothing reads the aggregate. The
// select list above the aggregate cannot be volatile. It can throw where the order of the UNION ALL is not observed,
// as both plans evaluate it for the same rows, but not where the order of the branches is restored (see below), as a
// LIMIT above the UNION ALL can then be pushed below it in the merged plan. For the same reason such branches are kept
// where a volatile expression sits between the UNION ALL and a LIMIT with an OFFSET above it. The pushed LIMIT would
// skip the rows of the OFFSET before the expression is evaluated for them (nextval would return another value).
// Branches with aggregates that depend on the order of their input (first, list) are kept as well. A projection
// between the select list and the aggregate, which the rewrite of avg(x) into sum(x) / count(x) leaves there, is
// folded into the select list first (InlineProjection).
//
// The columns that are compared become group columns of the aggregate of the first branch, whose scan is restricted
// to the constants of all branches. A grouped aggregate returns the rows of every branch then. If the branches
// differ in constants of the select list or the groups, they are joined to the groups from a list of the branches.
// A branch without groups returns a row also where no row has its constants. The list of the branches is LEFT
// joined then, and the aggregates of the missing groups are replaced by their values over an empty input, which an
// aggregate over an empty result computes (as the decorrelation of aggregates does).
//
// The rows of the branches come out in a different order. The rewrite is therefore only done where the order of
// the UNION ALL cannot be observed (below a sort, a hash aggregate, a join, ...), as determined like
// RemoveRedundantOrder does, or where all children of the UNION ALL are such branches without groups, whose one row
// each is put back into the order of the branches by a sort on the position in the list.
//
// One pass is not always faster than the branches, see IsProfitable.
class UnionAggregateMerge {
	//! The branches are merged if their work per thread is estimated to be at least this many times the work of the
	//! merged plan
	static constexpr double MIN_GAIN = 1.25;
	//! The cost of a row for the merged aggregate, relative to its cost for the aggregate of a branch and to the
	//! cost of a row for a scan
	static constexpr double MERGED_AGGREGATE_COST = 2;
	//! What comparing a row of the merged scan with the constants of n branches costs more than comparing it with the
	//! constants of one branch, relative to the cost of a row of the scan of a branch (measured at one thread over
	//! 20 million unclustered rows). The scan checks an IN list of up to four constants for every row
	//! (ExpressionFilter::IsSmallNativeInFilter), which costs 0.6 per constant. A longer list only prunes row groups
	//! and is checked by a filter above the scan, which costs 0.25 per constant and 0.25 besides. An OR of the
	//! conjunctions of several columns is checked for every row and costs 1.15 per conjunction, as its first
	//! comparison decides most of them
	static constexpr double SMALL_IN_LIST_COST = 0.6;
	static constexpr double IN_LIST_COST = 0.25;
	static constexpr double IN_LIST_BASE_COST = 0.25;
	static constexpr double CONJUNCTION_COST = 1.15;
	//! What comparing a row with the string constants of n branches costs, per constant, relative to the cost of a row
	//! of the scan of a branch over a checkpointed table (measured like the costs above). Strings that fit into a
	//! string_t (string_t::INLINE_LENGTH) are compared in place and cost 0.6 per constant. Longer strings are
	//! compared through a pointer and, with a long common prefix, over many bytes, and cost up to 1.5 per constant
	static constexpr double INLINE_STRING_COST = 0.6;
	static constexpr double LONG_STRING_COST = 1.5;
	//! The cost of a row that a scan fetches through an index on the compared column, relative to the cost of a row
	//! of a sequential scan of a checkpointed table. Measured with an ART at one thread over 10 million rows, a few
	//! thousand rows spread over the row groups cost 200 to 250 ns each to fetch, against 0.9 ns per row of a
	//! sequential scan. A hundred thousand rows and more cost half as much each, but exceed the limit of an index scan
	static constexpr double INDEX_ROW_COST = 250;
	//! Constants of the select list are joined to the groups if the aggregate is estimated to return at most one
	//! row for this many rows of its input
	static constexpr double MIN_GROUP_REDUCTION = 16;
	//! Aggregates that keep the values of their input until they are finalized (median, DISTINCT, an ORDER BY of
	//! their own) hold the values of all branches at once in the merged plan, where the branches free theirs one
	//! after the other. The branches are merged only if this many times the size of the values of every row of the
	//! varying table fits within the memory limit of an operator. Values without a fixed size (strings, lists) have
	//! no size estimate and keep the branches
	static constexpr double COLLECTED_VALUES_HEADROOM = 4;
	//! The row group statistics of the varying scan are checked against the constants of the branches for at most
	//! this many row groups, spread evenly over the table, and with at most this many checks in total (a numeric
	//! column takes one lookup per row group, other columns one check per branch). With fewer row groups than the
	//! minimum within that limit, and for a table with more row groups than the last limit (2 billion rows at the
	//! default row group size), which are all listed first, the scan counts as one without statistics
	static constexpr idx_t MAX_SAMPLED_ROW_GROUPS = 128;
	static constexpr idx_t MIN_SAMPLED_ROW_GROUPS = 8;
	static constexpr idx_t MAX_ZONEMAP_CHECKS = 100000;
	static constexpr idx_t MAX_ZONEMAP_ROW_GROUPS = 16384;
	//! The rows that reach the aggregates of the branches are estimated for at most this many branches, spread evenly
	//! over the branches, as an estimate checks the filters of a branch against the statistics of every row group
	static constexpr idx_t MAX_SAMPLED_BRANCHES = 128;

	//! The table filters of a scan as conjuncts over its columns
	struct ScanFilters {
		ScanFilters() = default;
		// vector reallocation requires a nothrow move
		ScanFilters(ScanFilters &&) noexcept = default;
		ScanFilters &operator=(ScanFilters &&) noexcept = default;
		ScanFilters(const ScanFilters &) = delete;
		ScanFilters &operator=(const ScanFilters &) = delete;

		//! column = constant, by column (index in the column ids of the scan)
		map<idx_t, Value> equalities;
		//! Everything else, in the order of the filters
		vector<unique_ptr<Expression>> others;
	};

	//! A constant among the groups of the aggregate of a branch, or in its select list
	struct BranchConstant {
		//! The position among the groups, or in the select list
		idx_t position;
		Value constant;
	};

	//! A UNION ALL child of the form PROJECTION, optional FILTER, AGGREGATE
	struct Branch {
		explicit Branch(idx_t child_index_p) : child_index(child_index_p) {
		}
		Branch(Branch &&) noexcept = default;
		Branch &operator=(Branch &&) noexcept = default;
		Branch(const Branch &) = delete;
		Branch &operator=(const Branch &) = delete;

		//! The position among the children of the UNION ALL
		idx_t child_index;
		optional_ptr<LogicalProjection> projection;
		optional_ptr<LogicalAggregate> aggregate;
		//! The scans below the aggregate whose table filters are not part of the signature
		vector<reference<unique_ptr<LogicalOperator>>> scans;
		//! The table filters of those scans
		vector<ScanFilters> filters;
		//! The constants among the groups of the aggregate and then those of the select list, by position (the same
		//! positions in all branches of a signature)
		vector<BranchConstant> constants;
		//! How many of the constants are groups
		idx_t group_constant_count = 0;
		//! The constants that the filters of the varying scan compare its columns with
		vector<Value> keys;
	};

	static_assert(std::is_nothrow_move_constructible<ScanFilters>::value, "ScanFilters must be nothrow movable");
	static_assert(std::is_nothrow_move_constructible<Branch>::value, "Branch must be nothrow movable");

public:
	explicit UnionAggregateMerge(Optimizer &optimizer_p) : optimizer(optimizer_p) {
	}

	//! order_discarded tells whether no operator above op reads the order of its rows (see RemoveRedundantOrder).
	//! offset_above tells whether the nearest LIMIT above op has an OFFSET, volatile_above whether an operator between
	//! that LIMIT and op evaluates a volatile expression
	void Optimize(unique_ptr<LogicalOperator> &op, bool order_discarded, bool offset_above, bool volatile_above) {
		const auto children_discarded = RemoveRedundantOrder::ChildOrderDiscarded(*op, order_discarded);
		auto children_offset = offset_above;
		auto children_volatile = volatile_above;
		if (op->type == LogicalOperatorType::LOGICAL_LIMIT) {
			children_offset = op->Cast<LogicalLimit>().offset_val.Type() != LimitNodeType::UNSET;
			children_volatile = false;
		} else if (offset_above && !volatile_above) {
			children_volatile = IsVolatile(*op);
		}
		for (auto &child : op->children) {
			Optimize(child, children_discarded, children_offset, children_volatile);
		}
		if (op->type != LogicalOperatorType::LOGICAL_UNION || !op->Cast<LogicalSetOperation>().setop_all) {
			return;
		}
		if (!order_discarded && volatile_above) {
			// the sort that restores the order of the branches lets the LIMIT be pushed below the volatile expression,
			// which then skips the rows of the OFFSET instead of being evaluated for them
			return;
		}
		if (HasAggregateBranches(*op, order_discarded)) {
			// the signatures of the operators below this UNION ALL, one per state
			UnionAggregateMerge merge(optimizer);
			merge.state = make_uniq<PlanSignatureCreateState>(optimizer.context);
			merge.MergeBranches(op, order_discarded);
		}
	}

private:
	static bool IsUngrouped(const LogicalAggregate &aggregate) {
		return aggregate.groups.empty();
	}

	//! Whether an operator can fail on its own for some input, apart from its expressions. Only the operators listed
	//! here are known not to, every other one is taken to fail
	static bool OperatorCanThrow(const LogicalOperator &op) {
		switch (op.type) {
		case LogicalOperatorType::LOGICAL_PROJECTION:
		case LogicalOperatorType::LOGICAL_FILTER:
		case LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY:
		case LogicalOperatorType::LOGICAL_ORDER_BY:
		case LogicalOperatorType::LOGICAL_TOP_N:
		case LogicalOperatorType::LOGICAL_UNNEST:
		case LogicalOperatorType::LOGICAL_EXPRESSION_GET:
		case LogicalOperatorType::LOGICAL_DUMMY_SCAN:
		case LogicalOperatorType::LOGICAL_CROSS_PRODUCT:
		case LogicalOperatorType::LOGICAL_POSITIONAL_JOIN:
		case LogicalOperatorType::LOGICAL_UNION:
		case LogicalOperatorType::LOGICAL_EXCEPT:
		case LogicalOperatorType::LOGICAL_INTERSECT:
			return false;
		case LogicalOperatorType::LOGICAL_COMPARISON_JOIN:
		case LogicalOperatorType::LOGICAL_ANY_JOIN:
		case LogicalOperatorType::LOGICAL_ASOF_JOIN:
			// a SINGLE join, which a scalar subquery becomes, fails where the subquery returns more than one row
			return op.Cast<LogicalJoin>().join_type == JoinType::SINGLE;
		case LogicalOperatorType::LOGICAL_LIMIT: {
			// a computed LIMIT or OFFSET fails for a negative value, a constant one is checked by the binder
			auto &limit = op.Cast<LogicalLimit>();
			return limit.limit_val.GetExpression() || limit.offset_val.GetExpression();
		}
		case LogicalOperatorType::LOGICAL_GET: {
			// a table function, such as a CSV reader, can fail on the data it reads
			auto table = op.Cast<LogicalGet>().GetTable();
			return !table || !table->IsDuckTable();
		}
		default:
			// a window fails for a negative or NULL frame bound, and so may any operator not listed above
			return true;
		}
	}

	//! Whether an expression of the operator or of an operator below it, the table filters of scans included, can
	//! throw or is volatile, or an operator among them can fail on its own. The merged plan evaluates such an
	//! expression for other rows, or another number of times, than the branch does, so an error or a volatile call
	//! could appear or disappear. The scan returns the rows of all branches, a branch that the statistics show to be
	//! empty is not computed on its own, an aggregate without groups is dropped where nothing reads it, and what does
	//! not depend on the compared columns is evaluated once
	static bool CanThrowOrIsVolatile(LogicalOperator &op) {
		bool result = OperatorCanThrow(op);
		LogicalOperatorVisitor::EnumerateExpressions(
		    op, [&](unique_ptr<Expression> *expr) { result = result || (*expr)->CanThrow() || (*expr)->IsVolatile(); });
		if (op.type == LogicalOperatorType::LOGICAL_GET) {
			for (auto &entry : op.Cast<LogicalGet>().table_filters.ColumnFilters()) {
				auto &filter = ExpressionFilter::GetExpressionFilter(entry.Filter(), "UnionAggregateMerge");
				result = result || filter.expr->CanThrow() || filter.expr->IsVolatile();
			}
			for (auto filter : op.Cast<LogicalGet>().table_filters.GetMultiColumnFilters()) {
				auto &expression_filter = ExpressionFilter::GetExpressionFilter(*filter, "UnionAggregateMerge");
				result = result || expression_filter.expr->CanThrow() || expression_filter.expr->IsVolatile();
			}
		}
		for (auto &child : op.children) {
			result = result || CanThrowOrIsVolatile(*child);
		}
		return result;
	}

	//! Whether an expression of the operator itself is volatile
	static bool IsVolatile(const LogicalOperator &op) {
		bool result = false;
		LogicalOperatorVisitor::EnumerateExpressions(
		    op, [&](const unique_ptr<Expression> *expr) { result = result || (*expr)->IsVolatile(); });
		return result;
	}

	//! Whether an expression of the select list of a branch can throw
	static bool SelectListCanThrow(const LogicalOperator &child) {
		for (auto &expr : child.expressions) {
			if (expr->CanThrow()) {
				return true;
			}
		}
		return false;
	}

	//! Whether a projection below the select list of a branch can be folded into the expressions above it, which
	//! evaluate its expressions once per reference then, and under a TRY of the select list. The rewrite of avg(x)
	//! into sum(x) / count(x) leaves such a projection between the select list and the aggregate
	static bool IsInlineable(const LogicalOperator &op) {
		if (op.type != LogicalOperatorType::LOGICAL_PROJECTION) {
			return false;
		}
		for (auto &expr : op.expressions) {
			if (expr->IsVolatile() || expr->CanThrow()) {
				return false;
			}
		}
		return true;
	}

	//! The aggregate of a UNION ALL child of the form PROJECTION, optional FILTER, AGGREGATE, with an inlineable
	//! projection anywhere between the first PROJECTION and the AGGREGATE (see InlineProjection)
	static optional_ptr<LogicalOperator> BranchAggregate(LogicalOperator &child) {
		if (child.type != LogicalOperatorType::LOGICAL_PROJECTION) {
			return nullptr;
		}
		reference<LogicalOperator> below = *child.children[0];
		bool filter = false;
		bool projection = false;
		while (true) {
			if (!filter && below.get().type == LogicalOperatorType::LOGICAL_FILTER && !below.get().HasProjectionMap()) {
				filter = true;
			} else if (!projection && IsInlineable(below)) {
				projection = true;
			} else {
				break;
			}
			below = *below.get().children[0];
		}
		if (below.get().type != LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
			return nullptr;
		}
		return below.get();
	}

	//! Replaces the references to a projection with its expressions
	static void SubstituteProjection(unique_ptr<Expression> &expr, const LogicalProjection &projection) {
		if (expr->GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
			auto &binding = expr->Cast<BoundColumnRefExpression>().Binding();
			if (binding.table_index != projection.table_index) {
				return;
			}
			auto alias = expr->GetAlias();
			expr = projection.expressions[binding.column_index]->Copy();
			expr->SetAlias(alias);
			return;
		}
		ExpressionIterator::EnumerateChildren(
		    *expr, [&](unique_ptr<Expression> &child) { SubstituteProjection(child, projection); });
	}

	//! Folds the inlineable projection between the select list of a branch and its aggregate (BranchAggregate) into
	//! the select list and the filter above it, so that the branch has the form PROJECTION, optional FILTER, AGGREGATE
	static void InlineProjection(LogicalOperator &child) {
		vector<reference<LogicalOperator>> above {child};
		reference<unique_ptr<LogicalOperator>> below = child.children[0];
		while (below.get()->type == LogicalOperatorType::LOGICAL_FILTER) {
			above.emplace_back(*below.get());
			below = below.get()->children[0];
		}
		if (below.get()->type != LogicalOperatorType::LOGICAL_PROJECTION) {
			return;
		}
		auto &projection = below.get()->Cast<LogicalProjection>();
		for (auto &op : above) {
			for (auto &expr : op.get().expressions) {
				SubstituteProjection(expr, projection);
			}
		}
		below.get() = std::move(projection.children[0]);
	}

	//! Whether the children of the UNION ALL are candidates, found without computing anything as a UNION ALL can have
	//! thousands of children that are not. Two of them are aggregates, and where the order of the UNION ALL can be
	//! observed all of them are aggregates without groups
	static bool HasAggregateBranches(LogicalOperator &op, bool order_discarded) {
		idx_t count = 0;
		for (auto &child : op.children) {
			auto aggregate = BranchAggregate(*child);
			if (aggregate && (order_discarded || IsUngrouped(aggregate->Cast<LogicalAggregate>()))) {
				count++;
			} else if (!order_discarded) {
				return false;
			}
		}
		return count >= 2;
	}

	//! A hash of the tree of operator types below a child, which children with the same signature share. It is
	//! computed without serializing anything, so that a child whose tree no other child has is not serialized
	static hash_t Skeleton(const LogicalOperator &op) {
		auto result =
		    CombineHashScalar(Hash<uint64_t>(static_cast<uint64_t>(op.type)), Hash<uint64_t>(op.children.size()));
		for (auto &child : op.children) {
			result = CombineHashScalar(result, Skeleton(*child));
		}
		return result;
	}

	//! The signature of the input of an aggregate. The table filters of the scans that are reached through inner
	//! joins, cross products and filters are left out
	optional_ptr<const PlanSignature> InputSignature(unique_ptr<LogicalOperator> &op, Branch &branch, bool movable) {
		bool traverse = false;
		if (movable) {
			switch (op->type) {
			case LogicalOperatorType::LOGICAL_COMPARISON_JOIN:
				traverse = op->Cast<LogicalComparisonJoin>().join_type == JoinType::INNER && !op->HasProjectionMap();
				break;
			case LogicalOperatorType::LOGICAL_CROSS_PRODUCT:
				traverse = true;
				break;
			case LogicalOperatorType::LOGICAL_FILTER:
				traverse = !op->HasProjectionMap();
				break;
			default:
				break;
			}
		}
		vector<reference<const PlanSignature>> children;
		for (auto &child : op->children) {
			auto signature = InputSignature(child, branch, traverse);
			if (!signature) {
				return nullptr;
			}
			children.emplace_back(*signature);
		}
		auto create = [&]() {
			return PlanSignature::Create(*state, *op, std::move(children));
		};
		if (!movable || op->type != LogicalOperatorType::LOGICAL_GET) {
			return create();
		}
		auto &get = op->Cast<LogicalGet>();
		if (!get.children.empty() || get.table_filters.HasMultiColumnFilters() || get.dynamic_filters ||
		    get.extra_info.sample_options || get.has_pushed_projection || !get.projection_ids.empty()) {
			return create();
		}
		for (auto &entry : get.table_filters.ColumnFilters()) {
			auto &filter = ExpressionFilter::GetExpressionFilter(entry.Filter(), "UnionAggregateMerge");
			if (filter.expr->HasParameter() || ExpressionBarrier::Contains(*filter.expr)) {
				return create();
			}
		}
		auto filters = std::move(get.table_filters);
		get.table_filters = TableFilterSet();
		auto signature = create();
		get.table_filters = std::move(filters);
		branch.scans.emplace_back(op);
		return signature;
	}

	//! The signature of a child of the form PROJECTION, optional FILTER, AGGREGATE. The constants of the select list
	//! and constant groups (GROUP BY 'a') are not part of it
	optional_ptr<const PlanSignature> BranchSignature(unique_ptr<LogicalOperator> &child, Branch &branch,
	                                                  bool order_discarded) {
		auto branch_aggregate = BranchAggregate(*child);
		if (!branch_aggregate) {
			return nullptr;
		}
		if (!order_discarded && SelectListCanThrow(*child)) {
			// a LIMIT above the UNION ALL can be pushed below the sort that restores the order of the branches, so
			// that the merged plan evaluates the select list for fewer rows than the branches do
			return nullptr;
		}
		auto &aggregate = branch_aggregate->Cast<LogicalAggregate>();
		optional_ptr<LogicalOperator> having;
		if (child->children[0]->type == LogicalOperatorType::LOGICAL_FILTER) {
			having = child->children[0].get();
		}
		if (aggregate.grouping_sets.size() > 1 || !aggregate.grouping_functions.empty() ||
		    aggregate.preserve_input_order) {
			return nullptr;
		}
		if (aggregate.grouping_sets.size() == 1 && aggregate.grouping_sets[0].size() != aggregate.groups.size()) {
			return nullptr;
		}
		if (IsUngrouped(aggregate) && (having || aggregate.expressions.empty())) {
			// a branch without groups returns a row for an empty input, which a filter above it could remove
			return nullptr;
		}
		if (CanThrowOrIsVolatile(*child->children[0])) {
			return nullptr;
		}
		for (auto &expr : aggregate.expressions) {
			auto &bound = expr->Cast<BoundAggregateExpression>();
			if (!bound.GetOrderBys() &&
			    bound.Function().GetOrderDependent() == AggregateOrderDependent::ORDER_DEPENDENT) {
				// the merged plan reads the rows in another order, which first(x) or list(x) show
				return nullptr;
			}
		}
		branch.projection = child->Cast<LogicalProjection>();
		branch.aggregate = aggregate;

		auto signature = InputSignature(aggregate.children[0], branch, true);
		if (!signature || branch.scans.empty()) {
			return nullptr;
		}
		// constants among the groups and in the select list are in the signature by their type only, their values
		// are compared (IdenticalValues) when the branches are merged
		vector<unique_ptr<Expression>> constants;
		auto hide_constants = [&](vector<unique_ptr<Expression>> &expressions) {
			for (idx_t i = 0; i < expressions.size(); i++) {
				if (expressions[i]->GetExpressionClass() != ExpressionClass::BOUND_CONSTANT) {
					continue;
				}
				branch.constants.push_back(
				    BranchConstant {i, expressions[i]->Cast<BoundConstantExpression>().GetValue()});
				auto placeholder = make_uniq<BoundConstantExpression>(Value(expressions[i]->GetReturnType()));
				constants.push_back(std::move(expressions[i]));
				expressions[i] = std::move(placeholder);
			}
		};
		hide_constants(aggregate.groups);
		branch.group_constant_count = constants.size();
		auto aggregate_signature = PlanSignature::Create(*state, aggregate, {*signature});
		for (idx_t i = 0; i < constants.size(); i++) {
			aggregate.groups[branch.constants[i].position] = std::move(constants[i]);
		}
		constants.clear();
		signature = aggregate_signature;
		if (signature && having) {
			signature = PlanSignature::Create(*state, *having, {*signature});
		}
		if (!signature) {
			return nullptr;
		}
		hide_constants(child->expressions);
		auto child_signature = PlanSignature::Create(*state, *child, {*signature});
		for (idx_t i = 0; i < constants.size(); i++) {
			child->expressions[branch.constants[branch.group_constant_count + i].position] = std::move(constants[i]);
		}
		return child_signature;
	}

	//! Whether two constants of different branches are the same value of the same type, not only equal. INTERVAL
	//! '1 month' equals INTERVAL '30 days' and 0.0 equals -0.0, but a branch that returns one of them, or computes
	//! with it, is not the branch with the other. Only a constant that is identical in all branches stays in the
	//! merged plan, any other one comes from the list of the branches
	static bool IdenticalValues(const Value &left, const Value &right) {
		return left.type() == right.type() && left.IsNull() == right.IsNull() &&
		       PlanSignature::SerializedValue(left) == PlanSignature::SerializedValue(right);
	}

	//! Binds the column references of an expression to one table index, so that the serialized forms of the filters
	//! of different scans can be compared
	static void CanonicalBindings(unique_ptr<Expression> &expr) {
		if (expr->GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
			auto &column = expr->Cast<BoundColumnRefExpression>();
			expr = column.WithBinding(ColumnBinding(TableIndex(0), column.Binding().column_index));
			return;
		}
		ExpressionIterator::EnumerateChildren(*expr, [&](unique_ptr<Expression> &child) { CanonicalBindings(child); });
	}

	//! Whether the values of a type that are equal are the same value, so that grouping by a column of the type
	//! separates what the comparisons with different constants separate
	static bool IsKeyType(const LogicalType &type) {
		return !type.IsNested() && type.EqualValuesAreIdentical();
	}

	//! The table filters of a scan as conjuncts over its columns
	static void GetScanFilters(LogicalGet &get, ScanFilters &result) {
		vector<unique_ptr<Expression>> conjuncts;
		for (auto &entry : get.table_filters.ColumnFilters()) {
			const auto index = entry.GetIndex();
			D_ASSERT(index.GetIndex() < get.GetColumnIds().size());
			BoundColumnRefExpression column(get.GetColumnType(get.GetColumnIds()[index.GetIndex()]),
			                                ColumnBinding(get.table_index, index));
			conjuncts.push_back(entry.Filter().ToExpression(column));
		}
		LogicalFilter::SplitPredicates(conjuncts);
		for (auto &conjunct : conjuncts) {
			if (conjunct->GetExpressionType() == ExpressionType::COMPARE_EQUAL &&
			    BoundComparisonExpression::IsComparison(*conjunct)) {
				auto &comparison = conjunct->Cast<BoundFunctionExpression>();
				reference<const Expression> left = BoundComparisonExpression::Left(comparison);
				reference<const Expression> right = BoundComparisonExpression::Right(comparison);
				if (left.get().GetExpressionClass() == ExpressionClass::BOUND_CONSTANT) {
					std::swap(left, right);
				}
				if (left.get().GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF &&
				    right.get().GetExpressionClass() == ExpressionClass::BOUND_CONSTANT) {
					auto &column = left.get().Cast<BoundColumnRefExpression>();
					auto &constant = right.get().Cast<BoundConstantExpression>().GetValue();
					const auto column_index = column.Binding().column_index.GetIndex();
					if (column.Depth() == 0 && column.Binding().table_index == get.table_index && !constant.IsNull() &&
					    constant.type() == column.GetReturnType() && IsKeyType(constant.type()) &&
					    IsKeyType(column.GetReturnType()) &&
					    result.equalities.find(column_index) == result.equalities.end()) {
						result.equalities.emplace(column_index, constant);
						continue;
					}
				}
			}
			result.others.push_back(std::move(conjunct));
		}
	}

	//! The columns and filters of the scans of a branch with the constants of the equalities left out, as a string,
	//! and the filters themselves in the branch. The branches of a signature that share the shape read the same
	//! columns (the signature covers all columns of a table), compare the same ones with constants and have the same
	//! other filters, so that only the constants can set their scans apart. Empty where a filter cannot be serialized
	static string FilterShape(Branch &branch) {
		string shape;
		auto append = [&](const string &part) {
			shape += to_string(part.size()) + ":" + part;
		};
		for (auto &scan : branch.scans) {
			auto &get = scan.get()->Cast<LogicalGet>();
			for (auto &column : get.GetColumnIds()) {
				shape += to_string(column.GetPrimaryIndex()) + ",";
			}
			ScanFilters filters;
			GetScanFilters(get, filters);
			for (auto &entry : filters.equalities) {
				shape += "=" + to_string(entry.first);
				append(PlanSignature::SerializedValue(Value(entry.second.type())));
			}
			for (auto &other : filters.others) {
				auto canonical = other->Copy();
				CanonicalBindings(canonical);
				auto serialized = PlanSignature::SerializedExpression(*canonical);
				if (serialized.empty()) {
					return string();
				}
				shape += "~";
				append(serialized);
			}
			shape += ";";
			branch.filters.push_back(std::move(filters));
		}
		return shape;
	}

	//! Whether the scans of two branches of one shape compare their columns with the same constants
	static bool IdenticalEqualities(const map<idx_t, Value> &left, const map<idx_t, Value> &right) {
		D_ASSERT(left.size() == right.size());
		for (auto &entry : left) {
			if (!IdenticalValues(right.at(entry.first), entry.second)) {
				return false;
			}
		}
		return true;
	}

	//! Chooses the branches of one filter shape that can be computed by the aggregate of the first of them. `merged`
	//! holds them, `varying_scan` the scan whose constants differ and `key_columns` the columns that differ
	bool FindMergeableBranches(const vector<reference<Branch>> &branches, vector<reference<Branch>> &merged,
	                           idx_t &varying_scan, vector<idx_t> &key_columns) {
		auto &primary = branches[0].get();
		// the scan whose constants differ from those of the first branch, the same one in every branch
		optional_idx varying;
		vector<reference<Branch>> candidates;
		for (idx_t b = 1; b < branches.size(); b++) {
			auto &branch = branches[b].get();
			optional_idx branch_varying;
			bool valid = true;
			for (idx_t i = 0; i < primary.filters.size() && valid; i++) {
				if (!IdenticalEqualities(primary.filters[i].equalities, branch.filters[i].equalities)) {
					valid = !branch_varying.IsValid();
					branch_varying = i;
				}
			}
			if (!valid || !branch_varying.IsValid()) {
				continue;
			}
			if (!varying.IsValid()) {
				varying = branch_varying;
			}
			if (varying.GetIndex() == branch_varying.GetIndex()) {
				candidates.push_back(branch);
			}
		}
		if (!varying.IsValid()) {
			return false;
		}
		varying_scan = varying.GetIndex();
		// the columns whose constants differ
		for (auto &entry : primary.filters[varying_scan].equalities) {
			for (auto &candidate : candidates) {
				if (!IdenticalValues(candidate.get().filters[varying_scan].equalities.at(entry.first), entry.second)) {
					key_columns.push_back(entry.first);
					break;
				}
			}
		}
		D_ASSERT(!key_columns.empty());
		// the branches with constants that no earlier branch has
		unordered_set<string> seen;
		auto add_branch = [&](Branch &branch) {
			string key;
			for (auto column : key_columns) {
				branch.keys.push_back(branch.filters[varying_scan].equalities.at(column));
				auto serialized = PlanSignature::SerializedValue(branch.keys.back());
				key += to_string(serialized.size()) + ":" + serialized;
			}
			if (seen.insert(std::move(key)).second) {
				merged.push_back(branch);
			}
		};
		add_branch(primary);
		for (auto &candidate : candidates) {
			add_branch(candidate.get());
		}
		return merged.size() >= 2;
	}

	//! The constants of the groups and of the select list that differ between the branches, as indexes into the
	//! constants of a Branch
	static vector<idx_t> DifferingConstants(const vector<reference<Branch>> &merged) {
		auto &primary = merged[0].get();
		vector<idx_t> result;
		for (idx_t c = 0; c < primary.constants.size(); c++) {
			for (auto &branch : merged) {
				if (!IdenticalValues(branch.get().constants[c].constant, primary.constants[c].constant)) {
					result.push_back(c);
					break;
				}
			}
		}
		return result;
	}

	//! The rows of the row groups that the varying scan reads, as far as the zonemaps of a sample of its row groups
	//! tell. A row group that the filters shared by all branches do not skip counts for every branch whose constants
	//! it can hold in branch_rows, and once in merged_rows if it can hold the constants of any branch. merged_tasks
	//! is the number of such row groups, which the merged scan hands out to threads. False if that is not known
	bool VaryingScanRows(LogicalGet &get, const vector<reference<Branch>> &merged, const vector<idx_t> &key_columns,
	                     double &branch_rows, double &merged_rows, double &merged_tasks) {
		auto &context = optimizer.context;
		auto table = get.GetTable();
		if (!table || !table->IsDuckTable() || !get.function.get_partition_stats || !get.bind_data) {
			return false;
		}
		vector<StorageIndex> storage_indexes;
		vector<LogicalType> key_types;
		for (auto column : key_columns) {
			StorageIndex storage_index;
			if (!get.TryGetStorageIndex(get.GetColumnIds()[column], storage_index)) {
				return false;
			}
			storage_indexes.push_back(std::move(storage_index));
			key_types.push_back(get.GetColumnType(get.GetColumnIds()[column]));
		}
		// with one numeric column the constants within the bounds of a row group are found in the sorted constants,
		// otherwise every branch is checked against every row group
		const bool sorted_keys =
		    key_columns.size() == 1 && BaseStatistics::GetStatsType(key_types[0]) == StatisticsType::NUMERIC_STATS;
		// the limit is checked before any row group is loaded
		auto &storage = table->Cast<DuckTableEntry>().GetStorage();
		if (storage.GetRowGroupCountWithoutLoading(context) > MAX_ZONEMAP_ROW_GROUPS) {
			return false;
		}
		GetPartitionStatsInput input(get.function, get.bind_data.get());
		auto partitions = get.function.get_partition_stats(context, input);
		if (partitions.empty() || partitions.size() > MAX_ZONEMAP_ROW_GROUPS) {
			return false;
		}
		// only so many row groups are looked at, evenly spread over the table, as whether the rows are clustered by
		// the compared columns shows in any part of it and the work stays the same for a table of any size
		idx_t sample_size = MAX_SAMPLED_ROW_GROUPS;
		if (!sorted_keys) {
			sample_size = MinValue(sample_size, MAX_ZONEMAP_CHECKS / (merged.size() * key_columns.size()));
		}
		if (sample_size < MIN_SAMPLED_ROW_GROUPS && sample_size < partitions.size()) {
			return false;
		}
		const auto stride = (partitions.size() + sample_size - 1) / sample_size;
		vector<Value> keys;
		if (sorted_keys) {
			for (auto &branch : merged) {
				keys.push_back(branch.get().keys[0]);
			}
			std::sort(keys.begin(), keys.end(), ValueOperations::LessThan);
		}
		// the comparisons of the branches, as the scan checks them against the statistics of a row group
		vector<vector<unique_ptr<ExpressionFilter>>> filters;
		for (auto &branch : merged) {
			vector<unique_ptr<ExpressionFilter>> branch_filters;
			for (auto &key : branch.get().keys) {
				branch_filters.push_back(ExpressionFilter::CreateComparisonFilter(ExpressionType::COMPARE_EQUAL, key));
			}
			filters.push_back(std::move(branch_filters));
		}
		// the filters on other columns, which all branches share and the merged scan keeps. They skip the row groups
		// whose statistics rule them out, as the scan checks them, optional parts such as a short IN list included
		vector<PartitionFilterStatistics> shared_filters;
		get.table_filters.VisitFilters([&](const TableFilter &entry, array_ptr<const ProjectionIndex> columns) {
			for (auto column : columns) {
				if (std::find(key_columns.begin(), key_columns.end(), column.GetIndex()) != key_columns.end()) {
					return;
				}
			}
			const auto &filter = ExpressionFilter::GetExpressionFilter(entry, "UnionAggregateMerge");
			if (filter.expr->HasParameter()) {
				return;
			}
			shared_filters.emplace_back(*filter.expr, get, columns);
		});
		const auto skips = [](FilterPropagateResult pruning) {
			return pruning == FilterPropagateResult::FILTER_ALWAYS_FALSE ||
			       pruning == FilterPropagateResult::FILTER_FALSE_OR_NULL;
		};
		const auto shared_filters_skip = [&](PartitionRowGroup &row_group) {
			const auto policy = PartitionFilterStatistics::MinMaxPolicy::ALLOW_BOUNDS;
			for (auto &filter : shared_filters) {
				if (skips(filter.CheckPruning(context, row_group, policy))) {
					return true;
				}
			}
			return false;
		};
		branch_rows = 0;
		merged_rows = 0;
		merged_tasks = 0;
		double table_rows = 0;
		for (auto &partition : partitions) {
			table_rows += double(partition.count);
		}
		double sampled_rows = 0;
		idx_t sampled_count = 0;
		vector<unique_ptr<BaseStatistics>> statistics(key_columns.size());
		for (idx_t partition_idx = 0; partition_idx < partitions.size(); partition_idx += stride) {
			auto &partition = partitions[partition_idx];
			sampled_rows += double(partition.count);
			sampled_count++;
			idx_t readers = merged.size();
			if (partition.partition_row_group) {
				if (shared_filters_skip(*partition.partition_row_group)) {
					// no branch reads the row group
					continue;
				}
				for (idx_t k = 0; k < key_columns.size(); k++) {
					statistics[k] = partition.partition_row_group->GetColumnStatistics(storage_indexes[k]);
					if (statistics[k] && !statistics[k]->GetType().EqualsIncludingCollation(key_types[k])) {
						statistics[k].reset();
					}
				}
				readers = 0;
				if (sorted_keys && statistics[0] && NumericStats::HasMinMax(*statistics[0])) {
					// a comparison with a constant outside of the bounds skips the row group
					auto first = std::lower_bound(keys.begin(), keys.end(), NumericStats::Min(*statistics[0]),
					                              ValueOperations::LessThan);
					auto last = std::upper_bound(keys.begin(), keys.end(), NumericStats::Max(*statistics[0]),
					                             ValueOperations::LessThan);
					readers = first < last ? NumericCast<idx_t>(last - first) : 0;
					branch_rows += double(readers) * double(partition.count);
					merged_rows += readers > 0 ? double(partition.count) : 0;
					merged_tasks += readers > 0 ? 1 : 0;
					continue;
				}
				for (auto &branch_filters : filters) {
					bool skipped = false;
					for (idx_t k = 0; k < key_columns.size() && !skipped; k++) {
						if (!statistics[k]) {
							continue;
						}
						auto pruning = ExpressionFilter::CheckExpressionStatistics(context, *branch_filters[k]->expr,
						                                                           *statistics[k]);
						skipped = pruning == FilterPropagateResult::FILTER_ALWAYS_FALSE ||
						          pruning == FilterPropagateResult::FILTER_FALSE_OR_NULL;
					}
					readers += skipped ? 0 : 1;
				}
			}
			branch_rows += double(readers) * double(partition.count);
			merged_rows += readers > 0 ? double(partition.count) : 0;
			merged_tasks += readers > 0 ? 1 : 0;
		}
		if (sampled_rows <= 0) {
			return false;
		}
		// what the sample says, for the whole table
		branch_rows *= table_rows / sampled_rows;
		merged_rows *= table_rows / sampled_rows;
		merged_tasks *= double(partitions.size()) / double(sampled_count);
		return true;
	}

	//! The tasks that a scan of this many rows hands out to threads, one per row group of its table, or of the default
	//! row group size where the table is not known. The row group size is the one that the table is attached with,
	//! which its row groups need not have, so where they can be read the tasks are counted from them (VaryingScanRows)
	static double ScanTasks(const LogicalGet &get, double rows) {
		double task_rows = DEFAULT_ROW_GROUP_SIZE;
		auto table = get.GetTable();
		if (table && table->IsDuckTable()) {
			task_rows = double(table->Cast<DuckTableEntry>().GetStorage().GetRowGroupSize());
		}
		return std::ceil(MaxValue<double>(rows, 1) / task_rows);
	}

	//! The tasks that a scan of this many rows through an index hands out to threads, one per vector of row ids
	static double IndexScanTasks(double rows) {
		return std::ceil(MaxValue<double>(rows, 1) / STANDARD_VECTOR_SIZE);
	}

	//! The most rows that a scan of the varying table fetches through an index on the compared column instead of
	//! reading its row groups. The table scan probes the indexes that can answer its filters in a fixed order and
	//! uses the first one whose rows stay within the limit that its scan sets, which the index types tell without a
	//! scan being started (IndexScan::PlanCandidates), or UNKNOWN where only a scan would tell. An index fetches
	//! the rows of its own keys, so one on another column, which answers a filter that the branches share, fetches
	//! the same rows for every branch and is passed over, and the limit of the first index whose keys are the
	//! compared column is taken for every branch and for the merged scan, which compares the same column. NONE
	//! without such an index, and where the branches compare several columns, as the merged scan then checks an OR
	//! of their conjunctions, which no index answers
	IndexScanPlan IndexScanRowLimit(const LogicalGet &get, const vector<idx_t> &key_columns, double &row_limit) {
		auto &context = optimizer.context;
		auto table = get.GetTable();
		if (key_columns.size() != 1 || !table || !table->IsDuckTable()) {
			return IndexScanPlan::NONE;
		}
		auto &storage = table->Cast<DuckTableEntry>().GetStorage();
		auto &transaction = DuckTransaction::Get(context, storage.GetAttached());
		auto &columns = table->GetColumns();
		const IndexScanTableInput input {context,
		                                 columns,
		                                 get.GetColumnIds(),
		                                 get.table_filters,
		                                 storage.GetTotalRows(),
		                                 transaction.view.visibility_bound};
		const auto key_column = get.GetColumnIds()[key_columns[0]].ToLogical();
		optional_idx limit;
		const auto plan =
		    IndexScan::PlanCandidates(input, *storage.GetDataTableInfo(), [&](IndexScanCandidate &candidate) {
			    auto &index = *candidate.handle;
			    auto &column_ids = index.GetColumnIds();
			    for (auto &scan_key : candidate.scan_keys) {
				    // the keys of the index that the filters of the scan use, which must be the compared column
				    auto &key = *index.unbound_expressions[scan_key.key_index];
				    if (key.GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF) {
					    return false;
				    }
				    const auto ordinal = key.Cast<BoundColumnRefExpression>().Binding().column_index.GetIndex();
				    if (ordinal >= column_ids.size() ||
				        columns.GetColumn(PhysicalIndex(column_ids[ordinal])).Logical() != key_column) {
					    return false;
				    }
			    }
			    limit = candidate.row_limit;
			    return true;
		    });
		if (plan == IndexScanPlan::ACCEPTED) {
			row_limit = limit.IsValid() ? double(limit.GetIndex()) : NumericLimits<double>::Maximum();
		}
		return plan;
	}

	//! The column that a join compares, where the join reads it from a scan directly or through a cast between
	//! integer widths, which the filter of the hash join on the other side is pushed through as well
	//! (JoinFilterPushdownOptimizer)
	static optional_ptr<const BoundColumnRefExpression> JoinKeyColumn(const Expression &expr) {
		if (expr.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
			return &expr.Cast<BoundColumnRefExpression>();
		}
		if (BoundCastExpression::IsCast(expr)) {
			auto &child = BoundCastExpression::Child(expr.Cast<BoundFunctionExpression>());
			if (JoinFilterPushdownOptimizer::IsIntegralCast(child.GetReturnType(), expr.GetReturnType())) {
				return JoinKeyColumn(child);
			}
		}
		return nullptr;
	}

	//! The columns of scans other than the varying one that an inner join below the aggregate compares for equality
	//! with a column of the varying scan, by the table index of the scan
	static void JoinKeys(const LogicalOperator &op, const LogicalGet &varying,
	                     unordered_map<TableIndex, ProjectionIndex> &keys) {
		if (op.type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN &&
		    op.Cast<LogicalComparisonJoin>().join_type == JoinType::INNER) {
			for (auto &condition : op.Cast<LogicalComparisonJoin>().conditions) {
				if (!condition.IsComparison() || condition.GetComparisonType() != ExpressionType::COMPARE_EQUAL) {
					continue;
				}
				auto left_column = JoinKeyColumn(condition.GetLHS());
				auto right_column = JoinKeyColumn(condition.GetRHS());
				if (!left_column || !right_column) {
					continue;
				}
				auto &left = left_column->Binding();
				auto &right = right_column->Binding();
				if (left.table_index == varying.table_index) {
					keys.emplace(right.table_index, right.column_index);
				} else if (right.table_index == varying.table_index) {
					keys.emplace(left.table_index, left.column_index);
				}
			}
		}
		for (auto &child : op.children) {
			JoinKeys(*child, varying, keys);
		}
	}

	//! The rows that the scans below an operator other than the varying one read, and the most tasks that one of
	//! them hands out to threads, for the branches together and for the merged plan
	struct OtherScans {
		double branch_rows = 0;
		double merged_rows = 0;
		double branch_tasks = 0;
		double merged_tasks = 0;
	};

	//! Whether the row groups of a column of this type have numeric statistics whose bounds are read as numbers
	//! (NumericBounds). Decimals wider than 38 digits are stored as BIGNUM, with statistics of their own
	static bool HasNumericBounds(const LogicalType &type) {
		return BaseStatistics::GetStatsType(type) == StatisticsType::NUMERIC_STATS &&
		       type.InternalType() != PhysicalType::INTERVAL;
	}

	//! The bounds of numeric statistics as numbers, through the physical type, as dates and timestamps are integers
	//! as well. False where the statistics have no bounds
	static bool NumericBounds(const BaseStatistics &stats, double &min, double &max) {
		if (!NumericStats::HasMinMax(stats)) {
			return false;
		}
		switch (stats.GetType().InternalType()) {
		case PhysicalType::BOOL:
			min = NumericStats::GetMin<bool>(stats);
			max = NumericStats::GetMax<bool>(stats);
			return true;
		case PhysicalType::INT8:
			min = NumericStats::GetMin<int8_t>(stats);
			max = NumericStats::GetMax<int8_t>(stats);
			return true;
		case PhysicalType::INT16:
			min = NumericStats::GetMin<int16_t>(stats);
			max = NumericStats::GetMax<int16_t>(stats);
			return true;
		case PhysicalType::INT32:
			min = NumericStats::GetMin<int32_t>(stats);
			max = NumericStats::GetMax<int32_t>(stats);
			return true;
		case PhysicalType::INT64:
			min = double(NumericStats::GetMin<int64_t>(stats));
			max = double(NumericStats::GetMax<int64_t>(stats));
			return true;
		case PhysicalType::UINT8:
			min = NumericStats::GetMin<uint8_t>(stats);
			max = NumericStats::GetMax<uint8_t>(stats);
			return true;
		case PhysicalType::UINT16:
			min = NumericStats::GetMin<uint16_t>(stats);
			max = NumericStats::GetMax<uint16_t>(stats);
			return true;
		case PhysicalType::UINT32:
			min = NumericStats::GetMin<uint32_t>(stats);
			max = NumericStats::GetMax<uint32_t>(stats);
			return true;
		case PhysicalType::UINT64:
			min = double(NumericStats::GetMin<uint64_t>(stats));
			max = double(NumericStats::GetMax<uint64_t>(stats));
			return true;
		case PhysicalType::INT128:
			return Hugeint::TryCast(NumericStats::GetMin<hugeint_t>(stats), min) &&
			       Hugeint::TryCast(NumericStats::GetMax<hugeint_t>(stats), max);
		case PhysicalType::UINT128:
			return Uhugeint::TryCast(NumericStats::GetMin<uhugeint_t>(stats), min) &&
			       Uhugeint::TryCast(NumericStats::GetMax<uhugeint_t>(stats), max);
		case PhysicalType::FLOAT:
			min = NumericStats::GetMin<float>(stats);
			max = NumericStats::GetMax<float>(stats);
			return true;
		case PhysicalType::DOUBLE:
			min = NumericStats::GetMin<double>(stats);
			max = NumericStats::GetMax<double>(stats);
			return true;
		default:
			return false;
		}
	}

	//! The bounds of the join column in a sampled row group, as numbers (NumericBounds) or as the ranks of its string
	//! bounds among those of all sampled row groups (RankStringBounds)
	struct RowGroupBounds {
		double minimum;
		double maximum;
	};

	//! The bounds of a string column in a sampled row group, as the statistics hold them
	struct StringBounds {
		string minimum;
		string maximum;
	};

	//! Whether the row groups of a column of this type have string statistics, whose bounds are prefixes of the
	//! smallest and the largest string and are ordered like the strings
	static bool HasStringBounds(const LogicalType &type) {
		return BaseStatistics::GetStatsType(type) == StatisticsType::STRING_STATS;
	}

	//! Replaces the bounds of the sampled row groups with string statistics by the ranks of their strings among the
	//! bounds of all of them, so that a range of ranks is a range of keys, as a range of numbers is. A row group
	//! without bounds keeps its unbounded bounds. domain_min and domain_max are the first and last rank
	static void RankStringBounds(const vector<StringBounds> &strings, vector<RowGroupBounds> &bounds,
	                             double &domain_min, double &domain_max) {
		D_ASSERT(strings.size() == bounds.size());
		vector<string> ranks;
		for (idx_t i = 0; i < bounds.size(); i++) {
			if (bounds[i].maximum < std::numeric_limits<double>::infinity()) {
				ranks.push_back(strings[i].minimum);
				ranks.push_back(strings[i].maximum);
			}
		}
		std::sort(ranks.begin(), ranks.end());
		ranks.erase(std::unique(ranks.begin(), ranks.end()), ranks.end());
		const auto rank = [&](const string &bound) {
			return double(std::lower_bound(ranks.begin(), ranks.end(), bound) - ranks.begin());
		};
		for (idx_t i = 0; i < bounds.size(); i++) {
			if (bounds[i].maximum < std::numeric_limits<double>::infinity()) {
				bounds[i] = RowGroupBounds {rank(strings[i].minimum), rank(strings[i].maximum)};
			}
		}
		domain_min = 0;
		domain_max = double(ranks.size()) - 1;
	}

	//! The shares of the rows of a scan, and the row groups, that the branches together and the merged plan read
	//! where the scan is joined to the varying scan on column. The hash join builds on the varying side, the smaller
	//! one, and the scan skips the row groups whose bounds of the column lie outside of the keys of the build side
	//! (JoinFilterPushdownOptimizer). Which keys the constants of a branch select is not known. They are taken to be
	//! as many consecutive keys as the share of the varying table that the branch selects, the best case for the
	//! branches, anywhere in the domain of the column, so a row group is read with the probability that its bounds
	//! and such a range meet. The merged plan builds on the rows of all branches. Where the scan is not clustered by
	//! the column the bounds of its row groups span the domain and every branch reads them all. The bounds of a
	//! string column are ranked among the bounds of all sampled row groups, which spans the domain as well. False
	//! where the row groups are not known, the column has neither numeric nor string statistics or the varying side
	//! is not the smaller one
	bool JoinedScanShares(LogicalGet &get, ProjectionIndex column, double varying_rows, double branch_share,
	                      double branch_count, double &branch_rows, double &merged_rows, double &branch_tasks,
	                      double &merged_tasks) {
		auto &context = optimizer.context;
		auto table = get.GetTable();
		if (!table || !table->IsDuckTable() || !get.function.get_partition_stats || !get.bind_data ||
		    column.GetIndex() >= get.GetColumnIds().size()) {
			return false;
		}
		auto &column_id = get.GetColumnIds()[column.GetIndex()];
		StorageIndex storage_index;
		if (!get.TryGetStorageIndex(column_id, storage_index)) {
			return false;
		}
		const auto &type = get.GetColumnType(column_id);
		const bool string_bounds = HasStringBounds(type);
		if ((!HasNumericBounds(type) && !string_bounds) || varying_rows > double(get.EstimateCardinality(context))) {
			return false;
		}
		auto &storage = table->Cast<DuckTableEntry>().GetStorage();
		if (storage.GetRowGroupCountWithoutLoading(context) > MAX_ZONEMAP_ROW_GROUPS) {
			return false;
		}
		GetPartitionStatsInput input(get.function, get.bind_data.get());
		auto partitions = get.function.get_partition_stats(context, input);
		if (partitions.empty() || partitions.size() > MAX_ZONEMAP_ROW_GROUPS) {
			return false;
		}
		// the bounds of the column in a sample of the row groups, spread evenly over the table
		const auto stride = (partitions.size() + MAX_SAMPLED_ROW_GROUPS - 1) / MAX_SAMPLED_ROW_GROUPS;
		vector<RowGroupBounds> bounds;
		vector<StringBounds> strings;
		vector<double> counts;
		bool domain_known = false;
		double domain_min = 0;
		double domain_max = 0;
		double sampled_rows = 0;
		for (idx_t partition_idx = 0; partition_idx < partitions.size(); partition_idx += stride) {
			auto &partition = partitions[partition_idx];
			sampled_rows += double(partition.count);
			counts.push_back(double(partition.count));
			// read by every branch, unless the statistics have bounds
			bounds.push_back(RowGroupBounds {0, std::numeric_limits<double>::infinity()});
			strings.emplace_back();
			unique_ptr<BaseStatistics> statistics;
			if (partition.partition_row_group) {
				statistics = partition.partition_row_group->GetColumnStatistics(storage_index);
			}
			if (!statistics || !statistics->GetType().EqualsIncludingCollation(type)) {
				continue;
			}
			if (string_bounds) {
				if (StringStats::HasMinMax(*statistics)) {
					strings.back() = StringBounds {StringStats::Min(*statistics), StringStats::Max(*statistics)};
					bounds.back() = RowGroupBounds {0, 0};
				}
				continue;
			}
			double min;
			double max;
			if (!NumericBounds(*statistics, min, max)) {
				continue;
			}
			domain_min = domain_known ? MinValue(domain_min, min) : min;
			domain_max = domain_known ? MaxValue(domain_max, max) : max;
			domain_known = true;
			bounds.back() = RowGroupBounds {min, max};
		}
		if (sampled_rows <= 0) {
			return false;
		}
		if (string_bounds) {
			RankStringBounds(strings, bounds, domain_min, domain_max);
		}
		// a key is a point of the domain for a fractional column, one of its values for an integral one or a rank
		const auto point = TypeIsIntegral(type.InternalType()) || string_bounds ? 1 : 0;
		const auto domain = domain_max - domain_min + point;
		const auto merged_share = MinValue<double>(1, branch_share * branch_count);
		branch_rows = 0;
		merged_rows = 0;
		branch_tasks = 0;
		merged_tasks = 0;
		for (idx_t i = 0; i < bounds.size(); i++) {
			// the probability that the bounds and a range of keys of the share meet
			double branch_read = 1;
			double merged_read = 1;
			if (domain > 0 && bounds[i].maximum < std::numeric_limits<double>::infinity()) {
				const auto width = (bounds[i].maximum - bounds[i].minimum + point) / domain;
				branch_read = MinValue<double>(1, width + branch_share);
				merged_read = MinValue<double>(1, width + merged_share);
			}
			branch_rows += branch_read * counts[i];
			merged_rows += merged_read * counts[i];
			branch_tasks += branch_read;
			merged_tasks += merged_read;
		}
		// what the sample says, for the whole table, as shares of the rows and in row groups
		const auto sample_scale = double(partitions.size()) / double(bounds.size());
		branch_rows *= branch_count / sampled_rows;
		merged_rows /= sampled_rows;
		branch_tasks *= branch_count * sample_scale;
		merged_tasks *= sample_scale;
		return true;
	}

	//! The rows of the scans below an operator other than the varying one, and the most tasks that one of them hands
	//! out, for the branches together and for the merged plan. Every branch reads all of a scan, unless the scan is
	//! joined to the varying scan and skips row groups (JoinedScanShares). varying_rows is the estimate of the rows
	//! of the varying scan of one branch, branch_share their share of its table
	void OtherScanRows(LogicalOperator &op, const LogicalGet &varying,
	                   const unordered_map<TableIndex, ProjectionIndex> &keys, double varying_rows, double branch_share,
	                   double branch_count, OtherScans &result) {
		if (op.type == LogicalOperatorType::LOGICAL_GET && &op != &varying) {
			auto &get = op.Cast<LogicalGet>();
			const auto scan_rows = double(get.EstimateCardinality(optimizer.context));
			double branch_rows = branch_count;
			double merged_rows = 1;
			double merged_tasks = ScanTasks(get, scan_rows);
			double branch_tasks = branch_count * merged_tasks;
			auto key = keys.find(get.table_index);
			if (key != keys.end()) {
				JoinedScanShares(get, key->second, varying_rows, branch_share, branch_count, branch_rows, merged_rows,
				                 branch_tasks, merged_tasks);
			}
			result.branch_rows += branch_rows * scan_rows;
			result.merged_rows += merged_rows * scan_rows;
			result.branch_tasks = MaxValue(result.branch_tasks, branch_tasks);
			result.merged_tasks = MaxValue(result.merged_tasks, merged_tasks);
		}
		for (auto &child : op.children) {
			OtherScanRows(*child, varying, keys, varying_rows, branch_share, branch_count, result);
		}
	}

	//! What comparing a row of the merged scan with the constants of the branches costs more than comparing it with
	//! the constants of one branch, where the constants are strings (INLINE_STRING_COST, LONG_STRING_COST)
	static double StringComparisonCost(const vector<Value> &keys) {
		double cost_per_constant = INLINE_STRING_COST;
		for (auto &key : keys) {
			if (!key.IsNull() && StringValue::Get(key).size() > string_t::INLINE_LENGTH) {
				cost_per_constant = LONG_STRING_COST;
			}
		}
		return IN_LIST_BASE_COST + cost_per_constant * double(keys.size());
	}

	//! The rows that every branch is estimated to have, as estimate gives them, for all branches together, as every
	//! branch estimates them for itself. With many branches a sample of them, spread evenly over the branches, is
	//! estimated and scaled by their count, as join ordering repeats the estimates for the branches that stay
	//! separate. False where a branch has no estimate
	template <class ESTIMATE>
	static bool EstimateBranchRows(const vector<reference<Branch>> &merged, ESTIMATE estimate, double &rows) {
		const auto stride = (merged.size() + MAX_SAMPLED_BRANCHES - 1) / MAX_SAMPLED_BRANCHES;
		rows = 0;
		idx_t sampled_count = 0;
		for (idx_t b = 0; b < merged.size(); b += stride) {
			const auto branch_rows = estimate(merged[b].get());
			if (!branch_rows) {
				return false;
			}
			rows += *branch_rows;
			sampled_count++;
		}
		rows *= double(merged.size()) / double(sampled_count);
		return true;
	}

	//! The rows that an operator of every branch, as target gives it, is estimated to return, for all branches
	//! together
	template <class TARGET>
	static bool EstimateBranchRows(RelationStatsExtractor &extractor, const vector<reference<Branch>> &merged,
	                               TARGET target, double &rows) {
		return EstimateBranchRows(
		    merged,
		    [&](Branch &branch) {
			    optional<double> result;
			    auto stats = extractor.Extract(target(branch));
			    if (stats) {
				    result = stats->cardinality.GetDouble();
			    }
			    return result;
		    },
		    rows);
	}

	//! The rows of the varying table that the filters of the branches on the compared column select, for all
	//! branches together, which an index on the column fetches for the scan of a branch. The scan is estimated
	//! with the filters on the column alone, as its estimate with all of its filters is that of the most selective
	//! filter, which may be one that the branches share
	bool EstimateKeyRows(const vector<reference<Branch>> &merged, idx_t varying_scan, idx_t key_column, double &rows) {
		auto &context = optimizer.context;
		return EstimateBranchRows(
		    merged,
		    [&](Branch &branch) {
			    auto &get = branch.scans[varying_scan].get()->Cast<LogicalGet>();
			    auto key_filters = get.table_filters.Copy();
			    key_filters->RetainFilters([&](const ExpressionFilter &, array_ptr<const ProjectionIndex> columns) {
				    return columns.size() == 1 && columns[0].GetIndex() == key_column;
			    });
			    // the scan is estimated with the filters on the compared column in place of its own for the moment
			    const auto estimated_rows = get.estimated_rows_before_mapped_filters;
			    std::swap(get.table_filters, *key_filters);
			    const auto stats = RelationStatisticsHelper::ExtractGetStats(get, context);
			    std::swap(get.table_filters, *key_filters);
			    get.estimated_rows_before_mapped_filters = estimated_rows;
			    return optional<double>(stats.cardinality.GetDouble());
		    },
		    rows);
	}

	//! Whether only filters and projections, which return no more rows than they read, are between the aggregate
	//! and the varying scan
	static bool OnlyFiltersBetween(const LogicalAggregate &aggregate, const LogicalGet &get) {
		reference<const LogicalOperator> op = *aggregate.children[0];
		while (&op.get() != &get) {
			if (op.get().type != LogicalOperatorType::LOGICAL_FILTER &&
			    op.get().type != LogicalOperatorType::LOGICAL_PROJECTION) {
				return false;
			}
			op = *op.get().children[0];
		}
		return true;
	}

	//! The size of a value of a type that an aggregate collects, in bytes, which is unbounded for a type without a
	//! fixed size (strings, lists, arrays and structs containing them)
	static double ValueBytes(const LogicalType &type) {
		if (type.InternalType() == PhysicalType::STRUCT) {
			double result = 0;
			for (auto &child : StructType::GetChildTypes(type)) {
				result += ValueBytes(child.second);
			}
			return result;
		}
		if (!TypeIsConstantSize(type.InternalType())) {
			return NumericLimits<double>::Maximum();
		}
		return double(GetTypeIdSize(type.InternalType()));
	}

	//! Whether a field of the state of an aggregate grows with the rows of its input
	static bool FieldGrows(const AggregateStateField &field) {
		switch (field.kind) {
		case AggregateFieldKind::PRIMITIVE:
		case AggregateFieldKind::SORT_KEY:
			return false;
		case AggregateFieldKind::STRUCT:
		case AggregateFieldKind::OPTIONAL_VALUE:
			for (auto &child : field.children) {
				if (FieldGrows(child)) {
					return true;
				}
			}
			return false;
		default:
			return true;
		}
	}

	//! Whether an aggregate keeps the values of its input until it is finalized, assumed where its state is unknown
	static bool CollectsValues(const BoundAggregateExpression &bound) {
		if (bound.IsDistinct() || bound.GetOrderBys()) {
			return true;
		}
		auto &function = bound.Function();
		if (!function.HasGetStateTypeCallback()) {
			return true;
		}
		return FieldGrows(function.GetStateType(bound.BindInfo().get()).field);
	}

	//! The bytes that a row of the input costs the aggregates that collect its values, 0 where none does
	static double CollectedRowBytes(const LogicalAggregate &aggregate) {
		double result = 0;
		for (auto &expr : aggregate.expressions) {
			auto &bound = expr->Cast<BoundAggregateExpression>();
			if (!CollectsValues(bound)) {
				continue;
			}
			for (auto &child : bound.GetChildren()) {
				if (child->GetExpressionClass() != ExpressionClass::BOUND_CONSTANT) {
					result += ValueBytes(child->GetReturnType());
				}
			}
			if (bound.GetOrderBys()) {
				for (auto &order : bound.GetOrderBys()->orders) {
					result += ValueBytes(order.expression->GetReturnType());
				}
			}
		}
		return result;
	}

	//! Whether one aggregate over one pass is expected to be faster than the branches.
	//!
	//! What the merged plan saves are scans. Every branch reads the tables below it again, except for the row groups
	//! of the varying scan that its constants rule out, and those of a table joined to the varying scan whose keys
	//! the branch does not select (JoinedScanShares). The merged scan, on the other hand, compares every row that
	//! it reads with the constants of every branch (an IN list or an OR of their conjunctions), where a branch
	//! compares it with its own constants only, unless the constants of one column are consecutive integers, which
	//! the scan checks as a range. An IN list of a few constants costs more per constant than a long one, string
	//! constants cost more than numbers, the more the longer they are, and an OR costs about as much per conjunction
	//! as the scan of a branch costs per row, so branches that differ in several columns only pay where they save
	//! other scans. The rows that reach the aggregates are the same in both plans,
	//! but the merged aggregate has more groups and columns to group by, and where the branches have no groups it is
	//! a hash aggregate instead of a simple one, so a row is taken to cost it twice as much. Where the rows of the
	//! varying table are clustered by the compared column, and the branches read disjoint parts of it, or where a
	//! join below the aggregate returns many more rows than the scans read, there is nothing to gain. Where an index
	//! on the compared column lets a scan fetch the rows of its constant instead of reading its row groups
	//! (IndexScanRowLimit), the scan of a branch costs the rows that it fetches (INDEX_ROW_COST each), and so does
	//! the merged scan where the rows of all constants stay within the limit of an index scan, which they exceed
	//! sooner than those of one constant. Where only a scan of an index would tell whether it fetches the rows, the
	//! branches are kept.
	//!
	//! The branches also run next to each other, where the merged plan is one pipeline. That is the same as long as
	//! one scan has work for all threads, but the branches over a small table that few threads can share use more
	//! threads together than the merged plan can. The work of both plans is therefore compared per thread that they
	//! can use, with the scan of the most row groups handing out one row group of its table at a time.
	//!
	//! Without statistics of the row groups the branches are assumed to read disjoint parts of the varying table,
	//! and without an estimate of the rows that reach the aggregate of every branch the branches are kept. So are
	//! branches whose aggregates keep the values of their input until they are finalized (median, DISTINCT, an
	//! ORDER BY of their own) unless the values of all rows of the varying table, of which the merged aggregate
	//! holds those of all branches at once, fit within the memory limit of an operator with room to spare
	//! (COLLECTED_VALUES_HEADROOM). Values without a fixed size and rows that a join may multiply keep the branches.
	bool IsProfitable(const vector<reference<Branch>> &merged, idx_t varying_scan, const vector<idx_t> &key_columns) {
		auto &context = optimizer.context;
		auto &primary = merged[0].get();
		auto &aggregate = *primary.aggregate;
		auto &get = primary.scans[varying_scan].get()->Cast<LogicalGet>();
		const auto branch_count = double(merged.size());

		// the rows that the varying scan reads
		double branch_rows;
		double merged_rows;
		double merged_tasks;
		const bool row_groups_known = VaryingScanRows(get, merged, key_columns, branch_rows, merged_rows, merged_tasks);
		if (!row_groups_known) {
			branch_rows = merged_rows = double(get.EstimateCardinality(context));
			merged_tasks = ScanTasks(get, merged_rows);
		}
		// the rows that reach the aggregates are at most the rows of the row groups that any branch reads, as a row
		// holds the constants of one branch at most, where nothing but filters is between the scan and the
		// aggregates. The estimates of the branches do not know the row groups that the shared filters skip
		const bool rows_bounded = row_groups_known && OnlyFiltersBetween(aggregate, get);
		const double read_rows = merged_rows;
		double branch_tasks = branch_count * merged_tasks;
		// the rows of the varying table that the filters of the branches select, for all branches together, as every
		// branch estimates them for itself. A scan joined to the varying scan reads the part of its table whose keys
		// they hold
		RelationStatsExtractor extractor(context);
		unordered_map<TableIndex, ProjectionIndex> keys;
		JoinKeys(aggregate, get, keys);
		double selected_rows = 0;
		if (!keys.empty() && !EstimateBranchRows(
		                         extractor, merged,
		                         [&](Branch &branch) -> LogicalOperator & { return *branch.scans[varying_scan].get(); },
		                         selected_rows)) {
			return false;
		}
		// the scan of a branch fetches the rows of its constant through an index on the compared column where they
		// stay within the limit of an index scan, in tasks of a vector of row ids each, whatever the filters that
		// the branches share select. The merged scan fetches the rows of all constants where those stay within the
		// limit, and reads its row groups otherwise
		double index_limit = 0;
		double key_rows = 0;
		const auto index_plan = IndexScanRowLimit(get, key_columns, index_limit);
		if (index_plan == IndexScanPlan::UNKNOWN) {
			return false;
		}
		if (index_plan == IndexScanPlan::ACCEPTED && EstimateKeyRows(merged, varying_scan, key_columns[0], key_rows)) {
			if (key_rows / branch_count <= index_limit) {
				branch_rows = INDEX_ROW_COST * key_rows;
				branch_tasks = branch_count * IndexScanTasks(key_rows / branch_count);
			}
			if (key_rows <= index_limit) {
				merged_rows = INDEX_ROW_COST * key_rows;
				merged_tasks = IndexScanTasks(key_rows);
			}
		}
		// the rows of the other scans, of which a scan joined to the varying scan reads the part that the keys of a
		// branch select, which is the share of its table that the rows of the branch make up
		double varying_rows = 0;
		double branch_share = 1;
		if (!keys.empty()) {
			varying_rows = selected_rows / branch_count;
			const auto table_rows = double(get.EstimateCardinality(context));
			branch_share = table_rows > 0 ? MinValue<double>(1, varying_rows / table_rows) : 1;
		}
		OtherScans other;
		OtherScanRows(aggregate, get, keys, varying_rows, branch_share, branch_count, other);
		const auto threads = double(TaskScheduler::GetScheduler(context).NumberOfThreads());
		const auto branch_threads = MinValue(threads, MaxValue(other.branch_tasks, branch_tasks));
		const auto merged_threads = MinValue(threads, MaxValue(other.merged_tasks, merged_tasks));
		// what the merged scan compares a row with more than a branch, which is the IN list of the constants of one
		// column, unless they make a range (FilterCombiner::IsDenseRange), or the OR of the conjunctions of several
		// columns
		double merged_row_cost = 1;
		if (key_columns.size() > 1) {
			merged_row_cost += CONJUNCTION_COST * branch_count;
		} else {
			vector<Value> keys_of_branches;
			for (auto &branch : merged) {
				keys_of_branches.push_back(branch.get().keys[0]);
			}
			if (keys_of_branches[0].type().InternalType() == PhysicalType::VARCHAR) {
				merged_row_cost += StringComparisonCost(keys_of_branches);
			} else if (!FilterCombiner::IsDenseRange(keys_of_branches)) {
				merged_row_cost += merged.size() + 1 < IN_CLAUSE_REWRITE_THRESHOLD
				                       ? SMALL_IN_LIST_COST * branch_count
				                       : IN_LIST_BASE_COST + IN_LIST_COST * branch_count;
			}
		}
		//! Whether the merged plan is ahead if this many rows reach the aggregates of all branches together
		const auto is_ahead = [&](double input_rows) {
			const auto branch_work = other.branch_rows + branch_rows + input_rows;
			const auto merged_work =
			    other.merged_rows + merged_row_cost * merged_rows + MERGED_AGGREGATE_COST * input_rows;
			return branch_work / branch_threads >= MIN_GAIN * merged_work / merged_threads;
		};
		if (other.branch_rows + branch_rows <= other.merged_rows + merged_rows || !is_ahead(0)) {
			// the merged plan reads no less, or not enough less, and the rows that reach the aggregates only add to it
			return false;
		}
		// whether the constants of the select list are joined to the groups
		const bool constants_joined = !IsUngrouped(aggregate) && !DifferingConstants(merged).empty();
		const auto collected_bytes = CollectedRowBytes(aggregate);
		if (collected_bytes > 0) {
			// the merged aggregates hold the values of all branches at once, where every branch frees its own. The
			// rows that reach them are at most the rows of the table, unless a join multiplies them
			const auto memory_limit = double(BufferManager::GetBufferManager(context).GetOperatorMemoryLimit());
			const auto table_rows = double(get.EstimateSourceCardinality(context));
			if (!rows_bounded || COLLECTED_VALUES_HEADROOM * collected_bytes * table_rows > memory_limit) {
				return false;
			}
		} else if (rows_bounded && !constants_joined && is_ahead(read_rows)) {
			// ahead even if every row that the scan reads reaches the aggregates, so no estimate can change that
			return true;
		}

		// the rows that reach the aggregates of all branches together, as every branch estimates them for itself, since
		// an estimate of the first branch alone is zero where its constants are outside of the statistics of the table
		double input_rows;
		if (!EstimateBranchRows(
		        extractor, merged, [](Branch &branch) -> LogicalOperator & { return *branch.aggregate->children[0]; },
		        input_rows)) {
			return false;
		}
		if (rows_bounded) {
			input_rows = MinValue(input_rows, read_rows);
		}
		if (!is_ahead(input_rows)) {
			return false;
		}
		if (!constants_joined) {
			return true;
		}
		// the constants of the select list are joined to the groups, so every row of the result is probed where the
		// branches attach a constant. This is only little work if the aggregate reduces its input to few groups
		bool constant_groups = true;
		for (auto &group : aggregate.groups) {
			constant_groups = constant_groups && group->GetExpressionClass() == ExpressionClass::BOUND_CONSTANT;
		}
		if (constant_groups) {
			// one row per branch
			return true;
		}
		double group_rows;
		if (!EstimateBranchRows(
		        extractor, merged, [](Branch &branch) -> LogicalOperator & { return *branch.aggregate; }, group_rows)) {
			return false;
		}
		return group_rows * MIN_GROUP_REDUCTION <= input_rows;
	}

	//! Restricts the varying scan of the first branch to the constants of all branches
	void RestrictScan(unique_ptr<LogicalOperator> &scan, const vector<reference<Branch>> &merged,
	                  const vector<idx_t> &key_columns, ScanFilters &primary_filters) {
		auto &get = scan->Cast<LogicalGet>();
		auto key_column = [&](idx_t column) {
			return make_uniq<BoundColumnRefExpression>(get.GetColumnType(get.GetColumnIds()[column]),
			                                           ColumnBinding(get.table_index, ProjectionIndex(column)));
		};
		vector<unique_ptr<Expression>> expressions = std::move(primary_filters.others);
		for (auto &entry : primary_filters.equalities) {
			if (std::find(key_columns.begin(), key_columns.end(), entry.first) != key_columns.end()) {
				continue;
			}
			expressions.push_back(BoundComparisonExpression::Create(ExpressionType::COMPARE_EQUAL,
			                                                        key_column(entry.first),
			                                                        make_uniq<BoundConstantExpression>(entry.second)));
		}
		if (key_columns.size() == 1) {
			vector<Value> values;
			for (auto &branch : merged) {
				values.push_back(branch.get().keys[0]);
			}
			expressions.push_back(ExpressionFilter::CreateInExpression(key_column(key_columns[0]), std::move(values)));
		} else {
			// the values of every column by themselves, which a scan can check, and their combinations
			for (idx_t k = 0; k < key_columns.size(); k++) {
				unordered_set<string> seen;
				vector<Value> values;
				for (auto &branch : merged) {
					if (seen.insert(PlanSignature::SerializedValue(branch.get().keys[k])).second) {
						values.push_back(branch.get().keys[k]);
					}
				}
				if (values.size() == 1) {
					expressions.push_back(
					    BoundComparisonExpression::Create(ExpressionType::COMPARE_EQUAL, key_column(key_columns[k]),
					                                      make_uniq<BoundConstantExpression>(values[0])));
					continue;
				}
				expressions.push_back(
				    ExpressionFilter::CreateInExpression(key_column(key_columns[k]), std::move(values)));
			}
			vector<unique_ptr<Expression>> disjuncts;
			for (auto &branch : merged) {
				vector<unique_ptr<Expression>> conjuncts;
				for (idx_t k = 0; k < key_columns.size(); k++) {
					conjuncts.push_back(
					    BoundComparisonExpression::Create(ExpressionType::COMPARE_EQUAL, key_column(key_columns[k]),
					                                      make_uniq<BoundConstantExpression>(branch.get().keys[k])));
				}
				disjuncts.push_back(
				    BoundConjunctionExpression::Create(ExpressionType::CONJUNCTION_AND, std::move(conjuncts)));
			}
			expressions.push_back(
			    BoundConjunctionExpression::Create(ExpressionType::CONJUNCTION_OR, std::move(disjuncts)));
		}
		get.table_filters.ClearFilters();
		auto filter = make_uniq<LogicalFilter>();
		filter->expressions = std::move(expressions);
		filter->children.push_back(std::move(scan));
		FilterPushdown pushdown(optimizer);
		scan = pushdown.Rewrite(std::move(filter));
	}

	//! Replaces the references to the aggregates of a branch without groups. Where its group is missing, an
	//! aggregate has the value that it has over an empty input
	static void ReplaceMissingAggregates(unique_ptr<Expression> &expr, TableIndex aggregate_index,
	                                     TableIndex empty_index, const ColumnBinding &marker,
	                                     const LogicalType &marker_type) {
		if (expr->GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
			auto &column = expr->Cast<BoundColumnRefExpression>();
			if (column.Binding().table_index != aggregate_index) {
				return;
			}
			auto is_missing =
			    make_uniq<BoundOperatorExpression>(ExpressionType::OPERATOR_IS_NULL, LogicalType::BOOLEAN,
			                                       make_uniq<BoundColumnRefExpression>(marker_type, marker));
			auto empty = make_uniq<BoundColumnRefExpression>(column.GetReturnType(),
			                                                 ColumnBinding(empty_index, column.Binding().column_index));
			auto alias = expr->GetAlias();
			auto result = make_uniq<BoundCaseExpression>(std::move(is_missing), std::move(empty), std::move(expr));
			result->SetAlias(alias);
			expr = std::move(result);
			return;
		}
		ExpressionIterator::EnumerateChildren(*expr, [&](unique_ptr<Expression> &child) {
			ReplaceMissingAggregates(child, aggregate_index, empty_index, marker, marker_type);
		});
	}

	//! Makes the aggregate of the first branch compute all of the branches
	void Merge(const vector<reference<Branch>> &merged, idx_t varying_scan, const vector<idx_t> &key_columns,
	           bool order_discarded) {
		auto &binder = optimizer.binder;
		auto &primary = merged[0].get();
		auto &projection = *primary.projection;
		auto &aggregate = *primary.aggregate;
		auto &get = primary.scans[varying_scan].get()->Cast<LogicalGet>();
		const auto ungrouped = IsUngrouped(aggregate);

		// an aggregate over no rows, for the values of the aggregates of a missing group
		unique_ptr<LogicalOperator> empty_aggregate;
		TableIndex empty_index;
		if (ungrouped) {
			auto &input = *aggregate.children[0];
			input.ResolveOperatorTypes();
			auto input_bindings = input.GetColumnBindings();
			auto empty_bindings =
			    LogicalOperator::GenerateColumnBindings(binder.GenerateTableIndex(), input_bindings.size());
			vector<unique_ptr<Expression>> aggregates;
			for (auto &expr : aggregate.expressions) {
				aggregates.push_back(expr->Copy());
			}
			empty_index = binder.GenerateTableIndex();
			empty_aggregate =
			    make_uniq<LogicalAggregate>(binder.GenerateTableIndex(), empty_index, std::move(aggregates));
			ColumnBindingReplacer replacer;
			replacer.AddReplacements(input_bindings, empty_bindings);
			replacer.VisitOperatorBindings(*empty_aggregate);
			empty_aggregate->children.push_back(make_uniq<LogicalEmptyResult>(input.types, empty_bindings));
		}

		// group by the compared columns
		vector<LogicalType> key_types;
		vector<ColumnBinding> key_bindings;
		for (auto column : key_columns) {
			key_types.push_back(get.GetColumnType(get.GetColumnIds()[column]));
			auto group = make_uniq<BoundColumnRefExpression>(key_types.back(),
			                                                 ColumnBinding(get.table_index, ProjectionIndex(column)));
			auto group_index = ColumnBinding::PushExpression(aggregate.groups, std::move(group));
			for (auto &set : aggregate.grouping_sets) {
				set.insert(group_index);
			}
			if (!aggregate.group_stats.empty()) {
				aggregate.group_stats.push_back(nullptr);
			}
			key_bindings.emplace_back(aggregate.group_index, group_index);
		}
		RestrictScan(primary.scans[varying_scan].get(), merged, key_columns, primary.filters[varying_scan]);

		// the constants of the select list that differ
		auto constants = DifferingConstants(merged);
		const bool restore_order = ungrouped && !order_discarded;
		if (!ungrouped && constants.empty()) {
			return;
		}
		// the list of the branches with their keys, constants and position
		vector<LogicalType> list_types = key_types;
		for (auto c : constants) {
			list_types.push_back(primary.constants[c].constant.type());
		}
		if (restore_order) {
			list_types.push_back(LogicalType::BIGINT);
		}
		vector<vector<unique_ptr<Expression>>> rows;
		for (idx_t b = 0; b < merged.size(); b++) {
			auto &branch = merged[b].get();
			vector<unique_ptr<Expression>> row;
			for (auto &key : branch.keys) {
				row.push_back(make_uniq<BoundConstantExpression>(key));
			}
			for (auto c : constants) {
				row.push_back(make_uniq<BoundConstantExpression>(branch.constants[c].constant));
			}
			if (restore_order) {
				row.push_back(make_uniq<BoundConstantExpression>(Value::BIGINT(NumericCast<int64_t>(b))));
			}
			rows.push_back(std::move(row));
		}
		const auto list_index = binder.GenerateTableIndex();
		unique_ptr<LogicalOperator> list = make_uniq<LogicalExpressionGet>(list_index, list_types, std::move(rows));
		list->children.push_back(make_uniq<LogicalDummyScan>(binder.GenerateTableIndex()));

		auto join = make_uniq<LogicalComparisonJoin>(ungrouped ? JoinType::LEFT : JoinType::INNER);
		for (idx_t k = 0; k < key_columns.size(); k++) {
			auto list_key =
			    make_uniq<BoundColumnRefExpression>(key_types[k], ColumnBinding(list_index, ProjectionIndex(k)));
			auto group_key = make_uniq<BoundColumnRefExpression>(key_types[k], key_bindings[k]);
			join->conditions.emplace_back(std::move(list_key), std::move(group_key), ExpressionType::COMPARE_EQUAL);
		}
		if (ungrouped) {
			list = LogicalCrossProduct::Create(std::move(list), std::move(empty_aggregate));
		}
		// the list is joined to the groups below a HAVING, which can read a constant group
		reference<unique_ptr<LogicalOperator>> groups = projection.children[0];
		optional_ptr<LogicalOperator> having;
		if (groups.get()->type == LogicalOperatorType::LOGICAL_FILTER) {
			having = groups.get().get();
			groups = having->children[0];
		}
		join->children.push_back(std::move(list));
		join->children.push_back(std::move(groups.get()));
		groups.get() = std::move(join);

		ColumnBindingReplacer group_replacer;
		for (idx_t c = 0; c < constants.size(); c++) {
			const auto list_binding = ColumnBinding(list_index, ProjectionIndex(key_types.size() + c));
			auto &constant = primary.constants[constants[c]];
			if (constants[c] < primary.group_constant_count) {
				// what reads a constant group above the aggregate reads the list instead
				group_replacer.replacement_bindings.emplace_back(
				    ColumnBinding(aggregate.group_index, ProjectionIndex(constant.position)), list_binding);
				continue;
			}
			auto &expr = projection.expressions[constant.position];
			auto alias = expr->GetAlias();
			expr = make_uniq<BoundColumnRefExpression>(list_types[key_types.size() + c], list_binding);
			expr->SetAlias(alias);
		}
		if (!group_replacer.replacement_bindings.empty()) {
			if (having) {
				group_replacer.VisitOperatorBindings(*having);
			}
			group_replacer.VisitOperatorBindings(projection);
		}
		if (ungrouped) {
			for (auto &expr : projection.expressions) {
				ReplaceMissingAggregates(expr, aggregate.aggregate_index, empty_index, key_bindings[0], key_types[0]);
			}
		}
		if (restore_order) {
			// the one row of every branch, in the order of the branches
			auto position = ColumnBinding(list_index, ProjectionIndex(list_types.size() - 1));
			auto order_node = BoundOrderByNode(OrderType::ASCENDING, OrderByNullType::NULLS_LAST,
			                                   make_uniq<BoundColumnRefExpression>(LogicalType::BIGINT, position));
			vector<BoundOrderByNode> orders;
			orders.push_back(std::move(order_node));
			auto order = make_uniq<LogicalOrder>(std::move(orders));
			order->children.push_back(std::move(projection.children[0]));
			projection.children[0] = std::move(order);
		}
	}

	void MergeBranches(unique_ptr<LogicalOperator> &op, bool order_discarded) {
		auto &setop = op->Cast<LogicalSetOperation>();
		if (op->children.size() < 2) {
			return;
		}
		// the skeletons of the aggregate children, as only a child whose skeleton another child has can be merged
		vector<hash_t> skeletons(op->children.size());
		unordered_map<hash_t, idx_t> skeleton_counts;
		for (idx_t i = 0; i < op->children.size(); i++) {
			if (BranchAggregate(*op->children[i])) {
				InlineProjection(*op->children[i]);
				skeletons[i] = Skeleton(*op->children[i]);
				skeleton_counts[skeletons[i]]++;
			}
		}
		// the children by signature, in the order of the first child of each
		unordered_map<reference<const PlanSignature>, idx_t, PlanSignatureHash, PlanSignatureEquality> signature_groups;
		vector<vector<Branch>> groups;
		for (idx_t i = 0; i < op->children.size(); i++) {
			auto skeleton_count = skeleton_counts.find(skeletons[i]);
			if (skeleton_count == skeleton_counts.end() || skeleton_count->second < 2) {
				continue;
			}
			Branch branch(i);
			auto signature = BranchSignature(op->children[i], branch, order_discarded);
			if (!signature) {
				continue;
			}
			auto entry = signature_groups.emplace(*signature, groups.size());
			if (entry.second) {
				groups.emplace_back();
			}
			groups[entry.first->second].push_back(std::move(branch));
		}
		unordered_set<idx_t> removed;
		for (auto &branches : groups) {
			if (branches.size() < 2) {
				continue;
			}
			const auto ungrouped = IsUngrouped(*branches[0].aggregate);
			if (!ungrouped && !order_discarded) {
				continue;
			}
			if (ungrouped && !order_discarded && branches.size() != op->children.size()) {
				// the sort that restores the order of the branches cannot keep the place of other children
				continue;
			}
			// the branches by the shape of their filters, in the order of the first branch of each
			unordered_map<string, idx_t> shape_groups;
			vector<vector<reference<Branch>>> shapes;
			for (auto &branch : branches) {
				auto shape = FilterShape(branch);
				if (shape.empty()) {
					continue;
				}
				auto entry = shape_groups.emplace(std::move(shape), shapes.size());
				if (entry.second) {
					shapes.emplace_back();
				}
				shapes[entry.first->second].push_back(branch);
			}
			for (auto &shape : shapes) {
				if (shape.size() < 2) {
					continue;
				}
				vector<reference<Branch>> merged;
				idx_t varying_scan;
				vector<idx_t> key_columns;
				if (!FindMergeableBranches(shape, merged, varying_scan, key_columns)) {
					continue;
				}
				if (ungrouped && !order_discarded && merged.size() != op->children.size()) {
					continue;
				}
				if (!IsProfitable(merged, varying_scan, key_columns)) {
					continue;
				}
				Merge(merged, varying_scan, key_columns, order_discarded);
				for (idx_t b = 1; b < merged.size(); b++) {
					removed.insert(merged[b].get().child_index);
				}
			}
		}
		if (removed.empty()) {
			return;
		}
		vector<unique_ptr<LogicalOperator>> children;
		for (idx_t i = 0; i < op->children.size(); i++) {
			if (removed.find(i) == removed.end()) {
				children.push_back(std::move(op->children[i]));
			}
		}
		if (children.size() > 1) {
			op->children = std::move(children);
			return;
		}
		// one branch is left, which takes the place of the UNION ALL
		auto &child = children[0];
		child->ResolveOperatorTypes();
		auto bindings = child->GetColumnBindings();
		vector<unique_ptr<Expression>> expressions;
		for (idx_t i = 0; i < bindings.size(); i++) {
			expressions.push_back(make_uniq<BoundColumnRefExpression>(child->types[i], bindings[i]));
		}
		auto projection = make_uniq<LogicalProjection>(setop.table_index, std::move(expressions));
		projection->children.push_back(std::move(child));
		op = std::move(projection);
	}

private:
	Optimizer &optimizer;
	unique_ptr<PlanSignatureCreateState> state;
};

UnionAggregateMerger::UnionAggregateMerger(Optimizer &optimizer_p) : optimizer(optimizer_p) {
}

unique_ptr<LogicalOperator> UnionAggregateMerger::Optimize(unique_ptr<LogicalOperator> op) {
	UnionAggregateMerge merge(optimizer);
	// the order of the query result is observable
	merge.Optimize(op, false, false, false);
	return op;
}
} // namespace duckdb
