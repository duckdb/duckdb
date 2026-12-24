// An INNER join against a relation that is only read by predicates becomes a SEMI join on the one relation those
// predicates compare it with.
//
//     SELECT DISTINCT f.k FROM f, d, p WHERE f.dk = d.dk AND d.x > p.lo
//
// `p` contributes no column: it only says which rows of `d` qualify, and it repeats every qualifying row once per
// matching row of `p`. The join order keeps a relation without an equality predicate for last, so the predicate runs
// over (f JOIN d) x p. As `d SEMI JOIN p ON d.x > p.lo` it filters `d` before the join with `f` and
// repeats nothing.
//
// JoinSimplification calls this for every region it reaches in its first phase, with what it knows about the operators
// above: whether they ignore duplicates and which tables they read.
//
// What must hold, in the plan as bound (the rewrite runs before filter pushdown, which then pushes the remaining
// filters below the new join): a region of filters, cross products and INNER joins below a projection or an
// aggregate, and in it a relation R such that
// - no operator above the region reads a column of R: its columns occur in predicates of the region only;
// - every predicate that reads R reads, besides R, columns of one other relation L of the region, and at least one
//   does; none of them holds an equality (an equality join is a hash join the join order places well, and its build
//   side feeds runtime filters; an OR of equalities is the disjunctive join rewrite's);
// - no expression of the region is volatile or can throw, neither a predicate nor an expression inside one of its
//   relations (or the definition of a CTE read there): a volatile one would be evaluated on fewer rows, and one
//   that can throw (a cast that can fail, arithmetic that can overflow) on other rows than before, because the
//   SEMI join changes which joins of the region run first and which relations are read to the end. That is within
//   what the join order may do anyway, but a query that ran must not start to fail because of this rewrite, nor
//   the other way round. For the same reason no relation of the region does more than return rows: none modifies
//   data (an INSERT, UPDATE, DELETE or MERGE INTO read through a CTE) and none scans a table function that declares
//   itself VOLATILE (duckdb_memory(), glob()). The SEMI join reads such a relation once in full, as the INNER join
//   did, so the rewrite changes neither its effects nor its rows; it is left alone all the same, as join elimination
//   leaves it, so that what a query does besides returning rows never depends on this rewrite;
// - repeats of the region's rows do not matter: the parent chain ignores duplicates (a GROUP BY whose aggregates
//   ignore them, LogicalAggregate::IgnoresDuplicates: min, max, bool_and, bool_or and DISTINCT ones; a DISTINCT; the
//   right side of a SEMI / ANTI / MARK join, through projections, filters and joins without volatile expressions), or R
//   holds exactly one row (a projection over a dummy scan) and the region has a third relation (with L and R alone the
//   SEMI join would sit where the INNER join sits);
// - the SEMI join is not slower than the join it replaces. What the two are depends on the predicates between L and
//   R, split into their conjuncts (a BETWEEN is two range comparisons):
//   * none is a comparison of an expression over L with one over R: the INNER join is a cross product with a filter
//     or a blockwise nested-loop join, and so is the SEMI join, which emits less;
//   * one comparison and nothing else, against an R that may hold several rows: the same range or nested-loop
//     join either way; a single range comparison may also swap its sides to build the smaller relation and keep
//     the runtime filter on the scan of the larger one, as the INNER join does;
//   * anything else: no rewrite. Two or more comparisons, a comparison next to another predicate, or a comparison
//     against an R known to hold at most one row (an ungrouped aggregate, a LIMIT 1) make the INNER join a range or
//     nested-loop join whose build side feeds runtime filters into the scan of L. The SEMI join would be a blockwise
//     or nested-loop join that compares every row of L with every row of R without those filters (an IE join only
//     for two range comparisons in a plan without materialized or recursive CTEs, which later optimizers may still
//     add): orders of magnitude slower on a large L. Taking such a SEMI join where it pays off needs the join
//     algorithm and the lost runtime filters costed.
//
// Then L becomes `L SEMI JOIN R ON <the predicates that read R>` and R leaves the region. The rows of the region
// are, as a set, the rows of the region without R whose L row has a match in R, which is what the SEMI join keeps;
// with a one-row R every such row occurs exactly once in both.
#include "duckdb/optimizer/join_to_semi_join.hpp"

#include "duckdb/planner/expression/bound_between_expression.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_comparison_expression.hpp"
#include "duckdb/planner/expression/bound_conjunction_expression.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/planner/logical_operator_visitor.hpp"
#include "duckdb/planner/operator/logical_aggregate.hpp"
#include "duckdb/planner/operator/logical_any_join.hpp"
#include "duckdb/planner/operator/logical_comparison_join.hpp"
#include "duckdb/planner/operator/logical_cross_product.hpp"
#include "duckdb/planner/operator/logical_cte.hpp"
#include "duckdb/planner/operator/logical_cteref.hpp"
#include "duckdb/planner/operator/logical_filter.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/operator/logical_limit.hpp"
#include "duckdb/planner/operator/logical_materialized_cte.hpp"
#include "duckdb/planner/operator/logical_top_n.hpp"

namespace duckdb {

class JoinRegionRewriter {
public:
	using table_set_t = unordered_set<TableIndex>;

	explicit JoinRegionRewriter(ClientContext &context) : context(context) {
	}

	void Initialize(LogicalOperator &plan) {
		// the CTEs whose definition is unstable (IsUnstable), directly or through another CTE: a fixpoint, a
		// definition may read a CTE that is found later
		vector<reference<LogicalOperator>> ctes;
		CollectCTEs(plan, ctes);
		for (bool changed = true; changed;) {
			changed = false;
			for (auto &cte : ctes) {
				auto &op = cte.get();
				auto index = op.Cast<LogicalCTE>().table_index;
				if (unstable_ctes.count(index) > 0) {
					continue;
				}
				// a recursive CTE runs both of its children once per iteration
				const bool recursive = op.type == LogicalOperatorType::LOGICAL_RECURSIVE_CTE;
				if (IsUnstable(*op.children[0]) || (recursive && IsUnstable(*op.children[1]))) {
					unstable_ctes.insert(index);
					changed = true;
				}
			}
		}
	}

	//! Notes a materialized CTE whose definition holds at most one row; the traversal calls this before it visits
	//! the references
	void VisitMaterializedCTE(const LogicalOperator &op) {
		if (HoldsAtMostOneRow(*op.children[0])) {
			single_row_ctes.insert(op.Cast<LogicalMaterializedCTE>().table_index);
		}
	}

	//! A relation of the region
	struct Leaf {
		//! The child indexes that lead from the root of the region to the relation
		vector<idx_t> path;
		table_set_t tables;
		bool one_row;
		bool at_most_one_row;
		//! Whether the relation is unstable (IsUnstable)
		bool unstable;
	};

	//! Where a predicate of the region lives in its operator
	enum class PredicateSlot : uint8_t { FILTER_EXPRESSION, JOIN_CONDITION, ANY_JOIN_CONDITION };

	//! A predicate of the region
	struct Predicate {
		//! The child indexes that lead from the root of the region to the operator that holds the predicate
		vector<idx_t> path;
		PredicateSlot slot;
		//! The position among the expressions of the filter / the conditions of the join
		idx_t index;
		table_set_t tables;
		bool is_volatile;
		bool can_throw;
		bool equality;
		//! The predicate, or for a comparison condition of a join its two sides
		optional_ptr<const Expression> expression;
		optional_ptr<const Expression> lhs;
		optional_ptr<const Expression> rhs;
		ExpressionType comparison_type = ExpressionType::INVALID;
	};

	//! The conjuncts of the predicates between two relations, by what a join can do with them
	struct PredicateShape {
		//! <, <=, >, >= between an expression over one relation and an expression over the other
		idx_t range_comparisons = 0;
		//! <>, IS [NOT] DISTINCT FROM between an expression over one relation and an expression over the other
		idx_t other_comparisons = 0;
		//! Anything else
		idx_t other_predicates = 0;
	};

	//! `semi_leaf` gets a SEMI join against `removed_leaf` on `predicates`
	struct Rewrite {
		idx_t removed_leaf;
		idx_t semi_leaf;
		vector<idx_t> predicates;
	};

public:
	static void ExpressionTables(const Expression &expr, table_set_t &tables) {
		ExpressionIterator::VisitExpression<BoundColumnRefExpression>(
		    expr, [&](const BoundColumnRefExpression &colref) { tables.insert(colref.Binding().table_index); });
	}

	//! The tables the expressions of `op` read
	static void OperatorTables(const LogicalOperator &op, table_set_t &tables) {
		LogicalOperatorVisitor::EnumerateExpressions(
		    op, [&](const unique_ptr<Expression> *expr) { ExpressionTables(**expr, tables); });
	}

	static bool HasVolatileExpression(const LogicalOperator &op) {
		bool result = false;
		LogicalOperatorVisitor::EnumerateExpressions(
		    op, [&](const unique_ptr<Expression> *expr) { result = result || (*expr)->IsVolatile(); });
		return result;
	}

	static bool IsEquality(ExpressionType type) {
		return type == ExpressionType::COMPARE_EQUAL || type == ExpressionType::COMPARE_NOT_DISTINCT_FROM;
	}

	static bool Intersects(const table_set_t &a, const table_set_t &b) {
		for (auto &table : a) {
			if (b.count(table) > 0) {
				return true;
			}
		}
		return false;
	}

	static bool Subset(const table_set_t &a, const table_set_t &b) {
		for (auto &table : a) {
			if (b.count(table) == 0) {
				return false;
			}
		}
		return true;
	}

	static bool IsRangeComparison(ExpressionType type) {
		switch (type) {
		case ExpressionType::COMPARE_LESSTHAN:
		case ExpressionType::COMPARE_GREATERTHAN:
		case ExpressionType::COMPARE_LESSTHANOREQUALTO:
		case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
			return true;
		default:
			return false;
		}
	}

	//! Whether one of the two expressions reads `tables` only and the other does not read them: the two sides of a
	//! join condition
	static bool OnOppositeSides(const Expression &a, const Expression &b, const table_set_t &tables) {
		table_set_t a_tables;
		table_set_t b_tables;
		ExpressionTables(a, a_tables);
		ExpressionTables(b, b_tables);
		if (a_tables.empty() || b_tables.empty()) {
			return false;
		}
		const bool a_inside = Subset(a_tables, tables);
		const bool b_inside = Subset(b_tables, tables);
		return (a_inside && !Intersects(b_tables, tables)) || (b_inside && !Intersects(a_tables, tables));
	}

	static void AddComparison(ExpressionType type, const Expression &lhs, const Expression &rhs,
	                          const table_set_t &tables, PredicateShape &shape) {
		if (!OnOppositeSides(lhs, rhs, tables)) {
			shape.other_predicates++;
		} else if (IsRangeComparison(type)) {
			shape.range_comparisons++;
		} else {
			shape.other_comparisons++;
		}
	}

	//! Adds the conjuncts of `expr`, a predicate between the relation of `tables` and another one, to `shape`
	static void AddPredicate(const Expression &expr, const table_set_t &tables, PredicateShape &shape) {
		switch (expr.GetExpressionType()) {
		case ExpressionType::CONJUNCTION_AND:
			for (auto &child : expr.Cast<BoundConjunctionExpression>().GetChildren()) {
				AddPredicate(*child, tables, shape);
			}
			return;
		case ExpressionType::COMPARE_BETWEEN: {
			auto &between = expr.Cast<BoundFunctionExpression>();
			auto &input = BoundBetweenExpression::Input(between);
			AddComparison(ExpressionType::COMPARE_GREATERTHANOREQUALTO, input,
			              BoundBetweenExpression::LowerBound(between), tables, shape);
			AddComparison(ExpressionType::COMPARE_LESSTHANOREQUALTO, input, BoundBetweenExpression::UpperBound(between),
			              tables, shape);
			return;
		}
		default:
			break;
		}
		if (BoundComparisonExpression::IsComparison(expr)) {
			auto &comparison = expr.Cast<BoundFunctionExpression>();
			AddComparison(expr.GetExpressionType(), BoundComparisonExpression::Left(comparison),
			              BoundComparisonExpression::Right(comparison), tables, shape);
			return;
		}
		shape.other_predicates++;
	}

	//! Whether `expr` holds an equality anywhere
	static bool HasEquality(const Expression &expr) {
		if (IsEquality(expr.GetExpressionType())) {
			return true;
		}
		bool result = false;
		ExpressionIterator::EnumerateChildren(expr,
		                                      [&](const Expression &child) { result = result || HasEquality(child); });
		return result;
	}

	//! A node of a join region: a filter, a cross product or a plain INNER join
	static bool IsRegionNode(const LogicalOperator &op) {
		switch (op.type) {
		case LogicalOperatorType::LOGICAL_FILTER:
			return !op.HasProjectionMap();
		case LogicalOperatorType::LOGICAL_CROSS_PRODUCT:
			return true;
		case LogicalOperatorType::LOGICAL_COMPARISON_JOIN: {
			auto &join = op.Cast<LogicalComparisonJoin>();
			return join.join_type == JoinType::INNER && !join.HasProjectionMap() && !join.filter_pushdown &&
			       join.duplicate_eliminated_columns.empty();
		}
		case LogicalOperatorType::LOGICAL_ANY_JOIN: {
			auto &join = op.Cast<LogicalAnyJoin>();
			return join.join_type == JoinType::INNER && !join.HasProjectionMap();
		}
		default:
			return false;
		}
	}

	//! Exactly one row: projections over a dummy scan
	static bool HoldsOneRow(const LogicalOperator &op) {
		switch (op.type) {
		case LogicalOperatorType::LOGICAL_DUMMY_SCAN:
			return true;
		case LogicalOperatorType::LOGICAL_PROJECTION:
			return op.children.size() == 1 && HoldsOneRow(*op.children[0]);
		default:
			return false;
		}
	}

	//! At most one row: exactly one, an ungrouped aggregate, a LIMIT 1, a reference to such a CTE; through
	//! projections and filters
	bool HoldsAtMostOneRow(const LogicalOperator &op) const {
		switch (op.type) {
		case LogicalOperatorType::LOGICAL_DUMMY_SCAN:
		case LogicalOperatorType::LOGICAL_EMPTY_RESULT:
			return true;
		case LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY: {
			auto &aggregate = op.Cast<LogicalAggregate>();
			return aggregate.groups.empty() && aggregate.grouping_sets.size() <= 1;
		}
		case LogicalOperatorType::LOGICAL_LIMIT: {
			auto &limit = op.Cast<LogicalLimit>().limit_val;
			return limit.Type() == LimitNodeType::CONSTANT_VALUE && limit.GetConstantValue() <= 1;
		}
		case LogicalOperatorType::LOGICAL_TOP_N:
			return op.Cast<LogicalTopN>().limit <= 1;
		case LogicalOperatorType::LOGICAL_CTE_REF:
			return single_row_ctes.count(op.Cast<LogicalCTERef>().cte_index) > 0;
		case LogicalOperatorType::LOGICAL_PROJECTION:
		case LogicalOperatorType::LOGICAL_FILTER:
			return op.children.size() == 1 && HoldsAtMostOneRow(*op.children[0]);
		default:
			return false;
		}
	}

	static void CollectCTEs(LogicalOperator &op, vector<reference<LogicalOperator>> &ctes) {
		if (op.type == LogicalOperatorType::LOGICAL_MATERIALIZED_CTE ||
		    op.type == LogicalOperatorType::LOGICAL_RECURSIVE_CTE) {
			ctes.push_back(op);
		}
		for (auto &child : op.children) {
			CollectCTEs(*child, ctes);
		}
	}

	//! Whether evaluating `op` does more than return rows, or may fail: an expression of it or below it, or of the
	//! definition of a CTE read there, is volatile or can throw; an operator modifies data; a scan runs a table
	//! function that declares itself VOLATILE
	bool IsUnstable(const LogicalOperator &op) const {
		switch (op.type) {
		case LogicalOperatorType::LOGICAL_CTE_REF:
			if (unstable_ctes.count(op.Cast<LogicalCTERef>().cte_index) > 0) {
				return true;
			}
			break;
		case LogicalOperatorType::LOGICAL_GET:
			if (op.Cast<LogicalGet>().function.stability == FunctionStability::VOLATILE) {
				return true;
			}
			break;
		case LogicalOperatorType::LOGICAL_INSERT:
		case LogicalOperatorType::LOGICAL_DELETE:
		case LogicalOperatorType::LOGICAL_UPDATE:
		case LogicalOperatorType::LOGICAL_MERGE_INTO:
		case LogicalOperatorType::LOGICAL_SAMPLE:
			return true;
		default:
			break;
		}
		bool result = false;
		LogicalOperatorVisitor::EnumerateExpressions(op, [&](const unique_ptr<Expression> *expr) {
			result = result || (*expr)->IsVolatile() || (*expr)->CanThrow();
		});
		for (idx_t i = 0; i < op.children.size() && !result; i++) {
			result = IsUnstable(*op.children[i]);
		}
		return result;
	}

	static unique_ptr<LogicalOperator> &SlotAt(unique_ptr<LogicalOperator> &op, const vector<idx_t> &path) {
		reference<unique_ptr<LogicalOperator>> slot = op;
		for (auto child : path) {
			slot = slot.get()->children[child];
		}
		return slot.get();
	}

	//! The relations and the predicates of the region rooted at `op`
	void CollectRegion(LogicalOperator &op, vector<idx_t> &path, vector<Leaf> &leaves, vector<Predicate> &predicates) {
		if (!IsRegionNode(op)) {
			Leaf leaf;
			leaf.path = path;
			for (auto &binding : op.GetColumnBindings()) {
				leaf.tables.insert(binding.table_index);
			}
			leaf.one_row = HoldsOneRow(op);
			leaf.at_most_one_row = HoldsAtMostOneRow(op);
			leaf.unstable = IsUnstable(op);
			leaves.push_back(std::move(leaf));
			return;
		}
		auto add = [&](PredicateSlot slot, idx_t index, const Expression &expr) {
			Predicate predicate;
			predicate.path = path;
			predicate.slot = slot;
			predicate.index = index;
			ExpressionTables(expr, predicate.tables);
			predicate.is_volatile = expr.IsVolatile();
			predicate.can_throw = expr.CanThrow();
			predicate.equality = HasEquality(expr);
			predicate.expression = expr;
			predicates.push_back(std::move(predicate));
		};
		switch (op.type) {
		case LogicalOperatorType::LOGICAL_FILTER:
			for (idx_t i = 0; i < op.expressions.size(); i++) {
				add(PredicateSlot::FILTER_EXPRESSION, i, *op.expressions[i]);
			}
			break;
		case LogicalOperatorType::LOGICAL_COMPARISON_JOIN: {
			auto &conditions = op.Cast<LogicalComparisonJoin>().conditions;
			for (idx_t i = 0; i < conditions.size(); i++) {
				auto &condition = conditions[i];
				if (!condition.IsComparison()) {
					add(PredicateSlot::JOIN_CONDITION, i, condition.GetJoinExpression());
					continue;
				}
				Predicate predicate;
				predicate.path = path;
				predicate.slot = PredicateSlot::JOIN_CONDITION;
				predicate.index = i;
				ExpressionTables(condition.GetLHS(), predicate.tables);
				ExpressionTables(condition.GetRHS(), predicate.tables);
				predicate.is_volatile = condition.GetLHS().IsVolatile() || condition.GetRHS().IsVolatile();
				predicate.can_throw = condition.GetLHS().CanThrow() || condition.GetRHS().CanThrow();
				predicate.equality = IsEquality(condition.GetComparisonType()) || HasEquality(condition.GetLHS()) ||
				                     HasEquality(condition.GetRHS());
				predicate.lhs = condition.GetLHS();
				predicate.rhs = condition.GetRHS();
				predicate.comparison_type = condition.GetComparisonType();
				predicates.push_back(std::move(predicate));
			}
			break;
		}
		case LogicalOperatorType::LOGICAL_ANY_JOIN: {
			add(PredicateSlot::ANY_JOIN_CONDITION, 0, *op.Cast<LogicalAnyJoin>().condition);
			break;
		}
		default:
			break;
		}
		for (idx_t i = 0; i < op.children.size(); i++) {
			path.push_back(i);
			CollectRegion(*op.children[i], path, leaves, predicates);
			path.pop_back();
		}
	}

	//! A relation of the region that only filters one other relation of it
	bool FindRewrite(unique_ptr<LogicalOperator> &op, bool ignores, const table_set_t &used, const vector<Leaf> &leaves,
	                 const vector<Predicate> &predicates, Rewrite &rewrite) const {
		if (leaves.size() < 2) {
			return false;
		}
		for (auto &predicate : predicates) {
			// a volatile predicate anywhere in the region is evaluated once per row of the region: fewer rows, fewer
			// evaluations. One that can throw is evaluated on the rows the join order leaves it, and the SEMI join
			// changes that order: for the predicates it takes with it and for the ones that stay
			if (predicate.is_volatile || predicate.can_throw) {
				return false;
			}
		}
		for (auto &leaf : leaves) {
			// the same for the expressions inside the relations: which of them run to the end, and which stop
			// early because another one turned out empty, depends on how the region is joined; and a relation that
			// modifies data or scans a VOLATILE table function stays where it is
			if (leaf.unstable) {
				return false;
			}
		}
		for (idx_t r = 0; r < leaves.size(); r++) {
			auto &removed = leaves[r];
			if (!(ignores || (removed.one_row && leaves.size() >= 3)) || Intersects(removed.tables, used)) {
				continue;
			}
			// its parent goes with it: a cross product, or a join all of whose conditions read it
			if (removed.path.empty()) {
				continue;
			}
			vector<idx_t> parent_path(removed.path.begin(), removed.path.end() - 1);
			if (SlotAt(op, parent_path)->type == LogicalOperatorType::LOGICAL_FILTER) {
				continue;
			}
			vector<idx_t> reading;
			vector<idx_t> cross;
			optional_idx semi;
			bool valid = true;
			for (idx_t p = 0; p < predicates.size() && valid; p++) {
				auto &predicate = predicates[p];
				if (!Intersects(predicate.tables, removed.tables)) {
					// a condition of the parent that does not read the relation would lose its join
					valid = predicate.path != parent_path;
					continue;
				}
				reading.push_back(p);
				bool reads_other = false;
				for (auto &table : predicate.tables) {
					if (removed.tables.count(table) > 0) {
						continue;
					}
					optional_idx other;
					for (idx_t l = 0; l < leaves.size(); l++) {
						if (leaves[l].tables.count(table) > 0) {
							other = l;
							break;
						}
					}
					if (!other.IsValid()) {
						// a column of no relation of the region
						return false;
					}
					if (semi.IsValid() && semi.GetIndex() != other.GetIndex()) {
						valid = false;
						break;
					}
					semi = other;
					reads_other = true;
				}
				if (!valid) {
					break;
				}
				if (reads_other) {
					if (predicate.equality) {
						valid = false;
						break;
					}
					cross.push_back(p);
				}
			}
			if (!valid || !semi.IsValid() || semi.GetIndex() == r) {
				continue;
			}
			PredicateShape shape;
			for (auto p : cross) {
				auto &predicate = predicates[p];
				if (predicate.expression) {
					AddPredicate(*predicate.expression, removed.tables, shape);
				} else {
					AddComparison(predicate.comparison_type, *predicate.lhs, *predicate.rhs, removed.tables, shape);
				}
			}
			if (!SemiJoinIsNoSlower(shape, leaves[r])) {
				continue;
			}
			rewrite.removed_leaf = r;
			rewrite.semi_leaf = semi.GetIndex();
			rewrite.predicates = std::move(reading);
			return true;
		}
		return false;
	}

	//! Whether a SEMI join against `removed` on predicates of `shape` is planned as a join that is no slower than the
	//! INNER join it replaces (see the top of this file)
	static bool SemiJoinIsNoSlower(const PredicateShape &shape, const Leaf &removed) {
		const auto comparisons = shape.range_comparisons + shape.other_comparisons;
		if (comparisons == 0) {
			// a cross product with a filter or a blockwise nested-loop join either way
			return true;
		}
		if (comparisons == 1 && shape.other_predicates == 0 && !removed.at_most_one_row) {
			// the same range or nested-loop join either way
			return true;
		}
		// the INNER join is a range or nested-loop join with runtime filters into the scan of L, the SEMI join would
		// be a blockwise one that compares every row of L with every row of R
		return false;
	}

	//! A filter of the region that lost every predicate goes
	static void RemoveEmptyFilters(unique_ptr<LogicalOperator> &op) {
		while (op->type == LogicalOperatorType::LOGICAL_FILTER && IsRegionNode(*op) && op->expressions.empty()) {
			auto child = std::move(op->children[0]);
			op = std::move(child);
		}
		if (IsRegionNode(*op)) {
			for (auto &child : op->children) {
				RemoveEmptyFilters(child);
			}
		}
	}

	static bool ContainsDelimGet(const LogicalOperator &op) {
		if (op.type == LogicalOperatorType::LOGICAL_DELIM_GET) {
			return true;
		}
		for (auto &child : op.children) {
			if (ContainsDelimGet(*child)) {
				return true;
			}
		}
		return false;
	}

	static unique_ptr<LogicalOperator> WrapWithLimitOne(unique_ptr<LogicalOperator> child) {
		auto limit = make_uniq<LogicalLimit>(BoundLimitNode::ConstantValue(1), BoundLimitNode());
		limit->AddChild(std::move(child));
		return std::move(limit);
	}

	static bool IsPathPrefix(const vector<idx_t> &prefix, const vector<idx_t> &path) {
		if (prefix.size() > path.size()) {
			return false;
		}
		for (idx_t i = 0; i < prefix.size(); i++) {
			if (prefix[i] != path[i]) {
				return false;
			}
		}
		return true;
	}

	static vector<unique_ptr<Expression>> ExtractPredicates(unique_ptr<LogicalOperator> &op,
	                                                        const vector<Predicate> &predicates,
	                                                        const vector<idx_t> &indices) {
		// the predicates leave their operators, last position first so that earlier positions stay valid
		vector<reference<const Predicate>> moved;
		moved.reserve(indices.size());
		for (auto p : indices) {
			moved.push_back(predicates[p]);
		}
		std::sort(moved.begin(), moved.end(), [](const Predicate &a, const Predicate &b) { return a.index > b.index; });
		vector<unique_ptr<Expression>> expressions;
		expressions.reserve(moved.size());
		for (auto &entry : moved) {
			auto &predicate = entry.get();
			auto &node = SlotAt(op, predicate.path);
			switch (predicate.slot) {
			case PredicateSlot::FILTER_EXPRESSION:
				expressions.push_back(std::move(node->expressions[predicate.index]));
				node->expressions.erase_at(predicate.index);
				break;
			case PredicateSlot::JOIN_CONDITION: {
				auto &conditions = node->Cast<LogicalComparisonJoin>().conditions;
				expressions.push_back(JoinCondition::CreateExpression(std::move(conditions[predicate.index])));
				conditions.erase_at(predicate.index);
				if (conditions.empty()) {
					node = make_uniq<LogicalCrossProduct>(std::move(node->children[0]), std::move(node->children[1]));
				}
				break;
			}
			case PredicateSlot::ANY_JOIN_CONDITION:
				expressions.push_back(std::move(node->Cast<LogicalAnyJoin>().condition));
				node = make_uniq<LogicalCrossProduct>(std::move(node->children[0]), std::move(node->children[1]));
				break;
			}
		}
		return expressions;
	}

	static void DetachComponent(unique_ptr<LogicalOperator> &node,
	                            const unordered_set<const LogicalOperator *> &targets,
	                            vector<unique_ptr<LogicalOperator>> &detached,
	                            vector<unique_ptr<Expression>> &const_expressions) {
		if (targets.count(node.get()) > 0) {
			detached.push_back(std::move(node));
			return;
		}
		if (!IsRegionNode(*node)) {
			return;
		}
		if (node->type == LogicalOperatorType::LOGICAL_FILTER) {
			DetachComponent(node->children[0], targets, detached, const_expressions);
			if (!node->children[0]) {
				for (auto &expr : node->expressions) {
					const_expressions.push_back(std::move(expr));
				}
				node.reset();
			}
			return;
		}
		DetachComponent(node->children[0], targets, detached, const_expressions);
		DetachComponent(node->children[1], targets, detached, const_expressions);
		if (!node->children[0] && !node->children[1]) {
			node.reset();
		} else if (!node->children[0] || !node->children[1]) {
			auto surviving = std::move(node->children[node->children[0] ? 0 : 1]);
			vector<unique_ptr<Expression>> remaining;
			if (node->type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
				for (auto &cond : node->Cast<LogicalComparisonJoin>().conditions) {
					remaining.push_back(JoinCondition::CreateExpression(std::move(cond)));
				}
			} else if (node->type == LogicalOperatorType::LOGICAL_ANY_JOIN) {
				remaining.push_back(std::move(node->Cast<LogicalAnyJoin>().condition));
			}
			if (!remaining.empty()) {
				auto filter = make_uniq<LogicalFilter>();
				filter->expressions = std::move(remaining);
				filter->children.push_back(std::move(surviving));
				node = std::move(filter);
			} else {
				node = std::move(surviving);
			}
		}
	}

	//! Caps a disconnected component of the region at LIMIT 1 when none of its columns are read above, no predicate
	//! connects it to the rest of the region, and repeated rows do not matter.
	bool TryLimitUnreferencedComponent(unique_ptr<LogicalOperator> &op, const table_set_t &used,
	                                   const vector<Leaf> &leaves, const vector<Predicate> &predicates) const {
		if (leaves.empty()) {
			return false;
		}
		for (auto &predicate : predicates) {
			if (predicate.is_volatile || predicate.can_throw) {
				return false;
			}
		}
		for (auto &leaf : leaves) {
			if (leaf.unstable) {
				return false;
			}
		}
		// Build connected components of leaves under region predicates.
		vector<vector<idx_t>> adj(leaves.size());
		for (auto &predicate : predicates) {
			vector<idx_t> touched;
			for (auto &table : predicate.tables) {
				optional_idx owner;
				for (idx_t l = 0; l < leaves.size(); l++) {
					if (leaves[l].tables.count(table) > 0) {
						owner = l;
						break;
					}
				}
				if (!owner.IsValid()) {
					return false;
				}
				auto idx = owner.GetIndex();
				if (std::find(touched.begin(), touched.end(), idx) == touched.end()) {
					touched.push_back(idx);
				}
			}
			for (idx_t i = 1; i < touched.size(); i++) {
				adj[touched[0]].push_back(touched[i]);
				adj[touched[i]].push_back(touched[0]);
			}
		}
		vector<bool> visited(leaves.size(), false);
		for (idx_t start = 0; start < leaves.size(); start++) {
			if (visited[start]) {
				continue;
			}
			vector<idx_t> comp;
			vector<idx_t> stack {start};
			visited[start] = true;
			while (!stack.empty()) {
				auto cur = stack.back();
				stack.pop_back();
				comp.push_back(cur);
				for (auto next : adj[cur]) {
					if (!visited[next]) {
						visited[next] = true;
						stack.push_back(next);
					}
				}
			}
			bool referenced = false;
			bool all_at_most_one = true;
			table_set_t comp_tables;
			for (auto idx : comp) {
				if (Intersects(leaves[idx].tables, used) || ContainsDelimGet(*SlotAt(op, leaves[idx].path))) {
					referenced = true;
					break;
				}
				all_at_most_one = all_at_most_one && leaves[idx].at_most_one_row;
				comp_tables.insert(leaves[idx].tables.begin(), leaves[idx].tables.end());
			}
			if (referenced || all_at_most_one) {
				continue;
			}
			vector<bool> in_comp(leaves.size(), false);
			for (auto idx : comp) {
				in_comp[idx] = true;
			}
			vector<idx_t> comp_predicates;
			for (idx_t p = 0; p < predicates.size(); p++) {
				if (!predicates[p].tables.empty() && Intersects(predicates[p].tables, comp_tables)) {
					comp_predicates.push_back(p);
				}
			}
			// Compute longest common path prefix of the component leaves.
			vector<idx_t> lca_path = leaves[comp[0]].path;
			for (idx_t i = 1; i < comp.size(); i++) {
				auto &p = leaves[comp[i]].path;
				idx_t common = 0;
				while (common < lca_path.size() && common < p.size() && lca_path[common] == p[common]) {
					common++;
				}
				lca_path.resize(common);
			}
			bool contiguous = true;
			for (idx_t l = 0; l < leaves.size(); l++) {
				if (!in_comp[l] && IsPathPrefix(lca_path, leaves[l].path)) {
					contiguous = false;
					break;
				}
			}
			if (contiguous) {
				vector<idx_t> above_predicates;
				for (auto p : comp_predicates) {
					if (!IsPathPrefix(lca_path, predicates[p].path)) {
						above_predicates.push_back(p);
					}
				}
				auto exprs = ExtractPredicates(op, predicates, above_predicates);
				auto &slot = SlotAt(op, lca_path);
				if (!exprs.empty()) {
					auto filter = make_uniq<LogicalFilter>();
					filter->expressions = std::move(exprs);
					filter->children.push_back(std::move(slot));
					slot = std::move(filter);
				}
				slot = WrapWithLimitOne(std::move(slot));
				RemoveEmptyFilters(op);
				return true;
			}
			// Non-contiguous multi-leaf component: extract its predicates and leaves into one LIMIT 1 subtree.
			unordered_set<const LogicalOperator *> target_ptrs;
			for (auto idx : comp) {
				target_ptrs.insert(SlotAt(op, leaves[idx].path).get());
			}
			auto exprs = ExtractPredicates(op, predicates, comp_predicates);
			vector<unique_ptr<LogicalOperator>> detached;
			DetachComponent(op, target_ptrs, detached, exprs);
			D_ASSERT(!detached.empty());
			auto combined = std::move(detached[0]);
			for (idx_t i = 1; i < detached.size(); i++) {
				combined = LogicalCrossProduct::Create(std::move(combined), std::move(detached[i]));
			}
			if (!exprs.empty()) {
				auto filter = make_uniq<LogicalFilter>();
				filter->expressions = std::move(exprs);
				filter->children.push_back(std::move(combined));
				combined = std::move(filter);
			}
			auto limited = WrapWithLimitOne(std::move(combined));
			if (!op) {
				op = std::move(limited);
			} else {
				op = LogicalCrossProduct::Create(std::move(op), std::move(limited));
			}
			RemoveEmptyFilters(op);
			return true;
		}
		return false;
	}

	bool TryLimitUnreferenced(unique_ptr<LogicalOperator> &op, const table_set_t &used) const {
		if (op->type == LogicalOperatorType::LOGICAL_MATERIALIZED_CTE ||
		    op->type == LogicalOperatorType::LOGICAL_RECURSIVE_CTE) {
			return false;
		}
		if (HoldsAtMostOneRow(*op) || IsUnstable(*op) || ContainsDelimGet(*op)) {
			return false;
		}
		table_set_t tables;
		for (auto &binding : op->GetColumnBindings()) {
			tables.insert(binding.table_index);
		}
		if (tables.empty() || Intersects(tables, used)) {
			return false;
		}
		op = WrapWithLimitOne(std::move(op));
		return true;
	}

	//! Applies one rewrite to the region rooted at `op`; returns whether it did
	bool RewriteRegion(unique_ptr<LogicalOperator> &op, bool ignores, const table_set_t &used) {
		vector<Leaf> leaves;
		vector<Predicate> predicates;
		vector<idx_t> path;
		CollectRegion(*op, path, leaves, predicates);
		Rewrite rewrite;
		if (!FindRewrite(op, ignores, used, leaves, predicates, rewrite)) {
			return ignores && TryLimitUnreferencedComponent(op, used, leaves, predicates);
		}
		auto expressions = ExtractPredicates(op, predicates, rewrite.predicates);
		// L SEMI JOIN R takes the place of L
		auto &removed = leaves[rewrite.removed_leaf];
		auto &semi = leaves[rewrite.semi_leaf];
		auto &semi_slot = SlotAt(op, semi.path);
		auto left = std::move(semi_slot);
		auto right = std::move(SlotAt(op, removed.path));
		vector<JoinCondition> conditions;
		LogicalComparisonJoin::ExtractJoinConditions(context, JoinType::SEMI, JoinRefType::REGULAR, left, right,
		                                             semi.tables, removed.tables, expressions, conditions);
		semi_slot = LogicalComparisonJoin::CreateJoin(JoinType::SEMI, JoinRefType::REGULAR, std::move(left),
		                                              std::move(right), std::move(conditions));
		// the cross product that held R is its other child now
		vector<idx_t> parent_path(removed.path.begin(), removed.path.end() - 1);
		auto &parent = SlotAt(op, parent_path);
		auto other = std::move(parent->children[1 - removed.path.back()]);
		parent = std::move(other);
		RemoveEmptyFilters(op);
		return true;
	}

public:
	ClientContext &context;
	//! The materialized CTEs seen so far whose definition holds at most one row
	table_set_t single_row_ctes;
	//! The CTEs whose definition is unstable (IsUnstable)
	table_set_t unstable_ctes;
};

JoinToSemiJoin::JoinToSemiJoin(ClientContext &context) : rewriter(make_uniq<JoinRegionRewriter>(context)) {
}

JoinToSemiJoin::~JoinToSemiJoin() {
}

void JoinToSemiJoin::Initialize(LogicalOperator &plan) {
	rewriter->Initialize(plan);
}

bool JoinToSemiJoin::IsRegionNode(const LogicalOperator &op) {
	return JoinRegionRewriter::IsRegionNode(op);
}

bool JoinToSemiJoin::RewriteRegion(unique_ptr<LogicalOperator> &op, bool ignores_duplicates,
                                   const unordered_set<TableIndex> &read_tables) {
	return rewriter->RewriteRegion(op, ignores_duplicates, read_tables);
}

bool JoinToSemiJoin::TryLimitUnreferenced(unique_ptr<LogicalOperator> &op,
                                          const unordered_set<TableIndex> &read_tables) {
	return rewriter->TryLimitUnreferenced(op, read_tables);
}

void JoinToSemiJoin::VisitMaterializedCTE(const LogicalOperator &op) {
	rewriter->VisitMaterializedCTE(op);
}

void JoinToSemiJoin::AddReadTables(const LogicalOperator &op, unordered_set<TableIndex> &tables) {
	JoinRegionRewriter::OperatorTables(op, tables);
}

bool JoinToSemiJoin::HasVolatileExpression(const LogicalOperator &op) {
	return JoinRegionRewriter::HasVolatileExpression(op);
}

} // namespace duckdb
