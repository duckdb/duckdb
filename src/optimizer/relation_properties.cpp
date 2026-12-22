#include "duckdb/optimizer/relation_properties.hpp"

#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/function/cast/cast_function_set.hpp"
#include "duckdb/planner/operator/logical_cteref.hpp"
#include "duckdb/planner/operator/logical_materialized_cte.hpp"
#include "duckdb/parser/constraints/not_null_constraint.hpp"
#include "duckdb/parser/constraints/unique_constraint.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_cast_expression.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/operator/logical_aggregate.hpp"
#include "duckdb/planner/operator/logical_comparison_join.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/operator/logical_projection.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/storage/data_table.hpp"
#include "duckdb/storage/table/data_table_info.hpp"

namespace duckdb {

static bool ForwardsChildUniqueSets(LogicalOperatorType type, DistinctnessPropagation propagation) {
	switch (type) {
	case LogicalOperatorType::LOGICAL_FILTER:
	case LogicalOperatorType::LOGICAL_LIMIT:
	case LogicalOperatorType::LOGICAL_ORDER_BY:
	case LogicalOperatorType::LOGICAL_TOP_N:
	case LogicalOperatorType::LOGICAL_WINDOW:
		return true;
	case LogicalOperatorType::LOGICAL_SAMPLE:
		return propagation == DistinctnessPropagation::UNARY_OPERATORS_AND_JOINS;
	default:
		return false;
	}
}

static optional<ColumnBinding> GetInjectiveColumnBinding(const Expression &expression,
                                                         optional_ptr<ClientContext> context) {
	if (expression.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
		return expression.Cast<BoundColumnRefExpression>().Binding();
	}
	if (!context || !BoundCastExpression::IsCast(expression)) {
		return {};
	}
	auto &cast = expression.Cast<BoundFunctionExpression>();
	if (!RelationProperties::CastKeepsValuesApart(cast, *context)) {
		return {};
	}
	return GetInjectiveColumnBinding(BoundCastExpression::Child(cast), context);
}

bool RelationProperties::CastKeepsValuesApart(const BoundFunctionExpression &cast, ClientContext &context) {
	auto source_type = BoundCastExpression::SourceType(cast);
	auto &target_type = BoundCastExpression::TargetType(cast);
	if (BoundCastExpression::IsTryCast(cast) ||
	    CastFunctionSet::Get(context).CanOverrideDefaultCast(source_type, target_type)) {
		return false;
	}
	// Successful strict integral casts do not merge distinct input values.
	return source_type == target_type || (source_type.IsIntegral() && target_type.IsIntegral()) ||
	       BoundCastExpression::CastIsInvertibleForEquality(source_type, target_type);
}

bool RelationProperties::IsDistinctOn(LogicalOperator &op, const vector<unique_ptr<Expression>> &keys) {
	column_binding_set_t bindings;
	for (auto &key : keys) {
		auto binding = GetInjectiveColumnBinding(*key, context);
		if (binding) {
			bindings.insert(*binding);
		}
	}
	return IsDistinctOnProjectedKeys(op, std::move(bindings));
}

bool RelationProperties::IsDistinctOnProjectedKeys(LogicalOperator &op, column_binding_set_t keys) {
	optional_ptr<LogicalOperator> current = op;
	reference_set_t<LogicalOperator> visited_ctes;
	while (!keys.empty()) {
		if (IsDistinctOn(*current, keys)) {
			return true;
		}
		if (ForwardsChildUniqueSets(current->type, propagation)) {
			current = *current->children[0];
			continue;
		}
		column_binding_set_t child_keys;
		if (current->type == LogicalOperatorType::LOGICAL_PROJECTION) {
			auto &projection = current->Cast<LogicalProjection>();
			for (auto expr_idx : ProjectionIndex::GetIndexes(projection.expressions.size())) {
				if (!keys.count(ColumnBinding(projection.table_index, expr_idx))) {
					continue;
				}
				auto binding = GetInjectiveColumnBinding(*projection.expressions[expr_idx], context);
				if (binding) {
					child_keys.insert(*binding);
				}
			}
			current = *projection.children[0];
		} else if (current->type == LogicalOperatorType::LOGICAL_CTE_REF) {
			auto &ref = current->Cast<LogicalCTERef>();
			if (!cte_scope || ref.is_recurring || !visited_ctes.insert(*current).second) {
				return false;
			}
			auto definition = cte_scope->Find(ref);
			if (!definition) {
				return false;
			}
			auto layout = layouts.Get(*definition);
			const auto &bindings = layout->bindings;
			if (bindings.size() != ref.chunk_types.size()) {
				return false;
			}
			for (auto &key : keys) {
				if (key.table_index == ref.table_index && key.column_index.GetIndex() < bindings.size()) {
					child_keys.insert(bindings[key.column_index.GetIndex()]);
				}
			}
			current = definition;
		} else {
			return false;
		}
		keys = std::move(child_keys);
	}
	return false;
}

void RelationProperties::Invalidate(LogicalOperator &op) {
	unique_sets.erase(op);
	layouts.Invalidate(op);
}

bool RelationProperties::IsDistinctOn(LogicalOperator &op, const column_binding_set_t &keys) {
	if (keys.empty()) {
		return false;
	}
	// a superset of a unique set is unique as well
	for (auto &unique_set : GetUniqueSets(op)) {
		bool covered = true;
		for (auto &binding : unique_set) {
			if (keys.find(binding) == keys.end()) {
				covered = false;
				break;
			}
		}
		if (covered) {
			return true;
		}
	}
	return false;
}

bool RelationProperties::HasAtMostOneMatch(LogicalOperator &input, const vector<JoinCondition> &conditions,
                                           idx_t input_index) {
	D_ASSERT(input_index < 2);
	column_binding_set_t keys;
	for (auto &condition : conditions) {
		if (!condition.IsComparison() || (condition.GetComparisonType() != ExpressionType::COMPARE_EQUAL &&
		                                  condition.GetComparisonType() != ExpressionType::COMPARE_NOT_DISTINCT_FROM)) {
			continue;
		}
		auto &key = input_index == 0 ? condition.GetLHS() : condition.GetRHS();
		if (key.GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF ||
		    key.Cast<BoundColumnRefExpression>().Depth() != 0) {
			continue;
		}
		auto &other = input_index == 0 ? condition.GetRHS() : condition.GetLHS();
		// The compared value must be fixed for a row of the other input, not vary per candidate match.
		bool fixed = !other.IsVolatile();
		ExpressionIterator::VisitExpressionClass(other, ExpressionClass::BOUND_COLUMN_REF, [&](const Expression &expr) {
			auto &column = expr.Cast<BoundColumnRefExpression>();
			fixed &= column.Depth() == 0;
		});
		for (auto type : {ExpressionClass::BOUND_REF, ExpressionClass::BOUND_SUBQUERY}) {
			ExpressionIterator::VisitExpressionClass(other, type, [&](const Expression &) { fixed = false; });
		}
		if (fixed) {
			keys.insert(key.Cast<BoundColumnRefExpression>().Binding());
		}
	}
	// Other ON predicates can only remove matches, including unsupported additional equalities.
	return !keys.empty() && IsDistinctOnProjectedKeys(input, std::move(keys));
}

vector<column_binding_set_t> RelationProperties::ComputeJoinUniqueSets(LogicalComparisonJoin &join) {
	vector<column_binding_set_t> result;
	switch (join.join_type) {
	case JoinType::SEMI:
	case JoinType::ANTI:
	case JoinType::MARK:
	case JoinType::SINGLE:
		// these emit every row of the left side at most once
		return GetUniqueSets(*join.children[0]);
	case JoinType::INNER:
		// a row that is joined to a side that is distinct on its join keys finds at most one match
		if (HasAtMostOneMatch(*join.children[1], join.conditions, 1)) {
			result = GetUniqueSets(*join.children[0]);
		}
		if (HasAtMostOneMatch(*join.children[0], join.conditions, 0)) {
			auto &right_sets = GetUniqueSets(*join.children[1]);
			result.insert(result.end(), right_sets.begin(), right_sets.end());
		}
		if (result.size() > MAX_UNIQUE_SETS) {
			// this is the only place where the number of unique sets grows: bound it, so that a chain of key joins
			// does not accumulate them. Dropping a unique set only loses a proof
			result.resize(MAX_UNIQUE_SETS);
		}
		return result;
	case JoinType::LEFT:
		if (HasAtMostOneMatch(*join.children[1], join.conditions, 1)) {
			result = GetUniqueSets(*join.children[0]);
		}
		return result;
	default:
		return result;
	}
}

const vector<column_binding_set_t> &RelationProperties::GetUniqueSets(LogicalOperator &op) {
	auto entry = unique_sets.find(op);
	if (entry != unique_sets.end()) {
		return entry->second;
	}
	// An unfinished entry also makes cyclic CTE lookups conservatively return no proof.
	auto &result = unique_sets.emplace(op, vector<column_binding_set_t>()).first->second;
	result = ComputeUniqueSets(op);
	return result;
}

//! Whether the key was added to the table by a transaction that has not committed, i.e., by the transaction that
//! plans this query. The rows that it wrote to the table before it added the key are only verified against the key
//! when it commits, so the key does not hold yet.
static bool KeyIsAddedByRunningTransaction(TableCatalogEntry &table, const UniqueConstraint &unique) {
	const transaction_t table_timestamp = table.timestamp;
	if (table_timestamp < TRANSACTION_ID_START) {
		// this version of the table is committed
		return false;
	}
	for (auto entry : table.GetStorage().GetDataTableInfo()->GetIndexes().BuiltIndexEntries()) {
		if (entry->GetIndexOid() == unique.GetBackingIndexOid()) {
			return entry->GetBuildTransaction() == table_timestamp;
		}
	}
	return false;
}

vector<column_binding_set_t> RelationProperties::ComputeScanUniqueSets(LogicalGet &get) {
	vector<column_binding_set_t> result;
	// Table-in/out functions need not preserve the multiplicity of their input keys.
	if (!get.children.empty() || get.GetColumnIds().empty()) {
		return result;
	}
	auto table = get.GetTable();
	const bool duck_table = table && table->IsDuckTable();
	auto unique_column = get.function.unique_column;
	if (!unique_column.IsValid() && !duck_table) {
		return result;
	}
	unordered_map<idx_t, ColumnBinding> column_bindings;
	for (auto &binding : get.GetColumnBindings()) {
		auto &column_index = get.GetColumnIndex(binding);
		if (!column_index.HasPrimaryIndex() || column_index.HasChildren() || column_index.IsVirtualColumn()) {
			continue;
		}
		column_bindings.emplace(column_index.GetPrimaryIndex(), binding);
	}
	if (unique_column.IsValid()) {
		auto entry = column_bindings.find(unique_column.GetIndex());
		if (entry != column_bindings.end()) {
			result.push_back({entry->second});
		}
	}
	if (!duck_table) {
		return result;
	}
	// PRIMARY KEY / UNIQUE NOT NULL constraints, if all of their columns are scanned.
	auto &columns = table->GetColumns();
	auto &constraints = table->GetConstraints();
	unordered_set<idx_t> not_null_columns;
	for (auto &constraint : constraints) {
		if (constraint->type == ConstraintType::NOT_NULL) {
			not_null_columns.insert(constraint->Cast<NotNullConstraint>().index.index);
		}
	}
	for (auto &constraint : constraints) {
		if (constraint->type != ConstraintType::UNIQUE) {
			continue;
		}
		auto &unique = constraint->Cast<UniqueConstraint>();
		if (unique.IsDeferred() || KeyIsAddedByRunningTransaction(*table, unique)) {
			continue;
		}
		auto &names = unique.GetColumnNames();
		if (!unique.HasIndex() && !std::all_of(names.begin(), names.end(),
		                                       [&](const Identifier &name) { return columns.ColumnExists(name); })) {
			continue;
		}
		column_binding_set_t key;
		bool usable = true;
		for (auto &column : unique.GetLogicalIndexes(columns)) {
			auto entry = column_bindings.find(column.index);
			if (entry == column_bindings.end() ||
			    (!unique.IsPrimaryKey() && not_null_columns.find(column.index) == not_null_columns.end())) {
				usable = false;
				break;
			}
			key.insert(entry->second);
		}
		if (usable && !key.empty()) {
			result.push_back(std::move(key));
		}
	}
	return result;
}

vector<column_binding_set_t> RelationProperties::ComputeAggregateUniqueSets(LogicalAggregate &aggr) {
	// the groups of the grouping set of an aggregate with a single grouping set
	//	TODO: use child FDs to simplify groupings.
	vector<column_binding_set_t> result;
	if (aggr.groups.empty() || aggr.grouping_sets.size() > 1 || !aggr.grouping_functions.empty()) {
		return result;
	}
	column_binding_set_t key;
	if (aggr.grouping_sets.empty()) {
		for (auto group_idx : ProjectionIndex::GetIndexes(aggr.groups.size())) {
			key.insert(ColumnBinding(aggr.group_index, group_idx));
		}
	} else {
		for (auto group_idx : aggr.grouping_sets[0]) {
			if (group_idx.GetIndex() >= aggr.groups.size()) {
				return result;
			}
			key.insert(ColumnBinding(aggr.group_index, group_idx));
		}
	}
	if (!key.empty()) {
		result.push_back(std::move(key));
	}
	return result;
}

vector<column_binding_set_t> RelationProperties::ComputeProjectionUniqueSets(LogicalProjection &projection) {
	// cache one representative output binding per input binding
	vector<column_binding_set_t> result;
	auto &child_sets = GetUniqueSets(*projection.children[0]);
	if (child_sets.empty()) {
		return result;
	}
	column_binding_map_t<ColumnBinding> forwarded;
	for (auto expr_idx : ProjectionIndex::GetIndexes(projection.expressions.size())) {
		auto binding = GetInjectiveColumnBinding(*projection.expressions[expr_idx], context);
		if (binding) {
			forwarded.emplace(*binding, ColumnBinding(projection.table_index, expr_idx));
		}
	}
	return RemapUniqueSets(child_sets, forwarded);
}

vector<column_binding_set_t> RelationProperties::RemapUniqueSets(const vector<column_binding_set_t> &sets,
                                                                 const column_binding_map_t<ColumnBinding> &bindings) {
	vector<column_binding_set_t> result;
	for (auto &child_set : sets) {
		column_binding_set_t key;
		bool complete = true;
		for (auto &binding : child_set) {
			auto entry = bindings.find(binding);
			if (entry == bindings.end()) {
				complete = false;
				break;
			}
			key.insert(entry->second);
		}
		if (complete) {
			result.push_back(std::move(key));
		}
	}
	return result;
}

vector<column_binding_set_t> RelationProperties::ComputeCTEUniqueSets(LogicalCTERef &cte_ref) {
	if (!cte_scope || cte_ref.is_recurring) {
		return {};
	}
	auto definition = cte_scope->Find(cte_ref);
	if (!definition) {
		return {};
	}
	auto &sets = GetUniqueSets(*definition);
	if (sets.empty()) {
		return {};
	}
	auto layout = layouts.Get(*definition);
	const auto &bindings = layout->bindings;
	if (bindings.size() != cte_ref.chunk_types.size()) {
		return {};
	}
	column_binding_map_t<ColumnBinding> forwarded;
	for (idx_t i = 0; i < bindings.size(); i++) {
		forwarded.emplace(bindings[i], ColumnBinding(cte_ref.table_index, ProjectionIndex(i)));
	}
	return RemapUniqueSets(sets, forwarded);
}

vector<column_binding_set_t> RelationProperties::ComputeUniqueSets(LogicalOperator &op) {
	if (ForwardsChildUniqueSets(op.type, propagation)) {
		return GetUniqueSets(*op.children[0]);
	}
	switch (op.type) {
	case LogicalOperatorType::LOGICAL_GET:
		return ComputeScanUniqueSets(op.Cast<LogicalGet>());
	case LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY:
		return ComputeAggregateUniqueSets(op.Cast<LogicalAggregate>());
	case LogicalOperatorType::LOGICAL_PROJECTION:
		return ComputeProjectionUniqueSets(op.Cast<LogicalProjection>());
	case LogicalOperatorType::LOGICAL_CTE_REF:
		return ComputeCTEUniqueSets(op.Cast<LogicalCTERef>());
	case LogicalOperatorType::LOGICAL_COMPARISON_JOIN:
		if (propagation != DistinctnessPropagation::UNARY_OPERATORS_AND_JOINS) {
			break;
		}
		return ComputeJoinUniqueSets(op.Cast<LogicalComparisonJoin>());
	case LogicalOperatorType::LOGICAL_MATERIALIZED_CTE:
		if (propagation != DistinctnessPropagation::UNARY_OPERATORS_AND_JOINS) {
			break;
		}
		// the output of a materialized CTE is the output of the query that reads it (the second child)
		if (cte_scope) {
			auto &cte = op.Cast<LogicalMaterializedCTE>();
			auto outer = cte_scope;
			CTEDefinitionScope local(*outer, cte.table_index, *cte.children[0]);
			cte_scope = local;
			auto result = GetUniqueSets(*cte.children[1]);
			cte_scope = outer;
			return result;
		}
		return GetUniqueSets(*op.children[1]);
	default:
		break;
	}
	// we don't know if the operator preserves the unique sets of its children
	return vector<column_binding_set_t>();
}

} // namespace duckdb
