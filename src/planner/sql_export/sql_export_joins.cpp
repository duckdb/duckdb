#include "duckdb/planner/operator/logical_unconditional_join.hpp"
#include "duckdb/planner/operator/logical_join.hpp"
#include "duckdb/planner/sql_export/logical_plan_sql_exporter_internal.hpp"
#include "duckdb/parser/expression/columnref_expression.hpp"
#include "duckdb/parser/expression/comparison_expression.hpp"
#include "duckdb/parser/expression/conjunction_expression.hpp"
#include "duckdb/parser/expression/constant_expression.hpp"
#include "duckdb/parser/query_node/select_node.hpp"
#include "duckdb/parser/tableref/joinref.hpp"
#include "duckdb/parser/tableref/subqueryref.hpp"
#include "duckdb/parser/expression/star_expression.hpp"
#include "duckdb/parser/expression/operator_expression.hpp"
#include "duckdb/parser/result_modifier.hpp"
#include "duckdb/parser/statement/select_statement.hpp"
#include "duckdb/planner/logical_operator.hpp"
#include "duckdb/planner/operator/logical_comparison_join.hpp"
#include "duckdb/planner/operator/logical_nearest_join.hpp"
#include "duckdb/planner/sql_export_helpers.hpp"

namespace duckdb {

static string MarkConditionUnsupportedReason(const LogicalComparisonJoin &join) {
	if (join.HasNullSafeMarkJoinConditions()) {
		return string();
	}
	bool comparisons_only = !join.conditions.empty();
	bool all_equal = true;
	for (auto &condition : join.conditions) {
		if (!condition.IsComparison()) {
			comparisons_only = false;
			continue;
		}
		all_equal &= condition.GetComparisonType() == ExpressionType::COMPARE_EQUAL;
	}
	const bool has_supported_conjunction = join.conditions.size() == 1 || all_equal;
	if (!comparisons_only || !has_supported_conjunction) {
		return "The MARK condition requires conjunction execution semantics";
	}
	return string();
}

static bool CanReconstructMarkGroups(const LogicalComparisonJoin &join) {
	vector<LogicalType> group_types;
	if (!join.TryGetMarkJoinGroupTypes(group_types) || group_types.size() != join.mark_types.size()) {
		return false;
	}
	for (idx_t i = 0; i < group_types.size(); i++) {
		if (!group_types[i].EqualsIncludingCollation(join.mark_types[i])) {
			return false;
		}
	}
	return true;
}

static bool RequiresMarkGroupMetadata(const LogicalComparisonJoin &join) {
	if (join.join_type != JoinType::MARK || join.mark_types.empty()) {
		return false;
	}
	idx_t comparison_count = 0;
	bool tuple_comparison = false;
	bool all_equal = true;
	for (auto &condition : join.conditions) {
		if (!condition.IsComparison()) {
			continue;
		}
		comparison_count++;
		tuple_comparison |= condition.GetLHS().GetReturnType().id() == LogicalTypeId::TUPLE;
		all_equal &= condition.GetComparisonType() == ExpressionType::COMPARE_EQUAL;
	}
	if (comparison_count == join.mark_types.size() + 1) {
		return true;
	}
	// Retained types also disable uncorrelated row-equality NULL handling.
	return (comparison_count > 1 || tuple_comparison) && all_equal;
}

static LogicalPlanVerificationResult<unique_ptr<ParsedExpression>>
ExportJoinCondition(LogicalJoin &op, LogicalPlanSQLExportContext &context,
                    const BoundExpressionSQLExportContext &expression_context,
                    const LogicalPlanVerificationPath &path) {
	using Result = LogicalPlanVerificationResult<unique_ptr<ParsedExpression>>;
	unique_ptr<ParsedExpression> predicate;
	auto expressions = LogicalPlanSQLExportHelpers::CollectExpressions(op);
	if (op.type == LogicalOperatorType::LOGICAL_ANY_JOIN) {
		if (op.join_type == JoinType::MARK) {
			return Result::Failure({LogicalPlanSQLExportHelpers::PlanUnsupportedFeature(
			    path, "mark_condition_semantics", "The MARK condition requires conjunction execution semantics")});
		}
		auto exported = context.ExportExpression(op, expressions, 0, expression_context, path);
		if (exported.HasError()) {
			return Result::Failure(exported);
		}
		predicate = std::move(exported.GetValue());
	} else {
		auto &comparison = op.Cast<LogicalComparisonJoin>();
		if (!comparison.duplicate_eliminated_columns.empty()) {
			return Result::Failure({LogicalPlanSQLExportHelpers::PlanUnsupportedFeature(
			    path, "join_delim_state", "The join requires a duplicate-eliminated input scope")});
		}
		if (comparison.join_type == JoinType::MARK && !CanReconstructMarkGroups(comparison)) {
			auto reason = MarkConditionUnsupportedReason(comparison);
			if (!reason.empty()) {
				return Result::Failure(
				    {LogicalPlanSQLExportHelpers::PlanUnsupportedFeature(path, "mark_condition_semantics", reason)});
			}
			if (RequiresMarkGroupMetadata(comparison)) {
				return Result::Failure({LogicalPlanSQLExportHelpers::PlanUnsupportedFeature(
				    path, "mark_group_null_semantics", "The MARK join requires its group-specific NULL semantics")});
			}
		}
		idx_t ordinal = 0;
		for (auto &condition : comparison.conditions) {
			auto lhs = context.ExportExpression(op, expressions, ordinal++, expression_context, path);
			if (lhs.HasError()) {
				return Result::Failure(lhs);
			}
			auto conjunct = std::move(lhs.GetValue());
			if (condition.IsComparison()) {
				auto rhs = context.ExportExpression(op, expressions, ordinal++, expression_context, path);
				if (rhs.HasError()) {
					return Result::Failure(rhs);
				}
				conjunct = make_uniq<ComparisonExpression>(condition.GetComparisonType(), std::move(conjunct),
				                                           std::move(rhs.GetValue()));
			}
			predicate = SQLExportHelpers::Conjoin(std::move(predicate), std::move(conjunct));
		}
		if (!predicate) {
			predicate = ConstantExpression::FromValue(Value::BOOLEAN(true));
		}
	}
	return Result::Success(std::move(predicate));
}

static LogicalPlanSQLExportResult ExportJoin(LogicalOperator &op, LogicalPlanSQLExportContext &context,
                                             const LogicalPlanVerificationPath &path) {
	D_ASSERT(op.children.size() == 2);
	auto fields = LogicalPlanSQLExportHelpers::CreateFields(op, path);
	if (fields.HasError()) {
		return LogicalPlanSQLExportResult::Failure(fields);
	}
	auto left = context.ExportChild(*op.children[0], LogicalPlanSQLExportHelpers::PlanChildPath(path, 0));
	if (left.HasError()) {
		return LogicalPlanSQLExportResult::Failure(left);
	}
	auto right = context.ExportChild(*op.children[1], LogicalPlanSQLExportHelpers::PlanChildPath(path, 1));
	if (right.HasError()) {
		return LogicalPlanSQLExportResult::Failure(right);
	}
	vector<reference<const LogicalPlanSQLExportedChild>> children {left.GetValue(), right.GetValue()};
	LogicalPlanSQLExportHelpers::PropagateSemanticTypes(fields.GetValue(), children);
	auto left_plain = LogicalPlanSQLExportHelpers::PlainScope(*left.GetValue().relation.query);
	auto right_plain = LogicalPlanSQLExportHelpers::PlainScope(*right.GetValue().relation.query);
	if (left_plain && left_plain->where_clause) {
		left_plain = nullptr;
	}
	if (right_plain && right_plain->where_clause) {
		right_plain = nullptr;
	}
	identifier_set_t left_aliases, right_aliases;
	if (left_plain) {
		LogicalPlanSQLExportHelpers::CollectScopeAliases(*left_plain->from_table, left_aliases);
		if (left_aliases.count(right.GetValue().relation_alias)) {
			left_plain = nullptr;
		}
	}
	// NEAREST BY joins that include NULL rankings, output the ranking or have keys are exported as a lateral join
	// against the top-k rows of the target
	optional_ptr<LogicalNearestJoin> lateral_nearest;
	if (op.type == LogicalOperatorType::LOGICAL_NEAREST_JOIN) {
		auto &nearest = op.Cast<LogicalNearestJoin>();
		if (nearest.include_null_rankings || nearest.OutputsRanking() || nearest.HasKeys()) {
			lateral_nearest = nearest;
		}
	}
	const bool export_as_lateral = lateral_nearest != nullptr;
	const auto target_alias = right.GetValue().relation_alias;
	const Identifier RANKING_COLUMN("__nearest_ranking");
	if (right_plain && op.type == LogicalOperatorType::LOGICAL_NEAREST_JOIN &&
	    (export_as_lateral || right_plain->from_table->type == TableReferenceType::JOIN)) {
		// the target of a NEAREST BY join is a single table reference
		right_plain = nullptr;
	}
	if (right_plain) {
		LogicalPlanSQLExportHelpers::CollectScopeAliases(*right_plain->from_table, right_aliases);
		if (right_aliases.count(left.GetValue().relation_alias)) {
			right_plain = nullptr;
		}
	}
	if (left_plain && right_plain) {
		for (auto &alias : left_aliases) {
			if (right_aliases.count(alias)) {
				right_plain = nullptr;
				break;
			}
		}
	}
	auto expression_context = LogicalPlanSQLExportHelpers::CreateBindingContext(context.GetClientContext(), children,
	                                                                            {left_plain, right_plain});
	auto join = make_uniq<JoinRef>();
	optional_ptr<LogicalJoin> logical_join;
	unique_ptr<ParsedExpression> lateral_ranking;
	unique_ptr<ParsedExpression> lateral_filter;
	if (op.type == LogicalOperatorType::LOGICAL_CROSS_PRODUCT) {
		join->ref_type = JoinRefType::CROSS;
	} else if (op.type == LogicalOperatorType::LOGICAL_POSITIONAL_JOIN) {
		join->ref_type = JoinRefType::POSITIONAL;
	} else {
		logical_join = op.Cast<LogicalJoin>();
		join->type = logical_join->join_type;
		if (op.type == LogicalOperatorType::LOGICAL_ASOF_JOIN) {
			join->ref_type = JoinRefType::ASOF;
		}
		if (op.type == LogicalOperatorType::LOGICAL_NEAREST_JOIN) {
			auto &nearest = op.Cast<LogicalNearestJoin>();
			auto expressions = LogicalPlanSQLExportHelpers::CollectExpressions(op);
			auto ranking = context.ExportExpression(op, expressions, 0, expression_context, path);
			if (ranking.HasError()) {
				return LogicalPlanSQLExportResult::Failure(ranking);
			}
			for (idx_t key_idx = 0; key_idx < nearest.KeyCount(); key_idx++) {
				auto left_key = context.ExportExpression(op, expressions, 1 + 2 * key_idx, expression_context, path);
				if (left_key.HasError()) {
					return LogicalPlanSQLExportResult::Failure(left_key);
				}
				auto right_key = context.ExportExpression(op, expressions, 2 + 2 * key_idx, expression_context, path);
				if (right_key.HasError()) {
					return LogicalPlanSQLExportResult::Failure(right_key);
				}
				unique_ptr<ParsedExpression> key =
				    make_uniq<ComparisonExpression>(ExpressionType::COMPARE_NOT_DISTINCT_FROM,
				                                    std::move(left_key.GetValue()), std::move(right_key.GetValue()));
				if (lateral_filter) {
					key = make_uniq<ConjunctionExpression>(ExpressionType::CONJUNCTION_AND, std::move(lateral_filter),
					                                       std::move(key));
				}
				lateral_filter = std::move(key);
			}
			if (export_as_lateral) {
				lateral_ranking = std::move(ranking.GetValue());
				join->condition = ConstantExpression::FromValue(Value::BOOLEAN(true));
			} else {
				join->ref_type = JoinRefType::NEAREST;
				join->ranking_expression = std::move(ranking.GetValue());
				join->nearest_count = nearest.nearest_count;
				join->nearest_order_type = nearest.order_type;
				join->nearest_approx = nearest.approx;
			}
		}
		if (op.type != LogicalOperatorType::LOGICAL_NEAREST_JOIN) {
			auto condition = ExportJoinCondition(*logical_join, context, expression_context, path);
			if (condition.HasError()) {
				return LogicalPlanSQLExportResult::Failure(condition);
			}
			join->condition = std::move(condition.GetValue());
		}
	}
	auto select = make_uniq<SelectNode>();
	for (auto &field : fields.GetValue()) {
		unique_ptr<ParsedExpression> expression;
		if (logical_join && logical_join->join_type == JoinType::MARK &&
		    field.source_binding.table_index == logical_join->mark_index) {
			expression = make_uniq<ColumnRefExpression>(Identifier("__mark_join_marker"));
		} else if (lateral_nearest && lateral_nearest->OutputsRanking() &&
		           field.source_binding == lateral_nearest->GetRankingBinding()) {
			expression = make_uniq<ColumnRefExpression>(RANKING_COLUMN, target_alias);
		} else {
			auto resolved = expression_context.resolve_binding(field.source_binding);
			if (!resolved || resolved->type != field.type) {
				auto issue = SQLExportHelpers::MakeIssue(
				    LogicalPlanVerificationIssueCode::INTERNAL_INVARIANT, LogicalPlanVerificationPhase::PLAN_EXPORT,
				    path, LogicalPlanVerificationConstructIdentity::LogicalOperator(op.type),
				    "Join output field has no matching SQL column binding");
				return LogicalPlanSQLExportResult::Failure({std::move(issue)});
			}
			expression = make_uniq<ColumnRefExpression>(resolved->names);
		}
		expression->SetAlias(LogicalPlanSQLExportHelpers::FieldIdentifier(select->select_list.size()));
		select->select_list.push_back(std::move(expression));
	}
	join->left = left_plain ? std::move(left.GetValue().relation.query->Cast<SelectNode>().from_table)
	                        : LogicalPlanSQLExportHelpers::CreateSubquery(std::move(left.GetValue()));
	join->right = right_plain ? std::move(right.GetValue().relation.query->Cast<SelectNode>().from_table)
	                          : LogicalPlanSQLExportHelpers::CreateSubquery(std::move(right.GetValue()));
	if (export_as_lateral) {
		// (SELECT *[, <ranking>] FROM <target> AS rN [WHERE <keys> AND <ranking> IS NOT NULL]
		//  ORDER BY <ranking> NULLS LAST LIMIT <k>) AS rN keeps all column names intact
		auto &nearest = *lateral_nearest;
		D_ASSERT(join->right->alias == target_alias);
		auto top_k = make_uniq<SelectNode>();
		auto star = make_uniq<StarExpression>();
		if (nearest.GetRanking().IsVolatile()) {
			// a volatile ranking is evaluated once per row, the target is
			// (SELECT *, <ranking> AS ranking FROM <target> AS rN [WHERE <keys>]) AS rN
			auto ranked = make_uniq<SelectNode>();
			ranked->select_list.push_back(make_uniq<StarExpression>());
			lateral_ranking->SetAlias(RANKING_COLUMN);
			ranked->select_list.push_back(std::move(lateral_ranking));
			ranked->where_clause = std::move(lateral_filter);
			lateral_filter = nullptr;
			ranked->from_table = std::move(join->right);
			auto ranked_statement = make_uniq<SelectStatement>();
			ranked_statement->node = std::move(ranked);
			join->right = make_uniq<SubqueryRef>(std::move(ranked_statement), target_alias);
			lateral_ranking = make_uniq<ColumnRefExpression>(RANKING_COLUMN);
			if (!nearest.OutputsRanking()) {
				star->ExcludeListMutable().insert(QualifiedColumnName(RANKING_COLUMN));
			}
			top_k->select_list.push_back(std::move(star));
		} else {
			top_k->select_list.push_back(std::move(star));
			if (nearest.OutputsRanking()) {
				auto ranking_column = lateral_ranking->Copy();
				ranking_column->SetAlias(RANKING_COLUMN);
				top_k->select_list.push_back(std::move(ranking_column));
			}
		}
		if (!nearest.include_null_rankings) {
			unique_ptr<ParsedExpression> not_null =
			    make_uniq<OperatorExpression>(ExpressionType::OPERATOR_IS_NOT_NULL, lateral_ranking->Copy());
			if (lateral_filter) {
				not_null = make_uniq<ConjunctionExpression>(ExpressionType::CONJUNCTION_AND, std::move(lateral_filter),
				                                            std::move(not_null));
			}
			lateral_filter = std::move(not_null);
		}
		top_k->where_clause = std::move(lateral_filter);
		top_k->from_table = std::move(join->right);
		auto order = make_uniq<OrderModifier>();
		order->orders.emplace_back(nearest.order_type, OrderByNullType::NULLS_LAST, std::move(lateral_ranking));
		top_k->modifiers.push_back(std::move(order));
		auto limit = make_uniq<LimitModifier>();
		limit->limit = ConstantExpression::FromValue(Value::BIGINT(NumericCast<int64_t>(nearest.nearest_count)));
		top_k->modifiers.push_back(std::move(limit));
		auto top_k_statement = make_uniq<SelectStatement>();
		top_k_statement->node = std::move(top_k);
		auto top_k_ref = make_uniq<SubqueryRef>(std::move(top_k_statement), target_alias);
		top_k_ref->lateral = SubqueryLateralType::EXPLICIT;
		join->right = std::move(top_k_ref);
	}
	select->from_table = std::move(join);
	return LogicalPlanSQLExportResult::Success({std::move(select), std::move(fields.GetValue())});
}

LogicalPlanVerificationResult<LogicalPlanSQLExportRelation>
LogicalJoin::ToSQL(LogicalPlanSQLExportContext &context, const LogicalPlanVerificationPath &path) {
	if (type != LogicalOperatorType::LOGICAL_COMPARISON_JOIN && type != LogicalOperatorType::LOGICAL_ANY_JOIN &&
	    type != LogicalOperatorType::LOGICAL_ASOF_JOIN && type != LogicalOperatorType::LOGICAL_NEAREST_JOIN) {
		return LogicalOperator::ToSQL(context, path);
	}
	return ExportJoin(*this, context, path);
}

LogicalPlanVerificationResult<LogicalPlanSQLExportRelation>
LogicalUnconditionalJoin::ToSQL(LogicalPlanSQLExportContext &context, const LogicalPlanVerificationPath &path) {
	if (type != LogicalOperatorType::LOGICAL_CROSS_PRODUCT && type != LogicalOperatorType::LOGICAL_POSITIONAL_JOIN) {
		return LogicalOperator::ToSQL(context, path);
	}
	return ExportJoin(*this, context, path);
}

} // namespace duckdb
