#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/expression/bound_cast_expression.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/operator/logical_projection.hpp"
#include "duckdb/planner/operator/logical_set_operation.hpp"
#include "duckdb/planner/query_node/bound_set_operation_node.hpp"
#include "duckdb/function/table/read_csv.hpp"
#include "duckdb/planner/operator/logical_get.hpp"

namespace duckdb {

// Optionally push a PROJECTION operator
unique_ptr<LogicalOperator> Binder::CastLogicalOperatorToTypes(const vector<LogicalType> &source_types,
                                                               const vector<LogicalType> &target_types,
                                                               unique_ptr<LogicalOperator> op) {
	D_ASSERT(op);
	D_ASSERT(source_types.size() == target_types.size());
	auto node = op.get();
	if (source_types == target_types) {
		bool has_cast = false;
		if (node->type == LogicalOperatorType::LOGICAL_PROJECTION) {
			for (auto &expression : node->expressions) {
				if (BoundCastExpression::IsCast(*expression)) {
					has_cast = true;
					break;
				}
			}
		}
		if (!has_cast) {
			return op;
		}
	}
	if (node->type == LogicalOperatorType::LOGICAL_PROJECTION) {
		D_ASSERT(node->expressions.size() == source_types.size());
		// add the casts to the selection list
		for (idx_t i = 0; i < target_types.size(); i++) {
			if (source_types[i] != target_types[i]) {
				// differing types, have to add a cast
				auto cur_alias = node->expressions[i]->GetAlias();
				node->expressions[i] =
				    BoundCastExpression::AddCastToType(context, std::move(node->expressions[i]), target_types[i]);
				node->expressions[i]->SetAlias(std::move(cur_alias));
			}
		}
		return op;
	} else {
		if (source_types == target_types) {
			return op;
		}
		// found a non-projection operator
		// push a new projection containing the casts

		// fetch the set of column bindings
		auto setop_columns = op->GetColumnBindings();
		D_ASSERT(setop_columns.size() == source_types.size());

		// now generate the expression list
		auto select_list = vector<unique_ptr<Expression>>::WithCapacity(target_types.size());
		for (idx_t i = 0; i < target_types.size(); i++) {
			unique_ptr<Expression> result = make_uniq<BoundColumnRefExpression>(source_types[i], setop_columns[i]);
			if (source_types[i] != target_types[i]) {
				// add a cast only if the source and target types are not equivalent
				result = BoundCastExpression::AddCastToType(context, std::move(result), target_types[i]);
			}
			select_list.push_back(std::move(result));
		}
		auto projection = make_uniq<LogicalProjection>(GenerateTableIndex(), std::move(select_list));
		projection->children.push_back(std::move(op));
		return std::move(projection);
	}
}

unique_ptr<LogicalOperator> Binder::CreatePlan(BoundSetOperationNode &node) {
	// Generate the logical plan for the children of the set operation
	D_ASSERT(node.bound_children.size() >= 2);
	auto children = vector<unique_ptr<LogicalOperator>>::WithCapacity(node.bound_children.size());
	for (auto &child : node.bound_children) {
		// construct the logical plan for the child node
		auto child_node = std::move(child.plan);
		// push casts for the target types
		child_node = CastLogicalOperatorToTypes(child.types, node.types, std::move(child_node));
		children.push_back(std::move(child_node));
	}
	unique_ptr<LogicalOperator> root;
	switch (node.setop_type) {
	case SetOperationType::UNION:
	case SetOperationType::UNION_BY_NAME:
		root = make_uniq<LogicalSetOperation>(node.setop_index, node.types.size(), std::move(children),
		                                      LogicalOperatorType::LOGICAL_UNION, node.setop_all);
		break;
	case SetOperationType::EXCEPT:
	case SetOperationType::INTERSECT: {
		D_ASSERT(children.size() == 2);
		auto logical_type = node.setop_type == SetOperationType::EXCEPT ? LogicalOperatorType::LOGICAL_EXCEPT
		                                                                : LogicalOperatorType::LOGICAL_INTERSECT;
		if (node.setop_all) {
			// EXCEPT ALL and INTERSECT ALL stay a set operation until the optimizer has moved the filters around
			// it and chooses how to run it (see SetOperationAggregate)
			auto setop = make_uniq<LogicalSetOperation>(node.setop_index, node.types.size(), std::move(children),
			                                            logical_type, true);
			// the types of the set operation carry the collations its columns are compared under
			setop->comparison_types = node.types;
			root = std::move(setop);
		} else {
			// EXCEPT is an ANTI join and INTERSECT a SEMI join on all columns
			root = LogicalSetOperation::CreateJoin(*this, node.types, node.setop_index, logical_type, false,
			                                       std::move(children[0]), std::move(children[1]));
		}
		break;
	}
	default:
		throw InternalException("Unsupported logical operator type for set-operation");
	}
	root = VisitQueryNode(node, std::move(root));
	bool has_limit_by = false;
	for (auto &modifier : node.modifiers) {
		has_limit_by = has_limit_by || modifier->type == ResultModifierType::LIMIT_BY_MODIFIER;
	}
	if (!has_limit_by) {
		return root;
	}
	// LIMIT BY adds a row number: only return the columns of the set operation
	auto select_list = vector<unique_ptr<Expression>>::WithCapacity(node.types.size());
	for (idx_t i = 0; i < node.types.size(); i++) {
		select_list.push_back(
		    make_uniq<BoundColumnRefExpression>(node.types[i], ColumnBinding(node.setop_index, ProjectionIndex(i))));
	}
	auto projection = make_uniq<LogicalProjection>(GenerateTableIndex(), std::move(select_list));
	projection->AddChild(std::move(root));
	return std::move(projection);
}

} // namespace duckdb
