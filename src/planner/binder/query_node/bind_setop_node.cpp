#include "duckdb/parser/expression/columnref_expression.hpp"
#include "duckdb/parser/expression/constant_expression.hpp"
#include "duckdb/parser/expression_map.hpp"
#include "duckdb/parser/parsed_expression_iterator.hpp"
#include "duckdb/parser/expression/star_expression.hpp"
#include "duckdb/parser/expression/collate_expression.hpp"
#include "duckdb/parser/expression/positional_reference_expression.hpp"
#include "duckdb/parser/query_node/select_node.hpp"
#include "duckdb/parser/query_node/set_operation_node.hpp"
#include "duckdb/parser/tableref/bound_ref_wrapper.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression_binder/order_binder.hpp"
#include "duckdb/planner/query_node/bound_select_node.hpp"
#include "duckdb/planner/query_node/bound_set_operation_node.hpp"
#include "duckdb/planner/expression_binder/select_bind_state.hpp"
#include "duckdb/planner/operator/logical_projection.hpp"
#include "duckdb/common/enum_util.hpp"

#include <algorithm>

namespace duckdb {

//! Map a chosen set-operation column to the corresponding provisional child column.
static idx_t PositionalSetOpColumn(const BoundStatement &child, idx_t column, idx_t width, bool for_type = false) {
	const auto child_width = child.names.size();
	if (!child.has_unknown_column_count) {
		return column;
	}
	const auto &ranges = child.fixed_column_ranges;
	const auto distance_from_end = width - column;
	const bool in_suffix = distance_from_end <= ranges.suffix;
	// A CTE alias overrides the name at its ordinal even if a suffix supplies the type.
	if (column < ranges.prefix && (!for_type || !in_suffix)) {
		return column;
	}
	if (in_suffix) {
		return child_width - distance_from_end;
	}
	return column < child_width - ranges.suffix ? column : DConstants::INVALID_INDEX;
}

static bool IsFixedSetOpColumn(const BoundStatement &child, idx_t child_column) {
	const auto &ranges = child.fixed_column_ranges;
	return !child.has_unknown_column_count || child_column < ranges.prefix ||
	       child_column >= child.names.size() - ranges.suffix;
}

struct SetOpAliasGatherer {
public:
	explicit SetOpAliasGatherer(SelectBindState &bind_state_p) : bind_state(bind_state_p) {
	}

	void GatherAliases(BoundStatement &stmt, const vector<idx_t> &reorder_idx);
	void GatherSetOpAliases(SetOperationType setop_type, const vector<Identifier> &names,
	                        vector<BoundStatement> &bound_children, const vector<idx_t> &reorder_idx);

private:
	SelectBindState &bind_state;
};

void SetOpAliasGatherer::GatherAliases(BoundStatement &stmt, const vector<idx_t> &reorder_idx) {
	if (stmt.extra_info.setop_type != SetOperationType::NONE) {
		GatherSetOpAliases(stmt.extra_info.setop_type, stmt.names, stmt.extra_info.bound_children, reorder_idx);
		return;
	}

	// query node
	auto &select_names = stmt.names;
	// fill the alias lists with the names
	D_ASSERT(reorder_idx.size() == select_names.size());
	for (idx_t i = 0; i < select_names.size(); i++) {
		auto &name = select_names[i];
		// first check if the alias is already in there
		auto entry = bind_state.alias_map.find(name);

		idx_t index = reorder_idx[i];
		if (index == DConstants::INVALID_INDEX) {
			continue;
		}

		if (entry == bind_state.alias_map.end()) {
			// the alias is not in there yet, just assign it
			bind_state.alias_map[name] = index;
		}
	}
	// check if the expression matches one of the expressions in the original expression list
	auto &select_list = stmt.extra_info.original_expressions;
	auto &columns = stmt.extra_info.original_expression_columns;
	for (idx_t i = 0; i < select_list.size(); i++) {
		auto &expr = select_list[i];
		// an entry that expands to several columns shifts the columns after it
		idx_t index = reorder_idx[i < columns.size() ? columns[i] : i];
		if (index == DConstants::INVALID_INDEX) {
			continue;
		}
		// now check if the node is already in the set of expressions
		auto expr_entry = bind_state.projection_map.find(*expr);
		if (expr_entry != bind_state.projection_map.end()) {
			// the node is in there
			// repeat the same as with the alias: if there is an ambiguity we insert "-1"
			if (expr_entry->second != index) {
				bind_state.projection_map[*expr] = DConstants::INVALID_INDEX;
			}
		} else {
			// not in there yet, just place it in there
			bind_state.projection_map[*expr] = index;
		}
	}
}

void SetOpAliasGatherer::GatherSetOpAliases(SetOperationType setop_type, const vector<Identifier> &stmt_names,
                                            vector<BoundStatement> &bound_children, const vector<idx_t> &reorder_idx) {
	// create new reorder index
	if (setop_type == SetOperationType::UNION_BY_NAME) {
		auto &setop_names = stmt_names;
		// for UNION BY NAME - create a new re-order index
		identifier_map_t<idx_t> reorder_map;
		for (idx_t col_idx = 0; col_idx < setop_names.size(); ++col_idx) {
			reorder_map[setop_names[col_idx]] = reorder_idx[col_idx];
		}

		// use new reorder index
		for (auto &child : bound_children) {
			auto &child_names = child.names;
			auto new_reorder_idx = vector<idx_t>::WithCapacity(child_names.size());
			for (idx_t col_idx = 0; col_idx < child_names.size(); col_idx++) {
				auto &col_name = child_names[col_idx];
				auto entry = reorder_map.find(col_name);
				if (entry == reorder_map.end()) {
					throw InternalException("SetOp - Column name not found in reorder_map in UNION BY NAME");
				}
				new_reorder_idx.push_back(entry->second);
			}
			GatherAliases(child, new_reorder_idx);
		}
	} else {
		for (auto &child : bound_children) {
			if (!child.has_unknown_column_count) {
				GatherAliases(child, reorder_idx);
			} else {
				vector<idx_t> child_reorder_idx(child.names.size(), DConstants::INVALID_INDEX);
				for (idx_t i = 0; i < reorder_idx.size(); i++) {
					auto child_column = PositionalSetOpColumn(child, i, reorder_idx.size());
					if (child_column != DConstants::INVALID_INDEX) {
						child_reorder_idx[child_column] = reorder_idx[i];
					}
				}
				GatherAliases(child, child_reorder_idx);
			}
		}
	}
}

static void GatherAliases(BoundSetOperationNode &root, vector<BoundStatement> &child_statements,
                          SelectBindState &bind_state) {
	SetOpAliasGatherer gatherer(bind_state);
	auto reorder_idx = vector<idx_t>::WithCapacity(root.names.size());
	for (idx_t i = 0; i < root.names.size(); i++) {
		reorder_idx.push_back(i);
	}
	gatherer.GatherSetOpAliases(root.setop_type, root.names, child_statements, reorder_idx);
}

void Binder::BuildUnionByNameInfo(BoundSetOperationNode &result, FixedColumnRanges &ranges) {
	D_ASSERT(result.setop_type == SetOperationType::UNION_BY_NAME);
	auto node_name_maps = vector<identifier_map_t<ProjectionIndex>>::WithCapacity(result.bound_children.size());
	identifier_set_t global_name_set;

	// Build a name_map to use to check if a name exists
	// We throw a binder exception if two same name in the SELECT list
	D_ASSERT(result.names.empty());
	for (auto &child : result.bound_children) {
		auto &child_names = child.names;
		identifier_map_t<ProjectionIndex> node_name_map;
		for (idx_t i = 0; i < child_names.size(); ++i) {
			auto &col_name = child_names[i];
			if (node_name_map.find(col_name) != node_name_map.end()) {
				throw BinderException(
				    "UNION (ALL) BY NAME operation doesn't support duplicate names in the SELECT list - "
				    "the name %s occurs multiple times",
				    col_name);
			}
			if (global_name_set.find(col_name) == global_name_set.end()) {
				// column is not yet present in the result
				result.names.emplace_back(col_name);
				global_name_set.insert(col_name);
			}
			node_name_map[col_name] = ProjectionIndex(i);
		}
		node_name_maps.push_back(std::move(node_name_map));
	}

	idx_t new_size = result.names.size();
	bool need_reorder = false;

	// construct the return type of each of the columns
	auto mode = GetBindingMode();
	const bool extract_names = mode == BindingMode::EXTRACT_NAMES || mode == BindingMode::EXTRACT_QUALIFIED_NAMES;
	result.types.reserve(new_size);
	for (idx_t i = 0; i < new_size; ++i) {
		auto &col_name = result.names[i];
		LogicalType result_type(LogicalTypeId::INVALID);
		bool provisional = false;
		for (idx_t child_idx = 0; child_idx < result.bound_children.size(); ++child_idx) {
			auto &child = result.bound_children[child_idx];
			auto &child_types = child.types;
			auto &child_name_map = node_name_maps[child_idx];
			// check if the column exists in this child node
			auto entry = child_name_map.find(col_name);
			if (entry == child_name_map.end()) {
				need_reorder = true;
				// An unresolved name could contribute to an otherwise absent column.
				provisional |= child.has_unknown_column_count || !child.unknown_column_name_positions.empty();
			} else {
				auto col_idx_in_child = entry->second;
				if (extract_names) {
					const auto &unknown = child.unknown_column_name_positions;
					provisional |= child.fixed_column_ranges.GetColumn(child_types, col_idx_in_child).provisional ||
					               !IsFixedSetOpColumn(child, col_idx_in_child) ||
					               std::binary_search(unknown.begin(), unknown.end(), col_idx_in_child.GetIndex());
				}
				auto &child_col_type = child_types[col_idx_in_child];
				// the child exists in this node - compute the type
				if (result_type.id() == LogicalTypeId::INVALID) {
					result_type = child_col_type;
				} else {
					result_type = LogicalType::ForceMaxLogicalType(context, result_type, child_col_type);
				}
				if (i != col_idx_in_child) {
					// the column exists - but the children are out-of-order, so we need to re-order anyway
					need_reorder = true;
				}
			}
		}
		// compute the final type for each column
		if (!CanContainNulls()) {
			if (ExpressionBinder::ContainsNullType(result_type)) {
				result_type = ExpressionBinder::ExchangeNullType(result_type);
			}
		}
		if (extract_names) {
			ranges.columns.emplace_back(result_type, provisional);
		}
		result.types.push_back(std::move(result_type));
	}

	if (!need_reorder) {
		// if all columns in the children of the set-operations are identical we don't need to re-order at all
		// skip adding expressions entirely
		return;
	}
	// If reorder is required, generate the expressions for each node
	vector<vector<unique_ptr<Expression>>> reorder_expressions;
	reorder_expressions.resize(result.bound_children.size());
	for (auto &expressions : reorder_expressions) {
		expressions.reserve(new_size);
	}
	for (idx_t i = 0; i < new_size; ++i) {
		auto &col_name = result.names[i];
		for (idx_t child_idx = 0; child_idx < result.bound_children.size(); ++child_idx) {
			auto &child = result.bound_children[child_idx];
			auto &child_name_map = node_name_maps[child_idx];
			// check if the column exists in this child node
			auto entry = child_name_map.find(col_name);
			unique_ptr<Expression> expr;
			if (entry == child_name_map.end()) {
				// the column does not exist - push a `NULL`
				expr = make_uniq<BoundConstantExpression>(Value(result.types[i]));
			} else {
				// the column exists - reference it
				auto col_idx_in_child = entry->second;
				auto &child_col_type = child.types[col_idx_in_child];
				auto root_idx = child.plan->GetRootIndex();
				expr = make_uniq<BoundColumnRefExpression>(child_col_type, ColumnBinding(root_idx, col_idx_in_child));
			}
			reorder_expressions[child_idx].push_back(std::move(expr));
		}
	}
	// now push projections for each node
	for (idx_t child_idx = 0; child_idx < result.bound_children.size(); ++child_idx) {
		auto &child = result.bound_children[child_idx];
		auto &child_reorder_expressions = reorder_expressions[child_idx];
		// if we have re-order expressions push a projection
		auto child_types = vector<LogicalType>::WithCapacity(child_reorder_expressions.size());
		for (auto &expr : child_reorder_expressions) {
			child_types.push_back(expr->GetReturnType());
		}
		auto child_projection =
		    make_uniq<LogicalProjection>(GenerateTableIndex(), std::move(child_reorder_expressions));
		child_projection->children.push_back(std::move(child.plan));
		child.plan = std::move(child_projection);
		child.types = std::move(child_types);
	}
}

static void GatherSetOpBinders(vector<BoundStatement> &children, vector<shared_ptr<Binder>> &binders,
                               vector<reference<Binder>> &result) {
	for (auto &child_binder : binders) {
		result.push_back(*child_binder);
	}
	for (auto &child_node : children) {
		GatherSetOpBinders(child_node.extra_info.bound_children, child_node.extra_info.child_binders, result);
	}
}

// whether an ORDER BY expression of a set operation can be resolved against the select lists of its leaves
static bool SetOpProvidesOrderExpression(const ParsedExpression &expr, const QueryNode &node) {
	if (node.type == QueryNodeType::SET_OPERATION_NODE) {
		for (auto &child : node.Cast<SetOperationNode>().children) {
			if (SetOpProvidesOrderExpression(expr, *child)) {
				return true;
			}
		}
		return false;
	}
	if (node.type != QueryNodeType::SELECT_NODE) {
		return true;
	}
	for (auto &select_expr : node.Cast<SelectNode>().select_list) {
		if (select_expr->Equals(expr)) {
			return true;
		}
	}
	return false;
}

static bool OrderExpressionIsSimple(const ParsedExpression &expr) {
	switch (expr.GetExpressionClass()) {
	case ExpressionClass::COLUMN_REF:
	case ExpressionClass::POSITIONAL_REFERENCE:
	case ExpressionClass::CONSTANT:
	case ExpressionClass::PARAMETER:
	case ExpressionClass::STAR:
		return true;
	case ExpressionClass::COLLATE:
		return OrderExpressionIsSimple(expr.Cast<CollateExpression>().Child());
	default:
		return false;
	}
}

static bool HasStar(const ParsedExpression &expr) {
	bool has_star = false;
	ParsedExpressionIterator::VisitExpression<StarExpression>(expr, [&](const StarExpression &) { has_star = true; });
	return has_star;
}

// ORDER BY and LIMIT BY expressions over the columns of a set operation (e.g. "ORDER BY col IS NULL, col") and
// LIMIT BY * are evaluated over the result, by binding SELECT * FROM (set operation) ORDER BY ...
static bool SetOpModifiersNeedResult(const SetOperationNode &statement) {
	auto needs_result = [&](const ParsedExpression &expr) {
		// an expression that a child provides is still resolved against the select lists
		return !OrderExpressionIsSimple(expr) && !SetOpProvidesOrderExpression(expr, statement);
	};
	for (auto &modifier : statement.modifiers) {
		if (modifier->type == ResultModifierType::ORDER_MODIFIER) {
			for (auto &order : modifier->Cast<OrderModifier>().orders) {
				if (needs_result(*order.expression)) {
					return true;
				}
			}
		} else if (modifier->type == ResultModifierType::LIMIT_BY_MODIFIER) {
			for (auto &target : modifier->Cast<LimitByModifier>().targets) {
				if (HasStar(*target) || needs_result(*target)) {
					return true;
				}
			}
		}
	}
	return false;
}

// whether an expression only refers to columns of the result of the set operation, by their name
static bool OnlyResultColumns(const ParsedExpression &expr, const vector<Identifier> &names) {
	bool only_result_columns = true;
	ParsedExpressionIterator::VisitExpression<ColumnRefExpression>(expr, [&](const ColumnRefExpression &colref) {
		if (colref.IsQualified() || std::find(names.begin(), names.end(), colref.GetColumnName()) == names.end()) {
			only_result_columns = false;
		}
	});
	return only_result_columns;
}

// an expression that the set operation resolves to one of its columns becomes the position of that column, which
// means the same over the result of the set operation
static void ReplaceByPosition(OrderBinder &order_binder, const vector<Identifier> &names,
                              unique_ptr<ParsedExpression> &expr) {
	if (HasStar(*expr)) {
		// expands to the columns of the result
		return;
	}
	switch (expr->GetExpressionClass()) {
	case ExpressionClass::CONSTANT:
	case ExpressionClass::POSITIONAL_REFERENCE:
	case ExpressionClass::PARAMETER:
		return;
	case ExpressionClass::COLUMN_REF:
		break;
	case ExpressionClass::COLLATE: {
		// the collation applies to the position of its child
		auto &child = expr->Cast<CollateExpression>().ChildMutable();
		ReplaceByPosition(order_binder, names, child);
		if (child->GetExpressionClass() == ExpressionClass::POSITIONAL_REFERENCE || OnlyResultColumns(*child, names)) {
			return;
		}
		break;
	}
	default:
		if (OnlyResultColumns(*expr, names)) {
			// the names of the result come first, only an expression over the columns of a child is looked up
			return;
		}
		break;
	}
	auto index = order_binder.TryGetProjection(*expr);
	if (index.IsValid()) {
		expr = make_uniq<PositionalReferenceExpression>(index.GetIndex() + 1);
	}
}

// the ORDER BY and LIMIT clauses move to a SELECT * over the result, the caller sets its FROM clause
static unique_ptr<SelectNode> MoveSetOpModifiersToResult(OrderBinder &order_binder, const vector<Identifier> &names,
                                                         SetOperationNode &statement) {
	auto outer = make_uniq<SelectNode>();
	outer->select_list.push_back(make_uniq<StarExpression>());
	vector<unique_ptr<ResultModifier>> inner_modifiers;
	for (auto &modifier : statement.modifiers) {
		if (modifier->type == ResultModifierType::DISTINCT_MODIFIER) {
			inner_modifiers.push_back(std::move(modifier));
			continue;
		}
		if (modifier->type == ResultModifierType::ORDER_MODIFIER) {
			for (auto &order : modifier->Cast<OrderModifier>().orders) {
				ReplaceByPosition(order_binder, names, order.expression);
			}
		} else if (modifier->type == ResultModifierType::LIMIT_BY_MODIFIER) {
			for (auto &target : modifier->Cast<LimitByModifier>().targets) {
				ReplaceByPosition(order_binder, names, target);
			}
		}
		outer->modifiers.push_back(std::move(modifier));
	}
	statement.modifiers = std::move(inner_modifiers);
	return outer;
}

void Binder::CheckSetOperationColumnCount(const BoundStatement &left, const BoundStatement &right) {
	if (!left.has_unknown_column_count && !right.has_unknown_column_count && left.types.size() != right.types.size()) {
		throw BinderException("Set operations can only apply to expressions with the same number of result columns");
	}
}

//! Pick a shape for positional set operations after every operand has been bound.
bool Binder::BindPositionalSetOpTypes(BoundSetOperationNode &result, FixedColumnRanges &ranges) {
	optional_idx known_width_child;
	idx_t widest_child = 0;
	for (idx_t i = 0; i < result.bound_children.size(); i++) {
		auto &child = result.bound_children[i];
		if (child.has_unknown_column_count) {
			if (child.types.size() > result.bound_children[widest_child].types.size()) {
				widest_child = i;
			}
			continue;
		}
		if (!known_width_child.IsValid()) {
			known_width_child = i;
		} else {
			CheckSetOperationColumnCount(result.bound_children[known_width_child.GetIndex()], child);
		}
	}

	// An unknown operand does not constrain width. Its fixed columns can contribute types at known positions.
	auto &shape = result.bound_children[known_width_child.IsValid() ? known_width_child.GetIndex() : widest_child];
	auto result_columns = shape.types.size();
	const auto &first = result.bound_children.front();
	if (first.has_unknown_column_count) {
		result.names.reserve(result_columns);
		identifier_set_t fixed_names;
		vector<idx_t> placeholder_columns;
		for (idx_t i = 0; i < result_columns; i++) {
			auto child_column = PositionalSetOpColumn(first, i, result_columns);
			result.names.push_back(child_column == DConstants::INVALID_INDEX ? shape.names[i]
			                                                                 : first.names[child_column]);
			if (child_column == DConstants::INVALID_INDEX || !IsFixedSetOpColumn(first, child_column)) {
				placeholder_columns.push_back(i);
			} else {
				fixed_names.insert(result.names.back());
			}
		}
		// A placeholder must not take an anchored name when a parent deduplicates column names.
		for (auto column : placeholder_columns) {
			if (fixed_names.find(result.names[column]) == fixed_names.end()) {
				continue;
			}
			auto dummy_name = "__dummy_col" + to_string(column);
			while (std::find(result.names.begin(), result.names.end(), Identifier(dummy_name)) != result.names.end()) {
				dummy_name += "_";
			}
			result.names[column] = Identifier(dummy_name);
		}
	} else {
		result.names = first.names;
	}
	auto mode = GetBindingMode();
	const bool extract_names = mode == BindingMode::EXTRACT_NAMES || mode == BindingMode::EXTRACT_QUALIFIED_NAMES;
	result.types.reserve(result_columns);
	for (idx_t i = 0; i < result_columns; i++) {
		LogicalType type = LogicalType::SQLNULL;
		bool provisional = !known_width_child.IsValid();
		if (known_width_child.IsValid()) {
			bool has_type = false;
			for (auto &child : result.bound_children) {
				auto child_column = PositionalSetOpColumn(child, i, result_columns, true);
				if (child_column == DConstants::INVALID_INDEX || !IsFixedSetOpColumn(child, child_column)) {
					provisional = true;
					continue;
				}
				if (extract_names) {
					provisional |= child.fixed_column_ranges.GetColumn(child.types, child_column).provisional;
				}
				const auto &child_type = child.types[child_column];
				type = has_type ? LogicalType::ForceMaxLogicalType(context, type, child_type) : child_type;
				has_type = true;
			}
		}
		if (!CanContainNulls() && ExpressionBinder::ContainsNullType(type)) {
			type = ExpressionBinder::ExchangeNullType(type);
		}
		if (extract_names) {
			ranges.columns.emplace_back(type, provisional);
		}
		result.types.push_back(std::move(type));
	}
	return !known_width_child.IsValid();
}

BoundStatement Binder::BindNode(SetOperationNode &statement) {
	// looks at the select lists as they are written: binding the children qualifies their column names
	auto modifiers_need_result = SetOpModifiersNeedResult(statement);
	BoundSetOperationNode result;
	result.setop_type = statement.setop_type;
	result.setop_all = statement.setop_all;

	// first recursively visit the set operations
	// all children have an independent BindContext and Binder
	result.setop_index = GenerateTableIndex();
	if (statement.children.size() < 2) {
		throw InternalException("Set Operations must have at least 2 children");
	}
	if (statement.children.size() != 2 && statement.setop_type != SetOperationType::UNION &&
	    statement.setop_type != SetOperationType::UNION_BY_NAME) {
		throw InternalException("Set Operation type must have exactly 2 children - except for UNION/UNION_BY_NAME");
	}
	result.bound_children.reserve(statement.children.size());
	result.child_binders.reserve(statement.children.size());
	for (auto &child : statement.children) {
		auto child_binder = Binder::CreateBinder(context, this);
		child_binder->SetCanContainNulls(true);
		auto child_node = child_binder->BindNode(*child);
		MoveCorrelatedExpressions(*child_binder);
		result.bound_children.push_back(std::move(child_node));
		result.child_binders.push_back(std::move(child_binder));
	}

	BoundStatement result_statement;
	bool has_unknown_column_count = false;
	identifier_set_t known_by_name_columns;
	if (result.setop_type == SetOperationType::UNION_BY_NAME) {
		// Placeholder names can merge with other columns even when each operand has a fixed width.
		for (auto &child : result.bound_children) {
			has_unknown_column_count |= child.has_unknown_column_count || !child.unknown_column_name_positions.empty();
		}
		if (has_unknown_column_count) {
			for (const auto &child : result.bound_children) {
				const auto &unknown_names = child.unknown_column_name_positions;
				for (idx_t i = 0; i < child.names.size(); i++) {
					if (IsFixedSetOpColumn(child, i) &&
					    !std::binary_search(unknown_names.begin(), unknown_names.end(), i)) {
						known_by_name_columns.insert(child.names[i]);
					}
				}
			}
		}
		BuildUnionByNameInfo(result, result_statement.fixed_column_ranges);
	} else {
		has_unknown_column_count = BindPositionalSetOpTypes(result, result_statement.fixed_column_ranges);
	}

	if (!statement.setop_all) {
		statement.modifiers.insert(statement.modifiers.begin(), make_uniq<DistinctModifier>());
		if (statement.setop_type == SetOperationType::UNION ||
		    statement.setop_type == SetOperationType::UNION_BY_NAME) {
			result.setop_all = true;
		}
	}

	SelectBindState bind_state;
	bind_state.has_unknown_column_count = has_unknown_column_count;
	unique_ptr<SelectNode> result_select;
	if (!statement.modifiers.empty()) {
		// handle the ORDER BY/DISTINCT clauses
		vector<reference<Binder>> binders;
		GatherSetOpBinders(result.bound_children, result.child_binders, binders);
		GatherAliases(result, result.bound_children, bind_state);

		// now we perform the actual resolution of the ORDER BY/DISTINCT expressions
		OrderBinder order_binder(binders, bind_state);
		if (modifiers_need_result) {
			result_select = MoveSetOpModifiersToResult(order_binder, result.names, statement);
		}
		PrepareModifiers(order_binder, statement, result);
	}

	// finally bind the types of the ORDER/DISTINCT clause expressions
	BindModifiers(result, result.setop_index, result.names, result.types, bind_state);

	result_statement.types = result.types;
	result_statement.names = result.names;
	result_statement.plan = CreatePlan(result);
	result_statement.has_unknown_column_count = has_unknown_column_count;
	if (result.setop_type == SetOperationType::UNION_BY_NAME) {
		if (has_unknown_column_count) {
			// UNION BY NAME appends new columns after those of the first operand.
			const auto &first = result.bound_children.front();
			result_statement.fixed_column_ranges.prefix =
			    first.has_unknown_column_count ? first.fixed_column_ranges.prefix : first.names.size();
			for (idx_t i = 0; i < result_statement.names.size(); i++) {
				if (known_by_name_columns.find(result_statement.names[i]) == known_by_name_columns.end()) {
					result_statement.unknown_column_name_positions.push_back(i);
				}
			}
		}
	} else {
		const auto &first = result.bound_children.front();
		auto &unknown_names = result_statement.unknown_column_name_positions;
		if (has_unknown_column_count) {
			result_statement.fixed_column_ranges.prefix = first.fixed_column_ranges.prefix;
			result_statement.fixed_column_ranges.suffix = first.fixed_column_ranges.suffix;
		}
		if (first.has_unknown_column_count) {
			const auto result_width = result_statement.names.size();
			const auto &first_unknown_names = first.unknown_column_name_positions;
			for (idx_t i = 0; i < result_width; i++) {
				auto child_column = PositionalSetOpColumn(first, i, result_width);
				if (child_column == DConstants::INVALID_INDEX || !IsFixedSetOpColumn(first, child_column) ||
				    std::binary_search(first_unknown_names.begin(), first_unknown_names.end(), child_column)) {
					unknown_names.push_back(i);
				}
			}
		} else {
			unknown_names = first.unknown_column_name_positions;
		}
	}
	result_statement.extra_info.setop_type = statement.setop_type;
	result_statement.extra_info.bound_children = std::move(result.bound_children);
	result_statement.extra_info.child_binders = std::move(result.child_binders);
	if (!result_select) {
		return result_statement;
	}
	// bind SELECT * FROM (set operation) ORDER BY ... over the set operation that is already bound
	// the columns keep their names, a binding renames duplicates
	auto names = result_statement.names;
	auto result_binder = Binder::CreateBinder(context, this);
	result_binder->bind_context.AddGenericBinding(
	    result_statement.plan->GetRootIndex(), Identifier("unnamed_subquery"),
	    BindContext::AliasColumnNames(Identifier("unnamed_subquery"), names, vector<Identifier>()),
	    result_statement.types, result_statement.has_unknown_column_count,
	    result_statement.unknown_column_name_positions, result_statement.fixed_column_ranges);
	result_select->from_table = make_uniq<BoundRefWrapper>(std::move(result_statement), std::move(result_binder));
	auto bound_select = BindNode(*result_select);
	bound_select.names = std::move(names);
	return bound_select;
}

} // namespace duckdb
