#include "duckdb/parser/expression/columnref_expression.hpp"
#include "duckdb/parser/expression/constant_expression.hpp"
#include "duckdb/parser/expression_map.hpp"
#include "duckdb/parser/parsed_expression_iterator.hpp"
#include "duckdb/parser/expression/function_expression.hpp"
#include "duckdb/parser/expression/star_expression.hpp"
#include "duckdb/parser/expression/collate_expression.hpp"
#include "duckdb/parser/expression/positional_reference_expression.hpp"
#include "duckdb/parser/query_node/select_node.hpp"
#include "duckdb/parser/query_node/set_operation_node.hpp"
#include "duckdb/parser/tableref/bound_ref_wrapper.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/column_qualifier.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression_binder/order_binder.hpp"
#include "duckdb/planner/query_node/bound_select_node.hpp"
#include "duckdb/planner/query_node/bound_set_operation_node.hpp"
#include "duckdb/planner/expression_binder/select_bind_state.hpp"
#include "duckdb/planner/operator/logical_projection.hpp"
#include "duckdb/common/enum_util.hpp"
#include "duckdb/planner/expression_binder.hpp"
#include "duckdb/planner/expression_binder/where_binder.hpp"
#include "duckdb/common/error_data.hpp"

namespace duckdb {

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
			GatherAliases(child, reorder_idx);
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

void Binder::BuildUnionByNameInfo(BoundSetOperationNode &result) {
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
	result.types.reserve(new_size);
	for (idx_t i = 0; i < new_size; ++i) {
		auto &col_name = result.names[i];
		LogicalType result_type(LogicalTypeId::INVALID);
		for (idx_t child_idx = 0; child_idx < result.bound_children.size(); ++child_idx) {
			auto &child_types = result.bound_children[child_idx].types;
			auto &child_name_map = node_name_maps[child_idx];
			// check if the column exists in this child node
			auto entry = child_name_map.find(col_name);
			if (entry == child_name_map.end()) {
				need_reorder = true;
			} else {
				auto col_idx_in_child = entry->second;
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

// whether a select list contains an expression, regardless of the tables its columns are qualified with: "t.b + 1"
// provides "b + 1". A struct field "s.b" also counts as "b", which only keeps the column of the later leaf
static bool SelectListProvidesExpression(const ParsedExpression &expr,
                                         const vector<unique_ptr<ParsedExpression>> &select_list) {
	for (auto &select_expr : select_list) {
		auto unqualified = select_expr->Copy();
		ParsedExpressionIterator::VisitExpressionMutable<ColumnRefExpression>(
		    *unqualified, [&](ColumnRefExpression &colref) {
			    auto column_name = colref.GetColumnName();
			    colref.ColumnNamesMutable() = {std::move(column_name)};
		    });
		if (unqualified->Equals(expr)) {
			return true;
		}
	}
	return false;
}

// whether a leaf that names the result selects an expression: the first leaf, or any leaf of a UNION BY NAME
static bool NamingLeafProvidesOrderExpression(const ParsedExpression &expr, const QueryNode &node) {
	if (node.type == QueryNodeType::SELECT_NODE) {
		return SelectListProvidesExpression(expr, node.Cast<SelectNode>().select_list);
	}
	if (node.type != QueryNodeType::SET_OPERATION_NODE) {
		return true;
	}
	auto &setop = node.Cast<SetOperationNode>();
	for (auto &child : setop.children) {
		if (NamingLeafProvidesOrderExpression(expr, *child)) {
			return true;
		}
		if (setop.setop_type != SetOperationType::UNION_BY_NAME) {
			break;
		}
	}
	return false;
}

static bool ContainsExpression(const vector<unique_ptr<ParsedExpression>> &list, const ParsedExpression &expr) {
	for (auto &entry : list) {
		if (entry->Equals(expr)) {
			return true;
		}
	}
	return false;
}

// whether a bound leaf selects an expression when the leaf itself qualifies the column names
static bool LeafProvidesExpression(Binder &leaf_binder, const ParsedExpression &expr,
                                   const vector<unique_ptr<ParsedExpression>> &select_list) {
	auto leaf_expr = expr.Copy();
	try {
		ExpressionBinder::QualifyColumnNames(leaf_binder, leaf_expr);
	} catch (const BinderException &) {
		// a column name is ambiguous in this leaf: the ORDER BY does not have to be valid there
		return false;
	}
	return ContainsExpression(select_list, *leaf_expr);
}

// the same for the select lists after binding, which has expanded e.g. "COLUMNS('b') + 1" and has qualified the column
// names. Qualifying can replace a column by an expression (a generated column, the column of a FULL JOIN ... USING), so
// the ORDER BY expression is also compared as the OrderBinder qualifies it, and as the leaf itself qualifies it
static bool NamingLeafProvidesOrderExpression(const ParsedExpression &expr, const ParsedExpression &qualified_expr,
                                              SetOperationType setop_type, const vector<BoundStatement> &children,
                                              const vector<shared_ptr<Binder>> &binders) {
	for (idx_t i = 0; i < children.size(); i++) {
		auto &info = children[i].extra_info;
		if (info.setop_type != SetOperationType::NONE) {
			if (NamingLeafProvidesOrderExpression(expr, qualified_expr, info.setop_type, info.bound_children,
			                                      info.child_binders)) {
				return true;
			}
		} else if (ContainsExpression(info.original_expressions, qualified_expr) ||
		           SelectListProvidesExpression(expr, info.original_expressions) ||
		           LeafProvidesExpression(*binders[i], expr, info.original_expressions)) {
			return true;
		}
		if (setop_type != SetOperationType::UNION_BY_NAME) {
			break;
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

// how the ORDER BY and LIMIT BY expressions of a set operation are resolved, decided on the select lists as written
struct SetOpModifierResolution {
	// some expression is evaluated over the result, by binding SELECT * FROM (set operation) ORDER BY ...
	bool needs_result = false;
	// expressions that a leaf that names the result selects, or that cannot be evaluated over the result: they stay
	// that column when the modifiers move to the result
	vector<reference<const ParsedExpression>> by_position;
	// expressions that only a later leaf selects: evaluated over the result if they can be, else they stay that column
	vector<reference<const ParsedExpression>> later_leaf_matches;
	// expressions that only a later leaf selects and that are evaluated over the result
	vector<reference<const ParsedExpression>> over_result;
};

static bool Contains(const vector<reference<const ParsedExpression>> &list, const ParsedExpression &expr) {
	for (auto &entry : list) {
		if (&entry.get() == &expr) {
			return true;
		}
	}
	return false;
}

// ORDER BY and LIMIT BY expressions over the columns of a set operation (e.g. "ORDER BY col IS NULL, col") and
// LIMIT BY * are evaluated over the result
static SetOpModifierResolution ResolveSetOpModifiers(const SetOperationNode &statement) {
	SetOpModifierResolution resolution;
	auto classify = [&](const ParsedExpression &expr) {
		if (OrderExpressionIsSimple(expr)) {
			return;
		}
		if (!SetOpProvidesOrderExpression(expr, statement)) {
			resolution.needs_result = true;
		} else if (NamingLeafProvidesOrderExpression(expr, statement)) {
			resolution.by_position.push_back(expr);
		} else {
			resolution.later_leaf_matches.push_back(expr);
		}
	};
	for (auto &modifier : statement.modifiers) {
		if (modifier->type == ResultModifierType::ORDER_MODIFIER) {
			for (auto &order : modifier->Cast<OrderModifier>().orders) {
				classify(*order.expression);
			}
		} else if (modifier->type == ResultModifierType::LIMIT_BY_MODIFIER) {
			for (auto &target : modifier->Cast<LimitByModifier>().targets) {
				if (HasStar(*target)) {
					resolution.needs_result = true;
				} else {
					classify(*target);
				}
			}
		}
	}
	return resolution;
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

// whether an expression consists only of columns, constants and built-in operators: binding it has no side effects,
// while binding a function can already evaluate it, and binding a macro can bind any query
static bool HasOnlyBuiltInOperators(Binder &binder, const ParsedExpression &expr) {
	switch (expr.GetExpressionClass()) {
	case ExpressionClass::COLUMN_REF:
	case ExpressionClass::CONSTANT:
		return true;
	case ExpressionClass::COMPARISON:
	case ExpressionClass::CONJUNCTION:
	case ExpressionClass::BETWEEN:
		break;
	case ExpressionClass::OPERATOR:
		switch (expr.GetExpressionType()) {
		case ExpressionType::OPERATOR_NOT:
		case ExpressionType::OPERATOR_IS_NULL:
		case ExpressionType::OPERATOR_IS_NOT_NULL:
		case ExpressionType::COMPARE_IN:
		case ExpressionType::COMPARE_NOT_IN:
			break;
		default:
			// the others are functions, or bind as one
			return false;
		}
		break;
	case ExpressionClass::FUNCTION: {
		auto &function = expr.Cast<FunctionExpression>();
		if (!function.IsOperator()) {
			return false;
		}
		// a macro can have the name of an operator
		unique_ptr<FunctionExpression> qualified;
		auto entry = ColumnQualifier(binder, nullptr).QualifyFunction(function, qualified);
		if (!entry || qualified || entry->type != CatalogType::SCALAR_FUNCTION_ENTRY || !entry->internal) {
			return false;
		}
		break;
	}
	default:
		return false;
	}
	bool result = true;
	ParsedExpressionIterator::EnumerateChildren(
	    expr, [&](const ParsedExpression &child) { result = result && HasOnlyBuiltInOperators(binder, child); });
	return result;
}

// whether an expression that only a later leaf selects is evaluated over the result of the set operation: it reads
// columns of the result and nothing else, applies only built-in operators to them, and binds with their types
bool Binder::SetOpExpressionBindsOverResult(const vector<Identifier> &names, const vector<LogicalType> &types,
                                            const ParsedExpression &expr) {
	bool has_column = false;
	ParsedExpressionIterator::VisitExpression<ColumnRefExpression>(
	    expr, [&](const ColumnRefExpression &colref) { has_column = true; });
	if (!has_column || !OnlyResultColumns(expr, names)) {
		return false;
	}
	// what this binder binds is discarded: without a parent it shares no state with the binders of the statement, but
	// it finds the same functions
	auto trial = Binder::CreateBinder(context);
	trial->entry_retriever.Inherit(entry_retriever);
	trial->entry_retriever.SetCallback(nullptr);
	trial->InheritScopedMacros(*this);
	trial->macro_binding = macro_binding;
	trial->lambda_bindings = lambda_bindings;
	if (!HasOnlyBuiltInOperators(*trial, expr)) {
		return false;
	}
	Identifier alias("unnamed_subquery");
	auto column_names = BindContext::AliasColumnNames(alias, names, vector<Identifier>());
	trial->bind_context.AddGenericBinding(trial->GenerateTableIndex(), alias, column_names, types);
	try {
		auto copy = expr.Copy();
		ExpressionBinder::QualifyColumnNames(*trial, copy);
		WhereBinder row_binder(*trial, context);
		return !row_binder.Bind(*copy, 0).HasError();
	} catch (const std::exception &ex) {
		// e.g. an operator that rejects the types of the result
		ErrorData error(ex);
		switch (error.Type()) {
		case ExceptionType::FATAL:
		case ExceptionType::INTERNAL:
		case ExceptionType::INTERRUPT:
		case ExceptionType::OUT_OF_MEMORY:
		case ExceptionType::PARAMETER_NOT_RESOLVED:
			// says nothing about the expression
			throw;
		default:
			return false;
		}
	}
}

// an expression that the set operation resolves to one of its columns becomes the position of that column, which
// means the same over the result of the set operation
static void ReplaceByPosition(OrderBinder &order_binder, const vector<Identifier> &names,
                              const SetOpModifierResolution &resolution, unique_ptr<ParsedExpression> &expr) {
	if (Contains(resolution.over_result, *expr)) {
		return;
	}
	if (Contains(resolution.by_position, *expr)) {
		// a leaf selects it: an ambiguous position over the columns of the result is evaluated over the result
		if (OnlyResultColumns(*expr, names) && order_binder.ProjectionIsAmbiguous(*expr)) {
			return;
		}
		auto index = order_binder.TryGetProjection(*expr);
		if (index.IsValid()) {
			expr = make_uniq<PositionalReferenceExpression>(index.GetIndex() + 1);
		}
		return;
	}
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
		ReplaceByPosition(order_binder, names, resolution, child);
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
                                                         const SetOpModifierResolution &resolution,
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
				ReplaceByPosition(order_binder, names, resolution, order.expression);
			}
		} else if (modifier->type == ResultModifierType::LIMIT_BY_MODIFIER) {
			for (auto &target : modifier->Cast<LimitByModifier>().targets) {
				ReplaceByPosition(order_binder, names, resolution, target);
			}
		}
		outer->modifiers.push_back(std::move(modifier));
	}
	statement.modifiers = std::move(inner_modifiers);
	return outer;
}

// extracting the table names binds every column as NULL, which can reject the other modifiers over the result: an
// expression over the result names no table, so any column of the result can stand in for it
static void ReplaceOverResultByColumn(const SetOpModifierResolution &resolution, SetOperationNode &statement) {
	auto replace = [&](unique_ptr<ParsedExpression> &expr) {
		if (Contains(resolution.over_result, *expr)) {
			expr = make_uniq<PositionalReferenceExpression>(1ULL);
		}
	};
	for (auto &modifier : statement.modifiers) {
		if (modifier->type == ResultModifierType::ORDER_MODIFIER) {
			for (auto &order : modifier->Cast<OrderModifier>().orders) {
				replace(order.expression);
			}
		} else if (modifier->type == ResultModifierType::LIMIT_BY_MODIFIER) {
			for (auto &target : modifier->Cast<LimitByModifier>().targets) {
				replace(target);
			}
		}
	}
}

BoundStatement Binder::BindNode(SetOperationNode &statement) {
	// looks at the select lists as they are written: binding the children qualifies their column names
	auto resolution = ResolveSetOpModifiers(statement);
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

	if (result.setop_type == SetOperationType::UNION_BY_NAME) {
		// UNION BY NAME - merge the columns from all sides
		BuildUnionByNameInfo(result);
	} else {
		// UNION ALL BY POSITION - the columns of both sides must match exactly
		result.names = result.bound_children[0].names;
		auto result_columns = result.bound_children[0].types.size();
		for (idx_t i = 1; i < result.bound_children.size(); ++i) {
			if (result.bound_children[i].types.size() != result_columns) {
				throw BinderException("Set operations can only apply to expressions with the "
				                      "same number of result columns");
			}
		}

		// figure out the types of the setop result by picking the max of both
		result.types.reserve(result_columns);
		for (idx_t i = 0; i < result_columns; i++) {
			auto result_type = result.bound_children[0].types[i];
			for (idx_t child_idx = 1; child_idx < result.bound_children.size(); ++child_idx) {
				auto &child_types = result.bound_children[child_idx].types;
				result_type = LogicalType::ForceMaxLogicalType(context, result_type, child_types[i]);
			}
			if (!CanContainNulls()) {
				if (ExpressionBinder::ContainsNullType(result_type)) {
					result_type = ExpressionBinder::ExchangeNullType(result_type);
				}
			}
			result.types.push_back(std::move(result_type));
		}
	}

	if (!statement.setop_all) {
		statement.modifiers.insert(statement.modifiers.begin(), make_uniq<DistinctModifier>());
		if (statement.setop_type == SetOperationType::UNION ||
		    statement.setop_type == SetOperationType::UNION_BY_NAME) {
			result.setop_all = true;
		}
	}

	// a set operation around this one only sees the select lists of the leaves if the modifiers move to the result just
	// because of an expression that a later leaf selects
	const bool hides_leaves = resolution.needs_result;
	if (hides_leaves) {
		// the modifiers move to the result regardless: every expression is resolved over the result as before
		resolution.by_position.clear();
		resolution.later_leaf_matches.clear();
	}
	// the result names come from the leaves that name the result, so an expression over them that only another leaf
	// selects means its value over the result, if it can be computed there
	vector<reference<Binder>> leaf_binders;
	if (!resolution.later_leaf_matches.empty()) {
		GatherSetOpBinders(result.bound_children, result.child_binders, leaf_binders);
	}
	for (auto &expr : resolution.later_leaf_matches) {
		auto qualified_expr = expr.get().Copy();
		for (auto &binder : leaf_binders) {
			ExpressionBinder::QualifyColumnNames(binder.get(), qualified_expr);
		}
		if (!NamingLeafProvidesOrderExpression(expr.get(), *qualified_expr, result.setop_type, result.bound_children,
		                                       result.child_binders) &&
		    SetOpExpressionBindsOverResult(result.names, result.types, expr.get())) {
			resolution.over_result.push_back(expr);
		} else {
			resolution.by_position.push_back(expr);
		}
	}
	if (!resolution.over_result.empty()) {
		auto mode = GetBindingMode();
		if (mode == BindingMode::EXTRACT_NAMES || mode == BindingMode::EXTRACT_QUALIFIED_NAMES) {
			ReplaceOverResultByColumn(resolution, statement);
		} else {
			resolution.needs_result = true;
		}
	}

	SelectBindState bind_state;
	unique_ptr<SelectNode> result_select;
	if (!statement.modifiers.empty()) {
		// handle the ORDER BY/DISTINCT clauses
		vector<reference<Binder>> binders;
		GatherSetOpBinders(result.bound_children, result.child_binders, binders);
		GatherAliases(result, result.bound_children, bind_state);

		// now we perform the actual resolution of the ORDER BY/DISTINCT expressions
		OrderBinder order_binder(binders, bind_state);
		if (resolution.needs_result) {
			result_select = MoveSetOpModifiersToResult(order_binder, result.names, resolution, statement);
		}
		PrepareModifiers(order_binder, statement, result);
	}

	// finally bind the types of the ORDER/DISTINCT clause expressions
	BindModifiers(result, result.setop_index, result.names, result.types, bind_state);

	BoundStatement result_statement;
	result_statement.types = result.types;
	result_statement.names = result.names;
	result_statement.plan = CreatePlan(result);
	result_statement.extra_info.setop_type = statement.setop_type;
	result_statement.extra_info.bound_children = std::move(result.bound_children);
	result_statement.extra_info.child_binders = std::move(result.child_binders);
	if (!result_select) {
		return result_statement;
	}
	// bind SELECT * FROM (set operation) ORDER BY ... over the set operation that is already bound
	// the columns keep their names, a binding renames duplicates
	auto names = result_statement.names;
	auto extra_info = std::move(result_statement.extra_info);
	auto result_binder = Binder::CreateBinder(context, this);
	result_binder->bind_context.AddGenericBinding(
	    result_statement.plan->GetRootIndex(), Identifier("unnamed_subquery"),
	    BindContext::AliasColumnNames(Identifier("unnamed_subquery"), names, vector<Identifier>()),
	    result_statement.types);
	result_select->from_table = make_uniq<BoundRefWrapper>(std::move(result_statement), std::move(result_binder));
	if (hides_leaves) {
		auto bound_select = BindNode(*result_select);
		bound_select.names = std::move(names);
		return bound_select;
	}
	auto select_binder = Binder::CreateBinder(context, this);
	select_binder->SetCanContainNulls(CanContainNulls());
	auto bound_select = select_binder->BindNode(*result_select);
	MoveCorrelatedExpressions(*select_binder);
	bound_select.names = std::move(names);
	bound_select.extra_info = std::move(extra_info);
	return bound_select;
}

} // namespace duckdb
