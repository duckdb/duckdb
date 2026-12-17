#include "duckdb/planner/binder.hpp"
#include "duckdb/catalog/catalog_entry/scalar_macro_catalog_entry.hpp"
#include "duckdb/function/scalar_macro_function.hpp"
#include "duckdb/planner/table_binding.hpp"
#include "duckdb/parser/expression/star_expression.hpp"
#include "duckdb/parser/expression/constant_expression.hpp"
#include "duckdb/parser/expression/columnref_expression.hpp"
#include "duckdb/parser/expression/operator_expression.hpp"
#include "duckdb/planner/expression_binder/table_function_binder.hpp"
#include "duckdb/parser/parsed_expression_iterator.hpp"
#include "duckdb/execution/expression_executor.hpp"
#include "duckdb/function/aggregate/distributive_functions.hpp"
#include "duckdb/function/aggregate/distributive_function_utils.hpp"
#include "duckdb/function/function_binder.hpp"
#include "duckdb/function/scalar/regexp.hpp"
#include "duckdb/parser/expression/function_expression.hpp"
#include "duckdb/parser/expression/lambda_expression.hpp"
#include "duckdb/planner/expression_binder/base_select_binder.hpp"
#include "duckdb/planner/query_node/bound_select_node.hpp"
#include "duckdb/planner/operator/logical_projection.hpp"
#include "duckdb/planner/expression/bound_aggregate_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/parser/expression/case_expression.hpp"
#include "duckdb/parser/expression/conjunction_expression.hpp"
#include "duckdb/parser/expression/window_expression.hpp"
#include "duckdb/common/optional.hpp"

#include <algorithm>

namespace duckdb {

string GetColumnsStringValue(ParsedExpression &expr) {
	auto column_ref = Binder::GetResolvedColumnExpression(expr);
	if (column_ref) {
		return column_ref->Cast<ColumnRefExpression>().GetColumnName().GetIdentifierName();
	}
	return expr.ToString();
}

static const vector<FunctionArgument> &GetFunctionArguments(const ParsedExpression &expr) {
	if (expr.GetExpressionClass() == ExpressionClass::WINDOW) {
		return expr.Cast<WindowExpression>().GetArguments();
	}
	return expr.Cast<FunctionExpression>().GetArguments();
}

static vector<FunctionArgument> &GetFunctionArgumentsMutable(ParsedExpression &expr) {
	if (expr.GetExpressionClass() == ExpressionClass::WINDOW) {
		return expr.Cast<WindowExpression>().GetArgumentsMutable();
	}
	return expr.Cast<FunctionExpression>().GetArgumentsMutable();
}

static void FindColumnsRelation(const ParsedExpression &expr, optional<Identifier> &relation_name) {
	if (expr.GetExpressionClass() == ExpressionClass::STAR) {
		auto &star = expr.Cast<StarExpression>();
		if (star.IsColumns()) {
			throw BinderException("COLUMNS expression is not allowed inside another COLUMNS expression");
		}
		if (relation_name &&
		    (relation_name->IsSet() != star.RelationName().IsSet() || *relation_name != star.RelationName())) {
			if (!relation_name->IsSet() || !star.RelationName().IsSet()) {
				throw BinderException(expr, "COLUMNS cannot mix qualified and unqualified stars");
			}
			throw BinderException(expr, "COLUMNS cannot combine stars from different relations");
		}
		relation_name = star.RelationName();
		return;
	}
	ParsedExpressionIterator::EnumerateChildren(
	    expr, [&](const ParsedExpression &child) { FindColumnsRelation(child, relation_name); });
}

StarExpressionType Binder::FindStarExpression(unique_ptr<ParsedExpression> &expr, StarExpression **star, bool is_root,
                                              bool in_columns) {
	StarExpressionType has_star = StarExpressionType::NONE;
	if (expr->GetExpressionType() == ExpressionType::OPERATOR_UNPACK) {
		auto &operator_expr = expr->Cast<OperatorExpression>();
		auto res = FindStarExpression(operator_expr.GetChildrenMutable()[0], star, is_root, in_columns);
		if (res != StarExpressionType::STAR && res != StarExpressionType::COLUMNS) {
			throw BinderException(
			    "UNPACK can only be used in combination with a STAR (*) expression or COLUMNS expression");
		}
		return StarExpressionType::UNPACKED;
	}
	if (expr->GetExpressionClass() == ExpressionClass::STAR) {
		auto &current_star = expr->Cast<StarExpression>();
		if (StarExpression::IsStar(*expr)) {
			if (is_root) {
				D_ASSERT(!in_columns);
				// At the root level
				*star = &current_star;
				return StarExpressionType::STAR;
			}

			if (!in_columns) {
				// '*' can only appear inside COLUMNS or at the root level
				throw BinderException(
				    "STAR expression is only allowed as the root element of an expression. Use COLUMNS(*) instead.");
			}

			if (!current_star.ReplaceList().empty()) {
				// '*' inside COLUMNS can not have a REPLACE list
				throw BinderException(
				    "STAR expression with REPLACE list is only allowed as the root element of COLUMNS");
			}
			if (!current_star.RenameList().empty()) {
				// '*' inside COLUMNS can not have a REPLACE list
				throw BinderException(
				    "STAR expression with RENAME list is only allowed as the root element of COLUMNS");
			}

			// '*' expression inside a COLUMNS - convert to a constant list of strings (column names)
			vector<unique_ptr<ParsedExpression>> star_list;
			bind_context.GenerateAllColumnExpressions(current_star, star_list);

			vector<Value> values;
			values.reserve(star_list.size());
			for (auto &element : star_list) {
				values.emplace_back(GetColumnsStringValue(*element));
			}
			D_ASSERT(!values.empty());
			expr = ConstantExpression::FromValue(Value::LIST(LogicalType::VARCHAR, values));
			return StarExpressionType::STAR;
		}
		if (in_columns) {
			throw BinderException("COLUMNS expression is not allowed inside another COLUMNS expression");
		}
		in_columns = true;

		if (current_star.Expression()) {
			// Preserve the selection scope before inner stars become lists of unqualified names.
			optional<Identifier> relation_name;
			if (current_star.RelationName().IsSet()) {
				relation_name = current_star.RelationName();
			}
			FindColumnsRelation(*current_star.Expression(), relation_name);
			if (relation_name) {
				current_star.RelationNameMutable() = *relation_name;
			}
		}

		if (*star) {
			// we can have multiple
			if (!(*star)->Equals(current_star)) {
				throw BinderException(*expr,
				                      "Multiple different STAR/COLUMNS in the same expression are not supported");
			}
			return StarExpressionType::STAR;
		}
		*star = &current_star;
		has_star = StarExpressionType::STAR;
	}
	// the star of COUNT(tbl.*) is rewritten when the aggregate is bound
	optional_ptr<const ParsedExpression> count_star;
	if (IsQualifiedCountStar(*expr)) {
		count_star = &GetFunctionArguments(*expr)[0].GetExpression();
	}
	ParsedExpressionIterator::EnumerateChildren(*expr, [&](unique_ptr<ParsedExpression> &child_expr) {
		if (child_expr.get() == count_star.get()) {
			return;
		}
		auto res = FindStarExpression(child_expr, star, false, in_columns);
		if (res != StarExpressionType::NONE) {
			has_star = res;
		}
	});
	return has_star;
}

void Binder::ReplaceStarExpression(unique_ptr<ParsedExpression> &expr, unique_ptr<ParsedExpression> &replacement) {
	D_ASSERT(expr);
	if (StarExpression::IsColumns(*expr) || StarExpression::IsStar(*expr)) {
		D_ASSERT(replacement);
		auto alias = expr->GetAlias();
		expr = replacement->Copy();
		if (alias.IsSet()) {
			expr->SetAlias(std::move(alias));
		}
		return;
	}
	ParsedExpressionIterator::EnumerateChildren(
	    *expr, [&](unique_ptr<ParsedExpression> &child_expr) { ReplaceStarExpression(child_expr, replacement); });
}

static string ExpandColumnsAlias(const string &alias, const string &column_name, optional_ptr<duckdb_re2::RE2> regex,
                                 optional_ptr<bool> uses_column_name = nullptr) {
	string result;
	result.reserve(alias.size());
	for (idx_t c = 0; c < alias.size(); c++) {
		if (alias[c] == '\\') {
			c++;
			if (c >= alias.size()) {
				throw BinderException("Unterminated backslash in COLUMNS(*) \"%s\" alias. Backslashes must either be "
				                      "escaped or followed by a number",
				                      alias);
			}
			if (alias[c] == '\\') {
				result += "\\";
				continue;
			}
			if (alias[c] < '0' || alias[c] > '9') {
				throw BinderException("Invalid backslash code in COLUMNS(*) \"%s\" alias. Backslashes must either be "
				                      "escaped or followed by a number",
				                      alias);
			}
			if (uses_column_name) {
				*uses_column_name = true;
			}
			if (alias[c] == '0') {
				result += column_name;
			} else if (!regex) {
				throw BinderException(
				    "Only the backslash escape code \\0 can be used when no regex is supplied to COLUMNS(*)");
			} else {
				string extracted;
				RE2::Extract(column_name, *regex, "\\" + alias.substr(c, 1), &extracted);
				result += extracted;
			}
		} else {
			result += alias[c];
		}
	}
	return result;
}

string Binder::ReplaceColumnsAlias(const string &alias, const string &column_name,
                                   optional_ptr<duckdb_re2::RE2> regex) {
	return ExpandColumnsAlias(alias, column_name, regex);
}

void TryTransformStarLike(unique_ptr<ParsedExpression> &root) {
	// detect "* LIKE [literal]" and similar expressions
	bool inverse = root->GetExpressionType() == ExpressionType::OPERATOR_NOT;
	auto &expr = inverse ? root->Cast<OperatorExpression>().GetChildrenMutable()[0] : root;
	if (!expr) {
		return;
	}
	if (expr->GetExpressionClass() != ExpressionClass::FUNCTION) {
		return;
	}
	auto &function = expr->Cast<FunctionExpression>();
	if (function.GetArguments().size() < 2 || function.GetArguments().size() > 3) {
		return;
	}
	auto &left = function.GetArgumentsMutable()[0];
	// expression must have a star on the LHS, and a literal on the RHS
	if (left.GetExpression().GetExpressionClass() != ExpressionClass::STAR) {
		return;
	}
	auto &star = left.GetExpressionMutable()->Cast<StarExpression>();
	if (star.IsColumns()) {
		// COLUMNS(*) has different semantics
		return;
	}
	unordered_set<string> supported_ops {"~~",
	                                     "!~~",
	                                     "~~~",
	                                     "!~~~",
	                                     "~~*",
	                                     "!~~*",
	                                     "regexp_full_match",
	                                     "regexp_matches",
	                                     "not_like_escape",
	                                     "ilike_escape",
	                                     "not_ilike_escape",
	                                     "like_escape"};
	if (supported_ops.count(function.FunctionName().GetIdentifierName()) == 0) {
		// unsupported op for * expression
		throw BinderException(*root, "Function %s cannot be applied to a star expression", function.FunctionName());
	}
	auto &right = function.GetArgumentsMutable()[1];
	if (right.GetExpression().GetExpressionClass() != ExpressionClass::CONSTANT) {
		throw BinderException(*root, "Pattern applied to a star expression must be a constant");
	}
	if (!star.RenameList().empty()) {
		throw BinderException(*root, "Rename list cannot be combined with a filtering operation");
	}
	if (!star.ReplaceList().empty()) {
		throw BinderException(*root, "Replace list cannot be combined with a filtering operation");
	}
	auto original_alias = root->GetAlias();
	auto star_expr = std::move(left);
	unique_ptr<ParsedExpression> child_expr;
	if (!inverse && function.FunctionName() == "regexp_full_match" && function.GetArguments().size() == 2 &&
	    star.ExcludeList().empty()) {
		// * SIMILAR TO '[regex]' is equivalent to COLUMNS('^(?:[regex])$') - COLUMNS matches partially
		auto &pattern = right.GetExpression().Cast<ConstantExpression>();
		if (pattern.GetLiteral().kind == LiteralKind::STRING) {
			child_expr = ConstantExpression::String("^(?:" + pattern.GetLiteral().text + ")$");
		} else {
			auto prefix_children = vector<unique_ptr<ParsedExpression>>::WithCapacity(2);
			prefix_children.push_back(ConstantExpression::String("^(?:"));
			prefix_children.push_back(std::move(right.GetExpressionMutable()));
			auto anchored_children = vector<unique_ptr<ParsedExpression>>::WithCapacity(2);
			anchored_children.push_back(make_uniq<FunctionExpression>("||", std::move(prefix_children)));
			anchored_children.push_back(ConstantExpression::String(")$"));
			child_expr = make_uniq<FunctionExpression>("||", std::move(anchored_children));
		}
	} else {
		// for other expressions -> generate a columns expression
		// "* LIKE '%literal%'
		// -> COLUMNS(list_filter(*, x -> x LIKE '%literal%'))
		vector<string> named_parameters;
		named_parameters.push_back("__lambda_col");
		function.GetArgumentsMutable()[0] = FunctionArgument(make_uniq<ColumnRefExpression>("__lambda_col"));
		function.GetArgumentsMutable()[1] = std::move(right);

		unique_ptr<ParsedExpression> lambda_body = std::move(expr);
		if (inverse) {
			vector<unique_ptr<ParsedExpression>> root_children;
			root_children.push_back(std::move(lambda_body));
			lambda_body = make_uniq<OperatorExpression>(ExpressionType::OPERATOR_NOT, std::move(root_children));
		}
		auto lambda = make_uniq<LambdaExpression>(std::move(named_parameters), std::move(lambda_body));

		auto filter_children = vector<unique_ptr<ParsedExpression>>::WithCapacity(2);
		filter_children.push_back(std::move(star_expr.GetExpressionMutable()));
		filter_children.push_back(std::move(lambda));
		child_expr = make_uniq<FunctionExpression>("list_filter", std::move(filter_children));
	}

	auto columns_expr = make_uniq<StarExpression>(star.RelationName());
	columns_expr->IsColumnsMutable() = true;
	columns_expr->ExpressionMutable() = std::move(child_expr);
	columns_expr->SetAlias(std::move(original_alias));
	root = std::move(columns_expr);
}

optional_ptr<ParsedExpression> Binder::GetResolvedColumnExpression(ParsedExpression &root_expr) {
	optional_ptr<ParsedExpression> expr = &root_expr;
	while (expr) {
		if (expr->GetExpressionType() == ExpressionType::COLUMN_REF) {
			break;
		}
		if (expr->GetExpressionType() == ExpressionType::OPERATOR_COALESCE) {
			expr = expr->Cast<OperatorExpression>().GetChildrenMutable()[0].get();
		} else {
			// unknown expression
			return nullptr;
		}
	}
	return expr;
}

static bool IsQualifiedStar(const ParsedExpression &expr) {
	if (!StarExpression::IsStar(expr)) {
		return false;
	}
	auto &star = expr.Cast<StarExpression>();
	if (!star.RelationName().IsSet()) {
		return false;
	}
	if (!star.ExcludeList().empty()) {
		return false;
	}
	if (!star.ReplaceList().empty()) {
		return false;
	}
	if (!star.RenameList().empty()) {
		return false;
	}
	return true;
}

static bool IsCount(const Identifier &function_name, bool distinct) {
	return function_name == "count" && !distinct;
}

bool Binder::IsQualifiedCountStar(const ParsedExpression &expr) {
	switch (expr.GetExpressionClass()) {
	case ExpressionClass::FUNCTION: {
		auto &function = expr.Cast<FunctionExpression>();
		if (!IsCount(function.FunctionName(), function.Distinct())) {
			return false;
		}
		break;
	}
	case ExpressionClass::WINDOW: {
		auto &window = expr.Cast<WindowExpression>();
		if (!IsCount(window.FunctionName(), window.Distinct())) {
			return false;
		}
		break;
	}
	default:
		return false;
	}
	auto &arguments = GetFunctionArguments(expr);
	return arguments.size() == 1 && IsQualifiedStar(arguments[0].GetExpression());
}

static ColumnBinding BindRowPresence(Binder &binder, LogicalOperator &input) {
	// Append to an existing projection without changing its other column bindings.
	if (input.type == LogicalOperatorType::LOGICAL_PROJECTION) {
		auto &projection = input.Cast<LogicalProjection>();
		auto column = ColumnBinding::PushExpression(projection.expressions,
		                                            make_uniq<BoundConstantExpression>(Value::BOOLEAN(true)));
		return ColumnBinding(projection.table_index, column);
	}
	// Reserve a binding until all references to this input have been bound.
	return ColumnBinding(binder.GenerateTableIndex(), ProjectionIndex(0));
}

static unique_ptr<ParsedExpression> GetRowIdColumn(Binding &binding) {
	if (binding.GetBindingType() != BindingType::TABLE) {
		return nullptr;
	}
	auto &virtual_columns = binding.Cast<TableBinding>().virtual_columns;
	auto entry = virtual_columns.find(COLUMN_IDENTIFIER_ROW_ID);
	if (entry == virtual_columns.end()) {
		return nullptr;
	}
	column_t column_index;
	if (!binding.TryGetBindingIndex(entry->second.name, column_index) || column_index != COLUMN_IDENTIFIER_ROW_ID) {
		// the row id is shadowed by a regular column
		return nullptr;
	}
	return make_uniq<ColumnRefExpression>(entry->second.name, binding.GetBindingAlias());
}

//! Resolve an existing COUNT argument, or identify the join input that needs a row-presence column.
static unique_ptr<ParsedExpression> GetCountStarArgument(const StarExpression &star, BindContext &bind_context,
                                                         optional_ptr<LogicalOperator> &presence_input,
                                                         optional_ptr<Binding> &struct_relation) {
	if (bind_context.GetBindingsList().empty()) {
		// nothing to resolve the relation against (e.g. when verifying a macro definition)
		return nullptr;
	}
	ErrorData error;
	auto binding = bind_context.GetBinding(star.RelationName(), error);
	if (binding) {
		if (!binding->GetNullExtendedInput()) {
			return nullptr;
		}
		auto row_id = GetRowIdColumn(*binding);
		if (row_id) {
			// the row id is only NULL for NULL-extended rows
			return row_id;
		}
		presence_input = binding->GetNullExtendedInput();
		return nullptr;
	}
	// struct.*
	auto struct_binding = bind_context.GetMatchingBinding(star.RelationName(), star);
	if (!struct_binding) {
		error.Throw();
	}
	if (!struct_binding->GetNullExtendedInput()) {
		return nullptr;
	}
	struct_relation = struct_binding;
	// a NULL struct is still a row of the relation that holds the column, so count by that relation's marker
	auto row_id = GetRowIdColumn(*struct_binding);
	if (row_id) {
		return row_id;
	}
	presence_input = struct_binding->GetNullExtendedInput();
	return nullptr;
}

static unique_ptr<ParsedExpression> GetGroupedCountStarArgument(BindContext &context, const StarExpression &star) {
	auto grouped_star = star.Copy();
	vector<unique_ptr<ParsedExpression>> columns;
	context.GenerateAllColumnExpressions(grouped_star->Cast<StarExpression>(), columns);
	for (auto &column : columns) {
		column = make_uniq<OperatorExpression>(ExpressionType::OPERATOR_IS_NOT_NULL, std::move(column));
	}
	auto result = make_uniq<CaseExpression>();
	CaseCheck check;
	check.when_expr = make_uniq<ConjunctionExpression>(ExpressionType::CONJUNCTION_OR, std::move(columns));
	check.then_expr = ConstantExpression::FromValue(Value::BIGINT(1));
	result->CaseChecksMutable().push_back(std::move(check));
	result->ElseMutable() = ConstantExpression::FromValue(Value());
	return std::move(result);
}

//! A window over a grouped node reads the groups, and a group counts when it holds a row of the relation
static unique_ptr<ParsedExpression> GetGroupedStructCountStarArgument(unique_ptr<ParsedExpression> row_id) {
	vector<unique_ptr<ParsedExpression>> children;
	children.push_back(std::move(row_id));
	// the built-in aggregate, not a function of the search path with the same name
	QualifiedName max_name(Identifier::SystemCatalog(), Identifier::DefaultSchema(), Identifier(MaxFun::Name));
	return make_uniq<FunctionExpression>(max_name, std::move(children));
}

ColumnBinding BaseSelectBinder::BindRowPresenceColumn(LogicalOperator &input) {
	auto entry = node.row_presence.find(input);
	if (entry == node.row_presence.end()) {
		entry = node.row_presence.emplace(input, BindRowPresence(binder, input)).first;
	}
	return entry->second;
}

//! The row-presence marker aggregated over a group, for a window over a grouped node
unique_ptr<Expression> BaseSelectBinder::BindGroupedRowPresence(LogicalOperator &input) {
	vector<unique_ptr<Expression>> children;
	children.push_back(make_uniq<BoundColumnRefExpression>(LogicalType::BOOLEAN, BindRowPresenceColumn(input)));
	FunctionBinder function_binder(binder);
	auto aggregate = function_binder.BindAggregateFunction(MaxFunction::GetFunction(), std::move(children));
	auto entry = node.aggregate_map.find(*aggregate);
	ProjectionIndex aggregate_index;
	if (entry == node.aggregate_map.end()) {
		auto &aggregate_ref = *aggregate;
		aggregate_index = ColumnBinding::PushExpression(node.aggregates, std::move(aggregate));
		node.aggregate_map[aggregate_ref] = aggregate_index;
	} else {
		aggregate_index = entry->second;
	}
	return make_uniq<BoundColumnRefExpression>(LogicalType::BOOLEAN,
	                                           ColumnBinding(node.aggregate_index, aggregate_index));
}

//! COUNT(tbl.*) counts every row of tbl, except for the rows that an outer join NULL-extended
unique_ptr<ParsedExpression> BaseSelectBinder::TryRewriteQualifiedCountStar(const ParsedExpression &expr,
                                                                            unique_ptr<Expression> &presence) {
	if (!Binder::IsQualifiedCountStar(expr)) {
		return nullptr;
	}
	auto &star = GetFunctionArguments(expr)[0].GetExpression().Cast<StarExpression>();
	optional_ptr<LogicalOperator> input;
	optional_ptr<Binding> struct_relation;
	auto count_argument = GetCountStarArgument(star, binder.bind_context, input, struct_relation);
	const bool grouped_window = expr.GetExpressionClass() == ExpressionClass::WINDOW &&
	                            (!node.groups.group_expressions.empty() || !node.groups.grouping_sets.empty());
	if (grouped_window && struct_relation) {
		if (!count_argument) {
			// without a row id, the marker of the relation's rows tells the groups that hold one
			presence = BindGroupedRowPresence(*input);
			return nullptr;
		}
		count_argument = GetGroupedStructCountStarArgument(std::move(count_argument));
		input = nullptr;
	} else if (input && grouped_window) {
		// Use the grouping-set output as the window's argument.
		count_argument = GetGroupedCountStarArgument(binder.bind_context, star);
		input = nullptr;
	}
	if (input) {
		presence = make_uniq<BoundColumnRefExpression>(LogicalType::BOOLEAN, BindRowPresenceColumn(*input));
		return nullptr;
	}
	auto result = expr.Copy();
	if (!result->HasAlias()) {
		// the rewrite is an implementation detail - keep the original expression as the name
		result->SetAlias(Identifier(expr.ToString()));
	}
	auto &arguments = GetFunctionArgumentsMutable(*result);
	if (count_argument) {
		arguments[0] = FunctionArgument(std::move(count_argument));
	} else {
		arguments.clear();
	}
	return result;
}

// A scalar expression without nested macro dispatch uses the same parameters at every position.
static bool HasFixedMacroArguments(Binder &binder, const ParsedExpression &body) {
	switch (body.GetExpressionClass()) {
	case ExpressionClass::COLUMN_REF:
	case ExpressionClass::CONSTANT:
		return true;
	case ExpressionClass::FUNCTION: {
		auto &function = body.Cast<FunctionExpression>();
		EntryLookupInfo lookup(CatalogType::SCALAR_FUNCTION_ENTRY, function.GetQualifiedName(),
		                       QueryErrorContext(body.GetQueryLocation()));
		auto entry = binder.GetCatalogEntry(lookup, OnEntryNotFound::RETURN_NULL);
		if (!entry || entry->type != CatalogType::SCALAR_FUNCTION_ENTRY) {
			return false;
		}
		for (auto &arg : function.GetArguments()) {
			if (!HasFixedMacroArguments(binder, arg.GetExpression())) {
				return false;
			}
		}
		return true;
	}
	default:
		return false;
	}
}

// Only macro calls surrounding an unpack can select arguments by position or dispatch on their types.
static bool CanReplayUnpackedOnce(Binder &binder, const ParsedExpression &expr, bool inserting, bool &has_unpack) {
	if (StarExpression::IsColumnsUnpacked(expr)) {
		has_unpack = true;
		return true;
	}
	bool can_replay = true;
	bool child_has_unpack = false;
	ParsedExpressionIterator::EnumerateChildren(expr, [&](const ParsedExpression &child) {
		can_replay = can_replay && CanReplayUnpackedOnce(binder, child, inserting, child_has_unpack);
	});
	has_unpack |= child_has_unpack;
	const auto cls = expr.GetExpressionClass();
	if (!can_replay || !child_has_unpack || (cls != ExpressionClass::FUNCTION && cls != ExpressionClass::WINDOW)) {
		return can_replay;
	}
	auto &name = cls == ExpressionClass::WINDOW ? expr.Cast<WindowExpression>().GetQualifiedName()
	                                            : expr.Cast<FunctionExpression>().GetQualifiedName();
	EntryLookupInfo lookup(CatalogType::SCALAR_FUNCTION_ENTRY, name, QueryErrorContext(expr.GetQueryLocation()));
	auto entry = binder.GetCatalogEntry(lookup, OnEntryNotFound::RETURN_NULL);
	if (!entry || entry->type != CatalogType::MACRO_ENTRY) {
		return true;
	}
	for (auto &arg : GetFunctionArguments(expr)) {
		if (StarExpression::IsColumnsUnpacked(arg.GetExpression())) {
			// Do not change macro arity or assume that two positions use the same parameter.
			return false;
		}
	}
	if (inserting) {
		// There is only one possible insertion point, and the wrapper keeps its original arity.
		return true;
	}
	auto &macros = entry->Cast<ScalarMacroCatalogEntry>().macros;
	if (macros.size() != 1) {
		return false;
	}
	auto &body = macros.front()->Cast<ScalarMacroFunction>().expression;
	return HasFixedMacroArguments(binder, *body);
}

bool Binder::ExpandStarExpression(unique_ptr<ParsedExpression> expr,
                                  vector<unique_ptr<ParsedExpression>> &new_select_list,
                                  optional_ptr<const star_dependency_callback_t> collect_dependency,
                                  optional_ptr<vector<idx_t>> unknown_output_names,
                                  optional_ptr<FixedColumnRanges> fixed_column_ranges) {
	TryTransformStarLike(expr);

	StarExpression *star = nullptr;

	//! Check the current 'expr' to find out if it contains a star-expression
	//! that needs to be expanded
	auto star_type = FindStarExpression(expr, &star, true, false);
	if (star_type == StarExpressionType::NONE) {
		// no star expression: add it as-is
		D_ASSERT(!star);
		new_select_list.push_back(std::move(expr));
		return false;
	}
	D_ASSERT(star);
	vector<unique_ptr<ParsedExpression>> star_list;
	StarExpansionInfo expansion_info;
	auto has_unknown_column_count = bind_context.GenerateAllColumnExpressions(
	    *star, star_list,
	    unknown_output_names || fixed_column_ranges || star->Expression() || !star->ReplaceList().empty()
	        ? &expansion_info
	        : nullptr);
	auto bind_dependency = [&](unique_ptr<ParsedExpression> dependency) {
		if (collect_dependency) {
			(*collect_dependency)(std::move(dependency));
		} else {
			ExpressionBinder::BindForTableNames(*this, std::move(dependency));
		}
	};
	const auto direct_coalesce = [&](const ParsedExpression &candidate) {
		if (candidate.GetExpressionType() != ExpressionType::OPERATOR_COALESCE) {
			return false;
		}
		const auto &children = candidate.Cast<OperatorExpression>().GetChildren();
		return children.size() == 1 && StarExpression::IsColumnsUnpacked(*children.front()) &&
		       children.front()->Cast<OperatorExpression>().GetChildren().front().get() == star;
	};
	for (auto &replacement : expansion_info.unmatched_replacements) {
		// Bind copies in the original scope so macro substitution decides which arguments get bound.
		if (star_type != StarExpressionType::UNPACKED) {
			auto dependency = expr->Copy();
			ReplaceStarExpression(dependency, replacement);
			bind_dependency(std::move(dependency));
			continue;
		}
		const auto &positions = expansion_info.uncertain_replacement_positions;
		if (positions.empty() && !has_unknown_column_count) {
			continue;
		}
		if (direct_coalesce(*expr)) {
			// A direct COALESCE argument is bound at every position. Visit the dependency once.
			bind_dependency(replacement->Copy());
			continue;
		}
		bool has_unpack = false;
		const bool replay_once =
		    positions.size() != 1 && CanReplayUnpackedOnce(*this, *expr, positions.empty(), has_unpack);
		if (positions.empty() && replay_once) {
			// Aliases may cover every placeholder. Replay a possible extra column inside the original wrapper.
			const auto position = expansion_info.fixed_column_ranges.prefix;
			const auto offset = NumericCast<decltype(star_list)::difference_type>(position);
			star_list.insert(star_list.begin() + offset, ConstantExpression::Null());
			auto dependency = CreateUnpackedStarDependency(*expr, star_list, *star, position, replacement, true);
			star_list.erase(star_list.begin() + offset);
			if (dependency) {
				bind_dependency(std::move(dependency));
			}
			continue;
		}
		// Try the replacement in each uncertain slot without shifting the other arguments.
		for (auto position : positions) {
			auto dependency =
			    CreateUnpackedStarDependency(*expr, star_list, *star, position, replacement, has_unknown_column_count);
			if (dependency) {
				bind_dependency(std::move(dependency));
				if (replay_once) {
					break;
				}
			}
		}
	}

	auto set_filtered_columns = [&](vector<unique_ptr<ParsedExpression>> filtered) {
		auto &unknown_names = expansion_info.unknown_column_name_positions;
		if ((unknown_output_names && !unknown_names.empty()) || (fixed_column_ranges && has_unknown_column_count)) {
			vector<idx_t> filtered_unknown_names;
			FixedColumnRanges filtered_ranges;
			const auto &original_ranges = expansion_info.fixed_column_ranges;
			idx_t output_position = 0;
			for (idx_t i = 0; i < star_list.size(); i++) {
				// Filtering moves the retained columns out of the original list in order.
				if (!star_list[i]) {
					if (std::binary_search(unknown_names.begin(), unknown_names.end(), i)) {
						filtered_unknown_names.push_back(output_position);
					}
					filtered_ranges.prefix += i < original_ranges.prefix;
					filtered_ranges.suffix += i >= star_list.size() - original_ranges.suffix;
					output_position++;
				}
			}
			unknown_names = std::move(filtered_unknown_names);
			expansion_info.fixed_column_ranges = filtered_ranges;
		}
		star_list = std::move(filtered);
	};
	unique_ptr<duckdb_re2::RE2> regex;
	if (star->Expression()) {
		// COLUMNS with an expression
		// two options:
		// VARCHAR parameter <- this is a regular expression
		// LIST of VARCHAR parameters <- this is a set of columns
		TableFunctionBinder binder(*this, context);
		auto result = binder.Bind(*star->Expression());
		if (!result->IsFoldable()) {
			// cannot resolve parameters here
			if (result->HasParameter()) {
				throw ParameterNotResolvedException();
			} else {
				throw BinderException("Unsupported expression in COLUMNS");
			}
		}
		auto val = ExpressionExecutor::EvaluateScalar(context, *result);
		if (val.type().id() == LogicalTypeId::VARCHAR) {
			// regex
			if (val.IsNull()) {
				throw BinderException("COLUMNS does not support NULL as regex argument");
			}
			auto &regex_str = StringValue::Get(val);
			regex = make_uniq<duckdb_re2::RE2>(regex_str);
			if (!regex->error().empty()) {
				auto err = StringUtil::Format("Failed to compile regex \"%s\": %s", regex_str, regex->error());
				throw BinderException(*star, err);
			}
			vector<unique_ptr<ParsedExpression>> new_list;
			const auto &unknown_names = expansion_info.unknown_column_name_positions;
			if (!unknown_names.empty()) {
				auto &ranges = expansion_info.fixed_column_ranges;
				const auto prefix = unknown_names.front();
				const auto suffix = star_list.size() - unknown_names.back() - 1;
				ranges.prefix = has_unknown_column_count ? MinValue(ranges.prefix, prefix) : prefix;
				ranges.suffix = has_unknown_column_count ? MinValue(ranges.suffix, suffix) : suffix;
				has_unknown_column_count = true;
			}
			for (idx_t i = 0; i < star_list.size(); i++) {
				auto &expanded_expr = star_list[i];
				if (std::binary_search(unknown_names.begin(), unknown_names.end(), i)) {
					new_list.push_back(std::move(expanded_expr));
					continue;
				}
				auto child_expr = GetResolvedColumnExpression(*expanded_expr);
				if (!child_expr) {
					continue;
				}
				auto &colref = child_expr->Cast<ColumnRefExpression>();
				if (!RE2::PartialMatch(colref.GetColumnName().GetIdentifierName(), *regex)) {
					continue;
				}
				new_list.push_back(std::move(expanded_expr));
			}
			if (new_list.empty() && has_unknown_column_count) {
				// A column beyond the alias list may match the regex.
				new_list.push_back(ConstantExpression::Null());
				new_list.back()->SetProvisionalType(true);
				star_list = std::move(new_list);
				expansion_info.unknown_column_name_positions = {0};
				expansion_info.fixed_column_ranges = {};
			} else if (new_list.empty()) {
				vector<string> candidates;
				for (auto &expanded_expr : star_list) {
					auto child_expr = GetResolvedColumnExpression(*expanded_expr);
					if (!child_expr) {
						continue;
					}
					auto &colref = child_expr->Cast<ColumnRefExpression>();
					candidates.emplace_back(colref.GetColumnName());
				}
				string candidate_str;
				if (!candidates.empty()) {
					candidate_str = "\n" + StringUtil::CandidatesErrorMessage(candidates, regex_str, "Did you mean");
				}
				auto err =
				    StringUtil::Format("No matching columns found that match regex \"%s\"%s", regex_str, candidate_str);
				throw BinderException(*star, err);
			} else {
				set_filtered_columns(std::move(new_list));
			}
		} else if (val.type().id() == LogicalTypeId::LIST &&
		           ListType::GetChildType(val.type()).id() == LogicalTypeId::VARCHAR) {
			// list of varchar columns
			if (val.IsNull() || ListValue::GetChildren(val).empty()) {
				auto err =
				    StringUtil::Format("Star expression \"%s\" resulted in an empty set of columns", star->ToString());
				throw BinderException(*star, err);
			}
			auto &children = ListValue::GetChildren(val);
			vector<unique_ptr<ParsedExpression>> new_list;
			// scan the list for all selected columns and construct a lookup table
			case_insensitive_map_t<bool> selected_set;
			for (auto &child : children) {
				if (child.IsNull()) {
					throw BinderException(*star, "Columns expression does not support NULL input parameters");
				}
				selected_set.insert(make_pair(StringValue::Get(child), false));
			}
			// now check the list of all possible expressions and select which ones make it in
			for (auto &expr : star_list) {
				auto str = GetColumnsStringValue(*expr);
				auto entry = selected_set.find(str);
				if (entry != selected_set.end()) {
					new_list.push_back(std::move(expr));
					entry->second = true;
				}
			}
			// check if all expressions found a match
			for (auto &entry : selected_set) {
				if (!entry.second) {
					throw BinderException("Column \"%s\" was selected but was not found in the FROM clause",
					                      entry.first);
				}
			}
			set_filtered_columns(std::move(new_list));
		} else {
			throw BinderException(
			    *star, "COLUMNS expects either a VARCHAR argument (regex) or a LIST of VARCHAR (list of columns)");
		}
	}
	//! We make a copy because we will be replacing the original star
	//! If we have identical stars that also need to be replaced
	//! This causes a heap-use-after-free or other corruption if we don't make a copy to reference instead.
	auto copied_star_p = star->Copy();
	auto &copied_star = copied_star_p->Cast<StarExpression>();

	// now perform the replacement
	if (star_type == StarExpressionType::UNPACKED) {
		if (StarExpression::IsColumnsUnpacked(*expr)) {
			throw BinderException("*COLUMNS not allowed at the root level, use COLUMNS instead");
		}
		ReplaceUnpackedStarExpression(expr, star_list, copied_star, regex.get(), has_unknown_column_count);
		new_select_list.push_back(std::move(expr));
		return false;
	}
	for (idx_t i = 0; i < star_list.size(); i++) {
		auto new_expr = expr->Copy();
		ReplaceStarExpression(new_expr, star_list[i]);
		bool uses_column_name = !new_expr->HasAlias();
		if (StarExpression::IsColumns(copied_star)) {
			auto expr = GetResolvedColumnExpression(*star_list[i]);
			if (expr) {
				auto &colref = expr->Cast<ColumnRefExpression>();
				if (!new_expr->HasAlias()) {
					new_expr->SetAlias(colref.GetColumnName());
				} else {
					new_expr->SetAlias(Identifier(ExpandColumnsAlias(new_expr->GetAlias().GetIdentifierName(),
					                                                 colref.GetColumnName().GetIdentifierName(),
					                                                 regex.get(), &uses_column_name)));
				}
			}
		}
		const auto &unknown_names = expansion_info.unknown_column_name_positions;
		if (unknown_output_names && uses_column_name &&
		    std::binary_search(unknown_names.begin(), unknown_names.end(), i)) {
			unknown_output_names->push_back(new_select_list.size());
		}
		new_select_list.push_back(std::move(new_expr));
	}
	if (fixed_column_ranges && has_unknown_column_count) {
		*fixed_column_ranges = expansion_info.fixed_column_ranges;
	}
	return has_unknown_column_count;
}

bool Binder::ExpandStarExpressions(vector<unique_ptr<ParsedExpression>> &select_list,
                                   vector<unique_ptr<ParsedExpression>> &new_select_list,
                                   optional_ptr<vector<idx_t>> unknown_output_names,
                                   optional_ptr<FixedColumnRanges> fixed_column_ranges) {
	bool has_unknown_column_count = false;
	for (auto &select_element : select_list) {
		const auto start = new_select_list.size();
		FixedColumnRanges item_ranges;
		const bool variable_width =
		    ExpandStarExpression(std::move(select_element), new_select_list, nullptr, unknown_output_names,
		                         fixed_column_ranges ? &item_ranges : nullptr);
		if (fixed_column_ranges) {
			if (variable_width) {
				if (!has_unknown_column_count) {
					fixed_column_ranges->prefix = start + item_ranges.prefix;
				}
				fixed_column_ranges->suffix = item_ranges.suffix;
			} else if (has_unknown_column_count) {
				fixed_column_ranges->suffix += new_select_list.size() - start;
			}
		}
		has_unknown_column_count |= variable_width;
	}
	return has_unknown_column_count;
}

} // namespace duckdb
