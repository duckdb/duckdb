#include "duckdb/storage/sorted/sort_key.hpp"
#include "duckdb/function/cast/cast_function_set.hpp"

#include "duckdb/catalog/catalog.hpp"
#include "duckdb/common/exception/binder_exception.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/type_visitor.hpp"
#include "duckdb/common/unordered_set.hpp"
#include "duckdb/common/value_operations/value_operations.hpp"
#include "duckdb/execution/expression_executor.hpp"
#include "duckdb/main/settings.hpp"
#include "duckdb/parser/expression/collate_expression.hpp"
#include "duckdb/parser/expression/columnref_expression.hpp"
#include "duckdb/parser/expression/function_expression.hpp"
#include "duckdb/parser/parsed_expression_iterator.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/bound_expression_sql_exporter.hpp"
#include "duckdb/planner/expression/bound_cast_expression.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/planner/expression_binder/relation_binder.hpp"
#include "duckdb/planner/expression_iterator.hpp"

#include <cmath>

namespace duckdb {

static bool IsBinaryCollation(const string &collation) {
	return collation.empty() || StringUtil::CIEquals(collation, "binary") || StringUtil::CIEquals(collation, "c") ||
	       StringUtil::CIEquals(collation, "posix");
}

bool HasUnsupportedSortKeyType(const LogicalType &type) {
	return TypeVisitor::Contains(type, [](const LogicalType &child) {
		switch (child.id()) {
		case LogicalTypeId::VARCHAR:
			return !IsBinaryCollation(StringType::GetCollation(child));
		case LogicalTypeId::INTERVAL:
		case LogicalTypeId::TIME_TZ:
		case LogicalTypeId::BIT:
		case LogicalTypeId::VARIANT:
			return true;
		default:
			return false;
		}
	});
}

static bool IsAllowedSortFunctionName(const Identifier &name) {
	static const unordered_set<string> functions {"+",
	                                              "-",
	                                              "*",
	                                              "/",
	                                              "//",
	                                              "%",
	                                              "abs",
	                                              "ceil",
	                                              "ceiling",
	                                              "floor",
	                                              "round",
	                                              "trunc",
	                                              "sign",
	                                              "lower",
	                                              "upper",
	                                              "length",
	                                              "char_length",
	                                              "character_length",
	                                              "octet_length",
	                                              "substring",
	                                              "substr",
	                                              "left",
	                                              "right",
	                                              "trim",
	                                              "ltrim",
	                                              "rtrim",
	                                              "replace",
	                                              "concat",
	                                              "concat_ws",
	                                              "starts_with",
	                                              "ends_with",
	                                              "contains",
	                                              "md5",
	                                              "year",
	                                              "month",
	                                              "day",
	                                              "dayofmonth",
	                                              "quarter",
	                                              "dayofweek",
	                                              "weekday",
	                                              "isodow",
	                                              "dayofyear",
	                                              "week",
	                                              "weekofyear",
	                                              "isoyear",
	                                              "yearweek",
	                                              "hour",
	                                              "minute",
	                                              "second",
	                                              "millisecond",
	                                              "microsecond",
	                                              "epoch",
	                                              "epoch_ms",
	                                              "epoch_us",
	                                              "epoch_ns",
	                                              "date_part",
	                                              "datepart",
	                                              "date_trunc",
	                                              "datetrunc",
	                                              "date_diff",
	                                              "datediff",
	                                              "date_sub",
	                                              "datesub",
	                                              "last_day",
	                                              "make_date",
	                                              "make_timestamp"};
	return functions.count(StringUtil::Lower(name.GetIdentifierName())) != 0;
}

static bool IsSupportedSortExpressionType(const LogicalType &type) {
	if (type.HasAlias()) {
		return false;
	}
	if (type.IsNumeric()) {
		return true;
	}
	switch (type.id()) {
	case LogicalTypeId::SQLNULL:
	case LogicalTypeId::BOOLEAN:
	case LogicalTypeId::VARCHAR:
	case LogicalTypeId::DATE:
	case LogicalTypeId::TIME:
	case LogicalTypeId::TIMESTAMP:
	case LogicalTypeId::TIMESTAMP_SEC:
	case LogicalTypeId::TIMESTAMP_MS:
	case LogicalTypeId::TIMESTAMP_NS:
		return true;
	default:
		return false;
	}
}

static const ColumnDefinition &ResolveSortColumn(const ColumnList &columns, const ColumnRefExpression &reference) {
	if (reference.IsQualified() || !columns.ColumnExists(reference.GetColumnName())) {
		throw BinderException("SORTED BY requires unqualified physical column references");
	}
	auto &column = columns.GetColumn(reference.GetColumnName());
	if (column.Generated()) {
		throw BinderException("SORTED BY cannot reference generated column %s", column.Name());
	}
	if (HasUnsupportedSortKeyType(column.Type())) {
		throw BinderException("SORTED BY column %s uses an unsupported comparison type or collation: %s", column.Name(),
		                      column.Type().ToString());
	}
	return column;
}

static void ValidateSortExpression(const ColumnList &columns, const ParsedExpression &expression,
                                   unordered_set<column_t> &dependencies) {
	switch (expression.GetExpressionClass()) {
	case ExpressionClass::COLUMN_REF: {
		auto &column = ResolveSortColumn(columns, expression.Cast<ColumnRefExpression>());
		dependencies.insert(column.Physical().index);
		return;
	}
	case ExpressionClass::CONSTANT:
	case ExpressionClass::CAST:
	case ExpressionClass::CASE:
	case ExpressionClass::COMPARISON:
	case ExpressionClass::CONJUNCTION:
	case ExpressionClass::BETWEEN:
	case ExpressionClass::OPERATOR:
		break;
	case ExpressionClass::FUNCTION:
		if (IsAllowedSortFunctionName(expression.Cast<FunctionExpression>().FunctionName())) {
			break;
		}
		DUCKDB_EXPLICIT_FALLTHROUGH;
	default:
		throw BinderException(
		    "Unsupported SORTED BY expression; use physical columns and supported pure scalar functions");
	}
	ParsedExpressionIterator::EnumerateChildren(
	    expression, [&](const ParsedExpression &child) { ValidateSortExpression(columns, child, dependencies); });
}

static void ValidateBoundExpression(ClientContext &context, const Expression &expression) {
	if (!IsSupportedSortExpressionType(expression.GetReturnType()) ||
	    HasUnsupportedSortKeyType(expression.GetReturnType())) {
		throw BinderException("SORTED BY expressions require context-independent scalar values and binary comparison");
	}
	if (expression.GetReturnType().id() == LogicalTypeId::VARCHAR &&
	    !IsBinaryCollation(Settings::Get<DefaultCollationSetting>(context))) {
		throw BinderException("SORTED BY expressions containing VARCHAR require binary default_collation");
	}
	ExpressionIterator::EnumerateChildren(expression,
	                                      [&](const Expression &child) { ValidateBoundExpression(context, child); });
	if (expression.GetExpressionClass() != ExpressionClass::BOUND_FUNCTION || BoundCastExpression::IsCast(expression) ||
	    expression.GetExpressionType() != ExpressionType::BOUND_FUNCTION) {
		return;
	}
	auto &function = expression.Cast<BoundFunctionExpression>();
	auto &name = function.Function().GetName();
	if (!IsAllowedSortFunctionName(name)) {
		throw BinderException("Function %s is not supported in SORTED BY expressions", name);
	}
	if (name == Identifier("/") || name == Identifier("//") || name == Identifier("%")) {
		auto &children = function.GetChildren();
		if (children.size() != 2 || !children[1]->IsFoldable() || !children[1]->GetReturnType().IsNumeric()) {
			throw BinderException("SORTED BY division and modulo require a nonzero numeric constant divisor");
		}
		auto divisor = ExpressionExecutor::EvaluateScalar(context, *children[1]);
		if (divisor.IsNull() || ValueOperations::Equals(divisor, Value::Numeric(divisor.type(), int64_t(0))) ||
		    (divisor.type().id() == LogicalTypeId::FLOAT && !std::isfinite(divisor.GetValue<float>())) ||
		    (divisor.type().id() == LogicalTypeId::DOUBLE && !std::isfinite(divisor.GetValue<double>()))) {
			throw BinderException("SORTED BY division and modulo require a finite nonzero numeric constant divisor");
		}
	}
}

static void NormalizeCasts(unique_ptr<Expression> &expression) {
	ExpressionIterator::EnumerateChildren(*expression, [](unique_ptr<Expression> &child) { NormalizeCasts(child); });
	if (!BoundCastExpression::IsCast(*expression)) {
		return;
	}
	auto &cast = expression->Cast<BoundFunctionExpression>();
	auto child = BoundCastExpression::Child(cast).Copy();
	if (child->GetReturnType() == cast.GetReturnType()) {
		expression = std::move(child);
		return;
	}
	CastFunctionSet builtin_casts;
	auto input = GetCastFunctionInput::Default();
	auto builtin = builtin_casts.GetCastFunction(child->GetReturnType(), cast.GetReturnType(), input);
	if (!BoundCastExpression::GetBoundCast(cast).Equals(builtin)) {
		throw BinderException("SORTED BY expressions cannot use custom casts");
	}
	expression = BoundCastExpression::Create(std::move(child), cast.GetReturnType(), std::move(builtin),
	                                         BoundCastExpression::IsTryCast(cast));
}

static void StripExportedCollations(unique_ptr<ParsedExpression> &expression) {
	while (expression->GetExpressionClass() == ExpressionClass::COLLATE) {
		auto &collate = expression->Cast<CollateExpression>();
		if (!IsBinaryCollation(collate.Collation())) {
			throw BinderException("SORTED BY expression export requires binary comparison");
		}
		auto child = std::move(collate.ChildMutable());
		expression = std::move(child);
	}
	ParsedExpressionIterator::EnumerateChildren(
	    *expression, [](unique_ptr<ParsedExpression> &child) { StripExportedCollations(child); });
}

static void ResolveReferences(unique_ptr<Expression> &expression) {
	if (expression->GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
		auto &reference = expression->Cast<BoundColumnRefExpression>();
		expression =
		    make_uniq<BoundReferenceExpression>(reference.GetReturnType(), reference.Binding().column_index.GetIndex());
		return;
	}
	ExpressionIterator::EnumerateChildren(*expression, [](unique_ptr<Expression> &child) { ResolveReferences(child); });
}

BoundSortKeys BindSortKeys(ClientContext &context, const ColumnList &columns,
                           const vector<unique_ptr<ParsedExpression>> &expressions) {
	if (expressions.empty()) {
		throw BinderException("SORTED BY requires at least one key");
	}
	BoundSortKeys result;
	unordered_set<column_t> dependencies;
	unordered_set<string> seen;
	shared_ptr<Binder> binder;
	for (auto &expression : expressions) {
		unique_ptr<Expression> bound;
		string sql;
		if (expression->GetExpressionClass() == ExpressionClass::COLUMN_REF) {
			auto &column = ResolveSortColumn(columns, expression->Cast<ColumnRefExpression>());
			auto index = column.Physical().index;
			dependencies.insert(index);
			bound = make_uniq<BoundReferenceExpression>(column.Type(), index);
			sql = ColumnRefExpression(column.Name()).ToString();
		} else {
			if (!binder) {
				binder = Binder::CreateBinder(context);
				binder->SetCatalogLookupCallback([](CatalogEntry &entry) {
					if (entry.type == CatalogType::TYPE_ENTRY && entry.internal) {
						return;
					}
					if (entry.type != CatalogType::SCALAR_FUNCTION_ENTRY || !entry.internal ||
					    !entry.ParentCatalog().IsSystemCatalog()) {
						throw BinderException("SORTED BY expressions require scalar functions from the system catalog");
					}
				});
				vector<Identifier> names;
				vector<LogicalType> types;
				for (auto &column : columns.Physical()) {
					names.push_back(column.Name());
					types.push_back(column.Type());
				}
				binder->bind_context.AddGenericBinding(TableIndex(0), Identifier("sorted"), names, types);
			}
			unordered_set<column_t> expression_dependencies;
			ValidateSortExpression(columns, *expression, expression_dependencies);
			RelationBinder expression_binder(*binder, context, "SORTED BY");
			auto copy = expression->Copy();
			bound = expression_binder.Bind(copy);
			// IsConsistent already checks every descendant.
			if (binder->GetStatementProperties().always_require_rebind || !bound->IsConsistent()) {
				throw BinderException(
				    "SORTED BY expressions require context-independent scalar values and binary comparison");
			}
			ValidateBoundExpression(context, *bound);
			if (expression_dependencies.empty() || bound->IsFoldable()) {
				throw BinderException("SORTED BY expressions must reference at least one physical column");
			}
			BoundExpressionSQLExportContext export_context;
			export_context.resolve_binding = [&](const ColumnBinding &binding) -> optional<ResolvedSQLColumnReference> {
				auto index = binding.column_index.GetIndex();
				if (binding.table_index != TableIndex(0) || index >= columns.PhysicalColumnCount()) {
					return nullopt;
				}
				auto &column = columns.GetColumn(PhysicalIndex(index));
				return ResolvedSQLColumnReference {{column.Name()}, column.Type()};
			};
			auto exported = BoundExpressionSQLExporter::Export(*bound, export_context);
			if (exported.HasError()) {
				throw BinderException("SORTED BY expression cannot be stored in a reusable SQL form");
			}
			NormalizeCasts(bound);
			ResolveReferences(bound);
			StripExportedCollations(exported.GetValue());
			sql = exported.GetValue()->ToString();
			dependencies.insert(expression_dependencies.begin(), expression_dependencies.end());
		}
		if (!seen.insert(sql).second) {
			throw BinderException("SORTED BY key is specified more than once: %s", sql);
		}
		result.sql.push_back(std::move(sql));
		result.orders.emplace_back(OrderType::ASCENDING, OrderByNullType::NULLS_LAST, std::move(bound));
	}
	for (auto &column : columns.Physical()) {
		if (dependencies.count(column.Physical().index)) {
			result.dependencies.push_back(column.Physical().index);
		}
	}
	return result;
}

BoundSortKeys BindSortKeys(ClientContext &context, const ColumnList &columns, const vector<OrderByNode> &orders) {
	vector<unique_ptr<ParsedExpression>> expressions;
	for (auto &order : orders) {
		if (order.type != OrderType::ORDER_DEFAULT || order.null_order != OrderByNullType::ORDER_DEFAULT) {
			throw BinderException("SORTED BY order is fixed to ASC NULLS LAST; omit ordering modifiers");
		}
		expressions.push_back(order.expression->Copy());
	}
	return BindSortKeys(context, columns, expressions);
}

BoundSortKeys BindSortKeySQL(ClientContext &context, const ColumnList &columns, const vector<string> &expressions) {
	vector<unique_ptr<ParsedExpression>> parsed;
	auto parser = Parser::GetBuiltinParser();
	for (auto &sql : expressions) {
		auto keys = parser.ParseExpressionList(sql);
		if (keys.size() != 1) {
			throw BinderException("Each SORTED BY key must contain exactly one expression");
		}
		parsed.push_back(std::move(keys[0]));
	}
	auto result = BindSortKeys(context, columns, parsed);
	// Loading a rule validates it without rewriting its persisted SQL representation.
	result.sql = expressions;
	return result;
}

} // namespace duckdb
