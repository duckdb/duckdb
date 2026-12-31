#include "duckdb/storage/sorted/sort_key.hpp"

#include "duckdb/catalog/catalog.hpp"
#include "duckdb/common/exception/binder_exception.hpp"
#include "duckdb/common/set.hpp"
#include "duckdb/common/static_string_table.hpp"
#include "duckdb/common/types/decimal.hpp"
#include "duckdb/common/type_visitor.hpp"
#include "duckdb/common/value_operations/value_operations.hpp"
#include "duckdb/execution/expression_executor.hpp"
#include "duckdb/function/cast/cast_function_set.hpp"
#include "duckdb/parser/expression/collate_expression.hpp"
#include "duckdb/parser/expression/columnref_expression.hpp"
#include "duckdb/parser/expression/function_expression.hpp"
#include "duckdb/parser/expression_map.hpp"
#include "duckdb/parser/parsed_expression_iterator.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/bound_expression_sql_exporter.hpp"
#include "duckdb/planner/collation_binding.hpp"
#include "duckdb/planner/expression/bound_cast_expression.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/planner/expression_binder/relation_binder.hpp"
#include "duckdb/planner/expression_iterator.hpp"

#include <cmath>

namespace duckdb {

static bool HasUnsupportedSortKeyType(const LogicalType &type) {
	return TypeVisitor::Contains(type, [](const LogicalType &child) {
		switch (child.id()) {
		case LogicalTypeId::VARCHAR:
			return !CollationBinding::GetCanonicalCollation(StringType::GetCollation(child)).empty();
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

static void CheckSortFunction(const Identifier &name) {
	// clang-format off
	static constexpr const char *const SORT_FUNCTIONS[] = {
	    "+", "-", "*", "/", "//", "%", "mod", "if", "abs", "ceil", "ceiling", "floor", "round", "trunc", "sign",
	    "lower", "upper", "length", "char_length", "character_length", "octet_length", "substring", "substr",
	    "left", "right", "trim", "ltrim", "rtrim", "replace", "||", "concat", "concat_ws", "starts_with",
	    "ends_with", "contains", "md5",
	    "year", "month", "day", "dayofmonth", "quarter", "dayofweek", "weekday", "isodow", "dayofyear", "week",
	    "weekofyear", "isoyear", "yearweek", "hour", "minute", "second", "millisecond", "microsecond",
	    "epoch", "epoch_ms", "epoch_us", "epoch_ns", "date_part", "datepart", "date_trunc", "datetrunc",
	    "date_diff", "datediff", "date_sub", "datesub", "last_day", "make_date", "make_timestamp"
	};
	// clang-format on
	if (!StaticStringSet(SORT_FUNCTIONS).ContainsCaseInsensitive(name.GetIdentifierName())) {
		throw BinderException("Function %s is not supported in SORTED BY expressions", name);
	}
}

static bool IsSupportedSortExpressionType(const LogicalType &type) {
	if (type.HasAlias()) {
		return false;
	}
	if (type.IsNumeric()) {
		return true;
	}
	switch (type.id()) {
	case LogicalTypeId::VARCHAR:
		return !HasUnsupportedSortKeyType(type);
	case LogicalTypeId::SQLNULL:
	case LogicalTypeId::BOOLEAN:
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
	auto name = reference.GetColumnName();
	auto index = columns.GetColumnIndex(name);
	if (reference.IsQualified() || !index.IsValid()) {
		throw BinderException("SORTED BY requires unqualified physical column references");
	}
	auto &column = columns.GetColumn(index);
	if (column.Generated()) {
		throw BinderException("SORTED BY cannot reference generated column %s", column.Name());
	}
	if (HasUnsupportedSortKeyType(column.Type())) {
		throw BinderException("SORTED BY column %s uses an unsupported comparison type or collation: %s", column.Name(),
		                      column.Type().ToString());
	}
	return column;
}

static void ValidateSortExpression(const ColumnList &columns, const ParsedExpression &expression) {
	switch (expression.GetExpressionClass()) {
	case ExpressionClass::COLUMN_REF:
		ResolveSortColumn(columns, expression.Cast<ColumnRefExpression>());
		return;
	case ExpressionClass::CONSTANT:
	case ExpressionClass::CAST:
	case ExpressionClass::CASE:
	case ExpressionClass::COMPARISON:
	case ExpressionClass::CONJUNCTION:
	case ExpressionClass::BETWEEN:
	case ExpressionClass::OPERATOR:
		break;
	case ExpressionClass::FUNCTION:
		CheckSortFunction(expression.Cast<FunctionExpression>().FunctionName());
		break;
	default:
		throw BinderException("Unsupported SORTED BY expression");
	}
	ParsedExpressionIterator::EnumerateChildren(
	    expression, [&](const ParsedExpression &child) { ValidateSortExpression(columns, child); });
}

static void ValidateBoundExpression(ClientContext &context, const Expression &expression) {
	if (!IsSupportedSortExpressionType(expression.GetReturnType())) {
		throw BinderException("SORTED BY expressions require context-independent scalar values and binary comparison");
	}
	ExpressionIterator::EnumerateChildren(expression,
	                                      [&](const Expression &child) { ValidateBoundExpression(context, child); });
	if (BoundCastExpression::IsCast(expression)) {
		auto &cast = expression.Cast<BoundFunctionExpression>();
		if (CastFunctionSet::Get(context).CanOverrideDefaultCast(BoundCastExpression::SourceType(cast),
		                                                         cast.GetReturnType())) {
			throw BinderException("SORTED BY expressions cannot use custom casts");
		}
		return;
	}
	if (expression.GetExpressionType() != ExpressionType::BOUND_FUNCTION) {
		return;
	}
	auto &function = expression.Cast<BoundFunctionExpression>();
	auto &name = function.Function().GetName();
	CheckSortFunction(name);
	if (name == Identifier("/") || name == Identifier("//") || name == Identifier("%") || name == Identifier("mod")) {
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

static void NormalizeExportedKey(ExpressionBinder &binder, unique_ptr<ParsedExpression> &expression) {
	while (expression->GetExpressionClass() == ExpressionClass::COLLATE) {
		auto &collate = expression->Cast<CollateExpression>();
		if (!CollationBinding::GetCanonicalCollation(collate.Collation()).empty()) {
			throw BinderException("SORTED BY expression export requires binary comparison");
		}
		auto child = std::move(collate.ChildMutable());
		expression = std::move(child);
	}
	// Export makes implicit casts explicit. Check the depth the stored key will need when rebound.
	auto stack_checker = binder.StackCheck(*expression);
	for (auto &child : expression->ChildrenMutable()) {
		NormalizeExportedKey(binder, child);
	}
}

static shared_ptr<Binder> CreateSortKeyBinder(ClientContext &context, const ColumnList &columns,
                                              const DecimalWidthLimit &limit) {
	auto binder = Binder::CreateBinder(context);
	binder->SetDecimalWidthLimit(&limit);
	binder->SetCatalogLookupCallback([](CatalogEntry &entry) {
		if (entry.type == CatalogType::TYPE_ENTRY && entry.internal) {
			return;
		}
		// DuckDB's built-in IF expands to CASE before the bound expression is checked.
		const bool builtin_if = entry.type == CatalogType::MACRO_ENTRY && entry.name == Identifier("if");
		if ((!builtin_if && entry.type != CatalogType::SCALAR_FUNCTION_ENTRY) || !entry.internal ||
		    !entry.ParentCatalog().IsSystemCatalog()) {
			throw BinderException("SORTED BY requires a built-in function from the system catalog, got %s", entry.name);
		}
	});
	auto names = vector<Identifier>::WithCapacity(columns.PhysicalColumnCount());
	auto types = vector<LogicalType>::WithCapacity(columns.PhysicalColumnCount());
	for (auto &column : columns.Physical()) {
		names.push_back(column.Name());
		types.push_back(column.Type());
	}
	binder->bind_context.AddGenericBinding(TableIndex(0), Identifier("sorted"), names, types);
	return binder;
}

BoundSortKeys BindSortKeys(ClientContext &context, const ColumnList &columns,
                           const vector<unique_ptr<ParsedExpression>> &expressions, SortKeyBindMode mode) {
	if (expressions.empty()) {
		throw BinderException("SORTED BY requires at least one key");
	}
	BoundSortKeys result;
	set<column_t> dependencies;
	parsed_expression_set_t seen;
	// Rebinding a key must use the same decimal width regardless of the session setting.
	const auto decimal_limit = DecimalWidthLimit::FromSetting(nullptr);
	shared_ptr<Binder> binder;
	BoundExpressionSQLExportContext export_context;
	export_context.resolve_binding = [&](const ColumnBinding &binding) -> optional<ResolvedSQLColumnReference> {
		auto index = binding.column_index.GetIndex();
		if (binding.table_index != TableIndex(0) || index >= columns.PhysicalColumnCount()) {
			return nullopt;
		}
		auto &column = columns.GetColumn(PhysicalIndex(index));
		return ResolvedSQLColumnReference {{column.Name()}, column.Type()};
	};
	for (auto &expression : expressions) {
		unique_ptr<Expression> bound;
		unique_ptr<ParsedExpression> key;
		if (expression->GetExpressionClass() == ExpressionClass::COLUMN_REF) {
			auto &column = ResolveSortColumn(columns, expression->Cast<ColumnRefExpression>());
			auto index = column.Physical().index;
			dependencies.insert(index);
			bound = make_uniq<BoundReferenceExpression>(column.Type(), index);
			if (mode == SortKeyBindMode::DECLARE) {
				key = make_uniq<ColumnRefExpression>(column.Name());
			}
		} else {
			ValidateSortExpression(columns, *expression);
			if (!binder) {
				binder = CreateSortKeyBinder(context, columns, decimal_limit);
			}
			RelationBinder expression_binder(*binder, context, "SORTED BY");
			bound = expression_binder.Bind(*expression);
			if (binder->GetStatementProperties().always_require_rebind || bound->RequiresRebind() ||
			    !bound->IsConsistent()) {
				throw BinderException(
				    "SORTED BY expressions require context-independent scalar values and binary comparison");
			}
			ValidateBoundExpression(context, *bound);
			if (mode == SortKeyBindMode::DECLARE) {
				auto exported = BoundExpressionSQLExporter::Export(*bound, export_context);
				if (exported.HasError()) {
					throw BinderException("Cannot export SORTED BY expression: %s",
					                      exported.GetIssues().front().message);
				}
				key = std::move(exported.GetValue());
				NormalizeExportedKey(expression_binder, key);
			}

			// Export needs column names. Execution reads the corresponding physical columns from a chunk.
			bool has_column = false;
			bound = ExpressionIterator::PreorderReplace<BoundColumnRefExpression>(
			    std::move(bound), [&](const BoundColumnRefExpression &ref) {
				    auto index = ref.Binding().column_index.GetIndex();
				    has_column = true;
				    dependencies.insert(index);
				    return make_uniq<BoundReferenceExpression>(ref.GetReturnType(), index);
			    });
			if (!has_column) {
				throw BinderException("SORTED BY expressions must reference at least one physical column");
			}
		}
		auto &definition = key ? *key : *expression;
		if (!seen.insert(definition).second) {
			throw BinderException("SORTED BY key is specified more than once: %s", definition.ToString());
		}
		if (key) {
			result.expressions.push_back(std::move(key));
		}
		result.orders.emplace_back(OrderType::ASCENDING, OrderByNullType::NULLS_LAST, std::move(bound));
	}
	result.dependencies.assign(dependencies.begin(), dependencies.end());
	return result;
}

} // namespace duckdb
