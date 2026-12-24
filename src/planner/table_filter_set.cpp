#include "duckdb/planner/table_filter_set.hpp"
#include "duckdb/common/enum_util.hpp"
#include "duckdb/common/numeric_utils.hpp"
#include <algorithm>
#include "duckdb/planner/filter/constant_filter_combiner.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"
#include "duckdb/planner/filter/conjunction_filter.hpp"
#include "duckdb/planner/filter/constant_filter.hpp"
#include "duckdb/planner/filter/dynamic_filter.hpp"
#include "duckdb/planner/filter/in_filter.hpp"
#include "duckdb/planner/filter/null_filter.hpp"
#include "duckdb/planner/filter/optional_filter.hpp"
#include "duckdb/planner/filter/struct_filter.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_comparison_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/expression/bound_operator_expression.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/planner/expression/bound_conjunction_expression.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/planner/filter/table_filter_functions.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/serializer/serialized_table_filters.hpp"
#include "duckdb/function/scalar/struct_utils.hpp"
#include "duckdb/planner/operator/logical_get.hpp"

namespace duckdb {

static unique_ptr<TableFilter> SerializeExpressionToLegacyFilter(const Expression &expr);

static ExpressionType FlipComparisonType(ExpressionType type) {
	switch (type) {
	case ExpressionType::COMPARE_LESSTHAN:
		return ExpressionType::COMPARE_GREATERTHAN;
	case ExpressionType::COMPARE_LESSTHANOREQUALTO:
		return ExpressionType::COMPARE_GREATERTHANOREQUALTO;
	case ExpressionType::COMPARE_GREATERTHAN:
		return ExpressionType::COMPARE_LESSTHAN;
	case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
		return ExpressionType::COMPARE_LESSTHANOREQUALTO;
	default:
		return type;
	}
}

static bool TryExtractLegacySubject(const Expression &expr, vector<StructExtractPathEntry> &struct_path) {
	return ExpressionFilter::IsSimpleFilterColumnRef(PeelStructExtractPath(expr, struct_path));
}

static unique_ptr<TableFilter> WrapStructFilterPath(unique_ptr<TableFilter> filter,
                                                    const vector<StructExtractPathEntry> &struct_path) {
	for (auto it = struct_path.rbegin(); it != struct_path.rend(); ++it) {
		filter = make_uniq<LegacyStructFilter>(it->child_idx, it->child_name, std::move(filter));
	}
	return filter;
}

static void NormalizeLegacyExpression(unique_ptr<Expression> &expr) {
	expr = ExpressionIterator::PreorderReplace(std::move(expr), [](const Expression &child) -> unique_ptr<Expression> {
		switch (child.GetExpressionClass()) {
		case ExpressionClass::BOUND_COLUMN_REF:
			return make_uniq<BoundReferenceExpression>(child.GetAlias(), child.GetReturnType(), 0ULL);
		case ExpressionClass::BOUND_REF:
			return child.Cast<BoundReferenceExpression>().WithIndex(0);
		default:
			return nullptr;
		}
	});
}

static unique_ptr<TableFilter> TrySerializeComparisonToLegacyFilter(const BoundFunctionExpression &comparison) {
	auto comparison_type = comparison.GetExpressionType();
	auto &left = BoundComparisonExpression::Left(comparison);
	auto &right = BoundComparisonExpression::Right(comparison);
	bool lhs_constant = left.GetExpressionClass() == ExpressionClass::BOUND_CONSTANT;
	bool rhs_constant = right.GetExpressionClass() == ExpressionClass::BOUND_CONSTANT;
	if (!lhs_constant && !rhs_constant) {
		return nullptr;
	}
	auto &subject = rhs_constant ? left : right;
	auto &constant_expr = rhs_constant ? right : left;
	const auto &constant = constant_expr.Cast<BoundConstantExpression>().GetValue();
	if (!rhs_constant) {
		comparison_type = FlipComparisonType(comparison_type);
	}

	vector<StructExtractPathEntry> struct_path;
	if (!TryExtractLegacySubject(subject, struct_path)) {
		return nullptr;
	}
	if (constant.IsNull()) {
		switch (comparison_type) {
		case ExpressionType::COMPARE_DISTINCT_FROM:
			return WrapStructFilterPath(make_uniq<LegacyIsNotNullFilter>(), struct_path);
		case ExpressionType::COMPARE_NOT_DISTINCT_FROM:
			return WrapStructFilterPath(make_uniq<LegacyIsNullFilter>(), struct_path);
		default:
			return nullptr;
		}
	}
	if (!ConstantFilterCombiner::IsSupportedComparison(comparison_type)) {
		return nullptr;
	}
	return WrapStructFilterPath(make_uniq<LegacyConstantFilter>(comparison_type, constant), struct_path);
}

static unique_ptr<TableFilter> TrySerializeOperatorToLegacyFilter(const BoundOperatorExpression &op) {
	switch (op.GetExpressionType()) {
	case ExpressionType::OPERATOR_IS_NULL:
	case ExpressionType::OPERATOR_IS_NOT_NULL: {
		if (op.GetChildren().size() != 1) {
			return nullptr;
		}
		vector<StructExtractPathEntry> struct_path;
		if (!TryExtractLegacySubject(*op.GetChildren()[0], struct_path)) {
			return nullptr;
		}
		if (op.GetExpressionType() == ExpressionType::OPERATOR_IS_NULL) {
			return WrapStructFilterPath(make_uniq<LegacyIsNullFilter>(), struct_path);
		}
		return WrapStructFilterPath(make_uniq<LegacyIsNotNullFilter>(), struct_path);
	}
	case ExpressionType::COMPARE_IN: {
		if (op.GetChildren().empty()) {
			return nullptr;
		}
		vector<StructExtractPathEntry> struct_path;
		if (!TryExtractLegacySubject(*op.GetChildren()[0], struct_path)) {
			return nullptr;
		}
		vector<Value> values;
		values.reserve(op.GetChildren().size() - 1);
		for (idx_t i = 1; i < op.GetChildren().size(); i++) {
			if (op.GetChildren()[i]->GetExpressionClass() != ExpressionClass::BOUND_CONSTANT) {
				return nullptr;
			}
			auto value = op.GetChildren()[i]->Cast<BoundConstantExpression>().GetValue();
			if (value.IsNull()) {
				return nullptr;
			}
			values.push_back(std::move(value));
		}
		if (values.empty()) {
			return nullptr;
		}
		return WrapStructFilterPath(make_uniq<LegacyInFilter>(std::move(values)), struct_path);
	}
	default:
		return nullptr;
	}
}
static unique_ptr<TableFilter> SerializeOptionalChild(const optional_ptr<const Expression> child_expr) {
	if (!child_expr) {
		return nullptr;
	}
	return SerializeExpressionToLegacyFilter(*child_expr);
}

static unique_ptr<TableFilter> SerializeInternalFunctionToLegacyFilter(const BoundFunctionExpression &func_expr) {
	auto &func_name = func_expr.Function().GetName();
	if (ExpressionFilter::IsRootOptionalExpression(func_expr)) {
		auto child_filter = SerializeOptionalChild(ExpressionFilter::GetOptionalFilterChild(func_expr));
		return make_uniq<LegacyOptionalFilter>(std::move(child_filter));
	}
	if (func_name == DynamicFilterScalarFun::NAME) {
		if (!func_expr.BindInfo()) {
			return make_uniq<LegacyDynamicFilter>();
		}
		if (func_expr.GetChildren().size() != 1 ||
		    func_expr.GetChildren()[0]->GetExpressionType() != ExpressionType::BOUND_REF) {
			// the dynamic filter is evaluated on top of a reconstructed expression (e.g. a cast chain
			// over the raw scan column) - the legacy format cannot represent this, so drop the filter
			// (the optional wrapper degrades to a no-op)
			return nullptr;
		}
		auto &data = func_expr.BindInfo()->Cast<DynamicFilterFunctionData>();
		return make_uniq<LegacyDynamicFilter>(data.filter_data);
	}
	if (func_name == BloomFilterScalarFun::NAME || func_name == PrefixRangeScalarFun::NAME) {
		return make_uniq<LegacyOptionalFilter>();
	}
	throw SerializationException("Unsupported internal tablefilter function %s during serialization", func_name);
}

static unique_ptr<TableFilter> SerializeConjunctionToLegacyFilter(const BoundConjunctionExpression &conjunction) {
	unique_ptr<LegacyConjunctionFilter> result;
	if (conjunction.GetExpressionType() == ExpressionType::CONJUNCTION_AND) {
		result = make_uniq<LegacyConjunctionAndFilter>();
	} else if (conjunction.GetExpressionType() == ExpressionType::CONJUNCTION_OR) {
		result = make_uniq<LegacyConjunctionOrFilter>();
	} else {
		throw SerializationException("Unsupported conjunction type %s during table-filter serialization",
		                             EnumUtil::ToString(conjunction.GetExpressionType()));
	}
	for (auto &child : conjunction.GetChildren()) {
		auto child_filter = SerializeExpressionToLegacyFilter(*child);
		if (!child_filter) {
			return nullptr;
		}
		result->child_filters.push_back(std::move(child_filter));
	}
	return std::move(result);
}

static unique_ptr<TableFilter> SerializeExpressionToLegacyFilter(const Expression &expr) {
	if (expr.GetExpressionClass() == ExpressionClass::BOUND_CONJUNCTION) {
		return SerializeConjunctionToLegacyFilter(expr.Cast<BoundConjunctionExpression>());
	}
	if (BoundComparisonExpression::IsComparison(expr.GetExpressionType())) {
		auto result = TrySerializeComparisonToLegacyFilter(expr.Cast<BoundFunctionExpression>());
		if (result) {
			return result;
		}
	}
	if (expr.GetExpressionClass() == ExpressionClass::BOUND_OPERATOR) {
		auto result = TrySerializeOperatorToLegacyFilter(expr.Cast<BoundOperatorExpression>());
		if (result) {
			return result;
		}
	}
	if (expr.GetExpressionClass() == ExpressionClass::BOUND_FUNCTION) {
		auto &func = expr.Cast<BoundFunctionExpression>();
		if (TableFilterFunctions::IsTableFilterFunction(func.Function())) {
			return SerializeInternalFunctionToLegacyFilter(func);
		}
	}
	if (ExpressionFilter::ContainsInternalTableFilterFunction(expr)) {
		return nullptr;
	}
	auto normalized_expr = expr.Copy();
	NormalizeLegacyExpression(normalized_expr);
	return make_uniq<ExpressionFilter>(std::move(normalized_expr));
}

TableFilterSet::TableFilterSet(TableFilterSet &&other) noexcept {
	*this = std::move(other);
}

TableFilterSet &TableFilterSet::operator=(TableFilterSet &&other) noexcept {
	if (this != &other) {
		filters = std::move(other.filters);
		column_filter_count = other.column_filter_count;
		other.ClearFilters();
	}
	return *this;
}

TableFilterSet::ConstTableFilterIteratorEntry::ConstTableFilterIteratorEntry(
    vector<unique_ptr<TableFilter>>::const_iterator it)
    : iterator(it) {
}

ProjectionIndex TableFilterSet::ConstTableFilterIteratorEntry::GetIndex() const {
	return (*iterator)->column_indexes[0];
}

const TableFilter &TableFilterSet::ConstTableFilterIteratorEntry::Filter() const {
	return **iterator;
}

TableFilterSet::TableFilterIteratorEntry::TableFilterIteratorEntry(vector<unique_ptr<TableFilter>>::iterator it)
    : iterator(it) {
}

ProjectionIndex TableFilterSet::TableFilterIteratorEntry::GetIndex() const {
	if (taken_index.IsValid()) {
		return taken_index;
	}
	return (*iterator)->column_indexes[0];
}

TableFilter &TableFilterSet::TableFilterIteratorEntry::Filter() {
	return **iterator;
}

const TableFilter &TableFilterSet::TableFilterIteratorEntry::Filter() const {
	return **iterator;
}

unique_ptr<TableFilter> TableFilterSet::TableFilterIteratorEntry::TakeFilter() {
	taken_index = GetIndex();
	return std::move(*iterator);
}

bool TableFilterSet::HasFilters() const {
	return !filters.empty();
}

bool TableFilterSet::CanReorder() const {
	for (const auto &filter : filters) {
		if (!filter->Cast<ExpressionFilter>().CanReorder()) {
			return false;
		}
	}
	return true;
}

idx_t TableFilterSet::ColumnFilterCount() const {
	return column_filter_count;
}
bool TableFilterSet::HasMultiColumnFilters() const {
	return filters.size() > column_filter_count;
}

idx_t TableFilterSet::FindColumnFilter(ProjectionIndex column) const {
	auto end =
	    filters.begin() + UnsafeNumericCast<vector<unique_ptr<TableFilter>>::difference_type>(column_filter_count);
	auto entry =
	    std::lower_bound(filters.begin(), end, column, [](const unique_ptr<TableFilter> &filter, ProjectionIndex col) {
		    return filter->column_indexes[0] < col;
	    });
	return NumericCast<idx_t>(entry - filters.begin());
}

bool TableFilterSet::HasFilter(ProjectionIndex col_idx) const {
	return col_idx.IsValid() && TryGetFilterByColumnIndex(col_idx) != nullptr;
}

const TableFilter &TableFilterSet::GetFilterByColumnIndex(ProjectionIndex col_idx) const {
	auto filter = TryGetFilterByColumnIndex(col_idx);
	if (!filter) {
		throw InternalException("Table filter set does not have a filter for column idx %d", col_idx);
	}
	return *filter;
}

optional_ptr<const TableFilter> TableFilterSet::TryGetFilterByColumnIndex(ProjectionIndex col_idx) const {
	if (!col_idx.IsValid()) {
		throw InternalException("TableFilterSet::TryGetFilterByColumnIndex called with invalid column index");
	}
	auto index = FindColumnFilter(col_idx);
	if (index == column_filter_count || filters[index]->column_indexes[0] != col_idx) {
		return nullptr;
	}
	return *filters[index];
}

TableFilter &TableFilterSet::GetFilterByColumnIndexMutable(ProjectionIndex col_idx) {
	auto filter = TryGetFilterByColumnIndexMutable(col_idx);
	if (!filter) {
		throw InternalException("Table filter set does not have a filter for column idx %d", col_idx);
	}
	return *filter;
}

optional_ptr<TableFilter> TableFilterSet::TryGetFilterByColumnIndexMutable(ProjectionIndex col_idx) {
	auto index = FindColumnFilter(col_idx);
	if (index == column_filter_count || filters[index]->column_indexes[0] != col_idx) {
		return nullptr;
	}
	return *filters[index];
}

void TableFilterSet::RemoveFilterByColumnIndex(ProjectionIndex col_idx) {
	auto index = FindColumnFilter(col_idx);
	if (index < column_filter_count && filters[index]->column_indexes[0] == col_idx) {
		filters.erase_at(index);
		column_filter_count--;
	}
}

void TableFilterSet::SetFilterByColumnIndex(ProjectionIndex col_idx, unique_ptr<TableFilter> filter) {
	if (!filter || filter->column_indexes.size() > 1) {
		throw InternalException("Cannot set a multi-column filter as a single-column filter");
	}
	if (!col_idx.IsValid()) {
		throw InternalException("Cannot set a filter over an invalid ProjectionIndex");
	}
	filter->column_indexes.assign(1, col_idx);
	SetColumnFilter(FindColumnFilter(col_idx), std::move(filter));
}

void TableFilterSet::SetColumnFilter(idx_t index, unique_ptr<TableFilter> filter) {
	D_ASSERT(filter && filter->column_indexes.size() == 1);
	D_ASSERT(index <= column_filter_count);
	auto column = filter->column_indexes[0];
	if (index < column_filter_count && filters[index]->column_indexes[0] == column) {
		filters[index] = std::move(filter);
	} else {
		filters.insert(filters.begin() + UnsafeNumericCast<vector<unique_ptr<TableFilter>>::difference_type>(index),
		               std::move(filter));
		column_filter_count++;
	}
}

void TableFilterSet::ClearFilters() {
	filters.clear();
	column_filter_count = 0;
}

bool TableFilterSet::Equals(TableFilterSet &other) {
	if (filters.size() != other.filters.size()) {
		return false;
	}
	for (idx_t i = 0; i < filters.size(); i++) {
		if (!filters[i]->Cast<ExpressionFilter>().Equals(other.filters[i]->Cast<ExpressionFilter>())) {
			return false;
		}
	}
	return true;
}

bool TableFilterSet::Equals(TableFilterSet *left, TableFilterSet *right) {
	if (left == right) {
		return true;
	}
	if (!left || !right) {
		return false;
	}
	return left->Equals(*right);
}

unique_ptr<TableFilterSet> TableFilterSet::Copy() const {
	return CopyInternal(false);
}

unique_ptr<TableFilterSet> TableFilterSet::CopyForExecution() const {
	return CopyInternal(true);
}

unique_ptr<TableFilterSet> TableFilterSet::CopyInternal(bool preserve_verification_stats) const {
	auto copy = make_uniq<TableFilterSet>();
	copy->filters.reserve(filters.size());
	for (const auto &entry : filters) {
		const auto &filter = ExpressionFilter::GetExpressionFilter(*entry, "TableFilterSet::Copy");
		copy->filters.push_back(preserve_verification_stats ? filter.CopyWithVerificationStats() : filter.Copy());
	}
	copy->column_filter_count = column_filter_count;
	return copy;
}

void TableFilterSet::PushFilter(ProjectionIndex col_idx, unique_ptr<TableFilter> filter) {
	if (!col_idx.IsValid()) {
		throw InternalException("Cannot push a filter over an invalid ProjectionIndex");
	}
	if (!filter || filter->column_indexes.size() > 1) {
		throw InternalException("Cannot push a multi-column filter as a single-column filter");
	}
	filter->column_indexes.assign(1, col_idx);
	PushFilter(std::move(filter));
}

static void VerifyOptionalFilterInputs(const Expression &expression);

template <class CHECK_REFERENCE>
static void VerifyFilterReferences(const Expression &expression, idx_t column_count, const CHECK_REFERENCE &check) {
	if (expression.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
		throw InternalException("Table filter contains a logical column binding");
	}
	if (expression.GetExpressionClass() == ExpressionClass::BOUND_REF) {
		const auto &reference = expression.Cast<BoundReferenceExpression>();
		if (reference.Index() >= column_count) {
			throw InternalException("Table filter reference does not match its scan inputs");
		}
		check(reference);
		return;
	}
	if (expression.GetExpressionClass() == ExpressionClass::BOUND_FUNCTION) {
		VerifyOptionalFilterInputs(expression);
	}
	ExpressionIterator::EnumerateChildren(
	    expression, [&](const Expression &child) { VerifyFilterReferences(child, column_count, check); });
}

template <class CHECK_REFERENCE>
static void VerifyFilterInputs(const Expression &expression, idx_t column_count, const CHECK_REFERENCE &check) {
	if (expression.GetReturnType() != LogicalType::BOOLEAN) {
		throw InternalException("Table filter must return BOOLEAN");
	}
	VerifyFilterReferences(expression, column_count, check);
}

static void VerifyOptionalFilterInputs(const Expression &expression) {
	auto predicate = ExpressionFilter::GetOptionalFilterChild(expression);
	if (!predicate) {
		return;
	}
	// Private predicate references index this wrapper's arguments, independently of the enclosing scan.
	const auto &arguments = expression.Cast<BoundFunctionExpression>().GetChildren();
	VerifyFilterInputs(*predicate, arguments.size(), [&](const BoundReferenceExpression &ref) {
		if (ref.GetReturnType() != arguments[ref.Index()]->GetReturnType()) {
			throw InternalException("Optional filter predicate input type does not match its argument");
		}
	});
}

static void VerifyFilterInputs(const Expression &expression, idx_t column_count) {
	VerifyFilterInputs(expression, column_count, [](const BoundReferenceExpression &) {});
}

static void VerifyMultiColumnFilterShape(const ExpressionFilter &expression_filter) {
	if (!expression_filter.expr || expression_filter.GetColumnIndexes().size() < 2) {
		throw InternalException("Multi-column filter must reference at least two columns");
	}
	if (expression_filter.expr->IsVolatile() && !ExpressionFilter::IsPruningOnlyExpression(*expression_filter.expr)) {
		throw InternalException("Multi-column row filters cannot contain volatile expressions");
	}
	for (const auto &column_index : expression_filter.GetColumnIndexes()) {
		if (!column_index.IsValid()) {
			throw InternalException("Cannot push a multi-column filter over an invalid ProjectionIndex");
		}
	}
}

static void VerifyMultiColumnFilter(const ExpressionFilter &filter) {
	VerifyMultiColumnFilterShape(filter);
	VerifyFilterInputs(*filter.expr, filter.GetColumnIndexes().size());
}

void TableFilterSet::Verify(const LogicalGet &get) const {
	idx_t unary_count = 0;
	ProjectionIndex previous;
	for (idx_t i = 0; i < filters.size(); i++) {
		const auto &filter = ExpressionFilter::GetExpressionFilter(*filters[i], "TableFilterSet::Verify");
		if (!filter.expr || filter.column_indexes.empty()) {
			throw InternalException("Table filter has no predicate or input binding");
		}
		if (filter.column_indexes.size() == 1) {
			auto column = filter.column_indexes[0];
			if (i >= column_filter_count || (previous.IsValid() && column <= previous)) {
				throw InternalException("Single-column filter index is inconsistent with its input binding");
			}
			previous = column;
			unary_count++;
		} else {
			if (i < column_filter_count) {
				throw InternalException("Single-column filter index contains a wider input binding");
			}
			VerifyMultiColumnFilterShape(filter);
		}
	}
	if (unary_count != column_filter_count) {
		throw InternalException("Single-column filter count is inconsistent with its input bindings");
	}
	VisitFilters([&](const TableFilter &filter, array_ptr<const ProjectionIndex> columns) {
		for (auto column : columns) {
			if (!column.IsValid() || column.GetIndex() >= get.GetColumnIds().size()) {
				throw InternalException("Table filter column is out of range");
			}
		}
		const auto &expression = *ExpressionFilter::GetExpressionFilter(filter, "TableFilterSet::Verify").expr;
		VerifyFilterInputs(expression, columns.size(), [&](const BoundReferenceExpression &ref) {
			if (ref.GetReturnType() != get.GetColumnType(get.GetColumnIndex(columns[ref.Index()]))) {
				throw InternalException("Table filter input type does not match its scan column");
			}
		});
	});
}

void TableFilterSet::PushFilter(unique_ptr<TableFilter> filter) {
	if (!filter) {
		throw InternalException("Cannot push a null table filter");
	}
	const auto &expression_filter = ExpressionFilter::GetExpressionFilter(*filter, "TableFilterSet::PushFilter");
	if (filter->column_indexes.size() != 1) {
		VerifyMultiColumnFilter(expression_filter);
		filters.push_back(std::move(filter));
		return;
	}
	auto column = filter->column_indexes[0];
	if (!column.IsValid()) {
		throw InternalException("Cannot push a filter over an invalid ProjectionIndex");
	}
	auto index = FindColumnFilter(column);
	if (index < column_filter_count && filters[index]->column_indexes[0] == column) {
		auto &current = filters[index]->Cast<ExpressionFilter>();
		if (current.expr->GetExpressionType() == ExpressionType::CONJUNCTION_AND) {
			// Keep one flat AND per column
			auto &conjunction = current.expr->Cast<BoundConjunctionExpression>();
			conjunction.GetChildrenMutable().push_back(std::move(filter->Cast<ExpressionFilter>().expr));
			return;
		}
		auto conjunction = make_uniq<BoundConjunctionExpression>(
		    ExpressionType::CONJUNCTION_AND, std::move(current.expr), std::move(filter->Cast<ExpressionFilter>().expr));
		filter = make_uniq<ExpressionFilter>(std::move(conjunction), std::move(filter->column_indexes));
	}
	SetColumnFilter(index, std::move(filter));
}

void TableFilterSet::VisitFilters(
    const std::function<void(const TableFilter &, array_ptr<const ProjectionIndex>)> &callback) const {
	for (const auto &filter : filters) {
		callback(*filter,
		         array_ptr<const ProjectionIndex>(filter->column_indexes.data(), filter->column_indexes.size()));
	}
}

void TableFilterSet::RetainFilters(
    const std::function<bool(const ExpressionFilter &, array_ptr<const ProjectionIndex>)> &retain) {
	for (idx_t i = 0; i < filters.size();) {
		const auto &filter = ExpressionFilter::GetExpressionFilter(*filters[i], "TableFilterSet::RetainFilters");
		if (retain(filter,
		           array_ptr<const ProjectionIndex>(filter.column_indexes.data(), filter.column_indexes.size()))) {
			i++;
		} else {
			column_filter_count -= i < column_filter_count;
			filters.erase_at(i);
		}
	}
}

void TableFilterSet::ReplaceFilters(
    reference_map_t<const ExpressionFilter, unique_ptr<ExpressionFilter>> &replacements) {
	if (replacements.empty()) {
		return;
	}
	idx_t found = 0;
	VisitFilters([&](const TableFilter &filter, array_ptr<const ProjectionIndex>) {
		found += replacements.find(filter.Cast<ExpressionFilter>()) != replacements.end();
	});
	if (found != replacements.size()) {
		throw InternalException("Table filter replacement does not belong to this set");
	}
	for (const auto &entry : replacements) {
		if (!entry.second || !entry.second->expr || entry.second->column_indexes.empty()) {
			throw InternalException("Table filter replacement requires an expression and its input mapping");
		}
		const auto &filter = *entry.second;
		if (filter.column_indexes.size() == 1) {
			if (!filter.column_indexes[0].IsValid()) {
				throw InternalException("Table filter replacement has an invalid projection");
			}
			VerifyFilterInputs(*filter.expr, 1);
		} else {
			VerifyMultiColumnFilter(filter);
		}
	}
	TableFilterSet result;
	result.filters.reserve(filters.size());
	// Keep unaffected unary entries ahead of replacements targeting the same column.
	for (idx_t i = 0; i < column_filter_count; i++) {
		auto &entry = filters[i];
		if (replacements.find(entry->Cast<ExpressionFilter>()) == replacements.end()) {
			result.filters.push_back(std::move(entry));
			result.column_filter_count++;
		}
	}
	for (auto &entry : filters) {
		if (!entry) {
			continue;
		}
		auto replacement = replacements.find(entry->Cast<ExpressionFilter>());
		unique_ptr<TableFilter> updated =
		    replacement == replacements.end() ? std::move(entry) : std::move(replacement->second);
		if (updated->column_indexes.size() == 1) {
			result.PushFilter(std::move(updated));
		} else {
			// Retained and replaced programs keep their occurrences and order.
			result.filters.push_back(std::move(updated));
		}
	}
	*this = std::move(result);
	replacements.clear();
}

void TableFilterSet::VisitColumns(const std::function<void(ProjectionIndex)> &callback) const {
	VisitFilters([&](const TableFilter &, array_ptr<const ProjectionIndex> columns) {
		for (const auto &column : columns) {
			callback(column);
		}
	});
}

TableFilterSet SerializedTableFilters::TakeFilters() {
	if (!filters.empty() && (!legacy_column_filters.empty() || !legacy_mapped_filters.empty())) {
		throw SerializationException("Cannot combine legacy and current table filter encodings");
	}
	TableFilterSet result;
	for (auto &filter : filters) {
		if (!filter || filter->filter_type != TableFilterType::EXPRESSION_FILTER) {
			throw SerializationException("Expected an expression filter in serialized table filters");
		}
		auto &expression_filter = filter->Cast<ExpressionFilter>();
		const auto &columns = filter->GetColumnIndexes();
		if (!expression_filter.expr || columns.empty()) {
			throw SerializationException("Serialized table filter requires an expression and its input mapping");
		}
		if (columns.size() == 1) {
			if (!columns[0].IsValid()) {
				throw SerializationException("Serialized table filter has an invalid projection");
			}
			if (result.HasMultiColumnFilters() ||
			    (result.ColumnFilterCount() && result.filters.back()->GetColumnIndexes()[0] >= columns[0])) {
				throw SerializationException(
				    "Serialized single-column filters must precede mapped filters in column order");
			}
			VerifyFilterInputs(*expression_filter.expr, 1);
			result.filters.push_back(std::move(filter));
			result.column_filter_count++;
		} else {
			result.PushFilter(std::move(filter));
		}
	}
	for (auto &entry : legacy_column_filters) {
		if (entry.second && !entry.second->GetColumnIndexes().empty()) {
			throw SerializationException("Serialized single-column filter has an embedded input binding");
		}
		result.SetFilterByColumnIndex(ProjectionIndex(entry.first), std::move(entry.second));
	}
	for (auto &filter : legacy_mapped_filters) {
		if (!filter || filter->filter_type != TableFilterType::EXPRESSION_FILTER) {
			throw SerializationException("Expected an expression filter in serialized multi-column filters");
		}
		auto &expression_filter = ExpressionFilter::GetExpressionFilter(*filter, "Deserialize multi-column filters");
		if (!expression_filter.expr) {
			throw SerializationException("Missing expression in serialized multi-column filter");
		}
		if (filter->GetColumnIndexes().size() < 2) {
			throw SerializationException("Serialized multi-column filter must reference at least two columns");
		}
		// Older plans store raw pruning predicates.
		if (!ExpressionFilter::IsRootNonSelectivityOptionalFilter(expression_filter)) {
			filter = ExpressionFilter::CreateOptionalFilter(std::move(expression_filter.expr),
			                                                expression_filter.GetColumnIndexes());
		}
		result.PushFilter(std::move(filter));
	}
	legacy_column_filters.clear();
	legacy_mapped_filters.clear();
	filters.clear();
	return result;
}

void TableFilterSet::RemapColumns(const std::function<ProjectionIndex(ProjectionIndex)> &remap) {
	TableFilterSet result;
	for (auto &filter : filters) {
		for (auto &column : filter->column_indexes) {
			column = remap(column);
		}
		result.PushFilter(std::move(filter));
	}
	*this = std::move(result);
}

vector<shared_ptr<DynamicTableFilterSet>> DynamicTableFilterSet::AddDisjunction(ProjectionIndex column,
                                                                                idx_t alternative_count) {
	return AddDisjunction(vector<ProjectionIndex> {column}, alternative_count);
}

vector<shared_ptr<DynamicTableFilterSet>> DynamicTableFilterSet::AddDisjunction(vector<ProjectionIndex> columns,
                                                                                idx_t alternative_count) {
	D_ASSERT(!columns.empty() && alternative_count > 1);
	FilterDisjunction disjunction {std::move(columns), {}};
	for (idx_t i = 0; i < alternative_count; i++) {
		disjunction.alternatives.push_back(make_shared_ptr<DynamicTableFilterSet>());
	}
	disjunctions.push_back(std::move(disjunction));
	return disjunctions.back().alternatives;
}

vector<reference<DynamicTableFilterSet>> DynamicTableFilterSet::GetDisjunctionFilters() const {
	vector<reference<DynamicTableFilterSet>> result;
	for (auto &disjunction : disjunctions) {
		for (auto &alternative : disjunction.alternatives) {
			result.push_back(*alternative);
		}
	}
	return result;
}

static bool IsConstantFalseExpression(const Expression &expr) {
	if (expr.GetExpressionClass() == ExpressionClass::BOUND_CONSTANT) {
		const auto &value = expr.Cast<BoundConstantExpression>().GetValue();
		return value.type().id() == LogicalTypeId::BOOLEAN && !value.IsNull() && !BooleanValue::Get(value);
	}
	if (expr.GetExpressionType() == ExpressionType::CONJUNCTION_AND) {
		for (const auto &child : expr.Cast<BoundConjunctionExpression>().GetChildren()) {
			if (IsConstantFalseExpression(*child)) {
				return true;
			}
		}
	}
	return false;
}

unique_ptr<Expression> DynamicTableFilterSet::CopyFilterOnColumns(const vector<ProjectionIndex> &columns) const {
	lock_guard<mutex> l(lock);
	auto conjunction = make_uniq<BoundConjunctionExpression>(ExpressionType::CONJUNCTION_AND);
	bool has_false = false;
	for (auto &entry : filters) {
		for (auto filter : entry.second->GetFilters()) {
			if (filter->GetColumnIndexes() == columns) {
				auto &expr = *filter->Cast<ExpressionFilter>().expr;
				if (IsConstantFalseExpression(expr)) {
					has_false = true;
					continue;
				}
				conjunction->GetChildrenMutable().push_back(expr.Copy());
			}
		}
	}
	if (has_false) {
		bool preserve_errors = false;
		for (const auto &child : conjunction->GetChildren()) {
			preserve_errors |= child->CanThrow();
		}
		if (!preserve_errors) {
			return make_uniq<BoundConstantExpression>(Value::BOOLEAN(false));
		}
	}
	if (conjunction->GetChildren().empty()) {
		return nullptr;
	}
	if (conjunction->GetChildren().size() == 1) {
		return std::move(conjunction->GetChildrenMutable()[0]);
	}
	return std::move(conjunction);
}

void DynamicTableFilterSet::ClearFilters(const PhysicalOperator &op) {
	lock_guard<mutex> l(lock);
	filters.erase(op);
}

void DynamicTableFilterSet::PushFilter(const PhysicalOperator &op, ProjectionIndex column_index,
                                       unique_ptr<TableFilter> filter) {
	lock_guard<mutex> l(lock);
	GetOrCreateFilters(op).PushFilter(column_index, std::move(filter));
}

void DynamicTableFilterSet::PushFilter(const PhysicalOperator &op, unique_ptr<TableFilter> filter) {
	lock_guard<mutex> l(lock);
	GetOrCreateFilters(op).PushFilter(std::move(filter));
}

TableFilterSet &DynamicTableFilterSet::GetOrCreateFilters(const PhysicalOperator &op) {
	auto entry = filters.find(op);
	if (entry == filters.end()) {
		entry = filters.emplace(op, make_uniq<TableFilterSet>()).first;
	}
	return *entry->second;
}

bool DynamicTableFilterSet::HasFilters() const {
	lock_guard<mutex> l(lock);
	if (!filters.empty()) {
		return true;
	}
	for (auto &disjunction : disjunctions) {
		bool complete = true;
		for (auto &alternative : disjunction.alternatives) {
			complete &= alternative->HasFilters();
		}
		if (complete) {
			return true;
		}
	}
	return false;
}

static void PushDynamicFilter(TableFilterSet &result, ProjectionIndex col_idx, unique_ptr<Expression> expr) {
	auto existing = result.TryGetFilterByColumnIndex(col_idx);
	if (IsConstantFalseExpression(*expr)) {
		if (existing && existing->Cast<ExpressionFilter>().expr->CanThrow()) {
			return;
		}
		result.SetFilterByColumnIndex(
		    col_idx, make_uniq<ExpressionFilter>(make_uniq<BoundConstantExpression>(Value::BOOLEAN(false))));
		return;
	}
	if (existing && IsConstantFalseExpression(*existing->Cast<ExpressionFilter>().expr)) {
		if (expr->CanThrow()) {
			result.SetFilterByColumnIndex(col_idx, make_uniq<ExpressionFilter>(std::move(expr)));
		}
		return;
	}
	result.PushFilter(col_idx, make_uniq<ExpressionFilter>(std::move(expr)));
}

unique_ptr<TableFilterSet>
DynamicTableFilterSet::GetFinalTableFilters(const PhysicalTableScan &scan,
                                            optional_ptr<TableFilterSet> existing_filters) const {
	lock_guard<mutex> l(lock);
	auto result = existing_filters ? existing_filters->CopyForExecution() : make_uniq<TableFilterSet>();
	for (auto &entry : filters) {
		for (auto &filter_entry : entry.second->ColumnFilters()) {
			PushDynamicFilter(*result, filter_entry.GetIndex(),
			                  filter_entry.Filter().Cast<ExpressionFilter>().expr->Copy());
		}
		for (auto filter : entry.second->GetMultiColumnFilters()) {
			result->PushFilter(filter->Cast<ExpressionFilter>().Copy());
		}
	}
	for (auto &group : disjunctions) {
		vector<unique_ptr<Expression>> expressions;
		bool complete = true;
		for (auto &alternative : group.alternatives) {
			auto expression = alternative->CopyFilterOnColumns(group.columns);
			if (!expression) {
				complete = false;
				break;
			}
			if (!IsConstantFalseExpression(*expression)) {
				expressions.push_back(std::move(expression));
			}
		}
		if (!complete) {
			continue;
		}
		unique_ptr<Expression> final_expr;
		if (expressions.empty()) {
			final_expr = make_uniq<BoundConstantExpression>(Value::BOOLEAN(false));
		} else if (expressions.size() == 1) {
			final_expr = std::move(expressions[0]);
		} else {
			auto disjunction = make_uniq<BoundConjunctionExpression>(ExpressionType::CONJUNCTION_OR);
			disjunction->GetChildrenMutable() = std::move(expressions);
			final_expr = std::move(disjunction);
		}
		if (group.columns.size() == 1) {
			PushDynamicFilter(*result, group.columns[0], std::move(final_expr));
		} else {
			result->PushFilter(make_uniq<ExpressionFilter>(std::move(final_expr), group.columns));
		}
	}
	if (!result->HasFilters()) {
		return nullptr;
	}
	// Work only on this execution's copy. Contradictions can safely retain their original scan predicates.
	result->Finalize();
	return result;
}

map<ProjectionIndex, unique_ptr<TableFilter>> TableFilterSet::GetLegacyColumnFiltersForSerialization() const {
	map<ProjectionIndex, unique_ptr<TableFilter>> result;
	for (auto &entry : ColumnFilters()) {
		auto &expr_filter = ExpressionFilter::GetExpressionFilter(
		    entry.Filter(), "TableFilterSet::GetLegacyColumnFiltersForSerialization");
		auto serialized_filter = SerializeExpressionToLegacyFilter(*expr_filter.expr);
		if (!serialized_filter) {
			throw SerializationException(
			    "Could not serialize table filter for projection index %llu to the legacy format",
			    entry.GetIndex().GetIndex());
		}
		result.emplace(entry.GetIndex(), std::move(serialized_filter));
	}
	return result;
}

vector<optional_ptr<const TableFilter>> TableFilterSet::GetLegacyMappedFiltersForSerialization() const {
	vector<optional_ptr<const TableFilter>> result;
	result.reserve(filters.size() - column_filter_count);
	for (const auto &filter : GetMultiColumnFilters()) {
		if (!ExpressionFilter::IsPruningOnlyExpression(*filter->Cast<ExpressionFilter>().expr)) {
			throw NotImplementedException(
			    "Multi-column row filters require serialization compatibility v2.1.0 or later");
		}
		result.emplace_back(*filter);
	}
	return result;
}

} // namespace duckdb
