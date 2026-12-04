#include "duckdb/planner/table_filter_set.hpp"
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
#include "duckdb/planner/expression/expression_barrier.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/planner/filter/table_filter_functions.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/serializer/serializer.hpp"
#include "duckdb/common/serializer/deserializer.hpp"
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

TableFilterSet::ConstTableFilterIteratorEntry::ConstTableFilterIteratorEntry(
    map<ProjectionIndex, unique_ptr<TableFilter>>::const_iterator it)
    : iterator(it) {
}

ProjectionIndex TableFilterSet::ConstTableFilterIteratorEntry::GetIndex() const {
	return iterator->first;
}

const TableFilter &TableFilterSet::ConstTableFilterIteratorEntry::Filter() const {
	return *iterator->second;
}

TableFilterSet::TableFilterIteratorEntry::TableFilterIteratorEntry(
    map<ProjectionIndex, unique_ptr<TableFilter>>::iterator it)
    : iterator(it) {
}

ProjectionIndex TableFilterSet::TableFilterIteratorEntry::GetIndex() const {
	return iterator->first;
}

TableFilter &TableFilterSet::TableFilterIteratorEntry::Filter() {
	return *iterator->second;
}

const TableFilter &TableFilterSet::TableFilterIteratorEntry::Filter() const {
	return *iterator->second;
}

unique_ptr<TableFilter> TableFilterSet::TableFilterIteratorEntry::TakeFilter() {
	return std::move(iterator->second);
}

bool TableFilterSet::HasFilters() const {
	return !filters.empty() || !multi_column_filters.empty();
}
idx_t TableFilterSet::ColumnFilterCount() const {
	return filters.size();
}
bool TableFilterSet::HasMultiColumnFilters() const {
	return !multi_column_filters.empty();
}
bool TableFilterSet::HasFilter(ProjectionIndex col_idx) const {
	return filters.find(col_idx) != filters.end();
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
	auto entry = filters.find(col_idx);
	if (entry == filters.end()) {
		return nullptr;
	}
	return *entry->second;
}

TableFilter &TableFilterSet::GetFilterByColumnIndexMutable(ProjectionIndex col_idx) {
	auto filter = TryGetFilterByColumnIndexMutable(col_idx);
	if (!filter) {
		throw InternalException("Table filter set does not have a filter for column idx %d", col_idx);
	}
	return *filter;
}

optional_ptr<TableFilter> TableFilterSet::TryGetFilterByColumnIndexMutable(ProjectionIndex col_idx) {
	auto entry = filters.find(col_idx);
	if (entry == filters.end()) {
		return nullptr;
	}
	return *entry->second;
}

void TableFilterSet::RemoveFilterByColumnIndex(ProjectionIndex col_idx) {
	filters.erase(col_idx);
}

void TableFilterSet::SetFilterByColumnIndex(ProjectionIndex col_idx, unique_ptr<TableFilter> filter) {
	if (filter->filter_type == TableFilterType::EXPRESSION_FILTER &&
	    !filter->Cast<ExpressionFilter>().column_indexes.empty()) {
		throw InternalException("Cannot set a multi-column filter as a single-column filter");
	}
	filters[col_idx] = std::move(filter);
}

void TableFilterSet::ClearFilters() {
	filters.clear();
	multi_column_filters.clear();
}

bool TableFilterSet::Equals(TableFilterSet &other) {
	if (filters.size() != other.filters.size() || multi_column_filters.size() != other.multi_column_filters.size()) {
		return false;
	}
	for (auto &entry : filters) {
		auto other_entry = other.filters.find(entry.first);
		if (other_entry == other.filters.end()) {
			return false;
		}
		if (!entry.second->Cast<ExpressionFilter>().Equals(other_entry->second->Cast<ExpressionFilter>())) {
			return false;
		}
	}
	for (idx_t filter_idx = 0; filter_idx < multi_column_filters.size(); ++filter_idx) {
		const auto &filter =
		    ExpressionFilter::GetExpressionFilter(*multi_column_filters[filter_idx], "TableFilterSet::Equals");
		const auto &other_filter =
		    ExpressionFilter::GetExpressionFilter(*other.multi_column_filters[filter_idx], "TableFilterSet::Equals");
		if (!filter.Equals(other_filter)) {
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
	for (auto &it : filters) {
		const auto &filter = ExpressionFilter::GetExpressionFilter(*it.second, "TableFilterSet::Copy");
		copy->filters.emplace(it.first,
		                      preserve_verification_stats ? filter.CopyWithVerificationStats() : filter.Copy());
	}
	for (const auto &entry : multi_column_filters) {
		const auto &filter = ExpressionFilter::GetExpressionFilter(*entry, "TableFilterSet::Copy");
		copy->multi_column_filters.push_back(preserve_verification_stats ? filter.CopyWithVerificationStats()
		                                                                 : filter.Copy());
	}
	return copy;
}

void TableFilterSet::PushFilter(ProjectionIndex col_idx, unique_ptr<TableFilter> filter) {
	if (!col_idx.IsValid()) {
		throw InternalException("Cannot push a filter over an invalid ProjectionIndex");
	}
	auto &new_filter = ExpressionFilter::GetExpressionFilter(*filter, "TableFilterSet::PushFilter");
	if (!new_filter.column_indexes.empty()) {
		throw InternalException("Cannot push a multi-column filter as a single-column filter");
	}
	auto entry = filters.find(col_idx);
	if (entry == filters.end()) {
		// no filter yet: push the filter directly
		filters[col_idx] = std::move(filter);
	} else {
		// there is already a filter: AND it together
		auto &existing = ExpressionFilter::GetExpressionFilter(*entry->second, "TableFilterSet::PushFilter");
		auto and_expr = make_uniq<BoundConjunctionExpression>(ExpressionType::CONJUNCTION_AND, std::move(existing.expr),
		                                                      std::move(new_filter.expr));
		filters[col_idx] = make_uniq<ExpressionFilter>(std::move(and_expr));
	}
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
	if (!expression_filter.expr || expression_filter.column_indexes.size() < 2) {
		throw InternalException("Multi-column filter must reference at least two columns");
	}
	if (expression_filter.expr->IsVolatile() && !ExpressionFilter::IsPruningOnlyExpression(*expression_filter.expr)) {
		throw InternalException("Multi-column row filters cannot contain volatile expressions");
	}
	for (const auto &column_index : expression_filter.column_indexes) {
		if (!column_index.IsValid()) {
			throw InternalException("Cannot push a multi-column filter over an invalid ProjectionIndex");
		}
	}
}

static void VerifyMultiColumnFilter(const ExpressionFilter &filter) {
	VerifyMultiColumnFilterShape(filter);
	VerifyFilterInputs(*filter.expr, filter.column_indexes.size());
}

void TableFilterSet::Verify(const LogicalGet &get) const {
	for (const auto &entry : filters) {
		const auto &filter = ExpressionFilter::GetExpressionFilter(*entry.second, "TableFilterSet::Verify");
		if (!filter.expr || !filter.column_indexes.empty()) {
			throw InternalException("Invalid single-column filter");
		}
	}
	for (const auto &entry : multi_column_filters) {
		VerifyMultiColumnFilterShape(ExpressionFilter::GetExpressionFilter(*entry, "TableFilterSet::Verify"));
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

static bool CanDeduplicateFilter(const ExpressionFilter &filter) {
	const auto &expression = *filter.expr;
	if (ExpressionFilter::IsPruningOnlyExpression(expression)) {
		return true;
	}
	return expression.IsConsistent() && !expression.CanThrow() && !ExpressionBarrier::Contains(expression) &&
	       !ExpressionFilter::ContainsInternalTableFilterFunction(expression);
}

static bool CanDeduplicateFilters(const ExpressionFilter &left, const ExpressionFilter &right) {
	// Expression equality does not preserve evaluation order or an adaptive filter's independent state.
	return left.Equals(right) && CanDeduplicateFilter(left) && CanDeduplicateFilter(right);
}

void TableFilterSet::PushMultiColumnFilter(unique_ptr<TableFilter> filter) {
	auto &expression_filter = ExpressionFilter::GetExpressionFilter(*filter, "TableFilterSet::PushMultiColumnFilter");
	VerifyMultiColumnFilter(expression_filter);
	for (const auto &existing_filter : multi_column_filters) {
		if (CanDeduplicateFilters(
		        ExpressionFilter::GetExpressionFilter(*existing_filter, "TableFilterSet::PushMultiColumnFilter"),
		        expression_filter)) {
			return;
		}
	}
	multi_column_filters.push_back(std::move(filter));
}

const vector<unique_ptr<TableFilter>> &TableFilterSet::GetMultiColumnFilters() const {
	return multi_column_filters;
}

void TableFilterSet::VisitFilters(
    const std::function<void(const TableFilter &, array_ptr<const ProjectionIndex>)> &callback) const {
	for (const auto &entry : filters) {
		callback(*entry.second, array_ptr<const ProjectionIndex>(&entry.first, 1));
	}
	for (const auto &filter : multi_column_filters) {
		const auto &expression_filter = ExpressionFilter::GetExpressionFilter(*filter, "TableFilterSet::VisitFilters");
		callback(*filter, array_ptr<const ProjectionIndex>(expression_filter.column_indexes.data(),
		                                                   expression_filter.column_indexes.size()));
	}
}

void TableFilterSet::TransformFilters(
    const std::function<bool(const ExpressionFilter &, array_ptr<const ProjectionIndex>, unique_ptr<Expression> &)>
        &transform) {
	bool mapped_replaced = false;
	auto apply = [&](unique_ptr<TableFilter> &filter, array_ptr<const ProjectionIndex> columns) {
		const auto &current = ExpressionFilter::GetExpressionFilter(*filter, "TableFilterSet::TransformFilters");
		unique_ptr<Expression> replacement;
		const bool keep = transform(current, columns, replacement);
		if (!keep && replacement) {
			throw InternalException("Cannot replace and erase the same table filter");
		}
		if (replacement) {
			auto updated = make_uniq<ExpressionFilter>(std::move(replacement), current.column_indexes);
			if (!updated->column_indexes.empty()) {
				VerifyMultiColumnFilter(*updated);
				mapped_replaced = true;
			} else {
				VerifyFilterInputs(*updated->expr, 1);
			}
			filter = std::move(updated);
		}
		return keep;
	};
	for (auto it = filters.begin(); it != filters.end();) {
		if (apply(it->second, array_ptr<const ProjectionIndex>(&it->first, 1))) {
			++it;
		} else {
			it = filters.erase(it);
		}
	}
	for (idx_t i = 0; i < multi_column_filters.size();) {
		const auto &filter = multi_column_filters[i]->Cast<ExpressionFilter>();
		bool keep = apply(multi_column_filters[i],
		                  array_ptr<const ProjectionIndex>(filter.column_indexes.data(), filter.column_indexes.size()));
		for (idx_t prior = 0; mapped_replaced && keep && prior < i; prior++) {
			keep = !CanDeduplicateFilters(multi_column_filters[prior]->Cast<ExpressionFilter>(),
			                              multi_column_filters[i]->Cast<ExpressionFilter>());
		}
		if (keep) {
			i++;
		} else {
			multi_column_filters.erase_at(i);
		}
	}
}

void TableFilterSet::VisitColumns(const std::function<void(ProjectionIndex)> &callback) const {
	VisitFilters([&](const TableFilter &, array_ptr<const ProjectionIndex> columns) {
		for (const auto &column : columns) {
			callback(column);
		}
	});
}

const vector<unique_ptr<TableFilter>> &TableFilterSet::GetLegacyPruningFiltersForSerialization() const {
	for (const auto &filter : multi_column_filters) {
		if (!ExpressionFilter::IsRootNonSelectivityOptionalFilter(*filter)) {
			throw NotImplementedException(
			    "Multi-column row filters require serialization compatibility v2.1.0 or later");
		}
	}
	return multi_column_filters;
}

void TableFilterSet::LoadSerializedMappedFilters(vector<unique_ptr<TableFilter>> legacy_filters,
                                                 vector<unique_ptr<TableFilter>> mapped_filters) {
	if (!legacy_filters.empty() && !mapped_filters.empty()) {
		throw SerializationException("Cannot combine legacy and current multi-column filter encodings");
	}
	const bool legacy = !legacy_filters.empty();
	auto &serialized_filters = legacy ? legacy_filters : mapped_filters;
	for (auto &filter : serialized_filters) {
		if (!filter || filter->filter_type != TableFilterType::EXPRESSION_FILTER) {
			throw SerializationException("Expected an expression filter in serialized multi-column filters");
		}
		auto &expression_filter = ExpressionFilter::GetExpressionFilter(*filter, "Deserialize multi-column filters");
		if (!expression_filter.expr) {
			throw SerializationException("Missing expression in serialized multi-column filter");
		}
		// Older plans store raw pruning predicates; current plans retain the optional expression and its inputs.
		if (legacy && !ExpressionFilter::IsRootNonSelectivityOptionalFilter(expression_filter)) {
			filter = ExpressionFilter::CreateOptionalFilter(std::move(expression_filter.expr),
			                                                std::move(expression_filter.column_indexes));
		}
		PushMultiColumnFilter(std::move(filter));
	}
}

void TableFilterSet::RemapColumns(const std::function<ProjectionIndex(ProjectionIndex)> &remap) {
	TableFilterSet result;
	for (auto &entry : filters) {
		result.PushFilter(remap(entry.first), std::move(entry.second));
	}
	for (auto &filter : multi_column_filters) {
		auto &expression_filter = ExpressionFilter::GetExpressionFilter(*filter, "TableFilterSet::RemapColumns");
		for (auto &column : expression_filter.column_indexes) {
			column = remap(column);
		}
		result.PushMultiColumnFilter(std::move(filter));
	}
	*this = std::move(result);
}

vector<shared_ptr<DynamicTableFilterSet>> DynamicTableFilterSet::AddDisjunction(ProjectionIndex column,
                                                                                idx_t alternative_count) {
	D_ASSERT(alternative_count > 1);
	FilterDisjunction disjunction {column, {}};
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

unique_ptr<Expression> DynamicTableFilterSet::CopyColumnFilter(ProjectionIndex column) const {
	lock_guard<mutex> l(lock);
	auto conjunction = make_uniq<BoundConjunctionExpression>(ExpressionType::CONJUNCTION_AND);
	for (auto &entry : filters) {
		auto filter = entry.second->TryGetFilterByColumnIndex(column);
		if (filter) {
			conjunction->GetChildrenMutable().push_back(filter->Cast<ExpressionFilter>().expr->Copy());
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
	auto entry = filters.find(op);
	optional_ptr<TableFilterSet> filter_ptr;
	if (entry == filters.end()) {
		auto filter_set = make_uniq<TableFilterSet>();
		filter_ptr = filter_set.get();
		filters[op] = std::move(filter_set);
	} else {
		filter_ptr = entry->second.get();
	}
	filter_ptr->PushFilter(column_index, std::move(filter));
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

unique_ptr<TableFilterSet>
DynamicTableFilterSet::GetFinalTableFilters(const PhysicalTableScan &scan,
                                            optional_ptr<TableFilterSet> existing_filters) const {
	lock_guard<mutex> l(lock);
	auto result = existing_filters ? existing_filters->CopyForExecution() : make_uniq<TableFilterSet>();
	for (auto &entry : filters) {
		for (auto &filter_entry : entry.second->ColumnFilters()) {
			result->PushFilter(filter_entry.GetIndex(), filter_entry.Filter().Cast<ExpressionFilter>().Copy());
		}
	}
	for (auto &group : disjunctions) {
		auto disjunction = make_uniq<BoundConjunctionExpression>(ExpressionType::CONJUNCTION_OR);
		bool complete = true;
		for (auto &alternative : group.alternatives) {
			auto expression = alternative->CopyColumnFilter(group.column);
			if (!expression) {
				complete = false;
				break;
			}
			disjunction->GetChildrenMutable().push_back(std::move(expression));
		}
		if (complete) {
			result->PushFilter(group.column, make_uniq<ExpressionFilter>(std::move(disjunction)));
		}
	}
	if (!result->HasFilters()) {
		return nullptr;
	}
	// Work only on this execution's copy. Contradictions can safely retain their original scan predicates.
	result->Finalize();
	return result;
}

map<ProjectionIndex, unique_ptr<TableFilter>>
TableFilterSet::GetTableFiltersForSerialization(Serializer &serializer) const {
	map<ProjectionIndex, unique_ptr<TableFilter>> result;
	for (auto &entry : filters) {
		auto &expr_filter =
		    ExpressionFilter::GetExpressionFilter(*entry.second, "TableFilterSet::GetTableFiltersForSerialization");
		auto serialized_filter = SerializeExpressionToLegacyFilter(*expr_filter.expr);
		if (!serialized_filter) {
			throw SerializationException(
			    "Could not serialize table filter for projection index %llu to the legacy format",
			    entry.first.GetIndex());
		}
		result.emplace(entry.first, std::move(serialized_filter));
	}
	return result;
}

map<ProjectionIndex, unique_ptr<TableFilter>> &
TableFilterSet::GetTableFiltersForDeserialization(Deserializer &deserializer) {
	return filters;
}

} // namespace duckdb
