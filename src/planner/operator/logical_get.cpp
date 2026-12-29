#include "duckdb/planner/operator/logical_get.hpp"

#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/table_function_catalog_entry.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/unordered_set.hpp"
#include "duckdb/function/function_serialization.hpp"
#include "duckdb/function/table/table_scan.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/storage/data_table.hpp"
#include "duckdb/common/serializer/serializer.hpp"
#include "duckdb/common/serializer/deserializer.hpp"
#include "duckdb/common/serializer/serialized_table_filters.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"

namespace duckdb {

static void ConvertLegacyTableFilters(LogicalGet &get) {
	vector<pair<ProjectionIndex, unique_ptr<TableFilter>>> converted_filters;
	for (auto &entry : get.table_filters.ColumnFilters()) {
		auto filter_idx = entry.GetIndex();
		auto &filter = entry.Filter();
		if (filter.filter_type == TableFilterType::EXPRESSION_FILTER) {
			continue;
		}
		if (filter_idx.GetIndex() >= get.GetColumnIds().size()) {
			throw SerializationException("LogicalGet::Deserialize - filter index %llu is out of bounds for column ids",
			                             filter_idx.GetIndex());
		}
		auto &column_index = get.GetColumnIds()[filter_idx.GetIndex()];
		auto &column_type = get.GetColumnType(column_index);
		converted_filters.emplace_back(filter_idx, ExpressionFilter::FromTableFilter(filter, column_type));
	}
	for (auto &entry : converted_filters) {
		get.table_filters.SetFilterByColumnIndex(entry.first, std::move(entry.second));
	}
}

//! Pre-v2.0.0 versions key their table filters by table column index. Map each key to the scanned column it names.
static void MapLegacyTableFilterKeys(const LogicalGet &get, SerializedTableFilters &serialized_filters) {
	if (!serialized_filters.legacy_mapped_filters.empty() || !serialized_filters.filters.empty()) {
		throw SerializationException(
		    "LogicalGet::Deserialize - unexpected scan input bindings in legacy table filters");
	}
	auto &column_ids = get.GetColumnIds();
	map<column_t, unique_ptr<TableFilter>> remapped;
	for (auto &entry : serialized_filters.legacy_column_filters) {
		auto table_column = entry.first;
		optional_idx projection_index;
		for (idx_t i = 0; i < column_ids.size(); i++) {
			auto &column_index = column_ids[i];
			if (column_index.HasPrimaryIndex() && column_index.GetPrimaryIndex() == table_column) {
				projection_index = i;
				break;
			}
		}
		if (!projection_index.IsValid()) {
			throw SerializationException("LogicalGet::Deserialize - table filter on column %llu that is not scanned",
			                             table_column);
		}
		remapped.emplace(projection_index.GetIndex(), std::move(entry.second));
	}
	serialized_filters.legacy_column_filters = std::move(remapped);
}

LogicalGet::LogicalGet() : LogicalOperator(LogicalOperatorType::LOGICAL_GET) {
}

LogicalGet::LogicalGet(TableIndex table_index, BoundTableFunction function, cow_ptr<FunctionData> bind_data,
                       vector<LogicalType> returned_types, vector<Identifier> returned_names,
                       virtual_column_map_t virtual_columns_p)
    : LogicalOperator(LogicalOperatorType::LOGICAL_GET), table_index(table_index), function(std::move(function)),
      bind_data(std::move(bind_data)), returned_types(std::move(returned_types)), names(std::move(returned_names)),
      virtual_columns(std::move(virtual_columns_p)), extra_info() {
}

optional_ptr<TableCatalogEntry> LogicalGet::GetTable() const {
	if (!function.get_table_entry) {
		return nullptr;
	}
	return function.get_table_entry(bind_data.get());
}

InsertionOrderPreservingMap<string> LogicalGet::ParamsToString() const {
	InsertionOrderPreservingMap<string> result;

	string filters_info;
	bool first_item = true;
	for (auto &kv : table_filters.ColumnFilters()) {
		auto filter_idx = kv.GetIndex();
		auto &filter = kv.Filter().Cast<ExpressionFilter>();
		auto &col_id_entry = column_ids[filter_idx];
		const auto col_id = col_id_entry.GetPrimaryIndex();
		if (col_id_entry.IsVirtualColumn()) {
			auto entry = virtual_columns.find(col_id);
			if (entry != virtual_columns.end()) {
				if (!first_item) {
					filters_info += "\n";
				}
				first_item = false;
				filters_info += filter.ToString(entry->second.name.GetIdentifierName());
			}
		} else if (col_id < names.size()) {
			if (!first_item) {
				filters_info += "\n";
			}
			auto column_name = col_id_entry.GetName(names[col_id].GetIdentifierName());
			first_item = false;
			filters_info += filter.ToString(column_name);
		}
	}
	for (const auto &entry : table_filters.GetMultiColumnFilters()) {
		const auto &filter = entry->Cast<ExpressionFilter>();
		if (ExpressionFilter::IsPruningOnlyExpression(*filter.expr)) {
			continue;
		}
		vector<string> input_names;
		for (auto column : filter.GetColumnIndexes()) {
			input_names.push_back(GetColumnAlias(GetColumnIndex(column)).GetIdentifierName());
		}
		if (!first_item) {
			filters_info += "\n";
		}
		first_item = false;
		filters_info += filter.ToString(array_ptr<const string>(input_names.data(), input_names.size()));
	}
	result["Filters"] = filters_info;

	if (extra_info.sample_options) {
		if (extra_info.sample_options->is_percentage) {
			result["Sample Method"] = "System: " + extra_info.sample_options->sample_size.ToString() + "%";
		} else {
			result["Sample Method"] = "System: " + extra_info.sample_options->sample_size.ToString() + " rows";
		}
	}

	if (!extra_info.file_filters.empty()) {
		result["File Filters"] = extra_info.file_filters;
		if (extra_info.filtered_files.IsValid() && extra_info.total_files.IsValid()) {
			result["Scanning Files"] = StringUtil::Format("%llu/%llu", extra_info.filtered_files.GetIndex(),
			                                              extra_info.total_files.GetIndex());
		}
	}

	if (function.to_string) {
		TableFunctionToStringInput input(function, bind_data.get());
		auto to_string_result = function.to_string(input);
		for (const auto &it : to_string_result) {
			result[it.first] = it.second;
		}
	}
	SetParamsEstimatedCardinality(result);
	return result;
}

void LogicalGet::SetColumnIds(vector<ColumnIndex> &&column_ids) {
	this->column_ids = std::move(column_ids);
}

ProjectionIndex LogicalGet::AddColumnId(column_t column_id) {
	ProjectionIndex result(column_ids.size());
	column_ids.emplace_back(column_id);
	return result;
}

void LogicalGet::ClearColumnIds() {
	column_ids.clear();
}

const vector<ColumnIndex> &LogicalGet::GetColumnIds() const {
	return column_ids;
}

vector<ColumnIndex> &LogicalGet::GetMutableColumnIds() {
	return column_ids;
}

ProjectionIndex LogicalGet::TryGetProjectionIndex(idx_t col_idx) const {
	for (idx_t c = 0; c < column_ids.size(); c++) {
		if (column_ids[c].GetPrimaryIndex() == col_idx) {
			return ProjectionIndex(c);
		}
	}
	return ProjectionIndex();
}

const ColumnIndex &LogicalGet::GetColumnIndex(ColumnBinding binding) const {
	if (binding.table_index != table_index) {
		throw InternalException("LogicalGet::GetColumnIndex - table index does not match LogicalGet table index");
	}
	return column_ids[binding.column_index];
}

const ColumnIndex &LogicalGet::GetColumnIndex(ProjectionIndex proj_index) const {
	return GetColumnIndex(ColumnBinding(table_index, proj_index));
}

vector<ColumnBinding> LogicalGet::GetColumnBindings() {
	if (column_ids.empty()) {
		return {ColumnBinding(table_index, ProjectionIndex(0))};
	}
	vector<ColumnBinding> result;
	if (projection_ids.empty()) {
		for (auto col_idx : ProjectionIndex::GetIndexes(column_ids.size())) {
			result.emplace_back(table_index, ProjectionIndex(col_idx));
		}
	} else {
		for (auto proj_id : projection_ids) {
			result.emplace_back(table_index, proj_id);
		}
	}
	if (!projected_input.empty()) {
		if (children.size() != 1) {
			throw InternalException("LogicalGet::project_input can only be set for table-in-out functions");
		}
		auto child_bindings = children[0]->GetColumnBindings();
		for (auto entry : projected_input) {
			D_ASSERT(entry < child_bindings.size());
			result.emplace_back(child_bindings[entry]);
		}
	}
	return result;
}

const LogicalType &LogicalGet::GetColumnType(const ColumnIndex &index) const {
	if (index.IsVirtualColumn()) {
		auto entry = virtual_columns.find(index.GetPrimaryIndex());
		if (entry == virtual_columns.end()) {
			throw InternalException("Failed to find referenced virtual column %d", index.GetPrimaryIndex());
		}
		return entry->second.type;
	} else if (index.HasType()) {
		return index.GetScanType();
	} else {
		return returned_types[index.GetPrimaryIndex()];
	}
}

const Identifier &LogicalGet::GetColumnName(const ColumnIndex &index) const {
	if (index.IsVirtualColumn()) {
		auto entry = virtual_columns.find(index.GetPrimaryIndex());
		if (entry == virtual_columns.end()) {
			throw InternalException("Failed to find referenced virtual column %d", index.GetPrimaryIndex());
		}
		return entry->second.name;
	}
	return names[index.GetPrimaryIndex()];
}

Identifier LogicalGet::GetColumnAlias(const ColumnIndex &index) const {
	if (!index.HasPrimaryIndex()) {
		return Identifier(index.GetFieldName());
	}
	return Identifier(index.GetName(GetColumnName(index).GetIdentifierName()));
}

bool LogicalGet::SupportsFilterPushdown() const {
	// Partial type-based pushdown is not supported for table in-out functions. Filtering before assigning
	// ordinality would also renumber the surviving rows.
	return function.filter_pushdown && !ordinality_idx.IsValid() &&
	       (children.empty() || !function.supports_pushdown_type);
}

template <class VISITOR>
static bool VisitScanExpressionInputs(const LogicalGet &get, const Expression &expression,
                                      unordered_set<idx_t> &checked_columns, const VISITOR &visit) {
	if (expression.GetExpressionClass() == ExpressionClass::BOUND_REF) {
		return false;
	}
	if (expression.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
		auto &ref = expression.Cast<BoundColumnRefExpression>();
		const auto &binding = ref.Binding();
		if (ref.Depth() || binding.table_index != get.table_index || !binding.column_index.IsValid() ||
		    binding.column_index >= get.GetColumnIds().size()) {
			return false;
		}
		const auto &column = get.GetColumnIndex(binding);
		if (ref.GetReturnType() != get.GetColumnType(column)) {
			return false;
		}
		visit(binding.column_index);
		if (get.function.supports_pushdown_type) {
			if (!get.bind_data || !column.HasPrimaryIndex()) {
				return false;
			} else if (checked_columns.insert(column.GetPrimaryIndex()).second) {
				return get.function.supports_pushdown_type(*get.bind_data, column.GetPrimaryIndex());
			}
		}
		return true;
	}
	bool supported = true;
	ExpressionIterator::EnumerateChildren(expression, [&](const Expression &child) {
		supported = supported && VisitScanExpressionInputs(get, child, checked_columns, visit);
	});
	return supported;
}

ProjectionIndex LogicalGet::GetExpressionColumn(const Expression &expression) const {
	ProjectionIndex column;
	bool supported = true;
	ExpressionIterator::VisitExpression<BoundColumnRefExpression>(expression, [&](const BoundColumnRefExpression &ref) {
		const auto &binding = ref.Binding();
		if (ref.Depth() || binding.table_index != table_index || !binding.column_index.IsValid() ||
		    binding.column_index >= column_ids.size() || (column.IsValid() && column != binding.column_index)) {
			supported = false;
			return;
		}
		column = binding.column_index;
	});
	return supported ? column : ProjectionIndex();
}

unique_ptr<ExpressionFilter> LogicalGet::BindPushdownExpression(ClientContext &context,
                                                                const Expression &expression) const {
	if (!SupportsFilterPushdown() || !function.pushdown_expression ||
	    expression.GetReturnType() != LogicalType::BOOLEAN) {
		return nullptr;
	}
	unordered_set<idx_t> checked_columns;
	bool has_input = false;
	if (!VisitScanExpressionInputs(*this, expression, checked_columns, [&](ProjectionIndex) { has_input = true; }) ||
	    !has_input) {
		return nullptr;
	}
	auto accepted = expression.Copy();
	ExpressionFilter::CopyVerificationStats(expression, *accepted);
	if (!function.pushdown_expression(context, *this, *accepted)) {
		return nullptr;
	}
	// The reader can rewrite the inputs. Assign slots in the order they occur in the accepted expression.
	vector<ProjectionIndex> columns;
	unordered_set<ProjectionIndex> additional_columns;
	auto collect = [&](ProjectionIndex input) {
		if (columns.empty() || (input != columns.front() && additional_columns.insert(input).second)) {
			columns.push_back(input);
		}
	};
	if (accepted->GetReturnType() != LogicalType::BOOLEAN || accepted->IsVolatile() ||
	    !VisitScanExpressionInputs(*this, *accepted, checked_columns, collect) || columns.empty()) {
		return nullptr;
	}
	auto bound = ExpressionFilter::ToScanExpression(std::move(accepted), *this,
	                                                array_ptr<const ProjectionIndex>(columns.data(), columns.size()));
	if (columns.size() == 1) {
		ExpressionFilter::BindToColumn(bound, GetColumnType(GetColumnIndex(columns[0])));
	}
	return make_uniq<ExpressionFilter>(std::move(bound), std::move(columns));
}

bool LogicalGet::CanReorderFilters() const {
	return table_filters.CanReorder();
}

column_t LogicalGet::GetAnyColumn() const {
	auto entry = virtual_columns.find(COLUMN_IDENTIFIER_EMPTY);
	if (entry != virtual_columns.end()) {
		// return the empty column if the projection supports it
		return COLUMN_IDENTIFIER_EMPTY;
	}
	entry = virtual_columns.find(COLUMN_IDENTIFIER_ROW_ID);
	if (entry != virtual_columns.end()) {
		// return the rowid column if the projection supports it
		return COLUMN_IDENTIFIER_ROW_ID;
	}
	// otherwise return the first column
	return 0;
}

void LogicalGet::ResolveTypes() {
	if (column_ids.empty()) {
		// no projection - we need to push a column
		column_ids.emplace_back(GetAnyColumn());
	}
	types.clear();
	if (projection_ids.empty()) {
		for (auto &index : column_ids) {
			types.push_back(GetColumnType(index));
		}
	} else {
		for (auto &proj_index : projection_ids) {
			auto &index = column_ids[proj_index];
			types.push_back(GetColumnType(index));
		}
	}
	if (!projected_input.empty()) {
		if (children.size() != 1) {
			throw InternalException("LogicalGet::project_input can only be set for table-in-out functions");
		}
		for (auto entry : projected_input) {
			D_ASSERT(entry < children[0]->types.size());
			types.push_back(children[0]->types[entry]);
		}
	}
}

bool LogicalGet::TryGetStorageIndex(const ColumnIndex &column_index, StorageIndex &out_index) const {
	if (column_index.IsRowIdColumn()) {
		return false;
	}
	if (column_index.IsVirtualColumn()) {
		return false;
	}

	auto table = GetTable();
	if (!table) {
		//! If there's no table we assume there's no mismatch between
		//! logical/storage index
		out_index = StorageIndex::FromColumnIndex(column_index);
		return true;
	}

	auto &column = table->GetColumn(LogicalIndex(column_index.GetPrimaryIndex()));
	if (column.Generated()) {
		//! This is a generated column, can't use the row group pruner
		return false;
	}
	out_index = table->GetStorageIndex(column_index);
	return true;
}

idx_t LogicalGet::EstimateRuntimeFilterInput() const {
	if (table_filters.HasMultiColumnFilters() && estimated_rows_before_mapped_filters.IsValid()) {
		return estimated_rows_before_mapped_filters.GetIndex();
	}
	return has_estimated_cardinality ? estimated_cardinality : 0;
}

idx_t LogicalGet::EstimateCardinality(ClientContext &context) {
	// join order optimizer does better cardinality estimation.
	if (has_estimated_cardinality) {
		return estimated_cardinality;
	}
	return EstimateSourceCardinality(context);
}

idx_t LogicalGet::EstimateSourceCardinality(ClientContext &context) {
	return EstimateSourceStatistics(context).estimated_cardinality;
}

NodeStatistics LogicalGet::EstimateSourceStatistics(ClientContext &context) {
	NodeStatistics result;
	// planning a LogicalGet consumes its bind data - the callbacks that require it must not be called,
	// while callbacks that accept a null bind data (e.g. the range functions) return no estimate anyway
	if (function.cardinality && bind_data) {
		auto node_stats = function.cardinality(context, bind_data.get());
		if (node_stats) {
			result = *node_stats;
		}
	}
	if (!result.has_estimated_cardinality) {
		result.has_estimated_cardinality = true;
		result.estimated_cardinality = children.empty() ? 1 : children[0]->EstimateCardinality(context);
	}
	return result;
}

void LogicalGet::SetScanOrder(unique_ptr<RowGroupOrderOptions> options) {
	if (!function.set_scan_order) {
		throw InternalException("LogicalGet::SetScanOrder called but function does not have scan order defined");
	}
	row_group_order_options = make_uniq<RowGroupOrderOptions>(*options);
	function.set_scan_order(std::move(options), bind_data);
}

void LogicalGet::SetPartitionsToScan(vector<idx_t> partition_indices) {
	if (!function.set_partitions_to_scan) {
		throw InternalException("LogicalGet::SetPartitionsToScan called but function is not defined");
	}
	scan_partition_indices = partition_indices;
	function.set_partitions_to_scan(std::move(partition_indices), bind_data);
}

void LogicalGet::Serialize(Serializer &serializer) const {
	if (bind_info) {
		throw NotImplementedException("Cannot serialize a table function with process-local bind input");
	}
	LogicalOperator::Serialize(serializer);
	serializer.WriteProperty(200, "table_index", table_index);
	serializer.WriteProperty(201, "returned_types", returned_types);
	serializer.WriteProperty(202, "names", names);
	/* [Deleted] (vector<column_t>) "column_ids" */
	serializer.WriteProperty(204, "projection_ids", projection_ids);
	serializer.WriteProperty(205, "table_filters", table_filters);
	FunctionSerializer::Serialize(serializer, function, bind_data.get());
	if (!function.HasSerializationCallbacks() || serializer.ShouldSerialize(StorageVersion::V2_0_0)) {
		serializer.WriteProperty(206, "parameters", parameters);
		serializer.WriteProperty(207, "named_parameters", named_parameters);
		serializer.WriteProperty(208, "input_table_types", input_table_types);
		serializer.WriteProperty(209, "input_table_names", input_table_names);
	}
	serializer.WriteProperty(210, "projected_input", projected_input);
	serializer.WritePropertyWithDefault(211, "column_indexes", column_ids);
	serializer.WritePropertyWithDefault(212, "extra_info", extra_info, ExtraOperatorInfo {});
	serializer.WritePropertyWithDefault<optional_idx>(213, "ordinality_idx", ordinality_idx);
	serializer.WritePropertyWithDefault<unique_ptr<RowGroupOrderOptions>>(214, "row_group_order_options",
	                                                                      row_group_order_options);
	serializer.WritePropertyWithDefault(215, "scan_partition_indices", scan_partition_indices, vector<idx_t>());
	serializer.WritePropertyWithDefault(216, "source_ordinality", source_ordinality,
	                                    OrdinalityType::WITHOUT_ORDINALITY);
	serializer.WriteProperty(217, "table_filters_by_projection", true);
	serializer.WritePropertyWithDefault(218, "has_pushed_projection", has_pushed_projection, false);
	serializer.WritePropertyWithDefault(219, "at_clause", at_clause);
	// a scan that is bound again is checked against the names of its first binding: older readers fail on the fields
	if (serializer.ShouldSerialize(StorageVersion::V2_1_0)) {
		serializer.WritePropertyWithDefault(220, "bound_names",
		                                    function.HasSerializationCallbacks() ? vector<Identifier>() : bound_names);
		serializer.WritePropertyWithDefault(
		    221, "bound_aliases", function.HasSerializationCallbacks() ? vector<Identifier>() : bound_aliases);
	}
}

//! A scan bound again from its call arguments has the full file list. File predicates the first binding consumed
//! are no longer in the plan, so they are pushed into the new binding again.
static void ReapplyFileFilters(ClientContext &context, LogicalGet &get) {
	auto &extra_info = get.extra_info;
	if (!extra_info.file_filter_expressions) {
		if (!extra_info.file_filters.empty()) {
			throw SerializationException("Table function %s consumed file filters that the plan does not hold",
			                             get.function.GetName());
		}
		return;
	}
	if (extra_info.file_filter_expressions->empty()) {
		return;
	}
	if (!get.function.pushdown_complex_filter) {
		throw SerializationException("Table function %s cannot take back its consumed file filters",
		                             get.function.GetName());
	}
	auto filters = std::move(*extra_info.file_filter_expressions);
	// the pushdown records what it consumes
	extra_info.file_filter_expressions.reset();
	extra_info.file_filters.clear();
	extra_info.total_files = optional_idx();
	extra_info.filtered_files = optional_idx();

	// the predicates name source columns, which the scan may no longer project
	auto projected_ids = get.GetColumnIds();
	vector<ColumnIndex> source_ids;
	for (idx_t i = 0; i < get.returned_types.size(); i++) {
		source_ids.emplace_back(i);
	}
	get.SetColumnIds(std::move(source_ids));
	for (auto &filter : filters) {
		filter = ExpressionIterator::PreorderReplace<BoundColumnRefExpression>(
		    std::move(filter), [&](const BoundColumnRefExpression &column) -> unique_ptr<Expression> {
			    auto binding = column.Binding();
			    if (binding.table_index != TableIndex(ExtraOperatorInfo::FILE_FILTER_TABLE_INDEX) ||
			        binding.column_index.GetIndex() >= get.returned_types.size()) {
				    throw SerializationException("Table function %s has a file filter on an unknown column",
				                                 get.function.GetName());
			    }
			    return column.WithBinding(ColumnBinding(get.table_index, binding.column_index));
		    });
	}
	// a filter is consumed against the files its predecessors left, which is how the first binding recorded them
	for (auto &filter : filters) {
		vector<unique_ptr<Expression>> pushed;
		pushed.push_back(std::move(filter));
		get.function.pushdown_complex_filter(context, get, get.bind_data.get(), pushed);
		if (!pushed.empty()) {
			get.SetColumnIds(std::move(projected_ids));
			throw SerializationException("Table function %s no longer consumes the file filter %s",
			                             get.function.GetName(), pushed[0]->ToString());
		}
	}
	get.SetColumnIds(std::move(projected_ids));
}

unique_ptr<LogicalOperator> LogicalGet::Deserialize(Deserializer &deserializer) {
	vector<column_t> legacy_column_ids;

	auto result = unique_ptr<LogicalGet>(new LogicalGet());
	deserializer.ReadProperty(200, "table_index", result->table_index);
	deserializer.ReadProperty(201, "returned_types", result->returned_types);
	deserializer.ReadProperty(202, "names", result->names);
	deserializer.ReadPropertyWithDefault(203, "column_ids", legacy_column_ids);
	deserializer.ReadProperty(204, "projection_ids", result->projection_ids);
	auto filters = deserializer.ReadProperty<SerializedTableFilters>(205, "table_filters");
	auto entry = FunctionSerializer::DeserializeTableFunction(deserializer);
	result->function = entry.first;
	auto &function = result->function;
	auto has_serialize = entry.second;
	unique_ptr<FunctionData> bind_data;
	if (has_serialize) {
		bind_data = FunctionSerializer::FunctionDeserialize(deserializer, function);
	}
	deserializer.ReadPropertyWithDefault(206, "parameters", result->parameters);
	deserializer.ReadPropertyWithDefault(207, "named_parameters", result->named_parameters);
	// a plan written by an older version holds only the arguments the call passed
	function.GetSignature().FillNamedDefaults(deserializer.Get<ClientContext &>(), result->named_parameters);
	deserializer.ReadPropertyWithDefault(208, "input_table_types", result->input_table_types);
	deserializer.ReadPropertyWithDefault(209, "input_table_names", result->input_table_names);
	deserializer.ReadProperty(210, "projected_input", result->projected_input);
	deserializer.ReadPropertyWithDefault(211, "column_indexes", result->column_ids);
	result->extra_info = deserializer.ReadPropertyWithExplicitDefault<ExtraOperatorInfo>(212, "extra_info", {});
	deserializer.ReadPropertyWithDefault<optional_idx>(213, "ordinality_idx", result->ordinality_idx);
	auto row_group_order_options =
	    deserializer.ReadPropertyWithDefault<unique_ptr<RowGroupOrderOptions>>(214, "row_group_order_options");
	auto scan_partition_indices =
	    deserializer.ReadPropertyWithExplicitDefault<vector<idx_t>>(215, "scan_partition_indices", vector<idx_t>());
	result->source_ordinality = deserializer.ReadPropertyWithExplicitDefault<OrdinalityType>(
	    216, "source_ordinality", OrdinalityType::WITHOUT_ORDINALITY);
	auto table_filters_by_projection =
	    deserializer.ReadPropertyWithExplicitDefault<bool>(217, "table_filters_by_projection", false);
	result->has_pushed_projection =
	    deserializer.ReadPropertyWithExplicitDefault<bool>(218, "has_pushed_projection", false);
	result->at_clause = deserializer.ReadPropertyWithDefault<unique_ptr<BoundAtClause>>(219, "at_clause");
	deserializer.ReadPropertyWithDefault(220, "bound_names", result->bound_names);
	deserializer.ReadPropertyWithDefault(221, "bound_aliases", result->bound_aliases);
	if (!legacy_column_ids.empty()) {
		if (!result->column_ids.empty()) {
			throw SerializationException(
			    "LogicalGet::Deserialize - either column_ids or column_indexes should be set - not both");
		}
		for (auto &col_id : legacy_column_ids) {
			result->column_ids.emplace_back(col_id);
		}
	}
	if (!table_filters_by_projection) {
		MapLegacyTableFilterKeys(*result, filters);
	}
	result->table_filters = filters.TakeFilters();
	auto &context = deserializer.Get<ClientContext &>();
	virtual_column_map_t virtual_columns;
	// a copy made by an optimizer pass is bound as before: only a plan document is checked against its first binding
	const bool is_document = deserializer.HasPolicy();
	if (!has_serialize) {
		TableFunctionRef empty_ref;
		if (is_document) {
			// a function can bind differently under an alias list
			empty_ref.column_name_alias = result->bound_aliases;
		} else {
			// the names below come from a binding without the alias list: a document of the copy binds the same way
			result->bound_aliases.clear();
		}
		TableFunctionBindInput input(result->parameters, result->named_parameters, result->input_table_types,
		                             result->input_table_names, function.function_info.get(), nullptr, result->function,
		                             empty_ref, nullptr);

		vector<LogicalType> bind_return_types;
		vector<Identifier> bind_names;
		if (!function.bind) {
			throw InternalException("Table function %s has neither bind nor (de)serialize", function.GetName());
		}
		bind_data = function.bind(context, input, bind_return_types, bind_names);
		// a plan written by an older version does not hold the names of its first binding
		auto check_names = is_document && !result->bound_names.empty();
		auto saved_names = std::move(result->bound_names);
		result->bound_names = bind_names;
		if (result->ordinality_idx.IsValid()) {
			// checked for every reader: the position becomes an iterator offset
			if (result->ordinality_idx.GetIndex() > bind_return_types.size()) {
				throw SerializationException("Table function deserialization failure in function %s - ordinality "
				                             "column at position %llu, but the function returns %llu columns",
				                             function.GetName(), result->ordinality_idx.GetIndex(),
				                             bind_return_types.size());
			}
			auto ordinality_pos = bind_return_types.begin() + NumericCast<int64_t>(result->ordinality_idx.GetIndex());
			bind_return_types.emplace(ordinality_pos, LogicalType::BIGINT);
			// keep the names aligned with the types
			auto ordinality_idx = result->ordinality_idx.GetIndex();
			auto bind_pos = NumericCast<int64_t>(MinValue<idx_t>(ordinality_idx, bind_names.size()));
			auto saved_pos = NumericCast<int64_t>(MinValue<idx_t>(ordinality_idx, saved_names.size()));
			bind_names.emplace(bind_names.begin() + bind_pos);
			saved_names.emplace(saved_names.begin() + saved_pos);
		}
		if (function.get_virtual_columns) {
			virtual_columns = function.get_virtual_columns(context, bind_data.get());
		}
		auto check_name = [&](idx_t idx) {
			if (!check_names) {
				return;
			}
			if (idx >= saved_names.size() || idx >= bind_names.size()) {
				throw SerializationException("Table function deserialization failure in function %s - column "
				                             "%llu has no name to compare",
				                             function.GetName(), idx);
			}
			if (!(saved_names[idx] == bind_names[idx])) {
				throw SerializationException("Table function deserialization failure in function %s - column "
				                             "%llu was serialized with name %s, but now has name %s",
				                             function.GetName(), idx, saved_names[idx], bind_names[idx]);
			}
		};
		for (auto &col_id : result->column_ids) {
			if (col_id.IsVirtualColumn()) {
				auto idx = col_id.GetPrimaryIndex();
				auto ventry = virtual_columns.find(idx);
				if (ventry == virtual_columns.end()) {
					throw SerializationException(
					    "Table function deserialization failure - could not find virtual column with id %d", idx);
				}
			} else {
				auto idx = col_id.GetPrimaryIndex();
				auto &ret_type = result->returned_types[idx];
				auto &col_name = result->names[idx];
				if (is_document && idx >= bind_return_types.size()) {
					throw SerializationException("Table function deserialization failure in function %s - column with "
					                             "name %s at position %llu is no longer returned, the function now "
					                             "returns %llu columns",
					                             function.GetName(), col_name, idx, bind_return_types.size());
				}
				if (bind_return_types[idx] != ret_type) {
					throw SerializationException("Table function deserialization failure in function %s - column with "
					                             "name %s was serialized with type %s, but now has type %s",
					                             function.GetName(), col_name, ret_type, bind_return_types[idx]);
				}
				check_name(idx);
			}
		}
		// consumed file filters name source columns that the scan may not read
		if (check_names && result->extra_info.file_filter_expressions) {
			for (auto &filter : *result->extra_info.file_filter_expressions) {
				if (!filter) {
					continue;
				}
				ExpressionIterator::VisitExpression<BoundColumnRefExpression>(
				    *filter, [&](const BoundColumnRefExpression &column) {
					    check_name(column.Binding().column_index.GetIndex());
				    });
			}
		}
		result->returned_types = std::move(bind_return_types);
	} else if (function.get_virtual_columns) {
		virtual_columns = function.get_virtual_columns(context, bind_data.get());
	}
	result->virtual_columns = std::move(virtual_columns);
	result->bind_data = std::move(bind_data);
	if (!has_serialize && is_document) {
		ReapplyFileFilters(context, *result);
	}
	ConvertLegacyTableFilters(*result);
	if (row_group_order_options) {
		result->SetScanOrder(std::move(row_group_order_options));
	}
	if (!scan_partition_indices.empty()) {
		result->SetPartitionsToScan(std::move(scan_partition_indices));
	}
	return std::move(result);
}

bool LogicalGet::RebindTableFilters(ClientContext &context) {
	table_filters.Verify(*this);
	if (!table_filters.HasMultiColumnFilters()) {
		return true;
	}
	reference_map_t<const ExpressionFilter, unique_ptr<ExpressionFilter>> bindings;
	const bool can_reorder = CanReorderFilters();
	for (const auto &filter : table_filters.GetMultiColumnFilters()) {
		const auto &stored = filter->Cast<ExpressionFilter>();
		if (ExpressionFilter::IsPruningOnlyExpression(*stored.expr)) {
			continue;
		}
		auto logical = stored.ToExpression(*this, array_ptr<const ProjectionIndex>(stored.GetColumnIndexes().data(),
		                                                                           stored.GetColumnIndexes().size()));
		auto bound = BindPushdownExpression(context, *logical);
		if (!bound || (stored.CanReorder() && !bound->CanReorder()) ||
		    (bound->GetColumnIndexes().size() == 1 && !can_reorder)) {
			// Rebinding must preserve the order in which filters can safely run.
			return false;
		}
		bindings.emplace(stored, std::move(bound));
	}
	// Replace the filters only after the reader has accepted all of them.
	table_filters.ReplaceFilters(bindings);
	return true;
}

vector<TableIndex> LogicalGet::GetTableIndex() const {
	return vector<TableIndex> {table_index};
}

string LogicalGet::GetName() const {
#ifdef DEBUG
	if (DBConfigOptions::debug_print_bindings) {
		return StringUtil::Upper(function.GetName().GetIdentifierName()) +
		       StringUtil::Format(" #%llu", table_index.index);
	}
#endif
	return StringUtil::Upper(function.GetName().GetIdentifierName());
}

} // namespace duckdb
