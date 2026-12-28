#include "duckdb/planner/binder.hpp"

#include "duckdb/catalog/catalog_entry/aggregate_function_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/macro_catalog_entry.hpp"
#include "duckdb/function/scalar_macro_function.hpp"
#include "duckdb/function/table_macro_function.hpp"
#include "duckdb/parser/parsed_data/create_macro_info.hpp"
#include "duckdb/catalog/catalog_entry/view_catalog_entry.hpp"
#include "duckdb/common/enums/cte_materialize.hpp"
#include "duckdb/parser/common_table_expression_info.hpp"
#include "duckdb/parser/expression/star_expression.hpp"
#include "duckdb/parser/tableref/basetableref.hpp"
#include "duckdb/common/enum_util.hpp"
#include "duckdb/common/helper.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/main/settings/sql.hpp"
#include "duckdb/optimizer/optimizer.hpp"
#include "duckdb/parser/expression/function_expression.hpp"
#include "duckdb/parser/expression/subquery_expression.hpp"
#include "duckdb/parser/parsed_expression_iterator.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/parser/query_node/list.hpp"
#include "duckdb/parser/query_node/select_node.hpp"
#include "duckdb/parser/query_node/delete_query_node.hpp"
#include "duckdb/parser/statement/list.hpp"
#include "duckdb/parser/tableref/list.hpp"
#include "duckdb/parser/tableref/table_function_ref.hpp"
#include "duckdb/planner/bound_query_node.hpp"
#include "duckdb/planner/expression.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression_binder/returning_binder.hpp"
#include "duckdb/planner/generated_column_plan.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/operator/logical_projection.hpp"
#include "duckdb/planner/operator/logical_sample.hpp"
#include "duckdb/planner/query_node/list.hpp"
#include "duckdb/planner/tableref/list.hpp"
#include "duckdb/storage/data_table.hpp"
#include "duckdb/common/types/uuid.hpp"

#include <algorithm>

namespace duckdb {

idx_t Binder::GetBinderDepth() const {
	return depth;
}

void Binder::IncreaseDepth() {
	depth++;
	auto max_expression_depth = Settings::Get<MaxExpressionDepthSetting>(context);
	if (depth > max_expression_depth) {
		throw BinderException("Max expression depth limit of %lld exceeded. Use \"SET max_expression_depth TO x\" to "
		                      "increase the maximum expression depth.",
		                      max_expression_depth);
	}
}

shared_ptr<Binder> Binder::CreateBinder(ClientContext &context, optional_ptr<Binder> parent, BinderType binder_type) {
	return shared_ptr<Binder>(new Binder(context, parent ? parent->shared_from_this() : nullptr, binder_type));
}

Binder::Binder(ClientContext &context, shared_ptr<Binder> parent_p, BinderType binder_type)
    : context(context), bind_context(*this), parent(std::move(parent_p)), binder_type(binder_type),
      global_binder_state(parent ? parent->global_binder_state : make_shared_ptr<GlobalBinderState>()),
      entry_retriever(context), depth(parent ? parent->GetBinderDepth() : 1) {
	IncreaseDepth();
	if (parent) {
		entry_retriever.Inherit(parent->entry_retriever);
		inside_subquery = parent->inside_subquery;

		// We have to inherit macro and lambda parameter bindings and from the parent binder, if there is a parent.
		macro_binding = parent->macro_binding;
		lambda_bindings = parent->lambda_bindings;
		if (binder_type != BinderType::VIEW_BINDER) {
			// inherit expression binders from parent
			active_binders = parent->active_binders;
		}
	}
}

BoundStatement Binder::Bind(SQLStatement &statement) {
	if (remote_binding_enabled) {
		remote_binding_enabled = false;
		remote_statement = TryRemoteStatement(statement);
		if (remote_statement) {
			return Bind(*remote_statement);
		}
	}
	switch (statement.type) {
	case StatementType::SELECT_STATEMENT:
		return Bind(statement.Cast<SelectStatement>());
	case StatementType::COPY_STATEMENT:
		return Bind(statement.Cast<CopyStatement>(), CopyToType::COPY_TO_FILE);
	case StatementType::INSERT_STATEMENT:
		return Bind(statement.Cast<InsertStatement>());
	case StatementType::DELETE_STATEMENT:
		return Bind(statement.Cast<DeleteStatement>());
	case StatementType::UPDATE_STATEMENT:
		return Bind(statement.Cast<UpdateStatement>());
	case StatementType::CREATE_STATEMENT:
		return Bind(statement.Cast<CreateStatement>());
	case StatementType::DROP_STATEMENT:
		return Bind(statement.Cast<DropStatement>());
	case StatementType::ALTER_STATEMENT:
		return Bind(statement.Cast<AlterStatement>());
	case StatementType::TRANSACTION_STATEMENT:
		return Bind(statement.Cast<TransactionStatement>());
	case StatementType::PRAGMA_STATEMENT:
		return Bind(statement.Cast<PragmaStatement>());
	case StatementType::EXPLAIN_STATEMENT:
		return Bind(statement.Cast<ExplainStatement>());
	case StatementType::VACUUM_STATEMENT:
		return Bind(statement.Cast<VacuumStatement>());
	case StatementType::CALL_STATEMENT:
		return Bind(statement.Cast<CallStatement>());
	case StatementType::EXPORT_STATEMENT:
		return Bind(statement.Cast<ExportStatement>());
	case StatementType::SET_STATEMENT:
		return Bind(statement.Cast<SetStatement>());
	case StatementType::LOAD_STATEMENT:
		return Bind(statement.Cast<LoadStatement>());
	case StatementType::EXTENSION_STATEMENT:
		return Bind(statement.Cast<ExtensionStatement>());
	case StatementType::PREPARE_STATEMENT:
		return Bind(statement.Cast<PrepareStatement>());
	case StatementType::EXECUTE_STATEMENT:
		return Bind(statement.Cast<ExecuteStatement>());
	case StatementType::LOGICAL_PLAN_STATEMENT:
		return Bind(statement.Cast<LogicalPlanStatement>());
	case StatementType::ATTACH_STATEMENT:
		return Bind(statement.Cast<AttachStatement>());
	case StatementType::DETACH_STATEMENT:
		return Bind(statement.Cast<DetachStatement>());
	case StatementType::COPY_DATABASE_STATEMENT:
		return Bind(statement.Cast<CopyDatabaseStatement>());
	case StatementType::UPDATE_EXTENSIONS_STATEMENT:
		return Bind(statement.Cast<UpdateExtensionsStatement>());
	case StatementType::MERGE_INTO_STATEMENT:
		return Bind(statement.Cast<MergeIntoStatement>());
	case StatementType::CONNECT_STATEMENT:
		return Bind(statement.Cast<ConnectStatement>());
	case StatementType::DISCONNECT_STATEMENT:
		return Bind(statement.Cast<DisconnectStatement>());
	case StatementType::EXTERNAL_RESOURCE_STATEMENT:
		return Bind(statement.Cast<ExternalResourceStatement>());
	default: // LCOV_EXCL_START
		throw NotImplementedException("Unimplemented statement type \"%s\" for Bind",
		                              StatementTypeToString(statement.type));
	} // LCOV_EXCL_STOP
}

BoundStatement Binder::Bind(QueryNode &node) {
	auto result = BindNode(node);
	if (result.plan && global_binder_state->has_generated_columns) {
		FinalizeTableBindings(result.plan);
	}
	return result;
}

BoundStatement Binder::Bind(TableRef &ref) {
	BoundStatement result;
	switch (ref.type) {
	case TableReferenceType::BASE_TABLE:
		result = Bind(ref.Cast<BaseTableRef>());
		break;
	case TableReferenceType::JOIN:
		result = Bind(ref.Cast<JoinRef>());
		break;
	case TableReferenceType::SUBQUERY:
		result = Bind(ref.Cast<SubqueryRef>());
		break;
	case TableReferenceType::EMPTY_FROM:
		result = Bind(ref.Cast<EmptyTableRef>());
		break;
	case TableReferenceType::TABLE_FUNCTION:
		result = Bind(ref.Cast<TableFunctionRef>());
		break;
	case TableReferenceType::EXPRESSION_LIST:
		result = Bind(ref.Cast<ExpressionListRef>());
		break;
	case TableReferenceType::COLUMN_DATA:
		result = Bind(ref.Cast<ColumnDataRef>());
		break;
	case TableReferenceType::PIVOT:
		result = Bind(ref.Cast<PivotRef>());
		break;
	case TableReferenceType::SHOW_REF:
		result = Bind(ref.Cast<ShowRef>());
		break;
	case TableReferenceType::MATCH_RECOGNIZE:
		result = Bind(ref.Cast<MatchRecognizeRef>());
		break;
	case TableReferenceType::BOUND_TABLE_REF:
		result = Bind(ref.Cast<BoundRefWrapper>());
		break;
	case TableReferenceType::CTE:
	case TableReferenceType::INVALID:
	default:
		throw InternalException("Unknown table ref type (%s)", EnumUtil::ToString(ref.type));
	}
	if (ref.sample) {
		result.plan = make_uniq<LogicalSample>(std::move(ref.sample), std::move(result.plan));
	}
	return result;
}

optional_ptr<CTEBinding> Binder::GetCTEBinding(const BindingAlias &name) {
	reference<Binder> current_binder(*this);
	optional_ptr<CTEBinding> result;
	while (true) {
		auto &current = current_binder.get();
		auto entry = current.bind_context.GetCTEBinding(name);
		if (entry) {
			// we only directly return the CTE if it can be referenced
			// if it cannot be referenced (circular reference) we keep going up the stack
			// to look for a CTE that can be referenced
			if (entry->CanBeReferenced()) {
				return entry;
			}
			result = entry;
		}
		if (!current.parent || current.binder_type != BinderType::REGULAR_BINDER) {
			break;
		}
		current_binder = *current.parent;
	}
	return result;
}

void Binder::AddBoundView(ViewCatalogEntry &view) {
	// check if the view is already bound
	auto current = this;
	while (current) {
		if (current->bound_views.find(view) != current->bound_views.end()) {
			throw BinderException("infinite recursion detected: attempting to recursively bind view %s", view.name);
		}
		current = current->parent.get();
	}
	bound_views.insert(view);
}

void Binder::AddBoundTableMacro(CatalogEntry &table_macro) {
	// check if the table macro is already being expanded
	auto current = this;
	while (current) {
		if (current->bound_table_macros.find(table_macro) != current->bound_table_macros.end()) {
			throw BinderException("infinite recursion detected: attempting to recursively expand table macro %s",
			                      table_macro.name);
		}
		current = current->parent.get();
	}
	bound_table_macros.insert(table_macro);
}

TableIndex Binder::GenerateTableIndex() {
	return TableIndex(global_binder_state->bound_tables++);
}

StatementProperties &Binder::GetStatementProperties() {
	return global_binder_state->prop;
}

optional_ptr<LogicalGet> Binder::GetPassthroughTableFunctionGet(LogicalOperator &op) {
	// Follow single-child projections down to a lone LOGICAL_GET; anything else is not a passthrough.
	auto *current = &op;
	while (true) {
		if (current->type == LogicalOperatorType::LOGICAL_GET) {
			return current->Cast<LogicalGet>();
		}
		if (current->type != LogicalOperatorType::LOGICAL_PROJECTION || current->children.size() != 1) {
			return nullptr;
		}
		current = current->children[0].get();
	}
}

optional_ptr<BoundParameterMap> Binder::GetParameters() {
	return global_binder_state->parameters;
}

void Binder::SetParameters(BoundParameterMap &parameters) {
	global_binder_state->parameters = parameters;
}

void Binder::SetStatementParameters(const identifier_map_t<idx_t> &statement_parameters) {
	global_binder_state->statement_parameters = statement_parameters;
}

bool Binder::StatementHasParameter(const Identifier &identifier) const {
	return global_binder_state->statement_parameters.count(identifier) > 0;
}

void Binder::SetInsideSubquery() {
	inside_subquery = true;
}

bool Binder::IsInsideSubquery() const {
	return inside_subquery;
}

void Binder::SetBindingIndexKey(bool binding_index_key_p) {
	binding_index_key = binding_index_key_p;
}

bool Binder::IsBindingIndexKey() const {
	return binding_index_key;
}

DecimalWidthLimit Binder::GetDecimalWidthLimit() const {
	if (decimal_width_limit) {
		return *decimal_width_limit;
	}
	return DecimalWidthLimit::FromSetting(context);
}

optional_ptr<const DecimalWidthLimit> Binder::GetFixedDecimalWidthLimit() const {
	return decimal_width_limit;
}

void Binder::SetDecimalWidthLimit(optional_ptr<const DecimalWidthLimit> limit) {
	decimal_width_limit = limit;
}

void Binder::SetBindingTrySubquery() {
	binding_try_subquery = true;
}

bool Binder::IsBindingTrySubquery() const {
	return binding_try_subquery;
}

const TrySubqueryPlanIndexes &Binder::GetTrySubqueryPlanIndexes() const {
	return try_subquery_plan_indexes;
}

TrySubqueryPlanIndexes &Binder::GetTrySubqueryPlanIndexesMutable() {
	return try_subquery_plan_indexes;
}

void Binder::BeginSubqueryBind(Binder &parent, ExpressionBinder &binder) {
	// this binder already inherited a copy of the enclosing scopes when it was created, so replace them
	// rather than appending the parent's on top: appending would list every scope twice per level of
	// nesting, growing the chain as 2^depth and making the index of a scope no longer unique
	active_binders = parent.active_binders;
	// the scope that is binding the subquery encloses it
	active_binders.push_back(binder);
}

void Binder::FinishSubqueryBind() {
	active_binders.clear();
}

ExpressionBinder &Binder::GetInnermostScope() {
	return active_binders.back();
}

bool Binder::HasEnclosingScope() {
	return !active_binders.empty();
}

const vector<reference<ExpressionBinder>> &Binder::GetEnclosingScopes() const {
	return active_binders;
}

void Binder::PushScope(ExpressionBinder &binder) {
	active_binders.push_back(binder);
}

void Binder::PopScope() {
	active_binders.pop_back();
}

vector<reference<ExpressionBinder>> Binder::SaveScopesAfter(idx_t count) {
	vector<reference<ExpressionBinder>> result;
	for (idx_t i = count; i < active_binders.size(); i++) {
		result.push_back(active_binders[i]);
	}
	active_binders.erase(active_binders.begin() + UnsafeNumericCast<int64_t>(count), active_binders.end());
	return result;
}

void Binder::RestoreScopes(const vector<reference<ExpressionBinder>> &scopes) {
	for (auto &scope : scopes) {
		active_binders.push_back(scope);
	}
}

void Binder::AddUsingBindingSet(unique_ptr<UsingColumnSet> set) {
	global_binder_state->using_column_sets.push_back(std::move(set));
}

void Binder::MoveCorrelatedExpressions(Binder &other) {
	MergeCorrelatedColumns(other.correlated_columns);
	other.correlated_columns.clear();
}

void Binder::MergeCorrelatedColumns(CorrelatedColumns &other) {
	for (idx_t i = 0; i < other.size(); i++) {
		AddCorrelatedColumn(other[i]);
	}
}

void Binder::AddCorrelatedColumn(const CorrelatedColumnInfo &info) {
	// we only add correlated columns to the list if they are not already there
	if (std::find(correlated_columns.begin(), correlated_columns.end(), info) == correlated_columns.end()) {
		correlated_columns.AddColumn(info);
	}
}

optional_ptr<Binding> Binder::GetMatchingBinding(const Identifier &table_name, const Identifier &column_name,
                                                 ErrorData &error) {
	Identifier empty_schema;
	return GetMatchingBinding(empty_schema, table_name, column_name, error);
}

optional_ptr<Binding> Binder::GetMatchingBinding(const Identifier &schema_name, const Identifier &table_name,
                                                 const Identifier &column_name, ErrorData &error) {
	Identifier empty_catalog;
	return GetMatchingBinding(empty_catalog, schema_name, table_name, column_name, error);
}

optional_ptr<Binding> Binder::GetMatchingBinding(const Identifier &catalog_name, const Identifier &schema_name,
                                                 const Identifier &table_name, const Identifier &column_name,
                                                 ErrorData &error) {
	BindingAlias alias(catalog_name, schema_name, table_name);
	return GetMatchingBinding(alias, column_name, error);
}

optional_ptr<Binding> Binder::GetMatchingBinding(const BindingAlias &alias, const Identifier &column_name,
                                                 ErrorData &error) {
	if (macro_binding && alias.GetSchemaPath().empty() && alias.GetCatalog().empty() &&
	    alias.GetAlias() == macro_binding->GetAlias()) {
		return optional_ptr<Binding>(macro_binding.get());
	}
	return bind_context.GetBinding(alias, column_name, error);
}

void Binder::SetBindingMode(BindingMode mode) {
	global_binder_state->mode = mode;
}

BindingMode Binder::GetBindingMode() {
	return global_binder_state->mode;
}

void Binder::SetCanContainNulls(bool can_contain_nulls_p) {
	legacy_can_contain_nulls = can_contain_nulls_p;
}

bool Binder::CanContainNulls() const {
	if (!Settings::Get<LegacyDisableNullTypeSetting>(context)) {
		// if this legacy setting is not enabled nulls are not special - they can just occur anywhere
		return true;
	}
	return legacy_can_contain_nulls;
}

void Binder::SetAlwaysRequireRebind() {
	auto &properties = GetStatementProperties();
	properties.always_require_rebind = true;
}

void Binder::SetExtractsEmptyMemberName() {
	global_binder_state->extracts_empty_member_name = true;
}

bool Binder::ExtractsEmptyMemberName() const {
	return global_binder_state->extracts_empty_member_name;
}

void Binder::ResetExtractsEmptyMemberName() {
	global_binder_state->extracts_empty_member_name = false;
}

void Binder::AddTableName(string table_name) {
	global_binder_state->table_names.insert(std::move(table_name));
}

void Binder::AddReplacementScan(const Identifier &table_name, unique_ptr<TableRef> replacement) {
	auto it = global_binder_state->replacement_scans.find(table_name);
	replacement->column_name_alias.clear();
	replacement->alias.clear();
	if (it == global_binder_state->replacement_scans.end()) {
		global_binder_state->replacement_scans[table_name] = std::move(replacement);
	} else {
		// A replacement scan by this name was previously registered, we can just use it
	}
}

const unordered_set<string> &Binder::GetTableNames() {
	return global_binder_state->table_names;
}

identifier_map_t<unique_ptr<TableRef>> &Binder::GetReplacementScans() {
	return global_binder_state->replacement_scans;
}

// FIXME: this is extremely naive
static void VerifyNotExcluded(const ParsedExpression &root_expr) {
	ParsedExpressionIterator::VisitExpression<ColumnRefExpression>(
	    root_expr, [&](const ColumnRefExpression &column_ref) {
		    if (!column_ref.IsQualified()) {
			    return;
		    }
		    // the table qualifier is the component directly before the column name
		    auto &names = column_ref.ColumnNames();
		    if (names[names.size() - 2] == "excluded") {
			    throw NotImplementedException(
			        "'excluded' qualified columns are not supported in the RETURNING clause yet");
		    }
	    });
}

void Binder::BindDeleteColumns(TableCatalogEntry &table, LogicalGet &get, bool returning,
                               const vector<column_t> &returning_generated_columns, vector<idx_t> &slots,
                               optional_ptr<vector<unique_ptr<Expression>>> projection) {
	unordered_set<column_t> indexed;
	if (!returning) {
		if (!table.IsDuckTable()) {
			return;
		}
		indexed = table.GetStorage().GetDataTableInfo()->GetIndexes().GetUniqueIndexColumns();
		if (indexed.empty()) {
			return;
		}
	}

	// Reuse existing scan slots, including generated values read by the predicate.
	auto &columns = table.GetColumns();
	vector<ProjectionIndex> scan_slots(columns.LogicalColumnCount());
	auto &ids = get.GetColumnIds();
	for (idx_t i = 0; i < ids.size(); i++) {
		if (!ids[i].IsVirtualColumn()) {
			scan_slots[ids[i].GetPrimaryIndex()] = ProjectionIndex(i);
		}
	}
	auto request = [&](column_t id) {
		auto &slot = scan_slots[id];
		if (!slot.IsValid()) {
			slot = get.AddColumnId(id);
		}
		if (!projection) {
			return slot.GetIndex();
		}
		auto ref =
		    make_uniq<BoundColumnRefExpression>(get.GetColumnType(ids[slot]), ColumnBinding(get.table_index, slot));
		return ColumnBinding::PushExpression(*projection, std::move(ref)).GetIndex();
	};

	// Index maintenance needs only a sparse subset of the stored columns.
	slots.resize(columns.PhysicalColumnCount(), DConstants::INVALID_INDEX);
	if (!returning) {
		for (auto storage_id : indexed) {
			slots[storage_id] = request(columns.PhysicalToLogical(PhysicalIndex(storage_id)).index);
		}
		return;
	}
	for (auto &column : columns.Physical()) {
		slots[column.StorageOid()] = request(column.Oid());
	}
	for (auto id : returning_generated_columns) {
		slots.push_back(request(id));
	}
}

BoundStatement Binder::BindReturning(vector<unique_ptr<ParsedExpression>> returning_list, TableCatalogEntry &table,
                                     const Identifier &alias, TableIndex table_index,
                                     vector<column_t> &returning_generated_columns,
                                     virtual_column_map_t virtual_columns) {
	auto &columns = table.GetColumns();
	auto bound_columns = vector<ColumnIndex>::WithCapacity(columns.PhysicalColumnCount());
	for (auto &col : columns.Physical()) {
		bound_columns.emplace_back(col.Logical().index);
	}
	const bool provide_values = GeneratedColumnPlan::AppliesTo(table);
	auto result = BindReturningProjection(std::move(returning_list), table, alias, table_index,
	                                      std::move(virtual_columns), bound_columns, provide_values);
	GetStatementProperties().return_type = StatementReturnType::QUERY_RESULT;
	if (!provide_values) {
		return result;
	}
	// The actions emit generated values in request order, followed by any virtual columns.
	auto stored_count = columns.PhysicalColumnCount();
	bool reorder = false;
	for (idx_t i = stored_count; i < bound_columns.size(); i++) {
		if (!bound_columns[i].IsVirtualColumn()) {
			reorder |= i != stored_count + returning_generated_columns.size();
			returning_generated_columns.push_back(bound_columns[i].GetPrimaryIndex());
		}
	}
	if (reorder) {
		auto bindings = LogicalOperator::GenerateColumnBindings(table_index, bound_columns.size());
		idx_t next_generated = stored_count;
		idx_t next_virtual = stored_count + returning_generated_columns.size();
		for (idx_t i = stored_count; i < bound_columns.size(); i++) {
			bindings[i].column_index =
			    ProjectionIndex(bound_columns[i].IsVirtualColumn() ? next_virtual++ : next_generated++);
		}
		RebindReturning(result, table_index, bindings);
	}
	return result;
}

void Binder::RebindReturning(BoundStatement &returning, TableIndex table_index, const vector<ColumnBinding> &bindings) {
	for (auto &expr : returning.plan->expressions) {
		expr = ExpressionIterator::PreorderReplace<BoundColumnRefExpression>(
		    std::move(expr), [&](const BoundColumnRefExpression &ref) -> unique_ptr<Expression> {
			    if (ref.Binding().table_index != table_index) {
				    return nullptr;
			    }
			    return ref.WithBinding(bindings[ref.Binding().column_index]);
		    });
	}
}

BoundStatement Binder::BindReturningProjection(vector<unique_ptr<ParsedExpression>> returning_list,
                                               TableCatalogEntry &table, const Identifier &alias,
                                               TableIndex table_index, virtual_column_map_t virtual_columns,
                                               vector<ColumnIndex> &bound_columns, bool provides_generated_columns) {
	auto binder = Binder::CreateBinder(context);
	binder->InheritScopedMacros(*this);
	auto &columns = table.GetColumns();
	auto &binding =
	    binder->bind_context.AddBaseTable(table_index, alias, columns.GetColumnIdentifiers(), columns.GetColumnTypes(),
	                                      bound_columns, table, std::move(virtual_columns));
	binding.provides_generated_columns = provides_generated_columns;
	ReturningBinder returning_binder(*binder, context);

	vector<unique_ptr<ParsedExpression>> new_returning_list;
	BoundStatement result;
	binder->ExpandStarExpressions(returning_list, new_returning_list);
	auto projection_expressions = vector<unique_ptr<Expression>>::WithCapacity(new_returning_list.size());
	result.names.reserve(new_returning_list.size());
	result.types.reserve(new_returning_list.size());
	for (auto &returning_expr : new_returning_list) {
		VerifyNotExcluded(*returning_expr);
		LogicalType result_type;
		auto expr = returning_binder.Bind(*returning_expr, &result_type);
		result.names.push_back(expr->GetName());
		result.types.push_back(std::move(result_type));
		projection_expressions.push_back(std::move(expr));
	}
	if (new_returning_list.empty()) {
		throw BinderException("RETURNING list is empty!");
	}
	auto projection = make_uniq<LogicalProjection>(GenerateTableIndex(), std::move(projection_expressions));
	D_ASSERT(result.types.size() == result.names.size());
	result.plan = std::move(projection);
	return result;
}

optional_ptr<CatalogEntry> Binder::GetCatalogEntry(const Identifier &catalog, const Identifier &schema,
                                                   const EntryLookupInfo &lookup_info,
                                                   OnEntryNotFound on_entry_not_found) {
	return GetCatalogEntry(
	    EntryLookupInfo(lookup_info, QualifiedName(catalog, schema, lookup_info.GetEntryIdentifier())),
	    on_entry_not_found);
}

optional_ptr<CatalogEntry> Binder::GetCatalogEntry(const EntryLookupInfo &lookup_info,
                                                   OnEntryNotFound on_entry_not_found) {
	auto scoped_macro = FindScopedMacro(lookup_info);
	if (scoped_macro) {
		return scoped_macro;
	}
	return entry_retriever.GetEntry(lookup_info, on_entry_not_found);
}

optional_ptr<CatalogEntry> Binder::FindScopedMacro(const EntryLookupInfo &lookup_info) {
	auto lookup_type = lookup_info.GetCatalogType();
	if (lookup_type != CatalogType::SCALAR_FUNCTION_ENTRY && lookup_type != CatalogType::AGGREGATE_FUNCTION_ENTRY &&
	    lookup_type != CatalogType::TABLE_FUNCTION_ENTRY) {
		return nullptr;
	}
	if (!IsInvalidCatalog(lookup_info.GetCatalog()) || !IsInvalidSchema(lookup_info.GetSchema())) {
		// scoped macros cannot be qualified
		return nullptr;
	}
	// a scalar macro shadows the scalar and aggregate functions of its name, like a catalog macro
	auto macro_type =
	    lookup_type == CatalogType::TABLE_FUNCTION_ENTRY ? CatalogType::TABLE_MACRO_ENTRY : CatalogType::MACRO_ENTRY;
	optional_ptr<Binder> current = this;
	while (current) {
		if (current->catalog_owned_binding_depth > 0) {
			// SQL owned by the catalog sees none of the macros visible where it is inlined
			break;
		}
		// the innermost definition wins
		for (auto it = current->scoped_macros.rbegin(); it != current->scoped_macros.rend(); ++it) {
			auto &macro = **it;
			if (macro.type == macro_type && macro.name == lookup_info.GetEntryIdentifier()) {
				return macro;
			}
		}
		if (current->binder_type == BinderType::VIEW_BINDER || current->hide_enclosing_scoped_macros) {
			// the body of a view cannot see the macros of the query that references it
			break;
		}
		current = current->parent ? current->parent.get() : current->scoped_macro_scope;
	}
	return nullptr;
}

bool Binder::HasVisibleScopedMacros() {
	optional_ptr<Binder> current = this;
	while (current) {
		if (current->catalog_owned_binding_depth > 0) {
			return false;
		}
		if (!current->scoped_macros.empty()) {
			return true;
		}
		if (current->binder_type == BinderType::VIEW_BINDER || current->hide_enclosing_scoped_macros) {
			return false;
		}
		current = current->parent ? current->parent.get() : current->scoped_macro_scope;
	}
	return false;
}

void Binder::InheritScopedMacros(Binder &scope) {
	D_ASSERT(!parent);
	scoped_macro_scope = &scope;
}

void Binder::HideEnclosingScopedMacros() {
	hide_enclosing_scoped_macros = true;
}

void Binder::MarkCatalogOwned(ParsedExpression &expr) {
	// a work list instead of recursion, the expression tree is user data
	vector<reference<ParsedExpression>> work;
	work.emplace_back(expr);
	while (!work.empty()) {
		auto &current = work.back().get();
		work.pop_back();
		if (current.GetExpressionClass() == ExpressionClass::FUNCTION) {
			current.Cast<FunctionExpression>().SetCatalogOwned();
		}
		ParsedExpressionIterator::EnumerateChildren(current,
		                                            [&](ParsedExpression &child) { work.emplace_back(child); });
	}
}

void Binder::BeginCatalogOwnedBinding() {
	catalog_owned_binding_depth++;
}

void Binder::EndCatalogOwnedBinding() {
	D_ASSERT(catalog_owned_binding_depth > 0);
	catalog_owned_binding_depth--;
}

void Binder::AddScopedMacros(const CommonTableExpressionMap &cte_map) {
	if (cte_map.macros.empty()) {
		return;
	}
	auto &catalog = Catalog::GetSystemCatalog(context);
	auto &schema = catalog.GetSchema(context, DEFAULT_SCHEMA);
	for (auto &cte_macro : cte_map.macros) {
		auto is_table_macro = cte_macro.IsTableMacro();
		auto info =
		    make_uniq<CreateMacroInfo>(is_table_macro ? CatalogType::TABLE_MACRO_ENTRY : CatalogType::MACRO_ENTRY);
		info->SetQualifiedName(QualifiedName(cte_macro.name));
		vector<vector<LogicalType>> signatures;
		for (auto &original : cte_macro.functions) {
			auto function = original->Copy();
			identifier_map_t<Value> default_values;
			BindMacroDefinition(*function, info->type, default_values);
			auto signature = function->types;
			for (auto &existing : signatures) {
				if (existing == signature) {
					throw BinderException(
					    "Ambiguity in macro overloads - macro %s() has multiple definitions with the same parameters",
					    cte_macro.name);
				}
			}
			signatures.push_back(std::move(signature));
			info->macros.push_back(std::move(function));
		}
		scoped_macros.push_back(MacroCatalogEntry::Create(catalog, schema, *info));
	}
}

//! Create a binder whose catalog search path is anchored to the table's catalog+schema
shared_ptr<Binder> Binder::CreateBinderWithSearchPath(const Identifier &catalog_name,
                                                      const vector<Identifier> &schema_path) {
	shared_ptr<Binder> new_binder = Binder::CreateBinder(context, this);

	vector<CatalogSearchEntry> search_path;

	search_path.push_back(CatalogSearchEntry::FromSchemaPath(catalog_name, schema_path));
	if (schema_path.size() != 1 || schema_path[0] != DEFAULT_SCHEMA) {
		search_path.emplace_back(catalog_name, DEFAULT_SCHEMA);
	}
	new_binder->entry_retriever.SetSearchPath(std::move(search_path));
	return new_binder;
}

} // namespace duckdb
