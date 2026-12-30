#include "duckdb/common/optional_idx.hpp"
#include "duckdb/execution/expression_executor.hpp"
#include "duckdb/parser/expression/star_expression.hpp"
#include "duckdb/parser/query_node/select_node.hpp"
#include "duckdb/parser/statement/external_resource_statement.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/expression/bound_cast_expression.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression_binder/table_function_binder.hpp"
#include "duckdb/main/settings/security.hpp"
#include "duckdb/planner/operator/logical_external_resource.hpp"
#include "duckdb/planner/operator/logical_projection.hpp"

namespace duckdb {

Value Binder::BindExternalResourceValue(const ParsedExpression &expr) {
	TableFunctionBinder binder(*this, context, "External resource", "External resource parameter");
	auto bound = binder.Bind(expr);
	return ExpressionExecutor::EvaluateScalar(context, *bound, true);
}

void Binder::BindExternalResourceParams(case_insensitive_map_t<unique_ptr<ParsedExpression>> &parsed_params,
                                        unordered_map<string, Value> &params) {
	for (auto &entry : parsed_params) {
		params[entry.first] = BindExternalResourceValue(*entry.second);
	}
}

static void SetRecordResult(BoundStatement &result) {
	result.types = BoundExternalResource::GetResultTypes();
	result.names = BoundExternalResource::GetResultNames();
}

//! REGISTER EXTERNAL RESOURCES FROM <source>: bind `SELECT * FROM <source>` once and project the columns
//! type, handle, name and teardown out of it by name, cast to the registry's types - a reference bound against
//! the source could match a table or alias of a column's name when the column is absent. `teardown` is optional
//! and reads as NULL when the source has no such column. The statement returns (status, name, type, handle)
//! per source row.
BoundStatement Binder::BindRegisterExternalResourcesFrom(ExternalResourceStatement &stmt) {
	// The source's own errors, a missing column of its own included, pass through unchanged.
	auto select_node = make_uniq<SelectNode>();
	select_node->select_list.push_back(make_uniq<StarExpression>());
	select_node->from_table = stmt.source->Copy();
	auto source = Binder::CreateBinder(context, *this)->Bind(*select_node);
	auto source_bindings = source.plan->GetColumnBindings();

	//! The source's single column of that name as a bound reference, or nullptr when the source has none.
	auto find_column = [&](const char *column_name) -> unique_ptr<Expression> {
		optional_idx found;
		for (idx_t i = 0; i < source.names.size(); i++) {
			if (!(source.names[i] == column_name)) {
				continue;
			}
			if (found.IsValid()) {
				throw BinderException("REGISTER EXTERNAL RESOURCES FROM: the source has more than one column "
				                      "named \"%s\"",
				                      column_name);
			}
			found = i;
		}
		if (!found.IsValid()) {
			return nullptr;
		}
		auto index = found.GetIndex();
		return make_uniq<BoundColumnRefExpression>(source.types[index], source_bindings[index]);
	};
	vector<unique_ptr<Expression>> columns;
	auto add_column = [&](const char *column_name, const LogicalType &type, bool required) {
		auto column = find_column(column_name);
		if (!column) {
			if (required) {
				throw BinderException("REGISTER EXTERNAL RESOURCES FROM: the source needs the columns type, handle "
				                      "and name (as listed by SHOW ALL EXTERNAL RESOURCES), but has no column \"%s\"",
				                      column_name);
			}
			// A source without the column keeps the current behavior for every row.
			column = make_uniq<BoundConstantExpression>(Value(type));
		}
		columns.push_back(BoundCastExpression::AddCastToType(context, std::move(column), type));
	};
	add_column("type", LogicalType::VARCHAR, true);
	add_column("handle", LogicalType::MAP(LogicalType::VARCHAR, LogicalType::VARCHAR), true);
	add_column("name", LogicalType::VARCHAR, true);
	add_column("teardown", LogicalType::BOOLEAN, false);
	auto projection = make_uniq<LogicalProjection>(GenerateTableIndex(), std::move(columns));
	projection->children.push_back(std::move(source.plan));

	BoundExternalResource data;
	data.operation = ExternalResourceOperation::REGISTER;
	BoundStatement result;
	SetRecordResult(result);
	result.plan = make_uniq<LogicalExternalResource>(std::move(data), GenerateTableIndex());
	result.plan->children.push_back(std::move(projection));

	auto &properties = GetStatementProperties();
	properties.return_type = StatementReturnType::QUERY_RESULT;
	return result;
}

BoundStatement Binder::Bind(ExternalResourceStatement &stmt) {
	// External resources exist outside the database - with external access disabled every verb is refused up
	// front, including the ones that only record what would be reached out to later (REGISTER, in both forms).
	if (!Settings::Get<EnableExternalAccessSetting>(context)) {
		throw PermissionException("External resources are disabled through configuration");
	}
	if (stmt.source) {
		return BindRegisterExternalResourcesFrom(stmt);
	}
	BoundStatement result;
	SetRecordResult(result);

	BoundExternalResource data;
	data.operation = stmt.operation;
	if (stmt.name.IsSet()) {
		data.name = stmt.name.GetIdentifierName();
	}

	// A durable resource is registered under its name, so every verb needs one.
	if (data.name.empty()) {
		throw BinderException("EXTERNAL RESOURCE requires a name (AS <name>)");
	}

	if (stmt.operation != ExternalResourceOperation::DESTROY) {
		// CREATE / REGISTER: the resource type is a string literal; only the create params need resolving.
		data.type = stmt.type;
		BindExternalResourceParams(stmt.options, data.params);
		if (stmt.operation == ExternalResourceOperation::REGISTER) {
			data.handle = BindExternalResourceValue(*stmt.handle);
			// The handle is recorded as-is, so it is normalized to the registry's MAP shape here. Cast with
			// the context, so a cast an extension registers (e.g. JSON to MAP) works like it does in the
			// bulk form and in create_external_resource.
			data.handle = data.handle.CastAs(context, LogicalType::MAP(LogicalType::VARCHAR, LogicalType::VARCHAR));
			// Checked after the cast: a non-NULL value can cast to NULL (a JSON null does), and a record
			// without a handle would make ATTACH provision a new resource nothing tears down.
			if (data.handle.IsNull()) {
				throw BinderException("REGISTER EXTERNAL RESOURCE: the handle must not be NULL");
			}
		}
	}

	result.plan = make_uniq<LogicalExternalResource>(std::move(data), GenerateTableIndex());

	auto &properties = GetStatementProperties();
	properties.return_type = StatementReturnType::QUERY_RESULT;
	return result;
}

} // namespace duckdb
