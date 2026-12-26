#include "duckdb/common/error_data.hpp"
#include "duckdb/execution/expression_executor.hpp"
#include "duckdb/parser/expression/cast_expression.hpp"
#include "duckdb/parser/expression/columnref_expression.hpp"
#include "duckdb/parser/expression/constant_expression.hpp"
#include "duckdb/parser/expression/star_expression.hpp"
#include "duckdb/parser/query_node/select_node.hpp"
#include "duckdb/parser/statement/external_resource_statement.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/expression_binder/table_function_binder.hpp"
#include "duckdb/main/settings/security.hpp"
#include "duckdb/planner/operator/logical_external_resource.hpp"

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

//! The select list `type, handle, name, teardown FROM <source>`, cast to the registry's types; without
//! `with_teardown` the optional teardown column reads as NULL.
static unique_ptr<SelectNode> RegisterSourceSelect(const ExternalResourceStatement &stmt, bool with_teardown) {
	auto select_node = make_uniq<SelectNode>();
	auto add_column = [&](const string &name, const LogicalType &type) {
		auto column = make_uniq<CastExpression>(type, make_uniq<ColumnRefExpression>(Identifier(name)));
		// Not the column's own name: a source missing it would then find the alias as a lateral column
		// alias and report a self-reference instead of the missing column.
		column->SetAlias(Identifier("__register_" + name));
		select_node->select_list.push_back(std::move(column));
	};
	add_column("type", LogicalType::VARCHAR);
	add_column("handle", LogicalType::MAP(LogicalType::VARCHAR, LogicalType::VARCHAR));
	add_column("name", LogicalType::VARCHAR);
	if (with_teardown) {
		add_column("teardown", LogicalType::BOOLEAN);
	} else {
		// A source without the column keeps the current behavior for every row.
		auto null_teardown = make_uniq<CastExpression>(LogicalType::BOOLEAN, ConstantExpression::Null());
		null_teardown->SetAlias(Identifier("__register_teardown"));
		select_node->select_list.push_back(std::move(null_teardown));
	}
	select_node->from_table = stmt.source->Copy();
	return select_node;
}

//! The column a binder error reports as not found, or empty for any other error.
static string ColumnNotFound(const ErrorData &error) {
	if (error.Type() != ExceptionType::BINDER) {
		return string();
	}
	auto &extra_info = error.ExtraInfo();
	auto subtype = extra_info.find("error_subtype");
	if (subtype == extra_info.end() || subtype->second != "COLUMN_NOT_FOUND") {
		return string();
	}
	auto column = extra_info.find("name");
	return column == extra_info.end() ? string() : column->second;
}

//! Whether the bare source binds by itself: a missing column it reports is then its own, not one of ours.
static bool SourceBinds(ClientContext &context, const ExternalResourceStatement &stmt) {
	auto probe = make_uniq<SelectNode>();
	probe->select_list.push_back(make_uniq<StarExpression>());
	probe->from_table = stmt.source->Copy();
	try {
		Binder::CreateBinder(context)->Bind(*probe);
		return true;
	} catch (std::exception &) {
		return false;
	}
}

//! REGISTER EXTERNAL RESOURCES FROM <source>: bind `SELECT type, handle, name, teardown FROM <source>` as the
//! child of the operator, cast to the registry's types; `teardown` is optional and reads as NULL when the
//! source has no such column. The statement returns (status, name, type, handle) per source row.
BoundStatement Binder::BindRegisterExternalResourcesFrom(ExternalResourceStatement &stmt) {
	// Bind with the optional teardown column first, so a source that has it - a saved listing - binds once.
	// Each attempt binds on a child binder of its own: a failed bind leaves its bindings behind.
	BoundStatement source;
	try {
		source = Binder::CreateBinder(context, *this)->Bind(*RegisterSourceSelect(stmt, true));
	} catch (std::exception &ex) {
		ErrorData error(ex);
		auto column = ColumnNotFound(error);
		if (column == "teardown") {
			// Only the optional column was missing: bind again without it. A teardown the source misses
			// deeper inside itself fails this bind too, with the source's own error.
			source = Binder::CreateBinder(context, *this)->Bind(*RegisterSourceSelect(stmt, false));
		} else if ((column == "type" || column == "handle" || column == "name") && SourceBinds(context, stmt)) {
			// A key column the source misses gets the explanatory error - but only when the bare source
			// binds by itself: a missing column merely named like a key column inside a subquery of the
			// source is the source's own error, like any other (a bad WHERE reference, say), and passes
			// through unchanged.
			throw BinderException("REGISTER EXTERNAL RESOURCES FROM: the source needs the columns type, handle and "
			                      "name (as listed by SHOW ALL EXTERNAL RESOURCES): %s",
			                      error.RawMessage());
		} else {
			throw;
		}
	}

	BoundExternalResource data;
	data.operation = ExternalResourceOperation::REGISTER;
	BoundStatement result;
	SetRecordResult(result);
	result.plan = make_uniq<LogicalExternalResource>(std::move(data), GenerateTableIndex());
	result.plan->children.push_back(std::move(source.plan));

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
