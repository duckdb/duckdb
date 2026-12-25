#include "duckdb/common/error_data.hpp"
#include "duckdb/common/string_util.hpp"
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

//! REGISTER EXTERNAL RESOURCES FROM <source>: bind `SELECT type, handle, name, teardown FROM <source>` as the
//! child of the operator, cast to the registry's types; `teardown` is optional and reads as NULL when the
//! source has no such column. The statement returns (status, name, type, handle) per source row.
BoundStatement Binder::BindRegisterExternalResourcesFrom(ExternalResourceStatement &stmt) {
	// Probe the bare source once: its column list says whether the optional teardown column is there, and a
	// probe that does not bind tells a missing key column below apart from the source's own binder error.
	bool source_binds = false;
	bool has_teardown = false;
	{
		auto probe = make_uniq<SelectNode>();
		probe->select_list.push_back(make_uniq<StarExpression>());
		probe->from_table = stmt.source->Copy();
		try {
			auto bound_probe = Binder::CreateBinder(context)->Bind(*probe);
			source_binds = true;
			for (auto &name : bound_probe.names) {
				if (StringUtil::CIEquals(name.GetIdentifierName(), "teardown")) {
					has_teardown = true;
				}
			}
		} catch (std::exception &) {
		}
	}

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
	if (has_teardown) {
		add_column("teardown", LogicalType::BOOLEAN);
	} else {
		// A source without the column keeps the current behavior for every row.
		auto null_teardown = make_uniq<CastExpression>(LogicalType::BOOLEAN, ConstantExpression::Null());
		null_teardown->SetAlias(Identifier("__register_teardown"));
		select_node->select_list.push_back(std::move(null_teardown));
	}
	select_node->from_table = stmt.source->Copy();

	BoundStatement source;
	try {
		source = Bind(*select_node);
	} catch (std::exception &ex) {
		// Only a key column the source misses gets the explanatory error; anything else (a bad WHERE
		// reference, say) is the source's own binder error and passes through unchanged.
		ErrorData error(ex);
		auto &extra_info = error.ExtraInfo();
		auto subtype = extra_info.find("error_subtype");
		auto column = extra_info.find("name");
		// A missing column merely named like a key column inside a subquery of a source that binds by
		// itself is the source's own error too.
		bool missing_key_column = source_binds && error.Type() == ExceptionType::BINDER &&
		                          subtype != extra_info.end() && subtype->second == "COLUMN_NOT_FOUND" &&
		                          column != extra_info.end() &&
		                          (column->second == "type" || column->second == "handle" || column->second == "name");
		if (!missing_key_column) {
			throw;
		}
		throw BinderException("REGISTER EXTERNAL RESOURCES FROM: the source needs the columns type, handle and name "
		                      "(as listed by SHOW ALL EXTERNAL RESOURCES): %s",
		                      error.RawMessage());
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
