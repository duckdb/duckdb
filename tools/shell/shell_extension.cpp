#include "shell_extension.hpp"
#include "shell_grammar_extension.hpp"
#include "duckdb/main/extension/extension_loader.hpp"
#include "duckdb/common/vector_operations/unary_executor.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/main/os_util.hpp"
#include "duckdb/main/settings.hpp"
#include "duckdb/planner/planner_extension.hpp"
#include "duckdb/planner/logical_operator.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "shell_state.hpp"
#include "duckdb/parser/tableref/column_data_ref.hpp"
#include "shell_renderer.hpp"
#include <stdio.h>
#include <stdlib.h>
#include <algorithm>

#ifndef DUCKDB_API_CLI
#define DUCKDB_API_CLI "cli"
#endif

namespace duckdb {

static void GetEnvFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	auto &heap = StringVector::GetStringHeap(result);
	auto &os_util = OSUtil::Get(state.GetContext().GetDatabase());
	UnaryExecutor::Execute<string_t, string_t>(
	    args.data[0], result, [&](string_t input) { return heap.AddString(os_util.GetEnv(input.GetString())); });
}

static unique_ptr<FunctionData> GetEnvBind(BindScalarFunctionInput &input) {
	auto &context = input.GetClientContext();
	if (!Settings::Get<EnableExternalAccessSetting>(context)) {
		throw PermissionException("getenv is disabled through configuration");
	}
	return nullptr;
}

unique_ptr<TableRef> ShellScanLastResult(ClientContext &context, ReplacementScanInput &input,
                                         optional_ptr<ReplacementScanData> data) {
	auto &table_name = input.table_name;
	if (table_name != "_") {
		return nullptr;
	}
	auto &state = duckdb_shell::ShellState::Get();
	state.last_result_referenced = true;
	if (!state.last_result) {
		throw BinderException("Failed to query last result \"_\": no result available");
	}
	return make_uniq<ColumnDataRef>(state.last_result->Collection(), state.last_result->GetNames());
}

// Runs after the binder has finished. Releases the previous last_result early if it's
// safe — i.e. the new query doesn't statically reference `_` (the replacement scan
// would have fired)
void ShellPostBind(PlannerExtensionInput &input, BoundStatement &statement) {
	auto &state = duckdb_shell::ShellState::Get();
	if (!state.conn || !RefersToSameObject(*state.conn->context, input.context)) {
		return;
	}
	if (state.last_result_referenced) {
		return;
	}
	state.last_result.reset();
}

void ShellExtension::Load(ExtensionLoader &loader) {
	loader.SetDescription("Adds CLI-specific support and functionalities");
	ScalarFunction getenv_fun("getenv", {}, LogicalType::VARCHAR, GetEnvFunction, GetEnvBind);
	getenv_fun.GetSignature().AddParameter("name", LogicalType::VARCHAR);
	loader.RegisterFunction(getenv_fun);

	auto &config = duckdb::DBConfig::GetConfig(loader.GetDatabaseInstance());
	config.SetOptionByName("duckdb_api", DUCKDB_API_CLI);
	loader.RegisterReplacementScan(duckdb::ReplacementScan("shell_last_result", duckdb::ShellScanLastResult));

	PlannerExtension planner_ext;
	planner_ext.post_bind_function = duckdb::ShellPostBind;
	PlannerExtension::Register(config, planner_ext);

	// opt-in grammar: the CLI enables it via CALL add_grammar_extension('shell') when it opens a database
	GrammarExtension::Register(loader.GetDatabaseInstance(), make_shared_ptr<ShellGrammarExtension>());

	// highlight the CLI profiler "query_tree" output
	duckdb_shell::RegisterProfilerHighlighting(config);
}

std::string ShellExtension::Name() {
	return "shell";
}

std::string ShellExtension::Version() const {
	return DefaultVersion();
}

} // namespace duckdb
