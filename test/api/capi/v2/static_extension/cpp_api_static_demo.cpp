// A V2 C API extension linked straight into the test binary. Statically linked extensions bind DuckDB's symbols at
// link time, so there is no vtable and get_api is never called -- but the entrypoint still receives a context, and it
// is DuckDB that has to supply one, since a static extension loads before any client connection exists.

#include "duckdb_cpp_extension.hpp"

namespace {

// The three data slots of a scalar function, one struct per slot: user data
// (set at registration), bind data (planted by bind), init data (planted by
// init). Exec reads all three.
struct Factor {
	int value;
};

// Bind data must be equality-comparable: the engine compares it when it compares expressions.
struct Offset {
	int value;
	bool operator==(const Offset &other) const {
		return value == other.value;
	}
};

void MaddBind(duckdb::cxx::ScalarFunction::BindInput &input) {
	const auto &factor = input.GetUserData<Factor>();
	input.SetBindData<Offset>(Offset {factor.value + 7});
}

void MaddInit(duckdb::cxx::ScalarFunction::InitInput &input) {
	input.SetInitData<int>(input.GetBindData<Offset>().value);
}

// out[i] = a[i] * factor + b[i] + offset
void MaddExec(duckdb::cxx::ScalarFunction::ExecInput &input) {
	const auto factor = input.GetUserData<Factor>().value;
	const auto offset = input.GetInitData<int>();
	const auto a = input.GetArg(0).GetView();
	const auto b = input.GetArg(1).GetView();
	auto result = input.GetResult();
	auto *out = static_cast<int32_t *>(result.GetDataMutable());
	const auto count = input.GetRowCount();
	for (duckdb::cxx::idx_t i = 0; i < count; i++) {
		out[i] = a.Data<int32_t>()[a.SelAt(i)] * factor + b.Data<int32_t>()[b.SelAt(i)] + offset;
	}
}

void DropEntry(duckdb::cxx::LogSink::Entry &) {
}

// Claims the single name cpp_demo_scan_target with a one-row query and declines every other name.
void ClaimDemoTarget(duckdb::cxx::ReplacementScan::Input &input) {
	const auto name = input.GetName();
	if (name.GetPart(name.GetPartCount() - 1) != "cpp_demo_scan_target") {
		return;
	}
	input.SetSubquery("SELECT 42 AS answer");
}

// cpp_demo_rows(path): the BIGINT column i holding 0, 1 and 2, whatever the path.
struct RowsState {
	bool done = false;
};

void RowsBind(duckdb::cxx::TableFunction::BindInput &input) {
	input.AddResultColumn("i", input.GetContext().GetFactory().CreateType(duckdb::cxx::LogicalTypeId::BIGINT));
}

void RowsInitGlobal(duckdb::cxx::TableFunction::InitGlobalInput &input) {
	input.SetGlobalState<RowsState>();
}

void RowsExec(duckdb::cxx::TableFunction::ExecInput &input) {
	auto &state = input.GetGlobalState<RowsState>();
	auto vector = input.GetOutputChunk().GetVector(0);
	const duckdb::cxx::idx_t count = state.done ? 0 : 3;
	vector.SetSize(count);
	auto *data = vector.GetDataMutable<int64_t>();
	for (duckdb::cxx::idx_t row = 0; row < count; row++) {
		data[row] = static_cast<int64_t>(row);
	}
	state.done = true;
}

void DiscardBatch(duckdb::cxx::CopyFunction::CopyToBatchInput &) {
}

void DiscardFlush(duckdb::cxx::CopyFunction::CopyToFlushInput &) {
}

} // namespace

DUCKDB_CPP_EXTENSION_ENTRYPOINT(duckdb::cxx::Extension &extension, duckdb::cxx::Context &context) {
	const auto type = context.GetFactory().ParseType("DECIMAL(18, 3)");
	context.Log(duckdb::cxx::LogLevel::LOG_INFO, "cpp_api_static_demo loaded, parsed " + type.ToText(),
	            "CppApiStaticDemo");

	// Register a scalar function through the C++ wrapper, exercising every data slot.
	const auto integer = context.GetFactory().ParseType("INTEGER");
	auto function = duckdb::cxx::ScalarFunction::Create(context.GetFactory());
	function.SetName("cpp_demo_madd");
	function.GetSignature().AddParameter("a", integer).AddParameter("b", integer).SetReturnType(integer);
	function.SetUserData<Factor>(Factor {3});
	function.SetBindCallback(MaddBind);
	function.SetInitCallback(MaddInit);
	function.SetExecCallback(MaddExec);
	extension.Register(function);

	// Register a log sink through the extension, so the listing attributes it to this extension.
	auto sink = duckdb::cxx::LogSink::Create(context.GetFactory());
	sink.SetName("cpp_demo_sink").SetWriteCallback(DropEntry);
	extension.Register(sink);

	// Register a replacement scan through the extension, so the listing attributes it to this extension.
	auto scan = duckdb::cxx::ReplacementScan::Create(context.GetFactory());
	scan.SetCallback(ClaimDemoTarget);
	extension.Register(scan);

	// Register an index type through the extension, so the listing attributes it to this extension.
	auto index_type = duckdb::cxx::IndexType::Create(context.GetFactory());
	index_type.SetName("cpp_demo_index");
	extension.Register(index_type);

	// Register a COPY TO only copy function, and one that reads COPY FROM through a table function of the extension.
	auto rows = duckdb::cxx::TableFunction::Create(context.GetFactory());
	rows.SetName("cpp_demo_rows");
	rows.GetSignature().AddParameter("path", context.GetFactory().CreateType(duckdb::cxx::LogicalTypeId::VARCHAR));
	rows.SetBindCallback(RowsBind).SetInitGlobalCallback(RowsInitGlobal).SetExecCallback(RowsExec);
	extension.Register(rows);
	auto copy_to = duckdb::cxx::CopyFunction::Create(context.GetFactory());
	copy_to.SetName("cpp_demo_copy_to").SetCopyToBatchCallback(DiscardBatch).SetCopyToFlushCallback(DiscardFlush);
	extension.Register(copy_to);
	auto copy_from = duckdb::cxx::CopyFunction::Create(context.GetFactory());
	copy_from.SetName("cpp_demo_copy_from").SetCopyFromTableFunction("cpp_demo_rows");
	extension.Register(copy_from);
}
