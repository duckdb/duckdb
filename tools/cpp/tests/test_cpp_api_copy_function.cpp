#include "catch.hpp"
#include "duckdb_cpp.hpp"
#include "duckdb_v2.h"
#include "test_cpp_api.hpp"
#include "test_helpers.hpp"

#include <atomic>
#include <fstream>
#include <map>
#include <sstream>
#include <string>

// ---------------------------------------------------------------------------
// Stable C++ API tests: CopyFunction. The extension-registration path is
// covered by the static extension demo (test/api/capi/v2/static_extension);
// these cover the connection path.
//
// Callbacks latch what they observe into file-scope statics rather than
// asserting in place: a failed REQUIRE inside a callback would surface as a
// query error rather than as the assertion itself.
// ---------------------------------------------------------------------------

namespace {

using namespace duckdb::cxx;

// The COPY statements driving a format.
std::string CopyToStatement(const std::string &source, const std::string &path, const std::string &format,
                            const std::string &options = "") {
	return "COPY (" + source + ") TO '" + path + "' (FORMAT " + format + ", USE_TMP_FILE FALSE" + options + ")";
}

std::string CopyFromStatement(const std::string &table, const std::string &path, const std::string &format,
                              const std::string &options = "") {
	return "COPY " + table + " FROM '" + path + "' (FORMAT " + format + options + ")";
}

std::string ReadFile(const std::string &path) {
	std::ifstream in(path, std::ios::binary);
	std::stringstream out;
	out << in.rdbuf();
	return out.str();
}

// Collect a single BIGINT column, asserting every row valid.
std::vector<int64_t> CollectBigints(QueryResult result) {
	std::vector<int64_t> out;
	while (auto chunk = result.FetchChunk()) {
		auto view = chunk.GetVector(0).GetView();
		for (idx_t i = 0; i < chunk.GetRowCount(); i++) {
			REQUIRE(view.IsValid(i));
			out.push_back(view.Data<int64_t>()[view.SelAt(i)]);
		}
	}
	return out;
}

// ---------------------------------------------------------------------------
// cpp_copy (COPY TO): the bind data records the column count, the init data
// owns the output path and accumulates the rows flushed to it, and each batch
// is kept as its own batch data until the flush counts its rows. Finalize
// writes "<columns> <rows>" to the target through the engine's file system.
// ---------------------------------------------------------------------------

struct FileState {
	std::string path;
	idx_t columns = 0;
	idx_t total_rows = 0;
};

struct {
	idx_t column_count = 0;
	std::string column_name;
	LogicalTypeId column_type = LogicalTypeId::INVALID;
	std::string options;
	std::atomic<idx_t> batches {0};

	void Reset() {
		column_count = 0;
		column_name.clear();
		column_type = LogicalTypeId::INVALID;
		options.clear();
		batches = 0;
	}
} summary_seen;

void SummaryBind(CopyFunction::CopyToBindInput &input) {
	summary_seen.column_count = input.GetColumnCount();
	summary_seen.column_name = input.GetColumnName(0);
	summary_seen.column_type = input.GetColumnType(0).GetTypeId();
	for (idx_t i = 0; i < input.GetOptionCount(); i++) {
		summary_seen.options += input.GetOptionName(i) + "=" + input.GetOptionValue(i).ToText() + "\n";
	}
	input.SetBindData<idx_t>(input.GetColumnCount());
}

// Asks for batches larger than the input: the whole copy arrives as one batch per thread.
void SummaryBatchSize(CopyFunction::CopyToBatchSizeInput &input) {
	// The batch size callback runs after bind and sees its data.
	if (input.GetBindData<idx_t>() != 1) {
		throw InvalidInputException("batch size callback did not see the bind data");
	}
	input.SetTarget(100000);
}

void SummaryInit(CopyFunction::CopyToInitInput &input) {
	input.SetInitData<FileState>(FileState {input.GetFilePath(), input.GetBindData<idx_t>(), 0});
}

void SummaryBatch(CopyFunction::CopyToBatchInput &input) {
	summary_seen.batches++;
	// The batch is ours: hand it over to the flush as is.
	input.SetBatchData<ColumnDataCollection>(input.TakeBatch());
}

void SummaryFlush(CopyFunction::CopyToFlushInput &input) {
	input.GetInitData<FileState>().total_rows += input.GetBatchData<ColumnDataCollection>().GetRowCount();
}

void SummaryFinalize(CopyFunction::CopyToFinalizeInput &input) {
	const auto &state = input.GetInitData<FileState>();
	const auto contents = std::to_string(state.columns) + " " + std::to_string(state.total_rows);

	auto fs = input.GetContext().GetFileSystem();
	auto file = fs.OpenFile(state.path, {FileFlags::WRITE, FileFlags::FILE_CREATE});
	file.Write(contents.data(), contents.size());
}

// ---------------------------------------------------------------------------
// cpp_nums: a single-file reader producing the BIGINT column i as 0, 1, ... 4, which a multi-file function wraps
// to read COPY FROM.
// ---------------------------------------------------------------------------

std::atomic<idx_t> nums_position {0};
// What the bind was told to expect: the columns of the target table
idx_t nums_expected_count = 0;
std::string nums_expected_name;
LogicalTypeId nums_expected_type = LogicalTypeId::INVALID;

void NumsBind(TableFunction::BindInput &input) {
	nums_expected_count = input.GetExpectedColumnCount();
	if (nums_expected_count > 0) {
		nums_expected_name = input.GetExpectedColumnName(0);
		nums_expected_type = input.GetExpectedColumnType(0).GetTypeId();
	}
	input.AddResultColumn("i", input.GetContext().GetFactory().CreateType(LogicalTypeId::BIGINT));
}

void NumsExec(TableFunction::ExecInput &input) {
	// The scan may run on several threads, so the rows are claimed from a shared cursor
	auto chunk = input.GetOutputChunk();
	const idx_t total = 5;
	const auto count = std::min<idx_t>(chunk.GetCapacity(), 2);
	const auto start = nums_position.fetch_add(count);
	const auto produced = start >= total ? 0 : std::min<idx_t>(count, total - start);
	auto vector = chunk.GetVector(0);
	vector.SetSize(produced);
	auto *data = vector.GetDataMutable<int64_t>();
	for (idx_t row = 0; row < produced; row++) {
		data[row] = static_cast<int64_t>(start + row);
	}
}

// Data-flow probes: each callback latches the user data it was handed.
struct {
	std::atomic<const std::string *> in_bind {nullptr};
	std::atomic<const std::string *> in_init {nullptr};
	std::atomic<const std::string *> in_batch {nullptr};
	std::atomic<const std::string *> in_flush {nullptr};
	std::atomic<const std::string *> in_finalize {nullptr};

	void Reset() {
		in_bind = nullptr;
		in_init = nullptr;
		in_batch = nullptr;
		in_flush = nullptr;
		in_finalize = nullptr;
	}
} user_data_seen;

void UserDataBind(CopyFunction::CopyToBindInput &input) {
	user_data_seen.in_bind = &input.GetUserData<std::string>();
}
void UserDataInit(CopyFunction::CopyToInitInput &input) {
	user_data_seen.in_init = &input.GetUserData<std::string>();
}
void UserDataBatch(CopyFunction::CopyToBatchInput &input) {
	user_data_seen.in_batch = &input.GetUserData<std::string>();
}
void UserDataFlush(CopyFunction::CopyToFlushInput &input) {
	user_data_seen.in_flush = &input.GetUserData<std::string>();
}
void UserDataFinalize(CopyFunction::CopyToFinalizeInput &input) {
	user_data_seen.in_finalize = &input.GetUserData<std::string>();
}
// Reads a slot that was never set: the wrapper refuses instead of handing out null.
void NoUserDataBind(CopyFunction::CopyToBindInput &input) {
	input.GetUserData<int>();
}
void NoBindDataInit(CopyFunction::CopyToInitInput &input) {
	input.GetBindData<int>();
}
void NoInitDataBatch(CopyFunction::CopyToBatchInput &input) {
	input.GetInitData<int>();
}
void NoBatchDataFlush(CopyFunction::CopyToFlushInput &input) {
	input.GetBatchData<int>();
}
void NoopBind(CopyFunction::CopyToBindInput &) {
}
void NoopInit(CopyFunction::CopyToInitInput &) {
}
void NoopBatch(CopyFunction::CopyToBatchInput &) {
}
void NoopFlush(CopyFunction::CopyToFlushInput &) {
}
void FailingBatch(CopyFunction::CopyToBatchInput &) {
	throw InvalidInputException("copy batch failed on purpose");
}

void ZeroBatchSize(CopyFunction::CopyToBatchSizeInput &input) {
	input.SetTarget(0);
}

// The batch can only be taken once.
void TakeTwiceBatch(CopyFunction::CopyToBatchInput &input) {
	auto first = input.TakeBatch();
	input.TakeBatch();
}

void ExtrasStatistics(CopyFunction::CopyToStatisticsInput &input) {
	input.SetRowCount(5);
	input.SetFileSize(11);
	input.SetFooterSize(7);
	input.SetExtraInfo("peak", 41);
	input.SetExtraInfo("peak", 42);
	input.SetExtraInfo("blocks", 3);
}

void ConstantFileSize(CopyFunction::CopyToFileSizeInput &input) {
	input.SetFileSize(1000);
}

// ---------------------------------------------------------------------------
// Probe readers: plain table functions producing the BIGINT column i as 0, 1, 2. The bind records each argument it
// receives as "<type> <value>", by name.
// ---------------------------------------------------------------------------

std::map<std::string, std::string> probe_args;

struct ProbeState {
	idx_t position = 0;
};

void ProbeBind(TableFunction::BindInput &input) {
	probe_args.clear();
	for (idx_t i = 0; i < input.GetArgCount(); i++) {
		auto value = input.GetConstantArgument(i);
		probe_args[input.GetArgName(i)] = input.GetArgType(i).ToText() + " " + value.ToText();
	}
	input.AddResultColumn("i", input.GetContext().GetFactory().CreateType(LogicalTypeId::BIGINT));
}

void ProbeInitGlobal(TableFunction::InitGlobalInput &input) {
	input.SetGlobalState<ProbeState>();
}

void ProbeExec(TableFunction::ExecInput &input) {
	auto &state = input.GetGlobalState<ProbeState>();
	auto chunk = input.GetOutputChunk();
	const idx_t total = 3;
	// at most two rows per call, so resuming at a later position runs at every vector size
	const idx_t max_rows_per_call = 2;
	const auto count = std::min<idx_t>(std::min<idx_t>(chunk.GetCapacity(), max_rows_per_call), total - state.position);
	auto vector = chunk.GetVector(0);
	vector.SetSize(count);
	auto *data = vector.GetDataMutable<int64_t>();
	for (idx_t row = 0; row < count; row++) {
		data[row] = static_cast<int64_t>(state.position + row);
	}
	state.position += count;
}

TableFunction MakeProbeReader(Factory &factory, const std::string &name, LogicalTypeId path_type) {
	auto function = TableFunction::Create(factory);
	function.SetName(name);
	function.GetSignature().AddParameter("path", factory.CreateType(path_type));
	function.SetBindCallback(ProbeBind).SetInitGlobalCallback(ProbeInitGlobal).SetExecCallback(ProbeExec);
	return function;
}

void RegisterProbeCopy(Connection &conn, const std::string &name, const std::string &reader) {
	auto function = CopyFunction::Create(conn.GetFactory());
	function.SetName(name).SetCopyFromTableFunction(reader);
	conn.Register(function);
}

// ---------------------------------------------------------------------------
// cpp_ordered: a plain reader producing the BIGINT column i as 0, 1, ... in a fixed order, from a cursor that up to
// four threads share.
// ---------------------------------------------------------------------------

const idx_t ORDERED_ROWS = 400000;
std::atomic<idx_t> ordered_position {0};

void OrderedBind(TableFunction::BindInput &input) {
	input.SetOrderPreservation(OrderPreservation::FIXED_ORDER);
	input.AddResultColumn("i", input.GetContext().GetFactory().CreateType(LogicalTypeId::BIGINT));
}

void OrderedInitGlobal(TableFunction::InitGlobalInput &input) {
	input.SetMaxThreads(4);
}

void OrderedExec(TableFunction::ExecInput &input) {
	auto chunk = input.GetOutputChunk();
	const auto count = chunk.GetCapacity();
	const auto start = ordered_position.fetch_add(count);
	const auto produced = start >= ORDERED_ROWS ? 0 : std::min<idx_t>(count, ORDERED_ROWS - start);
	auto vector = chunk.GetVector(0);
	vector.SetSize(produced);
	auto *data = vector.GetDataMutable<int64_t>();
	for (idx_t row = 0; row < produced; row++) {
		data[row] = static_cast<int64_t>(start + row);
	}
}

} // namespace

// ---------------------------------------------------------------------------
// COPY TO: register on a connection and drive through COPY ... TO.
// ---------------------------------------------------------------------------

TEST_CASE("Stable C++API: copy function writes through COPY TO", "[cpp_api]") {
	auto db = Instance(":memory:");
	auto conn = db.Connect();

	// One sink thread and a batch size beyond the input: the whole copy arrives as a single batch.
	conn.Execute("SET threads = 1").Drain();
	auto function = CopyFunction::Create(conn.GetFactory());
	function.SetName("cpp_copy")
	    .SetCopyToBindCallback(SummaryBind)
	    .SetCopyToBatchSizeCallback(SummaryBatchSize)
	    .SetCopyToInitCallback(SummaryInit)
	    .SetCopyToBatchCallback(SummaryBatch)
	    .SetCopyToFlushCallback(SummaryFlush)
	    .SetCopyToFinalizeCallback(SummaryFinalize);
	conn.Register(function);

	summary_seen.Reset();
	const auto path = duckdb::TestCreatePath("cpp_copy_summary.txt");
	// COPY reports the number of rows written.
	REQUIRE(conn.Execute(CopyToStatement("SELECT r AS i FROM range(5000) t(r)", path, "cpp_copy", ", TAG 'x', FLAG"))
	            .Drain() == 5000);

	// Bind saw the SELECT's single BIGINT column and the function's own options.
	REQUIRE(summary_seen.column_count == 1);
	REQUIRE(summary_seen.column_name == "i");
	REQUIRE(summary_seen.column_type == LogicalTypeId::BIGINT);
	REQUIRE(summary_seen.options == "flag=true\ntag=x\n");
	REQUIRE(summary_seen.batches.load() == 1);

	// The bind -> init -> batch -> flush -> finalize chain observed 1 column and 5000 rows.
	REQUIRE(ReadFile(path) == "1 5000");
}

TEST_CASE("Stable C++API: copy function names its files with its extension", "[cpp_api]") {
	auto db = Instance(":memory:");
	auto conn = db.Connect();
	conn.Execute("SET threads = 1").Drain();
	auto function = CopyFunction::Create(conn.GetFactory());
	REQUIRE_THROWS_MATCHES(function.SetFileExtension(".summary"), Exception,
	                       HasErrorCode(DUCKDB_V2_ERROR_INPUT_INVALID));
	function.SetName("cpp_copy_ext")
	    .SetFileExtension("summary")
	    .SetCopyToBindCallback(SummaryBind)
	    .SetCopyToInitCallback(SummaryInit)
	    .SetCopyToBatchCallback(SummaryBatch)
	    .SetCopyToFlushCallback(SummaryFlush)
	    .SetCopyToFinalizeCallback(SummaryFinalize);
	conn.Register(function);

	// With PER_THREAD_OUTPUT DuckDB names the files in the directory itself.
	const auto dir = duckdb::TestCreatePath("cpp_copy_ext_dir");
	REQUIRE(conn.Execute("COPY (SELECT r AS i FROM range(10) t(r)) TO '" + dir +
	                     "' (FORMAT cpp_copy_ext, PER_THREAD_OUTPUT)")
	            .Drain() == 10);
	auto files = conn.GetFileSystem().Glob(dir + "/*");
	REQUIRE(files.size() == 1);
	REQUIRE(duckdb::StringUtil::EndsWith(files[0], ".summary"));
	REQUIRE(ReadFile(files[0]) == "1 10");
}

// ---------------------------------------------------------------------------
// COPY FROM: register on a connection and drive through COPY ... FROM.
// ---------------------------------------------------------------------------

TEST_CASE("Stable C++API: copy function reads through a table function", "[cpp_api]") {
	auto db = Instance(":memory:");
	auto conn = db.Connect();
	auto &factory = conn.GetFactory();
	conn.Execute("CREATE TABLE target(i BIGINT)").Drain();
	const auto path = duckdb::TestCreatePath("cpp_copy_from_nums.txt");
	std::ofstream(path) << "contents\n";

	auto single = TableFunction::Create(factory);
	single.SetName("cpp_nums");
	single.GetSignature().AddParameter("file", factory.CreateType(LogicalTypeId::ANY));
	single.SetBindCallback(NumsBind).SetExecCallback(NumsExec).SetProjectionPushdown(true);
	conn.Register(single);
	auto multi = MultiFileFunction::Create(factory);
	multi.SetName("cpp_read_nums").SetSingleFileFunction("cpp_nums").SetReaderType("Nums");
	conn.Register(multi);

	auto function = CopyFunction::Create(factory);
	function.SetName("cpp_nums_copy").SetCopyFromTableFunction("cpp_read_nums");
	conn.Register(function);

	nums_position = 0;
	REQUIRE(conn.Execute(CopyFromStatement("target", path, "cpp_nums_copy")).Drain() == 5);
	auto rows = CollectBigints(conn.Execute("SELECT i FROM target ORDER BY i"));
	REQUIRE(rows == std::vector<int64_t> {0, 1, 2, 3, 4});

	// A COPY FROM only function cannot be written to.
	REQUIRE_THROWS(conn.Execute(CopyToStatement("SELECT 1", "nowhere", "cpp_nums_copy")).Drain());

	// A plain table function reads as well, and has to produce the columns of the table.
	auto plain = CopyFunction::Create(factory);
	plain.SetName("cpp_nums_plain_copy").SetCopyFromTableFunction("cpp_nums");
	conn.Register(plain);
	conn.Execute("CREATE TABLE plain_target(i BIGINT)").Drain();
	nums_position = 0;
	REQUIRE(conn.Execute(CopyFromStatement("plain_target", path, "cpp_nums_plain_copy")).Drain() == 5);
	REQUIRE(CollectBigints(conn.Execute("SELECT sum(i) FROM plain_target")) == std::vector<int64_t> {10});
	REQUIRE(nums_expected_count == 1);
	REQUIRE(nums_expected_name == "i");
	REQUIRE(nums_expected_type == LogicalTypeId::BIGINT);
	conn.Execute("CREATE TABLE text_target(i VARCHAR)").Drain();
	REQUIRE_THROWS_MATCHES(conn.Execute(CopyFromStatement("text_target", path, "cpp_nums_plain_copy")).Drain(),
	                       Exception, HasErrorCode(DUCKDB_V2_ERROR_QUERY_BINDER));

	// A table function that does not exist is refused at registration.
	auto missing = CopyFunction::Create(factory);
	missing.SetName("cpp_copy_missing").SetCopyFromTableFunction("cpp_no_such_reader");
	REQUIRE_THROWS_MATCHES(conn.Register(missing), Exception, HasErrorCode(DUCKDB_V2_ERROR_INPUT_INVALID));
}

TEST_CASE("Stable C++API: copy function binds its reader as a SQL call does", "[cpp_api]") {
	auto db = Instance(":memory:");
	auto conn = db.Connect();
	auto &factory = conn.GetFactory();
	conn.Execute("CREATE TABLE target(i BIGINT)").Drain();
	const auto path = duckdb::TestCreatePath("cpp_copy_from_probe.txt");
	const auto copy = [&](const std::string &format, const std::string &options = "") {
		return conn.Execute(CopyFromStatement("target", path, format, options)).Drain();
	};

	// An optional positional parameter receives its default, or the option of its name.
	auto optional_reader = MakeProbeReader(factory, "cpp_probe_optional", LogicalTypeId::VARCHAR);
	optional_reader.GetSignature().AddParameter("n", factory.CreateType(LogicalTypeId::BIGINT),
	                                            Value::Create(factory, int64_t(7)));
	conn.Register(optional_reader);
	RegisterProbeCopy(conn, "cpp_probe_optional_copy", "cpp_probe_optional");
	REQUIRE(copy("cpp_probe_optional_copy") == 3);
	REQUIRE(probe_args["path"] == "VARCHAR " + path);
	REQUIRE(probe_args["n"] == "BIGINT 7");
	REQUIRE(copy("cpp_probe_optional_copy", ", n 9") == 3);
	REQUIRE(probe_args["n"] == "BIGINT 9");
	REQUIRE_THROWS_MATCHES(copy("cpp_probe_optional_copy", ", no_such_option 1"), Exception,
	                       HasErrorCode(DUCKDB_V2_ERROR_QUERY_BINDER));

	// A list option is cast to the type of its parameter, however it is spelled, and a bare option means true.
	auto keyword_reader = MakeProbeReader(factory, "cpp_probe_keyword", LogicalTypeId::VARCHAR);
	keyword_reader.GetSignature()
	    .AddParameter("items", factory.ParseType("BIGINT[]"), Value::CreateNull(factory, factory.ParseType("BIGINT[]")),
	                  FunctionParameterKind::NAMED_ONLY)
	    .AddParameter("flag", factory.CreateType(LogicalTypeId::ANY), Value::Create(factory, false),
	                  FunctionParameterKind::NAMED_ONLY);
	conn.Register(keyword_reader);
	RegisterProbeCopy(conn, "cpp_probe_keyword_copy", "cpp_probe_keyword");
	REQUIRE(copy("cpp_probe_keyword_copy", ", items (1, 2)") == 3);
	REQUIRE(probe_args["items"] == "BIGINT[] [1, 2]");
	REQUIRE(copy("cpp_probe_keyword_copy", ", items [1, 2]") == 3);
	REQUIRE(probe_args["items"] == "BIGINT[] [1, 2]");
	REQUIRE(copy("cpp_probe_keyword_copy", ", flag") == 3);
	REQUIRE(probe_args["flag"] == "BOOLEAN true");
	REQUIRE_THROWS_MATCHES(copy("cpp_probe_keyword_copy", ", items ('x', 'y')"), Exception,
	                       HasErrorCode(DUCKDB_V2_ERROR_QUERY_BINDER));

	// **kwargs receives the options no other parameter takes.
	auto kwargs_reader = MakeProbeReader(factory, "cpp_probe_kwargs", LogicalTypeId::VARCHAR);
	kwargs_reader.GetSignature().AddKwargs("options", factory.CreateType(LogicalTypeId::ANY));
	conn.Register(kwargs_reader);
	RegisterProbeCopy(conn, "cpp_probe_kwargs_copy", "cpp_probe_kwargs");
	REQUIRE(copy("cpp_probe_kwargs_copy", ", foo 1") == 3);
	REQUIRE(probe_args["foo"] == "INTEGER 1");
}

TEST_CASE("Stable C++API: copy function binds list options of both kinds of reader alike", "[cpp_api]") {
	auto db = Instance(":memory:");
	auto conn = db.Connect();
	auto &factory = conn.GetFactory();
	conn.Execute("CREATE TABLE target(i BIGINT)").Drain();
	const auto path = duckdb::TestCreatePath("cpp_copy_from_options.txt");
	std::ofstream(path) << "contents\n";

	const auto add_options = [&](TableFunction &reader) {
		reader.GetSignature()
		    .AddParameter("items", factory.ParseType("BIGINT[]"),
		                  Value::CreateNull(factory, factory.ParseType("BIGINT[]")), FunctionParameterKind::NAMED_ONLY)
		    .AddParameter("flag", factory.CreateType(LogicalTypeId::ANY), Value::Create(factory, false),
		                  FunctionParameterKind::NAMED_ONLY);
	};
	auto plain = MakeProbeReader(factory, "cpp_probe_options_plain", LogicalTypeId::VARCHAR);
	add_options(plain);
	conn.Register(plain);
	RegisterProbeCopy(conn, "cpp_probe_options_plain_copy", "cpp_probe_options_plain");
	auto single = MakeProbeReader(factory, "cpp_probe_options_single", LogicalTypeId::ANY);
	add_options(single);
	conn.Register(single);
	auto multi = MultiFileFunction::Create(factory);
	multi.SetName("cpp_probe_options_multi").SetSingleFileFunction("cpp_probe_options_single").SetReaderType("Probe");
	conn.Register(multi);
	RegisterProbeCopy(conn, "cpp_probe_options_multi_copy", "cpp_probe_options_multi");

	for (auto format : {"cpp_probe_options_plain_copy", "cpp_probe_options_multi_copy"}) {
		INFO(format);
		const auto copy = [&](const std::string &options) {
			return conn.Execute(CopyFromStatement("target", path, format, options)).Drain();
		};
		// A list option is a list of the type of its parameter, however many values it is given.
		REQUIRE(copy(", items (1)") == 3);
		REQUIRE(probe_args["items"] == "BIGINT[] [1]");
		REQUIRE(copy(", items (1, 2)") == 3);
		REQUIRE(probe_args["items"] == "BIGINT[] [1, 2]");
		REQUIRE(copy(", items [3, 4]") == 3);
		REQUIRE(probe_args["items"] == "BIGINT[] [3, 4]");
		REQUIRE_THROWS_MATCHES(copy(", items ('x', 'y')"), Exception, HasErrorCode(DUCKDB_V2_ERROR_QUERY_BINDER));
	}
	// A bare option means true for a parameter of any type of a plain reader.
	REQUIRE(conn.Execute(CopyFromStatement("target", path, "cpp_probe_options_plain_copy", ", flag")).Drain() == 3);
	REQUIRE(probe_args["flag"] == "BOOLEAN true");
}

TEST_CASE("Stable C++API: copy function keeps the fixed order of a plain reader", "[cpp_api]") {
	auto db = Instance(":memory:");
	auto conn = db.Connect();
	auto &factory = conn.GetFactory();
	const auto path = duckdb::TestCreatePath("cpp_copy_from_ordered.txt");

	auto reader = TableFunction::Create(factory);
	reader.SetName("cpp_ordered");
	reader.GetSignature().AddParameter("path", factory.CreateType(LogicalTypeId::VARCHAR));
	reader.SetBindCallback(OrderedBind).SetInitGlobalCallback(OrderedInitGlobal).SetExecCallback(OrderedExec);
	conn.Register(reader);
	RegisterProbeCopy(conn, "cpp_ordered_copy", "cpp_ordered");

	conn.Execute("SET threads = 4").Drain();
	conn.Execute("SET preserve_insertion_order = false").Drain();
	conn.Execute("CREATE TABLE ord_copy(i BIGINT)").Drain();
	conn.Execute("CREATE TABLE ord_sql(i BIGINT)").Drain();
	ordered_position = 0;
	REQUIRE(conn.Execute(CopyFromStatement("ord_copy", path, "cpp_ordered_copy")).Drain() == ORDERED_ROWS);
	ordered_position = 0;
	REQUIRE(conn.Execute("INSERT INTO ord_sql SELECT * FROM cpp_ordered('" + path + "')").Drain() == ORDERED_ROWS);
	// COPY FROM keeps the order of the rows as INSERT ... SELECT does.
	for (auto table : {"ord_copy", "ord_sql"}) {
		INFO(table);
		REQUIRE(CollectBigints(conn.Execute(std::string("SELECT count(*) FROM ") + table + " WHERE i <> rowid")) ==
		        std::vector<int64_t> {0});
	}
}

TEST_CASE("Stable C++API: copy function reads through a plain reader with plan serialization verified", "[cpp_api]") {
	auto db = Instance(":memory:");
	auto conn = db.Connect();
	auto &factory = conn.GetFactory();
	conn.Execute("CREATE TABLE target(i BIGINT)").Drain();
	const auto path = duckdb::TestCreatePath("cpp_copy_from_serialize.txt");

	auto reader = MakeProbeReader(factory, "cpp_probe_serialize", LogicalTypeId::VARCHAR);
	reader.GetSignature().AddParameter("n", factory.CreateType(LogicalTypeId::BIGINT),
	                                   Value::Create(factory, int64_t(7)), FunctionParameterKind::NAMED_ONLY);
	conn.Register(reader);
	RegisterProbeCopy(conn, "cpp_probe_serialize_copy", "cpp_probe_serialize");

	conn.Execute("SET debug_verify_serializer = true").Drain();
	REQUIRE(conn.Execute(CopyFromStatement("target", path, "cpp_probe_serialize_copy", ", n 9")).Drain() == 3);
	// The path and the options still reach the reader.
	REQUIRE(probe_args["path"] == "VARCHAR " + path);
	REQUIRE(probe_args["n"] == "BIGINT 9");
	REQUIRE(CollectBigints(conn.Execute("SELECT sum(i)::BIGINT FROM target")) == std::vector<int64_t> {3});

	// A table with more columns than the reader produces is refused.
	conn.Execute("CREATE TABLE wide_target(i BIGINT, j BIGINT)").Drain();
	REQUIRE_THROWS_MATCHES(conn.Execute(CopyFromStatement("wide_target", path, "cpp_probe_serialize_copy")).Drain(),
	                       Exception, HasErrorCode(DUCKDB_V2_ERROR_QUERY_BINDER));
}

TEST_CASE("Stable C++API: copy function reads through the overload that takes a path", "[cpp_api]") {
	auto db = Instance(":memory:");
	auto conn = db.Connect();
	auto &factory = conn.GetFactory();
	conn.Execute("CREATE TABLE target(i BIGINT)").Drain();
	const auto path = duckdb::TestCreatePath("cpp_copy_from_overload.txt");

	// A BIGINT overload registered before the VARCHAR one is passed over.
	auto bigint_overload = MakeProbeReader(factory, "cpp_probe_overload", LogicalTypeId::BIGINT);
	conn.Register(bigint_overload);
	auto varchar_overload = MakeProbeReader(factory, "cpp_probe_overload", LogicalTypeId::VARCHAR);
	conn.Register(varchar_overload);
	RegisterProbeCopy(conn, "cpp_probe_overload_copy", "cpp_probe_overload");
	REQUIRE(conn.Execute(CopyFromStatement("target", path, "cpp_probe_overload_copy")).Drain() == 3);
	REQUIRE(probe_args["path"] == "VARCHAR " + path);

	// A reader that takes no path it can be given is refused at registration.
	auto bigint_only = MakeProbeReader(factory, "cpp_probe_bigint_only", LogicalTypeId::BIGINT);
	conn.Register(bigint_only);
	REQUIRE_THROWS_WITH(RegisterProbeCopy(conn, "cpp_probe_bigint_copy", "cpp_probe_bigint_only"),
	                    Catch::Contains("cpp_probe_bigint_only") && Catch::Contains("takes just a path"));
}

TEST_CASE("Stable C++API: copy function reading COPY FROM registers again", "[cpp_api]") {
	auto db = Instance(":memory:");
	auto conn = db.Connect();
	auto &factory = conn.GetFactory();
	conn.Execute("CREATE TABLE target(i BIGINT)").Drain();
	const auto path = duckdb::TestCreatePath("cpp_copy_from_reregister.txt");
	auto reader = MakeProbeReader(factory, "cpp_probe_reregister", LogicalTypeId::VARCHAR);
	conn.Register(reader);

	auto both = CopyFunction::Create(factory);
	both.SetName("cpp_rereg_both_a")
	    .SetCopyToBatchCallback(NoopBatch)
	    .SetCopyToFlushCallback(NoopFlush)
	    .SetCopyFromTableFunction("cpp_probe_reregister");
	conn.Register(both);
	both.SetName("cpp_rereg_both_b");
	conn.Register(both);

	auto from_only = CopyFunction::Create(factory);
	from_only.SetName("cpp_rereg_from_a").SetCopyFromTableFunction("cpp_probe_reregister");
	conn.Register(from_only);
	from_only.SetName("cpp_rereg_from_b");
	conn.Register(from_only);

	for (auto format : {"cpp_rereg_both_a", "cpp_rereg_both_b", "cpp_rereg_from_a", "cpp_rereg_from_b"}) {
		REQUIRE(conn.Execute(CopyFromStatement("target", path, format)).Drain() == 3);
	}
}

// ---------------------------------------------------------------------------
// Data flow: user data reaches every phase; a slot that was never set is refused.
// ---------------------------------------------------------------------------

TEST_CASE("Stable C++API: copy function data flows through the phases", "[cpp_api]") {
	auto db = Instance(":memory:");
	auto conn = db.Connect();
	const auto path = duckdb::TestCreatePath("cpp_copy_user_data.txt");

	auto function = CopyFunction::Create(conn.GetFactory());
	function.SetName("cpp_copy_user_data")
	    .SetUserData<std::string>("copy user data")
	    .SetCopyToBindCallback(UserDataBind)
	    .SetCopyToInitCallback(UserDataInit)
	    .SetCopyToBatchCallback(UserDataBatch)
	    .SetCopyToFlushCallback(UserDataFlush)
	    .SetCopyToFinalizeCallback(UserDataFinalize);
	conn.Register(function);

	user_data_seen.Reset();
	conn.Execute(CopyToStatement("SELECT r FROM range(3) t(r)", path, "cpp_copy_user_data")).Drain();

	// One object, visible in every phase of COPY TO.
	const std::string *seen = user_data_seen.in_bind;
	REQUIRE(seen != nullptr);
	REQUIRE(*seen == "copy user data");
	REQUIRE(user_data_seen.in_init.load() == seen);
	REQUIRE(user_data_seen.in_batch.load() == seen);
	REQUIRE(user_data_seen.in_flush.load() == seen);
	REQUIRE(user_data_seen.in_finalize.load() == seen);

	// A slot that was never set is a clear error, not a null deref, from whichever phase reads it.
	auto no_user_data = CopyFunction::Create(conn.GetFactory());
	no_user_data.SetName("cpp_copy_no_user_data")
	    .SetCopyToBindCallback(NoUserDataBind)
	    .SetCopyToBatchCallback(NoopBatch)
	    .SetCopyToFlushCallback(NoopFlush);
	conn.Register(no_user_data);
	REQUIRE_THROWS_MATCHES(conn.Execute(CopyToStatement("SELECT r FROM range(3) t(r)", path, "cpp_copy_no_user_data")),
	                       Exception, HasErrorCode(DUCKDB_V2_ERROR_INPUT_INVALID));

	auto no_bind_data = CopyFunction::Create(conn.GetFactory());
	no_bind_data.SetName("cpp_copy_no_bind_data")
	    .SetCopyToBindCallback(NoopBind)
	    .SetCopyToInitCallback(NoBindDataInit)
	    .SetCopyToBatchCallback(NoopBatch)
	    .SetCopyToFlushCallback(NoopFlush);
	conn.Register(no_bind_data);
	REQUIRE_THROWS_MATCHES(
	    conn.Execute(CopyToStatement("SELECT r FROM range(3) t(r)", path, "cpp_copy_no_bind_data")).Drain(), Exception,
	    HasErrorCode(DUCKDB_V2_ERROR_INPUT_INVALID));

	auto no_init_data = CopyFunction::Create(conn.GetFactory());
	no_init_data.SetName("cpp_copy_no_init_data")
	    .SetCopyToInitCallback(NoopInit)
	    .SetCopyToBatchCallback(NoInitDataBatch)
	    .SetCopyToFlushCallback(NoopFlush);
	conn.Register(no_init_data);
	REQUIRE_THROWS_MATCHES(
	    conn.Execute(CopyToStatement("SELECT r FROM range(3) t(r)", path, "cpp_copy_no_init_data")).Drain(), Exception,
	    HasErrorCode(DUCKDB_V2_ERROR_INPUT_INVALID));

	auto no_batch_data = CopyFunction::Create(conn.GetFactory());
	no_batch_data.SetName("cpp_copy_no_batch_data")
	    .SetCopyToBatchCallback(NoopBatch)
	    .SetCopyToFlushCallback(NoBatchDataFlush);
	conn.Register(no_batch_data);
	REQUIRE_THROWS_MATCHES(
	    conn.Execute(CopyToStatement("SELECT r FROM range(3) t(r)", path, "cpp_copy_no_batch_data")).Drain(), Exception,
	    HasErrorCode(DUCKDB_V2_ERROR_INPUT_INVALID));
}

TEST_CASE("Stable C++API: copy SetUserData is consumed by Register", "[cpp_api]") {
	auto db = Instance(":memory:");
	auto conn = db.Connect();
	const auto path = duckdb::TestCreatePath("cpp_copy_consumed.txt");

	auto function = CopyFunction::Create(conn.GetFactory());
	function.SetName("cpp_copy_consumed")
	    .SetUserData<std::string>("first")
	    .SetCopyToBindCallback(UserDataBind)
	    .SetCopyToBatchCallback(NoopBatch)
	    .SetCopyToFlushCallback(NoopFlush);
	conn.Register(function);

	user_data_seen.Reset();
	conn.Execute(CopyToStatement("SELECT r FROM range(3) t(r)", path, "cpp_copy_consumed")).Drain();
	REQUIRE(user_data_seen.in_bind.load() != nullptr);
	REQUIRE(*user_data_seen.in_bind.load() == "first");

	// Register consumed the user data: the second registration has none.
	function.SetName("cpp_copy_consumed2").SetCopyToBindCallback(NoUserDataBind);
	conn.Register(function);
	REQUIRE_THROWS_MATCHES(conn.Execute(CopyToStatement("SELECT r FROM range(3) t(r)", path, "cpp_copy_consumed2")),
	                       Exception, HasErrorCode(DUCKDB_V2_ERROR_INPUT_INVALID));
}

// ---------------------------------------------------------------------------
// Errors
// ---------------------------------------------------------------------------

TEST_CASE("Stable C++API: copy function callback errors fail the query", "[cpp_api]") {
	auto db = Instance(":memory:");
	auto conn = db.Connect();
	const auto path = duckdb::TestCreatePath("cpp_copy_fails.txt");

	auto function = CopyFunction::Create(conn.GetFactory());
	function.SetName("cpp_copy_fails").SetCopyToBatchCallback(FailingBatch).SetCopyToFlushCallback(NoopFlush);
	conn.Register(function);
	REQUIRE_THROWS_MATCHES(conn.Execute(CopyToStatement("SELECT r FROM range(3) t(r)", path, "cpp_copy_fails")).Drain(),
	                       InvalidInputException, HasErrorCode(DUCKDB_V2_ERROR_INPUT_INVALID));

	auto empty_batch_size = CopyFunction::Create(conn.GetFactory());
	empty_batch_size.SetName("cpp_copy_zero_batch_size")
	    .SetCopyToBatchSizeCallback(ZeroBatchSize)
	    .SetCopyToBatchCallback(NoopBatch)
	    .SetCopyToFlushCallback(NoopFlush);
	conn.Register(empty_batch_size);
	REQUIRE_THROWS_MATCHES(
	    conn.Execute(CopyToStatement("SELECT r FROM range(3) t(r)", path, "cpp_copy_zero_batch_size")),
	    InvalidInputException, HasErrorCode(DUCKDB_V2_ERROR_INPUT_INVALID));

	auto take_twice = CopyFunction::Create(conn.GetFactory());
	take_twice.SetName("cpp_copy_take_twice").SetCopyToBatchCallback(TakeTwiceBatch).SetCopyToFlushCallback(NoopFlush);
	conn.Register(take_twice);
	REQUIRE_THROWS_MATCHES(
	    conn.Execute(CopyToStatement("SELECT r FROM range(3) t(r)", path, "cpp_copy_take_twice")).Drain(),
	    InvalidInputException, HasErrorCode(DUCKDB_V2_ERROR_INPUT_INVALID));
}

TEST_CASE("Stable C++API: copy function registration validation", "[cpp_api]") {
	auto db = Instance(":memory:");
	auto conn = db.Connect();

	// No name.
	{
		auto function = CopyFunction::Create(conn.GetFactory());
		function.SetCopyToBatchCallback(NoopBatch).SetCopyToFlushCallback(NoopFlush);
		REQUIRE_THROWS_MATCHES(conn.Register(function), InvalidInputException,
		                       HasErrorCode(DUCKDB_V2_ERROR_INPUT_INVALID));
	}

	// Neither side configured.
	{
		auto function = CopyFunction::Create(conn.GetFactory());
		function.SetName("cpp_copy_no_side");
		REQUIRE_THROWS_MATCHES(conn.Register(function), InvalidInputException,
		                       HasErrorCode(DUCKDB_V2_ERROR_INPUT_INVALID));
	}

	// The COPY TO batch callback missing, then the flush callback.
	{
		auto function = CopyFunction::Create(conn.GetFactory());
		function.SetName("cpp_copy_no_batch").SetCopyToFlushCallback(NoopFlush);
		REQUIRE_THROWS_MATCHES(conn.Register(function), InvalidInputException,
		                       HasErrorCode(DUCKDB_V2_ERROR_INPUT_INVALID));
	}
	{
		auto function = CopyFunction::Create(conn.GetFactory());
		function.SetName("cpp_copy_no_flush").SetCopyToBatchCallback(NoopBatch);
		REQUIRE_THROWS_MATCHES(conn.Register(function), InvalidInputException,
		                       HasErrorCode(DUCKDB_V2_ERROR_INPUT_INVALID));
	}
}

TEST_CASE("Stable C++API: copy function reports footer size, extra info and file size", "[cpp_api]") {
	auto db = Instance(":memory:");
	auto conn = db.Connect();
	conn.Execute("SET threads = 1").Drain();

	auto make = [&](bool with_file_size) {
		auto function = CopyFunction::Create(conn.GetFactory());
		function.SetName(with_file_size ? "cpp_copy_sized" : "cpp_copy_stats")
		    .SetCopyToBindCallback(SummaryBind)
		    .SetCopyToBatchSizeCallback(SummaryBatchSize)
		    .SetCopyToInitCallback(SummaryInit)
		    .SetCopyToBatchCallback(SummaryBatch)
		    .SetCopyToFlushCallback(SummaryFlush)
		    .SetCopyToFinalizeCallback(SummaryFinalize)
		    .SetCopyToStatisticsCallback(ExtrasStatistics);
		if (with_file_size) {
			function.SetCopyToFileSizeCallback(ConstantFileSize);
		}
		conn.Register(function);
	};
	make(false);
	make(true);

	const auto path = duckdb::TestCreatePath("cpp_copy_stats.txt");
	auto result =
	    conn.Execute(CopyToStatement("SELECT r AS i FROM range(5) t(r)", path, "cpp_copy_stats", ", RETURN_STATS"));
	auto chunk = result.FetchChunk();
	REQUIRE(chunk);
	REQUIRE(chunk.GetRowCount() == 1);
	REQUIRE(chunk.GetVector(1).GetView().Data<uint64_t>()[0] == 5);
	REQUIRE(chunk.GetVector(2).GetView().Data<uint64_t>()[0] == 11);
	REQUIRE(chunk.GetVector(3).GetView().Data<uint64_t>()[0] == 7);
	result.Drain();

	// the extra info carries the entries, the second report of a name replacing the first
	auto extras = conn.Execute(
	    "WITH s AS (" + CopyToStatement("SELECT r AS i FROM range(5) t(r)", path, "cpp_copy_stats", ", RETURN_STATS") +
	    ") SELECT extra_info['peak']::BIGINT, extra_info['blocks']::BIGINT, len(map_keys(extra_info)) FROM s");
	auto extras_chunk = extras.FetchChunk();
	REQUIRE(extras_chunk);
	REQUIRE(extras_chunk.GetVector(0).GetView().Data<int64_t>()[0] == 42);
	REQUIRE(extras_chunk.GetVector(1).GetView().Data<int64_t>()[0] == 3);
	REQUIRE(extras_chunk.GetVector(2).GetView().Data<int64_t>()[0] == 2);
	extras.Drain();

	// FILE_SIZE_BYTES needs the file size callback
	const auto dir = duckdb::TestCreatePath("cpp_copy_sized_dir");
	const auto sized = [&](const std::string &format) {
		return "COPY (SELECT r AS i FROM range(5) t(r)) TO '" + dir + "' (FORMAT " + format + ", FILE_SIZE_BYTES 100)";
	};
	REQUIRE_THROWS_WITH(conn.Execute(sized("cpp_copy_stats")).Drain(),
	                    Catch::Contains("FILE_SIZE_BYTES not implemented"));
	REQUIRE_NOTHROW(conn.Execute(sized("cpp_copy_sized")).Drain());
}
