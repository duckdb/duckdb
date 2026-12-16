#include "catch.hpp"
#include "duckdb_cpp.hpp"
#include "duckdb_v2.h"
#include "test_cpp_api.hpp"
#include "test_helpers.hpp"

#include <algorithm>
#include <atomic>
#include <filesystem>
#include <fstream>
#include <random>
#include <string>
#include <vector>

// ---------------------------------------------------------------------------
// Stable C++ API tests: MultiFileFunction schema sampling. A single-file function whose columns are named by the
// file it reads ("a_b.kv" has the columns a and b) is wrapped, to test how the schemas of several files are
// combined: the number of sampled files, the combine schema callback, and the expected schema of the binds.
// ---------------------------------------------------------------------------

namespace {

using namespace duckdb::cxx;
namespace fs = std::filesystem;

struct KvBind {
	//! The columns the file has
	std::vector<std::string> file_columns;
	//! The columns the call produces
	std::vector<std::string> columns;

	bool operator==(const KvBind &other) const {
		return file_columns == other.file_columns && columns == other.columns;
	}
};

struct KvScan {
	std::atomic<bool> done {false};
};

// What the callbacks saw, latched for the test to assert on afterwards. A callback must not use REQUIRE: it would
// throw through the callback boundary into the engine.
std::atomic<int> binds_without_expected {0};
std::atomic<int> binds_with_expected {0};
std::atomic<int> binds_with_expected_data {0};
std::atomic<int> combine_calls {0};
std::atomic<idx_t> combine_files {0};
std::atomic<idx_t> combine_by_name_columns {0};
std::atomic<bool> combine_union_by_name {false};

//! A virtual column every file declares in its bind, produced as 7
constexpr idx_t KV_VIRTUAL_IDENTIFIER = TableFunction::VIRTUAL_COLUMN_START + 16;

void ResetObserved() {
	binds_without_expected = 0;
	binds_with_expected = 0;
	binds_with_expected_data = 0;
	combine_calls = 0;
	combine_files = 0;
	combine_by_name_columns = 0;
	combine_union_by_name = false;
}

std::vector<std::string> ColumnsOfFile(const std::string &path) {
	auto name = fs::path(path).stem().string();
	std::vector<std::string> columns;
	size_t start = 0;
	while (start <= name.size()) {
		auto end = name.find('_', start);
		if (end == std::string::npos) {
			end = name.size();
		}
		columns.push_back(name.substr(start, end - start));
		start = end + 1;
	}
	return columns;
}

void KvBindCallback(TableFunction::BindInput &input) {
	auto file = input.GetConstantArgument(0);
	KvBind bind;
	bind.file_columns = ColumnsOfFile(GetFilePath(file));
	if (input.GetExpectedColumnCount() > 0) {
		binds_with_expected++;
		if (input.TryGetExpectedBindData<KvBind>()) {
			binds_with_expected_data++;
		}
		for (idx_t i = 0; i < input.GetExpectedColumnCount(); i++) {
			bind.columns.push_back(input.GetExpectedColumnName(i));
		}
	} else {
		binds_without_expected++;
		bind.columns = bind.file_columns;
	}
	auto bigint = input.GetContext().GetFactory().ParseType("BIGINT");
	for (auto &column : bind.columns) {
		input.AddResultColumn(column, bigint);
	}
	input.AddVirtualColumn(KV_VIRTUAL_IDENTIFIER, "kv_virtual", bigint);
	input.SetBindData<KvBind>(std::move(bind));
}

void KvInitGlobal(TableFunction::InitGlobalInput &input) {
	input.SetGlobalState<KvScan>();
}

// One row per file: 1 for the columns the file has, 0 for the others
void KvExec(TableFunction::ExecInput &input) {
	const auto &bind = input.GetBindData<KvBind>();
	auto &scan = input.GetGlobalState<KvScan>();
	auto chunk = input.GetOutputChunk();
	// the threads scanning a file share the state: the one that sets it produces the row of the file
	if (scan.done.exchange(true)) {
		chunk.GetVector(0).SetSize(0);
		return;
	}
	for (idx_t i = 0; i < input.GetColumnCount(); i++) {
		auto vec = chunk.GetVector(i);
		if (input.GetColumnIndex(i) == KV_VIRTUAL_IDENTIFIER) {
			vec.GetDataMutable<int64_t>()[0] = 7;
			vec.SetSize(1);
			continue;
		}
		auto &column = bind.columns[input.GetColumnIndex(i)];
		auto has = std::find(bind.file_columns.begin(), bind.file_columns.end(), column);
		vec.GetDataMutable<int64_t>()[0] = has != bind.file_columns.end() ? 1 : 0;
		vec.SetSize(1);
	}
}

// Combines the columns of the sampled files, sorted by name
void KvCombine(TableFunction::CombineSchemaInput &input) {
	combine_calls++;
	combine_files = input.GetFileCount();
	combine_union_by_name = input.GetUnionByName();
	combine_by_name_columns = input.GetCombinedColumnCount();
	std::vector<std::string> columns;
	for (idx_t i = 0; i < input.GetFileCount(); i++) {
		for (auto &column : input.GetBindData<KvBind>(i).file_columns) {
			if (std::find(columns.begin(), columns.end(), column) == columns.end()) {
				columns.push_back(column);
			}
		}
	}
	std::sort(columns.begin(), columns.end());
	auto bigint = input.GetContext().GetFactory().ParseType("BIGINT");
	for (auto &column : columns) {
		input.AddResultColumn(column, bigint);
	}
	input.SetBindData<KvBind>(KvBind {{}, columns});
}

//! A directory of the files a.kv, b.kv and c_d.kv that is removed again
class KvFiles {
public:
	KvFiles() {
		static std::atomic<int> counter {0};
		// processes running the tests concurrently share the temporary directory
		std::random_device random;
		directory = fs::temp_directory_path() / ("cpp_api_kv_" + std::to_string(counter++) + "_" +
		                                         std::to_string(random()) + std::to_string(random()));
		fs::create_directories(directory);
		for (auto name : {"a.kv", "b.kv", "c_d.kv"}) {
			std::ofstream(directory / name) << "x";
		}
	}
	~KvFiles() {
		std::error_code ignored;
		fs::remove_all(directory, ignored);
	}
	std::string Glob() const {
		return (directory / "*.kv").string();
	}

private:
	fs::path directory;
};

void RegisterKv(Connection &conn, bool combine, bool register_single = true) {
	auto &factory = conn.GetFactory();
	auto single = TableFunction::Create(factory);
	single.SetName("cpp_kv_single");
	single.WithSignature([&](FunctionSignature &sig) {
		sig.AddParameter("file", factory.CreateType(LogicalTypeId::ANY), FunctionParameterKind::POSITIONAL_ONLY);
	});
	single.SetBindCallback(KvBindCallback)
	    .SetInitGlobalCallback(KvInitGlobal)
	    .SetExecCallback(KvExec)
	    .SetProjectionPushdown(true);
	if (combine) {
		single.SetCombineSchemaCallback(KvCombine);
	}
	auto multi = MultiFileFunction::Create(factory);
	if (register_single) {
		conn.Register(single);
		multi.SetSingleFileFunction("cpp_kv_single");
	} else {
		multi.SetSingleFileFunction(single);
	}
	multi.SetName("cpp_kv").SetFileExtension("kv");
	conn.Register(multi);
}

std::vector<int64_t> CollectKvRow(QueryResult result, idx_t columns) {
	std::vector<int64_t> out;
	while (auto chunk = result.FetchChunk()) {
		for (idx_t row = 0; row < chunk.GetRowCount(); row++) {
			for (idx_t c = 0; c < columns; c++) {
				auto view = chunk.GetVector(c).GetView();
				REQUIRE(view.IsValid(row));
				out.push_back(view.Data<int64_t>()[view.SelAt(row)]);
			}
		}
	}
	return out;
}

struct HetBind {
	bool is_double = false;

	bool operator==(const HetBind &other) const {
		return is_double == other.is_double;
	}
};

// Declares the virtual column v as BIGINT, as DOUBLE for the file d.kv, and not at all for the file n.kv
void HetBindCallback(TableFunction::BindInput &input) {
	auto &factory = input.GetContext().GetFactory();
	auto stem = fs::path(GetFilePath(input.GetConstantArgument(0))).stem().string();
	input.AddResultColumn("x", factory.ParseType("BIGINT"));
	HetBind bind;
	bind.is_double = stem == "d";
	if (stem != "n") {
		input.AddVirtualColumn(KV_VIRTUAL_IDENTIFIER, "v", factory.ParseType(bind.is_double ? "DOUBLE" : "BIGINT"));
	}
	input.SetBindData<HetBind>(bind);
}

// One row per file: x is 1, v is 2.5 for a DOUBLE and 2 for a BIGINT
void HetExec(TableFunction::ExecInput &input) {
	const auto &bind = input.GetBindData<HetBind>();
	auto &scan = input.GetGlobalState<KvScan>();
	auto chunk = input.GetOutputChunk();
	if (scan.done.exchange(true)) {
		chunk.GetVector(0).SetSize(0);
		return;
	}
	for (idx_t i = 0; i < input.GetColumnCount(); i++) {
		auto vec = chunk.GetVector(i);
		if (input.GetColumnIndex(i) == KV_VIRTUAL_IDENTIFIER && bind.is_double) {
			vec.GetDataMutable<double>()[0] = 2.5;
		} else {
			vec.GetDataMutable<int64_t>()[0] = input.GetColumnIndex(i) == KV_VIRTUAL_IDENTIFIER ? 2 : 1;
		}
		vec.SetSize(1);
	}
}

} // namespace

TEST_CASE("Stable C++API: multi-file function checks the virtual columns of every file", "[cpp_api][multi_file]") {
	auto db = Instance(":memory:");
	auto conn = db.Connect();
	auto &factory = conn.GetFactory();
	auto single = TableFunction::Create(factory);
	single.SetName("cpp_het_single");
	single.WithSignature([&](FunctionSignature &sig) {
		sig.AddParameter("file", factory.CreateType(LogicalTypeId::ANY), FunctionParameterKind::POSITIONAL_ONLY);
	});
	single.SetBindCallback(HetBindCallback)
	    .SetInitGlobalCallback(KvInitGlobal)
	    .SetExecCallback(HetExec)
	    .SetProjectionPushdown(true);
	conn.Register(single);
	auto multi = MultiFileFunction::Create(factory);
	multi.SetName("cpp_het").SetSingleFileFunction("cpp_het_single").SetFileExtension("kv");
	conn.Register(multi);

	const auto directory = fs::path(duckdb::TestCreatePath("cpp_api_het"));
	fs::create_directories(directory);
	auto file = [&](const char *name) {
		auto path = (directory / name).string();
		std::ofstream(path) << "x";
		return "'" + path + "'";
	};
	const auto a = file("a.kv");
	const auto b = file("b.kv");
	const auto d = file("d.kv");
	const auto n = file("n.kv");

	REQUIRE(CollectKvRow(conn.Execute("SELECT v FROM cpp_het([" + a + ", " + b + "])"), 1) ==
	        std::vector<int64_t> {2, 2});
	// a file that declares the column with another type, or not at all, is refused by name
	REQUIRE_THROWS_WITH(conn.Execute("SELECT v FROM cpp_het([" + a + ", " + d + "])").Drain(),
	                    Catch::Contains("d.kv") && Catch::Contains("DOUBLE"));
	REQUIRE_THROWS_WITH(conn.Execute("SELECT v FROM cpp_het([" + d + ", " + a + "])").Drain(),
	                    Catch::Contains("a.kv") && Catch::Contains("BIGINT"));
	REQUIRE_THROWS_WITH(conn.Execute("SELECT v FROM cpp_het([" + a + ", " + n + "])").Drain(),
	                    Catch::Contains("n.kv") && Catch::Contains("not available"));
	// the other columns can still be read
	REQUIRE(CollectKvRow(conn.Execute("SELECT x FROM cpp_het([" + a + ", " + d + ", " + n + "])"), 1) ==
	        std::vector<int64_t> {1, 1, 1});
}

TEST_CASE("Stable C++API: multi-file function binds the other files against the first by default",
          "[cpp_api][multi_file]") {
	auto db = Instance(":memory:");
	auto conn = db.Connect();
	RegisterKv(conn, false);
	KvFiles files;
	ResetObserved();

	// only the first file is sampled: the columns of the other files are not part of the result
	REQUIRE(CollectKvRow(conn.Execute("SELECT a FROM cpp_kv('" + files.Glob() + "') ORDER BY a"), 1) ==
	        std::vector<int64_t> {0, 0, 1});
	REQUIRE(binds_without_expected >= 1);
	REQUIRE(binds_with_expected >= 2);
	REQUIRE(binds_with_expected_data == binds_with_expected);
	REQUIRE(combine_calls == 0);
}

TEST_CASE("Stable C++API: multi-file function combines the schemas of the sampled files", "[cpp_api][multi_file]") {
	auto db = Instance(":memory:");
	auto conn = db.Connect();
	RegisterKv(conn, true);
	KvFiles files;
	ResetObserved();

	// the combined columns, sorted by the callback, are the schema every file is read with
	REQUIRE(CollectKvRow(conn.Execute("SELECT a, b, c, d FROM cpp_kv('" + files.Glob() +
	                                  "', maximum_sample_files = 8) ORDER BY a DESC, b DESC"),
	                     4) == std::vector<int64_t> {1, 0, 0, 0, 0, 1, 0, 0, 0, 0, 1, 1});
	REQUIRE(combine_calls == 1);
	REQUIRE(combine_files == 3);
	REQUIRE(combine_by_name_columns == 4);
	REQUIRE_FALSE(combine_union_by_name);
	// the files are read with the combined schema and the bind data of the callback
	REQUIRE(binds_with_expected >= 3);
	REQUIRE(binds_with_expected_data == binds_with_expected);

	ResetObserved();
	REQUIRE(CollectKvRow(conn.Execute("SELECT a FROM cpp_kv('" + files.Glob() + "', union_by_name = true) ORDER BY a"),
	                     1) == std::vector<int64_t> {0, 0, 1});
	REQUIRE(combine_calls == 1);
	REQUIRE(combine_files == 3);
	REQUIRE(combine_union_by_name);
}

TEST_CASE("Stable C++API: multi-file function samples the number of files its option names", "[cpp_api][multi_file]") {
	auto db = Instance(":memory:");
	auto conn = db.Connect();
	RegisterKv(conn, true);
	KvFiles files;

	// without the option only the first file is sampled: there is nothing to combine
	ResetObserved();
	REQUIRE(CollectKvRow(conn.Execute("SELECT * FROM cpp_kv('" + files.Glob() + "')"), 1).size() == 3);
	REQUIRE(combine_calls == 0);

	ResetObserved();
	REQUIRE(
	    CollectKvRow(conn.Execute("SELECT b FROM cpp_kv('" + files.Glob() + "', maximum_sample_files = 2) ORDER BY b"),
	                 1) == std::vector<int64_t> {0, 0, 1});
	REQUIRE(combine_calls == 1);
	REQUIRE(combine_files == 2);

	ResetObserved();
	REQUIRE(
	    CollectKvRow(conn.Execute("SELECT d FROM cpp_kv('" + files.Glob() + "', maximum_sample_files = -1) ORDER BY d"),
	                 1) == std::vector<int64_t> {0, 0, 1});
	REQUIRE(combine_calls == 1);
	REQUIRE(combine_files == 3);
}

TEST_CASE("Stable C++API: multi-file function over an unregistered single-file function", "[cpp_api][multi_file]") {
	auto db = Instance(":memory:");
	auto conn = db.Connect();
	RegisterKv(conn, true, false);
	KvFiles files;
	ResetObserved();

	REQUIRE(CollectKvRow(conn.Execute("SELECT a, b, c, d FROM cpp_kv('" + files.Glob() +
	                                  "', maximum_sample_files = 8) ORDER BY a DESC, b DESC"),
	                     4) == std::vector<int64_t> {1, 0, 0, 0, 0, 1, 0, 0, 0, 0, 1, 1});
	REQUIRE(combine_calls == 1);
	// the single-file function is not callable on its own, nor listed
	REQUIRE_THROWS(conn.Execute("SELECT * FROM cpp_kv_single('x_y.kv')").Drain());
	REQUIRE(CollectKvRow(conn.Execute("SELECT count(*) FROM duckdb_functions() WHERE function_name = 'cpp_kv_single'"),
	                     1) == std::vector<int64_t> {0});
}

TEST_CASE("Stable C++API: multi-file function keeps the virtual columns of the bind when combining schemas",
          "[cpp_api][multi_file]") {
	for (bool combine : {false, true}) {
		auto db = Instance(":memory:");
		auto conn = db.Connect();
		RegisterKv(conn, combine);
		KvFiles files;
		for (auto option : {"", ", union_by_name = true", ", maximum_sample_files = 8"}) {
			REQUIRE(CollectKvRow(conn.Execute("SELECT kv_virtual FROM cpp_kv('" + files.Glob() + "'" + option + ")"),
			                     1) == std::vector<int64_t> {7, 7, 7});
		}
	}
}

TEST_CASE("Stable C++API: multi-file function refusals", "[cpp_api][multi_file]") {
	auto db = Instance(":memory:");
	auto conn = db.Connect();

	// no expected schema outside of a multi-file scan
	auto single = TableFunction::Create(conn.GetFactory());
	single.SetName("cpp_kv_direct");
	single.WithSignature([&](FunctionSignature &sig) {
		sig.AddParameter("file", conn.GetFactory().CreateType(LogicalTypeId::ANY),
		                 FunctionParameterKind::POSITIONAL_ONLY);
	});
	single.SetBindCallback(KvBindCallback)
	    .SetInitGlobalCallback(KvInitGlobal)
	    .SetExecCallback(KvExec)
	    .SetProjectionPushdown(true);
	conn.Register(single);
	ResetObserved();
	REQUIRE(CollectKvRow(conn.Execute("SELECT * FROM cpp_kv_direct('x_y.kv')"), 2) == std::vector<int64_t> {1, 1});
	REQUIRE(binds_without_expected == 1);
	REQUIRE(binds_with_expected == 0);
}
