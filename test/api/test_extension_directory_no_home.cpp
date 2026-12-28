#include "catch.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/main/extension_helper.hpp"
#include "test_helpers.hpp"

#include <cstdlib>

using namespace duckdb;

namespace {

static const char *HomeVariable() {
#ifdef DUCKDB_WINDOWS
	return "USERPROFILE";
#else
	return "HOME";
#endif
}

static void SetHomeVariable(bool has_home, const string &home) {
#ifdef DUCKDB_WINDOWS
	_putenv_s(HomeVariable(), has_home ? home.c_str() : "");
#else
	if (has_home) {
		setenv(HomeVariable(), home.c_str(), 1);
	} else {
		unsetenv(HomeVariable());
	}
#endif
}

//! Runs a test without a home directory, as in containers and serverless runtimes, and restores it afterwards
class NoHomeDirectoryScope {
public:
	NoHomeDirectoryScope() {
		auto value = std::getenv(HomeVariable());
		has_home = value != nullptr;
		if (value) {
			home = value;
		}
		SetHomeVariable(false, string());
	}
	~NoHomeDirectoryScope() {
		SetHomeVariable(has_home, home);
	}

private:
	bool has_home;
	string home;
};

} // namespace

TEST_CASE("Test extension directory is created when there is no home directory", "[api]") {
	NoHomeDirectoryScope no_home;
	REQUIRE(FileSystem::GetDefaultHomeDirectory().empty());
	auto &fs = TestLocalFileSystem();

	// an explicitly configured extension directory does not depend on the home directory, so it must be created
	// without one
	auto require_created = [&](DBConfig &config, const string &extension_directory) {
		TestDeleteDirectory(extension_directory);
		DuckDB db(nullptr, &config);
		string directory;
		REQUIRE_NOTHROW(directory = ExtensionHelper::ExtensionDirectory(*db.instance, fs));
		REQUIRE(fs.DirectoryExists(directory));
		REQUIRE(StringUtil::StartsWith(directory, fs.ConvertSeparators(extension_directory)));
	};

	{
		// the extension_directories setting
		auto extension_directory = TestCreatePath("extension_dirs_no_home");
		DBConfig config;
		config.SetOptionByName("extension_directories",
		                       Value::LIST(LogicalType::VARCHAR, {Value(extension_directory)}));
		require_created(config, extension_directory);
	}
	{
		// the deprecated extension_directory setting
		auto extension_directory = TestCreatePath("extension_dir_no_home");
		DBConfig config;
		config.SetOptionByName("extension_directory", Value(extension_directory));
		require_created(config, extension_directory);
	}
}

TEST_CASE("Test INSTALL creates the configured extension directory when there is no home directory", "[api]") {
	NoHomeDirectoryScope no_home;
	REQUIRE(FileSystem::GetDefaultHomeDirectory().empty());
	auto &fs = TestLocalFileSystem();

	// the directory must not exist yet: the home directory check only runs when INSTALL has to create it
	auto require_install_creates = [&](const string &extension_directory, const string &set_query) {
		TestDeleteDirectory(extension_directory);
		DuckDB db(nullptr);
		Connection con(db);
		REQUIRE_NO_FAIL(con.Query(set_query));
		REQUIRE(!fs.DirectoryExists(fs.ConvertSeparators(extension_directory)));

		// a failing install created the configured directory and reports the repository, not a missing home directory
		auto result = con.Query("INSTALL json FROM '" + TestCreatePath("no_such_repository") + "'");
		REQUIRE(result->HasError());
		REQUIRE(!StringUtil::Contains(result->GetError(), "home directory"));
		REQUIRE(fs.DirectoryExists(fs.ConvertSeparators(extension_directory)));
	};

	{
		// the extension_directories setting
		auto extension_directory = TestCreatePath("extension_dirs_no_home_install");
		require_install_creates(extension_directory, "SET extension_directories=['" + extension_directory + "']");
	}
	{
		// the deprecated extension_directory setting
		auto extension_directory = TestCreatePath("extension_dir_no_home_install");
		require_install_creates(extension_directory, "SET extension_directory='" + extension_directory + "'");
	}
}

TEST_CASE("Test a ~ extension directory without a home directory is reported", "[api]") {
	NoHomeDirectoryScope no_home;
	REQUIRE(FileSystem::GetDefaultHomeDirectory().empty());

	// a configured directory starting with ~ expands into the home directory, so without one it cannot be created
	for (auto &set_query : {"SET extension_directories=['~/extension_dir_no_home_probe']",
	                        "SET extension_directory='~/extension_dir_no_home_probe'"}) {
		DuckDB db(nullptr);
		Connection con(db);
		REQUIRE_NO_FAIL(con.Query(set_query));
		REQUIRE_THROWS_WITH(ExtensionHelper::ExtensionDirectory(*con.context),
		                    Catch::Contains("Can't find the home directory: no home directory is set"));
	}
}

TEST_CASE("Test extension directory under a missing home directory is reported", "[api]") {
	// the default extension directory expands into the home directory: a home directory that does not exist is an
	// error that names the directory, rather than a failed directory creation
	DuckDB db(nullptr);
	Connection con(db);
	auto missing_home = TestCreatePath("missing_home");
	REQUIRE_NO_FAIL(con.Query("SET home_directory='" + missing_home + "'"));
	REQUIRE_THROWS_WITH(ExtensionHelper::ExtensionDirectory(*con.context),
	                    Catch::Contains("Can't find the home directory at '" + missing_home + "'"));
}

TEST_CASE("Test default extension directory without a home directory is reported", "[api]") {
	NoHomeDirectoryScope no_home;
	REQUIRE(FileSystem::GetDefaultHomeDirectory().empty());

	// the default extension directory expands into the home directory, so without one it cannot be derived
	DuckDB db(nullptr);
	Connection con(db);
	REQUIRE_THROWS_WITH(ExtensionHelper::ExtensionDirectory(*con.context),
	                    Catch::Contains("Can't find the home directory: no home directory is set"));
}
