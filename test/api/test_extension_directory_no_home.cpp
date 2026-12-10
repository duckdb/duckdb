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

	// an explicit extension directory does not depend on the home directory, so it must be created without one
	auto extension_directory = TestCreatePath("extension_dir_no_home");
	DBConfig config;
	config.SetOptionByName("extension_directory", extension_directory);
	DuckDB db(nullptr, &config);
	Connection con(db);

	auto &fs = TestLocalFileSystem();
	string directory;
	REQUIRE_NOTHROW(directory = ExtensionHelper::ExtensionDirectory(*db.instance, fs));
	REQUIRE(fs.DirectoryExists(directory));
	REQUIRE(StringUtil::StartsWith(directory, fs.ConvertSeparators(extension_directory)));

	// the same through SQL: a failing install reports the repository, not a missing home directory
	auto result = con.Query("INSTALL json FROM '" + TestCreatePath("no_such_repository") + "'");
	REQUIRE(result->HasError());
	REQUIRE(!StringUtil::Contains(result->GetError(), "home directory"));
}

TEST_CASE("Test extension directory under a missing home directory is reported", "[api]") {
	// the default extension directory lives under the home directory: a home directory that does not exist is an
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

	// the default extension directory lives under the home directory, so without one it cannot be derived
	DuckDB db(nullptr);
	Connection con(db);
	REQUIRE_THROWS_WITH(ExtensionHelper::ExtensionDirectory(*con.context),
	                    Catch::Contains("Can't find the home directory: no home directory is set"));
}
