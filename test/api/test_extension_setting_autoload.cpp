#include "catch.hpp"
#include "duckdb/common/local_file_system.hpp"
#include "duckdb/common/string_util.hpp"
#include "test_helpers.hpp"

#include <iostream>
#include <map>
#include <set>

using namespace duckdb;

TEST_CASE("Test autoload of extension settings", "[api]") {
	DBConfig config;
	config.SetOptionByName("timezone", "America/Los_Angeles");

	config.SetOptionByName("allow_unsigned_extensions", true);
	config.SetOptionByName("autoload_known_extensions", true);
	auto env_var = std::getenv("LOCAL_EXTENSION_REPO");
	if (!env_var) {
		return;
	}
	config.SetOptionByName("autoinstall_extension_repo", string(env_var));
	REQUIRE(config.options.unrecognized_options.count("timezone"));

	// Create a connection
	duckdb::unique_ptr<DuckDB> db;
	REQUIRE_NOTHROW(db = make_uniq<DuckDB>(nullptr, &config));
	Connection con(*db);

	auto res = con.Query("select current_setting('timezone')");
	REQUIRE(CHECK_COLUMN(res, 0, {Value("America/Los_Angeles")}));
}

TEST_CASE("Test startup option of a non-autoloadable extension does not trigger autoload", "[api]") {
	DBConfig config;
	config.SetOptionByName(
	    "extension_directories",
	    Value::LIST(LogicalType::VARCHAR, {Value(TestDirectoryPath() + "/non_autoloadable_setting")}));
	// hnsw_enable_experimental_persistence belongs to vss, which is not autoloadable
	config.SetOptionByName("hnsw_enable_experimental_persistence", Value::BOOLEAN(true));
	REQUIRE(config.options.unrecognized_options.count("hnsw_enable_experimental_persistence"));

	string error_message;
	try {
		DuckDB db(nullptr, &config);
		// opening must fail: vss may not be auto-installed or auto-loaded
		REQUIRE(false);
	} catch (std::exception &ex) {
		error_message = ex.what();
	}
	REQUIRE(StringUtil::Contains(error_message, "vss"));
	REQUIRE(StringUtil::Contains(error_message, "not eligible for auto-loading"));

	// nothing was installed by the failed open
	LocalFileSystem test_fs;
	bool installed_anything = false;
	if (test_fs.DirectoryExists(TestDirectoryPath() + "/non_autoloadable_setting", nullptr)) {
		test_fs.ListFiles(
		    TestDirectoryPath() + "/non_autoloadable_setting", [&](const string &, bool) { installed_anything = true; },
		    nullptr);
	}
	REQUIRE(!installed_anything);
}
