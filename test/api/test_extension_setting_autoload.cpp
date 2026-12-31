#include "catch.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/main/extension/linked_extension_registry.hpp"
#include "duckdb/main/extension_helper.hpp"
#include "test_helpers.hpp"

#include <iostream>
#include <map>
#include <set>

using namespace duckdb;

static bool ExtensionIsLinked(const string &extension_name) {
	for (auto &linked : LinkedExtensionRegistry::Get()) {
		if (StringUtil::CIEquals(linked.name, extension_name)) {
			return true;
		}
	}
	return false;
}

TEST_CASE("Test autoload of extension settings", "[api]") {
	DBConfig config;
	config.SetOptionByName("timezone", "America/Los_Angeles");

	config.SetOptionByName("allow_unsigned_extensions", true);
	config.SetOptionByName("autoload_known_extensions", true);
	auto env_var = std::getenv("LOCAL_EXTENSION_REPO");
	if (!env_var) {
		return;
	}
	config.SetOptionByName("autoinstall_extension_repository", string(env_var));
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

	if (ExtensionIsLinked("vss")) {
		// a copy linked into this binary loads regardless of the settings
		duckdb::unique_ptr<DuckDB> db;
		REQUIRE_NOTHROW(db = make_uniq<DuckDB>(nullptr, &config));
		return;
	}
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
	auto &test_fs = TestLocalFileSystem();
	bool installed_anything = false;
	if (test_fs.DirectoryExists(TestDirectoryPath() + "/non_autoloadable_setting")) {
		test_fs.ListFiles(TestDirectoryPath() + "/non_autoloadable_setting",
		                  [&](const string &, bool) { installed_anything = true; });
	}
	REQUIRE(!installed_anything);
}

TEST_CASE("Test startup option of an installed non-autoloadable extension loads the installed copy", "[api]") {
	auto env_var = std::getenv("LOCAL_EXTENSION_REPO");
	if (!env_var) {
		return;
	}
	auto extension_dir = TestDirectoryPath() + "/installed_non_autoloadable_setting";
	{
		// install vss (not autoloadable) from the local repository
		DBConfig config;
		config.SetOptionByName("extension_directories", Value::LIST(LogicalType::VARCHAR, {Value(extension_dir)}));
		config.SetOptionByName("allow_unsigned_extensions", true);
		DuckDB db(nullptr, &config);
		Connection con(db);
		auto install_result = con.Query("INSTALL vss FROM '" + string(env_var) + "'");
		if (install_result->HasError()) {
			// the local repository does not provide vss
			return;
		}
	}

	// opening with the setting must load the installed copy, without auto-installing anything
	DBConfig config;
	config.SetOptionByName("extension_directories", Value::LIST(LogicalType::VARCHAR, {Value(extension_dir)}));
	config.SetOptionByName("allow_unsigned_extensions", true);
	config.SetOptionByName("autoload_known_extensions", true);
	config.SetOptionByName("autoinstall_known_extensions", false);
	config.SetOptionByName("hnsw_enable_experimental_persistence", Value::BOOLEAN(true));
	REQUIRE(config.options.unrecognized_options.count("hnsw_enable_experimental_persistence"));

	duckdb::unique_ptr<DuckDB> db;
	REQUIRE_NOTHROW(db = make_uniq<DuckDB>(nullptr, &config));
	Connection con(*db);
	auto res = con.Query("select current_setting('hnsw_enable_experimental_persistence')");
	REQUIRE(CHECK_COLUMN(res, 0, {Value::BOOLEAN(true)}));
}

TEST_CASE("Test startup option of a linked extension works with autoload disabled", "[api]") {
	if (!ExtensionIsLinked("parquet")) {
		return;
	}
	DBConfig config;
	config.SetOptionByName("autoload_known_extensions", false);
	config.SetOptionByName("autoinstall_known_extensions", false);
	// binary_as_string belongs to parquet: the linked copy must load even with auto-loading disabled
	config.SetOptionByName("binary_as_string", Value::BOOLEAN(true));
	REQUIRE(config.options.unrecognized_options.count("binary_as_string"));

	duckdb::unique_ptr<DuckDB> db;
	REQUIRE_NOTHROW(db = make_uniq<DuckDB>(nullptr, &config));
	Connection con(*db);
	auto res = con.Query("select current_setting('binary_as_string')");
	REQUIRE(CHECK_COLUMN(res, 0, {Value::BOOLEAN(true)}));
}

TEST_CASE("Test implicit autoload respects autoload_known_extensions for a linked extension", "[api]") {
	if (!ExtensionIsLinked("parquet")) {
		return;
	}
	DBConfig config;
	// do not load the linked extensions at startup
	config.options.load_extensions = false;
	config.SetOptionByName("autoload_known_extensions", false);
	config.SetOptionByName("autoinstall_known_extensions", false);
	DuckDB db(nullptr, &config);
	REQUIRE(!db.instance->ExtensionIsLoaded("parquet"));

	// with auto-loading disabled, the implicit load paths may not load even a linked copy
	REQUIRE(!ExtensionHelper::TryAutoLoadExtension(*db.instance, "parquet"));
	REQUIRE(!ExtensionHelper::TryAutoLoadAvailableExtension(*db.instance, "parquet"));
	REQUIRE(!db.instance->ExtensionIsLoaded("parquet"));

	// with auto-loading enabled, the linked copy loads without installing anything
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("SET autoload_known_extensions=true"));
	REQUIRE(ExtensionHelper::TryAutoLoadExtension(*db.instance, "parquet"));
	REQUIRE(db.instance->ExtensionIsLoaded("parquet"));
}
