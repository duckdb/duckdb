#include "catch.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/main/extension/extension_loader.hpp"
#include "duckdb/main/extension/external_extension_provider.hpp"
#include "duckdb/main/extension/linked_extension_registry.hpp"
#include "duckdb/main/extension_helper.hpp"
#include "duckdb/main/extension_install_info.hpp"
#include "test_helpers.hpp"

using namespace duckdb;

TEST_CASE("A linked loadable_extensions library is the default external extension provider", "[api]") {
	// statically linked extensions could replace the provider when they load
	DBConfig db_config;
	db_config.options.load_extensions = false;
	DuckDB db(nullptr, &db_config);
	auto &config = DBConfig::GetConfig(*db.instance);
	auto &provider = config.GetExternalExtensionProvider();
	bool linked = false;
	for (auto &entry : config.linked_extensions) {
		linked = linked || entry.name == "loadable_extensions";
	}
	CHECK(provider.GetName() == (linked ? "dynamic" : "none"));
	if (!linked) {
		return;
	}
	CHECK(provider.SupportsExternalExtensions());
	CHECK(provider.UsesExtensionDirectory());

	Connection con(db);
	auto result = con.Query("SELECT count(*) FROM duckdb_extensions() WHERE extension_name = 'loadable_extensions'");
	REQUIRE_NO_FAIL(*result);
	CHECK(CHECK_COLUMN(result, 0, {0}));
}

TEST_CASE("The none external extension provider refuses installing and loading", "[api]") {
	DBConfig config;
	config.SetOptionByName("autoload_known_extensions", true);
	DuckDB db(nullptr, &config);
	db.instance->config.SetExternalExtensionProvider(make_shared_ptr<ExternalExtensionProvider>());
	Connection con(db);

	auto load = con.Query("LOAD 'does_not_exist.duckdb_extension'");
	REQUIRE(load->HasError());
	CHECK(StringUtil::Contains(load->GetError(), "does not link the loadable_extensions library"));

	auto install = con.Query("INSTALL does_not_exist FROM 'http://127.0.0.1:9'");
	REQUIRE(install->HasError());
	CHECK(StringUtil::Contains(install->GetError(), "does not link the loadable_extensions library"));

	CHECK(!ExtensionHelper::CanAutoloadExtension(*db.instance, "json"));
	REQUIRE_THROWS(db.instance->config.SetExternalExtensionProvider(nullptr));
}

namespace {

class ProviderPathFileSystem : public BaseFileSystem {
public:
	bool CanHandleFile(const string &path) override {
		return StringUtil::StartsWith(path, "provider://");
	}

	string GetName() const override {
		return "provider_paths";
	}

	bool DirectoryExists(Context &context, const string &directory) override {
		throw IOException("Provider extensions must not use a local directory");
	}

	string CanonicalizePath(Context &context, const string &path) override {
		throw IOException("Provider paths must not be canonicalized by the loader");
	}
};

class DirectorylessExtensionProvider : public ExternalExtensionProvider {
public:
	explicit DirectorylessExtensionProvider(string filename_p) : filename(std::move(filename_p)) {
	}

	bool SupportsExternalExtensions() const override {
		return true;
	}

	bool UsesExtensionDirectory() const override {
		return false;
	}

	unique_ptr<ExtensionInstallInfo> Install(DatabaseInstance &db, FileSystem &fs, const string &local_path,
	                                         const string &extension, ExtensionInstallOptions &options,
	                                         optional_ptr<ClientContext> context) override {
		if (!local_path.empty()) {
			throw IOException("Provider extensions must not use a local install path");
		}
		return make_uniq<ExtensionInstallInfo>();
	}

	bool TryInitialLoad(DatabaseInstance &db, FileSystem &fs, const string &extension, const string &repository_name,
	                    bool core_only, ExtensionInitResult &result, string &error) override {
		load_attempts++;
		if (extension != "provider_test") {
			error = "Extension not found by provider";
			return false;
		}
		result.filename = filename;
		result.canonical_filename_path = "provider://opened/provider_test.duckdb_extension";
		result.filebase = extension;
		result.abi_type = ExtensionABIType::CPP;
		result.lib_hdl = nullptr;
		result.install_info = make_uniq<ExtensionInstallInfo>();
		result.install_info->mode = ExtensionInstallMode::NOT_INSTALLED;
		return true;
	}

	void *TryLoadFunction(void *library, const string &function_name) override {
		if (function_name != "provider_test_duckdb_cpp_init") {
			return nullptr;
		}
		return reinterpret_cast<void *>(Initialize);
	}

	idx_t load_attempts = 0;

private:
	static void Initialize(ExtensionLoader &loader) {
		SecretType secret_type;
		secret_type.name = Identifier("provider_secret");
		secret_type.deserializer = KeyValueSecret::Deserialize<KeyValueSecret>;
		secret_type.default_provider = "config";
		loader.RegisterSecretType(secret_type);
	}

	string filename;
};

} // namespace

TEST_CASE("Directoryless extension providers load once without resolving paths", "[api]") {
	for (bool autoload : {true, false}) {
		for (const auto &filename : {"https://provider.test/provider_test.duckdb_extension",
		                             "provider://modules/provider_test.duckdb_extension"}) {
			DBConfig config;
			config.SetOptionByName("autoload_known_extensions", autoload);
			config.SetOptionByName("extension_directory", "provider://extensions");
			DuckDB db(nullptr, &config);
			auto provider = make_shared_ptr<DirectorylessExtensionProvider>(filename);
			db.instance->config.SetExternalExtensionProvider(provider);
			FileSystem::GetFileSystem(*db.instance).RegisterSubSystem(make_uniq<ProviderPathFileSystem>());
			Connection con(db);

			REQUIRE_NO_FAIL(con.Query("INSTALL provider_test"));
			ExtensionInstallOptions options;
			REQUIRE_NOTHROW(ExtensionHelper::InstallExtension(*db.instance, FileSystem::GetLocal(*db.instance),
			                                                  "provider_test", options));
			REQUIRE_NO_FAIL(con.Query("UPDATE EXTENSIONS"));
			auto update = con.Query("UPDATE EXTENSIONS (provider_test)");
			REQUIRE(update->HasError());
			CHECK(StringUtil::Contains(update->GetError(), "extensions are not installed locally"));

			REQUIRE_NO_FAIL(con.Query("LOAD provider_test"));
			REQUIRE_NO_FAIL(con.Query("LOAD provider_test"));
			CHECK(provider->load_attempts == 1);
			auto info = ExtensionManager::Get(*db.instance).GetExtensionInfo("provider_test");
			REQUIRE(info);
			CHECK(info->file_path == "provider://opened/provider_test.duckdb_extension");
			auto loaded = con.Query("SELECT count(*) FROM duckdb_extensions() "
			                        "WHERE extension_name = 'provider_test' AND loaded");
			REQUIRE_NO_FAIL(*loaded);
			CHECK(CHECK_COLUMN(loaded, 0, {1}));
			auto secrets = con.Query("SELECT count(*) FROM duckdb_secret_types() WHERE type = 'provider_secret'");
			REQUIRE_NO_FAIL(*secrets);
			CHECK(CHECK_COLUMN(secrets, 0, {1}));
		}
	}
}

TEST_CASE("Directoryless extension providers respect load errors and external access", "[api]") {
	DBConfig config;
	config.SetOptionByName("autoinstall_known_extensions", false);
	DuckDB db(nullptr, &config);
	auto provider =
	    make_shared_ptr<DirectorylessExtensionProvider>("https://provider.test/provider_test.duckdb_extension");
	db.instance->config.SetExternalExtensionProvider(provider);
	Connection con(db);

	auto missing = con.Query("LOAD provider_missing");
	REQUIRE(missing->HasError());
	CHECK(StringUtil::Contains(missing->GetError(), "Extension not found by provider"));
	CHECK(provider->load_attempts == 1);

	REQUIRE_NO_FAIL(con.Query("SET enable_external_access = false"));
	auto disabled = con.Query("LOAD provider_test");
	REQUIRE(disabled->HasError());
	CHECK(StringUtil::Contains(disabled->GetError(), "Loading external extensions is disabled"));
	CHECK(provider->load_attempts == 1);
}

TEST_CASE("Automatic installs go to the linked local extension repository unless a setting says otherwise", "[api]") {
	DuckDB db(nullptr);
	auto &config = DBConfig::GetConfig(*db.instance);
	bool linked = false;
	for (auto &entry : config.linked_extensions) {
		linked = linked || entry.name == "local_extension_repository";
	}
	auto core = ExtensionRepository::GetCoreRepository();
	auto repository = ExtensionHelper::GetAutoinstallRepository(*db.instance);
	CHECK(linked == !config.options.default_autoinstall_repository.empty());
	CHECK(repository.path == (linked ? config.options.default_autoinstall_repository : core.path));

	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("SET custom_extension_repository = 'http://custom.test'"));
	CHECK(ExtensionHelper::GetAutoinstallRepository(*db.instance).path == "http://custom.test");
	REQUIRE_NO_FAIL(con.Query("SET autoinstall_extension_repository = 'http://autoinstall.test'"));
	CHECK(ExtensionHelper::GetAutoinstallRepository(*db.instance).path == "http://autoinstall.test");
	REQUIRE_NO_FAIL(con.Query("RESET autoinstall_extension_repository"));
	REQUIRE_NO_FAIL(con.Query("RESET custom_extension_repository"));
	CHECK(ExtensionHelper::GetAutoinstallRepository(*db.instance).path == repository.path);
}
