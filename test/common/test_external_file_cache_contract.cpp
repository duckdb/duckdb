#include "catch.hpp"
#include "test_helpers.hpp"
#include "bound_file_system.hpp"
#include "duckdb/common/atomic.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/virtual_file_system.hpp"
#include "duckdb/main/connection.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/main/query_profiler.hpp"
#include "duckdb/main/secret/secret_manager.hpp"
#include "duckdb/storage/external_file_cache/caching_file_system.hpp"
#include "duckdb/storage/external_file_cache/external_file_cache_util.hpp"

namespace duckdb {
namespace {

struct ContractSnapshot {
	string bytes;
	FileMetadata metadata;
};

class ContractFileHandle : public FileHandle {
public:
	ContractFileHandle(BaseFileSystem &fs, const string &path, FileOpenFlags flags,
	                   shared_ptr<ContractSnapshot> snapshot_p)
	    : FileHandle(fs, path, flags), snapshot(std::move(snapshot_p)) {
	}

	shared_ptr<ContractSnapshot> snapshot;
	idx_t position = 0;
	void Close() override {
	}
};

class ContractFileSystem : public BaseFileSystem {
public:
	shared_ptr<ContractSnapshot> AddSnapshot(const string &name, idx_t size, char value, bool validators,
	                                         optional<timestamp_t> deadline) {
		auto snapshot = make_shared_ptr<ContractSnapshot>();
		snapshot->bytes.assign(size, value);
		snapshot->metadata.file_size = NumericCast<int64_t>(size);
		snapshot->metadata.file_type = FileType::FILE_TYPE_REGULAR;
		snapshot->metadata.version_tag = validators ? name : string();
		snapshot->metadata.cache_valid_until = deadline;
		snapshot->metadata.extended_file_info["provider_snapshot"] = name;
		snapshots[name] = snapshot;
		current = snapshot;
		return snapshot;
	}

	string GetName() const override {
		return "CacheContractFileSystem";
	}
	bool CanSeek() override {
		return true;
	}
	bool OnDiskFile(FileHandle &) override {
		return false;
	}
	bool SupportsOpenFileExtended() const override {
		return true;
	}
	unique_ptr<FileHandle> OpenFileExtended(Context &, const OpenFileInfo &info, FileOpenFlags flags) override {
		open_operations++;
		if (info.extended_info && info.extended_info->options.count("force_full_download")) {
			full_download_options_seen++;
		}
		auto snapshot = current;
		string requested;
		if (honor_snapshot_options && info.extended_info &&
		    info.extended_info->TryGetOption("provider_snapshot", requested)) {
			snapshot = snapshots.at(requested);
		} else if (honor_version_tag && info.extended_info &&
		           info.extended_info->TryGetOption("version_tag", requested)) {
			snapshot = snapshots.at(requested);
		}
		auto handle = make_uniq<ContractFileHandle>(*this, info.path, flags, snapshot);
		handle->track_io = track_io;
		return std::move(handle);
	}
	FileMetadata Stats(FileHandle &handle) override {
		stats++;
		return handle.Cast<ContractFileHandle>().snapshot->metadata;
	}
	int64_t GetFileSize(FileHandle &handle) override {
		return handle.Cast<ContractFileHandle>().snapshot->metadata.file_size;
	}
	void Seek(FileHandle &handle, idx_t position) override {
		handle.Cast<ContractFileHandle>().position = position;
	}
	idx_t SeekPosition(FileHandle &handle) override {
		return handle.Cast<ContractFileHandle>().position;
	}
	FileType GetFileType(FileHandle &) override {
		return FileType::FILE_TYPE_REGULAR;
	}
	optional<timestamp_t> GetCacheValidUntil(FileHandle &handle) override {
		return handle.Cast<ContractFileHandle>().snapshot->metadata.cache_valid_until;
	}
	void Read(FileHandle &handle, void *buffer, int64_t amount, idx_t offset) override {
		auto &bytes = handle.Cast<ContractFileHandle>().snapshot->bytes;
		if (amount < 0 || offset > bytes.size() || NumericCast<idx_t>(amount) > bytes.size() - offset) {
			throw IOException("Contract read exceeds the handle's snapshot");
		}
		memcpy(buffer, bytes.data() + offset, NumericCast<idx_t>(amount));
		read_operations++;
		read_bytes += NumericCast<idx_t>(amount);
		if (after_read) {
			after_read();
		}
	}
	int64_t Read(FileHandle &handle, void *buffer, int64_t amount) override {
		auto &h = handle.Cast<ContractFileHandle>();
		const auto size = h.snapshot->bytes.size();
		const auto count = h.position >= size ? 0 : MinValue(NumericCast<idx_t>(amount), size - h.position);
		Read(handle, buffer, NumericCast<int64_t>(count), h.position);
		h.position += count;
		return NumericCast<int64_t>(count);
	}
	bool TryReadSuffix(FileHandle &handle, data_ptr_t buffer, idx_t length, SuffixReadResult &result) override {
		if (!suffix_supported) {
			return false;
		}
		auto &snapshot = *handle.Cast<ContractFileHandle>().snapshot;
		const auto count = MinValue<idx_t>(snapshot.bytes.size(), length);
		memcpy(buffer, snapshot.bytes.data() + snapshot.bytes.size() - count, count);
		read_operations++;
		read_bytes += count;
		result.bytes_read = count;
		result.metadata = snapshot.metadata;
		if (after_suffix) {
			after_suffix();
		}
		return true;
	}

	bool suffix_supported = true;
	bool track_io = true;
	bool honor_snapshot_options = true;
	bool honor_version_tag = false;
	std::function<void()> after_suffix;
	std::function<void()> after_read;
	atomic<idx_t> stats {0};
	atomic<idx_t> read_operations {0};
	atomic<idx_t> read_bytes {0};
	atomic<idx_t> open_operations {0};
	idx_t full_download_options_seen = 0;
	shared_ptr<ContractSnapshot> current;
	unordered_map<string, shared_ptr<ContractSnapshot>> snapshots;
};

class ReplacingSecretStorage : public CatalogSetSecretStorage {
public:
	explicit ReplacingSecretStorage(DatabaseInstance &db) : CatalogSetSecretStorage(db, "cache_contract", 1) {
		secrets = make_uniq<CatalogSet>(Catalog::GetSystemCatalog(db));
	}

	unique_ptr<SecretEntry> GetSecretByName(const string &name, optional_ptr<CatalogTransaction> transaction) override {
		auto entry = CatalogSetSecretStorage::GetSecretByName(name, transaction);
		lookups++;
		if (entry && replacement) {
			StoreSecret(std::move(replacement), OnCreateConflict::REPLACE_ON_CONFLICT, transaction);
		}
		return entry;
	}

	unique_ptr<const BaseSecret> replacement;
	idx_t lookups = 0;
};

class RoutedContractFileSystem : public ContractFileSystem {
public:
	bool CanHandleFile(const string &path) override {
		return StringUtil::StartsWith(path, "s3://cache-contract/");
	}
	vector<OpenFileInfo> Glob(Context &, const string &path) override {
		return {OpenFileInfo(path)};
	}
	unique_ptr<FileHandle> OpenFileExtended(Context &context, const OpenFileInfo &info, FileOpenFlags flags) override {
		string name;
		REQUIRE(info.extended_info->TryGetSecretName(name));
		auto entry =
		    context.GetDatabase().GetSecretManager().GetSecretByName(context.GetSystemCatalogTransaction(), name);
		REQUIRE(entry);
		const auto endpoint =
		    entry->secret->Cast<KeyValueSecret>().TryGetValue(Identifier(route_option)).GetValue<string>();
		opens++;
		return make_uniq<ContractFileHandle>(*this, info.path, flags, snapshots.at(endpoint));
	}

	string route_option = "endpoint";
	idx_t opens = 0;
};

unique_ptr<const BaseSecret> ContractSecret(const string &endpoint) {
	auto secret = make_uniq<KeyValueSecret>(vector<string> {"s3://"}, "s3", "config", "route");
	secret->secret_map["endpoint"] = endpoint;
	secret->secret_map["secret"] = "cache-contract-private-credential";
	secret->redact_keys.insert("secret");
	return std::move(secret);
}

OpenFileInfo ContractInfo(const string &path, bool deferred, const string &snapshot = string()) {
	OpenFileInfo info(path);
	info.extended_info = make_shared_ptr<ExtendedOpenFileInfo>();
	info.extended_info->options["defer_file_info"] = Value::BOOLEAN(deferred);
	if (!snapshot.empty()) {
		info.extended_info->options["provider_snapshot"] = snapshot;
	}
	return info;
}

void RequireSnapshot(CachingFileHandle &handle, const ContractSnapshot &snapshot) {
	if (!snapshot.bytes.empty()) {
		const auto count = MinValue<idx_t>(8, snapshot.bytes.size());
		auto resident = handle.TryReadResident(count, 0);
		if (resident) {
			string bytes(count, '\0');
			resident->CopyTo(data_ptr_cast(&bytes[0]), count);
			REQUIRE(bytes == snapshot.bytes.substr(0, count));
		}
	}
	FileBufferHandleGroup suffix;
	SuffixReadResult suffix_result;
	if (handle.TryReadSuffix(8, suffix, suffix_result)) {
		REQUIRE(suffix_result.metadata.file_size == NumericCast<int64_t>(snapshot.bytes.size()));
		const auto count = MinValue<idx_t>(8, suffix_result.bytes_read);
		string bytes(count, '\0');
		if (count) {
			memcpy(&bytes[0], suffix.Ptr() + suffix_result.bytes_read - count, count);
		}
		REQUIRE(bytes == snapshot.bytes.substr(snapshot.bytes.size() - count));
	}
	REQUIRE(handle.GetFileSize() == snapshot.bytes.size());
	REQUIRE(handle.GetFileMetadata().file_size == NumericCast<int64_t>(snapshot.bytes.size()));
	idx_t amount = snapshot.bytes.size() + 16;
	handle.Seek(0);
	auto data = handle.Read(amount);
	REQUIRE(amount == snapshot.bytes.size());
	string bytes(amount, '\0');
	if (amount) {
		data.CopyTo(data_ptr_cast(&bytes[0]), amount);
	}
	REQUIRE(bytes == snapshot.bytes);
}

} // namespace

TEST_CASE("Cache contract matrix preserves snapshots and useful reuse", "[external_file_cache][cache-contract]") {
	DuckDB db(nullptr);
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("SET GLOBAL external_file_cache_remote_max_block_size=64"));
	auto &cache = db.instance->GetExternalFileCache();
	idx_t scenario = 0;
	for (const string mode : {"NO_VALIDATION", "VALIDATE_REMOTE", "VALIDATE_ALL"}) {
		REQUIRE_NO_FAIL(con.Query("SET validate_external_file_cache='" + mode + "'"));
		for (const idx_t size : {0, 1, 8, 63, 64, 65, 127}) {
			for (const bool validators : {false, true}) {
				for (const bool suffix_supported : {false, true}) {
					for (const bool deferred : {false, true}) {
						for (const bool reusable : {false, true}) {
							CAPTURE(mode, size, validators, suffix_supported, deferred, reusable);
							cache.SetEnabled(false);
							cache.SetEnabled(true);
							ContractFileSystem backend;
							backend.suffix_supported = suffix_supported;
							const auto deadline = reusable ? timestamp_t::infinity() : timestamp_t::ninfinity();
							auto a = backend.AddSnapshot("a", size, 'A', validators, deadline);
							BoundFileSystem bound(backend, *con.context);
							CachingFileSystem fs(bound, *db.instance);
							const auto path = StringUtil::Format("s3://cache-contract/%llu", scenario++);
							auto flags = FileFlags::FILE_FLAGS_READ;
							flags.SetRequestSizing(RequestSizing::BY_READER);
							auto &profiler = QueryProfiler::Get(*con.context);
							auto check = [&](CachingFileHandle &handle, const ContractSnapshot &snapshot) {
								const auto bytes = backend.read_bytes.load();
								const auto operations = backend.read_operations.load();
								const auto reported_bytes = profiler.GetQueryMetrics().GetBytesRead();
								const auto reported_operations = profiler.GetQueryMetrics().GetReadOperations();
								RequireSnapshot(handle, snapshot);
								REQUIRE(profiler.GetQueryMetrics().GetBytesRead() - reported_bytes ==
								        backend.read_bytes.load() - bytes);
								REQUIRE(profiler.GetQueryMetrics().GetReadOperations() - reported_operations ==
								        backend.read_operations.load() - operations);
							};
							auto info_a = ContractInfo(path, deferred, "a");
							{
								auto handle = fs.OpenFile(*con.context, info_a, flags);
								check(*handle, *a);
							}
							const auto cold_operations = backend.read_operations.load();
							{
								auto handle = fs.OpenFile(*con.context, info_a, flags);
								check(*handle, *a);
							}
							if (reusable && size) {
								REQUIRE(backend.read_operations.load() == cold_operations);
							}
							auto old_handle = fs.OpenFile(*con.context, info_a, flags);
							check(*old_handle, *a);
							if (reusable && size) {
								REQUIRE(old_handle->TryReadResident(MinValue<idx_t>(8, size), 0));
							}
							auto b = backend.AddSnapshot("b", size + 17, 'B', validators, deadline);
							{
								auto handle = fs.OpenFile(*con.context, ContractInfo(path, deferred, "b"), flags);
								check(*handle, *b);
							}
							check(*old_handle, *a);
							cache.SetEnabled(false);
							cache.SetEnabled(true);
							check(*old_handle, *a);
							{
								auto handle = fs.OpenFile(*con.context, ContractInfo(path, deferred, "b"), flags);
								check(*handle, *b);
							}
							uint64_t seed = scenario;
							for (idx_t step = 0; step < 8; step++) {
								seed = seed * 6364136223846793005ULL + 1;
								const auto action = (seed >> 32) % 4;
								CAPTURE(scenario, step, action);
								if (action == 0) {
									cache.SetEnabled(false);
									cache.SetEnabled(true);
								} else if (action == 1) {
									auto entry = cache.GetOrCreateCachedFile(path);
									annotated_lock_guard<annotated_shared_mutex> guard(entry->meta_lock);
									cache.DropBlocks(*entry);
								}
								auto handle = fs.OpenFile(*con.context,
								                          ContractInfo(path, deferred, action == 2 ? "a" : "b"), flags);
								check(*handle, action == 2 ? *a : *b);
								check(*old_handle, *a);
							}
						}
					}
				}
			}
		}
	}
	REQUIRE(scenario == 336);
}

TEST_CASE("Suffix I/O accounting follows actual reads and track_io",
          "[external_file_cache][cache-contract][profiling]") {
	for (const bool tracking : {false, true}) {
		for (const bool supported : {false, true}) {
			for (const idx_t size : {0, 1, 8, 63, 65}) {
				CAPTURE(tracking, supported, size);
				DuckDB db(nullptr);
				Connection con(db);
				ContractFileSystem backend;
				backend.suffix_supported = supported;
				backend.track_io = tracking;
				backend.AddSnapshot("a", size, 'A', true, timestamp_t::infinity());
				auto handle = backend.OpenFile(*con.context, ContractInfo("s3://cache-contract/profile", true),
				                               FileFlags::FILE_FLAGS_READ);
				auto &profiler = QueryProfiler::Get(*con.context);
				const auto before_bytes = profiler.GetQueryMetrics().GetBytesRead();
				const auto before_ops = profiler.GetQueryMetrics().GetReadOperations();
				const auto before_time = profiler.GetQueryMetrics().GetReadTime();
				vector<data_t> buffer(64);
				SuffixReadResult result;
				const auto success = handle->TryReadSuffix(*con.context, buffer.data(), buffer.size(), result);
				REQUIRE(success == supported);
				const auto bytes = tracking && supported ? MinValue<idx_t>(size, buffer.size()) : 0;
				REQUIRE(profiler.GetQueryMetrics().GetBytesRead() - before_bytes == bytes);
				REQUIRE(profiler.GetQueryMetrics().GetReadOperations() - before_ops == (tracking && supported ? 1 : 0));
				REQUIRE(profiler.GetQueryMetrics().GetReadTime() >= before_time);
				if (!tracking || !supported) {
					REQUIRE(profiler.GetQueryMetrics().GetReadTime() == before_time);
				}
			}
		}
	}
}

TEST_CASE("Named secret cache identity follows resolved settings", "[external_file_cache][cache-contract]") {
	DuckDB db(nullptr);
	auto &context = db.instance->GetContext();
	auto &manager = db.instance->GetSecretManager();
	SecretType type;
	type.name = "s3";
	type.deserializer = KeyValueSecret::Deserialize<KeyValueSecret>;
	type.default_provider = "config";
	bool registered = false;
	for (const auto &existing : manager.AllSecretTypes()) {
		if (existing.name == type.name) {
			registered = true;
			break;
		}
	}
	if (!registered) {
		manager.RegisterSecretType(type);
	}
	auto install = [&](const string &name, const string &endpoint,
	                   const string &credential = "cache-contract-private-credential") {
		auto secret = make_uniq<KeyValueSecret>(vector<string> {"s3://"}, type.name, "config", Identifier(name));
		secret->secret_map["endpoint"] = endpoint;
		secret->secret_map["secret"] = credential;
		secret->redact_keys.insert("secret");
		manager.RegisterSecret(context.GetSystemCatalogTransaction(), std::move(secret),
		                       OnCreateConflict::REPLACE_ON_CONFLICT, SecretPersistType::TEMPORARY);
	};
	auto named = [&](const string &name) {
		auto info = ContractInfo("s3://cache-contract/same-path", true);
		info.extended_info->options[ExtendedOpenFileInfo::SECRET_OPTION] = name;
		return info;
	};
	install("route_a", "endpoint-a");
	install("route_b", "endpoint-b");
	const auto a = ExternalFileCacheUtil::GetCacheKey(named("route_a"), context);
	const auto b = ExternalFileCacheUtil::GetCacheKey(named("route_b"), context);
	REQUIRE(a != b);
	REQUIRE(ExternalFileCacheUtil::GetCacheKey(named("route_a"), context) == a);
	const auto backend_a = ExternalFileCacheUtil::GetBackendKey(named("route_a"), context);
	const auto keys_a = ExternalFileCacheUtil::GetCacheKeys(named("route_a"), context);
	REQUIRE(keys_a.cache_key == a);
	REQUIRE(keys_a.backend_key == backend_a);
	install("route_a", "endpoint-a", "refreshed-credential");
	REQUIRE(ExternalFileCacheUtil::GetCacheKey(named("route_a"), context) != a);
	REQUIRE(ExternalFileCacheUtil::GetBackendKey(named("route_a"), context) == backend_a);
	install("route_a", "endpoint-b");
	REQUIRE(ExternalFileCacheUtil::GetBackendKey(named("route_a"), context) != backend_a);
	REQUIRE(ExternalFileCacheUtil::GetCacheKey(named("route_a"), context) != a);
	REQUIRE(a.find("cache-contract-private-credential") == string::npos);
	REQUIRE(a.find("endpoint-a") == string::npos);
	REQUIRE_THROWS(ExternalFileCacheUtil::GetCacheKey(named("missing"), context));
	install("route_a", "endpoint-a");
	ContractFileSystem backend;
	backend.AddSnapshot("a", 80, 'A', true, timestamp_t::infinity());
	BoundFileSystem bound(backend, context);
	CachingFileSystem fs(bound, *db.instance);
	auto handle = fs.OpenFile(context, named("route_a"), FileFlags::FILE_FLAGS_READ);
	backend.after_suffix = [&]() {
		install("route_a", "endpoint-b");
	};
	FileBufferHandleGroup suffix;
	SuffixReadResult result;
	REQUIRE_THROWS(handle->TryReadSuffix(8, suffix, result));
	REQUIRE(db.instance->GetExternalFileCache().GetCachedFileInformation().empty());
}

TEST_CASE("Opaque named secrets can hand off metadata without sharing cached snapshots",
          "[external_file_cache][cache-contract]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto &context = db.instance->GetContext();
	auto &manager = db.instance->GetSecretManager();
	SecretType type;
	type.name = "opaque_cache_contract";
	type.deserializer = KeyValueSecret::Deserialize<KeyValueSecret>;
	type.default_provider = "config";
	manager.RegisterSecretType(type);
	auto secret = make_uniq<BaseSecret>(vector<string> {"s3://"}, type.name, "config", "opaque");
	manager.RegisterSecret(context.GetSystemCatalogTransaction(), std::move(secret),
	                       OnCreateConflict::ERROR_ON_CONFLICT, SecretPersistType::TEMPORARY);
	con.BeginTransaction();
	ContractFileSystem backend;
	auto snapshot = backend.AddSnapshot("a", 80, 'A', true, timestamp_t::infinity());
	BoundFileSystem bound(backend, *con.context);
	CachingFileSystem fs(bound, *db.instance);
	auto info = ContractInfo("s3://cache-contract/opaque", true, "a");
	info.extended_info->options[ExtendedOpenFileInfo::SECRET_OPTION] = "opaque";
	REQUIRE(ExternalFileCacheUtil::GetCacheKey(info, *con.context) !=
	        ExternalFileCacheUtil::GetCacheKey(info, *con.context));
	auto first = fs.OpenFile(*con.context, info, FileFlags::FILE_FLAGS_READ);
	RequireSnapshot(*first, *snapshot);
	auto second = fs.OpenFile(*con.context, info, FileFlags::FILE_FLAGS_READ);
	second->SetFileMetadata(first->GetFileMetadata());
	RequireSnapshot(*second, *snapshot);
}

TEST_CASE("Cache identities retain one secret snapshot across replacement",
          "[external_file_cache][cache-contract][cache-identity-replacement]") {
	for (const bool database_context : {false, true}) {
		for (const string mode : {"NO_VALIDATION", "VALIDATE_REMOTE", "VALIDATE_ALL"}) {
			for (const bool suffix_supported : {false, true}) {
				CAPTURE(database_context, mode, suffix_supported);
				DuckDB db(nullptr);
				Connection con(db);
				REQUIRE_NO_FAIL(con.Query("SET GLOBAL validate_external_file_cache='" + mode + "'"));
				REQUIRE_NO_FAIL(con.Query("SET GLOBAL external_file_cache_remote_max_block_size=64"));
				auto storage = make_uniq<ReplacingSecretStorage>(*db.instance);
				auto &secrets = *storage;
				db.instance->GetSecretManager().LoadSecretStorage(std::move(storage));
				con.BeginTransaction();
				auto &context = database_context ? db.instance->GetContext() : con.context->GetContext();
				auto transaction = context.GetSystemCatalogTransaction();
				secrets.StoreSecret(ContractSecret("a"), OnCreateConflict::REPLACE_ON_CONFLICT, &transaction);
				RoutedContractFileSystem backend;
				backend.suffix_supported = suffix_supported;
				auto a = backend.AddSnapshot("a", 80, 'A', true, timestamp_t::infinity());
				auto b = backend.AddSnapshot("b", 80, 'B', true, timestamp_t::infinity());
				b->metadata = a->metadata;
				BoundFileSystem bound(backend, context);
				CachingFileSystem fs(bound, *db.instance);
				auto info = ContractInfo("s3://cache-contract/secret-replacement", true);
				info.extended_info->options[ExtendedOpenFileInfo::SECRET_OPTION] = "route";
				const auto original_key = ExternalFileCacheUtil::GetCacheKey(info, context);
				secrets.replacement = ContractSecret("b");
				secrets.lookups = 0;
				auto handle = fs.OpenFile(context, info, FileFlags::FILE_FLAGS_READ);
				const auto constructor_lookups = secrets.lookups;
				bool rejected = false;
				try {
					FileBufferHandleGroup suffix;
					SuffixReadResult result;
					if (!handle->TryReadSuffix(8, suffix, result)) {
						handle->Read(8, 0);
					}
				} catch (const IOException &) {
					rejected = true;
				}
				secrets.StoreSecret(ContractSecret("a"), OnCreateConflict::REPLACE_ON_CONFLICT, &transaction);
				auto restored = fs.OpenFile(context, info, FileFlags::FILE_FLAGS_READ);
				RequireSnapshot(*restored, *a);
				REQUIRE(handle->GetCacheKey() == original_key);
				REQUIRE(restored->GetCacheKey() == original_key);
				REQUIRE(rejected);
				REQUIRE(constructor_lookups == 1);
				const auto before = backend.read_operations.load();
				auto warm = fs.OpenFile(context, info, FileFlags::FILE_FLAGS_READ);
				RequireSnapshot(*warm, *a);
				REQUIRE(backend.read_operations.load() == before);
			}
		}
	}
}

TEST_CASE("Parquet publishes metadata under its handle's captured secret identity",
          "[external_file_cache][cache-contract][cache-identity-replacement]") {
	DuckDB db(nullptr);
	if (!db.ExtensionIsLoaded("parquet")) {
		return;
	}
	Connection con(db);
	auto storage = make_uniq<ReplacingSecretStorage>(*db.instance);
	auto &secrets = *storage;
	db.instance->GetSecretManager().LoadSecretStorage(std::move(storage));
	auto backend = make_uniq<RoutedContractFileSystem>();
	auto make_parquet = [&](idx_t rows, const string &name) {
		const auto path = TestCreatePath("cache_contract_secret_" + name + ".parquet");
		TestDeleteFile(path);
		REQUIRE_NO_FAIL(
		    con.Query("COPY (SELECT i FROM range(" + to_string(rows) + ") t(i)) TO '" + path + "' (FORMAT parquet)"));
		auto result = con.Query("SELECT content FROM read_blob('" + path + "')");
		REQUIRE_NO_FAIL(*result);
		auto data = StringValue::Get(result->Collection().GetValue(0, 0));
		TestDeleteFile(path);
		auto snapshot = backend->AddSnapshot(name, data.size(), ' ', true, timestamp_t::infinity());
		snapshot->bytes = std::move(data);
	};
	make_parquet(42, "a");
	make_parquet(99, "b");
	VirtualFileSystem::Get(*con.context).RegisterSubSystem(std::move(backend));
	REQUIRE_NO_FAIL(con.Query("SET validate_external_file_cache='NO_VALIDATION'"));
	REQUIRE_NO_FAIL(con.Query("SET parquet_metadata_cache=false"));
	con.BeginTransaction();
	auto transaction = con.context->GetContext().GetSystemCatalogTransaction();
	secrets.StoreSecret(ContractSecret("a"), OnCreateConflict::REPLACE_ON_CONFLICT, &transaction);
	const string query = "SELECT count(*) FROM read_parquet({'filename':'s3://cache-contract/metadata.parquet', "
	                     "'secret':'route'}::VARIANT)";
	auto require_count = [&](int64_t rows) {
		auto result = con.Query(query);
		REQUIRE_NO_FAIL(*result);
		REQUIRE(CHECK_COLUMN(result, 0, {Value::BIGINT(rows)}));
	};
	require_count(42);
	REQUIRE_NO_FAIL(con.Query("SET parquet_metadata_cache=true"));
	secrets.lookups = 0;
	secrets.replacement = ContractSecret("b");
	require_count(42);
	CAPTURE(secrets.lookups);
	REQUIRE_FALSE(secrets.replacement);
	require_count(99);
	require_count(99);
}

TEST_CASE("Deferred handles bind their first open to the captured credentials",
          "[external_file_cache][cache-contract][cache-credential-policy]") {
	for (const bool database_context : {false, true}) {
		for (const string mode : {"NO_VALIDATION", "VALIDATE_REMOTE", "VALIDATE_ALL"}) {
			for (const string operation : {"suffix", "range", "seed"}) {
				for (const string type : {"http", "gcs"}) {
					for (const bool replace_during_check : {false, true}) {
						if (type == "gcs" && replace_during_check) {
							continue;
						}
						CAPTURE(database_context, mode, operation, type, replace_during_check);
						DuckDB db(nullptr);
						Connection con(db);
						REQUIRE_NO_FAIL(con.Query("SET GLOBAL validate_external_file_cache='" + mode + "'"));
						REQUIRE_NO_FAIL(con.Query("SET GLOBAL external_file_cache_remote_max_block_size=64"));
						auto storage = make_uniq<ReplacingSecretStorage>(*db.instance);
						auto &secrets = *storage;
						db.instance->GetSecretManager().LoadSecretStorage(std::move(storage));
						con.BeginTransaction();
						auto &context = database_context ? db.instance->GetContext() : con.context->GetContext();
						auto transaction = context.GetSystemCatalogTransaction();
						auto make_secret = [&](const string &token) -> unique_ptr<const BaseSecret> {
							auto secret =
							    make_uniq<KeyValueSecret>(vector<string> {""}, Identifier(type), "config", "identity");
							secret->secret_map["bearer_token"] = token;
							secret->redact_keys.insert("bearer_token");
							return std::move(secret);
						};
						auto install = [&](const string &token) {
							secrets.StoreSecret(make_secret(token), OnCreateConflict::REPLACE_ON_CONFLICT,
							                    &transaction);
						};
						RoutedContractFileSystem backend;
						backend.route_option = "bearer_token";
						auto a = backend.AddSnapshot("a", 80, 'A', true, timestamp_t::infinity());
						auto b = backend.AddSnapshot("b", 80, 'B', true, timestamp_t::infinity());
						b->metadata = a->metadata;
						BoundFileSystem bound(backend, context);
						CachingFileSystem fs(bound, *db.instance);
						auto info = ContractInfo("http://cache-contract/credential-replacement", true);
						info.extended_info->options["secret"] = "identity";
						install("a");
						auto handle = fs.OpenFile(context, info, FileFlags::FILE_FLAGS_READ);
						if (replace_during_check) {
							secrets.replacement = make_secret("b");
						} else {
							install("b");
						}
						bool rejected = false;
						try {
							if (operation == "suffix") {
								FileBufferHandleGroup suffix;
								SuffixReadResult result;
								handle->TryReadSuffix(8, suffix, result);
							} else {
								if (operation == "seed") {
									handle->SetFileMetadata(a->metadata);
								}
								handle->Read(8, 0);
							}
						} catch (const IOException &) {
							rejected = true;
						}
						const auto replacement_opens = backend.opens;
						install("a");
						auto restored = fs.OpenFile(context, info, FileFlags::FILE_FLAGS_READ);
						RequireSnapshot(*restored, *a);
						REQUIRE(rejected);
						REQUIRE_FALSE(secrets.replacement);
						if (!replace_during_check) {
							REQUIRE(replacement_opens == 0);
						}
						const auto before = backend.read_operations.load();
						auto warm = fs.OpenFile(context, info, FileFlags::FILE_FLAGS_READ);
						RequireSnapshot(*warm, *a);
						REQUIRE(backend.read_operations.load() == before);
					}
				}
			}
		}
	}
}

TEST_CASE("Borrowed metadata retains response cache prohibitions",
          "[external_file_cache][cache-contract][cache-credential-policy]") {
	for (const bool deferred : {true, false}) {
		for (const bool metadata_accessor : {false, true}) {
			for (const bool prohibited : {false, true}) {
				CAPTURE(deferred, metadata_accessor, prohibited);
				DuckDB db(nullptr);
				Connection con(db);
				REQUIRE_NO_FAIL(con.Query("SET validate_external_file_cache='NO_VALIDATION'"));
				REQUIRE_NO_FAIL(con.Query("SET GLOBAL external_file_cache_remote_max_block_size=64"));
				ContractFileSystem backend;
				auto snapshot = backend.AddSnapshot("a", 128, 'A', true, timestamp_t::infinity());
				BoundFileSystem bound(backend, *con.context);
				CachingFileSystem fs(bound, *db.instance);
				auto info = ContractInfo("http://cache-contract/response-policy", false);
				{
					auto warmer = fs.OpenFile(*con.context, info, FileFlags::FILE_FLAGS_READ);
					warmer->Read(8, 0);
				}
				info = ContractInfo(info.path, deferred);
				auto handle = fs.OpenFile(*con.context, info, FileFlags::FILE_FLAGS_READ);
				if (metadata_accessor) {
					REQUIRE(handle->GetFileMetadata().file_size == 128);
				} else {
					REQUIRE(handle->GetFileSize() == 128);
				}
				const auto stats_before = backend.stats.load();
				backend.after_read = [&]() {
					if (prohibited) {
						snapshot->metadata.cache_valid_until = timestamp_t::ninfinity();
					}
				};
				auto data = handle->Read(8, 64);
				string bytes(8, '\0');
				data.CopyTo(data_ptr_cast(&bytes[0]), bytes.size());
				REQUIRE(bytes == string(8, 'A'));
				REQUIRE(backend.stats.load() == stats_before + 1);
				CHECK(handle->IsCacheReuseProhibited() == prohibited);
				const auto before = backend.read_operations.load();
				auto next = fs.OpenFile(*con.context, info, FileFlags::FILE_FLAGS_READ);
				next->Read(8, 64);
				REQUIRE((backend.read_operations.load() > before) == prohibited);
			}
		}
	}
}

TEST_CASE("Freshness preservation cannot erase an explicit cache prohibition",
          "[external_file_cache][cache-contract][cache-handoff-full-download]") {
	for (const string mode : {"NO_VALIDATION", "VALIDATE_REMOTE", "VALIDATE_ALL"}) {
		for (const bool preserve : {true, false}) {
			for (const bool prohibited : {true, false}) {
				CAPTURE(mode, preserve, prohibited);
				DuckDB db(nullptr);
				Connection con(db);
				REQUIRE_NO_FAIL(con.Query("SET validate_external_file_cache='" + mode + "'"));
				REQUIRE_NO_FAIL(con.Query("SET GLOBAL external_file_cache_remote_max_block_size=64"));
				ContractFileSystem backend;
				auto snapshot = backend.AddSnapshot("a", 128, 'A', true, timestamp_t::infinity());
				BoundFileSystem bound(backend, *con.context);
				CachingFileSystem fs(bound, *db.instance);
				auto info = ContractInfo("http://cache-contract/preserved-prohibition", true);
				FileMetadata metadata;
				{
					auto warmer = fs.OpenFile(*con.context, info, FileFlags::FILE_FLAGS_READ);
					RequireSnapshot(*warmer, *snapshot);
					metadata = warmer->GetFileMetadata();
				}
				metadata.cache_valid_until = prohibited ? timestamp_t::ninfinity() : timestamp_t(1);
				auto handle = fs.OpenFile(*con.context, info, FileFlags::FILE_FLAGS_READ);
				handle->SetFileMetadata(metadata, preserve);
				CHECK(handle->IsCacheReuseProhibited() == prohibited);
				const auto expected = !prohibited && preserve ? timestamp_t::infinity() : *metadata.cache_valid_until;
				auto actual = handle->GetFileMetadata().cache_valid_until;
				REQUIRE(actual);
				CHECK(*actual == expected);
				const auto before = backend.read_operations.load();
				auto data = handle->Read(8, 0);
				string bytes(8, '\0');
				data.CopyTo(data_ptr_cast(&bytes[0]), bytes.size());
				REQUIRE(bytes == string(8, 'A'));
				CHECK((backend.read_operations.load() > before) == (prohibited || !preserve));
				if (prohibited) {
					REQUIRE_FALSE(handle->IsCached(0, 128));
				}
			}
		}
	}
}

TEST_CASE("Metadata handoff verifies the reopened backend snapshot",
          "[external_file_cache][cache-contract][snapshot-seeding]") {
	for (const string backend_type : {"unversioned", "version_tag", "extended"}) {
		for (const string mode : {"NO_VALIDATION", "VALIDATE_REMOTE", "VALIDATE_ALL"}) {
			for (const bool deferred : {false, true}) {
				for (const bool warm : {false, true}) {
					for (const bool preserve : {false, true}) {
						CAPTURE(backend_type, mode, deferred, warm, preserve);
						DuckDB db(nullptr);
						Connection con(db);
						REQUIRE_NO_FAIL(con.Query("SET validate_external_file_cache='" + mode + "'"));
						REQUIRE_NO_FAIL(con.Query("SET GLOBAL external_file_cache_remote_max_block_size=64"));
						ContractFileSystem backend;
						auto a = backend.AddSnapshot("a", 128, 'A', true, timestamp_t::infinity());
						auto b = backend.AddSnapshot("b", 128, 'B', true, timestamp_t::infinity());
						if (backend_type != "extended") {
							a->metadata.extended_file_info.clear();
							b->metadata.extended_file_info.clear();
							backend.honor_snapshot_options = false;
							backend.honor_version_tag = backend_type == "version_tag";
						}
						BoundFileSystem bound(backend, *con.context);
						CachingFileSystem fs(bound, *db.instance);
						auto info = ContractInfo("http://cache-contract/seeded-reopen", deferred);
						if (warm) {
							auto warmer = fs.OpenFile(*con.context, info, FileFlags::FILE_FLAGS_READ);
							RequireSnapshot(*warmer, *b);
						}
						auto handle = fs.OpenFile(*con.context, info, FileFlags::FILE_FLAGS_READ);
						REQUIRE(handle->GetFileMetadata().version_tag == "b");
						auto previous_handle = handle->GetFileHandle();
						if (backend_type == "unversioned") {
							CHECK_THROWS_WITH(handle->SetFileMetadata(a->metadata, preserve),
							                  Catch::Contains("snapshot"));
							CHECK(handle->GetFileHandle() == previous_handle);
							CHECK(handle->GetFileMetadata().version_tag == "b");
							auto data = handle->Read(8, 0);
							string bytes(8, '\0');
							data.CopyTo(data_ptr_cast(&bytes[0]), bytes.size());
							REQUIRE(bytes == string(8, 'B'));
						} else {
							handle->SetFileMetadata(a->metadata, preserve);
							REQUIRE(handle->GetFileHandle()->Stats().version_tag == "a");
							RequireSnapshot(*handle, *a);
						}
						backend.current = a;
						auto restored = fs.OpenFile(*con.context, info, FileFlags::FILE_FLAGS_READ);
						restored->SetFileMetadata(a->metadata);
						RequireSnapshot(*restored, *a);
						const auto reads = backend.read_operations.load();
						RequireSnapshot(*restored, *a);
						REQUIRE(backend.read_operations.load() == reads);
					}
				}
			}
		}
	}
}

TEST_CASE("Cached snapshots verify backend reopens before reading missing ranges",
          "[external_file_cache][cache-contract][snapshot-seeding]") {
	for (const string mode : {"NO_VALIDATION", "VALIDATE_REMOTE", "VALIDATE_ALL"}) {
		for (const bool deferred : {false, true}) {
			CAPTURE(mode, deferred);
			DuckDB db(nullptr);
			Connection con(db);
			REQUIRE_NO_FAIL(con.Query("SET validate_external_file_cache='" + mode + "'"));
			REQUIRE_NO_FAIL(con.Query("SET GLOBAL external_file_cache_remote_max_block_size=64"));
			ContractFileSystem backend;
			backend.honor_snapshot_options = false;
			auto b = backend.AddSnapshot("b", 128, 'B', true, timestamp_t::infinity());
			auto a = backend.AddSnapshot("a", 128, 'A', true, timestamp_t::infinity());
			a->metadata.extended_file_info.clear();
			b->metadata.extended_file_info.clear();
			BoundFileSystem bound(backend, *con.context);
			CachingFileSystem fs(bound, *db.instance);
			auto info = ContractInfo("http://cache-contract/borrowed-reopen", deferred);
			FileBufferHandleGroup suffix;
			SuffixReadResult result;
			{
				auto warmer = fs.OpenFile(*con.context, info, FileFlags::FILE_FLAGS_READ);
				REQUIRE(warmer->TryReadSuffix(8, suffix, result));
			}
			auto handle = fs.OpenFile(*con.context, info, FileFlags::FILE_FLAGS_READ);
			REQUIRE(handle->TryReadSuffix(8, suffix, result));
			backend.current = b;
			const auto reads = backend.read_operations.load();
			CHECK_THROWS_WITH(handle->GetFileHandle(), Catch::Contains("snapshot"));
			CHECK(handle->GetFileMetadata().version_tag == "a");
			CHECK_THROWS_WITH(handle->Read(8, 0), Catch::Contains("snapshot"));
			REQUIRE(backend.read_operations.load() == reads);
			backend.current = a;
			RequireSnapshot(*handle, *a);
			auto restored = fs.OpenFile(*con.context, info, FileFlags::FILE_FLAGS_READ);
			RequireSnapshot(*restored, *a);
		}
	}
}

TEST_CASE("Metadata handoff checks each supplied snapshot validator",
          "[external_file_cache][cache-contract][snapshot-seeding]") {
	for (const string difference : {"file_size", "last_modified", "etag", "gcs_generation", "s3_version_id"}) {
		for (const string mode : {"NO_VALIDATION", "VALIDATE_ALL"}) {
			CAPTURE(difference, mode);
			DuckDB db(nullptr);
			Connection con(db);
			REQUIRE_NO_FAIL(con.Query("SET validate_external_file_cache='" + mode + "'"));
			ContractFileSystem backend;
			backend.honor_snapshot_options = false;
			auto a = backend.AddSnapshot("a", 128, 'A', true, timestamp_t::infinity());
			auto b =
			    backend.AddSnapshot("b", difference == "file_size" ? 192 : 128, 'B', true, timestamp_t::infinity());
			a->metadata.version_tag = b->metadata.version_tag = "opaque";
			a->metadata.extended_file_info.clear();
			b->metadata.extended_file_info.clear();
			if (difference == "last_modified") {
				a->metadata.last_modification_time = timestamp_t(1000000);
				b->metadata.last_modification_time = timestamp_t(2000000);
			} else if (difference != "file_size") {
				a->metadata.extended_file_info[difference] = "a";
				b->metadata.extended_file_info[difference] = "b";
			}
			BoundFileSystem bound(backend, *con.context);
			CachingFileSystem fs(bound, *db.instance);
			auto info = ContractInfo("http://cache-contract/seeded-validator", true);
			auto handle = fs.OpenFile(*con.context, info, FileFlags::FILE_FLAGS_READ);
			CHECK_THROWS_WITH(handle->SetFileMetadata(a->metadata), Catch::Contains("snapshot"));
			RequireSnapshot(*handle, *b);
			backend.current = a;
			auto restored = fs.OpenFile(*con.context, info, FileFlags::FILE_FLAGS_READ);
			restored->SetFileMetadata(a->metadata);
			RequireSnapshot(*restored, *a);
		}
	}
}

TEST_CASE("Metadata handoff retains cache prohibitions observed during reopen",
          "[external_file_cache][cache-contract][snapshot-seeding]") {
	for (const string mode : {"NO_VALIDATION", "VALIDATE_REMOTE", "VALIDATE_ALL"}) {
		for (const bool preserve : {false, true}) {
			CAPTURE(mode, preserve);
			DuckDB db(nullptr);
			Connection con(db);
			REQUIRE_NO_FAIL(con.Query("SET validate_external_file_cache='" + mode + "'"));
			ContractFileSystem backend;
			auto snapshot = backend.AddSnapshot("a", 128, 'A', true, timestamp_t::infinity());
			BoundFileSystem bound(backend, *con.context);
			CachingFileSystem fs(bound, *db.instance);
			auto info = ContractInfo("http://cache-contract/reopened-prohibition", true);
			auto handle = fs.OpenFile(*con.context, info, FileFlags::FILE_FLAGS_READ);
			RequireSnapshot(*handle, *snapshot);
			auto supplied = handle->GetFileMetadata();
			snapshot->metadata.cache_valid_until = timestamp_t::ninfinity();
			handle->SetFileMetadata(supplied, preserve);
			REQUIRE(handle->IsCacheReuseProhibited());
			const auto reads = backend.read_operations.load();
			auto data = handle->Read(8, 0);
			string bytes(8, '\0');
			data.CopyTo(data_ptr_cast(&bytes[0]), bytes.size());
			REQUIRE(bytes == string(8, 'A'));
			REQUIRE(backend.read_operations.load() > reads);
			REQUIRE_FALSE(handle->IsCached(0, snapshot->bytes.size()));
		}
	}
}

TEST_CASE("Full-download requests populate the cache before deferred opens return",
          "[external_file_cache][cache-contract][cache-handoff-full-download]") {
	for (const string mode : {"NO_VALIDATION", "VALIDATE_REMOTE", "VALIDATE_ALL"}) {
		for (const bool deferred : {true, false}) {
			for (const string request : {"full", "false", "absent"}) {
				for (const string warm : {"cold", "suffix", "full"}) {
					CAPTURE(mode, deferred, request, warm);
					DuckDB db(nullptr);
					Connection con(db);
					REQUIRE_NO_FAIL(con.Query("SET validate_external_file_cache='" + mode + "'"));
					REQUIRE_NO_FAIL(con.Query("SET GLOBAL external_file_cache_remote_max_block_size=64"));
					ContractFileSystem backend;
					auto snapshot = backend.AddSnapshot("a", 128, 'A', true, timestamp_t::infinity());
					BoundFileSystem bound(backend, *con.context);
					CachingFileSystem fs(bound, *db.instance);
					auto info = ContractInfo("http://cache-contract/full-download", deferred);
					if (warm != "cold") {
						auto warmer = fs.OpenFile(*con.context, info, FileFlags::FILE_FLAGS_READ);
						if (warm == "suffix") {
							FileBufferHandleGroup suffix;
							SuffixReadResult result;
							REQUIRE(warmer->TryReadSuffix(8, suffix, result));
						} else {
							RequireSnapshot(*warmer, *snapshot);
						}
					}
					if (request != "absent") {
						info.extended_info->options["force_full_download"] = Value::BOOLEAN(request == "full");
					}
					const auto reads_before = backend.read_operations.load();
					const auto opens_before = backend.open_operations.load();
					auto handle = fs.OpenFile(*con.context, info, FileFlags::FILE_FLAGS_READ);
					REQUIRE(handle);
					if (request == "full") {
						CHECK(handle->IsCached(0, 128));
						const idx_t expected_reads = warm == "cold" ? 2 : warm == "suffix" ? 1 : 0;
						CHECK(backend.read_operations.load() - reads_before == expected_reads);
						const auto before = backend.read_operations.load();
						RequireSnapshot(*handle, *snapshot);
						REQUIRE(backend.read_operations.load() == before);
					} else if (deferred) {
						REQUIRE(backend.open_operations.load() == opens_before);
						REQUIRE(backend.read_operations.load() == reads_before);
						REQUIRE(handle->GetFileSize() == 128);
					}
					REQUIRE(backend.full_download_options_seen == 0);
					REQUIRE(info.extended_info->options.count("force_full_download") == (request == "absent" ? 0 : 1));
				}
			}
		}
	}
}

} // namespace duckdb
