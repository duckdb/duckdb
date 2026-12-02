#include "catch.hpp"
#include "test_helpers.hpp"
#include "bound_file_system.hpp"
#include "duckdb/common/atomic.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/common/string_util.hpp"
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
		auto snapshot = current;
		string requested;
		if (info.extended_info && info.extended_info->TryGetOption("provider_snapshot", requested)) {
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
	std::function<void()> after_suffix;
	atomic<idx_t> stats {0};
	atomic<idx_t> read_operations {0};
	atomic<idx_t> read_bytes {0};
	shared_ptr<ContractSnapshot> current;
	unordered_map<string, shared_ptr<ContractSnapshot>> snapshots;
};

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
									annotated_lock_guard<annotated_mutex> guard(entry->meta_lock);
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
	manager.RegisterSecretType(type);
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

} // namespace duckdb
