#include "duckdb/storage/external_file_cache/caching_file_system.hpp"

#include "duckdb/common/checksum.hpp"
#include "duckdb/common/chrono.hpp"
#include "duckdb/common/enums/cache_validation_mode.hpp"
#include "duckdb/common/enums/destroy_buffer_upon.hpp"
#include "duckdb/common/enums/memory_tag.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/logging/log_type.hpp"
#include "duckdb/logging/logger.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/settings/file_system.hpp"
#include "duckdb/parallel/task_executor.hpp"
#include "duckdb/parallel/task_scheduler.hpp"
#include "duckdb/storage/buffer/block_handle.hpp"
#include "duckdb/storage/buffer/buffer_pool.hpp"
#include "duckdb/storage/buffer_manager.hpp"
#include "duckdb/storage/external_file_cache/external_file_cache.hpp"
#include "duckdb/storage/external_file_cache/external_file_cache_util.hpp"

namespace duckdb {

// Forward declaration.
class DatabaseInstance;

namespace {

// Destroy the uncached buffer and its metadata on unpin; its allocation can still be reused.
BufferHandle AllocateUncachedReadBuffer(BufferManager &buffer_manager, idx_t size) {
	BufferHandle buffer;
	const auto header_size = Storage::DEFAULT_BLOCK_HEADER_SIZE;
	if (size >= 256ULL * 1024 && size <= 64ULL * 1024 * 1024 - header_size) {
		const auto capacity = NextPowerOfTwo(size + header_size);
		const auto limit = buffer_manager.GetMaxMemory();
		const auto used = buffer_manager.GetBufferPool().GetUsedMemory(false);
		const auto available = limit - MinValue(limit, used);
		auto &scheduler = TaskScheduler::GetScheduler(buffer_manager.GetDatabase());
		const auto workers = MaxValue<idx_t>(1, scheduler.NumberOfThreads() + scheduler.NumberOfAsyncThreads());
		// Leave room for a second read per worker before rounding pinned buffers.
		// Changes to rounding should be tested with ClickBench on Parquet on a 192-core machine.
		if (capacity <= available / workers / 2) {
			try {
				buffer = buffer_manager.Allocate(MemoryTag::EXTERNAL_FILE_CACHE, capacity - header_size);
			} catch (const OutOfMemoryException &) {
				// Concurrent allocations may have consumed the headroom.
			}
		}
	}
	if (!buffer.IsValid()) {
		buffer = buffer_manager.Allocate(MemoryTag::EXTERNAL_FILE_CACHE, size);
	}
	buffer.GetBlockHandle()->GetMemory().SetDestroyBufferUpon(DestroyBufferUpon::UNPIN);
	return buffer;
}

CacheValidationInfo CreateValidationInfo(const FileMetadata &stats) {
	CacheValidationInfo result;
	result.file_size = NumericCast<idx_t>(stats.file_size);
	result.last_modified = stats.last_modification_time;
	result.cache_valid_until = stats.cache_valid_until;
	result.version_tag = stats.version_tag;
	return result;
}

bool ShouldDeferFileInfo(const OpenFileInfo &path) {
	if (!path.extended_info) {
		return false;
	}
	bool defer_file_info = false;
	return path.extended_info->TryGetOption("defer_file_info", defer_file_info) && defer_file_info;
}

static constexpr const char *CACHE_IDENTITY_OPTION = "duckdb_cache_identity";

void SetCacheIdentity(FileMetadata &metadata, const OpenFileInfo &path, const string &cache_key) {
	if (cache_key != path.path) {
		metadata.extended_file_info[CACHE_IDENTITY_OPTION] = Value::BLOB_RAW(cache_key);
	}
}

bool MatchesSuppliedFileMetadata(const OpenFileInfo &path, const FileMetadata &metadata) {
	if (!path.extended_info) {
		return true;
	}
	auto &info = *path.extended_info;
	for (auto &option : info.options) {
		auto &key = option.first;
		if (key == "defer_file_info" || key == "validate_external_file_cache" || key == "force_full_download" ||
		    key == "filter_query" || key == "has_deletes" || key == ExtendedOpenFileInfo::SECRET_OPTION) {
			continue;
		}
		if (key == "file_size") {
			idx_t file_size;
			info.TryGetOption(key, file_size);
			if (metadata.file_size < 0 || file_size != NumericCast<idx_t>(metadata.file_size)) {
				return false;
			}
		} else if (key == "last_modified") {
			timestamp_t last_modified;
			info.TryGetOption(key, last_modified);
			if (last_modified != metadata.last_modification_time) {
				return false;
			}
		} else if (key == "version_tag") {
			string version_tag;
			info.TryGetOption(key, version_tag);
			if (version_tag != metadata.version_tag) {
				return false;
			}
		} else if (key == "type") {
			string type;
			info.TryGetOption(key, type);
			if ((type == "file" && metadata.file_type != FileType::FILE_TYPE_REGULAR) ||
			    (type == "directory" && metadata.file_type != FileType::FILE_TYPE_DIR) ||
			    (type != "file" && type != "directory")) {
				return false;
			}
		} else {
			auto entry = metadata.extended_file_info.find(key);
			// Options not described by the cached snapshot require a backend read.
			if (entry == metadata.extended_file_info.end()) {
				return false;
			}
			auto &requested = option.second;
			auto &cached = entry->second;
			if (!requested.IsNull() && !cached.IsNull() && requested.type().InternalType() == PhysicalType::VARCHAR &&
			    cached.type().InternalType() == PhysicalType::VARCHAR) {
				if (StringValue::Get(requested) != StringValue::Get(cached)) {
					return false;
				}
			} else if (requested != cached) {
				return false;
			}
		}
	}
	return true;
}

void SetFileMetadataOptions(OpenFileInfo &path, const FileMetadata &metadata) {
	auto extended_info = make_shared_ptr<ExtendedOpenFileInfo>();
	if (path.extended_info) {
		*extended_info = *path.extended_info;
	}
	auto &options = extended_info->options;
	if (metadata.file_size >= 0) {
		options["file_size"] = Value::UBIGINT(NumericCast<idx_t>(metadata.file_size));
	}
	options["last_modified"] = Value::TIMESTAMP(metadata.last_modification_time);
	options["version_tag"] = metadata.version_tag;
	for (auto &entry : metadata.extended_file_info) {
		options[entry.first] = entry.second;
	}
	path.extended_info = std::move(extended_info);
}

void TightenCacheDeadline(optional<timestamp_t> &cached, const optional<timestamp_t> &current) {
	if (current && (!cached || *current < *cached)) {
		cached = current;
	}
}

enum class CacheReconciliation { NONE, TIGHTEN_DEADLINE, DROP_BLOCKS };

CacheReconciliation GetCacheReconciliation(bool validate, const CacheValidationInfo &cached,
                                           const CacheValidationInfo &current) {
	if (!ExternalFileCache::IsValid(validate, cached, current)) {
		return CacheReconciliation::DROP_BLOCKS;
	}
	auto deadline = cached.cache_valid_until;
	TightenCacheDeadline(deadline, current.cache_valid_until);
	return deadline == cached.cache_valid_until ? CacheReconciliation::NONE : CacheReconciliation::TIGHTEN_DEADLINE;
}

FileMetadata GetVerifiedFileMetadata(FileSystem &file_system, FileHandle &handle, const OpenFileInfo &path,
                                     const string &backend_key) {
	auto metadata = file_system.Stats(handle);
	SetCacheIdentity(metadata, path, backend_key);
	if (path.extended_info && path.extended_info->options.count("version_tag") &&
	    !MatchesSuppliedFileMetadata(path, metadata)) {
		throw IOException("The reopened file snapshot for '%s' does not match its supplied metadata", path.path);
	}
	return metadata;
}

void LogCacheEvent(Context &context, const CachingFileHandle &handle, const char *event, idx_t bytes, idx_t location) {
	DUCKDB_LOG(context, ExternalFileCacheLogType, handle.GetPath(), event, bytes, location);
}

BufferHandle TryPinResidentBlock(CacheBlock &block) DUCKDB_REQUIRES(block.mtx) {
	if (block.state != CacheBlockState::LOADED) {
		return BufferHandle();
	}
	auto pin = block.block_handle->TryPinResident();
#ifdef DEBUG
	if (pin.IsValid()) {
		D_ASSERT(Checksum(pin.Ptr(), block.nr_bytes) == block.checksum);
	}
#endif
	return pin;
}

//===----------------------------------------------------------------------===//
// FetchBlockTask
//===----------------------------------------------------------------------===//

class FetchBlockTask : public BaseExecutorTask {
public:
	FetchBlockTask(CachingFileHandle &caching_file_handle_p, TaskExecutor &executor, Context &context_p,
	               BufferManager &buffer_manager_p, shared_ptr<CacheBlock> block_p, BufferHandle &result_pin_p)
	    : BaseExecutorTask(executor), caching_file_handle(caching_file_handle_p), context(context_p),
	      buffer_manager(buffer_manager_p), block(std::move(block_p)), result_pin(result_pin_p) {
	}

	void ExecuteTask() override {
		annotated_unique_lock<annotated_mutex> lk(block->mtx);

		while (true) {
			switch (block->state) {
			case CacheBlockState::LOADED: {
				auto pin = buffer_manager.Pin(block->block_handle);
				if (pin.IsValid()) {
#ifdef DEBUG
					D_ASSERT(Checksum(pin.Ptr(), block->nr_bytes) == block->checksum);
#endif
					const idx_t nr_bytes = block->nr_bytes;
					result_pin = std::move(pin);
					lk.unlock();
					LogCacheEvent(context, caching_file_handle, ExternalFileCacheLogType::HIT_EVENT, nr_bytes,
					              block->location);
					return;
				}
				// Evicted by buffer manager, need to re-fetch
				block->state = CacheBlockState::EMPTY;
				continue;
			}
			case CacheBlockState::EMPTY: {
				block->state = CacheBlockState::LOADING;
				lk.unlock();

				try {
					const idx_t file_size = caching_file_handle.GetFileSize();
					const idx_t offset = block->location;
					if (offset >= file_size) {
						lk.lock();
						// If there're other workers waiting for this block, we need to reset the block to empty state
						// for another attempt.
						block->state = CacheBlockState::EMPTY;
						block->cv.notify_all();
						return;
					}
					const idx_t to_read = MinValue(block->size, file_size - offset);
					auto buf =
					    ExternalFileCache::AllocateCacheBuffer(buffer_manager, caching_file_handle.GetPath(), to_read);
					caching_file_handle.ReadAndRecord(context, buf.GetDataMutable(), to_read, offset);
					LogCacheEvent(context, caching_file_handle, ExternalFileCacheLogType::MISS_EVENT, to_read, offset);
					const bool share_block = !caching_file_handle.IsCacheReuseProhibited();

					lk.lock();
					if (!share_block) {
						block->nr_bytes = to_read;
						block->state = CacheBlockState::EMPTY;
						result_pin = std::move(buf);
						block->cv.notify_all();
						return;
					}
					block->block_handle = buf.GetBlockHandle();
					block->nr_bytes = to_read;
					block->state = CacheBlockState::LOADED;
#ifdef DEBUG
					block->checksum = Checksum(buf.Ptr(), to_read);
#endif
					result_pin = std::move(buf);
					block->cv.notify_all();
				} catch (std::exception &e) {
					lk.lock();
					block->state = CacheBlockState::IO_ERROR;
					block->cv.notify_all();
					throw;
				}
				return;
			}
			case CacheBlockState::LOADING: {
				block->cv.wait(lk,
				               [&]() DUCKDB_REQUIRES(block->mtx) { return block->state != CacheBlockState::LOADING; });
				continue;
			}
			case CacheBlockState::IO_ERROR: {
				// IO operation failed, reset the block to empty state for another attempt.
				block->state = CacheBlockState::EMPTY;
				continue;
			}
			}
		}
	}

	string TaskType() const override {
		return "FetchBlockTask";
	}

private:
	CachingFileHandle &caching_file_handle;
	Context &context;
	BufferManager &buffer_manager;
	shared_ptr<CacheBlock> block;
	BufferHandle &result_pin;
};

//===----------------------------------------------------------------------===//
// ReadRangeTask
//===----------------------------------------------------------------------===//

class ReadRangeTask : public BaseExecutorTask {
public:
	ReadRangeTask(CachingFileHandle &caching_file_handle_p, TaskExecutor &executor, Context &context_p,
	              data_ptr_t buffer_p, idx_t nr_bytes_p, idx_t location_p)
	    : BaseExecutorTask(executor), caching_file_handle(caching_file_handle_p), context(context_p), buffer(buffer_p),
	      nr_bytes(nr_bytes_p), location(location_p) {
	}

	void ExecuteTask() override {
		caching_file_handle.ReadAndRecord(context, buffer, nr_bytes, location);
	}

	string TaskType() const override {
		return "ReadRangeTask";
	}

private:
	CachingFileHandle &caching_file_handle;
	Context &context;
	data_ptr_t buffer;
	idx_t nr_bytes;
	idx_t location;
};

} // namespace

//===----------------------------------------------------------------------===//
// CachingFileSystem
//===----------------------------------------------------------------------===//

CachingFileSystem::CachingFileSystem(FileSystem &file_system_p, DatabaseInstance &db_p)
    : file_system(file_system_p), db(db_p), external_file_cache(ExternalFileCache::Get(db)) {
}

CachingFileSystem::~CachingFileSystem() {
}

CachingFileSystem CachingFileSystem::Get(ClientContext &context) {
	return CachingFileSystem(FileSystem::GetFileSystem(context), *context.db);
}

unique_ptr<CachingFileHandle> CachingFileSystem::OpenFile(Context &context, const OpenFileInfo &path,
                                                          const FileOpenFlags &flags) {
	auto handle = unique_ptr<CachingFileHandle>(new CachingFileHandle(context, *this, path, flags));
	if (!handle->Initialize()) {
		return nullptr;
	}
	return handle;
}

//===----------------------------------------------------------------------===//
// CachingFileHandle
//===----------------------------------------------------------------------===//

bool CachingFileHandle::StripForceFullDownloadIfPresent() {
	auto &extended_info_p = path.extended_info;
	if (!extended_info_p) {
		return false;
	}

	auto &extended_info = *extended_info_p;
	bool force_full_download;
	if (!extended_info.TryGetOption("force_full_download", force_full_download)) {
		return false;
	}

	//! We do have 'force_full_download' - strip it
	auto new_extended_info = make_shared_ptr<ExtendedOpenFileInfo>();
	*new_extended_info = extended_info;
	new_extended_info->options.erase("force_full_download");
	path.extended_info = new_extended_info;
	return force_full_download;
}

shared_ptr<CachingFileHandle::CachedFile> CachingFileHandle::EnsureCachedFileCurrent() {
	{
		const annotated_shared_lock<annotated_shared_mutex> guard(file_handle_mutex);
		if (cached_file && cached_file->generation == external_file_cache.GetGeneration()) {
			return cached_file;
		}
	}
	annotated_lock_guard<annotated_shared_mutex> guard(file_handle_mutex);
	if (cached_file && cached_file->generation == external_file_cache.GetGeneration()) {
		return cached_file;
	}
	auto target = external_file_cache.GetOrCreateCachedFile(path.path, cache_key);
	if (!TryAdoptCachedFile(target) && !TryOpenFileHandle(std::move(target))) {
		throw IOException("Cannot open file \"%s\": file does not exist", path.path);
	}
	return cached_file;
}

bool CachingFileHandle::CanUseCache() {
	auto current_cached_file = EnsureCachedFileCurrent();
	const annotated_shared_lock<annotated_shared_mutex> handle_guard(file_handle_mutex);
	annotated_shared_lock<annotated_shared_mutex> guard(current_cached_file->meta_lock);
	return CanUseCache(*current_cached_file);
}

bool CachingFileHandle::CanUseCache(const CachedFile &file) const {
	if (defer_file_info && file.file_metadata && !MatchesSuppliedFileMetadata(path, *file.file_metadata)) {
		return false;
	}
	if ((Validate() || defer_file_info || IsRemoteFile()) && source_metadata && file.file_metadata) {
		auto &cached_metadata = *file.file_metadata;
		if (source_metadata->file_size != cached_metadata.file_size ||
		    source_metadata->last_modification_time != cached_metadata.last_modification_time ||
		    source_metadata->version_tag != cached_metadata.version_tag ||
		    source_metadata->extended_file_info != cached_metadata.extended_file_info) {
			return false;
		}
	}
	auto &cached = file.validation_info;
	if (!Validate() || cached.cache_valid_until) {
		return !cached.IsExpired();
	}
	return validation_info && ExternalFileCache::HasValidationMetadata(*validation_info);
}

void CachingFileHandle::ReconcileCacheAfterRead(CachedFile &cached_file) {
	CacheValidationInfo current;
	{
		const annotated_lock_guard<annotated_shared_mutex> guard(file_handle_mutex);
		if (!validation_info) {
			return;
		}
		current = *validation_info;
	}

	const annotated_lock_guard<annotated_shared_mutex> guard(cached_file.meta_lock);
	auto &cached = cached_file.validation_info;
	switch (GetCacheReconciliation(Validate(), cached, current)) {
	case CacheReconciliation::NONE:
		return;
	case CacheReconciliation::TIGHTEN_DEADLINE:
		TightenCacheDeadline(cached.cache_valid_until, current.cache_valid_until);
		return;
	case CacheReconciliation::DROP_BLOCKS:
		cached = current;
		cached_file.file_metadata.reset();
		// Existing readers retain their pinned blocks while future reads fetch replacements.
		external_file_cache.DropBlocks(cached_file);
		return;
	}
}

CachingFileHandle::CachingFileHandle(Context &context, CachingFileSystem &caching_file_system_p,
                                     const OpenFileInfo &path_p, FileOpenFlags flags_p)
    : CachingFileHandle(context, caching_file_system_p, path_p, flags_p,
                        ExternalFileCacheUtil::GetCacheKeys(path_p, context)) {
}

CachingFileHandle::CachingFileHandle(Context &context, CachingFileSystem &caching_file_system_p,
                                     const OpenFileInfo &path_p, FileOpenFlags flags_p, ExternalFileCacheKeys keys)
    : context(context), file_system(caching_file_system_p.file_system), db(caching_file_system_p.db),
      external_file_cache(caching_file_system_p.external_file_cache), path(path_p),
      cache_key(std::move(keys.cache_key)), backend_key(std::move(keys.backend_key)), flags(flags_p),
      validate(ExternalFileCacheUtil::GetCacheValidationMode(path_p, context, caching_file_system_p.db)),
      cached_file(external_file_cache.GetOrCreateCachedFile(path_p.path, cache_key)),
      defer_file_info(ShouldDeferFileInfo(path_p)), position(0) {
}

bool CachingFileHandle::Initialize() {
	const auto needs_full_download = StripForceFullDownloadIfPresent();
	if (defer_file_info && !needs_full_download) {
		return true;
	}
	if (!external_file_cache.IsEnabled() || Validate()) {
		// If caching is disabled, or if we must validate cache entries, we always have to open the file
		if (!TryGetFileHandle()) {
			return false;
		}
	} else {
		annotated_lock_guard<annotated_shared_mutex> guard(file_handle_mutex);
		if (!TryAdoptCachedFile(cached_file) && !TryOpenFileHandle(cached_file)) {
			return false;
		}
	}
	if (needs_full_download) {
		const auto file_size = GetFileSize();
		path.extended_info->options.emplace("file_size", Value::UBIGINT(file_size));
		Read(file_size, 0);
	}
	return true;
}

CachingFileHandle::~CachingFileHandle() {
}

const string &CachingFileHandle::GetCacheKey() const {
	return cache_key;
}

shared_ptr<FileHandle> CachingFileHandle::GetFileHandle() {
	auto handle = TryGetFileHandle();
	if (!handle) {
		throw IOException("Cannot open file \"%s\": file does not exist", path.path);
	}
	return handle;
}

shared_ptr<FileHandle> CachingFileHandle::TryGetFileHandle() {
	{
		const annotated_shared_lock<annotated_shared_mutex> guard(file_handle_mutex);
		if (file_handle) {
			return file_handle;
		}
	}
	annotated_lock_guard<annotated_shared_mutex> guard(file_handle_mutex);
	if (file_handle) {
		return file_handle;
	}
	return TryOpenFileHandle(cached_file);
}

bool CachingFileHandle::TryAdoptCachedFile(shared_ptr<CachedFile> target) {
	if (file_handle || !external_file_cache.IsEnabled() || Validate()) {
		return false;
	}
	annotated_lock_guard<annotated_shared_mutex> meta_guard(target->meta_lock);
	annotated_lock_guard<annotated_shared_mutex> map_guard(target->map_lock);
	if (!target->metadata_initialized || target->blocks.empty() || target->validation_info.IsExpired()) {
		return false;
	}
	// Both initial opens and generation refreshes can reuse populated cache metadata without backend I/O.
	// validation_info records backend observations, not cached deadlines that another handle may renew.
	if (cached_file != target) {
		validation_info.reset();
		source_metadata.reset();
	}
	cached_file = std::move(target);
	return true;
}

shared_ptr<FileHandle> CachingFileHandle::TryOpenFileHandle(shared_ptr<CachedFile> target) {
	// The caching file handle can service parallel block fetch tasks against a single shared FileHandle.
	// Request parallel access on the underlying filesystem handle to avoid races in implementations that
	// require explicit opt-in for concurrent pread-style access (e.g., HTTPFS).
	auto handle = OpenFileHandle(path);
	if (!handle) {
		return nullptr;
	}
	if (!defer_file_info || has_seeded_metadata) {
		auto metadata = GetVerifiedFileMetadata(file_system, *handle, path, backend_key);
		if (has_seeded_metadata && source_metadata) {
			auto seeded_metadata = *source_metadata;
			TightenCacheDeadline(seeded_metadata.cache_valid_until, metadata.cache_valid_until);
			metadata = std::move(seeded_metadata);
		}
		InitializeFileMetadata(handle, std::move(metadata), has_seeded_metadata, target);
	} else if (cached_file != target) {
		validation_info.reset();
		source_metadata.reset();
	}
	file_handle = std::move(handle);
	cached_file = std::move(target);
	return file_handle;
}

shared_ptr<FileHandle> CachingFileHandle::OpenFileHandle(const OpenFileInfo &open_path) {
	const auto identity_current = has_opened_file
	                                  ? ExternalFileCacheUtil::IsBackendKeyCurrent(open_path, context, backend_key)
	                                  : ExternalFileCacheUtil::IsCacheKeyCurrent(open_path, context, cache_key);
	if (!identity_current) {
		throw IOException("The named secret for '%s' changed while the file was open; reopen the file", path.path);
	}
	auto handle = file_system.OpenFile(open_path, flags | FileFlags::FILE_FLAGS_PARALLEL_ACCESS);
	if (handle) {
		has_opened_file = true;
	}
	return handle;
}

CachingFileHandle::CachePublication CachingFileHandle::InitializeFileMetadata(const shared_ptr<FileHandle> &handle,
                                                                              FileMetadata metadata,
                                                                              bool reconcile_snapshot,
                                                                              shared_ptr<CachedFile> target) {
	if (!ExternalFileCacheUtil::IsBackendKeyCurrent(path, context, backend_key)) {
		throw IOException("The named-secret backend for '%s' changed while reading its metadata; reopen the file",
		                  path.path);
	}
	SetCacheIdentity(metadata, path, backend_key);
	if (!target) {
		target = cached_file;
	}
	auto current_validation_info = CreateValidationInfo(metadata);
	auto current_metadata = metadata;
	const auto can_seek = handle->CanSeek();
	const auto on_disk_file = handle->OnDiskFile();
	annotated_lock_guard<annotated_shared_mutex> meta_guard(target->meta_lock);
	const bool first_access = !target->metadata_initialized;
	const bool refresh_expired_cache = !Validate() && target->validation_info.IsExpired();
	const bool supplied_snapshot_change =
	    (defer_file_info || reconcile_snapshot) &&
	    !MatchesSuppliedFileMetadata(path, target->file_metadata ? *target->file_metadata : FileMetadata());
	if (first_access || Validate() || refresh_expired_cache || reconcile_snapshot || supplied_snapshot_change) {
		const bool cache_is_valid =
		    !refresh_expired_cache && !supplied_snapshot_change &&
		    (!reconcile_snapshot || target->validation_info.file_size == current_validation_info.file_size) &&
		    ExternalFileCache::IsValid(Validate() || reconcile_snapshot, target->validation_info,
		                               current_validation_info);
		if (!cache_is_valid) {
			external_file_cache.DropBlocks(*target);
		}
		// A successful validator check refreshes freshness. Without validators, preserve the original deadline.
		const bool revalidated = cache_is_valid && ExternalFileCache::HasValidationMetadata(current_validation_info);
		const auto preserved_valid_until = target->validation_info.cache_valid_until;
		target->validation_info = current_validation_info;
		if (cache_is_valid && !revalidated) {
			target->validation_info.cache_valid_until = preserved_valid_until;
		}
		target->file_metadata = std::move(metadata);
		target->can_seek = can_seek;
		target->on_disk_file = on_disk_file;
	}
	target->metadata_initialized = true;
	validation_info = std::move(current_validation_info);
	source_metadata = std::move(current_metadata);
	cached_file = target;
	return {target, external_file_cache.GetContentGeneration(*target)};
}

void CachingFileHandle::EnsureFileMetadata() {
	{
		annotated_lock_guard<annotated_shared_mutex> guard(file_handle_mutex);
		if (validation_info) {
			return;
		}
	}
	auto handle = GetFileHandle();
	annotated_lock_guard<annotated_shared_mutex> guard(file_handle_mutex);
	if (validation_info) {
		return;
	}
	InitializeFileMetadata(handle, file_system.Stats(*handle));
}

CacheValidationInfo CachingFileHandle::GetValidationInfo() {
	if (!Validate()) {
		auto current_cached_file = EnsureCachedFileCurrent();
		annotated_lock_guard<annotated_shared_mutex> file_guard(file_handle_mutex);
		if ((defer_file_info || IsRemoteFile()) && validation_info) {
			return *validation_info;
		}
		annotated_lock_guard<annotated_shared_mutex> guard(current_cached_file->meta_lock);
		if (current_cached_file->file_metadata && !current_cached_file->validation_info.IsExpired() &&
		    (!defer_file_info || MatchesSuppliedFileMetadata(path, *current_cached_file->file_metadata))) {
			if (defer_file_info || IsRemoteFile()) {
				InitializeFromCachedMetadata(current_cached_file->validation_info, *current_cached_file->file_metadata);
			}
			return current_cached_file->validation_info;
		}
	}

	EnsureFileMetadata();
	annotated_lock_guard<annotated_shared_mutex> guard(file_handle_mutex);
	if (!validation_info) {
		throw InternalException("CachingFileHandle::GetValidationInfo called without initialized validation metadata");
	}
	return *validation_info;
}

FileMetadata CachingFileHandle::GetFileMetadata() {
	if (!Validate()) {
		auto current_cached_file = EnsureCachedFileCurrent();
		annotated_lock_guard<annotated_shared_mutex> file_guard(file_handle_mutex);
		if ((defer_file_info || IsRemoteFile()) && source_metadata && validation_info) {
			auto metadata = *source_metadata;
			metadata.cache_valid_until = validation_info->cache_valid_until;
			return metadata;
		}
		annotated_lock_guard<annotated_shared_mutex> guard(current_cached_file->meta_lock);
		if (current_cached_file->file_metadata && !current_cached_file->validation_info.IsExpired() &&
		    (!defer_file_info || MatchesSuppliedFileMetadata(path, *current_cached_file->file_metadata))) {
			if (defer_file_info || IsRemoteFile()) {
				return InitializeFromCachedMetadata(current_cached_file->validation_info,
				                                    *current_cached_file->file_metadata);
			}
			auto metadata = *current_cached_file->file_metadata;
			metadata.cache_valid_until = current_cached_file->validation_info.cache_valid_until;
			return metadata;
		}
	}
	EnsureFileMetadata();
	annotated_lock_guard<annotated_shared_mutex> guard(file_handle_mutex);
	if (!source_metadata || !validation_info) {
		throw InternalException("CachingFileHandle::GetFileMetadata called without initialized file metadata");
	}
	auto metadata = *source_metadata;
	metadata.cache_valid_until = validation_info->cache_valid_until;
	return metadata;
}

FileMetadata CachingFileHandle::InitializeFromCachedMetadata(const CacheValidationInfo &validation,
                                                             FileMetadata metadata) {
	metadata.cache_valid_until = validation.cache_valid_until;
	SetFileMetadataOptions(path, metadata);
	has_seeded_metadata = true;
	file_handle.reset();
	validation_info = validation;
	source_metadata = metadata;
	return metadata;
}

Allocator &CachingFileHandle::GetBufferAllocator() const {
	return external_file_cache.GetBufferManager().GetBufferAllocator();
}

bool CachingFileHandle::ReadsAreCached() {
	if (Validate()) {
		EnsureFileMetadata();
	}
	return external_file_cache.IsEnabled() && external_file_cache.ShouldCacheFile(path.path) && CanUseCache();
}

idx_t CachingFileHandle::GetCacheMaxBlockSize() const {
	return external_file_cache.GetCacheMaxBlockSize(path.path);
}

bool CachingFileHandle::TryReadCachedSuffix(idx_t request_size, const shared_ptr<CachedFile> &current_cached_file,
                                            FileBufferHandleGroup &data, SuffixReadResult &result) {
	CacheValidationInfo cached_validation_info;
	FileMetadata cached_metadata;
	idx_t content_generation;
	vector<FileBufferHandleGroup::MemoryHandle> cached_handles;
	idx_t bytes_read;
	{
		annotated_lock_guard<annotated_shared_mutex> file_guard(file_handle_mutex);
		annotated_lock_guard<annotated_shared_mutex> meta_guard(current_cached_file->meta_lock);
		if (!current_cached_file->file_metadata) {
			return false;
		}
		cached_validation_info = current_cached_file->validation_info;
		cached_metadata = *current_cached_file->file_metadata;
		cached_metadata.cache_valid_until = cached_validation_info.cache_valid_until;
		if (cached_validation_info.IsExpired() || !MatchesSuppliedFileMetadata(path, cached_metadata) ||
		    (Validate() && validation_info &&
		     !ExternalFileCache::IsValid(true, cached_validation_info, *validation_info))) {
			return false;
		}
		bytes_read = MinValue(request_size, cached_validation_info.file_size);
		if (bytes_read == 0) {
			return false;
		}

		const auto suffix_start = cached_validation_info.file_size - bytes_read;
		const auto suffix_end = cached_validation_info.file_size;
		annotated_lock_guard<annotated_shared_mutex> map_guard(current_cached_file->map_lock);
		content_generation = current_cached_file->content_generation;
		auto &blocks = current_cached_file->blocks;
		auto it = blocks.upper_bound(suffix_start);
		if (it != blocks.begin()) {
			--it;
		}

		idx_t position = suffix_start;
		while (position < suffix_end) {
			if (it == blocks.end() || it->first > position) {
				return false;
			}
			auto &block = *it->second;
			annotated_lock_guard<annotated_mutex> block_guard(block.mtx);
			if (block.state != CacheBlockState::LOADED || !block.block_handle) {
				return false;
			}
			auto pin = external_file_cache.GetBufferManager().Pin(block.block_handle);
			if (!pin.IsValid()) {
				return false;
			}
			const auto valid_end = block.location + block.nr_bytes;
			if (valid_end <= position) {
				return false;
			}
			const auto length = MinValue(valid_end, suffix_end) - position;
			cached_handles.push_back({std::move(pin), position - block.location, length});
			position += length;
			++it;
		}
	}

	auto suffix_buffer = AllocateUncachedReadBuffer(external_file_cache.GetBufferManager(), bytes_read);
	FileBufferHandleGroup cached_data(std::move(cached_handles));
	cached_data.CopyTo(suffix_buffer.GetDataMutable(), bytes_read);
	if (cached_validation_info.IsExpired() || !external_file_cache.IsEnabled() ||
	    current_cached_file->generation != external_file_cache.GetGeneration() ||
	    external_file_cache.GetContentGeneration(*current_cached_file) != content_generation) {
		return false;
	}

	{
		annotated_lock_guard<annotated_shared_mutex> guard(file_handle_mutex);
		if (!MatchesSuppliedFileMetadata(path, cached_metadata) ||
		    (Validate() && validation_info &&
		     !ExternalFileCache::IsValid(true, cached_validation_info, *validation_info))) {
			return false;
		}
		// Pin subsequent range reads to the snapshot that supplied these bytes.
		InitializeFromCachedMetadata(cached_validation_info, cached_metadata);
	}
	result.bytes_read = bytes_read;
	result.metadata = std::move(cached_metadata);
	vector<FileBufferHandleGroup::MemoryHandle> result_handles;
	result_handles.push_back({std::move(suffix_buffer), 0, bytes_read});
	data = FileBufferHandleGroup(std::move(result_handles));
	return true;
}

bool CachingFileHandle::TryCacheSuffix(const_data_ptr_t data, const SuffixReadResult &result,
                                       const CachePublication &publication) {
	auto &current_cached_file = publication.cached_file;
	if (!external_file_cache.IsEnabled() || current_cached_file->generation != external_file_cache.GetGeneration()) {
		return false;
	}
	if (result.bytes_read == 0 || CreateValidationInfo(result.metadata).IsCacheReuseProhibited()) {
		return true;
	}

	const auto file_size = NumericCast<idx_t>(result.metadata.file_size);
	const auto suffix_start = file_size - result.bytes_read;
	auto blocks = external_file_cache.AcquireBlocks(*current_cached_file, suffix_start, result.bytes_read,
	                                                GetCacheMaxBlockSize(), nullptr, publication.content_generation);
	if (blocks.empty()) {
		return false;
	}
	return CacheSuffixBlocks(data, result, publication, blocks);
}

bool CachingFileHandle::CacheSuffixBlocks(const_data_ptr_t data, const SuffixReadResult &result,
                                          const CachePublication &publication,
                                          const vector<shared_ptr<CacheBlock>> &blocks) {
	const auto file_size = NumericCast<idx_t>(result.metadata.file_size);
	const auto suffix_start = file_size - result.bytes_read;
	for (auto &block : blocks) {
		if (block->location < suffix_start || block->location + block->size > file_size) {
			continue;
		}
		const auto source_offset = block->location - suffix_start;

		{
			annotated_lock_guard<annotated_mutex> block_guard(block->mtx);
			if (block->state == CacheBlockState::LOADED || block->state == CacheBlockState::LOADING) {
				continue;
			}
			block->state = CacheBlockState::LOADING;
		}

		try {
			auto buffer =
			    ExternalFileCache::AllocateCacheBuffer(external_file_cache.GetBufferManager(), path.path, block->size);
			memcpy(buffer.GetDataMutable(), data + source_offset, block->size);

			annotated_lock_guard<annotated_mutex> block_guard(block->mtx);
			block->block_handle = buffer.GetBlockHandle();
			block->nr_bytes = block->size;
			block->state = CacheBlockState::LOADED;
#ifdef DEBUG
			block->checksum = Checksum(buffer.Ptr(), block->size);
#endif
			block->cv.notify_all();
		} catch (...) {
			annotated_lock_guard<annotated_mutex> block_guard(block->mtx);
			block->state = CacheBlockState::IO_ERROR;
			block->cv.notify_all();
			throw;
		}
	}
	return external_file_cache.IsEnabled() &&
	       publication.cached_file->generation == external_file_cache.GetGeneration() &&
	       external_file_cache.GetContentGeneration(*publication.cached_file) == publication.content_generation;
}

bool CachingFileHandle::TryReadSuffix(idx_t min_bytes, FileBufferHandleGroup &data, SuffixReadResult &result) {
	result = SuffixReadResult();
	if (min_bytes == 0) {
		return false;
	}

	const bool cacheable = external_file_cache.ShouldCacheFile(path.path);
	const auto cache_generation = external_file_cache.GetGeneration();
	const bool should_cache = external_file_cache.IsEnabled() && cacheable;
	const auto request_size = should_cache ? MaxValue(min_bytes, GetCacheMaxBlockSize()) : min_bytes;
	shared_ptr<CachedFile> current_cached_file;
	if (should_cache && CanUseCache()) {
		current_cached_file = EnsureCachedFileCurrent();
		try {
			if (TryReadCachedSuffix(request_size, current_cached_file, data, result)) {
				return true;
			}
		} catch (const OutOfMemoryException &) {
			return false;
		}
	} else if (should_cache) {
		current_cached_file = EnsureCachedFileCurrent();
	}

	auto handle = GetFileHandle();
	BufferHandle suffix_buffer;
	try {
		suffix_buffer = AllocateUncachedReadBuffer(external_file_cache.GetBufferManager(), request_size);
	} catch (const OutOfMemoryException &) {
		return false;
	}
	SuffixReadResult suffix_result;
	if (!handle->TryReadSuffix(context, suffix_buffer.GetDataMutable(), request_size, suffix_result)) {
		return false;
	}
	SetCacheIdentity(suffix_result.metadata, path, backend_key);

	if (suffix_result.metadata.file_size < 0) {
		throw IOException("Filesystem returned an invalid file size for suffix read of '%s'", path.path);
	}
	const auto file_size = NumericCast<idx_t>(suffix_result.metadata.file_size);
	if (suffix_result.bytes_read > request_size || suffix_result.bytes_read > file_size) {
		throw IOException("Filesystem returned an invalid suffix range for file '%s'", path.path);
	}

	CachePublication publication;
	{
		annotated_lock_guard<annotated_shared_mutex> guard(file_handle_mutex);
		if (file_handle != handle) {
			return false;
		}
		publication = InitializeFileMetadata(handle, suffix_result.metadata, true);
	}

	if (cacheable && external_file_cache.GetGeneration() != cache_generation) {
		EnsureCachedFileCurrent();
		return false;
	}
	if (should_cache) {
		try {
			if (!TryCacheSuffix(suffix_buffer.Ptr(), suffix_result, publication)) {
				return false;
			}
		} catch (const OutOfMemoryException &) {
			return false;
		}
	}

	result.bytes_read = suffix_result.bytes_read;
	result.metadata = std::move(suffix_result.metadata);

	vector<FileBufferHandleGroup::MemoryHandle> handles;
	handles.push_back({std::move(suffix_buffer), 0, result.bytes_read});
	data = FileBufferHandleGroup(std::move(handles));
	return true;
}

void CachingFileHandle::SetFileMetadata(FileMetadata metadata, bool preserve_cache_freshness) {
	annotated_lock_guard<annotated_shared_mutex> guard(file_handle_mutex);
	auto identity = metadata.extended_file_info.find(CACHE_IDENTITY_OPTION);
	if (identity != metadata.extended_file_info.end() &&
	    !ExternalFileCacheUtil::IsBackendKeyCurrent(path, context, StringValue::Get(identity->second))) {
		throw IOException("Cannot seed metadata from a different named-secret backend for '%s'", path.path);
	}
	if (!ExternalFileCacheUtil::IsBackendKeyCurrent(path, context, backend_key)) {
		throw IOException("The named secret for '%s' changed while the file was open; reopen the file", path.path);
	}
	if (preserve_cache_freshness && !CreateValidationInfo(metadata).IsCacheReuseProhibited()) {
		annotated_lock_guard<annotated_shared_mutex> meta_guard(cached_file->meta_lock);
		if (cached_file->file_metadata && !cached_file->validation_info.IsExpired() &&
		    ExternalFileCache::HasValidationMetadata(cached_file->validation_info)) {
			const auto &cached_metadata = *cached_file->file_metadata;
			if (cached_metadata.file_size == metadata.file_size &&
			    cached_metadata.extended_file_info == metadata.extended_file_info &&
			    ExternalFileCache::IsValid(true, cached_metadata.version_tag, cached_metadata.last_modification_time,
			                               metadata.version_tag, metadata.last_modification_time)) {
				metadata.cache_valid_until = cached_file->validation_info.cache_valid_until;
			}
		}
	}
	SetCacheIdentity(metadata, path, backend_key);
	auto seeded_path = path;
	SetFileMetadataOptions(seeded_path, metadata);
	auto handle = OpenFileHandle(seeded_path);
	if (!handle) {
		throw IOException("Cannot open file \"%s\": file does not exist", path.path);
	}
	auto observed = GetVerifiedFileMetadata(file_system, *handle, seeded_path, backend_key);
	TightenCacheDeadline(metadata.cache_valid_until, observed.cache_valid_until);
	auto previous_info = path.extended_info;
	path.extended_info = std::move(seeded_path.extended_info);
	try {
		InitializeFileMetadata(handle, std::move(metadata), true);
	} catch (...) {
		path.extended_info = std::move(previous_info);
		throw;
	}
	file_handle = std::move(handle);
	has_seeded_metadata = true;
}

FileBufferHandleGroup CachingFileHandle::Read(const idx_t nr_bytes, const idx_t location) {
	return Read(nr_bytes, location, vector<FileRange>());
}

FileBufferHandleGroup CachingFileHandle::Read(const idx_t nr_bytes, const idx_t location,
                                              const vector<FileRange> &absorb_ranges) {
	auto result = ReadInternal(nr_bytes, location, absorb_ranges, ReadMode::ALLOW_IO);
	if (!result) {
		throw InternalException("CachingFileHandle::Read did not acquire the requested blocks");
	}
	return std::move(*result);
}

optional<FileBufferHandleGroup> CachingFileHandle::TryReadResident(const idx_t nr_bytes, const idx_t location) {
	return ReadInternal(nr_bytes, location, {}, ReadMode::RESIDENT_ONLY);
}

optional<FileBufferHandleGroup> CachingFileHandle::ReadInternal(const idx_t nr_bytes, const idx_t location,
                                                                const vector<FileRange> &absorb_ranges, ReadMode mode) {
	if (nr_bytes == 0) {
		return FileBufferHandleGroup();
	}

	auto acquire_blocks = [&](CachedFile &file, idx_t file_size) {
		const idx_t max_block_size = external_file_cache.GetCacheMaxBlockSize(file.path);
		const idx_t min_block_size = MinValue(external_file_cache.GetCacheMinBlockSize(file.path), max_block_size);
		auto request_sizing = flags.GetRequestSizing();
		switch (Settings::Get<ExternalFileCacheRequestSizingSetting>(db)) {
		case ExternalFileCacheRequestSizing::GRID:
			request_sizing = RequestSizing::BY_CACHE;
			break;
		case ExternalFileCacheRequestSizing::EXACT:
			request_sizing = RequestSizing::BY_READER;
			break;
		case ExternalFileCacheRequestSizing::AUTO:
			break;
		}
		idx_t fetch_location = location;
		idx_t fetch_end = location + nr_bytes;
		if (file_size <= max_block_size) {
			// fetch a file that fits in one block whole, so later reads of it hit the cache
			fetch_location = 0;
			fetch_end = file_size;
		} else if (request_sizing == RequestSizing::BY_CACHE) {
			fetch_location = location - location % max_block_size;
			fetch_end = AlignValue(fetch_end, max_block_size);
		} else {
			fetch_location = location - location % min_block_size;
			fetch_end = AlignValue(fetch_end, min_block_size);
		}
		fetch_end = MinValue(fetch_end, file_size);
		auto lookup = mode == ReadMode::RESIDENT_ONLY ? ExternalFileCache::BlockLookup::EXISTING_ONLY
		                                              : ExternalFileCache::BlockLookup::CREATE_MISSING;
		return external_file_cache.AcquireBlocks(file, fetch_location, fetch_end - fetch_location, max_block_size,
		                                         absorb_ranges.empty() ? nullptr : &absorb_ranges, optional_idx(),
		                                         lookup);
	};

	shared_ptr<CachedFile> current_cached_file;
	vector<shared_ptr<CacheBlock>> blocks;
	if (mode == ReadMode::RESIDENT_ONLY) {
		if (!external_file_cache.IsEnabled() || !external_file_cache.ShouldCacheFile(path.path)) {
			return nullopt;
		}
		annotated_shared_lock<annotated_shared_mutex> handle_guard(file_handle_mutex, std::defer_lock);
		if (!handle_guard.try_lock() || !cached_file ||
		    cached_file->generation != external_file_cache.GetGeneration()) {
			return nullopt;
		}
		current_cached_file = cached_file;
		// Validate policy and acquire block references in one metadata snapshot. An ordinary read may
		// tighten the deadline or drop these blocks after returning data; a resident probe must defer to it.
		annotated_shared_lock<annotated_shared_mutex> meta_guard(current_cached_file->meta_lock, std::defer_lock);
		if (!meta_guard.try_lock() || !CanUseCache(*current_cached_file) ||
		    (current_cached_file->file_metadata &&
		     !MatchesSuppliedFileMetadata(path, *current_cached_file->file_metadata)) ||
		    (validation_info && GetCacheReconciliation(Validate(), current_cached_file->validation_info,
		                                               *validation_info) != CacheReconciliation::NONE)) {
			return nullopt;
		}
		const auto file_size = (Validate() || defer_file_info || IsRemoteFile()) && validation_info
		                           ? validation_info->file_size
		                           : current_cached_file->validation_info.file_size;
		if (location >= file_size || nr_bytes > file_size - location) {
			return nullopt;
		}
		blocks = acquire_blocks(*current_cached_file, file_size);
	} else if (!ReadsAreCached()) {
		auto buf = AllocateUncachedReadBuffer(external_file_cache.GetBufferManager(), nr_bytes);
		ReadUncached(buf.GetDataMutable(), nr_bytes, location);
		if (external_file_cache.IsEnabled() && external_file_cache.ShouldCacheFile(path.path)) {
			const annotated_shared_lock<annotated_shared_mutex> guard(file_handle_mutex);
			current_cached_file = cached_file;
		}
		if (current_cached_file) {
			ReconcileCacheAfterRead(*current_cached_file);
		}
		vector<FileBufferHandleGroup::MemoryHandle> mem_handles;
		mem_handles.push_back({std::move(buf), 0, nr_bytes});
		return FileBufferHandleGroup(std::move(mem_handles));
	} else {
		current_cached_file = EnsureCachedFileCurrent();
		const auto file_size = GetFileSize();
		if (location >= file_size) {
			return FileBufferHandleGroup();
		}
		LogCacheEvent(context, *this, ExternalFileCacheLogType::READ_EVENT, MinValue(nr_bytes, file_size - location),
		              location);
		blocks = acquire_blocks(*current_cached_file, file_size);
	}
	const idx_t num_blocks = blocks.size();
	if (mode == ReadMode::RESIDENT_ONLY && num_blocks == 0) {
		return nullopt;
	}

	vector<FileBufferHandleGroup::MemoryHandle> pins(num_blocks);
	// Complete the resident prefix without dispatching fetch tasks. Stop at the first miss: pinning later
	// blocks before an earlier fetch runs would prevent that fetch from evicting them to make room.
	idx_t first_pending = 0;
	for (; first_pending < num_blocks; first_pending++) {
		auto &block = *blocks[first_pending];
		annotated_unique_lock<annotated_mutex> guard(block.mtx, std::defer_lock);
		if (!guard.try_lock()) {
			break;
		}
		auto pin = TryPinResidentBlock(block);
		if (!pin.IsValid()) {
			break;
		}
		const auto valid_bytes = block.nr_bytes;
		if (mode == ReadMode::RESIDENT_ONLY && block.location < location + nr_bytes &&
		    block.location + block.size > location &&
		    valid_bytes < MinValue(block.size, location + nr_bytes - block.location)) {
			// A loaded block can be shorter than its nominal range, e.g. after a read at EOF.
			// Every requested byte must be backed; later blocks cannot fill a hole in this one.
			break;
		}
		pins[first_pending] = {std::move(pin), 0, valid_bytes};
		guard.unlock();
		if (mode == ReadMode::ALLOW_IO) {
			LogCacheEvent(context, *this, ExternalFileCacheLogType::HIT_EVENT, valid_bytes, block.location);
		}
	}

	if (mode == ReadMode::RESIDENT_ONLY && first_pending < num_blocks) {
		return nullopt;
	}
	if (mode == ReadMode::RESIDENT_ONLY) {
		LogCacheEvent(context, *this, ExternalFileCacheLogType::READ_EVENT, nr_bytes, location);
		for (idx_t idx = 0; idx < num_blocks; idx++) {
			LogCacheEvent(context, *this, ExternalFileCacheLogType::HIT_EVENT, pins[idx].length, blocks[idx]->location);
		}
	}
	if (first_pending < num_blocks) {
		auto &scheduler = TaskScheduler::GetScheduler(db);
		TaskExecutor executor(scheduler, TaskSchedulerType::ASYNC);
		for (idx_t idx = first_pending; idx < num_blocks; idx++) {
			executor.ScheduleTask(make_uniq<FetchBlockTask>(
			    *this, executor, context, external_file_cache.GetBufferManager(), blocks[idx], pins[idx].handle));
		}
		executor.WorkOnTasks();
	}

	// Build the handle group.
	vector<FileBufferHandleGroup::MemoryHandle> mem_handles;
	mem_handles.reserve(num_blocks);
	idx_t remaining = nr_bytes;
	for (idx_t idx = 0; idx < num_blocks && remaining > 0; idx++) {
		auto &block = *blocks[idx];
		if (block.location + block.size <= location) {
			// part of a small file fetched whole, before the requested range
			continue;
		}
		const idx_t offset_in_block = location > block.location ? location - block.location : 0;
		idx_t block_valid_bytes = pins[idx].length;
		if (mode == ReadMode::ALLOW_IO) {
			annotated_lock_guard<annotated_mutex> block_guard(block.mtx);
			block_valid_bytes = block.nr_bytes;
		}
		const idx_t available_in_block =
		    (block_valid_bytes > offset_in_block) ? (block_valid_bytes - offset_in_block) : 0;
		const idx_t length = MinValue(available_in_block, remaining);
		mem_handles.push_back({std::move(pins[idx].handle), offset_in_block, length});
		remaining -= length;
	}

	if (mode == ReadMode::ALLOW_IO) {
		ReconcileCacheAfterRead(*current_cached_file);
	}

	return FileBufferHandleGroup(std::move(mem_handles));
}

void CachingFileHandle::ReadUncached(data_ptr_t buffer, idx_t nr_bytes, idx_t location) {
	if (defer_file_info) {
		EnsureFileMetadata();
	}
	const idx_t max_block_size = external_file_cache.GetCacheMaxBlockSize(path.path);
	auto &scheduler = TaskScheduler::GetScheduler(db);
	// idle worker threads also run async tasks, so the pieces are only sure to run serially without any other thread
	const bool single_threaded = scheduler.NumberOfThreads() <= 1 && scheduler.NumberOfAsyncThreads() == 0;
	const bool exact_uncached =
	    !external_file_cache.IsEnabled() &&
	    Settings::Get<ExternalFileCacheRequestSizingSetting>(db) == ExternalFileCacheRequestSizing::EXACT;
	if (nr_bytes <= max_block_size || !external_file_cache.ShouldCacheFile(path.path) || !CanSeek() ||
	    single_threaded || exact_uncached) {
		ReadAndRecord(context, buffer, nr_bytes, location);
		return;
	}
	// Split at the same block size as cached reads.
	TaskExecutor executor(scheduler, TaskSchedulerType::ASYNC);
	for (idx_t offset = 0; offset < nr_bytes; offset += max_block_size) {
		executor.ScheduleTask(make_uniq<ReadRangeTask>(*this, executor, context, buffer + offset,
		                                               MinValue(max_block_size, nr_bytes - offset), location + offset));
	}
	executor.WorkOnTasks();
}

FileBufferHandleGroup CachingFileHandle::Read(idx_t &nr_bytes) {
	// If we can't seek, we can't use the cache for these calls,
	// because we won't be able to seek over any parts we skipped by reading from the cache
	if (!external_file_cache.IsEnabled() || !CanSeek() || !CanUseCache()) {
		auto buf = AllocateUncachedReadBuffer(external_file_cache.GetBufferManager(), nr_bytes);
		auto file_handle = GetFileHandle();
		// Do positional read if handle can seek, otherwise have to fallback to sequential read.
		if (file_handle->CanSeek()) {
			const auto file_size = file_handle->GetFileSize();
			nr_bytes = position >= file_size ? 0 : MinValue(nr_bytes, file_size - position);
			file_handle->Read(context, buf.GetDataMutable(), nr_bytes, position);
		} else {
			nr_bytes = NumericCast<idx_t>(file_handle->Read(context, buf.GetDataMutable(), nr_bytes));
		}
		vector<FileBufferHandleGroup::MemoryHandle> mem_handles;
		mem_handles.push_back({std::move(buf), 0, nr_bytes});
		position += nr_bytes;
		return FileBufferHandleGroup(std::move(mem_handles));
	}

	const idx_t file_size = GetFileSize();
	if (position >= file_size) {
		nr_bytes = 0;
		return {};
	}

	nr_bytes = MinValue(nr_bytes, file_size - position);
	auto group = Read(nr_bytes, position);
	position += nr_bytes;
	return group;
}

string CachingFileHandle::GetPath() const {
	return path.path;
}

idx_t CachingFileHandle::GetFileSize() {
	return GetValidationInfo().file_size;
}

timestamp_t CachingFileHandle::GetLastModifiedTime() {
	return GetValidationInfo().last_modified;
}

string CachingFileHandle::GetVersionTag() {
	return GetValidationInfo().version_tag;
}

bool CachingFileHandle::Validate() const {
	if (!external_file_cache.ShouldCacheFile(path.path)) {
		// uncached files have no stale state to serve, so their metadata must always be read fresh
		return true;
	}
	switch (validate) {
	case CacheValidationMode::VALIDATE_ALL:
		return true;
	case CacheValidationMode::VALIDATE_REMOTE:
		return FileSystem::IsRemoteFile(path.path);
	case CacheValidationMode::NO_VALIDATION:
		return false;
	default:
		return true;
	}
}

bool CachingFileHandle::CanSeek() {
	if (!Validate()) {
		auto current_cached_file = EnsureCachedFileCurrent();
		annotated_lock_guard<annotated_shared_mutex> guard(current_cached_file->meta_lock);
		if (current_cached_file->metadata_initialized) {
			return current_cached_file->can_seek;
		}
	}
	return GetFileHandle()->CanSeek();
}

bool CachingFileHandle::IsRemoteFile() const {
	return FileSystem::IsRemoteFile(path.path);
}

bool CachingFileHandle::OnDiskFile() {
	if (!Validate()) {
		auto current_cached_file = EnsureCachedFileCurrent();
		annotated_lock_guard<annotated_shared_mutex> guard(current_cached_file->meta_lock);
		if (current_cached_file->metadata_initialized) {
			return current_cached_file->on_disk_file;
		}
	}
	return GetFileHandle()->OnDiskFile();
}

void ReadThroughputEstimator::AddSample(double seconds, idx_t bytes) {
	const double b = static_cast<double>(bytes);
	lock_guard<mutex> guard(lock);
	sample_count++;
	sum_bytes += b;
	sum_seconds += seconds;
	sum_bytes_sq += b * b;
	sum_bytes_seconds += b * seconds;
}

bool ReadThroughputEstimator::TryEstimate(NetworkThroughputEstimate &result) const {
	lock_guard<mutex> guard(lock);
	if (sample_count < 2) {
		return false;
	}
	const double n = static_cast<double>(sample_count);
	const double variance = sum_bytes_sq - sum_bytes * sum_bytes / n;
	if (!(variance > 0)) {
		// every read was the same size, so we cant really get the latency
		return false;
	}
	// least squares estimate of the line "total_time = intercept + slope * bytes".
	const double slope = (sum_bytes_seconds - sum_bytes * sum_seconds / n) / variance;
	const double intercept = (sum_seconds - slope * sum_bytes) / n;
	if (!(slope > 0) || !(intercept > 0)) {
		return false;
	}
	// intercept is the fixed start-up cost of a read, slope is seconds per byte so bandwidth is 1 / slope
	result.latency_seconds = intercept;
	result.bandwidth_bytes_per_s = 1.0 / slope;
	return true;
}

bool CachingFileHandle::TryGetNetworkThroughput(NetworkThroughputEstimate &result) {
	// An estimate alone should never open a file whose reads can be served from the cache.
	shared_ptr<FileHandle> handle;
	{
		const annotated_shared_lock<annotated_shared_mutex> guard(file_handle_mutex);
		handle = file_handle;
	}
	if (handle && handle->TryGetNetworkThroughput(result)) {
		return true;
	}
	return throughput_estimator.TryEstimate(result);
}

idx_t CachingFileHandle::CountCachedBlocks(idx_t location, idx_t nr_bytes) {
	if (nr_bytes == 0 || !external_file_cache.IsEnabled() || !external_file_cache.ShouldCacheFile(path.path) ||
	    !CanUseCache()) {
		return 0;
	}
	auto current_cached_file = EnsureCachedFileCurrent();
	return ExternalFileCache::CountSmallAvailableBlocks(*current_cached_file, location, nr_bytes,
	                                                    external_file_cache.GetCacheMaxBlockSize(path.path));
}

bool CachingFileHandle::IsCached(idx_t location, idx_t nr_bytes) {
	if (!external_file_cache.IsEnabled() || !external_file_cache.ShouldCacheFile(path.path) || !CanUseCache()) {
		return false;
	}
	if (nr_bytes == 0) {
		return true;
	}
	auto current_cached_file = EnsureCachedFileCurrent();
	return ExternalFileCache::IsRangeAvailable(*current_cached_file, location, nr_bytes);
}

idx_t CachingFileHandle::GetMaxMemory() const {
	return external_file_cache.GetBufferManager().GetMaxMemory();
}

void CachingFileHandle::ReadAndRecord(Context &context, data_ptr_t buffer, idx_t nr_bytes, idx_t location) {
	auto handle = GetFileHandle();
	if (handle->file_system.IsLocalFileSystem()) {
		// Pre-fault local read buffers before the kernel fills them.
		for (idx_t offset = 0; offset < nr_bytes; offset += 4096) {
			buffer[offset] = 0;
		}
	}
	const auto read_start = steady_clock::now();
	handle->Read(context, buffer, nr_bytes, location);
	if (!ExternalFileCacheUtil::IsBackendKeyCurrent(path, context, backend_key)) {
		throw IOException("The named-secret backend for '%s' changed while reading; reopen the file", path.path);
	}
	auto cache_valid_until = handle->file_system.GetCacheValidUntil(*handle);
	if (cache_valid_until) {
		const annotated_lock_guard<annotated_shared_mutex> guard(file_handle_mutex);
		if (file_handle == handle && validation_info) {
			TightenCacheDeadline(validation_info->cache_valid_until, cache_valid_until);
		}
	}
	RecordReadThroughput(duration<double>(steady_clock::now() - read_start).count(), nr_bytes);
}

bool CachingFileHandle::IsCacheReuseProhibited() {
	const annotated_lock_guard<annotated_shared_mutex> guard(file_handle_mutex);
	return validation_info && validation_info->IsCacheReuseProhibited();
}

void CachingFileHandle::RecordReadThroughput(double total_seconds, idx_t bytes) {
	if (IsRemoteFile() || !(total_seconds > 0)) {
		return;
	}
	throughput_estimator.AddSample(total_seconds, bytes);
}

idx_t CachingFileHandle::SeekPosition() {
	return position;
}

void CachingFileHandle::Seek(idx_t location) {
	position = location;
	shared_ptr<FileHandle> handle;
	{
		const annotated_shared_lock<annotated_shared_mutex> guard(file_handle_mutex);
		handle = file_handle;
	}
	if (handle) {
		handle->Seek(location);
	}
}

} // namespace duckdb
