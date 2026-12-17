#include "duckdb/storage/external_file_cache/external_file_cache.hpp"

#include "duckdb/common/checksum.hpp"
#include "duckdb/common/enums/memory_tag.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/common/map.hpp"
#include "duckdb/common/types/uuid.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/main/settings.hpp"
#include "duckdb/common/operator/subtract.hpp"
#include "duckdb/storage/buffer_manager.hpp"
#include "duckdb/storage/buffer/block_handle.hpp"
#include "duckdb/storage/object_cache.hpp"
#include "mbedtls_wrapper.hpp"

namespace duckdb {

namespace {

bool IsDroppedBlock(CacheBlock &block) {
	const annotated_lock_guard<annotated_mutex> block_guard(block.mtx);
	if (block.state != CacheBlockState::LOADED || !block.block_handle) {
		return false;
	}
	auto &memory = block.block_handle->GetMemory();
	return memory.IsUnloaded() && !memory.MustWriteToTemporaryFile();
}

bool IsLoadedBlock(CacheBlock &block) {
	const annotated_lock_guard<annotated_mutex> block_guard(block.mtx);
	return block.state == CacheBlockState::LOADED;
}

//! A loaded block whose data can still be served: resident in memory or written to a temporary file
bool IsAvailableBlock(CacheBlock &block) {
	return IsLoadedBlock(block) && !IsDroppedBlock(block);
}

idx_t GapBlockCount(idx_t nr_bytes, idx_t max_block_size) {
	return (nr_bytes + max_block_size - 1) / max_block_size;
}

//! Whether the last modified timestamp is usable as a cache validator
bool HasUsableLastModified(timestamp_t last_modified) {
	return last_modified.IsFinite() && last_modified != timestamp_t(0);
}

//! A file in 'external_file_cache_directory' is this header followed by the bytes of the block
struct DirectoryBlockHeader {
	static constexpr uint64_t MAGIC = 0x3143464542445544ULL;

	uint64_t magic;
	uint64_t nr_bytes;
	uint64_t checksum;
	//! Hash of the name of the file, so that a block that was copied to another name is not used
	uint64_t name_hash;
};

constexpr idx_t DIRECTORY_BLOCK_NAME_LENGTH = duckdb_mbedtls::MbedTlsWrapper::SHA256_HASH_LENGTH_TEXT;
constexpr const char *DIRECTORY_BLOCK_EXTENSION = ".block";

bool IsLowerHex(char c) {
	return (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f');
}

//! The name of a block file: the SHA-256 of its key in hexadecimal, followed by '.block'
bool IsDirectoryBlockName(const string &name) {
	if (name.size() != DIRECTORY_BLOCK_NAME_LENGTH + strlen(DIRECTORY_BLOCK_EXTENSION)) {
		return false;
	}
	for (idx_t i = 0; i < DIRECTORY_BLOCK_NAME_LENGTH; i++) {
		if (!IsLowerHex(name[i])) {
			return false;
		}
	}
	return name.compare(DIRECTORY_BLOCK_NAME_LENGTH, string::npos, DIRECTORY_BLOCK_EXTENSION) == 0;
}

//! Whether the cache directory wrote this file: a block, or a block that is being written ('<block>.<uuid>.tmp')
bool IsDirectoryFileName(const string &name) {
	if (IsDirectoryBlockName(name)) {
		return true;
	}
	static constexpr idx_t UUID_LENGTH = 36;
	const idx_t block_name_length = DIRECTORY_BLOCK_NAME_LENGTH + strlen(DIRECTORY_BLOCK_EXTENSION);
	if (name.size() != block_name_length + 1 + UUID_LENGTH + 4 ||
	    !IsDirectoryBlockName(name.substr(0, block_name_length)) || name[block_name_length] != '.' ||
	    !StringUtil::EndsWith(name, ".tmp")) {
		return false;
	}
	const auto uuid = name.substr(block_name_length + 1, UUID_LENGTH);
	hugeint_t parsed;
	return UUID::FromString(uuid, parsed, true) && UUID::ToString(parsed) == uuid;
}

//! The version of a file that the names of its blocks in the cache directory are derived from. Empty if none.
string DirectoryVersion(const CacheValidationInfo &info) {
	if (!info.version_tag.empty()) {
		return info.version_tag;
	}
	// without a version tag, the last modified time identifies the version under the rule of IsValid
	if (!HasUsableLastModified(info.last_modified) ||
	    !ExternalFileCache::IsValid(true, string(), info.last_modified, string(), info.last_modified)) {
		return string();
	}
	return to_string(info.last_modified.value);
}

//! Part of the key of every block name, so that another layout of the block files gets other names
constexpr const char *DIRECTORY_BLOCK_FORMAT = "duckdb_cache_block_v1";

uint64_t DirectoryBlockNameHash(FileSystem &fs, const string &block_path) {
	const auto name = fs.ExtractName(block_path);
	return Checksum(const_data_ptr_cast(name.c_str()), name.size());
}

} // namespace

bool CacheValidationInfo::IsCacheReuseProhibited() const {
	return cache_valid_until && *cache_valid_until == timestamp_t::ninfinity();
}

bool CacheValidationInfo::IsExpired() const {
	return cache_valid_until && Timestamp::GetCurrentTimestamp() >= *cache_valid_until;
}

class ExternalFileCache::ExternalFileCacheObjectCacheEntry : public ObjectCacheEntry {
public:
	ExternalFileCacheObjectCacheEntry(ExternalFileCache &cache_p, string path_p, idx_t generation_p)
	    : cache(cache_p), cached_file(make_shared_ptr<CachedFile>(std::move(path_p), generation_p,
	                                                              cache_p.GetBufferManager().GetBufferPool())) {
		cache.InsertCachedFileKey(cached_file->path);
	}

	~ExternalFileCacheObjectCacheEntry() override {
		cache.EraseCachedFileKey(cached_file->path);
	}

	static string ObjectType() {
		return "external_file_cache";
	}

	string GetObjectType() override {
		return ObjectType();
	}

	optional_idx GetEstimatedCacheMemory() const override {
		// Filepath is stored at two places: in the object cache key and in the cached file object.
		// Block metadata is reserved separately by the cached file as blocks are added and dropped.
		return cached_file->path.size() * 2 + sizeof(CachedFile);
	}

	shared_ptr<CachedFile> GetCachedFile() const {
		return cached_file;
	}

private:
	ExternalFileCache &cache;
	shared_ptr<CachedFile> cached_file;
};

idx_t ExternalFileCache::GetCacheMaxBlockSize(const string &path) const {
	auto &db = buffer_manager.GetDatabase();
	if (FileSystem::IsRemoteFile(path)) {
		return Settings::Get<ExternalFileCacheRemoteMaxBlockSizeSetting>(db);
	}
	return Settings::Get<ExternalFileCacheLocalMaxBlockSizeSetting>(db);
}

idx_t ExternalFileCache::GetCacheMinBlockSize(const string &path) const {
	if (!FileSystem::IsRemoteFile(path)) {
		return 1;
	}
	return Settings::Get<ExternalFileCacheRemoteMinBlockSizeSetting>(buffer_manager.GetDatabase());
}

idx_t ExternalFileCache::GetCacheMinBlockSize(const string &path, const CacheValidationInfo &info) const {
	const auto min_block_size = GetCacheMinBlockSize(path);
	const auto target = GetDirectoryTarget(path, info);
	return target.IsValid() ? MaxValue(min_block_size, target.block_size) : min_block_size;
}

CacheDirectoryTarget ExternalFileCache::GetDirectoryTarget(const string &path, const CacheValidationInfo &info) const {
	static constexpr idx_t DIRECTORY_BLOCK_SIZE = 1024ULL * 1024ULL;
	CacheDirectoryTarget target;
	auto &db = buffer_manager.GetDatabase();
	if (!FileSystem::IsRemoteFile(path) || info.IsCacheReuseProhibited() || DirectoryVersion(info).empty()) {
		return target;
	}
	// the key that encrypts temporary files is private to this instance, so encrypted blocks cannot be shared
	if (Settings::Get<TempFileEncryptionSetting>(db)) {
		return target;
	}
	target.directory = Settings::Get<ExternalFileCacheDirectorySetting>(db);
	target.block_size = MinValue(DIRECTORY_BLOCK_SIZE, GetCacheMaxBlockSize(path));
	return target;
}

bool ExternalFileCache::ShouldCacheFile(const string &path) const {
	if (FileSystem::IsRemoteFile(path)) {
		return true;
	}
	// Local files are not cached: the OS page cache already serves repeated reads
	auto &db = buffer_manager.GetDatabase();
	return Settings::Get<CacheLocalFilesSetting>(db);
}

static idx_t CountSmallAvailableBlocksLocked(const map<idx_t, shared_ptr<CacheBlock>> &blocks, idx_t location,
                                             idx_t end, idx_t max_block_size) {
	idx_t count = 0;
	auto it = blocks.upper_bound(location);
	if (it != blocks.begin()) {
		--it;
	}
	for (; it != blocks.end() && it->first < end; ++it) {
		auto &block = *it->second;
		if (it->first + block.size > location && block.size < max_block_size && IsAvailableBlock(block)) {
			count++;
		}
	}
	return count;
}

idx_t ExternalFileCache::CountSmallAvailableBlocks(CachedFile &cached_file, idx_t location, idx_t nr_bytes,
                                                   idx_t max_block_size) {
	const annotated_shared_lock<annotated_shared_mutex> map_guard(cached_file.map_lock);
	return CountSmallAvailableBlocksLocked(cached_file.blocks, location, location + nr_bytes, max_block_size);
}

static bool IsRangeAvailableLocked(const map<idx_t, shared_ptr<CacheBlock>> &blocks, idx_t location, idx_t end) {
	idx_t pos = location;
	auto it = blocks.upper_bound(location);
	if (it != blocks.begin()) {
		--it;
	}
	for (; it != blocks.end() && pos < end; ++it) {
		auto &block = *it->second;
		const idx_t block_end = it->first + block.size;
		if (block_end <= pos) {
			// the block before `location` ends in front of it
			continue;
		}
		if (it->first > pos || !IsAvailableBlock(block)) {
			return false;
		}
		pos = block_end;
	}
	return pos >= end;
}

bool ExternalFileCache::IsRangeAvailable(CachedFile &cached_file, idx_t location, idx_t nr_bytes) {
	const annotated_shared_lock<annotated_shared_mutex> map_guard(cached_file.map_lock);
	return IsRangeAvailableLocked(cached_file.blocks, location, location + nr_bytes);
}

//! Whether the requested byte range lies within one of the ranges
static bool WithinRanges(optional_ptr<const vector<FileRange>> ranges, FileRange requested) {
	if (!ranges) {
		return false;
	}
	for (auto &range : *ranges) {
		if (range.Contains(requested)) {
			return true;
		}
	}
	return false;
}

vector<shared_ptr<CacheBlock>> ExternalFileCache::AcquireBlocks(CachedFile &cached_file, idx_t location, idx_t nr_bytes,
                                                                idx_t max_block_size,
                                                                optional_ptr<const vector<FileRange>> absorb_ranges,
                                                                BlockLookup lookup) {
	D_ASSERT(nr_bytes > 0);
	D_ASSERT(max_block_size > 0);
	const idx_t end = location + nr_bytes;

	if (lookup == BlockLookup::EXISTING_ONLY) {
		const auto &file = cached_file;
		annotated_shared_lock<annotated_shared_mutex> map_guard(file.map_lock, std::defer_lock);
		if (!map_guard.try_lock()) {
			return {};
		}
		auto it = file.blocks.upper_bound(location);
		if (it != file.blocks.begin()) {
			--it;
		}
		vector<shared_ptr<CacheBlock>> result;
		idx_t pos = location;
		for (; it != file.blocks.end() && pos < end; ++it) {
			const auto block_end = it->first + it->second->size;
			if (block_end <= pos) {
				continue;
			}
			if (it->first > pos) {
				return {};
			}
			result.push_back(it->second);
			pos = block_end;
		}
		return pos >= end ? std::move(result) : vector<shared_ptr<CacheBlock>> {};
	}

	const annotated_lock_guard<annotated_shared_mutex> map_guard(cached_file.map_lock);
	auto &blocks = cached_file.blocks;
	// smaller cached blocks between two gaps are re-fetched with them when that saves a request; within the ranges a
	// read asks for (a column chunk read whole after point lookups left pages of it in the cache) that holds for
	// cached blocks of any size below a full block, so the read sends about as many requests as on a cold cache
	auto absorbable = [&](idx_t block_start, const CacheBlock &block) {
		if (block.size < max_block_size / 8) {
			return true;
		}
		return block.size < max_block_size && WithinRanges(absorb_ranges, {block_start, block.size});
	};
	// start at the block that covers `location`, if any
	auto it = blocks.upper_bound(location);
	if (it != blocks.begin()) {
		auto prev = std::prev(it);
		if (prev->first + prev->second->size > location) {
			it = prev;
		}
	}

	vector<shared_ptr<CacheBlock>> result;
	idx_t pos = location;
	while (pos < end) {
		if (it != blocks.end() && it->first <= pos) {
			if (!IsDroppedBlock(*it->second) || it->second.use_count() > 1) {
				result.push_back(it->second);
				pos = it->first + it->second->size;
				++it;
				continue;
			}
			// re-fetch a dropped block only as far as this read needs it
			it = blocks.erase(it);
		}
		// create blocks for the missing bytes up to the next cached block
		idx_t gap_end = it == blocks.end() ? end : MinValue(end, it->first);
		while (it != blocks.end() && it->first < end && absorbable(it->first, *it->second) &&
		       IsLoadedBlock(*it->second)) {
			const idx_t block_end = it->first + it->second->size;
			const auto next = std::next(it);
			const idx_t next_gap_end = next == blocks.end() ? end : MinValue(end, next->first);
			if (block_end >= next_gap_end) {
				break;
			}
			const idx_t gap_before = gap_end - pos;
			const idx_t gap_after = next_gap_end - block_end;
			if (GapBlockCount(gap_before + it->second->size + gap_after, max_block_size) >=
			    GapBlockCount(gap_before, max_block_size) + GapBlockCount(gap_after, max_block_size)) {
				break;
			}
			it = blocks.erase(it);
			gap_end = next_gap_end;
		}
		while (pos < gap_end) {
			const idx_t size = MinValue(gap_end - pos, max_block_size);
			auto block = make_shared_ptr<CacheBlock>(pos, size);
			blocks.emplace_hint(it, pos, block);
			result.push_back(std::move(block));
			pos += size;
		}
	}
	cached_file.UpdateBlockReservation();
	return result;
}

void ExternalFileCache::DropBlocks(CachedFile &cached_file) {
	const annotated_lock_guard<annotated_shared_mutex> map_guard(cached_file.map_lock);
	cached_file.blocks.clear();
	cached_file.content_generation++;
	cached_file.UpdateBlockReservation();
}

idx_t ExternalFileCache::GetContentGeneration(CachedFile &cached_file) {
	const annotated_shared_lock<annotated_shared_mutex> map_guard(cached_file.map_lock);
	return cached_file.content_generation;
}

ExternalFileCache::CachedFile::CachedFile(string path_p, idx_t generation_p, BufferPool &buffer_pool)
    : path(std::move(path_p)), generation(generation_p), block_reservation(MemoryTag::OBJECT_CACHE, buffer_pool, 0) {
}

void ExternalFileCache::CachedFile::UpdateBlockReservation() {
	// The block handle is only present once a block is loaded, so this over-estimates in-flight blocks.
	static constexpr idx_t BLOCK_METADATA_SIZE = sizeof(CacheBlock) + sizeof(BlockHandle) + sizeof(BlockMemory) +
	                                             sizeof(std::pair<const idx_t, shared_ptr<CacheBlock>>);
	block_reservation.Resize(blocks.size() * BLOCK_METADATA_SIZE);
}

bool ExternalFileCache::IsValid(bool validate, const string &cached_version_tag, timestamp_t cached_last_modified,
                                const string &current_version_tag, timestamp_t current_last_modified) {
	if (!validate) {
		return true; // Assume valid
	}
	if (!current_version_tag.empty() || !cached_version_tag.empty()) {
		return cached_version_tag == current_version_tag; // Validity checked by version tag
	}
	if (cached_last_modified != current_last_modified) {
		return false; // The file has certainly been modified
	}

	// If the modified time is not assigned, we can't validate it.
	if (!current_last_modified.IsFinite() || !cached_last_modified.IsFinite()) {
		return false;
	}

	// The last modified time matches. However, we cannot blindly trust this,
	// because some file systems use a low resolution clock to set the last modified time.
	// So, we will require that the last modified time is more than 10 seconds ago.
	static constexpr int64_t LAST_MODIFIED_THRESHOLD = 10LL * 1000LL * 1000LL;
	const auto access_time = Timestamp::GetCurrentTimestamp();
	if (access_time < current_last_modified) {
		return false; // Last modified in the future?
	}
	int64_t last_modified_time;
	if (!TrySubtractOperator::Operation(access_time, current_last_modified, last_modified_time)) {
		// out of range
		return false;
	}
	return last_modified_time > LAST_MODIFIED_THRESHOLD;
}

bool ExternalFileCache::HasValidationMetadata(const CacheValidationInfo &info) {
	return !info.version_tag.empty() || HasUsableLastModified(info.last_modified);
}

bool ExternalFileCache::IsValid(bool validate, const CacheValidationInfo &cached, const CacheValidationInfo &current) {
	if (cached.IsCacheReuseProhibited() || current.IsCacheReuseProhibited()) {
		return false;
	}
	if (!validate) {
		return true; // Assume valid
	}
	if (HasValidationMetadata(cached) || HasValidationMetadata(current)) {
		return IsValid(validate, cached.version_tag, cached.last_modified, current.version_tag, current.last_modified);
	}
	// No validators at all: cached data may be served within the freshness deadline the storage backend granted
	// when the cache entry was created (e.g., HTTP Cache-Control), as long as the file size is unchanged.
	if (cached.file_size != current.file_size) {
		return false; // The file has certainly been modified
	}
	if (!cached.cache_valid_until) {
		return false; // The backend does not provide expiry information, so we cannot validate at all
	}
	return Timestamp::GetCurrentTimestamp() < *cached.cache_valid_until;
}

ExternalFileCache::ExternalFileCache(DatabaseInstance &db, bool enable_p)
    : buffer_manager(BufferManager::GetBufferManager(db)), enable(enable_p), generation(0),
      directory_write_allowance(0) {
}

bool ExternalFileCache::IsEnabled() const {
	return enable;
}

void ExternalFileCache::SetEnabled(bool enable_p) {
	vector<string> keys_to_delete;
	{
		const annotated_lock_guard<annotated_mutex> guard(lock);
		if (enable == enable_p) {
			return;
		}
		enable = enable_p;
		generation++;
		if (!enable) {
			keys_to_delete.reserve(cached_file_keys.size());
			for (auto &key : cached_file_keys) {
				keys_to_delete.emplace_back(key.first);
			}
		}
	}
	DeleteObjectCacheEntries(keys_to_delete);
}

idx_t ExternalFileCache::GetGeneration() const {
	return generation;
}

vector<CachedFileInformation> ExternalFileCache::GetCachedFileInformation() const {
	vector<string> keys;
	{
		const annotated_lock_guard<annotated_mutex> files_guard(lock);
		keys.reserve(cached_file_keys.size());
		for (auto &key : cached_file_keys) {
			keys.emplace_back(key.first);
		}
	}

	auto &object_cache = buffer_manager.GetDatabase().GetObjectCache();
	vector<CachedFileInformation> result;
	for (const auto &key : keys) {
		auto entry = object_cache.GetWithTypePrefix<ExternalFileCacheObjectCacheEntry>(key);
		if (!entry) {
			continue;
		}
		auto file = entry->GetCachedFile();
		const annotated_shared_lock<annotated_shared_mutex> map_guard(file->map_lock);
		for (const auto &block_entry : file->blocks) {
			const auto &block = *block_entry.second;

			annotated_lock_guard<annotated_mutex> block_guard(block.mtx);
			if (block.state != CacheBlockState::LOADED || !block.block_handle) {
				continue;
			}
			const idx_t location = block.location;
			const auto &memory = block.block_handle->GetMemory();
			const bool loaded = !memory.IsUnloaded();
			// An unloaded cache block is spilled if it still has a temporary file backing
			const bool spilled = !loaded && memory.MustWriteToTemporaryFile();
			result.push_back({file->path, block.nr_bytes, location, loaded, spilled});
		}
	}
	return result;
}

idx_t ExternalFileCache::GetCachedFileCount() const {
	const annotated_lock_guard<annotated_mutex> files_guard(lock);
	return cached_file_keys.size();
}

ExternalFileCache &ExternalFileCache::Get(DatabaseInstance &db) {
	return db.GetExternalFileCache();
}

ExternalFileCache &ExternalFileCache::Get(ClientContext &context) {
	return context.db->GetExternalFileCache();
}

BufferManager &ExternalFileCache::GetBufferManager() const {
	return buffer_manager;
}

BufferHandle ExternalFileCache::AllocateCacheBuffer(BufferManager &buffer_manager, const string &path, idx_t nr_bytes,
                                                    bool stored_in_directory) {
	auto &db = buffer_manager.GetDatabase();
	// with a cache directory the block is already on disk when it is evicted
	const bool spill = Settings::Get<ExternalFileCacheSpillSetting>(db) && FileSystem::IsRemoteFile(path) &&
	                   !stored_in_directory && buffer_manager.HasTemporaryDirectory() &&
	                   nr_bytes >= buffer_manager.GetBlockAllocSize();
	return buffer_manager.Allocate(MemoryTag::EXTERNAL_FILE_CACHE, nr_bytes, !spill);
}

string ExternalFileCache::GetDirectoryBlockPath(const CacheDirectoryTarget &target, const string &path,
                                                const CacheValidationInfo &info, idx_t block_index) const {
	if (!target.IsValid()) {
		return string();
	}
	// the name of a block is derived from the version of the file, so a changed file never finds the old blocks
	string key = DIRECTORY_BLOCK_FORMAT;
	for (auto &part : {path, DirectoryVersion(info), to_string(info.file_size), to_string(target.block_size),
	                   to_string(block_index)}) {
		key += '\0';
		key += part;
	}
	auto hash = duckdb_mbedtls::MbedTlsWrapper::ComputeSha256Hash(key);
	string name(duckdb_mbedtls::MbedTlsWrapper::SHA256_HASH_LENGTH_TEXT, '\0');
	duckdb_mbedtls::MbedTlsWrapper::ToBase16(&hash[0], &name[0], hash.size());
	try {
		return FileSystem::GetFileSystem(buffer_manager.GetDatabase())
		    .JoinPath(target.directory, name + DIRECTORY_BLOCK_EXTENSION);
	} catch (std::exception &) {
		// not a directory that blocks can be stored in
		return string();
	}
}

bool ExternalFileCache::TryReadDirectoryBlock(Context &context, const string &block_path, data_ptr_t buffer,
                                              idx_t nr_bytes) {
	auto &fs = FileSystem::GetFileSystem(buffer_manager.GetDatabase());
	if (block_path.empty()) {
		return false;
	}
	try {
		// only regular files are blocks: anything else at this name (a pipe, a directory) is left alone
		if (!fs.FileExists(block_path)) {
			return false;
		}
		auto handle = fs.OpenFile(block_path, FileFlags::FILE_FLAGS_READ | FileFlags::FILE_FLAGS_NULL_IF_NOT_EXISTS);
		if (!handle) {
			return false;
		}
		// the file is written by another process and can be damaged: verify it in full before using any of it
		DirectoryBlockHeader header;
		if (handle->GetFileSize() == sizeof(header) + nr_bytes) {
			handle->Read(context, &header, sizeof(header), 0);
			handle->Read(context, buffer, nr_bytes, sizeof(header));
			if (header.magic == DirectoryBlockHeader::MAGIC && header.nr_bytes == nr_bytes &&
			    header.checksum == Checksum(buffer, nr_bytes) &&
			    header.name_hash == DirectoryBlockNameHash(fs, block_path)) {
				return true;
			}
		}
		handle.reset();
		fs.TryRemoveFile(block_path);
	} catch (std::exception &) {
		// the block is fetched from the source instead
	}
	return false;
}

void ExternalFileCache::WriteDirectoryBlock(Context &context, const CacheDirectoryTarget &target,
                                            const string &block_path, data_ptr_t buffer, idx_t nr_bytes) {
	if (block_path.empty()) {
		return;
	}
	auto &db = buffer_manager.GetDatabase();
	auto &fs = FileSystem::GetFileSystem(db);
	const auto &directory = target.directory;
	const auto file_size = NumericCast<int64_t>(sizeof(DirectoryBlockHeader) + nr_bytes);
	// readers only ever see complete files: write under a unique name, then rename
	const auto temp_path = block_path + "." + UUID::ToString(UUID::GenerateRandomUUID()) + ".tmp";
	// a write that fails is tried once more after the directory was checked, which creates it again if it is gone
	for (idx_t attempt = 0; attempt < 2; attempt++) {
		try {
			{
				annotated_lock_guard<annotated_mutex> guard(directory_eviction_lock);
				const auto limit = DBConfig::GetConfig(db).options.maximum_swap_space;
				if (attempt > 0 || directory_write_allowance <= 0 || directory != directory_checked ||
				    limit != directory_checked_limit) {
					// the allowance is for the directory and the limit that were set when it was computed
					directory_write_allowance = 0;
					EvictDirectoryBlocks(directory);
					directory_checked = directory;
					directory_checked_limit = limit;
				}
				if (directory_write_allowance <= 0) {
					return;
				}
				directory_write_allowance -= file_size;
			}
			DirectoryBlockHeader header;
			header.magic = DirectoryBlockHeader::MAGIC;
			header.nr_bytes = nr_bytes;
			header.checksum = Checksum(buffer, nr_bytes);
			header.name_hash = DirectoryBlockNameHash(fs, block_path);
			auto handle = fs.OpenFile(temp_path, FileFlags::FILE_FLAGS_WRITE | FileFlags::FILE_FLAGS_FILE_CREATE |
			                                         FileFlags::FILE_FLAGS_PRIVATE);
			handle->Write(context, &header, sizeof(header), 0);
			handle->Write(context, buffer, nr_bytes, sizeof(header));
			handle.reset();
			fs.MoveFile(temp_path, block_path);
			return;
		} catch (std::exception &) {
			try {
				fs.TryRemoveFile(temp_path);
			} catch (std::exception &) { // NOLINT
			}
		}
	}
	// nothing was written: check the directory again before the next write
	annotated_lock_guard<annotated_mutex> guard(directory_eviction_lock);
	directory_write_allowance = 0;
}

void ExternalFileCache::EvictDirectoryBlocks(const string &directory) {
	auto &db = buffer_manager.GetDatabase();
	auto &fs = FileSystem::GetFileSystem(db);
	directory_write_allowance = 0;
	// the directory shares 'max_temp_directory_size' with the temporary files of this instance, which come first
	idx_t limit = DBConfig::GetConfig(db).options.maximum_swap_space;
	const bool has_limit = limit != DConstants::INVALID_INDEX;
	const idx_t used_swap = buffer_manager.GetUsedSwap();
	if (has_limit && used_swap >= limit) {
		// nothing can be written, and what other processes stored is theirs to keep or evict
		return;
	}
	if (!fs.DirectoryExists(directory)) {
		fs.CreateDirectoriesRecursive(directory);
	}
	// other processes write to and evict from the directory, so its size is only known by listing it
	struct DirectoryFile {
		timestamp_t last_modified;
		idx_t size;
		string name;
	};
	vector<DirectoryFile> files;
	idx_t total_size = 0;
	const bool listed = fs.ListFiles(directory, [&](OpenFileInfo &info) {
		// only the files that the cache directory wrote are counted and removed; any other file is left alone
		if (!info.extended_info || !IsDirectoryFileName(info.path)) {
			return;
		}
		auto &options = info.extended_info->options;
		auto type_entry = options.find("type");
		if (type_entry == options.end() || type_entry->second.IsNull() || type_entry->second.ToString() != "file") {
			return;
		}
		auto size_entry = options.find("file_size");
		auto modified_entry = options.find("last_modified");
		if (size_entry == options.end() || modified_entry == options.end() || size_entry->second.IsNull() ||
		    modified_entry->second.IsNull()) {
			return;
		}
		const auto size = NumericCast<idx_t>(size_entry->second.GetValue<int64_t>());
		files.push_back({modified_entry->second.GetValue<timestamp_t>(), size, info.path});
		total_size += size;
	});
	if (!listed) {
		// without its size, the directory cannot be kept within the limit
		return;
	}

	if (!has_limit) {
		// by default, use at most 90% of the disk space that is available without the cached blocks
		const auto available = FileSystem::GetAvailableDiskSpace(directory);
		limit = available.IsValid() ? (available.GetIndex() + total_size) / 10 * 9 : NumericLimits<idx_t>::Maximum();
	}
	limit = MinValue<idx_t>(limit, NumericCast<idx_t>(NumericLimits<int64_t>::Maximum()));
	const idx_t budget = limit - MinValue(limit, used_swap);
	if (total_size > budget) {
		// make room for a while, starting with the blocks that were written first
		std::sort(files.begin(), files.end(), [](const DirectoryFile &left, const DirectoryFile &right) {
			return left.last_modified < right.last_modified;
		});
		for (auto &file : files) {
			if (total_size <= budget / 8 * 7) {
				break;
			}
			fs.TryRemoveFile(fs.JoinPath(directory, file.name));
			total_size -= file.size;
		}
	}
	// this many bytes can be written before the size of the directory is checked again
	const idx_t remaining = budget - MinValue(budget, total_size);
	directory_write_allowance = NumericCast<int64_t>(MinValue(remaining, MaxValue<idx_t>(budget / 64, 1)));
}

void ExternalFileCache::DeleteObjectCacheEntries(const vector<string> &paths) {
	auto &object_cache = buffer_manager.GetDatabase().GetObjectCache();
	for (auto &path : paths) {
		object_cache.DeleteWithTypePrefix<ExternalFileCacheObjectCacheEntry>(path);
	}
}

shared_ptr<ExternalFileCache::CachedFile> ExternalFileCache::GetOrCreateCachedFile(const string &path) {
	auto &object_cache = buffer_manager.GetDatabase().GetObjectCache();
	while (true) {
		const auto current_generation = generation.load();
		if (!enable) {
			return make_shared_ptr<CachedFile>(path, current_generation, buffer_manager.GetBufferPool());
		}

		auto entry = object_cache.GetOrCreateWithTypePrefix<ExternalFileCacheObjectCacheEntry>(path, *this, path,
		                                                                                       current_generation);
		auto cached_file = entry->GetCachedFile();

		if (!enable) {
			object_cache.DeleteWithTypePrefix<ExternalFileCacheObjectCacheEntry>(path);
			return make_shared_ptr<CachedFile>(path, current_generation, buffer_manager.GetBufferPool());
		}
		if (cached_file->generation != current_generation) {
			object_cache.DeleteWithTypePrefix<ExternalFileCacheObjectCacheEntry>(path);
			continue;
		}
		return cached_file;
	}
}

void ExternalFileCache::InsertCachedFileKey(const string &path) {
	const annotated_lock_guard<annotated_mutex> guard(lock);
	cached_file_keys[path]++;
}

void ExternalFileCache::EraseCachedFileKey(const string &path) {
	const annotated_lock_guard<annotated_mutex> guard(lock);
	auto entry = cached_file_keys.find(path);
	ALWAYS_ASSERT(entry != cached_file_keys.end());
	D_ASSERT(entry->second > 0);
	if (--entry->second == 0) {
		cached_file_keys.erase(entry);
	}
}

} // namespace duckdb
