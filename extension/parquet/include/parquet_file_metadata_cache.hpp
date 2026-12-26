//===----------------------------------------------------------------------===//
//                         DuckDB
//
// parquet_file_metadata_cache.hpp
//
//
//===----------------------------------------------------------------------===//
#pragma once

#include <string>

#include "duckdb.hpp"
#include "duckdb/storage/object_cache.hpp"
#include "parquet_geometry.hpp"
#include "parquet_types.h"
#include "duckdb/common/once_flag.hpp"
#include "duckdb/common/open_file_info.hpp"
#include "duckdb/common/optional_idx.hpp"
#include "duckdb/common/optional_ptr.hpp"
#include "duckdb/common/string.hpp"
#include "duckdb/common/typedefs.hpp"
#include "duckdb/common/types/timestamp.hpp"
#include "duckdb/common/unique_ptr.hpp"
#include "duckdb/common/vector.hpp"

namespace duckdb {
struct CachingFileHandle;
class ClientContext;
class EncryptionUtil;
class ParquetEncryptionConfig;

using duckdb_parquet::FileCryptoMetaData;

enum class ParquetCacheValidity { VALID, INVALID, UNKNOWN };

//! The Thrift file metadata together with the arena that backs all of its strings and vectors
struct ParquetMetadata {
	explicit ParquetMetadata(Allocator &allocator) : arena(allocator), file_metadata(arena) {
	}

	//! Backs all strings and vectors of the Thrift structures - declared first as it must outlive them
	ArenaAllocator arena;
	//! Parquet file metadata
	duckdb_parquet::FileMetaData file_metadata;

	idx_t GetRowGroupOffset(idx_t group_idx) const {
		CallOnce(row_group_offsets_computed, [&] {
			auto &row_groups = file_metadata.row_groups;
			row_group_offsets.resize(row_groups.size() + 1);
			idx_t offset = 0;
			for (idx_t i = 0; i < row_groups.size(); i++) {
				row_group_offsets[i] = offset;
				offset += row_groups[i].num_rows;
			}
			row_group_offsets[row_groups.size()] = offset;
		});
		D_ASSERT(group_idx < row_group_offsets.size());
		return row_group_offsets[group_idx];
	}

private:
	//! Prefix sums of row counts per row group, computed once on demand for O(1) offset lookups
	mutable OnceFlag row_group_offsets_computed;
	mutable vector<idx_t> row_group_offsets;
};

class ParquetFileMetadataCache : public ObjectCacheEntry {
public:
	ParquetFileMetadataCache(unique_ptr<ParquetMetadata> metadata, CachingFileHandle &handle,
	                         unique_ptr<GeoParquetFileMetadata> geo_metadata,
	                         unique_ptr<FileCryptoMetaData> crypto_metadata, string encryption_key_hash,
	                         idx_t footer_size);
	~ParquetFileMetadataCache() override = default;

	//! Parquet file metadata - declared before the other metadata as that is allocated from its arena
	unique_ptr<const ParquetMetadata> metadata;

	//! GeoParquet metadata
	unique_ptr<GeoParquetFileMetadata> geo_metadata;

	//! Crypto metadata
	unique_ptr<FileCryptoMetaData> crypto_metadata;
	//! SHA256 fingerprint of the footer encryption key used to decrypt the cached metadata
	//! Here we store the hash of the key to avoid key leak
	string encryption_key_hash;

	//! Parquet footer size
	idx_t footer_size;

public:
	static string ObjectType();
	string GetObjectType() override;
	optional_idx GetEstimatedCacheMemory() const override;

	bool IsEncrypted() const;
	bool CanUseMetadataStatistics(const shared_ptr<ParquetEncryptionConfig> &encryption_config,
	                              optional_ptr<const string> encryption_key_hash = nullptr) const;
	static string CreateEncryptionKeyHash(const ParquetEncryptionConfig &encryption_config,
	                                      const EncryptionUtil &encryption_util);
	bool IsValid(CachingFileHandle &new_handle) const;
	//! Return if a cache entry is valid.
	ParquetCacheValidity IsValid(const OpenFileInfo &info, ClientContext &context) const;

private:
	timestamp_t last_modified;
	string version_tag;
};

} // namespace duckdb
