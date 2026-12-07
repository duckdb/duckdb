//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/crc.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

//===--------------------------------------------------------------------===//
// Fast CRCs from one templated engine: CRC-32/IEEE (the gzip/zlib checksum),
// CRC32C (Castagnoli) and CRC-64/NVMe - the latter two are the checksums S3's
// default integrity protection puts on every upload (x-amz-checksum-crc32c /
// x-amz-checksum-crc64nvme). The portable kernel is multi-stream slicing-by-16
// with compile-time tables; partial CRCs are merged with precomputed GF(2)
// shift matrices. Plain C++17, self-contained (includes nothing beyond
// <cstddef>/<cstdint>), so extensions (httpfs, aws) can link it as-is.
//
// API convention is zlib's: value-in/value-out with 0 as the starting value,
// so `crc = Crc32c(crc, p, n)` over consecutive chunks IS the streaming update
// API, and one-shot equals chunked by construction (init/xorout are folded in
// at the call boundaries).
//===--------------------------------------------------------------------===//

#include <cstddef>
#include <cstdint>

namespace duckdb {

//! CRC-32/IEEE (gzip, zlib; reflected polynomial 0xEDB88320). Pass 0 to start,
//! the previous return value to continue.
uint32_t Crc32Ieee(uint32_t crc, const void *data, size_t len);
//! CRC32C (Castagnoli, reflected polynomial 0x82F63B78). Pass 0 to start, the
//! previous return value to continue.
uint32_t Crc32c(uint32_t crc, const void *data, size_t len);
//! CRC-64/NVMe (reflected polynomial 0x9A6C9329AC4BC9B5, init/xorout all-ones).
//! Pass 0 to start, the previous return value to continue.
uint64_t Crc64Nvme(uint64_t crc, const void *data, size_t len);

//! CRC of concat(A, B) from crc(A), crc(B) and |B| - O(log |B|) GF(2)
//! matrix-vector products over the precomputed zero-advance matrices.
uint32_t Crc32IeeeCombine(uint32_t crc_a, uint32_t crc_b, uint64_t len_b);
uint32_t Crc32cCombine(uint32_t crc_a, uint32_t crc_b, uint64_t len_b);
uint64_t Crc64NvmeCombine(uint64_t crc_a, uint64_t crc_b, uint64_t len_b);

} // namespace duckdb
