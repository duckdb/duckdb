//===----------------------------------------------------------------------===//
//                         DuckDB
//
// writer/parquet_cdc_chunker.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/common.hpp"
#include "duckdb/common/types.hpp"
#include "writer/parquet_cdc_gear_tables.hpp"

namespace duckdb {

//! Content-defined page boundaries: instead of starting a new data page only when the previous
//! one filled up, a page also ends wherever a rolling hash over the column's values says so.
//! A page's content then no longer depends on where the page before it happened to end, so
//! inserting or deleting a row only rewrites the pages it touches. For an upstream store that
//! chunks by content that is the difference between rewriting a row group and rewriting nothing.
//!
//! This is a port of parquet::internal::ContentDefinedChunker from Apache Arrow C++ (cpp/src/
//! parquet/chunker_internal.cc), kept close on purpose: same tables, same 64-bit gear hash, same mask
//! arithmetic, same eight-table run, same minimum-size window. A column written here and the same
//! column written by arrow-cpp or arrow-rs with the same sizes therefore cut between the same
//! values. Like Arrow's, the state lives for the whole file and carries over from one row group to the next.
//! The positions this produces depend on the order values arrive in, so a reproducible file needs
//! deterministic input order - an ordered copy, which means an explicit ORDER BY when the plan has no order.
//!
//! The hash is fed the column's values in Arrow's canonical form - the value's bytes, plus the two
//! bytes of its definition level when the column is nullable - so a null is content too, exactly as
//! it is there. Which types get that treatment is ParquetCdc::SupportedType in writer/parquet_cdc.hpp.
//!
//! The mask and the sizes come from ParquetCdcConfig; the mask is computed once per file and every
//! chunker of the file is given the same one.
class ParquetContentDefinedChunker {
public:
	ParquetContentDefinedChunker(uint64_t rolling_hash_mask_p, idx_t min_chunk_size_p, idx_t max_chunk_size_p)
	    : rolling_hash_mask(rolling_hash_mask_p), min_chunk_size(min_chunk_size_p), max_chunk_size(max_chunk_size_p) {
	}

	//! Arrow's ContentDefinedChunker::Impl::Roll, byte for byte: the bytes of a value count before
	//! the minimum-size gate is consulted, so a value that straddles the gate is hashed whole or
	//! not at all, exactly as it is there.
	void RollBytes(const_data_ptr_t data, idx_t len);

	//! Arrow's Roll<T>: the value's own bytes, in the machine's byte order, as they are there too.
	//! Parity therefore assumes both writers run on the same endianness, which Arrow's own
	//! implementation also does.
	template <typename T>
	void RollFixedWidth(const T &value) {
		RollBytes(const_data_ptr_cast(&value), sizeof(T));
	}

	//! Arrow's Roll(&def_level): a nullable column hashes its definition level before its value, so
	//! nulls move the hash and null density shifts boundaries.
	void RollLevel(uint16_t level) {
		RollFixedWidth(level);
	}

	//! Arrow's NeedNewChunk: a mask hit only advances the run, and the run has to survive
	//! PARQUET_CDC_NUM_GEAR_TABLES consecutive hits before a boundary is real - the part that makes
	//! a hit a boundary instead of a coincidence. After that many hits the run is reset, which is
	//! what makes pages more even than a single-mask scheme. The maximum is a hard cut, with the
	//! hash kept, and the minimum is honoured by the gate inside RollBytes.
	bool NeedNewChunk();

private:
	//! The top N bits of 64 that a hit is made of, see ParquetCdcConfig::CalculateMask
	uint64_t rolling_hash_mask;
	//! Uncompressed value bytes fed since the last cut are below this before the hash is consulted
	idx_t min_chunk_size;
	//! Uncompressed value bytes fed since the last cut force a cut at this
	idx_t max_chunk_size;
	//! The rolling hash over the bytes fed so far, see RollBytes
	uint64_t rolling_hash = 0;
	//! Uncompressed value bytes fed since the last cut
	idx_t chunk_size = 0;
	//! How many consecutive tables' hits are still owed before the next boundary lands
	uint8_t nth_run = 0;
	//! Whether the previous value hit the mask
	bool has_matched = false;
};

} // namespace duckdb
