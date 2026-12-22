//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/enums/database_modification_type.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/types.hpp"

namespace duckdb {

struct DatabaseModificationType {
public:
	static constexpr idx_t INSERT_DATA = 1ULL << 0ULL;
	static constexpr idx_t DELETE_DATA = 1ULL << 1ULL;
	static constexpr idx_t UPDATE_DATA = 1ULL << 2ULL;
	//! An ALTER TABLE that may change table storage: not renames, defaults, DROP NOT NULL or comments
	static constexpr idx_t ALTER_TABLE = 1ULL << 3ULL;
	//! Creating or replacing a table with indexes, or COPY FROM DATABASE
	static constexpr idx_t CREATE_CATALOG_ENTRY = 1ULL << 4ULL;
	//! Dropping an index or a table with indexes, or anything with CASCADE
	static constexpr idx_t DROP_CATALOG_ENTRY = 1ULL << 5ULL;
	static constexpr idx_t SEQUENCE = 1ULL << 6ULL;
	static constexpr idx_t CREATE_INDEX = 1ULL << 7ULL;
	//! What a scan records about itself in tables of its own, e.g. the rejects of a CSV scan, which creates the rejects
	//! tables when it starts and appends the rejects of a file when the file is finished. It is not the effect of the
	//! statement: a scan that stops early, below a LIMIT or abandoned by its reader, leaves what it recorded until then
	static constexpr idx_t SCAN_DIAGNOSTICS = 1ULL << 8ULL;

	constexpr DatabaseModificationType() : value(0) {
	}
	constexpr DatabaseModificationType(idx_t value) : value(value) { // NOLINT : allow implicit conversion
	}

	inline constexpr DatabaseModificationType operator|(DatabaseModificationType b) const {
		return DatabaseModificationType(value | b.value);
	}
	inline DatabaseModificationType &operator|=(DatabaseModificationType b) {
		value |= b.value;
		return *this;
	}

	bool Contains(DatabaseModificationType other) const {
		return (value & other.value) == other.value;
	}

	bool InsertData() const {
		return value & INSERT_DATA;
	}
	bool DeleteData() const {
		return value & DELETE_DATA;
	}
	bool UpdateData() const {
		return value & UPDATE_DATA;
	}
	bool AlterTable() const {
		return value & ALTER_TABLE;
	}
	bool CreateCatalogEntry() const {
		return value & CREATE_CATALOG_ENTRY;
	}
	bool DropCatalogEntry() const {
		return value & DROP_CATALOG_ENTRY;
	}
	bool Sequence() const {
		return value & SEQUENCE;
	}
	bool CreateIndex() const {
		return value & CREATE_INDEX;
	}
	bool ScanDiagnostics() const {
		return value & SCAN_DIAGNOSTICS;
	}
	//! Whether the diagnostics of a scan are all that is modified
	bool OnlyScanDiagnostics() const {
		return value == SCAN_DIAGNOSTICS;
	}

private:
	idx_t value;
};

} // namespace duckdb
