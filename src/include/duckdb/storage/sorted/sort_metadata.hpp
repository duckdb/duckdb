//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/storage/sorted/sort_metadata.hpp
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/optional.hpp"
#include "duckdb/common/types.hpp"
#include "duckdb/common/unordered_map.hpp"
#include "duckdb/parser/qualified_name.hpp"

namespace duckdb {
class Catalog;
class ClientContext;
class DuckTableEntry;
class TableCatalogEntry;
struct AlterInfo;
struct BoundSortKeys;

struct TableSortRule {
	hugeint_t id;
	uint64_t version = 1;
	vector<string> keys;
};

//! Keys are quoted schema paths and table names, without the catalog.
using SortRuleMap = unordered_map<string, TableSortRule>;

struct SortGroupProgress {
	hugeint_t run_id;
	row_t row_start = 0;
	idx_t row_count = 0;
	string fingerprint;
};

class SortMetadata {
public:
	static bool IsMetadataTable(const TableCatalogEntry &table);
	static void VerifyTarget(TableCatalogEntry &table);
	static optional<TableSortRule> GetRule(ClientContext &context, TableCatalogEntry &table);
	static SortRuleMap ReadRules(ClientContext &context, Catalog &catalog);
	static optional_ptr<const TableSortRule> GetRule(const SortRuleMap &rules, const TableCatalogEntry &table);
	//! Keys must be bound against the target table in the current execution.
	static TableSortRule CreateRule(ClientContext &context, DuckTableEntry &table, const BoundSortKeys &keys);
	static TableSortRule SetRule(ClientContext &context, DuckTableEntry &table, const BoundSortKeys &keys);
	static void ResetRule(ClientContext &context, DuckTableEntry &table);
	static void DropRule(ClientContext &context, TableCatalogEntry &table);
	static void VerifyAlter(ClientContext &context, TableCatalogEntry &table, const AlterInfo &info);
	static void UpdateRuleForRename(ClientContext &context, Catalog &catalog, const QualifiedName &old_name,
	                                const AlterInfo &info);
	//! vacuum_locked requires a full checkpoint's exclusive database vacuum lock.
	static vector<SortGroupProgress> ReadProgress(ClientContext &context, TableCatalogEntry &table,
	                                              const TableSortRule &rule, bool vacuum_locked = false);
	static bool WriteProgress(ClientContext &context, TableCatalogEntry &table, const TableSortRule &rule,
	                          const vector<SortGroupProgress> &groups);
};

} // namespace duckdb
