//===----------------------------------------------------------------------===//
//
//                         DuckDB
//
// dbgen.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb_cpp.hpp"

#include <memory>
#include <string>
#include <vector>

namespace tpch {

using duckdb::cxx::idx_t;

struct DBGenWrapper {
	//! Gets the specified TPC-H Query number as a string
	static std::string GetQuery(int query);
	//! Gets the specified TPC-H Query number with the substitution parameters for the given scale factor
	static std::string GetQuery(int query, double sf);
	//! Returns the CSV answer of a TPC-H query
	static std::string GetAnswer(double sf, int query);
};

//! The schema of one of the eight TPC-H tables
struct TPCHTableSchema {
	const char *name;
	idx_t column_count;
	const char *const *columns;
	//! The column types as SQL type names
	const char *const *types;
};

static constexpr idx_t TPCH_TABLE_COUNT = 8;

//! The TPC-H tables, in the order dbgen creates them
const TPCHTableSchema &GetTPCHTableSchema(idx_t table);

//! A slice of the rows of a table: the rows of a table are those of its work items, in step order
struct DBGenWorkItem {
	int children;
	int step;
	//! The number of rows of the generator's driving table, e.g. orders for lineitem
	idx_t count;
};

//! How a refresh set picks the orders that RF2 deletes
enum class DBGenDeletePattern {
	//! A contiguous range of orders, as the reference dbgen -U. From set 1000 on, the keys exist in neither the base
	//! data nor the inserts.
	SPEC,
	//! Orders spread evenly over the whole base population, all but the last base orders % orders per set. Set
	//! n + base orders / orders per set repeats set n.
	SCATTERED
};

//! The highest refresh set whose inserted order keys do not collide with other order keys
static constexpr idx_t DBGEN_MAX_REFRESH_SET = 2999;

//! Splits the generation of a scale factor into work items that can be generated in parallel and in any order
class DBGenGenerator {
public:
	//! Loads the dbgen distributions unless another generator already did: they are process-wide
	DBGenGenerator(double sf, int children, int step);
	~DBGenGenerator();

	DBGenGenerator(const DBGenGenerator &) = delete;
	DBGenGenerator &operator=(const DBGenGenerator &) = delete;

	//! The work items of a table (an index into GetTPCHTableSchema), in step order
	const std::vector<DBGenWorkItem> &WorkItems(idx_t table) const;

	//! The number of orders a refresh set inserts, and deletes
	idx_t RefreshOrderCount() const;
	//! The order key of the given row of the orders a refresh set deletes, in [0, RefreshOrderCount())
	int64_t RefreshDeleteKey(idx_t refresh_set, DBGenDeletePattern pattern, idx_t row) const;

private:
	friend class DBGenScanner;
	struct State;
	std::unique_ptr<State> state;
};

//! Generates the rows of one work item of one table, chunk by chunk
class DBGenScanner {
public:
	DBGenScanner(const DBGenGenerator &generator, idx_t table, const DBGenWorkItem &item);
	//! Generates the rows a refresh set (from 1) inserts into orders or lineitem, as the reference dbgen -U
	DBGenScanner(const DBGenGenerator &generator, idx_t table, idx_t refresh_set);
	~DBGenScanner();

	DBGenScanner(const DBGenScanner &) = delete;
	DBGenScanner &operator=(const DBGenScanner &) = delete;

	//! Fills the chunk with the next rows, and returns the number of rows of the driving table they cover. Leaves the
	//! chunk empty once the work item is done.
	idx_t Fill(duckdb::cxx::DataChunk &chunk);

	struct State;

private:
	std::unique_ptr<State> state;
};

} // namespace tpch
