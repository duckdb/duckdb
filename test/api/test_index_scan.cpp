#include "catch.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/common/atomic.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/common/vector_operations/binary_executor.hpp"
#include "duckdb/common/vector_operations/ternary_executor.hpp"
#include "duckdb/execution/index/bound_index.hpp"
#include "duckdb/execution/index/index_lock.hpp"
#include "duckdb/execution/index/index_type.hpp"
#include "duckdb/execution/index/index_type_set.hpp"
#include "duckdb/function/scalar_function.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/parser/parsed_data/create_scalar_function_info.hpp"
#include "duckdb/storage/data_table.hpp"
#include "duckdb/storage/table/data_table_info.hpp"
#include "duckdb/storage/table/index_entry.hpp"
#include "duckdb/storage/table/scan_state.hpp"
#include "duckdb/storage/table/table_index_list.hpp"
#include "test_helpers.hpp"

#include <chrono>
#include <thread>

using namespace duckdb; // NOLINT

//! Requires that the scan key was offered, showing the offered ones if not
#define REQUIRE_OFFERED(info, scan_key)                                                                                \
	do {                                                                                                               \
		INFO((info)->Offered());                                                                                       \
		REQUIRE((info)->WasOffered(scan_key));                                                                         \
	} while (0)

namespace {

//! What the tests observe of the index type, and how they steer it
struct BucketIndexTypeInfo : public IndexTypeInfo {
	mutex lock;
	//! Every scan key offered to the index
	vector<string> offered;
	atomic<idx_t> scan_count {0};
	atomic<idx_t> declined_count {0};
	atomic<idx_t> scanned_rows {0};
	//! The row limit the index sets for its scans, if any
	atomic<idx_t> row_limit {DConstants::INVALID_INDEX};
	//! Decline a scan that would produce more rows than the row limit
	atomic<bool> estimate {false};
	atomic<idx_t> table_rows {0};
	//! Make every scan wait for a second scan of the index to start
	atomic<bool> rendezvous {false};
	atomic<idx_t> arrived {0};
	atomic<bool> timed_out {false};
	//! Make the next insert wait until it is released
	atomic<bool> hold_insert {false};
	atomic<bool> insert_waiting {false};
	atomic<bool> release_insert {false};

	bool WasOffered(const string &scan_key) {
		lock_guard<mutex> guard(lock);
		for (auto &offered_key : offered) {
			if (offered_key == scan_key) {
				return true;
			}
		}
		return false;
	}
	string Offered() {
		lock_guard<mutex> guard(lock);
		return StringUtil::Join(offered, " ");
	}
	idx_t OfferedCount() {
		lock_guard<mutex> guard(lock);
		return offered.size();
	}
	void Reset() {
		lock_guard<mutex> guard(lock);
		offered.clear();
		scan_count = 0;
		declined_count = 0;
		scanned_rows = 0;
	}
};

struct BucketEntry {
	int32_t key;
	row_t row_id;
};

//! Waits until the flag is set, for at most 20 seconds
bool WaitForFlag(const atomic<bool> &flag) {
	const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(20);
	while (!flag) {
		if (std::chrono::steady_clock::now() > deadline) {
			return false;
		}
		std::this_thread::sleep_for(std::chrono::milliseconds(1));
	}
	return true;
}

//! An index over one INTEGER key without deltas. It never holds NULL keys, and a lookup returns every row whose key
//! is in the same bucket of ten: a superset.
class BucketIndex : public BoundIndex {
public:
	static constexpr const char *TYPE_NAME = "BUCKET";

	explicit BucketIndex(CreateIndexInput &input)
	    : BoundIndex(input.name, TYPE_NAME, input.constraint_type, input.column_ids, input.table_io_manager,
	                 input.unbound_expressions, input.db),
	      info(input.index_info) {
		if (logical_types.size() != 1 || logical_types[0] != LogicalType::INTEGER) {
			throw InvalidInputException("BUCKET indexes need one INTEGER key");
		}
	}

	vector<BucketEntry> entries;
	shared_ptr<IndexTypeInfo> info;

public:
	static unique_ptr<BoundIndex> Create(CreateIndexInput &input) {
		return make_uniq<BucketIndex>(input);
	}

	ErrorData Append(IndexLock &l, DataChunk &chunk, Vector &row_ids) override {
		l.AssertHeld(*this);
		DataChunk keys;
		InitializeExpressionChunk(keys, chunk.size());
		ExecuteExpressions(chunk, keys);
		return Insert(l, keys, row_ids);
	}

	ErrorData Insert(IndexLock &l, DataChunk &keys, Vector &row_ids) override {
		l.AssertHeld(*this);
		if (info) {
			auto &type_info = info->Cast<BucketIndexTypeInfo>();
			if (type_info.hold_insert.exchange(false)) {
				type_info.insert_waiting = true;
				WaitForFlag(type_info.release_insert);
			}
		}
		auto key_values = keys.data[0].Values<int32_t>();
		auto row_id_values = row_ids.Values<row_t>();
		for (idx_t i = 0; i < keys.size(); i++) {
			if (!key_values[i].IsValid()) {
				continue;
			}
			entries.push_back({key_values[i].GetValue(), row_id_values[i].GetValue()});
		}
		return ErrorData();
	}

	idx_t TryDelete(IndexLock &l, DataChunk &chunk, Vector &row_ids, optional_ptr<SelectionVector> deleted_sel,
	                optional_ptr<SelectionVector>) override {
		l.AssertHeld(*this);
		auto row_id_values = row_ids.Values<row_t>();
		for (idx_t i = 0; i < chunk.size(); i++) {
			const auto row_id = row_id_values[i].GetValue();
			for (idx_t k = 0; k < entries.size(); k++) {
				if (entries[k].row_id == row_id) {
					entries.erase_at(k);
					break;
				}
			}
			if (deleted_sel) {
				deleted_sel->set_index(i, i);
			}
		}
		return chunk.size();
	}

	void ResetStorage(IndexLock &l) override {
		l.AssertHeld(*this);
		entries.clear();
	}
	idx_t GetInMemorySize(IndexLock &l) const override {
		l.AssertHeld(*this);
		return entries.size() * sizeof(BucketEntry);
	}
	bool MergeIndexes(IndexLock &, BoundIndex &) override {
		throw NotImplementedException("BUCKET indexes cannot be merged");
	}
	string GetConstraintViolationMessage(VerifyExistenceType, idx_t, DataChunk &) const override {
		throw NotImplementedException("BUCKET indexes do not support constraints");
	}
	void Vacuum(IndexLock &) override {
	}
	void Verify(IndexLock &) override {
	}
	void VerifyAllocations(IndexLock &) override {
	}
	void VerifyBuffers(IndexLock &) override {
	}
	string ToString(IndexLock &, bool) override {
		return string();
	}
};

//! The filter strategies of the index type
enum BucketStrategy : idx_t {
	//! key = constant
	BUCKET_EQUAL = 1,
	//! bucket_equal(constant, key)
	BUCKET_EQUAL_FLIPPED = 2,
	//! key > constant: not used to narrow the scan
	BUCKET_GREATER = 3,
	//! bucket_between(key, constant, constant)
	BUCKET_BETWEEN = 4,
	//! key IN (constants)
	BUCKET_IN = 5,
	//! key < constant: declared, but a scan with nothing else is declined
	BUCKET_LESS = 6,
	//! key >= constant and key <= constant: not used to narrow the scan
	BUCKET_GREATER_EQUAL = 7,
	BUCKET_LESS_EQUAL = 8,
	//! declared for __between, which never arrives
	BUCKET_NEVER = 9,
	// strategies the index has no lookup for: it scans every row
	BUCKET_OTHER_SCHEMA = 20,
	BUCKET_INTEGER = 21,
	BUCKET_FLAG = 22,
	BUCKET_UNARY = 23
};

struct BucketScanState : public IndexScanState {
	//! Scan the rows with a key in one of these ranges of buckets, or every row if there is none
	vector<std::pair<int32_t, int32_t>> buckets;
	idx_t offset = 0;
	bool started = false;

	bool Matches(const BucketEntry &entry) const {
		if (buckets.empty()) {
			return true;
		}
		for (auto &range : buckets) {
			if (entry.key / 10 >= range.first && entry.key / 10 <= range.second) {
				return true;
			}
		}
		return false;
	}
};

string ScanKeyToString(const IndexScanKey &scan_key) {
	vector<string> arguments;
	for (auto &argument : scan_key.arguments) {
		arguments.push_back(argument.ToString());
	}
	return StringUtil::Format("#%llu:%llu(%s)%s", scan_key.key_index, scan_key.strategy_id,
	                          StringUtil::Join(arguments, ", "), scan_key.optional ? " optional" : "");
}

bool IsInteger(const Value &value) {
	return !value.IsNull() && value.type() == LogicalType::INTEGER;
}

//! The scan for the first scan key that narrows it, or nullptr if the index declines the scan keys
unique_ptr<BucketScanState> CreateScanState(const vector<IndexScanKey> &scan_keys) {
	auto state = make_uniq<BucketScanState>();
	bool only_less = true;
	for (auto &scan_key : scan_keys) {
		only_less = only_less && scan_key.strategy_id == BUCKET_LESS;
		auto &arguments = scan_key.arguments;
		switch (scan_key.strategy_id) {
		case BUCKET_EQUAL:
		case BUCKET_EQUAL_FLIPPED: {
			if (arguments.size() != 1 || !IsInteger(arguments[0])) {
				break;
			}
			const auto bucket = arguments[0].GetValue<int32_t>() / 10;
			state->buckets.emplace_back(bucket, bucket);
			return state;
		}
		case BUCKET_BETWEEN:
			if (arguments.size() != 2 || !IsInteger(arguments[0]) || !IsInteger(arguments[1])) {
				break;
			}
			state->buckets.emplace_back(arguments[0].GetValue<int32_t>() / 10, arguments[1].GetValue<int32_t>() / 10);
			return state;
		case BUCKET_IN: {
			if (arguments.size() != 1 || arguments[0].type() != LogicalType::LIST(LogicalType::INTEGER) ||
			    arguments[0].IsNull()) {
				break;
			}
			for (auto &element : ListValue::GetChildren(arguments[0])) {
				if (!IsInteger(element)) {
					continue;
				}
				const auto bucket = element.GetValue<int32_t>() / 10;
				state->buckets.emplace_back(bucket, bucket);
			}
			if (state->buckets.empty()) {
				break;
			}
			return state;
		}
		default:
			break;
		}
	}
	if (only_less) {
		return nullptr;
	}
	// without a lookup the scan returns every row, which answers any filter
	return state;
}

unique_ptr<IndexScanState> BucketScanInit(IndexScanInitInput &input) {
	auto &info = input.index_info->Cast<BucketIndexTypeInfo>();
	{
		lock_guard<mutex> guard(info.lock);
		for (auto &scan_key : input.scan_keys) {
			info.offered.push_back(ScanKeyToString(scan_key));
		}
	}
	info.table_rows = input.table_rows;
	auto state = CreateScanState(input.scan_keys);
	if (!state) {
		info.declined_count++;
		return nullptr;
	}
	const idx_t row_limit = info.row_limit;
	if (info.estimate) {
		// decline a scan that would produce more rows than the limit
		idx_t estimated_rows = 0;
		for (auto &entry : input.index.Cast<BucketIndex>().entries) {
			estimated_rows += state->Matches(entry) ? 1 : 0;
		}
		if (estimated_rows > row_limit) {
			info.declined_count++;
			return nullptr;
		}
	}
	if (row_limit != DConstants::INVALID_INDEX) {
		input.row_limit = row_limit;
	}
	info.scan_count++;
	return std::move(state);
}

//! Waits until another scan of the index has started as well
void Rendezvous(BucketIndexTypeInfo &info) {
	info.arrived++;
	const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(20);
	while (info.arrived < 2) {
		if (std::chrono::steady_clock::now() > deadline) {
			info.timed_out = true;
			return;
		}
		std::this_thread::sleep_for(std::chrono::milliseconds(1));
	}
}

idx_t BucketScan(IndexScanInput &input, Vector &row_ids) {
	auto &info = input.index_info->Cast<BucketIndexTypeInfo>();
	auto &state = input.state.Cast<BucketScanState>();
	auto &entries = input.index.Cast<BucketIndex>().entries;
	if (!state.started && info.rendezvous) {
		Rendezvous(info);
	}
	state.started = true;

	row_t matches[STANDARD_VECTOR_SIZE];
	idx_t count = 0;
	while (state.offset < entries.size() && count < STANDARD_VECTOR_SIZE) {
		auto &entry = entries[state.offset++];
		if (state.Matches(entry)) {
			matches[count++] = entry.row_id;
		}
	}
	auto writer = FlatVector::Writer<row_t>(row_ids, count);
	for (idx_t i = 0; i < count; i++) {
		writer.WriteValue(matches[i]);
	}
	info.scanned_rows += count;
	return count;
}

//! The bucket index type, without filter strategies
IndexType MakeBucketIndexType(shared_ptr<BucketIndexTypeInfo> info) {
	IndexType index_type;
	index_type.name = BucketIndex::TYPE_NAME;
	index_type.create_instance = BucketIndex::Create;
	index_type.scan_init = BucketScanInit;
	index_type.scan = BucketScan;
	index_type.index_info = std::move(info);
	return index_type;
}

shared_ptr<BucketIndexTypeInfo> RegisterBucketIndexType(DuckDB &db) {
	auto info = make_shared_ptr<BucketIndexTypeInfo>();
	auto index_type = MakeBucketIndexType(info);
	index_type.AddFilterStrategy("=", 0, BUCKET_EQUAL);
	index_type.AddFilterStrategy("bucket_equal", 0, BUCKET_EQUAL);
	index_type.AddFilterStrategy("bucket_equal", 1, BUCKET_EQUAL_FLIPPED);
	index_type.AddFilterStrategy("IS NOT DISTINCT FROM", 0, BUCKET_EQUAL);
	index_type.AddFilterStrategy(">", 0, BUCKET_GREATER);
	index_type.AddFilterStrategy("bucket_between", 0, BUCKET_BETWEEN);
	index_type.AddFilterStrategy(">=", 0, BUCKET_GREATER_EQUAL);
	index_type.AddFilterStrategy("<=", 0, BUCKET_LESS_EQUAL);
	index_type.AddFilterStrategy("__between", 0, BUCKET_NEVER);
	index_type.AddFilterStrategy("list_contains", 1, BUCKET_IN);
	index_type.AddFilterStrategy("<", 0, BUCKET_LESS);
	DBConfig::GetConfig(*db.instance).GetIndexTypes().RegisterIndexType(index_type);
	return info;
}

void BucketEqual(DataChunk &args, ExpressionState &, Vector &result) {
	BinaryExecutor::Execute<int32_t, int32_t, bool>(args.data[0], args.data[1], result,
	                                                [](int32_t left, int32_t right) { return left == right; });
}

void BucketBetween(DataChunk &args, ExpressionState &, Vector &result) {
	TernaryExecutor::Execute<int32_t, int32_t, int32_t, bool>(
	    args.data[0], args.data[1], args.data[2], result,
	    [](int32_t input, int32_t lower, int32_t upper) { return input >= lower && input <= upper; });
}

void BucketEqualShifted(DataChunk &args, ExpressionState &, Vector &result) {
	BinaryExecutor::Execute<int32_t, int32_t, bool>(args.data[0], args.data[1], result,
	                                                [](int32_t left, int32_t right) { return left == right + 10; });
}

void BucketAlwaysTrue(DataChunk &args, ExpressionState &, Vector &result) {
	BinaryExecutor::Execute<int32_t, int32_t, bool>(args.data[0], args.data[1], result,
	                                                [](int32_t, int32_t) { return true; });
}

void BucketFlag(DataChunk &args, ExpressionState &, Vector &result) {
	BinaryExecutor::Execute<int32_t, bool, bool>(args.data[0], args.data[1], result,
	                                             [](int32_t, bool flag) { return flag; });
}

//! Registers a scalar function in a schema of the system catalog, as a further overload if the function exists
void RegisterFunction(Connection &con, const ScalarFunction &function, const char *schema = DEFAULT_SCHEMA) {
	CreateScalarFunctionInfo info(function);
	info.SetQualifiedName(QualifiedName(info.GetQualifiedName().Catalog(), Identifier(schema), function.GetName()));
	info.on_conflict = OnCreateConflict::ALTER_ON_CONFLICT;
	con.context->RunFunctionInTransaction(
	    [&]() { Catalog::GetSystemCatalog(*con.context).CreateFunction(*con.context, info); });
}

//! Registers bucket_equal(a, b) and bucket_between(input, lower, upper)
void RegisterBucketFunctions(Connection &con) {
	const auto integer = LogicalType::INTEGER;
	RegisterFunction(con, ScalarFunction("bucket_equal", {integer, integer}, LogicalType::BOOLEAN, BucketEqual));
	RegisterFunction(
	    con, ScalarFunction("bucket_between", {integer, integer, integer}, LogicalType::BOOLEAN, BucketBetween));
}

bool IsIndexScan(Connection &con, const string &query) {
	auto result = con.Query("EXPLAIN ANALYZE " + query);
	REQUIRE_NO_FAIL(*result);
	return result->ToString().find("Index Scan") != string::npos;
}

//! 1000 rows with keys 0..999 and 10 rows with a NULL key
void CreateTable(Connection &con) {
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE tbl (k INTEGER, v INTEGER)"));
	REQUIRE_NO_FAIL(con.Query("INSERT INTO tbl SELECT i, i * 2 FROM range(1000) t(i)"));
	REQUIRE_NO_FAIL(con.Query("INSERT INTO tbl SELECT NULL, -1 FROM range(10)"));
	REQUIRE_NO_FAIL(con.Query("CREATE INDEX idx ON tbl USING BUCKET (k)"));
}

} // namespace

TEST_CASE("Index scan callbacks and filter strategies must fit together", "[index_scan]") {
	DuckDB db(nullptr);
	auto &index_types = DBConfig::GetConfig(*db.instance).GetIndexTypes();
	IndexType index_type;
	index_type.name = "INCOMPLETE";
	index_type.create_instance = BucketIndex::Create;

	// both scan callbacks or none
	index_type.scan_init = BucketScanInit;
	REQUIRE_THROWS(index_types.RegisterIndexType(index_type));
	index_type.scan_init = nullptr;
	index_type.scan = BucketScan;
	REQUIRE_THROWS(index_types.RegisterIndexType(index_type));

	// filter strategies only with them
	index_type.scan = nullptr;
	index_type.AddFilterStrategy("=", 0, BUCKET_EQUAL);
	REQUIRE_THROWS(index_types.RegisterIndexType(index_type));

	// a function is declared once per key position and argument types
	REQUIRE_THROWS_WITH(index_type.AddFilterStrategy("=", 0, BUCKET_EQUAL_FLIPPED),
	                    Catch::Contains("already has a filter strategy"));
	REQUIRE_NOTHROW(index_type.AddFilterStrategy("=", 1, BUCKET_EQUAL_FLIPPED));
	IndexFilterStrategy strategy;
	strategy.function_name = "=";
	strategy.strategy_id = BUCKET_INTEGER;
	strategy.argument_types = {LogicalType::INTEGER, LogicalType::INTEGER};
	REQUIRE_NOTHROW(index_type.AddFilterStrategy(strategy));
	REQUIRE_THROWS_WITH(index_type.AddFilterStrategy(strategy), Catch::Contains("already has a filter strategy"));
	strategy.function_schema = "pg_catalog";
	REQUIRE_NOTHROW(index_type.AddFilterStrategy(strategy));
	REQUIRE(index_type.filter_strategies.size() == 4);
	REQUIRE(index_type.filter_strategies[0].function_schema == DEFAULT_SCHEMA);
	REQUIRE(index_type.filter_strategies[0].argument_types.empty());

	// a strategy names its function, and has its key among the argument types
	strategy.key_argument = 2;
	REQUIRE_THROWS_WITH(index_type.AddFilterStrategy(strategy), Catch::Contains("argument types"));
	strategy.key_argument = 0;
	strategy.function_schema = "";
	REQUIRE_THROWS_WITH(index_type.AddFilterStrategy(strategy), Catch::Contains("has no schema"));
	REQUIRE_THROWS_WITH(index_type.AddFilterStrategy("", 0, BUCKET_EQUAL), Catch::Contains("has no function name"));
	REQUIRE(index_type.filter_strategies.size() == 4);
	index_type.scan_init = BucketScanInit;
	index_type.scan = BucketScan;
	REQUIRE_NOTHROW(index_types.RegisterIndexType(index_type));
}

TEST_CASE("Index scan rechecks the rows of a superset scan", "[index_scan]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto info = RegisterBucketIndexType(db);
	CreateTable(con);

	auto result = con.Query("SELECT k, v FROM tbl WHERE k = 42");
	REQUIRE(CHECK_COLUMN(result, 0, {42}));
	REQUIRE(CHECK_COLUMN(result, 1, {84}));
	REQUIRE(info->scan_count == 1);
	REQUIRE(info->scanned_rows == 10);
	REQUIRE_OFFERED(info, "#0:1(42)");
	REQUIRE(IsIndexScan(con, "SELECT k, v FROM tbl WHERE k = 42"));

	// the other filters apply to the fetched rows as well
	result = con.Query("SELECT k FROM tbl WHERE k = 42 AND v = 0");
	REQUIRE(CHECK_COLUMN(result, 0, {}));

	// rows of the transaction itself are not in the index
	REQUIRE_NO_FAIL(con.Query("BEGIN"));
	REQUIRE_NO_FAIL(con.Query("INSERT INTO tbl VALUES (42, 1), (43, 2)"));
	result = con.Query("SELECT v FROM tbl WHERE k = 42 ORDER BY v");
	REQUIRE(CHECK_COLUMN(result, 0, {1, 84}));
	REQUIRE_NO_FAIL(con.Query("ROLLBACK"));

	// an index that does not use the scan key returns every row
	info->Reset();
	result = con.Query("SELECT k FROM tbl WHERE k > 997");
	REQUIRE(CHECK_COLUMN(result, 0, {998, 999}));
	REQUIRE(info->scanned_rows == 1000);
	REQUIRE(IsIndexScan(con, "SELECT k FROM tbl WHERE k > 997"));
}

TEST_CASE("Index scan falls back to a table scan above the row limit of the index", "[index_scan]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto info = RegisterBucketIndexType(db);
	CreateTable(con);

	// without a limit the index answers however many rows match: the limits of ART are not those of the scan
	REQUIRE_NO_FAIL(con.Query("SET index_scan_percentage = 0"));
	REQUIRE_NO_FAIL(con.Query("SET index_scan_max_count = 1"));
	info->Reset();
	auto result = con.Query("SELECT count(*) FROM tbl WHERE k > 0");
	REQUIRE(CHECK_COLUMN(result, 0, {999}));
	REQUIRE(info->scan_count == 1);
	REQUIRE(info->scanned_rows == 1000);
	REQUIRE(IsIndexScan(con, "SELECT count(*) FROM tbl WHERE k > 0"));

	info->row_limit = 10;
	REQUIRE(IsIndexScan(con, "SELECT k FROM tbl WHERE k = 42"));

	// the bucket has ten rows
	info->row_limit = 9;
	info->Reset();
	result = con.Query("SELECT k FROM tbl WHERE k = 42");
	REQUIRE(CHECK_COLUMN(result, 0, {42}));
	REQUIRE(info->scan_count == 1);
	REQUIRE(!IsIndexScan(con, "SELECT k FROM tbl WHERE k = 42"));

	// an index that expects more rows than its limit declines without scanning
	info->estimate = true;
	info->Reset();
	result = con.Query("SELECT k FROM tbl WHERE k = 42");
	REQUIRE(CHECK_COLUMN(result, 0, {42}));
	REQUIRE(info->declined_count == 1);
	REQUIRE(info->scan_count == 0);
	REQUIRE(info->scanned_rows == 0);
	REQUIRE(info->table_rows == 1010);
	info->row_limit = 10;
	REQUIRE(IsIndexScan(con, "SELECT k FROM tbl WHERE k = 42"));
}

TEST_CASE("Index scan is only offered predicates a NULL key cannot satisfy", "[index_scan]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto info = RegisterBucketIndexType(db);
	CreateTable(con);

	auto result = con.Query("SELECT count(*) FROM tbl WHERE k IS NULL");
	REQUIRE(CHECK_COLUMN(result, 0, {10}));
	result = con.Query("SELECT count(*) FROM tbl WHERE k IS DISTINCT FROM 42");
	REQUIRE(CHECK_COLUMN(result, 0, {1009}));
	result = con.Query("SELECT count(*) FROM tbl WHERE k = 42 OR k IS NULL");
	REQUIRE(CHECK_COLUMN(result, 0, {11}));
	result = con.Query("SELECT count(*) FROM tbl WHERE coalesce(k, 42) = 42");
	REQUIRE(CHECK_COLUMN(result, 0, {11}));
	REQUIRE(info->OfferedCount() == 0);
	REQUIRE(info->scan_count == 0);
	REQUIRE(!IsIndexScan(con, "SELECT count(*) FROM tbl WHERE k IS NULL"));

	// filters that do not propagate NULL but still reject it are offered
	result = con.Query("SELECT count(*) FROM tbl WHERE k IS NOT DISTINCT FROM 42");
	REQUIRE(CHECK_COLUMN(result, 0, {1}));
	REQUIRE(info->scan_count == 1);
	REQUIRE_OFFERED(info, "#0:1(42)");
	result = con.Query("SELECT count(*) FROM tbl WHERE k IN (42, 43, 500)");
	REQUIRE(CHECK_COLUMN(result, 0, {3}));
	REQUIRE(info->scan_count == 2);
	REQUIRE_OFFERED(info, "#0:5([42, 43, 500]) optional");
}

TEST_CASE("Index scan keys follow the filter strategies of the index type", "[index_scan]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto info = RegisterBucketIndexType(db);
	CreateTable(con);
	// keep the filters as they are written
	REQUIRE_NO_FAIL(con.Query("SET disabled_optimizers = 'expression_rewriter'"));

	// the position of the key selects the strategy
	RegisterBucketFunctions(con);
	auto result = con.Query("SELECT v FROM tbl WHERE bucket_equal(k, 42)");
	REQUIRE(CHECK_COLUMN(result, 0, {84}));
	REQUIRE_OFFERED(info, "#0:1(42)");
	REQUIRE(info->scanned_rows == 10);
	info->Reset();
	result = con.Query("SELECT v FROM tbl WHERE bucket_equal(42, k)");
	REQUIRE(CHECK_COLUMN(result, 0, {84}));
	REQUIRE_OFFERED(info, "#0:2(42)");
	REQUIRE(info->scanned_rows == 10);
	// neither argument is a constant
	info->Reset();
	result = con.Query("SELECT count(*) FROM tbl WHERE bucket_equal(k, k)");
	REQUIRE(CHECK_COLUMN(result, 0, {1000}));
	REQUIRE(info->OfferedCount() == 0);

	// the arguments other than the key, in order
	info->Reset();
	result = con.Query("SELECT count(*) FROM tbl WHERE bucket_between(k, 38, 45)");
	REQUIRE(CHECK_COLUMN(result, 0, {8}));
	REQUIRE_OFFERED(info, "#0:4(38, 45)");
	REQUIRE(info->scanned_rows == 20);

	// a BETWEEN is its two comparisons, never __between
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE expr_tbl (k INTEGER)"));
	REQUIRE_NO_FAIL(con.Query("INSERT INTO expr_tbl SELECT i FROM range(1000) t(i)"));
	REQUIRE_NO_FAIL(con.Query("CREATE INDEX expr_idx ON expr_tbl USING BUCKET ((abs(k)))"));
	info->Reset();
	result = con.Query("SELECT count(*) FROM expr_tbl WHERE abs(k) BETWEEN 38 AND 45");
	REQUIRE(CHECK_COLUMN(result, 0, {8}));
	REQUIRE_OFFERED(info, "#0:7(38)");
	REQUIRE_OFFERED(info, "#0:8(45)");
	REQUIRE(info->OfferedCount() == 2);
	info->Reset();
	result = con.Query("SELECT count(*) FROM expr_tbl WHERE abs(k) > 38 AND abs(k) < 45");
	REQUIRE(CHECK_COLUMN(result, 0, {6}));
	REQUIRE_OFFERED(info, "#0:3(38)");
	REQUIRE_OFFERED(info, "#0:6(45)");
	REQUIRE(info->OfferedCount() == 2);
	info->Reset();
	result = con.Query("SELECT count(*) FROM expr_tbl WHERE abs(k) >= 38 AND abs(k) < 45");
	REQUIRE(CHECK_COLUMN(result, 0, {7}));
	REQUIRE_OFFERED(info, "#0:7(38)");
	REQUIRE_OFFERED(info, "#0:6(45)");
	REQUIRE(info->OfferedCount() == 2);

	// an IN list and a call of list_contains are the same strategy
	info->Reset();
	result = con.Query("SELECT count(*) FROM tbl WHERE k IN (42, NULL, 500)");
	REQUIRE(CHECK_COLUMN(result, 0, {2}));
	REQUIRE_OFFERED(info, "#0:5([42, 500])");
	REQUIRE(info->scanned_rows == 20);
	info->Reset();
	result = con.Query("SELECT count(*) FROM tbl WHERE list_contains([42, 500], k)");
	REQUIRE(CHECK_COLUMN(result, 0, {2}));
	REQUIRE_OFFERED(info, "#0:5([42, 500])");
	REQUIRE(info->scanned_rows == 20);

	// a macro is the functions of its body
	REQUIRE_NO_FAIL(con.Query("CREATE MACRO is_key(a, b) AS a = b"));
	info->Reset();
	result = con.Query("SELECT v FROM tbl WHERE is_key(k, 42)");
	REQUIRE(CHECK_COLUMN(result, 0, {84}));
	REQUIRE_OFFERED(info, "#0:1(42)");

	// every matching filter is a scan key
	info->Reset();
	result = con.Query("SELECT count(*) FROM tbl WHERE k > 40 AND k < 45 AND k % 2 = 0");
	REQUIRE(CHECK_COLUMN(result, 0, {2}));
	REQUIRE(info->OfferedCount() == 2);
	REQUIRE_OFFERED(info, "#0:3(40)");
	REQUIRE_OFFERED(info, "#0:6(45)");
	REQUIRE(info->scan_count == 1);

	// no scan without a matching filter
	info->Reset();
	result = con.Query("SELECT count(*) FROM tbl WHERE k % 2 = 0 AND k != 4 AND k IS NOT NULL");
	REQUIRE(CHECK_COLUMN(result, 0, {499}));
	REQUIRE(info->OfferedCount() == 0);
	REQUIRE(info->scan_count == 0);

	// the index declines scan keys it has a strategy for
	info->Reset();
	result = con.Query("SELECT count(*) FROM tbl WHERE k < 5");
	REQUIRE(CHECK_COLUMN(result, 0, {5}));
	REQUIRE_OFFERED(info, "#0:6(5)");
	REQUIRE(info->declined_count == 1);
	REQUIRE(info->scan_count == 0);
	REQUIRE(!IsIndexScan(con, "SELECT count(*) FROM tbl WHERE k < 5"));
}

TEST_CASE("Index scan tells functions of the same name apart", "[index_scan]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto info = RegisterBucketIndexType(db);
	CreateTable(con);
	const auto integer = LogicalType::INTEGER;

	// a function of the same name in another schema is another function
	RegisterBucketFunctions(con);
	RegisterFunction(con, ScalarFunction("bucket_equal", {integer, integer}, LogicalType::BOOLEAN, BucketEqualShifted),
	                 "pg_catalog");
	auto result = con.Query("SELECT v FROM tbl WHERE main.bucket_equal(k, 42)");
	REQUIRE(CHECK_COLUMN(result, 0, {84}));
	REQUIRE_OFFERED(info, "#0:1(42)");
	info->Reset();
	result = con.Query("SELECT v FROM tbl WHERE pg_catalog.bucket_equal(k, 32)");
	REQUIRE(CHECK_COLUMN(result, 0, {84}));
	REQUIRE(info->OfferedCount() == 0);

	// a call of the built-in comparison by its name is the comparison
	info->Reset();
	result = con.Query("SELECT v FROM tbl WHERE \"=\"(k, 42)");
	REQUIRE(CHECK_COLUMN(result, 0, {84}));
	REQUIRE_OFFERED(info, "#0:1(42)");

	// a function that has the name of a comparison is not
	RegisterFunction(con, ScalarFunction("=", {integer, integer}, LogicalType::BOOLEAN, BucketAlwaysTrue));
	info->Reset();
	result = con.Query("SELECT count(*) FROM tbl WHERE \"=\"(k, 42)");
	REQUIRE(CHECK_COLUMN(result, 0, {1000}));
	REQUIRE(info->OfferedCount() == 0);
	result = con.Query("SELECT v FROM tbl WHERE k = 42");
	REQUIRE(CHECK_COLUMN(result, 0, {84}));
	REQUIRE_OFFERED(info, "#0:1(42)");

	// neither for the ART
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE art_tbl (k INTEGER)"));
	REQUIRE_NO_FAIL(con.Query("INSERT INTO art_tbl VALUES (1), (42)"));
	REQUIRE_NO_FAIL(con.Query("CREATE INDEX art_idx ON art_tbl (k)"));
	result = con.Query("SELECT k FROM art_tbl WHERE \"=\"(k, 42) ORDER BY k");
	REQUIRE(CHECK_COLUMN(result, 0, {1, 42}));
	result = con.Query("SELECT k FROM art_tbl WHERE k = 42");
	REQUIRE(CHECK_COLUMN(result, 0, {42}));
}

TEST_CASE("Index scan matches the schema and the argument types of a filter strategy", "[index_scan]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto info = make_shared_ptr<BucketIndexTypeInfo>();
	auto index_type = MakeBucketIndexType(info);
	const auto integer = LogicalType::INTEGER;

	IndexFilterStrategy other_schema;
	other_schema.function_schema = "PG_CATALOG";
	other_schema.function_name = "bucket_equal";
	other_schema.strategy_id = BUCKET_OTHER_SCHEMA;
	index_type.AddFilterStrategy(other_schema);
	// the number of argument types is the number of arguments
	IndexFilterStrategy unary;
	unary.function_name = "bucket_probe";
	unary.strategy_id = BUCKET_UNARY;
	unary.argument_types = {integer};
	index_type.AddFilterStrategy(unary);
	IndexFilterStrategy typed;
	typed.function_name = "bucket_probe";
	typed.strategy_id = BUCKET_INTEGER;
	typed.argument_types = {integer, integer};
	index_type.AddFilterStrategy(typed);
	// ANY is an argument of any type
	IndexFilterStrategy flag;
	flag.function_name = "bucket_probe";
	flag.strategy_id = BUCKET_FLAG;
	flag.argument_types = {LogicalType::ANY, LogicalType::BOOLEAN};
	index_type.AddFilterStrategy(flag);
	// without argument types every overload matches
	index_type.AddFilterStrategy("bucket_any", 0, BUCKET_GREATER);
	// the comparison of two keys of another type
	IndexFilterStrategy bigint_equal;
	bigint_equal.function_name = "=";
	bigint_equal.strategy_id = BUCKET_NEVER;
	bigint_equal.argument_types = {LogicalType::BIGINT, LogicalType::BIGINT};
	index_type.AddFilterStrategy(bigint_equal);
	index_type.AddFilterStrategy("=", 0, BUCKET_EQUAL);
	DBConfig::GetConfig(*db.instance).GetIndexTypes().RegisterIndexType(index_type);
	CreateTable(con);

	RegisterBucketFunctions(con);
	RegisterFunction(con, ScalarFunction("bucket_equal", {integer, integer}, LogicalType::BOOLEAN, BucketEqualShifted),
	                 "pg_catalog");
	for (auto name : {"bucket_probe", "bucket_any"}) {
		RegisterFunction(con, ScalarFunction(name, {integer, integer}, LogicalType::BOOLEAN, BucketEqual));
		RegisterFunction(con, ScalarFunction(name, {integer, LogicalType::BOOLEAN}, LogicalType::BOOLEAN, BucketFlag));
	}

	// the function in the schema of the strategy, not the one in main
	auto result = con.Query("SELECT v FROM tbl WHERE pg_catalog.bucket_equal(k, 32)");
	REQUIRE(CHECK_COLUMN(result, 0, {84}));
	REQUIRE_OFFERED(info, "#0:20(32)");
	info->Reset();
	result = con.Query("SELECT v FROM tbl WHERE bucket_equal(k, 42)");
	REQUIRE(CHECK_COLUMN(result, 0, {84}));
	REQUIRE(info->OfferedCount() == 0);

	// each overload matches the strategy with its argument types
	result = con.Query("SELECT v FROM tbl WHERE bucket_probe(k, 42)");
	REQUIRE(CHECK_COLUMN(result, 0, {84}));
	REQUIRE_OFFERED(info, "#0:21(42)");
	REQUIRE(info->OfferedCount() == 1);
	info->Reset();
	result = con.Query("SELECT count(*) FROM tbl WHERE bucket_probe(k, true)");
	REQUIRE(CHECK_COLUMN(result, 0, {1000}));
	REQUIRE_OFFERED(info, "#0:22(true)");
	REQUIRE(info->OfferedCount() == 1);

	info->Reset();
	result = con.Query("SELECT v FROM tbl WHERE bucket_any(k, 42)");
	REQUIRE(CHECK_COLUMN(result, 0, {84}));
	REQUIRE_OFFERED(info, "#0:3(42)");
	info->Reset();
	result = con.Query("SELECT count(*) FROM tbl WHERE bucket_any(k, true)");
	REQUIRE(CHECK_COLUMN(result, 0, {1000}));
	REQUIRE_OFFERED(info, "#0:3(true)");

	// the arguments of a comparison have the type they are compared as
	info->Reset();
	result = con.Query("SELECT v FROM tbl WHERE k = 42");
	REQUIRE(CHECK_COLUMN(result, 0, {84}));
	REQUIRE_OFFERED(info, "#0:1(42)");
	REQUIRE(info->OfferedCount() == 1);
}

TEST_CASE("Index scan over a struct field and an expression", "[index_scan]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto info = RegisterBucketIndexType(db);
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE tbl (id INTEGER, s STRUCT(a INTEGER, b VARCHAR))"));
	REQUIRE_NO_FAIL(con.Query("INSERT INTO tbl SELECT i, {'a': i, 'b': 'row' || i} FROM range(1000) t(i)"));
	REQUIRE_NO_FAIL(con.Query("INSERT INTO tbl VALUES (-1, NULL), (-2, {'a': NULL, 'b': 'null'})"));
	REQUIRE_NO_FAIL(con.Query("CREATE INDEX idx ON tbl USING BUCKET ((s.a))"));

	// the scan reads only the fields
	auto result = con.Query("SELECT s.b FROM tbl WHERE s.a = 42");
	REQUIRE(CHECK_COLUMN(result, 0, {"row42"}));
	REQUIRE(info->scan_count == 1);
	REQUIRE_OFFERED(info, "#0:1(42)");
	REQUIRE(IsIndexScan(con, "SELECT s.b FROM tbl WHERE s.a = 42"));

	// the scan reads the whole struct
	info->Reset();
	result = con.Query("SELECT id, s FROM tbl WHERE s.a = 42");
	REQUIRE(CHECK_COLUMN(result, 0, {42}));
	REQUIRE(info->scan_count == 1);
	REQUIRE_OFFERED(info, "#0:1(42)");

	// another field is not a key
	info->Reset();
	result = con.Query("SELECT id FROM tbl WHERE s.b = 'row42'");
	REQUIRE(CHECK_COLUMN(result, 0, {42}));
	REQUIRE(info->scan_count == 0);

	// an expression index
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE expr_tbl (k INTEGER)"));
	REQUIRE_NO_FAIL(con.Query("INSERT INTO expr_tbl SELECT i FROM range(1000) t(i)"));
	REQUIRE_NO_FAIL(con.Query("CREATE INDEX expr_idx ON expr_tbl USING BUCKET ((abs(k)))"));
	info->Reset();
	result = con.Query("SELECT k FROM expr_tbl WHERE abs(k) = 42");
	REQUIRE(CHECK_COLUMN(result, 0, {42}));
	REQUIRE(info->scan_count == 1);
	REQUIRE_OFFERED(info, "#0:1(42)");
	// the column itself is not the key
	info->Reset();
	result = con.Query("SELECT k FROM expr_tbl WHERE k = 42");
	REQUIRE(CHECK_COLUMN(result, 0, {42}));
	REQUIRE(info->scan_count == 0);
}

TEST_CASE("Index scan of an index without deltas sees rows deleted by a later commit", "[index_scan]") {
	DuckDB db(nullptr);
	Connection con(db);
	Connection other(db);
	auto info = RegisterBucketIndexType(db);
	CreateTable(con);

	REQUIRE_NO_FAIL(con.Query("BEGIN"));
	auto result = con.Query("SELECT v FROM tbl WHERE k = 42");
	REQUIRE(CHECK_COLUMN(result, 0, {84}));
	REQUIRE(IsIndexScan(con, "SELECT v FROM tbl WHERE k = 42"));

	// the commit removes the row from the index while the open transaction still sees it
	REQUIRE_NO_FAIL(other.Query("DELETE FROM tbl WHERE k = 42"));

	info->Reset();
	result = con.Query("SELECT v FROM tbl WHERE k = 42");
	REQUIRE(CHECK_COLUMN(result, 0, {84}));
	REQUIRE(info->scan_count == 0);
	REQUIRE(!IsIndexScan(con, "SELECT v FROM tbl WHERE k = 42"));

	// transactions that see the delete use the index
	result = other.Query("SELECT v FROM tbl WHERE k = 42");
	REQUIRE(CHECK_COLUMN(result, 0, {}));
	REQUIRE(IsIndexScan(other, "SELECT v FROM tbl WHERE k = 43"));
	REQUIRE_NO_FAIL(con.Query("COMMIT"));
	result = con.Query("SELECT v FROM tbl WHERE k = 42");
	REQUIRE(CHECK_COLUMN(result, 0, {}));
	REQUIRE(IsIndexScan(con, "SELECT v FROM tbl WHERE k = 43"));
}

TEST_CASE("Index scans of one index run concurrently", "[index_scan]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto info = RegisterBucketIndexType(db);
	CreateTable(con);

	// each scan waits inside the index for the other one
	info->rendezvous = true;
	atomic<idx_t> correct {0};
	vector<std::thread> threads;
	for (idx_t i = 0; i < 2; i++) {
		threads.emplace_back([&]() {
			Connection thread_con(db);
			auto result = thread_con.Query("SELECT v FROM tbl WHERE k = 42");
			if (!result->HasError() && result->ToString().find("84") != string::npos) {
				correct++;
			}
		});
	}
	for (auto &thread : threads) {
		thread.join();
	}
	REQUIRE(!info->timed_out);
	REQUIRE(correct == 2);
}

TEST_CASE("Index build of an index without deltas replays the commits made during it", "[index_scan]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto info = RegisterBucketIndexType(db);
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE tbl (k INTEGER, v INTEGER)"));
	REQUIRE_NO_FAIL(con.Query("INSERT INTO tbl SELECT i, i * 2 FROM range(1000) t(i)"));

	// the build waits in its first insert, after it read the table
	info->hold_insert = true;
	atomic<bool> built {false};
	std::thread build([&]() {
		Connection build_con(db);
		built = !build_con.Query("CREATE INDEX idx ON tbl USING BUCKET (k)")->HasError();
	});
	const auto waiting = WaitForFlag(info->insert_waiting);
	bool committed = false;
	if (waiting) {
		committed = !con.Query("INSERT INTO tbl VALUES (5000, 1), (NULL, 2)")->HasError() &&
		            !con.Query("UPDATE tbl SET k = 6000 WHERE k = 43")->HasError() &&
		            !con.Query("DELETE FROM tbl WHERE k = 42")->HasError();
	}
	info->release_insert = true;
	build.join();
	REQUIRE(waiting);
	REQUIRE(committed);
	REQUIRE(built);

	auto result = con.Query("SELECT v FROM tbl WHERE k = 5000");
	REQUIRE(CHECK_COLUMN(result, 0, {1}));
	REQUIRE(IsIndexScan(con, "SELECT v FROM tbl WHERE k = 5000"));
	result = con.Query("SELECT v FROM tbl WHERE k = 6000");
	REQUIRE(CHECK_COLUMN(result, 0, {86}));
	result = con.Query("SELECT v FROM tbl WHERE k = 42 OR k = 43");
	REQUIRE(CHECK_COLUMN(result, 0, {}));
}

TEST_CASE("Empty DELETED_ROWS_IN_USE delta index is reclaimed after cleanup", "[index_scan]") {
	DuckDB db(nullptr);
	Connection reader1(db);
	Connection reader2(db);
	Connection writer(db);

	REQUIRE_NO_FAIL(writer.Query("CREATE TABLE tbl (k INTEGER PRIMARY KEY, v INTEGER)"));
	REQUIRE_NO_FAIL(writer.Query("INSERT INTO tbl SELECT i, i * 2 FROM range(100) t(i)"));

	auto get_index_entry = [&](const string &table_name) {
		shared_ptr<IndexEntry> entry_result;
		writer.context->RunFunctionInTransaction([&]() {
			auto &table = Catalog::GetEntry<TableCatalogEntry>(
			                  *writer.context, QualifiedName(INVALID_CATALOG, DEFAULT_SCHEMA, Identifier(table_name)))
			                  .GetStorage();
			for (auto entry : table.GetDataTableInfo()->GetIndexes().IndexEntries()) {
				entry_result = entry;
			}
		});
		REQUIRE(entry_result);
		return entry_result;
	};
	auto index_entry = get_index_entry("tbl");

	{
		auto handle = index_entry->GetReadHandle<BoundIndex>();
		REQUIRE(!handle.FindDelta(IndexDeltaType::DELETED_ROWS_IN_USE));
	}

	// Open reader1 forces the committed delete of k = 42 to populate DELETED_ROWS_IN_USE.
	REQUIRE_NO_FAIL(reader1.Query("BEGIN TRANSACTION"));
	REQUIRE(IsIndexScan(reader1, "SELECT v FROM tbl WHERE k = 42"));
	auto result = reader1.Query("SELECT v FROM tbl WHERE k = 42");
	REQUIRE(CHECK_COLUMN(result, 0, {84}));

	REQUIRE_NO_FAIL(writer.Query("DELETE FROM tbl WHERE k = 42"));
	{
		auto handle = index_entry->GetReadHandle<BoundIndex>();
		auto delta = handle.FindDelta(IndexDeltaType::DELETED_ROWS_IN_USE);
		REQUIRE(delta);
		REQUIRE(!delta->IsEmpty());
	}
	result = reader1.Query("SELECT v FROM tbl WHERE k = 42");
	REQUIRE(CHECK_COLUMN(result, 0, {84}));
	result = writer.Query("SELECT v FROM tbl WHERE k = 42");
	REQUIRE(CHECK_COLUMN(result, 0, {}));

	// Open reader2 before deleting k = 43 so reader1's commit only partially drains DELETED_ROWS_IN_USE.
	REQUIRE_NO_FAIL(reader2.Query("BEGIN TRANSACTION"));
	result = reader2.Query("SELECT v FROM tbl WHERE k = 43");
	REQUIRE(CHECK_COLUMN(result, 0, {86}));
	REQUIRE_NO_FAIL(writer.Query("DELETE FROM tbl WHERE k = 43"));

	// Committing reader1 cleans up k = 42, but k = 43 must remain in DELETED_ROWS_IN_USE for reader2.
	REQUIRE_NO_FAIL(reader1.Query("COMMIT"));
	{
		auto handle = index_entry->GetReadHandle<BoundIndex>();
		auto delta = handle.FindDelta(IndexDeltaType::DELETED_ROWS_IN_USE);
		REQUIRE(delta);
		REQUIRE(!delta->IsEmpty());
	}
	result = reader2.Query("SELECT v FROM tbl WHERE k = 42");
	REQUIRE(CHECK_COLUMN(result, 0, {}));
	result = reader2.Query("SELECT v FROM tbl WHERE k = 43");
	REQUIRE(CHECK_COLUMN(result, 0, {86}));

	// Once reader2 finishes, cleanup drains and destroys the empty delta index.
	REQUIRE_NO_FAIL(reader2.Query("COMMIT"));
	{
		auto handle = index_entry->GetReadHandle<BoundIndex>();
		REQUIRE(!handle.FindDelta(IndexDeltaType::DELETED_ROWS_IN_USE));
	}
	REQUIRE(IsIndexScan(writer, "SELECT v FROM tbl WHERE k = 42"));
	result = writer.Query("SELECT v FROM tbl WHERE k = 42");
	REQUIRE(CHECK_COLUMN(result, 0, {}));
	result = writer.Query("SELECT v FROM tbl WHERE k = 43");
	REQUIRE(CHECK_COLUMN(result, 0, {}));
	result = writer.Query("SELECT v FROM tbl WHERE k = 44");
	REQUIRE(CHECK_COLUMN(result, 0, {88}));

	// A subsequent concurrent delete recreates DELETED_ROWS_IN_USE and reclaims it again on cleanup.
	REQUIRE_NO_FAIL(reader1.Query("BEGIN TRANSACTION"));
	result = reader1.Query("SELECT v FROM tbl WHERE k = 44");
	REQUIRE(CHECK_COLUMN(result, 0, {88}));
	REQUIRE_NO_FAIL(writer.Query("DELETE FROM tbl WHERE k = 44"));
	{
		auto handle = index_entry->GetReadHandle<BoundIndex>();
		auto delta = handle.FindDelta(IndexDeltaType::DELETED_ROWS_IN_USE);
		REQUIRE(delta);
		REQUIRE(!delta->IsEmpty());
	}
	result = reader1.Query("SELECT v FROM tbl WHERE k = 44");
	REQUIRE(CHECK_COLUMN(result, 0, {88}));
	REQUIRE_NO_FAIL(reader1.Query("COMMIT"));
	{
		auto handle = index_entry->GetReadHandle<BoundIndex>();
		REQUIRE(!handle.FindDelta(IndexDeltaType::DELETED_ROWS_IN_USE));
	}
	result = writer.Query("SELECT v FROM tbl WHERE k = 44");
	REQUIRE(CHECK_COLUMN(result, 0, {}));

	// A failed concurrent delete reverts DELETED_ROWS_IN_USE and reclaims it immediately.
	REQUIRE_NO_FAIL(reader1.Query("BEGIN TRANSACTION"));
	REQUIRE_NO_FAIL(reader1.Query("SELECT v FROM tbl WHERE k = 45"));
	REQUIRE_NO_FAIL(writer.Query("SET debug_force_commit_failure = true"));
	REQUIRE_FAIL(writer.Query("DELETE FROM tbl WHERE k = 45"));
	REQUIRE_NO_FAIL(writer.Query("SET debug_force_commit_failure = false"));
	{
		auto handle = index_entry->GetReadHandle<BoundIndex>();
		REQUIRE(!handle.FindDelta(IndexDeltaType::DELETED_ROWS_IN_USE));
	}
	REQUIRE_NO_FAIL(reader1.Query("COMMIT"));
	result = writer.Query("SELECT v FROM tbl WHERE k = 45");
	REQUIRE(CHECK_COLUMN(result, 0, {90}));

	// Deleting a NULL key while a reader is open leaves an empty delta; scans still return the expected rows and
	// cleanup reclaims it.
	REQUIRE_NO_FAIL(writer.Query("CREATE TABLE nullable_tbl (id INTEGER, k INTEGER)"));
	REQUIRE_NO_FAIL(writer.Query("CREATE INDEX nullable_idx ON nullable_tbl (k)"));
	REQUIRE_NO_FAIL(writer.Query("INSERT INTO nullable_tbl VALUES (1, NULL), (2, 10)"));
	auto nullable_entry = get_index_entry("nullable_tbl");

	REQUIRE_NO_FAIL(reader1.Query("BEGIN TRANSACTION"));
	result = reader1.Query("SELECT id FROM nullable_tbl WHERE k = 10");
	REQUIRE(CHECK_COLUMN(result, 0, {2}));
	REQUIRE_NO_FAIL(writer.Query("DELETE FROM nullable_tbl WHERE id = 1"));
	{
		auto handle = nullable_entry->GetReadHandle<BoundIndex>();
		auto delta = handle.FindDelta(IndexDeltaType::DELETED_ROWS_IN_USE);
		REQUIRE(delta);
		REQUIRE(delta->IsEmpty());
	}
	REQUIRE(IsIndexScan(writer, "SELECT id FROM nullable_tbl WHERE k = 10"));
	result = writer.Query("SELECT id FROM nullable_tbl WHERE k = 10");
	REQUIRE(CHECK_COLUMN(result, 0, {2}));
	REQUIRE_NO_FAIL(reader1.Query("COMMIT"));
	{
		auto handle = nullable_entry->GetReadHandle<BoundIndex>();
		REQUIRE(!handle.FindDelta(IndexDeltaType::DELETED_ROWS_IN_USE));
	}
}

TEST_CASE("Failed commit during an index build reclaims the DELETED_ROWS_IN_USE delta index", "[index_scan]") {
	atomic<bool> hold {true};
	atomic<bool> waiting {false};
	atomic<bool> release {false};
	DuckDB db(nullptr);
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE tbl (k INTEGER, v INTEGER)"));
	REQUIRE_NO_FAIL(con.Query("INSERT INTO tbl SELECT i, i * 2 FROM range(1000) t(i)"));

	// the build waits when it first evaluates the index expression
	RegisterFunction(con, ScalarFunction("hold_build", {LogicalType::INTEGER}, LogicalType::INTEGER,
	                                     [&](DataChunk &args, ExpressionState &, Vector &result) {
		                                     if (hold.exchange(false)) {
			                                     waiting = true;
			                                     WaitForFlag(release);
		                                     }
		                                     result.Reference(args.data[0]);
	                                     }));
	atomic<bool> built {false};
	std::thread build([&]() {
		Connection build_con(db);
		built = !build_con.Query("CREATE INDEX idx ON tbl (hold_build(k))")->HasError();
	});
	const auto is_waiting = WaitForFlag(waiting);
	bool failed = false;
	bool has_removed_data = false;
	bool has_deleted_rows = true;
	if (is_waiting) {
		con.Query("SET debug_force_commit_failure = true");
		failed = con.Query("DELETE FROM tbl WHERE k = 42")->HasError();
		con.Query("SET debug_force_commit_failure = false");
		con.context->RunFunctionInTransaction([&]() {
			auto &table = Catalog::GetEntry<TableCatalogEntry>(
			                  *con.context, QualifiedName(INVALID_CATALOG, DEFAULT_SCHEMA, Identifier("tbl")))
			                  .GetStorage();
			for (auto entry : table.GetDataTableInfo()->GetIndexes().IndexEntries()) {
				auto handle = entry->GetReadHandle<BoundIndex>();
				has_removed_data = handle.FindDelta(IndexDeltaType::REMOVED_DATA) != nullptr;
				has_deleted_rows = handle.FindDelta(IndexDeltaType::DELETED_ROWS_IN_USE) != nullptr;
			}
		});
	}
	release = true;
	build.join();
	REQUIRE(is_waiting);
	REQUIRE(failed);
	// the revert went through the deltas of the build, and dropped the one it emptied
	REQUIRE(has_removed_data);
	REQUIRE(!has_deleted_rows);
	REQUIRE(built);

	auto result = con.Query("SELECT v FROM tbl WHERE hold_build(k) = 42");
	REQUIRE(CHECK_COLUMN(result, 0, {84}));
	REQUIRE(IsIndexScan(con, "SELECT v FROM tbl WHERE hold_build(k) = 42"));
}
