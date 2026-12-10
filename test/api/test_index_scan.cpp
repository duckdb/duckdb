#include "catch.hpp"
#include "duckdb/common/atomic.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/execution/index/bound_index.hpp"
#include "duckdb/execution/index/index_lock.hpp"
#include "duckdb/execution/index/index_type.hpp"
#include "duckdb/execution/index/index_type_set.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/planner/expression/bound_comparison_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/storage/table/scan_state.hpp"
#include "test_helpers.hpp"

#include <chrono>
#include <thread>

using namespace duckdb; // NOLINT

namespace {

//! What the tests observe of the index type, and how they steer it
struct BucketIndexTypeInfo : public IndexTypeInfo {
	mutex lock;
	//! Every predicate offered to the index
	vector<string> offered;
	atomic<idx_t> scan_count {0};
	atomic<idx_t> scanned_rows {0};
	//! Report the number of rows a scan produces when matching
	atomic<bool> estimate {false};
	//! Make every scan wait for a second scan of the index to start
	atomic<bool> rendezvous {false};
	atomic<idx_t> arrived {0};
	atomic<bool> timed_out {false};

	bool WasOffered(const string &fragment) {
		lock_guard<mutex> guard(lock);
		for (auto &predicate : offered) {
			if (predicate.find(fragment) != string::npos) {
				return true;
			}
		}
		return false;
	}
	void Reset() {
		lock_guard<mutex> guard(lock);
		offered.clear();
		scan_count = 0;
		scanned_rows = 0;
	}
};

struct BucketEntry {
	int32_t key;
	row_t row_id;
};

//! An index over one INTEGER key without deltas. It never holds NULL keys, and a lookup returns every row whose key
//! is in the same bucket of ten: a superset.
class BucketIndex : public BoundIndex {
public:
	static constexpr const char *TYPE_NAME = "BUCKET";

	explicit BucketIndex(CreateIndexInput &input)
	    : BoundIndex(input.name, TYPE_NAME, input.constraint_type, input.column_ids, input.table_io_manager,
	                 input.unbound_expressions, input.db) {
		if (logical_types.size() != 1 || logical_types[0] != LogicalType::INTEGER) {
			throw InvalidInputException("BUCKET indexes need one INTEGER key");
		}
	}

	vector<BucketEntry> entries;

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
	string ToString(IndexLock &, bool) override {
		return string();
	}
};

struct BucketScanBindData : public IndexScanBindData {
	//! Scan the bucket of this key, or every row if there is none
	bool has_key = false;
	int32_t key = 0;

	bool Matches(const BucketEntry &entry) const {
		return !has_key || entry.key / 10 == key / 10;
	}
};

struct BucketScanState : public IndexScanState {
	idx_t offset = 0;
	bool started = false;
};

//! Matches "key = constant"
bool TryGetLookupKey(const Expression &predicate, int32_t &key) {
	if (predicate.GetExpressionType() != ExpressionType::COMPARE_EQUAL) {
		return false;
	}
	auto &comparison = predicate.Cast<BoundFunctionExpression>();
	auto &left = BoundComparisonExpression::Left(comparison);
	auto &right = BoundComparisonExpression::Right(comparison);
	if (left.GetExpressionClass() != ExpressionClass::BOUND_REF ||
	    right.GetExpressionType() != ExpressionType::VALUE_CONSTANT) {
		return false;
	}
	auto &value = right.Cast<BoundConstantExpression>().GetValue();
	if (value.IsNull() || value.type() != LogicalType::INTEGER) {
		return false;
	}
	key = value.GetValue<int32_t>();
	return true;
}

unique_ptr<IndexScanBindData> BucketScanMatch(IndexScanMatchInput &input, IndexScanMatchOutput &output) {
	auto &info = input.index_info->Cast<BucketIndexTypeInfo>();
	{
		lock_guard<mutex> guard(info.lock);
		for (auto &predicate : input.predicates) {
			info.offered.push_back(predicate.expression->ToString());
		}
	}
	// without a lookup the scan returns every row, which answers any predicate
	auto bind_data = make_uniq<BucketScanBindData>();
	idx_t claimed = 0;
	for (idx_t i = 0; i < input.predicates.size(); i++) {
		if (TryGetLookupKey(*input.predicates[i].expression, bind_data->key)) {
			bind_data->has_key = true;
			claimed = i;
			break;
		}
	}
	output.claimed_predicates.push_back(claimed);
	if (info.estimate) {
		idx_t estimated_rows = 0;
		for (auto &entry : input.index.Cast<BucketIndex>().entries) {
			estimated_rows += bind_data->Matches(entry) ? 1 : 0;
		}
		output.estimated_rows = estimated_rows;
	}
	return std::move(bind_data);
}

unique_ptr<IndexScanState> BucketScanInit(IndexScanInitInput &input) {
	input.index_info->Cast<BucketIndexTypeInfo>().scan_count++;
	return make_uniq<BucketScanState>();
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
	auto &bind_data = input.bind_data.Cast<BucketScanBindData>();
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
		if (bind_data.Matches(entry)) {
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

shared_ptr<BucketIndexTypeInfo> RegisterBucketIndexType(DuckDB &db) {
	auto info = make_shared_ptr<BucketIndexTypeInfo>();
	IndexType index_type;
	index_type.name = BucketIndex::TYPE_NAME;
	index_type.create_instance = BucketIndex::Create;
	index_type.scan_match = BucketScanMatch;
	index_type.scan_init = BucketScanInit;
	index_type.scan = BucketScan;
	index_type.index_info = info;
	DBConfig::GetConfig(*db.instance).GetIndexTypes().RegisterIndexType(index_type);
	return info;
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

TEST_CASE("Index scan callbacks must be all set or all unset", "[index_scan]") {
	DuckDB db(nullptr);
	IndexType index_type;
	index_type.name = "INCOMPLETE";
	index_type.create_instance = BucketIndex::Create;
	index_type.scan_match = BucketScanMatch;
	REQUIRE_THROWS(DBConfig::GetConfig(*db.instance).GetIndexTypes().RegisterIndexType(index_type));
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
	REQUIRE(info->WasOffered("#0 = 42"));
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

	// an index that does not use the predicate returns every row
	info->Reset();
	result = con.Query("SELECT k FROM tbl WHERE k > 997");
	REQUIRE(CHECK_COLUMN(result, 0, {998, 999}));
	REQUIRE(info->scanned_rows == 1000);
	REQUIRE(IsIndexScan(con, "SELECT k FROM tbl WHERE k > 997"));
}

TEST_CASE("Index scan falls back to a table scan above the row limit", "[index_scan]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto info = RegisterBucketIndexType(db);
	CreateTable(con);
	REQUIRE_NO_FAIL(con.Query("SET index_scan_percentage = 0"));

	REQUIRE_NO_FAIL(con.Query("SET index_scan_max_count = 10"));
	REQUIRE(IsIndexScan(con, "SELECT k FROM tbl WHERE k = 42"));

	// the bucket has ten rows
	REQUIRE_NO_FAIL(con.Query("SET index_scan_max_count = 9"));
	info->Reset();
	auto result = con.Query("SELECT k FROM tbl WHERE k = 42");
	REQUIRE(CHECK_COLUMN(result, 0, {42}));
	REQUIRE(info->scan_count == 1);
	REQUIRE(!IsIndexScan(con, "SELECT k FROM tbl WHERE k = 42"));

	// an estimate above the limit declines without scanning
	info->estimate = true;
	info->Reset();
	result = con.Query("SELECT k FROM tbl WHERE k = 42");
	REQUIRE(CHECK_COLUMN(result, 0, {42}));
	REQUIRE(info->scan_count == 0);
	REQUIRE_NO_FAIL(con.Query("SET index_scan_max_count = 10"));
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
	{
		lock_guard<mutex> guard(info->lock);
		REQUIRE(info->offered.empty());
	}
	REQUIRE(info->scan_count == 0);
	REQUIRE(!IsIndexScan(con, "SELECT count(*) FROM tbl WHERE k IS NULL"));

	// predicates that do not propagate NULL but still reject it are offered
	result = con.Query("SELECT count(*) FROM tbl WHERE k IS NOT DISTINCT FROM 42");
	REQUIRE(CHECK_COLUMN(result, 0, {1}));
	REQUIRE(info->scan_count == 1);
	result = con.Query("SELECT count(*) FROM tbl WHERE k IN (42, 43, 500)");
	REQUIRE(CHECK_COLUMN(result, 0, {3}));
	REQUIRE(info->scan_count == 2);
	REQUIRE(info->WasOffered("IN"));
	result = con.Query("SELECT count(*) FROM tbl WHERE k IS NOT NULL");
	REQUIRE(CHECK_COLUMN(result, 0, {1000}));
	REQUIRE(info->scan_count == 3);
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
	REQUIRE(info->WasOffered("#0 = 42"));
	REQUIRE(IsIndexScan(con, "SELECT s.b FROM tbl WHERE s.a = 42"));

	// the scan reads the whole struct
	info->Reset();
	result = con.Query("SELECT id, s FROM tbl WHERE s.a = 42");
	REQUIRE(CHECK_COLUMN(result, 0, {42}));
	REQUIRE(info->scan_count == 1);
	REQUIRE(info->WasOffered("#0 = 42"));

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
	REQUIRE(info->WasOffered("#0 = 42"));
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
