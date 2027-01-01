#include "catch.hpp"
#include "test_helpers.hpp"

#include "duckdb/common/vector/vector_writer.hpp"
#include "duckdb/execution/join_hashtable.hpp"
#include "duckdb/execution/operator/join/physical_hash_join.hpp"
#include "duckdb/execution/operator/scan/physical_dummy_scan.hpp"
#include "duckdb/execution/physical_plan_generator.hpp"
#include "duckdb/main/query_result_stream.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"

using namespace duckdb;

static int64_t HashTableMemory(Connection &con) {
	auto result =
	    con.Query("SELECT COALESCE(SUM(memory_usage_bytes), 0)::BIGINT FROM duckdb_memory() WHERE tag = 'HASH_TABLE'");
	REQUIRE_NO_FAIL(*result);
	return result->Collection().GetValue(0, 0).GetValue<int64_t>();
}

TEST_CASE("A finished hash join releases its hash table while the query still runs", "[hash_join]") {
	DuckDB db(nullptr);
	Connection con(db);
	Connection monitor(db);
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE a AS SELECT range * 2 AS k, range AS v FROM range(200000)"));
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE b AS SELECT range * 3 AS k, range AS w FROM range(100000)"));

	// INNER joins free their table in GetData, the others after scanning it
	for (auto query : {"SELECT a.v, b.w FROM a INNER JOIN b ON a.k = b.k ORDER BY b.w, a.v",
	                   "SELECT a.v, b.w FROM a RIGHT JOIN b ON a.k = b.k ORDER BY b.w, a.v",
	                   "SELECT a.v, b.w FROM a FULL OUTER JOIN b ON a.k = b.k ORDER BY b.w, a.v",
	                   "SELECT b.w FROM b SEMI JOIN a ON a.k = b.k ORDER BY b.w",
	                   "SELECT b.w FROM b ANTI JOIN a ON a.k = b.k ORDER BY b.w"}) {
		INFO(query);
		// The ORDER BY consumes the whole join output before it returns its first row
		auto stream = OpenStream(con, query);
		auto chunk = stream->Fetch();
		REQUIRE(chunk);
		REQUIRE(HashTableMemory(monitor) == 0);
	}
}

TEST_CASE("Rows emitted from a scanned hash join's dictionary outlive the scan", "[hash_join]") {
	DuckDB db(nullptr);
	Connection con(db);
	// release freed blocks to the system allocator, so sanitizers see reads of freed memory
	REQUIRE_NO_FAIL(con.Query("SET enable_block_allocator = false"));
	REQUIRE_NO_FAIL(con.Query("SET threads = 1"));
	// keep the plan as written: the RIGHT join scan feeds the probe of the join with c
	REQUIRE_NO_FAIL(con.Query("SET disabled_optimizers = 'join_order,build_side_probe_side,join_filter_pushdown'"));
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE a AS SELECT range * 7 AS k FROM range(200000)"));
	// a small build with long strings, so the hash join emits its rows from a dictionary
	REQUIRE_NO_FAIL(
	    con.Query("CREATE TABLE b AS SELECT range AS k, range % 100 AS k2, repeat('x', 20000) || range::VARCHAR "
	              "AS payload FROM range(1000)"));
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE c AS SELECT range AS k2 FROM range(3)"));

	// the probe caches its few output rows and flushes them after the scan has finished
	auto result = con.Query("SELECT count(*), sum(length(s.payload)), min(ltrim(s.payload, 'x')), "
	                        "max(ltrim(s.payload, 'x')) "
	                        "FROM (SELECT b.k2, b.payload FROM a RIGHT JOIN b ON a.k = b.k) s "
	                        "JOIN c ON s.k2 = c.k2");
	REQUIRE(CHECK_COLUMN(result, 0, {30}));
	REQUIRE(CHECK_COLUMN(result, 1, {600084}));
	REQUIRE(CHECK_COLUMN(result, 2, {"0"}));
	REQUIRE(CHECK_COLUMN(result, 3, {"902"}));

	// the table with the dictionary, and its reservation, are kept until the query ends
	Connection monitor(db);
	REQUIRE_NO_FAIL(con.Query("CALL enable_logging('PhysicalOperator')"));
	auto stream = OpenStream(con, "SELECT s.payload FROM (SELECT b.k2, b.payload FROM a RIGHT JOIN b ON a.k = b.k) s "
	                              "JOIN c ON s.k2 = c.k2 ORDER BY 1");
	auto chunk = stream->Fetch();
	REQUIRE(chunk);
	REQUIRE(HashTableMemory(monitor) > 0);
	stream.reset();
	REQUIRE_NO_FAIL(con.Query("CALL disable_logging()"));
	result = con.Query("SELECT max(info['build_size']::BIGINT) FILTER (WHERE event = 'Finalize'), "
	                   "max(info['reservation']::BIGINT) FILTER (WHERE event = 'Done') "
	                   "FROM duckdb_logs_parsed('PhysicalOperator') "
	                   "WHERE class = 'PhysicalHashJoin' AND parameters['Join Type'] = 'RIGHT'");
	REQUIRE_NO_FAIL(*result);
	auto build_size = result->Collection().GetValue(0, 0);
	auto reservation = result->Collection().GetValue(1, 0);
	INFO("build size " << build_size.ToString() << ", reservation at the end " << reservation.ToString());
	REQUIRE(build_size.GetValue<int64_t>() > 16777216);
	REQUIRE(reservation.GetValue<int64_t>() >= build_size.GetValue<int64_t>());
}

static unique_ptr<JoinHashTable> BuildIntJoinHashTable(ClientContext &context, const PhysicalOperator &op,
                                                       const vector<JoinCondition> &conditions,
                                                       const vector<idx_t> &output_columns, JoinType join_type,
                                                       const vector<int32_t> &keys, const vector<int32_t> &payloads) {
	D_ASSERT(keys.size() == payloads.size());
	auto &allocator = Allocator::Get(context);
	const vector<idx_t> output_in_probe {0};
	auto ht = make_uniq<JoinHashTable>(context, op, conditions, vector<LogicalType> {LogicalType::INTEGER}, join_type,
	                                   0, output_columns, nullptr, nullptr, output_in_probe);

	vector<LogicalType> layout_types {LogicalType::INTEGER, LogicalType::INTEGER};
	if (PropagatesBuildSide(join_type)) {
		layout_types.push_back(LogicalType::BOOLEAN);
	}
	layout_types.push_back(LogicalType::HASH);
	auto layout = make_shared_ptr<TupleDataLayout>();
	layout->Initialize(layout_types, TupleDataValidityType::CAN_HAVE_NULL_VALUES);
	ht->FinishInitWithLayout(layout);

	DataChunk build_keys;
	build_keys.Initialize(allocator, {LogicalType::INTEGER});
	DataChunk build_payload;
	build_payload.Initialize(allocator, {LogicalType::INTEGER});
	{
		auto key_writer = FlatVector::Writer<int32_t>(build_keys.data[0], keys.size());
		auto payload_writer = FlatVector::Writer<int32_t>(build_payload.data[0], payloads.size());
		for (idx_t i = 0; i < keys.size(); i++) {
			key_writer.WriteValue(keys[i]);
			payload_writer.WriteValue(payloads[i]);
		}
	}

	PartitionedTupleDataAppendState append_state;
	ht->GetSinkCollection().InitializeAppendState(append_state);
	ht->Build(append_state, build_keys, build_payload);
	ht->GetSinkCollection().FlushAppendState(append_state);
	ht->Unpartition();
	ht->AllocatePointerTable(false);
	ht->InitializePointerTable(0, ht->capacity);
	ht->Finalize(0, ht->GetDataCollection().ChunkCount(), false);
	ht->MarkFinalized();
	return ht;
}

static void InitIntChunk(Allocator &allocator, DataChunk &chunk, const vector<int32_t> &values) {
	chunk.Initialize(allocator, {LogicalType::INTEGER});
	auto writer = FlatVector::Writer<int32_t>(chunk.data[0], values.size());
	for (auto v : values) {
		writer.WriteValue(v);
	}
}

TEST_CASE("JoinHashTable::ScanStructure lazily allocates scratch buffers", "[hash_join]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto &context = *con.context;
	auto &allocator = Allocator::Get(context);
	PhysicalPlan plan(allocator);
	PhysicalDummyScan op(plan, {LogicalType::INTEGER}, 1);
	vector<JoinCondition> conditions;
	conditions.emplace_back(make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0),
	                        make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0),
	                        ExpressionType::COMPARE_EQUAL);
	const vector<idx_t> rhs_output {1};
	const vector<idx_t> no_rhs_output;

	// Construction allocates zero scratch buffers.
	{
		auto ht = BuildIntJoinHashTable(context, op, conditions, rhs_output, JoinType::INNER, {1, 2, 3}, {10, 20, 30});
		TupleDataChunkState key_state;
		TupleDataCollection::InitializeChunkState(key_state, {LogicalType::INTEGER});
		JoinHashTable::ScanStructure scan(*ht, key_state);
		REQUIRE_FALSE(scan.pointers.GetBufferRef());
		REQUIRE_FALSE(scan.rhs_pointers.GetBufferRef());
		REQUIRE_FALSE(scan.sel_vector.IsSet());
		REQUIRE_FALSE(scan.chain_match_sel_vector.IsSet());
		REQUIRE_FALSE(scan.chain_no_match_sel_vector.IsSet());
		REQUIRE_FALSE(scan.lhs_sel_vector.IsSet());
		REQUIRE_FALSE(scan.last_sel_vector.IsSet());
		REQUIRE_FALSE(scan.found_match);

		// Unique-key INNER join skips compaction, chain no-match, and found_match buffers.
		DataChunk probe;
		InitIntChunk(allocator, probe, {2, 4});
		JoinHashTable::ProbeState probe_state;
		DataChunk result;
		result.Initialize(allocator, {LogicalType::INTEGER, LogicalType::INTEGER});
		ht->Probe(scan, probe, key_state, probe_state);
		scan.Next(probe, probe, result);
		REQUIRE(result.size() == 1);
		REQUIRE(result.GetValue(0, 0) == Value::INTEGER(2));
		REQUIRE(result.GetValue(1, 0) == Value::INTEGER(20));
		REQUIRE(scan.pointers.GetBufferRef());
		REQUIRE(scan.sel_vector.IsSet());
		REQUIRE(scan.chain_match_sel_vector.IsSet());
		REQUIRE_FALSE(scan.rhs_pointers.GetBufferRef());
		REQUIRE_FALSE(scan.lhs_sel_vector.IsSet());
		REQUIRE_FALSE(scan.last_sel_vector.IsSet());
		REQUIRE_FALSE(scan.chain_no_match_sel_vector.IsSet());
		REQUIRE_FALSE(scan.found_match);
	}

	// Duplicate-key INNER join lazily allocates compaction buffers on collision.
	{
		auto ht = BuildIntJoinHashTable(context, op, conditions, rhs_output, JoinType::INNER, {1, 1, 2}, {10, 11, 20});
		TupleDataChunkState key_state;
		TupleDataCollection::InitializeChunkState(key_state, {LogicalType::INTEGER});
		JoinHashTable::ScanStructure scan(*ht, key_state);
		DataChunk probe;
		InitIntChunk(allocator, probe, {1});
		JoinHashTable::ProbeState probe_state;
		DataChunk result;
		result.Initialize(allocator, {LogicalType::INTEGER, LogicalType::INTEGER});
		ht->Probe(scan, probe, key_state, probe_state);
		scan.Next(probe, probe, result);
		REQUIRE(result.size() == 2);
		REQUIRE(scan.rhs_pointers.GetBufferRef());
		REQUIRE(scan.lhs_sel_vector.IsSet());
		REQUIRE_FALSE(scan.last_sel_vector.IsSet());
		REQUIRE_FALSE(scan.chain_no_match_sel_vector.IsSet());
		REQUIRE_FALSE(scan.found_match);
	}

	// Unique-key LEFT join takes NextUniqueLeftJoin and never allocates found_match or compaction buffers.
	{
		auto ht = BuildIntJoinHashTable(context, op, conditions, rhs_output, JoinType::LEFT, {1, 2}, {10, 20});
		TupleDataChunkState key_state;
		TupleDataCollection::InitializeChunkState(key_state, {LogicalType::INTEGER});
		JoinHashTable::ScanStructure scan(*ht, key_state);
		DataChunk probe;
		InitIntChunk(allocator, probe, {1, 3});
		JoinHashTable::ProbeState probe_state;
		DataChunk result;
		result.Initialize(allocator, {LogicalType::INTEGER, LogicalType::INTEGER});
		ht->Probe(scan, probe, key_state, probe_state);
		scan.Next(probe, probe, result);
		REQUIRE(result.size() == 2);
		REQUIRE(result.GetValue(0, 0) == Value::INTEGER(1));
		REQUIRE(result.GetValue(1, 0) == Value::INTEGER(10));
		REQUIRE(result.GetValue(0, 1) == Value::INTEGER(3));
		REQUIRE(result.GetValue(1, 1).IsNull());
		REQUIRE_FALSE(scan.found_match);
		REQUIRE_FALSE(scan.rhs_pointers.GetBufferRef());
		REQUIRE_FALSE(scan.lhs_sel_vector.IsSet());
		REQUIRE_FALSE(scan.last_sel_vector.IsSet());
		REQUIRE_FALSE(scan.chain_no_match_sel_vector.IsSet());
	}

	// Duplicate-key LEFT join lazily allocates found_match to emit unmatched probe rows.
	{
		auto ht = BuildIntJoinHashTable(context, op, conditions, rhs_output, JoinType::LEFT, {1, 1}, {10, 11});
		TupleDataChunkState key_state;
		TupleDataCollection::InitializeChunkState(key_state, {LogicalType::INTEGER});
		JoinHashTable::ScanStructure scan(*ht, key_state);
		DataChunk probe;
		InitIntChunk(allocator, probe, {1, 3});
		JoinHashTable::ProbeState probe_state;
		DataChunk result;
		result.Initialize(allocator, {LogicalType::INTEGER, LogicalType::INTEGER});
		ht->Probe(scan, probe, key_state, probe_state);
		scan.Next(probe, probe, result);
		REQUIRE(result.size() == 2);
		result.Reset();
		scan.Next(probe, probe, result);
		REQUIRE(result.size() == 1);
		REQUIRE(result.GetValue(0, 0) == Value::INTEGER(3));
		REQUIRE(result.GetValue(1, 0).IsNull());
		REQUIRE(scan.found_match);
		REQUIRE(scan.rhs_pointers.GetBufferRef());
		REQUIRE(scan.lhs_sel_vector.IsSet());
		REQUIRE_FALSE(scan.chain_no_match_sel_vector.IsSet());
	}

	// Pure-equality SEMI join allocates found_match, skips compaction and chain_no_match_sel_vector,
	// and only allocates lhs_sel_vector on a partial match.
	{
		auto ht = BuildIntJoinHashTable(context, op, conditions, no_rhs_output, JoinType::SEMI, {1, 2}, {10, 20});
		TupleDataChunkState key_state;
		TupleDataCollection::InitializeChunkState(key_state, {LogicalType::INTEGER});
		JoinHashTable::ScanStructure scan(*ht, key_state);
		JoinHashTable::ProbeState probe_state;
		DataChunk result;
		result.Initialize(allocator, {LogicalType::INTEGER});

		DataChunk full_probe;
		InitIntChunk(allocator, full_probe, {1, 2});
		ht->Probe(scan, full_probe, key_state, probe_state);
		scan.Next(full_probe, full_probe, result);
		REQUIRE(result.size() == 2);
		REQUIRE(scan.found_match);
		REQUIRE_FALSE(scan.rhs_pointers.GetBufferRef());
		REQUIRE_FALSE(scan.lhs_sel_vector.IsSet());
		REQUIRE_FALSE(scan.last_sel_vector.IsSet());
		REQUIRE_FALSE(scan.chain_no_match_sel_vector.IsSet());

		result.Reset();
		DataChunk partial_probe;
		InitIntChunk(allocator, partial_probe, {1, 3});
		ht->Probe(scan, partial_probe, key_state, probe_state);
		scan.Next(partial_probe, partial_probe, result);
		REQUIRE(result.size() == 1);
		REQUIRE(result.GetValue(0, 0) == Value::INTEGER(1));
		REQUIRE(scan.lhs_sel_vector.IsSet());
		REQUIRE_FALSE(scan.rhs_pointers.GetBufferRef());
		REQUIRE_FALSE(scan.chain_no_match_sel_vector.IsSet());
	}

	// All-NULL probe keys on a unique-key LEFT join never allocate pointers or chain match buffers.
	{
		auto ht = BuildIntJoinHashTable(context, op, conditions, rhs_output, JoinType::LEFT, {1, 2}, {10, 20});
		TupleDataChunkState key_state;
		TupleDataCollection::InitializeChunkState(key_state, {LogicalType::INTEGER});
		JoinHashTable::ScanStructure scan(*ht, key_state);
		DataChunk probe;
		probe.Initialize(allocator, {LogicalType::INTEGER});
		{
			auto writer = FlatVector::Writer<int32_t>(probe.data[0], 2);
			writer.WriteNull();
			writer.WriteNull();
		}
		JoinHashTable::ProbeState probe_state;
		DataChunk result;
		result.Initialize(allocator, {LogicalType::INTEGER, LogicalType::INTEGER});
		ht->Probe(scan, probe, key_state, probe_state);
		scan.Next(probe, probe, result);
		REQUIRE(result.size() == 2);
		REQUIRE(result.GetValue(0, 0).IsNull());
		REQUIRE(result.GetValue(1, 0).IsNull());
		REQUIRE(result.GetValue(0, 1).IsNull());
		REQUIRE(result.GetValue(1, 1).IsNull());
		REQUIRE_FALSE(scan.pointers.GetBufferRef());
		REQUIRE_FALSE(scan.chain_match_sel_vector.IsSet());
		REQUIRE_FALSE(scan.found_match);
		REQUIRE_FALSE(scan.rhs_pointers.GetBufferRef());
		REQUIRE_FALSE(scan.lhs_sel_vector.IsSet());
		REQUIRE_FALSE(scan.last_sel_vector.IsSet());
		REQUIRE_FALSE(scan.chain_no_match_sel_vector.IsSet());
	}

	// SINGLE join emits matched and unmatched rows without allocating found_match.
	{
		auto ht = BuildIntJoinHashTable(context, op, conditions, rhs_output, JoinType::SINGLE, {1, 2}, {10, 20});
		TupleDataChunkState key_state;
		TupleDataCollection::InitializeChunkState(key_state, {LogicalType::INTEGER});
		JoinHashTable::ScanStructure scan(*ht, key_state);
		DataChunk probe;
		InitIntChunk(allocator, probe, {1, 3});
		JoinHashTable::ProbeState probe_state;
		DataChunk result;
		result.Initialize(allocator, {LogicalType::INTEGER, LogicalType::INTEGER});
		ht->Probe(scan, probe, key_state, probe_state);
		scan.Next(probe, probe, result);
		REQUIRE(result.size() == 2);
		REQUIRE(result.GetValue(0, 0) == Value::INTEGER(1));
		REQUIRE(result.GetValue(1, 0) == Value::INTEGER(10));
		REQUIRE(result.GetValue(0, 1) == Value::INTEGER(3));
		REQUIRE(result.GetValue(1, 1).IsNull());
		REQUIRE_FALSE(scan.found_match);
		REQUIRE_FALSE(scan.rhs_pointers.GetBufferRef());
		REQUIRE_FALSE(scan.lhs_sel_vector.IsSet());
		REQUIRE_FALSE(scan.last_sel_vector.IsSet());
		REQUIRE_FALSE(scan.chain_no_match_sel_vector.IsSet());
	}
}
