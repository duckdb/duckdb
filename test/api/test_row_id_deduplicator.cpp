#include "catch.hpp"
#include "duckdb.hpp"
#include "duckdb/execution/row_id_deduplicator.hpp"
#include "test_helpers.hpp"

using namespace duckdb; // NOLINT

static void AppendRow(DataChunk &chunk, int32_t payload, const string &filename, int64_t file_row_number) {
	chunk.data[0].Append(Value::INTEGER(payload));
	chunk.data[1].Append(Value(filename));
	chunk.data[2].Append(Value::BIGINT(file_row_number));
}

TEST_CASE("Deduplicate composite row IDs", "[row_id_deduplicator]") {
	DuckDB db;
	Connection con(db);
	auto &context = *con.context;
	RowIdDeduplicator deduplicator(context, {LogicalType::VARCHAR, LogicalType::BIGINT});

	DataChunk first;
	first.Initialize(context, {LogicalType::INTEGER, LogicalType::VARCHAR, LogicalType::BIGINT});
	AppendRow(first, 10, "file-a.parquet", 0);
	AppendRow(first, 20, "file-a.parquet", 0);
	first.SetChildCardinality(2);

	SelectionVector first_seen(first.size());
	REQUIRE(deduplicator.Register(first, 1, first_seen) == 1);
	REQUIRE(first_seen.get_index(0) == 0);

	DataChunk second;
	second.Initialize(context, {LogicalType::INTEGER, LogicalType::VARCHAR, LogicalType::BIGINT});
	AppendRow(second, 30, "file-a.parquet", 1);
	AppendRow(second, 40, "file-b.parquet", 0);
	second.SetChildCardinality(2);

	SelectionVector second_seen(second.size());
	REQUIRE(deduplicator.Register(second, 1, second_seen) == 2);
	REQUIRE(second_seen.get_index(0) == 0);
	REQUIRE(second_seen.get_index(1) == 1);

	DataChunk third;
	third.Initialize(context, {LogicalType::INTEGER, LogicalType::VARCHAR, LogicalType::BIGINT});
	AppendRow(third, 50, "file-b.parquet", 0);
	AppendRow(third, 60, "file-a.parquet", 2);
	third.SetChildCardinality(2);

	SelectionVector third_seen(third.size());
	REQUIRE(deduplicator.Register(third, 1, third_seen) == 1);
	REQUIRE(third_seen.get_index(0) == 1);

	DataChunk fourth;
	fourth.Initialize(context, {LogicalType::INTEGER, LogicalType::VARCHAR, LogicalType::BIGINT});
	AppendRow(fourth, 70, "file-c.parquet", 0);
	AppendRow(fourth, 80, "file-a.parquet", 2);
	fourth.SetChildCardinality(2);

	SelectionVector fourth_seen(fourth.size());
	REQUIRE(deduplicator.Register(fourth, 1, fourth_seen) == 1);
	REQUIRE(fourth_seen.get_index(0) == 0);
}

TEST_CASE("Deduplicate sliced composite row IDs", "[row_id_deduplicator]") {
	DuckDB db;
	Connection con(db);
	auto &context = *con.context;

	DataChunk source;
	source.Initialize(context, {LogicalType::VARCHAR, LogicalType::BIGINT});
	source.data[0].Append(Value("file-a.parquet"));
	source.data[1].Append(Value::BIGINT(0));
	source.data[0].Append(Value("file-b.parquet"));
	source.data[1].Append(Value::BIGINT(0));
	source.SetChildCardinality(2);

	SelectionVector reverse(2);
	reverse.set_index(0, 1);
	reverse.set_index(1, 0);
	DataChunk sliced;
	sliced.Initialize(context, source.GetTypes());
	sliced.Slice(source, reverse, 2);

	RowIdDeduplicator deduplicator(context, source.GetTypes());
	DataChunk existing;
	existing.Initialize(context, source.GetTypes());
	existing.data[0].Append(Value("file-a.parquet"));
	existing.data[1].Append(Value::BIGINT(0));
	existing.SetChildCardinality(1);
	REQUIRE(deduplicator.Register(existing, 0) == 1);

	SelectionVector first_seen(sliced.size());
	REQUIRE(deduplicator.Register(sliced, 0, first_seen) == 1);
	REQUIRE(first_seen.get_index(0) == 0);
}

TEST_CASE("Deduplicate a prefix of a row ID vector", "[row_id_deduplicator]") {
	DuckDB db;
	Connection con(db);
	auto &context = *con.context;
	RowIdDeduplicator deduplicator(context, {LogicalType::ROW_TYPE});

	Vector row_ids(LogicalType::ROW_TYPE);
	row_ids.Append(Value::BIGINT(10));
	row_ids.Append(Value::BIGINT(11));

	SelectionVector first_seen(1);
	REQUIRE(deduplicator.Register(row_ids, 1, first_seen) == 1);
	REQUIRE(first_seen.get_index(0) == 0);

	Vector last_row_id(LogicalType::ROW_TYPE);
	last_row_id.Append(Value::BIGINT(11));
	REQUIRE(deduplicator.Register(last_row_id, 1) == 1);
}

TEST_CASE("Preserve input order when row ID hashes collide", "[row_id_deduplicator]") {
	DuckDB db;
	Connection con(db);
	auto &context = *con.context;
	RowIdDeduplicator deduplicator(context, {LogicalType::ROW_TYPE});

	Vector row_ids(LogicalType::ROW_TYPE);
	// These values have the same initial hash-table bucket and salt.
	row_ids.Append(Value::BIGINT(2589199));
	row_ids.Append(Value::BIGINT(9044771));

	SelectionVector first_seen(2);
	REQUIRE(deduplicator.Register(row_ids, 2, first_seen) == 2);
	REQUIRE(first_seen.get_index(0) == 0);
	REQUIRE(first_seen.get_index(1) == 1);
}

TEST_CASE("Promote inline row IDs to hash table across chunks", "[row_id_deduplicator]") {
	DuckDB db;
	Connection con(db);
	auto &context = *con.context;
	RowIdDeduplicator deduplicator(context, {LogicalType::ROW_TYPE});

	// Fill 15 distinct IDs across small chunks, including a duplicate and an uninitialized SelectionVector.
	for (int64_t i = 0; i < 14; i += 2) {
		Vector batch(LogicalType::ROW_TYPE);
		batch.Append(Value::BIGINT(i));
		batch.Append(Value::BIGINT(i + 1));
		REQUIRE(deduplicator.Register(batch, 2) == 2);
	}
	Vector fifteenth(LogicalType::ROW_TYPE);
	fifteenth.Append(Value::BIGINT(14));
	fifteenth.Append(Value::BIGINT(7));
	SelectionVector fifteenth_seen;
	REQUIRE(deduplicator.Register(fifteenth, 2, fifteenth_seen) == 1);
	REQUIRE(fifteenth_seen.get_index(0) == 0);

	// Overflow mid-chunk (15 -> 17 distinct): entry 0 fits the last inline slot, entry 1 triggers promotion.
	Vector overflow(LogicalType::ROW_TYPE);
	overflow.Append(Value::BIGINT(15));
	overflow.Append(Value::BIGINT(16));
	SelectionVector overflow_seen(2);
	REQUIRE(deduplicator.Register(overflow, 2, overflow_seen) == 2);
	REQUIRE(overflow_seen.get_index(0) == 0);
	REQUIRE(overflow_seen.get_index(1) == 1);

	// Previously inline and post-promotion IDs remain deduplicated in the hash table.
	Vector seen_both(LogicalType::ROW_TYPE);
	seen_both.Append(Value::BIGINT(0));
	seen_both.Append(Value::BIGINT(15));
	SelectionVector seen_both_sel(2);
	REQUIRE(deduplicator.Register(seen_both, 2, seen_both_sel) == 0);

	Vector follow_up(LogicalType::ROW_TYPE);
	follow_up.Append(Value::BIGINT(16));
	follow_up.Append(Value::BIGINT(17));
	SelectionVector follow_up_seen(2);
	REQUIRE(deduplicator.Register(follow_up, 2, follow_up_seen) == 1);
	REQUIRE(follow_up_seen.get_index(0) == 1);

#if STANDARD_VECTOR_SIZE >= 8
	// Overflow mid-chunk with duplicates before and after the inline capacity boundary.
	RowIdDeduplicator large_chunk_dedup(context, {LogicalType::ROW_TYPE});
	for (int64_t i = 0; i < 14; i += 2) {
		Vector batch(LogicalType::ROW_TYPE);
		batch.Append(Value::BIGINT(i));
		batch.Append(Value::BIGINT(i + 1));
		REQUIRE(large_chunk_dedup.Register(batch, 2) == 2);
	}
	Vector mixed_overflow(LogicalType::ROW_TYPE);
	mixed_overflow.Append(Value::BIGINT(14));
	mixed_overflow.Append(Value::BIGINT(15));
	mixed_overflow.Append(Value::BIGINT(14));
	mixed_overflow.Append(Value::BIGINT(16));
	mixed_overflow.Append(Value::BIGINT(3));
	mixed_overflow.Append(Value::BIGINT(17));
	mixed_overflow.Append(Value::BIGINT(15));
	SelectionVector mixed_seen(mixed_overflow.size());
	REQUIRE(large_chunk_dedup.Register(mixed_overflow, mixed_overflow.size(), mixed_seen) == 4);
	REQUIRE(mixed_seen.get_index(0) == 0);
	REQUIRE(mixed_seen.get_index(1) == 1);
	REQUIRE(mixed_seen.get_index(2) == 3);
	REQUIRE(mixed_seen.get_index(3) == 5);
#endif
}

TEST_CASE("Deduplicate NULL row IDs across inline-to-hash-table transition", "[row_id_deduplicator]") {
	DuckDB db;
	Connection con(db);
	auto &context = *con.context;
	RowIdDeduplicator deduplicator(context, {LogicalType::ROW_TYPE});

	Vector initial(LogicalType::ROW_TYPE);
	initial.Append(Value::BIGINT(10));
	initial.Append(Value::BIGINT(20));
	REQUIRE(deduplicator.Register(initial, 2) == 2);

	Vector with_null(LogicalType::ROW_TYPE);
	with_null.Append(Value::BIGINT(20));
	with_null.Append(Value(LogicalType::ROW_TYPE));
	SelectionVector seen(2);
	REQUIRE(deduplicator.Register(with_null, 2, seen) == 1);
	REQUIRE(seen.get_index(0) == 1);

	Vector repeat_null(LogicalType::ROW_TYPE);
	repeat_null.Append(Value(LogicalType::ROW_TYPE));
	repeat_null.Append(Value::BIGINT(30));
	SelectionVector repeat_seen(2);
	REQUIRE(deduplicator.Register(repeat_null, 2, repeat_seen) == 1);
	REQUIRE(repeat_seen.get_index(0) == 1);

	Vector follow_up(LogicalType::ROW_TYPE);
	follow_up.Append(Value::BIGINT(10));
	follow_up.Append(Value::BIGINT(40));
	SelectionVector follow_up_seen(2);
	REQUIRE(deduplicator.Register(follow_up, 2, follow_up_seen) == 1);
	REQUIRE(follow_up_seen.get_index(0) == 1);
}

TEST_CASE("Deduplicate sliced, constant, and chunk-based single row IDs", "[row_id_deduplicator]") {
	DuckDB db;
	Connection con(db);
	auto &context = *con.context;
	RowIdDeduplicator deduplicator(context, {LogicalType::ROW_TYPE});

	Vector empty(LogicalType::ROW_TYPE);
	REQUIRE(deduplicator.Register(empty, 0) == 0);

	Vector constant(Value::BIGINT(42), count_t(2));
	SelectionVector const_seen(2);
	REQUIRE(deduplicator.Register(constant, 2, const_seen) == 1);
	REQUIRE(const_seen.get_index(0) == 0);

	Vector source(LogicalType::ROW_TYPE);
	source.Append(Value::BIGINT(42));
	source.Append(Value::BIGINT(99));
	SelectionVector reverse(2);
	reverse.set_index(0, 1);
	reverse.set_index(1, 0);
	Vector sliced(Vector::Ref(source));
	sliced.Slice(source, reverse, 2);

	SelectionVector sliced_seen(2);
	REQUIRE(deduplicator.Register(sliced, 2, sliced_seen) == 1);
	REQUIRE(sliced_seen.get_index(0) == 0);

	DataChunk chunk;
	chunk.Initialize(context, {LogicalType::INTEGER, LogicalType::ROW_TYPE});
	chunk.data[0].Append(Value::INTEGER(1));
	chunk.data[1].Append(Value::BIGINT(99));
	chunk.data[0].Append(Value::INTEGER(2));
	chunk.data[1].Append(Value::BIGINT(100));
	chunk.SetChildCardinality(2);

	SelectionVector chunk_seen(2);
	REQUIRE(deduplicator.Register(chunk, 1, chunk_seen) == 1);
	REQUIRE(chunk_seen.get_index(0) == 1);
}

TEST_CASE("Preserve input order when row ID hashes collide after hash-table promotion", "[row_id_deduplicator]") {
	DuckDB db;
	Connection con(db);
	auto &context = *con.context;
	RowIdDeduplicator deduplicator(context, {LogicalType::ROW_TYPE});

	for (idx_t offset = 0; offset < 17; offset += STANDARD_VECTOR_SIZE) {
		auto batch_size = MinValue<idx_t>(17 - offset, STANDARD_VECTOR_SIZE);
		Vector seed(LogicalType::ROW_TYPE);
		for (idx_t i = 0; i < batch_size; i++) {
			seed.Append(Value::BIGINT(NumericCast<int64_t>(offset + i)));
		}
		REQUIRE(deduplicator.Register(seed, batch_size) == batch_size);
	}

	Vector colliding(LogicalType::ROW_TYPE);
	// These values have the same initial hash-table bucket and salt.
	colliding.Append(Value::BIGINT(2589199));
	colliding.Append(Value::BIGINT(9044771));

	SelectionVector first_seen(2);
	REQUIRE(deduplicator.Register(colliding, 2, first_seen) == 2);
	REQUIRE(first_seen.get_index(0) == 0);
	REQUIRE(first_seen.get_index(1) == 1);
}

TEST_CASE("Keep row IDs first seen in a call that falls back on NULL", "[row_id_deduplicator]") {
	DuckDB db;
	Connection con(db);
	auto &context = *con.context;

	RowIdDeduplicator deduplicator(context, {LogicalType::ROW_TYPE});
	Vector seed(LogicalType::ROW_TYPE);
	seed.Append(Value::BIGINT(10));
	REQUIRE(deduplicator.Register(seed, 1) == 1);
	Vector with_null(LogicalType::ROW_TYPE);
	with_null.Append(Value::BIGINT(20));
	with_null.Append(Value(LogicalType::ROW_TYPE));
	SelectionVector seen(2);
	REQUIRE(deduplicator.Register(with_null, 2, seen) == 2);
	REQUIRE(seen.get_index(0) == 0);
	REQUIRE(seen.get_index(1) == 1);
	REQUIRE(deduplicator.Register(with_null, 2) == 0);

	// The same fallback through the single-column chunk overload.
	RowIdDeduplicator chunk_deduplicator(context, {LogicalType::ROW_TYPE});
	DataChunk chunk;
	chunk.Initialize(context, {LogicalType::INTEGER, LogicalType::ROW_TYPE});
	chunk.data[0].Append(Value::INTEGER(1));
	chunk.data[1].Append(Value::BIGINT(10));
	chunk.SetChildCardinality(1);
	REQUIRE(chunk_deduplicator.Register(chunk, 1) == 1);
	DataChunk chunk_with_null;
	chunk_with_null.Initialize(context, {LogicalType::INTEGER, LogicalType::ROW_TYPE});
	chunk_with_null.data[0].Append(Value::INTEGER(2));
	chunk_with_null.data[1].Append(Value::BIGINT(20));
	chunk_with_null.data[0].Append(Value::INTEGER(3));
	chunk_with_null.data[1].Append(Value(LogicalType::ROW_TYPE));
	chunk_with_null.SetChildCardinality(2);
	SelectionVector chunk_seen(2);
	REQUIRE(chunk_deduplicator.Register(chunk_with_null, 1, chunk_seen) == 2);
	REQUIRE(chunk_seen.get_index(0) == 0);
	REQUIRE(chunk_seen.get_index(1) == 1);
}
