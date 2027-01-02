#include "catch.hpp"
#include "test_helpers.hpp"

#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/duck_table_entry.hpp"
#include "duckdb/common/vector/dictionary_vector.hpp"
#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/common/vector/vector_iterator.hpp"
#include "duckdb/common/vector/vector_writer.hpp"
#include "duckdb/common/types/null_value.hpp"
#include "duckdb/execution/expression_executor_state.hpp"
#include "duckdb/function/compression/compression.hpp"
#include "duckdb/function/compression_function.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"
#include "duckdb/planner/filter/table_filter_functions.hpp"
#include "duckdb/planner/table_filter_state.hpp"
#include "duckdb/storage/block_manager.hpp"
#include "duckdb/storage/buffer_manager.hpp"
#include "duckdb/storage/compression/dict_fsst/decompression.hpp"
#include "duckdb/storage/data_table.hpp"
#include "duckdb/storage/statistics/numeric_stats.hpp"
#include "duckdb/storage/table/column_data.hpp"
#include "duckdb/storage/table/column_segment.hpp"
#include "duckdb/storage/table/row_group.hpp"
#include "duckdb/storage/table/row_group_collection.hpp"
#include "duckdb/storage/table/scan_state.hpp"
#include "duckdb/transaction/transaction_data.hpp"

using namespace duckdb;

TEST_CASE("Sparse DICT_FSST filtering retains strings from an already decoded dictionary",
          "[storage][compression][dict_fsst]") {
	if (STANDARD_VECTOR_SIZE < 128) {
		return;
	}
	auto path = TestCreatePath("dict_fsst_filter_ownership.db");
	DeleteDatabase(path);
	DuckDB db(path);
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("SET force_compression='dict_fsst'"));
	const string suffix = "/special requests packages regular accounts";
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE strings AS SELECT 'key=' || lpad((i // 2)::VARCHAR, 6, '0') || "
	                          "repeat('" +
	                          suffix + "', 4) AS v FROM range(16387) t(i)"));
	REQUIRE_NO_FAIL(con.Query("CHECKPOINT"));
	con.BeginTransaction();
	auto &table =
	    Catalog::GetEntry<TableCatalogEntry>(*con.context, QualifiedName(INVALID_CATALOG, DEFAULT_SCHEMA, "strings"))
	        .Cast<DuckTableEntry>();
	auto &column = table.GetStorage().GetRowGroupCollection()->GetRowGroup(0)->GetRawColumnData(0);
	auto node = column.GetSegmentTree().GetRootSegment();
	REQUIRE(node);
	auto &segment = node->GetNode();
	const idx_t vector_count = STANDARD_VECTOR_SIZE;
	REQUIRE(segment.count >= vector_count + 1);
	Vector result(LogicalType::VARCHAR);
	SelectionVector selection(vector_count);
	idx_t selected_count = 0;
	for (idx_t row = 1; row < vector_count; row += 128) {
		selection.set_index(selected_count++, row);
	}
	const auto input_count = selected_count;
	{
		ColumnScanState state(nullptr, *con.context);
		state.current = node;
		state.offset_in_column = node->GetRowStart();
		segment.InitializeScan(state);
		auto &scan = state.scan_state->Cast<dict_fsst::CompressedStringScanState>();
		REQUIRE(scan.layout.mode == dict_fsst::DictFSSTMode::DICT_FSST);
		REQUIRE(scan.layout.dict_count >= 512);
		REQUIRE(idx_t(scan.layout.dict_count) * 8 >= segment.count);
		// A partial scan can prepare the dictionary without preparing a filter cache.
		{
			Vector prefix(LogicalType::VARCHAR);
			segment.Scan(state, 1, prefix, 0, ScanVectorType::SCAN_FLAT_VECTOR);
		}
		REQUIRE(scan.dictionary);
		REQUIRE_FALSE(scan.filter_cache);
		state.offset_in_column++;
		auto filter =
		    ExpressionFilter::CreateComparisonFilter(ExpressionType::COMPARE_GREATERTHANOREQUALTO, Value("key="));
		auto filter_state = TableFilterState::Initialize(*con.context, *filter);
		segment.Filter(state, vector_count, result, selection, selected_count, *filter, *filter_state);
		REQUIRE(selected_count == input_count);
		// Check ownership before freeing the scan state, so a failure never reads dangling strings.
		auto &dictionary_heap = scan.dictionary->data.GetBufferRef()->GetAuxiliaryData();
		REQUIRE(dictionary_heap);
		REQUIRE((scan.dictionary.use_count() > 1 || dictionary_heap.use_count() > 1));
	}
	for (idx_t i = 0; i < selected_count; i++) {
		const auto row = 1 + i * 128;
		REQUIRE(selection.get_index(i) == row);
		const auto key = std::to_string((row + 1) / 2);
		const auto expected = "key=" + string(6 - key.size(), '0') + key + suffix + suffix + suffix + suffix;
		REQUIRE(result.GetValue(row) == Value(expected));
	}
	con.Commit();
}

TEST_CASE("A singleton filter result keeps a plain native dictionary block pinned",
          "[storage][compression][dict_fsst]") {
	auto path = TestCreatePath("dict_fsst_single_match_block.db");
	DeleteDatabase(path);
	DuckDB db(path);
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("SET threads=1"));
	REQUIRE_NO_FAIL(con.Query("SET force_compression='dict_fsst'"));
	const string prefix = "a long dictionary value ";
	const auto rows = MaxValue<idx_t>(16384, STANDARD_VECTOR_SIZE);
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE data AS SELECT '" + prefix + "' || (i % 4)::VARCHAR AS v FROM range(" +
	                          std::to_string(rows) + ") t(i)"));
	REQUIRE_NO_FAIL(con.Query("CHECKPOINT"));
	con.BeginTransaction();
	auto &table =
	    Catalog::GetEntry<TableCatalogEntry>(*con.context, QualifiedName(INVALID_CATALOG, DEFAULT_SCHEMA, "data"))
	        .Cast<DuckTableEntry>();
	auto &column = table.GetStorage().GetRowGroupCollection()->GetRowGroup(0)->GetRawColumnData(0);
	auto node = column.GetSegmentTree().GetRootSegment();
	REQUIRE(node);
	auto &segment = node->GetNode();
	auto &memory = segment.GetBlockHandle()->GetMemory();
	auto readers_before = memory.GetReaders();
	const Value expected(prefix + "0");
	{
		Vector result(LogicalType::VARCHAR);
		{
			ColumnScanState state(nullptr, *con.context);
			state.current = node;
			state.offset_in_column = node->GetRowStart();
			segment.InitializeScan(state);
			auto &scan = state.scan_state->Cast<dict_fsst::CompressedStringScanState>();
			REQUIRE(scan.layout.mode == dict_fsst::DictFSSTMode::DICTIONARY);
			auto filter = ExpressionFilter::CreateComparisonFilter(ExpressionType::COMPARE_EQUAL, expected);
			auto filter_state = TableFilterState::Initialize(*con.context, *filter);
			SelectionVector sel;
			idx_t count = STANDARD_VECTOR_SIZE;
			segment.Filter(state, STANDARD_VECTOR_SIZE, result, sel, count, *filter, *filter_state);
			REQUIRE(count > 0);
			REQUIRE(result.GetVectorType() == VectorType::CONSTANT_VECTOR);
			result.Slice(sel, count);
		}
		REQUIRE(memory.GetReaders() == readers_before + 1);
		REQUIRE(result.GetValue(0) == expected);
	}
	REQUIRE(memory.GetReaders() == readers_before);
	con.Commit();
}

static unique_ptr<ColumnSegment> MakeRLETestSegment(DuckDB &db, const CompressionFunction &function,
                                                    const vector<uint16_t> &counts, idx_t row_count) {
	auto &buffers = BufferManager::GetBufferManager(*db.instance);
	auto &blocks = buffers.GetTemporaryBlockManager();
	auto segment = ColumnSegment::CreateTransientSegment(*db.instance, function, LogicalType::INTEGER,
	                                                     blocks.GetBlockSize(), blocks);
	const auto count_offset = sizeof(uint64_t) + counts.size() * sizeof(int32_t);
	const auto byte_size = count_offset + counts.size() * sizeof(uint16_t);
	segment->count = row_count;
	// Bound the reader to the encoded bytes, excluding allocator padding.
	segment->SetByteSize(NumericCast<uint32_t>(byte_size));
	auto handle = buffers.Pin(segment->GetBlockHandle());
	auto data = handle.GetDataMutable();
	Store<uint64_t>(count_offset, data);
	for (idx_t i = 0; i < counts.size(); i++) {
		Store<int32_t>(NumericCast<int32_t>(i + 1), data + sizeof(uint64_t) + i * sizeof(int32_t));
		Store<uint16_t>(counts[i], data + count_offset + i * sizeof(uint16_t));
	}
	return segment;
}

TEST_CASE("Retained RLE dictionaries survive selection reuse and scan destruction", "[storage][compression][rle]") {
	DuckDB db(nullptr);
	auto function = RLEFun::GetFunction(PhysicalType::INT32);
	const auto nullable = GENERATE(false, true);
	Vector first(LogicalType::INTEGER, 28), second(LogicalType::INTEGER, 24);
	{
		auto segment = MakeRLETestSegment(db, function, {0, 13, 0, 15, 12, 0, 16}, 56);
		if (nullable) {
			segment->GetStatsMutable().SetHasNull();
		} else {
			segment->GetStatsMutable().SetHasNoNull();
		}
		ColumnScanState state(nullptr, db.instance->GetContext());
		segment->InitializeScan(state);
		segment->Scan(state, 28, first, 0, ScanVectorType::SCAN_ENTIRE_VECTOR);
		REQUIRE(first.GetVectorType() == VectorType::DICTIONARY_VECTOR);
		const auto id = DictionaryVector::DictionaryId(first);
		REQUIRE(!id.empty());
		const auto &child = DictionaryVector::Child(first);
		REQUIRE(FlatVector::Validity(child).RowIsValid(child.size() - 1) == !nullable);
		state.offset_in_column = 28;
		segment->Scan(state, 24, second, 0, ScanVectorType::SCAN_ENTIRE_VECTOR);
		REQUIRE(second.GetVectorType() == VectorType::DICTIONARY_VECTOR);
		REQUIRE(DictionaryVector::DictionaryId(second) == id);
	}
	for (idx_t i = 0; i < 28; i++) {
		REQUIRE(first.GetValue(i) == Value::INTEGER(i < 13 ? 2 : 4));
	}
	for (idx_t i = 0; i < 24; i++) {
		REQUIRE(second.GetValue(i) == Value::INTEGER(i < 12 ? 5 : 7));
	}
}

template <class T>
static unique_ptr<ColumnSegment> MakeRLEPlaceholderSegment(DuckDB &db, const CompressionFunction &function,
                                                           const LogicalType &type, idx_t run_length) {
	auto &buffers = BufferManager::GetBufferManager(*db.instance);
	auto &blocks = buffers.GetTemporaryBlockManager();
	auto segment = ColumnSegment::CreateTransientSegment(*db.instance, function, type, blocks.GetBlockSize(), blocks);
	const idx_t entries = 21;
	const idx_t count_offset = AlignValue(sizeof(uint64_t) + entries * sizeof(T));
	segment->count = (entries - 1) * run_length;
	segment->SetByteSize(NumericCast<uint32_t>(count_offset + entries * sizeof(uint16_t)));
	segment->GetStatsMutable().SetHasNoNull();
	auto handle = buffers.Pin(segment->GetBlockHandle());
	auto data = handle.GetDataMutable();
	Store<uint64_t>(count_offset, data);
	for (idx_t i = 0; i < entries; i++) {
		Store<T>(i ? T((i - 1) % 2) : NullValue<T>(), data + sizeof(uint64_t) + i * sizeof(T));
		Store<uint16_t>(NumericCast<uint16_t>(i ? run_length : 0), data + count_offset + i * sizeof(uint16_t));
	}
	return segment;
}

static void CheckRLEFilterValues(DataChunk &args, ExpressionState &, Vector &result) {
	auto writer = FlatVector::Writer<bool>(result, args.size());
	for (idx_t i = 0; i < args.size(); i++) {
		const auto value = args.data[0].GetValue(i);
		REQUIRE(value.IsValid());
		if (value.IsNull()) {
			writer.WriteNull();
		} else {
			writer.WriteValue(true);
		}
	}
}

template <class T>
static void CheckRLEPlaceholder(DuckDB &db, Connection &con, const LogicalType &type) {
	INFO(type.ToString());
	auto compression = RLEFun::GetFunction(type.InternalType());
	ScalarFunction function("check_rle_values", {}, LogicalType::BOOLEAN, CheckRLEFilterValues);
	function.GetSignature().AddParameter("value", type);
	vector<unique_ptr<Expression>> arguments;
	arguments.push_back(make_uniq<BoundReferenceExpression>(type, 0));
	ExpressionFilter filter(
	    make_uniq<BoundFunctionExpression>(BoundScalarFunction(function), std::move(arguments), nullptr));
	for (const idx_t run_length : {1, 37}) {
		// A zero-length legacy run is unused even when statistics exclude row NULLs.
		auto segment = MakeRLEPlaceholderSegment<T>(db, compression, type, run_length);
		if (run_length == 37) {
			ColumnScanState scan(nullptr, db.instance->GetContext());
			segment->InitializeScan(scan);
			Vector result(type, 128);
			segment->Scan(scan, 128, result, 0, ScanVectorType::SCAN_ENTIRE_VECTOR);
			REQUIRE(result.GetVectorType() == VectorType::DICTIONARY_VECTOR);
			const auto &child = DictionaryVector::Child(result);
			REQUIRE_FALSE(FlatVector::Validity(child).RowIsValid(0));
			for (idx_t i = 1; i < child.size(); i++) {
				if (type.id() == LogicalTypeId::BOOLEAN) {
					// Check raw bytes before GetValue can read them as bool.
					const auto byte = FlatVector::GetData<int8_t>(child)[i];
					REQUIRE((byte == 0 || byte == 1));
				}
				REQUIRE(child.GetValue(i).IsValid());
			}
		}
		if (!compression.filter) {
			continue;
		}
		auto filter_state = TableFilterState::Initialize(*con.context, filter);
		REQUIRE(filter_state->can_cache);
		REQUIRE_FALSE(filter_state->Cast<ExpressionFilterState>().fast_executor);
		ColumnScanState state(nullptr, *con.context);
		segment->InitializeScan(state);
		const auto count = 20 * run_length;
		Vector result(type, count);
		FlatVector::SetSize(result, count_t(count));
		SelectionVector selection;
		auto selected_count = count;
		segment->Filter(state, count, result, selection, selected_count, filter, *filter_state);
		REQUIRE(selected_count == count);
		auto values = result.Values<T>();
		for (idx_t i = 0; i < selected_count; i++) {
			REQUIRE(selection.get_index(i) == i);
			REQUIRE(values[i].IsValid());
			REQUIRE(values[i].GetValue() == T((i / run_length) % 2));
		}
	}
}

TEST_CASE("RLE legacy placeholders remain safe in scans and filters", "[storage][compression][rle]") {
	DuckDB db(nullptr);
	Connection con(db);
	CheckRLEPlaceholder<int8_t>(db, con, LogicalType::BOOLEAN);
	CheckRLEPlaceholder<int16_t>(db, con, LogicalType::DECIMAL(4, 0));
	for (const auto &type : {LogicalType::TIME, LogicalType::TIME_NS, LogicalType::TIME_TZ}) {
		CheckRLEPlaceholder<int64_t>(db, con, type);
	}
}

TEST_CASE("Dictionary validity preserves ownership and dictionary entries", "[storage][compression][rle]") {
	SECTION("Shared and borrowed selections survive remapping") {
		const auto borrowed_selection = GENERATE(false, true);
		Vector result(LogicalType::INTEGER);
		{
			auto dictionary = DictionaryVector::CreateReusableDictionary(LogicalType::INTEGER, 3);
			dictionary->data.SetValue(0, Value::INTEGER(10));
			dictionary->data.SetValue(1, Value::INTEGER(20));
			dictionary->data.SetValue(2, Value(LogicalType::INTEGER));
			sel_t borrowed[3] = {0, 1, 2};
			SelectionVector indices(3);
			if (borrowed_selection) {
				indices.Initialize(borrowed, 3);
			}
			for (idx_t i = 0; i < 3; i++) {
				indices.set_index(i, i);
			}
			result.Dictionary(dictionary, indices, 3);
			ValidityMask validity(3);
			validity.SetInvalid(1);
			DictionaryVector::ApplyValidity(result, validity);
			REQUIRE(result.GetVectorType() == VectorType::DICTIONARY_VECTOR);
			REQUIRE(DictionaryVector::DictionaryId(result) == dictionary->id);
			REQUIRE(indices.get_index(1) == 1);
		}
		REQUIRE(result.GetValue(0) == Value::INTEGER(10));
		REQUIRE(result.GetValue(1).IsNull());
		REQUIRE(result.GetValue(2).IsNull());
	}

	SECTION("Reusing or extending a dictionary preserves the original entry and caches") {
		const auto null_index = GENERATE(0, 3);
		const auto value = Value("a string longer than the inline string storage");
		auto dictionary = DictionaryVector::CreateReusableGlobalDictionary(value.type(), 3);
		for (idx_t i = 0; i < 3; i++) {
			dictionary->data.SetValue(i, i == idx_t(null_index) ? Value(value.type()) : value);
		}
		SelectionVector indices(3);
		for (idx_t i = 0; i < 3; i++) {
			indices.set_index(i, i);
		}
		Vector result(value.type());
		result.Dictionary(dictionary, indices, 3);
		Vector original(value.type());
		original.Reference(result);
		REQUIRE(DictionaryVector::CanCacheHashes(result));
		const auto hashes = &DictionaryVector::GetCachedHashes(result);
		ValidityMask validity(3);
		validity.SetAllValid(3);
		DictionaryVector::ApplyValidity(result, validity);
		REQUIRE(result.GetBufferRef() == original.GetBufferRef());
		validity.SetInvalid(1);
		DictionaryVector::ApplyValidity(result, validity);
		REQUIRE(result.GetVectorType() == VectorType::DICTIONARY_VECTOR);
		result.Verify();
		if (null_index != 3) {
			REQUIRE(DictionaryVector::DictionaryId(result) == dictionary->id);
			REQUIRE(DictionaryVector::IsGlobalDictionary(result));
			REQUIRE(&DictionaryVector::GetCachedHashes(result) == hashes);
		} else {
			REQUIRE(DictionaryVector::Child(result).size() == 4);
			REQUIRE(DictionaryVector::DictionaryId(result).empty());
			REQUIRE_FALSE(DictionaryVector::IsGlobalDictionary(result));
		}
		REQUIRE(Value::NotDistinctFrom(result.GetValue(0), original.GetValue(0)));
		REQUIRE(result.GetValue(1).IsNull());
		REQUIRE(result.GetValue(2) == value);
		REQUIRE(original.GetValue(1) == value);
		REQUIRE(&DictionaryVector::GetCachedHashes(original) == hashes);
		REQUIRE(dictionary->data.size() == 3);
	}

	SECTION("An owned selection preserves the padding after a partial validity word") {
		auto dictionary = DictionaryVector::CreateReusableDictionary(LogicalType::INTEGER, 2);
		dictionary->data.SetValue(0, Value::INTEGER(42));
		dictionary->data.SetValue(1, Value(LogicalType::INTEGER));
		SelectionVector indices(128);
		for (idx_t i = 0; i < 128; i++) {
			indices.set_index(i, i < 65 ? 0 : 99);
		}
		const auto data = indices.data();
		Vector result(LogicalType::INTEGER);
		result.Dictionary(dictionary, indices, 65);
		indices = SelectionVector();
		ValidityMask validity(128);
		validity.SetAllInvalid(128);
		validity.SetValid(1);
		DictionaryVector::ApplyValidity(result, validity);
		REQUIRE(result.GetVectorType() == VectorType::DICTIONARY_VECTOR);
		REQUIRE(DictionaryVector::SelVector(result).data() == data);
		for (idx_t i = 0; i < 128; i++) {
			REQUIRE(data[i] == (i < 65 ? (i == 1 ? 0 : 1) : 99));
		}
	}
}

enum class RLEReadMode : uint8_t { FULL, PARTIAL, SELECT, SKIP, FILTER };

TEST_CASE("RLE validation covers batch boundaries before decoding", "[storage][compression][rle]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto function = RLEFun::GetFunction(PhysicalType::INT32);
	const auto read_mode =
	    GENERATE(RLEReadMode::FULL, RLEReadMode::PARTIAL, RLEReadMode::SELECT, RLEReadMode::SKIP, RLEReadMode::FILTER);

	for (idx_t entries : {31, 32, 33, 64, 65}) {
		for (bool zeros : {false, true}) {
			CAPTURE(entries, zeros);
			vector<uint16_t> counts(entries, 1);
			if (zeros) {
				counts[0] = 0;
				counts[entries - 1] = 0;
				if (entries > 32) {
					counts[31] = counts[32] = 0;
				}
			}
			vector<int32_t> expected;
			for (idx_t i = 0; i < counts.size(); i++) {
				if (counts[i]) {
					expected.push_back(NumericCast<int32_t>(i + 1));
				}
			}
			// Bytes after the last logical row are not another run to validate.
			counts.push_back(0);
			counts.push_back(65535);
			const auto row_count = expected.size();
			auto segment = MakeRLETestSegment(db, function, counts, row_count);
			ColumnScanState state(nullptr, *con.context);
			segment->InitializeScan(state);
			Vector result(LogicalType::INTEGER, row_count + 3);
			auto check = [&](idx_t offset, idx_t count, idx_t expected_offset) {
				auto values = result.Values<int32_t>();
				for (idx_t i = 0; i < count; i++) {
					REQUIRE(values[offset + i].GetValue() == expected[expected_offset + i]);
				}
			};

			switch (read_mode) {
			case RLEReadMode::FULL: {
				segment->Scan(state, row_count, result, 0, ScanVectorType::SCAN_ENTIRE_VECTOR);
				check(0, row_count, 0);
				break;
			}
			case RLEReadMode::PARTIAL: {
				const auto first = MinValue<idx_t>(31, row_count - 1);
				segment->Scan(state, first, result, 0, ScanVectorType::SCAN_FLAT_VECTOR);
				state.offset_in_column = first;
				segment->Scan(state, row_count - first, result, first, ScanVectorType::SCAN_FLAT_VECTOR);
				check(0, row_count, 0);
				break;
			}
			case RLEReadMode::SELECT: {
				SelectionVector selection(1);
				selection.set_index(0, 0);
				segment->Select(state, row_count - 1, result, selection, 1, 0, ScanVectorType::SCAN_FLAT_VECTOR);
				check(0, 1, 0);
				state.offset_in_column = row_count - 1;
				segment->Scan(state, 1, result, 1, ScanVectorType::SCAN_FLAT_VECTOR);
				check(1, 1, row_count - 1);
				break;
			}
			case RLEReadMode::SKIP: {
				state.offset_in_column = row_count - 1;
				segment->Skip(state);
				segment->Scan(state, 1, result, 0, ScanVectorType::SCAN_ENTIRE_VECTOR);
				check(0, 1, row_count - 1);
				break;
			}
			case RLEReadMode::FILTER: {
				auto filter =
				    ExpressionFilter::CreateComparisonFilter(ExpressionType::COMPARE_GREATERTHAN, Value::INTEGER(0));
				auto filter_state = TableFilterState::Initialize(*con.context, *filter);
				FlatVector::SetSize(result, count_t(row_count));
				SelectionVector selection;
				idx_t selected_count = row_count;
				segment->Filter(state, row_count, result, selection, selected_count, *filter, *filter_state);
				REQUIRE(selected_count == row_count);
				check(0, row_count, 0);
				break;
			}
			}
		}
	}
}

TEST_CASE("RLE filtering advances past a partially selected batch", "[storage][compression][rle]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto function = RLEFun::GetFunction(PhysicalType::INT32);
	vector<uint16_t> counts {0, 1, 9, 0, 1, 9, 0};
	auto segment = MakeRLETestSegment(db, function, counts, 20);
	ColumnScanState state(nullptr, *con.context);
	segment->InitializeScan(state);
	auto filter =
	    ExpressionFilter::CreateComparisonFilter(ExpressionType::COMPARE_GREATERTHANOREQUALTO, Value::INTEGER(3));
	const auto adaptive = GENERATE(false, true);
	if (adaptive) {
		filter = make_uniq<ExpressionFilter>(
		    CreateSelectivityOptionalFilterExpression(filter->expr->Copy(), LogicalType::INTEGER, 1.0f, 1));
	}
	auto filter_state = TableFilterState::Initialize(*con.context, *filter);
	REQUIRE(filter_state->can_cache);
	REQUIRE(filter_state->Cast<ExpressionFilterState>().can_cache_result == !adaptive);
	const idx_t prefix = GENERATE(0, 1, 5, 10);
	const auto incoming_selection = GENERATE(false, true);
	Vector result(LogicalType::INTEGER, 10);
	SelectionVector selection;
	if (incoming_selection) {
		selection.Initialize(10);
		for (idx_t row = 0; row < prefix; row++) {
			selection.set_index(row, row);
		}
	}
	idx_t selected_count = prefix;
	segment->Filter(state, 10, result, selection, selected_count, *filter, *filter_state);
	REQUIRE(selected_count == (prefix == 0 ? 0 : prefix - 1));
	{
		auto values = result.Values<int32_t>();
		for (idx_t row = 0; row < selected_count; row++) {
			REQUIRE(selection.get_index(row) == row + 1);
			REQUIRE(values[selection.get_index(row)].GetValue() == 3);
		}
	}
	state.offset_in_column = 10;
	result.Initialize();
	segment->Scan(state, 10, result, 0, ScanVectorType::SCAN_FLAT_VECTOR);
	auto values = result.Values<int32_t>();
	for (idx_t row = 0; row < 10; row++) {
		REQUIRE(values[row].GetValue() == (row == 0 ? 5 : 6));
	}
}

TEST_CASE("RLE filtering preserves selections retained by dictionary results",
          "[storage][compression][rle][buffer_ptr]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto function = RLEFun::GetFunction(PhysicalType::INT32);
	const idx_t batch_size = STANDARD_VECTOR_SIZE;
	const auto half_batch = NumericCast<uint16_t>(batch_size / 2);
	vector<uint16_t> counts {half_batch, half_batch, half_batch, half_batch};
	auto segment = MakeRLETestSegment(db, function, counts, 2 * batch_size);
	ColumnScanState state(nullptr, *con.context);
	segment->InitializeScan(state);
	auto filter = ExpressionFilter::CreateComparisonFilter(ExpressionType::COMPARE_GREATERTHAN, Value::INTEGER(1));
	auto filter_state = TableFilterState::Initialize(*con.context, *filter);
	Vector retained(LogicalType::INTEGER);
	{
		Vector first(LogicalType::INTEGER, batch_size);
		FlatVector::SetSize(first, count_t(batch_size));
		SelectionVector selection;
		idx_t selected_count = batch_size;
		segment->Filter(state, batch_size, first, selection, selected_count, *filter, *filter_state);
		REQUIRE(selected_count == half_batch);
		for (idx_t row = 0; row < selected_count; row++) {
			REQUIRE(first.GetValue(selection.get_index(row)) == Value::INTEGER(2));
		}
		// A flat companion column retains the filter's selection even when the filter emits a dictionary.
		Vector payload(LogicalType::INTEGER, batch_size);
		auto writer = FlatVector::Writer<int32_t>(payload, batch_size);
		for (idx_t row = 0; row < batch_size; row++) {
			writer.WriteValue(NumericCast<int32_t>(row));
		}
		retained.Slice(payload, selection, selected_count);
	}
	auto &retained_selection = DictionaryVector::SelVector(retained);
	REQUIRE(retained_selection.Capacity() >= batch_size);
	auto check_retained = [&]() {
		REQUIRE(retained.size() == half_batch);
		for (idx_t row = 0; row < half_batch; row++) {
			REQUIRE(retained_selection.get_index(row) == half_batch + row);
			REQUIRE(retained.GetValue(row) == Value::INTEGER(NumericCast<int32_t>(half_batch + row)));
		}
	};
	check_retained();

	state.offset_in_column = batch_size;
	Vector second(LogicalType::INTEGER, batch_size);
	FlatVector::SetSize(second, count_t(batch_size));
	SelectionVector selection;
	idx_t selected_count = batch_size;
	segment->Filter(state, batch_size, second, selection, selected_count, *filter, *filter_state);
	REQUIRE(selected_count == batch_size);
	for (idx_t row = 0; row < batch_size; row++) {
		REQUIRE(second.GetValue(row) == Value::INTEGER(row < half_batch ? 3 : 4));
	}
	check_retained();
}

TEST_CASE("Malformed RLE batches fail before unchecked run access", "[storage][compression][rle]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto function = RLEFun::GetFunction(PhysicalType::INT32);
	const auto read_mode =
	    GENERATE(RLEReadMode::FULL, RLEReadMode::PARTIAL, RLEReadMode::SELECT, RLEReadMode::SKIP, RLEReadMode::FILTER);

	for (idx_t entries : {31, 32, 33, 64, 65}) {
		for (int32_t corruption : {0, 1, 2}) {
			CAPTURE(entries, corruption);
			vector<uint16_t> counts(entries, 1);
			idx_t row_count = entries + 1;
			if (corruption == 1) {
				// A nonnegative batch cannot hide a run exceeding the logical remainder.
				counts[MinValue<idx_t>(31, entries - 1)] = 65535;
			} else if (corruption == 2) {
				std::fill(counts.begin(), counts.end(), 0);
			}
			auto segment = MakeRLETestSegment(db, function, counts, row_count);
			ColumnScanState state(nullptr, *con.context);
			segment->InitializeScan(state);
			Vector result(LogicalType::INTEGER, row_count);

			switch (read_mode) {
			case RLEReadMode::FULL: {
				REQUIRE_THROWS_WITH(segment->Scan(state, row_count, result, 0, ScanVectorType::SCAN_ENTIRE_VECTOR),
				                    Catch::Contains("Corrupted RLE segment:"));
				break;
			}
			case RLEReadMode::PARTIAL: {
				REQUIRE_THROWS_WITH(segment->Scan(state, row_count, result, 0, ScanVectorType::SCAN_FLAT_VECTOR),
				                    Catch::Contains("Corrupted RLE segment:"));
				break;
			}
			case RLEReadMode::SELECT: {
				SelectionVector selection(1);
				selection.set_index(0, 0);
				REQUIRE_THROWS_WITH(
				    segment->Select(state, row_count, result, selection, 1, 0, ScanVectorType::SCAN_FLAT_VECTOR),
				    Catch::Contains("Corrupted RLE segment:"));
				break;
			}
			case RLEReadMode::SKIP: {
				state.offset_in_column = row_count;
				REQUIRE_THROWS_WITH(segment->Skip(state), Catch::Contains("Corrupted RLE segment:"));
				break;
			}
			case RLEReadMode::FILTER: {
				auto filter =
				    ExpressionFilter::CreateComparisonFilter(ExpressionType::COMPARE_GREATERTHAN, Value::INTEGER(0));
				auto filter_state = TableFilterState::Initialize(*con.context, *filter);
				SelectionVector selection;
				idx_t selected_count = 1;
				REQUIRE_THROWS_WITH(
				    segment->Filter(state, 1, result, selection, selected_count, *filter, *filter_state),
				    Catch::Contains("Corrupted RLE segment:"));
				break;
			}
			}
		}
	}
}

TEST_CASE("Constant selection preserves the surrounding flat result", "[storage][compression]") {
	DuckDB db(nullptr);
	Vector result(LogicalType::INTEGER, 8);
	{
		auto writer = FlatVector::Writer<int32_t>(result, 8);
		for (int32_t i = 0; i < 8; i++) {
			writer.WriteValue(i);
		}
	}
	SelectionVector selection(2);
	selection.set_index(0, 1);
	selection.set_index(1, 6);
	ColumnScanState state(nullptr, db.instance->GetContext());

	SECTION("values") {
		auto function = ConstantFun::GetFunction(PhysicalType::INT32);
		auto stats = NumericStats::CreateEmpty(LogicalType::INTEGER);
		NumericStats::SetMin(stats, Value::INTEGER(42));
		NumericStats::SetMax(stats, Value::INTEGER(42));
		stats.SetHasNoNull();
		ColumnSegment segment(*db.instance, nullptr, ColumnSegmentType::PERSISTENT, 8, function, std::move(stats),
		                      INVALID_BLOCK, 0, 0);
		segment.Select(state, 8, result, selection, 2, 3, ScanVectorType::SCAN_FLAT_VECTOR);
		REQUIRE(result.GetVectorType() == VectorType::FLAT_VECTOR);
		auto values = result.Values<int32_t>();
		REQUIRE(values.size() == 8);
		for (idx_t i = 0; i < values.size(); i++) {
			REQUIRE(values[i].IsValid());
			REQUIRE(values[i].GetValue() == (i == 3 || i == 4 ? 42 : int32_t(i)));
		}
	}

	SECTION("validity") {
		auto function = ConstantFun::GetFunction(PhysicalType::BIT);
		auto stats = BaseStatistics::CreateEmpty(LogicalTypeId::VALIDITY);
		stats.SetHasNull();
		ColumnSegment segment(*db.instance, nullptr, ColumnSegmentType::PERSISTENT, 8, function, std::move(stats),
		                      INVALID_BLOCK, 0, 0);
		segment.Select(state, 8, result, selection, 2, 3, ScanVectorType::SCAN_FLAT_VECTOR);
		REQUIRE(result.GetVectorType() == VectorType::FLAT_VECTOR);
		auto values = result.Values<int32_t>();
		REQUIRE(values.size() == 8);
		for (idx_t i = 0; i < values.size(); i++) {
			REQUIRE(values[i].IsValid() == (i != 3 && i != 4));
			if (values[i].IsValid()) {
				REQUIRE(values[i].GetValue() == int32_t(i));
			}
		}
	}
}

TEST_CASE("ColumnData::Select lazily skips unmatched segments across boundaries", "[storage][compression]") {
	if (STANDARD_VECTOR_SIZE < 2048) {
		return;
	}
	const auto compression = GENERATE(string("dict_fsst"), string("uncompressed"));
	auto path = TestCreatePath("lazy_select_vector_" + compression + ".db");
	DeleteDatabase(path);

	auto expected_string = [](idx_t row) {
		string prefix = "row_" + std::to_string(row) + "_";
		string body;
		body.reserve(240);
		uint64_t x = row * 0x9e3779b97f4a7c15ULL + 1;
		for (idx_t j = 0; j < 240; j++) {
			x = x * 6364136223846793005ULL + 1442695040888963407ULL;
			body.push_back(static_cast<char>('a' + ((x >> 33) % 26)));
		}
		return prefix + body;
	};

	{
		DuckDB mem(nullptr);
		Connection con(mem);
		REQUIRE_NO_FAIL(con.Query("SET threads=1"));
		REQUIRE_NO_FAIL(con.Query("ATTACH '" + path + "' AS db (BLOCK_SIZE 16384)"));
		REQUIRE_NO_FAIL(con.Query("CREATE TABLE db.t (v VARCHAR USING COMPRESSION " + compression + ")"));
		Appender appender(con, "db", DEFAULT_SCHEMA, "t");
		for (idx_t i = 0; i < STANDARD_VECTOR_SIZE * 2; i++) {
			const auto val = expected_string(i);
			appender.AppendRow(string_t(val));
		}
		appender.Close();
		REQUIRE_NO_FAIL(con.Query("CHECKPOINT db"));
		REQUIRE_NO_FAIL(con.Query("DETACH db"));
	}

	DuckDB db(path);
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("SET threads=1"));
	con.BeginTransaction();
	auto &table =
	    Catalog::GetEntry<TableCatalogEntry>(*con.context, QualifiedName(INVALID_CATALOG, DEFAULT_SCHEMA, "t"))
	        .Cast<DuckTableEntry>();
	auto &column = table.GetStorage().GetRowGroupCollection()->GetRowGroup(0)->GetRawColumnData(0);

	vector<optional_ptr<SegmentNode<ColumnSegment>>> segs;
	for (auto node = column.GetSegmentTree().GetRootSegment(); node && segs.size() < 4;
	     node = column.GetSegmentTree().GetNextSegment(*node)) {
		segs.push_back(node);
	}
	REQUIRE(segs.size() == 4);
	REQUIRE(segs[3]->GetRowStart() + segs[3]->GetNode().count < STANDARD_VECTOR_SIZE);
	REQUIRE(segs[3]->GetNode().count >= 40);
	for (idx_t i = 0; i < 4; i++) {
		REQUIRE(segs[i]->GetNode().GetBlockHandle());
		for (idx_t j = i + 1; j < 4; j++) {
			REQUIRE(segs[i]->GetNode().GetBlockHandle()->BlockId() != segs[j]->GetNode().GetBlockHandle()->BlockId());
		}
	}

	auto readers = [&](idx_t seg_idx) {
		return segs[seg_idx]->GetNode().GetBlockHandle()->GetMemory().GetReaders();
	};
	int32_t base_readers[4];
	for (idx_t i = 0; i < 4; i++) {
		base_readers[i] = readers(i);
	}

	// Empty selection skips all segments without initializing any of them.
	{
		ColumnScanState state(nullptr, *con.context);
		state.Initialize(*con.context, column.type, nullptr);
		column.InitializeScan(state);
		Vector result(LogicalType::VARCHAR);
		SelectionVector empty_sel;
		column.Select(TransactionData::Unversioned(), 0, state, result, empty_sel, 0);
		REQUIRE(result.size() == 0);
		REQUIRE(state.offset_in_column == STANDARD_VECTOR_SIZE);
		REQUIRE_FALSE(state.initialized);
		REQUIRE_FALSE(state.scan_state);
		REQUIRE(state.previous_states.empty());
		for (idx_t i = 0; i < 4; i++) {
			REQUIRE(readers(i) == base_readers[i]);
		}

		result.Initialize();
		SelectionVector next_sel(1);
		next_sel.set_index(0, 5);
		column.Select(TransactionData::Unversioned(), 1, state, result, next_sel, 1);
		REQUIRE(result.size() == 1);
		REQUIRE(result.GetValue(0) == Value(expected_string(STANDARD_VECTOR_SIZE + 5)));
	}

	// Single hit in the first segment leaves all trailing segments uninitialized.
	{
		ColumnScanState state(nullptr, *con.context);
		state.Initialize(*con.context, column.type, nullptr);
		column.InitializeScan(state);
		Vector result(LogicalType::VARCHAR);
		SelectionVector sel(1);
		sel.set_index(0, 0);
		column.Select(TransactionData::Unversioned(), 0, state, result, sel, 1);
		REQUIRE(result.size() == 1);
		REQUIRE(result.GetValue(0) == Value(expected_string(0)));
		REQUIRE(state.offset_in_column == STANDARD_VECTOR_SIZE);
		REQUIRE_FALSE(state.initialized);
		REQUIRE(state.previous_states.empty());
		REQUIRE(readers(0) > base_readers[0]);
		REQUIRE(readers(1) == base_readers[1]);
		REQUIRE(readers(2) == base_readers[2]);
		REQUIRE(readers(3) == base_readers[3]);

		result.Initialize();
		sel.set_index(0, 7);
		column.Select(TransactionData::Unversioned(), 1, state, result, sel, 1);
		REQUIRE(result.size() == 1);
		REQUIRE(result.GetValue(0) == Value(expected_string(STANDARD_VECTOR_SIZE + 7)));
	}

	// Single hit in an interior segment skips both leading and trailing segments (stack rebase path).
	{
		ColumnScanState state(nullptr, *con.context);
		state.Initialize(*con.context, column.type, nullptr);
		column.InitializeScan(state);
		Vector result(LogicalType::VARCHAR);
		const idx_t target_row = segs[2]->GetRowStart() + 1;
		SelectionVector sel(1);
		sel.set_index(0, target_row);
		column.Select(TransactionData::Unversioned(), 0, state, result, sel, 1);
		REQUIRE(result.size() == 1);
		REQUIRE(result.GetValue(0) == Value(expected_string(target_row)));
		REQUIRE(state.offset_in_column == STANDARD_VECTOR_SIZE);
		REQUIRE_FALSE(state.initialized);
		REQUIRE(state.previous_states.empty());
		REQUIRE(readers(0) == base_readers[0]);
		REQUIRE(readers(1) == base_readers[1]);
		REQUIRE(readers(2) > base_readers[2]);
		REQUIRE(readers(3) == base_readers[3]);
	}

	// Non-adjacent hits exercise stack and heap rebasing, skipped interior segment, and pin lifetime.
	{
		ColumnScanState state(nullptr, *con.context);
		state.Initialize(*con.context, column.type, nullptr);
		column.InitializeScan(state);
		Vector result(LogicalType::VARCHAR);
		vector<idx_t> rows;
		rows.push_back(segs[0]->GetRowStart() + 1);
		rows.push_back(segs[2]->GetRowStart());
		rows.push_back(segs[2]->GetRowStart() + 2);
		for (idx_t i = 0; i < 35; i++) {
			rows.push_back(segs[3]->GetRowStart() + i);
		}
		SelectionVector sel(rows.size());
		for (idx_t i = 0; i < rows.size(); i++) {
			sel.set_index(i, rows[i]);
		}
		column.Select(TransactionData::Unversioned(), 0, state, result, sel, rows.size());
		REQUIRE(result.size() == rows.size());
		REQUIRE(state.offset_in_column == STANDARD_VECTOR_SIZE);
		REQUIRE_FALSE(state.initialized);
		REQUIRE(state.previous_states.size() == 2);
		REQUIRE(readers(0) > base_readers[0]);
		REQUIRE(readers(1) == base_readers[1]);
		REQUIRE(readers(2) > base_readers[2]);
		REQUIRE(readers(3) > base_readers[3]);
		for (idx_t i = 0; i < rows.size(); i++) {
			REQUIRE(result.GetValue(i) == Value(expected_string(rows[i])));
		}

		// Scanning the next vector releases all previous segment pins and resumes cleanly.
		result.Initialize();
		SelectionVector next_sel(1);
		next_sel.set_index(0, 11);
		column.Select(TransactionData::Unversioned(), 1, state, result, next_sel, 1);
		REQUIRE(result.size() == 1);
		REQUIRE(result.GetValue(0) == Value(expected_string(STANDARD_VECTOR_SIZE + 11)));
		REQUIRE(state.previous_states.empty());
		for (idx_t i = 0; i < 4; i++) {
			REQUIRE(readers(i) == base_readers[i]);
		}
	}

	con.Commit();
}

TEST_CASE("StandardColumnData::Select uses specialized select for dense uncompressed VARCHAR",
          "[storage][compression][uncompressed]") {
	if (STANDARD_VECTOR_SIZE < 16) {
		return;
	}
	DuckDB db(nullptr);
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("SET threads=1"));
	// Keep vector 0 within a single transient segment so both columns take the SCAN_ENTIRE_VECTOR path.
	REQUIRE_NO_FAIL(con.Query("SET initial_column_segment_size = 262144"));
	const string overflow_prefix(5000, 'a');
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE t AS SELECT i::INTEGER AS k, "
	                          "CASE WHEN i % 7 = 0 THEN NULL "
	                          "WHEN i % 5 = 0 THEN repeat('a', 5000) || i::VARCHAR "
	                          "WHEN i % 2 = 0 THEN 'non_inlined_prefix_' || i::VARCHAR "
	                          "ELSE 's' || i::VARCHAR END AS s "
	                          "FROM range(" +
	                          std::to_string(STANDARD_VECTOR_SIZE) + ") r(i)"));
	if (STANDARD_VECTOR_SIZE > 512) {
		REQUIRE_NO_FAIL(con.Query("SET initial_column_segment_size = 2048"));
		REQUIRE_NO_FAIL(con.Query("CREATE TABLE t_multi AS SELECT i::INTEGER AS k FROM range(" +
		                          std::to_string(STANDARD_VECTOR_SIZE) + ") r(i)"));
	}

	auto expected_string = [&](idx_t row) -> Value {
		if (row % 7 == 0) {
			return Value(LogicalType::VARCHAR);
		}
		if (row % 5 == 0) {
			return Value(overflow_prefix + std::to_string(row));
		}
		if (row % 2 == 0) {
			return Value("non_inlined_prefix_" + std::to_string(row));
		}
		return Value("s" + std::to_string(row));
	};

	con.BeginTransaction();
	auto &table =
	    Catalog::GetEntry<TableCatalogEntry>(*con.context, QualifiedName(INVALID_CATALOG, DEFAULT_SCHEMA, "t"))
	        .Cast<DuckTableEntry>();
	auto &rg = *table.GetStorage().GetRowGroupCollection()->GetRowGroup(0);
	REQUIRE(rg.count == STANDARD_VECTOR_SIZE);
	auto &col_int = rg.GetRawColumnData(0);
	auto &col_str = rg.GetRawColumnData(1);
	REQUIRE(col_int.GetCompressionFunction());
	REQUIRE(col_int.GetCompressionFunction()->type == CompressionType::COMPRESSION_UNCOMPRESSED);
	REQUIRE(col_int.GetCompressionFunction()->zero_copy_scan);
	REQUIRE(col_str.GetCompressionFunction());
	REQUIRE(col_str.GetCompressionFunction()->type == CompressionType::COMPRESSION_UNCOMPRESSED);
	REQUIRE_FALSE(col_str.GetCompressionFunction()->zero_copy_scan);

	// 50% and 80% selections both exceed ZERO_COPY_SCAN_SELECT_DENSITY (20%).
	for (const bool skip_overflow : {false, true}) {
		SelectionVector sel(STANDARD_VECTOR_SIZE);
		idx_t sel_count = 0;
		for (idx_t row = 0; row < STANDARD_VECTOR_SIZE; row++) {
			if (skip_overflow ? (row % 5 != 0) : (row % 2 == 0)) {
				sel.set_index(sel_count++, row);
			}
		}
		REQUIRE(sel_count * 5 > STANDARD_VECTOR_SIZE);

		ColumnScanState str_state(nullptr, *con.context);
		str_state.Initialize(*con.context, col_str.type, nullptr);
		col_str.InitializeScan(str_state);
		Vector str_result(LogicalType::VARCHAR);
		REQUIRE(col_str.GetVectorScanType(str_state, STANDARD_VECTOR_SIZE, str_result) ==
		        ScanVectorType::SCAN_ENTIRE_VECTOR);
		col_str.Select(TransactionData::Unversioned(), 0, str_state, str_result, sel, sel_count);
		REQUIRE(str_result.GetVectorType() == VectorType::FLAT_VECTOR);
		REQUIRE(bool(str_result.GetBufferRef()->GetAuxiliaryData()) == !skip_overflow);
		for (idx_t i = 0; i < sel_count; i++) {
			REQUIRE(Value::NotDistinctFrom(str_result.GetValue(i), expected_string(sel.get_index(i))));
		}

		// Fixed-size uncompressed columns still use zero-copy Scan + Slice above the density threshold.
		ColumnScanState int_state(nullptr, *con.context);
		int_state.Initialize(*con.context, col_int.type, nullptr);
		col_int.InitializeScan(int_state);
		Vector int_result(LogicalType::INTEGER);
		REQUIRE(col_int.GetVectorScanType(int_state, STANDARD_VECTOR_SIZE, int_result) ==
		        ScanVectorType::SCAN_ENTIRE_VECTOR);
		col_int.Select(TransactionData::Unversioned(), 0, int_state, int_result, sel, sel_count);
		REQUIRE(int_result.GetVectorType() == VectorType::DICTIONARY_VECTOR);
		REQUIRE(int_result.size() == sel_count);
		for (idx_t i = 0; i < sel_count; i++) {
			REQUIRE(int_result.GetValue(i) == Value::INTEGER(NumericCast<int32_t>(sel.get_index(i))));
		}
	}

	// Cross-segment fixed-size scans copy via ScanPartial, so dense selection gathers directly into a flat vector.
	if (STANDARD_VECTOR_SIZE > 512) {
		auto &multi_table = Catalog::GetEntry<TableCatalogEntry>(
		                        *con.context, QualifiedName(INVALID_CATALOG, DEFAULT_SCHEMA, "t_multi"))
		                        .Cast<DuckTableEntry>();
		auto &multi_col_int = multi_table.GetStorage().GetRowGroupCollection()->GetRowGroup(0)->GetRawColumnData(0);
		REQUIRE(multi_col_int.GetCompressionFunction());
		REQUIRE(multi_col_int.GetCompressionFunction()->zero_copy_scan);

		SelectionVector sel(STANDARD_VECTOR_SIZE);
		idx_t sel_count = 0;
		for (idx_t row = 0; row < STANDARD_VECTOR_SIZE; row += 2) {
			sel.set_index(sel_count++, row);
		}
		REQUIRE(sel_count * 5 > STANDARD_VECTOR_SIZE);

		ColumnScanState int_state(nullptr, *con.context);
		int_state.Initialize(*con.context, multi_col_int.type, nullptr);
		multi_col_int.InitializeScan(int_state);
		Vector int_result(LogicalType::INTEGER);
		REQUIRE(multi_col_int.GetVectorScanType(int_state, STANDARD_VECTOR_SIZE, int_result) ==
		        ScanVectorType::SCAN_FLAT_VECTOR);
		multi_col_int.Select(TransactionData::Unversioned(), 0, int_state, int_result, sel, sel_count);
		REQUIRE(int_result.GetVectorType() == VectorType::FLAT_VECTOR);
		REQUIRE(int_result.size() == sel_count);
		for (idx_t i = 0; i < sel_count; i++) {
			REQUIRE(int_result.GetValue(i) == Value::INTEGER(NumericCast<int32_t>(sel.get_index(i))));
		}
	}

	// An implicit full selection keeps the full-scan fast path and returns an unwrapped flat vector.
	{
		SelectionVector full_sel;
		ColumnScanState str_state(nullptr, *con.context);
		str_state.Initialize(*con.context, col_str.type, nullptr);
		col_str.InitializeScan(str_state);
		Vector str_result(LogicalType::VARCHAR);
		REQUIRE(col_str.GetVectorScanType(str_state, STANDARD_VECTOR_SIZE, str_result) ==
		        ScanVectorType::SCAN_ENTIRE_VECTOR);
		col_str.Select(TransactionData::Unversioned(), 0, str_state, str_result, full_sel, STANDARD_VECTOR_SIZE);
		REQUIRE(str_result.GetVectorType() == VectorType::FLAT_VECTOR);
		REQUIRE(str_result.size() == STANDARD_VECTOR_SIZE);
		for (idx_t i = 0; i < STANDARD_VECTOR_SIZE; i++) {
			REQUIRE(Value::NotDistinctFrom(str_result.GetValue(i), expected_string(i)));
		}
	}

	con.Commit();
}
