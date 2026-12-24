#include "catch.hpp"
#include "duckdb/common/vector/vector_iterator.hpp"
#include "test_helpers.hpp"

#include "duckdb/common/allocator.hpp"
#include "duckdb/common/vector_operations/vector_operations.hpp"
#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/common/vector/vector_writer.hpp"
#include "duckdb/execution/chunk_hasher.hpp"
#include "duckdb/execution/expression_executor.hpp"
#include "duckdb/function/scalar_function_input.hpp"
#include "duckdb/planner/expression/bound_conjunction_expression.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/planner/filter/table_filter_functions.hpp"
#include "duckdb/storage/statistics/base_statistics.hpp"

#include <atomic>
#include <thread>

using namespace duckdb;

TEST_CASE("Tuple Bloom pruning requires complete bounds and hashes keys in build order", "[filter][bloom_filter]") {
	DuckDB db(nullptr);
	Connection con(db);
	const vector<LogicalType> types {LogicalType::TINYINT, LogicalType::UBIGINT, LogicalType::INTEGER,
	                                 LogicalType::HUGEINT};
	const auto last = NumericLimits<uint64_t>::Maximum();
	auto first = BaseStatistics::FromConstant(Value::TINYINT(-8));
	first.Merge(BaseStatistics::FromConstant(Value::TINYINT(-1)));
	auto second = BaseStatistics::FromConstant(Value::UBIGINT(last - 3));
	second.Merge(BaseStatistics::FromConstant(Value::UBIGINT(last)));
	auto third = BaseStatistics::FromConstant(Value::INTEGER(42));
	third.Merge(BaseStatistics::FromConstant(Value::INTEGER(43)));
	auto fourth = BaseStatistics::FromConstant(Value::HUGEINT(-4));
	vector<optional_ptr<const BaseStatistics>> bounds {first, second, third, fourth};

	vector<unique_ptr<Expression>> refs;
	for (idx_t i = 0; i < types.size(); i++) {
		refs.push_back(make_uniq<BoundReferenceExpression>(types[i], i));
	}
	auto bitmap = make_shared_ptr<BloomFilter>();
	auto data = make_uniq<BloomFilterFunctionData>(bitmap, false, "tuple", LogicalType::HASH, 0, 0);
	BoundFunctionExpression expr(BoundScalarFunction(BloomFilterScalarFun::GetFunction(types)), std::move(refs),
	                             std::move(data));
	auto prune = [&]() {
		FunctionStatisticsPruneInput input(expr, expr.BindInfo().get(), bounds);
		return expr.Function().GetFilterPruneCallback()(input);
	};
	bitmap->Initialize(*con.context, 1);
	REQUIRE(prune() == FilterPropagateResult::NO_PRUNING_POSSIBLE);
	bitmap->Seal(*con.context);
	REQUIRE(prune() == FilterPropagateResult::FILTER_ALWAYS_FALSE); // 8 * 4 * 2 = 64
	bounds.pop_back();
	REQUIRE(prune() == FilterPropagateResult::NO_PRUNING_POSSIBLE);
	bounds.push_back(fourth);

	// Build with the vectorized join hash. The row group's last possible tuple must keep the group.
	DataChunk tuple;
	tuple.Initialize(*con.context, types, 1);
	tuple.data[0].SetValue(0, Value::TINYINT(-1));
	tuple.data[1].SetValue(0, Value::UBIGINT(last));
	tuple.data[2].SetValue(0, Value::INTEGER(43));
	tuple.data[3].SetValue(0, Value::HUGEINT(-4));
	tuple.SetChildCardinality(1);
	Vector hashes(LogicalType::HASH, 1);
	ChunkHasher::HashColumns(tuple, hashes);
	bitmap->Initialize(*con.context, 1);
	bitmap->InsertHashes(hashes);
	bitmap->Seal(*con.context);
	REQUIRE(prune() == FilterPropagateResult::NO_PRUNING_POSSIBLE);

	bitmap->Initialize(*con.context, 1);
	bitmap->Seal(*con.context);
	third.Merge(BaseStatistics::FromConstant(Value::INTEGER(105)));
	REQUIRE(prune() == FilterPropagateResult::FILTER_ALWAYS_FALSE); // 8 * 4 * 64 = 2,048
	third.Merge(BaseStatistics::FromConstant(Value::INTEGER(106)));
	REQUIRE(prune() == FilterPropagateResult::NO_PRUNING_POSSIBLE);

	// The budget applies to the product. Any single key can use all of it.
	first.Copy(BaseStatistics::FromConstant(Value::TINYINT(-1)));
	third.Copy(BaseStatistics::FromConstant(Value::INTEGER(43)));
	second.Merge(BaseStatistics::FromConstant(Value::UBIGINT(last - 2047)));
	REQUIRE(prune() == FilterPropagateResult::FILTER_ALWAYS_FALSE);
	bitmap->Initialize(*con.context, 1);
	bitmap->InsertHashes(hashes);
	bitmap->Seal(*con.context);
	REQUIRE(prune() == FilterPropagateResult::NO_PRUNING_POSSIBLE); // the final tuple is in the build
	bitmap->Initialize(*con.context, 1);
	bitmap->Seal(*con.context);
	second.Merge(BaseStatistics::FromConstant(Value::UBIGINT(last - 2048)));
	REQUIRE(prune() == FilterPropagateResult::NO_PRUNING_POSSIBLE); // 2,049
	second.Merge(BaseStatistics::FromConstant(Value::UBIGINT(0)));
	REQUIRE(prune() == FilterPropagateResult::NO_PRUNING_POSSIBLE);

	// All 256 signed TINYINT values fit, even though max - min doesn't fit in a TINYINT.
	first.Merge(BaseStatistics::FromConstant(Value::TINYINT(-128)));
	first.Merge(BaseStatistics::FromConstant(Value::TINYINT(127)));
	second.Copy(BaseStatistics::FromConstant(Value::UBIGINT(last)));
	third.Merge(BaseStatistics::FromConstant(Value::INTEGER(50)));
	REQUIRE(prune() == FilterPropagateResult::FILTER_ALWAYS_FALSE); // 256 * 8
	bitmap->Initialize(*con.context, 1);
	bitmap->InsertHashes(hashes);
	bitmap->Seal(*con.context);
	REQUIRE(prune() == FilterPropagateResult::NO_PRUNING_POSSIBLE);
	// NULL contributes one possible hash, even for a key with no numeric bounds.
	first.Copy(BaseStatistics::FromConstant(Value(types[0])));
	second.Copy(BaseStatistics::FromConstant(Value::UBIGINT(last)));
	third.Copy(BaseStatistics::FromConstant(Value::INTEGER(43)));
	fourth.Copy(BaseStatistics::FromConstant(Value(types[3])));
	tuple.data[0].SetValue(0, Value(types[0]));
	tuple.data[3].SetValue(0, Value(types[3]));
	ChunkHasher::HashColumns(tuple, hashes);
	bitmap->Initialize(*con.context, 1);
	bitmap->Seal(*con.context);
	REQUIRE(prune() == FilterPropagateResult::FILTER_ALWAYS_FALSE);
	bitmap->Initialize(*con.context, 1);
	bitmap->InsertHashes(hashes);
	bitmap->Seal(*con.context);
	REQUIRE(prune() == FilterPropagateResult::NO_PRUNING_POSSIBLE);
	// Preserve the numeric bounds so the mixed key must probe its NULL hash.
	first.Copy(BaseStatistics::FromConstant(Value::TINYINT(-1)));
	first.SetHasNull();
	bitmap->Initialize(*con.context, 1);
	bitmap->Seal(*con.context);
	REQUIRE(prune() == FilterPropagateResult::FILTER_ALWAYS_FALSE);
	bitmap->Initialize(*con.context, 1);
	bitmap->InsertHashes(hashes);
	bitmap->Seal(*con.context);
	REQUIRE(prune() == FilterPropagateResult::NO_PRUNING_POSSIBLE);

	// With a wider second key, the first cursor must advance from -1 to NULL.
	second.Merge(BaseStatistics::FromConstant(Value::UBIGINT(last - 2)));
	REQUIRE(prune() == FilterPropagateResult::NO_PRUNING_POSSIBLE);

	bitmap->Initialize(*con.context, 1);
	bitmap->Seal(*con.context);
	second.Merge(BaseStatistics::FromConstant(Value::UBIGINT(last - 63)));
	first.Merge(BaseStatistics::FromConstant(Value::TINYINT(-31)));
	REQUIRE(prune() == FilterPropagateResult::FILTER_ALWAYS_FALSE); // (31 values + NULL) * 64
	first.Merge(BaseStatistics::FromConstant(Value::TINYINT(-32)));
	REQUIRE(prune() == FilterPropagateResult::NO_PRUNING_POSSIBLE); // (32 values + NULL) * 64
}

TEST_CASE("Bloom sector indexing preserves concurrent inserts, folding and mapped probes", "[filter][bloom_filter]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto &context = *con.context;
	static constexpr idx_t LARGE_BUILD_COUNT = 1ULL << 19;
	static constexpr idx_t WORKER_COUNT = 4;
	static constexpr idx_t PROBE_COUNT = 2048;
	BloomFilter filter;

	for (const auto count : {idx_t(513), LARGE_BUILD_COUNT}) {
		CAPTURE(count);
		filter.Initialize(context, LARGE_BUILD_COUNT);
		vector<unique_ptr<Vector>> inputs;
		for (idx_t worker = 0; worker < WORKER_COUNT; worker++) {
			const auto begin = count * worker / WORKER_COUNT;
			const auto end = count * (worker + 1) / WORKER_COUNT;
			auto input = make_uniq<Vector>(LogicalType::HASH, end - begin);
			{
				auto writer = FlatVector::Writer<hash_t>(*input, count_t(end - begin));
				for (idx_t row = begin; row < end; row++) {
					writer.WriteValue(Hash(uint64_t(row * 2)));
				}
			}
			inputs.push_back(std::move(input));
		}
		std::atomic<idx_t> ready {0};
		std::atomic<bool> start {false};
		vector<std::thread> workers;
		for (idx_t worker = 0; worker < WORKER_COUNT; worker++) {
			workers.emplace_back([&, worker] {
				ready.fetch_add(1, std::memory_order_relaxed);
				while (!start.load(std::memory_order_acquire)) {
					std::this_thread::yield();
				}
				filter.InsertHashes(*inputs[worker]);
			});
		}
		while (ready.load(std::memory_order_relaxed) != WORKER_COUNT) {
			std::this_thread::yield();
		}
		start.store(true, std::memory_order_release);
		for (auto &worker : workers) {
			worker.join();
		}
		Vector boundary_hashes(LogicalType::HASH, 2);
		{
			auto writer = FlatVector::Writer<hash_t>(boundary_hashes, count_t(2));
			writer.WriteValue(0);
			writer.WriteValue(~uint64_t(0));
		}
		filter.InsertHashes(boundary_hashes);
		// The smaller build folds; the larger one keeps enough sectors to prefetch.
		filter.Seal(context);
		REQUIRE(filter.IsSealed());
		REQUIRE(filter.IsUseful());
		for (const auto &input : inputs) {
			for (const auto &hash : input->Values<hash_t>()) {
				REQUIRE(filter.LookupOne(hash.GetValue()));
			}
		}
		REQUIRE(filter.LookupOne(0));
		REQUIRE(filter.LookupOne(~uint64_t(0)));

		Vector probes(LogicalType::HASH, PROBE_COUNT);
		{
			auto writer = FlatVector::Writer<hash_t>(probes, count_t(PROBE_COUNT));
			for (idx_t row = 0; row < PROBE_COUNT; row++) {
				writer.WriteValue(Hash(uint64_t((row % count) * 2 + row % 2)));
			}
		}
		auto probe_hashes = probes.Values<hash_t>();
		vector<bool> original_membership;
		for (const auto &hash : probe_hashes) {
			original_membership.push_back(filter.LookupOne(hash.GetValue()));
		}
		auto primary = BufferAllocator::Get(context).AllocateHuge(filter.GetBitmapSize());
		filter.CopyBuffer(context, primary);
		filter.ReplaceBuffer(std::move(primary));
		auto replica = BufferAllocator::Get(context).AllocateHuge(filter.GetBitmapSize());
		filter.CopyBuffer(context, replica);
		filter.InstallReadCopy(std::move(replica));
		for (idx_t row = 0; row < PROBE_COUNT; row++) {
			for (idx_t copy = 0; copy < 2; copy++) {
				CHECK(filter.GetReadView(copy).LookupOne(probe_hashes[row].GetValue()) == original_membership[row]);
			}
		}
		SelectionVector input_sel(PROBE_COUNT), result_sel(PROBE_COUNT);
		for (idx_t row = 0; row < PROBE_COUNT; row++) {
			input_sel.set_index(row, (row * 73 + 19) % PROBE_COUNT);
		}
		for (bool mapped : {false, true}) {
			CAPTURE(mapped);
			vector<idx_t> expected;
			for (idx_t row = 0; row < PROBE_COUNT; row++) {
				const auto index = mapped ? input_sel.get_index(row) : row;
				if (filter.LookupOne(probe_hashes[index].GetValue())) {
					expected.push_back(row);
				}
			}
			REQUIRE(expected.size() >= PROBE_COUNT / 2);
			REQUIRE(expected.size() < PROBE_COUNT);
			const auto found = mapped ? filter.LookupHashes(probes, input_sel, result_sel, PROBE_COUNT)
			                          : filter.LookupHashes(probes, result_sel, PROBE_COUNT);
			REQUIRE(found == expected.size());
			for (idx_t row = 0; row < found; row++) {
				REQUIRE(result_sel.get_index(row) == expected[row]);
			}
		}
	}
}

TEST_CASE("Bloom filter selection preserves NULL policy and mapped rows", "[filter][bloom_filter]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto &context = *con.context;

	Vector build_keys(LogicalType::BIGINT, 2);
	build_keys.SetValue(0, Value(LogicalType::BIGINT));
	build_keys.SetValue(1, Value::BIGINT(11));
	FlatVector::SetSize(build_keys, count_t(2));
	Vector hashes(LogicalType::HASH, 2);
	VectorOperations::Hash(build_keys, hashes, 2);
	const vector<Value> values = {Value::BIGINT(11), Value(LogicalType::BIGINT), Value::BIGINT(22),
	                              Value::BIGINT(11), Value(LogicalType::BIGINT), Value::BIGINT(22),
	                              Value::BIGINT(11), Value::BIGINT(22)};
	const auto count = values.size();
	Vector keys(LogicalType::BIGINT, count);
	for (idx_t i = 0; i < count; i++) {
		keys.SetValue(i, values[i]);
	}
	FlatVector::SetSize(keys, count_t(count));
	SelectionVector dictionary_sel(count);
	SelectionVector input_sel(count);
	for (idx_t i = 0; i < count; i++) {
		dictionary_sel.set_index(i, (3 * i + 1) % count);
		input_sel.set_index(i, count - i - 1);
	}

	for (bool contains_null_hash : {false, true}) {
		auto filter = make_shared_ptr<BloomFilter>();
		filter->Initialize(context, 2);
		SelectionVector build_sel(2);
		build_sel.set_index(0, 1);
		build_sel.set_index(1, 0);
		// With the NULL hash present, only the explicit NULL policy can reject it.
		filter->InsertHashes(hashes, build_sel, contains_null_hash ? 2 : 1);
		filter->Seal(context);
		REQUIRE(filter->LookupOne(hashes.GetValue(0).GetValue<hash_t>()) == contains_null_hash);
		REQUIRE_FALSE(filter->LookupOne(Hash(int64_t(22))));

		for (bool filters_null_values : {false, true}) {
			vector<unique_ptr<Expression>> children;
			children.push_back(make_uniq<BoundReferenceExpression>(LogicalType::BIGINT, 0ULL));
			BoundFunctionExpression expr(
			    BoundScalarFunction(BloomFilterScalarFun::GetFunction(LogicalType::BIGINT)), std::move(children),
			    make_uniq<BloomFilterFunctionData>(filter, filters_null_values, "k", LogicalType::BIGINT, 0.0f, 0ULL));
			auto prune = [&](const BaseStatistics &stats) {
				vector<optional_ptr<const BaseStatistics>> bounds {&stats};
				FunctionStatisticsPruneInput input(expr, expr.BindInfo().get(), bounds);
				return BloomFilterScalarFun::FilterPrune(input);
			};
			auto null_stats = BaseStatistics::FromConstant(Value(LogicalType::BIGINT));
			REQUIRE(prune(null_stats) == (filters_null_values ? FilterPropagateResult::FILTER_ALWAYS_FALSE
			                                                  : FilterPropagateResult::FILTER_ALWAYS_TRUE));
			auto matched_stats = BaseStatistics::FromConstant(Value::BIGINT(11));
			matched_stats.SetHasNull();
			REQUIRE(prune(matched_stats) == (filters_null_values ? FilterPropagateResult::NO_PRUNING_POSSIBLE
			                                                     : FilterPropagateResult::FILTER_ALWAYS_TRUE));

			ExpressionExecutor executor(context, expr);

			for (bool dictionary : {false, true}) {
				DataChunk input;
				input.Initialize(context, {LogicalType::BIGINT}, count);
				if (dictionary) {
					input.data[0].Slice(keys, dictionary_sel, count);
				} else {
					input.data[0].Reference(keys);
				}
				input.CheckCardinality(count);

				for (bool mapped : {false, true}) {
					CAPTURE(contains_null_hash, filters_null_values, dictionary, mapped);
					vector<idx_t> expected_true, expected_false;
					for (idx_t i = 0; i < count; i++) {
						const auto row = mapped ? input_sel.get_index(i) : i;
						const auto value = input.GetValue(0, row);
						const auto passed = value.IsNull() ? !filters_null_values : value.GetValue<int64_t>() == 11;
						(passed ? expected_true : expected_false).push_back(row);
					}
					SelectionVector true_sel(count), false_sel(count);
					const auto true_count =
					    executor.SelectExpression(input, &true_sel, &false_sel, mapped ? &input_sel : nullptr, count);
					REQUIRE(true_count == expected_true.size());
					for (idx_t i = 0; i < true_count; i++) {
						REQUIRE(true_sel.get_index(i) == expected_true[i]);
					}
					for (idx_t i = 0; i < count - true_count; i++) {
						REQUIRE(false_sel.get_index(i) == expected_false[i]);
					}
				}
			}
		}
	}
}

TEST_CASE("Tuple Bloom disjunction preserves selections when an arm pauses or keys are constant",
          "[filter][bloom_filter]") {
	DuckDB db(nullptr);
	Connection con(db);
	const vector<LogicalType> types {LogicalType::INTEGER, LogicalType::INTEGER};
	DataChunk input;
	input.Initialize(*con.context, types, 3);
	for (idx_t row = 0; row < 3; row++) {
		input.data[0].SetValue(row, Value::INTEGER(NumericCast<int32_t>(row)));
		input.data[1].SetValue(row, Value::INTEGER(42));
	}
	input.SetChildCardinality(3);
	Vector hashes(LogicalType::HASH, 3);
	ChunkHasher::HashColumns(input, hashes);
	auto make_arm = [&](idx_t row) {
		auto filter = make_shared_ptr<BloomFilter>();
		filter->Initialize(*con.context, 1);
		SelectionVector build_sel(1);
		build_sel.set_index(0, row);
		filter->InsertHashes(hashes, build_sel, 1);
		filter->Seal(*con.context);
		REQUIRE_FALSE(filter->LookupOne(hashes.GetValue(1).GetValue<hash_t>()));
		vector<unique_ptr<Expression>> keys;
		for (idx_t i = 0; i < types.size(); i++) {
			keys.push_back(make_uniq<BoundReferenceExpression>(types[i], i));
		}
		return make_uniq<BoundFunctionExpression>(
		    BoundScalarFunction(BloomFilterScalarFun::GetFunction(types)), std::move(keys),
		    make_uniq<BloomFilterFunctionData>(filter, false, "tuple", LogicalType::HASH, 0.4f, 2ULL));
	};
	BoundConjunctionExpression expr(ExpressionType::CONJUNCTION_OR, make_arm(2), make_arm(0));
	SelectionVector selection(3), matches(3), misses(3);
	selection.set_index(0, 2);
	selection.set_index(1, 0);
	selection.set_index(2, 1);
	SECTION("The second arm sees only the two misses from the first arm") {
		ExpressionExecutor executor(*con.context, expr);
		ExpressionExecutor first(*con.context, *expr.GetChildren()[0]);
		ExpressionExecutor second(*con.context, *expr.GetChildren()[1]);
		SelectionVector first_misses(3), ordinary_misses(3);
		bool paused = false;
		bool resumed = false;
		for (idx_t chunk = 0; chunk < 20; chunk++) {
			CAPTURE(chunk);
			auto count = executor.SelectExpression(input, &matches, &misses, &selection, 3);
			// Evaluate the arms separately to check the shared path against ordinary short-circuit OR.
			auto first_count = first.SelectExpression(input, nullptr, &first_misses, &selection, 3);
			auto second_count =
			    second.SelectExpression(input, nullptr, &ordinary_misses, &first_misses, 3 - first_count);
			REQUIRE(count == first_count + second_count);
			CHECK(matches.get_index(0) == 0);
			if (count == 3) {
				paused = true;
				CHECK(matches.get_index(1) == 1);
				CHECK(matches.get_index(2) == 2);
			} else {
				REQUIRE(count == 2);
				resumed = resumed || paused;
				CHECK(matches.get_index(1) == 2);
				CHECK(misses.get_index(0) == 1);
				CHECK(ordinary_misses.get_index(0) == 1);
			}
		}
		REQUIRE(resumed);
	}
	SECTION("Constant tuple matches either arm or neither") {
		input.data[1].Reference(Value::INTEGER(42), count_t(3));
		for (int32_t key : {0, 1, 2}) {
			CAPTURE(key);
			input.data[0].Reference(Value::INTEGER(key), count_t(3));
			ExpressionExecutor executor(*con.context, expr);
			auto count = executor.SelectExpression(input, &matches, &misses, &selection, 3);
			REQUIRE(count == (key == 1 ? 0 : 3));
			for (idx_t i = 0; i < 3; i++) {
				if (key == 1) {
					CHECK(misses.get_index(i) == selection.get_index(i));
				} else {
					CHECK(matches.get_index(i) == i);
				}
			}
		}
	}
}
