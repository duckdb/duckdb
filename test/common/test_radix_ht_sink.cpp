#include "catch.hpp"
#include "duckdb/function/aggregate_state.hpp"
#include "duckdb.hpp"
#include "duckdb/common/limits.hpp"
#include "duckdb/common/thread.hpp"
#include "duckdb/common/unordered_set.hpp"
#include "duckdb/common/radix_partitioning.hpp"
#include "duckdb/execution/aggregate/aggregate_state_spilling.hpp"
#include "duckdb/main/client_context_state.hpp"
#include "duckdb/main/config.hpp"
#include <chrono>
#include "duckdb/storage/block_allocator.hpp"
#include "duckdb/storage/buffer_manager.hpp"
#include "duckdb/common/types/hash.hpp"
#include "duckdb/common/helper.hpp"
#include "duckdb/common/types/row/tuple_data_iterator.hpp"
#include "duckdb/common/vector/vector_iterator.hpp"
#include "duckdb/common/vector/vector_writer.hpp"
#include "duckdb/execution/aggregate/radix_ht_adaptivity.hpp"
#include "duckdb/execution/aggregate/radix_ht_sink_state.hpp"
#include "duckdb/parallel/thread_context.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/planner/operator/logical_aggregate.hpp"
#include "test_exception_matcher.hpp"
#include "test_helpers.hpp"
#include <future>
#include <type_traits>

namespace duckdb {

class RadixSinkFixture {
public:
	RadixSinkFixture(const string &memory_limit, bool aggregate = false,
	                 const LogicalType &group_type = LogicalType::VARCHAR, idx_t workers = 4,
	                 const string &aggregate_expression = "string_agg(i::VARCHAR)",
	                 std::function<void(BoundAggregateExpression &)> configure_aggregate = nullptr,
	                 optional_ptr<DBConfig> config = nullptr)
	    : db(nullptr, config.get()), con(db), thread(*con.context), context(*con.context, thread, nullptr) {
		REQUIRE_NO_FAIL(
		    con.Query("SET threads=" + std::to_string(workers) + "; SET memory_limit='" + memory_limit + "';"));
		REQUIRE_NO_FAIL(
		    con.Query("SET temp_directory = " + Value(TestCreatePath("radix_ht_sink_spill")).ToSQLString()));
		vector<unique_ptr<Expression>> groups;
		groups.push_back(make_uniq<BoundReferenceExpression>(group_type, 0));
		vector<unique_ptr<Expression>> aggregates;
		if (aggregate) {
			auto plan = TestExtractPlan(con, "SELECT i::VARCHAR k, " + aggregate_expression +
			                                     " FROM range(10) t(i) GROUP BY k");
			optional_ptr<LogicalOperator> aggr = plan.get();
			while (aggr->type != LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
				aggr = aggr->children[0].get();
			}
			aggregates.push_back(aggr->expressions[0]->Copy());
			if (configure_aggregate) {
				configure_aggregate(aggregates.back()->Cast<BoundAggregateExpression>());
			}
			filter.push_back(0);
			payload.Initialize(Allocator::Get(*con.context), {LogicalType::VARCHAR});
			SetPayload(Value(LogicalType::VARCHAR));
		}
		op.InitializeGroupby(std::move(groups), std::move(aggregates), {});
		grouping_set.insert(ProjectionIndex(0));
		radix = make_uniq<RadixPartitionedHashTable>(grouping_set, op, TupleDataValidityType::CAN_HAVE_NULL_VALUES);
		global = radix->GetGlobalSinkState(*con.context);
		for (idx_t i = 0; i < workers; i++) {
			locals.push_back(radix->GetLocalSinkState(context));
		}
		chunk.Initialize(Allocator::Get(*con.context), {group_type});
	}

public:
	//! Access and drive the sink/source states.
	RadixHTGlobalSinkState &Global() {
		return global->Cast<RadixHTGlobalSinkState>();
	}

	RadixHTLocalSinkState &Local(idx_t index = 0) {
		return locals[index]->Cast<RadixHTLocalSinkState>();
	}

	void Keys(idx_t offset, idx_t distinct, idx_t width = 0, bool random = false) {
		chunk.Reset();
		{
			auto writer = FlatVector::Writer<string_t>(chunk.data[0], STANDARD_VECTOR_SIZE);
			for (idx_t i = 0; i < STANDARD_VECTOR_SIZE; i++) {
				const auto row = offset + i;
				const auto key = (random ? Hash(row) : row) % distinct;
				const auto text = string(width, 'x') + std::to_string(key);
				writer.WriteValue(string_t(text));
			}
		}
		chunk.CheckCardinality(STANDARD_VECTOR_SIZE);
	}

	void SetPayload(const Value &value) {
		payload.data[0].Reference(value, count_t(STANDARD_VECTOR_SIZE));
		payload.CheckCardinality(STANDARD_VECTOR_SIZE);
	}

	void Sink(idx_t index = 0) {
		OperatorSinkInput input {*global, *locals[index], interrupt};
		radix->Sink(context, chunk, input, payload, filter);
	}

	void Combine(idx_t index) {
		radix->Combine(context, *global, *locals[index]);
	}

	idx_t ScanGroupCount(optional_ptr<const Value> expected_aggregate = nullptr) {
		radix->Finalize(*con.context, *global);
		radix->MaxThreads(*global);
		auto source = radix->GetGlobalSourceState(*con.context);
		auto local_source = radix->GetLocalSourceState(context);
		OperatorSourceInput input {*source, *local_source, interrupt};
		DataChunk output;
		auto types = chunk.GetTypes();
		types.insert(types.end(), op.aggregate_return_types.begin(), op.aggregate_return_types.end());
		output.Initialize(Allocator::Get(*con.context), types);
		idx_t count = 0;
		while (true) {
			output.Reset();
			const auto result = radix->GetData(context, output, *global, input);
			REQUIRE(result != SourceResultType::BLOCKED);
			if (expected_aggregate) {
				for (idx_t row = 0; row < output.size(); row++) {
					REQUIRE(output.GetValue(1, row) == *expected_aggregate);
				}
			}
			count += output.size();
			if (result == SourceResultType::FINISHED) {
				return count;
			}
		}
	}

public:
	DuckDB db;
	Connection con;
	ThreadContext thread;
	ExecutionContext context;
	InterruptState interrupt;
	GroupedAggregateData op;
	GroupingSet grouping_set;
	unique_ptr<RadixPartitionedHashTable> radix;
	unique_ptr<GlobalSinkState> global;
	vector<unique_ptr<LocalSinkState>> locals;
	DataChunk chunk;
	DataChunk payload;
	unsafe_vector<idx_t> filter;
};

// Count the arena in the sink-wide total, as the sink does after each chunk
static void CountArenaSize(RadixHTGlobalSinkState &global, RadixHTLocalSinkState &local) {
	const auto arena_size = local.ht->GetAggregateAllocator()->AllocationSize();
	global.total_arena_size += arena_size - local.counted_arena_size;
	local.last_arena_delta = arena_size - MinValue(arena_size, local.counted_arena_size);
	local.counted_arena_size = arena_size;
}

static idx_t PublishedNativeCount(RadixHTGlobalSinkState &global) {
	idx_t count = 0;
	for (auto &input : global.contributions) {
		count += input->NativeCount();
	}
	return count;
}

// Sink unique groups under a bumped arena total until the first export, return the rows sunk
static idx_t SinkUntilExport(RadixSinkFixture &fixture) {
	auto &global = fixture.Global();
	auto &local = fixture.Local();
	idx_t offset = 0;
	const auto bump = global.ArenaBudget();
	global.total_arena_size += bump;
	for (idx_t round = 0; round < 256 && local.contribution->exported_bytes == 0; round++) {
		fixture.Keys(offset, NumericLimits<idx_t>::Maximum());
		fixture.Sink();
		offset += STANDARD_VECTOR_SIZE;
	}
	global.total_arena_size -= bump;
	REQUIRE(local.contribution->exported_bytes > 0);
	return offset;
}

static void ExportTestData(RadixSinkFixture &fixture, idx_t worker, idx_t bits) {
	auto &local = fixture.Local(worker);
	auto &context = *fixture.con.context;
	auto &plan = *fixture.Global().spill_plan;
	auto data = local.ht->AcquireData();
	unique_ptr<AggregateStateExporter> exporter;
	auto &bucket = local.contribution->exported[bits];
	bucket.resize(idx_t(1) << bits);
	const auto export_partition = [&](AggregateData &input, idx_t index) {
		if (!input.Rows().Count()) {
			return;
		}
		if (!exporter) {
			// Exercise partial batches and a short final batch independently of memory policy.
			exporter = make_uniq<AggregateStateExporter>(context, plan, input.Rows(),
			                                             MinValue<idx_t>(3, STANDARD_VECTOR_SIZE));
		}
		auto exported = make_uniq<ColumnDataCollection>(BufferManager::GetBufferManager(context), plan.exported_types);
		exporter->Export(input.Rows(), *exported);
		local.contribution->exported_bytes += exported->SizeInBytes();
		bucket[index].push_back(std::move(exported));
	};
	for (auto &input : data) {
		REQUIRE(input.radix_bits <= bits);
		if (input.radix_bits == bits) {
			export_partition(*input.data, input.partition_index);
		} else {
			auto children = input.data->Repartition(context, input.radix_bits, input.partition_index, bits);
			for (idx_t i = 0; i < children.size(); i++) {
				export_partition(*children[i], input.partition_index * children.size() + i);
			}
		}
	}
	local.ht->ReleaseAggregateAllocator();
}

TEST_CASE("A reused aggregate sink sizes its pointer table from the combined groups", "[radix_ht_sink]") {
	RadixSinkFixture fixture("128MB", false, LogicalType::VARCHAR, 1);
	for (const idx_t chunks : {4, 1}) {
		const auto groups = chunks * STANDARD_VECTOR_SIZE;
		for (idx_t offset = 0; offset < groups; offset += STANDARD_VECTOR_SIZE) {
			fixture.Keys(offset, groups);
			fixture.Sink();
		}
		fixture.Combine(0);
		REQUIRE(fixture.Global().contributions.front()->CanScanDirectly());
		REQUIRE(fixture.ScanGroupCount() == groups);
		fixture.radix->ResetGlobalSinkState(*fixture.con.context, *fixture.global, 1);
		fixture.radix->ResetLocalSinkState(fixture.context, *fixture.global, *fixture.locals[0]);
		REQUIRE(fixture.Local().ht->Capacity() == GroupedAggregateHashTable::GetCapacityForCount(groups));
	}
}

TEST_CASE("New aggregate input adopts a wider radix layout after abandonment", "[radix_ht_sink]") {
	RadixSinkFixture fixture("512MB", true, LogicalType::VARCHAR, 4, "count(*)");
	fixture.Keys(0, STANDARD_VECTOR_SIZE);
	fixture.Sink();
	auto &local = fixture.Local();
	auto &ht = *local.ht;
	const auto old_bits = ht.GetRadixBits();
	const auto tuple_bytes = ht.GetTupleAllocationSize();
	fixture.Global().config.SetRadixBits(old_bits + 1);
	local.local_sink_capacity = STANDARD_VECTOR_SIZE;
	fixture.Sink();
	REQUIRE(ht.GetRadixBits() > old_bits);
	REQUIRE(local.contribution->MaximumRadixBits() == old_bits);
	REQUIRE(local.GetSizeInBytes() == ht.GetSizeInBytes() + tuple_bytes);
	REQUIRE(local.GetMaterializedCount() == STANDARD_VECTOR_SIZE);
	local.local_sink_capacity = ht.Capacity();
	fixture.Sink();
	REQUIRE(local.GetMaterializedCount() == 2 * idx_t(STANDARD_VECTOR_SIZE));
	fixture.Combine(0);
	REQUIRE_FALSE(fixture.Global().contributions.front()->CanScanDirectly());
	REQUIRE(fixture.ScanGroupCount(Value::BIGINT(3)) == STANDARD_VECTOR_SIZE);
}

TEST_CASE("Aggregate publication leaves earlier contributions at their physical width", "[radix_ht_sink]") {
	RadixSinkFixture fixture("512MB", true, LogicalType::VARCHAR, 4, "count(*)");
	fixture.Keys(0, STANDARD_VECTOR_SIZE, 128);
	fixture.Sink(0);
	fixture.Sink(1);
	fixture.Combine(0);
	auto &global = fixture.Global();
	const auto width = global.contributions.front()->MaximumRadixBits();
	global.config.SetRadixBits(width + 1);
	fixture.Combine(1);
	REQUIRE(global.contributions.front()->MaximumRadixBits() == width);
	REQUIRE(PublishedNativeCount(global) == 2 * STANDARD_VECTOR_SIZE);
	const auto expected = Value::BIGINT(2);
	REQUIRE(fixture.ScanGroupCount(expected) == STANDARD_VECTOR_SIZE);
}

TEST_CASE("Final aggregate partitions align native rows, exported states and the sink target", "[radix_ht_sink]") {
	for (const idx_t widest : {idx_t(0), idx_t(1), idx_t(2), idx_t(3)}) {
		CAPTURE(widest);
		RadixSinkFixture fixture("512MB", true);
		auto &global = fixture.Global();
		global.temporary_memory_state->SetRemainingSizeAndUpdateReservation(fixture.con.context->GetContext(),
		                                                                    128 * 1024 * 1024);
		const Value payload(string(40, 'p'));
		fixture.SetPayload(payload);
		const auto group_count = widest == 3 ? MaxValue<idx_t>(2048, STANDARD_VECTOR_SIZE) : STANDARD_VECTOR_SIZE;
		const idx_t native_bits = widest == 0 ? 4 : 2;
		const idx_t exported_bits = widest == 3 ? 8 : (widest == 1 ? 4 : 2);
		fixture.Local(0).local_sink_capacity = global.config.sink_capacity;
		fixture.Local(0).ht = fixture.radix->CreateHT(*fixture.con.context, global.config.sink_capacity, native_bits);
		fixture.Local(1).local_sink_capacity = global.config.sink_capacity;
		fixture.Local(1).ht = fixture.radix->CreateHT(*fixture.con.context, global.config.sink_capacity, exported_bits);
		for (idx_t offset = 0; offset < group_count; offset += STANDARD_VECTOR_SIZE) {
			fixture.Keys(offset, group_count, 128);
			fixture.Sink(0);
			fixture.Sink(1);
		}
		auto &ht = *fixture.Local(0).ht;
		fixture.Local(0).contribution->Append(ht);
		global.retained_arena_size = ht.GetAggregateAllocator()->AllocationSize();
		global.contributions.push_back(std::move(fixture.Local(0).contribution));
		ExportTestData(fixture, 1, exported_bits);
		global.contributions.push_back(std::move(fixture.Local(1).contribution));
		if (widest == 2) {
			global.config.SetRadixBits(4);
			REQUIRE(global.config.GetRadixBits() == 4);
		}
		if (widest == 3) {
			// A direct 4-to-256 split needs 64 pairs of row/heap buffers, exceeding this limit.
			fixture.locals[0].reset();
			fixture.locals[1].reset();
			REQUIRE_NO_FAIL(fixture.con.Query("SET memory_limit='16MB'"));
		}
		const Value expected(payload.ToString() + "," + payload.ToString());
		REQUIRE(fixture.ScanGroupCount(expected) == group_count);
		REQUIRE(global.partitions.size() == (widest == 3 ? 256 : 16));
	}
}

TEST_CASE("Late aggregate state spilling grows past an earlier native combine", "[radix_ht_sink]") {
	RadixSinkFixture fixture("64MB", true);
	auto &global = fixture.Global();
	const auto group_count = MaxValue<idx_t>(2048, STANDARD_VECTOR_SIZE);
	const idx_t late_rounds = 64;
	const string payload(512 * 1024 / group_count, 'p');
	fixture.SetPayload(Value(payload));
	const auto sink_round = [&](idx_t worker) {
		for (idx_t offset = 0; offset < group_count; offset += STANDARD_VECTOR_SIZE) {
			fixture.Keys(offset, group_count, 256);
			fixture.Sink(worker);
		}
	};
	sink_round(0);
	fixture.Combine(0);
	REQUIRE(PublishedNativeCount(global) == group_count);
	REQUIRE_FALSE(global.external);
	REQUIRE(global.retained_arena_size.load() > 0);
	fixture.locals[0].reset();
	const auto native_bits = global.contributions.front()->MaximumRadixBits();
	for (idx_t repeat = 0; repeat < late_rounds; repeat++) {
		sink_round(1);
	}
	REQUIRE(global.external);
	REQUIRE(fixture.Local(1).contribution->exported_bytes > 0);
	REQUIRE(global.contributions.front()->MaximumRadixBits() == native_bits);
	fixture.Combine(1);
	string expected = payload;
	for (idx_t repeat = 0; repeat < late_rounds; repeat++) {
		expected += "," + payload;
	}
	const Value expected_value(expected);
	REQUIRE(fixture.ScanGroupCount(expected_value) == group_count);
}

TEST_CASE("Final native aggregate partition growth checks for interrupts", "[radix_ht_sink]") {
	RadixSinkFixture fixture("512MB");
	auto &global = fixture.Global();
	global.temporary_memory_state->SetRemainingSizeAndUpdateReservation(fixture.con.context->GetContext(),
	                                                                    128 * 1024 * 1024);
	fixture.Keys(0, STANDARD_VECTOR_SIZE);
	fixture.Sink(0);
	fixture.Sink(1);
	fixture.Combine(0);
	fixture.Combine(1);
	global.config.SetRadixBits(3);
	REQUIRE(global.config.GetRadixBits() == 3);
	fixture.con.context->Interrupt();
	REQUIRE_THROWS_MATCHES(fixture.radix->Finalize(*fixture.con.context, *fixture.global), std::exception,
	                       ExceptionMatches(ExceptionType::INTERRUPT, Catch::Contains("Interrupted")));
}

struct AggregateDestructorCounts : AggregateFunctionInfo {
	//! Resource lifetime and destructor callback counts.
	atomic<idx_t> initialized {0};
	atomic<idx_t> destroyed {0};
	atomic<idx_t> destructor_visits {0};

	//! Optional interruption after a combine callback.
	optional_ptr<ClientContext> interrupt_after_combine;
};

struct TrackedAggregateResource {
public:
	explicit TrackedAggregateResource(AggregateDestructorCounts &counts_p) : counts(counts_p) {
		counts.initialized++;
	}
	~TrackedAggregateResource() {
		counts.destroyed++;
	}

public:
	AggregateDestructorCounts &counts;
};

struct TrackedCountState {
public:
	//! Aggregate state callbacks.
	static idx_t StateSize(AggregateStateInput &) {
		return sizeof(TrackedCountState);
	}
	static void Initialize(AggregateStateInput &input, data_ptr_t *states, idx_t count) {
		auto &counts = input.function.GetExtraFunctionInfo().Cast<AggregateDestructorCounts>();
		for (idx_t i = 0; i < count; i++) {
			new (states[i]) TrackedCountState {0, make_uniq<TrackedAggregateResource>(counts).release()};
		}
	}
	static void Combine(Vector &sources, Vector &targets, AggregateInputData &, idx_t count) {
		const auto source = sources.Values<TrackedCountState *>();
		const auto target = targets.Values<TrackedCountState *>();
		for (idx_t i = 0; i < count; i++) {
			target[i].GetValue()->count += source[i].GetValue()->count;
		}
		auto &counts = source[0].GetValue()->resource->counts;
		if (counts.interrupt_after_combine) {
			counts.interrupt_after_combine->Interrupt();
		}
	}
	static void Destroy(Vector &states, AggregateInputData &input, idx_t count) {
		input.function.GetExtraFunctionInfo().Cast<AggregateDestructorCounts>().destructor_visits += count;
		for (auto entry : states.Values<TrackedCountState *>()) {
			auto &state = *entry.GetValue();
			unique_ptr<TrackedAggregateResource> resource(state.resource.get());
			state.resource = nullptr;
		}
	}

public:
	//! Count payload and the resource whose lifetime the test tracks.
	int64_t count;
	optional_ptr<TrackedAggregateResource> resource;
};

static_assert(std::is_trivially_copyable<TrackedCountState>::value, "Aggregate states must allow bytewise relocation");

TEST_CASE("Aggregate sink cleanup outlives the radix table", "[radix_ht_sink]") {
	for (const string stage : {"empty", "combined", "finalized", "scanned"}) {
		CAPTURE(stage);
		auto counts = make_shared_ptr<AggregateDestructorCounts>();
		RadixSinkFixture fixture("512MB", true, LogicalType::VARCHAR, 4, "count(*)",
		                         [&](BoundAggregateExpression &aggregate) {
			                         auto &function = aggregate.FunctionMutable();
			                         function.SetStateSizeCallback(TrackedCountState::StateSize);
			                         function.SetStateInitCallback(TrackedCountState::Initialize);
			                         function.SetStateDestructorCallback(TrackedCountState::Destroy);
			                         function.SetExtraFunctionInfo(counts);
		                         });
		if (stage != "empty") {
			fixture.Keys(0, STANDARD_VECTOR_SIZE);
			fixture.Sink();
			fixture.Combine(0);
			REQUIRE(counts->initialized.load() == STANDARD_VECTOR_SIZE);
		}
		if (stage == "finalized") {
			fixture.radix->Finalize(*fixture.con.context, *fixture.global);
		} else if (stage == "scanned") {
			const auto expected = Value::BIGINT(1);
			REQUIRE(fixture.ScanGroupCount(expected) == STANDARD_VECTOR_SIZE);
		}
		fixture.locals.clear();
		fixture.radix.reset();
		fixture.op.aggregates.clear();
		fixture.op.bindings.clear();
		fixture.global.reset();
		REQUIRE(counts->destroyed.load() == counts->initialized.load());
		REQUIRE(counts->destructor_visits.load() == counts->initialized.load());
	}
}

static void TrackAggregate(BoundAggregateExpression &aggregate, shared_ptr<AggregateDestructorCounts> counts) {
	auto &function = aggregate.FunctionMutable();
	function.SetStateSizeCallback(TrackedCountState::StateSize);
	function.SetStateInitCallback(TrackedCountState::Initialize);
	function.SetStateDestructorCallback(TrackedCountState::Destroy);
	function.SetStateCombineCallback(TrackedCountState::Combine);
	function.SetExtraFunctionInfo(std::move(counts));
}

TEST_CASE("Grouped aggregate cleanup visits only initialized states after an error", "[radix_ht_sink]") {
	struct InitCounts : AggregateFunctionInfo {
		unordered_set<idx_t> live;
		idx_t initialized = 0;
		idx_t unexpected_destructions = 0;
		idx_t fail_after = DConstants::INVALID_INDEX;
	};
	for (const bool combine : {false, true}) {
		CAPTURE(combine);
		auto counts = make_shared_ptr<InitCounts>();
		{
			RadixSinkFixture fixture(
			    "128MB", true, LogicalType::VARCHAR, 1, "count(*)", [&](BoundAggregateExpression &aggr) {
				    auto &function = aggr.FunctionMutable();
				    function.SetExtraFunctionInfo(counts);
				    function.SetStateSizeCallback(
				        [](AggregateStateInput &) -> idx_t { return sizeof(int64_t) + sizeof(idx_t); });
				    function.SetStateInitCallback([](AggregateStateInput &input, data_ptr_t *states, idx_t count) {
					    auto &lifetime = input.function.GetExtraFunctionInfo().Cast<InitCounts>();
					    for (idx_t i = 0; i < count; i++) {
						    if (lifetime.initialized == lifetime.fail_after) {
							    throw InvalidInputException("aggregate initialization failed");
						    }
						    Store<int64_t>(0, states[i]);
						    Store<idx_t>(lifetime.initialized, states[i] + sizeof(int64_t));
						    lifetime.live.insert(lifetime.initialized);
						    lifetime.initialized++;
					    }
				    });
				    function.SetStateDestructorCallback([](Vector &addresses, AggregateInputData &input, idx_t) {
					    auto &lifetime = input.function.GetExtraFunctionInfo().Cast<InitCounts>();
					    for (const auto entry : addresses.Values<data_ptr_t>()) {
						    if (!lifetime.live.erase(Load<idx_t>(entry.GetValue() + sizeof(int64_t)))) {
							    lifetime.unexpected_destructions++;
						    }
					    }
				    });
			    });
			fixture.Keys(0, 2 * STANDARD_VECTOR_SIZE);
			fixture.Sink();
			counts->fail_after = counts->initialized + STANDARD_VECTOR_SIZE / 2;
			auto error =
			    ExceptionMatches(ExceptionType::INVALID_INPUT, Catch::Contains("aggregate initialization failed"));
			if (combine) {
				auto data = fixture.Local().ht->AcquireData();
				REQUIRE(data.size() == 1);
				auto target = fixture.radix->CreateHT(*fixture.con.context, 2 * STANDARD_VECTOR_SIZE, 2);
				REQUIRE_THROWS_MATCHES(target->Combine(*data[0].data), std::exception, error);
			} else {
				fixture.Keys(STANDARD_VECTOR_SIZE, 2 * STANDARD_VECTOR_SIZE);
				REQUIRE_THROWS_MATCHES(fixture.Sink(), std::exception, error);
			}
		}
		REQUIRE(counts->initialized == counts->fail_after);
		REQUIRE(counts->unexpected_destructions == 0);
		REQUIRE(counts->live.empty());
	}
}

TEST_CASE("Owned aggregate cleanup skips a retired prefix after partial scan or combine", "[radix_ht_sink]") {
	for (const bool combine : {false, true}) {
		CAPTURE(combine);
		auto counts = make_shared_ptr<AggregateDestructorCounts>();
		{
			RadixSinkFixture fixture("512MB", true, LogicalType::VARCHAR, 1, "count(*)",
			                         [&](BoundAggregateExpression &aggregate) { TrackAggregate(aggregate, counts); });
			const auto group_count = 8 * STANDARD_VECTOR_SIZE;
			for (idx_t offset = 0; offset < group_count; offset += STANDARD_VECTOR_SIZE) {
				fixture.Keys(offset, group_count, 128);
				if (!offset) {
					fixture.Sink();
				} else {
					fixture.Local().ht->AddChunk(fixture.chunk, fixture.payload, fixture.filter);
				}
			}
			REQUIRE(counts->initialized.load() == group_count);
			if (combine) {
				auto data = fixture.Local().ht->AcquireData();
				REQUIRE(data.size() == 1);
				REQUIRE(data[0].data->Rows().ChunkCount() > 1);
				auto target = fixture.radix->CreateHT(*fixture.con.context, group_count * 2, 0);
				counts->interrupt_after_combine = fixture.con.context.get();
				REQUIRE_THROWS_MATCHES(target->Combine(*data[0].data), std::exception,
				                       ExceptionMatches(ExceptionType::INTERRUPT, Catch::Contains("Interrupted")));
				REQUIRE(counts->destroyed.load() > 0);
				REQUIRE(counts->destroyed.load() < group_count);
			} else {
				fixture.Combine(0);
				fixture.radix->Finalize(*fixture.con.context, *fixture.global);
				REQUIRE(counts->destroyed.load() == 0);
				auto source = fixture.radix->GetGlobalSourceState(*fixture.con.context);
				auto local = fixture.radix->GetLocalSourceState(fixture.context);
				OperatorSourceInput input {*source, *local, fixture.interrupt};
				DataChunk output;
				output.Initialize(Allocator::Get(*fixture.con.context), {LogicalType::VARCHAR, LogicalType::BIGINT});
				REQUIRE(fixture.radix->GetData(fixture.context, output, *fixture.global, input) ==
				        SourceResultType::HAVE_MORE_OUTPUT);
				REQUIRE(output.size() > 0);
				REQUIRE(output.size() < group_count);
				REQUIRE(counts->destroyed.load() == output.size());
			}
			fixture.locals.clear();
			fixture.radix.reset();
			fixture.global.reset();
		}
		REQUIRE(counts->destroyed.load() == counts->initialized.load());
		REQUIRE(counts->destructor_visits.load() == counts->initialized.load());
	}
}

#ifndef DUCKDB_NO_THREADS
struct CompletionTaskHook : ClientContextState {
public:
	CompletionTaskHook(ClientContext &context_p, bool interrupt_p) : context(context_p), interrupt(interrupt_p) {
	}

public:
	//! Observe overlapping tasks and optionally interrupt after a completed input.
	void OnTaskStart(Context &) override {
		starts++;
		const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
		while (starts.load() < 2) {
			if (std::chrono::steady_clock::now() >= deadline) {
				timed_out = true;
				break;
			}
			std::this_thread::yield();
		}
	}
	void OnTaskStop(Context &) override {
		stops++;
		if (interrupt) {
			context.Interrupt();
		}
	}

public:
	//! Query to interrupt after task completion.
	ClientContext &context;
	const bool interrupt;

	//! Task overlap and completion observations.
	atomic<idx_t> starts {0};
	atomic<idx_t> stops {0};
	atomic<bool> timed_out {false};
};

TEST_CASE("Aggregate completion runs independent tasks and cleans up after a committed split", "[radix_ht_sink]") {
	for (const bool interrupt : {false, true}) {
		CAPTURE(interrupt);
		auto counts = make_shared_ptr<AggregateDestructorCounts>();
		{
			RadixSinkFixture fixture("512MB", true, LogicalType::VARCHAR, 4, "count(*)",
			                         [&](BoundAggregateExpression &aggregate) { TrackAggregate(aggregate, counts); });
			const auto group_count = 16 * STANDARD_VECTOR_SIZE;
			for (idx_t offset = 0; offset < group_count; offset += STANDARD_VECTOR_SIZE) {
				fixture.Keys(offset, group_count, 128);
				fixture.Sink(0);
				fixture.Sink(1);
			}
			fixture.Combine(0);
			fixture.Combine(1);
			auto &global = fixture.Global();
			global.temporary_memory_state->SetRemainingSizeAndUpdateReservation(fixture.con.context->GetContext(),
			                                                                    128 * 1024 * 1024);
			global.config.SetRadixBits(5);
			REQUIRE(global.config.GetRadixBits() == 5);
			auto &registry = fixture.con.context->GetContext().GetRegisteredState();
			auto hook =
			    registry.GetOrCreate<CompletionTaskHook>("aggregate_completion", *fixture.con.context, interrupt);
			if (interrupt) {
				REQUIRE_THROWS_MATCHES(fixture.radix->Finalize(*fixture.con.context, *fixture.global), std::exception,
				                       ExceptionMatches(ExceptionType::INTERRUPT, Catch::Contains("Interrupted")));
			} else {
				const auto expected = Value::BIGINT(2);
				REQUIRE(fixture.ScanGroupCount(expected) == group_count);
			}
			REQUIRE_FALSE(hook->timed_out.load());
			REQUIRE(hook->starts.load() >= 2);
			REQUIRE(hook->stops.load() == hook->starts.load());
			registry.Remove("aggregate_completion");
			fixture.locals.clear();
			fixture.radix.reset();
			fixture.global.reset();
		}
		REQUIRE(counts->destroyed.load() == counts->initialized.load());
		REQUIRE(counts->destructor_visits.load() == counts->initialized.load());
	}
}
#endif

TEST_CASE("Detached aggregate arenas survive producer reuse", "[radix_ht_sink]") {
	RadixSinkFixture fixture("512MB", true, LogicalType::VARCHAR, 1);
	const Value first(string(1024, 'a'));
	const Value second(string(1024, 'b'));
	fixture.Keys(0, STANDARD_VECTOR_SIZE);
	fixture.SetPayload(first);
	fixture.Sink();
	auto &ht = *fixture.Local().ht;
	auto detached = ht.AcquireData();
	ht.ResetForNewIteration(0);
	fixture.SetPayload(second);
	ht.AddChunk(fixture.chunk, fixture.payload, fixture.filter);
	auto reused = ht.AcquireData();
	auto result = fixture.radix->CreateHT(*fixture.con.context, 2 * STANDARD_VECTOR_SIZE, 0);
	for (auto &input : detached) {
		result->Combine(*input.data);
	}
	for (auto &input : reused) {
		result->Combine(*input.data);
	}
	DataChunk output;
	output.Initialize(Allocator::Get(*fixture.con.context), {LogicalType::VARCHAR});
	result->FetchAggregates(fixture.chunk, output);
	const Value expected(first.ToString() + "," + second.ToString());
	for (idx_t row = 0; row < output.size(); row++) {
		REQUIRE(output.GetValue(0, row) == expected);
	}
}

TEST_CASE("Replacement aggregate arenas outlive detached data", "[radix_ht_sink]") {
	for (const bool new_iteration : {false, true}) {
		CAPTURE(new_iteration);
		RadixSinkFixture fixture("512MB", true, LogicalType::VARCHAR, 1);
		fixture.Keys(0, STANDARD_VECTOR_SIZE);
		fixture.SetPayload(Value(string(1024, 'a')));
		fixture.Sink();
		auto &ht = *fixture.Local().ht;
		auto &allocator = ht.GetAggregateAllocator()->GetUnderlyingAllocator();
		auto detached = ht.AcquireData();
		if (new_iteration) {
			ht.ResetForNewIteration(0);
		} else {
			ht.ReleaseAggregateAllocator();
		}
		REQUIRE(&ht.GetAggregateAllocator()->GetUnderlyingAllocator() == &allocator);
		detached.clear();
		const Value expected(string(1024, 'b'));
		fixture.SetPayload(expected);
		ht.AddChunk(fixture.chunk, fixture.payload, fixture.filter);
		DataChunk output;
		output.Initialize(Allocator::Get(*fixture.con.context), {LogicalType::VARCHAR});
		ht.FetchAggregates(fixture.chunk, output);
		for (idx_t i = 0; i < output.size(); i++) {
			REQUIRE(output.GetValue(0, i) == expected);
		}
	}
}

TEST_CASE("Aggregate combine restarts past empty leading segments", "[radix_ht_sink]") {
	RadixSinkFixture fixture("512MB", true, LogicalType::VARCHAR, 1, "count(*)");
	auto &context = *fixture.con.context;
	fixture.Keys(0, STANDARD_VECTOR_SIZE);
	auto target = fixture.radix->CreateHT(context, 2 * STANDARD_VECTOR_SIZE, 0);
	for (idx_t i = 0; i < 2; i++) {
		auto source = fixture.radix->CreateHT(context, 2 * STANDARD_VECTOR_SIZE, 0);
		source->AddChunk(fixture.chunk, fixture.payload, fixture.filter);
		auto data = source->AcquireData();
		REQUIRE(data.size() == 1);
		TupleDataCollection combined(BufferManager::GetBufferManager(context), source->GetLayoutPtr(),
		                             MemoryTag::HASH_TABLE, nullptr, context);
		TupleDataAppendState empty_append;
		combined.InitializeAppend(empty_append);
		combined.Combine(data[0].data->Rows());
		data[0].data->ReleaseRows();
		target->Combine(combined);
	}
	DataChunk output;
	output.Initialize(Allocator::Get(context), {LogicalType::BIGINT});
	target->FetchAggregates(fixture.chunk, output);
	for (idx_t i = 0; i < output.size(); i++) {
		REQUIRE(output.GetValue(0, i) == Value::BIGINT(2));
	}
}

TEST_CASE("Populated aggregate tables reset across physical widths", "[radix_ht_sink]") {
	for (const bool destructor : {false, true}) {
		CAPTURE(destructor);
		auto counts = make_shared_ptr<AggregateDestructorCounts>();
		{
			RadixSinkFixture fixture("128MB", true, LogicalType::VARCHAR, 1, "count(*)",
			                         [&](BoundAggregateExpression &aggregate) {
				                         if (destructor) {
					                         TrackAggregate(aggregate, counts);
				                         }
			                         });
			fixture.Keys(0, STANDARD_VECTOR_SIZE);
			fixture.Sink();
			auto &ht = *fixture.Local().ht;
			for (const idx_t width : {idx_t(3), idx_t(0), idx_t(3)}) {
				ht.ResetForNewIteration(width);
				REQUIRE(ht.GetMaterializedCount() == 0);
				REQUIRE(ht.Count() == 0);
				REQUIRE(counts->destructor_visits.load() == counts->initialized.load());
				ht.AddChunk(fixture.chunk, fixture.payload, fixture.filter);
				REQUIRE(ht.Count() == STANDARD_VECTOR_SIZE);
			}
		}
		REQUIRE(counts->destructor_visits.load() == counts->initialized.load());
		REQUIRE(counts->destroyed.load() == counts->initialized.load());
	}
}

TEST_CASE("Detached aggregate states survive later producer export", "[radix_ht_sink]") {
	RadixSinkFixture fixture("128MB", true, LogicalType::VARCHAR, 1);
	const Value first(string(1024, 'a'));
	fixture.Keys(0, STANDARD_VECTOR_SIZE);
	fixture.SetPayload(first);
	fixture.Sink();
	auto detached = fixture.Local().ht->AcquireData();
	auto &global = fixture.Global();
	global.config.SetRadixBitsToExternal();
	// Fill the budget so the next payload exports, as it fills an export batch at any vector size
	const auto bump = global.ArenaBudget(fixture.Local().counted_arena_step);
	global.total_arena_size += bump;
	const auto export_batch = global.GetThreadLimit() / RadixHTConfig::AGGREGATE_STATE_SPILL_DIVISOR;
	const Value second(string(MaxValue<idx_t>(4096, export_batch / STANDARD_VECTOR_SIZE + 1), 'b'));
	fixture.SetPayload(second);
	fixture.Sink();
	REQUIRE(fixture.Local().contribution->exported_bytes > 0);
	global.total_arena_size -= bump;
	auto result = fixture.radix->CreateHT(*fixture.con.context, 2 * STANDARD_VECTOR_SIZE, 0);
	for (auto &input : detached) {
		result->Combine(*input.data);
	}
	DataChunk output;
	output.Initialize(Allocator::Get(*fixture.con.context), {LogicalType::VARCHAR});
	result->FetchAggregates(fixture.chunk, output);
	for (idx_t row = 0; row < output.size(); row++) {
		REQUIRE(output.GetValue(0, row) == first);
	}
	fixture.Combine(0);
	REQUIRE(fixture.ScanGroupCount(second) == STANDARD_VECTOR_SIZE);
}

TEST_CASE("Owned aggregate combine preserves trailing regions while skipping lookups", "[radix_ht_sink]") {
	auto counts = make_shared_ptr<AggregateDestructorCounts>();
	{
		RadixSinkFixture fixture("128MB", true, LogicalType::VARCHAR, 1, "count(*)",
		                         [&](BoundAggregateExpression &aggregate) { TrackAggregate(aggregate, counts); });
		const auto create = [&]() {
			return make_uniq<GroupedAggregateHashTable>(
			    *fixture.con.context, BufferAllocator::Get(*fixture.con.context), fixture.op.group_types,
			    fixture.op.payload_types, AggregateObject::CreateAggregateObjects(fixture.op.bindings),
			    2 * STANDARD_VECTOR_SIZE, 0, TupleDataValidityType::CAN_HAVE_NULL_VALUES, sizeof(idx_t));
		};
		auto source = create();
		fixture.Keys(0, STANDARD_VECTOR_SIZE);
		source->AddChunk(fixture.chunk, fixture.payload, AggregateType::NON_DISTINCT,
		                 [&](const Vector &addresses, const SelectionVector &, idx_t) {
			                 for (auto entry : addresses.Values<data_ptr_t>()) {
				                 Store<idx_t>(42, entry.GetValue() + source->GetLayout().GetTrailingRegionOffset());
			                 }
		                 });
		auto data = source->AcquireData();
		auto target = create();
		target->SkipLookups();
		for (auto &input : data) {
			target->Combine(*input.data);
		}
		auto result = target->AcquireData();
		idx_t rows = 0;
		for (auto &input : result) {
			auto &collection = input.data->Rows();
			TupleDataChunkIterator iterator(collection, TupleDataPinProperties::UNPIN_AFTER_DONE, false);
			do {
				for (auto entry : iterator.GetChunkState().row_locations.Values<data_ptr_t>()) {
					REQUIRE(Load<idx_t>(entry.GetValue() + collection.GetLayout().GetTrailingRegionOffset()) == 42);
					rows++;
				}
			} while (iterator.Next());
		}
		REQUIRE(rows == STANDARD_VECTOR_SIZE);
	}
	REQUIRE(counts->destructor_visits.load() == counts->initialized.load());
	REQUIRE(counts->destroyed.load() == counts->initialized.load());
}

static void CheckSpillBeforeOccupancyLimit(const string &memory_limit, idx_t initial_count, idx_t capacity,
                                           idx_t spill_count) {
	RadixSinkFixture fixture(memory_limit);
	fixture.Keys(0, initial_count);
	for (idx_t worker = 0; worker < 4; worker++) {
		fixture.Sink(worker);
		auto &local = fixture.Local(worker);
		local.ht->Resize(capacity);
		local.local_sink_capacity = local.ht->Capacity();
	}
	for (idx_t offset = STANDARD_VECTOR_SIZE; offset < initial_count; offset += STANDARD_VECTOR_SIZE) {
		fixture.Keys(offset, initial_count);
		for (idx_t worker = 0; worker < 4; worker++) {
			fixture.Sink(worker);
		}
	}
	auto &global = fixture.Global();
	REQUIRE_FALSE(global.external);
	for (idx_t worker = 0; worker < 4; worker++) {
		REQUIRE(fixture.Local(worker).ht->Capacity() > global.config.sink_capacity);
	}
	bool spilled_below_threshold = false;
	for (idx_t offset = 0; offset < spill_count; offset += STANDARD_VECTOR_SIZE) {
		fixture.Keys(offset, spill_count, 800);
		for (idx_t worker = 0; worker < 4; worker++) {
			auto &local = fixture.Local(worker);
			const auto old_capacity = local.ht->Capacity();
			const auto old_count = local.ht->Count();
			fixture.Sink(worker);
			if (local.ht->Capacity() < old_capacity) {
				spilled_below_threshold |=
				    old_count + 2 * STANDARD_VECTOR_SIZE < GroupedAggregateHashTable::ResizeThreshold(old_capacity);
			}
		}
	}
	REQUIRE(global.external);
	REQUIRE(spilled_below_threshold);
	for (idx_t worker = 0; worker < 4; worker++) {
		auto &local = fixture.Local(worker);
		REQUIRE_FALSE(local.ht->GetAdaptivityState().HLLEnabled());
		REQUIRE(local.ht->Capacity() == global.config.sink_capacity);
		REQUIRE(local.local_sink_capacity == local.ht->Capacity());
		REQUIRE(local.contribution);
		REQUIRE(local.contribution->NativeCount() > 0);
		fixture.Combine(worker);
	}
	REQUIRE(fixture.ScanGroupCount() == initial_count + spill_count);
}

TEST_CASE("Large aggregate tables spill before their occupancy limit", "[radix_ht_sink]") {
	CheckSpillBeforeOccupancyLimit("64MB", 8192, 65536, 32768);
}

TEST_CASE("Large aggregate tables spill before their occupancy limit with wide inputs", "[radix_ht_sink][.]") {
	CheckSpillBeforeOccupancyLimit("512MB", 65536, 262144, 262144);
}

TEST_CASE("A sink can spill after an early combine before doubling its table past the limit", "[radix_ht_sink]") {
	RadixSinkFixture fixture("128MiB", false, LogicalType::VARCHAR, 2);
	fixture.Keys(0, STANDARD_VECTOR_SIZE);
	fixture.Sink(1);
	fixture.Combine(1);
	auto &global = fixture.Global();
	REQUIRE_FALSE(global.external);
	auto &local = fixture.Local(0);
	constexpr idx_t max_group_count = 1500000;
	idx_t group_count = 0;
	while (!global.external && group_count < max_group_count) {
		fixture.Keys(group_count, NumericLimits<idx_t>::Maximum());
		group_count += STANDARD_VECTOR_SIZE;
		const auto capacity = local.ht ? local.ht->Capacity() : 0;
		const auto doubled_size =
		    local.ht ? local.ht->GetSizeInBytes() + local.ht->GetResizeCapacity() * sizeof(ht_entry_t) : 0;
		fixture.Sink(0);
		if (capacity != 0 && local.ht->Capacity() > capacity) {
			REQUIRE(doubled_size <= global.GetThreadLimit());
		}
	}
	REQUIRE(global.external);
	fixture.Combine(0);
	REQUIRE(fixture.ScanGroupCount() == group_count);
}

TEST_CASE("Increasing the reservation preserves an underfull aggregate table", "[radix_ht_sink]") {
	RadixSinkFixture fixture("128MB");
	fixture.Keys(0, 65536);
	fixture.Sink();
	auto &local = fixture.Local();
	auto &global = fixture.Global();
	const auto old_count = local.ht->Count();
	// Simulate a reservation reduction while the pointer table still has spare capacity.
	global.temporary_memory_state->SetRemainingSizeAndUpdateReservation(fixture.con.context->GetContext(),
	                                                                    local.ht->GetSizeInBytes());
	const auto old_limit = global.GetThreadLimit();
	REQUIRE(local.ht->GetSizeInBytes() > old_limit);
	REQUIRE(old_count + 2 * STANDARD_VECTOR_SIZE < local.ht->ResizeThreshold());
	fixture.Keys(STANDARD_VECTOR_SIZE, 65536);
	fixture.Sink();
	REQUIRE(global.GetThreadLimit() > old_limit);
	REQUIRE(local.ht->Count() == old_count + STANDARD_VECTOR_SIZE);
	REQUIRE_FALSE(local.spilling);
}

TEST_CASE("Arena pressure requests enough reservation to keep aggregate states resident", "[radix_ht_sink]") {
	for (const bool combine_other_worker : {false, true}) {
		CAPTURE(combine_other_worker);
		RadixSinkFixture fixture("1GB", true);
		fixture.Keys(0, STANDARD_VECTOR_SIZE);
		fixture.Sink();
		if (combine_other_worker) {
			fixture.Sink(1);
			fixture.Combine(1);
		}
		auto &local = fixture.Local();
		auto &global = fixture.Global();
		auto &ht = *local.ht;
		const Value payload(string(8 * 1024 * 1024 / STANDARD_VECTOR_SIZE, 'p'));
		fixture.SetPayload(payload);
		// Grow real states on hits, stopping before the sink makes its pressure decision.
		ht.AddChunk(fixture.chunk, fixture.payload, fixture.filter);
		const auto total_size = ht.GetSizeInBytes();
		const auto arena_size = ht.GetAggregateAllocator()->AllocationSize();
		REQUIRE(arena_size * 5 > total_size * 4);
		REQUIRE(ht.Count() + STANDARD_VECTOR_SIZE < ht.ResizeThreshold());
		global.temporary_memory_state->SetRemainingSizeAndUpdateReservation(
		    fixture.con.context->GetContext(), 3 * global.number_of_threads * total_size / 2);
		// The arenas fit the budget, so a small reservation does not export
		REQUIRE_FALSE(global.StatePressureExceeded(local));

		fixture.SetPayload(Value(LogicalType::VARCHAR));
		fixture.Sink();
		// The arena bytes are part of the minimum reservation
		REQUIRE(global.total_arena_size >= arena_size);
		REQUIRE(global.temporary_memory_state->GetReservation() >= arena_size);
		REQUIRE_FALSE(global.StatePressureExceeded(local));
		// Export once the arenas no longer fit the budget
		global.total_arena_size += global.ArenaBudget();
		REQUIRE(global.StatePressureExceeded(local));
		global.total_arena_size -= global.ArenaBudget();
		REQUIRE_FALSE(global.external);
		REQUIRE_FALSE(local.spilling);
		REQUIRE((local.contribution->exported_bytes == 0));
		REQUIRE(ht.Count() == STANDARD_VECTOR_SIZE);
		REQUIRE(ht.GetAdaptivityState().HLLEnabled());
		fixture.Combine(0);
		REQUIRE(fixture.ScanGroupCount(payload) == STANDARD_VECTOR_SIZE);
	}
}

TEST_CASE("Arena pressure still exports when the reservation cannot grow enough", "[radix_ht_sink]") {
	for (const bool force_external : {false, true}) {
		CAPTURE(force_external);
		RadixSinkFixture fixture("32MB", true);
		if (force_external) {
			REQUIRE_NO_FAIL(fixture.con.Query("SET debug_force_external=true"));
			fixture.global.reset();
			fixture.global = fixture.radix->GetGlobalSinkState(*fixture.con.context);
			REQUIRE(fixture.Global().force_external);
		}
		fixture.Keys(0, STANDARD_VECTOR_SIZE);
		fixture.Sink();
		auto &local = fixture.Local();
		auto &global = fixture.Global();
		auto &ht = *local.ht;
		// Grow the arena by the same bytes at every vector size, in small chunks
		const idx_t payload_width = MinValue<idx_t>(2048, MaxValue<idx_t>(131072 / STANDARD_VECTOR_SIZE, 64));
		const Value payload(string(payload_width, 'p'));
		fixture.SetPayload(payload);
		const idx_t pressure_rounds = 16 * 1024 * 1024 / (STANDARD_VECTOR_SIZE * payload_width) + 1;
		idx_t rounds = 0;
		for (; rounds < pressure_rounds && !global.StatePressureExceeded(local); rounds++) {
			fixture.Keys(0, STANDARD_VECTOR_SIZE);
			ht.AddChunk(fixture.chunk, fixture.payload, fixture.filter);
			CountArenaSize(global, local);
		}
		REQUIRE(global.StatePressureExceeded(local));

		fixture.SetPayload(Value(LogicalType::VARCHAR));
		fixture.Sink();
		REQUIRE(global.temporary_memory_state->GetReservation() < global.temporary_memory_state->GetRemainingSize());
		REQUIRE(global.external);
		REQUIRE(local.spilling);
		REQUIRE_FALSE((local.contribution->exported_bytes == 0));
		REQUIRE(ht.GetAggregateAllocator()->AllocationSize() == 0);
		// The released arena leaves the sink-wide total right away
		REQUIRE(local.counted_arena_size == 0);
		REQUIRE(global.total_arena_size.load() == 0);
		fixture.Combine(0);
		// Each round appended the payload to every group
		string aggregate;
		for (idx_t i = 0; i < rounds; i++) {
			aggregate += (i ? "," : "") + payload.ToString();
		}
		const Value expected(aggregate);
		REQUIRE(fixture.ScanGroupCount(expected) == STANDARD_VECTOR_SIZE);
	}
}

TEST_CASE("A thread that exported keeps exporting states larger than an export batch", "[radix_ht_sink]") {
	RadixSinkFixture fixture("256MB", true);
	auto &global = fixture.Global();
	auto &local = fixture.Local();
	const auto export_batch = global.GetThreadLimit() / RadixHTConfig::AGGREGATE_STATE_SPILL_DIVISOR;
	fixture.SetPayload(Value(string(2048, 'p')));
	auto offset = SinkUntilExport(fixture);
	// Without pressure, one state that outgrows an export batch still leaves the arena
	const auto exported = local.contribution->exported_bytes;
	fixture.Keys(0, 1);
	fixture.SetPayload(Value(string(export_batch / STANDARD_VECTOR_SIZE + 1, 'p')));
	local.local_sink_capacity = STANDARD_VECTOR_SIZE;
	fixture.Sink();
	REQUIRE_FALSE(global.StatePressureExceeded(local));
	REQUIRE(local.contribution->exported_bytes > exported);
	fixture.Combine(0);
	REQUIRE(fixture.ScanGroupCount() == offset);
}

TEST_CASE("Small states batch up again after a forced export", "[radix_ht_sink]") {
	RadixSinkFixture fixture("256MB", true);
	auto &global = fixture.Global();
	auto &local = fixture.Local();
	// 256 chunks of these states fill an export batch at any vector size
	const auto export_batch = global.GetThreadLimit() / RadixHTConfig::AGGREGATE_STATE_SPILL_DIVISOR;
	fixture.SetPayload(Value(string(MaxValue<idx_t>(24, export_batch / (256 * STANDARD_VECTOR_SIZE) + 1), 'p')));
	auto offset = SinkUntilExport(fixture);
	fixture.SetPayload(Value(string(24, 'p')));
	// Abandons clear the table count, so tiny states must accumulate again instead of exporting at every chunk
	idx_t previous = local.contribution->exported_bytes;
	idx_t later_exports = 0;
	for (idx_t round = 0; round < 512 * 1024 / STANDARD_VECTOR_SIZE; round++) {
		fixture.Keys(offset, NumericLimits<idx_t>::Maximum());
		fixture.Sink();
		offset += STANDARD_VECTOR_SIZE;
		later_exports += local.contribution->exported_bytes != previous;
		previous = local.contribution->exported_bytes;
	}
	REQUIRE(later_exports == 0);
	fixture.Combine(0);
	REQUIRE(fixture.ScanGroupCount() > 0);
}

TEST_CASE("Workers below one export batch keep their tables under state pressure but export at a boundary",
          "[radix_ht_sink]") {
	RadixSinkFixture fixture("1GB", true, LogicalType::VARCHAR, 4);
	auto &global = fixture.Global();
	auto &context = fixture.con.context->GetContext();
	fixture.Keys(0, 1);
	fixture.SetPayload(Value(string((16ULL << 20) / STANDARD_VECTOR_SIZE, 'p')));
	fixture.Sink(0);
	fixture.SetPayload(Value(string(16, 'p')));
	fixture.Sink(2);
	fixture.SetPayload(Value(LogicalType::VARCHAR));
	fixture.Sink(1);
	global.temporary_memory_state->SetRemainingSizeAndUpdateReservation(context, 32ULL << 20);
	auto other = TemporaryMemoryManager::Get(context).Register(context);
	other->SetRemainingSize(global.memory_limit);
	// Worker 1 has no arena to export and worker 2 less than an export batch, so the arena pressure of worker 0 must
	// not abandon their rows
	fixture.Sink(1);
	REQUIRE(fixture.Local(1).ht->Count() == 1);
	fixture.SetPayload(Value(string(16, 'p')));
	fixture.Sink(2);
	REQUIRE(fixture.Local(2).ht->Count() == 1);
	// A table boundary under that pressure still exports the small arena
	fixture.Local(2).local_sink_capacity = STANDARD_VECTOR_SIZE;
	fixture.Sink(2);
	REQUIRE(fixture.Local(2).contribution->exported_bytes > 0);
	other.reset();
}

TEST_CASE("A combine-time export is written at the sink's radix width", "[radix_ht_sink]") {
	RadixSinkFixture fixture("256MB", true, LogicalType::VARCHAR, 1);
	REQUIRE_NO_FAIL(fixture.con.Query("SET debug_force_external=true"));
	fixture.global.reset();
	fixture.global = fixture.radix->GetGlobalSinkState(*fixture.con.context);
	auto &global = fixture.Global();
	global.temporary_memory_state->SetMinimumReservation(64ULL << 20);
	global.temporary_memory_state->SetRemainingSizeAndUpdateReservation(fixture.con.context->GetContext(), 64ULL << 20);
	fixture.Keys(0, 1);
	fixture.SetPayload(Value(string(32, 'p')));
	fixture.Sink();
	fixture.Combine(0);
	REQUIRE(global.contributions.front()->MaximumRadixBits() == global.config.GetRadixBits());
}

TEST_CASE("The arena budget leaves room for other operators' reservations", "[radix_ht_sink]") {
	RadixSinkFixture fixture("256MB", true);
	auto &global = fixture.Global();
	fixture.Keys(0, STANDARD_VECTOR_SIZE);
	fixture.Sink();
	const auto base_budget = global.ArenaBudget();
	// Another operator reserves memory, as a join build side would
	auto &manager = TemporaryMemoryManager::Get(fixture.con.context->GetContext());
	auto other = manager.Register(fixture.con.context->GetContext());
	other->SetRemainingSizeAndUpdateReservation(fixture.con.context->GetContext(), base_budget / 2);
	REQUIRE(other->GetReservation() > 0);
	REQUIRE(global.ArenaBudget() + other->GetReservation() <= base_budget);
	// Retained arenas also leave the database share that the declarations already shrank
	const auto foreign_budget = global.ArenaBudget();
	const auto retained = base_budget / 8;
	global.retained_arena_size += retained;
	REQUIRE(global.ArenaBudget() < foreign_budget);
	global.retained_arena_size -= retained;
	other.reset();
	fixture.Combine(0);
	REQUIRE(fixture.ScanGroupCount() == STANDARD_VECTOR_SIZE);
}

TEST_CASE("Cached database blocks leave the sink's states resident", "[radix_ht_sink]") {
	RadixSinkFixture fixture("256MB", true);
	auto &global = fixture.Global();
	auto &local = fixture.Local();
	fixture.SetPayload(Value(string(1024, 'p')));
	fixture.Keys(0, STANDARD_VECTOR_SIZE);
	fixture.Sink();
	// Scans leave database blocks cached until the pool is full, and the pool drops them without a write
	auto &buffer_manager = BufferManager::GetBufferManager(*fixture.con.context);
	const auto block_size = buffer_manager.GetBlockAllocSize();
	vector<shared_ptr<BlockHandle>> cached;
	while (buffer_manager.GetUsedMemory() + block_size <= buffer_manager.GetMaxMemory()) {
		cached.push_back(
		    buffer_manager.Allocate(MemoryTag::BASE_TABLE, buffer_manager.GetBlockSize()).GetBlockHandle());
	}
	idx_t groups = STANDARD_VECTOR_SIZE;
	// Sink the same bytes at every vector size
	const idx_t rounds = 8 * 1024 * 1024 / (STANDARD_VECTOR_SIZE * 1024);
	for (idx_t round = 0; round < rounds; round++) {
		fixture.Keys(groups, NumericLimits<idx_t>::Maximum());
		fixture.Sink();
		groups += STANDARD_VECTOR_SIZE;
	}
	REQUIRE(local.contribution->exported_bytes == 0);
	fixture.Combine(0);
	REQUIRE(global.contributions.back()->exported_bytes == 0);
	REQUIRE(fixture.ScanGroupCount() == groups);
}

TEST_CASE("Cached blocks keep room to export the sink's states", "[radix_ht_sink]") {
	RadixSinkFixture fixture("256MB", true);
	auto &global = fixture.Global();
	auto &local = fixture.Local();
	fixture.SetPayload(Value(string(1024, 'p')));
	fixture.Keys(0, STANDARD_VECTOR_SIZE);
	fixture.Sink();
	auto &buffer_manager = BufferManager::GetBufferManager(*fixture.con.context);
	const auto block_size = buffer_manager.GetBlockAllocSize();
	vector<shared_ptr<BlockHandle>> cached;
	while (buffer_manager.GetUsedMemory() + block_size <= buffer_manager.GetMaxMemory()) {
		cached.push_back(
		    buffer_manager.Allocate(MemoryTag::BASE_TABLE, buffer_manager.GetBlockSize()).GetBlockHandle());
	}
	// The arenas grow into the cached blocks while the rest can take their export
	idx_t groups = STANDARD_VECTOR_SIZE;
	idx_t cached_size = 0;
	idx_t arena_size = 0;
	while (local.contribution->exported_bytes == 0 && groups * 1024 < buffer_manager.GetMaxMemory()) {
		cached_size = buffer_manager.GetUsedMemory(MemoryTag::BASE_TABLE);
		arena_size = global.total_arena_size.load();
		fixture.Keys(groups, NumericLimits<idx_t>::Maximum());
		fixture.Sink();
		groups += STANDARD_VECTOR_SIZE;
	}
	REQUIRE(local.contribution->exported_bytes != 0);
	REQUIRE(2 * cached_size >= arena_size);
	fixture.Combine(0);
	REQUIRE(fixture.ScanGroupCount() == groups);
}

TEST_CASE("File read buffers count as held in the arena budget", "[radix_ht_sink]") {
	RadixSinkFixture fixture("256MB", true);
	auto &global = fixture.Global();
	fixture.Keys(0, STANDARD_VECTOR_SIZE);
	fixture.Sink();
	// An uncached file read pins its buffer until the read ends
	auto &buffer_manager = BufferManager::GetBufferManager(*fixture.con.context);
	auto read_buffer = buffer_manager.Allocate(MemoryTag::EXTERNAL_FILE_CACHE, buffer_manager.GetMaxMemory() / 2);
	REQUIRE(global.ArenaBudget(0, true) == global.ArenaBudget());
	read_buffer.Destroy();
	fixture.Combine(0);
	REQUIRE(fixture.ScanGroupCount() == STANDARD_VECTOR_SIZE);
}

TEST_CASE("Declarations that fit the database leave an operator-limited budget unchanged", "[radix_ht_sink]") {
	RadixSinkFixture fixture("1GB", true);
	REQUIRE_NO_FAIL(fixture.con.Query("SET operator_memory_limit='256MB'"));
	fixture.global.reset();
	fixture.global = fixture.radix->GetGlobalSinkState(*fixture.con.context);
	auto &global = fixture.Global();
	fixture.Keys(0, STANDARD_VECTOR_SIZE);
	fixture.Sink();
	const auto base_budget = global.ArenaBudget();
	// Another operator declares a whole operator limit, which still fits the database beside this sink
	auto &context = fixture.con.context->GetContext();
	auto other = TemporaryMemoryManager::Get(context).Register(context);
	other->SetRemainingSize(global.memory_limit);
	REQUIRE(global.ArenaBudget() == base_budget);
	other.reset();
	fixture.Combine(0);
	REQUIRE(fixture.ScanGroupCount() == STANDARD_VECTOR_SIZE);
}

TEST_CASE("A foreign declaration cannot starve the budget below the granted share", "[radix_ht_sink]") {
	RadixSinkFixture fixture("256MB", true);
	auto &global = fixture.Global();
	fixture.Keys(0, STANDARD_VECTOR_SIZE);
	fixture.Sink();
	REQUIRE(global.total_row_size.load() > 0);
	// Another operator declares the whole limit, as an external join build side does
	auto &manager = TemporaryMemoryManager::Get(fixture.con.context->GetContext());
	auto other = manager.Register(fixture.con.context->GetContext());
	auto &buffer_manager = BufferManager::GetBufferManager(*fixture.con.context);
	other->SetRemainingSizeAndUpdateReservation(fixture.con.context->GetContext(), buffer_manager.GetMaxMemory());
	REQUIRE(global.ArenaBudget() > 0);
	{
		// The share makes no room that the declaring operator already holds
		const auto granted = global.number_of_threads * global.GetThreadLimit();
		auto held = buffer_manager.GetBufferAllocator().Allocate(buffer_manager.GetMaxMemory() - granted / 2);
		REQUIRE(global.ArenaBudget() <= granted / 2);
	}
	other.reset();
	fixture.Combine(0);
	REQUIRE(fixture.ScanGroupCount() == STANDARD_VECTOR_SIZE);
}

TEST_CASE("Finalizes beside retained arenas release their own arenas", "[radix_ht_sink]") {
	RadixSinkFixture fixture("1GB", true);
	auto &global = fixture.Global();
	fixture.SetPayload(Value(string(2048, 'p')));
	for (idx_t worker = 0; worker < 2; worker++) {
		fixture.Keys(0, STANDARD_VECTOR_SIZE);
		fixture.Sink(worker);
		fixture.Combine(worker);
	}
	const auto retained = global.retained_arena_size.load();
	REQUIRE(retained > 0);
	REQUIRE(fixture.ScanGroupCount() == STANDARD_VECTOR_SIZE);
	REQUIRE(global.retained_arena_size.load() == retained);
}

TEST_CASE("A direct scan charges no share of its retained arena", "[radix_ht_sink]") {
	RadixSinkFixture fixture("1GB", true);
	auto &global = fixture.Global();
	fixture.SetPayload(Value(string(2048, 'p')));
	// Unique groups with 4MB of states at every vector size
	const idx_t rows = 2048;
	for (idx_t offset = 0; offset < rows; offset += STANDARD_VECTOR_SIZE) {
		fixture.Keys(offset, NumericLimits<idx_t>::Maximum());
		fixture.Sink();
	}
	fixture.Combine(0);
	const auto retained = global.retained_arena_size.load();
	REQUIRE(retained > 0);
	REQUIRE(fixture.ScanGroupCount() == rows);
	REQUIRE(global.max_partition_size < retained / global.partitions.size());
}

TEST_CASE("Concurrent finalizes charge their retained-arena share against the grant", "[radix_ht_sink]") {
	RadixSinkFixture fixture("1GB", true);
	auto &global = fixture.Global();
	fixture.SetPayload(Value(string(2048, 'p')));
	// Two producers that keep their arenas leave each partition a combine that copies its share of them
	for (idx_t worker = 0; worker < 2; worker++) {
		for (idx_t i = 0; i < 4; i++) {
			fixture.Keys(0, STANDARD_VECTOR_SIZE);
			fixture.Sink(worker);
		}
		fixture.Combine(worker);
	}
	REQUIRE(global.retained_arena_size.load() > 0);
	REQUIRE(global.total_exported_size.load() == 0);
	fixture.radix->Finalize(*fixture.con.context, *fixture.global);
	REQUIRE(global.finalize_done.load() < global.partitions.size());
	const auto share = global.RetainedArenaShare();
	REQUIRE(global.max_partition_size >= share + MinValue<idx_t>(share, ArenaAllocator::ARENA_ALLOCATOR_MAX_CAPACITY));
	const auto threads = fixture.radix->MaxThreads(*fixture.global);
	const auto retained = global.retained_arena_size.load();
	const auto reservation = global.temporary_memory_state->GetReservation();
	const auto usable = reservation - MinValue(reservation, retained);
	const auto any_combining = global.finalize_done.load() < global.partitions.size();
	const auto staging = any_combining ? global.RetainedArenaShare() : idx_t(0);
	REQUIRE(threads <= MaxValue<idx_t>(usable / (global.max_partition_size + staging), 1));
	// Partitions as large as the limit fit one at a time, so only one partition's need stays declared
	REQUIRE(global.partitions.size() > 1);
	global.max_partition_size = global.memory_limit;
	REQUIRE(fixture.radix->MaxThreads(*fixture.global) == 1);
	REQUIRE(global.temporary_memory_state->GetRemainingSize() == retained + global.max_partition_size + staging);
	// Once every partition is finalized, nothing copies the retained arenas any more
	global.finalize_done = global.partitions.size();
	REQUIRE(fixture.radix->MaxThreads(*fixture.global) == 1);
	REQUIRE(global.temporary_memory_state->GetRemainingSize() == retained + global.max_partition_size);
}

TEST_CASE("The arena budget leaves room for an export batch per thread", "[radix_ht_sink]") {
	RadixSinkFixture fixture("1GB", true);
	auto &global = fixture.Global();
	auto &client = fixture.con.context->GetContext();
	fixture.Keys(0, STANDARD_VECTOR_SIZE);
	fixture.Sink();
	auto &memory_state = *global.temporary_memory_state;
	memory_state.SetRemainingSizeAndUpdateReservation(client, 128ULL << 20);
	const auto small_grant_budget = global.ArenaBudget();
	memory_state.SetRemainingSizeAndUpdateReservation(client, 512ULL << 20);
	// A larger grant raises the thread limit, so each thread may stage a larger export batch
	REQUIRE(global.GetThreadLimit() > (128ULL << 20) / global.number_of_threads);
	REQUIRE(global.ArenaBudget() < small_grant_budget);
	fixture.Combine(0);
	REQUIRE(fixture.ScanGroupCount() == STANDARD_VECTOR_SIZE);
}

TEST_CASE("An idle reused worker's combine keeps the live sinker count", "[radix_ht_sink]") {
	RadixSinkFixture fixture("128MiB", true, LogicalType::VARCHAR, 2);
	fixture.Keys(0, 1);
	fixture.Sink(1);
	fixture.Combine(1);
	REQUIRE(fixture.ScanGroupCount() == 1);
	fixture.radix->ResetGlobalSinkState(*fixture.con.context, *fixture.global, 2);
	fixture.radix->ResetLocalSinkState(fixture.context, *fixture.global, *fixture.locals[1]);
	fixture.Sink(0);
	// Worker 1 got no rows in this iteration, so its combine retires nothing
	fixture.Combine(1);
	REQUIRE(fixture.Global().live_sinkers.load() == 1);
	fixture.Combine(0);
	REQUIRE(fixture.ScanGroupCount() == 1);
}

TEST_CASE("A combine exports its arena once the retained arenas leave no room for it and its result copy",
          "[radix_ht_sink]") {
	RadixSinkFixture fixture("256MB", true);
	auto &global = fixture.Global();
	auto &local = fixture.Local();
	fixture.SetPayload(Value(string(2048, 'p')));
	const idx_t rounds = 4 * 1024 * 1024 / (STANDARD_VECTOR_SIZE * 2048) + 1;
	for (idx_t i = 0; i < rounds; i++) {
		fixture.Keys(0, STANDARD_VECTOR_SIZE);
		fixture.Sink();
	}
	REQUIRE(local.contribution->exported_bytes == 0);
	const auto arena = local.ht->GetAggregateAllocator()->AllocationSize();
	REQUIRE(global.ArenaBudget() > 4 * arena);
	// Earlier producers retained arenas, so this arena fits beside them, but not with the copy of its groups
	const auto step = local.counted_arena_step;
	const auto retained = (global.ArenaBudget(step) - arena - arena / 2) / 2;
	global.retained_arena_size += retained;
	// Rows of other threads leave room for one and a half arenas beside the retained ones
	const auto rows = global.ArenaBudget(step) - retained - arena - arena / 2;
	global.total_row_size += rows;
	REQUIRE(global.total_arena_size.load() <= global.ArenaBudget());
	REQUIRE(retained + arena <= global.ArenaBudget(step));
	REQUIRE(retained + 2 * arena > global.ArenaBudget(step));
	fixture.Combine(0);
	global.total_row_size -= rows;
	global.retained_arena_size -= retained;
	REQUIRE(global.contributions.back()->exported_bytes > 0);
	REQUIRE(fixture.ScanGroupCount() == STANDARD_VECTOR_SIZE);
}

TEST_CASE("A contribution bounds a partition by its exports at every width", "[radix_ht_sink]") {
	RadixSinkFixture fixture("256MB", true, LogicalType::VARCHAR, 1);
	auto &global = fixture.Global();
	auto ht = fixture.radix->CreateHT(*fixture.con.context, global.config.sink_capacity, 0);
	RadixHTContribution contribution;
	// One group, so both exports reach the same final partition
	fixture.Keys(0, 1);
	fixture.SetPayload(Value(string(128, 'x')));
	for (const idx_t bits : {idx_t(2), idx_t(3)}) {
		ht->AddChunk(fixture.chunk, fixture.payload, fixture.filter);
		contribution.Append(*ht);
		contribution.Export(*fixture.con.context, *global.spill_plan, STANDARD_VECTOR_SIZE, bits);
		ht->ReleaseAggregateAllocator();
	}
	REQUIRE(contribution.exported_bytes > 0);
	REQUIRE(contribution.largest_exported_partition == contribution.exported_bytes);
}

// Combines with half an arena to spare beside the arena and its result copy, the largest exported partition at half an
// arena and the even share at the given tenths of an arena, and tells whether the combine exported
static bool CombineExportsBesideEvenShare(idx_t even_tenths) {
	RadixSinkFixture fixture("256MB", true);
	auto &global = fixture.Global();
	auto &local = fixture.Local();
	fixture.SetPayload(Value(string(2048, 'p')));
	const idx_t rounds = 4 * 1024 * 1024 / (STANDARD_VECTOR_SIZE * 2048) + 1;
	for (idx_t i = 0; i < rounds; i++) {
		fixture.Keys(0, STANDARD_VECTOR_SIZE);
		fixture.Sink();
	}
	REQUIRE(local.contribution->exported_bytes == 0);
	const auto arena = local.ht->GetAggregateAllocator()->AllocationSize();
	const auto bits = MaxValue(global.config.GetRadixBits(), global.exported_radix_bits.load());
	const auto partitions = RadixPartitioning::NumberOfPartitions(bits);
	const auto exported = arena * even_tenths / 10 * partitions / RadixHTConfig::EXPORTED_PARTITION_SKEW_FACTOR;
	global.total_exported_size += exported;
	const auto step = local.counted_arena_step;
	const auto rows = global.ArenaBudget(step) - 2 * arena - arena / 2;
	global.total_row_size += rows;
	global.exported_partition_bound = arena / 2;
	REQUIRE(2 * arena <= global.ArenaBudget(step));
	fixture.Combine(0);
	global.total_row_size -= rows;
	global.exported_partition_bound = 0;
	global.total_exported_size -= exported;
	const auto exported_arena = global.contributions.back()->exported_bytes > 0;
	REQUIRE(fixture.ScanGroupCount() == STANDARD_VECTOR_SIZE);
	return exported_arena;
}

TEST_CASE("A combine leaves room only for the imports beyond the even share", "[radix_ht_sink]") {
	// The imports exceed the even share by a tenth of an arena, and three times that fits in the half arena
	REQUIRE_FALSE(CombineExportsBesideEvenShare(4));
	// By a fifth of an arena, three times that does not fit
	REQUIRE(CombineExportsBesideEvenShare(3));
}

TEST_CASE("A combine exports the last arena of a thread that exported", "[radix_ht_sink]") {
	RadixSinkFixture fixture("256MB", true);
	auto &global = fixture.Global();
	auto &local = fixture.Local();
	fixture.SetPayload(Value(string(2048, 'p')));
	auto offset = SinkUntilExport(fixture);
	fixture.Keys(offset, NumericLimits<idx_t>::Maximum());
	fixture.Sink();
	offset += STANDARD_VECTOR_SIZE;
	REQUIRE(local.ht->GetAggregateAllocator()->AllocationSize() > 0);
	// The last arena fits the budget, yet a thread that ran short once exports it too
	fixture.Combine(0);
	REQUIRE(global.retained_arena_size.load() == 0);
	REQUIRE(fixture.ScanGroupCount() == offset);
}

TEST_CASE("A combine sizes its result copy from every state in its arena", "[radix_ht_sink]") {
	RadixSinkFixture fixture("256MB", true);
	auto &global = fixture.Global();
	auto &local = fixture.Local();
	const idx_t groups = 16 * global.number_of_threads * STANDARD_VECTOR_SIZE;
	fixture.SetPayload(Value(string(48 * 1024 * 1024 / groups, 'p')));
	for (idx_t offset = 0; offset < groups; offset += STANDARD_VECTOR_SIZE) {
		fixture.Keys(offset, groups);
		fixture.Sink();
	}
	// After an abandon the table counts one vector of groups, while the arena holds the states of all of them
	local.ht->Abandon();
	fixture.Keys(0, groups);
	fixture.Sink();
	REQUIRE(local.ht->Count() == STANDARD_VECTOR_SIZE);
	REQUIRE(local.contribution->exported_bytes == 0);
	const auto arena = local.ht->GetAggregateAllocator()->AllocationSize();
	const auto step = local.counted_arena_step;
	const auto retained = (global.ArenaBudget(step) - arena - arena / 2) / 2;
	global.retained_arena_size += retained;
	const auto rows = global.ArenaBudget(step) - retained - arena - arena / 2;
	global.total_row_size += rows;
	// The copy of one vector of groups per thread fits beside the retained arenas, a copy of the whole arena does not
	REQUIRE(retained + arena + arena / 4 <= global.ArenaBudget(step));
	REQUIRE(retained + 2 * arena > global.ArenaBudget(step));
	fixture.Combine(0);
	global.total_row_size -= rows;
	global.retained_arena_size -= retained;
	REQUIRE(global.contributions.back()->exported_bytes == 0);
	REQUIRE(fixture.ScanGroupCount() == groups);
}

TEST_CASE("A combine counts one vector of groups per thread in its result copy", "[radix_ht_sink]") {
	RadixSinkFixture fixture("256MB", true);
	auto &global = fixture.Global();
	auto &local = fixture.Local();
	const idx_t groups = 16 * global.number_of_threads * STANDARD_VECTOR_SIZE;
	fixture.SetPayload(Value(string(48 * 1024 * 1024 / groups, 'p')));
	for (idx_t offset = 0; offset < groups; offset += STANDARD_VECTOR_SIZE) {
		fixture.Keys(offset, groups);
		fixture.Sink();
	}
	REQUIRE(local.contribution->exported_bytes == 0);
	const auto arena = local.ht->GetAggregateAllocator()->AllocationSize();
	const auto step = local.counted_arena_step;
	// The copy of one vector per thread is a sixteenth of the arena, of one vector in total a 64th
	const auto target = arena + arena / 32;
	idx_t rows = 0;
	for (idx_t i = 0; i < 8 && global.ArenaBudget(step) > target; i++) {
		const auto excess = global.ArenaBudget(step) - target;
		rows += excess;
		global.total_row_size += excess;
	}
	REQUIRE(arena + arena / 64 <= global.ArenaBudget(step));
	REQUIRE(arena + arena / 16 > global.ArenaBudget(step));
	fixture.Combine(0);
	global.total_row_size -= rows;
	REQUIRE(global.contributions.back()->exported_bytes > 0);
	REQUIRE(fixture.ScanGroupCount() == groups);
}

TEST_CASE("A retaining combine reserves the live arenas beside the retained ones", "[radix_ht_sink]") {
	RadixSinkFixture fixture("1GB", true, LogicalType::VARCHAR, 3);
	auto &global = fixture.Global();
	fixture.SetPayload(Value(string(2048, 'p')));
	const idx_t rounds = 16 * 1024 * 1024 / (STANDARD_VECTOR_SIZE * 2048) + 1;
	for (idx_t i = 0; i < 3 * rounds; i++) {
		fixture.Keys(0, STANDARD_VECTOR_SIZE);
		fixture.Sink(0);
	}
	for (idx_t i = 0; i < rounds; i++) {
		fixture.Keys(0, STANDARD_VECTOR_SIZE);
		fixture.Sink(1);
	}
	fixture.Combine(1);
	REQUIRE(global.retained_arena_size.load() > 0);
	REQUIRE(global.total_arena_size.load() > 2 * global.retained_arena_size.load());
	// Worker 0 still sinks, so the minimum covers its live arena, the retained one and the sink's own floor
	REQUIRE(global.temporary_memory_state->GetMinimumReservation() >=
	        global.total_arena_size.load() + global.retained_arena_size.load() + global.minimum_reservation.load());
	const auto retained = global.retained_arena_size.load();
	fixture.Combine(0);
	// The last producer retains its arena too, and the minimum counts it once
	REQUIRE(global.retained_arena_size.load() > retained);
	const auto floor =
	    (global.minimum_reservation.load() + global.number_of_threads * global.block_alloc_size) / 8 * 10;
	REQUIRE(global.temporary_memory_state->GetMinimumReservation() <= floor + global.retained_arena_size.load());
	REQUIRE(fixture.ScanGroupCount() == STANDARD_VECTOR_SIZE);
}

TEST_CASE("A reset sink counts its sizes from zero again", "[radix_ht_sink]") {
	RadixSinkFixture fixture("256MB", true, LogicalType::VARCHAR, 2);
	auto &global = fixture.Global();
	fixture.SetPayload(Value(string(2048, 'p')));
	fixture.Keys(0, STANDARD_VECTOR_SIZE);
	fixture.Sink(0);
	REQUIRE(global.total_arena_size.load() > 0);
	// An export earlier in the iteration counts too
	global.total_exported_size += STANDARD_VECTOR_SIZE;
	// The iteration ends before this worker combines, then the sink is reset for the next one
	fixture.radix->ResetGlobalSinkState(*fixture.con.context, *fixture.global, 2);
	fixture.radix->ResetLocalSinkState(fixture.context, *fixture.global, *fixture.locals[0]);
	REQUIRE(global.total_arena_size.load() == 0);
	REQUIRE(global.total_arena_step.load() == 0);
	REQUIRE(global.total_row_size.load() == 0);
	REQUIRE(global.live_sinkers.load() == 0);
	REQUIRE(global.total_exported_size.load() == 0);
	fixture.Sink(0);
	auto &local = fixture.Local(0);
	REQUIRE(global.total_arena_size.load() == local.counted_arena_size);
	REQUIRE(global.total_row_size.load() == local.counted_row_size);
	fixture.Combine(0);
	REQUIRE(fixture.ScanGroupCount() == STANDARD_VECTOR_SIZE);
}

TEST_CASE("Arena pressure keeps states resident without temporary storage", "[radix_ht_sink]") {
	RadixSinkFixture fixture("64MB", true);
	REQUIRE_NO_FAIL(fixture.con.Query("SET temp_directory=''"));
	auto &local = fixture.Local();
	auto &global = fixture.Global();
	fixture.SetPayload(Value(string(1024, 'p')));
	fixture.Keys(0, STANDARD_VECTOR_SIZE);
	fixture.Sink();
	// Pressure never trips while no export can leave memory
	const auto bump = global.ArenaBudget();
	global.total_arena_size += bump;
	REQUIRE_FALSE(global.StatePressureExceeded(local));
	global.total_arena_size -= bump;
	REQUIRE(local.contribution->exported_bytes == 0);
	// Neither does the combine, even when the retained arenas leave it no room
	global.retained_arena_size += bump;
	fixture.Combine(0);
	global.retained_arena_size -= bump;
	REQUIRE(global.contributions.back()->exported_bytes == 0);
	REQUIRE(fixture.ScanGroupCount() == STANDARD_VECTOR_SIZE);
}

TEST_CASE("Arena demand anticipates another chunk of wide per-chunk growth", "[radix_ht_sink]") {
	RadixSinkFixture fixture("256MB", true);
	auto &local = fixture.Local();
	auto &global = fixture.Global();
	fixture.SetPayload(Value(string(1024, 'p')));
	fixture.Keys(0, STANDARD_VECTOR_SIZE);
	fixture.Sink();
	REQUIRE(local.last_arena_delta == local.ht->GetAggregateAllocator()->AllocationSize());
	REQUIRE_FALSE(global.StatePressureExceeded(local));
	// A chunk that grew the arena by the whole budget projects the same growth for the next one
	const auto saved_delta = local.last_arena_delta;
	local.last_arena_delta = global.ArenaBudget(local.counted_arena_step);
	REQUIRE(global.StatePressureExceeded(local));
	local.last_arena_delta = saved_delta;
	fixture.Combine(0);
	REQUIRE(fixture.ScanGroupCount() == STANDARD_VECTOR_SIZE);
}

TEST_CASE("Arena demand leaves room for every state of the next chunk to double", "[radix_ht_sink]") {
	RadixSinkFixture fixture("1GB", true);
	auto &local = fixture.Local();
	auto &global = fixture.Global();
	const Value payload(string(32 * 1024 * 1024 / STANDARD_VECTOR_SIZE, 'p'));
	fixture.SetPayload(payload);
	fixture.Keys(0, STANDARD_VECTOR_SIZE);
	fixture.Sink();
	// A chunk without growth leaves one arena block as the projected step
	fixture.SetPayload(Value(LogicalType::VARCHAR));
	fixture.Sink();
	REQUIRE(local.contribution->exported_bytes == 0);
	REQUIRE(local.last_arena_delta == 0);
	const auto arena = local.ht->GetAggregateAllocator()->AllocationSize();
	const auto room = arena / 4 * 3;
	REQUIRE(room > ArenaAllocator::ARENA_ALLOCATOR_MAX_CAPACITY);
	// One block or half a doubling of every state fits beside the other arenas, a full doubling does not
	const auto step = local.counted_arena_step;
	const auto others = global.ArenaBudget(step) - arena - room;
	global.total_arena_size += others;
	REQUIRE(global.StatePressureExceeded(local));
	global.total_arena_size -= others;
	// The other threads leave room for that doubling too, while this thread's demand holds its own
	REQUIRE(global.total_arena_step >= arena);
	// A state that outgrows one export batch at its next doubling also needs room for its copy beyond that batch
	const auto next_state = 2 * (arena / STANDARD_VECTOR_SIZE);
	const auto export_batch = global.GetThreadLimit() / RadixHTConfig::AGGREGATE_STATE_SPILL_DIVISOR;
	const auto copy = next_state - MinValue(next_state, export_batch);
	const auto fitting = global.ArenaBudget(step) - arena - step - arena / 8 - copy;
	global.total_arena_size += fitting;
	REQUIRE_FALSE(global.StatePressureExceeded(local));
	global.total_arena_size -= fitting;
	// No chunk follows a combine, so the arena and its copy fit beside other rows once its step leaves the headroom
	const auto rows = global.ArenaBudget(step) - 2 * arena - step / 2;
	global.total_row_size += rows;
	REQUIRE(2 * arena <= global.ArenaBudget(step));
	REQUIRE(2 * arena > global.ArenaBudget());
	fixture.Combine(0);
	global.total_row_size -= rows;
	REQUIRE(global.contributions.back()->exported_bytes == 0);
	REQUIRE(fixture.ScanGroupCount(payload) == STANDARD_VECTOR_SIZE);
}

TEST_CASE("Radix aggregation keeps states that fit with one more arena block", "[radix_ht_sink]") {
	RadixSinkFixture fixture("1GB", true);
	fixture.Keys(0, STANDARD_VECTOR_SIZE);
	fixture.Sink();
	auto &local = fixture.Local();
	auto &global = fixture.Global();
	auto &ht = *local.ht;
	const Value payload(string(32 * 1024 * 1024 / STANDARD_VECTOR_SIZE, 'p'));
	fixture.SetPayload(payload);
	// Grow the states past one arena block, stopping before the sink makes its pressure decision.
	ht.AddChunk(fixture.chunk, fixture.payload, fixture.filter);
	const auto total_size = ht.GetSizeInBytes();
	const auto arena_size = ht.GetAggregateAllocator()->AllocationSize();
	const auto block_size = ArenaAllocator::ARENA_ALLOCATOR_MAX_CAPACITY;
	REQUIRE(arena_size > block_size);
	REQUIRE(arena_size * 5 > total_size * 4);
	auto &memory_state = *global.temporary_memory_state;
	auto &client = fixture.con.context->GetContext();
	// The budget decides, not the reservation
	memory_state.SetRemainingSizeAndUpdateReservation(client, global.number_of_threads * (arena_size + block_size / 2) /
	                                                              8 * 10);
	REQUIRE_FALSE(global.StatePressureExceeded(local));

	fixture.SetPayload(Value(LogicalType::VARCHAR));
	fixture.Sink();
	REQUIRE_FALSE(global.external);
	REQUIRE((local.contribution->exported_bytes == 0));
	// The demand includes the next arena block
	const auto others = global.ArenaBudget(local.counted_arena_step) - local.counted_arena_size;
	global.total_arena_size += others;
	REQUIRE(global.StatePressureExceeded(local));
	global.total_arena_size -= others;
	// Spilling does not export while the arenas fit
	local.PrepareForSpill(global);
	REQUIRE_FALSE(global.external);
	REQUIRE_FALSE(global.StatePressureExceeded(local));
	fixture.Combine(0);
	REQUIRE(fixture.ScanGroupCount(payload) == STANDARD_VECTOR_SIZE);
}

TEST_CASE("A spilling thread projects no doubling of its states", "[radix_ht_sink]") {
	RadixSinkFixture fixture("1GB", true, LogicalType::VARCHAR, 1);
	auto &global = fixture.Global();
	auto &local = fixture.Local();
	fixture.Keys(0, 1);
	fixture.SetPayload(Value(string(2 * ArenaAllocator::ARENA_ALLOCATOR_MAX_CAPACITY / STANDARD_VECTOR_SIZE, 'p')));
	fixture.Sink();
	REQUIRE(local.ht->GetAggregateAllocator()->AllocationSize() > ArenaAllocator::ARENA_ALLOCATOR_MAX_CAPACITY);
	// Once it spills, the next chunk adds at most one arena block
	global.external = true;
	fixture.SetPayload(Value(LogicalType::VARCHAR));
	fixture.Sink();
	REQUIRE(local.spilling);
	REQUIRE(local.counted_arena_step == ArenaAllocator::ARENA_ALLOCATOR_MAX_CAPACITY);
	fixture.Combine(0);
	REQUIRE(fixture.ScanGroupCount() == 1);
}

TEST_CASE("A first export routes its batch to the sink's partition width", "[radix_ht_sink]") {
	// At 64MB the sink-wide width is more than one bit wider and left to the finalize, at 250MB it is one bit wider
	for (const auto memory_limit : {"64MB", "250MB"}) {
		RadixSinkFixture fixture(memory_limit, true, LogicalType::VARCHAR, 1);
		auto &global = fixture.Global();
		auto &local = fixture.Local();
		// Another thread's export already raised the sink-wide width
		global.exported_radix_bits = RadixHTConfig::MAXIMUM_FINAL_SINK_RADIX_BITS;
		fixture.SetPayload(Value(string(2048, 'p')));
		idx_t offset = 0;
		// At most 1GB of payload, four times the limit, at every vector size
		const idx_t max_rounds = 1024 * 1024 * 1024 / (STANDARD_VECTOR_SIZE * 2048) + 1;
		for (idx_t round = 0; round < max_rounds && local.contribution->exported_bytes == 0; round++) {
			fixture.Keys(offset, NumericLimits<idx_t>::Maximum());
			fixture.Sink();
			offset += STANDARD_VECTOR_SIZE;
		}
		REQUIRE(local.contribution->exported_bytes > 0);
		const auto sink_bits = global.config.GetRadixBits();
		const auto wide_bits = global.exported_radix_bits.load();
		const auto one_bit = string(memory_limit) == "250MB";
		REQUIRE(sink_bits > 0);
		REQUIRE((wide_bits == sink_bits + 1) == one_bit);
		REQUIRE(wide_bits > sink_bits);
		const auto bits = one_bit ? wide_bits : sink_bits;
		for (idx_t b = 0; b < local.contribution->exported.size(); b++) {
			REQUIRE(local.contribution->exported[b].empty() == (b != bits));
		}
		fixture.Combine(0);
		REQUIRE(fixture.ScanGroupCount() == offset);
	}
}

TEST_CASE("A thread's size changes reach the sink-wide totals", "[radix_ht_sink]") {
	RadixSinkFixture fixture("1GB", true, LogicalType::VARCHAR, 1);
	auto &global = fixture.Global();
	auto &local = fixture.Local();
	// New groups with NULL payloads grow the rows but not the arena, at most 1M rows at every vector size
	fixture.Keys(0, NumericLimits<idx_t>::Maximum());
	fixture.Sink();
	const auto row_size = global.total_row_size.load();
	idx_t offset = STANDARD_VECTOR_SIZE;
	for (; offset < 1024 * 1024 && global.total_row_size.load() == row_size; offset += STANDARD_VECTOR_SIZE) {
		fixture.Keys(offset, NumericLimits<idx_t>::Maximum());
		fixture.Sink();
	}
	REQUIRE(global.total_row_size.load() > row_size);
	REQUIRE(global.total_row_size.load() == local.counted_row_size);
	// A chunk that grows the arena by more than its block step raises the step, a chunk without growth lowers it
	fixture.SetPayload(Value(string(2 * ArenaAllocator::ARENA_ALLOCATOR_MAX_CAPACITY / STANDARD_VECTOR_SIZE + 1, 'p')));
	fixture.Keys(0, STANDARD_VECTOR_SIZE);
	fixture.Sink();
	const auto arena_step = global.total_arena_step.load();
	fixture.SetPayload(Value(LogicalType::VARCHAR));
	fixture.Keys(0, STANDARD_VECTOR_SIZE);
	fixture.Sink();
	REQUIRE(global.total_arena_step.load() < arena_step);
	REQUIRE(global.total_arena_step.load() == local.counted_arena_step);
	fixture.Combine(0);
	REQUIRE(fixture.ScanGroupCount() == offset);
}

TEST_CASE("A reduced reservation does not prevent external aggregation", "[radix_ht_sink]") {
	RadixSinkFixture fixture("128MB");
	auto &global = fixture.Global();
	const auto radix_bits = global.config.GetRadixBits();
	const auto minimum_reservation = global.minimum_reservation.load();
	REQUIRE(radix_bits > 1);
	global.temporary_memory_state->SetRemainingSizeAndUpdateReservation(fixture.con.context->GetContext(), 1);
	global.config.SetRadixBits(1);
	REQUIRE(global.config.GetRadixBits() == radix_bits);
	REQUIRE_FALSE(global.external);
	global.config.SetRadixBitsToExternal();
	REQUIRE(global.external);
	REQUIRE(global.config.GetRadixBits() == radix_bits);
	REQUIRE(global.minimum_reservation == minimum_reservation);
	fixture.Keys(0, STANDARD_VECTOR_SIZE);
	fixture.Sink();
	fixture.Combine(0);
	REQUIRE(fixture.ScanGroupCount() == STANDARD_VECTOR_SIZE);
}

TEST_CASE("Aggregate reservations without temporary storage cover the current usage", "[radix_ht_sink]") {
	RadixSinkFixture fixture("128MiB");
	REQUIRE_NO_FAIL(fixture.con.Query("SET temp_directory=''"));
	constexpr idx_t group_count = 16384;
	for (idx_t offset = 0; offset < group_count; offset += STANDARD_VECTOR_SIZE) {
		fixture.Keys(offset, group_count, 2048);
		fixture.Sink();
	}
	auto &global = fixture.Global();
	auto &local = fixture.Local();
	REQUIRE_FALSE(global.external);
	REQUIRE_FALSE(local.spilling);
	REQUIRE(local.ht->Count() == group_count);
	fixture.Combine(0);
	REQUIRE(fixture.ScanGroupCount() == group_count);
}

TEST_CASE("Finished aggregate sources release their local hash tables", "[radix_ht_sink]") {
	RadixSinkFixture fixture("128MB");
	fixture.Keys(0, STANDARD_VECTOR_SIZE);
	fixture.Sink(0);
	fixture.Sink(1);
	fixture.Combine(0);
	fixture.Combine(1);
	fixture.radix->SetMultiScan(*fixture.global);
	fixture.radix->Finalize(*fixture.con.context, *fixture.global);
	fixture.radix->MaxThreads(*fixture.global);
	auto source = fixture.radix->GetGlobalSourceState(*fixture.con.context);
	auto scan = [&]() {
		auto local_source = fixture.radix->GetLocalSourceState(fixture.context);
		OperatorSourceInput input {*source, *local_source, fixture.interrupt};
		DataChunk output;
		output.Initialize(Allocator::Get(*fixture.con.context), fixture.chunk.GetTypes());
		idx_t count = 0;
		while (true) {
			output.Reset();
			const auto result = fixture.radix->GetData(fixture.context, output, *fixture.global, input);
			REQUIRE(result != SourceResultType::BLOCKED);
			count += output.size();
			if (result == SourceResultType::FINISHED) {
				break;
			}
		}
		REQUIRE(count == STANDARD_VECTOR_SIZE);
		auto &manager = BufferManager::GetBufferManager(*fixture.con.context);
		const auto used_memory = manager.GetUsedMemory();
		local_source.reset();
		return used_memory - manager.GetUsedMemory();
	};
	const auto first_scan_retained = scan();
	fixture.radix->ResetGlobalSourceState(*fixture.con.context, *source);
	// A rescan needs the same scan buffers but no hash table to finalize the partitions.
	REQUIRE(first_scan_retained == scan());
}

TEST_CASE("State export retires aggregate telemetry even after another worker combines", "[radix_ht_sink]") {
	for (const idx_t input_count : {idx_t(262144), idx_t(1114112)}) {
		CAPTURE(input_count);
		RadixSinkFixture fixture("512MB", true);
		fixture.Keys(0, 65536);
		fixture.Sink();
		fixture.Local().ht->Resize(262144);
		fixture.Local().local_sink_capacity = fixture.Local().ht->Capacity();
		for (idx_t offset = STANDARD_VECTOR_SIZE; offset < input_count; offset += STANDARD_VECTOR_SIZE) {
			fixture.Keys(offset, 65536);
			fixture.Sink();
		}
		auto &local = fixture.Local();
		REQUIRE(local.ht->Capacity() > fixture.Global().config.sink_capacity);
		REQUIRE(local.ht->GetAdaptivityState().HLLEnabled());
		fixture.Sink(1);
		fixture.Combine(1);
		REQUIRE(PublishedNativeCount(fixture.Global()) > 0);
		fixture.SetPayload(Value(string(2048, 'p')));
		const auto bump = fixture.Global().ArenaBudget();
		fixture.Global().total_arena_size += bump;
		for (idx_t offset = 0; offset < 65536 && (local.contribution->exported_bytes == 0);
		     offset += STANDARD_VECTOR_SIZE) {
			fixture.Keys(offset, 65536);
			fixture.Sink();
		}
		REQUIRE_FALSE((local.contribution->exported_bytes == 0));
		fixture.Global().total_arena_size -= bump;
		REQUIRE(fixture.Global().external);
		REQUIRE_FALSE(local.ht->GetAdaptivityState().HLLEnabled());
		REQUIRE(local.spilling);
		REQUIRE(local.ht->Capacity() == fixture.Global().config.sink_capacity);
		fixture.SetPayload(Value(LogicalType::VARCHAR));
		for (idx_t offset = 0; offset < 1048576; offset += STANDARD_VECTOR_SIZE) {
			fixture.Keys(offset, 65536);
			fixture.Sink();
		}
		fixture.radix->ResetLocalSinkState(fixture.context, *fixture.global, *fixture.locals[0]);
		REQUIRE(local.ht->GetAdaptivityState().HLLEnabled());
		REQUIRE_FALSE(local.spilling);
		REQUIRE_FALSE(local.ht->GetAdaptivityState().LookupsSkipped());
		REQUIRE(local.ht->GetAdaptivityState().GetSinkCount() == 0);
		REQUIRE(local.ht->GetAdaptivityState().GetCycleInputCount() == 0);
		REQUIRE(local.ht->GetAdaptivityState().GetSkippedInputCount() == 0);
	}
}

TEST_CASE("Aggregate lookup history tolerates short unique runs and decays", "[radix_ht_sink]") {
	RadixSinkFixture fixture("8GB");
	fixture.Keys(0, NumericLimits<idx_t>::Maximum());
	fixture.Sink();
	auto &ht = *fixture.Local().ht;
	// Keep growth from bypassing the small-table lookup policy.
	ht.EnableHLL(false);
	const auto &state = ht.GetAdaptivityState();
	const auto capacity = ht.Capacity();
	const auto minimum_input = RadixHTAdaptivity::MIN_INPUT_ROWS_BEFORE_LOOKUP_SKIP;
	idx_t offset = STANDARD_VECTOR_SIZE;
	while (state.GetSinkCount() < minimum_input + 2 * capacity) {
		fixture.Keys(offset, NumericLimits<idx_t>::Maximum());
		offset += STANDARD_VECTOR_SIZE;
		fixture.Sink();
		if (ht.Count() != 0) {
			// Repeat keys within the fill, without reusing keys across fills.
			fixture.Sink();
		}
		REQUIRE_FALSE(state.LookupsSkipped());
		if (state.GetSinkCount() >= minimum_input && ht.Count() == 0) {
			break;
		}
	}
	REQUIRE(state.GetSinkCount() >= minimum_input);
	REQUIRE(ht.Count() == 0);
	REQUIRE(ht.Capacity() == capacity);

	const auto unique_fill = [&]() {
		for (idx_t input = 0; input < 2 * capacity; input += STANDARD_VECTOR_SIZE) {
			fixture.Keys(offset, NumericLimits<idx_t>::Maximum());
			offset += STANDARD_VECTOR_SIZE;
			fixture.Sink();
			if (ht.Count() == 0) {
				break;
			}
		}
		REQUIRE(ht.Count() == 0);
		REQUIRE(state.GetCycleInputCount() == 0);
		REQUIRE(ht.Capacity() == capacity);
	};
	unique_fill();
	REQUIRE_FALSE(state.LookupsSkipped());
	for (idx_t fill = 0; fill < 32 && !state.LookupsSkipped(); fill++) {
		unique_fill();
	}
	REQUIRE(state.LookupsSkipped());
	REQUIRE_FALSE(state.HLLEnabled());
	REQUIRE_FALSE(fixture.Global().external);
	fixture.Combine(0);
	REQUIRE(fixture.ScanGroupCount() == offset);
}

enum class LookupRetryMode : uint8_t { DEFAULT, NO_HLL, EXTERNAL, MEMORY_PRESSURE };

static void CheckLookupRetry(LookupRetryMode mode) {
	// Keep chunk metadata at tiny vector sizes from triggering spill before the lookup decision.
	RadixSinkFixture fixture("8GB");
	fixture.Keys(0, NumericLimits<idx_t>::Maximum());
	fixture.Sink();
	auto &local = fixture.Local();
	auto &ht = *local.ht;
	const bool external = mode == LookupRetryMode::EXTERNAL;
	const bool hll_enabled = !external && mode != LookupRetryMode::NO_HLL;
	if (external) {
		fixture.Global().config.SetRadixBitsToExternal();
		REQUIRE(fixture.Global().external);
	} else if (!hll_enabled) {
		ht.EnableHLL(false);
	}
	const auto minimum_input = RadixHTAdaptivity::MIN_INPUT_ROWS_BEFORE_LOOKUP_SKIP;
	idx_t offset = STANDARD_VECTOR_SIZE;
	for (; offset < minimum_input + 2 * fixture.Global().config.sink_capacity; offset += STANDARD_VECTOR_SIZE) {
		fixture.Keys(offset, NumericLimits<idx_t>::Maximum());
		fixture.Sink();
		if (fixture.Local().ht->GetAdaptivityState().LookupsSkipped()) {
			offset += STANDARD_VECTOR_SIZE;
			break;
		}
	}
	CAPTURE(ht.GetAdaptivityState().GetSinkCount(), ht.GetSizeInBytes(), fixture.Global().GetThreadLimit(),
	        fixture.Global().external.load());
	REQUIRE(ht.GetAdaptivityState().LookupsSkipped());
	REQUIRE(ht.GetAdaptivityState().HLLEnabled() == hll_enabled);
	REQUIRE(ht.Count() == 0);
	const auto capacity = ht.Capacity();
	REQUIRE(capacity == fixture.Global().config.sink_capacity);
	REQUIRE(ht.GetAdaptivityState().GetSkippedInputCount() == 0);

	const auto sink = [&]() {
		if (mode == LookupRetryMode::MEMORY_PRESSURE) {
			ht.AddChunk(fixture.chunk, fixture.payload, fixture.filter);
			local.adaptivity.HandleSinkBoundary(fixture.Global(), local, true);
		} else {
			fixture.Sink();
		}
	};
	// Ordinary abandonment must not reset the skipped-input interval.
	for (; ht.GetAdaptivityState().GetSkippedInputCount() + STANDARD_VECTOR_SIZE <
	       RadixHTAdaptivity::MIN_LOOKUP_RETRY_ROWS;
	     offset += STANDARD_VECTOR_SIZE) {
		fixture.Keys(offset, NumericLimits<idx_t>::Maximum());
		sink();
		REQUIRE(ht.GetAdaptivityState().LookupsSkipped());
	}
	const auto unique_count = offset;
	const auto estimate = hll_enabled ? ht.GetAdaptivityState().GetHLLUpperBound() : 0;
	for (idx_t retry_input = 0; retry_input < 2 * capacity && ht.GetAdaptivityState().LookupsSkipped();
	     retry_input += STANDARD_VECTOR_SIZE) {
		fixture.Keys(retry_input, 64);
		sink();
	}
	REQUIRE_FALSE(ht.GetAdaptivityState().LookupsSkipped());
	REQUIRE(fixture.Global().external == external);
	REQUIRE(ht.GetAdaptivityState().HLLEnabled() == hll_enabled);
	if (hll_enabled) {
		REQUIRE(ht.GetAdaptivityState().GetHLLUpperBound() == estimate);
	}
	REQUIRE(ht.Capacity() == capacity);
	REQUIRE(ht.Count() == 0);
	REQUIRE(ht.GetAdaptivityState().GetCycleInputCount() == 0);
	const auto materialized = ht.GetMaterializedCount();
	for (idx_t hot_input = 0; hot_input < 1024; hot_input += STANDARD_VECTOR_SIZE) {
		fixture.Keys(hot_input, 64);
		fixture.Sink();
	}
	REQUIRE(ht.Count() == 64);
	REQUIRE(ht.GetMaterializedCount() == materialized + 64);
	fixture.Combine(0);
	REQUIRE(fixture.ScanGroupCount() == unique_count);
}

TEST_CASE("Aggregate lookup retries recover a small recurring domain after unique input", "[radix_ht_sink]") {
	SECTION("HLL enabled") {
		CheckLookupRetry(LookupRetryMode::DEFAULT);
	}
	SECTION("Memory-pressure retry boundaries") {
		CheckLookupRetry(LookupRetryMode::MEMORY_PRESSURE);
	}
}

TEST_CASE("Aggregate lookup retries recover after unique input with HLL disabled or external aggregation",
          "[radix_ht_sink][.]") {
	SECTION("HLL disabled") {
		CheckLookupRetry(LookupRetryMode::NO_HLL);
	}
	SECTION("External aggregation") {
		CheckLookupRetry(LookupRetryMode::EXTERNAL);
	}
}

TEST_CASE("Aggregate growth converges when cardinality is just above an occupancy limit", "[radix_ht_sink]") {
	RadixSinkFixture fixture("2GB", false, LogicalType::BIGINT);
	idx_t previous_capacity = fixture.Global().config.sink_capacity;
	idx_t growth_count = 0;
	for (idx_t offset = 0; offset < 800000; offset += STANDARD_VECTOR_SIZE) {
		fixture.chunk.Reset();
		{
			auto writer = FlatVector::Writer<int64_t>(fixture.chunk.data[0], STANDARD_VECTOR_SIZE);
			for (idx_t i = 0; i < STANDARD_VECTOR_SIZE; i++) {
				writer.WriteValue(132000 + (offset + i) % 44000);
			}
		}
		fixture.chunk.CheckCardinality(STANDARD_VECTOR_SIZE);
		fixture.Sink();
		const auto capacity = fixture.Local().ht->Capacity();
		if (capacity != previous_capacity) {
			REQUIRE_FALSE(fixture.Global().external);
			REQUIRE(capacity > previous_capacity);
			previous_capacity = capacity;
			growth_count++;
		}
	}
	REQUIRE(growth_count > 0);
	REQUIRE(fixture.Local().ht->Count() == 44000);
	REQUIRE_FALSE(fixture.Local().ht->GetAdaptivityState().LookupsSkipped());
	fixture.Combine(0);
	REQUIRE(fixture.ScanGroupCount() == 44000);
}

TEST_CASE("Aggregate memory accounting tracks hits and replacement tuple storage", "[radix_ht_sink]") {
	RadixSinkFixture fixture("128MB", true);
	fixture.Keys(0, STANDARD_VECTOR_SIZE, 800);
	fixture.Sink();
	auto &ht = *fixture.Local().ht;
	const auto wide_size = ht.GetSizeInBytes();
	const auto materialized = ht.GetMaterializedCount();
	const auto old_arena_size = ht.GetAggregateAllocator()->AllocationSize();
	fixture.SetPayload(Value(string(2048, 'p')));
	// Updating existing groups can grow aggregate states without allocating tuple blocks.
	ht.AddChunk(fixture.chunk, fixture.payload, fixture.filter);
	REQUIRE(ht.GetMaterializedCount() == materialized);
	const auto arena_growth = ht.GetAggregateAllocator()->AllocationSize() - old_arena_size;
	REQUIRE(arena_growth > 0);
	REQUIRE(ht.GetSizeInBytes() == wide_size + arena_growth);

	fixture.SetPayload(Value(LogicalType::VARCHAR));
	ht.ResetForNewIteration(ht.GetRadixBits());
	fixture.Keys(0, STANDARD_VECTOR_SIZE);
	ht.AddChunk(fixture.chunk, fixture.payload, fixture.filter);
	REQUIRE(ht.GetMaterializedCount() == materialized);
	const auto narrow_size = ht.GetSizeInBytes();
	REQUIRE(narrow_size < wide_size);

	ht.Abandon();
	const auto populated_size = ht.GetSizeInBytes();
	auto old_data = ht.AcquireData(ht.GetRadixBits() + 1);
	idx_t detached_count = 0;
	for (auto &input : old_data) {
		detached_count += input.data->Rows().Count();
	}
	REQUIRE(detached_count == materialized);
	REQUIRE(ht.GetSizeInBytes() < populated_size);
	const auto empty_size = ht.GetSizeInBytes();
	ht.AddChunk(fixture.chunk, fixture.payload, fixture.filter);
	REQUIRE(ht.GetMaterializedCount() == materialized);
	REQUIRE(ht.GetSizeInBytes() > empty_size);
}

struct AggregateAllocationFailure : PrivateAllocatorData {
public:
	static AggregateAllocationFailure &Install(DBConfig &config) {
		auto state = make_uniq<AggregateAllocationFailure>();
		auto &result = *state;
		config.options.enable_block_allocator = false;
		config.allocator = make_uniq<Allocator>(
		    [](PrivateAllocatorData *data, idx_t size) -> data_ptr_t {
			    auto &failure = data->Cast<AggregateAllocationFailure>();
			    if (size >= failure.minimum_size && failure.matches++ >= failure.allowed) {
				    if (--failure.remaining == 0) {
					    failure.Disable();
				    }
				    return nullptr;
			    }
			    return Allocator::DefaultAllocator().AllocateData(size);
		    },
		    [](PrivateAllocatorData *, data_ptr_t ptr, idx_t size) {
			    Allocator::DefaultAllocator().FreeData(ptr, size);
		    },
		    [](PrivateAllocatorData *, data_ptr_t ptr, idx_t old_size, idx_t size) {
			    return Allocator::DefaultAllocator().ReallocateData(ptr, old_size, size);
		    },
		    std::move(state));
		return result;
	}

	void FailAfter(ClientContext &context, idx_t size, idx_t successful_allocations) {
		// Cached blocks would bypass the test allocator.
		BlockAllocator::Get(DatabaseInstance::GetDatabase(context)).FlushAll();
		allowed = successful_allocations;
		matches = 0;
		// Fail the allocation and its reclaim retry, then allow cleanup to allocate.
		remaining = 2;
		minimum_size = size;
	}
	void Disable() {
		minimum_size = NumericLimits<idx_t>::Maximum();
	}

public:
	//! Number of matching allocation attempts.
	atomic<idx_t> matches {0};

private:
	atomic<idx_t> minimum_size {NumericLimits<idx_t>::Maximum()};
	atomic<idx_t> remaining {0};
	idx_t allowed = 0;
};

TEST_CASE("Spilling tolerates memory pressure while shrinking retained pointer allocations", "[radix_ht_sink]") {
	for (const bool fail_shrink : {false, true}) {
		CAPTURE(fail_shrink);
		DBConfig config;
		auto &failure = AggregateAllocationFailure::Install(config);
		RadixSinkFixture fixture("128MB", false, LogicalType::VARCHAR, 4, "", nullptr, config);
		fixture.Keys(0, STANDARD_VECTOR_SIZE);
		fixture.Sink();
		auto &local = fixture.Local();
		local.ht->Resize(1048576);
		fixture.radix->ResetLocalSinkState(fixture.context, *fixture.global, *fixture.locals[0]);
		fixture.Sink();
		const auto old_capacity = local.ht->Capacity();
		REQUIRE(old_capacity < fixture.Global().config.sink_capacity);
		const auto retained_size = local.ht->GetSizeInBytes();
		const auto old_materialized = local.ht->GetMaterializedCount();
		REQUIRE(retained_size >= 1048576 * sizeof(ht_entry_t));
		fixture.Global().config.SetRadixBitsToExternal();
		if (fail_shrink) {
			// Forced eviction allocates while unpinning, so unpin before arming the failure.
			local.ht->Abandon();
			failure.FailAfter(*fixture.con.context, fixture.Global().config.sink_capacity * sizeof(ht_entry_t), 0);
		}
		local.PrepareForSpill(fixture.Global());
		if (fail_shrink) {
			REQUIRE(failure.matches.load() > 0);
			failure.Disable();
			REQUIRE(local.ht->Capacity() == old_capacity);
		} else {
			REQUIRE(local.ht->Capacity() == fixture.Global().config.sink_capacity);
			REQUIRE(local.ht->GetSizeInBytes() < retained_size);
		}
		REQUIRE(local.spilling);
		REQUIRE_FALSE(local.ht->GetAdaptivityState().HLLEnabled());
		REQUIRE(local.local_sink_capacity == local.ht->Capacity());
		fixture.Sink();
		REQUIRE(local.ht->GetMaterializedCount() == old_materialized + STANDARD_VECTOR_SIZE);
		fixture.Sink();
		fixture.Combine(0);
		REQUIRE(fixture.ScanGroupCount() == STANDARD_VECTOR_SIZE);
	}
}

TEST_CASE("Destructor-free repartition releases input blocks as it copies", "[radix_ht_sink]") {
	RadixSinkFixture fixture("128MB", false, LogicalType::VARCHAR, 1);
	REQUIRE_NO_FAIL(fixture.con.Query("SET temp_directory = ''"));
	const auto group_count = MaxValue<idx_t>(512, 16 * STANDARD_VECTOR_SIZE);
	const auto key_width = (16 * 1024 * 1024) / group_count;
	auto &context = *fixture.con.context;
	auto ht = fixture.radix->CreateHT(context, GroupedAggregateHashTable::GetCapacityForCount(group_count), 0);
	for (idx_t offset = 0; offset < group_count; offset += STANDARD_VECTOR_SIZE) {
		fixture.Keys(offset, group_count, key_width);
		ht->AddChunk(fixture.chunk, fixture.payload, fixture.filter);
	}
	auto inputs = ht->AcquireData();
	ht.reset();
	REQUIRE(inputs.size() == 1);
	// The children can hold the next chunk, but a second copy of the full input cannot fit.
	const auto budget = BufferManager::GetBufferManager(context).GetUsedMemory() + 8 * 1024 * 1024;
	REQUIRE_NO_FAIL(fixture.con.Query("SET memory_limit='" + std::to_string(budget) + "B'"));
	auto children = inputs.front().data->Repartition(context, 0, 0, 2);
	idx_t count = 0;
	for (auto &child : children) {
		count += child->Rows().Count();
	}
	REQUIRE(count == group_count);
}

TEST_CASE("Failed aggregate repartition leaves partially copied states owned by the source", "[radix_ht_sink]") {
	DBConfig config;
	auto &failure = AggregateAllocationFailure::Install(config);
	auto counts = make_shared_ptr<AggregateDestructorCounts>();
	{
		RadixSinkFixture fixture(
		    "128MB", true, LogicalType::BIGINT, 1, "count(*)",
		    [&](BoundAggregateExpression &aggregate) { TrackAggregate(aggregate, counts); }, config);
		const idx_t group_count = MaxValue<idx_t>(64, STANDARD_VECTOR_SIZE);
		for (idx_t offset = 0; offset < group_count; offset += STANDARD_VECTOR_SIZE) {
			fixture.chunk.Reset();
			{
				auto writer = FlatVector::Writer<int64_t>(fixture.chunk.data[0], STANDARD_VECTOR_SIZE);
				for (idx_t i = 0; i < STANDARD_VECTOR_SIZE; i++) {
					writer.WriteValue(NumericCast<int64_t>(offset + i));
				}
			}
			fixture.chunk.CheckCardinality(STANDARD_VECTOR_SIZE);
			fixture.Sink();
		}
		auto data = fixture.Local().ht->AcquireData();
		REQUIRE(data.size() == 1);
		auto &source = *data.front().data;
		// Fixed-width children each need one row block. Allow the first child to receive its rows.
		failure.FailAfter(*fixture.con.context, fixture.Global().block_alloc_size, 1);
		REQUIRE_THROWS_MATCHES(
		    source.Repartition(*fixture.con.context, 0, 0, 1), std::exception,
		    ExceptionMatches(ExceptionType::OUT_OF_MEMORY, Catch::Contains("Failed to allocate block")));
		failure.Disable();
		REQUIRE(source.Rows().Count() == group_count);
		REQUIRE(counts->destructor_visits.load() == 0);
		auto children = source.Repartition(*fixture.con.context, 0, 0, 1);
		REQUIRE(children[0]->Rows().Count() > 0);
		REQUIRE(children[1]->Rows().Count() > 0);
		REQUIRE(children[0]->Rows().Count() + children[1]->Rows().Count() == group_count);
	}
	REQUIRE(counts->destructor_visits.load() == counts->initialized.load());
	REQUIRE(counts->destroyed.load() == counts->initialized.load());
}

TEST_CASE("Adaptive growth preserves rows under memory pressure", "[radix_ht_sink]") {
	DBConfig config;
	auto &failure = AggregateAllocationFailure::Install(config);
	RadixSinkFixture fixture("512MB", false, LogicalType::VARCHAR, 4, "", nullptr, config);
	fixture.Keys(0, 65536);
	fixture.Sink();
	auto &local = fixture.Local();
	auto &global = fixture.Global();
	// Materialize repeated groups without attempting the optional growth yet.
	for (idx_t offset = STANDARD_VECTOR_SIZE; offset < 6 * 65536; offset += STANDARD_VECTOR_SIZE) {
		fixture.Keys(offset, 65536);
		if (local.ht->Count() + STANDARD_VECTOR_SIZE >= local.ht->ResizeThreshold()) {
			local.ht->Abandon();
		}
		local.ht->AddChunk(fixture.chunk, fixture.payload, fixture.filter);
	}
	// Leave policy headroom even when tiny vectors require more tuple metadata.
	const auto reservation = 5 * (local.ht->GetSizeInBytes() + 4 * 1024 * 1024);
	global.temporary_memory_state->SetMinimumReservation(reservation);
	global.temporary_memory_state->SetRemainingSizeAndUpdateReservation(fixture.con.context->GetContext(), reservation);
	REQUIRE(local.ht->GetAdaptivityState().HLLEnabled());
	const auto old_capacity = local.ht->Capacity();
	const auto old_materialized = local.ht->GetMaterializedCount();
	failure.FailAfter(*fixture.con.context, 2 * old_capacity * sizeof(ht_entry_t), 0);
	const auto result = local.adaptivity.HandleSinkBoundary(global, local, false);
	failure.Disable();
	REQUIRE(failure.matches.load() > 0);
	REQUIRE(result == RadixHTAdaptivity::SinkResult::ABANDONED);
	REQUIRE_FALSE(local.ht->GetAdaptivityState().HLLEnabled());
	REQUIRE(local.ht->Capacity() == old_capacity);
	REQUIRE(local.local_sink_capacity == old_capacity);
	REQUIRE(local.ht->GetMaterializedCount() == old_materialized);
	REQUIRE(local.ht->Count() == 0);
	for (idx_t offset = 6 * 65536; offset < 7 * 65536; offset += STANDARD_VECTOR_SIZE) {
		fixture.Keys(offset, 65536);
		fixture.Sink();
	}
	fixture.Combine(0);
	REQUIRE(fixture.ScanGroupCount() == 65536);
}

TEST_CASE("Aggregate append pins are released before spilling", "[radix_ht_sink]") {
	const auto group_count = MinValue<idx_t>(16, STANDARD_VECTOR_SIZE);
	const bool fixed_width = GENERATE(false, true);
	if (fixed_width && STANDARD_VECTOR_SIZE < 1024) {
		// Filling row blocks with tiny chunks makes debug tuple verification quadratic.
		return;
	}
	CAPTURE(fixed_width);
	for (const bool acquire : {false, true}) {
		CAPTURE(acquire);
		RadixSinkFixture fixture("128MB", false, fixed_width ? LogicalType::BIGINT : LogicalType::VARCHAR);
		fixture.Global().temporary_memory_state->SetMinimumReservation(64 * 1024 * 1024);
		fixture.Global().temporary_memory_state->SetRemainingSizeAndUpdateReservation(fixture.con.context->GetContext(),
		                                                                              64 * 1024 * 1024);
		fixture.Global().config.SetRadixBits(3);
		if (fixed_width) {
			auto writer = FlatVector::Writer<int64_t>(fixture.chunk.data[0], group_count);
			for (idx_t i = 0; i < group_count; i++) {
				writer.WriteValue(i);
			}
		} else {
			fixture.Keys(0, group_count, 192000 / group_count);
		}
		fixture.chunk.CheckCardinality(fixed_width ? group_count : STANDARD_VECTOR_SIZE);
		fixture.Sink();
		auto &ht = *fixture.Local().ht;
		REQUIRE(ht.GetRadixBits() >= 3);
		REQUIRE(ht.Count() == group_count);
		REQUIRE(ht.GetPartitionedData().Count() == (fixed_width ? 0 : group_count));
		// Leave completed blocks available for eviction alongside the current append blocks.
		const auto cycles = fixed_width ? 4 * 1024 * 1024 / (group_count * ht.GetLayout().GetRowWidth()) : 8;
		for (idx_t i = 1; i < cycles; i++) {
			ht.Abandon();
			ht.AddChunk(fixture.chunk, fixture.payload, fixture.filter);
		}
		const auto materialized = ht.GetMaterializedCount();
		REQUIRE(materialized == cycles * group_count);
		auto &manager = BufferManager::GetBufferManager(*fixture.con.context);
		{
			auto competing_allocation =
			    manager.GetBufferAllocator().Allocate(manager.GetMaxMemory() - manager.GetUsedMemory() - 65536);
			if (acquire) {
				auto data = ht.AcquireData();
				idx_t acquired_count = 0;
				for (auto &input : data) {
					acquired_count += input.data->Rows().Count();
				}
				REQUIRE(acquired_count == materialized);
				REQUIRE(ht.GetMaterializedCount() == 0);
				continue;
			}
			REQUIRE_NOTHROW(ht.Abandon());
			REQUIRE(ht.GetMaterializedCount() == materialized);
		}
		// A pressure episode may be followed by another resident append to a partial block.
		for (idx_t i = 0; i < 3; i++) {
			ht.AddChunk(fixture.chunk, fixture.payload, fixture.filter);
			ht.Abandon();
		}
		REQUIRE(ht.GetMaterializedCount() == materialized + 3 * group_count);
		fixture.Combine(0);
		REQUIRE(fixture.ScanGroupCount() == group_count);
	}
}

TEST_CASE("Abandoned aggregate blocks can be evicted before the next sink call", "[radix_ht_sink]") {
	for (const idx_t groups : {16, 64}) {
		if (groups == 64 && STANDARD_VECTOR_SIZE < 64) {
			continue;
		}
		const auto group_count = MinValue<idx_t>(groups, STANDARD_VECTOR_SIZE);
		CAPTURE(group_count);
		RadixSinkFixture fixture("128MB");
		fixture.Global().temporary_memory_state->SetMinimumReservation(64 * 1024 * 1024);
		fixture.Global().temporary_memory_state->SetRemainingSizeAndUpdateReservation(fixture.con.context->GetContext(),
		                                                                              64 * 1024 * 1024);
		fixture.Global().config.SetRadixBits(3);
		fixture.Keys(0, group_count, 192000 / group_count);
		fixture.Sink();
		auto &ht = *fixture.Local().ht;
		REQUIRE(ht.GetRadixBits() == 3);
		REQUIRE(ht.Count() == group_count);
		REQUIRE(ht.GetPartitionedData().Count() == group_count);
		ht.EnableHLL(false);
		// Exercise the sink's occupancy-triggered abandon without growing a large key domain.
		fixture.Local().local_sink_capacity = STANDARD_VECTOR_SIZE;
		for (idx_t i = 0; i < 32; i++) {
			fixture.Sink();
			REQUIRE(ht.Count() == 0);
		}
		fixture.Local().local_sink_capacity = ht.Capacity();
		fixture.Sink();
		REQUIRE_FALSE(fixture.Global().external);
		REQUIRE(ht.Count() == group_count);
		REQUIRE(ht.GetMaterializedCount() == 33 * group_count);
		auto &manager = BufferManager::GetBufferManager(*fixture.con.context);
		const auto used = manager.GetUsedMemory();
		const idx_t extra = 2 * 1024 * 1024;
		REQUIRE(used > extra);
		REQUIRE(used < manager.GetMaxMemory());
		{
			// Reclaim completed blocks while the current groups are still referenced by the hash table.
			auto allocation = manager.GetBufferAllocator().Allocate(manager.GetMaxMemory() - used + extra);
			allocation.get()[0] = 1;
			REQUIRE(ht.AddChunk(fixture.chunk, fixture.payload, fixture.filter) == 0);
			REQUIRE(ht.Count() == group_count);
			REQUIRE(ht.GetMaterializedCount() == 33 * group_count);
		}
		fixture.Combine(0);
		REQUIRE(fixture.ScanGroupCount() == group_count);
	}
}

TEST_CASE("Aggregate partition growth uses shared work without counting it twice", "[radix_ht_sink]") {
	// Growing 64 hash tables without going external needs a memory limit above 2GB, out of reach for 32-bit
	if (sizeof(void *) != 8) {
		return;
	}
	const idx_t workers = 64;
	RadixSinkFixture fixture("8GB", false, LogicalType::BIGINT, workers);
	auto &global = fixture.Global();
	auto &config = global.config;
	const auto initial_bits = config.GetRadixBits();
	const auto append = [&](idx_t begin, idx_t end) {
		for (idx_t offset = begin; offset < end; offset += STANDARD_VECTOR_SIZE) {
			fixture.chunk.Reset();
			{
				auto writer = FlatVector::Writer<int64_t>(fixture.chunk.data[0], STANDARD_VECTOR_SIZE);
				for (idx_t i = 0; i < STANDARD_VECTOR_SIZE; i++) {
					writer.WriteValue(offset + i);
				}
			}
			fixture.chunk.CheckCardinality(STANDARD_VECTOR_SIZE);
			for (idx_t worker = 0; worker < workers; worker++) {
				fixture.Sink(worker);
			}
		}
	};
	const auto observe = [&]() {
		for (idx_t worker = 0; worker < workers; worker++) {
			auto &local = fixture.Local(worker);
			config.ObserveMaterializedRows(local.partitioning, *local.ht);
		}
		config.AdaptToData(*fixture.Local().ht);
	};
	append(0, 16384);
	for (idx_t repeat = 0; repeat < 8; repeat++) {
		observe();
		REQUIRE(config.GetRadixBits() == initial_bits);
	}
	append(16384, 49152);
	observe();
	REQUIRE_FALSE(global.external);
	// Each local input is below the size trigger; their combined work justifies more partitions.
	REQUIRE(fixture.Local().ht->GetMaterializedSize() < (idx_t(1) << initial_bits) * global.block_alloc_size / 2);
	REQUIRE(config.GetRadixBits() > initial_bits);
	fixture.Combine(0);
	const auto combined_bits = config.GetRadixBits();
	config.SetRadixBits(combined_bits + 1);
	REQUIRE(config.GetRadixBits() == combined_bits + 1);
	for (idx_t worker = 1; worker < workers; worker++) {
		fixture.Combine(worker);
	}
	REQUIRE(fixture.ScanGroupCount() == 49152);

	fixture.radix->ResetGlobalSinkState(*fixture.con.context, *fixture.global, workers);
	for (idx_t worker = 0; worker < workers; worker++) {
		fixture.radix->ResetLocalSinkState(fixture.context, *fixture.global, *fixture.locals[worker]);
		REQUIRE(fixture.Local(worker).partitioning.reported_materialized_rows == 0);
	}
	append(0, 16384);
	observe();
	REQUIRE(config.GetRadixBits() == initial_bits);
	for (idx_t worker = 0; worker < workers; worker++) {
		fixture.Combine(worker);
	}
	REQUIRE(fixture.ScanGroupCount() == 16384);
}

TEST_CASE("Aggregate finalization sizes overlapping partial groups from complete observations", "[radix_ht_sink]") {
	RadixSinkFixture fixture("512MB");
	bool incomplete = false;
	SECTION("Complete observations") {
	}
	SECTION("One contributor has incomplete observations") {
		incomplete = true;
	}
	const auto group_count = MinValue<idx_t>(STANDARD_VECTOR_SIZE, 1024);
	idx_t first_estimate = 0;
	for (idx_t iteration = 0; iteration < 2; iteration++) {
		const auto distinct = iteration == 0 ? group_count : MaxValue<idx_t>(group_count / 2, 1);
		fixture.Keys(0, distinct);
		for (idx_t worker = 0; worker < 4; worker++) {
			for (idx_t repeat = 0; repeat < 64; repeat++) {
				fixture.Sink(worker);
				fixture.Local(worker).ht->Abandon();
			}
			REQUIRE(fixture.Local(worker).ht->GetAdaptivityState().HLLEnabled());
		}
		if (incomplete && iteration == 0) {
			fixture.Local(1).ht->EnableHLL(false);
		}
		for (idx_t worker = 0; worker < 4; worker++) {
			fixture.Combine(worker);
		}
		REQUIRE(fixture.ScanGroupCount() == distinct);
		auto &global = fixture.Global();
		REQUIRE_FALSE(global.external);
		if (incomplete && iteration == 0) {
			REQUIRE(global.estimated_groups_per_partition == DConstants::INVALID_INDEX);
		} else {
			REQUIRE(global.estimated_groups_per_partition != DConstants::INVALID_INDEX);
			REQUIRE(global.estimated_groups_per_partition > 0);
			const auto estimate = global.estimated_groups_per_partition * global.partitions.size();
			REQUIRE(estimate < global.count_before_combining);
			if (iteration == 0) {
				first_estimate = estimate;
			} else if (!incomplete && group_count >= 32) {
				REQUIRE(estimate < first_estimate);
			}
		}
		if (iteration == 0) {
			fixture.radix->ResetGlobalSinkState(*fixture.con.context, *fixture.global, 4);
			for (idx_t worker = 0; worker < 4; worker++) {
				fixture.radix->ResetLocalSinkState(fixture.context, *fixture.global, *fixture.locals[worker]);
			}
		}
	}
}

TEST_CASE("Intermediate partition growth preserves the size-driven minimum", "[radix_ht_sink]") {
	RadixSinkFixture fixture("2GB");
	auto &config = fixture.Global().config;
	const auto initial_bits = config.GetRadixBits();
	fixture.Keys(0, 32768);
	fixture.Sink();
	auto &ht = *fixture.Local().ht;
	ht.Resize(65536);
	for (idx_t offset = STANDARD_VECTOR_SIZE; offset < 32768; offset += STANDARD_VECTOR_SIZE) {
		fixture.Keys(offset, 32768);
		ht.AddChunk(fixture.chunk, fixture.payload, fixture.filter);
	}
	// A one-bit increase must not postpone the existing two-bit size-driven step.
	config.SetRadixBits(initial_bits + 1);
	config.AdaptToData(ht);
	REQUIRE(config.GetRadixBits() == initial_bits + config.REPARTITION_RADIX_BITS);
	fixture.Combine(0);
	REQUIRE(fixture.ScanGroupCount() == 32768);
}

#ifndef DUCKDB_NO_THREADS
TEST_CASE("Concurrent aggregate sinks preserve results after partition growth", "[radix_ht_sink]") {
	// Growing concurrent hash tables without going external needs a memory limit above 2GB, out of reach for 32-bit
	if (sizeof(void *) != 8) {
		return;
	}
	const idx_t worker_count = 32;
	RadixSinkFixture fixture("4GB", true, LogicalType::BIGINT, worker_count, "count(*)");
	auto &global = fixture.Global();
	const auto initial_bits = global.config.GetRadixBits();
	const auto fill_count = (GroupedAggregateHashTable::ResizeThreshold(global.config.sink_capacity) - 1) /
	                        STANDARD_VECTOR_SIZE * STANDARD_VECTOR_SIZE;
	const auto group_count = 3 * fill_count;
	const auto sink = [&](idx_t begin, idx_t end, bool combine) {
		std::promise<void> start;
		auto ready = start.get_future().share();
		vector<string> errors(worker_count);
		vector<thread> workers;
		for (idx_t worker = 0; worker < worker_count; worker++) {
			workers.emplace_back([&, worker] {
				ready.wait();
				try {
					ThreadContext thread_context(*fixture.con.context);
					ExecutionContext context(*fixture.con.context, thread_context, nullptr);
					InterruptState interrupt;
					OperatorSinkInput input {*fixture.global, *fixture.locals[worker], interrupt};
					DataChunk chunk;
					chunk.Initialize(Allocator::Get(*fixture.con.context), {LogicalType::BIGINT});
					DataChunk payload;
					for (idx_t offset = begin; offset < end; offset += STANDARD_VECTOR_SIZE) {
						chunk.Reset();
						{
							auto writer = FlatVector::Writer<int64_t>(chunk.data[0], STANDARD_VECTOR_SIZE);
							for (idx_t i = 0; i < STANDARD_VECTOR_SIZE; i++) {
								writer.WriteValue(offset + i);
							}
						}
						chunk.CheckCardinality(STANDARD_VECTOR_SIZE);
						fixture.radix->Sink(context, chunk, input, payload, fixture.filter);
					}
					if (combine) {
						fixture.radix->Combine(context, *fixture.global, *fixture.locals[worker]);
					}
				} catch (std::exception &ex) {
					errors[worker] = ex.what();
				}
			});
		}
		start.set_value();
		for (auto &worker : workers) {
			worker.join();
		}
		for (const auto &error : errors) {
			INFO(error);
			REQUIRE(error.empty());
		}
	};

	sink(0, group_count, false);
	REQUIRE_FALSE(global.external);
	REQUIRE(global.config.GetRadixBits() > initial_bits);
	for (idx_t worker = 0; worker < worker_count; worker++) {
		const auto &ht = *fixture.Local(worker).ht;
		// Local rows cannot trigger size-based growth.
		REQUIRE(ht.GetMaterializedSize() < (idx_t(1) << initial_bits) * global.block_alloc_size / 2);
	}

	SECTION("In memory") {
	}
	SECTION("External mode after growth") {
		global.config.SetRadixBitsToExternal();
		REQUIRE(global.external);
	}
	sink(0, group_count, true);
	const auto expected_count = Value::BIGINT(2 * worker_count);
	REQUIRE(fixture.ScanGroupCount(expected_count) == group_count);
}
#endif

TEST_CASE("Aggregate state export checks for interrupts", "[radix_ht_sink]") {
	RadixSinkFixture fixture("64MB", true);
	auto &context = *fixture.con.context;
	auto &global = fixture.Global();
	fixture.Keys(0, STANDARD_VECTOR_SIZE);
	fixture.Sink();
	auto data = fixture.Local().ht->AcquireData();
	REQUIRE_FALSE(data.empty());
	ColumnDataCollection exported(BufferManager::GetBufferManager(context), global.spill_plan->exported_types);
	AggregateStateExporter exporter(context, *global.spill_plan, data.front().data->Rows(), STANDARD_VECTOR_SIZE);
	context.Interrupt();
	REQUIRE_THROWS_MATCHES(exporter.Export(data.front().data->Rows(), exported), std::exception,
	                       ExceptionMatches(ExceptionType::INTERRUPT, Catch::Contains("Interrupted")));
}

TEST_CASE("A recursion declares the previous step's rows while the consumer reads the next", "[radix_ht_sink]") {
	DuckDB db(nullptr);
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("SET threads=1; SET memory_limit='1GB'; SET max_streaming_buffer_size='16KB'"));
	REQUIRE_NO_FAIL(con.Query("SET temp_directory = " + Value(TestCreatePath("recursion_frontiers")).ToSQLString()));
	auto &manager = TemporaryMemoryManager::Get(con.context->GetContext());
	auto stream = OpenStream(con, "WITH RECURSIVE r(d, p) AS (SELECT 0, repeat(md5(i::VARCHAR), 8) FROM range(65536) "
	                              "t(i) UNION ALL SELECT d + 1, reverse(p) FROM r WHERE d = 0) SELECT d, p FROM r");
	// The anchor holds far more rows than the stream buffers, so the first fetch sees only its declaration
	REQUIRE(stream->Fetch());
	const auto anchor = manager.TotalRemainingSize();
	while (true) {
		auto rows = stream->Fetch();
		REQUIRE(rows);
		if (rows->GetValue(0, 0) == Value::INTEGER(1)) {
			break;
		}
	}
	// Both steps' rows are still live, and they have the same size
	REQUIRE(manager.TotalRemainingSize() > anchor + anchor / 2);
}

TEST_CASE("A recursion leaves a sibling's grant alone", "[radix_ht_sink]") {
	DuckDB db(nullptr);
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("SET threads=1; SET memory_limit='1GB'"));
	REQUIRE_NO_FAIL(con.Query("SET temp_directory = " + Value(TestCreatePath("recursion_grant")).ToSQLString()));
	auto &context = con.context->GetContext();
	auto sibling = TemporaryMemoryManager::Get(context).Register(context);
	const auto asked = BufferManager::GetBufferManager(*con.context).GetMaxMemory() * 4 / 5;
	sibling->SetRemainingSizeAndUpdateReservation(context, asked);
	for (const string key : {" USING KEY (i)", ""}) {
		auto result = con.Submit("WITH RECURSIVE r(i)" + key +
		                         " AS (SELECT 1 UNION SELECT i + 1 FROM r WHERE i < 2) SELECT * FROM r");
		auto lowest = asked;
		while (true) {
			sibling->UpdateReservation(context);
			lowest = MinValue(lowest, sibling->GetReservation());
			if (IsObservable(result->ExecuteTask())) {
				break;
			}
		}
		result->Complete();
		REQUIRE(!result->HasError());
		REQUIRE(lowest == asked);
	}
}

} // namespace duckdb
