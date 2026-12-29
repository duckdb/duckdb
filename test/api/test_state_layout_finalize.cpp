#include "catch.hpp"
#include "duckdb/function/aggregate_state_layout.hpp"
#include "test_exception_matcher.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/function/aggregate_function.hpp"

using namespace duckdb;

// UseStateLayoutFinalize finalizes by copying the value its state layout describes. It must refuse layouts whose
// value a copy cannot finalize and values stored unlike the result. No built-in registers such a layout, so SQL
// cannot reach these rejections.

namespace {

// Layouts of the migrated built-ins: count, numeric min/max, first/last (two flags)
using CountLayout = int64_t;
template <class T>
using MinMaxLayout = OptionalStateType<StateTypedValue<T, StateReturnType>>;
template <class T>
using FirstLayout = OptionalStateType<StructStateType<OptionalStateType<StateTypedValue<T, StateReturnType>>>>;

static_assert(std::is_same<StateLayoutValue<CountLayout>::type, int64_t>::value, "");
static_assert(std::is_same<StateLayoutValue<MinMaxLayout<date_t>>::type, date_t>::value, "");
static_assert(std::is_same<StateLayoutValue<FirstLayout<interval_t>>::type, interval_t>::value, "");
static_assert(HasScalarStateLayoutValue<OptionalStateType<hugeint_t>>::value, "");
static_assert(HasScalarStateLayoutValue<MinMaxLayout<uhugeint_t>>::value, "");

// Strings need their storage copied, sort keys need decoding, lists and several fields hold no single value
static_assert(!HasScalarStateLayoutValue<OptionalStateType<StateString<StateReturnType>>>::value, "");
static_assert(!HasScalarStateLayoutValue<OptionalStateType<StateSortKey<StateReturnType>>>::value, "");
static_assert(!HasScalarStateLayoutValue<StateListType<StateReturnType>>::value, "");
static_assert(!HasScalarStateLayoutValue<StateTypedValue<data_ptr_t, StateReturnType>>::value, "");
static_assert(!HasScalarStateLayoutValue<StructStateType<uint64_t, double>>::value, "");

struct BigintState {
	using STATE_TYPE = OptionalStateType<int64_t>;
	int64_t value;
	bool is_set;
};

struct FirstIntervalState {
	using STATE_TYPE = FirstLayout<interval_t>;
	interval_t value;
	bool value_is_valid;
	bool is_set;
};

// Declares an optional BIGINT but stores no flag behind the value
struct TruncatedState {
	using STATE_TYPE = OptionalStateType<int64_t>;
	int64_t value;
};

AggregateFunction FunctionReturning(const LogicalType &return_type) {
	aggregate_size_t state_size = nullptr;
	aggregate_initialize_t initialize = nullptr;
	aggregate_update_t update = nullptr;
	aggregate_combine_t combine = nullptr;
	aggregate_finalize_t finalize = nullptr;
	return AggregateFunction(vector<LogicalType>(), return_type, state_size, initialize, update, combine, finalize,
	                         FunctionNullHandling::DEFAULT_NULL_HANDLING);
}

} // namespace

TEST_CASE("UseStateLayoutFinalize accepts values stored like the result", "[api]") {
	auto count = FunctionReturning(LogicalType::BIGINT);
	AggregateFunction::UseStateLayoutFinalize<CountLayout>(count);
	REQUIRE(count.HasStateLayoutFinalize());

	auto first = FunctionReturning(LogicalType::INTERVAL);
	AggregateFunction::UseStateLayoutFinalize<FirstIntervalState>(first);
	REQUIRE(first.HasStateLayoutFinalize());
	auto &read = *first.GetStateValueRead();
	REQUIRE(read.value_width == sizeof(interval_t));
	REQUIRE(read.flag_count == 2);

	// a TIMESTAMP result is stored as int64_t, a BOOLEAN result as int8_t
	auto timestamp = FunctionReturning(LogicalType::TIMESTAMP);
	AggregateFunction::UseStateLayoutFinalize<BigintState>(timestamp);
	REQUIRE(timestamp.HasStateLayoutFinalize());
	REQUIRE_NOTHROW(AggregateFunction::CheckStateLayoutResult<OptionalStateType<int8_t>>(PhysicalType::BOOL));
}

TEST_CASE("UseStateLayoutFinalize rejects values stored unlike the result", "[api]") {
#ifdef DUCKDB_CRASH_ON_ASSERT
	// InternalException aborts instead of throwing in crash-on-assert builds
	return;
#endif
	// an int64_t copied into a DOUBLE result would reinterpret its bits
	auto as_double = FunctionReturning(LogicalType::DOUBLE);
	REQUIRE_THROWS_MATCHES(AggregateFunction::UseStateLayoutFinalize<BigintState>(as_double), std::exception,
	                       ExceptionMatches(ExceptionType::INTERNAL, Catch::Contains("cannot finalize to DOUBLE")));
	REQUIRE(!as_double.HasStateLayoutFinalize());

	auto narrower = FunctionReturning(LogicalType::INTEGER);
	REQUIRE_THROWS_MATCHES(AggregateFunction::UseStateLayoutFinalize<BigintState>(narrower), std::exception,
	                       ExceptionMatches(ExceptionType::INTERNAL, Catch::Contains("cannot finalize to INT32")));

	auto unsigned_result = FunctionReturning(LogicalType::UBIGINT);
	REQUIRE_THROWS_MATCHES(AggregateFunction::UseStateLayoutFinalize<BigintState>(unsigned_result), std::exception,
	                       ExceptionMatches(ExceptionType::INTERNAL, Catch::Contains("cannot finalize to UINT64")));
}

TEST_CASE("UseStateLayoutFinalize rejects layouts outside the state", "[api]") {
#ifdef DUCKDB_CRASH_ON_ASSERT
	// InternalException aborts instead of throwing in crash-on-assert builds
	return;
#endif
	auto function = FunctionReturning(LogicalType::BIGINT);
	REQUIRE_THROWS_MATCHES(AggregateFunction::UseStateLayoutFinalize<TruncatedState>(function), std::exception,
	                       ExceptionMatches(ExceptionType::INTERNAL, Catch::Contains("exceeds the 8-byte state")));
}
