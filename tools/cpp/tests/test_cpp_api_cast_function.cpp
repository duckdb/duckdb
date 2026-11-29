#include "catch.hpp"
#include "duckdb_cpp.hpp"
#include "duckdb_v2.h"
#include "test_cpp_api.hpp"

#include <string>
#include <vector>

// ---------------------------------------------------------------------------
// Stable C++ API tests: CustomType and casts. A custom type TEMPERATURE
// (an alias of INTEGER) plus the two casts between it and VARCHAR, reached
// through CAST, TRY_CAST and implicit argument conversion.
// ---------------------------------------------------------------------------

namespace {

using namespace duckdb::cxx;

// Collect a single VARCHAR column, asserting every row valid.
std::vector<std::string> CollectCastStrings(QueryResult result) {
	std::vector<std::string> out;
	while (auto chunk = result.FetchChunk()) {
		auto view = chunk.GetVector(0).GetView();
		for (idx_t i = 0; i < chunk.GetRowCount(); i++) {
			REQUIRE(view.IsValid(i));
			out.emplace_back(view.Data<varchar_t>()[view.SelAt(i)].view());
		}
	}
	return out;
}

// Collect a single INTEGER column, reading a NULL row as nullopt.
std::vector<std::optional<int32_t>> CollectMaybeInts(QueryResult result) {
	std::vector<std::optional<int32_t>> out;
	while (auto chunk = result.FetchChunk()) {
		auto view = chunk.GetVector(0).GetView();
		for (idx_t i = 0; i < chunk.GetRowCount(); i++) {
			if (!view.IsValid(i)) {
				out.emplace_back();
			} else {
				out.emplace_back(view.Data<int32_t>()[view.SelAt(i)]);
			}
		}
	}
	return out;
}

// The suffix a temperature renders with. Together with the digits it is longer than blob_t::INLINE_LENGTH, so the
// bytes land in the vector's arena: an assertion build compiles the engine with DUCKDB_DEBUG_NO_INLINE, whose
// string_t reads the pointer even for values the API would inline.
constexpr const char *SUFFIX = " degrees celsius";

// Carried through SetUserData to pin that the exec callback sees it.
struct CastTag {
	std::string value;
};

// Which of the two functions of a cast ran last, latched for the tests to assert on.
enum class Kind { NONE, CAST, TRY_CAST };
Kind last_kind = Kind::NONE;

// TEMPERATURE -> VARCHAR. Infallible: every value renders.
void TempToText(ScalarFunction::ExecInput &input) {
	auto in = input.GetArg(0);
	auto out = input.GetResult();
	auto view = in.GetView();
	auto validity = out.GetValidityMutable();
	for (idx_t i = 0; i < input.GetRowCount(); i++) {
		if (!view.IsValid(i)) {
			validity.SetInvalid(i);
			continue;
		}
		out.AssignString(i, std::to_string(view.Data<int32_t>()[view.SelAt(i)]) + SUFFIX);
	}
}

// VARCHAR -> TEMPERATURE. A row that does not parse is left NULL and reported by throwing once the batch is written:
// the CAST function aborts on the exception, the TRY_CAST function has it swallowed and keeps the NULL.
void TextToTempImpl(ScalarFunction::ExecInput &input) {
	REQUIRE(input.GetUserData<CastTag>().value == "secret");

	auto in = input.GetArg(0);
	auto out = input.GetResult();
	auto view = in.GetView();
	auto validity = out.GetValidityMutable();
	auto *values = out.GetDataMutable<int32_t>();

	std::string failure;
	for (idx_t i = 0; i < input.GetRowCount(); i++) {
		if (!view.IsValid(i)) {
			validity.SetInvalid(i);
			continue;
		}
		const auto text = std::string(view.Data<varchar_t>()[view.SelAt(i)].view());
		const auto suffix = std::string(SUFFIX);
		if (text.size() <= suffix.size() || text.compare(text.size() - suffix.size(), suffix.size(), suffix) != 0) {
			validity.SetInvalid(i);
			failure = text;
			continue;
		}
		try {
			values[i] = std::stoi(text.substr(0, text.size() - suffix.size()));
		} catch (const std::exception &) {
			validity.SetInvalid(i);
			failure = text;
		}
	}
	// Reported once the whole batch is written, so the rows that did convert are in place either way.
	if (!failure.empty()) {
		throw InvalidInputException("could not convert '" + failure + "' to TEMPERATURE_CELSIUS");
	}
}

void TextToTemp(ScalarFunction::ExecInput &input) {
	last_kind = Kind::CAST;
	TextToTempImpl(input);
}

void TextToTempTry(ScalarFunction::ExecInput &input) {
	last_kind = Kind::TRY_CAST;
	TextToTempImpl(input);
}

void NoopCast(ScalarFunction::ExecInput &) {
}

// A scalar function of one parameter, to register as half of a cast
auto MakeCastFunction(Connection &conn, const std::string &name, const LogicalType &source, const LogicalType &target,
                      ScalarFunction::ExecCallback exec) -> ScalarFunction {
	auto function = ScalarFunction::Create(conn.GetFactory());
	function.SetName(name);
	function.GetSignature().AddParameter("value", source).SetReturnType(target);
	if (exec) {
		function.SetExecCallback(exec);
	}
	return function;
}

// Registers the TEMPERATURE type and hands back a logical type handle for it.
auto RegisterTemperature(Connection &conn) -> LogicalType {
	auto &factory = conn.GetFactory();
	auto type = CustomType::Create(conn.GetFactory());
	type.SetName("TEMPERATURE_CELSIUS").SetBaseType(factory.ParseType("INTEGER"));
	conn.Register(type);
	return factory.ParseType("INTEGER").WithAlias(factory, "TEMPERATURE_CELSIUS");
}

// Registers both casts, with `cost` as the VARCHAR -> TEMPERATURE implicit cast cost.
void RegisterTemperatureCasts(Connection &conn, const LogicalType &temperature, int64_t cost) {
	auto &factory = conn.GetFactory();
	const auto varchar = factory.ParseType("VARCHAR");

	auto to_text = MakeCastFunction(conn, "temperature_to_text", temperature, varchar, TempToText);
	auto try_to_text = MakeCastFunction(conn, "try_temperature_to_text", temperature, varchar, TempToText);
	conn.RegisterCast(to_text, try_to_text);

	auto from_text = MakeCastFunction(conn, "text_to_temperature", varchar, temperature, TextToTemp);
	auto try_from_text = MakeCastFunction(conn, "try_text_to_temperature", varchar, temperature, TextToTempTry);
	from_text.SetUserData<CastTag>(CastTag {"secret"});
	try_from_text.SetUserData<CastTag>(CastTag {"secret"});
	conn.RegisterCast(from_text, try_from_text, cost);
}

// reading(t TEMPERATURE_CELSIUS) -> INTEGER: an identity scalar function, to observe implicit argument conversion.
void ReadingExec(ScalarFunction::ExecInput &input) {
	auto view = input.GetArg(0).GetView();
	auto *out = input.GetResult().GetDataMutable<int32_t>();
	for (idx_t i = 0; i < input.GetRowCount(); i++) {
		out[i] = view.Data<int32_t>()[view.SelAt(i)];
	}
}

void RegisterReading(Connection &conn, const LogicalType &temperature) {
	auto &factory = conn.GetFactory();
	auto function = ScalarFunction::Create(conn.GetFactory());
	function.SetName("reading");
	function.WithSignature([&](FunctionSignature &sig) {
		sig.AddParameter("t", temperature);
		sig.SetReturnType(factory.ParseType("INTEGER"));
	});
	function.SetExecCallback(ReadingExec);
	conn.Register(function);
}

} // namespace

TEST_CASE("Stable C++API: custom type registers and resolves in SQL", "[cpp_api]") {
	auto db = Instance(":memory:");
	auto conn = db.Connect();
	auto &factory = conn.GetFactory();

	auto type = CustomType::Create(conn.GetFactory());
	type.SetName("TEMPERATURE_CELSIUS").SetBaseType(factory.ParseType("INTEGER"));
	conn.Register(type);

	// The name resolves case-insensitively, and a value of it reports the custom name rather than the base type's.
	REQUIRE(CollectCastStrings(conn.Execute("SELECT typeof(CAST(42 AS temperature_celsius))")) ==
	        std::vector<std::string> {"TEMPERATURE_CELSIUS"});
	// The representation is the base type's, so the base type's operations still apply.
	REQUIRE(CollectMaybeInts(conn.Execute("SELECT CAST(42 AS temperature_celsius)::INTEGER + 1")) ==
	        std::vector<std::optional<int32_t>> {43});
}

TEST_CASE("Stable C++API: custom type registration errors", "[cpp_api]") {
	auto db = Instance(":memory:");
	auto conn = db.Connect();
	auto &factory = conn.GetFactory();

	// No name.
	{
		auto type = CustomType::Create(conn.GetFactory());
		type.SetBaseType(factory.ParseType("INTEGER"));
		REQUIRE_THROWS_MATCHES(conn.Register(type), Exception, HasErrorCode(DUCKDB_V2_ERROR_INPUT_INVALID));
	}
	// No base type.
	{
		auto type = CustomType::Create(conn.GetFactory());
		type.SetName("no_base");
		REQUIRE_THROWS_MATCHES(conn.Register(type), Exception, HasErrorCode(DUCKDB_V2_ERROR_INPUT_INVALID));
	}
}

TEST_CASE("Stable C++API: cast round-trips a custom type", "[cpp_api]") {
	auto db = Instance(":memory:");
	auto conn = db.Connect();

	auto temperature = RegisterTemperature(conn);
	RegisterTemperatureCasts(conn, temperature, -1);

	REQUIRE(CollectCastStrings(conn.Execute("SELECT CAST(CAST(42 AS TEMPERATURE_CELSIUS) AS VARCHAR)")) ==
	        std::vector<std::string> {"42 degrees celsius"});

	// And back the other way, through the base type so the result reads as an integer. An explicit CAST runs the CAST
	// function.
	last_kind = Kind::NONE;
	REQUIRE(
	    CollectMaybeInts(conn.Execute("SELECT CAST(CAST('100 degrees celsius' AS TEMPERATURE_CELSIUS) AS INTEGER)")) ==
	    std::vector<std::optional<int32_t>> {100});
	REQUIRE(last_kind == Kind::CAST);

	// NULLs reach the callback, which propagates them.
	REQUIRE(CollectMaybeInts(conn.Execute("SELECT CAST(CAST(NULL AS TEMPERATURE_CELSIUS) AS VARCHAR)::INTEGER")) ==
	        std::vector<std::optional<int32_t>> {std::nullopt});

	// Several rows in one batch, so the callback sees a vector rather than a constant.
	REQUIRE(CollectCastStrings(conn.Execute("SELECT CAST(CAST(t AS TEMPERATURE_CELSIUS) AS VARCHAR) "
	                                        "FROM (VALUES (1), (2)) v(t) ORDER BY t")) ==
	        std::vector<std::string> {"1 degrees celsius", "2 degrees celsius"});
}

TEST_CASE("Stable C++API: CAST function aborts, TRY_CAST function yields NULL", "[cpp_api]") {
	auto db = Instance(":memory:");
	auto conn = db.Connect();

	auto temperature = RegisterTemperature(conn);
	RegisterTemperatureCasts(conn, temperature, -1);

	// CAST: the callback's exception aborts the query.
	last_kind = Kind::NONE;
	REQUIRE_THROWS_AS(conn.Execute("SELECT CAST('not-a-temp' AS TEMPERATURE_CELSIUS)").Drain(), Exception);
	REQUIRE(last_kind == Kind::CAST);

	// TRY_CAST: the exception is swallowed and the row the callback left NULL is kept.
	last_kind = Kind::NONE;
	REQUIRE(CollectMaybeInts(conn.Execute("SELECT TRY_CAST('not-a-temp' AS TEMPERATURE_CELSIUS)::INTEGER")) ==
	        std::vector<std::optional<int32_t>> {std::nullopt});
	REQUIRE(last_kind == Kind::TRY_CAST);

	// The rows that convert survive next to the ones that do not.
	REQUIRE(
	    CollectMaybeInts(conn.Execute("SELECT TRY_CAST(v AS TEMPERATURE_CELSIUS)::INTEGER FROM "
	                                  "(VALUES (0, '1 degrees celsius'), (1, 'x'), (2, '3 degrees celsius')) t(i, v) "
	                                  "ORDER BY i")) == std::vector<std::optional<int32_t>> {1, std::nullopt, 3});

	// A try cast over valid input still converts.
	REQUIRE(CollectMaybeInts(conn.Execute("SELECT TRY_CAST('12 degrees celsius' AS TEMPERATURE_CELSIUS)::INTEGER")) ==
	        std::vector<std::optional<int32_t>> {12});
}

TEST_CASE("Stable C++API: cast implicit cast cost", "[cpp_api]") {
	// The probe is a scalar function whose only parameter is the custom type: reaching it from a VARCHAR column is
	// exactly the implicit conversion the cost governs. The argument has to come from a column, since a string
	// literal is bound loosely and reaches any parameter type regardless of the cast's cost.
	const auto probe = "SELECT reading(v) FROM (VALUES ('30 degrees celsius')) t(v)";

	// A negative cost -- the default -- keeps the cast out of implicit conversion.
	{
		auto db = Instance(":memory:");
		auto conn = db.Connect();
		auto temperature = RegisterTemperature(conn);
		RegisterTemperatureCasts(conn, temperature, -1);
		RegisterReading(conn, temperature);

		REQUIRE(CollectMaybeInts(conn.Execute("SELECT reading(CAST('30 degrees celsius' AS TEMPERATURE_CELSIUS))")) ==
		        std::vector<std::optional<int32_t>> {30});
		REQUIRE_THROWS_AS(conn.Execute(probe).Drain(), Exception);
	}

	// A non-negative cost makes the same cast available to the binder.
	{
		auto db = Instance(":memory:");
		auto conn = db.Connect();
		auto temperature = RegisterTemperature(conn);
		RegisterTemperatureCasts(conn, temperature, 0);
		RegisterReading(conn, temperature);

		REQUIRE(CollectMaybeInts(conn.Execute(probe)) == std::vector<std::optional<int32_t>> {30});
	}
}

TEST_CASE("Stable C++API: cast registration errors", "[cpp_api]") {
	auto db = Instance(":memory:");
	auto conn = db.Connect();
	auto &factory = conn.GetFactory();
	const auto integer = factory.ParseType("INTEGER");
	const auto varchar = factory.ParseType("VARCHAR");
	const auto any = factory.CreateType(LogicalTypeId::ANY);

	// A function without an exec callback
	{
		auto function = MakeCastFunction(conn, "no_exec", integer, varchar, nullptr);
		auto try_function = MakeCastFunction(conn, "no_exec", integer, varchar, NoopCast);
		REQUIRE_THROWS_MATCHES(conn.RegisterCast(function, try_function), Exception,
		                       HasErrorCode(DUCKDB_V2_ERROR_INPUT_INVALID));
	}
	// A function that does not take exactly one parameter
	{
		auto function = ScalarFunction::Create(factory);
		function.SetName("two_parameters").SetExecCallback(NoopCast);
		function.GetSignature().AddParameter("a", integer).AddParameter("b", integer).SetReturnType(varchar);
		auto try_function = MakeCastFunction(conn, "two_parameters", integer, varchar, NoopCast);
		REQUIRE_THROWS_MATCHES(conn.RegisterCast(function, try_function), Exception,
		                       HasErrorCode(DUCKDB_V2_ERROR_INPUT_INVALID));
	}
	// ANY is a signature wildcard, not a cast endpoint
	{
		auto function = MakeCastFunction(conn, "any_source", any, varchar, NoopCast);
		auto try_function = MakeCastFunction(conn, "any_source", any, varchar, NoopCast);
		REQUIRE_THROWS_MATCHES(conn.RegisterCast(function, try_function), Exception,
		                       HasErrorCode(DUCKDB_V2_ERROR_INPUT_INVALID));
	}
	// The try function converts between other types
	{
		auto function = MakeCastFunction(conn, "mismatch", integer, varchar, NoopCast);
		auto try_function = MakeCastFunction(conn, "mismatch", varchar, integer, NoopCast);
		REQUIRE_THROWS_MATCHES(conn.RegisterCast(function, try_function), Exception,
		                       HasErrorCode(DUCKDB_V2_ERROR_INPUT_INVALID));
	}
	// A well-formed pair registers, and may be registered again
	{
		auto function = MakeCastFunction(conn, "ok", varchar, integer, NoopCast);
		auto try_function = MakeCastFunction(conn, "ok", varchar, integer, NoopCast);
		conn.RegisterCast(function, try_function);
	}
}
