#include "catch.hpp"
#include "test_helpers.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/common/vector_operations/unary_executor.hpp"
#include "duckdb/function/scalar_function.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/parser/parsed_data/create_scalar_function_info.hpp"

using namespace duckdb;

static void MonotoneIdentity(DataChunk &args, ExpressionState &, Vector &result) {
	result.Reference(args.data[0]);
}

TEST_CASE("Rounding preimages do not apply to same-named user functions", "[api][monotone_preimage]") {
	for (const auto &type : vector<LogicalType> {LogicalType::FLOAT, LogicalType::DOUBLE}) {
		CAPTURE(type.ToString());
		DuckDB db(nullptr);
		Connection con(db);
		con.BeginTransaction();
		REQUIRE_NO_FAIL(con.Query("CREATE SCHEMA custom"));
		for (const auto &name : {"floor", "ceil", "ceiling", "trunc"}) {
			ScalarFunction function(name, {type}, type, MonotoneIdentity);
			function.SetUnaryArgProperties(ArgProperties().StrictlyIncreasing());
			CreateScalarFunctionInfo info(function);
			info.internal = false;
			info.SetSchema("custom");
			con.context->RunFunctionInTransaction(
			    [&] { Catalog::GetCatalog(*con.context, "memory").CreateFunction(*con.context, info); });
		}
		con.Commit();
		REQUIRE_NO_FAIL(con.Query("CREATE TABLE t(d " + type.ToString() + ")"));
		REQUIRE_NO_FAIL(con.Query("INSERT INTO t VALUES (1.5), (2), (NULL)"));
		REQUIRE_NO_FAIL(con.Query("SET search_path='custom,main'"));
		for (const auto &name : {"floor", "ceil", "ceiling", "trunc"}) {
			CAPTURE(name);
			for (const auto &prefix : {"custom.", ""}) {
				CAPTURE(prefix);
				auto result = con.Query("SELECT d FROM t WHERE " + string(prefix) + name + "(d) = 1.5");
				REQUIRE_NO_FAIL(*result);
				REQUIRE(result->RowCount() == 1);
				REQUIRE(result->Collection().GetValue(0, 0).GetValue<double>() == 1.5);

				result = con.Query("SELECT d FROM t WHERE " + string(prefix) + name + "(d) >= 2");
				REQUIRE_NO_FAIL(*result);
				REQUIRE(result->RowCount() == 1);
				REQUIRE(result->Collection().GetValue(0, 0).GetValue<double>() == 2);
			}
			auto result = con.Query("SELECT d FROM t WHERE system.main." + string(name) + "(d) = 1.5");
			REQUIRE_NO_FAIL(*result);
			REQUIRE(result->RowCount() == 0);
		}
		for (const auto &name : {"floor", "ceil", "ceiling", "trunc"}) {
			CAPTURE(name);
			ScalarFunction function(name, {type}, type, MonotoneIdentity);
			function.SetUnaryArgProperties(ArgProperties().StrictlyIncreasing());
			CreateScalarFunctionInfo info(function);
			info.on_conflict = OnCreateConflict::ALTER_ON_CONFLICT;
			con.context->RunFunctionInTransaction(
			    [&] { Catalog::GetSystemCatalog(*con.context).CreateFunction(*con.context, info); });
			auto result = con.Query("SELECT d FROM t WHERE system.main." + string(name) + "(d) = 1.5");
			REQUIRE_NO_FAIL(*result);
			REQUIRE(result->RowCount() == 1);
			REQUIRE(result->Collection().GetValue(0, 0).GetValue<double>() == 1.5);
		}
	}
}

template <class T>
static void BucketIncFunction(DataChunk &args, ExpressionState &, Vector &result) {
	UnaryExecutor::Execute<T, T>(args.data[0], result, args.size(), [](T val) { return val / T(100); });
}

template <class T>
static void SignedBucketDecFunction(DataChunk &args, ExpressionState &, Vector &result) {
	UnaryExecutor::Execute<T, T>(args.data[0], result, args.size(), [](T val) { return -(val / T(100)); });
}

static void UnsignedBucketDecFunction(DataChunk &args, ExpressionState &, Vector &result) {
	UnaryExecutor::Execute<uint64_t, uint64_t>(args.data[0], result, args.size(), [](uint64_t val) {
		return NumericLimits<uint64_t>::Maximum() - (val / uint64_t(100));
	});
}

static void RegisterCustomMonotone(Connection &con, ScalarFunction func) {
	CreateScalarFunctionInfo info(std::move(func));
	con.context->RunFunctionInTransaction(
	    [&] { Catalog::GetSystemCatalog(*con.context).CreateFunction(*con.context, info); });
}

static void CheckCustomMonotoneDomain(Connection &con, const string &table, const string &fn, const string &explain_c,
                                      const vector<string> &constants) {
	auto explain = con.Query("EXPLAIN SELECT count(*) FROM " + table + " WHERE " + fn + "(v) = " + explain_c);
	REQUIRE_NO_FAIL(*explain);
	auto plan = explain->Collection().GetValue(1, 0).ToString();
	REQUIRE(plan.find(fn) == string::npos);

	for (const auto &op : vector<string> {"=", "<", "<=", ">", ">="}) {
		for (const auto &c : constants) {
			CAPTURE(fn, op, c);
			string query = "SELECT count(*) FROM ("
			               "  SELECT v FROM " +
			               table + " WHERE " + fn + "(v) " + op + " " + c +
			               "  EXCEPT ALL"
			               "  SELECT v FROM " +
			               table + " WHERE " + fn + "(CASE WHEN random() >= 0 THEN v END) " + op + " " + c +
			               ") UNION ALL SELECT count(*) FROM ("
			               "  SELECT v FROM " +
			               table + " WHERE " + fn + "(CASE WHEN random() >= 0 THEN v END) " + op + " " + c +
			               "  EXCEPT ALL"
			               "  SELECT v FROM " +
			               table + " WHERE " + fn + "(v) " + op + " " + c + ")";
			auto res = con.Query(query);
			REQUIRE_NO_FAIL(*res);
			REQUIRE(res->Collection().GetValue(0, 0).GetValue<int64_t>() == 0);
			REQUIRE(res->Collection().GetValue(0, 1).GetValue<int64_t>() == 0);
		}
	}
}

TEST_CASE("Custom monotone increasing and decreasing functions over extended integer domains",
          "[api][monotone_preimage]") {
	DuckDB db(nullptr);
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("SET explain_output = 'OPTIMIZED_ONLY'"));

	// BIGINT
	{
		ScalarFunction inc("bucket_inc_bi", {LogicalType::BIGINT}, LogicalType::BIGINT, BucketIncFunction<int64_t>);
		inc.SetUnaryArgProperties(ArgProperties().NonDecreasing().TotalOnFiniteDomain());
		RegisterCustomMonotone(con, std::move(inc));

		ScalarFunction dec("bucket_dec_bi", {LogicalType::BIGINT}, LogicalType::BIGINT,
		                   SignedBucketDecFunction<int64_t>);
		dec.SetUnaryArgProperties(ArgProperties().NonIncreasing().TotalOnFiniteDomain());
		RegisterCustomMonotone(con, std::move(dec));

		REQUIRE_NO_FAIL(con.Query("CREATE TABLE t_bi(v BIGINT)"));
		REQUIRE_NO_FAIL(con.Query("INSERT INTO t_bi VALUES "
		                          "(-9223372036854775807 - 1), (-101), (-100), (-99), (-1), (0), (1), "
		                          "(99), (100), (101), (9223372036854775807), (NULL)"));

		vector<string> constants = {"(-9223372036854775807 - 1)::BIGINT", "-1::BIGINT", "0::BIGINT", "1::BIGINT",
		                            "9223372036854775807::BIGINT"};
		CheckCustomMonotoneDomain(con, "t_bi", "bucket_inc_bi", "1::BIGINT", constants);
		CheckCustomMonotoneDomain(con, "t_bi", "bucket_dec_bi", "-1::BIGINT", constants);
	}

	// UBIGINT
	{
		ScalarFunction inc("bucket_inc_u64", {LogicalType::UBIGINT}, LogicalType::UBIGINT, BucketIncFunction<uint64_t>);
		inc.SetUnaryArgProperties(ArgProperties().NonDecreasing().TotalOnFiniteDomain());
		RegisterCustomMonotone(con, std::move(inc));

		ScalarFunction dec("bucket_dec_u64", {LogicalType::UBIGINT}, LogicalType::UBIGINT, UnsignedBucketDecFunction);
		dec.SetUnaryArgProperties(ArgProperties().NonIncreasing().TotalOnFiniteDomain());
		RegisterCustomMonotone(con, std::move(dec));

		REQUIRE_NO_FAIL(con.Query("CREATE TABLE t_u64(v UBIGINT)"));
		REQUIRE_NO_FAIL(con.Query("INSERT INTO t_u64 VALUES "
		                          "(0), (1), (99), (100), (101), (9223372036854775808), "
		                          "(18446744073709551615), (NULL)"));

		vector<string> constants = {"0::UBIGINT", "1::UBIGINT", "184467440737095516::UBIGINT",
		                            "18446744073709551615::UBIGINT"};
		CheckCustomMonotoneDomain(con, "t_u64", "bucket_inc_u64", "1::UBIGINT", constants);
		CheckCustomMonotoneDomain(con, "t_u64", "bucket_dec_u64", "18446744073709551614::UBIGINT", constants);
	}

	// HUGEINT
	{
		ScalarFunction inc("bucket_inc_hi", {LogicalType::HUGEINT}, LogicalType::HUGEINT, BucketIncFunction<hugeint_t>);
		inc.SetUnaryArgProperties(ArgProperties().NonDecreasing().TotalOnFiniteDomain());
		RegisterCustomMonotone(con, std::move(inc));

		ScalarFunction dec("bucket_dec_hi", {LogicalType::HUGEINT}, LogicalType::HUGEINT,
		                   SignedBucketDecFunction<hugeint_t>);
		dec.SetUnaryArgProperties(ArgProperties().NonIncreasing().TotalOnFiniteDomain());
		RegisterCustomMonotone(con, std::move(dec));

		REQUIRE_NO_FAIL(con.Query("CREATE TABLE t_hi(v HUGEINT)"));
		REQUIRE_NO_FAIL(con.Query("INSERT INTO t_hi VALUES "
		                          "(-170141183460469231731687303715884105727::HUGEINT - 1), "
		                          "(-101), (-100), (-99), (0), (99), (100), (101), "
		                          "(170141183460469231731687303715884105727::HUGEINT), (NULL)"));

		vector<string> constants = {"(-170141183460469231731687303715884105727::HUGEINT - 1)", "-1::HUGEINT",
		                            "0::HUGEINT", "1::HUGEINT", "170141183460469231731687303715884105727::HUGEINT"};
		CheckCustomMonotoneDomain(con, "t_hi", "bucket_inc_hi", "1::HUGEINT", constants);
		CheckCustomMonotoneDomain(con, "t_hi", "bucket_dec_hi", "-1::HUGEINT", constants);
	}
}

static void NullZeroBigint(DataChunk &args, ExpressionState &, Vector &result) {
	for (idx_t i = 0; i < args.size(); i++) {
		auto v = args.data[0].GetValue(i);
		result.SetValue(i, v.IsNull() ? Value::BIGINT(0) : v);
	}
}

TEST_CASE("MonotonePreimageRule skips SPECIAL_HANDLING and infinity-preserving functions", "[api][monotone_preimage]") {
	DuckDB db(nullptr);
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("SET explain_output = 'OPTIMIZED_ONLY'"));

	// SPECIAL_HANDLING: NULL maps to 0, so rewriting to a plain column comparison would drop NULL rows
	{
		ScalarFunction null_zero("null_zero_bigint", {LogicalType::BIGINT}, LogicalType::BIGINT, NullZeroBigint);
		null_zero.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
		null_zero.SetUnaryArgProperties(ArgProperties().NonDecreasing().TotalOnFiniteDomain());
		RegisterCustomMonotone(con, std::move(null_zero));

		REQUIRE_NO_FAIL(con.Query("CREATE TABLE nb(v BIGINT)"));
		REQUIRE_NO_FAIL(con.Query("INSERT INTO nb VALUES (NULL), (-1), (1)"));

		auto explain = con.Query("EXPLAIN SELECT count(*) FROM nb WHERE null_zero_bigint(v) >= 0");
		REQUIRE_NO_FAIL(*explain);
		REQUIRE(explain->Collection().GetValue(1, 0).ToString().find("null_zero_bigint") != string::npos);

		auto res = con.Query("SELECT count(*) FROM nb WHERE null_zero_bigint(v) >= 0");
		REQUIRE_NO_FAIL(*res);
		REQUIRE(res->Collection().GetValue(0, 0).GetValue<int64_t>() == 2);
	}

	// Infinity-preserving registered TIMESTAMP_NS function must not drop ±infinity rows
	{
		ScalarFunction ident("ident_ts_ns", {LogicalType::TIMESTAMP_NS}, LogicalType::TIMESTAMP_NS, MonotoneIdentity);
		ident.SetUnaryArgProperties(ArgProperties().StrictlyIncreasing().TotalOnFiniteDomain());
		RegisterCustomMonotone(con, std::move(ident));

		REQUIRE_NO_FAIL(con.Query("CREATE TABLE tsn(v TIMESTAMP_NS)"));
		REQUIRE_NO_FAIL(
		    con.Query("INSERT INTO tsn VALUES ('1970-01-01 00:00:00.000000001'), ('infinity'), ('-infinity'), (NULL)"));

		auto explain = con.Query("EXPLAIN SELECT count(*) FROM tsn WHERE ident_ts_ns(v) > TIMESTAMP_NS '1970-01-01'");
		REQUIRE_NO_FAIL(*explain);
		REQUIRE(explain->Collection().GetValue(1, 0).ToString().find("ident_ts_ns") != string::npos);

		auto res_gt = con.Query("SELECT count(*) FROM tsn WHERE ident_ts_ns(v) > TIMESTAMP_NS '1970-01-01'");
		REQUIRE_NO_FAIL(*res_gt);
		REQUIRE(res_gt->Collection().GetValue(0, 0).GetValue<int64_t>() == 2);

		auto res_lt = con.Query("SELECT count(*) FROM tsn WHERE ident_ts_ns(v) < TIMESTAMP_NS '1970-01-02'");
		REQUIRE_NO_FAIL(*res_lt);
		REQUIRE(res_lt->Collection().GetValue(0, 0).GetValue<int64_t>() == 2);
	}
}

static void HoleBigint(DataChunk &args, ExpressionState &, Vector &result) {
	for (idx_t i = 0; i < args.size(); i++) {
		auto v = args.data[0].GetValue(i);
		if (v.IsNull() || v.GetValue<int64_t>() == 42) {
			result.SetValue(i, Value(LogicalType::BIGINT));
		} else {
			result.SetValue(i, v);
		}
	}
}

static void ThrowBigint(DataChunk &args, ExpressionState &, Vector &result) {
	for (idx_t i = 0; i < args.size(); i++) {
		auto v = args.data[0].GetValue(i);
		if (v.IsNull()) {
			result.SetValue(i, Value(LogicalType::BIGINT));
			continue;
		}
		if (v.GetValue<int64_t>() == 42) {
			throw InvalidInputException("boom at 42");
		}
		result.SetValue(i, v);
	}
}

TEST_CASE("MonotonePreimageRule leaves non-total monotone functions intact", "[api][monotone_preimage]") {
	DuckDB db(nullptr);
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("SET explain_output = 'OPTIMIZED_ONLY'"));

	ScalarFunction hole("hole_bigint", {LogicalType::BIGINT}, LogicalType::BIGINT, HoleBigint);
	hole.SetUnaryArgProperties(ArgProperties().NonDecreasing());
	RegisterCustomMonotone(con, std::move(hole));

	ScalarFunction throwing("throw_bigint", {LogicalType::BIGINT}, LogicalType::BIGINT, ThrowBigint);
	throwing.SetUnaryArgProperties(ArgProperties().NonDecreasing());
	throwing.SetFallible();
	RegisterCustomMonotone(con, std::move(throwing));

	REQUIRE_NO_FAIL(con.Query("CREATE TABLE hb(v BIGINT)"));
	REQUIRE_NO_FAIL(con.Query("INSERT INTO hb VALUES (-5), (41), (42), (43)"));

	auto explain = con.Query("EXPLAIN SELECT count(*) FROM hb WHERE hole_bigint(v) >= 0");
	REQUIRE_NO_FAIL(*explain);
	REQUIRE(explain->Collection().GetValue(1, 0).ToString().find("hole_bigint") != string::npos);

	auto res = con.Query("SELECT count(*) FROM hb WHERE hole_bigint(v) >= 0");
	REQUIRE_NO_FAIL(*res);
	REQUIRE(res->Collection().GetValue(0, 0).GetValue<int64_t>() == 2);

	auto err_res = con.Query("SELECT count(*) FROM hb WHERE throw_bigint(v) >= 0");
	REQUIRE(err_res->HasError());
	REQUIRE(err_res->GetErrorType() == ExceptionType::INVALID_INPUT);
}
