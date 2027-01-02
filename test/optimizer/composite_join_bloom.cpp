#include "catch.hpp"
#include "test_helpers.hpp"

#include "duckdb/common/string_util.hpp"
#include "duckdb/execution/join_hashtable.hpp"
#include "duckdb/execution/operator/join/physical_hash_join.hpp"
#include "duckdb/execution/operator/scan/physical_dummy_scan.hpp"
#include "duckdb/execution/physical_plan_generator.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/main/query_profiler.hpp"
#include "duckdb/optimizer/optimizer_extension.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"
#include "duckdb/planner/filter/table_filter_functions.hpp"
#include "duckdb/planner/operator/logical_comparison_join.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/table_filter_set.hpp"

using namespace duckdb;

TEST_CASE("Bloom allocation estimates include alignment without shrinking capped bitmaps", "[composite_join_bloom]") {
	const idx_t budget = GENERATE(0, 1, 63, 64, 65, 127, 128, 129, 1024, 1025);
	DuckDB db;
	Connection con(db);
	BloomFilter filter;
	filter.Initialize(*con.context, 10000, budget);
	REQUIRE(filter.GetAllocationSize() == BloomFilter::GetRequiredAllocationSize(10000, budget));
	if (budget == 1024) {
		REQUIRE(filter.GetBitmapSize() == 1024);
		REQUIRE(filter.GetAllocationSize() == 1088);
	}
}

TEST_CASE("Composite Bloom admission preserves per-key geometry and accounts for pending allocations",
          "[composite_join_bloom]") {
	DuckDB db;
	Connection con(db);
	auto &context = *con.context;
	PhysicalPlan plan(Allocator::Get(context));
	auto &op = plan.Make<PhysicalDummyScan>(vector<LogicalType> {LogicalType::INTEGER}, 0);
	vector<JoinCondition> conditions;
	for (idx_t i = 0; i < 2; i++) {
		conditions.emplace_back(make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, i),
		                        make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, i),
		                        ExpressionType::COMPARE_EQUAL);
	}
	const auto create = [&]() {
		return make_uniq<JoinHashTable>(context, op, conditions, vector<LogicalType> {}, JoinType::INNER, 0,
		                                vector<idx_t> {}, nullptr);
	};
	for (bool composite : {false, true}) {
		auto ht = create();
		ht->InitializeBloomFilters({0, 1}, 10000, 2048, composite);
		REQUIRE(ht->GetBloomFilter(0)->GetBitmapSize() == 1024);
		REQUIRE(ht->GetBloomFilter(1)->GetBitmapSize() == 1024);
		REQUIRE_FALSE(ht->GetJoinHashBloomFilter());
	}
	const auto bytes = BloomFilter::GetRequiredAllocationSize(1024, NumericLimits<idx_t>::Maximum());
	for (idx_t reserved : {idx_t(0), idx_t(1)}) {
		auto ht = create();
		ht->SetBuildBloomFilter(0);
		ht->SetBuildBloomFilter(1);
		ht->SetBloomFilterBudget(bytes - 64);
		REQUIRE(bool(ht->TryInitializeCompositeBloomFilter({}, 1024, 3 * bytes, reserved,
		                                                   BloomFilter::Initialization::DEFERRED)) == (reserved == 0));
	}
	auto ht = create();
	ht->InitializeBloomFilters({0, 1}, 1024, 3 * bytes, true);
	REQUIRE(ht->GetJoinHashBloomFilter());
	REQUIRE(ht->GetScanBloomAllocationSize() == 3 * bytes);

	auto worker = create();
	worker->ShareBuildBloomFilters(*ht);
	REQUIRE(worker->GetJoinHashBloomFilter() == ht->GetJoinHashBloomFilter());
	for (idx_t key = 0; key < 2; key++) {
		REQUIRE(worker->GetBloomFilter(key) == ht->GetBloomFilter(key));
	}
	ht->ClearBuildBloomFilters();
	REQUIRE(ht->GetScanBloomAllocationSize() == 0);
	REQUIRE(worker->GetScanBloomAllocationSize() == 3 * bytes);
	worker->ShareBuildBloomFilters(*ht);
	REQUIRE(worker->GetScanBloomAllocationSize() == 0);

	conditions.pop_back();
	auto single = create();
	single->InitializeSingleKeyBloomFilter(1024, nullptr);
	REQUIRE(single->GetBloomFilter(0) == single->GetJoinHashBloomFilter());
	REQUIRE(single->GetScanBloomAllocationSize() == single->GetBloomFilter(0)->GetAllocationSize());
}

namespace {

struct CompositeTargetCapture : OptimizerExtensionInfo {
	bool accepts = true;
	bool swap_keys = false;
	bool enable_composite = true;
	idx_t composite = 0;
	idx_t per_key = 0;

	void Before(LogicalOperator &op) const {
		if (!accepts && op.type == LogicalOperatorType::LOGICAL_GET) {
			op.Cast<LogicalGet>().function.pushdown_expression = nullptr;
		} else if (swap_keys && op.type == LogicalOperatorType::LOGICAL_GET) {
			op.Cast<LogicalGet>().function.pushdown_expression = [](ClientContext &, const LogicalGet &,
			                                                        Expression &expr) {
				if (expr.GetExpressionClass() == ExpressionClass::BOUND_FUNCTION) {
					auto &function = expr.Cast<BoundFunctionExpression>();
					auto &children = function.GetChildrenMutable();
					if (function.Function().GetName() == BloomFilterScalarFun::NAME && children.size() == 2) {
						std::swap(children[0], children[1]);
					}
				}
				return true;
			};
		}
		for (auto &child : op.children) {
			Before(*child);
		}
	}

	void After(LogicalOperator &op) {
		if (op.type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
			auto &join = op.Cast<LogicalComparisonJoin>();
			if (join.filter_pushdown) {
				for (auto &target : join.filter_pushdown->probe_info) {
					if (!enable_composite) {
						target.composite_filter.reset();
					}
					composite += bool(target.composite_filter);
					per_key += !target.columns.empty();
				}
			}
		}
		for (auto &child : op.children) {
			After(*child);
		}
	}
};

static idx_t LargestScanOutput(const ProfilingNode &node) {
	const auto &metrics = node.GetOperatorMetrics();
	auto rows = metrics.operator_type == PhysicalOperatorType::TABLE_SCAN ? metrics.elements_returned : 0;
	for (auto &child : node.children) {
		rows = MaxValue(rows, LargestScanOutput(*child));
	}
	return rows;
}

} // namespace

TEST_CASE("Composite targets require complete same-row provenance and reader acceptance", "[composite_join_bloom]") {
	DuckDB db;
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("SET memory_limit='2GiB'"));
	auto capture = make_shared_ptr<CompositeTargetCapture>();
	OptimizerExtension extension;
	extension.optimizer_info = capture;
	extension.pre_optimize_function = [](OptimizerExtensionInput &input, unique_ptr<LogicalOperator> &plan) {
		static_cast<CompositeTargetCapture &>(*input.info).Before(*plan);
	};
	extension.optimize_function = [](OptimizerExtensionInput &input, unique_ptr<LogicalOperator> &plan) {
		auto &capture = static_cast<CompositeTargetCapture &>(*input.info);
		capture.composite = capture.per_key = 0;
		capture.After(*plan);
	};
	OptimizerExtension::Register(DBConfig::GetConfig(*con.context), std::move(extension));
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE tuple_probe AS SELECT i%32 a, (i//32)%32 b FROM range(8192) r(i)"));
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE tuple_build AS SELECT i a, i b FROM range(32) r(i)"));
	REQUIRE_NO_FAIL(con.Query("SET disabled_optimizers='join_order,build_side_probe_side'"));
	const auto check = [&](const string &query, idx_t expected, bool per_key) {
		INFO(query);
		REQUIRE_NO_FAIL(con.Query("EXPLAIN " + query));
		REQUIRE(capture->composite == expected);
		REQUIRE((capture->per_key > 0) == per_key);
	};
	const string direct = "SELECT count(*) FROM tuple_probe p JOIN tuple_build b ON p.a=b.a AND p.b=b.b";
	check(direct, 1, true);
	auto analyzed = con.Query("EXPLAIN ANALYZE " + direct);
	REQUIRE_NO_FAIL(*analyzed);
	REQUIRE(analyzed->ToString().find("(a, b) IN BF(tuple)") != string::npos);
	REQUIRE_NO_FAIL(con.Query("SET enable_profiling='no_output'"));
	const auto check_count = [&](const string &sql, int64_t count) {
		auto result = con.Query(sql);
		REQUIRE_NO_FAIL(*result);
		auto row = result->Fetch();
		REQUIRE(row);
		REQUIRE(row->GetValue(0, 0) == Value::BIGINT(count));
		REQUIRE_FALSE(result->Fetch());
	};
	const auto execute = [&]() {
		check_count(direct, 256);
		idx_t scan_rows = 0;
		QueryProfiler::Get(*con.context).GetRootUnderLock([&](optional_ptr<ProfilingNode> root) {
			REQUIRE(root);
			scan_rows = LargestScanOutput(*root);
		});
		return scan_rows;
	};
	REQUIRE(execute() < 4096);
	capture->enable_composite = false;
	REQUIRE(execute() == 8192);
	capture->enable_composite = true;
	REQUIRE_NO_FAIL(con.Query("SET debug_force_external=true"));
	REQUIRE(execute() < 4096);
	REQUIRE_NO_FAIL(con.Query("SET debug_force_external=false"));
	REQUIRE_NO_FAIL(con.Query("RESET enable_profiling"));
	capture->accepts = false;
	check(direct, 0, true);
	capture->accepts = true;
	capture->swap_keys = true;
	check(direct, 0, true);
	capture->swap_keys = false;
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE tuple_text_probe AS SELECT *, CASE WHEN a=1 AND b=2 "
	                          "THEN 'invalid' ELSE '100' END AS txt FROM tuple_probe"));
	const string throwing = "SELECT count(*) FROM tuple_text_probe p JOIN tuple_build b "
	                        "ON p.a=b.a AND p.b=b.b AND CAST(p.txt AS INTEGER)>b.a";
	check(throwing, 0, true);
	REQUIRE(con.Query(throwing)->HasError());
	check("SELECT count(*) FROM (SELECT b AS x,a AS y FROM tuple_probe) p "
	      "JOIN tuple_build b ON p.x=b.a AND p.y=b.b",
	      1, true);
	// Keep the grouping keys as column references so we exercise traversal through the aggregate.
	REQUIRE_NO_FAIL(con.Query("SET disabled_optimizers='join_order,build_side_probe_side,compressed_materialization'"));
	// A tuple of grouping keys can reach the scan. An aggregate result only exists after grouping.
	const string grouped = "SELECT count(*) FROM (SELECT a,b FROM tuple_probe GROUP BY a,b) p "
	                       "JOIN tuple_build b ON p.a=b.a AND p.b=b.b";
	check(grouped, 1, true);
	check_count(grouped, 32);
	check("SELECT count(*) FROM (SELECT a,max(b) AS b FROM tuple_probe GROUP BY a) p "
	      "JOIN tuple_build b ON p.a=b.a AND p.b=b.b",
	      0, true);
	// A LEFT join preserves its probe keys together; the nullable build-side key cannot be pushed with them.
	const string preserved = "SELECT count(*) FROM (tuple_probe p LEFT JOIN tuple_build q ON p.a=q.a) "
	                         "JOIN tuple_build b ON p.a=b.a AND p.b=b.b";
	check(preserved, 1, true);
	check_count(preserved, 256);
	check("SELECT count(*) FROM (tuple_probe p LEFT JOIN tuple_build q ON p.a=q.a) "
	      "JOIN tuple_build b ON p.a=b.a AND q.b=b.b",
	      0, true);
	REQUIRE_NO_FAIL(con.Query("SET disabled_optimizers='join_order,build_side_probe_side'"));
	check("SELECT count(*) FROM (SELECT * FROM tuple_probe UNION ALL SELECT * FROM tuple_probe) p "
	      "JOIN tuple_build b ON p.a=b.a AND p.b=b.b",
	      0, true);
	check("SELECT count(*) FROM tuple_probe p CROSS JOIN tuple_build q "
	      "JOIN tuple_build b ON p.a=b.a AND q.b=b.b",
	      0, true);
	check("SELECT count(*) FROM tuple_probe p JOIN tuple_build b ON p.a=b.a AND abs(p.b-16)=b.b", 0, true);
	// Nullable inputs keep the optimizer from simplifying the null-safe condition to ordinary equality.
	REQUIRE_NO_FAIL(con.Query("INSERT INTO tuple_probe VALUES (NULL,NULL)"));
	REQUIRE_NO_FAIL(con.Query("INSERT INTO tuple_build VALUES (NULL,NULL)"));
	check("SELECT count(*) FROM tuple_probe p JOIN tuple_build b ON p.a=b.a AND p.b IS NOT DISTINCT FROM b.b", 0, true);
	check("SELECT count(*) FROM tuple_probe p LEFT JOIN tuple_build b ON p.a=b.a AND p.b=b.b", 0, false);
	check("SELECT count(*) FROM tuple_probe p JOIN tuple_build b ON p.a=b.a AND p.a=b.b", 1, true);
	check("SELECT count(*) FROM (SELECT * FROM tuple_probe WHERE a+b>4 ORDER BY b) p "
	      "JOIN tuple_build b ON p.a=b.a AND p.b=b.b",
	      1, true);
	// The existing per-key path reconstructs integral casts up to 64 bits.
	check("SELECT count(*) FROM tuple_probe p JOIN tuple_build b ON p.a::HUGEINT=b.a::HUGEINT AND p.b=b.b", 0, true);
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE tuple_int_probe AS SELECT a::INTEGER a,b::INTEGER b FROM tuple_probe"));
	check("SELECT count(*) FROM tuple_int_probe p JOIN tuple_build b ON p.a::BIGINT=b.a AND p.b=b.b", 1, true);
	check("SELECT count(*) FROM (SELECT *, CASE WHEN a=0 THEN error('barrier') ELSE a END AS x FROM tuple_probe) p "
	      "JOIN tuple_build b ON p.x=b.a AND p.b=b.b",
	      0, false);

	// A scan input can occur twice in the hash key, even when the other inputs occur in reverse scan order.
	const idx_t width = 32;
	vector<string> columns, equalities;
	for (idx_t i = 0; i < width; i++) {
		columns.push_back("(i+" + to_string(i) + ")%256 AS c" + to_string(i));
		const auto key = "c" + to_string(width - 1 - i);
		equalities.push_back("p." + key + "=b." + key);
	}
	const auto projection = StringUtil::Join(columns, ", ");
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE wide_probe AS SELECT " + projection + " FROM range(8192) r(i)"));
	REQUIRE_NO_FAIL(
	    con.Query("CREATE TABLE wide_build AS SELECT " + projection + ", (i+1)%256 AS copy1 FROM range(32) r(i)"));
	equalities.push_back("p.c1=b.copy1");
	const string wide_join = "SELECT count(*) FROM wide_probe p JOIN wide_build b ON ";
	const auto wide = wide_join + StringUtil::Join(equalities, " AND ");
	check(wide, 1, true);
	auto result = con.Query(wide);
	REQUIRE_NO_FAIL(*result);
	REQUIRE(result->Fetch()->GetValue(0, 0) == Value::BIGINT(1024));
	equalities[width / 2] = "abs(p.c15-16)=b.c15";
	check(wide_join + StringUtil::Join(equalities, " AND "), 0, true);
}
