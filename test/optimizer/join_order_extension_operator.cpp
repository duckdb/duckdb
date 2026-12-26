#include "catch.hpp"
#include "test_helpers.hpp"

#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types/column/column_data_collection.hpp"
#include "duckdb/execution/operator/join/physical_cross_product.hpp"
#include "duckdb/execution/operator/scan/physical_column_data_scan.hpp"
#include "duckdb/execution/physical_plan_generator.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/optimizer/optimizer.hpp"
#include "duckdb/optimizer/optimizer_extension.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/operator/logical_extension_operator.hpp"
#include "duckdb/planner/operator/logical_limit.hpp"
#include "duckdb/planner/operator/logical_projection.hpp"
#include "duckdb/planner/planner.hpp"

using namespace duckdb;

namespace {

//! LIMIT values that mark where the optimizer extension inserts an operator, and which one
enum class ExtensionMarker : idx_t {
	//! One child, passing its rows and columns through
	PASS_THROUGH = 4200000001,
	//! As PASS_THROUGH, but below the projection of the subquery
	BELOW_PROJECTION = 4200000002,
	//! One child, emitting its rows twice and adding their total number as a column (replacing the constant -1)
	DUPLICATE_AND_COUNT = 4200000003,
	//! The cross product of both inputs, as a single operator with two children
	TWO_CHILDREN = 4200000004,
	//! No children, emitting the values 0, 1 and 2
	SOURCE = 4200000005,
	//! As PASS_THROUGH, but overriding EstimateCardinality to return OWN_ESTIMATE
	OVERRIDE_ESTIMATE = 4200000006,
	//! As PASS_THROUGH, but with its estimate set to OWN_ESTIMATE
	SET_ESTIMATE = 4200000007
};

constexpr idx_t OWN_ESTIMATE = 7;

class CountRowsSinkState : public GlobalSinkState {
public:
	CountRowsSinkState(ClientContext &context, const vector<LogicalType> &types) : rows(context, types) {
	}

	mutex lock;
	ColumnDataCollection rows;
};

class CountRowsSourceState : public GlobalSourceState {
public:
	ColumnDataScanState scan;
	idx_t repetition = 0;
};

//! Materializes its input, emits it a number of times, and optionally adds the number of input rows as a column
class PhysicalCountRows : public PhysicalOperator {
public:
	PhysicalCountRows(PhysicalPlan &plan, vector<LogicalType> types, idx_t estimated_cardinality, idx_t repetitions_p,
	                  bool add_count_p)
	    : PhysicalOperator(plan, PhysicalOperatorType::EXTENSION, std::move(types), estimated_cardinality),
	      repetitions(repetitions_p), add_count(add_count_p) {
	}

	string GetName() const override {
		return "TEST_EXTENSION";
	}

	bool IsSink() const override {
		return true;
	}

	bool IsSource() const override {
		return true;
	}

	unique_ptr<GlobalSinkState> GetGlobalSinkState(ClientContext &context) const override {
		return make_uniq<CountRowsSinkState>(context, children[0].get().GetTypes());
	}

	SinkResultType Sink(ExecutionContext &, DataChunk &chunk, OperatorSinkInput &input) const override {
		auto &state = input.global_state.Cast<CountRowsSinkState>();
		lock_guard<mutex> guard(state.lock);
		state.rows.Append(chunk);
		return SinkResultType::NEED_MORE_INPUT;
	}

	unique_ptr<GlobalSourceState> GetGlobalSourceState(ClientContext &) const override {
		auto result = make_uniq<CountRowsSourceState>();
		sink_state->Cast<CountRowsSinkState>().rows.InitializeScan(result->scan);
		return std::move(result);
	}

	SourceResultType GetDataInternal(ExecutionContext &, DataChunk &chunk, OperatorSourceInput &input) const override {
		auto &rows = sink_state->Cast<CountRowsSinkState>().rows;
		auto &state = input.global_state.Cast<CountRowsSourceState>();
		DataChunk scan_chunk;
		rows.InitializeScanChunk(scan_chunk);
		while (!rows.Scan(state.scan, scan_chunk)) {
			if (++state.repetition >= repetitions) {
				return SourceResultType::FINISHED;
			}
			rows.InitializeScan(state.scan);
		}
		for (idx_t col_idx = 0; col_idx < scan_chunk.ColumnCount(); col_idx++) {
			chunk.data[col_idx].Reference(scan_chunk.data[col_idx]);
		}
		if (add_count) {
			chunk.data.back().Reference(Value::BIGINT(NumericCast<int64_t>(rows.Count())), count_t(scan_chunk.size()));
		}
		chunk.CheckCardinality(scan_chunk.size());
		return SourceResultType::HAVE_MORE_OUTPUT;
	}

private:
	idx_t repetitions;
	bool add_count;
};

//! Overrides only what every extension operator has to
class TestExtensionOperator : public LogicalExtensionOperator {
public:
	TestExtensionOperator(ExtensionMarker marker_p, TableIndex table_index_p)
	    : marker(marker_p), table_index(table_index_p) {
	}

	string GetName() const override {
		return "TEST_EXTENSION";
	}

	string GetExtensionName() const override {
		return "test_extension";
	}

	vector<ColumnBinding> GetColumnBindings() override {
		vector<ColumnBinding> result;
		for (auto &child : children) {
			auto bindings = child->GetColumnBindings();
			result.insert(result.end(), bindings.begin(), bindings.end());
		}
		if (HasOwnColumn()) {
			result.emplace_back(table_index, ProjectionIndex(0));
		}
		return result;
	}

	PhysicalOperator &CreatePlan(ClientContext &context, PhysicalPlanGenerator &planner) override {
		switch (marker) {
		case ExtensionMarker::SOURCE: {
			auto rows = make_uniq<ColumnDataCollection>(context, types);
			for (idx_t row = 0; row < 3; row++) {
				DataChunk chunk;
				chunk.Initialize(context, types);
				chunk.data[0].Append(Value::BIGINT(NumericCast<int64_t>(row)));
				chunk.CheckCardinality(1);
				rows->Append(chunk);
			}
			return planner.Make<PhysicalColumnDataScan>(types, PhysicalOperatorType::COLUMN_DATA_SCAN,
			                                            estimated_cardinality, std::move(rows));
		}
		case ExtensionMarker::TWO_CHILDREN: {
			auto &left = planner.CreatePlan(*children[0]);
			auto &right = planner.CreatePlan(*children[1]);
			return planner.Make<PhysicalCrossProduct>(types, left, right, estimated_cardinality);
		}
		default: {
			auto &child = planner.CreatePlan(*children[0]);
			auto &result =
			    planner.Make<PhysicalCountRows>(types, estimated_cardinality, HasOwnColumn() ? 2U : 1U, HasOwnColumn());
			result.children.push_back(child);
			return result;
		}
		}
	}

protected:
	void ResolveTypes() override {
		types.clear();
		for (auto &child : children) {
			types.insert(types.end(), child->types.begin(), child->types.end());
		}
		if (HasOwnColumn()) {
			types.push_back(LogicalType::BIGINT);
		}
	}

private:
	bool HasOwnColumn() const {
		return marker == ExtensionMarker::DUPLICATE_AND_COUNT || marker == ExtensionMarker::SOURCE;
	}

private:
	ExtensionMarker marker;
	TableIndex table_index;
};

class TestExtensionOperatorWithEstimate : public TestExtensionOperator {
public:
	using TestExtensionOperator::TestExtensionOperator;

	idx_t EstimateCardinality(ClientContext &) override {
		return OWN_ESTIMATE;
	}
};

struct ExtensionOperatorInserter {
	static unique_ptr<LogicalOperator> Replace(Optimizer &optimizer, ExtensionMarker marker,
	                                           unique_ptr<LogicalOperator> plan) {
		auto &projection = plan->Cast<LogicalProjection>();
		if (marker == ExtensionMarker::SOURCE) {
			return make_uniq<TestExtensionOperator>(marker, projection.table_index);
		}
		const auto table_index = optimizer.binder.GenerateTableIndex();
		auto extension = marker == ExtensionMarker::OVERRIDE_ESTIMATE
		                     ? make_uniq<TestExtensionOperatorWithEstimate>(marker, table_index)
		                     : make_uniq<TestExtensionOperator>(marker, table_index);
		if (marker == ExtensionMarker::SET_ESTIMATE) {
			extension->SetEstimatedCardinality(OWN_ESTIMATE);
		}
		if (marker == ExtensionMarker::PASS_THROUGH || marker == ExtensionMarker::OVERRIDE_ESTIMATE ||
		    marker == ExtensionMarker::SET_ESTIMATE) {
			extension->children.push_back(std::move(plan));
			return std::move(extension);
		}
		auto &input = projection.children[0];
		if (marker == ExtensionMarker::TWO_CHILDREN) {
			REQUIRE(input->type == LogicalOperatorType::LOGICAL_CROSS_PRODUCT);
			extension->children = std::move(input->children);
		} else {
			extension->children.push_back(std::move(input));
		}
		if (marker == ExtensionMarker::DUPLICATE_AND_COUNT) {
			auto count = extension->GetColumnBindings().back();
			for (auto &expression : projection.expressions) {
				if (expression->IsFoldable()) {
					expression = make_uniq<BoundColumnRefExpression>(expression->GetReturnType(), count);
				}
			}
		}
		input = std::move(extension);
		return plan;
	}

	static void Insert(OptimizerExtensionInput &input, unique_ptr<LogicalOperator> &plan) {
		for (auto &child : plan->children) {
			Insert(input, child);
		}
		if (plan->type != LogicalOperatorType::LOGICAL_LIMIT) {
			return;
		}
		auto &limit = plan->Cast<LogicalLimit>();
		if (limit.limit_val.Type() != LimitNodeType::CONSTANT_VALUE) {
			return;
		}
		auto value = limit.limit_val.GetConstantValue();
		if (value >= idx_t(ExtensionMarker::PASS_THROUGH) && value <= idx_t(ExtensionMarker::SET_ESTIMATE)) {
			plan = Replace(input.optimizer, ExtensionMarker(value), std::move(plan->children[0]));
		}
	}
};

idx_t CountOperators(LogicalOperator &op, LogicalOperatorType type) {
	idx_t result = op.type == type ? 1 : 0;
	for (auto &child : op.children) {
		result += CountOperators(*child, type);
	}
	return result;
}

optional_ptr<LogicalOperator> FindOperator(LogicalOperator &op, LogicalOperatorType type) {
	if (op.type == type) {
		return op;
	}
	for (auto &child : op.children) {
		auto result = FindOperator(*child, type);
		if (result) {
			return result;
		}
	}
	return nullptr;
}

struct ExtensionOperatorTest {
	ExtensionOperatorTest() : db(nullptr), con(db) {
		OptimizerExtension extension;
		extension.pre_optimize_function = ExtensionOperatorInserter::Insert;
		OptimizerExtension::Register(DBConfig::GetConfig(*con.context), std::move(extension));
		REQUIRE_NO_FAIL(con.Query("CREATE TABLE person AS SELECT i AS id FROM range(100) t(i)"));
		REQUIRE_NO_FAIL(con.Query("CREATE TABLE message AS SELECT i AS id, i % 100 AS creator FROM range(2000) t(i)"));
		REQUIRE_NO_FAIL(con.Query("CREATE TABLE tag AS SELECT i AS id FROM range(200) t(i)"));
		REQUIRE_NO_FAIL(con.Query("CREATE TABLE message_tag AS "
		                          "SELECT i % 2000 AS message, i % 200 AS tag FROM range(4000) t(i)"));
	}

	unique_ptr<LogicalOperator> GetPlan(const string &query) {
		con.BeginTransaction();
		Parser parser(*con.context);
		parser.ParseQuery(query);
		Planner planner(*con.context);
		planner.CreatePlan(std::move(parser.statements[0]));
		Optimizer optimizer(*planner.binder, *con.context);
		auto plan = optimizer.Optimize(std::move(planner.plan));
		con.Commit();
		return plan;
	}

	//! The estimated cardinality of the first operator of this type in the plan
	idx_t GetEstimate(const string &query, LogicalOperatorType type) {
		INFO(query);
		auto plan = GetPlan(query);
		INFO(plan->ToString());
		auto op = FindOperator(*plan, type);
		REQUIRE(op);
		return op->estimated_cardinality;
	}

	//! Check the result, and that the extension operator survives in a plan without cross products
	void Check(const string &query, const vector<Value> &expected) {
		INFO(query);
		auto plan = GetPlan(query);
		INFO(plan->ToString());
		CHECK(CountOperators(*plan, LogicalOperatorType::LOGICAL_EXTENSION_OPERATOR) == 1);
		CHECK(CountOperators(*plan, LogicalOperatorType::LOGICAL_CROSS_PRODUCT) == 0);
		CheckResult(query, expected);
	}

	//! Check that the physical plan contains the extension operator and this operator
	void CheckPhysicalPlan(const string &query, const string &operator_name) {
		INFO(query);
		auto result = con.Query("EXPLAIN " + query);
		REQUIRE_NO_FAIL(*result);
		const auto plan = result->ToString();
		INFO(plan);
		CHECK(StringUtil::Contains(plan, "Test Extension"));
		CHECK(StringUtil::Contains(plan, operator_name));
	}

	void CheckResult(const string &query, const vector<Value> &expected) {
		INFO(query);
		auto result = con.Query(query);
		REQUIRE_NO_FAIL(*result);
		INFO(result->ToString());
		for (idx_t col_idx = 0; col_idx < expected.size(); col_idx++) {
			CHECK(CHECK_COLUMN(result, col_idx, {expected[col_idx]}));
		}
	}

	DuckDB db;
	Connection con;
};

//! Joined in the order they are written, message and tag form a cross product
string JoinWith(const string &relation, const string &condition = "") {
	return "SELECT count(*) FROM message m, tag t, message_tag mt, (" + relation +
	       ") f WHERE m.creator = f.id AND mt.message = m.id AND mt.tag = t.id AND t.id < 20" + condition;
}

} // namespace

TEST_CASE("Joins are reordered around an extension operator", "[optimizer][join_order][extension_operator]") {
	ExtensionOperatorTest test;
	SECTION("one child") {
		test.Check(JoinWith("SELECT id FROM person WHERE id < 10 LIMIT 4200000001"), {200});
	}
	SECTION("below a projection") {
		test.Check(JoinWith("SELECT id FROM person WHERE id < 10 LIMIT 4200000002"), {200});
	}
	SECTION("below a projection and a filter") {
		test.Check(JoinWith("SELECT id FROM (SELECT id + 0 AS id FROM person LIMIT 4200000002) WHERE id < 10"), {200});
	}
	SECTION("more output rows than input rows, and a new column") {
		test.Check(JoinWith("SELECT id, -1::BIGINT AS n FROM person WHERE id < 10 LIMIT 4200000003"), {400});
		test.Check(JoinWith("SELECT id, -1::BIGINT AS n FROM person WHERE id < 10 LIMIT 4200000003", " AND n = 10"),
		           {400});
		test.Check(JoinWith("SELECT id, -1::BIGINT AS n FROM person WHERE id < 10 LIMIT 4200000003", " AND n = 100"),
		           {0});
	}
	SECTION("two children") {
		test.Check(JoinWith("SELECT p.id FROM (SELECT id FROM person WHERE id < 10) p, "
		                    "(SELECT id FROM person WHERE id < 3) q LIMIT 4200000004"),
		           {600});
	}
	SECTION("no children") {
		test.Check(JoinWith("SELECT id FROM person LIMIT 4200000005"), {60});
	}
}

TEST_CASE("Extension operators on either side of a join", "[optimizer][join_order][extension_operator]") {
	ExtensionOperatorTest test;
	const string extension = "(SELECT id FROM person WHERE id < 10 LIMIT 4200000001)";
	test.Check("SELECT count(*) FROM " + extension + " f JOIN message m ON m.creator = f.id", {200});
	test.Check("SELECT count(*) FROM message m JOIN " + extension + " f ON m.creator = f.id", {200});
	const string right = " f ON m.creator = f.id, tag t, message_tag mt WHERE mt.message = m.id AND mt.tag = t.id";
	test.Check("SELECT count(*) FROM message m SEMI JOIN " + extension + right, {400});
	test.Check("SELECT count(*) FROM message m ANTI JOIN " + extension + right, {3600});
	test.Check("SELECT count(*), count(f.id) FROM tag t, message m LEFT JOIN " + extension +
	               " f ON m.creator = f.id JOIN message_tag mt ON mt.message = m.id WHERE mt.tag = t.id",
	           {4000, 400});
	// the operator on the preserved side
	test.Check("SELECT count(*) FROM " + extension + " f SEMI JOIN message m ON m.creator = f.id", {10});
	test.Check("SELECT count(*) FROM " + extension + " f ANTI JOIN message m ON m.creator = f.id AND m.id > 5", {0});
	test.Check("SELECT count(*), count(m.id) FROM " + extension +
	               " f LEFT JOIN message m ON m.creator = f.id AND m.id < 5",
	           {10, 5});
	test.Check("SELECT count(*), count(p.id) FROM message m, tag t, message_tag mt, " + extension +
	               " f LEFT JOIN person p ON p.id = f.id AND p.id < 5 "
	               "WHERE mt.message = m.id AND mt.tag = t.id AND m.creator = f.id",
	           {400, 200});
}

TEST_CASE("Joins below an extension operator are reordered on their own",
          "[optimizer][join_order][extension_operator]") {
	ExtensionOperatorTest test;
	const string joins = " FROM message m, tag t, message_tag mt WHERE mt.message = m.id AND mt.tag = t.id";
	SECTION("one child") {
		test.Check("SELECT count(*), sum(creator) FROM (SELECT m.creator" + joins + " LIMIT 4200000002)",
		           {4000, 198000});
		test.Check("SELECT count(*) FROM (SELECT m.creator" + joins +
		               " LIMIT 4200000002) f JOIN person p ON p.id = f.creator",
		           {4000});
	}
	SECTION("two children") {
		test.Check("SELECT count(*), sum(creator) FROM (SELECT f.creator FROM (SELECT m.creator" + joins +
		               ") f, (SELECT id FROM person WHERE id < 3) q LIMIT 4200000004)",
		           {12000, 594000});
	}
}

TEST_CASE("Filters and relations do not move across an extension operator",
          "[optimizer][join_order][extension_operator]") {
	ExtensionOperatorTest test;
	// n is the number of rows that reach the operator, so it shows what was applied below it
	const string subquery = "(SELECT m.id, m.creator, -1::BIGINT AS n FROM message m, message_tag mt "
	                        "WHERE mt.message = m.id LIMIT 4200000003) f";
	test.Check("SELECT count(*), min(n), max(n) FROM " + subquery, {8000, 4000, 4000});
	test.Check("SELECT count(*), min(n), max(n) FROM " + subquery + " WHERE f.creator = 5", {80, 4000, 4000});
	test.Check("SELECT count(*), min(n), max(n) FROM " + subquery + " JOIN tag t ON t.id = f.id WHERE t.id < 5",
	           {20, 4000, 4000});
	test.Check("SELECT count(*), min(n), max(n) FROM tag t JOIN " + subquery + " ON t.id = f.id WHERE t.id < 5",
	           {20, 4000, 4000});
}

TEST_CASE("Estimates of joins with an extension operator", "[optimizer][join_order][extension_operator]") {
	ExtensionOperatorTest test;
	const auto join = LogicalOperatorType::LOGICAL_COMPARISON_JOIN;
	SECTION("the cardinality and distinct counts of the child pass through") {
		const string query = "SELECT count(*) FROM (SELECT creator FROM message%s) f "
		                     "JOIN (SELECT creator FROM message%s) g ON f.creator = g.creator";
		const string marker = " LIMIT 4200000001";
		CHECK(test.GetEstimate(StringUtil::Format(query, marker, marker), join) ==
		      test.GetEstimate(StringUtil::Format(query, "", ""), join));
	}
	SECTION("an estimate made before join ordering is not kept") {
		// EXCEPT ALL estimates its inputs before join ordering, when the filter is not yet accounted for
		CHECK(test.GetEstimate("SELECT m.id FROM message m JOIN "
		                       "(SELECT id FROM person WHERE id = 5 LIMIT 4200000001) f "
		                       "ON m.creator = f.id EXCEPT ALL SELECT id FROM tag",
		                       join) < 100);
	}
	SECTION("an operator without children is not estimated to be empty") {
		CHECK(test.GetEstimate("SELECT count(*) FROM message m JOIN "
		                       "(SELECT id FROM person LIMIT 4200000005) f ON m.creator = f.id",
		                       join) > 10);
	}
	SECTION("an extension can bring its own estimate") {
		const string query =
		    "SELECT count(*) FROM message m JOIN (SELECT id FROM person LIMIT %d) f ON m.creator = f.id";
		// 2000 messages of 100 creators, joined with 7 rows instead of the 100 rows of the child
		for (auto marker : {ExtensionMarker::OVERRIDE_ESTIMATE, ExtensionMarker::SET_ESTIMATE}) {
			auto estimate = test.GetEstimate(StringUtil::Format(query, idx_t(marker)), join);
			CHECK(estimate > 100);
			CHECK(estimate < 200);
		}
	}
	SECTION("the estimate is stored when the join above the operator is planned") {
		// the sample hides the statistics, so join ordering does not store an estimate
		const string query = "SELECT count(*), sum(m.id) FROM "
		                     "(SELECT id FROM %s USING SAMPLE 100 PERCENT (system) LIMIT 4200000001) f "
		                     "ASOF LEFT JOIN message m ON f.id = m.creator AND f.id >= m.id";
		REQUIRE_NO_FAIL(test.con.Query("CREATE TABLE small AS SELECT id FROM person WHERE id < 10"));
		// only a small left side is joined with a nested loop join
		test.CheckPhysicalPlan(StringUtil::Format(query, "small"), "Nested Loop Join");
		test.CheckResult(StringUtil::Format(query, "small"), {10, 45});
		test.CheckPhysicalPlan(StringUtil::Format(query, "person"), "Asof Join");
		test.CheckResult(StringUtil::Format(query, "person"), {100, 4950});
	}
}
