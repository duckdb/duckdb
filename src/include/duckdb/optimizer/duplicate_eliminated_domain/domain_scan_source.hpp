//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/optimizer/duplicate_eliminated_domain/domain_scan_source.hpp
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/reference_map.hpp"
#include "duckdb/planner/column_binding_map.hpp"
#include "duckdb/planner/logical_operator.hpp"

namespace duckdb {

class ClientContext;
class DomainAnalysis;
class LogicalComparisonJoin;

struct DomainScanSource {
public:
	//! Borrowed candidate and key position in an immutable CTE definition.
	optional_ptr<const unique_ptr<LogicalOperator>> input;
	idx_t key = 0;

	//! Output rows rank candidates; scan rows price rereading the chosen source.
	double rows = 0;
	double scan_rows = 0;
};

//! Discovers scan-backed supersets within one published, immutable CTE definition.
class DomainScanSourceFinder {
public:
	DomainScanSourceFinder(ClientContext &context, const DomainAnalysis &analysis,
	                       const unique_ptr<LogicalOperator> &definition);

public:
	DomainScanSource Find(idx_t key);

private:
	struct InputKey {
	public:
		InputKey(const unique_ptr<LogicalOperator> &input_p, idx_t key_p) : input(input_p), key(key_p) {
		}

	public:
		//! One output position to trace through the immutable input.
		reference<const unique_ptr<LogicalOperator>> input;
		idx_t key;
	};
	struct EqualitySource {
	public:
		//! Type-preserving mapping to the opposite join child.
		idx_t key;
		LogicalType type;
	};
	struct JoinSources {
	public:
		//! First eligible equality for each direction; direct bindings take precedence.
		column_binding_map_t<EqualitySource> left;
		column_binding_map_t<EqualitySource> right;
	};

	vector<InputKey> GetChildren(const InputKey &input);
	const JoinSources &GetJoinSources(LogicalComparisonJoin &join);
	DomainScanSource GetCandidate(const InputKey &input);

private:
	//! The definition's slots and expressions remain valid until its owner leaves scope.
	ClientContext &context;
	const DomainAnalysis &analysis;
	const unique_ptr<LogicalOperator> &definition;

	//! Positive and negative results are shared by converging key paths.
	reference_map_t<const LogicalOperator, unordered_map<idx_t, DomainScanSource>> results;
	reference_map_t<const LogicalOperator, JoinSources> join_sources;
	reference_map_t<const LogicalOperator, double> scan_rows;
};

} // namespace duckdb
