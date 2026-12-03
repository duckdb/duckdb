//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/optimizer/duplicate_eliminated_domain/domain_statistics.hpp
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/reference_map.hpp"
#include "duckdb/optimizer/relation_statistics/relation_statistics.hpp"

namespace duckdb {

class BaseStatistics;
class ClientContext;
class DomainAnalysis;
class Expression;
class LogicalCTE;
class LogicalCTERef;
class LogicalGet;
class LogicalOperator;
class RelationStatsExtractor;
struct DomainInput;

struct DomainEstimate {
public:
	//! Output estimates and a proven row bound for aggregate statistics callbacks.
	shared_ptr<const RelationStats> stats;
	optional_idx maximum_rows;

	//! Work charged when changing the domain producer or its access path.
	double key_production_work = 0;
	double indexed_scan_work = 0;

	//! Whether evaluating an aggregate over a larger input is nonthrowing.
	bool aggregate_can_expand = false;
};

//! Evaluates requested domain estimates and their dependencies once between invalidations.
class DomainStatistics {
public:
	DomainStatistics(ClientContext &context, const DomainAnalysis &analysis, RelationStatsExtractor &statistics);
	~DomainStatistics();

public:
	void Register(LogicalOperator &op, DomainInput &input, optional_ptr<LogicalCTE> owner);
	const DomainEstimate &Get(const LogicalOperator &op);
	optional_ptr<LogicalOperator> Definition(const LogicalCTERef &reference) const;
	void Invalidate(LogicalOperator &op);

private:
	enum class Evaluation { UNREQUESTED, ACTIVE, COMPLETE };

	struct Entry {
	public:
		Entry(LogicalOperator &op_p, optional_ptr<LogicalCTE> owner_p) : op(op_p), owner(owner_p) {
		}

	public:
		//! The operator and the CTE owner visible when its facts were published.
		reference<LogicalOperator> op;
		optional_ptr<LogicalCTE> owner;

		//! A completed request can have unavailable statistics but valid bounds.
		Evaluation state = Evaluation::UNREQUESTED;
		DomainEstimate estimate;
	};

	optional_ptr<Entry> Dependency(Entry &entry, idx_t index);
	static bool ScanHasIndex(LogicalGet &get);
	void Evaluate(Entry &entry);
	optional<RelationStats> EstimateStats(Entry &entry);

	void CaptureCardinalityBounds(LogicalOperator &op, DomainEstimate &result);
	void CaptureBounds(LogicalOperator &op, DomainEstimate &result);
	unique_ptr<BaseStatistics> ExpressionBounds(const Expression &expression) const;

private:
	//! Estimation uses the same published metadata and semantic helpers as eager analysis.
	ClientContext &context;
	const DomainAnalysis &analysis;
	RelationStatsExtractor &statistics;

	//! Demand state and expression bounds share the analysis invalidation boundary.
	reference_map_t<const LogicalOperator, Entry> entries;
	column_binding_map_t<unique_ptr<BaseStatistics>> value_bounds;
	const DomainEstimate unavailable;
};

} // namespace duckdb
