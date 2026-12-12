#include "duckdb/optimizer/map_extract_fusion.hpp"

#include "duckdb/common/types/value_map.hpp"
#include "duckdb/function/builtin_function_lookup.hpp"
#include "duckdb/function/scalar/map_functions.hpp"
#include "duckdb/optimizer/optimizer.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/column_binding_map.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/planner/operator/logical_projection.hpp"

namespace duckdb {

//! The lookups of one map column
struct MapLookups {
	vector<reference<unique_ptr<Expression>>> lookups;
	bool has_unconditional = false;
	vector<Value> keys;
	value_map_t<idx_t> key_index;
	ProjectionIndex column_index;
	LogicalType fused_type;
};

struct MapExtractFusionState {
	//! All maps in the order they first appear in the query. The fused lookup calls
	//! will appear in the same order, which ensures the plan is deterministic.
	vector<MapLookups> maps;
	column_binding_map_t<idx_t> map_index;
	TableIndex projection_index;
	//! The expressions of the new projection
	vector<unique_ptr<Expression>> expressions;
	//! Map of column bindings of the operator's child to their pass-through column in the projection
	column_binding_map_t<ProjectionIndex> column_map;
};

static const Value &GetLookupKey(const Expression &lookup) {
	return lookup.Cast<BoundFunctionExpression>().GetChildren()[1]->Cast<BoundConstantExpression>().GetValue();
}

//! Returns the map column if expr is map_extract_value(column, constant) with a key type we can fuse,
//! otherwise returns null.
static optional_ptr<BoundColumnRefExpression> GetFusibleMapRef(Expression &expr) {
	if (expr.GetExpressionClass() != ExpressionClass::BOUND_FUNCTION) {
		return nullptr;
	}

	auto &func = expr.Cast<BoundFunctionExpression>();
	if (func.Function().GetName() != "map_extract_value" || func.GetChildren().size() != 2) {
		return nullptr;
	}

	auto &map_expr = *func.GetChildren()[0];
	auto &key_expr = *func.GetChildren()[1];

	// we fuse lookups only in maps that are columns in the input, because it's trivial
	// to figure out whether two map references are the same map in that case. arbitrary
	// expressions would need structural comparison and have to consider volatility.
	if (map_expr.GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF ||
	    key_expr.GetExpressionClass() != ExpressionClass::BOUND_CONSTANT) {
		return nullptr;
	}

	auto &map_type = map_expr.GetReturnType();
	if (map_type.id() != LogicalTypeId::MAP) {
		return nullptr;
	}
	auto &key_type = MapType::KeyType(map_type);
	D_ASSERT(key_expr.GetReturnType() == key_type);
	if (!MapExtractValuesFun::SupportsKeyType(key_type) ||
	    key_expr.Cast<BoundConstantExpression>().GetValue().IsNull()) {
		return nullptr;
	}
	return map_expr.Cast<BoundColumnRefExpression>();
}

void MapExtractFusion::VisitOperator(LogicalOperator &op) {
	// We fuse map lookups in the following cases:
	// - simple projections like SELECT m['a'], m['b'] FROM tbl
	// - aggregates like SELECT count(m['a']), max(m['b']) FROM tbl
	// - lookups on struct fields like s.m['a'], s.m['b']
	// - GROUP BY and ORDER BY clauses
	//
	// We _don't_ currently fuse lookups in filters, joins, window expressions, or lambdas.
	switch (op.type) {
	case LogicalOperatorType::LOGICAL_PROJECTION:
	case LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY:
		Fuse(op);
		break;
	default:
		break;
	}
	LogicalOperatorVisitor::VisitOperator(op);
}

//! Finds every fusible lookup in expr and records its slot under its map's MapLookups,
//! so Fuse can replace it in place.
void MapExtractFusion::Collect(unique_ptr<Expression> &expr, MapExtractFusionState &state, bool conditional) {
	auto map_ref = GetFusibleMapRef(*expr);
	if (map_ref) {
		auto entry = state.map_index.emplace(map_ref->Binding(), state.maps.size());
		if (entry.second) {
			state.maps.emplace_back();
		}
		auto &map = state.maps[entry.first->second];
		map.lookups.push_back(expr);
		map.has_unconditional |= !conditional;
		return;
	}
	// like CSE: only the first child of a CASE or conjunction is always evaluated
	auto short_circuits = expr->GetExpressionClass() == ExpressionClass::BOUND_CASE ||
	                      expr->GetExpressionClass() == ExpressionClass::BOUND_CONJUNCTION;
	bool first = true;
	ExpressionIterator::EnumerateChildren(*expr, [&](unique_ptr<Expression> &child) {
		auto child_conditional = conditional || (short_circuits && !first);
		first = false;
		Collect(child, state, child_conditional);
	});
}

//! Rebinds each column ref in expr that reads from the operator's old child to a pass-through column of
//! the new projection, adding that column the first time the binding is seen.
void MapExtractFusion::Redirect(unique_ptr<Expression> &expr, MapExtractFusionState &state) {
	if (expr->GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF) {
		ExpressionIterator::EnumerateChildren(*expr, [&](unique_ptr<Expression> &child) { Redirect(child, state); });
		return;
	}
	auto &colref = expr->Cast<BoundColumnRefExpression>();
	if (colref.Binding().table_index == state.projection_index) {
		// already reads a fused call in the new projection (these are struct_extracts added by Fuse)
		return;
	}
	auto entry = state.column_map.find(colref.Binding());
	ProjectionIndex index;
	if (entry == state.column_map.end()) {
		index = ColumnBinding::PushExpression(state.expressions, colref.Copy());
		state.column_map[colref.Binding()] = index;
	} else {
		index = entry->second;
	}
	expr = colref.WithBinding(ColumnBinding(state.projection_index, index));
}

//! Inserts a projection P between op and its child. P computes one __internal_map_extract_values call per
//! fused map, plus a pass-through column for every other column op reads. P runs over the old child, so its
//! expressions keep their bindings. op's lookups become struct_extracts of P's columns, and its remaining
//! column refs are rebound to P by Redirect()
void MapExtractFusion::Fuse(LogicalOperator &op) {
	D_ASSERT(op.children.size() == 1);
	MapExtractFusionState state;
	LogicalOperatorVisitor::EnumerateExpressions(op,
	                                             [&](unique_ptr<Expression> *child) { Collect(*child, state, false); });
	for (auto &map : state.maps) {
		// conditional lookups (inside a CASE for example) may not need to be evaluated, but fusing
		// them would make them unconditional which can hurt performance. to avoid this, we only fuse
		// conditional lookups if the query has an unconditional lookup in the same map
		if (!map.has_unconditional) {
			continue;
		}
		for (auto &lookup : map.lookups) {
			auto &key = GetLookupKey(*lookup.get());
			if (map.key_index.emplace(key, map.keys.size()).second) {
				map.keys.push_back(key);
			}
		}
		if (map.keys.size() < 2) {
			continue;
		}
		auto &map_ref = map.lookups[0].get()->Cast<BoundFunctionExpression>().GetChildren()[0];
		vector<unique_ptr<Expression>> children;
		children.push_back(map_ref->Copy());
		for (auto &key : map.keys) {
			children.push_back(make_uniq<BoundConstantExpression>(key));
		}
		auto fused = BindBuiltinScalarFunction(optimizer.GetContext(), MapExtractValuesFun::Name, std::move(children));
		map.fused_type = fused->GetReturnType();
		map.column_index = ColumnBinding::PushExpression(state.expressions, std::move(fused));
	}
	if (state.expressions.empty()) {
		return;
	}

	state.projection_index = optimizer.binder.GenerateTableIndex();
	for (auto &map : state.maps) {
		if (!map.column_index.IsValid()) {
			continue;
		}
		for (auto &lookup : map.lookups) {
			auto &expr = lookup.get();
			auto field = NumericCast<int64_t>(map.key_index[GetLookupKey(*expr)] + 1); // struct_extract is 1-based
			vector<unique_ptr<Expression>> children;
			children.push_back(make_uniq<BoundColumnRefExpression>(
			    map.fused_type, ColumnBinding(state.projection_index, map.column_index)));
			children.push_back(make_uniq<BoundConstantExpression>(Value::BIGINT(field)));
			auto alias = expr->GetAlias();
			expr = BindBuiltinScalarFunction(optimizer.GetContext(), "struct_extract", std::move(children));
			expr->SetAlias(alias); // keeps result column names like m['a']
		}
	}
	LogicalOperatorVisitor::EnumerateExpressions(op, [&](unique_ptr<Expression> *child) { Redirect(*child, state); });
	auto projection = make_uniq<LogicalProjection>(state.projection_index, std::move(state.expressions));
	if (op.children[0]->has_estimated_cardinality) {
		projection->SetEstimatedCardinality(op.children[0]->estimated_cardinality);
	}
	projection->children.push_back(std::move(op.children[0]));
	op.children[0] = std::move(projection);
}

} // namespace duckdb
