//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/optimizer/cte_definition_scope.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/helper.hpp"
#include "duckdb/common/optional_ptr.hpp"
#include "duckdb/common/table_index.hpp"
#include "duckdb/common/unordered_map.hpp"

#include <functional>

namespace duckdb {

class LogicalOperator;
class LogicalCTERef;

//! Borrowed CTE definitions. Enclosing scopes and definitions must outlive their consumers.
class CTEDefinitionScope {
public:
	using lookup_t = std::function<optional_ptr<LogicalOperator>(TableIndex)>;
	using reference_lookup_t = std::function<optional_ptr<LogicalOperator>(const LogicalCTERef &)>;

	//! Adapt an existing definition owner at the outermost scope.
	explicit CTEDefinitionScope(lookup_t lookup = {}, reference_lookup_t reference_lookup = {})
	    : lookup(std::move(lookup)), reference_lookup(std::move(reference_lookup)) {
	}
	explicit CTEDefinitionScope(optional_ptr<const CTEDefinitionScope> parent) : parent(parent) {
	}
	CTEDefinitionScope(const CTEDefinitionScope &parent, TableIndex index, LogicalOperator &definition)
	    : parent(parent), index(index), definition(definition) {
	}

public:
	optional_ptr<LogicalOperator> Find(TableIndex index) const {
		return Find(index, nullptr);
	}
	optional_ptr<LogicalOperator> Find(const LogicalCTERef &reference) const;

private:
	optional_ptr<LogicalOperator> Find(TableIndex index, optional_ptr<const LogicalCTERef> reference) const {
		optional_ptr<const CTEDefinitionScope> scope = *this;
		while (scope) {
			if (scope->definition && scope->index == index) {
				return scope->definition;
			}
			if (reference && scope->reference_lookup) {
				// A captured missing definition must not fall back to the current scope.
				return scope->reference_lookup(*reference);
			}
			if (scope->lookup) {
				return scope->lookup(index);
			}
			scope = scope->parent;
		}
		return nullptr;
	}

private:
	optional_ptr<const CTEDefinitionScope> parent;
	TableIndex index;
	optional_ptr<LogicalOperator> definition;
	lookup_t lookup;
	reference_lookup_t reference_lookup;
};

//! A flat lexical overlay shared by iterative property and statistics walks.
class ScopedCTEDefinitions {
public:
	ScopedCTEDefinitions(optional_ptr<const CTEDefinitionScope> &active_scope,
	                     optional_ptr<const CTEDefinitionScope> outer);
	~ScopedCTEDefinitions();
	ScopedCTEDefinitions(const ScopedCTEDefinitions &) = delete;
	ScopedCTEDefinitions &operator=(const ScopedCTEDefinitions &) = delete;

public:
	optional_ptr<LogicalOperator> Push(LogicalOperator &op);
	void Pop(LogicalOperator &op, optional_ptr<LogicalOperator> previous);

private:
	optional_ptr<const CTEDefinitionScope> &active_scope;
	optional_ptr<const CTEDefinitionScope> previous_scope;
	const optional_ptr<const CTEDefinitionScope> outer;
	CTEDefinitionScope scope;
	unordered_map<TableIndex, reference<LogicalOperator>> definitions;
};

} // namespace duckdb
