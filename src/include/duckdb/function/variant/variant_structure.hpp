//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/function/variant/variant_structure.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/unique_ptr.hpp"

namespace duckdb {

class ArenaAllocator;
class VariantNode;
struct VariantBuilder;

//! Accumulates the structure of VARIANT values, as returned by variant_group_structure.
//! Merging is commutative and associative, so the result does not depend on the order of the merged values.
class VariantStructure {
public:
	DUCKDB_API VariantStructure();
	DUCKDB_API ~VariantStructure();

public:
	//! Merges the structure of 'value', copying its object keys into 'key_allocator'
	DUCKDB_API void Merge(const VariantNode &value, ArenaAllocator &key_allocator);
	//! Merges another structure, copying its object keys into 'key_allocator'
	DUCKDB_API void Combine(const VariantStructure &other, ArenaAllocator &key_allocator);
	//! Emits the structure as a VARIANT value, at least one value must have been merged
	DUCKDB_API void Emit(VariantBuilder &builder);

private:
	class Impl;
	unique_ptr<Impl> impl;
};

} // namespace duckdb
