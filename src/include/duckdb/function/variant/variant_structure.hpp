//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/function/variant/variant_structure.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/optional_ptr.hpp"
#include "duckdb/common/unique_ptr.hpp"

namespace duckdb {

class ArenaAllocator;
class VariantNode;
struct VariantBuilder;

namespace variant_structure {
struct StructureNode;
struct StructureStacks;
} // namespace variant_structure

//! The stacks used by the operations of VariantStructure, which can be reused for any number of structures
class VariantStructureScratch {
public:
	DUCKDB_API VariantStructureScratch();
	DUCKDB_API ~VariantStructureScratch();

private:
	friend class VariantStructure;
	unique_ptr<variant_structure::StructureStacks> stacks;
};

//! Accumulates the structure of VARIANT values, as returned by variant_structure and variant_group_structure.
//! Merging is commutative and associative, so the result does not depend on the order of the merged values.
//! The structure is allocated in an arena, so it needs no destruction: zero-initialized, it is empty.
class VariantStructure {
public:
	//! Whether nothing has been merged
	bool IsEmpty() const {
		return !root;
	}
	//! Merges the structure of 'value'. Object keys are copied into 'allocator' if 'copy_keys' is set, otherwise
	//! they must outlive the structure.
	DUCKDB_API void Merge(const VariantNode &value, ArenaAllocator &allocator, VariantStructureScratch &scratch,
	                      bool copy_keys = true);
	//! Merges another structure, copying its object keys into 'allocator'
	DUCKDB_API void Combine(const VariantStructure &other, ArenaAllocator &allocator, VariantStructureScratch &scratch);
	//! Emits the structure as a VARIANT value, the structure must not be empty
	DUCKDB_API void Emit(VariantBuilder &builder, VariantStructureScratch &scratch) const;

private:
	optional_ptr<variant_structure::StructureNode> root;
};

} // namespace duckdb
