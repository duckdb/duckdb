//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/function/cast_rules.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/types.hpp"

namespace duckdb {

//! Controls how UNION -> UNION member casts that require explicit casting are scored.
enum class UnionMemberRule : uint8_t {
	//! Reject a UNION -> UNION implicit cast when any shared member cannot be implicitly cast.
	REQUIRE_IMPLICIT,
	//! Ignore shared members that require explicit casting (legacy compatibility for explicit casts).
	IGNORE_EXPLICIT
};

//! Contains a list of rules for casting
class CastRules {
public:
	//! Returns the cost of performing an implicit cost from "from" to "to", or -1 if an implicit cast is not possible
	static int64_t ImplicitCast(const LogicalType &from, const LogicalType &to,
	                            UnionMemberRule union_rule = UnionMemberRule::REQUIRE_IMPLICIT);
};

} // namespace duckdb
