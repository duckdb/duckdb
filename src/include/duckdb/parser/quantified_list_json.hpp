//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/parser/quantified_list_json.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/serializer/serialization_data.hpp"

namespace duckdb {
class QueryNode;

//! The SQL JSON format can annotate a v2.0 ANY subquery with its original list syntax.
struct QuantifiedListJson : public SerializationData::CustomData {
	static void Prepare(QueryNode &query);
	static const char *GetType() {
		return "quantified_list_json";
	}
	static bool Enabled(const SerializationData &data) {
		return data.customs.find(GetType()) != data.customs.end();
	}
};

} // namespace duckdb
