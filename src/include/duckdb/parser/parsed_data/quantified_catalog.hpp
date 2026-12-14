//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/parser/parsed_data/quantified_catalog.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/serializer/binary_deserializer.hpp"
#include "duckdb/common/serializer/binary_serializer.hpp"
#include "duckdb/common/serializer/memory_stream.hpp"

namespace duckdb {

template <class T>
unique_ptr<T> LowerCatalogDefinition(const T &definition, const SerializationOptions &options) {
	MemoryStream stream;
	BinarySerializer::Serialize(definition, stream, options);
	MemoryStream lowered(stream.GetData(), stream.GetPosition());
	return BinaryDeserializer::Deserialize<T>(lowered);
}

} // namespace duckdb
