#pragma once

#include "duckdb/common/types/interval.hpp"
#include "duckdb/common/vector/array_vector.hpp"
#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/common/vector/list_vector.hpp"
#include "duckdb/common/vector/struct_vector.hpp"

namespace duckdb {

//! Normalizes the intervals in an owned vector, so that equal intervals have one sort key
inline void NormalizeIntervals(Vector &vec, idx_t count) {
	auto &type = vec.GetType();
	switch (type.id()) {
	case LogicalTypeId::INTERVAL: {
		vec.Flatten();
		auto data = FlatVector::GetDataMutable<interval_t>(vec);
		auto &validity = FlatVector::Validity(vec);
		for (idx_t i = 0; i < count; i++) {
			if (validity.RowIsValid(i)) {
				data[i] = data[i].Normalize();
			}
		}
		break;
	}
	case LogicalTypeId::LIST:
	case LogicalTypeId::MAP:
		NormalizeIntervals(ListVector::GetChildMutable(vec), ListVector::GetListSize(vec));
		break;
	case LogicalTypeId::ARRAY:
		NormalizeIntervals(ArrayVector::GetChildMutable(vec), count * ArrayType::GetSize(type));
		break;
	case LogicalTypeId::STRUCT:
	case LogicalTypeId::TUPLE:
	case LogicalTypeId::UNION: {
		vec.Flatten();
		auto &validity = FlatVector::Validity(vec);
		for (auto &child : StructVector::GetEntries(vec)) {
			// the children of a NULL row hold no value
			child.Flatten();
			FlatVector::ValidityMutable(child).Combine(validity, count);
			NormalizeIntervals(child, count);
		}
		break;
	}
	default:
		break;
	}
}

} // namespace duckdb
