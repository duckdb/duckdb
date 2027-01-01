#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/common/vector/vector_iterator.hpp"
#include "duckdb/common/vector/vector_writer.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/types/null_value.hpp"
#include "duckdb/common/uhugeint.hpp"
#include "duckdb/common/vector_operations/vector_operations.hpp"

namespace duckdb {

namespace {
template <class T>

void CopyToStorageLoop(const Vector &source, data_ptr_t target) {
	auto result_data = (T *)target;
	for (auto entry : source.Values<T>()) {
		if (!entry.IsValid()) {
			result_data[entry.GetIndex()] = NullValue<T>();
		} else {
			result_data[entry.GetIndex()] = entry.GetValue();
		}
	}
}

} // namespace

void VectorOperations::WriteToStorage(const Vector &source, data_ptr_t target) {
	if (source.size() == 0) {
		return;
	}

	switch (source.GetType().InternalType()) {
	case PhysicalType::BOOL:
	case PhysicalType::INT8:
		CopyToStorageLoop<int8_t>(source, target);
		break;
	case PhysicalType::INT16:
		CopyToStorageLoop<int16_t>(source, target);
		break;
	case PhysicalType::INT32:
		CopyToStorageLoop<int32_t>(source, target);
		break;
	case PhysicalType::INT64:
		CopyToStorageLoop<int64_t>(source, target);
		break;
	case PhysicalType::UINT8:
		CopyToStorageLoop<uint8_t>(source, target);
		break;
	case PhysicalType::UINT16:
		CopyToStorageLoop<uint16_t>(source, target);
		break;
	case PhysicalType::UINT32:
		CopyToStorageLoop<uint32_t>(source, target);
		break;
	case PhysicalType::UINT64:
		CopyToStorageLoop<uint64_t>(source, target);
		break;
	case PhysicalType::INT128:
		CopyToStorageLoop<hugeint_t>(source, target);
		break;
	case PhysicalType::UINT128:
		CopyToStorageLoop<uhugeint_t>(source, target);
		break;
	case PhysicalType::FLOAT:
		CopyToStorageLoop<float>(source, target);
		break;
	case PhysicalType::DOUBLE:
		CopyToStorageLoop<double>(source, target);
		break;
	case PhysicalType::INTERVAL:
		CopyToStorageLoop<interval_t>(source, target);
		break;
	default:
		throw NotImplementedException("Unimplemented type for WriteToStorage");
	}
}

} // namespace duckdb
