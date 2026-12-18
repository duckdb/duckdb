//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/serializer/read_stream.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/main/context.hpp"
#include "duckdb/common/common.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/likely.hpp"
#include "duckdb/common/numeric_utils.hpp"
#include "duckdb/common/vector.hpp"

#include <cstring>
#include <type_traits>

namespace duckdb {

class ReadStream {
public:
	// Reads a set amount of data from the stream into the specified buffer and moves the stream forward accordingly
	virtual void ReadData(data_ptr_t buffer, idx_t read_size) = 0;
	// Variant that attributes the work (e.g. buffer pins) to the given context. Defaults to the plain variant
	virtual void ReadData(Context &context, data_ptr_t buffer, idx_t read_size) {
		ReadData(buffer, read_size);
	}

	//! Fast inline single-byte read from the stream's contiguous buffer, falling back to ReadData
	uint8_t ReadByte() {
		if (DUCKDB_LIKELY(buffer_ptr < buffer_end)) {
			return *buffer_ptr++;
		}
		uint8_t value;
		ReadData(&value, 1);
		return value;
	}

	//! Fast inline read from the stream's contiguous buffer when available, falling back to ReadData
	void ReadBytes(data_ptr_t buffer, idx_t read_size) {
		if (read_size == 0) {
			return;
		}
		if (DUCKDB_LIKELY(Available() >= read_size)) {
			memcpy(buffer, buffer_ptr, read_size);
			buffer_ptr += read_size;
			return;
		}
		ReadData(buffer, read_size);
	}

	//! Returns a pointer to read_size contiguous buffered bytes and advances the stream, or nullptr if unavailable
	const_data_ptr_t TryReadContiguous(idx_t read_size) {
		if (read_size == 0 || DUCKDB_UNLIKELY(Available() < read_size)) {
			return nullptr;
		}
		auto ptr = buffer_ptr;
		buffer_ptr += read_size;
		return ptr;
	}

	// Reads a type from the stream and moves the stream forward sizeof(T) bytes
	// The type must be a standard layout type
	template <class T>
	T Read() {
		T value;
		ReadBytes(data_ptr_cast(&value), sizeof(T));
		return value;
	}

	template <class T>
	T Read(Context &context) {
		static_assert(std::is_standard_layout<T>(), "Read element must be a standard layout data type");
		T value;
		if (DUCKDB_LIKELY(Available() >= sizeof(T))) {
			memcpy(data_ptr_cast(&value), buffer_ptr, sizeof(T));
			buffer_ptr += sizeof(T);
		} else {
			ReadData(context, data_ptr_cast(&value), sizeof(T));
		}
		return value;
	}

	virtual ~ReadStream() {
	}

protected:
	idx_t Available() const {
		D_ASSERT(buffer_ptr <= buffer_end);
		return UnsafeNumericCast<idx_t>(buffer_end - buffer_ptr);
	}

	void SetBuffer(const_data_ptr_t ptr, const_data_ptr_t end) {
		D_ASSERT(ptr <= end);
		buffer_ptr = ptr;
		buffer_end = end;
	}

	const_data_ptr_t buffer_ptr = nullptr;
	const_data_ptr_t buffer_end = nullptr;
};

} // namespace duckdb
