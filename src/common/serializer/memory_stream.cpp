#include "duckdb/common/serializer/memory_stream.hpp"

#include "duckdb/common/allocator.hpp"

namespace duckdb {

MemoryStream::MemoryStream(Allocator &allocator_p, idx_t capacity) : allocator(&allocator_p), capacity(capacity) {
	D_ASSERT(capacity != 0 && IsPowerOfTwo(capacity));
	data = allocator_p.AllocateData(capacity);
	SetBuffer(data, data + capacity);
}

MemoryStream::MemoryStream(idx_t capacity) : MemoryStream(Allocator::DefaultAllocator(), capacity) {
}

MemoryStream::MemoryStream(data_ptr_t buffer, idx_t capacity) : capacity(capacity), data(buffer) {
	D_ASSERT(buffer || capacity == 0);
	SetBuffer(buffer, buffer ? buffer + capacity : nullptr);
}

MemoryStream::~MemoryStream() {
	if (allocator && data) {
		allocator->FreeData(data, capacity);
	}
}

MemoryStream::MemoryStream(MemoryStream &&other) noexcept {
	// Move the data from the other stream into this stream
	data = other.data;
	capacity = other.capacity;
	allocator = other.allocator;
	SetBuffer(other.buffer_ptr, other.buffer_end);

	// Reset the other stream
	other.data = nullptr;
	other.capacity = 0;
	other.allocator = nullptr;
	other.SetBuffer(nullptr, nullptr);
}

MemoryStream &MemoryStream::operator=(MemoryStream &&other) noexcept {
	if (this != &other) {
		// Free the current data
		if (allocator && data) {
			allocator->FreeData(data, capacity);
		}

		// Move the data from the other stream into this stream
		data = other.data;
		capacity = other.capacity;
		allocator = other.allocator;
		SetBuffer(other.buffer_ptr, other.buffer_end);

		// Reset the other stream
		other.data = nullptr;
		other.capacity = 0;
		other.allocator = nullptr;
		other.SetBuffer(nullptr, nullptr);
	}
	return *this;
}

void MemoryStream::WriteData(const_data_ptr_t source, idx_t write_size) {
	if (write_size == 0) {
		return;
	}
	if (write_size > Available()) {
		GrowCapacity(write_size);
	}
	memcpy(data + GetPosition(), source, write_size);
	buffer_ptr += write_size;
}

void MemoryStream::GrowCapacity(idx_t write_size) {
	const auto position = GetPosition();
	const auto old_capacity = capacity;
	while (write_size > capacity - position) {
		if (allocator) {
			capacity *= 2;
		} else {
			throw SerializationException("Failed to serialize: not enough space in buffer to fulfill write request");
		}
	}
	if (capacity != old_capacity) {
		data = allocator->ReallocateData(data, old_capacity, capacity);
		SetBuffer(data + position, data + capacity);
	}
}

void MemoryStream::ReadData(data_ptr_t destination, idx_t read_size) {
	if (read_size == 0) {
		return;
	}
	if (read_size > Available()) {
		throw SerializationException("Failed to deserialize: not enough data in buffer to fulfill read request");
	}
	memcpy(destination, buffer_ptr, read_size);
	buffer_ptr += read_size;
}

void MemoryStream::Rewind() {
	buffer_ptr = data;
}

void MemoryStream::Release() {
	allocator = nullptr;
}

data_ptr_t MemoryStream::GetData() const {
	return data;
}

idx_t MemoryStream::GetPosition() const {
	return UnsafeNumericCast<idx_t>(buffer_ptr - data);
}

idx_t MemoryStream::GetCapacity() const {
	return capacity;
}

void MemoryStream::SetPosition(idx_t position_p) {
	if (position_p > capacity) {
		throw SerializationException("Failed to set position in MemoryStream: position %llu exceeds capacity %llu",
		                             position_p, capacity);
	}
	buffer_ptr = data ? data + position_p : nullptr;
}

} // namespace duckdb
