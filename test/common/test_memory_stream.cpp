#include "catch.hpp"
#include "duckdb/common/allocator.hpp"
#include "duckdb/common/serializer/memory_stream.hpp"

using namespace duckdb;

namespace {

struct FailingAllocatorData : public PrivateAllocatorData {
	bool fails = false;
	idx_t allocated_size = 0;
};

FailingAllocatorData &GetData(PrivateAllocatorData *data) {
	return *static_cast<FailingAllocatorData *>(data);
}

data_ptr_t FailingAllocate(PrivateAllocatorData *data, idx_t size) {
	GetData(data).allocated_size += size;
	return Allocator::DefaultAllocate(nullptr, size);
}

void FailingFree(PrivateAllocatorData *data, data_ptr_t pointer, idx_t size) {
	GetData(data).allocated_size -= size;
	Allocator::DefaultFree(nullptr, pointer, size);
}

data_ptr_t FailingReallocate(PrivateAllocatorData *data, data_ptr_t pointer, idx_t old_size, idx_t size) {
	if (GetData(data).fails) {
		return nullptr;
	}
	GetData(data).allocated_size += size - old_size;
	return Allocator::DefaultReallocate(nullptr, pointer, old_size, size);
}

} // namespace

TEST_CASE("Test that a MemoryStream keeps its data and capacity when it cannot grow", "[common]") {
	auto private_data = make_uniq<FailingAllocatorData>();
	auto &data = *private_data;
	Allocator allocator(FailingAllocate, FailingFree, FailingReallocate, std::move(private_data));
	const_data_ptr_t text = const_data_ptr_cast("0123456789abcdef");
	for (auto retry : {false, true}) {
		{
			MemoryStream stream(allocator, 8);
			stream.WriteData(text, 8);
			data.fails = true;
			REQUIRE_THROWS_WITH(stream.WriteData(text + 8, 8), Catch::Contains("Failed to re-allocate"));
			data.fails = false;
			REQUIRE(stream.GetCapacity() == 8);
			REQUIRE(stream.GetPosition() == 8);
			if (retry) {
				stream.WriteData(text + 8, 8);
				REQUIRE(stream.GetCapacity() == 16);
				REQUIRE(memcmp(stream.GetData(), text, 16) == 0);
			}
		}
		REQUIRE(data.allocated_size == 0);
	}
}
