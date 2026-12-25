#include "test_capi_v2.hpp"

#include "duckdb/main/capi_v2/capi_v2_internal.hpp"

#include <condition_variable>
#include <cstdint>
#include <cstring>
#include <mutex>
#include <thread>
#include <vector>

// ---------------------------------------------------------------------------
// V2 allocator: an extension's allocator, its alloc / alloc_zeroed / dealloc / realloc, and how its memory is
// accounted for in duckdb_extension_memory(), duckdb_memory() and against memory_limit.
// ---------------------------------------------------------------------------

#if defined(__SANITIZE_ADDRESS__)
#define TEST_CAPI_V2_ALLOCATOR_ASAN
#elif defined(__has_feature)
#if __has_feature(address_sanitizer)
#define TEST_CAPI_V2_ALLOCATOR_ASAN
#endif
#endif

static thread_local duckdb_v2_allocator_handle loaded_allocator = nullptr;

extern "C" void capi_v2_allocator_test_init_c_api_v2(duckdb_v2_extension_input *input) {
	duckdb_v2_allocator_create_with_extension(input->extension, &loaded_allocator, input->err);
}

extern "C" void capi_v2_context_allocator_test_init_c_api_v2(duckdb_v2_extension_input *input) {
	duckdb_v2_allocator_create_with_context(input->context, &loaded_allocator, input->err);
}

namespace test_capi_v2 {
namespace {

constexpr const char *EXTENSION_NAME = "capi_v2_allocator_test";
constexpr idx_t MIB = 1 << 20;

constexpr idx_t ALIGNMENTS[] = {1, 2, 4, 8, 16, 32, 64, 128, 4096, 65536};
// Sizes below, at and above the alignments.
constexpr idx_t SIZES[] = {1, 3, 4, 7, 8, 15, 16, 17, 100, 4097, 1 << 20};

// V2 cannot load a static extension, so loading goes through the database behind the instance.
duckdb::DuckDB &Database(duckdb_v2_instance_handle instance) {
	return duckdb::capiv2::Convert(instance)->GetDatabase();
}

duckdb_v2_allocator_handle LoadExtension(const EnvFixture &fx, const char *name = EXTENSION_NAME) {
	loaded_allocator = nullptr;
	Database(fx.instance).LoadStaticCAPIExtensionV2(name, capi_v2_allocator_test_init_c_api_v2);
	REQUIRE(loaded_allocator != nullptr);
	return loaded_allocator;
}

DUCKDB_V2_ERROR RegisterOnLoad(const EnvFixture &fx, const char *name, duckdb_v2_allocator_handle allocator) {
	static thread_local duckdb::optional<DUCKDB_V2_ERROR> result;
	loaded_allocator = allocator;
	result.reset();
	Database(fx.instance).LoadStaticCAPIExtensionV2(name, [](duckdb_v2_extension_input *input) {
		result = duckdb_v2_allocator_register_extension(loaded_allocator, input->extension, nullptr);
	});
	REQUIRE(result.has_value());
	return *result;
}

struct AllocatorFixture : EnvFixture {
	duckdb_v2_allocator_handle allocator = LoadExtension(*this);

	~AllocatorFixture() {
		duckdb_v2_allocator_destroy(&allocator);
	}
};

int64_t QueryBigint(duckdb_v2_connection_handle conn, const std::string &sql) {
	QueryResult result;
	REQUIRE(Query(conn, sql, &result) == DUCKDB_V2_ERROR_NONE);
	auto chunk = StepChunk(result);
	REQUIRE(chunk != nullptr);
	idx_t size = 0;
	duckdb_v2_data_chunk_get_size(chunk, &size, nullptr);
	duckdb_v2_vector_handle vec = nullptr;
	duckdb_v2_data_chunk_get_vector(chunk, 0, &vec, nullptr);
	duckdb_v2_vector_view view {};
	duckdb_v2_vector_get_view(vec, &view, nullptr);
	auto value = static_cast<const int64_t *>(view.data)[SelAt(view.sel, 0)];
	duckdb_v2_data_chunk_destroy(&chunk);
	REQUIRE(size == 1);
	return value;
}

int64_t ExtensionMemory(duckdb_v2_connection_handle conn, const char *name = EXTENSION_NAME) {
	return QueryBigint(conn, std::string("SELECT memory_usage_bytes FROM duckdb_extension_memory() WHERE "
	                                     "extension_name = '") +
	                             name + "'");
}

int64_t ExtensionTagMemory(duckdb_v2_connection_handle conn) {
	return QueryBigint(conn, "SELECT memory_usage_bytes FROM duckdb_memory() WHERE tag = 'EXTENSION'");
}

bool IsAligned(const void *ptr, idx_t align) {
	return reinterpret_cast<uintptr_t>(ptr) % align == 0;
}

void FillPattern(void *ptr, idx_t size) {
	auto bytes = static_cast<uint8_t *>(ptr);
	for (idx_t i = 0; i < size; i++) {
		bytes[i] = static_cast<uint8_t>(i * 31 + 7);
	}
}

bool HasPattern(const void *ptr, idx_t size) {
	auto bytes = static_cast<const uint8_t *>(ptr);
	for (idx_t i = 0; i < size; i++) {
		if (bytes[i] != static_cast<uint8_t>(i * 31 + 7)) {
			return false;
		}
	}
	return true;
}

bool IsZeroed(const void *ptr, idx_t size) {
	auto bytes = static_cast<const uint8_t *>(ptr);
	for (idx_t i = 0; i < size; i++) {
		if (bytes[i] != 0) {
			return false;
		}
	}
	return true;
}

DUCKDB_V2_ERROR ErrorCode(duckdb_v2_error_info_handle err) {
	auto code = static_cast<DUCKDB_V2_ERROR>(DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_error_info_get_code(err, &code) == DUCKDB_V2_ERROR_NONE);
	return code;
}

} // namespace

//----------------------------------------------------------------------------------------------------------------------
// Allocator handles
//----------------------------------------------------------------------------------------------------------------------

TEST_CASE("V2: allocator creation and destruction handle null arguments", "[capi_v2][allocator]") {
	duckdb_v2_allocator_handle allocator = reinterpret_cast<duckdb_v2_allocator_handle>(0x1);
	SECTION("extension") {
		REQUIRE(duckdb_v2_allocator_create_with_extension(nullptr, nullptr, nullptr) == DUCKDB_V2_ERROR_INPUT_INVALID);
		REQUIRE(duckdb_v2_allocator_create_with_extension(nullptr, &allocator, nullptr) == DUCKDB_V2_ERROR_NONE);
		REQUIRE(allocator != nullptr);
		REQUIRE(duckdb_v2_allocator_register_extension(allocator, nullptr, nullptr) == DUCKDB_V2_ERROR_INPUT_INVALID);
		REQUIRE(duckdb_v2_allocator_destroy(&allocator) == DUCKDB_V2_ERROR_NONE);
	}
	SECTION("connection") {
		REQUIRE(duckdb_v2_allocator_create_with_connection(nullptr, &allocator, nullptr) ==
		        DUCKDB_V2_ERROR_INPUT_INVALID);
		REQUIRE(duckdb_v2_allocator_create_with_connection(nullptr, nullptr, nullptr) == DUCKDB_V2_ERROR_INPUT_INVALID);
	}
	SECTION("context") {
		REQUIRE(duckdb_v2_allocator_create_with_context(nullptr, &allocator, nullptr) == DUCKDB_V2_ERROR_INPUT_INVALID);
		REQUIRE(duckdb_v2_allocator_create_with_context(nullptr, nullptr, nullptr) == DUCKDB_V2_ERROR_INPUT_INVALID);
	}
	REQUIRE(allocator == nullptr);
	REQUIRE(duckdb_v2_allocator_destroy(&allocator) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_allocator_destroy(nullptr) == DUCKDB_V2_ERROR_NONE);
}

//----------------------------------------------------------------------------------------------------------------------
// alloc / alloc_zeroed / dealloc / realloc
//----------------------------------------------------------------------------------------------------------------------

TEST_CASE("V2: alloc and dealloc honor size and alignment", "[capi_v2][allocator]") {
	AllocatorFixture fx;
	for (auto align : ALIGNMENTS) {
		for (auto size : SIZES) {
			void *ptr = nullptr;
			REQUIRE(duckdb_v2_allocator_alloc(fx.allocator, size, align, &ptr, nullptr) == DUCKDB_V2_ERROR_NONE);
			REQUIRE(ptr != nullptr);
			REQUIRE(IsAligned(ptr, align));
			FillPattern(ptr, size);
			REQUIRE(HasPattern(ptr, size));
			REQUIRE(duckdb_v2_allocator_dealloc(fx.allocator, ptr, size, align, nullptr) == DUCKDB_V2_ERROR_NONE);
		}
	}
}

TEST_CASE("V2: alloc_zeroed returns zeroed memory", "[capi_v2][allocator]") {
	AllocatorFixture fx;
	for (auto align : ALIGNMENTS) {
		for (auto size : SIZES) {
			// Dirty and release a block of the same layout first, so a recycled block is not zero by chance.
			void *dirty = nullptr;
			REQUIRE(duckdb_v2_allocator_alloc(fx.allocator, size, align, &dirty, nullptr) == DUCKDB_V2_ERROR_NONE);
			memset(dirty, 0xAB, size);
			REQUIRE(duckdb_v2_allocator_dealloc(fx.allocator, dirty, size, align, nullptr) == DUCKDB_V2_ERROR_NONE);

			void *ptr = nullptr;
			REQUIRE(duckdb_v2_allocator_alloc_zeroed(fx.allocator, size, align, &ptr, nullptr) == DUCKDB_V2_ERROR_NONE);
			REQUIRE(ptr != nullptr);
			REQUIRE(IsAligned(ptr, align));
			REQUIRE(IsZeroed(ptr, size));
			REQUIRE(duckdb_v2_allocator_dealloc(fx.allocator, ptr, size, align, nullptr) == DUCKDB_V2_ERROR_NONE);
		}
	}
}

TEST_CASE("V2: zero-sized allocations are NULL", "[capi_v2][allocator]") {
	AllocatorFixture fx;
	void *ptr = reinterpret_cast<void *>(0x1);
	REQUIRE(duckdb_v2_allocator_alloc(fx.allocator, 0, 8, &ptr, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(ptr == nullptr);

	ptr = reinterpret_cast<void *>(0x1);
	REQUIRE(duckdb_v2_allocator_alloc_zeroed(fx.allocator, 0, 4096, &ptr, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(ptr == nullptr);

	REQUIRE(duckdb_v2_allocator_dealloc(fx.allocator, nullptr, 0, 8, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_allocator_dealloc(fx.allocator, nullptr, 16, 4096, nullptr) == DUCKDB_V2_ERROR_NONE);
}

TEST_CASE("V2: allocator rejects invalid alignments", "[capi_v2][allocator]") {
	AllocatorFixture fx;
	for (idx_t align : {idx_t(0), idx_t(3), idx_t(24), idx_t(1000)}) {
		void *ptr = reinterpret_cast<void *>(0x1);
		duckdb_v2_error_info_handle err = nullptr;
		REQUIRE(duckdb_v2_allocator_alloc(fx.allocator, 16, align, &ptr, &err) == DUCKDB_V2_ERROR_INPUT_INVALID);
		REQUIRE(ptr == nullptr);
		REQUIRE(err != nullptr);
		REQUIRE(ErrorCode(err) == DUCKDB_V2_ERROR_INPUT_INVALID);
		duckdb_v2_error_info_destroy(&err);

		ptr = reinterpret_cast<void *>(0x1);
		REQUIRE(duckdb_v2_allocator_alloc_zeroed(fx.allocator, 16, align, &ptr, nullptr) ==
		        DUCKDB_V2_ERROR_INPUT_INVALID);
		REQUIRE(ptr == nullptr);

		REQUIRE(duckdb_v2_allocator_dealloc(fx.allocator, nullptr, 16, align, &err) == DUCKDB_V2_ERROR_INPUT_INVALID);
		REQUIRE(err != nullptr);
		REQUIRE(ErrorCode(err) == DUCKDB_V2_ERROR_INPUT_INVALID);
		duckdb_v2_error_info_destroy(&err);
	}

	// realloc leaves the original allocation untouched on a bad alignment.
	void *ptr = nullptr;
	REQUIRE(duckdb_v2_allocator_alloc(fx.allocator, 16, 8, &ptr, nullptr) == DUCKDB_V2_ERROR_NONE);
	FillPattern(ptr, 16);
	void *out = reinterpret_cast<void *>(0x1);
	REQUIRE(duckdb_v2_allocator_realloc(fx.allocator, ptr, 16, 3, 32, &out, nullptr) == DUCKDB_V2_ERROR_INPUT_INVALID);
	REQUIRE(out == nullptr);
	REQUIRE(HasPattern(ptr, 16));
	REQUIRE(duckdb_v2_allocator_dealloc(fx.allocator, ptr, 16, 8, nullptr) == DUCKDB_V2_ERROR_NONE);
}

TEST_CASE("V2: allocator null args", "[capi_v2][allocator]") {
	AllocatorFixture fx;
	void *ptr = reinterpret_cast<void *>(0x1);
	REQUIRE(duckdb_v2_allocator_alloc(nullptr, 16, 8, &ptr, nullptr) == DUCKDB_V2_ERROR_INPUT_INVALID);
	REQUIRE(ptr == nullptr);
	ptr = reinterpret_cast<void *>(0x1);
	REQUIRE(duckdb_v2_allocator_alloc_zeroed(nullptr, 16, 8, &ptr, nullptr) == DUCKDB_V2_ERROR_INPUT_INVALID);
	REQUIRE(ptr == nullptr);
	ptr = reinterpret_cast<void *>(0x1);
	REQUIRE(duckdb_v2_allocator_realloc(nullptr, nullptr, 0, 8, 16, &ptr, nullptr) == DUCKDB_V2_ERROR_INPUT_INVALID);
	REQUIRE(ptr == nullptr);
	REQUIRE(duckdb_v2_allocator_dealloc(nullptr, nullptr, 16, 8, nullptr) == DUCKDB_V2_ERROR_INPUT_INVALID);
	duckdb_v2_error_info_handle err = nullptr;
	REQUIRE(duckdb_v2_allocator_dealloc(nullptr, nullptr, 16, 8, &err) == DUCKDB_V2_ERROR_INPUT_INVALID);
	REQUIRE(err != nullptr);
	duckdb_v2_error_info_destroy(&err);

	REQUIRE(duckdb_v2_allocator_alloc(fx.allocator, 16, 8, nullptr, nullptr) == DUCKDB_V2_ERROR_INPUT_INVALID);
	REQUIRE(duckdb_v2_allocator_alloc_zeroed(fx.allocator, 16, 8, nullptr, nullptr) == DUCKDB_V2_ERROR_INPUT_INVALID);
	REQUIRE(duckdb_v2_allocator_realloc(fx.allocator, nullptr, 0, 8, 16, nullptr, nullptr) ==
	        DUCKDB_V2_ERROR_INPUT_INVALID);
}

TEST_CASE("V2: realloc preserves contents and alignment", "[capi_v2][allocator]") {
	AllocatorFixture fx;
	for (auto align : ALIGNMENTS) {
		for (auto old_size : SIZES) {
			for (auto new_size : SIZES) {
				void *ptr = nullptr;
				REQUIRE(duckdb_v2_allocator_alloc(fx.allocator, old_size, align, &ptr, nullptr) ==
				        DUCKDB_V2_ERROR_NONE);
				FillPattern(ptr, old_size);

				void *resized = nullptr;
				REQUIRE(duckdb_v2_allocator_realloc(fx.allocator, ptr, old_size, align, new_size, &resized, nullptr) ==
				        DUCKDB_V2_ERROR_NONE);
				REQUIRE(resized != nullptr);
				REQUIRE(IsAligned(resized, align));
				REQUIRE(HasPattern(resized, old_size < new_size ? old_size : new_size));
				// The whole new range is writable.
				memset(resized, 0xCD, new_size);
				REQUIRE(duckdb_v2_allocator_dealloc(fx.allocator, resized, new_size, align, nullptr) ==
				        DUCKDB_V2_ERROR_NONE);
			}
		}
	}
}

TEST_CASE("V2: realloc from and to zero size", "[capi_v2][allocator]") {
	AllocatorFixture fx;
	for (auto align : ALIGNMENTS) {
		// A NULL pointer with size 0 allocates.
		void *ptr = nullptr;
		REQUIRE(duckdb_v2_allocator_realloc(fx.allocator, nullptr, 0, align, 100, &ptr, nullptr) ==
		        DUCKDB_V2_ERROR_NONE);
		REQUIRE(ptr != nullptr);
		REQUIRE(IsAligned(ptr, align));
		FillPattern(ptr, 100);

		// A new size of 0 releases.
		void *out = reinterpret_cast<void *>(0x1);
		REQUIRE(duckdb_v2_allocator_realloc(fx.allocator, ptr, 100, align, 0, &out, nullptr) == DUCKDB_V2_ERROR_NONE);
		REQUIRE(out == nullptr);

		out = reinterpret_cast<void *>(0x1);
		REQUIRE(duckdb_v2_allocator_realloc(fx.allocator, nullptr, 0, align, 0, &out, nullptr) == DUCKDB_V2_ERROR_NONE);
		REQUIRE(out == nullptr);
	}
}

TEST_CASE("V2: realloc rejects a mismatched pointer and size", "[capi_v2][allocator]") {
	AllocatorFixture fx;
	void *out = reinterpret_cast<void *>(0x1);
	duckdb_v2_error_info_handle err = nullptr;
	REQUIRE(duckdb_v2_allocator_realloc(fx.allocator, nullptr, 16, 8, 32, &out, &err) == DUCKDB_V2_ERROR_INPUT_INVALID);
	REQUIRE(out == nullptr);
	REQUIRE(err != nullptr);
	duckdb_v2_error_info_destroy(&err);

	void *ptr = nullptr;
	REQUIRE(duckdb_v2_allocator_alloc(fx.allocator, 16, 8, &ptr, nullptr) == DUCKDB_V2_ERROR_NONE);
	FillPattern(ptr, 16);
	out = reinterpret_cast<void *>(0x1);
	REQUIRE(duckdb_v2_allocator_realloc(fx.allocator, ptr, 0, 8, 32, &out, nullptr) == DUCKDB_V2_ERROR_INPUT_INVALID);
	REQUIRE(out == nullptr);
	REQUIRE(HasPattern(ptr, 16));
	REQUIRE(duckdb_v2_allocator_dealloc(fx.allocator, ptr, 16, 8, nullptr) == DUCKDB_V2_ERROR_NONE);
}

// ASan aborts on oversized requests instead of letting them fail. Process-global allocators call jemalloc directly,
// which ASan does not intercept.
#if !defined(TEST_CAPI_V2_ALLOCATOR_ASAN) || defined(DUCKDB_ENABLE_JEMALLOC)
TEST_CASE("V2: allocator reports out of memory", "[capi_v2][allocator]") {
	AllocatorFixture fx;
	for (idx_t huge_size : {idx_t(1) << 47, idx_t(1) << 62, ~idx_t(0)}) {
		for (idx_t align : {idx_t(8), idx_t(4096), idx_t(1) << 63}) {
			void *ptr = reinterpret_cast<void *>(0x1);
			duckdb_v2_error_info_handle err = nullptr;
			REQUIRE(duckdb_v2_allocator_alloc(fx.allocator, huge_size, align, &ptr, &err) ==
			        DUCKDB_V2_ERROR_RESOURCE_OUT_OF_MEMORY);
			REQUIRE(ptr == nullptr);
			REQUIRE(err != nullptr);
			REQUIRE(ErrorCode(err) == DUCKDB_V2_ERROR_RESOURCE_OUT_OF_MEMORY);
			duckdb_v2_error_info_destroy(&err);

			ptr = reinterpret_cast<void *>(0x1);
			REQUIRE(duckdb_v2_allocator_alloc_zeroed(fx.allocator, huge_size, align, &ptr, nullptr) ==
			        DUCKDB_V2_ERROR_RESOURCE_OUT_OF_MEMORY);
			REQUIRE(ptr == nullptr);
		}

		// A failed realloc keeps the original allocation.
		for (idx_t align : {idx_t(8), idx_t(4096)}) {
			void *original = nullptr;
			REQUIRE(duckdb_v2_allocator_alloc(fx.allocator, 64, align, &original, nullptr) == DUCKDB_V2_ERROR_NONE);
			FillPattern(original, 64);
			void *out = reinterpret_cast<void *>(0x1);
			REQUIRE(duckdb_v2_allocator_realloc(fx.allocator, original, 64, align, huge_size, &out, nullptr) ==
			        DUCKDB_V2_ERROR_RESOURCE_OUT_OF_MEMORY);
			REQUIRE(out == nullptr);
			REQUIRE(HasPattern(original, 64));
			REQUIRE(duckdb_v2_allocator_dealloc(fx.allocator, original, 64, align, nullptr) == DUCKDB_V2_ERROR_NONE);
		}
	}
}
#endif

//----------------------------------------------------------------------------------------------------------------------
// Raw functions
//----------------------------------------------------------------------------------------------------------------------

duckdb_v2_allocator_raw_functions GetRawFunctions(duckdb_v2_allocator_handle allocator) {
	duckdb_v2_allocator_raw_functions raw;
	REQUIRE(duckdb_v2_allocator_get_raw_functions(allocator, &raw, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(raw.alloc);
	REQUIRE(raw.alloc_zeroed);
	REQUIRE(raw.dealloc);
	REQUIRE(raw.realloc);
	return raw;
}

TEST_CASE("V2: raw allocator functions honor size, alignment and zeroing", "[capi_v2][allocator]") {
	AllocatorFixture fx;
	auto raw = GetRawFunctions(fx.allocator);
	auto baseline = ExtensionMemory(fx.conn);
	for (auto align : ALIGNMENTS) {
		for (auto size : SIZES) {
			auto ptr = raw.alloc(raw.state, size, align);
			REQUIRE(ptr != nullptr);
			REQUIRE(IsAligned(ptr, align));
			FillPattern(ptr, size);

			auto grown = raw.realloc(raw.state, ptr, size, align, size * 3);
			REQUIRE(grown != nullptr);
			REQUIRE(IsAligned(grown, align));
			REQUIRE(HasPattern(grown, size));
			auto shrunk = raw.realloc(raw.state, grown, size * 3, align, size);
			REQUIRE(shrunk != nullptr);
			REQUIRE(HasPattern(shrunk, size));
			raw.dealloc(raw.state, shrunk, size, align);

			auto zeroed = static_cast<uint8_t *>(raw.alloc_zeroed(raw.state, size, align));
			REQUIRE(zeroed != nullptr);
			REQUIRE(IsAligned(zeroed, align));
			bool all_zero = true;
			for (idx_t i = 0; i < size; i++) {
				all_zero = all_zero && zeroed[i] == 0;
			}
			REQUIRE(all_zero);
			raw.dealloc(raw.state, zeroed, size, align);
		}
	}
	REQUIRE(ExtensionMemory(fx.conn) == baseline);

	// Memory moves freely between the raw functions and the checked API.
	void *ptr = raw.alloc(raw.state, MIB, 8);
	REQUIRE(ExtensionMemory(fx.conn) == baseline + int64_t(MIB));
	void *out = nullptr;
	REQUIRE(duckdb_v2_allocator_realloc(fx.allocator, ptr, MIB, 8, 2 * MIB, &out, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(ExtensionMemory(fx.conn) == baseline + int64_t(2 * MIB));
	raw.dealloc(raw.state, out, 2 * MIB, 8);
	REQUIRE(ExtensionMemory(fx.conn) == baseline);
}

#if !defined(TEST_CAPI_V2_ALLOCATOR_ASAN) || defined(DUCKDB_ENABLE_JEMALLOC)
TEST_CASE("V2: raw allocator functions report out of memory as NULL", "[capi_v2][allocator]") {
	AllocatorFixture fx;
	auto raw = GetRawFunctions(fx.allocator);
	auto baseline = ExtensionMemory(fx.conn);
	for (idx_t huge_size : {idx_t(1) << 47, idx_t(1) << 62, ~idx_t(0)}) {
		for (idx_t align : {idx_t(8), idx_t(4096)}) {
			REQUIRE(raw.alloc(raw.state, huge_size, align) == nullptr);
			REQUIRE(raw.alloc_zeroed(raw.state, huge_size, align) == nullptr);
			auto original = raw.alloc(raw.state, 64, align);
			FillPattern(original, 64);
			REQUIRE(raw.realloc(raw.state, original, 64, align, huge_size) == nullptr);
			REQUIRE(HasPattern(original, 64));
			raw.dealloc(raw.state, original, 64, align);
		}
	}
	REQUIRE(ExtensionMemory(fx.conn) == baseline);
}
#endif

TEST_CASE("V2: raw functions of a database allocator respect its memory limit", "[capi_v2][allocator]") {
	EnvFixture fx;
	ExecSQL(fx.conn, "SET memory_limit='16MiB'");
	duckdb_v2_allocator_handle allocator = nullptr;
	REQUIRE(duckdb_v2_allocator_create_with_connection(fx.conn, &allocator, nullptr) == DUCKDB_V2_ERROR_NONE);
	auto raw = GetRawFunctions(allocator);
	auto baseline = ExtensionTagMemory(fx.conn);
	REQUIRE(raw.alloc(raw.state, 32 * MIB, 8) == nullptr);
	auto ptr = raw.alloc(raw.state, MIB, 8);
	REQUIRE(ptr != nullptr);
	FillPattern(ptr, MIB);
	REQUIRE(ExtensionTagMemory(fx.conn) == baseline + int64_t(MIB));
	REQUIRE(raw.realloc(raw.state, ptr, MIB, 8, 32 * MIB) == nullptr);
	REQUIRE(HasPattern(ptr, MIB));
	raw.dealloc(raw.state, ptr, MIB, 8);
	REQUIRE(ExtensionTagMemory(fx.conn) == baseline);
	REQUIRE(duckdb_v2_allocator_destroy(&allocator) == DUCKDB_V2_ERROR_NONE);
}

TEST_CASE("V2: allocator_get_raw_functions null args", "[capi_v2][allocator]") {
	AllocatorFixture fx;
	duckdb_v2_allocator_raw_functions raw;
	REQUIRE(duckdb_v2_allocator_get_raw_functions(fx.allocator, nullptr, nullptr) == DUCKDB_V2_ERROR_INPUT_INVALID);
	memset(&raw, 0xff, sizeof(raw));
	REQUIRE(duckdb_v2_allocator_get_raw_functions(nullptr, &raw, nullptr) == DUCKDB_V2_ERROR_INPUT_INVALID);
	REQUIRE(raw.state == nullptr);
	REQUIRE(raw.alloc == nullptr);
	REQUIRE(raw.realloc == nullptr);
}

//----------------------------------------------------------------------------------------------------------------------
// Accounting
//----------------------------------------------------------------------------------------------------------------------

TEST_CASE("V2: allocator memory shows in duckdb_extension_memory()", "[capi_v2][allocator]") {
	AllocatorFixture fx;
	// The counter is process-wide, so measure against what it holds already.
	auto baseline = ExtensionMemory(fx.conn);

	void *plain = nullptr;
	REQUIRE(duckdb_v2_allocator_alloc(fx.allocator, 3 * MIB, 8, &plain, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(ExtensionMemory(fx.conn) == baseline + int64_t(3 * MIB));

	// jemalloc aligns blocks itself; other allocators pad over-aligned blocks by their alignment.
#ifdef DUCKDB_ENABLE_JEMALLOC
	constexpr int64_t padding = 0;
#else
	constexpr int64_t padding = 4096;
#endif
	void *aligned = nullptr;
	REQUIRE(duckdb_v2_allocator_alloc(fx.allocator, MIB, 4096, &aligned, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(ExtensionMemory(fx.conn) == baseline + int64_t(4 * MIB) + padding);

	// Small requests are rounded up to their alignment.
	void *small = nullptr;
	REQUIRE(duckdb_v2_allocator_alloc(fx.allocator, 1, 8, &small, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(ExtensionMemory(fx.conn) == baseline + int64_t(4 * MIB + 8) + padding);

	void *resized = nullptr;
	REQUIRE(duckdb_v2_allocator_realloc(fx.allocator, plain, 3 * MIB, 8, MIB, &resized, nullptr) ==
	        DUCKDB_V2_ERROR_NONE);
	REQUIRE(ExtensionMemory(fx.conn) == baseline + int64_t(2 * MIB + 8) + padding);

	REQUIRE(duckdb_v2_allocator_dealloc(fx.allocator, resized, MIB, 8, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_allocator_dealloc(fx.allocator, aligned, MIB, 4096, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_allocator_dealloc(fx.allocator, small, 1, 8, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(ExtensionMemory(fx.conn) == baseline);
}

TEST_CASE("V2: duckdb_extension_memory() lists only extensions loaded in the database", "[capi_v2][allocator]") {
	EnvFixture fx;
	REQUIRE(QueryBigint(fx.conn, "SELECT count(*) FROM duckdb_extension_memory()") == 0);
	auto allocator = LoadExtension(fx);
	REQUIRE(
	    QueryBigint(fx.conn, std::string("SELECT count(*) FROM duckdb_extension_memory() WHERE extension_name = '") +
	                             EXTENSION_NAME + "'") == 1);
	REQUIRE(duckdb_v2_allocator_destroy(&allocator) == DUCKDB_V2_ERROR_NONE);
}

TEST_CASE("V2: extension allocators share a counter, not a database lifetime or budget", "[capi_v2][allocator]") {
	duckdb_v2_allocator_handle allocator;
	duckdb::weak_ptr<duckdb::DatabaseInstance> lifetime;
	void *ptr = nullptr;
	{
		EnvFixture fx;
		ExecSQL(fx.conn, "SET memory_limit='16MiB'");
		lifetime = Database(fx.instance).instance;
		allocator = LoadExtension(fx);
		auto baseline = ExtensionMemory(fx.conn);
		auto db_baseline = ExtensionTagMemory(fx.conn);
		REQUIRE(duckdb_v2_allocator_alloc(allocator, 32 * MIB, 8, &ptr, nullptr) == DUCKDB_V2_ERROR_NONE);
		AllocatorFixture second;
		REQUIRE(ExtensionMemory(second.conn) == baseline + int64_t(32 * MIB));
		REQUIRE(ExtensionTagMemory(second.conn) == 0);
		REQUIRE(duckdb_v2_allocator_destroy(&second.allocator) == DUCKDB_V2_ERROR_NONE);
		REQUIRE(second.allocator == nullptr);
		REQUIRE(ExtensionMemory(fx.conn) == baseline + int64_t(32 * MIB));
		REQUIRE(ExtensionTagMemory(fx.conn) == db_baseline);
	}
	REQUIRE(lifetime.expired());
	void *resized = nullptr;
	REQUIRE(duckdb_v2_allocator_realloc(allocator, ptr, 32 * MIB, 8, MIB, &resized, nullptr) == DUCKDB_V2_ERROR_NONE);
	DUCKDB_V2_ERROR rc;
	std::thread worker([&] { rc = duckdb_v2_allocator_dealloc(allocator, resized, MIB, 8, nullptr); });
	worker.join();
	REQUIRE(rc == DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_allocator_destroy(&allocator) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(allocator == nullptr);
}

TEST_CASE("V2: the extension counter stays exact across threads", "[capi_v2][allocator]") {
	AllocatorFixture fx;
	auto baseline = ExtensionMemory(fx.conn);
	// More threads than the counter has per-thread slots, all alive at once, so some share the overflow counter.
	constexpr idx_t THREAD_COUNT = 300;
	constexpr idx_t BLOCK_SIZE = 4096;
	std::vector<void *> blocks(THREAD_COUNT, nullptr);
	std::mutex lock;
	std::condition_variable all_allocated;
	idx_t allocated = 0;
	std::vector<std::thread> threads;
	for (idx_t i = 0; i < THREAD_COUNT; i++) {
		threads.emplace_back([&, i] {
			duckdb_v2_allocator_alloc(fx.allocator, BLOCK_SIZE, 8, &blocks[i], nullptr);
			std::unique_lock<std::mutex> guard(lock);
			allocated++;
			all_allocated.notify_all();
			all_allocated.wait(guard, [&] { return allocated == THREAD_COUNT; });
		});
	}
	for (auto &thread : threads) {
		thread.join();
	}
	for (auto block : blocks) {
		REQUIRE(block != nullptr);
	}
	REQUIRE(ExtensionMemory(fx.conn) == baseline + int64_t(THREAD_COUNT * BLOCK_SIZE));

	// Freed on another thread than the one that allocated them, while new threads reuse the slots of exited ones.
	threads.clear();
	for (idx_t i = 0; i < THREAD_COUNT; i++) {
		threads.emplace_back([&, i] {
			void *scratch = nullptr;
			duckdb_v2_allocator_alloc(fx.allocator, 100, 8, &scratch, nullptr);
			duckdb_v2_allocator_dealloc(fx.allocator, blocks[(i + 1) % THREAD_COUNT], BLOCK_SIZE, 8, nullptr);
			duckdb_v2_allocator_dealloc(fx.allocator, scratch, 100, 8, nullptr);
		});
	}
	for (auto &thread : threads) {
		thread.join();
	}
	REQUIRE(ExtensionMemory(fx.conn) == baseline);
}

namespace {

constexpr idx_t EXIT_BLOCK_SIZE = 4096;

//! Frees its block when its thread exits.
struct ExitBlock {
	duckdb_v2_allocator_handle allocator = nullptr;
	void *block = nullptr;

	~ExitBlock() {
		duckdb_v2_allocator_dealloc(allocator, block, EXIT_BLOCK_SIZE, 8, nullptr);
	}
};

void AllocateUntilThreadExit(duckdb_v2_allocator_handle allocator) {
	// Constructed before the thread's first allocation, so it is destroyed after the allocator released its slot.
	static thread_local ExitBlock exit_block;
	exit_block.allocator = allocator;
	duckdb_v2_allocator_alloc(allocator, EXIT_BLOCK_SIZE, 8, &exit_block.block, nullptr);
}

} // namespace

TEST_CASE("V2: the extension counter stays exact for frees after a thread released its slot", "[capi_v2][allocator]") {
	AllocatorFixture fx;
	// A live block keeps the usage above zero, so its clamp at zero cannot hide a block subtracted twice.
	void *live = nullptr;
	REQUIRE(duckdb_v2_allocator_alloc(fx.allocator, MIB, 8, &live, nullptr) == DUCKDB_V2_ERROR_NONE);
	auto baseline = ExtensionMemory(fx.conn);
	constexpr idx_t ROUNDS = 20;
	constexpr idx_t THREAD_COUNT = 64;
	for (idx_t round = 0; round < ROUNDS; round++) {
		std::vector<std::thread> threads;
		for (idx_t i = 0; i < THREAD_COUNT; i++) {
			threads.emplace_back([&] { AllocateUntilThreadExit(fx.allocator); });
			// Takes over the slots of exiting threads.
			threads.emplace_back([&] {
				void *scratch = nullptr;
				duckdb_v2_allocator_alloc(fx.allocator, 100, 8, &scratch, nullptr);
				duckdb_v2_allocator_dealloc(fx.allocator, scratch, 100, 8, nullptr);
			});
		}
		for (auto &thread : threads) {
			thread.join();
		}
		REQUIRE(ExtensionMemory(fx.conn) == baseline);
	}
	REQUIRE(duckdb_v2_allocator_dealloc(fx.allocator, live, MIB, 8, nullptr) == DUCKDB_V2_ERROR_NONE);
}

TEST_CASE("V2: a static extension can attribute an existing allocator during load", "[capi_v2][allocator]") {
	duckdb_v2_allocator_handle early = nullptr;
	REQUIRE(duckdb_v2_allocator_create_with_extension(nullptr, &early, nullptr) == DUCKDB_V2_ERROR_NONE);
	void *ptr = nullptr;
	REQUIRE(duckdb_v2_allocator_alloc(early, 128, 8, &ptr, nullptr) == DUCKDB_V2_ERROR_NONE);
	FillPattern(ptr, 128);

	duckdb_v2_allocator_handle other = nullptr;
	REQUIRE(duckdb_v2_allocator_create_with_extension(nullptr, &other, nullptr) == DUCKDB_V2_ERROR_NONE);
	void *other_ptr = nullptr;
	REQUIRE(duckdb_v2_allocator_alloc(other, 64, 8, &other_ptr, nullptr) == DUCKDB_V2_ERROR_NONE);

	const char *name = "capi_v2_allocator_late_registration";
	EnvFixture first;
	REQUIRE(RegisterOnLoad(first, name, other) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(ExtensionMemory(first.conn, name) == 64);
	{
		EnvFixture second;
		REQUIRE(RegisterOnLoad(second, name, early) == DUCKDB_V2_ERROR_NONE);
		REQUIRE(ExtensionMemory(second.conn, name) == 192);
	}
	{
		EnvFixture third;
		REQUIRE(RegisterOnLoad(third, name, early) == DUCKDB_V2_ERROR_NONE);
		REQUIRE(RegisterOnLoad(third, "capi_v2_allocator_wrong_extension", early) == DUCKDB_V2_ERROR_INPUT_INVALID);
	}
	REQUIRE(ExtensionMemory(first.conn, name) == 192);
	void *resized = nullptr;
	REQUIRE(duckdb_v2_allocator_realloc(early, ptr, 128, 8, 256, &resized, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(HasPattern(resized, 128));
	REQUIRE(ExtensionMemory(first.conn, name) == 320);
	REQUIRE(duckdb_v2_allocator_dealloc(early, resized, 256, 8, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_allocator_destroy(&early) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(ExtensionMemory(first.conn, name) == 64);
	REQUIRE(duckdb_v2_allocator_dealloc(other, other_ptr, 64, 8, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_allocator_destroy(&other) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(ExtensionMemory(first.conn, name) == 0);
}

TEST_CASE("V2: different extensions have independent counters", "[capi_v2][allocator]") {
	AllocatorFixture fx;
	const char *other_name = "capi_v2_other_allocator_test";
	auto other = LoadExtension(fx, other_name);
	auto baseline = ExtensionMemory(fx.conn);
	void *ptr = nullptr;
	REQUIRE(duckdb_v2_allocator_alloc(other, MIB, 8, &ptr, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(ExtensionMemory(fx.conn, other_name) == int64_t(MIB));
	REQUIRE(ExtensionMemory(fx.conn) == baseline);
	REQUIRE(duckdb_v2_allocator_dealloc(other, ptr, MIB, 8, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_allocator_destroy(&other) == DUCKDB_V2_ERROR_NONE);
}

TEST_CASE("V2: database allocators reserve only from their database and outlive their connection",
          "[capi_v2][allocator]") {
	EnvFixture fx;
	ExecSQL(fx.conn, "SET memory_limit='16MiB'");
	duckdb_v2_allocator_handle allocator = nullptr;
	SECTION("connection") {
		REQUIRE(duckdb_v2_allocator_create_with_connection(fx.conn, &allocator, nullptr) == DUCKDB_V2_ERROR_NONE);
	}
	SECTION("callback context") {
		loaded_allocator = nullptr;
		Database(fx.instance)
		    .LoadStaticCAPIExtensionV2("capi_v2_context_allocator_test", capi_v2_context_allocator_test_init_c_api_v2);
		allocator = loaded_allocator;
	}
	REQUIRE(allocator != nullptr);
	REQUIRE(RegisterOnLoad(fx, "capi_v2_allocator_db_registration", allocator) == DUCKDB_V2_ERROR_INPUT_INVALID);
	REQUIRE(RegisterOnLoad(fx, "capi_v2_allocator_null_registration", nullptr) == DUCKDB_V2_ERROR_INPUT_INVALID);
	// The allocator borrows the database, not the connection it came from.
	duckdb_v2_connection_handle conn = nullptr;
	REQUIRE(duckdb_v2_connection_create(fx.instance, &conn, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_connection_destroy(&fx.conn) == DUCKDB_V2_ERROR_NONE);
	AllocatorFixture other;
	auto baseline = ExtensionTagMemory(conn);
	auto global = ExtensionMemory(other.conn);
	void *ptr = nullptr;
	constexpr idx_t align = 4096;
	REQUIRE(duckdb_v2_allocator_alloc(allocator, 32 * MIB, align, &ptr, nullptr) ==
	        DUCKDB_V2_ERROR_RESOURCE_OUT_OF_MEMORY);
	REQUIRE(ptr == nullptr);
	REQUIRE(duckdb_v2_allocator_alloc(allocator, MIB, align, &ptr, nullptr) == DUCKDB_V2_ERROR_NONE);
	FillPattern(ptr, MIB);
	void *out = nullptr;
	REQUIRE(duckdb_v2_allocator_realloc(allocator, ptr, MIB, align, 32 * MIB, &out, nullptr) ==
	        DUCKDB_V2_ERROR_RESOURCE_OUT_OF_MEMORY);
	REQUIRE(out == nullptr);
	REQUIRE(HasPattern(ptr, MIB));
	REQUIRE(ExtensionTagMemory(conn) == baseline + int64_t(MIB + align));
	REQUIRE(duckdb_v2_allocator_realloc(allocator, ptr, MIB, align, 2 * MIB, &out, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(ExtensionTagMemory(conn) == baseline + int64_t(2 * MIB + align));
	REQUIRE(duckdb_v2_allocator_realloc(allocator, out, 2 * MIB, align, MIB, &ptr, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(ExtensionTagMemory(conn) == baseline + int64_t(MIB + align));
	REQUIRE(HasPattern(ptr, MIB));
	REQUIRE(ExtensionTagMemory(other.conn) == 0);
	REQUIRE(ExtensionMemory(other.conn) == global);
	REQUIRE(duckdb_v2_allocator_dealloc(allocator, ptr, MIB, align, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(ExtensionTagMemory(conn) == baseline);
	REQUIRE(duckdb_v2_allocator_destroy(&allocator) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_connection_destroy(&conn) == DUCKDB_V2_ERROR_NONE);
}

namespace {

//! A database allocator and a block from it, owned by user data the database keeps.
struct HeldBlock {
	duckdb_v2_allocator_handle allocator = nullptr;
	void *block = nullptr;
};

//! What the extension hands the user data owning the block to.
enum class HeldBlockOwner { SCALAR_FUNCTION, CAST_FUNCTION, REPLACEMENT_SCAN, CUSTOM_OPTION };

HeldBlockOwner held_block_owner = HeldBlockOwner::SCALAR_FUNCTION;
bool held_block_released = false;

void ReleaseHeldBlock(void *data) {
	auto held = static_cast<HeldBlock *>(data);
	held_block_released =
	    duckdb_v2_allocator_dealloc(held->allocator, held->block, MIB, 8, nullptr) == DUCKDB_V2_ERROR_NONE;
	duckdb_v2_allocator_destroy(&held->allocator);
	delete held;
}

duckdb_v2_scalar_function_handle MakeHeldScalarFunction(duckdb_v2_factory_handle factory, std::string_view name,
                                                        DUCKDB_V2_LOGICAL_TYPE_ID parameter,
                                                        DUCKDB_V2_LOGICAL_TYPE_ID result, duckdb_v2_opaque *user_data) {
	duckdb_v2_scalar_function_handle function = nullptr;
	REQUIRE(duckdb_v2_scalar_function_create(factory, &function, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_scalar_function_set_name(function, name.data(), name.size(), nullptr) == DUCKDB_V2_ERROR_NONE);
	duckdb_v2_function_signature_handle signature = nullptr;
	REQUIRE(duckdb_v2_scalar_function_get_signature(function, &signature, nullptr) == DUCKDB_V2_ERROR_NONE);
	if (parameter != DUCKDB_V2_LOGICAL_TYPE_ID_INVALID) {
		auto type = MakeType(factory, parameter);
		std::string_view parameter_name = "input";
		REQUIRE(duckdb_v2_function_signature_add_parameter(signature, parameter_name.data(), parameter_name.size(),
		                                                   type, nullptr, DUCKDB_V2_FUNCTION_PARAMETER_KIND_STANDARD,
		                                                   nullptr) == DUCKDB_V2_ERROR_NONE);
		duckdb_v2_logical_type_destroy(&type);
	}
	auto type = MakeType(factory, result);
	REQUIRE(duckdb_v2_function_signature_set_return_type(signature, type, nullptr) == DUCKDB_V2_ERROR_NONE);
	duckdb_v2_logical_type_destroy(&type);
	auto exec = [](duckdb_v2_scalar_function_exec_info_handle, duckdb_v2_context_handle,
	               duckdb_v2_error_info_handle *) {
	};
	REQUIRE(duckdb_v2_scalar_function_set_exec_callback(function, exec, nullptr) == DUCKDB_V2_ERROR_NONE);
	if (user_data) {
		REQUIRE(duckdb_v2_scalar_function_set_user_data(function, user_data, nullptr) == DUCKDB_V2_ERROR_NONE);
	}
	return function;
}

void HoldBlockInit(duckdb_v2_extension_input *input) {
	auto held = new HeldBlock();
	REQUIRE(duckdb_v2_allocator_create_with_context(input->context, &held->allocator, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_allocator_alloc(held->allocator, MIB, 8, &held->block, nullptr) == DUCKDB_V2_ERROR_NONE);
	duckdb_v2_opaque user_data = {held, ReleaseHeldBlock, nullptr};

	duckdb_v2_factory_handle factory = nullptr;
	REQUIRE(duckdb_v2_context_get_factory(input->context, &factory, nullptr) == DUCKDB_V2_ERROR_NONE);
	switch (held_block_owner) {
	case HeldBlockOwner::SCALAR_FUNCTION: {
		auto function = MakeHeldScalarFunction(factory, "capi_v2_held_block", DUCKDB_V2_LOGICAL_TYPE_ID_INVALID,
		                                       DUCKDB_V2_LOGICAL_TYPE_ID_INTEGER, &user_data);
		REQUIRE(duckdb_v2_extension_register_scalar_function(input->extension, function, nullptr) ==
		        DUCKDB_V2_ERROR_NONE);
		duckdb_v2_scalar_function_destroy(&function);
		break;
	}
	case HeldBlockOwner::CAST_FUNCTION: {
		duckdb_v2_cast_function_handle cast = nullptr;
		REQUIRE(duckdb_v2_cast_function_create(factory, &cast, nullptr) == DUCKDB_V2_ERROR_NONE);
		auto source = MakeType(factory, DUCKDB_V2_LOGICAL_TYPE_ID_BLOB);
		auto target = MakeType(factory, DUCKDB_V2_LOGICAL_TYPE_ID_UUID);
		REQUIRE(duckdb_v2_cast_function_set_source_type(cast, source, nullptr) == DUCKDB_V2_ERROR_NONE);
		REQUIRE(duckdb_v2_cast_function_set_target_type(cast, target, nullptr) == DUCKDB_V2_ERROR_NONE);
		duckdb_v2_logical_type_destroy(&source);
		duckdb_v2_logical_type_destroy(&target);
		auto function = MakeHeldScalarFunction(factory, "capi_v2_held_block_cast", DUCKDB_V2_LOGICAL_TYPE_ID_BLOB,
		                                       DUCKDB_V2_LOGICAL_TYPE_ID_UUID, &user_data);
		auto try_function =
		    MakeHeldScalarFunction(factory, "capi_v2_held_block_try_cast", DUCKDB_V2_LOGICAL_TYPE_ID_BLOB,
		                           DUCKDB_V2_LOGICAL_TYPE_ID_UUID, nullptr);
		REQUIRE(duckdb_v2_cast_function_set_function(cast, function, nullptr) == DUCKDB_V2_ERROR_NONE);
		REQUIRE(duckdb_v2_cast_function_set_try_function(cast, try_function, nullptr) == DUCKDB_V2_ERROR_NONE);
		duckdb_v2_scalar_function_destroy(&function);
		duckdb_v2_scalar_function_destroy(&try_function);
		REQUIRE(duckdb_v2_extension_register_cast_function(input->extension, cast, nullptr) == DUCKDB_V2_ERROR_NONE);
		duckdb_v2_cast_function_destroy(&cast);
		break;
	}
	case HeldBlockOwner::REPLACEMENT_SCAN: {
		duckdb_v2_replacement_scan_handle scan = nullptr;
		REQUIRE(duckdb_v2_replacement_scan_create(factory, &scan, nullptr) == DUCKDB_V2_ERROR_NONE);
		auto callback = [](duckdb_v2_replacement_scan_info_handle, duckdb_v2_context_handle,
		                   duckdb_v2_error_info_handle *) {
		};
		REQUIRE(duckdb_v2_replacement_scan_set_callback(scan, callback, nullptr) == DUCKDB_V2_ERROR_NONE);
		REQUIRE(duckdb_v2_replacement_scan_set_user_data(scan, &user_data, nullptr) == DUCKDB_V2_ERROR_NONE);
		REQUIRE(duckdb_v2_extension_register_replacement_scan(input->extension, scan, nullptr) == DUCKDB_V2_ERROR_NONE);
		duckdb_v2_replacement_scan_destroy(&scan);
		break;
	}
	case HeldBlockOwner::CUSTOM_OPTION: {
		duckdb_v2_custom_option_handle option = nullptr;
		REQUIRE(duckdb_v2_custom_option_create(factory, &option, nullptr) == DUCKDB_V2_ERROR_NONE);
		std::string_view name = "capi_v2_held_block_option";
		REQUIRE(duckdb_v2_custom_option_set_name(option, name.data(), name.size(), nullptr) == DUCKDB_V2_ERROR_NONE);
		auto bigint = MakeType(factory, DUCKDB_V2_LOGICAL_TYPE_ID_BIGINT);
		REQUIRE(duckdb_v2_custom_option_set_type(option, bigint, nullptr) == DUCKDB_V2_ERROR_NONE);
		duckdb_v2_logical_type_destroy(&bigint);
		REQUIRE(duckdb_v2_custom_option_set_user_data(option, &user_data, nullptr) == DUCKDB_V2_ERROR_NONE);
		REQUIRE(duckdb_v2_extension_register_custom_option(input->extension, option, nullptr) == DUCKDB_V2_ERROR_NONE);
		duckdb_v2_custom_option_destroy(&option);
		break;
	}
	}
}

} // namespace

TEST_CASE("V2: a database allocator owned by the database lets it close", "[capi_v2][allocator]") {
	SECTION("scalar function") {
		held_block_owner = HeldBlockOwner::SCALAR_FUNCTION;
	}
	SECTION("cast function") {
		held_block_owner = HeldBlockOwner::CAST_FUNCTION;
	}
	SECTION("replacement scan") {
		held_block_owner = HeldBlockOwner::REPLACEMENT_SCAN;
	}
	SECTION("custom option") {
		held_block_owner = HeldBlockOwner::CUSTOM_OPTION;
	}
	duckdb::weak_ptr<duckdb::DatabaseInstance> lifetime;
	held_block_released = false;
	{
		EnvFixture fx;
		lifetime = Database(fx.instance).instance;
		auto baseline = ExtensionTagMemory(fx.conn);
		Database(fx.instance).LoadStaticCAPIExtensionV2("capi_v2_held_block_test", HoldBlockInit);
		REQUIRE(ExtensionTagMemory(fx.conn) == baseline + int64_t(MIB));
	}
	REQUIRE(lifetime.expired());
	REQUIRE(held_block_released);
}

TEST_CASE("V2: a failed backing realloc refunds the database reservation", "[capi_v2][allocator]") {
	constexpr idx_t fail_size = MIB + 17;
	auto realloc = [](duckdb::PrivateAllocatorData *data, duckdb::data_ptr_t ptr, idx_t old_size, idx_t size) {
		return size == fail_size ? nullptr : duckdb::Allocator::DefaultReallocate(data, ptr, old_size, size);
	};
	// V2 cannot give a database a custom allocator, so this test builds the database through the engine.
	duckdb::DBConfig config;
	config.allocator = duckdb::make_uniq<duckdb::Allocator>(duckdb::Allocator::DefaultAllocate,
	                                                        duckdb::Allocator::DefaultFree, realloc, nullptr);
	duckdb::DuckDB db(nullptr, &config);
	auto tag_memory = [&]() {
		auto result =
		    duckdb::Connection(db).Query("SELECT memory_usage_bytes FROM duckdb_memory() WHERE tag = 'EXTENSION'");
		REQUIRE_NO_FAIL(*result);
		auto chunk = result->Fetch();
		REQUIRE(chunk);
		return chunk->GetValue(0, 0).GetValue<int64_t>();
	};
	loaded_allocator = nullptr;
	db.LoadStaticCAPIExtensionV2("capi_v2_context_allocator_test", capi_v2_context_allocator_test_init_c_api_v2);
	auto allocator = loaded_allocator;
	void *ptr = nullptr;
	REQUIRE(duckdb_v2_allocator_alloc(allocator, 64, 8, &ptr, nullptr) == DUCKDB_V2_ERROR_NONE);
	FillPattern(ptr, 64);
	auto charged = tag_memory();
	void *out = nullptr;
	REQUIRE(duckdb_v2_allocator_realloc(allocator, ptr, 64, 8, fail_size, &out, nullptr) ==
	        DUCKDB_V2_ERROR_RESOURCE_OUT_OF_MEMORY);
	REQUIRE(out == nullptr);
	REQUIRE(HasPattern(ptr, 64));
	REQUIRE(tag_memory() == charged);
	REQUIRE(duckdb_v2_allocator_dealloc(allocator, ptr, 64, 8, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_allocator_destroy(&allocator) == DUCKDB_V2_ERROR_NONE);
}

} // namespace test_capi_v2
