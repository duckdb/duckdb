// A V2 C API extension that holds memory from an extension allocator. Every load in the process shares the allocator,
// so loads under several aliases or into several databases all attribute the same block to this extension.

#include "duckdb_extension_v2.h"

static const idx_t BLOCK_SIZE = 1 << 20;

static duckdb_v2_allocator_handle allocator = NULL;
static void *block = NULL;

DUCKDB_EXTENSION_ENTRYPOINT(duckdb_v2_extension_handle extension, duckdb_v2_context_handle context,
                            duckdb_v2_error_info_handle *err) {
	(void)context;
	if (allocator) {
		duckdb_v2_allocator_register_extension(allocator, extension, err);
		return;
	}
	if (duckdb_v2_allocator_create_with_extension(extension, &allocator, err) != DUCKDB_V2_ERROR_NONE) {
		return;
	}
	duckdb_v2_allocator_alloc(allocator, BLOCK_SIZE, 8, &block, err);
}
