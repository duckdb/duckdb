// An extension whose entrypoint runs out of memory: checks that an allocation failure during the load is reported as
// an out-of-memory error, like the engine reports one.

#include "duckdb_cpp_extension.hpp"

#include <new>

DUCKDB_CPP_EXTENSION_ENTRYPOINT(duckdb::cxx::Extension &extension, duckdb::cxx::Context &context) { // NOLINT
	(void)extension;
	(void)context;

	throw std::bad_alloc();
}
