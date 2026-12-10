#include "duckdb/main/capi_v2/capi_v2_internal.hpp"
#include "duckdb/execution/index/index_type.hpp"
#include "duckdb/execution/index/index_type_set.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/main/extension/extension_loader.hpp"

namespace duckdb::capiv2 {

class CV2IndexType {
public:
	explicit CV2IndexType(DatabaseInstance &db) : db(db) {
	}

	//! Validates the configuration and returns the index type to install on `target`.
	IndexType Build(DatabaseInstance &target) {
		CheckRegistrationTarget(db, target, "index type");
		if (name.empty()) {
			throw InvalidInputException("Index type name cannot be empty.");
		}
		IndexType result;
		result.name = name;
		return result;
	}

public:
	//! The database it was created for: the only one it can be registered on.
	DatabaseInstance &db;
	string name;
};

static auto Convert(duckdb_v2_index_type_handle type) -> CV2IndexType * {
	return reinterpret_cast<CV2IndexType *>(type);
}
static auto Convert(CV2IndexType *type) -> duckdb_v2_index_type_handle {
	return reinterpret_cast<duckdb_v2_index_type_handle>(type);
}

} // namespace duckdb::capiv2

//----------------------------------------------------------------------------------------------------------------------
// Public Functions
//----------------------------------------------------------------------------------------------------------------------

using namespace duckdb::capiv2;

DUCKDB_V2_ERROR duckdb_v2_index_type_create(duckdb_v2_factory_handle factory, duckdb_v2_index_type_handle *type,
                                            duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(factory);
	DUCKDB_CHECK_ARG(type);
	*type = nullptr;
	return WithErrorHandler(err, [&]() {
		auto result = duckdb::make_uniq<CV2IndexType>(Convert(factory)->GetDatabase());
		*type = Convert(result.release());
	});
}

DUCKDB_V2_ERROR duckdb_v2_index_type_set_name(duckdb_v2_index_type_handle type, const char *name, idx_t name_length,
                                              duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(type);
	DUCKDB_CHECK_STR_ARG(name, name_length);
	return WithErrorHandler(err,
	                        [&]() { Convert(type)->name = duckdb::string(ConvertIdentifierName(name, name_length)); });
}

DUCKDB_V2_ERROR duckdb_v2_instance_register_index_type(duckdb_v2_instance_handle instance,
                                                       duckdb_v2_index_type_handle type,
                                                       duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(instance);
	DUCKDB_CHECK_ARG(type);
	return WithErrorHandler(err, [&]() {
		auto &db = *Convert(instance)->GetDatabase().instance;
		auto index_type = Convert(type)->Build(db);
		duckdb::DBConfig::GetConfig(db).GetIndexTypes().RegisterIndexType(index_type);
	});
}

DUCKDB_V2_ERROR duckdb_v2_extension_register_index_type(duckdb_v2_extension_handle extension,
                                                        duckdb_v2_index_type_handle type,
                                                        duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(extension);
	DUCKDB_CHECK_ARG(type);
	return WithErrorHandler(err, [&]() {
		auto &loader = GetExtensionLoader(extension);
		auto index_type = Convert(type)->Build(loader.GetDatabaseInstance());
		loader.RegisterIndexType(index_type);
	});
}

DUCKDB_V2_ERROR duckdb_v2_index_type_destroy(duckdb_v2_index_type_handle *type) {
	return WithErrorHandler(nullptr, [&]() {
		if (!type) {
			return;
		}
		if (*type) {
			delete Convert(*type);
			*type = nullptr;
		}
	});
}
