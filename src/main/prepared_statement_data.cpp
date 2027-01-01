#include "duckdb/main/prepared_statement_data.hpp"
#include "duckdb/parser/sql_statement.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/common/error_data.hpp"
#include "duckdb/common/exception/binder_exception.hpp"
#include "duckdb/main/attached_database.hpp"
#include "duckdb/main/client_config.hpp"
#include "duckdb/main/client_data.hpp"
#include "duckdb/main/database_manager.hpp"
#include "duckdb/main/prepared_statement.hpp"
#include "duckdb/transaction/transaction.hpp"
#include "duckdb/execution/physical_plan_generator.hpp"

namespace duckdb {

PreparedStatementData::PreparedStatementData(StatementType type) : statement_type(type) {
}

PreparedStatementData::~PreparedStatementData() {
}

void PreparedStatementData::CheckParameterCount(idx_t parameter_count) {
	const auto required = properties.parameter_count;
	if (parameter_count != required) {
		throw BinderException("Parameter/argument count mismatch for prepared statement. Expected %llu, got %llu",
		                      required, parameter_count);
	}
}

static bool HasCatalogIdentity(ClientContext &context, AttachedDatabase &database,
                               const StatementProperties::CatalogIdentity &catalog_identity) {
	Transaction::Get(context, database);
	auto current_catalog_oid = database.GetCatalog().GetOid();
	auto current_catalog_version = database.GetCatalog().GetCatalogVersion(context);

	return StatementProperties::CatalogIdentity {current_catalog_oid, current_catalog_version} == catalog_identity;
}

bool CheckCatalogIdentity(ClientContext &context, const Identifier &catalog_name,
                          const StatementProperties::CatalogIdentity catalog_identity) {
	// some catalogs don't support catalog version, we can't check identity in that case
	if (!catalog_identity.catalog_version.IsValid()) {
		return false;
	}
	auto database = DatabaseManager::Get(context).GetDatabase(context, catalog_name);
	if (!database) {
		throw BinderException("Prepared statement requires database %s but it was not attached", catalog_name);
	}
	return HasCatalogIdentity(context, *database, catalog_identity);
}

//! Whether no catalog the statement read or modified changed since its binding, where a detached one counts as changed
static bool CatalogsUnchanged(ClientContext &context, const StatementProperties &properties) {
	auto unchanged = [&](const Identifier &catalog_name, const StatementProperties::CatalogIdentity &identity) {
		if (!identity.catalog_version.IsValid()) {
			return false;
		}
		auto database = DatabaseManager::Get(context).GetDatabase(context, catalog_name);
		return database && HasCatalogIdentity(context, *database, identity);
	};
	for (auto &it : properties.read_databases) {
		if (!unchanged(it.first, it.second)) {
			return false;
		}
	}
	for (auto &it : properties.modified_databases) {
		if (!unchanged(it.first, it.second.identity)) {
			return false;
		}
	}
	return true;
}

//! Returns the value of the parameter, which is stored in "storage" if it comes from a user variable
static const BoundParameterData &GetParameterValue(ClientContext &context,
                                                   const identifier_map_t<BoundParameterData> &values,
                                                   const Identifier &identifier, bool allow_user_variables,
                                                   BoundParameterData &storage) {
	auto lookup = values.find(identifier);
	if (lookup != values.end()) {
		return lookup->second;
	}
	Value variable_value;
	if (allow_user_variables && ClientConfig::GetConfig(context).GetUserVariable(identifier, variable_value)) {
		storage = BoundParameterData(std::move(variable_value));
		return storage;
	}
	throw BinderException("Could not find parameter with identifier %s", identifier);
}

static identifier_map_t<idx_t> GetExpectedParameters(const bound_parameter_map_t &value_map) {
	identifier_map_t<idx_t> result;
	for (auto &entry : value_map) {
		result[entry.first] = result.size();
	}
	return result;
}

static bool HasNamedParameters(const PreparedStatementData &data) {
	return data.unbound_statement && !data.unbound_statement->named_param_map.empty();
}

//! Returns the expected parameters, which are stored in "storage" if they have to be computed
static const identifier_map_t<idx_t> &GetExpectedParameters(const PreparedStatementData &data,
                                                            identifier_map_t<idx_t> &storage) {
	if (HasNamedParameters(data)) {
		return data.unbound_statement->named_param_map;
	}
	storage = GetExpectedParameters(data.value_map);
	return storage;
}

void PreparedStatementData::PopulateMissingParameterValues(ClientContext &context,
                                                           identifier_map_t<BoundParameterData> &values) const {
	identifier_map_t<idx_t> expected_storage;
	const auto &expected_parameters = GetExpectedParameters(*this, expected_storage);
	const bool allow_user_variables = HasNamedParameters(*this);
	auto verification_context = allow_user_variables ? &context : nullptr;
	PreparedStatement::VerifyParameters(values, expected_parameters, verification_context);
	for (auto &entry : expected_parameters) {
		if (values.count(entry.first)) {
			continue;
		}
		Value variable_value;
		const bool can_read_user_variable =
		    allow_user_variables && PreparedStatement::AllowsUserVariableFallback(entry.first);
		if (can_read_user_variable && ClientConfig::GetConfig(context).GetUserVariable(entry.first, variable_value)) {
			values[entry.first] = BoundParameterData(std::move(variable_value));
		}
	}
}

bool PreparedStatementData::SearchPathChanged(ClientContext &context) const {
	return search_path != ClientData::Get(context).catalog_search_path->GetPaths();
}

//! The type a parameter was bound with, which its value keeps where optimization invalidated the parameter
static const LogicalType &BoundType(const BoundParameterData &parameter) {
	return parameter.return_type.id() == LogicalTypeId::INVALID ? parameter.GetValue().type() : parameter.return_type;
}

static bool ValuesFit(const PreparedStatementData &prepared, ClientContext &context,
                      const identifier_map_t<BoundParameterData> &values, bool bound_types) {
	if (!prepared.properties.bound_all_parameters) {
		// parameters that are not yet bound always require a rebind
		return false;
	}
	if (bound_types && prepared.unbound_statement) {
		for (auto &entry : prepared.unbound_statement->named_param_map) {
			if (!prepared.value_map.count(entry.first)) {
				// the binding dropped this parameter, so it has no type to keep
				return false;
			}
		}
	}
	// the values were verified by PopulateMissingParameterValues
	const bool allow_user_variables = HasNamedParameters(prepared);
	BoundParameterData variable_storage;
	for (auto &it : prepared.value_map) {
		auto &identifier = it.first;
		const bool can_read_user_variable =
		    allow_user_variables && PreparedStatement::AllowsUserVariableFallback(identifier);
		auto &parameter_value =
		    GetParameterValue(context, values, identifier, can_read_user_variable, variable_storage);
		auto &type = bound_types ? BoundType(*it.second) : it.second->return_type;
		// fixed-type parameters are cast in TryBind rather than triggering a rebind; bound_types keeps exact matching
		if (parameter_value.GetValue().type() != type &&
		    (bound_types || !it.second->has_fixed_type || !type.IsValid())) {
			return false;
		}
	}
	return true;
}

bool PreparedStatementData::ParametersFit(ClientContext &context,
                                          const identifier_map_t<BoundParameterData> &values) const {
	return ValuesFit(*this, context, values, false);
}

bool PreparedStatementData::BoundTypesFit(ClientContext &context,
                                          const identifier_map_t<BoundParameterData> &values) const {
	return ValuesFit(*this, context, values, true);
}

bool PreparedStatementData::RunsPlan(ClientContext &context, const identifier_map_t<BoundParameterData> &values) const {
	return physical_plan && !properties.always_require_rebind && ParametersFit(context, values) &&
	       CatalogsUnchanged(context, properties);
}

shared_ptr<const KeptBinding> PreparedStatementData::LastKeptBinding() const {
	if (!physical_plan) {
		return kept_binding;
	}
	return make_shared_ptr<KeptBinding>(KeptBinding {search_path, properties});
}

bool PreparedStatementData::KeptPlanUnchanged(ClientContext &context) const {
	auto kept = LastKeptBinding();
	return kept && kept->search_path == ClientData::Get(context).catalog_search_path->GetPaths() &&
	       CatalogsUnchanged(context, kept->properties);
}

shared_ptr<PreparedStatementData>
PreparedStatementData::CopyWithoutPlan(vector<CatalogSearchEntry> search_path_p,
                                       shared_ptr<const KeptBinding> kept_binding_p) const {
	auto result = make_shared_ptr<PreparedStatementData>(statement_type);
	result->unbound_statement = unbound_statement->Copy();
	result->names = names;
	result->types = types;
	result->properties = properties;
	// binds at every execution, without checking the databases of the old binding
	result->properties.always_require_rebind = true;
	for (auto &entry : value_map) {
		// only the types, so the copy does not keep the values of an execution
		auto &parameter = *entry.second;
		result->value_map[entry.first] =
		    make_shared_ptr<BoundParameterData>(Value(BoundType(parameter)), parameter.return_type);
	}
	result->search_path = std::move(search_path_p);
	result->kept_binding = std::move(kept_binding_p);
	return result;
}

bool PreparedStatementData::RequireRebind(ClientContext &context,
                                          optional_ptr<identifier_map_t<BoundParameterData>> values) {
	identifier_map_t<BoundParameterData> empty_values;
	auto &parameter_values = values ? *values : empty_values;
	if (!unbound_statement) {
		throw InternalException("Prepared statement without unbound statement");
	}
	if (properties.always_require_rebind) {
		// this statement must always be re-bound
		return true;
	}
	if (!ParametersFit(context, parameter_values)) {
		return true;
	}
	if (SearchPathChanged(context)) {
		// unqualified names can resolve to other entries, and the old catalogs may be detached
		return true;
	}
	// Check the catalog versions to ensure all catalog entries we rely on are current
	for (auto &it : properties.read_databases) {
		if (!CheckCatalogIdentity(context, it.first, it.second)) {
			return true;
		}
	}
	for (auto &it : properties.modified_databases) {
		if (!CheckCatalogIdentity(context, it.first, it.second.identity)) {
			return true;
		}
	}
	return false;
}

static optional<Value> TryCastParameterValue(ClientContext &context, const Value &value, const LogicalType &target_type,
                                             bool throw_on_cast_failure) {
	if (throw_on_cast_failure) {
		return value.TryCastAs(context, target_type);
	}
	try {
		return value.TryCastAs(context, target_type);
	} catch (std::exception &ex) {
		ErrorData error(ex);
		auto error_type = error.Type();
		if (Exception::InvalidatesDatabase(error_type) || error_type == ExceptionType::INTERNAL ||
		    error_type == ExceptionType::INTERRUPT || error_type == ExceptionType::OUT_OF_MEMORY) {
			throw;
		}
		return nullopt;
	}
}

bool PreparedStatementData::BindInternal(ClientContext &context, const identifier_map_t<BoundParameterData> &values,
                                         bool throw_on_cast_failure) {
	// set parameters
	D_ASSERT(!unbound_statement || unbound_statement->named_param_map.size() == properties.parameter_count);
	if (unbound_statement || !value_map.empty()) {
		identifier_map_t<idx_t> expected_storage;
		const auto &expected_parameters = GetExpectedParameters(*this, expected_storage);
		const bool allow_user_variables = HasNamedParameters(*this);
		auto verification_context = allow_user_variables ? &context : nullptr;
		PreparedStatement::VerifyParameters(values, expected_parameters, verification_context);
	} else if (!values.empty()) {
		CheckParameterCount(values.size());
	}

	// bind the required values
	const bool allow_user_variables = HasNamedParameters(*this);
	BoundParameterData variable_storage;
	for (auto &it : value_map) {
		const string &identifier = it.first.GetIdentifierName();
		const bool can_read_user_variable =
		    allow_user_variables && PreparedStatement::AllowsUserVariableFallback(it.first);
		auto &parameter_value = GetParameterValue(context, values, it.first, can_read_user_variable, variable_storage);
		D_ASSERT(it.second);
		const auto &value = parameter_value.GetValue();
		if (value.type() == it.second->return_type) {
			it.second->SetValue(value);
			continue;
		}
		D_ASSERT(it.second->return_type.IsValid());
		auto cast_value = TryCastParameterValue(context, value, it.second->return_type, throw_on_cast_failure);
		if (!cast_value) {
			if (!throw_on_cast_failure) {
				for (auto &reset_it : value_map) {
					if (reset_it.second->return_type.IsValid()) {
						reset_it.second->SetValue(Value(reset_it.second->return_type));
					}
				}
				return false;
			}
			throw BinderException(
			    "Type mismatch for binding parameter with identifier %s, expected type %s but got type %s", identifier,
			    it.second->return_type.ToString().c_str(), value.type().ToString().c_str());
		}
		it.second->SetValue(std::move(*cast_value));
	}
	return true;
}

void PreparedStatementData::Bind(ClientContext &context, const identifier_map_t<BoundParameterData> &values) {
	BindInternal(context, values, true);
}

bool PreparedStatementData::TryBind(ClientContext &context, const identifier_map_t<BoundParameterData> &values) {
	return BindInternal(context, values, false);
}

bool PreparedStatementData::TryGetType(const Identifier &identifier, LogicalType &result) {
	auto it = value_map.find(identifier);
	if (it == value_map.end()) {
		return false;
	}
	result = BoundType(*it->second);
	return true;
}

LogicalType PreparedStatementData::GetType(const Identifier &identifier) {
	LogicalType result;
	if (!TryGetType(identifier, result)) {
		throw BinderException("Could not find parameter identified with: %s", identifier);
	}
	return result;
}

} // namespace duckdb
