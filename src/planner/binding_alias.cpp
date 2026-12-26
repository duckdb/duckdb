#include "duckdb/planner/binding_alias.hpp"
#include "duckdb/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/standard_entry.hpp"
#include "duckdb/common/sql_identifier.hpp"

namespace duckdb {

//! Build a QualifiedName holding [schema, alias], skipping an empty schema
static QualifiedName MakeSchemaAlias(Identifier schema, Identifier alias) {
	if (schema.empty()) {
		return QualifiedName(std::move(alias));
	}
	vector<Identifier> path;
	path.reserve(2);
	path.push_back(std::move(schema));
	path.push_back(std::move(alias));
	return QualifiedName::FromPath(std::move(path));
}

//! Build a QualifiedName holding [schema path..., alias], skipping empty schema components
static QualifiedName MakeSchemaAlias(const vector<Identifier> &schema_path, Identifier alias) {
	vector<Identifier> path;
	path.reserve(schema_path.size() + 1);
	for (auto &schema : schema_path) {
		// an empty identifier means the schema is absent
		if (!schema.empty()) {
			path.push_back(schema);
		}
	}
	path.push_back(std::move(alias));
	return QualifiedName::FromPath(std::move(path));
}

BindingAlias::BindingAlias() {
}

BindingAlias::BindingAlias(Identifier alias_p) : qualified_name(std::move(alias_p)) {
}

BindingAlias::BindingAlias(Identifier schema_p, Identifier alias_p)
    : qualified_name(MakeSchemaAlias(std::move(schema_p), std::move(alias_p))) {
}

BindingAlias::BindingAlias(Identifier catalog_p, Identifier schema_p, Identifier alias_p)
    : catalog(std::move(catalog_p)), qualified_name(MakeSchemaAlias(std::move(schema_p), std::move(alias_p))) {
}

BindingAlias::BindingAlias(Identifier catalog_p, const vector<Identifier> &schema_path_p, Identifier alias_p)
    : catalog(std::move(catalog_p)), qualified_name(MakeSchemaAlias(schema_path_p, std::move(alias_p))) {
}

BindingAlias::BindingAlias(const StandardEntry &entry)
    : catalog(entry.ParentCatalog().GetName()),
      qualified_name(MakeSchemaAlias(entry.schema.GetSchemaPath(), entry.name)) {
}

BindingAlias BindingAlias::FromPath(Identifier catalog_p, vector<Identifier> path) {
	D_ASSERT(!path.empty());
#ifdef DEBUG
	for (auto &component : path) {
		D_ASSERT(!component.empty());
	}
#endif
	BindingAlias result;
	result.catalog = std::move(catalog_p);
	result.qualified_name = QualifiedName::FromPath(std::move(path));
	return result;
}

bool BindingAlias::IsSet() const {
	return !qualified_name.Name().empty();
}

bool BindingAlias::IsEmptyName() const {
	return qualified_name.Name().IsSet() && qualified_name.Name().empty();
}

const Identifier &BindingAlias::GetAlias() const {
	if (!IsSet()) {
		throw InternalException("Calling BindingAlias::GetAlias on a non-set alias");
	}
	return qualified_name.Name();
}

vector<Identifier> BindingAlias::GetSchemaPath() const {
	auto &path = qualified_name.Path();
	// the path is [schema path..., alias] - everything but the trailing alias is the schema path
	vector<Identifier> result;
	for (idx_t i = 0; i + 1 < path.size(); i++) {
		result.push_back(path[i]);
	}
	return result;
}

string BindingAlias::ToString() const {
	// the catalog is stored separately from the [schema path..., alias] path
	string result;
	if (!catalog.empty()) {
		result += SQLIdentifier(catalog);
	}
	for (auto &component : qualified_name.Path()) {
		if (!result.empty()) {
			result += ".";
		}
		result += SQLIdentifier(component);
	}
	return result;
}

bool BindingAlias::Matches(const BindingAlias &other) const {
	// we match based on the specificity of the other (reference) entry
	// i.e. "tbl" matches "catalog.schema.tbl", and "schema2.tbl" matches "catalog.schema1.schema2.tbl"
	// but "schema1.tbl" does not match "catalog.schema1.schema2.tbl" (schema1 is not the immediate schema)
	if (qualified_name.Name() != other.qualified_name.Name()) {
		return false;
	}
	if (!other.catalog.empty()) {
		// the reference specifies a catalog - it must be present and equal
		if (catalog != other.catalog) {
			return false;
		}
	}
	// the reference's schema qualification must be a suffix of this binding's (nested) schema path
	auto &path = qualified_name.Path();
	auto &other_path = other.qualified_name.Path();
	if (other_path.size() > path.size()) {
		return false;
	}
	// compare the schema components, from the immediate schema outwards (the alias itself already matched)
	for (idx_t i = 1; i < other_path.size(); i++) {
		if (path[path.size() - 1 - i] != other_path[other_path.size() - 1 - i]) {
			return false;
		}
	}
	return true;
}

bool BindingAlias::operator==(const BindingAlias &other) const {
	return catalog == other.catalog && qualified_name == other.qualified_name;
}

} // namespace duckdb
