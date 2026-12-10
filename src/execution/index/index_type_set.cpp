#include "duckdb/common/exception/catalog_exception.hpp"
#include "duckdb/execution/index/index_type.hpp"
#include "duckdb/execution/index/index_type_set.hpp"
#include "duckdb/execution/index/art/art.hpp"

namespace duckdb {

IndexTypeSet::IndexTypeSet() {
	// Register the ART index type by default
	auto art = ART::GetARTIndexType();
	art.internal = true;
	RegisterIndexType(art);
}

optional_ptr<IndexType> IndexTypeSet::FindByName(const string &name) {
	lock_guard<mutex> g(lock);
	auto entry = functions.find(Identifier(name));
	if (entry == functions.end()) {
		return nullptr;
	}
	return &entry->second;
}

void IndexTypeSet::RegisterIndexType(const IndexType &index_type) {
	const auto scan_callbacks =
	    (index_type.scan_match ? 1 : 0) + (index_type.scan_init ? 1 : 0) + (index_type.scan ? 1 : 0);
	if (scan_callbacks != 0 && scan_callbacks != 3) {
		throw InvalidInputException("Index type \"%s\" must set all scan callbacks or none", index_type.name);
	}
	lock_guard<mutex> g(lock);
	if (functions.find(Identifier(index_type.name)) != functions.end()) {
		throw CatalogException("Index type with name \"%s\" already exists!", index_type.name.c_str());
	}
	functions[Identifier(index_type.name)] = index_type;
}

vector<RegisteredIndexType> IndexTypeSet::GetIndexTypes() {
	lock_guard<mutex> g(lock);
	vector<RegisteredIndexType> result;
	for (auto &entry : functions) {
		result.push_back(RegisteredIndexType {entry.second.name, entry.second.extension_name, entry.second.internal});
	}
	return result;
}

} // namespace duckdb
