#include "duckdb/common/exception/catalog_exception.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/execution/index/index_type.hpp"
#include "duckdb/execution/index/index_type_set.hpp"
#include "duckdb/execution/index/art/art.hpp"

namespace duckdb {

void IndexType::AddFilterStrategy(const string &function_name, idx_t key_argument, idx_t strategy_id) {
	for (auto &strategy : filter_strategies) {
		if (strategy.key_argument == key_argument && StringUtil::CIEquals(strategy.function_name, function_name)) {
			throw InvalidInputException(
			    "Index type \"%s\" already has a filter strategy for argument %llu of function \"%s\"", name,
			    key_argument, function_name);
		}
	}
	filter_strategies.push_back(IndexFilterStrategy {function_name, key_argument, strategy_id});
}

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
	if ((index_type.scan_init == nullptr) != (index_type.scan == nullptr)) {
		throw InvalidInputException("Index type \"%s\" must set both scan callbacks or none", index_type.name);
	}
	if (!index_type.scan_init && !index_type.filter_strategies.empty()) {
		throw InvalidInputException("Index type \"%s\" has filter strategies but no scan callbacks", index_type.name);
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
