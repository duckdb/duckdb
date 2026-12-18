#include "duckdb/catalog/similar_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/common/string_util.hpp"

namespace duckdb {

string SimilarCatalogEntry::GetQualifiedName(bool qualify_catalog, bool qualify_schema) const {
	D_ASSERT(Found());
	if (schema->GetParentSchema()) {
		return schema->GetQualifiedName(Identifier(name)).ToString();
	}
	string result;
	if (qualify_catalog) {
		result += schema->catalog.GetName().GetIdentifierName();
	}
	if (qualify_schema) {
		if (!result.empty()) {
			result += ".";
		}
		result += schema->name.GetIdentifierName();
	}
	if (!result.empty()) {
		result += ".";
	}
	result += name;
	return result;
}

SimilarCatalogEntry SimilarCatalogEntry::MostSimilar(vector<Identifier> candidates, const Identifier &name) {
	// Break score ties by name so the result does not depend on the order of the candidates.
	SimilarCatalogEntry result;
	auto &target = name.GetIdentifierName();
	for (auto &candidate : candidates) {
		auto entry_score = StringUtil::SimilarityRating(candidate.GetIdentifierName(), target);
		if (entry_score > result.score || (entry_score == result.score && result.Found() && candidate < result.name)) {
			result.score = entry_score;
			result.name = std::move(candidate);
		}
	}
	return result;
}

} // namespace duckdb
