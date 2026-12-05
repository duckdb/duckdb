#include "duckdb/parser/parsed_data/create_info.hpp"

#include "duckdb/parser/parsed_data/create_index_info.hpp"
#include "duckdb/parser/parsed_data/alter_info.hpp"
#include "duckdb/parser/parsed_data/create_macro_info.hpp"
#include "duckdb/parser/parsed_data/create_table_info.hpp"
#include "duckdb/parser/parsed_data/create_view_info.hpp"
#include "duckdb/parser/expression/subquery_expression.hpp"
#include "duckdb/parser/parsed_expression_iterator.hpp"
#include "duckdb/parser/query_node/select_node.hpp"
#include "duckdb/parser/statement/select_statement.hpp"
#include "duckdb/function/table_macro_function.hpp"
#include "duckdb/common/serializer/binary_deserializer.hpp"
#include "duckdb/common/serializer/binary_serializer.hpp"
#include "duckdb/common/serializer/memory_stream.hpp"
#include "duckdb/common/types/blob.hpp"

namespace duckdb {

namespace {

// Older catalog entries preserve tags when they checkpoint views and macros.
const char QUANTIFIED_CATALOG_TAG[] = "\0duckdb.list_quantifier.v1";

string QuantifiedCatalogTag() {
	return string(QUANTIFIED_CATALOG_TAG, sizeof(QUANTIFIED_CATALOG_TAG) - 1);
}

bool NeedsQuantifiedViewDefinition(QueryNode &query);

bool SubqueryNeedsQuantifiedViewDefinition(const ParsedExpression &expr) {
	if (expr.GetExpressionClass() == ExpressionClass::SUBQUERY &&
	    NeedsQuantifiedViewDefinition(*expr.Cast<SubqueryExpression>().Subquery()->node)) {
		return true;
	}
	for (auto &child : expr.Children()) {
		if (SubqueryNeedsQuantifiedViewDefinition(child)) {
			return true;
		}
	}
	return false;
}

bool NeedsQuantifiedViewDefinition(QueryNode &query) {
	if (SelectNode::HasListQuantifier(query, true)) {
		return true;
	}
	// Scalar subqueries can bind deferred names in their own query scope.
	bool found = false;
	ParsedExpressionIterator::EnumerateQueryNodeChildren(query, [&](unique_ptr<ParsedExpression> &expr) {
		found = found || SubqueryNeedsQuantifiedViewDefinition(*expr);
	});
	return found;
}

bool HasQuantifiedTableMacro(const CreateMacroInfo &info) {
	for (auto &macro : info.macros) {
		auto &query = macro->Cast<TableMacroFunction>().query_node;
		if (query && SelectNode::HasListQuantifier(*query)) {
			return true;
		}
	}
	return false;
}

template <class T>
unique_ptr<T> LowerCatalogDefinition(const T &definition, const SerializationOptions &options) {
	MemoryStream stream;
	BinarySerializer::Serialize(definition, stream, options);
	MemoryStream lowered(stream.GetData(), stream.GetPosition());
	return BinaryDeserializer::Deserialize<T>(lowered);
}

bool SameTableMacroSignature(const MacroFunction &left, const MacroFunction &right) {
	if (left.types != right.types || left.return_type != right.return_type ||
	    !ParsedExpression::ListEquals(left.parameters, right.parameters) ||
	    left.default_parameters.size() != right.default_parameters.size()) {
		return false;
	}
	for (auto &parameter : left.default_parameters) {
		auto match = right.default_parameters.find(parameter.first);
		if (match == right.default_parameters.end() || !parameter.second->Equals(*match->second)) {
			return false;
		}
	}
	return true;
}

} // namespace

InsertionOrderPreservingMap<string> CreateInfo::TagsForSerialization(Serializer &serializer) const {
	auto result = tags;
	const auto target = serializer.GetOptions().storage_compatibility;
	if (target.CanPersistListQuantifier()) {
		return result;
	}
	if (type == CatalogType::VIEW_ENTRY) {
		auto &view = Cast<CreateViewInfo>();
		if (!view.query || !view.query->node || !NeedsQuantifiedViewDefinition(*view.query->node)) {
			return result;
		}
	} else if (type != CatalogType::TABLE_MACRO_ENTRY || !HasQuantifiedTableMacro(Cast<CreateMacroInfo>())) {
		return result;
	}

	// The older reader uses the ordinary portable AST. Newer readers recover the typed definition.
	MemoryStream stream;
	SerializationOptions options;
	options.storage_compatibility = StorageCompatibility::FromIndex(StorageVersion::V2_1_0);
	BinarySerializer payload(stream, options);
	payload.Begin();
	payload.WriteProperty<CatalogType>(100, "type", type);
	payload.WriteProperty<StorageVersion>(101, "target", target.GetStorageVersionCompatibility());
	if (type == CatalogType::VIEW_ENTRY) {
		auto &view = Cast<CreateViewInfo>();
		payload.WriteProperty(102, "query", view.query);
		payload.WriteProperty(103, "aliases", view.aliases);
	} else {
		payload.WriteProperty(104, "macros", Cast<CreateMacroInfo>().macros);
	}
	payload.End();
	result[QuantifiedCatalogTag()] =
	    Blob::ToBase64(string_t(const_char_ptr_cast(stream.GetData()), NumericCast<uint32_t>(stream.GetPosition())));
	return result;
}

void CreateInfo::RestoreQuantifiedCatalogDefinition() {
	if (type != CatalogType::VIEW_ENTRY && type != CatalogType::TABLE_MACRO_ENTRY) {
		return;
	}
	auto entry = tags.find(QuantifiedCatalogTag());
	if (entry == tags.end()) {
		return;
	}
	auto raw_payload = Blob::FromBase64(entry->second);
	MemoryStream stream(data_ptr_cast(raw_payload.data()), raw_payload.size());
	BinaryDeserializer payload(stream);
	payload.Begin();
	if (payload.ReadProperty<CatalogType>(100, "type") != type) {
		throw SerializationException("Quantified catalog definition has the wrong entry type");
	}
	auto storage_version = payload.ReadProperty<StorageVersion>(101, "target");
	if (storage_version == StorageVersion::INVALID || storage_version >= StorageVersion::V2_1_0) {
		throw SerializationException("Quantified catalog definition has an invalid storage version");
	}
	SerializationOptions portable;
	portable.storage_compatibility = StorageCompatibility::FromIndex(storage_version);
	if (type == CatalogType::VIEW_ENTRY) {
		auto query = payload.ReadProperty<unique_ptr<SelectStatement>>(102, "query");
		auto aliases = payload.ReadProperty<vector<Identifier>>(103, "aliases");
		auto &view = Cast<CreateViewInfo>();
		if (!query || !query->node || !view.query || !SelectNode::HasListQuantifier(*query->node)) {
			throw SerializationException("Quantified catalog definition is missing its view query");
		}
		if (LowerCatalogDefinition(*query, portable)->Equals(*view.query)) {
			view.query = std::move(query);
			view.aliases = std::move(aliases);
		}
	} else {
		auto macros = payload.ReadProperty<vector<unique_ptr<MacroFunction>>>(104, "macros");
		vector<unique_ptr<MacroFunction>> lowered;
		for (auto &macro : macros) {
			if (!macro || macro->type != MacroType::TABLE_MACRO || !macro->Cast<TableMacroFunction>().query_node) {
				throw SerializationException("Quantified catalog definition contains an invalid table macro");
			}
			lowered.push_back(LowerCatalogDefinition(*macro, portable));
		}
		vector<unique_ptr<QueryNode>> corrected_queries(macros.size());
		// Match current overloads by AST because older writers may reorder unordered fields.
		for (auto &macro : Cast<CreateMacroInfo>().macros) {
			auto &query = macro->Cast<TableMacroFunction>().query_node;
			if (!query) {
				continue;
			}
			for (idx_t i = 0; i < lowered.size(); i++) {
				if (!macros[i] || !SameTableMacroSignature(*lowered[i], *macro)) {
					continue;
				}
				auto &lowered_query = lowered[i]->Cast<TableMacroFunction>().query_node;
				if (!query->Equals(lowered_query.get())) {
					if (storage_version != StorageVersion::V2_0_0) {
						continue;
					}
					// Earlier writers stored NULL-corrected subqueries alongside the typed definition.
					if (!corrected_queries[i]) {
						corrected_queries[i] =
						    LowerCatalogDefinition(*macros[i]->Cast<TableMacroFunction>().query_node, portable);
					}
					if (!query->Equals(corrected_queries[i].get())) {
						continue;
					}
				}
				macro = std::move(macros[i]);
				break;
			}
		}
	}
	payload.End();
	if (stream.GetPosition() != stream.GetCapacity()) {
		throw SerializationException("Quantified catalog definition has trailing data");
	}
	tags.erase(entry);
}

//! PRIMARY KEY, UNIQUE and FOREIGN KEY constraints are backed by indexes
static bool HasIndexConstraint(const CreateTableInfo &info) {
	for (auto &constraint : info.constraints) {
		if (constraint->type != ConstraintType::NOT_NULL && constraint->type != ConstraintType::CHECK) {
			return true;
		}
	}
	return false;
}

DatabaseModificationType CreateInfo::GetModifications() const {
	switch (type) {
	case CatalogType::TABLE_ENTRY: {
		auto &table_info = Cast<CreateTableInfo>();
		// FIXME: temporary, until tables with indexes run alongside checkpoints as well
		if (HasIndexConstraint(table_info)) {
			return DatabaseModificationType::CREATE_CATALOG_ENTRY;
		}
		// no checkpoint lock, but like INSERT ... SELECT, CREATE TABLE AS keeps checkpoints from vacuuming meanwhile
		if (table_info.query) {
			return DatabaseModificationType::INSERT_DATA;
		}
		return DatabaseModificationType();
	}
	case CatalogType::INDEX_ENTRY:
		return DatabaseModificationType::CREATE_CATALOG_ENTRY;
	default:
		return DatabaseModificationType();
	}
}

void CreateInfo::CopyProperties(CreateInfo &other) const {
	other.type = type;
	other.SetQualifiedName(GetQualifiedName());
	other.on_conflict = on_conflict;
	other.temporary = temporary;
	other.internal = internal;
	other.extension_name = extension_name;
	other.sql = sql;
	other.dependencies = dependencies;
	other.comment = comment;
	other.tags = tags;
}

unique_ptr<AlterInfo> CreateInfo::GetAlterInfo() const {
	throw NotImplementedException("GetAlterInfo not implemented for this type");
}

void CreateInfo::StripCatalogQualification() {
	qualified_name.StripCatalog();
}

string CreateInfo::QualifiedNameToString() const {
	if (!temporary) {
		return qualified_name.ToString(QualifiedNameToStringMode::HIDE_DEFAULT_SCHEMA);
	}
	// for temporary entries the catalog is implied, so it is omitted from the rendered name
	auto name = qualified_name;
	name.StripCatalog();
	return name.ToString(QualifiedNameToStringMode::HIDE_DEFAULT_SCHEMA);
}

string CreateInfo::GetCreatePrefix(const string &entry) const {
	string prefix = "CREATE";
	if (on_conflict == OnCreateConflict::REPLACE_ON_CONFLICT) {
		prefix += " OR REPLACE";
	}
	if (temporary) {
		prefix += " TEMP";
	}
	prefix += " " + entry + " ";

	if (on_conflict == OnCreateConflict::IGNORE_ON_CONFLICT) {
		prefix += " IF NOT EXISTS ";
	}
	return prefix;
}

} // namespace duckdb
