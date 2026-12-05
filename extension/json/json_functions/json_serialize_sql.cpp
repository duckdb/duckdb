#include "duckdb/main/context.hpp"
#include "duckdb/execution/expression_executor.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/legacy_case.hpp"
#include "duckdb/main/connection.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/parser/parsed_data/create_pragma_function_info.hpp"
#include "duckdb/parser/parser.hpp"
#include "json_deserializer.hpp"
#include "json_functions.hpp"
#include "json_serializer.hpp"
#include "duckdb/parser/parsed_expression_iterator.hpp"
#include "duckdb/parser/query_node/select_node.hpp"
#include "duckdb/parser/quantified_list_json.hpp"
#include "duckdb/parser/literal.hpp"

namespace duckdb {

static constexpr const char *LIST_QUANTIFIER_DEFINITION = "list_quantifier_definition_v1";

static SerializationOptions JsonSqlOptions(SelectStatement &select, const StorageCompatibility &compatibility) {
	SerializationOptions options;
	options.storage_compatibility = compatibility;
	if (options.storage_compatibility.Compare(StorageVersion::V2_0_0) &&
	    !options.storage_compatibility.Compare(StorageVersion::V2_1_0)) {
		// v2.0 readers ignore the additive LATERAL field but need the searched CASE representation.
		LegacyCase::Normalize(*select.node);
		options.storage_compatibility.storage_version = StorageVersion::V2_1_0;
	}
	return options;
}

struct JsonSerializeBindData : public FunctionData {
	bool skip_if_null = false;
	bool skip_if_empty = false;
	bool skip_if_default = false;
	bool format = false;

	JsonSerializeBindData(bool skip_if_null_p, bool skip_if_empty_p, bool skip_if_default_p, bool format_p)
	    : skip_if_null(skip_if_null_p), skip_if_empty(skip_if_empty_p), skip_if_default(skip_if_default_p),
	      format(format_p) {
	}

public:
	unique_ptr<FunctionData> Copy() const override {
		return make_uniq<JsonSerializeBindData>(skip_if_null, skip_if_empty, skip_if_default, format);
	}
	bool Equals(const FunctionData &other_p) const override {
		return true;
	}
};

static unique_ptr<FunctionData> JsonSerializeBind(BindScalarFunctionInput &input) {
	auto &arguments = input.GetArguments();
	if (arguments.empty()) {
		throw BinderException("json_serialize_sql takes at least one argument");
	}

	if (arguments[0]->GetReturnType() != LogicalType::VARCHAR) {
		throw InvalidTypeException("json_serialize_sql first argument must be a VARCHAR");
	}

	// Optional arguments

	bool skip_if_null = false;
	bool skip_if_empty = false;
	bool skip_if_default = false;
	bool format = false;

	for (idx_t i = 1; i < arguments.size(); i++) {
		auto &arg = arguments[i];
		auto &alias = arg->GetAlias();
		if (alias == "skip_null") {
			if (arg->GetReturnType().id() != LogicalTypeId::BOOLEAN) {
				throw BinderException("json_serialize_sql: 'skip_null' argument must be a boolean");
			}
			skip_if_null = BooleanValue::Get(input.GetConstant(i));
		} else if (alias == "skip_empty") {
			if (arg->GetReturnType().id() != LogicalTypeId::BOOLEAN) {
				throw BinderException("json_serialize_sql: 'skip_empty' argument must be a boolean");
			}
			skip_if_empty = BooleanValue::Get(input.GetConstant(i));
		} else if (alias == "format") {
			if (arg->GetReturnType().id() != LogicalTypeId::BOOLEAN) {
				throw BinderException("json_serialize_sql: 'format' argument must be a boolean");
			}
			format = BooleanValue::Get(input.GetConstant(i));
		} else if (alias == "skip_default") {
			if (arg->GetReturnType().id() != LogicalTypeId::BOOLEAN) {
				throw BinderException("json_serialize_sql: 'skip_default' argument must be a boolean");
			}
			skip_if_default = BooleanValue::Get(input.GetConstant(i));
		} else {
			throw BinderException(StringUtil::Format("json_serialize_sql: Unknown argument %s", alias));
		}
	}
	return make_uniq<JsonSerializeBindData>(skip_if_null, skip_if_empty, skip_if_default, format);
}

static yyjson_mut_val *SerializeJsonSelect(SelectStatement &select, yyjson_mut_doc *doc,
                                           const JsonSerializeBindData &info, const StorageCompatibility &target) {
	auto options = JsonSqlOptions(select, target);
	if (target.GetStorageVersionCompatibility() == StorageVersion::V2_0_0) {
		JsonSerializer serializer(doc, info.skip_if_null, info.skip_if_empty, info.skip_if_default, options);
		QuantifiedListJson context;
		serializer.GetSerializationData().SetCustom(context);
		select.Serialize(serializer);
		return serializer.GetRootObject();
	}
	auto statement =
	    JsonSerializer::Serialize(select, doc, info.skip_if_null, info.skip_if_empty, info.skip_if_default, options);
	if (options.storage_compatibility.CanPersistListQuantifier() ||
	    !SelectNode::NeedsQuantifiedListDefinition(*select.node)) {
		return statement;
	}

	// Keep the portable statement readable by older engines. Current readers can recover its inferred names.
	auto definition = yyjson_mut_obj(doc);
	yyjson_mut_obj_add_strcpy(doc, definition, "storage_version", target.duckdb_version.c_str());
	yyjson_mut_obj_add_bool(doc, definition, "skip_null", info.skip_if_null);
	yyjson_mut_obj_add_bool(doc, definition, "skip_empty", info.skip_if_empty);
	yyjson_mut_obj_add_bool(doc, definition, "skip_default", info.skip_if_default);
	options.storage_compatibility = StorageCompatibility::FromIndex(StorageVersion::V2_1_0);
	auto typed =
	    JsonSerializer::Serialize(select, doc, info.skip_if_null, info.skip_if_empty, info.skip_if_default, options);
	yyjson_mut_obj_add_val(doc, definition, "statement", typed);
	yyjson_mut_obj_add_val(doc, statement, LIST_QUANTIFIER_DEFINITION, definition);
	return statement;
}

static void JsonSerializeFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	auto &local_state = JSONFunctionLocalState::ResetAndGet(state);
	auto alc = local_state.json_allocator->GetYYAlc();
	const auto &inputs = args.data[0];

	auto &func_expr = state.expr.Cast<BoundFunctionExpression>();
	const auto &info = func_expr.BindInfo()->Cast<JsonSerializeBindData>();

	auto &heap = StringVector::GetStringHeap(result);
	UnaryExecutor::Execute<string_t, string_t>(inputs, result, [&](string_t input) {
		auto doc = JSONCommon::CreateDocument(alc);
		auto result_obj = yyjson_mut_obj(doc);
		yyjson_mut_doc_set_root(doc, result_obj);

		try {
			Parser parser(state.GetClientContext());
			parser.ParseQuery(input.GetString());

			auto statements_arr = yyjson_mut_arr(doc);
			const auto &compatibility = state.GetContext().GetDatabase().config.options.storage_compatibility;
			const auto target = compatibility.manually_set ? compatibility : StorageCompatibility::Latest();

			for (auto &statement : parser.statements) {
				if (statement->type != StatementType::SELECT_STATEMENT) {
					throw NotImplementedException("Only SELECT statements can be serialized to json!");
				}
				auto &select = statement->Cast<SelectStatement>();

				yyjson_mut_arr_append(statements_arr, SerializeJsonSelect(select, doc, info, target));
			}

			yyjson_mut_obj_add_false(doc, result_obj, "error");
			yyjson_mut_obj_add_val(doc, result_obj, "statements", statements_arr);
			size_t len_size_t;
			auto data = yyjson_mut_val_write_opts(result_obj,
			                                      info.format ? JSONCommon::WRITE_PRETTY_FLAG : JSONCommon::WRITE_FLAG,
			                                      alc, &len_size_t, nullptr);
			idx_t len = len_size_t;
			if (data == nullptr) {
				throw SerializationException(
				    "Failed to serialize json, perhaps the query contains invalid utf8 characters?");
			}
			return heap.AddString(data, len);

		} catch (std::exception &ex) {
			ErrorData error(ex);
			if (error.Type() == ExceptionType::OUT_OF_MEMORY) {
				throw;
			}
			yyjson_mut_obj_add_true(doc, result_obj, "error");
			yyjson_mut_obj_add_strcpy(doc, result_obj, "error_type",
			                          StringUtil::Lower(Exception::ExceptionTypeToString(error.Type())).c_str());
			yyjson_mut_obj_add_strcpy(doc, result_obj, "error_message", error.RawMessage().c_str());
			// add extra info
			for (auto &entry : error.ExtraInfo()) {
				yyjson_mut_obj_add_strcpy(doc, result_obj, entry.first.c_str(), entry.second.c_str());
			}

			size_t len_size_t;
			auto data = yyjson_mut_val_write_opts(result_obj,
			                                      info.format ? JSONCommon::WRITE_PRETTY_FLAG : JSONCommon::WRITE_FLAG,
			                                      alc, &len_size_t, nullptr);
			idx_t len = len_size_t;
			return heap.AddString(data, len);
		}
	});
}

ScalarFunctionSet JSONFunctions::GetSerializeSqlFunction() {
	ScalarFunctionSet set("json_serialize_sql");

	ScalarFunction func({}, LogicalType::JSON(), JsonSerializeFunction, JsonSerializeBind, nullptr,
	                    JSONFunctionLocalState::Init);
	func.GetProperties().SetRequiresExpressionNames(true);
	// the statement is parsed with the parser options of the session
	func.SetStability(FunctionStability::CONSISTENT_WITHIN_QUERY);

	func.GetSignature()
	    .AddParameter("sql", LogicalType::VARCHAR)
	    .AddParameter("skip_null", LogicalType::BOOLEAN, Value::BOOLEAN(false))
	    .AddParameter("skip_empty", LogicalType::BOOLEAN, Value::BOOLEAN(false))
	    .AddParameter("skip_default", LogicalType::BOOLEAN, Value::BOOLEAN(false))
	    .AddParameter("format", LogicalType::BOOLEAN, Value::BOOLEAN(false));

	set.AddFunction(std::move(func));

	return set;
}

//----------------------------------------------------------------------
// JSON DESERIALIZE
//----------------------------------------------------------------------
static unique_ptr<SelectStatement> ReadJsonSelectStatement(yyjson_val *statement, const yyjson_doc_ptr &doc,
                                                           const DeserializationPolicy &policy) {
	JsonDeserializer deserializer(statement, doc);
	QuantifiedListJson list_syntax;
	deserializer.GetSerializationData().SetCustom(list_syntax);
	deserializer.SetPolicy(policy);
	return SelectStatement::Deserialize(deserializer);
}

static bool PortableJsonMatches(yyjson_mut_val *original, yyjson_mut_val *regenerated);

static bool UnorderedJsonArrayMatches(yyjson_mut_val *original, yyjson_mut_val *regenerated) {
	if (!yyjson_mut_is_arr(original) || yyjson_mut_arr_size(original) != yyjson_mut_arr_size(regenerated)) {
		return false;
	}
	vector<yyjson_mut_val *> remaining;
	auto input = yyjson_mut_arr_iter_with(original);
	while (auto item = yyjson_mut_arr_iter_next(&input)) {
		remaining.push_back(item);
	}
	auto output = yyjson_mut_arr_iter_with(regenerated);
	while (auto item = yyjson_mut_arr_iter_next(&output)) {
		auto match = std::find_if(remaining.begin(), remaining.end(),
		                          [&](yyjson_mut_val *value) { return PortableJsonMatches(value, item); });
		if (match == remaining.end()) {
			return false;
		}
		*match = remaining.back();
		remaining.pop_back();
	}
	return remaining.empty();
}

static bool PortableJsonMatches(yyjson_mut_val *original, yyjson_mut_val *regenerated) {
	if (yyjson_mut_is_obj(regenerated)) {
		if (!yyjson_mut_is_obj(original) || yyjson_mut_obj_size(original) != yyjson_mut_obj_size(regenerated)) {
			return false;
		}
		// Star modifiers and named parameters serialize unordered collections as JSON arrays.
		const auto is_star = yyjson_mut_equals_str(yyjson_mut_obj_get(regenerated, "class"), "STAR");
		auto properties = yyjson_mut_obj_iter_with(regenerated);
		while (auto key = yyjson_mut_obj_iter_next(&properties)) {
			auto property = yyjson_mut_obj_iter_get_val(key);
			auto input = yyjson_mut_obj_getn(original, yyjson_mut_get_str(key), yyjson_mut_get_len(key));
			const auto star_modifier =
			    is_star &&
			    (yyjson_mut_equals_str(key, "exclude_list") || yyjson_mut_equals_str(key, "qualified_exclude_list") ||
			     yyjson_mut_equals_str(key, "replace_list") || yyjson_mut_equals_str(key, "rename_list"));
			const auto unordered =
			    yyjson_mut_is_arr(property) && (star_modifier || yyjson_mut_equals_str(key, "named_param_map"));
			if (unordered ? !UnorderedJsonArrayMatches(input, property) : !PortableJsonMatches(input, property)) {
				return false;
			}
		}
		return true;
	}
	if (yyjson_mut_is_arr(regenerated)) {
		if (!yyjson_mut_is_arr(original) || yyjson_mut_arr_size(original) != yyjson_mut_arr_size(regenerated)) {
			return false;
		}
		auto input = yyjson_mut_arr_iter_with(original);
		auto output = yyjson_mut_arr_iter_with(regenerated);
		while (auto item = yyjson_mut_arr_iter_next(&output)) {
			if (!PortableJsonMatches(yyjson_mut_arr_iter_next(&input), item)) {
				return false;
			}
		}
		return true;
	}
	return yyjson_mut_equals(original, regenerated);
}

static unique_ptr<SelectStatement> TryReadQuantifiedDefinition(yyjson_val *statement, const yyjson_doc_ptr &doc,
                                                               yyjson_alc *alc, const DeserializationPolicy &policy) {
	auto definition = yyjson_obj_get(statement, LIST_QUANTIFIER_DEFINITION);
	auto typed = yyjson_obj_get(definition, "statement");
	auto storage_version = yyjson_obj_get(definition, "storage_version");
	auto skip_null = yyjson_obj_get(definition, "skip_null");
	auto skip_empty = yyjson_obj_get(definition, "skip_empty");
	auto skip_default = yyjson_obj_get(definition, "skip_default");
	if (!yyjson_is_obj(typed) || !yyjson_is_str(storage_version) || !yyjson_is_bool(skip_null) ||
	    !yyjson_is_bool(skip_empty) || !yyjson_is_bool(skip_default)) {
		return nullptr;
	}
	auto version = yyjson_get_str(storage_version);
	auto storage_index = GetStorageVersion(version);
	if (storage_index == StorageVersion::INVALID || storage_index >= StorageVersion::V2_1_0) {
		return nullptr;
	}
	try {
		auto candidate = ReadJsonSelectStatement(typed, doc, policy);
		if (!candidate->node || !SelectNode::NeedsQuantifiedListDefinition(*candidate->node)) {
			return nullptr;
		}
		auto options = JsonSqlOptions(*candidate, StorageCompatibility::FromString(version));

		// Compare the whole portable statement, including aliases and parameters, before using the typed definition.
		auto comparison_doc = JSONCommon::CreateDocument(alc);
		auto original = yyjson_val_mut_copy(comparison_doc, statement);
		yyjson_mut_obj_remove_key(original, LIST_QUANTIFIER_DEFINITION);
		auto regenerated =
		    JsonSerializer::Serialize(*candidate, comparison_doc, yyjson_get_bool(skip_null),
		                              yyjson_get_bool(skip_empty), yyjson_get_bool(skip_default), options);
		if (PortableJsonMatches(original, regenerated)) {
			return candidate;
		}
	} catch (const ParserException &) {
		return nullptr;
	} catch (const SerializationException &) {
		return nullptr;
	} catch (const NotImplementedException &) {
		return nullptr;
	}
	return nullptr;
}

static vector<unique_ptr<SelectStatement>> DeserializeSelectStatement(string_t input, yyjson_alc *alc) {
	auto doc = yyjson_doc_ptr(JSONCommon::ReadDocument(input, JSONCommon::READ_FLAG, alc));
	if (!doc) {
		throw ParserException("Could not parse json");
	}
	auto root = doc->root;
	auto err = yyjson_obj_get(root, "error");
	if (err && yyjson_is_true(err)) {
		auto err_type = yyjson_obj_get(root, "error_type");
		auto err_msg = yyjson_obj_get(root, "error_message");
		if (err_type && err_msg) {
			throw ParserException("Error parsing json: %s: %s", yyjson_get_str(err_type), yyjson_get_str(err_msg));
		}
		throw ParserException(
		    "Error parsing json, expected error property to contain 'error_type' and 'error_message'");
	}

	auto statements = yyjson_obj_get(root, "statements");
	if (!statements || !yyjson_is_arr(statements)) {
		throw ParserException("Error parsing json: no statements array");
	}
	auto size = yyjson_arr_size(statements);
	if (size == 0) {
		throw ParserException("Error parsing json: no statements");
	}

	DeserializationPolicy policy;
	policy.Disallow(LogicalTypeId::POINTER);
	policy.Disallow(LiteralKind::POINTER);

	vector<unique_ptr<SelectStatement>> result;

	idx_t idx;
	idx_t max;
	yyjson_val *stmt_json;
	yyjson_arr_foreach(statements, idx, max, stmt_json) {
		auto stmt = ReadJsonSelectStatement(stmt_json, doc, policy);
		if (!stmt->node) {
			throw ParserException("Error parsing json: no select node found in json");
		}
		auto quantified = TryReadQuantifiedDefinition(stmt_json, doc, alc, policy);
		if (quantified) {
			stmt = std::move(quantified);
		}
		ParsedExpressionIterator::EnumerateQueryNodeChildren(*stmt->node, [](unique_ptr<ParsedExpression> &child) {
			if (!child) {
				throw ParserException("Error parsing json: null expression found in json");
			}
		});
		result.push_back(std::move(stmt));
	}

	return result;
}

//----------------------------------------------------------------------
// JSON DESERIALIZE SQL FUNCTION
//----------------------------------------------------------------------
static void JsonDeserializeFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	auto &local_state = JSONFunctionLocalState::ResetAndGet(state);
	auto alc = local_state.json_allocator->GetYYAlc();
	const auto &inputs = args.data[0];

	auto &heap = StringVector::GetStringHeap(result);
	UnaryExecutor::Execute<string_t, string_t>(inputs, result, [&](string_t input) {
		auto stmts = DeserializeSelectStatement(input, alc);
		// Combine all statements into a single semicolon separated string
		string str;
		for (idx_t i = 0; i < stmts.size(); i++) {
			if (i > 0) {
				str += "; ";
			}
			str += stmts[i]->ToString();
		}

		return heap.AddString(str);
	});
}

ScalarFunctionSet JSONFunctions::GetDeserializeSqlFunction() {
	ScalarFunctionSet set("json_deserialize_sql");
	auto function = ScalarFunction({}, LogicalType::VARCHAR, JsonDeserializeFunction, nullptr, nullptr,
	                               JSONFunctionLocalState::Init);
	function.GetSignature().AddParameter("json", LogicalType::JSON());
	function.SetFallible();
	set.AddFunction(std::move(function));
	return set;
}

//----------------------------------------------------------------------
// JSON EXECUTE SERIALIZED SQL (PRAGMA)
//----------------------------------------------------------------------
static string ExecuteJsonSerializedSqlPragmaFunction(ClientContext &context, const FunctionParameters &parameters) {
	JSONFunctionLocalState local_state(context.GetContext());
	auto alc = local_state.json_allocator->GetYYAlc();

	if (parameters.values[0].IsNull()) {
		throw BinderException("json_execute_serialized_sql cannot execute NULL plan");
	}

	auto input = parameters.values[0].GetValueUnsafe<string_t>();
	auto stmts = DeserializeSelectStatement(input, alc);
	if (stmts.size() != 1) {
		throw BinderException("json_execute_serialized_sql pragma expects exactly one statement");
	}
	return stmts[0]->ToString();
}

PragmaFunctionSet JSONFunctions::GetExecuteJsonSerializedSqlPragmaFunction() {
	return PragmaFunctionSet(
	    PragmaFunction::PragmaCall("json_execute_serialized_sql", ExecuteJsonSerializedSqlPragmaFunction,
	                               FunctionSignature().AddPositionalOnly("serialized_sql", LogicalType::VARCHAR)));
}

//----------------------------------------------------------------------
// JSON EXECUTE SERIALIZED SQL (TABLE FUNCTION)
//----------------------------------------------------------------------
struct ExecuteSqlTableFunction {
	struct BindData : public TableFunctionData {
		unique_ptr<QueryNode> node;
		string query;
		vector<Identifier> names;
		vector<LogicalType> types;
		unique_ptr<Connection> con;

		bool SupportStatementCache() const override {
			return false;
		}
	};

	// The result is scan state, not bind state: a scan can be initialized multiple times (e.g. per recursive
	// CTE iteration) and must produce the full result each time.
	struct State : public GlobalTableFunctionState {
		unique_ptr<QueryResult> result;
	};

	static unique_ptr<GlobalTableFunctionState> Init(ClientContext &context, TableFunctionInitInput &input) {
		return make_uniq<State>();
	}

	static unique_ptr<FunctionData> Bind(ClientContext &context, TableFunctionBindInput &input,
	                                     vector<LogicalType> &return_types, vector<Identifier> &names) {
		JSONFunctionLocalState local_state(context.GetContext());
		auto alc = local_state.json_allocator->GetYYAlc();

		auto result = make_uniq<BindData>();

		result->con = make_uniq<Connection>(*context.db);
		if (input.inputs[0].IsNull()) {
			throw BinderException("json_execute_serialized_sql cannot execute NULL plan");
		}
		auto serialized = input.inputs[0].GetValueUnsafe<string>();
		auto stmts = DeserializeSelectStatement(serialized, alc);
		if (stmts.size() != 1) {
			throw BinderException("json_execute_serialized_sql expects exactly one statement");
		}
		result->query = stmts[0]->ToString();
		result->node = std::move(stmts[0]->node);

		// without query text, a prepare error keeps its position for the outer query to report
		auto statement = make_uniq<SelectStatement>();
		statement->node = result->node->Copy();
		auto prepared = result->con->Prepare(std::move(statement));
		if (prepared->HasError()) {
			prepared->GetErrorObject().Throw();
		}
		// a parameter whose type stays open leaves the result unknown, one with a type shows as an expected type
		if (!prepared->MetadataAvailable() || !prepared->GetExpectedParameterTypes().empty()) {
			throw BinderException("json_execute_serialized_sql cannot execute a statement with parameters");
		}
		result->names = prepared->GetNames();
		result->types = prepared->GetTypes();
		return_types = result->types;
		names = result->names;
		return std::move(result);
	}

	static void Function(ClientContext &context, TableFunctionInput &data_p, DataChunk &output) {
		auto &data = data_p.bind_data->Cast<BindData>();
		auto &state = data_p.global_state->Cast<State>();
		if (!state.result) {
			auto statement = make_uniq<SelectStatement>();
			statement->node = data.node->Copy();
			statement->query = data.query;
			auto result = data.con->context->RunInternalStatement(std::move(statement), QueryParameters());
			result->ThrowIfError();
			if (result->GetTypes() != data.types || result->GetNames() != data.names) {
				string error = "Result mismatch in query!\nExpected the following columns: [";
				for (idx_t i = 0; i < data.types.size(); i++) {
					error += i == 0 ? "" : ", ";
					error += data.names[i] + " " + data.types[i].ToString();
				}
				error += "]\nBut result contained the following: ";
				for (idx_t i = 0; i < result->GetTypes().size(); i++) {
					error += i == 0 ? "[" : ", ";
					error += result->ColumnName(i) + " " + result->GetTypes()[i].ToString();
				}
				error += "]";
				if (result->GetNames() != data.names) {
					error +=
					    "\nIf no table or view the statement reads changed since it was bound, an unaliased expression "
					    "may have been named differently at bind and at run; an alias keeps its name stable.";
				}
				ErrorData(error).Throw();
			}
			state.result = std::move(result);
		}
		auto result_chunk = state.result->Fetch();
		if (!result_chunk) {
			return;
		}
		output.Move(*result_chunk);
	}
};

TableFunctionSet JSONFunctions::GetExecuteJsonSerializedSqlFunction() {
	TableFunction func("json_execute_serialized_sql",
	                   FunctionSignature().AddPositionalOnly("serialized_sql", LogicalType::VARCHAR),
	                   ExecuteSqlTableFunction::Function, ExecuteSqlTableFunction::Bind, ExecuteSqlTableFunction::Init);
	return TableFunctionSet(func);
}

} // namespace duckdb
