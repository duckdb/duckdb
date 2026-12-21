#include "duckdb/common/enum_util.hpp"
#include "duckdb/common/enums/logical_operator_type.hpp"
#include "duckdb/common/storage_compatibility.hpp"
#include "duckdb/execution/column_binding_resolver.hpp"
#include "duckdb/execution/expression_executor.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/main/connection.hpp"
#include "duckdb/optimizer/optimizer.hpp"
#include "duckdb/parser/parsed_data/create_pragma_function_info.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/planner/logical_plan_sql_exporter.hpp"
#include "duckdb/planner/logical_plan_verifier.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/bound_parameter_map.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/planner/logical_operator_visitor.hpp"
#include "duckdb/planner/planner.hpp"
#include "json_common.hpp"
#include "json_deserializer.hpp"
#include "json_functions.hpp"
#include "json_serializer.hpp"

namespace duckdb {

//-----------------------------------------------------------------------------
// json_serialize_plan
//-----------------------------------------------------------------------------
struct JsonSerializePlanBindData : public FunctionData {
	bool skip_if_null = false;
	bool skip_if_empty = false;
	bool skip_if_default = false;
	bool format = false;
	bool optimize = false;
	bool resolve_bindings = true;

	JsonSerializePlanBindData(bool skip_if_null_p, bool skip_if_empty_p, bool skip_if_default_p, bool format_p,
	                          bool optimize_p, bool resolve_bindings_p)
	    : skip_if_null(skip_if_null_p), skip_if_empty(skip_if_empty_p), skip_if_default(skip_if_default_p),
	      format(format_p), optimize(optimize_p), resolve_bindings(resolve_bindings_p) {
	}

public:
	unique_ptr<FunctionData> Copy() const override {
		return make_uniq<JsonSerializePlanBindData>(skip_if_null, skip_if_empty, skip_if_default, format, optimize,
		                                            resolve_bindings);
	}
	bool Equals(const FunctionData &other_p) const override {
		return true;
	}
};

static unique_ptr<FunctionData> JsonSerializePlanBind(BindScalarFunctionInput &input) {
	auto &arguments = input.GetArguments();
	if (arguments.empty()) {
		throw BinderException("json_serialize_plan takes at least one argument");
	}

	if (arguments[0]->GetReturnType() != LogicalType::VARCHAR) {
		throw InvalidTypeException("json_serialize_plan first argument must be a VARCHAR");
	}

	// Optional arguments
	bool skip_if_null = false;
	bool skip_if_empty = false;
	bool skip_if_default = false;
	bool format = false;
	bool optimize = false;
	bool resolve_bindings = true;

	for (idx_t i = 1; i < arguments.size(); i++) {
		auto &arg = arguments[i];
		auto &alias = arg->GetAlias();
		if (alias == "skip_null") {
			if (arg->GetReturnType().id() != LogicalTypeId::BOOLEAN) {
				throw BinderException("json_serialize_plan: 'skip_null' argument must be a boolean");
			}
			skip_if_null = BooleanValue::Get(input.GetConstant(i));
		} else if (alias == "skip_empty") {
			if (arg->GetReturnType().id() != LogicalTypeId::BOOLEAN) {
				throw BinderException("json_serialize_plan: 'skip_empty' argument must be a boolean");
			}
			skip_if_empty = BooleanValue::Get(input.GetConstant(i));
		} else if (alias == "skip_default") {
			if (arg->GetReturnType().id() != LogicalTypeId::BOOLEAN) {
				throw BinderException("json_serialize_plan: 'skip_default' argument must be a boolean");
			}
			skip_if_default = BooleanValue::Get(input.GetConstant(i));
		} else if (alias == "format") {
			if (arg->GetReturnType().id() != LogicalTypeId::BOOLEAN) {
				throw BinderException("json_serialize_plan: 'format' argument must be a boolean");
			}
			format = BooleanValue::Get(input.GetConstant(i));
		} else if (alias == "optimize") {
			if (arg->GetReturnType().id() != LogicalTypeId::BOOLEAN) {
				throw BinderException("json_serialize_plan: 'optimize' argument must be a boolean");
			}
			optimize = BooleanValue::Get(input.GetConstant(i));
		} else if (alias == "resolve_bindings") {
			if (arg->GetReturnType().id() != LogicalTypeId::BOOLEAN) {
				throw BinderException("json_serialize_plan: 'resolve_bindings' argument must be a boolean");
			}
			resolve_bindings = BooleanValue::Get(input.GetConstant(i));
		} else {
			throw BinderException(StringUtil::Format("json_serialize_plan: Unknown argument %s", alias));
		}
	}
	return make_uniq<JsonSerializePlanBindData>(skip_if_null, skip_if_empty, skip_if_default, format, optimize,
	                                            resolve_bindings);
}

static bool OperatorSupportsSerialization(LogicalOperator &op, string &operator_name) {
	for (auto &child : op.children) {
		if (!OperatorSupportsSerialization(*child, operator_name)) {
			return false;
		}
	}
	// a scan that is bound again from its arguments is enough for a plan that is read, not run in place
	auto supported = op.type == LogicalOperatorType::LOGICAL_GET ? op.Cast<LogicalGet>().SupportRebindSerialization()
	                                                             : op.SupportSerialization();
	if (!supported) {
		operator_name = EnumUtil::ToString(op.type);
	}
	return supported;
}

//! A scan whose function asks for it is written as its call, the reader of the document binds it again
static void WriteScansByCall(LogicalOperator &op) {
	for (auto &child : op.children) {
		WriteScansByCall(*child);
	}
	if (op.type != LogicalOperatorType::LOGICAL_GET) {
		return;
	}
	auto &get = op.Cast<LogicalGet>();
	if (get.function.serialize_as_call && get.function.HasBindCallback()) {
		get.function.SetSerializeCallback(nullptr);
		get.function.SetDeserializeCallback(nullptr);
	}
}

static void JsonSerializePlanFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	auto &local_state = JSONFunctionLocalState::ResetAndGet(state);
	auto alc = local_state.json_allocator->GetYYAlc();
	const auto &inputs = args.data[0];

	auto &func_expr = state.expr.Cast<BoundFunctionExpression>();
	const auto &info = func_expr.BindInfo()->Cast<JsonSerializePlanBindData>();

	if (!state.HasClientContext()) {
		throw InvalidInputException("json_serialize_plan: No client context available");
	}
	auto &context = state.GetClientContext();

	auto &heap = StringVector::GetStringHeap(result);
	UnaryExecutor::Execute<string_t, string_t>(inputs, result, [&](string_t input) {
		auto doc = JSONCommon::CreateDocument(alc);
		auto result_obj = yyjson_mut_obj(doc);
		yyjson_mut_doc_set_root(doc, result_obj);

		try {
			Parser parser(state.GetClientContext());
			parser.ParseQuery(input.GetString());
			auto plans_arr = yyjson_mut_arr(doc);

			for (auto &statement : parser.statements) {
				auto stmt = std::move(statement);

				Planner planner(context);
				planner.CreatePlan(std::move(stmt));
				auto plan = std::move(planner.plan);
				if (!plan) {
					throw InvalidInputException("json_serialize_plan: statement cannot be planned, parameters need "
					                            "to have a known value to serialize the plan");
				}

				if (info.optimize && plan->RequireOptimizer()) {
					Optimizer optimizer(*planner.binder, context);
					plan = optimizer.Optimize(std::move(plan));
				}

				LogicalPlanVerifier::Verify(context, *plan);
				plan->ResolveOperatorTypes();
				if (info.resolve_bindings) {
					// resolve column references to positions in the child's output, as physical planning does
					ColumnBindingResolver resolver;
					resolver.VisitOperator(*plan);
				}

				string operator_name;
				if (!OperatorSupportsSerialization(*plan, operator_name)) {
					throw InvalidInputException("Operator '%s' does not support serialization", operator_name);
				}

				// plan inspection needs the complete current representation, not the default
				// storage compatibility
				SerializationOptions serialization_options;
				serialization_options.storage_compatibility = StorageCompatibility::Latest();
				WriteScansByCall(*plan);
				auto plan_json = JsonSerializer::Serialize(*plan, doc, info.skip_if_null, info.skip_if_empty,
				                                           info.skip_if_default, std::move(serialization_options));
				yyjson_mut_arr_append(plans_arr, plan_json);
			}

			yyjson_mut_obj_add_false(doc, result_obj, "error");
			yyjson_mut_obj_add_val(doc, result_obj, "plans", plans_arr);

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
			// error type and message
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

ScalarFunctionSet JSONFunctions::GetSerializePlanFunction() {
	ScalarFunctionSet set("json_serialize_plan");

	ScalarFunction func({}, LogicalType::JSON(), JsonSerializePlanFunction, JsonSerializePlanBind, nullptr,
	                    JSONFunctionLocalState::Init);
	func.GetProperties().SetRequiresExpressionNames(true);
	// the plan depends on the catalog and the data at the time of the query
	func.SetStability(FunctionStability::CONSISTENT_WITHIN_QUERY);

	func.GetSignature()
	    .AddParameter("sql", LogicalType::VARCHAR)
	    .AddParameter("skip_null", LogicalType::BOOLEAN, Value::BOOLEAN(false))
	    .AddParameter("skip_empty", LogicalType::BOOLEAN, Value::BOOLEAN(false))
	    .AddParameter("skip_default", LogicalType::BOOLEAN, Value::BOOLEAN(false))
	    .AddParameter("format", LogicalType::BOOLEAN, Value::BOOLEAN(false))
	    .AddParameter("optimize", LogicalType::BOOLEAN, Value::BOOLEAN(false))
	    .AddParameter("resolve_bindings", LogicalType::BOOLEAN, Value::BOOLEAN(true));

	set.AddFunction(std::move(func));

	return set;
}

//-----------------------------------------------------------------------------
// json_deserialize_plan
//-----------------------------------------------------------------------------
static LogicalType DeserializePlanFieldType() {
	return LogicalType::STRUCT({{"table_index", LogicalType::UBIGINT},
	                            {"column_index", LogicalType::UBIGINT},
	                            {"type", LogicalType::VARCHAR},
	                            {"optimizer_type", LogicalType::VARCHAR}});
}

static LogicalType DeserializePlanReturnType() {
	return LogicalType::STRUCT(
	    {{"sql", LogicalType::VARCHAR}, {"fields", LogicalType::LIST(DeserializePlanFieldType())}});
}

//! Whether the ColumnBindingResolver ran on the plan
static bool HasResolvedBindings(const LogicalOperator &op) {
	bool resolved = false;
	// an edited document can hold null expressions and children
	LogicalOperatorVisitor::EnumerateExpressions(op, [&](const unique_ptr<Expression> *expr) {
		if (!*expr) {
			return;
		}
		ExpressionIterator::VisitExpression<BoundReferenceExpression>(
		    **expr, [&](const BoundReferenceExpression &) { resolved = true; });
	});
	for (auto &child : op.children) {
		resolved = resolved || (child && HasResolvedBindings(*child));
	}
	return resolved;
}

//! The operator types LogicalPlanSQLExporter renders, which are the ones that implement ToSQL
static bool OperatorTypeHasSQLForm(const char *type_name) {
	static constexpr LogicalOperatorType RENDERED_TYPES[] = {LogicalOperatorType::LOGICAL_PROJECTION,
	                                                         LogicalOperatorType::LOGICAL_FILTER,
	                                                         LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY,
	                                                         LogicalOperatorType::LOGICAL_WINDOW,
	                                                         LogicalOperatorType::LOGICAL_UNNEST,
	                                                         LogicalOperatorType::LOGICAL_LIMIT,
	                                                         LogicalOperatorType::LOGICAL_ORDER_BY,
	                                                         LogicalOperatorType::LOGICAL_TOP_N,
	                                                         LogicalOperatorType::LOGICAL_DISTINCT,
	                                                         LogicalOperatorType::LOGICAL_SAMPLE,
	                                                         LogicalOperatorType::LOGICAL_PIVOT,
	                                                         LogicalOperatorType::LOGICAL_SECURE_VIEW,
	                                                         LogicalOperatorType::LOGICAL_GET,
	                                                         LogicalOperatorType::LOGICAL_CHUNK_GET,
	                                                         LogicalOperatorType::LOGICAL_EXPRESSION_GET,
	                                                         LogicalOperatorType::LOGICAL_DUMMY_SCAN,
	                                                         LogicalOperatorType::LOGICAL_EMPTY_RESULT,
	                                                         LogicalOperatorType::LOGICAL_CTE_REF,
	                                                         LogicalOperatorType::LOGICAL_COMPARISON_JOIN,
	                                                         LogicalOperatorType::LOGICAL_ANY_JOIN,
	                                                         LogicalOperatorType::LOGICAL_ASOF_JOIN,
	                                                         LogicalOperatorType::LOGICAL_CROSS_PRODUCT,
	                                                         LogicalOperatorType::LOGICAL_POSITIONAL_JOIN,
	                                                         LogicalOperatorType::LOGICAL_UNION,
	                                                         LogicalOperatorType::LOGICAL_EXCEPT,
	                                                         LogicalOperatorType::LOGICAL_INTERSECT,
	                                                         LogicalOperatorType::LOGICAL_RECURSIVE_CTE,
	                                                         LogicalOperatorType::LOGICAL_MATERIALIZED_CTE,
	                                                         LogicalOperatorType::LOGICAL_INSERT,
	                                                         LogicalOperatorType::LOGICAL_DELETE,
	                                                         LogicalOperatorType::LOGICAL_UPDATE,
	                                                         LogicalOperatorType::LOGICAL_MERGE_INTO,
	                                                         LogicalOperatorType::LOGICAL_CREATE_TABLE,
	                                                         LogicalOperatorType::LOGICAL_COPY_TO_FILE};
	for (auto type : RENDERED_TYPES) {
		if (StringUtil::CIEquals(EnumUtil::ToChars(type), type_name)) {
			return true;
		}
	}
	return false;
}

//! Refuses operators without a SQL form before any of them is deserialized
static void CheckOperatorTypes(yyjson_val *op, idx_t depth = 0) {
	// the deserializer refuses deeper documents, each operator level nests at least once
	if (depth >= JsonDeserializer::MAX_NESTING_DEPTH) {
		throw SerializationException("Serialized JSON exceeds the maximum nesting depth of %d",
		                             JsonDeserializer::MAX_NESTING_DEPTH);
	}
	auto type = yyjson_obj_get(op, "type");
	if (yyjson_is_str(type) && !OperatorTypeHasSQLForm(yyjson_get_str(type))) {
		throw InvalidInputException("json_deserialize_plan: operator type %s has no SQL form", yyjson_get_str(type));
	}
	auto children = yyjson_obj_get(op, "children");
	if (!yyjson_is_arr(children)) {
		return;
	}
	size_t idx, max;
	yyjson_val *child;
	yyjson_arr_foreach(children, idx, max, child) {
		if (yyjson_is_obj(child)) {
			CheckOperatorTypes(child, depth + 1);
		}
	}
}

static Value DeserializePlanToSQL(ClientContext &context, string_t input, yyjson_alc *alc) {
	auto doc = yyjson_doc_ptr(JSONCommon::ReadDocument(input, JSONCommon::READ_FLAG, alc));
	if (!doc) {
		throw ParserException("Could not parse json");
	}
	auto plans = JSONFunctions::GetSerializedArray(*doc, "plans");
	// the fields describe the columns of one query
	if (yyjson_arr_size(plans) != 1) {
		throw ParserException("Error parsing json: expected one plan, found %llu", idx_t(yyjson_arr_size(plans)));
	}
	auto plan_json = yyjson_arr_get_first(plans);
	if (!yyjson_is_obj(plan_json)) {
		throw ParserException("Error parsing json: the plan is not an object");
	}

	CheckOperatorTypes(plan_json);

	auto policy = JSONFunctions::GetSerializedDocumentPolicy();

	bound_parameter_map_t parameters;
	JsonDeserializer deserializer(plan_json, doc);
	deserializer.SetPolicy(policy);
	deserializer.Set<ClientContext &>(context);
	deserializer.Set<bound_parameter_map_t &>(parameters);
	auto plan = LogicalOperator::Deserialize(deserializer);
	if (!plan) {
		throw ParserException("Error parsing json: no plan found in json");
	}
	auto exported = LogicalPlanSQLExporter::Export(context, *plan);
	if (exported.HasError()) {
		if (HasResolvedBindings(*plan)) {
			throw InvalidInputException("json_deserialize_plan: the plan holds resolved column references, which "
			                            "have no SQL form. Serialize it with resolve_bindings := false");
		}
		throw InvalidInputException("json_deserialize_plan: %s", exported.GetIssues()[0].message);
	}
	auto &relation = exported.GetValue();
	vector<Value> fields;
	for (auto &field : relation.fields) {
		child_list_t<Value> entry;
		entry.emplace_back("table_index", Value::UBIGINT(field.source_binding.table_index.index));
		entry.emplace_back("column_index", Value::UBIGINT(field.source_binding.column_index.GetIndex()));
		entry.emplace_back("type", Value(field.type.ToString()));
		entry.emplace_back("optimizer_type", field.optimizer_type ? Value(field.optimizer_type->ToString())
		                                                          : Value(LogicalType::VARCHAR));
		fields.push_back(Value::STRUCT(std::move(entry)));
	}
	child_list_t<Value> result;
	result.emplace_back("sql", Value(relation.query->ToString()));
	result.emplace_back("fields", Value::LIST(DeserializePlanFieldType(), std::move(fields)));
	return Value::STRUCT(std::move(result));
}

static void JsonDeserializePlanFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	auto &local_state = JSONFunctionLocalState::ResetAndGet(state);
	auto alc = local_state.json_allocator->GetYYAlc();
	if (!state.HasClientContext()) {
		throw InvalidInputException("json_deserialize_plan: No client context available");
	}
	auto &context = state.GetClientContext();
	auto inputs = args.data[0].Values<string_t>();
	result.SetVectorType(VectorType::FLAT_VECTOR);
	for (auto entry : inputs) {
		if (!entry.IsValid()) {
			result.SetValue(entry.GetIndex(), Value(result.GetType()));
			continue;
		}
		result.SetValue(entry.GetIndex(), DeserializePlanToSQL(context, entry.GetValue(), alc));
	}
	if (args.AllConstant()) {
		result.SetVectorType(VectorType::CONSTANT_VECTOR);
	}
}

ScalarFunctionSet JSONFunctions::GetDeserializePlanFunction() {
	ScalarFunctionSet set("json_deserialize_plan");
	auto function = ScalarFunction({}, DeserializePlanReturnType(), JsonDeserializePlanFunction, nullptr, nullptr,
	                               JSONFunctionLocalState::Init);
	function.GetSignature().AddParameter("json", LogicalType::JSON());
	// table functions and catalog entries named by the plan are looked up again
	function.SetStability(FunctionStability::CONSISTENT_WITHIN_QUERY);
	function.SetFallible();
	set.AddFunction(std::move(function));
	return set;
}

} // namespace duckdb
