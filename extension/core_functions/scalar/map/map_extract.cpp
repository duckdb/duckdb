#include "duckdb/storage/statistics/base_statistics.hpp"
#include "duckdb/common/vector/vector_iterator.hpp"
#include "duckdb/common/vector/vector_writer.hpp"
#include "duckdb/common/vector_operations/vector_operations.hpp"
#include "duckdb/function/scalar_function_input.hpp"
#include "duckdb/common/vector/map_vector.hpp"
#include "core_functions/scalar/map_functions.hpp"
#include "duckdb/common/types/data_chunk.hpp"
#include "duckdb/execution/expression_executor.hpp"
#include "duckdb/execution/expression_executor_state.hpp"
#include "duckdb/function/function_binder.hpp"
#include "duckdb/function/scalar/list/contains_or_position.hpp"
#include "duckdb/function/scalar/nested_functions.hpp"
#include "duckdb/parser/expression/function_expression.hpp"
#include "duckdb/planner/bound_expression_sql_exporter.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/storage/statistics/list_stats.hpp"
#include "duckdb/storage/statistics/struct_stats.hpp"

namespace duckdb {

struct MapExtractBindData : public FunctionData {
	MapExtractBindData(unique_ptr<Expression> position_p, LogicalType key_type_p)
	    : position(std::move(position_p)), key_type(std::move(key_type_p)) {
	}

	//! list_position(map_keys(#0), #1), which applies the collation of the keys
	unique_ptr<Expression> position;
	//! The key type that states the collation the position was bound with
	LogicalType key_type;

public:
	unique_ptr<FunctionData> Copy() const override {
		return make_uniq<MapExtractBindData>(position->Copy(), key_type);
	}

	bool Equals(const FunctionData &other_p) const override {
		auto &other = other_p.Cast<MapExtractBindData>();
		return position->Equals(*other.position) && key_type == other.key_type;
	}
};

struct MapExtractLocalState : public FunctionLocalState {
	MapExtractLocalState(Context &context, const MapExtractBindData &data) : executor(context, *data.position) {
	}

	ExpressionExecutor executor;
};

//! The key type that states the collation the keys are matched with
static LogicalType MatchedKeyType(const LogicalType &map_type, const LogicalType &key_type) {
	return ListSearchTypeHasCollation(key_type) ? key_type : MapType::KeyType(map_type);
}

static unique_ptr<FunctionData> MapExtractBind(BindScalarFunctionInput &input) {
	auto &arguments = input.GetArguments();
	const auto &map_type = arguments[0]->GetReturnType();
	const auto &key_type = arguments[1]->GetReturnType();
	if (map_type.id() != LogicalTypeId::MAP || !ListSearchTypeHasCollation(MatchedKeyType(map_type, key_type))) {
		// nothing to store: older versions can read the plan if it is written without bind data
		input.GetBoundFunction().SetSerializeCallback(nullptr);
		return nullptr;
	}

	auto &context = input.GetClientContext();
	FunctionBinder function_binder(context);
	ErrorData error;
	vector<unique_ptr<Expression>> children;
	children.push_back(make_uniq<BoundReferenceExpression>(map_type, 0U));
	auto keys = function_binder.BindScalarFunction(Identifier::DefaultSchema(), "map_keys", std::move(children), error);
	if (!keys) {
		error.Throw();
	}
	children.clear();
	children.push_back(std::move(keys));
	children.push_back(make_uniq<BoundReferenceExpression>(key_type, 1U));
	auto position =
	    function_binder.BindScalarFunction(Identifier::DefaultSchema(), "list_position", std::move(children), error);
	if (!position) {
		error.Throw();
	}
	return make_uniq<MapExtractBindData>(std::move(position), MatchedKeyType(map_type, key_type));
}

// A rewrite can replace the lookup key by an expression whose type no longer states the collation, so a bind from
// the arguments would not find it again
static void MapExtractSerialize(Serializer &serializer, const optional_ptr<const FunctionData> bind_data_p,
                                const BoundScalarFunction &function) {
	if (!serializer.ShouldSerialize(StorageVersion::V2_1_0)) {
		throw SerializationException("A map lookup with a collation requires storage version v2.1.0 or newer");
	}
	auto &bind_data = bind_data_p->Cast<MapExtractBindData>();
	serializer.WriteProperty(100, "position", bind_data.position);
	serializer.WriteProperty(101, "key_type", bind_data.key_type);
}

static unique_ptr<FunctionData> MapExtractDeserialize(Deserializer &deserializer, BoundScalarFunction &function) {
	// the definition returns a template
	function.SetReturnType(deserializer.Get<const LogicalType &>());
	auto position = deserializer.ReadProperty<unique_ptr<Expression>>(100, "position");
	auto key_type = deserializer.ReadProperty<LogicalType>(101, "key_type");
	return make_uniq<MapExtractBindData>(std::move(position), std::move(key_type));
}

static unique_ptr<ParsedExpression> MapExtractUnbind(FunctionUnbindInput &input) {
	auto &expression = input.expression;
	if (input.children.size() != 2) {
		return nullptr;
	}
	auto &bind_info = expression.BindInfo();
	if (bind_info) {
		// state the collation on the lookup key: the type of a pushed down argument can differ from its column's type
		auto &key_type = bind_info->Cast<MapExtractBindData>().key_type;
		auto witness = BoundExpressionSQLExporter::Export(BoundConstantExpression(Value(key_type)), {});
		if (witness.HasError()) {
			return nullptr;
		}
		vector<unique_ptr<ParsedExpression>> cast_children;
		cast_children.push_back(std::move(input.children[1]));
		cast_children.push_back(std::move(witness.GetValue()));
		input.children[1] =
		    make_uniq<FunctionExpression>(QualifiedName("system", "main", "cast_to_type"), std::move(cast_children));
	}
	return make_uniq<FunctionExpression>(expression.Function().GetDefinition()->GetQualifiedName(),
	                                     std::move(input.children));
}

static unique_ptr<FunctionLocalState> MapExtractInitLocalState(ExpressionState &state,
                                                               const BoundFunctionExpression &expr,
                                                               optional_ptr<const FunctionData> bind_data) {
	if (!bind_data) {
		return nullptr;
	}
	return make_uniq<MapExtractLocalState>(state.GetContext(), bind_data->Cast<MapExtractBindData>());
}

//! Computes the 1-based position of the key in each map, or NULL if it is not found
static void MapSearchPositions(DataChunk &args, ExpressionState &state, Vector &pos_vec) {
	auto lstate = ExecuteFunctionState::GetFunctionState(state);
	if (lstate) {
		lstate->Cast<MapExtractLocalState>().executor.ExecuteExpression(args, pos_vec);
		return;
	}
	const auto &map_vec = args.data[0];
	ListSearchOp<int32_t>(map_vec, MapVector::GetKeys(map_vec), args.data[1], pos_vec, args.size());
}

static void MapExtractValueFunc(DataChunk &args, ExpressionState &state, Vector &result) {
	const auto count = args.size();

	const auto &map_vec = args.data[0];

	const auto &val_vec = MapVector::GetValues(map_vec);

	// Collect the matching positions
	Vector pos_vec(LogicalType::INTEGER, count);
	MapSearchPositions(args, state, pos_vec);

	UnifiedVectorFormat pos_format;
	UnifiedVectorFormat lst_format;

	pos_vec.ToUnifiedFormat(pos_format);
	map_vec.ToUnifiedFormat(lst_format);

	const auto pos_data = UnifiedVectorFormat::GetData<int32_t>(pos_format);
	const auto inc_list_data = UnifiedVectorFormat::GetData<list_entry_t>(lst_format);

	for (idx_t row_idx = 0; row_idx < count; row_idx++) {
		auto lst_idx = lst_format.sel->get_index(row_idx);
		if (!lst_format.validity.RowIsValid(lst_idx)) {
			FlatVector::SetNull(result, row_idx, true);
			continue;
		}

		const auto pos_idx = pos_format.sel->get_index(row_idx);
		if (!pos_format.validity.RowIsValid(pos_idx)) {
			// We didnt find the key in the map, so return NULL
			FlatVector::SetNull(result, row_idx, true);
			continue;
		}

		// Compute the actual position of the value in the map value vector
		const auto pos = inc_list_data[lst_idx].offset + UnsafeNumericCast<idx_t>(pos_data[pos_idx] - 1);
		VectorOperations::Copy(val_vec, result, pos + 1, pos, row_idx);
	}

	if (args.size() == 1) {
		result.SetVectorType(VectorType::CONSTANT_VECTOR);
	}

	result.Verify();
}

static void MapExtractListFunc(DataChunk &args, ExpressionState &state, Vector &result) {
	const auto count = args.size();

	const auto &map_vec = args.data[0];

	const auto &val_vec = MapVector::GetValues(map_vec);

	// Collect the matching positions
	Vector pos_vec(LogicalType::INTEGER, count);
	MapSearchPositions(args, state, pos_vec);

	auto pos_entries = pos_vec.Values<int32_t>();
	auto map_entries = map_vec.Values<list_entry_t>();
	const auto val_size = ListVector::GetListSize(map_vec);
	auto out_list_data = FlatVector::Writer<list_entry_t>(result, count);

	for (idx_t row_idx = 0; row_idx < count; row_idx++) {
		auto map_entry = map_entries[row_idx];
		if (!map_entry.IsValid()) {
			out_list_data.WriteNull();
			continue;
		}

		auto list = out_list_data.WriteDynamicList();
		auto pos_entry = pos_entries[row_idx];
		if (!pos_entry.IsValid()) {
			// key not found: return empty list
			continue;
		}

		const auto &inc_list = map_entry.GetValue();
		const auto pos = inc_list.offset + UnsafeNumericCast<idx_t>(pos_entry.GetValue() - 1);
		SelectionVector sel(1);
		sel.set_index(0, pos);
		list.Append(val_vec, sel, val_size, 0, 1);
	}
}

static unique_ptr<BaseStatistics> MapExtractValueStats(ClientContext &, FunctionStatisticsInput &input) {
	auto &entry_stats = ListStats::GetChildStats(input.child_stats[0]);
	auto value_copy = StructStats::GetChildStats(entry_stats, 1).Copy();
	// missing keys return NULL
	value_copy.Set(StatsInfo::CAN_HAVE_NULL_VALUES);
	if (!input.child_stats[0].CanHaveNoNull() || !input.child_stats[1].CanHaveNoNull()) {
		value_copy.Set(StatsInfo::CANNOT_HAVE_VALID_VALUES);
	}
	return value_copy.ToUnique();
}

ScalarFunction MapExtractValueFun::GetFunction() {
	auto key_type = LogicalType::TEMPLATE("K");
	auto val_type = LogicalType::TEMPLATE("V");

	ScalarFunction fun({}, val_type, MapExtractValueFunc);
	fun.GetSignature().AddParameter("map", LogicalType::MAP(key_type, val_type)).AddParameter("key", key_type);
	fun.SetStatisticsCallback(MapExtractValueStats);
	fun.SetBindCallback(MapExtractBind);
	fun.SetInitStateCallback(MapExtractInitLocalState);
	fun.SetSerializeCallback(MapExtractSerialize);
	fun.SetDeserializeCallback(MapExtractDeserialize);
	fun.SetUnbindCallback(MapExtractUnbind);
	// the key's collation is only used to match keys, the result keeps the type of the map's values
	fun.SetCollationHandling(FunctionCollationHandling::IGNORE_COLLATIONS);
	fun.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
	return fun;
}

ScalarFunction MapExtractFun::GetFunction() {
	auto key_type = LogicalType::TEMPLATE("K");
	auto val_type = LogicalType::TEMPLATE("V");

	ScalarFunction fun({}, LogicalType::LIST(val_type), MapExtractListFunc);
	fun.GetSignature().AddParameter("map", LogicalType::MAP(key_type, val_type)).AddParameter("key", key_type);
	fun.SetBindCallback(MapExtractBind);
	fun.SetInitStateCallback(MapExtractInitLocalState);
	fun.SetSerializeCallback(MapExtractSerialize);
	fun.SetDeserializeCallback(MapExtractDeserialize);
	fun.SetUnbindCallback(MapExtractUnbind);
	// the key's collation is only used to match keys, the result keeps the type of the map's values
	fun.SetCollationHandling(FunctionCollationHandling::IGNORE_COLLATIONS);
	fun.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
	return fun;
}

} // namespace duckdb
