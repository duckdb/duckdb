#include "duckdb/main/capi_v2/capi_v2_internal.hpp"
#include "duckdb/main/capi_v2/capi_v2_function_internal.hpp"
#include "duckdb/common/operator/cast_operators.hpp"
#include "duckdb/common/types/bignum.hpp"
#include "duckdb/common/types/bit.hpp"
#include "duckdb/common/types/geometry.hpp"
#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/common/vector/string_vector.hpp"
#include "duckdb/common/vector/array_vector.hpp"
#include "duckdb/common/vector/struct_vector.hpp"
#include "duckdb/function/cast/cast_function_set.hpp"
#include "duckdb/function/function_binder.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"

namespace duckdb::capiv2 {

//! A cast is a pair of scalar functions of one parameter. These are the calls of them that a bound cast executes.
class CV2CastBoundData final : public BoundCastData {
public:
	CV2CastBoundData(DatabaseInstance &db, shared_ptr<BoundFunctionExpression> call,
	                 shared_ptr<BoundFunctionExpression> try_call)
	    : db(db), call(std::move(call)), try_call(std::move(try_call)) {
	}

	auto Copy() const -> unique_ptr<BoundCastData> override {
		return make_uniq<CV2CastBoundData>(db, call, try_call);
	}

public:
	//! The database the cast was bound in, which provides the services of a cast that runs without a client context
	DatabaseInstance &db;
	shared_ptr<BoundFunctionExpression> call;
	shared_ptr<BoundFunctionExpression> try_call;
};

//! The per-cast info the engine hands to the bind function
class CV2CastBindFunctionInfo final : public BindCastInfo {
public:
	CV2CastBindFunctionInfo(ScalarFunction function, ScalarFunction try_function)
	    : function(std::move(function)), try_function(std::move(try_function)) {
	}

	ScalarFunction function;
	ScalarFunction try_function;
};

//! The init state of the two functions, made the first time the cast runs each of them
class CV2CastLocalState final : public FunctionLocalState {
public:
	explicit CV2CastLocalState(optional_ptr<ClientContext> context) : context(context) {
	}

	//! The client context the cast runs in - an index maintains its keys without one
	optional_ptr<ClientContext> context;
	unique_ptr<FunctionLocalState> state;
	unique_ptr<FunctionLocalState> try_state;
	bool state_initialized = false;
	bool try_state_initialized = false;
};

static auto InitCallState(const BoundFunctionExpression &call, optional_ptr<ClientContext> context)
    -> unique_ptr<FunctionLocalState> {
	return CV2ScalarInitState(call.Function(), call.BindInfo().get(), context);
}

static auto CV2CastInitLocalState(CastLocalStateParameters &parameters) -> unique_ptr<FunctionLocalState> {
	return make_uniq<CV2CastLocalState>(parameters.context);
}

//! Sets `count` rows of a flat string vector to one value stored in it
static void FillString(Vector &vector, idx_t count, string_t stored) {
	auto data = FlatVector::GetDataMutable<string_t>(vector);
	for (idx_t row = 0; row < count; row++) {
		data[row] = stored;
	}
}

static void FillString(Vector &vector, idx_t count, const string &value) {
	FillString(vector, count, StringVector::AddStringOrBlob(vector, value.data(), value.size()));
}

//! Sets `count` rows of a vector to NULL, including the children of a nested type
static void SetAllNull(Vector &vector, idx_t count) {
	for (idx_t row = 0; row < count; row++) {
		FlatVector::SetNull(vector, row, true);
	}
}

//! Sets `count` rows of a new vector to the zero value of its type, recursively: zero, an empty string or list, the
//! first member of an ENUM or UNION, an empty point, a VARIANT holding 0. A type without a listed zero value, such as
//! a wide DECIMAL, GEOGRAPHY or an ENUM without members, gets NULL rows. The context holds the services of the client
//! the cast runs for, or those of the database when there is none.
static void ZeroInitialize(Context &context, Vector &vector, idx_t count) {
	const auto &type = vector.GetType();
	switch (type.id()) {
	case LogicalTypeId::BOOLEAN:
	case LogicalTypeId::TINYINT:
	case LogicalTypeId::SMALLINT:
	case LogicalTypeId::INTEGER:
	case LogicalTypeId::BIGINT:
	case LogicalTypeId::HUGEINT:
	case LogicalTypeId::UTINYINT:
	case LogicalTypeId::USMALLINT:
	case LogicalTypeId::UINTEGER:
	case LogicalTypeId::UBIGINT:
	case LogicalTypeId::UHUGEINT:
	case LogicalTypeId::FLOAT:
	case LogicalTypeId::DOUBLE:
	case LogicalTypeId::DATE:
	case LogicalTypeId::TIME:
	case LogicalTypeId::TIME_NS:
	case LogicalTypeId::TIME_TZ:
	case LogicalTypeId::TIMESTAMP_SEC:
	case LogicalTypeId::TIMESTAMP_MS:
	case LogicalTypeId::TIMESTAMP:
	case LogicalTypeId::TIMESTAMP_NS:
	case LogicalTypeId::TIMESTAMP_TZ:
	case LogicalTypeId::TIMESTAMP_TZ_NS:
	case LogicalTypeId::INTERVAL:
	case LogicalTypeId::UUID:
	case LogicalTypeId::VARCHAR:
	case LogicalTypeId::BLOB:
		// zero bytes are zero, or an empty string
		memset(FlatVector::GetDataMutable(vector), 0, count * GetTypeIdSize(type.InternalType()));
		return;
	case LogicalTypeId::DECIMAL:
		switch (type.InternalType()) {
		case PhysicalType::INT16:
		case PhysicalType::INT32:
		case PhysicalType::INT64:
		case PhysicalType::INT128:
			memset(FlatVector::GetDataMutable(vector), 0, count * GetTypeIdSize(type.InternalType()));
			return;
		default:
			break;
		}
		break;
	case LogicalTypeId::ENUM:
		if (EnumType::GetSize(type) > 0) {
			memset(FlatVector::GetDataMutable(vector), 0, count * GetTypeIdSize(type.InternalType()));
			return;
		}
		break;
	case LogicalTypeId::BIT:
		FillString(vector, count, Bit::ToBit(string_t("0")));
		return;
	case LogicalTypeId::BIGNUM:
		FillString(vector, count, Bignum::InitializeBignumZero());
		return;
	case LogicalTypeId::GEOMETRY: {
		string_t empty_point;
		Geometry::FromString(string_t("POINT EMPTY"), empty_point, vector, true);
		FillString(vector, count, empty_point);
		return;
	}
	case LogicalTypeId::VARIANT: {
		// the engine's own conversion of a zero INTEGER, which writes every child of the variant
		Vector zero(LogicalType::INTEGER, count);
		memset(FlatVector::GetDataMutable(zero), 0, count * sizeof(int32_t));
		auto get_input = GetCastFunctionInput(context);
		BindCastInput bind_input(CastFunctionSet::Get(context), nullptr, get_input);
		auto cast = DefaultCasts::GetDefaultCastFunction(bind_input, LogicalType::INTEGER, type);
		unique_ptr<FunctionLocalState> cast_state;
		if (cast.HasInitLocalState()) {
			CastLocalStateParameters state_parameters(context.TryGetClientContext(), cast.GetCastData());
			cast_state = cast.InitLocalState(state_parameters);
		}
		CastParameters cast_parameters(cast.GetCastData(), false, nullptr, cast_state.get());
		cast.Cast(zero, vector, count, cast_parameters);
		vector.Flatten();
		return;
	}
	case LogicalTypeId::STRUCT:
		for (auto &child : StructVector::GetEntries(vector)) {
			ZeroInitialize(context, child, count);
		}
		return;
	case LogicalTypeId::UNION: {
		// the tag selects the first member, which holds its zero value; the other members are NULL, with their children
		auto &entries = StructVector::GetEntries(vector);
		for (idx_t member = 0; member < entries.size(); member++) {
			if (member == 0) {
				memset(FlatVector::GetDataMutable(entries[member]), 0, count * sizeof(union_tag_t));
			} else if (member == 1) {
				ZeroInitialize(context, entries[member], count);
			} else {
				SetAllNull(entries[member], count);
			}
		}
		return;
	}
	case LogicalTypeId::ARRAY:
		ZeroInitialize(context, ArrayVector::GetChildMutable(vector), count * ArrayType::GetSize(type));
		return;
	case LogicalTypeId::LIST:
	case LogicalTypeId::MAP:
		memset(FlatVector::GetDataMutable(vector), 0, count * sizeof(list_entry_t));
		return;
	default:
		break;
	}
	// no zero value is known to be valid for the type
	SetAllNull(vector, count);
}

static auto CV2CastExec(Vector &input, Vector &output, idx_t count, CastParameters &parameters) -> bool {
	if (count == 0) {
		return true;
	}
	const auto &bound_data = parameters.cast_data->Cast<CV2CastBoundData>();

	// A try cast is exactly the case where the engine handed us a slot to write a message into instead of aborting.
	const auto is_try_cast = parameters.error_message != nullptr;
	const auto &call = is_try_cast ? *bound_data.try_call : *bound_data.call;
	if (!call.Function().HasExtraFunctionInfo()) {
		throw InternalException("A cast can only execute the extension scalar function it was registered with");
	}

	if (!parameters.local_state) {
		throw InvalidInputException("Cannot run an extension cast function without its local state");
	}
	auto &local_state = parameters.local_state->Cast<CV2CastLocalState>();
	// not set when the cast runs without a client context: the callbacks of the function then get no context either
	auto context = local_state.context;
	// a cast only runs the init callback of the function it executes
	auto &initialized = is_try_cast ? local_state.try_state_initialized : local_state.state_initialized;
	auto &state_slot = is_try_cast ? local_state.try_state : local_state.state;
	if (!initialized) {
		state_slot = InitCallState(call, context);
		initialized = true;
	}
	optional_ptr<FunctionLocalState> state = state_slot.get();

	if (is_try_cast) {
		// a try function can report an error before writing every row: the rows it does not write hold zero values
		Vector result(output.GetType(), count);
		ZeroInitialize(Context::GetOrDatabase(context, bound_data.db), result, count);
		output.Reference(result);
	}
	DataChunk chunk;
	chunk.InitializeEmpty(vector<LogicalType> {input.GetType()});
	chunk.data[0].Reference(input);
	chunk.SetCardinalityUnsafe(count);

	CV2ErrorInfo err = {};
	CV2ScalarInvoke(call.Function(), call.BindInfo().get(), state, context, chunk, output, err);
	if (!err.HasError()) {
		return true;
	}
	if (!is_try_cast) {
		if (err.code == DUCKDB_V2_ERROR_TYPE_CONVERSION) {
			// thrown like the engine's own casts: with the source column and the location of the cast
			HandleCastError::AssignError(err.raw_message ? err.raw_message.value() : err.message, parameters);
		}
		err.ThrowAsException();
	}
	// The engine discards the message and keeps the rows the function wrote; the others hold zero values.
	HandleCastError::AssignError(err.message, parameters);
	return false;
}

static auto BindCall(BindCastInput &input, const ScalarFunction &function, const LogicalType &source,
                     const LogicalType &target) -> shared_ptr<BoundFunctionExpression> {
	vector<unique_ptr<Expression>> children;
	children.push_back(make_uniq<BoundReferenceExpression>(source, 0));

	if (!input.context) {
		throw InvalidInputException("Cannot bind extension cast function %s without a context", function.GetName());
	}
	auto call = FunctionBinder(*input.context).BindScalarFunction(function, std::move(children));
	// the cast executes the function it was registered with, so a bind callback cannot replace the call
	if (call->GetExpressionClass() != ExpressionClass::BOUND_FUNCTION ||
	    call->Cast<BoundFunctionExpression>().Function().GetFunctionInfo() != function.GetFunctionInfo()) {
		throw BinderException("Cast function %s cannot replace its call", function.GetName());
	}
	if (call->GetReturnType() != target) {
		throw InvalidInputException("Cast function %s returns %s, not the %s it casts to", function.GetName(),
		                            call->GetReturnType().ToString(), target.ToString());
	}
	return shared_ptr<BoundFunctionExpression>(unique_ptr_cast<Expression, BoundFunctionExpression>(std::move(call)));
}

//! The least stable of two stabilities
static auto LeastStable(FunctionStability a, FunctionStability b) -> FunctionStability {
	if (a == FunctionStability::VOLATILE || b == FunctionStability::VOLATILE) {
		return FunctionStability::VOLATILE;
	}
	if (a == FunctionStability::CONSISTENT_WITHIN_QUERY || b == FunctionStability::CONSISTENT_WITHIN_QUERY) {
		return FunctionStability::CONSISTENT_WITHIN_QUERY;
	}
	return FunctionStability::CONSISTENT;
}

static auto CV2CastBind(BindCastInput &input, const LogicalType &source, const LogicalType &target) -> BoundCastInfo {
	D_ASSERT(input.info);
	const auto &info = input.info->Cast<CV2CastBindFunctionInfo>();

	auto call = BindCall(input, info.function, source, target);
	auto try_call = BindCall(input, info.try_function, source, target);
	auto stability = LeastStable(call->Function().GetStability(), try_call->Function().GetStability());

	// binding the calls requires a client context, so there is one here
	auto &db = DatabaseInstance::GetDatabase(*input.context);
	BoundCastInfo cast_info(CV2CastExec, make_uniq<CV2CastBoundData>(db, std::move(call), std::move(try_call)),
	                        CV2CastInitLocalState);
	cast_info.SetStability(stability);
	// the callbacks of the functions can report an error for any types
	cast_info.SetFallible();
	return cast_info;
}

//! A cast function being built: the types it converts between and the scalar functions that execute it
class CV2CastFunction {
public:
	explicit CV2CastFunction(DatabaseInstance &db) : db(db) {
	}

	//! Validates the configuration and builds the info the cast is registered with
	unique_ptr<BindCastInfo> Build(DatabaseInstance &target) const {
		CheckRegistrationTarget(db, target, "cast function");
		if (!source_type.IsComplete()) {
			throw InvalidInputException("Source type must be set to a fully defined concrete type");
		}
		if (!target_type.IsComplete()) {
			throw InvalidInputException("Target type must be set to a fully defined concrete type");
		}
		if (!function || !try_function) {
			throw InvalidInputException("The scalar functions of CAST and TRY_CAST must be set for the function.");
		}
		for (auto &entry : {function.get(), try_function.get()}) {
			auto &signature = entry->GetSignature();
			if (signature.GetParameter(0).GetType() != source_type || signature.GetReturnType() != target_type) {
				throw InvalidInputException("The scalar function %s of a cast must convert %s to %s, not %s to %s",
				                            entry->GetName(), source_type.ToString(), target_type.ToString(),
				                            signature.GetParameter(0).GetType().ToString(),
				                            signature.GetReturnType().ToString());
			}
		}
		return make_uniq<CV2CastBindFunctionInfo>(*function, *try_function);
	}

public:
	//! The database it was created for: the only one it can be registered on.
	DatabaseInstance &db;
	LogicalType source_type;
	LogicalType target_type;
	int64_t implicit_cast_cost = -1;
	unique_ptr<ScalarFunction> function;
	unique_ptr<ScalarFunction> try_function;
};

static auto Convert(duckdb_v2_cast_function_handle func) -> CV2CastFunction * {
	return reinterpret_cast<CV2CastFunction *>(func);
}
static auto Convert(CV2CastFunction *func) -> duckdb_v2_cast_function_handle {
	return reinterpret_cast<duckdb_v2_cast_function_handle>(func);
}

} // namespace duckdb::capiv2

//----------------------------------------------------------------------------------------------------------------------
// Public Functions
//----------------------------------------------------------------------------------------------------------------------

using namespace duckdb::capiv2;

DUCKDB_V2_ERROR duckdb_v2_cast_function_create(duckdb_v2_factory_handle factory,
                                               duckdb_v2_cast_function_handle *function,
                                               duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(factory);
	DUCKDB_CHECK_ARG(function);
	*function = nullptr;
	return WithErrorHandler(err, [&]() {
		auto result = duckdb::make_uniq<CV2CastFunction>(Convert(factory)->GetDatabase());
		*function = Convert(result.release());
	});
}

DUCKDB_V2_ERROR duckdb_v2_cast_function_set_source_type(duckdb_v2_cast_function_handle function,
                                                        duckdb_v2_logical_type_handle source_type,
                                                        duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(function);
	DUCKDB_CHECK_ARG(source_type);
	return WithErrorHandler(err, [&]() {
		auto type = Convert(source_type);
		Convert(function)->source_type = *type;
	});
}

DUCKDB_V2_ERROR duckdb_v2_cast_function_set_target_type(duckdb_v2_cast_function_handle function,
                                                        duckdb_v2_logical_type_handle target_type,
                                                        duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(function);
	DUCKDB_CHECK_ARG(target_type);
	return WithErrorHandler(err, [&]() {
		auto type = Convert(target_type);
		Convert(function)->target_type = *type;
	});
}

DUCKDB_V2_ERROR duckdb_v2_cast_function_set_implicit_cast_cost(duckdb_v2_cast_function_handle function, int64_t cost,
                                                               duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(function);
	return WithErrorHandler(err, [&]() { Convert(function)->implicit_cast_cost = cost; });
}

DUCKDB_V2_ERROR duckdb_v2_cast_function_set_function(duckdb_v2_cast_function_handle function,
                                                     duckdb_v2_scalar_function_handle scalar_function,
                                                     duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(function);
	DUCKDB_CHECK_ARG(scalar_function);
	return WithErrorHandler(err, [&]() {
		auto &self = *Convert(function);
		self.function = duckdb::make_uniq<duckdb::ScalarFunction>(BuildScalarFunctionForCast(scalar_function, self.db));
	});
}

DUCKDB_V2_ERROR duckdb_v2_cast_function_set_try_function(duckdb_v2_cast_function_handle function,
                                                         duckdb_v2_scalar_function_handle scalar_function,
                                                         duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(function);
	DUCKDB_CHECK_ARG(scalar_function);
	return WithErrorHandler(err, [&]() {
		auto &self = *Convert(function);
		self.try_function =
		    duckdb::make_uniq<duckdb::ScalarFunction>(BuildScalarFunctionForCast(scalar_function, self.db));
	});
}

DUCKDB_V2_ERROR duckdb_v2_connection_register_cast_function(duckdb_v2_connection_handle conn,
                                                            duckdb_v2_cast_function_handle function,
                                                            duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(conn);
	DUCKDB_CHECK_ARG(function);
	return WithErrorHandler(err, [&]() {
		auto &self = *Convert(function);
		auto &db = *Convert(conn)->context->db;
		duckdb::shared_ptr<duckdb::BindCastInfo> info = self.Build(db);
		auto &casts = duckdb::DBConfig::GetConfig(db).GetCastFunctions();
		casts.RegisterCastFunction(self.source_type, self.target_type, CV2CastBind, info, self.implicit_cast_cost);
	});
}

DUCKDB_V2_ERROR duckdb_v2_extension_register_cast_function(duckdb_v2_extension_handle extension,
                                                           duckdb_v2_cast_function_handle function,
                                                           duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(extension);
	DUCKDB_CHECK_ARG(function);
	return WithErrorHandler(err, [&]() {
		auto &self = *Convert(function);
		auto &loader = GetExtensionLoader(extension);
		duckdb::shared_ptr<duckdb::BindCastInfo> info = self.Build(loader.GetDatabaseInstance());
		loader.RegisterCastFunction(self.source_type, self.target_type, CV2CastBind, info, self.implicit_cast_cost);
	});
}

DUCKDB_V2_ERROR duckdb_v2_cast_get_implicit_cast_cost(duckdb_v2_factory_handle factory,
                                                      duckdb_v2_logical_type_handle source_type,
                                                      duckdb_v2_logical_type_handle target_type, int64_t *cost,
                                                      duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(factory);
	DUCKDB_CHECK_ARG(source_type);
	DUCKDB_CHECK_ARG(target_type);
	DUCKDB_CHECK_ARG(cost);
	return WithErrorHandler(err, [&]() {
		auto &self = *Convert(factory);
		auto source = Convert(source_type);
		auto target = Convert(target_type);
		*cost = duckdb::CastFunctionSet::Get(self.GetDatabase())
		            .ImplicitCastCost(self.TryGetClientContext(), *source, *target);
	});
}

DUCKDB_V2_ERROR duckdb_v2_cast_function_destroy(duckdb_v2_cast_function_handle *function) {
	return WithErrorHandler(nullptr, [&]() {
		if (!function) {
			return;
		}
		if (*function) {
			delete Convert(*function);
			*function = nullptr;
		}
	});
}
