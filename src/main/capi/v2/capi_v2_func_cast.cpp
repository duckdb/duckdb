#include "duckdb/main/capi_v2/capi_v2_internal.hpp"
#include "duckdb/main/capi_v2/capi_v2_function_internal.hpp"
#include "duckdb/common/operator/cast_operators.hpp"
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
	CV2CastBoundData(shared_ptr<BoundFunctionExpression> call, shared_ptr<BoundFunctionExpression> try_call)
	    : call(std::move(call)), try_call(std::move(try_call)) {
	}

	auto Copy() const -> unique_ptr<BoundCastData> override {
		return make_uniq<CV2CastBoundData>(call, try_call);
	}

public:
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
	explicit CV2CastLocalState(ClientContext &context) : context(context) {
	}

	reference<ClientContext> context;
	unique_ptr<FunctionLocalState> state;
	unique_ptr<FunctionLocalState> try_state;
	bool state_initialized = false;
	bool try_state_initialized = false;
};

static auto InitCallState(const BoundFunctionExpression &call, ClientContext &context)
    -> unique_ptr<FunctionLocalState> {
	return CV2ScalarInitState(call.Function(), call.BindInfo().get(), context);
}

static auto CV2CastInitLocalState(CastLocalStateParameters &parameters) -> unique_ptr<FunctionLocalState> {
	if (!parameters.context) {
		throw InvalidInputException("Cannot initialize local state for extension cast function without a context");
	}
	return make_uniq<CV2CastLocalState>(*parameters.context);
}

//! Zeroes `count` rows of a new vector: zero numbers, empty strings and empty lists, recursively
static void ZeroInitialize(Vector &vector, idx_t count) {
	const auto &type = vector.GetType();
	switch (type.InternalType()) {
	case PhysicalType::STRUCT:
		for (auto &child : StructVector::GetEntries(vector)) {
			ZeroInitialize(child, count);
		}
		break;
	case PhysicalType::ARRAY:
		ZeroInitialize(ArrayVector::GetChildMutable(vector), count * ArrayType::GetSize(type));
		break;
	case PhysicalType::LIST:
		memset(FlatVector::GetDataMutable(vector), 0, count * sizeof(list_entry_t));
		break;
	default:
		memset(FlatVector::GetDataMutable(vector), 0, count * GetTypeIdSize(type.InternalType()));
		break;
	}
}

static auto CV2CastExec(Vector &input, Vector &output, idx_t count, CastParameters &parameters) -> bool {
	if (count == 0) {
		return true;
	}
	const auto &bound_data = parameters.cast_data->Cast<CV2CastBoundData>();

	// A try cast is exactly the case where the engine handed us a slot to write a message into instead of aborting.
	const auto is_try_cast = parameters.error_message != nullptr;
	const auto &call = is_try_cast ? *bound_data.try_call : *bound_data.call;

	if (!parameters.local_state) {
		throw InvalidInputException("Cannot run an extension cast function without a context");
	}
	auto &local_state = parameters.local_state->Cast<CV2CastLocalState>();
	auto &context = local_state.context.get();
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
		ZeroInitialize(result, count);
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
	if (call->GetExpressionClass() != ExpressionClass::BOUND_FUNCTION) {
		throw InternalException("Cast function %s did not bind to a function call", function.GetName());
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

	BoundCastInfo cast_info(CV2CastExec, make_uniq<CV2CastBoundData>(std::move(call), std::move(try_call)),
	                        CV2CastInitLocalState);
	cast_info.SetStability(stability);
	// the callbacks of the functions can report an error for any types
	cast_info.SetFallible();
	return cast_info;
}

//! The registration of a cast made from a scalar function
struct CV2CastRegistration {
	LogicalType source_type;
	LogicalType target_type;
	shared_ptr<BindCastInfo> info;

	CV2CastRegistration(duckdb_v2_scalar_function_handle function, duckdb_v2_scalar_function_handle try_function,
	                    DatabaseInstance &target) {
		if (function == try_function) {
			throw InvalidInputException("The cast function and the try function of a cast must be different handles");
		}
		auto scalar_function = BuildScalarFunctionForCast(function, target);
		auto try_scalar_function = BuildScalarFunctionForCast(try_function, target);
		auto &signature = scalar_function.GetSignature();
		auto &try_signature = try_scalar_function.GetSignature();
		source_type = signature.GetParameter(0).GetType();
		target_type = signature.GetReturnType();
		if (try_signature.GetParameter(0).GetType() != source_type || try_signature.GetReturnType() != target_type) {
			throw InvalidInputException("The try function of a cast must have the same parameter and return type as "
			                            "the cast function: %s -> %s, not %s -> %s",
			                            source_type.ToString(), target_type.ToString(),
			                            try_signature.GetParameter(0).GetType().ToString(),
			                            try_signature.GetReturnType().ToString());
		}
		info = make_shared_ptr<CV2CastBindFunctionInfo>(std::move(scalar_function), std::move(try_scalar_function));
	}
};

} // namespace duckdb::capiv2

//----------------------------------------------------------------------------------------------------------------------
// Public Functions
//----------------------------------------------------------------------------------------------------------------------

using namespace duckdb::capiv2;

DUCKDB_V2_ERROR duckdb_v2_connection_register_cast(duckdb_v2_connection_handle conn,
                                                   duckdb_v2_scalar_function_handle function,
                                                   duckdb_v2_scalar_function_handle try_function,
                                                   int64_t implicit_cast_cost, duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(conn);
	DUCKDB_CHECK_ARG(function);
	DUCKDB_CHECK_ARG(try_function);
	return WithErrorHandler(err, [&]() {
		auto &db = *Convert(conn)->context->db;
		CV2CastRegistration registration(function, try_function, db);
		auto &casts = duckdb::DBConfig::GetConfig(db).GetCastFunctions();
		casts.RegisterCastFunction(registration.source_type, registration.target_type, CV2CastBind, registration.info,
		                           implicit_cast_cost);
	});
}

DUCKDB_V2_ERROR duckdb_v2_extension_register_cast(duckdb_v2_extension_handle extension,
                                                  duckdb_v2_scalar_function_handle function,
                                                  duckdb_v2_scalar_function_handle try_function,
                                                  int64_t implicit_cast_cost, duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(extension);
	DUCKDB_CHECK_ARG(function);
	DUCKDB_CHECK_ARG(try_function);
	return WithErrorHandler(err, [&]() {
		auto &loader = GetExtensionLoader(extension);
		CV2CastRegistration registration(function, try_function, loader.GetDatabaseInstance());
		loader.RegisterCastFunction(registration.source_type, registration.target_type, CV2CastBind, registration.info,
		                            implicit_cast_cost);
	});
}
