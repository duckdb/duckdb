#include "duckdb/main/capi_v2/capi_v2_internal.hpp"
#include "duckdb/main/capi_v2/capi_v2_function_internal.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/scalar_function_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "duckdb/catalog/catalog_transaction.hpp"
#include "duckdb/common/limits.hpp"
#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/function/function_binder.hpp"
#include "duckdb/optimizer/statistics_propagator.hpp"
#include "duckdb/parser/parsed_data/create_scalar_function_info.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"

namespace duckdb::capiv2 {

class CV2FunctionData final : public FunctionData {
public:
	// The bind data set by the user
	shared_ptr<CV2UserData> handle;

	auto Copy() const -> unique_ptr<FunctionData> override {
		auto copy = make_uniq<CV2FunctionData>();
		copy->handle = handle;
		return std::move(copy);
	}

	auto Equals(const FunctionData &other) const -> bool override {
		const auto &other_data = other.Cast<CV2FunctionData>();
		return handle && other_data.handle && handle->Equals(*other_data.handle);
	}
};

//! The bind data of a call replaced by another call: the bound replacement, which bind_expression emits instead
class CV2ReplacementData final : public FunctionData {
public:
	explicit CV2ReplacementData(unique_ptr<Expression> expression_p) : expression(std::move(expression_p)) {
	}

	unique_ptr<Expression> expression;

	auto Copy() const -> unique_ptr<FunctionData> override {
		return make_uniq<CV2ReplacementData>(expression->Copy());
	}

	auto Equals(const FunctionData &other) const -> bool override {
		return expression->Equals(*other.Cast<CV2ReplacementData>().expression);
	}
};

class CV2FunctionLocalState final : public FunctionLocalState {
public:
	CV2UserData handle;
};

//! How deep replacement calls may nest, so that a function replacing its call with itself fails to bind
static constexpr idx_t MAX_REPLACEMENT_DEPTH = 32;
//! The replacement calls being bound on this thread
static thread_local idx_t replacement_depth = 0;

class CV2ReplacementDepthGuard {
public:
	CV2ReplacementDepthGuard() {
		if (replacement_depth >= MAX_REPLACEMENT_DEPTH) {
			throw BinderException(
			    "Scalar function replacements nest more than %llu calls deep: a function replaces its "
			    "call with itself, directly or through other functions",
			    MAX_REPLACEMENT_DEPTH);
		}
		replacement_depth++;
	}
	~CV2ReplacementDepthGuard() {
		replacement_depth--;
	}
	CV2ReplacementDepthGuard(const CV2ReplacementDepthGuard &) = delete;
	CV2ReplacementDepthGuard &operator=(const CV2ReplacementDepthGuard &) = delete;
};

static constexpr const char *SCALAR_BIND_DATA_ERROR =
    "Scalar functions set the bind data through duckdb_v2_scalar_function_bind_set_bind_data";

//! The arguments of a scalar call before they are cast to the parameter types - the bind data cannot be set
class CV2ResolveTypesBindInfo final : public CV2FunctionBindInfo {
public:
	CV2ResolveTypesBindInfo(const BoundScalarFunction &function, void *user_data,
	                        const ResolveScalarFunctionTypesInput &input)
	    : CV2FunctionBindInfo(function, user_data), input(input) {
		D_ASSERT(GetArgCount() == input.GetArgumentCount());
		bind_data_error = SCALAR_BIND_DATA_ERROR;
	}

	LogicalType GetArgType(idx_t index) const override {
		return input.GetArgumentType(index);
	}
	Value GetArgValue(idx_t index) const override {
		return input.GetConstant(index);
	}

private:
	const ResolveScalarFunctionTypesInput &input;
};

class CV2BindInfo {
public:
	explicit CV2BindInfo(idx_t arg_count) : arg_count(arg_count) {
	}

	//! The number of arguments of the call
	idx_t arg_count;
	//! The bind data the callback set, or nullptr
	shared_ptr<CV2UserData> out_bind_data;
	//! The stability the callback set for this call, if any
	optional<FunctionStability> stability;
	//! The monotonicity the callback set for this call, per argument
	vector<pair<idx_t, Monotonicity>> monotonicity;
	//! The function the callback replaced the call with, if any
	optional<string> replacement_name;
	vector<idx_t> replacement_args;
	//! Whether the callback replaced the call with the overload the function overrode
	bool call_overridden = false;
};

static auto Convert(duckdb_v2_scalar_function_bind_info_handle info) -> CV2BindInfo * {
	return reinterpret_cast<CV2BindInfo *>(info);
}
static auto Convert(CV2BindInfo *info) -> duckdb_v2_scalar_function_bind_info_handle {
	return reinterpret_cast<duckdb_v2_scalar_function_bind_info_handle>(info);
}

class CV2ResolveTypesInfo {
public:
	explicit CV2ResolveTypesInfo(BoundScalarFunction &bound_function) : bound_function(bound_function) {
	}

	BoundScalarFunction &bound_function;
};

static auto Convert(duckdb_v2_scalar_function_resolve_types_info_handle info) -> CV2ResolveTypesInfo * {
	return reinterpret_cast<CV2ResolveTypesInfo *>(info);
}
static auto Convert(CV2ResolveTypesInfo *info) -> duckdb_v2_scalar_function_resolve_types_info_handle {
	return reinterpret_cast<duckdb_v2_scalar_function_resolve_types_info_handle>(info);
}

class CV2InitInfo {
public:
	void *in_user_data = nullptr;
	void *in_bind_data = nullptr;

	duckdb_v2_opaque out_init_data = {};
};

static auto Convert(duckdb_v2_scalar_function_init_info_handle info) -> CV2InitInfo * {
	return reinterpret_cast<CV2InitInfo *>(info);
}
static auto Convert(CV2InitInfo *info) -> duckdb_v2_scalar_function_init_info_handle {
	return reinterpret_cast<duckdb_v2_scalar_function_init_info_handle>(info);
}

class CV2ExecInfo {
public:
	void *in_user_data = nullptr;
	void *in_bind_data = nullptr;
	void *in_init_data = nullptr;

	DataChunk *input;
	//! Tells the four parts of the argument list apart
	const BoundScalarFunction *function = nullptr;
	Vector *result;
};

static auto Convert(duckdb_v2_scalar_function_exec_info_handle info) -> CV2ExecInfo * {
	return reinterpret_cast<CV2ExecInfo *>(info);
}
static auto Convert(CV2ExecInfo *info) -> duckdb_v2_scalar_function_exec_info_handle {
	return reinterpret_cast<duckdb_v2_scalar_function_exec_info_handle>(info);
}

class CV2ScalarStatsInfo {
public:
	CV2ScalarStatsInfo(const BoundScalarFunction &function, BaseStatistics &result)
	    : function(function), result_stats(CV2Stats::Writable(result)) {
	}

	void *in_user_data = nullptr;
	void *in_bind_data = nullptr;

	//! Tells the four parts of the argument list apart
	const BoundScalarFunction &function;
	vector<CV2Stats> arg_stats;
	CV2Stats result_stats;
	//! What the engine's own propagation reads
	optional_ptr<ClientContext> context;
	optional_ptr<FunctionStatisticsInput> input;
};

static auto Convert(duckdb_v2_scalar_function_stats_info_handle info) -> CV2ScalarStatsInfo * {
	return reinterpret_cast<CV2ScalarStatsInfo *>(info);
}
static auto Convert(CV2ScalarStatsInfo *info) -> duckdb_v2_scalar_function_stats_info_handle {
	return reinterpret_cast<duckdb_v2_scalar_function_stats_info_handle>(info);
}

class CV2ScalarFunctionInfo : public ScalarFunctionInfo {
public:
	duckdb_v2_scalar_function_resolve_types_callback_fn resolve_types_cb = nullptr;
	duckdb_v2_scalar_function_bind_callback_fn bind_cb = nullptr;
	duckdb_v2_scalar_function_init_callback_fn init_cb = nullptr;
	duckdb_v2_scalar_function_exec_callback_fn exec_cb = nullptr;
	duckdb_v2_scalar_function_stats_callback_fn stats_cb = nullptr;
	shared_ptr<CV2UserData> user_data = nullptr;
	//! The schema the function is registered in, where a replacement call is looked up
	Identifier schema = Identifier::DefaultSchema();
	//! The overload the function replaced when it was registered, if any
	shared_ptr<const ScalarFunction> overridden;
};

static auto CV2ScalarResolveTypes(ResolveScalarFunctionTypesInput &input) -> void {
	auto &bound_function = input.GetBoundFunction();
	const auto &info = bound_function.GetExtraFunctionInfo().Cast<CV2ScalarFunctionInfo>();

	CV2ResolveTypesBindInfo bind_info(bound_function, info.user_data ? info.user_data->GetData() : nullptr, input);
	CV2ResolveTypesInfo result_info(bound_function);

	CV2ErrorInfo err = {};
	auto err_ptr = Convert(&err);
	CV2CallbackContext callback_context(input.GetClientContext());
	info.resolve_types_cb(Convert(&bind_info), Convert(&result_info), Convert(&callback_context), &err_ptr);

	if (err.HasError()) {
		err.ThrowAsException();
	}
}

//! Emits the bound replacement of a replaced call
static auto CV2ScalarEmitReplacement(FunctionBindExpressionInput &input) -> unique_ptr<Expression> {
	return input.bind_data->Cast<CV2ReplacementData>().expression->Copy();
}

//! How much a stability restricts reuse of the result: VOLATILE restricts most
static auto StabilityRank(FunctionStability stability) -> idx_t {
	switch (stability) {
	case FunctionStability::CONSISTENT:
		return 0;
	case FunctionStability::CONSISTENT_WITHIN_QUERY:
		return 1;
	case FunctionStability::VOLATILE:
		return 2;
	default:
		throw InternalException("Unknown function stability");
	}
}

//! Makes bind_expression emit the bound replacement in place of the call being bound
static auto CV2ScalarUseReplacement(BindScalarFunctionInput &input, unique_ptr<Expression> expression,
                                    const optional<FunctionStability> &bind_stability) -> unique_ptr<FunctionData> {
	// the call is as stable as the expression it is replaced with, which binding it already accounted for
	auto stability = FunctionStability::CONSISTENT;
	if (expression->IsVolatile()) {
		stability = FunctionStability::VOLATILE;
	} else if (expression->RequiresRebind()) {
		stability = FunctionStability::CONSISTENT_WITHIN_QUERY;
	}
	// unless the bind callback set a stricter one for the call, e.g. because it picked the replacement from state
	// outside the query - the stability the function was registered with does not count
	if (bind_stability && StabilityRank(*bind_stability) > StabilityRank(stability)) {
		stability = *bind_stability;
		// the emitted replacement carries the declaration, as folding and index validation read it from there
		if (expression->GetExpressionClass() == ExpressionClass::BOUND_FUNCTION) {
			expression->Cast<BoundFunctionExpression>().FunctionMutable().SetStability(stability);
		} else if (stability == FunctionStability::VOLATILE) {
			throw BinderException("A scalar function call declared volatile at bind time cannot be replaced with an "
			                      "expression that is not a function call");
		}
	}
	// a choice that depends on state outside the query is made again for every execution
	if (bind_stability && *bind_stability != FunctionStability::CONSISTENT && input.HasBinder()) {
		input.GetBinder().SetAlwaysRequireRebind();
	}
	input.GetBoundFunction().SetStability(stability);
	input.GetBoundFunction().SetBindExpressionCallback(CV2ScalarEmitReplacement);
	return make_uniq<CV2ReplacementData>(std::move(expression));
}

//! The binder of the query the call is bound in, if any: a replacement that depends on the query rebinds it
static auto QueryBinder(BindScalarFunctionInput &input) -> optional_ptr<Binder> {
	return input.HasBinder() ? &input.GetBinder() : nullptr;
}

//! Binds the overload the function overrode to the arguments of the call
static auto CV2ScalarCallOverridden(BindScalarFunctionInput &input, const shared_ptr<const ScalarFunction> &overridden,
                                    const optional<FunctionStability> &bind_stability) -> unique_ptr<FunctionData> {
	if (!overridden) {
		throw InvalidInputException("The scalar function did not override an overload when it was registered");
	}
	vector<unique_ptr<Expression>> children;
	for (auto &argument : input.GetArguments()) {
		children.push_back(argument->Copy());
	}
	CV2ReplacementDepthGuard depth_guard;
	auto binder = input.NestedFunctionBinder();
	auto expression = binder.BindScalarFunction(overridden, std::move(children), false, QueryBinder(input));
	return CV2ScalarUseReplacement(input, std::move(expression), bind_stability);
}

//! Binds the replacement call, which bind_expression then emits in place of the call being bound
static auto CV2ScalarReplaceCall(BindScalarFunctionInput &input, const Identifier &schema, const string &name,
                                 const vector<idx_t> &arg_indices, const optional<FunctionStability> &bind_stability)
    -> unique_ptr<FunctionData> {
	auto &context = input.GetClientContext();
	auto &arguments = input.GetArguments();
	vector<unique_ptr<Expression>> children;
	for (auto index : arg_indices) {
		if (index >= arguments.size()) {
			throw InvalidInputException("Argument index %llu of the replacement call is out of range", index);
		}
		children.push_back(arguments[index]->Copy());
	}
	CV2ReplacementDepthGuard depth_guard;
	auto &catalog = Catalog::GetSystemCatalog(context);
	QualifiedName qualified_name(catalog.GetName(), schema, Identifier(name));
	auto &entry = catalog.GetEntry<ScalarFunctionCatalogEntry>(context, qualified_name);
	auto binder = input.NestedFunctionBinder();
	ErrorData error;
	auto expression = binder.BindScalarFunction(entry, std::move(children), error, false, QueryBinder(input));
	if (!expression) {
		error.Throw();
	}
	return CV2ScalarUseReplacement(input, std::move(expression), bind_stability);
}

static auto CV2ScalarBind(BindScalarFunctionInput &input) -> unique_ptr<FunctionData> {
	const auto &info = input.GetBoundFunction().GetExtraFunctionInfo().Cast<CV2ScalarFunctionInfo>();

	auto &bound_function = input.GetBoundFunction();
	CV2ExpressionBindInfo bind_info(bound_function, info.user_data ? info.user_data->GetData() : nullptr, input);
	bind_info.bind_data_error = SCALAR_BIND_DATA_ERROR;
	CV2BindInfo result_info(input.GetArguments().size());

	CV2ErrorInfo err = {};
	auto err_ptr = Convert(&err);
	CV2CallbackContext callback_context(input.GetClientContext());
	info.bind_cb(Convert(&bind_info), Convert(&result_info), Convert(&callback_context), &err_ptr);

	unique_ptr<FunctionData> result = nullptr;
	if (result_info.out_bind_data) {
		auto set_result = make_uniq<CV2FunctionData>();
		set_result->handle = std::move(result_info.out_bind_data);
		result = std::move(set_result);
	}

	if (err.HasError()) {
		err.ThrowAsException();
	}

	if (result_info.stability) {
		bound_function.SetStability(*result_info.stability);
	}
	for (auto &entry : result_info.monotonicity) {
		auto props = bound_function.GetArgProperties(entry.first);
		props.monotonicity = entry.second;
		bound_function.SetArgProperties(entry.first, props);
	}
	if (result_info.call_overridden) {
		return CV2ScalarCallOverridden(input, info.overridden, result_info.stability);
	}
	if (result_info.replacement_name) {
		return CV2ScalarReplaceCall(input, info.schema, *result_info.replacement_name, result_info.replacement_args,
		                            result_info.stability);
	}

	return result;
}

static auto CV2BindDataPointer(optional_ptr<const FunctionData> bind_data) -> void * {
	if (!bind_data) {
		return nullptr;
	}
	auto &handle = bind_data->Cast<CV2FunctionData>().handle;
	return handle ? handle->GetData() : nullptr;
}

unique_ptr<FunctionLocalState> CV2ScalarInitState(const BoundScalarFunction &function,
                                                  optional_ptr<const FunctionData> bind_data,
                                                  optional_ptr<ClientContext> context) {
	const auto &info = function.GetExtraFunctionInfo().Cast<CV2ScalarFunctionInfo>();
	if (!info.init_cb) {
		return nullptr;
	}

	CV2InitInfo args = {};
	args.in_user_data = info.user_data ? info.user_data->GetData() : nullptr;
	args.in_bind_data = CV2BindDataPointer(bind_data);

	CV2ErrorInfo err = {};
	auto err_ptr = Convert(&err);
	// an index maintains its keys without a client context
	optional<CV2CallbackContext> callback_context;
	if (context) {
		callback_context.emplace(*context);
	}
	info.init_cb(Convert(&args), callback_context ? Convert(&*callback_context) : nullptr, &err_ptr);

	unique_ptr<FunctionLocalState> result = nullptr;
	if (args.out_init_data.ptr) {
		auto set_result = make_uniq<CV2FunctionLocalState>();
		set_result->handle = CV2UserData(args.out_init_data.ptr, args.out_init_data.destroy, args.out_init_data.equals);
		result = std::move(set_result);
	}

	// Throw after setting the state, so that it is destroyed even if we error.
	if (err.HasError()) {
		err.ThrowAsException();
	}
	return result;
}

void CV2ScalarInvoke(const BoundScalarFunction &function, optional_ptr<const FunctionData> bind_data,
                     optional_ptr<FunctionLocalState> local_state, optional_ptr<ClientContext> context,
                     DataChunk &input, Vector &result, CV2ErrorInfo &err) {
	const auto &info = function.GetExtraFunctionInfo().Cast<CV2ScalarFunctionInfo>();

	CV2ExecInfo args;
	args.in_user_data = info.user_data ? info.user_data->GetData() : nullptr;
	args.in_bind_data = CV2BindDataPointer(bind_data);
	if (local_state) {
		args.in_init_data = local_state->Cast<CV2FunctionLocalState>().handle.GetData();
	}
	args.input = &input;
	args.function = &function;
	args.result = &result;

	auto err_ptr = Convert(&err);
	// an index maintains its keys without a client context
	optional<CV2CallbackContext> callback_context;
	if (context) {
		callback_context.emplace(*context);
	}
	info.exec_cb(Convert(&args), callback_context ? Convert(&*callback_context) : nullptr, &err_ptr);
}

static auto CV2ScalarInit(ExpressionState &state, const BoundFunctionExpression &expr,
                          optional_ptr<const FunctionData> bind_data) -> unique_ptr<FunctionLocalState> {
	return CV2ScalarInitState(expr.Function(), bind_data,
	                          state.HasClientContext() ? &state.GetClientContext() : nullptr);
}

static auto CV2ScalarExec(DataChunk &input, ExpressionState &state, Vector &result) -> void {
	auto &expr = state.expr.Cast<BoundFunctionExpression>();
	CV2ErrorInfo err = {};
	CV2ScalarInvoke(expr.Function(), expr.BindInfo().get(), ExecuteFunctionState::GetFunctionState(state),
	                state.HasClientContext() ? &state.GetClientContext() : nullptr, input, result, err);
	if (err.HasError()) {
		err.ThrowAsException();
	}
	FlatVector::DropAllValidMasks(result);
}

static auto CV2ScalarStats(ClientContext &context, FunctionStatisticsInput &input) -> unique_ptr<BaseStatistics> {
	const auto &function = input.expr.Function();
	const auto &info = function.GetExtraFunctionInfo().Cast<CV2ScalarFunctionInfo>();

	auto result = BaseStatistics::CreateUnknown(input.expr.GetReturnType());
	CV2ScalarStatsInfo args(function, result);
	args.context = &context;
	args.input = &input;
	args.in_user_data = info.user_data ? info.user_data->GetData() : nullptr;
	if (input.bind_data) {
		const auto &bind_data = input.bind_data->Cast<CV2FunctionData>();
		args.in_bind_data = bind_data.handle ? bind_data.handle->GetData() : nullptr;
	}
	args.arg_stats.reserve(input.child_stats.size());
	for (const auto &child_stats : input.child_stats) {
		args.arg_stats.emplace_back(child_stats);
	}

	CV2ErrorInfo err = {};
	auto err_ptr = Convert(&err);
	CV2CallbackContext callback_context(context);
	info.stats_cb(Convert(&args), Convert(&callback_context), &err_ptr);

	if (err.HasError()) {
		err.ThrowAsException();
	}

	return result.ToUnique();
}

class CV2ScalarFunction {
public:
	explicit CV2ScalarFunction(DatabaseInstance &db) : db(db) {
		// The exec callback's error slot makes failure part of the API contract, so the function defaults to fallible:
		// a non-fallible function turns any execution error reported through the slot into an internal error.
		properties.SetFallible();
	}

	//! Validates the configuration and builds the scalar function to register on `target`, which replaces the
	//! overload `overridden` of the function of its name, if any. The function takes over the callbacks and user data.
	ScalarFunction Build(DatabaseInstance &target, shared_ptr<const ScalarFunction> overridden = nullptr) {
		Validate(target);
		return Assemble(std::move(info), std::move(overridden));
	}

	//! Builds the function a cast is registered from: one concrete parameter, converting to the concrete return type.
	//! The handle keeps its configuration: the function gets a copy, sharing the user data.
	ScalarFunction BuildForCast(DatabaseInstance &target) {
		ValidateForCast(target);
		return Assemble(info);
	}

	//! Throws unless the function can be registered as a cast on `target`
	void ValidateForCast(DatabaseInstance &target) {
		if (signature.GetParameterCount() != 1 || signature.IsVariadic() ||
		    !signature.GetParameter(0).AcceptsPosition()) {
			throw InvalidInputException("A cast function must take exactly one standard parameter: the value to cast.");
		}
		if (!signature.GetParameter(0).GetType().IsComplete()) {
			throw InvalidInputException("The parameter of a cast function must be a fully defined concrete type");
		}
		if (info.resolve_types_cb) {
			throw InvalidInputException("A cast function cannot have a resolve types callback: its types are fixed.");
		}
		// a cast converts its input as it is: there is no call whose arguments a collation could be pushed into
		if (properties.GetCollationHandling() != FunctionCollationHandling::PROPAGATE_COLLATIONS) {
			throw InvalidInputException("A cast function cannot declare a collation handling other than the default.");
		}
		Validate(target);
	}

private:
	//! Throws unless the configuration can be registered on `target`
	void Validate(DatabaseInstance &target) {
		CheckRegistrationTarget(db, target, "scalar function");
		if (name.empty()) {
			throw InvalidInputException("Function name cannot be empty.");
		}
		if (!info.exec_cb) {
			throw InvalidInputException("Exec callback must be set for the function.");
		}

		const auto &return_type = signature.GetReturnType();

		// ANY is allowed as a placeholder return type only when a resolve types callback is present to resolve the
		// actual type.
		if (return_type.id() == LogicalTypeId::ANY) {
			if (info.resolve_types_cb == nullptr) {
				throw InvalidInputException(
				    "An ANY return type requires a resolve types callback to set the concrete return type.");
			}
		} else {
			if (return_type.id() == LogicalTypeId::INVALID) {
				throw InvalidInputException("Return type must be set for the function.");
			}
			if (!return_type.IsComplete()) {
				throw InvalidInputException("Return type must be a fully defined concrete type");
			}
		}

		signature.Verify();
		if (!signature.IsVariadic() && arg_properties.size() > signature.GetParameterCount()) {
			throw InvalidInputException("Argument monotonicity was set for argument %llu, but the function has %llu "
			                            "parameters",
			                            arg_properties.size() - 1, signature.GetParameterCount());
		}
	}

	//! The scalar function made of the validated configuration and `function_info`
	ScalarFunction Assemble(CV2ScalarFunctionInfo function_info,
	                        shared_ptr<const ScalarFunction> overridden = nullptr) {
		const auto &return_type = signature.GetReturnType();
		ScalarFunction function(name, {}, return_type, CV2ScalarExec);
		function.SetProperties(properties);
		function.GetSignature() = signature;
		if (!arg_properties.empty()) {
			function.SetArgProperties(arg_properties);
		}

		if (function_info.resolve_types_cb) {
			function.SetResolveTypesCallback(CV2ScalarResolveTypes);
		}
		if (function_info.bind_cb) {
			function.SetBindCallback(CV2ScalarBind);
		}
		if (function_info.init_cb) {
			function.SetInitStateCallback(CV2ScalarInit);
		}
		if (function_info.stats_cb) {
			function.SetStatisticsCallback(CV2ScalarStats);
		}
		function_info.schema = schema;
		function_info.overridden = std::move(overridden);
		function.SetExtraFunctionInfo<CV2ScalarFunctionInfo>(std::move(function_info));

		return function;
	}

public:
	//! The database it was created for: the only one it can be registered on.
	DatabaseInstance &db;
	FunctionSignature signature;
	CV2FunctionDocs docs;
	CV2ScalarFunctionInfo info;
	Identifier name;
	//! The schema of the system catalog the function is registered in
	Identifier schema = Identifier::DefaultSchema();
	FunctionProperties properties;
	vector<ArgProperties> arg_properties;
};

//! The overload of an existing function that a function with `signature` replaces, if any
static auto FindOverridden(optional_ptr<CatalogEntry> entry, const FunctionSignature &signature)
    -> shared_ptr<const ScalarFunction> {
	if (!entry || entry->type != CatalogType::SCALAR_FUNCTION_ENTRY) {
		return nullptr;
	}
	for (auto &function : entry->Cast<ScalarFunctionCatalogEntry>().functions.functions) {
		if (function->GetSignature().IsSameOverload(signature)) {
			return function;
		}
	}
	return nullptr;
}

static auto ConvertMonotonicity(DUCKDB_V2_FUNCTION_MONOTONICITY monotonicity) -> Monotonicity {
	switch (monotonicity) {
	case DUCKDB_V2_FUNCTION_MONOTONICITY_UNKNOWN:
		return Monotonicity::UNKNOWN;
	case DUCKDB_V2_FUNCTION_MONOTONICITY_CONSTANT:
		return Monotonicity::CONSTANT;
	case DUCKDB_V2_FUNCTION_MONOTONICITY_NON_DECREASING:
		return Monotonicity::NON_DECREASING;
	case DUCKDB_V2_FUNCTION_MONOTONICITY_STRICTLY_INCREASING:
		return Monotonicity::STRICTLY_INCREASING;
	case DUCKDB_V2_FUNCTION_MONOTONICITY_NON_INCREASING:
		return Monotonicity::NON_INCREASING;
	case DUCKDB_V2_FUNCTION_MONOTONICITY_STRICTLY_DECREASING:
		return Monotonicity::STRICTLY_DECREASING;
	default:
		throw InvalidInputException("Unknown function monotonicity %d", static_cast<int>(monotonicity));
	}
}

static auto Convert(duckdb_v2_scalar_function_handle func) -> CV2ScalarFunction * {
	return reinterpret_cast<CV2ScalarFunction *>(func);
}
static auto Convert(CV2ScalarFunction *func) -> duckdb_v2_scalar_function_handle {
	return reinterpret_cast<duckdb_v2_scalar_function_handle>(func);
}

ScalarFunction BuildScalarFunctionForCast(duckdb_v2_scalar_function_handle function, DatabaseInstance &target) {
	return Convert(function)->BuildForCast(target);
}

} // namespace duckdb::capiv2

//----------------------------------------------------------------------------------------------------------------------
// Public Functions
//----------------------------------------------------------------------------------------------------------------------

using namespace duckdb::capiv2;

DUCKDB_V2_ERROR duckdb_v2_scalar_function_create(duckdb_v2_factory_handle factory,
                                                 duckdb_v2_scalar_function_handle *function,
                                                 duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(factory);
	DUCKDB_CHECK_ARG(function);
	*function = nullptr;
	return WithErrorHandler(err, [&]() {
		auto result = duckdb::make_uniq<CV2ScalarFunction>(Convert(factory)->GetDatabase());
		*function = Convert(result.release());
	});
}

DUCKDB_V2_ERROR duckdb_v2_scalar_function_set_schema(duckdb_v2_scalar_function_handle function, const char *schema,
                                                     idx_t schema_length, duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(function);
	DUCKDB_CHECK_STR_ARG(schema, schema_length);
	return WithErrorHandler(err, [&]() {
		auto name = ConvertIdentifierName(schema, schema_length);
		if (name.empty()) {
			throw duckdb::InvalidInputException("Schema name cannot be empty.");
		}
		Convert(function)->schema = duckdb::Identifier(name);
	});
}

DUCKDB_V2_ERROR duckdb_v2_scalar_function_set_name(duckdb_v2_scalar_function_handle function, const char *name,
                                                   idx_t name_length, duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(function);
	DUCKDB_CHECK_STR_ARG(name, name_length);
	return WithErrorHandler(
	    err, [&]() { Convert(function)->name = duckdb::Identifier(ConvertIdentifierName(name, name_length)); });
}

DUCKDB_V2_ERROR duckdb_v2_scalar_function_get_docs(duckdb_v2_scalar_function_handle function,
                                                   duckdb_v2_function_docs_handle *docs,
                                                   duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(function);
	DUCKDB_CHECK_ARG(docs);
	return WithErrorHandler(err, [&]() { *docs = Convert(&Convert(function)->docs); });
}

DUCKDB_V2_ERROR duckdb_v2_scalar_function_get_signature(duckdb_v2_scalar_function_handle function,
                                                        duckdb_v2_function_signature_handle *sig,
                                                        duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(function);
	DUCKDB_CHECK_ARG(sig);
	return WithErrorHandler(err, [&]() { *sig = Convert(&Convert(function)->signature); });
}

DUCKDB_V2_ERROR duckdb_v2_scalar_function_set_user_data(duckdb_v2_scalar_function_handle function,
                                                        duckdb_v2_opaque *user_data, duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(function);
	DUCKDB_CHECK_ARG(user_data);
	return WithErrorHandler(err, [&]() {
		Convert(function)->info.user_data =
		    duckdb::make_shared_ptr<CV2UserData>(user_data->ptr, user_data->destroy, user_data->equals);
	});
}

DUCKDB_V2_ERROR duckdb_v2_scalar_function_set_property(duckdb_v2_scalar_function_handle function,
                                                       DUCKDB_V2_FUNCTION_PROPERTY_KEY key,
                                                       DUCKDB_V2_FUNCTION_PROPERTY_VALUE value,
                                                       duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(function);
	return WithErrorHandler(err, [&]() { SetScalarFunctionProperty(Convert(function)->properties, key, value); });
}

DUCKDB_V2_ERROR duckdb_v2_scalar_function_set_generic_property(duckdb_v2_scalar_function_handle function,
                                                               const char *name, idx_t name_length,
                                                               duckdb_v2_value_handle value,
                                                               duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(function);
	DUCKDB_CHECK_STR_ARG(name, name_length);
	DUCKDB_CHECK_ARG(value);
	return WithErrorHandler(
	    err, [&]() { SetGenericFunctionProperty(Convert(function)->properties, name, name_length, *Convert(value)); });
}

DUCKDB_V2_ERROR duckdb_v2_scalar_function_get_generic_property(duckdb_v2_scalar_function_handle function,
                                                               const char *name, idx_t name_length,
                                                               duckdb_v2_value_handle *out_value,
                                                               duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(function);
	DUCKDB_CHECK_STR_ARG(name, name_length);
	DUCKDB_CHECK_ARG(out_value);
	*out_value = nullptr;
	return WithErrorHandler(
	    err, [&]() { *out_value = GetGenericFunctionProperty(Convert(function)->properties, name, name_length); });
}

DUCKDB_V2_ERROR
duckdb_v2_scalar_function_set_resolve_types_callback(duckdb_v2_scalar_function_handle function,
                                                     duckdb_v2_scalar_function_resolve_types_callback_fn callback,
                                                     duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(function);
	return WithErrorHandler(err, [&]() { Convert(function)->info.resolve_types_cb = callback; });
}

DUCKDB_V2_ERROR duckdb_v2_scalar_function_set_bind_callback(duckdb_v2_scalar_function_handle function,
                                                            duckdb_v2_scalar_function_bind_callback_fn callback,
                                                            duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(function);
	return WithErrorHandler(err, [&]() { Convert(function)->info.bind_cb = callback; });
}

DUCKDB_V2_ERROR duckdb_v2_scalar_function_set_init_callback(duckdb_v2_scalar_function_handle function,
                                                            duckdb_v2_scalar_function_init_callback_fn callback,
                                                            duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(function);
	return WithErrorHandler(err, [&]() { Convert(function)->info.init_cb = callback; });
}

DUCKDB_V2_ERROR duckdb_v2_scalar_function_set_exec_callback(duckdb_v2_scalar_function_handle function,
                                                            duckdb_v2_scalar_function_exec_callback_fn callback,
                                                            duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(function);
	return WithErrorHandler(err, [&]() { Convert(function)->info.exec_cb = callback; });
}

DUCKDB_V2_ERROR duckdb_v2_scalar_function_set_stats_callback(duckdb_v2_scalar_function_handle function,
                                                             duckdb_v2_scalar_function_stats_callback_fn callback,
                                                             duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(function);
	return WithErrorHandler(err, [&]() { Convert(function)->info.stats_cb = callback; });
}

DUCKDB_V2_ERROR
duckdb_v2_scalar_function_resolve_types_set_return_type(duckdb_v2_scalar_function_resolve_types_info_handle info,
                                                        duckdb_v2_logical_type_handle return_type,
                                                        duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(info);
	DUCKDB_CHECK_ARG(return_type);
	return WithErrorHandler(err, [&]() {
		auto type = Convert(return_type);
		Convert(info)->bound_function.SetReturnType(*type);
	});
}

DUCKDB_V2_ERROR duckdb_v2_scalar_function_bind_set_bind_data(duckdb_v2_scalar_function_bind_info_handle info,
                                                             duckdb_v2_opaque *data, duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(info);
	DUCKDB_CHECK_ARG(data);
	return WithErrorHandler(err, [&]() {
		Convert(info)->out_bind_data =
		    data->ptr ? duckdb::make_shared_ptr<CV2UserData>(data->ptr, data->destroy, data->equals) : nullptr;
	});
}

DUCKDB_V2_ERROR duckdb_v2_scalar_function_set_argument_monotonicity(duckdb_v2_scalar_function_handle function,
                                                                    idx_t index,
                                                                    DUCKDB_V2_FUNCTION_MONOTONICITY monotonicity,
                                                                    duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(function);
	return WithErrorHandler(err, [&]() {
		if (index == duckdb::NumericLimits<idx_t>::Maximum()) {
			throw duckdb::InvalidInputException("Argument index %llu of the monotonicity is out of range", index);
		}
		auto value = ConvertMonotonicity(monotonicity);
		auto &props = Convert(function)->arg_properties;
		if (props.size() <= index) {
			props.resize(index + 1);
		}
		props[index].monotonicity = value;
	});
}

DUCKDB_V2_ERROR duckdb_v2_scalar_function_bind_set_property(duckdb_v2_scalar_function_bind_info_handle info,
                                                            DUCKDB_V2_FUNCTION_PROPERTY_KEY key,
                                                            DUCKDB_V2_FUNCTION_PROPERTY_VALUE value,
                                                            duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(info);
	return WithErrorHandler(err, [&]() {
		if (key != DUCKDB_V2_FUNCTION_PROPERTY_STABILITY) {
			throw duckdb::InvalidInputException("Only the stability of a scalar function call can be set at bind time");
		}
		duckdb::FunctionProperties props;
		SetScalarFunctionProperty(props, key, value);
		Convert(info)->stability = props.GetStability();
	});
}

DUCKDB_V2_ERROR
duckdb_v2_scalar_function_bind_set_argument_monotonicity(duckdb_v2_scalar_function_bind_info_handle info, idx_t index,
                                                         DUCKDB_V2_FUNCTION_MONOTONICITY monotonicity,
                                                         duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(info);
	return WithErrorHandler(err, [&]() {
		auto &bind_info = *Convert(info);
		if (index >= bind_info.arg_count) {
			throw duckdb::InvalidInputException("Argument index %llu of the monotonicity is out of range for a call "
			                                    "with %llu arguments",
			                                    index, bind_info.arg_count);
		}
		bind_info.monotonicity.emplace_back(index, ConvertMonotonicity(monotonicity));
	});
}

DUCKDB_V2_ERROR duckdb_v2_scalar_function_bind_call_overridden(duckdb_v2_scalar_function_bind_info_handle info,
                                                               duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(info);
	return WithErrorHandler(err, [&]() { Convert(info)->call_overridden = true; });
}

DUCKDB_V2_ERROR duckdb_v2_scalar_function_bind_replace_call(duckdb_v2_scalar_function_bind_info_handle info,
                                                            const char *name, idx_t name_length,
                                                            const idx_t *arg_indices, idx_t arg_count,
                                                            duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(info);
	DUCKDB_CHECK_STR_ARG(name, name_length);
	if (arg_count > 0) {
		DUCKDB_CHECK_ARG(arg_indices);
	}
	return WithErrorHandler(err, [&]() {
		auto function_name = ConvertIdentifierName(name, name_length);
		if (function_name.empty()) {
			throw duckdb::InvalidInputException("The name of the replacement function cannot be empty");
		}
		auto &bind_info = *Convert(info);
		bind_info.replacement_name = duckdb::string(function_name);
		bind_info.replacement_args.assign(arg_indices, arg_indices + arg_count);
	});
}

DUCKDB_V2_ERROR duckdb_v2_scalar_function_init_get_user_data(duckdb_v2_scalar_function_init_info_handle info,
                                                             void **data, duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(info);
	DUCKDB_CHECK_ARG(data);
	return WithErrorHandler(err, [&]() { *data = Convert(info)->in_user_data; });
}

DUCKDB_V2_ERROR duckdb_v2_scalar_function_init_get_bind_data(duckdb_v2_scalar_function_init_info_handle info,
                                                             void **data, duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(info);
	DUCKDB_CHECK_ARG(data);
	return WithErrorHandler(err, [&]() { *data = Convert(info)->in_bind_data; });
}

DUCKDB_V2_ERROR duckdb_v2_scalar_function_init_set_init_data(duckdb_v2_scalar_function_init_info_handle info,
                                                             duckdb_v2_opaque *data, duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(info);

	return WithErrorHandler(err, [&]() { Convert(info)->out_init_data = *data; });
}

DUCKDB_V2_ERROR duckdb_v2_scalar_function_exec_get_user_data(duckdb_v2_scalar_function_exec_info_handle info,
                                                             void **data, duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(info);
	DUCKDB_CHECK_ARG(data);

	return WithErrorHandler(err, [&]() { *data = Convert(info)->in_user_data; });
}

DUCKDB_V2_ERROR duckdb_v2_scalar_function_exec_get_bind_data(duckdb_v2_scalar_function_exec_info_handle info,
                                                             void **data, duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(info);
	DUCKDB_CHECK_ARG(data);

	return WithErrorHandler(err, [&]() { *data = Convert(info)->in_bind_data; });
}

DUCKDB_V2_ERROR duckdb_v2_scalar_function_exec_get_init_data(duckdb_v2_scalar_function_exec_info_handle info,
                                                             void **data, duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(info);
	DUCKDB_CHECK_ARG(data);

	return WithErrorHandler(err, [&]() { *data = Convert(info)->in_init_data; });
}

DUCKDB_V2_ERROR duckdb_v2_scalar_function_exec_get_row_count(duckdb_v2_scalar_function_exec_info_handle info,
                                                             idx_t *count, duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(info);
	DUCKDB_CHECK_ARG(count);

	return WithErrorHandler(err, [&]() { *count = Convert(info)->input->size(); });
}

DUCKDB_V2_ERROR duckdb_v2_scalar_function_exec_get_arg_count(duckdb_v2_scalar_function_exec_info_handle info,
                                                             idx_t *positional_fixed, idx_t *positional_variadic,
                                                             idx_t *named_fixed, idx_t *named_variadic,
                                                             duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(info);
	return WithErrorHandler(err, [&]() {
		auto &function = *Convert(info)->function;
		if (positional_fixed) {
			*positional_fixed = function.GetStandardArgumentCount();
		}
		if (positional_variadic) {
			*positional_variadic = function.GetVarArgsCount();
		}
		if (named_fixed) {
			*named_fixed = function.GetKeywordOnlyArgumentCount();
		}
		if (named_variadic) {
			*named_variadic = function.GetKwargsCount();
		}
	});
}

DUCKDB_V2_ERROR duckdb_v2_scalar_function_exec_get_arg(duckdb_v2_scalar_function_exec_info_handle info, idx_t index,
                                                       duckdb_v2_vector_handle *vector,
                                                       duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(info);
	DUCKDB_CHECK_ARG(vector);
	return WithErrorHandler(err, [&]() {
		auto &exec_info = *Convert(info);
		if (index >= exec_info.input->ColumnCount()) {
			throw duckdb::InvalidInputException("Index out of bounds in duckdb_v2_scalar_function_exec_get_arg");
		}
		*vector = Convert(&exec_info.input->data[index]);
	});
}

DUCKDB_V2_ERROR duckdb_v2_scalar_function_exec_get_result(duckdb_v2_scalar_function_exec_info_handle info,
                                                          duckdb_v2_vector_handle *vector,
                                                          duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(info);
	DUCKDB_CHECK_ARG(vector);

	return WithErrorHandler(err, [&]() {
		auto &exec_info = *Convert(info);
		*vector = Convert(exec_info.result);
	});
}

DUCKDB_V2_ERROR duckdb_v2_scalar_function_stats_get_user_data(duckdb_v2_scalar_function_stats_info_handle info,
                                                              void **data, duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(info);
	DUCKDB_CHECK_ARG(data);
	return WithErrorHandler(err, [&]() { *data = Convert(info)->in_user_data; });
}

DUCKDB_V2_ERROR duckdb_v2_scalar_function_stats_get_bind_data(duckdb_v2_scalar_function_stats_info_handle info,
                                                              void **data, duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(info);
	DUCKDB_CHECK_ARG(data);
	return WithErrorHandler(err, [&]() { *data = Convert(info)->in_bind_data; });
}

DUCKDB_V2_ERROR duckdb_v2_scalar_function_stats_get_arg_count(duckdb_v2_scalar_function_stats_info_handle info,
                                                              idx_t *positional_fixed, idx_t *positional_variadic,
                                                              idx_t *named_fixed, idx_t *named_variadic,
                                                              duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(info);
	return WithErrorHandler(err, [&]() {
		auto &function = Convert(info)->function;
		if (positional_fixed) {
			*positional_fixed = function.GetStandardArgumentCount();
		}
		if (positional_variadic) {
			*positional_variadic = function.GetVarArgsCount();
		}
		if (named_fixed) {
			*named_fixed = function.GetKeywordOnlyArgumentCount();
		}
		if (named_variadic) {
			*named_variadic = function.GetKwargsCount();
		}
	});
}

DUCKDB_V2_ERROR duckdb_v2_scalar_function_stats_get_arg_stats(duckdb_v2_scalar_function_stats_info_handle info,
                                                              idx_t index, duckdb_v2_stats_handle *stats,
                                                              duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(info);
	DUCKDB_CHECK_ARG(stats);
	return WithErrorHandler(err, [&]() {
		auto &stats_info = *Convert(info);
		if (index >= stats_info.arg_stats.size()) {
			throw duckdb::InvalidInputException("Index out of bounds in duckdb_v2_scalar_function_stats_get_arg_stats");
		}
		*stats = Convert(&stats_info.arg_stats[index]);
	});
}

DUCKDB_V2_ERROR duckdb_v2_scalar_function_stats_get_result_stats(duckdb_v2_scalar_function_stats_info_handle info,
                                                                 duckdb_v2_stats_handle *stats,
                                                                 duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(info);
	DUCKDB_CHECK_ARG(stats);
	return WithErrorHandler(err, [&]() { *stats = Convert(&Convert(info)->result_stats); });
}

DUCKDB_V2_ERROR
duckdb_v2_scalar_function_stats_propagate_monotone_bounds(duckdb_v2_scalar_function_stats_info_handle info,
                                                          bool *propagated, duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(info);
	DUCKDB_CHECK_ARG(propagated);
	return WithErrorHandler(err, [&]() {
		auto &stats_info = *Convert(info);
		auto bounds = duckdb::StatisticsPropagator::PropagateMonotoneBounds(*stats_info.context, stats_info.input->expr,
		                                                                    stats_info.input->child_stats);
		*propagated = bounds != nullptr;
		if (bounds) {
			stats_info.result_stats.GetMutableStats("duckdb_v2_scalar_function_stats_propagate_monotone_bounds") =
			    std::move(*bounds);
		}
	});
}

DUCKDB_V2_ERROR duckdb_v2_connection_register_scalar_function(duckdb_v2_connection_handle conn,
                                                              duckdb_v2_scalar_function_handle function,
                                                              duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(conn);
	DUCKDB_CHECK_ARG(function);
	return WithErrorHandler(err, [&]() {
		auto &context = *Convert(conn)->context;
		context.RunFunctionInTransaction([&]() {
			auto &self = *Convert(function);
			auto &catalog = duckdb::Catalog::GetSystemCatalog(context);
			auto existing = catalog.GetEntry(context, duckdb::CatalogType::SCALAR_FUNCTION_ENTRY, self.schema,
			                                 self.name, duckdb::OnEntryNotFound::RETURN_NULL);
			auto info =
			    duckdb::CreateScalarFunctionInfo(self.Build(*context.db, FindOverridden(existing, self.signature)));
			info.SetQualifiedName(
			    duckdb::QualifiedName(info.GetQualifiedName().Catalog(), self.schema, info.GetFunctionName()));
			self.docs.AddTo(self.signature, info);
			info.on_conflict = duckdb::OnCreateConflict::ALTER_ON_CONFLICT;
			catalog.CreateFunction(context, info);
		});
	});
}

DUCKDB_V2_ERROR duckdb_v2_extension_register_scalar_function(duckdb_v2_extension_handle extension,
                                                             duckdb_v2_scalar_function_handle function,
                                                             duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(extension);
	DUCKDB_CHECK_ARG(function);
	return WithErrorHandler(err, [&]() {
		auto &self = *Convert(function);
		auto &loader = GetExtensionLoader(extension);
		auto &db = loader.GetDatabaseInstance();
		auto transaction = duckdb::CatalogTransaction::GetSystemTransaction(db);
		auto schema = duckdb::Catalog::GetSystemCatalog(db).GetSchema(transaction, self.schema,
		                                                              duckdb::OnEntryNotFound::RETURN_NULL);
		duckdb::optional_ptr<duckdb::CatalogEntry> existing;
		if (schema) {
			existing = schema->GetEntry(transaction, duckdb::CatalogType::SCALAR_FUNCTION_ENTRY, self.name);
		}
		duckdb::CreateScalarFunctionInfo info(self.Build(db, FindOverridden(existing, self.signature)));
		info.SetQualifiedName(
		    duckdb::QualifiedName(info.GetQualifiedName().Catalog(), self.schema, info.GetFunctionName()));
		self.docs.AddTo(self.signature, info);
		info.on_conflict = duckdb::OnCreateConflict::ALTER_ON_CONFLICT;
		loader.RegisterFunction(std::move(info));
	});
}

DUCKDB_V2_ERROR duckdb_v2_scalar_function_destroy(duckdb_v2_scalar_function_handle *function) {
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
