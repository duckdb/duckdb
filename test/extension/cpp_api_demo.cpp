// A minimal extension built against the V2 C API through the stable C++ API. It exists to exercise the V2 loader
// end-to-end: the entrypoint, the vtable handed out by get_api, and the context DuckDB lends for the duration of the
// load. It reads through the context, logs, and registers macro functions, which only an extension can register, and
// a custom type with a cast function.

#include "duckdb_cpp_extension.hpp"

#include <string>

static constexpr const char *LOG_TYPE = "CppApiDemo";

using namespace duckdb::cxx;

// Registers a macro that must be refused, logging why.
template <class F>
static void RegisterRefusedMacro(Extension &extension, Context &context, const std::string &name, bool table,
                                 F &&configure) {
	auto &factory = context.GetFactory();
	auto macro = table ? MacroFunction::CreateTable(factory) : MacroFunction::CreateScalar(factory);
	macro.SetName(name);
	configure(macro);
	try {
		extension.Register(macro);
		context.Log(LogLevel::LOG_INFO, name + " registered", LOG_TYPE);
	} catch (const Exception &ex) {
		context.Log(LogLevel::LOG_INFO, name + " refused: " + ex.what(), LOG_TYPE);
	}
}

// VARCHAR -> CPP_DEMO_CELSIUS: '21 C' is 21. A row that does not parse is left NULL and reported by throwing: a
// normal cast aborts on the exception, a try cast keeps the NULL.
static void TextToCelsius(ScalarFunction::ExecInput &input) {
	auto view = input.GetArg(0).GetView();
	auto out = input.GetResult();
	auto validity = out.GetValidityMutable();
	auto *values = out.GetDataMutable<int32_t>();

	std::string failure;
	for (idx_t i = 0; i < input.GetRowCount(); i++) {
		if (!view.IsValid(i)) {
			validity.SetInvalid(i);
			continue;
		}
		const auto text = std::string(view.Data<varchar_t>()[view.SelAt(i)].view());
		try {
			size_t parsed = 0;
			values[i] = std::stoi(text, &parsed);
			if (text.compare(parsed, std::string::npos, " C") == 0) {
				continue;
			}
		} catch (const std::exception &) {
			// reported below
		}
		validity.SetInvalid(i);
		failure = text;
	}
	if (!failure.empty()) {
		throw InvalidInputException("could not convert '" + failure + "' to CPP_DEMO_CELSIUS");
	}
}

// Registers the type CPP_DEMO_CELSIUS, an INTEGER, and the cast function from VARCHAR to it.
static void RegisterCelsius(Extension &extension, Factory &factory) {
	const auto varchar = factory.ParseType("VARCHAR");
	const auto integer = factory.ParseType("INTEGER");

	auto type = CustomType::Create(factory);
	type.SetName("CPP_DEMO_CELSIUS").SetBaseType(integer);
	extension.Register(type);
	const auto celsius = integer.WithAlias(factory, "CPP_DEMO_CELSIUS");

	// a cast is a pair of scalar functions of one parameter, one for CAST and one for TRY_CAST
	auto make_function = [&]() {
		auto function = ScalarFunction::Create(factory);
		function.SetName("cpp_demo_text_to_celsius");
		function.WithSignature([&](FunctionSignature &sig) {
			sig.AddParameter("value", varchar);
			sig.SetReturnType(celsius);
		});
		function.SetExecCallback(TextToCelsius);
		return function;
	};
	auto function = make_function();
	auto try_function = make_function();

	auto cast = CastFunction::Create(factory);
	cast.SetSourceType(varchar).SetTargetType(celsius);
	cast.SetFunction(function).SetTryFunction(try_function);
	extension.Register(cast);
}

DUCKDB_CPP_EXTENSION_ENTRYPOINT(Extension &extension, Context &context) {
	auto &factory = context.GetFactory();

	// Binding a type proves the context is live and has a transaction: this reaches into the catalog.
	const auto type = factory.ParseType("STRUCT(a INTEGER, b VARCHAR)");

	context.Log(LogLevel::LOG_INFO, "cpp_api_demo loaded, parsed " + type.ToText(), LOG_TYPE);

	// A scalar macro with a typed parameter, an untyped one, and one with a default value.
	auto scale = MacroFunction::CreateScalar(factory);
	scale.SetName("cpp_demo_scale")
	    .SetBody("(x + shift) * factor")
	    .WithSignature([&](FunctionSignature &sig) {
		    sig.AddParameter("x", factory.ParseType("INTEGER"));
		    sig.AddParameter("shift", factory.CreateType(LogicalTypeId::ANY));
		    sig.AddParameter("factor", factory.ParseType("INTEGER"), Value::Create(factory, int32_t {2}));
	    })
	    .WithDocs([](FunctionDocs &docs) { docs.SetDescription("Shifts x by shift, then scales it by factor"); });
	extension.Register(scale);

	// A table macro whose body is a query over its parameters.
	auto numbers = MacroFunction::CreateTable(factory);
	numbers.SetName("cpp_demo_numbers").SetBody("SELECT i * step AS n FROM range(count) t(i)");
	numbers.GetSignature()
	    .AddParameter("count", factory.ParseType("BIGINT"))
	    .AddParameter("step", factory.ParseType("BIGINT"), Value::Create(factory, int64_t {1}));
	extension.Register(numbers);

	// What a macro cannot be, each refused at registration.
	RegisterRefusedMacro(extension, context, "cpp_demo_variadic", false, [&](MacroFunction &macro) {
		macro.SetBody("1").GetSignature().AddArgs("rest", factory.CreateType(LogicalTypeId::ANY));
	});
	RegisterRefusedMacro(extension, context, "cpp_demo_named_only", false, [&](MacroFunction &macro) {
		macro.SetBody("x").GetSignature().AddParameter("x", factory.CreateType(LogicalTypeId::ANY),
		                                               FunctionParameterKind::NAMED_ONLY);
	});
	RegisterRefusedMacro(extension, context, "cpp_demo_typed_result", false, [&](MacroFunction &macro) {
		macro.SetBody("1").GetSignature().SetReturnType(factory.ParseType("INTEGER"));
	});
	RegisterRefusedMacro(extension, context, "cpp_demo_bad_body", false,
	                     [&](MacroFunction &macro) { macro.SetBody("1 +"); });
	RegisterRefusedMacro(extension, context, "cpp_demo_two_expressions", false,
	                     [&](MacroFunction &macro) { macro.SetBody("1, 2"); });
	RegisterRefusedMacro(extension, context, "cpp_demo_not_a_query", true,
	                     [&](MacroFunction &macro) { macro.SetBody("CREATE TABLE t (i INTEGER)"); });
	RegisterRefusedMacro(extension, context, "cpp_demo_no_body", false, [&](MacroFunction &) {});
	RegisterRefusedMacro(extension, context, "cpp_demo_scale", false,
	                     [&](MacroFunction &macro) { macro.SetBody("1"); });

	RegisterCelsius(extension, factory);
}
