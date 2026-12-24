// A minimal extension built against the V2 C API through the stable C++ API. It exists to exercise the V2 loader
// end-to-end: the entrypoint, the vtable handed out by get_api, and the context DuckDB lends for the duration of the
// load. It reads through the context, logs, and registers macro functions, which only an extension can register, a
// custom type with a cast function, and a log sink, which the listing attributes to the name it was loaded under.

#include "duckdb_cpp_extension.hpp"

#include <memory>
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
	} catch (const std::exception &ex) {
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

	// the first value that does not convert, which can be an empty string
	bool failed = false;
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
		if (!failed) {
			failed = true;
			failure = text;
		}
	}
	if (failed) {
		throw InvalidInputException("could not convert '" + failure + "' to CPP_DEMO_CELSIUS");
	}
}

// The init data of the cast from CPP_DEMO_CELSIUS to VARCHAR
struct CelsiusFormat {
	// the lowest reading that converts: absolute zero
	int32_t lowest;
	std::string suffix;
};

static void CelsiusToTextInit(ScalarFunction::InitInput &input) {
	input.SetInitData<CelsiusFormat>(CelsiusFormat {-273, " C"});
}

// CPP_DEMO_CELSIUS -> VARCHAR: 21 is '21 C'. A reading below absolute zero does not convert.
static void CelsiusToText(ScalarFunction::ExecInput &input) {
	const auto &format = input.GetInitData<CelsiusFormat>();
	auto view = input.GetArg(0).GetView();
	auto out = input.GetResult();
	auto validity = out.GetValidityMutable();

	bool failed = false;
	int32_t failure = 0;
	for (idx_t i = 0; i < input.GetRowCount(); i++) {
		if (!view.IsValid(i)) {
			validity.SetInvalid(i);
			continue;
		}
		const auto reading = view.Data<int32_t>()[view.SelAt(i)];
		if (reading >= format.lowest) {
			out.AssignString(i, std::to_string(reading) + format.suffix);
			continue;
		}
		validity.SetInvalid(i);
		if (!failed) {
			failed = true;
			failure = reading;
		}
	}
	if (failed) {
		throw InvalidInputException("could not convert " + std::to_string(failure) +
		                            " to VARCHAR: below absolute zero");
	}
}

// CPP_DEMO_CELSIUS -> VARIANT: a reading has no VARIANT form, so only NULL converts. The error is reported before
// any row is written: the rows of a try cast keep the zero values the result starts out with, a VARIANT holding 0.
static void CelsiusToVariant(ScalarFunction::ExecInput &input) {
	auto view = input.GetArg(0).GetView();
	for (idx_t i = 0; i < input.GetRowCount(); i++) {
		if (view.IsValid(i)) {
			throw InvalidInputException("a CPP_DEMO_CELSIUS has no VARIANT form");
		}
	}
	auto validity = input.GetResult().GetValidityMutable();
	for (idx_t i = 0; i < input.GetRowCount(); i++) {
		validity.SetInvalid(i);
	}
}

// Registers the type CPP_DEMO_CELSIUS, an INTEGER, and its cast functions: from VARCHAR, to VARCHAR with an init
// callback, and to VARIANT.
static void RegisterCelsius(Extension &extension, Factory &factory) {
	const auto varchar = factory.ParseType("VARCHAR");
	const auto integer = factory.ParseType("INTEGER");

	auto type = CustomType::Create(factory);
	type.SetName("CPP_DEMO_CELSIUS").SetBaseType(integer);
	extension.Register(type);
	const auto celsius = integer.WithAlias(factory, "CPP_DEMO_CELSIUS");

	// a cast is a pair of scalar functions of one parameter, one for CAST and one for TRY_CAST
	auto register_cast = [&](const char *name, const LogicalType &source, const LogicalType &target,
	                         ScalarFunction::InitCallback init, ScalarFunction::ExecCallback exec) {
		auto make_function = [&]() {
			auto function = ScalarFunction::Create(factory);
			function.SetName(name);
			function.WithSignature([&](FunctionSignature &sig) {
				sig.AddParameter("value", source);
				sig.SetReturnType(target);
			});
			if (init) {
				function.SetInitCallback(init);
			}
			function.SetExecCallback(exec);
			return function;
		};
		auto function = make_function();
		auto try_function = make_function();

		auto cast = CastFunction::Create(factory);
		cast.SetSourceType(source).SetTargetType(target);
		cast.SetFunction(function).SetTryFunction(try_function);
		extension.Register(cast);
	};
	register_cast("cpp_demo_text_to_celsius", varchar, celsius, nullptr, TextToCelsius);
	register_cast("cpp_demo_celsius_to_text", celsius, varchar, CelsiusToTextInit, CelsiusToText);
	register_cast("cpp_demo_celsius_to_variant", celsius, factory.ParseType("VARIANT"), nullptr, CelsiusToVariant);
}

// The write callback of the demo log sink: the sink exists to be listed, not to store anything.
static void DropEntry(LogSink::Entry &) {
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
	RegisterRefusedMacro(extension, context, "cpp_demo_scale", false, [&](MacroFunction &macro) {
		macro.SetBody("1").GetSignature().AddParameter("x", factory.ParseType("INTEGER"));
		macro.GetSignature().AddParameter("shift", factory.CreateType(LogicalTypeId::ANY));
		macro.GetSignature().AddParameter("factor", factory.ParseType("INTEGER"), Value::Create(factory, int32_t {2}));
	});
	// An overload per parameter type: a call runs the one its argument matches best.
	auto kind = MacroFunction::CreateScalar(factory);
	kind.SetName("cpp_demo_kind")
	    .SetBody("'other'")
	    .GetSignature()
	    .AddParameter("x", factory.CreateType(LogicalTypeId::ANY));
	extension.Register(kind);
	auto date_kind = MacroFunction::CreateScalar(factory);
	date_kind.SetName("cpp_demo_kind").SetBody("'date'").GetSignature().AddParameter("x", factory.ParseType("DATE"));
	extension.Register(date_kind);
	// ... but not two with the same parameter types
	RegisterRefusedMacro(extension, context, "cpp_demo_kind", false, [&](MacroFunction &macro) {
		macro.SetBody("'again'").GetSignature().AddParameter("y", factory.ParseType("DATE"));
	});
	// ... nor overloads of a built-in function that is not a macro
	RegisterRefusedMacro(extension, context, "abs", false, [&](MacroFunction &macro) { macro.SetBody("42"); });
	RegisterRefusedMacro(extension, context, "sum", false, [&](MacroFunction &macro) { macro.SetBody("42"); });
	RegisterRefusedMacro(extension, context, "range", true,
	                     [&](MacroFunction &macro) { macro.SetBody("SELECT 42 AS i"); });
	// A built-in macro gains overloads too, also before a query used it
	const auto any = factory.CreateType(LogicalTypeId::ANY);
	auto append_two = MacroFunction::CreateScalar(factory);
	append_two.SetName("list_append").SetBody("list_concat(l, [e, f])");
	append_two.GetSignature().AddParameter("l", any).AddParameter("e", any).AddParameter("f", any);
	extension.Register(append_two);
	RegisterRefusedMacro(extension, context, "list_append", false, [&](MacroFunction &macro) {
		macro.SetBody("l").GetSignature().AddParameter("l", any).AddParameter("e", any);
	});
	RegisterRefusedMacro(extension, context, "histogram_values", true, [&](MacroFunction &macro) {
		macro.SetBody("SELECT 42 AS i").GetSignature().AddParameter("source", any).AddParameter("col_name", any);
		macro.GetSignature().AddParameter("bin_count", any).AddParameter("technique", any);
	});

	RegisterCelsius(extension, factory);

	// A log sink registered through the extension: duckdb_log_sink_types() attributes it to the extension by the
	// name it was loaded under, an alias included, the same name duckdb_extensions() reports.
	auto sink = LogSink::Create(factory);
	sink.SetName("cpp_api_demo_sink").SetWriteCallback(DropEntry);
	extension.Register(sink);

	// A file system of empty files, registered under the extension's name.
	VirtualFileSystem vfs;
	vfs.SetName("cpp_demo_fs")
	    .AddPrefix("cppdemo://")
	    .SetFileOpenCallback([](VirtualFileSystem::OpenInput &) { return std::make_unique<VirtualFile>(); })
	    .SetFileReadAtCallback(
	        [](VirtualFileSystem::Info &, VirtualFile &, void *, idx_t, idx_t) -> idx_t { return 0; });
	vfs.Register(extension);
}
