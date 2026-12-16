import os
import shlex
import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path


SCALAR_TEMPLATES = [
    'UnaryFunction<int32_t, int32_t, ProbeScalar>',
    'BinaryFunction<int32_t, int32_t, int32_t, ProbeScalar>',
    'TernaryFunction<int32_t, int32_t, int32_t, int32_t, ProbeScalar>',
    'GetScalarUnaryFunction<ProbeScalar>',
    'GetScalarUnaryFunctionFixedReturn<int32_t, ProbeScalar>',
]

AGGREGATE_TEMPLATES = [
    'UnaryClusterUpdateCallback<ProbeState, int64_t, ProbeAggregate>',
    'WireFinalize<ProbeState, int64_t, ProbeAggregate>',
    'UseStateLayoutFinalize<ProbeState>',
    'StateValueRead<ProbeState>',
    'CheckStateLayoutResult<ProbeState>',
    'NullaryAggregate<ProbeState, int64_t, ProbeAggregate>',
    'UnaryAggregate<ProbeState, int64_t, int64_t, ProbeAggregate>',
    'UnaryAggregateDestructor<ProbeState, int64_t, int64_t, ProbeAggregate>',
    'BinaryAggregate<ProbeState, int64_t, int64_t, int64_t, ProbeAggregate>',
    'StateSize<ProbeState>',
    'StateInitialize<ProbeState, ProbeAggregate>',
    'NullaryScatterUpdate<ProbeState, ProbeAggregate>',
    'NullaryUpdate<ProbeState, ProbeAggregate>',
    'NullaryClusterUpdate<ProbeState, ProbeAggregate>',
    'UnaryScatterUpdate<ProbeState, int64_t, ProbeAggregate>',
    'UnaryUpdate<ProbeState, int64_t, ProbeAggregate>',
    'UnaryClusterUpdate<ProbeState, int64_t, ProbeAggregate>',
    'BinaryScatterUpdate<ProbeState, int64_t, int64_t, ProbeAggregate>',
    'BinaryUpdate<ProbeState, int64_t, int64_t, ProbeAggregate>',
    'StateCombine<ProbeState, ProbeAggregate>',
    'StateFinalize<ProbeState, int64_t, ProbeAggregate>',
    'StateVoidFinalize<ProbeState, ProbeAggregate>',
    'StateDestroy<ProbeState, ProbeAggregate>',
    'WireStructStateType<ProbeState>',
    'StructStateLayout<ProbeState>',
    'BuildStateLogical<OptionalStateType<int64_t>, ProbeState>',
]

PROBE_TYPES = '''
namespace duckdb {
struct ProbeScalar {
    template <class TA, class TR>
    static TR Operation(TA) { return TR {}; }
    template <class TA, class TB, class TR>
    static TR Operation(TA, TB) { return TR {}; }
    template <class TA, class TB, class TC, class TR>
    static TR Operation(TA, TB, TC) { return TR {}; }
};

template <class T>
struct OptionalStateType;
struct ProbeState {
    using STATE_TYPE = OptionalStateType<int64_t>;
    int64_t value;
    bool is_set;
};

struct ProbeAggregate {
    static bool IgnoreNull() { return true; }
    template <class... TYPES, class... ARGS>
    static void Initialize(ARGS &&...) {}
    template <class... TYPES, class... ARGS>
    static void Operation(ARGS &&...) {}
    template <class... TYPES, class... ARGS>
    static void ConstantOperation(ARGS &&...) {}
    template <class... TYPES, class... ARGS>
    static void Combine(ARGS &&...) {}
    template <class... TYPES, class... ARGS>
    static void Finalize(ARGS &&...) {}
    template <class... TYPES, class... ARGS>
    static void Destroy(ARGS &&...) {}
};
}
'''


class TestFunctionHeaderDependencies(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.compiler = shlex.split(os.environ.get('CXX', 'c++'))
        if not cls.compiler or not shutil.which(cls.compiler[0]):
            raise unittest.SkipTest('A C++ compiler is required')
        cls.root = Path(__file__).resolve().parents[2]

    def compile(self, source, *flags):
        with tempfile.TemporaryDirectory() as temporary:
            probe = Path(temporary) / 'probe.cpp'
            probe.write_text(source)
            return subprocess.run(
                [
                    *self.compiler,
                    '-std=c++17',
                    '-fsyntax-only',
                    '-Wno-deprecated-declarations',
                    '-I' + str(self.root / 'src/include'),
                    '-I' + str(self.root / 'third_party/fmt/include'),
                    *flags,
                    str(probe),
                ],
                capture_output=True,
                text=True,
            )

    def probe(self, kind, templates, helpers=False):
        owner = 'ScalarFunction' if kind == 'scalar' else 'AggregateFunction'
        headers = f'#include "duckdb/function/{kind}_function_set.hpp"\n'
        if helpers:
            headers += f'#include "duckdb/function/{kind}_function_helpers.hpp"\n'
        callbacks = '\n'.join(
            f'auto callback_{index} = &{owner}::{template};' for index, template in enumerate(templates)
        )
        return headers + PROBE_TYPES + '\nnamespace duckdb {\n' + callbacks + '\n}\n'

    def test_descriptor_headers_do_not_require_helpers(self):
        result = self.compile(
            '#include "duckdb/function/scalar_function_set.hpp"\n'
            '#include "duckdb/function/aggregate_function_set.hpp"\n'
            'static_assert(sizeof(duckdb::ScalarFunctionSet) > 0, "");\n'
            'static_assert(sizeof(duckdb::AggregateFunctionSet) > 0, "");\n'
        )
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_descriptor_headers_exclude_execution_headers(self):
        for kind in ['scalar', 'aggregate', 'table', 'window']:
            for suffix in ['decl', 'set']:
                with self.subTest(kind=kind, suffix=suffix):
                    result = self.compile(
                        f'#include "duckdb/function/{kind}_function_{suffix}.hpp"\n', '-MMD', '-MF', '-'
                    )
                    self.assertEqual(result.returncode, 0, result.stderr)
                    self.assertNotRegex(result.stdout, r'_executor\.hpp|_function_helpers\.hpp')

    def test_private_aggregate_initializer_preserves_friendship(self):
        for header in ['aggregate_function.hpp', 'aggregate_function_helpers.hpp']:
            with self.subTest(header=header):
                result = self.compile(
                    f'#include "duckdb/function/{header}"\n'
                    'namespace duckdb {\n'
                    'struct ExtensionState { int64_t value; };\n'
                    'class ExtensionOperation {\n'
                    '    friend class AggregateFunction;\n'
                    '    static void Initialize(ExtensionState &state) { state.value = 42; }\n'
                    '};\n'
                    'static_assert(AggregateFunction::OperationHasInitialize<ExtensionState, ExtensionOperation>::value,\n'
                    '              "initializer must be detected");\n'
                    'auto callback = &AggregateFunction::StateInitialize<ExtensionState, ExtensionOperation>;\n'
                    '}\n'
                )
                self.assertEqual(result.returncode, 0, result.stderr)

    def test_aggregate_state_layout_can_be_specialized(self):
        for header in ['aggregate_function_decl.hpp', 'aggregate_function.hpp']:
            with self.subTest(header=header):
                result = self.compile(
                    f'#include "duckdb/function/{header}"\n'
                    'namespace duckdb {\n'
                    'struct CustomState {};\n'
                    'template <>\n'
                    'AggregateStateLayout AggregateFunction::StructStateLayout<CustomState>(AggregateLayoutInput &);\n'
                    '}\n'
                )
                self.assertEqual(result.returncode, 0, result.stderr)

    def test_scalar_templates_require_helpers(self):
        for template in SCALAR_TEMPLATES:
            with self.subTest(template=template):
                result = self.compile(self.probe('scalar', [template]))
                self.assertNotEqual(result.returncode, 0)
                self.assertIn('ScalarFunctionHelpers', result.stderr)

    def test_aggregate_templates_require_helpers(self):
        for template in AGGREGATE_TEMPLATES:
            with self.subTest(template=template):
                result = self.compile(self.probe('aggregate', [template]))
                self.assertNotEqual(result.returncode, 0)
                self.assertIn('AggregateFunctionHelpers', result.stderr)

    def test_helper_headers_supply_template_definitions(self):
        for kind, templates in [('scalar', SCALAR_TEMPLATES), ('aggregate', AGGREGATE_TEMPLATES)]:
            with self.subTest(kind=kind):
                result = self.compile(self.probe(kind, templates, helpers=True))
                self.assertEqual(result.returncode, 0, result.stderr)


if __name__ == '__main__':
    unittest.main()
