import os
import shlex
import shutil
import subprocess
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path


MIGRATED_HEADERS = (
    'extension/core_functions/include/core_functions/aggregate/algebraic/corr.hpp',
    'extension/core_functions/include/core_functions/aggregate/algebraic/covar.hpp',
    'extension/core_functions/include/core_functions/aggregate/algebraic/stddev.hpp',
    'extension/core_functions/include/core_functions/aggregate/algebraic_functions.hpp',
    'extension/core_functions/include/core_functions/aggregate/distributive_functions.hpp',
    'extension/core_functions/include/core_functions/aggregate/histogram_helpers.hpp',
    'extension/core_functions/include/core_functions/aggregate/holistic_functions.hpp',
    'extension/core_functions/include/core_functions/aggregate/nested_functions.hpp',
    'extension/core_functions/include/core_functions/aggregate/quantile_helpers.hpp',
    'extension/core_functions/include/core_functions/aggregate/quantile_sort_tree.hpp',
    'extension/core_functions/include/core_functions/aggregate/quantile_state.hpp',
    'extension/core_functions/include/core_functions/aggregate/regression/regr_count.hpp',
    'extension/core_functions/include/core_functions/aggregate/regression_functions.hpp',
    'extension/core_functions/include/core_functions/aggregate/sum_helpers.hpp',
    'extension/core_functions/include/core_functions/aggregate/variant_functions.hpp',
    'extension/core_functions/include/core_functions/scalar/array_functions.hpp',
    'extension/core_functions/include/core_functions/scalar/bit_functions.hpp',
    'extension/core_functions/include/core_functions/scalar/blob_functions.hpp',
    'extension/core_functions/include/core_functions/scalar/date_functions.hpp',
    'extension/core_functions/include/core_functions/scalar/debug_functions.hpp',
    'extension/core_functions/include/core_functions/scalar/enum_functions.hpp',
    'extension/core_functions/include/core_functions/scalar/generic_functions.hpp',
    'extension/core_functions/include/core_functions/scalar/list_functions.hpp',
    'extension/core_functions/include/core_functions/scalar/map_functions.hpp',
    'extension/core_functions/include/core_functions/scalar/math_functions.hpp',
    'extension/core_functions/include/core_functions/scalar/operators_functions.hpp',
    'extension/core_functions/include/core_functions/scalar/random_functions.hpp',
    'extension/core_functions/include/core_functions/scalar/secret_functions.hpp',
    'extension/core_functions/include/core_functions/scalar/string_functions.hpp',
    'extension/core_functions/include/core_functions/scalar/struct_functions.hpp',
    'extension/core_functions/include/core_functions/scalar/union_functions.hpp',
    'extension/json/include/json_executors.hpp',
    'extension/json/include/json_functions.hpp',
    'extension/json/include/json_scan.hpp',
    'extension/parquet/include/parquet_metadata.hpp',
    'extension/parquet/include/parquet_multi_file_info.hpp',
    'extension/parquet/include/parquet_reader.hpp',
    'extension/parquet/include/writer/variant_column_writer.hpp',
    'src/include/duckdb/catalog/catalog_entry/aggregate_function_catalog_entry.hpp',
    'src/include/duckdb/catalog/catalog_entry/macro_catalog_entry.hpp',
    'src/include/duckdb/catalog/catalog_entry/pragma_function_catalog_entry.hpp',
    'src/include/duckdb/catalog/catalog_entry/window_function_catalog_entry.hpp',
    'src/include/duckdb/common/multi_file/base_file_reader.hpp',
    'src/include/duckdb/common/multi_file/multi_file_function.hpp',
    'src/include/duckdb/common/multi_file/multi_file_options.hpp',
    'src/include/duckdb/common/multi_file/multi_file_reader.hpp',
    'src/include/duckdb/common/multi_file/multi_file_states.hpp',
    'src/include/duckdb/common/multi_file/table_function_multi_file.hpp',
    'src/include/duckdb/common/multi_file/table_function_multi_file_list.hpp',
    'src/include/duckdb/common/types/row/tuple_data_collection.hpp',
    'src/include/duckdb/common/types/variant/parquet_variant_iterator.hpp',
    'src/include/duckdb/execution/operator/aggregate/aggregate_object.hpp',
    'src/include/duckdb/execution/operator/aggregate/grouped_aggregate_data.hpp',
    'src/include/duckdb/execution/operator/aggregate/ungrouped_aggregate_state.hpp',
    'src/include/duckdb/execution/operator/csv_scanner/global_csv_state.hpp',
    'src/include/duckdb/execution/operator/projection/physical_tableinout_function.hpp',
    'src/include/duckdb/execution/operator/scan/physical_positional_scan.hpp',
    'src/include/duckdb/execution/operator/scan/physical_table_scan.hpp',
    'src/include/duckdb/function/aggregate/distributive_function_utils.hpp',
    'src/include/duckdb/function/aggregate/distributive_functions.hpp',
    'src/include/duckdb/function/aggregate/list_aggregate.hpp',
    'src/include/duckdb/function/aggregate/minmax_n_helpers.hpp',
    'src/include/duckdb/function/aggregate/sort_key_helpers.hpp',
    'src/include/duckdb/function/cast/default_casts.hpp',
    'src/include/duckdb/function/compression/compression.hpp',
    'src/include/duckdb/function/copy_function.hpp',
    'src/include/duckdb/function/create_sort_key.hpp',
    'src/include/duckdb/function/encoding_function.hpp',
    'src/include/duckdb/function/file_compression_function.hpp',
    'src/include/duckdb/function/function_binder.hpp',
    'src/include/duckdb/function/scalar/comparison_functions.hpp',
    'src/include/duckdb/function/scalar/compressed_materialization_functions.hpp',
    'src/include/duckdb/function/scalar/compressed_materialization_utils.hpp',
    'src/include/duckdb/function/scalar/crypto_hash.hpp',
    'src/include/duckdb/function/scalar/date_functions.hpp',
    'src/include/duckdb/function/scalar/generic_common.hpp',
    'src/include/duckdb/function/scalar/generic_functions.hpp',
    'src/include/duckdb/function/scalar/geometry_functions.hpp',
    'src/include/duckdb/function/scalar/list_functions.hpp',
    'src/include/duckdb/function/scalar/map_functions.hpp',
    'src/include/duckdb/function/scalar/nested_functions.hpp',
    'src/include/duckdb/function/scalar/operator_functions.hpp',
    'src/include/duckdb/function/scalar/operators.hpp',
    'src/include/duckdb/function/scalar/regexp.hpp',
    'src/include/duckdb/function/scalar/sequence_functions.hpp',
    'src/include/duckdb/function/scalar/sequence_utils.hpp',
    'src/include/duckdb/function/scalar/strftime_format.hpp',
    'src/include/duckdb/function/scalar/string_common.hpp',
    'src/include/duckdb/function/scalar/string_functions.hpp',
    'src/include/duckdb/function/scalar/struct_functions.hpp',
    'src/include/duckdb/function/scalar/struct_utils.hpp',
    'src/include/duckdb/function/scalar/system_functions.hpp',
    'src/include/duckdb/function/scalar/tablefilter_functions.hpp',
    'src/include/duckdb/function/scalar/variant_functions.hpp',
    'src/include/duckdb/function/scalar/variant_path_function.hpp',
    'src/include/duckdb/function/scalar/variant_utils.hpp',
    'src/include/duckdb/function/table/arrow.hpp',
    'src/include/duckdb/function/table/direct_file_reader.hpp',
    'src/include/duckdb/function/table/range.hpp',
    'src/include/duckdb/function/table/read_csv.hpp',
    'src/include/duckdb/function/table/read_duckdb.hpp',
    'src/include/duckdb/function/table/read_file.hpp',
    'src/include/duckdb/function/table/simple_table_function.hpp',
    'src/include/duckdb/function/table/summary.hpp',
    'src/include/duckdb/function/table/system_catalog_scanner.hpp',
    'src/include/duckdb/function/table/system_functions.hpp',
    'src/include/duckdb/function/table/table_scan.hpp',
    'src/include/duckdb/function/to_interval.hpp',
    'src/include/duckdb/function/variant/variant_shredding.hpp',
    'src/include/duckdb/function/window/match_recognize_functions.hpp',
    'src/include/duckdb/function/window/ranking_functions.hpp',
    'src/include/duckdb/function/window/rows_functions.hpp',
    'src/include/duckdb/function/window/value_functions.hpp',
    'src/include/duckdb/function/window/window_aggregate_states.hpp',
    'src/include/duckdb/function/window/window_aggregator.hpp',
    'src/include/duckdb/function/window/window_boundaries_state.hpp',
    'src/include/duckdb/function/window/window_constant_aggregator.hpp',
    'src/include/duckdb/function/window/window_custom_aggregator.hpp',
    'src/include/duckdb/function/window/window_distinct_aggregator.hpp',
    'src/include/duckdb/function/window/window_match_recognize.hpp',
    'src/include/duckdb/function/window/window_segment_tree.hpp',
    'src/include/duckdb/logging/log_sink.hpp',
    'src/include/duckdb/main/capi/capi_internal_table.hpp',
    'src/include/duckdb/main/capi_v2/capi_v2_data_source_internal.hpp',
    'src/include/duckdb/main/capi_v2/capi_v2_function_internal.hpp',
    'src/include/duckdb/main/extension/extension_loader.hpp',
    'src/include/duckdb/main/profiler/profiling_node.hpp',
    'src/include/duckdb/optimizer/aggregate_rewrite.hpp',
    'src/include/duckdb/optimizer/multi_stage_aggregate_rewriter.hpp',
    'src/include/duckdb/optimizer/row_group_pruner.hpp',
    'src/include/duckdb/optimizer/statistics_propagator.hpp',
    'src/include/duckdb/optimizer/type_pushdown.hpp',
    'src/include/duckdb/parallel/scan_read_ahead.hpp',
    'src/include/duckdb/parser/parsed_data/alter_table_function_info.hpp',
    'src/include/duckdb/parser/parsed_data/create_aggregate_function_info.hpp',
    'src/include/duckdb/parser/parsed_data/create_pragma_function_info.hpp',
    'src/include/duckdb/parser/parsed_data/create_scalar_function_info.hpp',
    'src/include/duckdb/parser/parsed_data/create_table_function_info.hpp',
    'src/include/duckdb/parser/parsed_data/create_window_function_info.hpp',
    'src/include/duckdb/parser/parser_extension.hpp',
    'src/include/duckdb/planner/collation_binding.hpp',
    'src/include/duckdb/planner/expression/bound_aggregate_expression.hpp',
    'src/include/duckdb/planner/expression/bound_function_expression.hpp',
    'src/include/duckdb/planner/expression_binder.hpp',
    'src/include/duckdb/planner/filter/table_filter_function_helpers.hpp',
    'src/include/duckdb/planner/filter/table_filter_functions.hpp',
    'src/include/duckdb/planner/operator/logical_create_index.hpp',
    'src/include/duckdb/planner/operator/logical_get.hpp',
    'src/include/duckdb/planner/tableref/bound_pivotref.hpp',
)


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

    def test_migrated_headers_compile_alone(self):
        include_dirs = [
            '.',
            'extension/core_functions/include',
            'extension/json/include',
            'extension/parquet/include',
            'third_party/yyjson/include',
            'third_party/parquet',
            'third_party/thrift',
            'third_party/snappy',
            'third_party/skiplist',
            'third_party/pcg',
            'third_party/re2',
            'third_party/utf8proc/include',
        ]
        flags = ['-I' + str(self.root / directory) for directory in include_dirs]
        headers = MIGRATED_HEADERS

        def compile_header(header):
            return self.compile(f'#include "{header}"\n', *flags)

        with ThreadPoolExecutor(max_workers=min(4, os.cpu_count() or 1)) as pool:
            for header, result in zip(headers, pool.map(compile_header, headers)):
                with self.subTest(header=header):
                    self.assertEqual(result.returncode, 0, result.stderr)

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

    def test_struct_pack_compiles_with_debug_assertions(self):
        source = self.root / 'src/function/scalar/struct/struct_pack.cpp'
        result = self.compile(f'#include "{source.as_posix()}"\n', '-DDEBUG')
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_copy_table_function_binding_compiles_alone(self):
        source = self.root / 'src/function/copy_function.cpp'
        result = self.compile(f'#include "{source.as_posix()}"\n')
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_reference_headers_exclude_callback_inputs(self):
        headers = [
            'duckdb/parallel/scan_read_ahead.hpp',
            'duckdb/common/multi_file/base_file_reader.hpp',
            'duckdb/common/multi_file/multi_file_options.hpp',
            'duckdb/logging/log_sink.hpp',
            'duckdb/optimizer/statistics_propagator.hpp',
            'duckdb/function/file_compression_function.hpp',
            'duckdb.hpp',
            'duckdb/main/extension/extension_loader.hpp',
        ]
        for header in headers:
            with self.subTest(header=header):
                result = self.compile(f'#include "{header}"\n', '-MMD', '-MF', '-')
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertNotRegex(result.stdout, r'(?:scalar|table)_function_input\.hpp')

    def test_extension_install_compiles_without_remote_installation(self):
        source = self.root / 'src/main/extension/extension_install_dynamic.cpp'
        result = self.compile(f'#include "{source.as_posix()}"\n', '-DDISABLE_DUCKDB_REMOTE_INSTALL')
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
