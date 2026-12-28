import os
from pathlib import Path
import shlex
import shutil
import subprocess
import tempfile
import unittest


class TestHeaderDependencies(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.compiler = shlex.split(os.environ.get('CXX', 'c++'))
        if not cls.compiler or not shutil.which(cls.compiler[0]):
            raise unittest.SkipTest('A C++ compiler is required')
        cls.root = Path(__file__).resolve().parents[2]

    def compile(self, source):
        with tempfile.TemporaryDirectory() as temporary:
            probe = Path(temporary) / 'probe.cpp'
            probe.write_text(source)
            result = subprocess.run(
                [
                    *self.compiler,
                    '-std=c++17',
                    '-Wno-deprecated-declarations',
                    '-I' + str(self.root / 'src/include'),
                    '-I' + str(self.root / 'third_party/fmt/include'),
                    '-fsyntax-only',
                    '-MMD',
                    '-MF',
                    '-',
                    str(probe),
                ],
                capture_output=True,
                text=True,
            )
            self.assertEqual(result.returncode, 0, result.stderr)
            return result.stdout

    def test_value_excludes_temporal_utilities(self):
        dependencies = self.compile('#include "duckdb/common/types/value.hpp"\n')
        for header in ['date.hpp', 'timestamp.hpp', 'interval.hpp']:
            with self.subTest(header=header):
                self.assertNotIn('duckdb/common/types/' + header, dependencies)

    def test_type_mapping_excludes_temporal_utilities(self):
        dependencies = self.compile('#include "duckdb/common/type_util.hpp"\n')
        for header in ['date.hpp', 'timestamp.hpp', 'interval.hpp']:
            with self.subTest(header=header):
                self.assertNotIn('duckdb/common/types/' + header, dependencies)

    def test_runtime_layout_excludes_builders_and_vector_implementations(self):
        dependencies = self.compile('#include "duckdb/function/aggregate_state_layout_decl.hpp"\n')
        for header in [
            'duckdb/function/aggregate_state_layout.hpp',
            'duckdb/common/types/list_segment.hpp',
            'duckdb/common/types/vector.hpp',
        ]:
            with self.subTest(header=header):
                self.assertNotIn(header, dependencies)

    def test_builder_and_storage_types_remain_available(self):
        self.compile(
            '#include "duckdb/function/aggregate_state_layout.hpp"\n'
            '#include "duckdb/common/types/date.hpp"\n'
            '#include "duckdb/common/types/interval.hpp"\n'
            '#include "duckdb/common/types/timestamp.hpp"\n'
            'static_assert(sizeof(duckdb::date_t) == sizeof(int32_t), "date layout");\n'
            'static_assert(sizeof(duckdb::timestamp_t) == sizeof(int64_t), "timestamp layout");\n'
            'static_assert(sizeof(duckdb::interval_t) == 16, "interval layout");\n'
            'void Probe() { auto field = duckdb::BuildStateField<int64_t>(); (void)field; }\n'
        )


if __name__ == '__main__':
    unittest.main()
