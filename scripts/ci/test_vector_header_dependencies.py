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

    def test_vector_declarations_exclude_implementation_templates(self):
        for header in ['types/vector.hpp', 'vector/flat_vector.hpp']:
            with self.subTest(header=header):
                dependencies = self.compile(f'#include "duckdb/common/{header}"\n')
                self.assertNotIn('duckdb/common/vector/vector_iterator.hpp', dependencies)
                self.assertNotIn('duckdb/common/vector/vector_writer.hpp', dependencies)

    def test_explicit_implementation_headers_supply_templates(self):
        self.compile(
            '#include "duckdb/common/vector/vector_iterator.hpp"\n'
            '#include "duckdb/common/vector/vector_writer.hpp"\n'
            'void Probe(duckdb::Vector &input, duckdb::Vector &result) {\n'
            '    auto values = input.Values<int64_t>();\n'
            '    auto writer = duckdb::FlatVector::Writer<int64_t>(result, input.size());\n'
            '    for (auto entry : values) {\n'
            '        if (entry.IsValid()) { writer.WriteValue(entry.GetValue()); }\n'
            '        else { writer.WriteNull(); }\n'
            '    }\n'
            '}\n'
        )


if __name__ == '__main__':
    unittest.main()
