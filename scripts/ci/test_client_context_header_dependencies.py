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

    def test_client_context_excludes_catalog_and_result_implementations(self):
        dependencies = self.compile('#include "duckdb/main/client_context.hpp"\n')
        for header in [
            'duckdb/catalog/catalog_entry/schema_catalog_entry.hpp',
            'duckdb/catalog/catalog_set.hpp',
            'duckdb/main/query_result.hpp',
            'duckdb/main/table_description.hpp',
        ]:
            with self.subTest(header=header):
                self.assertNotIn(header, dependencies)


if __name__ == '__main__':
    unittest.main()
