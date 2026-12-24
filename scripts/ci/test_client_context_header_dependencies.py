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

    def compile(self, source, standard='c++17', extra_flags=()):
        with tempfile.TemporaryDirectory() as temporary:
            probe = Path(temporary) / 'probe.cpp'
            probe.write_text(source)
            result = subprocess.run(
                [
                    *self.compiler,
                    '-std=' + standard,
                    *extra_flags,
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

    def test_create_index_owns_incomplete_alter_info_in_cpp23(self):
        dependencies = self.compile(
            '#include "duckdb/planner/operator/logical_create_index.hpp"\n'
            'namespace duckdb {\n'
            'void Probe(unique_ptr<CreateIndexInfo> info, vector<unique_ptr<Expression>> expressions,\n'
            '           TableCatalogEntry &table) {\n'
            '    auto op = make_uniq<LogicalCreateIndex>(std::move(info), std::move(expressions), table);\n'
            '}\n'
            '}\n',
            standard='c++23',
            extra_flags=['-fno-rtti'],
        )
        self.assertNotIn('duckdb/parser/parsed_data/alter_info.hpp', dependencies)


if __name__ == '__main__':
    unittest.main()
