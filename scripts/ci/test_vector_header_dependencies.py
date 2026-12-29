import unittest

if __package__:
    from .header_dependency_test import HeaderDependencyTestCase
else:
    from header_dependency_test import HeaderDependencyTestCase


class TestVectorHeaderDependencies(HeaderDependencyTestCase):
    def test_vector_declarations_exclude_implementation_templates(self):
        for header in ['types/vector.hpp', 'vector/flat_vector.hpp']:
            with self.subTest(header=header):
                dependencies = self.dependencies(f'#include "duckdb/common/{header}"\n')
                self.assert_header_excluded('duckdb/common/vector/vector_iterator.hpp', dependencies)
                self.assert_header_excluded('duckdb/common/vector/vector_writer.hpp', dependencies)

    def test_iterator_header_supplies_typed_reads(self):
        self.dependencies(
            '#include "duckdb/common/vector/vector_iterator.hpp"\n'
            'void Probe(duckdb::Vector &input) {\n'
            '    for (auto entry : input.Values<int64_t>()) { entry.IsValid(); }\n'
            '    for (auto &entry : input.ValidValues<int64_t>()) { entry.GetValue(); }\n'
            '    input.Validity().IsValid(0);\n'
            '}\n'
        )

    def test_writer_header_supplies_writers(self):
        self.dependencies(
            '#include "duckdb/common/vector/vector_writer.hpp"\n'
            'void Probe(duckdb::Vector &result) {\n'
            '    duckdb::FlatVector::Writer<int64_t>(result, 1).WriteNull();\n'
            '    duckdb::FlatVector::Writer<int64_t>(result, 1, 1).WriteValue(42);\n'
            '    duckdb::FlatVector::ScatterWriter<int64_t>(result)[0] = 42;\n'
            '}\n'
        )

    def test_writer_helpers_have_prior_declarations(self):
        diagnostics = (
            '#if defined(__clang__)\n'
            '#pragma clang diagnostic error "-Wmissing-prototypes"\n'
            '#elif defined(__GNUC__)\n'
            '#pragma GCC diagnostic error "-Wmissing-declarations"\n'
            '#endif\n'
        )
        for name in ['list_vector.cpp', 'struct_vector.cpp']:
            with self.subTest(source=name):
                source = self.root / 'src/common/vector' / name
                result = self.compile(diagnostics + f'#include "{source.as_posix()}"\n')
                self.assertEqual(result.returncode, 0, result.stderr)


if __name__ == '__main__':
    unittest.main()
