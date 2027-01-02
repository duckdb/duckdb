import unittest

if __package__:
    from .header_dependency_test import HeaderDependencyTestCase
else:
    from header_dependency_test import HeaderDependencyTestCase


class TestSerializerHeaderDependencies(HeaderDependencyTestCase):
    def test_serializer_headers_exclude_csv_options(self):
        for header in ['serializer.hpp', 'deserializer.hpp']:
            with self.subTest(header=header):
                dependencies = self.dependencies(f'#include "duckdb/common/serializer/{header}"\n')
                self.assert_header_excluded('duckdb/execution/operator/csv_scanner/csv_option.hpp', dependencies)

    def test_column_statistics_can_move_without_distinct_statistics(self):
        dependencies = self.dependencies(
            '#include "duckdb/storage/statistics/column_statistics.hpp"\n'
            'void Probe(duckdb::ColumnStatistics &target, duckdb::ColumnStatistics source) {\n'
            '    duckdb::ColumnStatistics moved(std::move(source));\n'
            '    target = std::move(moved);\n'
            '}\n'
        )
        self.assert_header_excluded('duckdb/storage/statistics/distinct_statistics.hpp', dependencies)

    def test_distinct_statistics_can_be_owned_without_hyperloglog(self):
        dependencies = self.dependencies(
            '#include "duckdb/storage/statistics/distinct_statistics.hpp"\n'
            'void Probe() { duckdb::DistinctStatistics stats; }\n'
        )
        self.assert_header_excluded('duckdb/common/types/hyperloglog.hpp', dependencies)


if __name__ == '__main__':
    unittest.main()
