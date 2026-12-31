import unittest

if __package__:
    from .header_dependency_test import HeaderDependencyTestCase
else:
    from header_dependency_test import HeaderDependencyTestCase


class TestClientContextHeaderDependencies(HeaderDependencyTestCase):
    def test_client_context_excludes_catalog_and_result_implementations(self):
        dependencies = self.dependencies('#include "duckdb/main/client_context.hpp"\n')
        for header in [
            'duckdb/catalog/catalog_entry/schema_catalog_entry.hpp',
            'duckdb/catalog/catalog_set.hpp',
            'duckdb/main/query_result.hpp',
            'duckdb/main/table_description.hpp',
        ]:
            with self.subTest(header=header):
                self.assert_header_excluded(header, dependencies)

    def test_client_context_excludes_client_config(self):
        dependencies = self.dependencies('#include "duckdb/main/client_context.hpp"\n')
        self.assert_header_excluded('duckdb/main/client_config.hpp', dependencies)
        self.assert_header_excluded('duckdb/common/progress_bar/progress_bar.hpp', dependencies)

    def test_create_index_owns_incomplete_alter_info_in_cpp23(self):
        dependencies = self.dependencies(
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
        for header in [
            'duckdb/parser/parsed_data/alter_info.hpp',
            'duckdb/parser/parsed_data/alter_table_info.hpp',
        ]:
            with self.subTest(header=header):
                self.assert_header_excluded(header, dependencies)

    def test_window_headers_own_complete_column_collections(self):
        for kind in ['merge_sort', 'index', 'token']:
            with self.subTest(header=kind):
                owner = 'Window' + ''.join(part.title() for part in kind.split('_')) + 'Tree'
                self.dependencies(
                    f'#include "duckdb/function/window/window_{kind}_tree.hpp"\n'
                    'namespace duckdb {\n'
                    f'void Probe({owner} &tree) {{ tree.{owner}::~{owner}(); }}\n'
                    '}\n'
                )


if __name__ == '__main__':
    unittest.main()
