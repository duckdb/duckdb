import unittest

if __package__:
    from .header_dependency_test import HeaderDependencyTestCase
else:
    from header_dependency_test import HeaderDependencyTestCase


class TestBindingHeaderDependencies(HeaderDependencyTestCase):
    def test_binding_headers_exclude_expression_binder(self):
        for header in [
            'duckdb/function/macro_function.hpp',
            'duckdb/planner/bind_context.hpp',
            'duckdb/planner/binder.hpp',
            'duckdb/planner/table_binding.hpp',
        ]:
            with self.subTest(header=header):
                dependencies = self.dependencies(f'#include "{header}"\n')
                self.assert_header_excluded('duckdb/planner/expression_binder.hpp', dependencies)


if __name__ == '__main__':
    unittest.main()
