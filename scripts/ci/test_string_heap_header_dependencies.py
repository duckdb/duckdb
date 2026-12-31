import unittest

if __package__:
    from .header_dependency_test import HeaderDependencyTestCase
else:
    from header_dependency_test import HeaderDependencyTestCase


class TestStringHeapHeaderDependencies(HeaderDependencyTestCase):
    def test_vector_buffer_excludes_string_heap(self):
        dependencies = self.dependencies('#include "duckdb/common/types/vector_buffer.hpp"\n')
        self.assert_header_excluded('duckdb/common/types/string_heap.hpp', dependencies)


if __name__ == '__main__':
    unittest.main()
