import unittest

if __package__:
    from .header_dependency_test import HeaderDependencyTestCase
else:
    from header_dependency_test import HeaderDependencyTestCase


class TestBufferPinningHeaderDependencies(HeaderDependencyTestCase):
    def test_vector_buffer_excludes_buffer_pinning(self):
        dependencies = self.dependencies('#include "duckdb/common/types/vector_buffer.hpp"\n')
        self.assert_header_excluded('duckdb/storage/buffer/buffer_handle.hpp', dependencies)


if __name__ == '__main__':
    unittest.main()
