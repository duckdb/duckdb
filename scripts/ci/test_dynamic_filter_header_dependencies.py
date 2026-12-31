import unittest

if __package__:
    from .header_dependency_test import HeaderDependencyTestCase
else:
    from header_dependency_test import HeaderDependencyTestCase


class TestDynamicFilterMutexDependencies(HeaderDependencyTestCase):
    def test_consumers_compile_with_both_mutex_implementations(self):
        sources = [
            'src/planner/filter/dynamic_filter.cpp',
            'src/planner/filter/table_filter_dynamic_function.cpp',
            'src/common/multi_file/multi_file_column_mapper.cpp',
        ]
        for flags in [(), ('-D__MINGW32__',)]:
            for source in sources:
                with self.subTest(source=source, flags=flags):
                    result = self.compile(f'#include "{(self.root / source).as_posix()}"\n', *flags)
                    self.assertEqual(result.returncode, 0, result.stderr)


if __name__ == '__main__':
    unittest.main()
