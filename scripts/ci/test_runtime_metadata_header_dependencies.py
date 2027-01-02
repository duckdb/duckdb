import unittest

if __package__:
    from .header_dependency_test import HeaderDependencyTestCase
else:
    from header_dependency_test import HeaderDependencyTestCase


class TestHeaderDependencies(HeaderDependencyTestCase):
    def test_value_excludes_temporal_utilities(self):
        dependencies = self.dependencies('#include "duckdb/common/types/value.hpp"\n')
        for header in ['date.hpp', 'timestamp.hpp', 'interval.hpp']:
            with self.subTest(header=header):
                self.assert_header_excluded('duckdb/common/types/' + header, dependencies)

    def test_type_mapping_excludes_temporal_utilities(self):
        dependencies = self.dependencies('#include "duckdb/common/type_util.hpp"\n')
        for header in ['date.hpp', 'timestamp.hpp', 'interval.hpp']:
            with self.subTest(header=header):
                self.assert_header_excluded('duckdb/common/types/' + header, dependencies)

    def test_runtime_layout_excludes_builders_and_vector_implementations(self):
        dependencies = self.dependencies('#include "duckdb/function/aggregate_state_layout_decl.hpp"\n')
        for header in [
            'duckdb/function/aggregate_state_layout.hpp',
            'duckdb/common/types/list_segment.hpp',
            'duckdb/common/types/vector.hpp',
        ]:
            with self.subTest(header=header):
                self.assert_header_excluded(header, dependencies)

    def test_vector_buffer_excludes_string_heap(self):
        dependencies = self.dependencies('#include "duckdb/common/types/vector_buffer.hpp"\n')
        for header in ['duckdb/common/types/string_heap.hpp', 'duckdb/storage/arena_allocator.hpp']:
            with self.subTest(header=header):
                self.assert_header_excluded(header, dependencies)

    def test_builder_and_storage_types_remain_available(self):
        self.dependencies(
            '#include "duckdb/function/aggregate_state_layout.hpp"\n'
            '#include "duckdb/common/types/date.hpp"\n'
            '#include "duckdb/common/types/interval.hpp"\n'
            '#include "duckdb/common/types/timestamp.hpp"\n'
            'static_assert(sizeof(duckdb::date_t) == sizeof(int32_t), "date layout");\n'
            'static_assert(sizeof(duckdb::timestamp_t) == sizeof(int64_t), "timestamp layout");\n'
            'static_assert(sizeof(duckdb::interval_t) == 16, "interval layout");\n'
            'void Probe() { auto field = duckdb::BuildStateField<int64_t>(); (void)field; }\n'
        )


if __name__ == '__main__':
    unittest.main()
