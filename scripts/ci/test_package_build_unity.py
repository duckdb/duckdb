import re
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import amalgamation
import package_build


class TestPackageUnitySources(unittest.TestCase):
    def test_literal_and_local_source_lists(self):
        cmake = """
        set(FIRST first.cpp;second.cc)
        set(SECOND ${FIRST} third.cxx)
        set(SECOND ${SECOND} fourth.c)
        # add_library_unity(ignored OBJECT comment.cpp)
        add_library_unity(group OBJECT ${SECOND} literal.cpp ${UNKNOWN})
        add_library(other OBJECT separate.cpp)
        add_library_unity(other_group OBJECT other.cpp)
        """
        self.assertEqual(
            package_build.unity_sources_from_cmake(cmake),
            {'first.cpp', 'second.cc', 'third.cxx', 'fourth.c', 'literal.cpp', 'other.cpp'},
        )

    def test_packaged_named_groups_keep_all_sources(self):
        root = Path(__file__).resolve().parents[2]
        directories = [
            'src/optimizer',
            'src/planner/operator',
            'src/function/table/system',
            'src/common',
            'src/execution/physical_plan',
            'src/main/capi/v2',
            'src/common/types',
            'src/main',
            'src/parser/parsed_data',
            'src/parser/peg/transformer',
            'src/planner/binder/statement',
            'src/storage',
            'src/storage/table',
        ]
        with tempfile.TemporaryDirectory() as directory:
            sources, _, _ = package_build.build_package(directory, [])
            for source_directory in directories:
                with self.subTest(directory=source_directory):
                    expected = {path.name for path in (root / source_directory).glob('*.cpp')}
                    expected -= set(amalgamation.excluded_files)
                    unity_name = 'ub_' + source_directory.replace('/', '_') + '.cpp'
                    unity = (Path(directory) / unity_name).read_text()
                    included = re.findall(r'#include "[^"]*/([^/"]+\.cpp)"', unity)
                    included += [
                        Path(source).name
                        for source in sources
                        if Path(source).parent.as_posix().endswith('/' + source_directory)
                    ]
                    self.assertEqual(set(included), expected)
                    self.assertEqual(len(included), len(expected))


if __name__ == '__main__':
    unittest.main()
