import re
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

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

    def test_packaged_optimizer_keeps_all_sources_in_unity(self):
        root = Path(__file__).resolve().parents[2]
        expected = {path.name for path in (root / 'src/optimizer').glob('*.cpp')}
        with tempfile.TemporaryDirectory() as directory:
            package_build.build_package(directory, [])
            unity = (Path(directory) / 'ub_src_optimizer.cpp').read_text()
        included = re.findall(r'#include "[^"]*/([^/"]+\.cpp)"', unity)
        self.assertEqual(set(included), expected)
        self.assertEqual(len(included), len(expected))


if __name__ == '__main__':
    unittest.main()
