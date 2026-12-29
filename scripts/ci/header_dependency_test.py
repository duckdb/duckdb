import os
from pathlib import Path
import shlex
import shutil
import subprocess
import tempfile
import unittest


class HeaderDependencyTestCase(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.compiler = shlex.split(os.environ.get('CXX', 'c++'))
        if not cls.compiler or not shutil.which(cls.compiler[0]):
            raise unittest.SkipTest('A C++ compiler is required')
        cls.root = Path(__file__).resolve().parents[2]

    def compile(self, source, *flags, standard='c++17'):
        with tempfile.TemporaryDirectory() as temporary:
            probe = Path(temporary) / 'probe.cpp'
            probe.write_text(source)
            return subprocess.run(
                [
                    *self.compiler,
                    '-std=' + standard,
                    '-fsyntax-only',
                    '-Wno-deprecated-declarations',
                    '-I' + str(self.root / 'src/include'),
                    '-I' + str(self.root / 'third_party/fmt/include'),
                    *flags,
                    str(probe),
                ],
                capture_output=True,
                text=True,
            )

    def dependencies(self, source, standard='c++17', extra_flags=()):
        result = self.compile(source, '-MMD', '-MF', '-', *extra_flags, standard=standard)
        self.assertEqual(result.returncode, 0, result.stderr)
        return result.stdout

    def assert_header_excluded(self, header, dependencies):
        self.assertTrue((self.root / 'src/include' / header).is_file(), header)
        self.assertNotIn(header, dependencies)
