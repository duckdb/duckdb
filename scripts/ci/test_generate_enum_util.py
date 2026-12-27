import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path


class TestGenerateEnumUtil(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        (self.root / 'scripts').mkdir()
        self.include = self.root / 'src/include/duckdb/common'
        self.include.mkdir(parents=True)
        (self.root / 'src/common').mkdir()
        self.script = self.root / 'scripts/generate_enum_util.py'
        shutil.copyfile(Path(__file__).resolve().parents[1] / 'generate_enum_util.py', self.script)
        (self.include / 'example.hpp').write_text(
            'namespace duckdb {\n'
            'enum class Example : uint8_t { FIRST = 0, SECOND = 1, ENUM_SIZE = 2 };\n'
            'enum class OrderType : uint8_t { ORDER_DEFAULT = 0, DESCENDING = 1, ASCENDING = 2 };\n'
            'enum class Flags : uint8_t { FIRST = 0 };\n'
            '}\n'
        )

    def generate(self):
        subprocess.run([sys.executable, str(self.script)], check=True, capture_output=True)
        return (
            (self.include / 'enum_util.hpp').read_text(),
            (self.root / 'src/common/enum_util.cpp').read_text(),
        )

    def test_new_enum_does_not_change_shared_header(self):
        header, source = self.generate()
        (self.include / 'another.hpp').write_text('namespace duckdb { enum class Another : uint32_t { VALUE = 0 }; }\n')
        new_header, new_source = self.generate()
        self.assertEqual(header, new_header)
        self.assertNotEqual(source, new_source)
        self.assertIn('EnumUtil::ToChars<Another>', new_source)
        self.assertNotIn('Another', new_header)
        self.assertEqual((new_header, new_source), self.generate())

    def test_existing_enum_member_only_changes_implementation(self):
        header, source = self.generate()
        example = self.include / 'example.hpp'
        example.write_text(example.read_text().replace('ENUM_SIZE = 2', 'THIRD = 2, ENUM_SIZE = 3'))
        new_header, new_source = self.generate()
        self.assertEqual(header, new_header)
        self.assertNotEqual(source, new_source)
        self.assertIn('static_cast<uint32_t>(Example::ENUM_SIZE)', new_source)
        self.assertIn('Example::THIRD', new_source)

    def test_removed_enum_does_not_change_shared_header(self):
        extra = self.include / 'another.hpp'
        extra.write_text('namespace duckdb { enum class Another : uint32_t { VALUE = 0 }; }\n')
        header, source = self.generate()
        extra.unlink()
        new_header, new_source = self.generate()
        self.assertEqual(header, new_header)
        self.assertNotEqual(source, new_source)
        self.assertNotIn('EnumUtil::ToChars<Another>', new_source)

    def test_aliases_and_blacklist(self):
        header, source = self.generate()
        self.assertNotIn('EnumStringInfo<Flags>', source)
        self.assertIn('OrderType::ORDER_DEFAULT), "ORDER_DEFAULT"', source)
        self.assertIn('OrderType::ORDER_DEFAULT), "DEFAULT"', source)
        self.assertIn('OrderType::DESCENDING), "DESC"', source)
        self.assertNotIn('= delete', header)


if __name__ == '__main__':
    unittest.main()
