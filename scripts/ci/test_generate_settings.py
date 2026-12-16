import copy
import tempfile
import sys
import unittest
from pathlib import Path
from types import SimpleNamespace

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from settings_scripts.parse_and_sort_settings_in_json import assign_setting_indexes
from settings_scripts.update_settings_header_file import generate_header_contents, write_generated_headers


def make_setting(name, index):
    return SimpleNamespace(
        name=name,
        struct_name=''.join(part.capitalize() for part in name.split('_')) + 'Setting',
        return_type='bool',
        is_enum=False,
        description='A test setting',
        sql_type='BOOLEAN',
        is_debug=False,
        is_deprecated=False,
        is_generic_setting=True,
        default_function=False,
        conditional_defaults=None,
        default_value='false',
        default_scope=None,
        scope='GLOBAL',
        on_set=False,
        on_reset=False,
        index=index,
    )


class TestSettingGeneration(unittest.TestCase):
    def test_insert_does_not_renumber_existing_indexes(self):
        settings = [
            {'name': 'middle', 'default_value': 'false', 'index': 0},
            {'name': 'last', 'default_value': 'false', 'index': 4},
            {'name': 'first', 'default_value': 'false'},
            {'name': 'custom', 'custom_implementation': True},
        ]
        assign_setting_indexes(settings)
        self.assertEqual([entry.get('index') for entry in settings], [0, 4, 5, None])
        again = copy.deepcopy(settings)
        assign_setting_indexes(again)
        self.assertEqual(settings, again)

    def test_invalid_indexes(self):
        for index in [-1, True, '1']:
            with self.subTest(index=index), self.assertRaises(ValueError):
                assign_setting_indexes([{'name': 'bad', 'default_value': 'false', 'index': index}])
        with self.assertRaisesRegex(ValueError, 'Duplicate'):
            assign_setting_indexes([{'name': name, 'default_value': 'false', 'index': 0} for name in ['first', 'last']])
        with self.assertRaisesRegex(ValueError, 'Non-generic'):
            assign_setting_indexes([{'name': 'custom', 'index': 0}])

    def test_new_setting_preserves_existing_headers(self):
        settings = [make_setting('middle', 0), make_setting('last', 3)]
        _, before, count_before = generate_header_contents(settings)
        _, after, count_after = generate_header_contents([make_setting('first', 4)] + settings)
        for name in ['middle.hpp', 'last.hpp']:
            self.assertEqual(before[name], after[name])
        self.assertIn('MaxSettingIndex = 4', count_before)
        self.assertIn('MaxSettingIndex = 5', count_after)

    def test_enum_forward_declaration_preserves_underlying_type(self):
        setting = make_setting('window', 0)
        setting.return_type = 'WindowAggregationMode'
        setting.is_enum = True
        _, headers, _ = generate_header_contents([setting])
        self.assertIn('enum class WindowAggregationMode : uint32_t;', headers['window.hpp'])

    def test_unknown_enum_is_rejected(self):
        setting = make_setting('new_enum', 0)
        setting.return_type = 'NewEnum'
        setting.is_enum = True
        with self.assertRaisesRegex(ValueError, 'Missing enum underlying type'):
            generate_header_contents([setting])

    def test_removed_setting_header_is_deleted(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            umbrella = root / 'settings.hpp'
            tag_dir = root / 'settings'
            write_generated_headers(umbrella, tag_dir, [make_setting('old', 0)])
            write_generated_headers(umbrella, tag_dir, [make_setting('new', 1)])
            self.assertFalse((tag_dir / 'old.hpp').exists())
            self.assertTrue((tag_dir / 'new.hpp').exists())
            self.assertNotIn('old.hpp', umbrella.read_text())


if __name__ == '__main__':
    unittest.main()
