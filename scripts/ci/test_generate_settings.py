import copy
import os
import subprocess
import tempfile
import sys
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from settings_scripts.parse_and_sort_settings_in_json import assign_setting_indexes
from settings_scripts.update_settings_header_file import generate_header_contents, write_generated_headers
from settings_scripts import config, update_settings_header_file


def make_setting(name, index, section="http"):
    return SimpleNamespace(
        name=name,
        section=section,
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
        with self.assertRaisesRegex(ValueError, 'Duplicate setting index 0 for first and last'):
            assign_setting_indexes([{'name': name, 'default_value': 'false', 'index': 0} for name in ['first', 'last']])
        with self.assertRaisesRegex(ValueError, 'Non-generic'):
            assign_setting_indexes([{'name': 'custom', 'index': 0}])

    def test_new_setting_only_changes_its_section(self):
        settings = [make_setting('middle', 0), make_setting('last', 3, 'storage')]
        umbrella_before, before, count_before = generate_header_contents(settings)
        umbrella_after, after, count_after = generate_header_contents([make_setting('first', 4)] + settings)
        self.assertEqual(set(before), {'http.hpp', 'storage.hpp'})
        self.assertEqual(before['storage.hpp'], after['storage.hpp'])
        self.assertNotEqual(before['http.hpp'], after['http.hpp'])
        self.assertEqual(umbrella_before, umbrella_after)
        self.assertIn('MaxSettingIndex = 4', count_before)
        self.assertIn('MaxSettingIndex = 5', count_after)

    def test_section_groups_tags_and_is_independent_of_input_order(self):
        settings = [make_setting('second', 1), make_setting('first', 0)]
        umbrella, headers, _ = generate_header_contents(settings)
        self.assertEqual(set(headers), {'http.hpp'})
        self.assertIn('struct FirstSetting', headers['http.hpp'])
        self.assertIn('struct SecondSetting', headers['http.hpp'])
        self.assertEqual(umbrella.count('settings/http.hpp'), 1)
        self.assertEqual(generate_header_contents(settings), generate_header_contents(list(reversed(settings))))

    def test_invalid_section_is_rejected(self):
        with self.assertRaisesRegex(ValueError, 'Unknown setting section'):
            generate_header_contents([make_setting('bad_section', 0, 'unknown_section')])

    def test_enum_forward_declaration_preserves_underlying_type(self):
        setting = make_setting('window', 0)
        setting.return_type = 'WindowAggregationMode'
        setting.is_enum = True
        _, headers, _ = generate_header_contents([setting])
        self.assertIn('enum class WindowAggregationMode : uint32_t;', headers['http.hpp'])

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
            write_generated_headers(umbrella, tag_dir, [make_setting('old', 0, 'http')])
            handwritten = tag_dir / 'handwritten.hpp'
            handwritten.write_text('// A handwritten helper\n#pragma once\n')
            write_generated_headers(umbrella, tag_dir, [make_setting('new', 1, 'storage')])
            self.assertFalse((tag_dir / 'http.hpp').exists())
            self.assertTrue((tag_dir / 'storage.hpp').exists())
            self.assertNotIn('http.hpp', umbrella.read_text())
            self.assertEqual(handwritten.read_text(), '// A handwritten helper\n#pragma once\n')

    def test_unchanged_headers_keep_timestamps(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            umbrella = root / 'settings.hpp'
            tag_dir = root / 'settings'
            settings = [make_setting('http', 0), make_setting('storage', 1, 'storage')]
            write_generated_headers(umbrella, tag_dir, settings)
            paths = list(root.rglob('*.hpp'))
            for path in paths:
                os.utime(path, ns=(1000000000, 1000000000))
            write_generated_headers(umbrella, tag_dir, settings)
            self.assertTrue(all(path.stat().st_mtime_ns == 1000000000 for path in paths))
            write_generated_headers(umbrella, tag_dir, settings + [make_setting('new_http', 2)])
            self.assertEqual((tag_dir / 'storage.hpp').stat().st_mtime_ns, 1000000000)
            self.assertEqual(umbrella.stat().st_mtime_ns, 1000000000)
            self.assertNotEqual((tag_dir / 'http.hpp').stat().st_mtime_ns, 1000000000)

    def test_format_before_comparing_with_existing_output(self):
        def format_staged_files(*args, **kwargs):
            staged = Path(kwargs['cwd']) / 'src/test.hpp'
            self.assertEqual(staged.read_text(), 'unformatted\n')
            staged.write_text('formatted\n')

        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / '.clang-format').write_text('BasedOnStyle: LLVM\n')
            header = root / 'src/test.hpp'
            header.parent.mkdir()
            header.write_text('formatted\n')
            os.utime(header, ns=(1000000000, 1000000000))
            with patch.object(config, 'DUCKDB_DIR', root), patch.object(config, 'GeneratedFiles', {}):
                config.write_content_to_file('unformatted\n', header)
                with patch.object(config.subprocess, 'run', side_effect=format_staged_files):
                    config.make_format()
            self.assertEqual(header.read_text(), 'formatted\n')
            self.assertEqual(header.stat().st_mtime_ns, 1000000000)

    def test_formatter_failure_preserves_existing_headers(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / '.clang-format').write_text('BasedOnStyle: LLVM\n')
            umbrella = root / 'src/settings.hpp'
            umbrella.parent.mkdir()
            tag_dir = root / 'src/settings'
            write_generated_headers(umbrella, tag_dir, [make_setting('old', 0, 'http')])
            before = {path: (path.read_bytes(), path.stat().st_mtime_ns) for path in root.rglob('*.hpp')}
            with (
                patch.object(config, 'DUCKDB_DIR', root),
                patch.object(config, 'GeneratedFiles', {}),
                patch.object(config, 'GeneratedFileDeletions', set()),
                patch.object(update_settings_header_file, 'DUCKDB_SETTINGS_HEADER_FILE', umbrella),
                patch.object(update_settings_header_file, 'DUCKDB_SETTINGS_TAG_DIR', tag_dir),
                patch.object(update_settings_header_file, 'SettingsList', [make_setting('new', 1, 'storage')]),
            ):
                update_settings_header_file.generate()
                with patch.object(config.subprocess, 'run', side_effect=subprocess.CalledProcessError(1, 'formatter')):
                    with self.assertRaises(subprocess.CalledProcessError):
                        config.make_format()
                self.assertEqual(
                    before, {path: (path.read_bytes(), path.stat().st_mtime_ns) for path in root.rglob('*.hpp')}
                )
                with patch.object(config.subprocess, 'run'):
                    config.make_format()
            self.assertFalse((tag_dir / 'http.hpp').exists())
            self.assertTrue((tag_dir / 'storage.hpp').exists())
            self.assertIn('settings/storage.hpp', umbrella.read_text())
            self.assertNotIn('settings/http.hpp', umbrella.read_text())

    def test_formatter_interpreter_paths(self):
        for interpreter in ['python3', '.cache/prepare-venv/bin/python', './python', sys.executable]:
            with self.subTest(interpreter=interpreter), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                (root / '.clang-format').write_text('BasedOnStyle: LLVM\n')
                header = root / 'src/test.hpp'
                header.parent.mkdir()
                with (
                    patch.object(config, 'DUCKDB_DIR', root),
                    patch.object(config, 'GeneratedFiles', {}),
                    patch.object(config, 'GeneratedFileDeletions', set()),
                    patch.dict(os.environ, FORMAT_PYTHON=interpreter),
                ):
                    config.write_content_to_file('formatted\n', header)
                    with patch.object(config.subprocess, 'run') as formatter:
                        config.make_format()
                    expected = str(root / interpreter) if os.path.dirname(interpreter) else interpreter
                    self.assertEqual(formatter.call_args.args[0][0], expected)
                self.assertEqual(header.read_text(), 'formatted\n')


if __name__ == '__main__':
    unittest.main()
