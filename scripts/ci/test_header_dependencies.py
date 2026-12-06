import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from scripts.ci.header_dependencies import (
    compare_snapshots,
    cpp_tokens,
    create_snapshot,
    parse_make_dependencies,
    rank_history,
)


class TestHeaderDependencies(unittest.TestCase):
    def test_make_escaping_and_continuations(self):
        rules = parse_make_dependencies(
            'obj\\ file.o: /repo/source.cpp \\\n /repo/a\\ b.hpp /repo/hash\\#name.hpp /repo/dollar$$.hpp\n'
            'obj\\ file.o: /repo/other.hpp\n'
        )
        self.assertEqual(
            rules['obj file.o'],
            {
                '/repo/source.cpp',
                '/repo/a b.hpp',
                '/repo/hash#name.hpp',
                '/repo/dollar$.hpp',
                '/repo/other.hpp',
            },
        )

    def test_normalize_different_checkouts(self):
        snapshots = []
        for checkout in ('first', 'second'):
            root = Path('/tmp') / checkout
            build = root / 'build/release'
            database = [
                {
                    'directory': str(build),
                    'file': str(build / 'ub_core.cpp'),
                    'output': str(build / 'core.o'),
                    'arguments': ['clang++', '-I' + str(root / 'src/include'), '-c', str(build / 'ub_core.cpp')],
                }
            ]
            snapshots.append(
                create_snapshot(
                    database,
                    f'core.o: {build}/ub_core.cpp {root}/src/include/core.hpp /usr/include/stdio.h\n',
                    root,
                    build,
                    'revision',
                    False,
                )
            )
        self.assertEqual(snapshots[0], snapshots[1])
        self.assertEqual(
            snapshots[0]['units']['@build/core.o']['dependencies'],
            ['@build/ub_core.cpp', 'src/include/core.hpp'],
        )

    def test_missing_dependencies_fail(self):
        with self.assertRaisesRegex(ValueError, 'Missing compiler dependencies'):
            create_snapshot(
                [{'directory': '/tmp/build', 'file': '/tmp/src/a.cpp', 'output': 'a.o', 'command': 'clang++'}],
                '',
                Path('/tmp'),
                Path('/tmp/build'),
                'revision',
                False,
            )

    def test_compare_reports_required_new_includes(self):
        before = {
            'configuration_digest': 'same',
            'units': {
                'a.o': {'source': 'a.cpp', 'dependencies': ['wide.hpp', 'common.hpp']},
                'b.o': {'source': 'b.cpp', 'dependencies': ['wide.hpp']},
            },
        }
        after = {
            'configuration_digest': 'same',
            'units': {
                'a.o': {'source': 'a.cpp', 'dependencies': ['narrow.hpp', 'common.hpp']},
                'b.o': {'source': 'b.cpp', 'dependencies': ['wide.hpp']},
            },
        }
        report = compare_snapshots(before, after)
        self.assertTrue(report['same_configuration'])
        self.assertEqual(
            report['headers'][0],
            {'header': 'wide.hpp', 'before': 2, 'after': 1, 'removed_units': ['a.o'], 'added_units': []},
        )
        self.assertEqual(report['headers'][1]['added_units'], ['a.o'])

    def test_tokens_preserve_literal_contents(self):
        self.assertEqual(cpp_tokens('int x; // comment\n'), cpp_tokens('int /* comment */ x;'))
        self.assertNotEqual(cpp_tokens('"a b"'), cpp_tokens('"ab"'))
        self.assertNotEqual(cpp_tokens('R"tag(a // b)tag"'), cpp_tokens('R"tag(a // c)tag"'))
        self.assertNotEqual(cpp_tokens('int alpha;'), cpp_tokens('int al pha;'))

    def test_history_uses_union_and_ignores_comment_only_changes(self):
        snapshot = {
            'units': {
                'a.o': {'source': 'a.cpp', 'dependencies': ['one.hpp', 'two.hpp']},
                'b.o': {'source': 'b.cpp', 'dependencies': ['two.hpp']},
            }
        }
        commits = [
            {
                'sha': 'commit',
                'date': 'date',
                'title': 'title',
                'changes': [('one.hpp', 'old', 'new'), ('two.hpp', 'old', 'new'), ('ignored.hpp', 'old', 'old')],
            }
        ]
        report = rank_history(snapshot, commits, {'old': ('old',), 'new': ('new',)})
        self.assertEqual(report['commits'][0]['affected_units'], 2)
        self.assertEqual(len(report['headers']), 2)
        self.assertEqual(report['headers'][0]['header'], 'two.hpp')

    def test_compare_cli_reads_snapshot_paths(self):
        with tempfile.TemporaryDirectory() as directory:
            snapshot = Path(directory) / 'snapshot with spaces.json'
            output = Path(directory) / 'comparison.json'
            snapshot.write_text(json.dumps({'configuration_digest': 'same', 'units': {}}))
            subprocess.run(
                [
                    sys.executable,
                    str(Path(__file__).with_name('header_dependencies.py')),
                    'compare',
                    str(snapshot),
                    str(snapshot),
                    '--output',
                    str(output),
                ],
                check=True,
                capture_output=True,
                text=True,
            )
            report = json.loads(output.read_text())
            self.assertTrue(report['same_configuration'])
            self.assertEqual(report['headers'], [])

    def test_rank_cli_reads_snapshot_path(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            script = root / 'scripts/ci/header_dependencies.py'
            script.parent.mkdir(parents=True)
            script.write_text(Path(__file__).with_name('header_dependencies.py').read_text())
            subprocess.run(['git', 'init', '--quiet', str(root)], check=True, capture_output=True)
            (root / 'one.hpp').write_text('#pragma once\n')
            subprocess.run(['git', '-C', str(root), 'add', 'one.hpp'], check=True, capture_output=True)
            subprocess.run(
                [
                    'git',
                    '-C',
                    str(root),
                    '-c',
                    'user.name=Header dependency test',
                    '-c',
                    'user.email=test@example.com',
                    '-c',
                    'commit.gpgsign=false',
                    'commit',
                    '--quiet',
                    '--no-verify',
                    '-m',
                    'Add header',
                ],
                check=True,
                capture_output=True,
            )
            snapshot = root / 'snapshot with spaces.json'
            output = root / 'ranking.json'
            snapshot.write_text(json.dumps({'units': {'one.o': {'source': 'one.cpp', 'dependencies': ['one.hpp']}}}))
            subprocess.run(
                [
                    sys.executable,
                    str(script),
                    'rank',
                    str(snapshot),
                    '--since',
                    '2000-01-01',
                    '--output',
                    str(output),
                ],
                check=True,
                capture_output=True,
                text=True,
            )
            report = json.loads(output.read_text())
            self.assertEqual(report['headers'], [{'header': 'one.hpp', 'changes': 1, 'units': 1, 'score': 1}])
            self.assertEqual(report['commits'][0]['affected_units'], 1)


if __name__ == '__main__':
    unittest.main()
