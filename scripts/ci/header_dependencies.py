#!/usr/bin/env python3
"""Measure header reach using fresh compiler dependencies and merged-PR history.

Examples:
    python3 scripts/ci/header_dependencies.py scan build/release -o /tmp/before.json
    python3 scripts/ci/header_dependencies.py scan build/release -o /tmp/after.json
    python3 scripts/ci/header_dependencies.py compare /tmp/before.json /tmp/after.json
    python3 scripts/ci/header_dependencies.py rank /tmp/after.json --since 2026-09-03

Use the same build configuration for both scans. Reconfigure after changing source
lists. A dependency change measures rebuild exposure, not actual ccache misses.
"""

import argparse
import collections
import hashlib
import json
import os
from pathlib import Path
import re
import shlex
import subprocess
import tempfile


REPO_ROOT = Path(__file__).resolve().parents[2]
CPP_EXTENSIONS = {'.cpp', '.cc', '.cxx', '.c', '.h', '.hpp', '.hxx'}
TOKEN_PATTERN = re.compile(
    r'(?:u8|u|U|L)?R"(?P<delimiter>[^ ()\\\t\r\n]{0,16})\([\s\S]*?\)(?P=delimiter)"'
    r'|//[^\n]*|/\*[\s\S]*?\*/|"(?:\\.|[^"\\])*"|\'(?:\\.|[^\'\\])*\''
    r'|[a-zA-Z_][a-zA-Z_0-9]*|[0-9]+|[^\s]'
)


def run_git(root, *args):
    return subprocess.check_output(['git', '-C', str(root), *args])


def normalize_path(value, directory, root, build):
    path = Path(value)
    if not path.is_absolute():
        path = directory / path
    path = path.resolve()
    if path.is_relative_to(build):
        return '@build/' + path.relative_to(build).as_posix()
    if path.is_relative_to(root):
        return path.relative_to(root).as_posix()
    return None


def parse_make_dependencies(text):
    """Parse clang-scan-deps' make output, including escaped paths."""
    text = re.sub(r'\\\r?\n', '', text)
    result = {}
    for line in text.splitlines():
        if not line.strip():
            continue
        separator = re.search(r'(?<!\\):(?:\s|$)', line)
        if separator is None:
            raise ValueError(f'Expected a make dependency rule: {line[:120]}')

        def words(value):
            return [re.sub(r'\\(.)', r'\1', token).replace('$$', '$') for token in re.findall(r'(?:\\.|[^\s])+', value)]

        targets = words(line[: separator.start()])
        dependencies = set(words(line[separator.end() :]))
        for target in targets:
            result.setdefault(target, set()).update(dependencies)
    return result


def create_snapshot(database, dependency_text, root, build, revision, dirty):
    original_root, original_build = str(root), str(build)
    root, build = root.resolve(), build.resolve()
    rules = parse_make_dependencies(dependency_text)
    normalized_rules = {}
    for target, dependencies in rules.items():
        key = normalize_path(target, build, root, build)
        if key is not None:
            normalized_rules.setdefault(key, set()).update(dependencies)

    units = {}
    commands = []
    for entry in database:
        directory = Path(entry['directory'])
        source = normalize_path(entry['file'], directory, root, build)
        if source is None or source.startswith('third_party/'):
            continue
        args = entry.get('arguments') or shlex.split(entry['command'])
        output = entry.get('output')
        if output is None:
            output = args[args.index('-o') + 1]
        target = normalize_path(output, directory, root, build)
        if target not in normalized_rules:
            raise ValueError(f'Missing compiler dependencies for {target}')
        dependencies = {normalize_path(value, directory, root, build) for value in normalized_rules[target]}
        units[target] = {'source': source, 'dependencies': sorted(dependencies - {None})}
        commands.append(
            [
                value.replace(original_build, '@build')
                .replace(str(build), '@build')
                .replace(original_root, '@repo')
                .replace(str(root), '@repo')
                for value in args
            ]
        )
    return {
        'format_version': 1,
        'revision': revision,
        'dirty': dirty,
        'configuration_digest': hashlib.sha256(json.dumps(sorted(commands)).encode()).hexdigest(),
        'units': units,
    }


def reverse_dependencies(snapshot):
    result = collections.defaultdict(set)
    for target, unit in snapshot['units'].items():
        for dependency in {*unit['dependencies'], unit['source']}:
            result[dependency].add(target)
    return result


def compare_snapshots(before, after):
    old = reverse_dependencies(before)
    new = reverse_dependencies(after)
    headers = []
    for header in old.keys() | new.keys():
        if Path(header).suffix not in {'.h', '.hpp', '.hxx'}:
            continue
        removed = old[header] - new[header]
        added = new[header] - old[header]
        if removed or added:
            headers.append(
                {
                    'header': header,
                    'before': len(old[header]),
                    'after': len(new[header]),
                    'removed_units': sorted(removed),
                    'added_units': sorted(added),
                }
            )
    return {
        'same_configuration': before['configuration_digest'] == after['configuration_digest'],
        'removed_units': sorted(before['units'].keys() - after['units'].keys()),
        'added_units': sorted(after['units'].keys() - before['units'].keys()),
        'headers': sorted(headers, key=lambda row: (row['after'] - row['before'], row['header'])),
    }


def cpp_tokens(text):
    """Ignore comments/formatting; retain literals, including raw string contents."""
    return tuple(match.group() for match in TOKEN_PATTERN.finditer(text) if not match.group().startswith(('//', '/*')))


def read_history(root, since, revision):
    raw = run_git(
        root,
        'log',
        '--first-parent',
        '--diff-merges=first-parent',
        '--no-renames',
        '--raw',
        '--no-abbrev',
        '--format=@@@%H%x09%cI%x09%s',
        f'--since={since}',
        revision,
    ).decode()
    commits = []
    current = None
    for line in raw.splitlines():
        if line.startswith('@@@'):
            sha, date, title = line[3:].split('\t', 2)
            current = {'sha': sha, 'date': date, 'title': title, 'changes': []}
            commits.append(current)
        elif line.startswith(':') and current is not None:
            metadata, filename = line.split('\t', 1)
            if Path(filename).suffix in CPP_EXTENSIONS:
                fields = metadata.split()
                current['changes'].append((filename, fields[2], fields[3]))
    return commits


def read_blob_tokens(root, commits):
    hashes = sorted(
        {blob for commit in commits for _, old, new in commit['changes'] for blob in (old, new)} - {'0' * 40}
    )
    if not hashes:
        return {}
    data = subprocess.check_output(
        ['git', '-C', str(root), 'cat-file', '--batch'], input=('\n'.join(hashes) + '\n').encode()
    )
    result = {}
    offset = 0
    for blob in hashes:
        end = data.index(b'\n', offset)
        length = int(data[offset:end].split()[2])
        result[blob] = cpp_tokens(data[end + 1 : end + 1 + length].decode(errors='replace'))
        offset = end + length + 2
    return result


def rank_history(snapshot, commits, tokens):
    reverse = reverse_dependencies(snapshot)
    changes = collections.Counter()
    affected_commits = []
    for commit in commits:
        changed = {filename for filename, old, new in commit['changes'] if tokens.get(old, ()) != tokens.get(new, ())}
        changes.update(changed)
        affected = set().union(*(reverse[filename] for filename in changed))
        affected_commits.append(
            {
                'sha': commit['sha'],
                'date': commit['date'],
                'title': commit['title'],
                'changed_files': sorted(changed),
                'affected_units': len(affected),
            }
        )
    headers = [
        {
            'header': filename,
            'changes': count,
            'units': len(reverse[filename]),
            'score': count * len(reverse[filename]),
        }
        for filename, count in changes.items()
        if Path(filename).suffix in {'.h', '.hpp', '.hxx'} and reverse[filename]
    ]
    return {
        'units': len(snapshot['units']),
        'headers': sorted(headers, key=lambda row: (-row['score'], row['header'])),
        'commits': sorted(affected_commits, key=lambda row: -row['affected_units']),
    }


def write_json(path, value):
    Path(path).write_text(json.dumps(value, indent=2) + '\n')


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    commands = parser.add_subparsers(dest='command', required=True)
    scan = commands.add_parser('scan', help='Collect fresh dependencies without compiling objects')
    scan.add_argument('build', type=Path)
    scan.add_argument('-o', '--output', required=True)
    scan.add_argument('--scanner', default='clang-scan-deps')
    scan.add_argument('-j', '--jobs', type=int, default=os.cpu_count() or 1)
    scan.add_argument('--dependencies', type=Path, help='Import existing clang-scan-deps make output instead')
    compare = commands.add_parser('compare', help='Compare normalized dependency snapshots')
    compare.add_argument('before', type=Path)
    compare.add_argument('after', type=Path)
    compare.add_argument('-o', '--output')
    compare.add_argument('--limit', type=int, default=30)
    rank = commands.add_parser('rank', help='Rank header reach by token-changing integration commits')
    rank.add_argument('snapshot', type=Path)
    rank.add_argument('--since', required=True)
    rank.add_argument('--revision', default='HEAD')
    rank.add_argument('-o', '--output')
    rank.add_argument('--limit', type=int, default=30)
    args = parser.parse_args()
    if args.command == 'scan':
        build = args.build.resolve()
        database = json.loads((build / 'compile_commands.json').read_text())
        if args.dependencies:
            dependencies = args.dependencies.read_text()
        else:
            with tempfile.TemporaryDirectory(prefix='duckdb-header-dependencies-') as temporary:
                output = Path(temporary) / 'dependencies.make'
                subprocess.run(
                    [
                        args.scanner,
                        f'-compilation-database={build / "compile_commands.json"}',
                        '-format=make',
                        '-j',
                        str(args.jobs),
                        '-o',
                        str(output),
                    ],
                    check=True,
                )
                dependencies = output.read_text()
        snapshot = create_snapshot(
            database,
            dependencies,
            REPO_ROOT,
            build,
            run_git(REPO_ROOT, 'rev-parse', 'HEAD').decode().strip(),
            bool(run_git(REPO_ROOT, 'status', '--porcelain')),
        )
        write_json(args.output, snapshot)
        print(f'Saved {len(snapshot["units"])} compilation units to {args.output}')
    elif args.command == 'compare':
        report = compare_snapshots(json.loads(args.before.read_text()), json.loads(args.after.read_text()))
        if not report['same_configuration']:
            print('Build configurations differ; dependency counts may reflect more than header changes.')
        print(f'{"Before":>7} {"After":>7} {"Delta":>7} Header')
        for row in report['headers'][: args.limit]:
            print(f'{row["before"]:7} {row["after"]:7} {row["after"] - row["before"]:7} {row["header"]}')
        if args.output:
            write_json(args.output, report)
    else:
        snapshot = json.loads(args.snapshot.read_text())
        commits = read_history(REPO_ROOT, args.since, args.revision)
        report = rank_history(snapshot, commits, read_blob_tokens(REPO_ROOT, commits))
        print(f'{"Changes":>7} {"Units":>7} {"Score":>9} Header')
        for row in report['headers'][: args.limit]:
            print(f'{row["changes"]:7} {row["units"]:7} {row["score"]:9} {row["header"]}')
        if args.output:
            write_json(args.output, report)


if __name__ == '__main__':
    main()
