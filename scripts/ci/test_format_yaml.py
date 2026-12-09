from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

from ruamel.yaml import YAML
from ruamel.yaml.error import YAMLError

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from scripts.format_yaml import format_yaml


class TestFormatYaml(unittest.TestCase):
    def assert_preserves_values(self, source):
        formatted = format_yaml(source)
        parser = YAML(typ='safe')
        self.assertEqual(list(parser.load_all(source)), list(parser.load_all(formatted)))
        self.assertEqual(format_yaml(formatted), formatted)
        return formatted

    def test_indentation_and_flow_spacing(self):
        source = 'module: example\nfunctions:\n    example:\n        lifecycle:\n            - ["stable","v1.0.0"]\n'
        expected = 'module: example\nfunctions:\n  example:\n    lifecycle:\n      - ["stable", "v1.0.0"]\n'
        self.assertEqual(self.assert_preserves_values(source), expected)

    def test_comments_quotes_and_key_order(self):
        source = '# API module\nmodule: "example"\nfunctions:  # declaration order\n    z: "01"\n    a: \'true\'\n'
        expected = '# API module\nmodule: "example"\nfunctions:  # declaration order\n  z: "01"\n  a: \'true\'\n'
        self.assertEqual(self.assert_preserves_values(source), expected)

    def test_multiline_descriptions(self):
        for style in ('|', '|-', '|+', '>', '>-', '>+'):
            with self.subTest(style=style):
                source = f'description: {style}\n    First paragraph.\n\n    Second paragraph.\n\n\n'
                self.assert_preserves_values(source)

    def test_wrapped_descriptions_have_no_trailing_spaces(self):
        for quote in ('', "'", '"'):
            with self.subTest(quote=quote):
                description = 'Optional. On failure, receives an opaque info handle the caller must destroy via '
                description += 'error_info_destroy. ' * 10
                source = f'parameters:\n  err:\n    description: {quote}{description.rstrip()}{quote}\n'
                formatted = self.assert_preserves_values(source)
                self.assertGreater(len(formatted.splitlines()), len(source.splitlines()))
                for line in formatted.splitlines():
                    self.assertEqual(line, line.rstrip())

    def test_multiline_description_whitespace(self):
        for style in ('|', '|-', '|+', '>', '>-', '>+'):
            with self.subTest(style=style):
                source = 'summary: ' + 'A long plain description. ' * 10 + '\n'
                source += f'description: {style}\n    First paragraph.  \n    \n    Second paragraph. \n'
                formatted = self.assert_preserves_values(source)
                self.assertIn('First paragraph.  \n', formatted)
                self.assertIn('Second paragraph. \n', formatted)

    def test_documents_and_aliases(self):
        source = '---\ndefaults: &defaults\n    enabled: true\ncopy: *defaults\n---\nmodule: example\n'
        formatted = self.assert_preserves_values(source)
        self.assertIn('&defaults', formatted)
        self.assertIn('*defaults', formatted)

    def test_empty_and_comment_only_files(self):
        for source in ('', '\n', '# API spec\n'):
            with self.subTest(source=source):
                self.assertEqual(format_yaml(source), source)

    def test_invalid_yaml(self):
        for source in ('module: [unfinished\n', 'module: first\nmodule: second\n'):
            with self.subTest(source=source):
                with self.assertRaises(YAMLError):
                    format_yaml(source)


class TestFormatApiDescriptions(unittest.TestCase):
    def format_spec(self, source):
        formatted = format_yaml(source, api_spec=True)
        self.assertEqual(format_yaml(formatted, api_spec=True), formatted)
        return YAML(typ='safe').load(formatted)

    def test_paragraphs_and_field_scope(self):
        source = '''functions:
  example:
    description: |
      First line
      continues here.

      Second paragraph
      continues here.
    return_description: |
      The resulting
      value.
    example: |
      Keep these
      lines separate.
'''
        result = self.format_spec(source)['functions']['example']
        self.assertEqual(result['description'], 'First line continues here.\n\nSecond paragraph continues here.\n')
        self.assertEqual(result['return_description'], 'The resulting value.\n')
        self.assertEqual(result['example'], 'Keep these\nlines separate.\n')
        self.assertEqual(YAML(typ='safe').load(format_yaml(source)), YAML(typ='safe').load(source))

    def test_scalar_comments_and_trailing_newlines(self):
        for style, trailing in (('|', '\n'), ('|-', ''), ('|+', '\n\n\n')):
            with self.subTest(style=style):
                source = f'description: {style} # API docs\n  First line\n  continues here.\n\n\n'
                formatted = format_yaml(source, api_spec=True)
                self.assertIn('# API docs', formatted)
                self.assertEqual(format_yaml(formatted, api_spec=True), formatted)
                self.assertEqual(
                    YAML(typ='safe').load(formatted)['description'], 'First line continues here.' + trailing
                )

    def test_explicit_markdown_line_break(self):
        source = 'description: |\n  First line  \n  Second line.\n'
        self.assertEqual(self.format_spec(source)['description'], 'First line\\\nSecond line.\n')

    def test_wrapping_accounts_for_yaml_indentation(self):
        source = 'functions:\n  example:\n    description: |\n      ' + 'Words in a long paragraph. ' * 20 + '\n'
        formatted = format_yaml(source, api_spec=True)
        self.assertEqual(format_yaml(formatted, api_spec=True), formatted)
        self.assertTrue(all(len(line) <= 120 for line in formatted.splitlines()))
        original = YAML(typ='safe').load(source)['functions']['example']['description']
        result = YAML(typ='safe').load(formatted)['functions']['example']['description']
        self.assertEqual(result.split(), original.split())

    def test_fenced_code_is_preserved(self):
        code = 'int32_t value = 42;  \n\nif (value) {\n    use(value);\n}\n'
        code += '// ' + 'long code line ' * 15 + '\n'
        source = 'description: |\n  Example:\n\n  ```c\n' + ''.join('  ' + line for line in code.splitlines(True))
        source += '  ```\n'
        self.assertEqual(self.format_spec(source)['description'], 'Example:\n\n```c\n' + code + '```\n')

    def test_escaped_literals_with_same_name_reference(self):
        source = r'''description: |
  See `[[foo]]`. The prose literal is \[\[foo\]\] and the code literal is `\[\[foo\]\]`.
'''
        expected = r'''See `[[foo]]`. The prose literal is \[[foo]\] and the code literal is `\[\[foo\]\]`.
'''
        self.assertEqual(self.format_spec(source)['description'], expected)

    def test_api_references_in_code_spans(self):
        source = '''description: |
  Required for every index from zero to
  `[[partition_column_count]]` (exclusive) before returning.

  See `[[other_function]]` and `[[another_function]]`.
'''
        expected = '''Required for every index from zero to `[[partition_column_count]]` (exclusive) before returning.

See `[[other_function]]` and `[[another_function]]`.
'''
        self.assertEqual(self.format_spec(source)['description'], expected)

    def test_bare_brackets_use_markdown_escaping(self):
        source = 'description: |\n  See [[foo]] and `[[foo]]`.\n'
        expected = 'See \\[[foo]\\] and `[[foo]]`.\n'
        self.assertEqual(self.format_spec(source)['description'], expected)

    def test_multibacktick_code_spans(self):
        for code in (r'`` `\[\[foo\]\]` and [[foo]] ``', r'``` a ``\[\[foo\]\]`` and `[[foo]]` ```'):
            with self.subTest(code=code):
                description = 'See `[[foo]]`. The literal is ' + code + '.\n'
                source = 'description: |\n  ' + description
                self.assertEqual(self.format_spec(source)['description'], description)

    def test_reference_literals_in_code_blocks(self):
        code = r'\[\[foo\]\] and [[foo]]' + '\n'
        for block in ('```text\n' + code + '```\n', '    ' + code):
            with self.subTest(block=block):
                description = 'See `[[foo]]`.\n\n' + block
                source = 'description: |\n' + ''.join('  ' + line for line in description.splitlines(True))
                result = self.format_spec(source)['description']
                self.assertIn('See `[[foo]]`.', result)
                self.assertIn(code, result)

    def test_prose_between_lists(self):
        source = '''description: |
  - A memory path attaches
    an in-memory database.
  - A file path attaches
    that file.

  The following naming rules apply
  to both kinds of database:

  - An empty name uses
    the default name.
  - Otherwise use
    the supplied name.

  These options apply
  to every attachment.
'''
        expected = '''- A memory path attaches an in-memory database.
- A file path attaches that file.

The following naming rules apply to both kinds of database:

- An empty name uses the default name.
- Otherwise use the supplied name.

These options apply to every attachment.
'''
        self.assertEqual(self.format_spec(source)['description'], expected)

    def test_formulas_and_comparisons_in_code_spans(self):
        source = '''description: |
  The sequence is `start`, `start+increment`,
  `start+2*increment`, ... over count elements.

  Bit N of word W is
  row `W*64+N`.

  Reconstruct the integer as
  `(-1)**out_is_negative * unsigned_big_endian(out_data[0..out_length])`.

  A width of `<= 4` stores int16,
  `<= 9` int32, `<= 18` int64, and `<= 38` int128.
'''
        expected = '''The sequence is `start`, `start+increment`, `start+2*increment`, ... over count elements.

Bit N of word W is row `W*64+N`.

Reconstruct the integer as `(-1)**out_is_negative * unsigned_big_endian(out_data[0..out_length])`.

A width of `<= 4` stores int16, `<= 9` int32, `<= 18` int64, and `<= 38` int128.
'''
        self.assertEqual(self.format_spec(source)['description'], expected)

    def test_lists_and_inline_code(self):
        source = '''description: |
  Steps:

  1. First step
     continues here.
  2. Second step uses `a + b`
     and `[[vector_get_size]]`.

  - First item
    continues here.
    - Nested item
      continues here.
  - Second item.
'''
        expected = '''Steps:

1. First step continues here.
2. Second step uses `a + b` and `[[vector_get_size]]`.

- First item continues here.
  - Nested item continues here.
- Second item.
'''
        self.assertEqual(self.format_spec(source)['description'], expected)


class TestApiFormatScope(unittest.TestCase):
    def run_formatter(self, directory, arguments, paths=()):
        return subprocess.run(
            [
                sys.executable,
                str(REPO_ROOT / 'scripts' / 'format.py'),
                '--workdir',
                str(directory),
                '--fix',
                '--noconfirm',
                '--skip-typos',
                *arguments,
            ],
            input=''.join(str(path.relative_to(directory)) + '\n' for path in paths),
            capture_output=True,
            text=True,
        )

    def test_only_v2_specs_are_formatted(self):
        source = 'description: |\n    First line\n    continues here.\n'
        for arguments in (
            ('--all',),
            ('--files-from', '-'),
            ('--all', '--directories', 'api_spec', 'scripts', 'src'),
        ):
            with self.subTest(arguments=arguments), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                for name in ('src', 'benchmark', 'test', 'tools', 'examples', 'extension', 'scripts'):
                    (root / name).mkdir()
                (root / 'CMakeLists.txt').write_text('# Formatter fixture\n', encoding='utf8')
                paths = [
                    root / parent / ('example' + extension)
                    for parent in (
                        'api_spec/v1',
                        'api_spec/v2',
                        'api_spec/v2/nested',
                        'api_spec/v20',
                        'scripts/parser',
                        'src',
                    )
                    for extension in ('.yaml', '.yml')
                ]
                paths += [
                    root / 'scripts/parser' / name for name in ('grammar_types.yml', 'transformer_trampoline.yml')
                ]
                for path in paths:
                    path.parent.mkdir(parents=True, exist_ok=True)
                    path.write_text(source, encoding='utf8')
                result = self.run_formatter(root, arguments, paths)
                self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
                for path in paths:
                    with self.subTest(path=path.relative_to(root)):
                        expected = source
                        if path.is_relative_to(root / 'api_spec/v2'):
                            expected = 'description: |\n  First line continues here.\n'
                        self.assertEqual(path.read_text(encoding='utf8'), expected)

    def test_explicit_selections_and_force(self):
        source = 'description: |\n    First line\n    continues here.\n'
        for parent in ('api_spec/v2', 'api_spec/v1', 'api_spec/v20', 'scripts/parser'):
            for selection in ('example.yaml', 'example.yml', None):
                with self.subTest(parent=parent, selection=selection), tempfile.TemporaryDirectory() as directory:
                    root = Path(directory)
                    folder = root / parent
                    folder.mkdir(parents=True)
                    paths = [folder / name for name in ('example.yaml', 'example.yml')]
                    for path in paths:
                        path.write_text(source, encoding='utf8')
                    target = str(Path(parent) / selection) if selection else parent
                    result = self.run_formatter(root, (target,))
                    eligible = parent == 'api_spec/v2'
                    self.assertEqual(result.returncode, 0 if eligible else 1, result.stdout + result.stderr)
                    for path in paths:
                        selected = selection is None or path.name == selection
                        expected = 'description: |\n  First line continues here.\n' if eligible and selected else source
                        self.assertEqual(path.read_text(encoding='utf8'), expected)
                    if not eligible:
                        self.assertIn('Use --force', result.stdout)
                        result = self.run_formatter(root, (target, '--force'))
                        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
                        for path in paths:
                            selected = selection is None or path.name == selection
                            expected = 'description: |\n  First line\n  continues here.\n' if selected else source
                            self.assertEqual(path.read_text(encoding='utf8'), expected)


if __name__ == '__main__':
    unittest.main()
