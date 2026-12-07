import unittest

from ruamel.yaml import YAML
from ruamel.yaml.error import YAMLError

from format_yaml import format_yaml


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


if __name__ == '__main__':
    unittest.main()
