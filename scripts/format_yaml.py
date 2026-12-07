from io import StringIO
import re

from ruamel.yaml import YAML
from ruamel.yaml.scalarstring import LiteralScalarString
from ruamel.yaml.tokens import ScalarToken


def restore_api_references(source, formatted):
    from markdown_it import MarkdownIt

    names = set(re.findall(r'\[\[([A-Za-z_][A-Za-z0-9_]*)\]\]', source))
    if not names:
        return formatted

    # Reference-like text in code blocks must remain literal, including any backslashes.
    code_lines = set()
    for token in MarkdownIt('commonmark').parse(formatted):
        if token.type in ('fence', 'code_block'):
            code_lines.update(range(*token.map))

    lines = formatted.splitlines(keepends=True)
    for name in names:
        pattern = re.compile(r'\\?\[\\?\[' + name + r'\\?\]\\?\]')
        for index, line in enumerate(lines):
            if index not in code_lines:
                lines[index] = pattern.sub('[[' + name + ']]', line)
    return ''.join(lines)


def format_api_descriptions(node, indent=0):
    try:
        import mdformat
    except ImportError as e:
        raise RuntimeError('API description formatting requires `pip install mdformat==0.7.22`') from e

    if isinstance(node, dict):
        for key, value in node.items():
            if key in ('description', 'return_description') and isinstance(value, LiteralScalarString):
                formatted = mdformat.text(value, options={'wrap': max(20, 120 - indent - 2), 'number': True})
                # Capigen resolves these references before rendering Markdown, so their brackets must stay unescaped.
                formatted = restore_api_references(value, formatted)
                # Keep the scalar's trailing newlines and header comment when replacing its text.
                trailing_newlines = value[len(value.rstrip('\n')) :]
                replacement = LiteralScalarString(formatted.rstrip('\n') + trailing_newlines)
                if hasattr(value, 'comment'):
                    replacement.comment = value.comment
                node[key] = replacement
            else:
                format_api_descriptions(value, indent + 2)
    elif isinstance(node, list):
        for value in node:
            format_api_descriptions(value, indent + 2)


def format_yaml(source, *, api_spec=False):
    formatter = YAML()
    formatter.indent(mapping=2, sequence=4, offset=2)
    formatter.width = 120
    formatter.preserve_quotes = True
    documents = list(formatter.load_all(source))
    if not documents:
        return source
    if api_spec:
        for document in documents:
            format_api_descriptions(document)
    output = StringIO()
    formatter.dump_all(documents, output)
    formatted = output.getvalue()
    lines = formatted.splitlines(keepends=True)
    # The emitter leaves spaces before wrapping plain scalars. Other scalar styles can contain significant whitespace.
    for token in formatter.scan(formatted):
        if isinstance(token, ScalarToken) and token.style is None:
            for line in range(token.start_mark.line, token.end_mark.line):
                lines[line] = re.sub(r'[ \t]+\n$', '\n', lines[line])
    return ''.join(lines)
