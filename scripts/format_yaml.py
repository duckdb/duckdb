from io import StringIO
import re

from ruamel.yaml import YAML
from ruamel.yaml.scalarstring import LiteralScalarString
from ruamel.yaml.tokens import ScalarToken


def restore_api_references(source, formatted):
    from markdown_it import MarkdownIt
    from markdown_it.rules_inline import backtick

    names = set(re.findall(r'\[\[([A-Za-z_][A-Za-z0-9_]*)\]\]', source))
    if not names:
        return formatted

    code_spans = []
    inline_source = None

    def track_code_span(state, silent):
        start = state.pos
        matched = backtick(state, silent)
        # An unmatched delimiter consumes only backticks.
        # Lookahead covers image labels without using offsets from their separately parsed content.
        if matched and state.src is inline_source and state.src[start : state.pos].strip('`'):
            code_spans.append((start, state.pos))
        return matched

    markdown = MarkdownIt('commonmark')
    markdown.inline.ruler.at('backticks', track_code_span)
    # Markdown line maps count LF, not Unicode line separators.
    lines = formatted.split('\n')
    protected = set()
    offset = 0
    line_offsets = []
    for line in lines:
        line_offsets.append(offset)
        offset += len(line) + 1
    line_offsets.append(len(formatted))

    # Code must remain literal, including any backslashes.
    env = {}
    for token in markdown.parse(formatted, env):
        if token.type in ('fence', 'code_block'):
            protected.update(range(line_offsets[token.map[0]], line_offsets[token.map[1]]))
        elif token.type == 'inline':
            inline_source = token.content
            code_spans.clear()
            markdown.inline.parse(inline_source, markdown, env, [])
            if not code_spans:
                continue
            # Inline content omits list and blockquote prefixes. Map its spans back to the formatted lines.
            content_offset = 0
            for index, content_line in enumerate(inline_source.split('\n'), token.map[0]):
                offset = line_offsets[index] + lines[index].index(content_line)
                for begin, end in code_spans:
                    begin = max(begin, content_offset) - content_offset
                    end = min(end - content_offset, len(content_line))
                    protected.update(range(offset + begin, offset + end))
                content_offset += len(content_line) + 1

    pattern = re.compile(r'\\?\[\\?\[(' + '|'.join(names) + r')\\?\]\\?\]')
    return pattern.sub(
        lambda match: match.group() if match.start() in protected else '[[' + match.group(1) + ']]', formatted
    )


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
