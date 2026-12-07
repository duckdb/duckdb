from io import StringIO
import re

from ruamel.yaml import YAML
from ruamel.yaml.tokens import ScalarToken


def format_yaml(source):
    formatter = YAML()
    formatter.indent(mapping=2, sequence=4, offset=2)
    formatter.width = 120
    formatter.preserve_quotes = True
    documents = list(formatter.load_all(source))
    if not documents:
        return source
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
