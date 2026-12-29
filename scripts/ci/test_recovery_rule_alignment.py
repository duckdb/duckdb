#!/usr/bin/env python3

# Tests what scripts/parser/inline_grammar.py checks about the recovery rules of the PEG parser: that a grammar rule
# cannot change under a recovery rule that refers to it without the generation failing (recovery.lock), and that the
# names a rule uses in its message, its '# fires:' / '# valid:' statements and the rules that are looked up by name
# are there. The generator finds its files relative to itself, so it is copied into a small tree with a grammar of a
# few rules and run there, as it is run in the repository.

import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
GENERATOR = Path('scripts') / 'parser' / 'inline_grammar.py'

GRAMMAR = '''Statement <- SelectStatement
SelectStatement <- 'SELECT' Expression LimitClause?
LimitClause <- 'LIMIT' NumberLiteral
Expression <- Identifier
Identifier <- [a-z]+
NumberLiteral <- [0-9]+
'''

RECOVERY_RULES = '''# fires: SELECT a LIMIT
# valid: SELECT a LIMIT 1
LimitWithoutCount <- 'LIMIT' @ RecoveryEnd => "LIMIT needs a count"

# fires: SELECT a LIMIT 1 LIMIT 2
# valid: SELECT a LIMIT 1
LimitTwice <- limit:LimitClause @ 'LIMIT' => "{limit} is followed by a second LIMIT"

# fires: SELECT a a
# valid: SELECT a
ExpressionTwice <- 'SELECT' Expression @ RecoveryOperand => "one expression is selected"

RecoveryEnd <- ';' / EndOfInput
RecoveryOperand <- Expression
'''


class RecoveryRuleAlignmentTest(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        grammar_dir = self.root / 'src' / 'parser' / 'peg' / 'grammar'
        self.generated_dir = self.root / 'src' / 'include' / 'duckdb' / 'parser' / 'peg'
        self.cases_file = self.root / 'test' / 'include' / 'recovery_rule_cases.hpp'
        for directory in (
            self.root / GENERATOR.parent,
            grammar_dir / 'statements',
            grammar_dir / 'keywords',
            grammar_dir / 'recovery',
            self.generated_dir,
            self.cases_file.parent,
        ):
            directory.mkdir(parents=True)
        shutil.copy(REPO_ROOT / GENERATOR, self.root / GENERATOR)
        self.grammar_file = grammar_dir / 'statements' / 'common.gram'
        self.rules_file = grammar_dir / 'recovery' / 'rules.gram'
        self.lock_file = grammar_dir / 'recovery' / 'recovery.lock'
        self.grammar_file.write_text(GRAMMAR)
        self.rules_file.write_text(RECOVERY_RULES)

    def generate(self, *arguments):
        result = subprocess.run(
            [sys.executable, str(self.root / GENERATOR)] + list(arguments),
            cwd=self.root,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
        )
        return result.returncode, result.stdout

    def assert_generates(self, *arguments):
        returncode, output = self.generate(*arguments)
        self.assertEqual(returncode, 0, output)

    def assert_fails(self, *expected, arguments=()):
        returncode, output = self.generate(*arguments)
        self.assertNotEqual(returncode, 0, output)
        for text in expected:
            self.assertIn(text, output)
        return output

    def replace(self, path, old, new):
        contents = path.read_text()
        self.assertIn(old, contents)
        path.write_text(contents.replace(old, new))

    def generated(self):
        files = [self.lock_file, self.cases_file, self.generated_dir / 'inlined_recovery_grammar.hpp']
        return [path.read_text() for path in files]

    def test_generation_writes_the_lock_and_is_idempotent(self):
        self.assert_generates()
        lock = self.lock_file.read_text()
        self.assertRegex(lock, r'(?m)^LimitTwice: LimitClause=[0-9a-f]{10}$')
        self.assertRegex(lock, r'(?m)^ExpressionTwice: Expression=[0-9a-f]{10}$')
        # a rule that only has literals refers to no rule of the grammar
        self.assertRegex(lock, r'(?m)^LimitWithoutCount: -$')
        # the reverse index: who refers to a grammar rule
        self.assertRegex(lock, r'(?m)^LimitClause \(1\): LimitTwice$')
        first = self.generated()
        self.assert_generates()
        self.assertEqual(first, self.generated())

    def test_a_changed_grammar_rule_fails_until_the_recovery_rule_is_restamped(self):
        self.assert_generates()
        self.replace(self.grammar_file, "LimitClause <- 'LIMIT' NumberLiteral", "LimitClause <- 'LIMIT' Expression")
        output = self.assert_fails(
            'Error: the grammar changed under recovery rules',
            'LimitClause changed, check: LimitTwice',
            'inline_grammar.py --restamp-recovery LimitTwice ',
        )
        # only the rules that refer to the changed rule are named
        self.assertNotIn('ExpressionTwice', output)
        self.assertNotIn('LimitWithoutCount', output)
        # it keeps failing: the stamp is only replaced on request
        self.assert_fails('LimitClause changed, check: LimitTwice')
        self.assert_generates('--restamp-recovery', 'LimitTwice')
        self.assert_generates()

    def test_spacing_and_comments_are_no_change(self):
        self.assert_generates()
        self.replace(
            self.grammar_file,
            "LimitClause <- 'LIMIT' NumberLiteral",
            "# the number of rows\nLimitClause   <-   'LIMIT'     NumberLiteral # a count",
        )
        self.replace(self.grammar_file, 'Statement <- SelectStatement', 'Statement <- (\n    SelectStatement\n)')
        self.assert_generates()

    def test_a_rule_reached_through_a_helper_rule_is_referenced(self):
        self.assert_generates()
        self.replace(self.grammar_file, 'Expression <- Identifier', 'Expression <- Identifier / NumberLiteral')
        self.assert_fails('Expression changed, check: ExpressionTwice')

    def test_restamping_one_rule_leaves_the_others_stale(self):
        self.replace(
            self.rules_file,
            'RecoveryEnd <-',
            '# fires: SELECT LIMIT\n# valid: SELECT a LIMIT 1\n'
            'LimitWithoutExpression <- \'SELECT\' @ LimitClause => "nothing is selected"\n\nRecoveryEnd <-',
        )
        self.assert_generates()
        self.replace(self.grammar_file, "LimitClause <- 'LIMIT' NumberLiteral", "LimitClause <- 'LIMIT' Expression")
        self.assert_fails('LimitClause changed, check: LimitTwice LimitWithoutExpression')
        output = self.assert_fails(
            'LimitClause changed, check: LimitWithoutExpression', arguments=('--restamp-recovery', 'LimitTwice')
        )
        self.assertNotIn('LimitTwice', output.replace('--restamp-recovery LimitTwice', ''))
        # without a name every rule is restamped
        self.assert_generates('--restamp-recovery')
        self.assert_generates()
        self.assert_fails('there is no recovery rule Nothing', arguments=('--restamp-recovery', 'Nothing'))

    def test_a_new_reference_is_stamped_and_a_dropped_one_forgotten(self):
        self.assert_generates()
        self.replace(self.rules_file, "@ 'LIMIT' =>", "@ 'LIMIT' NumberLiteral =>")
        self.assert_generates()
        self.assertRegex(
            self.lock_file.read_text(), r'(?m)^LimitTwice: LimitClause=[0-9a-f]{10} NumberLiteral=[0-9a-f]{10}$'
        )
        self.replace(self.rules_file, "@ 'LIMIT' NumberLiteral =>", "@ 'LIMIT' =>")
        self.assert_generates()
        self.assertRegex(self.lock_file.read_text(), r'(?m)^LimitTwice: LimitClause=[0-9a-f]{10}$')

    def test_depends_names_a_rule_the_pattern_does_not_refer_to(self):
        self.replace(
            self.rules_file, '# fires: SELECT a LIMIT\n', '# depends: SelectStatement\n# fires: SELECT a LIMIT\n'
        )
        self.assert_generates()
        self.assertRegex(self.lock_file.read_text(), r'(?m)^LimitWithoutCount: SelectStatement=[0-9a-f]{10}$')
        self.replace(self.grammar_file, 'Expression LimitClause?', 'Expression+ LimitClause?')
        self.assert_fails('SelectStatement changed, check: LimitWithoutCount')
        self.replace(self.rules_file, '# depends: SelectStatement', '# depends: NoSuchRule')
        self.assert_fails("'# depends: NoSuchRule' names no rule of the grammar")

    def test_a_renamed_grammar_rule_is_an_undefined_reference(self):
        self.assert_generates()
        self.replace(self.grammar_file, 'LimitClause', 'LimitCount')
        self.assert_fails('LimitTwice references undefined rule LimitClause')

    def test_a_renamed_rule_that_is_looked_up_by_name_fails(self):
        self.replace(self.grammar_file, 'Expression', 'Operand')
        self.replace(self.rules_file, 'Expression', 'Operand')
        self.assert_fails("Error: the grammar has no rule 'Expression'", 'SPECIAL_RULES', 'INLINED_EXPRESSION_RULE')

    def test_names_of_elements_are_checked(self):
        rule = 'LimitTwice <- limit:LimitClause @ \'LIMIT\' => "{limit} is followed by a second LIMIT"'
        cases = {
            # a name the pattern does not bind
            rule.replace('{limit}', '{count}'): '{count} names no element of the pattern',
            # a name that is bound and not used
            rule.replace('{limit}', 'this'): 'the name limit is bound in the pattern and used neither',
            # a name that is bound twice
            rule.replace("@ 'LIMIT'", "@ limit:'LIMIT'"): 'the name limit is bound twice',
            # an element by its position
            rule.replace('{limit}', '{1}'): 'and not by its position',
            # a name in front of something that is no element
            rule.replace("@ 'LIMIT'", "@ ('LIMIT' second:NumberLiteral)").replace(
                '{limit}', '{limit} {second}'
            ): 'second: is not in front of an element of the pattern',
        }
        for changed, message in cases.items():
            with self.subTest(changed):
                self.rules_file.write_text(RECOVERY_RULES.replace(rule, changed))
                self.assert_fails(message)

    def test_every_rule_states_what_it_fires_on_and_the_valid_form(self):
        self.replace(self.rules_file, '# fires: SELECT a LIMIT\n', '')
        self.assert_fails("recovery rule LimitWithoutCount needs a line '# fires:")
        self.rules_file.write_text(RECOVERY_RULES.replace('# valid: SELECT a\n', ''))
        self.assert_fails("recovery rule ExpressionTwice needs a line '# valid:")
        self.rules_file.write_text(RECOVERY_RULES.replace('# valid: SELECT a\n', '# valid: none\n'))
        self.assert_fails('none (reason)')
        self.rules_file.write_text(RECOVERY_RULES.replace('# valid: SELECT a\n', '# valid: none (no such form)\n'))
        self.assert_generates()
        cases = self.cases_file.read_text()
        self.assertIn('{"ExpressionTwice", RecoveryRuleCaseKind::NO_VALID_FORM, "no such form"}', cases)
        self.assertIn('{"LimitTwice", RecoveryRuleCaseKind::FIRES, "SELECT a LIMIT 1 LIMIT 2"}', cases)
        self.assertIn('{"LimitTwice", RecoveryRuleCaseKind::VALID, "SELECT a LIMIT 1"}', cases)
        # a directive stands directly above its rule
        self.rules_file.write_text(RECOVERY_RULES.replace('# valid: SELECT a\n', '# valid: SELECT a\n\n'))
        self.assert_fails("'# fires:' has to stand directly above the recovery rule it is about")

    def test_a_statement_that_parses_and_that_the_rule_matches_in_is_listed_with_a_reason(self):
        above = '# valid: SELECT a\n'
        self.replace(
            self.rules_file, above, above + '# overlaps: SELECT a b -- an alias\n# overlaps: * -- everywhere\n'
        )
        self.assert_generates()
        cases = self.cases_file.read_text()
        self.assertIn('{"ExpressionTwice", RecoveryRuleCaseKind::OVERLAPS, "SELECT a b"}', cases)
        self.assertIn('{"ExpressionTwice", RecoveryRuleCaseKind::OVERLAPS_ANY, "everywhere"}', cases)
        for lines, message in (
            ('# overlaps: SELECT a b\n', "write '# overlaps: <statement> -- <reason>'"),
            ('# overlaps: SELECT a b -- pending:\n', "write '# overlaps: <statement> -- <reason>'"),
            ('# overlaps: * -- everywhere\n', "has '# overlaps: *' and no statement"),
            ('# overlaps: SELECT a b -- an alias\n# overlaps: SELECT a b -- again\n', 'twice'),
        ):
            with self.subTest(lines=lines):
                self.rules_file.write_text(RECOVERY_RULES.replace(above, above + lines))
                self.assert_fails(message)

    def test_pending_overlaps_are_refused_unless_they_are_allowed(self):
        above = '# valid: SELECT a\n'
        self.replace(self.rules_file, above, above + '# overlaps: SELECT a b -- pending: tell the alias apart\n')
        self.assert_fails('ExpressionTwice (rules.gram:12): 1', '--allow-pending-overlaps')
        self.assert_generates('--allow-pending-overlaps')
        self.replace(self.rules_file, 'pending: tell the alias apart', 'the alias is what the message is about')
        self.assert_generates()

    def test_what_follows_the_replaced_part_of_a_span_is_marked(self):
        rule = 'LimitTwice <- limit:LimitClause @ \'LIMIT\' => "{limit} is followed by a second LIMIT"'
        marked = 'LimitTwice <- LimitClause @ \'LIMIT\' & NumberLiteral => "a second LIMIT" -> ""'
        self.replace(self.rules_file, rule, marked)
        self.assert_generates()
        header = (self.generated_dir / 'inlined_recovery_grammar.hpp').read_text()
        # the span starts at the second element and a replacement ends in front of the third
        self.assertIn('{"LimitTwice", false, false, false, 1, 2, ', header)
        self.assertIn('{"LimitWithoutCount", false, false, true, 1, 2, ', header)
        cases = {
            # & in the context
            marked.replace("LimitClause @ 'LIMIT' &", "LimitClause & @ 'LIMIT'"): '& stands in the offending span',
            marked.replace('& NumberLiteral', '& NumberLiteral & RecoveryEnd'): 'the pattern has & twice',
            marked.replace("@ 'LIMIT' &", "@ & 'LIMIT'"): '& follows the part of the offending span that is replaced',
            marked.replace('& NumberLiteral', '&'): '& is followed by nothing',
            marked.replace(' -> ""', ''): 'the rule has no replacement',
            marked.replace("'LIMIT' & NumberLiteral", "('LIMIT' & NumberLiteral)"): 'not inside parentheses',
        }
        for changed, message in cases.items():
            with self.subTest(changed):
                self.rules_file.write_text(RECOVERY_RULES.replace(rule, changed))
                self.assert_fails(message)

    def test_a_pattern_that_starts_with_a_helper_rule_starts_with_its_literals(self):
        rules = (
            '# fires: SELECT a ; LIMIT\n# valid: SELECT a\n'
            'LimitAfterSeparator <- RecoverySeparator @ \'LIMIT\' => "LIMIT belongs to the statement in front of it"\n\n'
            '# fires: SELECT a , 1 LIMIT\n# valid: SELECT a\n'
            'LimitAfterBreak <- RecoveryBreak @ \'LIMIT\' => "LIMIT belongs to the statement in front of it"\n\n'
            '# fires: SELECT a ; a\n# valid: SELECT a\n'
            'OperandAfterEnd <- RecoveryEnd @ RecoveryOperand => "one expression is selected"\n\n'
            # (a helper rule can be defined behind the rule that starts with it, and refers to those in front of it)
            'RecoverySeparator <- \';\' / \',\'\n'
            'RecoveryBreak <- RecoverySeparator NumberLiteral? / \'LIMIT\' \';\'\n'
        )
        self.rules_file.write_text(rules + RECOVERY_RULES)
        self.assert_generates()
        header = (self.generated_dir / 'inlined_recovery_grammar.hpp').read_text()
        row = r'\{"%s", false, false, false, 1, 2, \{\d+, 2\}, \{\d+, \d+\}, \{\d+, %d\}, '
        # the literals the helper rule starts with, and those of a helper rule it starts with in turn
        self.assertRegex(header, row % ('LimitAfterSeparator', 2))
        self.assertRegex(header, row % ('LimitAfterBreak', 3))
        # a helper rule with an alternative that starts with no literal, and a rule of the grammar, which a grammar
        # extension can replace, give none: the rule is tried at every token
        self.assertRegex(header, row % ('OperandAfterEnd', 0))
        self.assertRegex(header, row % ('LimitTwice', 0))

    def test_a_pattern_of_literals_that_a_grammar_rule_has_is_flagged(self):
        rule = (
            '# fires: SELECT a LIMIT LIMIT\n# valid: SELECT a LIMIT 1\n'
            'LimitSelect <- @ (\'select\' / \'LIMIT\') => "no LIMIT here"\n\n'
        )
        self.rules_file.write_text(rule + RECOVERY_RULES)
        self.assert_fails("LimitSelect matches 'SELECT' and nothing else, and the grammar rule SelectStatement")
        # the rule says so itself, a literal of the pattern is no literal of the grammar, or the rule has more than
        # literals: nothing to flag
        for old, new in (
            (
                '# valid: SELECT a LIMIT 1\nLimitSelect',
                '# valid: SELECT a LIMIT 1\n# overlaps: SELECT a -- x\nLimitSelect',
            ),
            ("('select' / 'LIMIT')", "('OFFSET' / 'FETCH')"),
            ("('select' / 'LIMIT')", "('select' / 'LIMIT') Expression"),
            ("<- @ ('select' / 'LIMIT')", "<- ^ @ ('select' / 'LIMIT')"),
        ):
            with self.subTest(new=new):
                self.rules_file.write_text((rule + RECOVERY_RULES).replace(old, new))
                self.assert_generates()


if __name__ == '__main__':
    unittest.main()
