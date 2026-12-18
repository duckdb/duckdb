# DuckDB PEG Parser Grammar

This document describes the PEG (Parsing Expression Grammar) system that DuckDB uses to parse SQL, including the grammar syntax, build process, and transformer code generation.

## Grammar Syntax

Grammar rules are defined in `.gram` files located in `src/parser/peg/grammar/statements/`. Each file typically corresponds to one SQL statement type (e.g., `select.gram`, `insert.gram`, `alter.gram`). Shared rules and macros live in `common.gram`.

### Rule Definitions

Rules are defined with the `<-` operator:

```
RuleName <- RuleDefinition
```

### Literals

Keywords and operators are matched with single-quoted strings:

```
'CREATE'  'TABLE'  'SELECT'  ','  '('  ')'
```

Matching is case-insensitive by default for keyword literals.

### Choices (Ordered Alternatives)

The `/` operator tries alternatives left-to-right. The first successful match wins (PEG semantics — no ambiguity):

```
DistinctOrAll <- DistinctKeyword / AllKeyword
LiteralExpression <- StringLiteral / NumberLiteral / ConstantLiteral
```

**Important**: Because PEG uses ordered choice, more specific alternatives must come before general ones. For example, compound interval types like `YEAR TO MONTH` must precede the simple `YEAR` keyword, otherwise the parser greedily consumes `YEAR` and fails on `TO MONTH`.

### Sequences

Elements listed one after another form a sequence — all must match in order:

```
CastExpression <- CastOrTryCast Parens(CastArguments)
ShowTables <- ShowOrDescribe 'TABLES' 'FROM' QualifiedName
```

### Optional (`?`)

The `?` operator makes an element optional (zero or one):

```
CreateStatement <- 'CREATE' OrReplace? Temporary? CreateStatementVariation
SelectClause <- 'SELECT' DistinctClause? TargetList?
```

### Repeat (`*` and `+`)

- `*` — zero or more occurrences
- `+` — one or more occurrences

```
IsExpression <- IsDistinctFromExpression IsTest*
SearchedCaseExpression <- 'CASE' CaseWhenThen+ CaseElse? 'END'
```

### Grouping with Parentheses

Parentheses group sub-expressions without creating a named rule:

```
Interval <- (YearKeyword 'TO' MonthKeyword) /
    (DayKeyword 'TO' HourKeyword) /
    YearKeyword /
    MonthKeyword
```

### Parameterized Rules (Macros)

Rules can accept parameters, acting as reusable templates. Two built-in macros are defined in `common.gram`:

```
List(D) <- D (',' D)* ','?
Parens(D) <- '(' D ')'
```

Usage:

```
Parens(List(Expression))                        -- (expr, expr, ...)
Parens(DistinctOrAll? List(FunctionArgument)?)   -- Nesting allowed
List(BaseTableName)                              -- table1, table2, ...
```

### Negative Lookahead (`!`)

The `!` operator asserts that a pattern does NOT match at the current position (without consuming input):

```
PlainIdentifier <- !ReservedKeyword <[a-z_]i[a-z0-9_]i*>
```

**Note**: Negative lookahead is parsed but currently ignored by the matcher (see the `FIXME` in `peg_parser.cpp`).
Restrict which keywords a rule accepts through the keyword lists and identifier matchers instead.

### Special Tokens

Some rules are handled by dedicated matchers rather than by grammar expansion. These are registered as terminal rule
overrides in `compiled_grammar.cpp` (between the `GENERATED RULE OVERRIDES` markers) and configured in the
`matcher_rule_overrides` section of `scripts/parser/grammar_types.yml`. They include:

- `Identifier` / `ReservedIdentifier` — generic identifier matching
- `CatalogName`, `SchemaName`, `TableName`, `ColumnName`, `IndexName`, `SequenceName`, `TableFunctionName`,
  `TypeName`, `PragmaName`, `SettingName`, `CopyOptionName` and their `Reserved*` variants — context-aware identifiers
- `ReservedKeyword` — any reserved keyword
- `StringLiteral` — single-quoted string literals
- `NumberLiteral` — numeric literals
- `OperatorLiteral` — operator symbols
- `EndOfInput` — end of the statement

### Comments

Lines starting with `#` are comments:

```
# Expression precedence levels
# LEVEL 1 (Lowest)
Expression <- LogicalOrExpression
```

### Keywords

Keywords are defined in list files under `src/parser/peg/grammar/keywords/`:

| File | Description |
|------|-------------|
| `reserved_keyword.list` | Cannot be used as identifiers (e.g., `SELECT`, `FROM`) |
| `unreserved_keyword.list` | Can be used as identifiers (e.g., `ABORT`, `ABSOLUTE`) |
| `column_name_keyword.list` | Allowed as column names |
| `func_name_keyword.list` | Allowed as function names |
| `type_name_keyword.list` | Allowed as type names |
| `bare_label_keyword.list` | Allowed as a column alias without `AS` (e.g. `SELECT 1 name`) |

A keyword must appear in exactly one of the category lists; `inline_grammar.py` rejects violations.

`bare_label_keyword.list` is orthogonal to the categories, following Postgres' `bare_label_keyword`: every entry must
also appear in a category list, and only unreserved or column-name keywords listed there can be used as an `AS`-less
alias. Keywords that can follow an expression or type are deliberately left out (interval units such as `DAY`, function
suffixes such as `FILTER` and `OVER`, type suffixes such as `VARYING` and `WITHOUT`, and star modifiers such as
`EXCLUDE`), so `SELECT d + 1 day` is a syntax error rather than a column named `day`. New unreserved keywords should be
added to the list unless they can trail an expression.

### Scalar subqueries in quantified comparisons

`AnyAllSubqueryTail` compares a value with the rows of a subquery. To compare with the elements of a list returned
by a scalar subquery, `AnyAllScalarSubqueryTail` accepts an extra pair of parentheses and the marker `AS SCALAR`.

```sql
SELECT 5 = ANY(SELECT 5);                -- Compare with one row
SELECT 5 = ANY((SELECT [4, 5]) AS SCALAR); -- Compare with two list elements
```

The renderer uses the second form for list-valued subqueries such as `ARRAY(SELECT ...)`. This preserves the
distinction when SQL is parsed again, including in view and macro definitions, exports and `json_deserialize_sql`
output. Older parsers that lack this rule cannot import SQL containing the marker. Binary catalog compatibility
is handled separately.

## Building the Grammar

After modifying `.gram` files, keyword lists, or any of the generator configuration files, regenerate the grammar and
transformer artifacts:

```bash
make parser-grammar
```

This target installs the Python dependencies (PyYAML) into the formatting virtualenv and runs
`scripts/parser/build_grammar.sh`, which performs these steps in order:

1. `scripts/parser/inline_grammar.py --grammar-file` — combines all `.gram` files and keyword lists into
   `inlined_grammar.gram` (useful for debugging).
2. `scripts/parser/inline_grammar.py` — generates `inlined_grammar.hpp` (the grammar embedded as a byte array) and
   `keyword_map.cpp` (keyword lookup tables).
3. `scripts/parser/generate_transformer_trampoline.py --write` — generates the transformer processes, the rule IDs and
   the matcher configuration blocks (see below).
4. `make format-parser-grammar` — formats the generated C++ files.

The transformer generator can also be run directly with `--write` when only the transformer artifacts need
regenerating. Without `--write` it prints what would be generated instead of modifying files.

### Generated Files

| File | Generated by | Description |
|------|--------------|-------------|
| `src/include/duckdb/parser/peg/inlined_grammar.gram` | `inline_grammar.py` | Complete merged grammar (all `.gram` files + keywords) |
| `src/include/duckdb/parser/peg/inlined_grammar.hpp` | `inline_grammar.py` | C++ header: `const unsigned char INLINED_PEG_GRAMMAR[]` |
| `src/include/duckdb/parser/peg/inlined_recovery_grammar.hpp` | `inline_grammar.py` | C++ header: the recovery rules, parsed and checked, as constant tables (`INLINED_RECOVERY_RULES[]`, ...) |
| `src/parser/peg/grammar/recovery/recovery.lock` | `inline_grammar.py` | The grammar rules each recovery rule refers to, with the fingerprints they were checked against, and the reverse index (see "Changing the grammar") |
| `test/include/recovery_rule_cases.hpp` | `inline_grammar.py` | The `# fires:` / `# valid:` / `# overlaps:` statements of the recovery rules, for `test/api/test_grammar_extension.cpp` and `test/api/test_recovery_rule_overlap.cpp` |
| `src/parser/peg/keyword_map.cpp` | `inline_grammar.py` | C++ keyword category lookup maps |
| `src/parser/peg/transformer/transform_generated_trampoline.cpp` | `generate_transformer_trampoline.py` | `Initialize*`/`Finalize*` transform processes and the frame-ops registration table |
| `src/include/duckdb/parser/peg/transformer/peg_transformer.hpp` | `generate_transformer_trampoline.py` | Declarations between the `GENERATED TRANSFORM RESULT TYPES` and `GENERATED TRAMPOLINE RULES` markers |
| `src/include/duckdb/parser/peg/peg_rule_id.hpp`, `src/parser/peg/peg_rule_id.cpp` | `generate_transformer_trampoline.py` | `PEGRuleId` enum with one constant per built-in rule, plus name lookups |
| `src/parser/peg/compiled_grammar.cpp` | `generate_transformer_trampoline.py` | Terminal rule overrides between the `GENERATED RULE OVERRIDES` markers |
| `src/parser/peg/matcher_factory.cpp` | `generate_transformer_trampoline.py` | Packrat-memoized rule list between the `GENERATED PACKRAT MEMOIZED RULES` markers |
| `src/parser/peg/transformer/peg_transformer_factory.cpp` | `generate_transformer_trampoline.py` | Collapsible and expression-depth rule lists between the `GENERATED COLLAPSIBLE RULES` and `GENERATED EXPRESSION DEPTH RULES` markers |

**Do not edit generated files or generated blocks manually** — they will be overwritten by the build script. Files that
are only partially generated contain `START GENERATED ... ` / `END GENERATED ...` marker comments around the
generated block; code outside the markers is hand-written.

## Implementing Transformer Rules

Each grammar rule that produces a value needs a transformer that converts its parse result into a DuckDB AST node
(`SQLStatement`, `QueryNode`, `ParsedExpression`, etc.) or an intermediate helper type.

Most of the parse-result plumbing is generated. For a grammar rule `Foo`, there are up to two pieces:

| Function | Written by | Purpose |
|----------|------------|---------|
| `InitializeFooTrampoline` / `FinalizeFooTrampoline` | generated | A two-phase transform process on the explicit transform stack: `Initialize` schedules the children, `Finalize` calls the typed body with their results and boxes the return value |
| `TransformFoo(transformer, typed children...)` | hand-written | The semantic body: builds the AST node from already-transformed children |

Rules that consist only of literals, or choice rules whose alternatives all return the same type, are generated end-to-end and need no hand-written body.

Generated transformer code refers to child rules by `PEGRuleId` rather than by name. Rules that grammar extensions
add at runtime receive IDs past `PEGRuleId::BUILTIN_COUNT` in the compiled grammar that defines them.

### Generator Configuration

`scripts/parser/grammar_types.yml` drives `generate_transformer_trampoline.py`:

- Type categories map grammar rules to their C++ return type (`unique_ptr<SQLStatement>`, `QualifiedName`, ...).
  Every rule that is referenced as a child of a generated rule must have a type here.
- `overrides` lists rules with a unique return type.
- `excluded_rules` lists syntax-only rules that are skipped when generating processes.
- `matcher_rule_overrides` lists the special tokens handled by dedicated matchers (see above).
- `packrat_memoized_rules`, `collapsible_rules`, `expression_depth_nesting_rules` and `expression_depth_chain_rules`
  configure the matcher and transformer: which rules are memoized, which transforms return their operand unchanged
  when the rest of the rule matched nothing, and which rules count towards `max_expression_depth`. A choice whose
  generated transform hands back the transformed alternative unchanged is collapsible without being listed.

`scripts/parser/transformer_trampoline.yml` drives the per-rule process generation. Rules not listed there get a
generated process. Listed rules are either `excluded`, `forward` (delegate to a single child), or `manual` /
`manual_finalize` with hand-written `init` / `finalize` functions.

### Adding or Changing a Rule

1. Add or edit the rule in the relevant `.gram` file.
2. Add the rule's return type to `grammar_types.yml` (or `excluded_rules` if it is syntax only).
3. Run `make parser-grammar`. The generator prints the remaining manual steps, including the exact signature of any
   typed body that still needs to be hand-written.
4. Implement the body in the matching `transform_*.cpp` file (e.g. rules from `describe.gram` go in
   `transform_describe.cpp`), then run `make parser-grammar` again so the declarations pick it up.

Generated transformer code refers to child rules by `PEGRuleId` rather than by name. Rules that grammar extensions
add at runtime receive IDs past `PEGRuleId::BUILTIN_COUNT` in the compiled grammar that defines them.

### Transformer Implementation Pattern

The hand-written body receives already-transformed children in grammar order; literal tokens are skipped. For
`ShowTables <- ShowOrDescribe 'TABLES' 'FROM' QualifiedName`:

```cpp
unique_ptr<QueryNode> PEGTransformerFactory::TransformShowTables(PEGTransformer &transformer,
                                                                 const ShowType &show_or_describe,
                                                                 const QualifiedName &qualified_name) {
	auto showref = make_uniq<ShowRef>();
	showref->show_type = ShowType::SHOW_FROM;
	showref->SetSchemaName(qualified_name.Name());
	// ... build and return the AST node
}
```

The generated process that calls it looks like this (in `transform_generated_trampoline.cpp`):

```cpp
void PEGTransformerFactory::InitializeShowTablesTrampoline(PEGTransformer &transformer,
                                                           GeneratedTransformProcess &process) {
	auto &list_pr = process.parse_result.Cast<ListParseResult>();
	process.ReserveChildSlots(2);
	process.PushChild({transformer.GetRule(PEGRuleId::QualifiedName), list_pr.GetChild(3)}, 1);
	process.PushChild({transformer.GetRule(PEGRuleId::ShowOrDescribe), list_pr.GetChild(0)}, 0);
}

arena_ptr<TransformResultValue>
PEGTransformerFactory::FinalizeShowTablesTrampoline(PEGTransformer &transformer, GeneratedTransformProcess &process) {
	auto show_or_describe = process.TakeResult<ShowType>(0);
	auto qualified_name = process.TakeResult<QualifiedName>(1);
	auto result = TransformShowTables(transformer, show_or_describe, qualified_name);
	return transformer.MakeResult<unique_ptr<QueryNode>>(std::move(result));
}
```

Optional children arrive as `optional<T>` (or `unique_ptr<T>` that may be null) and repeated children as `vector<T>`.
Only the few rules that the generator cannot handle (listed under `excluded_rules`, or `manual` in the trampoline
config) still unpack the parse result by hand, using the types below.

### Parse Result Types

| Grammar Construct | Parse Result Type | Access Pattern |
|-------------------|-------------------|----------------|
| Sequence (`A B C`) | `ListParseResult` | `list_pr.Child<T>(index)`, `list_pr.GetChild(index)`, `GetChildren()` |
| Choice (`A / B`) | `ChoiceParseResult` | `choice_pr.GetResult()` (the matched alternative) |
| Optional (`A?`) | `OptionalParseResult` | `opt_pr.HasResult()`, `opt_pr.GetResult()` |
| Repeat (`A+` / `A*`) | `RepeatParseResult` | `repeat_pr.GetChildren()` |
| Identifier | `IdentifierParseResult` | `.identifier` (`Identifier`) |
| String literal | `StringLiteralParseResult` | `.result` (string), `.ToExpression()` (ParsedExpression) |
| Number literal | `NumberParseResult` | `.number` (string) |
| Keyword | `KeywordParseResult` | `.keyword` (string) |
| Operator | `OperatorParseResult` | `.operator_token` (string) |
| End of input | `EndOfInputParseResult` | — |

`PEGTransformerFactory::ExtractParseResultsFromList` and `ExtractResultFromParens` unwrap the `List(D)` and
`Parens(D)` macros when working with raw parse results.

### Registration

All transforms are registered through one table: `GeneratedTransformFrameOps()` in `transform_generated_trampoline.cpp`
maps every rule name to its `Initialize*`/`Finalize*` pair, and the `PEGTransformerFactory` constructor in
`peg_transformer_factory.cpp` walks that table, attaching the process to each rule together with its collapsible and
expression-depth configuration.

Rules whose process cannot be generated (`PivotStatement`, `TableRef`, `WithClause`, ...) are listed as `manual` or
`manual_finalize` in `transformer_trampoline.yml` with the names of their hand-written `init` / `finalize` functions.
Those functions live in the matching `transform_*.cpp` file and appear in the same table, so there is no separate
registration step for them.

## Recovery Rules

A recovery rule describes a mistake the grammar knows about and the message to give for it. Recovery rules live in
`src/parser/peg/grammar/recovery/*.gram`, one per line, grouped by theme (`clause_order.gram`, `joins.gram`,
`dml.gram`, `ddl.gram`, `statements.gram`, ...):

```
[fallback] Name <- [^] [context @] offending span [& what follows] => "message" [-> "replacement" | ->* "replacement" ...]
Name <- pattern
```

```
OuterJoinWithoutSide <- 'FROM' InnerTableRef JoinClause* @ 'OUTER' 'JOIN' => "OUTER JOIN needs a side: LEFT JOIN, RIGHT JOIN or FULL JOIN"
CaseElsif <- 'THEN' Expression @ keyword:('ELSIF' / 'ELSEIF' / 'ELIF') => "CASE has no {keyword}: a further branch is written WHEN condition THEN result"
CteWithoutStatement <- ^ WithClause @ RecoveryEnd => "a WITH clause must be followed by the statement that uses it, e.g. SELECT ... FROM cte_name"
```

Above every rule stand a statement it gives its message for and the valid way to write the same thing (see
"Changing the grammar" below):

```
# fires: SELECT * FROM t1 OUTER JOIN t2 ON t1.a = t2.a
# valid: SELECT * FROM t1 LEFT OUTER JOIN t2 ON t1.a = t2.a
OuterJoinWithoutSide <- 'FROM' InnerTableRef JoinClause* @ 'OUTER' 'JOIN' => "OUTER JOIN needs a side: LEFT JOIN, RIGHT JOIN or FULL JOIN"
```

- The pattern is an ordinary PEG expression and can reference any rule of the grammar.
- The part after `@` is the span the error points at. The part before it is context that has to precede the span.
  Without `@` the whole pattern is the span.
- `^` at the start of the pattern anchors it to the start of the statement. Such a rule recognises a statement by
  how it begins and applies wherever the parser failed later (`^ 'DROP' @ 'COLUMN'`).
- The elements of the pattern are the literals, rule references and expressions in parentheses that follow one
  another at the top level, each with its `?`, `*` or `+`. They are matched one after the other. A context or a span
  with a choice at the top level is one element: put the choice in parentheses.
- `name:Element` binds a name to an element (`column:Identifier`, `keyword:('ELSIF' / 'ELSEIF' / 'ELIF')`, without
  spaces around the colon), and `{name}` in the message is replaced by the text that the element matched. A message
  only repeats a keyword or one name that way: an expression or a statement of the user is not quoted in a message,
  it would be shown without the rest of what it belongs to. The name starts in
  lower case. A name that is used and not bound, bound and not used, or bound twice is an error, and so is `{1}`:
  elements are not referred to by position, so a pattern can be edited without renumbering its message. Any other
  brace is text.
- The message is a double-quoted text without escapes, so it cannot contain a double quote.
- A line without `=> "message"` is a helper rule: recovery rules can reference it, and it is never part of the
  grammar that statements are parsed with (see `helpers.gram`).
- A rule prefixed with `fallback` only applies when neither a regular recovery rule nor a generic repair does (see
  `fallback.gram`). Use it for general patterns that would otherwise hide a more specific hint.

### What to write: replacements

The message of a rule says what is wrong. What to write instead is declared separately, as a replacement of the
matched text, and is never part of the message (`make parser-grammar` rejects a message that contains the text of
one of its replacements):

```
LimitOffsetComma <- 'LIMIT' @ offset:NumberLiteral ',' count:NumberLiteral => "LIMIT offset, count is not supported: the offset follows the count, after OFFSET" ->* "LIMIT {count} OFFSET {offset}"
SortDescending <- 'ORDER' 'BY' (OrderByExpression ',')* Expression @ 'DSC' => "DSC is not a sort direction" -> "DESC"
NotNullAsOneWord <- 'TABLE' IfNotExists? QualifiedName '(' (ColumnDefinition ',')* Identifier Type @ 'NOTNULL' & (',' / ')') => "NOTNULL is not a column constraint: it is written as two words" -> "NOT NULL"
```

- `-> "text"` replaces the offending span, `->* "text"` the whole match (context and span). An empty text removes
  what it replaces.
- `&` in the span ends the part that `->` replaces: `@ 'NOTNULL' & (',' / ')')` replaces `NOTNULL` and requires
  that a comma or a closing parenthesis follows it. What stands behind `&` is part of the span - the parser may have
  failed there, and the rule does not match without it - but it is neither replaced nor underlined. Use it for
  what tells the mistake from valid syntax and has to stay as it is. `&` needs a replacement, stands between two
  elements of the span and not inside parentheses, and `->*` replaces the match up to it.
- `|` separates alternatives, for mistakes where the user has to choose; each is checked on its own. No rule has
  alternatives at present: where the user has to choose, the rules describe the choice and suggest nothing.
- A replacement must be the one thing that was meant wherever the pattern matches. A rule that would drop or change
  something the user wrote (a table name, a condition, an option), or that fits only some of the statements its
  pattern matches (one column where a list may stand), is descriptive, or its pattern is narrowed until the
  replacement is right for every match.
- `{name}` works as in the message. A replacement is built from the user's own text: a rule that can only give a
  schematic example (`use CASE WHEN condition THEN result`) has no replacement and is descriptive. So is a rule whose fix is
  not an edit of the matched text: `SELECT TOP n` needs a `LIMIT` at the end of the query the `TOP` is in, which the
  match does not cover, and the rule only says so.

The replacement becomes an edit of the statement. Before the hint is worded, the edited statement is parsed with
the grammar of the connection (tokenizer, grammar with its extensions, transformer). Only if it parses is the
replacement shown, as `message, write <replacement>` (`remove <text>` for a deletion, further alternatives as
`(or write <replacement>)`), so the text that is shown and the text that was checked cannot differ. If it does not
parse - the statement has a second error, or the user's text does not fit the replacement - the message is shown on
its own, with `suggestion_suppressed` in the extra info of the error, in every build type: a replacement may not
fit one particular statement. A replacement that fails to parse where it was meant to apply is a bug of the rule;
the test that runs the cases of all rules (`test/api/test_grammar_extension.cpp`) asserts that none is suppressed
that way.

Edits are positioned by the tokens of the statement and not by its text: inserted text follows the token in front of
it, so a comment behind that token stays behind the insertion, and text added at the end of the statement comes
before a trailing `-- comment` instead of inside it. A space is added where an edit would join two words or start a
comment (`--`, `/*`). As a last check the suggested statement is tokenized again and has to consist of the tokens of
the original statement with the tokens of the edit in place; otherwise it is not suggested.

The generic repairs go through the same gate: `Did you mean "X"?`, `Missing "X"`, `Unexpected "X"`, a moved
clause, split and joined words are edits of the statement, and each is only worded as a repair if the edited
statement parses. A repair that is found and does not parse leaves nothing in the message: the tokens the grammar
expects are listed instead, if they are few.

The statements that parsed are attached to the error for tools and agents:

| Extra info key | Value |
|---|---|
| `suggested_statements` | JSON array of statement texts: the failing statement, repaired; one entry per alternative, in the order the hint names them; absent if the hint only describes the error |
| `failing_statement_offset`, `failing_statement_length` | the byte range of the failing statement in the query text, from its first token up to its semicolon or the end of the text (a comment behind its last token is part of it); present whenever `suggested_statements` is |
| `suggestion_verified` | `parse`: each suggested statement was parsed before it was shown |
| `suggestion_suppressed` | why a repair was found but not suggested (`the statement has another error`, `the suggestion does not parse`, `the statement has more than one repair`, `the repair may not be what was meant`) |
| `recovery_rule` | the name of the recovery rule that gave the hint |
| `inactive_grammar_extensions` | JSON array of the names of the grammar extensions that are loaded but not active and accept the failing statement as it is written (see "A grammar extension that is not active"); the other keys are what they are without it |

A query text can hold several statements. A hint is computed from the failing statement only: the statements behind
it change neither the hint nor what it costs, and the limit on the size of a statement that gets a hint counts its
tokens only. A suggested statement is that one statement, without the text in front of it, its semicolon and what
follows; replacing the bytes `[failing_statement_offset, failing_statement_offset + failing_statement_length)` of
the query text by a suggested statement gives the query text with the statement repaired.

The CLI prints them with the error in JSON mode. Three tests of `test/api/test_grammar_extension.cpp` use them:

- "What a syntax error hint says to write parses and binds on a schema" parses the statements of all syntax error
  tests and checks that every suggested statement parses with a parser that has no connection and binds
  (`Prepare`) on the tables of the test, and that every rule with a replacement has a test case in which it is
  suggested. Nothing is run. The few statements that are wrong in a second way, so that the repaired statement
  cannot bind, are listed in the test with what the binder says.
- Parsing and binding do not show that a suggestion means what the user meant, so
  `test/sql/parser/syntax_error_equivalence.test` states for each rule with a replacement and each kind of generic
  repair the statement that was intended (`# intended: ...`), and "What a syntax error hint says to write returns
  what the intended statement returns" executes both on tables whose rows tell them apart and compares the results
  (and, for statements that write, the tables afterwards). The cases are also run in variants: with comments and
  line breaks around the tokens, and nested in a subquery, a common table expression, a `LATERAL` join, a branch of
  a set operation and an `INSERT ... SELECT`. A nested variant has to return what the nested intended statement
  returns, or suggest nothing. The test runs each case as written and in two of its twelve variants;
- "... in every variant" runs all of them. It is a hidden test (`[.]`), run by name or with the slow tests.

### When a rule applies

After a statement failed to parse, a rule applies if its pattern matches somewhere at or before the token the parser
failed on and its span contains that token (a rule anchored with `^` only has to start at or before it). Of the rules that apply, the rule that matched the most tokens (context
and span) wins, since it knows the most about the mistake; of two that matched equally many, the one declared first
wins (files in alphabetical order, lines from top to bottom).

Hints are tried in this order:

1. a word that is written twice (`WHERE WHERE`),
2. the regular recovery rules,
3. the generic repairs of `syntax_error.cpp` (the hint to quote a keyword, correcting a misspelled keyword, a missing or
   stray token, a closing bracket without an opening one, a misplaced clause, ...),
4. a statement without the keyword it starts with (`a AS (...) SELECT ...` lacks `WITH`),
5. the `fallback` recovery rules,
6. a comma that makes the statement parse behind a word that may be an alias (`SELECT a b c`): the comma is named,
   without a suggested statement,
7. the list of what the grammar expected, if it is short; at the end of the input, that the statement is incomplete
   and which bracket is still open. A keyword that a name at that position may be spelled like is listed with the
   others (`SELECT sum(a) OVER (BY b) FROM t`: `Expected one of: ")", "GROUPS", "ORDER", "PARTITION", "RANGE",
   "ROWS", an identifier`); if the list is too long with those keywords, it is given without them (`Expected a type`
   and not every keyword that names a type).

A recovery rule provides the hint line of the syntax error and its location, and its name is added to the extra info
of the error as `recovery_rule`.

### When a repair is suggested

What is verified for every suggested statement is that it parses. That it means what was meant is a goal, not a
guarantee: the rules below serve it, and the tests pin them. A statement is only suggested for a repair that is the
only one of its kind that parses and for which none of these rules finds a second reading of the statement. Every
other repair is named without a statement (`Missing "X"`, `Unexpected "X"`, `X must come before Y`;
`suggestion_suppressed` says why), or the tokens the grammar expects are listed. The rules ask the grammar, and none
of them lists SQL keywords:

- **A misplaced clause** is moved if its keyword starts a clause of the statement, or of the bracketed part it is
  in (`SELECT a FROM t LIMIT 3 WHERE a > 1`: `WHERE must come before LIMIT`, with the statement). Operators, aliases
  and sort directions (`AND`, `AS`, `DESC`) are never moved. A clause is not moved across the start of another
  query: the second `FROM` of `SELECT 1 UNION ALL SELECT c FROM t2 WHERE c > 1 FROM t` is not moved in front of
  `UNION`. A clause that may belong to a set operation as a whole
  (`SELECT a FROM t UNION SELECT a FROM u LIMIT 3 WHERE a > 1`) is not moved into its last branch, and a clause that
  fits in more than one place is not moved unless every place gives the same statement (the `WHERE` of
  `INSERT INTO t SELECT a FROM u ON CONFLICT (a) DO NOTHING WHERE a > 1` filters the rows that are inserted or
  belongs to the conflict target): the order is named and no statement is suggested.
- **A closing bracket** is only suggested where it is the only place that parses (`SELECT count(a FROM t`).
  Otherwise the open bracket is named with its position (`SELECT (1 + 2 FROM t`). A closing bracket that closes
  nothing is reported as such and not removed: the opening bracket may be what is missing (`SELECT 1)`).
- **At the end of the input and in front of a semicolon** nothing is inserted: the statement is incomplete, and
  closing a bracket or adding a keyword there would run the part that was written.
- **A missing comma or keyword** is inserted only if no other repair of one token parses at the failing token:
  another token inserted, the failing token or the word in front of it removed or replaced by a keyword the grammar
  expects. `SELECT 1 2` parses with a comma and with an operator, `CREATE REPLACE TABLE x (a INT)` with `OR` and
  without `REPLACE`, `CREATE OR TABLE x (a INT)` with `REPLACE` and without `OR`: the token is named (`Missing ","`,
  `Missing "OR"`, `Missing "REPLACE"`) and no statement is suggested.
- **A token is only removed** if it is a keyword, the token in front of it written again, and says nothing the
  second time (`WHERE WHERE`, `GROUP GROUP BY`): it is no value and no operator where only an expression fits, the
  statement does not parse with a name or a query in parentheses between the two copies (something may be missing
  there: `FROM a JOIN JOIN c ON a.i = c.i`, `SELECT 1 UNION UNION SELECT 2`), and it does not parse with one copy
  as a quoted name that is more than an alias (`SELECT a FROM FROM t`). A repeated comma is not removed: an item may
  be missing between the two (`VALUES (1,,3)`). Any other token the statement parses without is named and stays
  (`NULLS NOT FIRST`, `x AND AND y`), and it is not called stray if it is an operator by itself or if a keyword the
  grammar expects fits in its place (`UNION BOTH`).
- **A keyword is never replaced by another keyword**: it was written on purpose (`BETWEEN 1 OR 5`, `GROUP WITH a`).
- **A misspelled keyword**: a word that is no keyword is corrected to a keyword that is spelled like it only if
  that is the one such keyword that makes the statement parse (`ORDR BY`). If several do, they are listed and none
  is chosen (`NULLS FAST`: `"LAST" and "FIRST" are spelled alike`). A keyword of two letters has to start like the
  word or be the word with its letters swapped (`XOR` is not `OR`). Where a name fits as well, the keywords that a
  name may be spelled like are corrected to like the others (`OVER (PARTITON BY a)` has a window called `PARTITON`
  or `PARTITION` misspelled, and only the keyword makes the statement parse). A statement that is cut off behind
  the word does not parse either way: the word is then taken for the name it may be, and no keyword is called
  spelled alike.
- **Words run together** are split (`GROUPBY`, `LIMIT10`) if exactly one split parses, and two words that spell a
  keyword are joined (`GR OUP BY`) unless the statement parses with a comma between them (`SELECT a un ion FROM t`:
  two names, or `UNION`).
- **A word that may be a name.** A word that is corrected, split or joined must not occur elsewhere in the
  statement, quoted or not: a word the statement uses twice is a name
  (`WITH form AS (SELECT 1 AS a) SELECT a form t`). And where the statement also parses with a comma behind the
  word, the word may be an alias and the comma what is missing (`SELECT a ASS b, c FROM t`: `ASS` is `AS`, or the
  alias of `a` in front of a forgotten comma), unless the keyword starts a clause of the statement
  (`SELECT a, b form t`). In both cases the keyword is named (`Did you mean "FROM"?`) and no statement is
  suggested. Neither check looks at scopes or at the catalog; they only ever withhold a suggestion.
- **Two operators that form one** when written together (`< >`, `- >`) are named as that operator and no statement
  is suggested: the operand between them may be missing as well (`a - > b` is `a -> b` or `a - x > b`).
- **Two keywords that exclude each other**, each of which fits where the other stands, are reported as that:
  `ASC and DESC cannot be combined here: use only one of them` (`ORDER BY a ASC DESC`, `NULLS FIRST LAST`,
  `FULL LEFT JOIN`).
- **Quoting a keyword** is never suggested as a statement. Whether a name was meant is not for the parser to say:
  a column or a table of that name may not exist, the keyword may be one and the statement broken around it
  (`UNIQUE INTEGER` in a column list is a column called `UNIQUE` or a constraint without its parentheses), and the
  same word may be a name in one place of the statement and the keyword in another. So there is one conditional
  hint, about the keyword the parser failed at:
  `ORDER is a keyword; if it is meant as a name here, quote it: "order"`. If the parser read the keyword as one and
  failed on the token behind it, what the keyword expects is named as well:
  `UNIQUE is a keyword (expected after it: "("); if it is meant as a name here, quote it: "UNIQUE"`. If the
  statement only parses with a later occurrence of the keyword quoted too, the hint ends with
  `(and wherever else it is used as a name)` (`SELECT order, a FROM t ORDER BY order`). The hint is only given if
  the statement parses in full with the keyword quoted (and with up to three further keywords behind it quoted;
  beyond that there is no quoting hint), and if the quoted keyword would be more than an alias. It is not given if
  a repair that parses or a recovery rule explains the failure, if the statement parses with a name in front of the
  failing token (`SELECT a:: FROM t` lacks a type), if the statement ends behind the keyword, or in a statement
  that sets an option. Nothing is looked up in the catalog.

A recovery rule is the place for a mistake whose correction is known but does not follow from the grammar
(`DSC` means `DESC`, `MINUS` means `EXCEPT`).

**What the rules do not cover.** A clause that is moved is put where the grammar has it, which is the only order
that parses. Where the written order could have been meant as an order of evaluation, the suggested statement does
something else than the user had in mind, and the hint cannot tell: a `WHERE`, `GROUP BY`, `HAVING` or `QUALIFY`
written behind `LIMIT`, `OFFSET` or `USING SAMPLE` (a filter over the limited rows needs a subquery), and a
`WHERE` or `GROUP BY` written behind `QUALIFY`. The message names the order (`WHERE must come before LIMIT`), so
the user sees what the suggested statement does.

### What a hint costs

Hints are only computed for a statement that failed to parse, and only for that statement. Every repair that is
tried parses the statement again, so the work is bounded:

- A statement of more than a fixed number of tokens gets the error without a hint.
- The number of parses a repair may try is fixed for each kind of repair, and the search for a misplaced clause,
  which tries every clause of the statement in every place, has a budget of parsed tokens on top. When a bound is
  reached the answer is "not known", which is never a suggestion: a clause that is out of place in a statement
  with a select list of several hundred items is named, and no statement is suggested.
- The search for a matching recovery rule rules out what it can from the tokens of the statement before any matcher
  runs: a rule is only considered if every literal that its pattern cannot match without occurs in the statement,
  and it is only tried at the tokens its pattern can start with, up to the failing token. These are necessary
  conditions for a match, so they do not change which rule is found. Most failing statements run no matcher of a
  recovery rule.

A statement of two hundred nested queries or brackets gets its hint like any other
(`test/api/test_grammar_extension.cpp`, "The error of a deeply nested statement is found at any depth").

### A grammar extension that is not active

A statement can fail because it is written in the syntax of a grammar extension that is loaded but not active in
the connection. The failing statement is matched against the grammar of the connection with one more grammar
extension, for each registered grammar extension that the grammar was not composed with: the grammar that
`CALL add_grammar_extension` would give. An extension that accepts the statement as it is written is named behind
the hint, together with how it is activated.

```
syntax error at or near "|>"
The grammar extension "pipe_query_syntax" accepts this statement as it is written, but it is not active. To activate it, run CALL add_grammar_extension('pipe_query_syntax') in this connection, or add it to the database-wide setting default_grammar_extensions
```

The extension is another reading of the statement and does not replace the hint: the hint, the location of the
error and the suggested statements are the ones the statement gets without the extension. An extension can accept
much (the grammar of the CLI takes any expression as a statement), and it would otherwise hide the repair of every
misspelled statement that it happens to accept:

```
syntax error at or near "VACUM"
Did you mean "VACUUM"?
The grammar extension "shell" accepts this statement as it is written, but it is not active. To activate it, ...
```

- The statement is only matched, by the parser itself (`ParserOptions::match_only`): the matchers of the extension
  are given the text of the statement, and the memory of the match counts against the memory limit of the
  database. What an extension that is not active transforms a statement with does not run, so an extension is also
  named for a statement that it matches and then rejects: with the extension active, the error is the one of the
  extension.
- The extension tokenizes the statement itself, since it has keywords and operators of its own. Like everything
  else about a hint it is given the failing statement and nothing of what follows it in the query text, so a
  statement of an extension that contains semicolons is not recognized. It is given the statement with its
  semicolon, which a rule of an extension may take, unless another statement follows: there the semicolon ends the
  statement and a rule that takes it does not parse, with the extension active or not. Whether another statement
  follows is the one thing a syntax error looks at behind the failing statement.
- The grammars come from the parser cache of the database (`ParserCache::GetCandidateMatcher`), under the names of
  their grammar extensions in order, like the grammars that connections use: activating the extension takes the
  grammar over instead of composing it again. They are kept apart from the grammars that connections use, so a
  syntax error never evicts one of those, and at most `MAX_CACHED_CANDIDATE_MATCHERS` of them are kept, for all
  selections together. Every extension is still tried: a grammar over the limit is composed for the syntax error and
  released behind it. A grammar takes the place of the least recently used one of another selection and never of
  one of its own selection, so the ones of a selection that are kept are not composed again. An extension that does
  not compose with the grammar of the connection is passed over, and that it does not compose is remembered as
  well. Registering a grammar extension starts them over.
- One parse of the statement per extension that is not active, and none for a statement that is too large to get a
  hint.
- An extension that is not active never turns the syntax error into another error: if composing or matching its
  grammar throws, whatever it throws, the extension is passed over.
- The line names the ways that work in the connection. `CALL add_grammar_extension` is named unless a locked
  configuration refuses it (`DBConfig::TryCheckLock`, the check of the function itself). The setting
  `default_grammar_extensions` is named only for a connection that follows it: one with a selection of its own
  (every connection of the CLI) is not changed by it. When the configuration is locked and leaves neither, the line
  says so.
- A statement that needs two extensions that are not active is not recognized, and neither is anything under a
  dialect, which grammar extensions do not apply to, or while CONNECT-ed, where the statement that activates an
  extension goes to the connected database.

### What recovery rules cannot do

Recovery rules are not part of the grammar that statements are parsed with:

- They are read the first time a statement fails to parse, once per compiled grammar, and the matchers of a rule
  are built the first time a failing statement has the literals of the rule, on top of the matchers of the
  grammar: `Expression` in a recovery rule is the matcher statements are parsed with, which is not changed. A
  session that never makes a syntax error never reads them, and the matcher of a successful parse does not contain
  them.
- A recovery rule never makes a statement valid: it only changes the text of the error.
- The words of a recovery rule (`'TOP'`, `'MINUS'`) do not become keywords: they are not literals of the grammar, and
  stay usable as names.

### Writing a rule

- Say what is wrong and what to write instead. Only suggest a replacement that parses, and only present it as
  equivalent if it is: where the replacement means something different (`TOP n PERCENT` rounds a fraction of a row
  up, `LIMIT n%` down) or the user has to choose (`VALUES 1, 2`: one row or two?), the message says so.
- Anchor the rule with enough context that it does not fire on unrelated failures. A rule only applies when its span
  contains the failing token, so a span that starts with a word no valid statement uses there is already tight.
- Name a literal in the pattern, and start the pattern with one where possible. A statement without the literal
  does not look at the rule, and the rule is only tried at tokens that are a literal its pattern starts with; a
  pattern that starts with a rule reference is tried at every token that rule can start with. A helper rule that
  starts with a literal counts as one (`RecoveryFrameStart`): helper rules are fixed, while a rule of the grammar
  can be replaced by a grammar extension and is not looked into.
- Run `make parser-grammar` (or `scripts/parser/inline_grammar.py`). The script is the parser of the rule syntax:
  it writes every rule in parts (flags, elements, message, replacements) to `inlined_recovery_grammar.hpp`, and at
  run time only the PEG expressions of the elements are parsed, by the PEG parser. It fails if a line is not a rule,
  if a rule references a rule that does not exist (a helper rule: one that is not defined before it), calls a rule
  that has no parameter, uses `@`, `^`, `name:` or `{name}` wrongly, defines a name twice, or lacks its `# fires:`
  or `# valid:` line. It adds the rule to `recovery.lock` (see "Changing the grammar").
- Write `# fires:` and `# valid:` above the rule: the statement the rule is for, and the valid way to write it.
- Run the hidden tests "No recovery rule matches inside any statement of the tests (...)": the pattern must not
  match inside a statement that parses (see "What a rule must not match" under "Changing the grammar", which also
  says how to run them).
- Add a case to `test/sql/parser/recovery_rules/` for each rule. For a rule with a replacement, use tables and
  columns of the schema in `test/api/test_grammar_extension.cpp`, so that the suggested statement binds. Add a case with
  the statement that is meant to `test/sql/parser/syntax_error_equivalence.test`; a replacement that is not what
  was meant in every query it can match in (a subquery, a branch of a set operation) must not be suggested there.

Recovery rules are built in: a grammar extension cannot add any. The rules are compiled against the grammar of the
connection, so they keep working while grammar extensions are active, and a rule that refers to a grammar rule an
extension replaced uses the replacement. A rule that does not compile against that grammar (an extension gave a
rule it refers to a parameter) never raises an error of its own: that rule is left out and the other rules still
apply. `test/api/test_grammar_extension.cpp` compiles all rules against the built-in grammar.
Grammars built by a `DialectExtension` do not get recovery rules yet.

### Changing the grammar

A recovery rule is written against the grammar: `'LIMIT' LimitValue OffsetClause?` in a pattern means what
`LimitValue` and `OffsetClause` mean in `select.gram`, and the message says what is valid and what is not. When the
grammar changes, the recovery rules that depend on the change have to be looked at again. `inline_grammar.py`, which
`make parser-grammar` and the generated-files check of CI run, and the tests make sure that this happens:

| What changed | What fails | What to do |
|---|---|---|
| A grammar rule that a recovery rule refers to was renamed or removed | Generation: `X references undefined rule Y` | Change the recovery rule |
| The definition of a grammar rule that recovery rules refer to changed | Generation: `Y changed, check: X1 X2`, with the command to run afterwards | Check the recovery rules that are named, then restamp them (below) |
| `Statement` or `Expression` was renamed | Generation: `the grammar has no rule 'Statement'` | Change the name in `SPECIAL_RULES` of `inline_grammar.py` |
| The grammar now accepts what a recovery rule calls a mistake | Test: `` `...` parses: the rule describes a statement that is valid `` | Remove the rule, or change it and its `# fires:` statement to what is still a mistake |
| A recovery rule no longer gives its message for its statement, or the valid form no longer parses | Test: `does not get the message of the rule`, `the valid form ... does not parse` | Change the rule or its statements |
| The pattern of a recovery rule matches inside a statement that parses (a new rule, a changed pattern, or new syntax in the grammar) | Test: `X matches in statements that parse: 1 shape(s) that no '# overlaps:' line above the rule accounts for`, with the tokens and the statement | Give the pattern the context that tells the mistake from the valid form (see "What a rule must not match") |
| A rule no longer matches in a statement it lists as `# overlaps:` | Test: `the rule does not match in the statement of '# overlaps: ...': remove the line` | Remove the line |

**The lock file.** `grammar/recovery/recovery.lock` has one line per recovery rule under `[stamps]`: the grammar rules
it refers to, each with a fingerprint of its definition as of the last time the recovery rule was checked against
it.

```
LimitInsideSetOperation: LimitValue=2a5d2136c1 OffsetClause=1b18e12d0b
CaseEndCase: -
```

The fingerprint is a hash of the tokens of the definition, so spacing, line breaks and comments do not change it.
Generation fails as long as a grammar rule differs from a stamp, before it writes the headers of the recovery rules:

```
Error: the grammar changed under recovery rules (src/parser/peg/grammar/recovery/*.gram):
  DistinctClause changed, check: AliasMissingAfterAs MissingSemicolon SelectTop SelectTopParentheses SelectTopPercent SelectTopWithTies
  1. Check that the pattern, the message and the '# fires:' / '# valid:' statements of each of these recovery rules still hold with the changed grammar, and fix the rule if not.
  2. Then record that: python3 scripts/parser/inline_grammar.py --restamp-recovery AliasMissingAfterAs MissingSemicolon SelectTop SelectTopParentheses SelectTopPercent SelectTopWithTies   (without names: every rule)
```

`--restamp-recovery` with names stamps those rules and leaves the others failing; without a name it stamps all of
them. Commit `recovery.lock` with the change of the grammar. Only a changed definition needs the command. What
follows from editing a recovery rule is written to the lock by any generation: a new rule and a reference that a
pattern gains are stamped with the grammar as it is (whoever writes the pattern looks at the rule it refers to), and
a reference that a pattern lost and a rule that was removed are dropped.

**What a rule refers to.** The grammar rules in its pattern, those in the helper rules it uses (`RecoveryClauseEnd`),
and the rules a pattern calls (`Parens`, `List`). Not what those rules refer to in turn: nearly every rule reaches
`Expression`, and `Expression` reaches most of the grammar, so every rule would be stale after every change and the
check would be restamped without a look. A rule that depends on a rule deeper down says so, in a line above it, and
is stamped against that rule as well:

```
# depends: SimpleSelect
fallback MissingSemicolon <- ...
```

**Who refers to a rule.** The second part of `recovery.lock`, `[referenced by]`, is the reverse index: one line per
grammar rule with the number and the names of the recovery rules that refer to it. Look a rule up there before
changing it:

```
LimitValue (1): LimitInsideSetOperation
```

**Rules that are looked up by name.** The C++ code of the hints looks two grammar rules up by name: `Statement` and
`Expression` (`ClauseKeywordFinder` in `compiled_grammar.cpp`). The names are declared once, in `SPECIAL_RULES` of
`inline_grammar.py`, which fails if the grammar has no such rule and writes them to `inlined_recovery_grammar.hpp`
as constants (`INLINED_STATEMENT_RULE`, `INLINED_EXPRESSION_RULE`); the C++ code uses the constants.

**What a rule does.** Whether a rule still does what it says cannot be seen from the grammar files, so every rule
states it in two comments directly above it, and generation fails if one of them is missing:

- `# fires: <statement>`: a statement with the mistake. It does not parse and the rule gives its message for it.
- `# valid: <statement>`: the valid way to write the same thing. It parses. A rule about something that has no valid
  form says why instead: `# valid: none (reason)`. Where DuckDB has no form of the construct at all (`TOP`,
  `UPDATE ... LIMIT`), the statement is what to write instead and says so in a comment at its end:
  `# valid: SELECT a FROM t LIMIT 3 -- instead: there is no TOP`. Where the construct exists, the valid statement is
  the same construct written correctly, not another way to get the result.

A rule can have more than one line of each. The statements are written to `test/include/recovery_rule_cases.hpp`,
and the test "Every recovery rule fires on its statement and the valid form of it parses"
(`test/api/test_grammar_extension.cpp`) runs them for all rules. It fails if a rule has no statements, if a `# fires:`
statement parses (the grammar accepts it now: the rule is dead and its message is wrong), if it gets the message of
another rule or of none, or if a `# valid:` statement does not parse. The statements are only parsed, so their
tables do not have to exist.

**What a rule must not match.** The grammar and the recovery rules are two descriptions of the same language: what
the grammar accepts, no recovery rule may call a mistake. A recovery rule is only asked when a statement fails, so a
rule whose pattern also matches valid syntax is silent as long as the statement parses, and wrong as soon as a
statement fails for another reason on a token of that match: the user is then told that a valid part of the
statement is the mistake. `# fires:` and `# valid:` cannot show that, they are one statement each. Two tests in
`test/api/test_recovery_rule_overlap.cpp` search for it, in both directions:

- *From the grammar.* Statements that parse are searched for matches of every rule, with the search a syntax error
  runs (the same matchers, for every token as the failing one). A rule *matches* when its whole pattern - context,
  then span - matches a range of tokens of the statement and the span is not empty (a `^` rule: when it matches at
  all). The statements are the `# valid:` statements of all rules, the TPC-H and TPC-DS queries, the `statement ok`
  and `query` statements of the tests under `test/`, and statements derived from the grammar itself: random
  derivations of `Statement`, `SimpleSelect` and `Expression` with a fixed seed, of which those that the parser
  accepts are kept. The derivations reach syntax no test uses.
- *From the rule.* Sentences are derived from the pattern of each rule - the smallest, one for every branch of the
  pattern, and random ones - and put where the rule matches in its `# fires:` statement. A sentence that makes the
  statement parse is a match in valid syntax. Of the others, at least one has to get the message of the rule, and
  the test fails for a sentence that gets the message of another rule (two rules match the same mistake: narrow
  one of them), that gets no rule although the parser failed inside the span (a `fallback` rule excepted, which
  gives way to the generic repairs), or on which the parser only fails behind the match (the sentence is valid up
  to the end of what the rule matches, so the rule would call a valid beginning a mistake). A sentence on which the
  parser fails in front of the span, or which the rule does not match once it stands in the statement, says
  nothing about the rule and is only counted in the report (below).

A match that is found fails the test, with the rule, the matched tokens and the statement. Change the pattern so
that it needs what tells the mistake from the valid form: more context in front of the span, or a narrower span. If
the match is no defect - the rule is right to match there, because the valid form and the mistake only differ in
what follows - the rule says so in a line directly above it:

```
# overlaps: SELECT CASE WHEN a THEN CASE WHEN b THEN 1 END ELSE 2 END FROM t -- <why the rule may match here>
CaseElseAfterEnd <- 'END' @ 'ELSE' => ...
```

The statement has to parse and the rule has to match in it. The `# overlaps:` lines of a rule are the complete list
of the ways it may match in statements that parse. The ways are told apart by the *shape* of the matched tokens
(names, numbers and strings count as the same), so one line stands for every statement with that shape. A match of
another shape fails the test, and so does a line that the rule no longer matches in: the list cannot grow stale.
`# overlaps: * -- <reason>` next to at least one such line accepts every match of the rule; it is for a rule that
matches in more ways than can be listed, which says that the pattern is too wide.

A reason that starts with `pending:` marks a match that is a known defect of the rule and still has to be resolved;
the rest of the reason says what the rule matches. Generation fails as long as there is such a line and lists the
rules; `inline_grammar.py --allow-pending-overlaps` generates all the same, to work on a rule while its overlap is
open. No rule has one, and a change that adds one cannot pass the generated-files check.

The generator has a small check of its own that needs no build: a rule whose pattern is only literals (`@ ':='`),
where a rule of the grammar has the same literals next to one another in one alternative, fails generation unless it
has an `# overlaps:` line. Rules that start with `^` are not looked at.

"No recovery rule matches inside a statement that parses" runs with the other tests of the parser
(`"[grammar_extension]"`) on a sample: one in four of the TPC queries, one in 48 of the test files, 300 derivations
of each kind, three random sentences per rule. The hidden tests (`[.]`) "No recovery rule matches inside any
statement of the tests (...)" together search all queries and test files, 30000 derivations and 20 sentences per
rule, in eight cases so that each fits a batch of the CI test runner: the test files in six shares, the query files
with the rule sentences, and the derivations. They run by name (a `*` pattern runs all of them) or with the slow
tests (`make alltest_release_tag`). After a change of the grammar or of a recovery rule, run them once:

```
build/release/test/run "No recovery rule matches inside any statement of the tests*"
```

With `RECOVERY_RULE_OVERLAP_REPORT=<file>` a test writes everything it found to that file: what was searched, every
rule that matches with its shapes and examples, the matches as `# overlaps:` lines, and what became of the
sentences of each rule. Run one case at a time with it; each overwrites the file:

```
RECOVERY_RULE_OVERLAP_REPORT=overlap.txt build/release/test/run "No recovery rule matches inside any statement of the tests (test files 1 of 6)"
```

The checks of the generator are tested by `scripts/ci/test_recovery_rule_alignment.py`, which runs the generator on
a grammar of a few rules and changes a rule under a recovery rule; `make test_ci` runs it with the other tests of
the scripts.

## Extending the Grammar from Extensions

Extensions can modify the grammar at runtime without touching the `.gram` files. The relevant headers live in
`src/include/duckdb/parser/`.

### GrammarExtension and GrammarChange

A `GrammarExtension` (`grammar_extension.hpp`) is a named, composable set of `GrammarChange`s
(`grammar_change.hpp`) that is applied on top of the built-in grammar when the parser is compiled
(`CompiledGrammar::Create` in `compiled_grammar.cpp`). Available changes:

| Change | Effect |
|--------|--------|
| `AddRule(definition, transform_process)` | Add a new rule, optionally with a transform process for it |
| `ReplaceRule(definition, transform_process)` | Replace an existing rule |
| `AddChoice(rule, choice)` / `PrependChoice(rule, choice)` | Append or prepend an alternative to a choice rule |
| `RemoveChoice(rule, find_cursor)` / `ReplaceChoice(rule, choice, find_cursor)` | Remove or replace an alternative |
| `SetTransformProcess(rule, transform_process)` | Attach a transform process to an existing rule |
| `AddTerminalRuleOverride(rule, matcher_factory)` | Replace a rule with a custom `Matcher` |

Choices can reference built-in rules, so `GrammarChange::AddChoice("UnreservedKeyword", "'ANSWER'")` adds a keyword and
`GrammarChange::PrependChoice("SelectAtom", "PipeSelectAtom")` hooks a new statement form into `SELECT`.

Register the extension with `GrammarExtension::Register(db, make_shared_ptr<MyGrammarExtension>())`, usually from the
extension's load function. Registered extensions are listed by `duckdb_grammar_extensions()` and are inactive by
default; a connection enables them with:

```sql
SET active_grammar_extensions = ['pipe_query_syntax'];
```

A statement that fails to parse and that a registered grammar extension would accept gets a syntax error that names
the extension (see "A grammar extension that is not active").

Transforms for added rules are written against the raw parse-result types described above, since the generators only
run over the in-tree grammar. See `test/extension/loadable_grammar_extension_demo.cpp` for a complete example that adds
pipe syntax (`FROM tbl |> WHERE ... |> SELECT ...`), and `test/api/test_grammar_extension.cpp` for a minimal one that
also adds a custom matcher.

### DialectExtension

A `DialectExtension` (`dialect_extension.hpp`) is a named SQL dialect, registered with
`DialectExtension::Register(config, make_shared_ptr<MyDialect>())`. Registered dialects are listed by
`duckdb_dialects()` and selected per connection with `SET current_dialect = 'name'`; the built-in dialect is `duckdb`.
A dialect subclass overrides `ApplyGrammarChanges` to add, replace or splice rules into the base grammar (the same
operations as a `GrammarExtension`), and can additionally replace the tokenizer, the keyword helper and the matcher
factory through `CreateTokenizer`, `CreateKeywordHelper` and `CreateMatcherFactory`. See
`test/extension/loadable_dialect_extension_demo.cpp` for a loadable example.
