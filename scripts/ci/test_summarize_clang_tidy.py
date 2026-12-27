#!/usr/bin/env python3

import importlib.util
import unittest
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
SUMMARIZER_PATH = REPO_ROOT / "scripts" / "ci" / "run_clang_tidy_check.py"
SPEC = importlib.util.spec_from_file_location("run_clang_tidy_check", SUMMARIZER_PATH)
SUMMARIZE_CLANG_TIDY = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(SUMMARIZE_CLANG_TIDY)


class SummarizeClangTidyTest(unittest.TestCase):
    def test_deduplicates_errors_and_keeps_first_full_diagnostic_block(self):
        lines = [
            "clang-tidy-20 -p=build/tidy /work/z.cpp",
            "/work/z.cpp:8:2: error: later error [check-z,-warnings-as-errors]",
            "  bad();",
            "  ^",
            "/work/z.cpp:2:1: note: declared here",
            "declaration();",
            "^",
            "2 warnings generated.",
            "clang-tidy-20 -p=build/tidy /work/a.cpp",
            "/work/a.cpp:3:4: error: first error [check-a,-warnings-as-errors]",
            "   wrong();",
            "   ^",
            "/work/a.cpp:3:4: error: first error [check-a,-warnings-as-errors]",
            "   duplicate_context();",
            "   ^",
            "Suppressed 12 warnings (12 in non-user code).",
        ]

        self.assertEqual(
            SUMMARIZE_CLANG_TIDY.summarize(lines, 1),
            [
                "Found 2 unique clang-tidy errors:",
                "",
                "/work/a.cpp:3:4: error: first error [check-a,-warnings-as-errors]",
                "   wrong();",
                "   ^",
                "",
                "/work/z.cpp:8:2: error: later error [check-z,-warnings-as-errors]",
                "  bad();",
                "  ^",
                "/work/z.cpp:2:1: note: declared here",
                "declaration();",
                "^",
            ],
        )

    def test_ignores_indented_error_text(self):
        lines = [
            "  example: error: this is source text",
            "No warnings generated.",
        ]

        self.assertEqual(SUMMARIZE_CLANG_TIDY.summarize(lines, 0), ["No clang-tidy errors found."])

    def test_shows_bounded_tail_for_failure_without_diagnostics(self):
        lines = [f"output line {index}" for index in range(125)]

        summary = SUMMARIZE_CLANG_TIDY.summarize(lines, 2)

        self.assertEqual(
            summary[:2],
            ["Clang-tidy failed without a recognized diagnostic; showing the final 100 log lines:", ""],
        )
        self.assertEqual(summary[2:], lines[-100:])

    def test_reports_empty_success_concisely(self):
        self.assertEqual(SUMMARIZE_CLANG_TIDY.summarize(["No warnings generated."], 0), ["No clang-tidy errors found."])

    def test_preserves_worker_counts_for_success_and_failure(self):
        worker_status = [
            "Clang-tidy selection: 1000 of 2000 files affected; include graph computed in 1.25s",
            "Running clang-tidy shard 1/1 on 1000 of 1000 files with 32 parallel workers",
        ]
        error_block = [
            "/work/a.cpp:3:4: error: first error [check-a,-warnings-as-errors]",
            "   wrong();",
            "   ^",
        ]

        self.assertEqual(
            SUMMARIZE_CLANG_TIDY.summarize(worker_status, 0),
            [*worker_status, "No clang-tidy errors found."],
        )
        self.assertEqual(
            SUMMARIZE_CLANG_TIDY.summarize([*error_block, *worker_status], 1),
            [*worker_status, "Found 1 unique clang-tidy error:", "", *error_block],
        )
        self.assertEqual(SUMMARIZE_CLANG_TIDY.summarize(worker_status, 2)[:2], worker_status)


if __name__ == "__main__":
    unittest.main()
