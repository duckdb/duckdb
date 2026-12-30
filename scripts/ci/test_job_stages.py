#!/usr/bin/env python3
import json
import os
import re
import shlex
import shutil
import subprocess
import sys
import tempfile
import unittest
from contextlib import redirect_stderr
from io import StringIO
from pathlib import Path
from unittest import mock

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from scripts.ci import job_stages


class JobStagesTest(unittest.TestCase):
    UNITTEST_TOKEN_RE = re.compile(r"(?:\./)?[\w./-]*unittest(?:\.exe)?$")
    SKIP_IF_OVERRIDE = "OVERRIDE_JOBS is set; baseline job-selection tests are not applicable."

    def _workflow_paths(self) -> list[Path]:
        return sorted((REPO_ROOT / ".github" / "workflows").glob("*.yml"))

    def _extract_run_commands(self, workflow_text: str) -> list[tuple[int, str]]:
        commands: list[tuple[int, str]] = []
        lines = workflow_text.splitlines()
        i = 0
        while i < len(lines):
            line = lines[i]
            match = re.match(r"^(\s*)run:\s*(.*)$", line)
            if not match:
                i += 1
                continue

            indent = len(match.group(1))
            value = match.group(2).strip()
            line_no = i + 1

            if value in {"|", ">"}:
                block_lines: list[str] = []
                i += 1
                while i < len(lines):
                    block_line = lines[i]
                    if not block_line.strip():
                        block_lines.append("")
                        i += 1
                        continue

                    block_indent = len(block_line) - len(block_line.lstrip(" "))
                    if block_indent <= indent:
                        break
                    block_lines.append(block_line[indent + 2 :] if len(block_line) > indent + 2 else "")
                    i += 1

                commands.append((line_no, "\n".join(block_lines)))
                continue

            commands.append((line_no, value))
            i += 1

        return commands

    def _has_direct_unittest_invocation(self, command: str) -> bool:
        command_parts = re.split(r"\n|&&|\|\||;", command)
        for raw_part in command_parts:
            part = raw_part.strip()
            if not part:
                continue
            try:
                tokens = shlex.split(part)
            except ValueError:
                tokens = part.split()
            if not tokens:
                continue

            idx = 0
            while idx < len(tokens) and re.match(r"^[A-Za-z_][A-Za-z0-9_]*=.*$", tokens[idx]):
                idx += 1
            if idx >= len(tokens):
                continue

            if self.UNITTEST_TOKEN_RE.match(tokens[idx]):
                return True
        return False

    def _compute_job_selection(
        self,
        event_name: str,
        ref_name: str,
        repository: str,
        skip_tests: bool = False,
        changed_keys: set[str] | None = None,
        default_branch: str = "main",
        reduced_ci_mode: str | None = None,
        runner_provider: str = "github",
        run_all: bool = True,
        changed_extension_files: list[str] | None = None,
    ) -> job_stages.JobSelection:
        if reduced_ci_mode is None:
            reduced_ci_mode = "enabled" if event_name == "pull_request" else "disabled"
        return job_stages.compute_job_selection(
            job_stages.JobSelectionInput(
                event_name=event_name,
                ref_name=ref_name,
                default_branch=default_branch,
                repository=repository,
                skip_tests=skip_tests,
                changed_keys=changed_keys or set(),
                reduced_ci_mode=reduced_ci_mode,
                run_all=run_all,
                runners={
                    "linux_x64": "runner-x64",
                    "linux_x64_8xlarge": "runner-x64-8xlarge",
                    "linux_arm64": "runner-arm64",
                },
                runner_provider=runner_provider,
                changed_extension_files=changed_extension_files or [],
            )
        )

    def _read_github_output(self, content: str) -> dict[str, str]:
        outputs = {}
        lines = iter(content.splitlines())
        for line in lines:
            if "<<" in line:
                key, delimiter = line.split("<<", 1)
                value = []
                for value_line in lines:
                    if value_line == delimiter:
                        break
                    value.append(value_line)
                outputs[key] = "\n".join(value)
            else:
                key, value = line.split("=", 1)
                outputs[key] = value
        return outputs

    def _assert_linux_amd64_only(self, config: dict[str, str]):
        self.assertEqual(
            set(config["default_exclude_archs"].split(";")),
            {
                "linux_arm64",
                "linux_amd64_musl",
                "linux_arm64_musl",
                "osx_amd64",
                "osx_arm64",
                "windows_amd64",
                "windows_arm64",
                "windows_amd64_mingw",
                "windows_amd64_rtools",
                "wasm_mvp",
                "wasm_eh",
                "wasm_threads",
            },
        )
        self.assertEqual(config["opt_in_archs"], "")

    def test_pr_without_extension_changes_selects_main_groups_on_linux_amd64(self):
        selection = self._compute_job_selection("pull_request", "feature/my-branch", "duckdb/duckdb")
        self.assertEqual(list(selection.extension_groups), ["core", "cloud", "search", "scanner"])
        for config in selection.extension_groups.values():
            self._assert_linux_amd64_only(config)
        self.assertNotIn("delta", selection.extension_entries.split(","))
        self.assertNotIn("lance", selection.extension_entries.split(","))
        self.assertIn("extensions-build", selection.enabled_jobs)

    def test_pr_extension_files_expand_their_groups_and_keep_linux_amd64_baseline(self):
        cases = [
            (".github/config/extensions/avro.cmake", "cloud"),
            (".github/config/extensions/iceberg.cmake", "cloud"),
            (".github/patches/extensions/glue/deleted.patch", "cloud"),
            (".github/config/extensions/legacy_parser.cmake", "core"),
            (".github/config/extensions/vss.cmake", "search"),
            (".github/config/extensions/mysql_scanner.cmake", "scanner"),
            (".github/config/extensions/delta.cmake", "rust"),
            (".github/config/extensions/lance.cmake", "external"),
            (".github/config/rust_based_extensions.cmake", "rust"),
            (".github/config/external_extensions.cmake", "external"),
        ]
        for filename, group in cases:
            with self.subTest(filename=filename):
                selection = self._compute_job_selection(
                    "pull_request",
                    "feature/my-branch",
                    "duckdb/duckdb",
                    changed_keys={"extensions", "github", "tests"},
                    changed_extension_files=[filename],
                )
                expected_groups = ["core", "cloud", "search", "scanner"]
                if group not in expected_groups:
                    expected_groups.append(group)
                self.assertEqual(list(selection.extension_groups), expected_groups)
                for main_group in job_stages.MAIN_EXTENSION_GROUPS:
                    config = selection.extension_groups[main_group]
                    if main_group == group:
                        self.assertNotIn("default_exclude_archs", config)
                        self.assertEqual(config["opt_in_archs"], "windows_arm64;linux_arm64_musl")
                    else:
                        self._assert_linux_amd64_only(config)
                if group not in job_stages.MAIN_EXTENSION_GROUPS:
                    self.assertEqual(selection.extension_groups[group]["toolchain"], "rust")
                    self.assertEqual(
                        selection.extension_groups[group]["default_exclude_archs"],
                        job_stages.RUST_EXTENSION_EXCLUDE_ARCHS,
                    )

    def test_pr_extension_groups_are_unioned_and_keep_architecture_settings(self):
        selection = self._compute_job_selection(
            "pull_request",
            "feature/my-branch",
            "duckdb/duckdb",
            changed_keys={"extensions"},
            changed_extension_files=[
                ".github/config/extensions/iceberg.cmake",
                ".github/patches/extensions/iceberg/deleted.patch",
                ".github/config/extensions/spatial.cmake",
                ".github/config/core.cmake",
            ],
        )
        self.assertEqual(list(selection.extension_groups), ["core", "cloud", "search", "scanner"])
        self._assert_linux_amd64_only(selection.extension_groups["scanner"])
        for group in ["core", "cloud", "search"]:
            self.assertNotIn("default_exclude_archs", selection.extension_groups[group])
        self.assertEqual(selection.reduced_ci_mode, "disabled")
        self.assertTrue(selection.windows_full_matrix)
        self.assertEqual(selection.extension_opt_in_archs, "windows_arm64;linux_arm64_musl")
        self.assertEqual(
            selection.extension_groups["cloud"],
            {
                "config": "duckdb/.github/config/cloud.cmake",
                "extra_toolchains": "unixodbc;parser_tools",
                "opt_in_archs": "windows_arm64;linux_arm64_musl",
                "toolchain": "main",
            },
        )

    def test_core_group_requires_only_parser_tools(self):
        for expanded_groups in ([], list(job_stages.MAIN_EXTENSION_GROUPS)):
            with self.subTest(expanded_groups=expanded_groups):
                groups = job_stages.configure_extension_groups(
                    list(job_stages.MAIN_EXTENSION_GROUPS), expanded_groups, "windows_arm64;osx_amd64"
                )
                self.assertEqual(groups["core"]["extra_toolchains"], "parser_tools")
                for group in ("cloud", "search", "scanner"):
                    self.assertEqual(groups[group]["extra_toolchains"], "unixodbc;parser_tools")

    def test_shared_unknown_or_missing_extension_files_select_all_groups(self):
        for files in [
            [".github/config/in_tree_extensions.cmake"],
            [".github/config/out_of_tree_extensions.cmake"],
            [".github/config/extensions/removed_extension.cmake"],
            [".github/patches/extensions/unknown/deleted.patch"],
            [],
        ]:
            with self.subTest(files=files), redirect_stderr(StringIO()):
                selection = self._compute_job_selection(
                    "pull_request",
                    "feature/my-branch",
                    "duckdb/duckdb",
                    changed_keys={"extensions"},
                    changed_extension_files=files,
                )
                self.assertEqual(list(selection.extension_groups), list(job_stages.EXTENSION_GROUP_CONFIGS))
                for group in job_stages.MAIN_EXTENSION_GROUPS:
                    self.assertNotIn("default_exclude_archs", selection.extension_groups[group])

    def test_non_pr_events_select_all_groups_without_enabling_jobs(self):
        for event in ["push", "merge_group", "workflow_dispatch"]:
            with self.subTest(event=event):
                selection = self._compute_job_selection(
                    event,
                    "feature/my-branch",
                    "duckdb/duckdb",
                    run_all=False,
                    changed_keys={"extensions"},
                    changed_extension_files=[".github/config/extensions/iceberg.cmake"],
                )
                self.assertEqual(list(selection.extension_groups), list(job_stages.EXTENSION_GROUP_CONFIGS))
                for group in job_stages.MAIN_EXTENSION_GROUPS:
                    self.assertNotIn("default_exclude_archs", selection.extension_groups[group])
                self.assertEqual(selection.extension_groups["rust"]["toolchain"], "rust")
                self.assertEqual(
                    selection.extension_groups["rust"]["default_exclude_archs"],
                    job_stages.RUST_EXTENSION_EXCLUDE_ARCHS,
                )
                if event == "merge_group":
                    self.assertNotIn("extensions-build", selection.enabled_jobs)
                    self.assertNotIn("extensions-deploy", selection.enabled_jobs)

    def test_group_selection_is_independent_of_architecture_and_job_overrides(self):
        with mock.patch.dict(os.environ, {"OVERRIDE_REDUCED_CI_MODE": "disabled", "OVERRIDE_JOBS": "linux-relassert"}):
            selection = self._compute_job_selection(
                "pull_request",
                "feature/my-branch",
                "duckdb/duckdb",
                changed_keys={"extensions"},
                changed_extension_files=[".github/config/extensions/iceberg.cmake"],
            )
        self.assertEqual(list(selection.extension_groups), ["core", "cloud", "search", "scanner"])
        for config in selection.extension_groups.values():
            self.assertNotIn("default_exclude_archs", config)
        self.assertEqual(selection.enabled_jobs, ["prepare", "linux-relassert"])

    def test_extension_entries_cover_all_main_groups_on_every_pr(self):
        for files in [
            [],
            [".github/config/extensions/iceberg.cmake"],
            [".github/config/extensions/delta.cmake", ".github/config/extensions/lance.cmake"],
        ]:
            with self.subTest(files=files):
                selection = self._compute_job_selection(
                    "pull_request",
                    "feature/my-branch",
                    "duckdb/duckdb",
                    changed_keys={"extensions"} if files else set(),
                    changed_extension_files=files,
                )
                entries = set(selection.extension_entries.split(","))
                self.assertTrue({"avro", "iceberg", "spatial", "mysql_scanner"} <= entries)
                self.assertTrue({"delta", "unity_catalog", "lance", "vortex"}.isdisjoint(entries))
                if len(files) == 2:
                    self.assertEqual(list(selection.extension_groups), list(job_stages.EXTENSION_GROUP_CONFIGS))
                    for group in job_stages.MAIN_EXTENSION_GROUPS:
                        self._assert_linux_amd64_only(selection.extension_groups[group])
        self.assertNotIn("avro", job_stages.extension_group_members()["core"])

    def test_full_matrix_override_expands_all_scheduled_groups(self):
        for files in [[], [".github/config/extensions/iceberg.cmake"], [".github/config/extensions/delta.cmake"]]:
            with self.subTest(files=files), mock.patch.dict(os.environ, {"OVERRIDE_REDUCED_CI_MODE": "disabled"}):
                selection = self._compute_job_selection(
                    "pull_request",
                    "feature/my-branch",
                    "duckdb/duckdb",
                    changed_keys={"extensions"} if files else set(),
                    changed_extension_files=files,
                )
                expected_groups = ["core", "cloud", "search", "scanner"]
                if files and "delta" in files[0]:
                    expected_groups.append("rust")
                self.assertEqual(list(selection.extension_groups), expected_groups)
                for group in job_stages.MAIN_EXTENSION_GROUPS:
                    self.assertNotIn("default_exclude_archs", selection.extension_groups[group])

    def test_reduced_matrix_override_preserves_baseline_group_restrictions(self):
        with mock.patch.dict(os.environ, {"OVERRIDE_REDUCED_CI_MODE": "enabled"}):
            selection = self._compute_job_selection(
                "pull_request",
                "feature/my-branch",
                "duckdb/duckdb",
                changed_keys={"extensions"},
                changed_extension_files=[".github/config/extensions/iceberg.cmake"],
            )
        self.assertEqual(selection.reduced_ci_mode, "enabled")
        self.assertNotIn("default_exclude_archs", selection.extension_groups["cloud"])
        for group in ["core", "search", "scanner"]:
            self._assert_linux_amd64_only(selection.extension_groups[group])

    def test_main_consumes_changed_extension_file_and_writes_group_yaml(self):
        with tempfile.TemporaryDirectory() as directory:
            output_path = Path(directory) / "outputs"
            files_path = Path(directory) / "changed_extensions.txt"
            files_path.write_text(".github/config/extensions/avro.cmake\n\n", encoding="utf-8")
            argv = [
                "job_stages.py",
                "--event",
                "pull_request",
                "--ref_name",
                "feature/my-branch",
                "--default_branch",
                "main",
                "--changed-keys",
                "extensions",
                "--changed-extensions-file",
                str(files_path),
                "--reduced-ci-mode",
                "enabled",
                "--run-all",
                "true",
                "--runners",
                '{"linux_x64":"runner-x64","linux_arm64":"runner-arm64"}',
                "--runner-provider",
                "namespace",
            ]
            with mock.patch.object(sys, "argv", argv), mock.patch.dict(
                os.environ, {"GITHUB_OUTPUT": str(output_path)}
            ), redirect_stderr(StringIO()):
                self.assertEqual(job_stages.main(), 0)
                outputs = self._read_github_output(output_path.read_text(encoding="utf-8"))
                groups = re.findall(r"^(\w+):$", outputs["extension_groups"], re.MULTILINE)
                self.assertEqual(groups, ["core", "cloud", "search", "scanner"])
                self.assertIn(
                    'cloud:\n'
                    '  config: "duckdb/.github/config/cloud.cmake"\n'
                    '  extra_toolchains: "unixodbc;parser_tools"\n'
                    '  opt_in_archs: "windows_arm64;linux_arm64_musl"\n'
                    '  toolchain: "main"',
                    outputs["extension_groups"],
                )
                self.assertEqual(outputs["extension_groups"].count("  default_exclude_archs:"), 3)
                self.assertIn(
                    f'  default_exclude_archs: "{job_stages.LINUX_AMD64_ONLY_EXCLUDE_ARCHS}"',
                    outputs["extension_groups"],
                )
                self.assertIn("avro", outputs["extension_entries"].split(","))

                files_path.unlink()
                output_path.write_text("", encoding="utf-8")
                self.assertEqual(job_stages.main(), 0)
                outputs = self._read_github_output(output_path.read_text(encoding="utf-8"))
                groups = re.findall(r"^(\w+):$", outputs["extension_groups"], re.MULTILINE)
                self.assertEqual(groups, list(job_stages.EXTENSION_GROUP_CONFIGS))
                self.assertNotIn(job_stages.LINUX_AMD64_ONLY_EXCLUDE_ARCHS, outputs["extension_groups"])

    def _main_workflow_job_ids(self) -> set[str]:
        workflow_path = REPO_ROOT / ".github" / "workflows" / "Main.yml"
        workflow_text = workflow_path.read_text(encoding="utf-8")

        in_jobs = False
        job_ids: set[str] = set()
        for line in workflow_text.splitlines():
            if not in_jobs:
                if line.strip() == "jobs:":
                    in_jobs = True
                continue

            if line and not line.startswith(" "):
                break

            match = re.match(r"^ ([a-zA-Z0-9_-]+):\s*$", line)
            if match:
                job_ids.add(match.group(1))

        self.assertTrue(job_ids, "failed to parse any top-level jobs from .github/workflows/Main.yml")
        return job_ids

    @unittest.skipIf(os.getenv("OVERRIDE_JOBS") is not None, SKIP_IF_OVERRIDE)
    def test_merge_group_minimal_jobs(self):
        selection = self._compute_job_selection(
            "merge_group", "gh-readonly-queue/main/pr-1-abc", "duckdb/duckdb", changed_keys={"osx"}
        )
        required_jobs = {"linux-relassert", "linux-release", "tidy-check", "check-patches"}
        self.assertEqual(set(selection.enabled_jobs), required_jobs)
        self.assertEqual([config["name"] for config in selection.linux_release_matrix], ["amd64 compatibility"])
        self.assertTrue(selection.linux_release_matrix[0]["publish_static"])
        self.assertTrue(selection.linux_release_matrix[0]["test_static"])
        self.assertFalse(selection.save_cache)

    @unittest.skipIf(os.getenv("OVERRIDE_JOBS") is not None, SKIP_IF_OVERRIDE)
    def test_patch_check_enabled_for_prs_and_merge_groups(self):
        for event in ("pull_request", "merge_group"):
            with self.subTest(event=event):
                selection = self._compute_job_selection(event, "feature/my-branch", "duckdb/duckdb")
                self.assertIn("check-patches", selection.enabled_jobs)

    @unittest.skipIf(os.getenv("OVERRIDE_JOBS") is not None, SKIP_IF_OVERRIDE)
    def test_default_branch_includes_nightly_only_jobs(self):
        selection = self._compute_job_selection(
            "push", "v2.0-cyanoptera", "duckdb/duckdb", default_branch="v2.0-cyanoptera"
        )
        self.assertIn("codecov", selection.enabled_jobs)
        self.assertIn("linux-release-tests", selection.enabled_jobs)
        self.assertEqual(selection.enabled_jobs.count("osx"), 1)
        self.assertFalse(selection.save_cache)

        former_default_selection = self._compute_job_selection(
            "push", "main", "duckdb/duckdb", default_branch="v2.0-cyanoptera"
        )
        self.assertNotIn("codecov", former_default_selection.enabled_jobs)
        self.assertIn("osx", former_default_selection.enabled_jobs)

    @unittest.skipIf(os.getenv("OVERRIDE_JOBS") is not None, SKIP_IF_OVERRIDE)
    def test_workflow_dispatch_adds_release_jobs(self):
        for ref_name in ["feature/my-branch", "main"]:
            push_selection = self._compute_job_selection("push", ref_name, "duckdb/duckdb")
            workflow_dispatch_selection = self._compute_job_selection("workflow_dispatch", ref_name, "duckdb/duckdb")
            expected_base_jobs = set(push_selection.enabled_jobs) - {"regression"}
            self.assertTrue(expected_base_jobs.issubset(set(workflow_dispatch_selection.enabled_jobs)))
            self.assertTrue(set(job_stages.RELEASE_JOBS).issubset(set(workflow_dispatch_selection.enabled_jobs)))
            self.assertNotIn("regression", workflow_dispatch_selection.enabled_jobs)
            self.assertIn("linux-release-tests", workflow_dispatch_selection.enabled_jobs)
            self.assertTrue(workflow_dispatch_selection.optimized_release)
            self.assertEqual(
                workflow_dispatch_selection.extension_opt_in_archs,
                "windows_arm64;osx_amd64;linux_amd64_musl;linux_arm64_musl",
            )
            self.assertEqual(len(workflow_dispatch_selection.linux_release_matrix), 4)
            ccache_keys = [config["ccache_key"] for config in workflow_dispatch_selection.linux_release_matrix]
            self.assertEqual(
                ccache_keys,
                [
                    "linux-cli-amd64-glibc",
                    "linux-cli-arm64-glibc",
                    "linux-cli-thinlto-amd64-glibc",
                    "linux-cli-thinlto-arm64-glibc",
                ],
            )
            for key in ccache_keys:
                self.assertFalse(any(other.startswith(f"{key}-") for other in ccache_keys), key)
            self.assertEqual(
                [config["build_artifact"] for config in workflow_dispatch_selection.linux_release_matrix],
                [
                    "linux-release-compat-build",
                    "linux-release-arm64-compat-build",
                    "linux-release-build",
                    "linux-release-arm64-build",
                ],
            )
            self.assertEqual(
                [
                    config["name"]
                    for config in workflow_dispatch_selection.linux_release_matrix
                    if config["is_canonical_build"]
                ],
                ["amd64 optimized", "arm64 optimized"],
            )
            self.assertEqual(
                [config["publish_static"] for config in workflow_dispatch_selection.linux_release_matrix],
                [False, False, True, True],
            )
            self.assertEqual(
                [config["test_static"] for config in workflow_dispatch_selection.linux_release_matrix],
                [False, False, True, True],
            )
            self.assertEqual(
                [config["build_jemalloc"] for config in workflow_dispatch_selection.linux_release_matrix],
                ["1", "1", "1", "1"],
            )
            self.assertEqual(
                [config["publish_source"] for config in workflow_dispatch_selection.linux_release_matrix],
                [True, False, False, False],
            )
            for config in workflow_dispatch_selection.linux_release_matrix[2:]:
                self.assertIn("-DNATIVE_LTO_STATIC_LIBRARIES=1", config["extra_cmake_variables"])
                self.assertNotIn("COMPILER_LAUNCHER=", config["extra_cmake_variables"])
            self.assertTrue(workflow_dispatch_selection.save_cache)

    def test_regular_branch_excludes_main_only_jobs(self):
        selection = self._compute_job_selection("pull_request", "feature/my-branch", "duckdb/duckdb")
        self.assertNotIn("codecov", selection.enabled_jobs)
        self.assertNotIn("osx", selection.enabled_jobs)
        self.assertIn("linux-release-musl", selection.enabled_jobs)
        self.assertIn("linux-release-tests", selection.enabled_jobs)
        self.assertEqual([config["name"] for config in selection.linux_release_matrix], ["amd64 compatibility"])
        self.assertTrue(selection.linux_release_matrix[0]["publish_static"])
        self.assertTrue(selection.linux_release_matrix[0]["test_static"])
        self.assertEqual([config["name"] for config in selection.linux_musl_matrix], ["arm64"])
        self.assertEqual(
            [config["build_artifact"] for config in selection.linux_musl_matrix],
            ["linux-release-musl-arm64-build"],
        )
        self.assertEqual(selection.extension_opt_in_archs, "")
        self.assertFalse(selection.save_cache)

    @unittest.skipIf(os.getenv("OVERRIDE_JOBS") is not None, SKIP_IF_OVERRIDE)
    def test_feature_branch_push_enables_osx_for_full_extension_matrix(self):
        selection = self._compute_job_selection("push", "feature/my-branch", "duckdb/duckdb")
        self.assertIn("extensions-build", selection.enabled_jobs)
        self.assertIn("osx", selection.enabled_jobs)

    @unittest.skipIf(os.getenv("OVERRIDE_JOBS") is not None, SKIP_IF_OVERRIDE)
    def test_full_extension_ci_on_pull_request_builds_prebuilt_dependencies(self):
        selection = self._compute_job_selection(
            "pull_request", "feature/my-branch", "duckdb/duckdb", reduced_ci_mode="disabled"
        )
        self.assertEqual(selection.reduced_ci_mode, "disabled")
        for config in selection.extension_groups.values():
            self.assertNotIn("default_exclude_archs", config)
        self.assertIn("osx", selection.enabled_jobs)
        self.assertEqual(
            [config["name"] for config in selection.linux_release_matrix],
            ["amd64 compatibility", "arm64 compatibility"],
        )
        self.assertEqual(
            [config["artifact_suffix"] for config in selection.linux_release_matrix],
            ["linux-amd64", "linux-arm64"],
        )

    @unittest.skipIf(os.getenv("OVERRIDE_JOBS") is not None, SKIP_IF_OVERRIDE)
    def test_osx_changed_key_enables_osx(self):
        for event_name in ["push", "pull_request"]:
            selection = self._compute_job_selection(
                event_name, "feature/my-branch", "duckdb/duckdb", changed_keys={"osx"}
            )
            self.assertIn("osx", selection.enabled_jobs)

    @unittest.skipIf(os.getenv("OVERRIDE_JOBS") is not None, SKIP_IF_OVERRIDE)
    def test_extension_changes_enable_osx(self):
        for event_name in ["push", "pull_request"]:
            selection = self._compute_job_selection(
                event_name, "feature/my-branch", "duckdb/duckdb", changed_keys={"extensions"}
            )
            self.assertIn("osx", selection.enabled_jobs)
            self.assertEqual(selection.reduced_ci_mode, "disabled")
            self.assertEqual(
                selection.extension_opt_in_archs,
                "windows_arm64;linux_arm64_musl" if event_name == "pull_request" else "",
            )
        self.assertEqual(
            [config["name"] for config in selection.linux_release_matrix],
            ["amd64 compatibility", "arm64 compatibility"],
        )

    def test_windows_full_matrix_selection(self):
        regular_pr = self._compute_job_selection("pull_request", "feature/my-branch", "duckdb/duckdb")
        self.assertFalse(regular_pr.windows_full_matrix)

        extension_pr = self._compute_job_selection(
            "pull_request", "feature/my-branch", "duckdb/duckdb", changed_keys={"extensions"}
        )
        self.assertTrue(extension_pr.windows_full_matrix)

        push = self._compute_job_selection("push", "feature/my-branch", "duckdb/duckdb")
        self.assertTrue(push.windows_full_matrix)

        reduced_dispatch = self._compute_job_selection(
            "workflow_dispatch", "feature/my-branch", "duckdb/duckdb", run_all=False
        )
        self.assertFalse(reduced_dispatch.windows_full_matrix)

        full_dispatch = self._compute_job_selection(
            "workflow_dispatch", "feature/my-branch", "duckdb/duckdb", run_all=True
        )
        self.assertTrue(full_dispatch.windows_full_matrix)

        default_branch_dispatch = self._compute_job_selection(
            "workflow_dispatch", "main", "duckdb/duckdb", run_all=False
        )
        self.assertTrue(default_branch_dispatch.windows_full_matrix)

        fork_pr = self._compute_job_selection("pull_request", "feature/my-branch", "somefork/duckdb")
        self.assertTrue(fork_pr.windows_full_matrix)

    @unittest.skipIf(os.getenv("OVERRIDE_JOBS") is not None, SKIP_IF_OVERRIDE)
    def test_workflow_dispatch_with_skipped_tests_includes_optimized_release(self):
        selection = self._compute_job_selection("workflow_dispatch", "main", "duckdb/duckdb", skip_tests=True)
        self.assertIn("linux-release", selection.enabled_jobs)
        self.assertNotIn("linux-release-tests", selection.enabled_jobs)
        self.assertIn("osx", selection.enabled_jobs)
        self.assertIn("codecov", selection.enabled_jobs)
        self.assertTrue(selection.optimized_release)
        self.assertEqual(
            [config["name"] for config in selection.linux_release_matrix],
            ["amd64 compatibility", "arm64 compatibility", "amd64 optimized", "arm64 optimized"],
        )
        self.assertEqual(
            [config["build_artifact"] for config in selection.linux_release_matrix],
            [
                "linux-release-compat-build",
                "linux-release-arm64-compat-build",
                "linux-release-build",
                "linux-release-arm64-build",
            ],
        )
        self.assertEqual(
            [config["ccache_key"] for config in selection.linux_release_matrix[:2]],
            ["linux-cli-amd64-glibc", "linux-cli-arm64-glibc"],
        )
        self.assertEqual(
            [config["name"] for config in selection.linux_release_matrix if config["is_canonical_build"]],
            ["amd64 optimized", "arm64 optimized"],
        )

    def test_fork_saves_cache(self):
        selection = self._compute_job_selection("pull_request", "feature/my-branch", "somefork/duckdb")
        self.assertTrue(selection.save_cache)

    def test_parse_changed_keys(self):
        parsed = job_stages.parse_changed_keys(" tEsts_slow,extensions\\\ngithub tests_slow ")
        self.assertEqual(parsed, {"tests_slow", "extensions", "github"})

    def test_parse_runners(self):
        self.assertEqual(
            job_stages.parse_runners('{"linux_x64":"runner-x64","linux_arm64":"runner-arm64"}'),
            {"linux_x64": "runner-x64", "linux_arm64": "runner-arm64"},
        )
        with self.assertRaises(ValueError):
            job_stages.parse_runners('["runner-x64"]')
        with self.assertRaises(ValueError):
            job_stages.parse_runners('{"linux_x64":"runner-x64"}')

    def test_merge_group_namespace_runner_priority(self):
        selection = self._compute_job_selection(
            "merge_group",
            "gh-readonly-queue/main/pr-1-abc",
            "duckdb/duckdb",
            runner_provider="namespace",
        )
        self.assertEqual(
            selection.runners,
            {
                "linux_x64": "runner-x64;job.priority=2",
                "linux_x64_8xlarge": "runner-x64-8xlarge;job.priority=2",
                "linux_arm64": "runner-arm64;job.priority=2",
            },
        )
        self.assertEqual(selection.linux_release_matrix[0]["runner"], "runner-x64-8xlarge;job.priority=2")

        pull_request_selection = self._compute_job_selection(
            "pull_request", "feature/my-branch", "duckdb/duckdb", runner_provider="namespace"
        )
        self.assertEqual(pull_request_selection.runners["linux_x64"], "runner-x64")
        self.assertEqual(pull_request_selection.linux_release_matrix[0]["runner"], "runner-x64-8xlarge")

        github_selection = self._compute_job_selection(
            "merge_group", "gh-readonly-queue/main/pr-1-abc", "somefork/duckdb", runner_provider="github"
        )
        self.assertEqual(github_selection.runners["linux_x64"], "runner-x64")
        self.assertEqual(github_selection.linux_release_matrix[0]["runner"], "runner-x64-8xlarge")

    def test_release_runner_selection(self):
        for event_name in ["pull_request", "push", "workflow_dispatch"]:
            with self.subTest(event_name=event_name):
                selection = self._compute_job_selection(event_name, "main", "duckdb/duckdb")
                for config in selection.linux_release_matrix:
                    expected_runner = "runner-x64-8xlarge" if config["arch"] == "amd64" else "runner-arm64"
                    self.assertEqual(config["runner"], expected_runner)
                for config in selection.linux_musl_matrix:
                    expected_runner = "runner-x64" if config["arch"] == "amd64" else "runner-arm64"
                    self.assertEqual(config["runner"], expected_runner)

    def test_release_runner_selection_with_legacy_map(self):
        selection_input = job_stages.JobSelectionInput(
            event_name="workflow_dispatch",
            ref_name="main",
            default_branch="main",
            repository="somefork/duckdb",
            skip_tests=False,
            changed_keys=set(),
            reduced_ci_mode="disabled",
            run_all=True,
            runners={"linux_x64": "ubuntu-latest", "linux_arm64": "ubuntu-24.04-arm"},
        )
        matrix = job_stages.linux_release_matrix(selection_input, optimized_release=True, full_extension_matrix=True)
        self.assertEqual(
            [config["runner"] for config in matrix],
            ["ubuntu-latest", "ubuntu-24.04-arm", "ubuntu-latest", "ubuntu-24.04-arm"],
        )

    def test_writes_github_output(self):
        selection = job_stages.JobSelection(
            enabled_jobs=["linux-relassert"],
            save_cache=False,
            reduced_ci_mode="enabled",
            windows_full_matrix=False,
        )
        with tempfile.NamedTemporaryFile(mode="w+", encoding="utf-8", delete=False) as tmp:
            output_path = tmp.name
        try:
            with open(output_path, "a", encoding="utf-8") as f:
                job_stages.write_outputs(selection, f)
            with open(output_path, "r", encoding="utf-8") as f:
                lines = [line.strip() for line in f.readlines() if line.strip()]
        finally:
            os.unlink(output_path)

        self.assertEqual(lines[0], "enabled_jobs=[\"linux-relassert\"]")
        self.assertEqual(lines[1], "save_cache=false")
        self.assertEqual(lines[2], "optimized_release=false")
        self.assertEqual(lines[3], "reduced_ci_mode=enabled")
        self.assertEqual(lines[4], "windows_full_matrix=false")
        self.assertEqual(lines[5], "extension_opt_in_archs=")
        self.assertEqual(lines[6], "runners={}")
        self.assertEqual(lines[7], "linux_release_matrix=[]")
        self.assertEqual(lines[8], "linux_musl_matrix=[]")
        self.assertEqual(lines[9], "extension_entries=")
        self.assertEqual(lines[10], "extension_groups<<EXTENSION_GROUPS")
        self.assertEqual(lines[11], "EXTENSION_GROUPS")

    def test_reduced_ci_mode_override(self):
        self.assertEqual(job_stages.resolve_reduced_ci_mode("enabled", "disabled"), "disabled")
        self.assertEqual(job_stages.resolve_reduced_ci_mode("disabled", "enabled"), "enabled")
        self.assertEqual(
            job_stages.resolve_reduced_ci_mode("enabled", event_name="pull_request", changed_keys={"extensions"}),
            "disabled",
        )
        self.assertEqual(
            job_stages.resolve_reduced_ci_mode(
                "enabled", "enabled", event_name="pull_request", changed_keys={"extensions"}
            ),
            "enabled",
        )
        with self.assertRaisesRegex(ValueError, "must be enabled or disabled"):
            job_stages.resolve_reduced_ci_mode("enabled", "auto")

    @unittest.skipIf(os.getenv("OVERRIDE_JOBS") is not None, SKIP_IF_OVERRIDE)
    def test_main_prints_and_writes_outputs(self):
        with tempfile.NamedTemporaryFile(mode="w+", encoding="utf-8", delete=False) as tmp:
            output_path = tmp.name

        old_env = os.environ.get("GITHUB_OUTPUT")
        old_reduced_ci_override = os.environ.get("OVERRIDE_REDUCED_CI_MODE")
        old_argv = sys.argv
        try:
            os.environ["GITHUB_OUTPUT"] = output_path
            os.environ["OVERRIDE_REDUCED_CI_MODE"] = "disabled"
            sys.argv = [
                "job_stages.py",
                "--event",
                "merge_group",
                "--ref_name",
                "gh-readonly-queue/main/pr-1-abc",
                "--default_branch",
                "v2.0-cyanoptera",
                "--repository",
                "duckdb/duckdb",
                "--reduced-ci-mode",
                "enabled",
                "--run-all",
                "true",
                "--runners",
                '{"linux_x64":"runner-x64","linux_arm64":"runner-arm64"}',
                "--runner-provider",
                "namespace",
            ]
            rc = job_stages.main()
            self.assertEqual(rc, 0)
            with open(output_path, "r", encoding="utf-8") as f:
                out = f.read()
            self.assertIn("enabled_jobs=", out)
            self.assertIn("save_cache=false", out)
            self.assertIn("reduced_ci_mode=disabled", out)
            self.assertIn("extension_opt_in_archs=", out)
            payload = out.splitlines()[0].split("=", 1)[1]
            selected_jobs = json.loads(payload)
            required_jobs = {"linux-relassert", "linux-release", "tidy-check", "check-patches"}
            self.assertEqual(set(selected_jobs), required_jobs)
            output_values = self._read_github_output(out)
            release_matrix = json.loads(output_values["linux_release_matrix"])
            self.assertEqual(release_matrix[0]["runner"], "runner-x64;job.priority=2")
        finally:
            sys.argv = old_argv
            if old_env is None:
                os.environ.pop("GITHUB_OUTPUT", None)
            else:
                os.environ["GITHUB_OUTPUT"] = old_env
            if old_reduced_ci_override is None:
                os.environ.pop("OVERRIDE_REDUCED_CI_MODE", None)
            else:
                os.environ["OVERRIDE_REDUCED_CI_MODE"] = old_reduced_ci_override
            os.unlink(output_path)

    def test_job_selection_override_adds_prepare(self):
        old_value = os.environ.get("OVERRIDE_JOBS")
        try:
            os.environ["OVERRIDE_JOBS"] = "extensions-build extensions-deploy extensions-install"
            selection = self._compute_job_selection("pull_request", "feature/my-branch", "duckdb/duckdb")
            self.assertEqual(
                selection.enabled_jobs,
                ["prepare", "extensions-build", "extensions-deploy", "extensions-install"],
            )
        finally:
            if old_value is None:
                os.environ.pop("OVERRIDE_JOBS", None)
            else:
                os.environ["OVERRIDE_JOBS"] = old_value

    def test_job_selection_override_invalid_job_raises(self):
        old_value = os.environ.get("OVERRIDE_JOBS")
        try:
            os.environ["OVERRIDE_JOBS"] = "extensions-deploy,not-a-job"
            with self.assertRaises(ValueError):
                self._compute_job_selection("pull_request", "feature/my-branch", "duckdb/duckdb")
        finally:
            if old_value is None:
                os.environ.pop("OVERRIDE_JOBS", None)
            else:
                os.environ["OVERRIDE_JOBS"] = old_value

    def test_merge_group_can_override_release_tests(self):
        with mock.patch.dict(os.environ, {"OVERRIDE_JOBS": "linux-release linux-release-tests"}):
            selection = self._compute_job_selection("merge_group", "gh-readonly-queue/main/pr-1-abc", "duckdb/duckdb")
        self.assertEqual(selection.enabled_jobs, ["prepare", "linux-release", "linux-release-tests"])

    def test_patch_check_can_be_selected_by_override(self):
        with mock.patch.dict(os.environ, {"OVERRIDE_JOBS": "check-patches"}):
            selection = self._compute_job_selection("merge_group", "gh-readonly-queue/main/pr-1-abc", "duckdb/duckdb")
        self.assertEqual(selection.enabled_jobs, ["prepare", "check-patches"])

    def test_all_jobs_matches_main_workflow(self):
        workflow_jobs = self._main_workflow_job_ids()
        missing_in_workflow = job_stages.ALL_JOBS - workflow_jobs
        missing_in_job_stages = workflow_jobs - job_stages.ALL_JOBS

        self.assertFalse(
            missing_in_workflow,
            f"jobs listed in job_stages.ALL_JOBS but missing from Main.yml: {sorted(missing_in_workflow)}",
        )
        self.assertFalse(
            missing_in_job_stages,
            f"jobs in Main.yml but missing from job_stages.ALL_JOBS: {sorted(missing_in_job_stages)}",
        )

    def test_summary_needs_all_other_jobs(self):
        workflow_path = REPO_ROOT / ".github" / "workflows" / "Main.yml"
        workflow_text = workflow_path.read_text(encoding="utf-8")
        workflow_jobs = self._main_workflow_job_ids()

        lines = workflow_text.splitlines()
        in_summary = False
        in_needs = False
        summary_needs: set[str] = set()

        for line in lines:
            if not in_summary:
                if re.match(r"^ summary:\s*$", line):
                    in_summary = True
                continue

            # Leave summary block on next top-level job.
            if re.match(r"^ [a-zA-Z0-9_-]+:\s*$", line):
                break

            if not in_needs:
                if re.match(r"^\s+needs:\s*$", line):
                    in_needs = True
                continue

            need_match = re.match(r"^\s+-\s+([a-zA-Z0-9_-]+)\s*$", line)
            if need_match:
                summary_needs.add(need_match.group(1))
                continue

            if re.match(r"^\s+steps:\s*$", line):
                break

        self.assertTrue(in_summary, "failed to locate 'summary' job in Main.yml")
        self.assertTrue(in_needs, "failed to locate summary.needs in Main.yml")

        expected_needs = workflow_jobs - {"summary"}
        missing_from_summary = expected_needs - summary_needs
        extra_in_summary = summary_needs - expected_needs

        self.assertFalse(
            missing_from_summary,
            f"summary.needs is missing jobs from Main.yml: {sorted(missing_from_summary)}",
        )
        self.assertFalse(
            extra_in_summary,
            f"summary.needs references unknown jobs: {sorted(extra_in_summary)}",
        )

    def _run_summary_status_check(self, results: dict[str, str]) -> subprocess.CompletedProcess[str]:
        workflow_path = REPO_ROOT / ".github" / "workflows" / "Main.yml"
        commands = [
            command
            for _, command in self._extract_run_commands(workflow_path.read_text(encoding="utf-8"))
            if "NEEDS_JSON='${{ toJSON(needs) }}'" in command
        ]
        self.assertEqual(len(commands), 1, "failed to locate the Summary status check")
        needs = {job_id: {"result": result} for job_id, result in results.items()}
        command = commands[0].replace("${{ toJSON(needs) }}", json.dumps(needs))
        return subprocess.run(
            ["bash", "-e", "-o", "pipefail", "-c", command],
            capture_output=True,
            text=True,
        )

    @unittest.skipUnless(shutil.which("bash") and shutil.which("jq"), "requires Bash and jq")
    def test_summary_requires_successful_prepare(self):
        for prepare_result in ("failure", "cancelled", "skipped", None):
            with self.subTest(prepare_result=prepare_result):
                results = {job_id: "skipped" for job_id in self._main_workflow_job_ids() - {"summary", "prepare"}}
                if prepare_result is not None:
                    results["prepare"] = prepare_result
                proc = self._run_summary_status_check(results)
                self.assertNotEqual(proc.returncode, 0)
                self.assertIn("The prepare job did not succeed.", proc.stdout)

    @unittest.skipUnless(shutil.which("bash") and shutil.which("jq"), "requires Bash and jq")
    def test_summary_allows_intentionally_skipped_jobs(self):
        results = {job_id: "skipped" for job_id in self._main_workflow_job_ids() - {"summary"}}
        results.update(
            {"prepare": "success", "linux-relassert": "success", "linux-release": "success", "tidy-check": "success"}
        )
        proc = self._run_summary_status_check(results)
        self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)

    @unittest.skipUnless(shutil.which("bash") and shutil.which("jq"), "requires Bash and jq")
    def test_summary_rejects_failed_or_cancelled_jobs(self):
        for job_id in ("linux-release-tests", "check-patches"):
            for job_result in ("failure", "cancelled"):
                with self.subTest(job_id=job_id, job_result=job_result):
                    results = {job: "success" for job in self._main_workflow_job_ids() - {"summary"}}
                    results[job_id] = job_result
                    proc = self._run_summary_status_check(results)
                    self.assertNotEqual(proc.returncode, 0)
                    self.assertIn(f"{job_id}: {job_result}", proc.stdout)

    def test_workflow_unittest_commands_use_wrapped_runner(self):
        violations: list[str] = []

        for workflow_path in self._workflow_paths():
            workflow_text = workflow_path.read_text(encoding="utf-8")
            for line_no, command in self._extract_run_commands(workflow_text):
                if not self._has_direct_unittest_invocation(command):
                    continue
                if re.search(r"(?:^|[\s\"'])\.?/build/[^/\s\"']+/test/run(?:$|[\s\"'])", command):
                    continue
                snippet = " ".join(command.strip().split())
                if len(snippet) > 180:
                    snippet = snippet[:177] + "..."
                violations.append(f"{workflow_path.relative_to(REPO_ROOT)}:{line_no}: {snippet}")

        if violations:
            formatted = "\n\n".join(f"- {entry}" for entry in violations)
            self.fail(
                "workflow `run:` commands using `unittest` must use `build/*/test/run` as test runner:\n\n" + formatted
            )


if __name__ == "__main__":
    unittest.main()
