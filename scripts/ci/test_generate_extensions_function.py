#!/usr/bin/env python3

import re
import os
import runpy
import sys
import tempfile
import subprocess
import unittest
from contextlib import redirect_stderr
from io import StringIO
from pathlib import Path
from unittest import mock

REPO_ROOT = Path(__file__).resolve().parents[2]


class ExtensionEntriesTest(unittest.TestCase):
    CLOUD_EXTENSIONS = {"avro", "aws", "azure", "ducklake", "glue", "httpfs", "iceberg", "json", "parquet"}
    ENTRY_FIELDS = (
        "functions",
        "function_overloads",
        "settings",
        "secret_types",
        "external_resource_types",
        "types",
        "collations",
    )

    @classmethod
    def setUpClass(cls):
        with mock.patch.object(sys, "argv", ["generate_extensions_function.py"]), mock.patch("os.chdir"):
            namespace = runpy.run_path(str(REPO_ROOT / "scripts" / "generate_extensions_function.py"))
        cls.generator = namespace["main"].__globals__

    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        self.repository = self.root / "repository"
        self.repository.mkdir()
        self.shell = self.root / "duckdb"
        self.shell.touch()
        self.header = self.root / "extension_entries.hpp"
        self.header.write_text(
            (REPO_ROOT / self.generator["HEADER_PATH"]).read_text(encoding="utf-8"), encoding="utf-8"
        )
        self.original = self.generator["ParsedEntries"](self.header)
        self.queried_extensions = []

    def loaded_extensions(self, sql):
        return re.findall(r"LOAD '[^']*/([^/']+)\.duckdb_extension';", sql)

    def functions(self, sql=""):
        loaded = self.loaded_extensions(sql)
        if loaded:
            self.queried_extensions.append(loaded[-1])
        extensions = set(loaded)
        keys = {key for key, value in self.original.functions.items() if value.extension in extensions}
        overloads = {
            key: [self.generator["FunctionOverload"](key.name, key.type, (), (), self.generator["LogicalType"]("ANY"))]
            for key in keys
        }
        for key, values in self.original.function_overloads.items():
            matches = [value for value in values if value.extension in extensions]
            if matches:
                keys.add(key)
                overloads[key] = matches
        return keys, overloads

    def names(self, field):
        def query(sql=""):
            extensions = set(self.loaded_extensions(sql))
            return {key for key, value in getattr(self.original, field).items() if value.extension in extensions}

        return query

    def types_and_collations(self, sql=""):
        loaded = self.loaded_extensions(sql)
        return {("type", name) for name, owner in self.original.types.items() if owner in loaded} | {
            ("collation", name) for name, owner in self.original.collations.items() if owner in loaded
        }

    def regenerate(self, extensions, artifacts=None, functions=None, types_and_collations=None, validate=False):
        for name in extensions if artifacts is None else artifacts:
            (self.repository / f"{name}.duckdb_extension").touch()
        args = self.generator["argparse"].Namespace(
            extensions=",".join(sorted(extensions)),
            extension_repository=str(self.repository),
            shell=str(self.shell),
            validate=validate,
        )
        overrides = {
            "args": args,
            "DUCKDB_PATH": str(self.shell),
            "HEADER_PATH": str(self.header),
            "get_functions": functions or self.functions,
            "get_settings": self.names("settings"),
            "get_secret_types": self.names("secret_types"),
            "get_external_resource_types": self.names("external_resource_types"),
            "get_types_and_collations": types_and_collations or self.types_and_collations,
        }
        with mock.patch.dict(self.generator, overrides), redirect_stderr(StringIO()):
            self.generator["main"]()
        return self.generator["ParsedEntries"](self.header)

    def test_cloud_subset_preserves_other_entries_and_processes_dependencies_once(self):
        regenerated = self.regenerate(self.CLOUD_EXTENSIONS)
        for field in self.ENTRY_FIELDS:
            with self.subTest(field=field):
                self.assertEqual(getattr(regenerated, field), getattr(self.original, field))
        self.assertEqual(sorted(self.queried_extensions), sorted(self.CLOUD_EXTENSIONS))

    def test_subset_regeneration_detects_added_and_removed_functions(self):
        new_function = self.generator["Function"]("new_avro_function", self.generator["CatalogType"].TABLE)

        def functions(sql=""):
            if not self.loaded_extensions(sql):
                return set(), {}
            overload = self.generator["FunctionOverload"](
                new_function.name, new_function.type, (), (), self.generator["LogicalType"]("ANY")
            )
            return {new_function}, {new_function: [overload]}

        regenerated = self.regenerate({"avro"}, functions=functions)
        self.assertEqual(regenerated.functions[new_function].extension, "avro")
        self.assertNotIn(
            self.generator["Function"]("read_avro", self.generator["CatalogType"].TABLE), regenerated.functions
        )
        self.assertEqual(
            {key: value for key, value in regenerated.functions.items() if value.extension != "avro"},
            {key: value for key, value in self.original.functions.items() if value.extension != "avro"},
        )

    def test_refresh_replaces_dependency_entries_and_excludes_builtins(self):
        def names(sql=""):
            loaded = self.loaded_extensions(sql)
            result = {("type", "integer"), ("collation", "nocase")}
            if "parquet" in loaded:
                result.add(("type", "new_name"))
            if "iceberg" in loaded:
                result.add(("collation", "new_name"))
            return result

        artifacts = {"iceberg", "avro", "parquet"}
        refreshed = self.regenerate({"iceberg"}, artifacts=artifacts, types_and_collations=names)
        expected_types = {name: owner for name, owner in self.original.types.items() if owner not in artifacts}
        expected_types["new_name"] = "parquet"
        self.assertEqual(refreshed.types, expected_types)
        self.assertEqual(refreshed.collations, {**self.original.collations, "new_name": "iceberg"})
        self.assertCountEqual(self.queried_extensions, ["avro", "parquet", "iceberg"])

    def test_validate_detects_stale_types_and_collations(self):
        self.regenerate({"json"}, validate=True)
        for kind in ("type", "collation"):
            with self.subTest(kind=kind):

                def names(sql=""):
                    result = self.types_and_collations(sql)
                    if self.loaded_extensions(sql):
                        result.add((kind, "new_name"))
                    return result

                with self.assertRaises(SystemExit) as error:
                    self.regenerate({"json"}, types_and_collations=names, validate=True)
                self.assertEqual(error.exception.code, 1)

    def test_refresh_detects_conflicting_type_owners(self):
        def names(sql=""):
            return {("type", "inet")} if self.loaded_extensions(sql) else set()

        with self.assertRaisesRegex(ValueError, "Ambiguous autoload entry for type 'inet': inet and json"):
            self.regenerate({"json"}, types_and_collations=names)

    def test_quoted_identifier_survives_partial_refresh(self):
        name = 'a "quoted", \\type'

        def names(sql=""):
            return {("type", name)} if self.loaded_extensions(sql) else set()

        self.regenerate({"json"}, types_and_collations=names)
        self.assertEqual(self.regenerate({"icu"}).types[name], "json")

    def test_missing_expected_artifact_fails_without_rewriting_header(self):
        original_content = self.header.read_text(encoding="utf-8")
        with self.assertRaises(SystemExit) as error:
            self.regenerate(self.CLOUD_EXTENSIONS, artifacts=self.CLOUD_EXTENSIONS - {"avro"})
        self.assertEqual(error.exception.code, 1)
        self.assertEqual(self.header.read_text(encoding="utf-8"), original_content)

    def test_missing_dependency_fails(self):
        with self.assertRaises(SystemExit) as error:
            self.regenerate({"iceberg"})
        self.assertEqual(error.exception.code, 1)

    def test_absolute_shell_path_is_preserved(self):
        shell = self.root / "shell with spaces" / "duckdb"
        with mock.patch.object(sys, "argv", ["generate_extensions_function.py", "--shell", str(shell)]), mock.patch(
            "os.chdir"
        ):
            namespace = runpy.run_path(str(REPO_ROOT / "scripts" / "generate_extensions_function.py"))
        self.assertEqual(Path(namespace["DUCKDB_PATH"]), shell)

    def test_query_disables_builtin_loading_and_passes_sql_as_an_argument(self):
        sql = """SELECT 'quotes " and $()' AS value;"""
        process = subprocess.CompletedProcess([], 0, stdout='value\n"quotes "" and $()"\n', stderr="")
        with mock.patch.dict(self.generator, {"DUCKDB_PATH": "/shell path/duckdb"}), mock.patch(
            "subprocess.run", return_value=process
        ) as run:
            rows = self.generator["get_query"](sql, "LOAD 'extension path';")
        self.assertEqual(rows, [{"value": 'quotes " and $()'}])
        command = run.call_args.args[0]
        self.assertEqual(command[0], "/shell path/duckdb")
        self.assertIn("-no-builtin-extensions", command)
        self.assertEqual(command[-1], "LOAD 'extension path';" + sql)
        self.assertNotIn("shell", run.call_args.kwargs)

    def test_query_failure_reports_exit_code_and_stderr(self):
        process = subprocess.CompletedProcess([], 7, stdout="partial output", stderr="extension dependency is missing")
        with mock.patch("subprocess.run", return_value=process):
            with self.assertRaisesRegex(RuntimeError, "exit 7") as error:
                self.generator["get_query"]("SELECT 42;", "")
        self.assertIn("extension dependency is missing", str(error.exception))
        self.assertIn("partial output", str(error.exception))

    def test_empty_query_output_fails_with_the_query(self):
        process = subprocess.CompletedProcess([], 0, stdout="", stderr="")
        with mock.patch("subprocess.run", return_value=process):
            with self.assertRaisesRegex(RuntimeError, "no CSV header") as error:
                self.generator["get_query"]("SELECT 42;", "")
        self.assertIn("SELECT 42", str(error.exception))

    @unittest.skipUnless(os.environ.get("DUCKDB_TEST_BINARY"), "requires DUCKDB_TEST_BINARY")
    def test_shell_catalog_baseline_excludes_json_until_explicit_load(self):
        shell = Path(os.environ["DUCKDB_TEST_BINARY"]).resolve()
        with mock.patch.dict(self.generator, {"DUCKDB_PATH": str(shell)}):
            baseline, _ = self.generator["get_functions"]()
            loaded, _ = self.generator["get_functions"]("LOAD json;")
        read_json = self.generator["Function"]("read_json", self.generator["CatalogType"].TABLE)
        self.assertNotIn(read_json, baseline)
        self.assertIn(read_json, loaded)

    @unittest.skipUnless(os.environ.get("DUCKDB_TEST_BINARY"), "requires DUCKDB_TEST_BINARY")
    def test_shell_catalog_exposes_extension_types_and_collations(self):
        shell = Path(os.environ["DUCKDB_TEST_BINARY"]).resolve()
        with mock.patch.dict(self.generator, {"DUCKDB_PATH": str(shell)}):
            baseline = self.generator["get_types_and_collations"]()
            loaded = self.generator["get_types_and_collations"]("LOAD parquet; LOAD icu;")
        added = loaded - baseline
        self.assertIn(("type", "parquet_variant"), added)
        self.assertIn(("collation", "icu_noaccent"), added)
        self.assertNotIn(("collation", "nocase"), added)

    @unittest.skipUnless(os.environ.get("DUCKDB_TEST_BINARY"), "requires DUCKDB_TEST_BINARY")
    def test_shell_catalog_excludes_placeholders_and_exposes_shared_extension_overloads(self):
        shell = Path(os.environ["DUCKDB_TEST_BINARY"]).resolve()
        age = self.generator["Function"]("age", self.generator["CatalogType"].SCALAR)
        with mock.patch.dict(self.generator, {"DUCKDB_PATH": str(shell)}):
            baseline, _ = self.generator["get_functions"]()
            core, core_overloads = self.generator["get_functions"]("LOAD core_functions;")
            icu, icu_overloads = self.generator["get_functions"]("LOAD icu;")
        self.assertNotIn(age, baseline)
        self.assertIn(age, core)
        self.assertIn(age, icu)
        self.assertEqual(
            {overload.parameter_types for overload in core_overloads[age]},
            {
                (self.generator["LogicalType"]("TIMESTAMP"),),
                (self.generator["LogicalType"]("TIMESTAMP"), self.generator["LogicalType"]("TIMESTAMP")),
            },
        )
        self.assertEqual(
            {overload.parameter_types for overload in icu_overloads[age]},
            {
                (self.generator["LogicalType"]("TIMESTAMPTZ"),),
                (self.generator["LogicalType"]("TIMESTAMPTZ"), self.generator["LogicalType"]("TIMESTAMPTZ")),
            },
        )


if __name__ == "__main__":
    unittest.main()
