"""Load independent SQL statements using the selected build's shared library."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import ctypes
from pathlib import Path
import subprocess
import sys

if __package__:
    from .local_extensions import extension_loading_args
else:
    from local_extensions import extension_loading_args


def find_library(cli):
    build = Path(cli).resolve().parent
    for name in ("src/libduckdb.so", "src/libduckdb.dylib", "src/duckdb.dll", "duckdb.dll"):
        path = build / name
        if path.is_file():
            return path
    return None


def can_load_library(cli):
    path = find_library(cli)
    if path is None:
        return False
    # Sanitizer libraries can terminate Python during dlopen, so probe in a child process.
    result = subprocess.run(
        [
            sys.executable,
            "-c",
            "import ctypes, sys; ctypes.CDLL(sys.argv[1], mode=ctypes.RTLD_GLOBAL)",
            str(path),
        ],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    return result.returncode == 0


class NativeResult(ctypes.Structure):
    _fields_ = [
        ("column_count", ctypes.c_uint64),
        ("row_count", ctypes.c_uint64),
        ("rows_changed", ctypes.c_uint64),
        ("columns", ctypes.c_void_p),
        ("error_message", ctypes.c_void_p),
        ("internal_data", ctypes.c_void_p),
    ]


def open_library(path):
    library = ctypes.CDLL(str(path), mode=ctypes.RTLD_GLOBAL)
    pointer = ctypes.c_void_p
    result_pointer = ctypes.POINTER(NativeResult)
    signatures = {
        "duckdb_create_config": ([ctypes.POINTER(pointer)], ctypes.c_int),
        "duckdb_set_config": ([pointer, ctypes.c_char_p, ctypes.c_char_p], ctypes.c_int),
        "duckdb_destroy_config": ([ctypes.POINTER(pointer)], None),
        "duckdb_open_ext": ([ctypes.c_char_p, ctypes.POINTER(pointer), pointer, ctypes.POINTER(pointer)], ctypes.c_int),
        "duckdb_close": ([ctypes.POINTER(pointer)], None),
        "duckdb_connect": ([pointer, ctypes.POINTER(pointer)], ctypes.c_int),
        "duckdb_disconnect": ([ctypes.POINTER(pointer)], None),
        "duckdb_query": ([pointer, ctypes.c_char_p, result_pointer], ctypes.c_int),
        "duckdb_result_error": ([result_pointer], ctypes.c_char_p),
        "duckdb_destroy_result": ([result_pointer], None),
        "duckdb_extract_statements": ([pointer, ctypes.c_char_p, ctypes.POINTER(pointer)], ctypes.c_uint64),
        "duckdb_extract_statements_error": ([pointer], ctypes.c_char_p),
        "duckdb_destroy_extracted": ([ctypes.POINTER(pointer)], None),
        "duckdb_prepare_extracted_statement": (
            [pointer, pointer, ctypes.c_uint64, ctypes.POINTER(pointer)],
            ctypes.c_int,
        ),
        "duckdb_prepare_error": ([pointer], ctypes.c_char_p),
        "duckdb_destroy_prepare": ([ctypes.POINTER(pointer)], None),
        "duckdb_execute_prepared": ([pointer, result_pointer], ctypes.c_int),
        "duckdb_free": ([pointer], None),
    }
    for name, (arguments, result) in signatures.items():
        function = getattr(library, name)
        function.argtypes = arguments
        function.restype = result
    return library


def check_error(status, message):
    if status:
        raise RuntimeError((message or b"Unknown DuckDB error").decode())


@contextmanager
def database(library, path):
    config, handle, error = ctypes.c_void_p(), ctypes.c_void_p(), ctypes.c_void_p()
    try:
        check_error(library.duckdb_create_config(ctypes.byref(config)), b"Could not create DuckDB configuration")
        check_error(
            library.duckdb_set_config(config, b"allow_unsigned_extensions", b"true"),
            b"Could not enable build-local extensions",
        )
        status = library.duckdb_open_ext(str(path).encode(), ctypes.byref(handle), config, ctypes.byref(error))
        check_error(status, ctypes.string_at(error) if error.value else None)
        yield handle
    finally:
        library.duckdb_free(error)
        library.duckdb_destroy_config(ctypes.byref(config))
        library.duckdb_close(ctypes.byref(handle))


@contextmanager
def connection(library, handle):
    result = ctypes.c_void_p()
    try:
        check_error(library.duckdb_connect(handle, ctypes.byref(result)), b"Could not connect to DuckDB")
        yield result
    finally:
        library.duckdb_disconnect(ctypes.byref(result))


def execute(library, function, *arguments):
    result = NativeResult()
    try:
        status = function(*arguments, ctypes.byref(result))
        check_error(status, library.duckdb_result_error(ctypes.byref(result)))
    finally:
        library.duckdb_destroy_result(ctypes.byref(result))


def load(cli, dbname, init_sql, load_sql, extensions):
    path = find_library(cli)
    if path is None:
        raise RuntimeError(f"No DuckDB shared library found beside {cli}")
    library = open_library(path)
    with database(library, dbname) as handle, connection(library, handle) as main:
        setup = extension_loading_args(cli, extensions)
        if setup:
            execute(library, library.duckdb_query, main, setup[-1].encode())
        if init_sql.strip():
            execute(library, library.duckdb_query, main, init_sql.encode())
        statements = ctypes.c_void_p()
        try:
            count = library.duckdb_extract_statements(main, load_sql.encode(), ctypes.byref(statements))
            error = library.duckdb_extract_statements_error(statements)
            check_error(bool(error), error)

            def run_statement(index):
                with connection(library, handle) as worker:
                    prepared = ctypes.c_void_p()
                    try:
                        status = library.duckdb_prepare_extracted_statement(
                            worker, statements, index, ctypes.byref(prepared)
                        )
                        check_error(status, library.duckdb_prepare_error(prepared))
                        execute(library, library.duckdb_execute_prepared, prepared)
                    finally:
                        library.duckdb_destroy_prepare(ctypes.byref(prepared))

            if count:
                with ThreadPoolExecutor(max_workers=count) as pool:
                    list(pool.map(run_statement, range(count)))
        finally:
            library.duckdb_destroy_extracted(ctypes.byref(statements))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--shell", required=True)
    parser.add_argument("--database", required=True)
    parser.add_argument("--load", type=Path, required=True)
    parser.add_argument("--extension", action="append", default=[])
    args = parser.parse_args()
    load(args.shell, args.database, sys.stdin.read(), args.load.read_text(encoding="utf-8"), args.extension)


if __name__ == "__main__":
    main()
