#!/usr/bin/env bash
# Formats the V2 YAML specs, regenerates the C API headers and bridge stubs,
# then formats the outputs. Invoked manually after editing YAML and
# automatically by the matching pre-commit hook.
set -euo pipefail

cd "$(git rev-parse --show-toplevel)"

find api_spec/v2 -type f \( -name '*.yaml' -o -name '*.yml' \) -print |
	uv run --project api_spec --group dev python scripts/format.py --files-from - --fix --noconfirm --silent --skip-typos

uv run --project api_spec --group generate capigen c \
    --spec-dir api_spec/v2 \
    -o src/include/duckdb_v2.h

uv run --project api_spec --group generate capigen bridge \
    --spec-dir api_spec/v2 \
    --scan-dir src/main/capi/v2 \
    -o src/main/capi/v2/capi_v2_stubs.cpp

uv run --project api_spec --group generate capigen extension_header \
    --spec-dir api_spec/v2 \
    --template api_spec/v2/extension/duckdb_extension_v2.h.in \
    --internal-out src/include/duckdb/main/capi_v2/extension_api_v2.hpp \
    -o src/include/duckdb_extension_v2.h

# Format twice: clang-format is not idempotent on the generated
# `DUCKDB_V2_ERROR (*fn)(...)` struct members (the first pass line-breaks them,
# the second settles them). A single pass leaves output the format hook would
# rewrite, making pre-commit never converge.
for pass in 1 2; do
	printf '%s\n' \
		src/include/duckdb_v2.h \
		src/main/capi/v2/capi_v2_stubs.cpp \
		src/include/duckdb_extension_v2.h \
		src/include/duckdb/main/capi_v2/extension_api_v2.hpp |
		uv run --project api_spec --group dev python scripts/format.py --files-from - --fix --noconfirm --silent --skip-typos
done
