#!/usr/bin/env bash
set -euo pipefail

if [[ $# -ne 3 ]]; then
    printf 'Usage: %s <feature-cli> <native-cli> <artifact-directory>\n' "$0" >&2
    exit 2
fi

feature_cli=$(realpath -- "$1")
native_cli=$(realpath -- "$2")
artifact_parent=$3
script_dir=$(dirname -- "$(realpath -- "$0")")
artifact_dir=$(mktemp -d "${artifact_parent%/}/sort-compat-XXXXXX")
artifact_dir=$(realpath -- "$artifact_dir")
database_path="$artifact_dir/metadata.db"

(
    cd -- "$artifact_dir"
    "$feature_cli" -no-agent -bail \
        -cmd "ATTACH 'metadata.db' AS sort_compat (STORAGE_VERSION 'v2.0.0'); USE sort_compat" \
        < "$script_dir/sorted_metadata_writer.sql"
)
test -s "$database_path.wal"
"$native_cli" -no-agent -bail -readonly "$database_path" < "$script_dir/sorted_metadata_reader.sql"
test -s "$database_path.wal"
"$native_cli" -no-agent -bail "$database_path" -cmd 'SET debug_verify_blocks=true; CHECKPOINT' \
    < "$script_dir/sorted_metadata_reader.sql"
test ! -s "$database_path.wal"
"$feature_cli" -no-agent -bail "$database_path" -cmd 'ALTER TABLE events SET SORTED BY(event_id)' \
    < "$script_dir/sorted_metadata_reader.sql"
printf 'Compatibility checks passed; artifacts: %s\n' "$artifact_dir"
